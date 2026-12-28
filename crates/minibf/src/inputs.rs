//! Shared resolution of the source output behind a tx input.
//!
//! Several endpoints scan a range of blocks and, for every tx in them, need the
//! output each input consumes (`/addresses/{address}/transactions`,
//! `/addresses/{address}/txs`, `/assets/{subject}/transactions`). Resolving an
//! input means fetching the CBOR of the tx that produced it and reading the
//! output at the input's index.
//!
//! Done naively that is one fetch plus one full decode per input, so a
//! dependency tx referenced by N inputs is paid for N times. This module keeps
//! that work to once per distinct dependency hash:
//!
//! - [`InputDeps`] owns the fetched bytes for the whole request. Its
//!   [`prepare`](InputDeps::prepare) batches the distinct dependency hashes of
//!   a block's txs into a single round of deduped fetches (via
//!   [`dolos_core::AsyncQueryFacade::tx_cbor_batch_with_positions`]) and only
//!   asks for hashes it does not already hold, so a dependency shared across
//!   blocks is fetched once per request. Misses (genesis or pruned txs) are
//!   recorded too, so they are not retried.
//! - [`InputResolver`] borrows those bytes and memoizes the decoding, handing
//!   out transient [`MultiEraOutput`] borrows tied to `&mut self` — the same
//!   ownership constraint `TxModelBuilder` manages for the `/txs/{hash}/*`
//!   endpoints.
//!
//! The store is request-scoped and bounded: it is pure memoization, so when it
//! would grow past [`MAX_INPUT_DEPS`] entries it is cleared and the entries
//! still needed are fetched again. That caps what a full-history scan of a
//! high-activity address carries between blocks.
//!
//! A scan that matches only outputs the archive tags with one key can say so
//! with [`InputDeps::with_tag_filter`]: dependency txs in blocks without the
//! tag are then recorded as misses instead of being read.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use axum::http::StatusCode;
use itertools::Itertools as _;
use pallas::ledger::traverse::{MultiEraBlock, MultiEraInput, MultiEraOutput, MultiEraTx};

use dolos_core::{
    BlockBody, BlockSlot, Domain, EraCbor, Genesis, TagDimension, TxHash, UtxoPosition,
};

use crate::{
    hacks::genesis_block::{self, GenesisListing},
    pagination::Pagination,
    Facade,
};

type InputTxMap = HashMap<TxHash, Option<(EraCbor, UtxoPosition)>>;

pub enum TouchedOutputPosition {
    Produced(usize),
    Consumed(UtxoPosition, usize),
}

impl TouchedOutputPosition {
    pub fn in_tx(self, position: UtxoPosition) -> (UtxoPosition, usize) {
        match self {
            Self::Produced(index) => (position, index),
            Self::Consumed(position, index) => (position, index),
        }
    }
}

/// How many dependency txs an [`InputDeps`] carries from one prepared batch to
/// the next.
///
/// Reaching it clears the store: entries are pure memoization, so eviction only
/// ever costs a re-fetch. It bounds what is *carried over*, not the store's
/// peak — a resolver has to answer every input of the batch it was handed, so
/// the current batch is always held whole, however large it is. A batch is one
/// block's distinct dependency hashes, which the protocol's block size keeps
/// well under this number.
pub const MAX_INPUT_DEPS: usize = 4096;

/// How many dependency txs a [`TagFilter`] checks before it judges whether
/// checking pays.
const TAG_FILTER_SAMPLE: usize = 256;

/// The share of checked dependency txs, as (numerator, denominator), above
/// which a [`TagFilter`] stops checking and every dependency is read.
const TAG_FILTER_MAX_KEPT: (usize, usize) = (7, 10);

/// Skips the dependency txs whose block the archive does not tag with `key`
/// under `dimension`.
///
/// A block is tagged with the keys of every output its txs produce, so a tx
/// in an untagged block produced no output carrying `key`: for a scan that
/// matches only such outputs, its outputs resolve to nothing, as a missing
/// dependency's do. Once most checked dependencies turn out to be tagged, the
/// probes cost more than the reads they save, and the filter stops checking.
struct TagFilter {
    dimension: TagDimension,
    key: Vec<u8>,
    checked: usize,
    kept: usize,
}

impl TagFilter {
    fn checking(&self) -> bool {
        let (numerator, denominator) = TAG_FILTER_MAX_KEPT;
        self.checked < TAG_FILTER_SAMPLE || self.kept * denominator <= self.checked * numerator
    }

    /// Splits `located` into the txs to read and the hashes to record as
    /// misses.
    async fn split<D>(
        &mut self,
        domain: &Facade<D>,
        located: Vec<(TxHash, Option<BlockSlot>)>,
    ) -> Result<(Vec<(TxHash, Option<BlockSlot>)>, Vec<TxHash>), StatusCode>
    where
        D: Domain + Clone + Send + Sync + 'static,
    {
        let slots = located
            .iter()
            .filter_map(|(_, slot)| *slot)
            .unique()
            .collect();
        let tagged: HashSet<BlockSlot> = domain
            .query()
            .tagged_slots(self.dimension, self.key.clone(), slots)
            .await
            .map_err(crate::log_and_500("failed to probe input tags"))?
            .into_iter()
            .collect();

        let (keep, skip): (Vec<_>, Vec<_>) = located
            .into_iter()
            .partition(|(_, slot)| slot.is_some_and(|slot| tagged.contains(&slot)));

        self.checked += keep.len() + skip.len();
        self.kept += keep.len();

        Ok((keep, skip.into_iter().map(|(hash, _)| hash).collect()))
    }
}

/// Request-scoped, bounded store of the dependency txs consumed by the blocks
/// being scanned.
pub struct InputDeps {
    txs: InputTxMap,
    cap: usize,
    fetches: usize,
    batches: usize,
    skips: usize,
    tag_filter: Option<TagFilter>,
}

impl Default for InputDeps {
    fn default() -> Self {
        Self::with_capacity(MAX_INPUT_DEPS)
    }
}

impl InputDeps {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            txs: InputTxMap::new(),
            cap: cap.max(1),
            fetches: 0,
            batches: 0,
            skips: 0,
            tag_filter: None,
        }
    }

    /// Read only the dependency txs in blocks the archive tags with `key`
    /// under `dimension`, recording the others as misses.
    ///
    /// Only for a scan that matches nothing but outputs carrying that tag:
    /// any other output a skipped tx produced resolves to nothing.
    pub fn with_tag_filter(mut self, dimension: TagDimension, key: Vec<u8>) -> Self {
        self.tag_filter = Some(TagFilter {
            dimension,
            key,
            checked: 0,
            kept: 0,
        });
        self
    }

    /// Number of dependency txs fetched from the domain so far.
    ///
    /// One per distinct hash that was not already held — the dedup this
    /// module exists for is observable through this counter.
    pub fn fetches(&self) -> usize {
        self.fetches
    }

    /// Number of batched reads made from the domain so far.
    pub fn batches(&self) -> usize {
        self.batches
    }

    /// Number of dependency txs the tag filter recorded as misses without
    /// reading them.
    pub fn skips(&self) -> usize {
        self.skips
    }

    /// A resolver over the txs held so far, for callers that share one
    /// prepared store.
    pub fn resolver(&self) -> InputResolver<'_> {
        InputResolver::new(&self.txs)
    }

    /// Fetch whatever is missing to resolve the inputs of `txs`, then hand out
    /// a resolver over the bytes it holds.
    ///
    /// The resolver borrows the store, so it must be dropped before the next
    /// block is prepared; the fetched bytes survive it.
    pub async fn prepare<'a, 'b, 'tx, D>(
        &'a mut self,
        domain: &Facade<D>,
        txs: impl IntoIterator<Item = &'b MultiEraTx<'tx>>,
    ) -> Result<InputResolver<'a>, StatusCode>
    where
        D: Domain + Clone + Send + Sync + 'static,
        'tx: 'b,
    {
        let required: Vec<TxHash> = txs
            .into_iter()
            .flat_map(|tx| tx.consumes().into_iter().map(|input| *input.hash()))
            .unique()
            .collect();

        self.fetch(domain, required).await?;

        Ok(InputResolver::new(&self.txs))
    }

    /// Fetch whichever of the distinct hashes in `required` the store does not
    /// hold yet.
    pub async fn fetch<D>(
        &mut self,
        domain: &Facade<D>,
        required: Vec<TxHash>,
    ) -> Result<(), StatusCode>
    where
        D: Domain + Clone + Send + Sync + 'static,
    {
        let required_len = required.len();

        let mut missing: Vec<TxHash> = required
            .iter()
            .filter(|hash| !self.txs.contains_key(*hash))
            .copied()
            .collect();

        // the store is pure memoization: dropping it all is always safe, as
        // long as everything this batch needs is fetched again right after.
        if !missing.is_empty() && self.txs.len() + missing.len() > self.cap {
            self.txs.clear();
            missing = required;
        }

        if !missing.is_empty() {
            self.read_missing(domain, missing).await?;
        }

        tracing::debug!(
            deps = required_len,
            held = self.txs.len(),
            fetches = self.fetches(),
            batches = self.batches(),
            skips = self.skips(),
            "prepared input dependencies"
        );

        Ok(())
    }

    /// Read the txs of `missing`, or, while the tag filter is checking, those
    /// of them in tagged blocks, recording the rest as misses.
    async fn read_missing<D>(
        &mut self,
        domain: &Facade<D>,
        missing: Vec<TxHash>,
    ) -> Result<(), StatusCode>
    where
        D: Domain + Clone + Send + Sync + 'static,
    {
        let query = domain.query();

        let fetched = match self.tag_filter.as_mut().filter(|filter| filter.checking()) {
            Some(filter) => {
                let located = query
                    .locate_txs(missing)
                    .await
                    .map_err(crate::log_and_500("failed to locate input txs"))?;
                let (keep, skip) = filter.split(domain, located).await?;
                self.skips += skip.len();
                self.txs.extend(skip.into_iter().map(|hash| (hash, None)));

                if keep.is_empty() {
                    return Ok(());
                }

                self.fetches += keep.len();
                query.tx_cbor_batch_located(keep).await
            }
            None => {
                self.fetches += missing.len();
                query.tx_cbor_batch_with_positions(missing).await
            }
        };

        self.batches += 1;
        let fetched = fetched.map_err(crate::log_and_500("failed to fetch input tx batch"))?;
        self.txs.extend(fetched);

        Ok(())
    }

    /// An owned copy of the held txs among `hashes`, for a resolver that runs
    /// away from the store.
    pub fn held(&self, hashes: &[TxHash]) -> InputTxMap {
        hashes
            .iter()
            .filter_map(|hash| Some((*hash, self.txs.get(hash)?.clone())))
            .collect()
    }
}

/// Decodes each dependency tx at most once and resolves inputs against it.
pub struct InputResolver<'a> {
    txs: &'a InputTxMap,
    decoded: HashMap<TxHash, Option<MultiEraTx<'a>>>,
    decodes: usize,
    genesis: Option<Arc<Genesis>>,
    genesis_outputs: Option<Arc<GenesisListing>>,
}

/// Why a Byron fee has no input total.
enum Unspendable {
    /// An input whose source output is unknown, as `tx#index`.
    Unknown(String),
    Failed(StatusCode),
}

impl<'a> InputResolver<'a> {
    pub fn new(txs: &'a InputTxMap) -> Self {
        Self {
            txs,
            decoded: HashMap::new(),
            decodes: 0,
            genesis: None,
            genesis_outputs: None,
        }
    }

    /// The fee `tx` paid: an invalid tx forfeits its total collateral and a
    /// later-era tx states its fee. A Byron tx states none, so it paid what
    /// its inputs carry beyond its outputs, read off the archive and the
    /// genesis. When pruned history leaves a source output unknown, the
    /// policy minimum stands in, with a warning.
    pub fn fee(&mut self, tx: &MultiEraTx<'_>) -> Result<u64, StatusCode> {
        if !tx.is_valid() {
            return Ok(tx.total_collateral().unwrap_or_default());
        }

        if tx.as_byron().is_none() {
            return Ok(tx.fee_or_compute());
        }

        let paid = dolos_cardano::roll::epochs::consumed_minus_produced(tx, |input| {
            match self.spent_coin(input) {
                Ok(Some(coin)) => Ok(coin),
                Ok(None) => Err(Unspendable::Unknown(input.output_ref().to_string())),
                Err(status) => Err(Unspendable::Failed(status)),
            }
        });

        match paid {
            Ok(Some(fee)) => Ok(fee),
            Ok(None) => {
                tracing::error!(tx = %tx.hash(), "byron tx produces more than it consumes");
                Err(StatusCode::INTERNAL_SERVER_ERROR)
            }
            Err(Unspendable::Unknown(input)) => {
                let minimum = tx.fee_or_compute();
                tracing::warn!(
                    tx = %tx.hash(),
                    input,
                    minimum,
                    "byron tx spends an output neither the archive nor the genesis holds; reporting the minimum fee"
                );
                Ok(minimum)
            }
            Err(Unspendable::Failed(status)) => Err(status),
        }
    }

    /// The lovelace of the output `input` spends, from the archive or, for a
    /// genesis output, from the genesis; `None` when neither holds it.
    fn spent_coin(&mut self, input: &MultiEraInput<'_>) -> Result<Option<u64>, StatusCode> {
        if let Some(output) = self.resolve(input)? {
            return Ok(Some(output.value().coin()));
        }

        // a genesis output is the only one of its pseudo-tx
        if input.index() != 0 {
            return Ok(None);
        }

        let Some(genesis) = self.genesis.as_ref() else {
            return Ok(None);
        };

        if self.genesis_outputs.is_none() {
            self.genesis_outputs = Some(genesis_block::genesis_listing(genesis)?);
        }

        Ok(self
            .genesis_outputs
            .as_ref()
            .and_then(|listing| listing.outputs.get(input.hash()))
            .map(|output| output.lovelace))
    }

    /// Resolves Byron fees against the outputs of `genesis` too, which no
    /// archived tx produced.
    pub fn with_genesis(mut self, genesis: Arc<Genesis>) -> Self {
        self.genesis = Some(genesis);
        self
    }

    /// Number of dependency txs decoded so far — one per distinct hash
    /// actually resolved, however many inputs point at it.
    pub fn decodes(&self) -> usize {
        self.decodes
    }

    /// The output `input` consumes, or `None` when the source tx is not
    /// available (genesis or pruned) or has no output at that index.
    ///
    /// Fails if `input` belongs to a tx that was never handed to
    /// [`prepare`](InputDeps::prepare).
    ///
    /// The borrow is transient: it ends before the next call.
    pub fn resolve(
        &mut self,
        input: &MultiEraInput<'_>,
    ) -> Result<Option<MultiEraOutput<'_>>, StatusCode> {
        let hash = *input.hash();

        if !self.decoded.contains_key(&hash) {
            let source = self.txs;

            let decoded = match source.get(&hash) {
                Some(Some((EraCbor(era, cbor), _))) => {
                    let era = (*era).try_into().map_err(|err| {
                        tracing::error!(error = ?err, "unknown era for dependency tx");
                        StatusCode::INTERNAL_SERVER_ERROR
                    })?;

                    let tx = dolos_core::async_query::decode_tx_for_hash(era, cbor, &hash)
                        .map_err(|err| {
                            tracing::error!(error = ?err, "failed to decode dependency tx");
                            StatusCode::INTERNAL_SERVER_ERROR
                        })?;

                    if tx.is_some() {
                        self.decodes += 1;
                        tracing::trace!(%hash, decodes = self.decodes(), "decoded dependency tx");
                    }

                    tx
                }
                // known miss: the source tx is not in the archive
                Some(None) => None,
                // `prepare` records a miss for every hash it asks for, so an
                // absent entry is never a pruned or genesis tx: it means a
                // caller resolved inputs of a tx it never handed to `prepare`.
                // Answering `None` would silently drop the output from the
                // caller's totals, so refuse the request instead.
                None => {
                    tracing::error!(%hash, "resolving an input that was never prepared");
                    return Err(StatusCode::INTERNAL_SERVER_ERROR);
                }
            };

            self.decoded.insert(hash, decoded);
        }

        let output = self
            .decoded
            .get(&hash)
            .and_then(|tx| tx.as_ref())
            .and_then(|tx| tx.produces_at(input.index() as usize));

        Ok(output)
    }
}

/// Call `visit` on every output that the tx touches. A touched output is one
/// that the tx produces, or one that the tx consumes. The `resolver` supplies
/// the consumed outputs.
///
/// `visit` returns `true` to stop early. It returns `false` to continue. The
/// result is `true` when a call to `visit` stopped the scan early.
pub fn for_each_touched_output<F>(
    resolver: &mut InputResolver<'_>,
    tx: &MultiEraTx<'_>,
    mut visit: F,
) -> Result<bool, StatusCode>
where
    F: FnMut(&MultiEraOutput<'_>, TouchedOutputPosition) -> Result<bool, StatusCode>,
{
    for (index, output) in tx.produces() {
        if visit(&output, TouchedOutputPosition::Produced(index))? {
            return Ok(true);
        }
    }

    for input in tx.consumes() {
        let position = resolver
            .txs
            .get(input.hash())
            .and_then(|source| source.as_ref().map(|(_, position)| *position));
        if let Some(output) = resolver.resolve(&input)? {
            let position = position.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
            if visit(
                &output,
                TouchedOutputPosition::Consumed(position, input.index() as usize),
            )? {
                return Ok(true);
            }
        }
    }

    Ok(false)
}

/// Return `true` when the tx touches an output that satisfies `matches`.
///
/// The scan stops at the first output that satisfies `matches`.
pub fn tx_touches_output<F>(
    resolver: &mut InputResolver<'_>,
    tx: &MultiEraTx<'_>,
    mut matches: F,
) -> Result<bool, StatusCode>
where
    F: FnMut(&MultiEraOutput<'_>) -> Result<bool, StatusCode>,
{
    for_each_touched_output(resolver, tx, |output, _| matches(output))
}

/// A tx that a block scan matched.
pub struct MatchedTx {
    pub hash: TxHash,
    pub index: usize,
    pub block_number: u64,
    pub block_slot: BlockSlot,
}

/// The txs of `block` that `matches`, in block order, leaving out those that
/// `pagination` skips.
///
/// The decode and the matching run on the blocking pool under the query
/// limiter. The txs whose outputs the inputs consume are fetched into `deps`
/// between the two blocking tasks, so no permit waits on a fetch.
pub async fn match_block_txs<D, F>(
    domain: &Facade<D>,
    deps: &mut InputDeps,
    pagination: &Pagination,
    block: BlockBody,
    matches: F,
) -> Result<Vec<MatchedTx>, StatusCode>
where
    D: Domain + Clone + Send + Sync + 'static,
    F: Fn(&mut InputResolver<'_>, &MultiEraTx<'_>) -> Result<bool, StatusCode> + Send + 'static,
{
    let block = Arc::new(block);

    let required = {
        let block = block.clone();
        let pagination = pagination.clone();

        domain
            .blocking(move |_| {
                let block =
                    MultiEraBlock::decode(&block).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

                // only the txs that will actually be scanned contribute
                // dependencies
                let required: Vec<TxHash> = block
                    .txs()
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| !pagination.should_skip(block.number(), *idx))
                    .flat_map(|(_, tx)| tx.consumes().into_iter().map(|input| *input.hash()))
                    .unique()
                    .collect();

                Ok(required)
            })
            .await?
    };

    deps.fetch(domain, required.clone()).await?;
    let held = deps.held(&required);
    let pagination = pagination.clone();

    domain
        .blocking(move |_| {
            let block =
                MultiEraBlock::decode(&block).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let mut resolver = InputResolver::new(&held);
            let mut matched = vec![];

            for (idx, tx) in block.txs().iter().enumerate() {
                if !pagination.should_skip(block.number(), idx) && matches(&mut resolver, tx)? {
                    matched.push(MatchedTx {
                        hash: tx.hash(),
                        index: idx,
                        block_number: block.number(),
                        block_slot: block.slot(),
                    });
                }
            }

            Ok(matched)
        })
        .await
}

#[cfg(test)]
mod tests {
    use dolos_core::config::MinibfConfig;
    use dolos_testing::{
        synthetic::{build_synthetic_blocks, SyntheticBlockConfig, SyntheticVectors},
        toy_domain::ToyDomain,
    };
    use pallas::ledger::traverse::{Era, MultiEraBlock};

    use crate::test_support::TestDomainBuilder;

    use super::*;

    fn synthetic_cfg() -> SyntheticBlockConfig {
        SyntheticBlockConfig {
            block_count: 3,
            txs_per_block: 2,
            ..Default::default()
        }
    }

    fn vectors() -> SyntheticVectors {
        let (_, vectors, _) = build_synthetic_blocks(synthetic_cfg());
        vectors
    }

    fn facade() -> (Facade<ToyDomain>, SyntheticVectors) {
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(synthetic_cfg()).finish();

        let facade = Facade {
            inner: domain,
            config: MinibfConfig::new("[::]:0".parse().expect("invalid listen address")),
        };

        (facade, vectors)
    }

    fn dep_cbor(vectors: &SyntheticVectors) -> EraCbor {
        EraCbor(Era::Conway.into(), vectors.tx_cbor.clone())
    }

    #[test]
    fn later_era_fees_need_no_dependencies() {
        use dolos_core::TxoRef;
        use dolos_testing::{synthetic::build_phase2_invalid_tx_cbor, TestAddress};
        use pallas::{codec::minicbor, ledger::primitives::conway};

        let store = InputTxMap::new();
        let mut resolver = InputResolver::new(&store);
        let vectors = vectors();
        let tx = MultiEraTx::decode_for_era(Era::Conway, &vectors.tx_cbor).unwrap();
        assert_eq!(resolver.fee(&tx).unwrap(), tx.fee().unwrap());

        let raw = build_phase2_invalid_tx_cbor(
            TxoRef([1; 32].into(), 0),
            TxoRef([2; 32].into(), 0),
            TestAddress::Alice,
            1_500_000,
        );
        let tx = MultiEraTx::decode_for_era(Era::Conway, &raw).unwrap();
        assert_ne!(tx.fee_or_compute(), 500_000);
        assert_eq!(resolver.fee(&tx).unwrap(), 500_000);

        let mut tx: conway::Tx<'_> = minicbor::decode(&raw).unwrap();
        tx.transaction_body.total_collateral = None;
        let raw = minicbor::to_vec(tx).unwrap();
        let tx = MultiEraTx::decode_for_era(Era::Conway, &raw).unwrap();
        assert_eq!(resolver.fee(&tx).unwrap(), 0);
        assert_eq!(resolver.decodes(), 0);
    }

    #[tokio::test]
    async fn byron_fees_share_dependency_fetches_and_decodes() {
        use crate::test_support::{byron_block, byron_facade, byron_funding, byron_tx};
        use dolos_core::TxoRef;

        let (funding, hash) = byron_funding(&[300_000, 400_000]);
        let domain = byron_facade(vec![funding]);
        let raw = byron_block(
            11,
            vec![
                byron_tx(&[TxoRef(hash, 0)], &[129_193]),
                byron_tx(&[TxoRef(hash, 1)], &[200_000]),
            ],
        );
        let block = MultiEraBlock::decode(&raw).unwrap();
        let txs = block.txs();
        let mut deps = InputDeps::default();
        let mut resolver = deps.prepare(&domain, &txs).await.unwrap();
        assert_ne!(txs[0].fee_or_compute(), 170_807);
        assert_eq!(resolver.fee(&txs[0]).unwrap(), 170_807);
        assert_eq!(resolver.fee(&txs[1]).unwrap(), 200_000);
        assert_eq!(resolver.decodes(), 1);
        assert_eq!(deps.fetches(), 1);
    }

    #[tokio::test]
    async fn byron_fees_count_each_consumed_output_once() {
        use crate::test_support::{byron_block, byron_facade, byron_funding, byron_tx};
        use dolos_core::TxoRef;

        let (funding, hash) = byron_funding(&[300_000, 400_000]);
        let domain = byron_facade(vec![funding]);
        for (inputs, output) in [
            (vec![TxoRef(hash, 0), TxoRef(hash, 0)], 129_193),
            (
                vec![TxoRef(hash, 0), TxoRef(hash, 1), TxoRef(hash, 0)],
                529_193,
            ),
        ] {
            let raw = byron_block(11, vec![byron_tx(&inputs, &[output])]);
            let block = MultiEraBlock::decode(&raw).unwrap();
            let txs = block.txs();
            let mut deps = InputDeps::default();
            let mut resolver = deps.prepare(&domain, &txs).await.unwrap();

            assert_eq!(txs[0].inputs().len(), inputs.len());
            assert_ne!(txs[0].fee_or_compute(), 170_807);
            assert_eq!(resolver.fee(&txs[0]).unwrap(), 170_807);
            assert_eq!(resolver.decodes(), 1);
            assert_eq!(deps.fetches(), 1);
        }
    }

    #[test]
    fn byron_redemption_of_a_mainnet_avvm_output_pays_its_fee() {
        use crate::test_support::{byron_block, byron_tx};
        use dolos_core::TxoRef;
        use pallas::interop::hardano::configs::byron;

        let genesis = Arc::new(dolos_cardano::include::mainnet::load());
        let (source, _, amount) = byron::genesis_utxos(&genesis.byron)
            .into_iter()
            .max_by_key(|(_, _, amount)| *amount)
            .expect("the mainnet genesis has avvm utxos");

        // the archive holds no tx that produced a genesis output
        let store = InputTxMap::from([(source, None)]);

        // a redemption is exempt from the minimum fee
        for paid in [0, 170_000] {
            let raw = byron_block(11, vec![byron_tx(&[TxoRef(source, 0)], &[amount - paid])]);
            let block = MultiEraBlock::decode(&raw).unwrap();
            let tx = &block.txs()[0];
            assert_ne!(tx.fee_or_compute(), paid);

            let mut resolver = InputResolver::new(&store).with_genesis(genesis.clone());
            assert_eq!(resolver.fee(tx).unwrap(), paid);
        }
    }

    #[test]
    fn decodes_each_dependency_once() {
        let vectors = vectors();

        let tx = MultiEraTx::decode_for_era(Era::Conway, &vectors.tx_cbor).expect("decodable tx");

        let inputs = tx.consumes();
        let input = inputs.first().expect("synthetic tx consumes an input");

        // pretend the source of the input is the synthetic tx itself
        let mut txs = InputTxMap::new();
        txs.insert(
            *input.hash(),
            Some((dep_cbor(&vectors), UtxoPosition::new(1, 0))),
        );

        let mut resolver = InputResolver::new(&txs);

        for _ in 0..5 {
            let output = resolver.resolve(input).expect("resolve failed");
            assert!(output.is_some(), "expected the source output");
        }

        assert_eq!(
            resolver.decodes(),
            1,
            "the dependency tx must be decoded exactly once"
        );
    }

    /// Exercises the `produces_at` edge. Invalid script txs don't produce
    /// their regular outputs, but they can produce a collateral return at the
    /// next output index. Resolution must reach it — `output_at` would not.
    #[test]
    fn resolves_spent_collateral_return_output() {
        use dolos_core::TxoRef;
        use dolos_testing::{synthetic::build_phase2_invalid_tx_cbor, TestAddress};

        let (blocks, _, _) = build_synthetic_blocks(synthetic_cfg());
        let raw = blocks.first().expect("missing synthetic block");

        let block = MultiEraBlock::decode(raw).expect("failed to decode block");
        let txs = block.txs();
        let spender = txs.get(1).expect("fixture needs a second tx");
        let inputs = spender.consumes();
        let input = inputs.first().expect("spender must consume");

        // Phase-2-invalid dep tx with no regular outputs. A collateral return
        // is indexed after the regular outputs, so with none it sits at
        // index 0.
        let collateral_return_address = TestAddress::Alice;
        let dep_tx_cbor = build_phase2_invalid_tx_cbor(
            // arbitrary, never resolved in this test
            TxoRef([1u8; 32].into(), 0),
            // arbitrary, never resolved in this test
            TxoRef([2u8; 32].into(), 16),
            collateral_return_address.clone(), // what the input must resolve to
            1_500_000,
        );

        // check test wiring
        assert_eq!(
            input.index(),
            0,
            "the spender's input index must match the index of the dep's collateral return (0)"
        );

        // pretend the input's source is the phase-2-invalid tx
        let mut store = InputTxMap::new();
        store.insert(
            *input.hash(),
            Some((
                EraCbor(Era::Conway.into(), dep_tx_cbor),
                UtxoPosition::new(1, 0),
            )),
        );

        let mut resolver = InputResolver::new(&store);

        let output = resolver
            .resolve(input)
            .expect("resolve failed")
            .expect("spent collateral return must resolve");

        let address = output
            .address()
            .expect("collateral return must have an address")
            .to_string();

        assert_eq!(address, collateral_return_address.as_str());
    }

    #[test]
    fn records_misses() {
        let vectors = vectors();

        let tx = MultiEraTx::decode_for_era(Era::Conway, &vectors.tx_cbor).expect("decodable tx");

        let inputs = tx.consumes();
        let input = inputs.first().expect("synthetic tx consumes an input");

        let mut txs = InputTxMap::new();
        txs.insert(*input.hash(), None);

        let mut resolver = InputResolver::new(&txs);

        for _ in 0..5 {
            let output = resolver.resolve(input).expect("resolve failed");
            assert!(output.is_none(), "a missing source tx resolves to nothing");
        }

        assert_eq!(resolver.decodes(), 0, "nothing to decode for a known miss");
    }

    #[tokio::test]
    async fn fetches_once_per_distinct_dependency() {
        let (domain, vectors) = facade();

        let tx = MultiEraTx::decode_for_era(Era::Conway, &vectors.tx_cbor).expect("decodable tx");

        let mut deps = InputDeps::default();

        // three txs consuming the same dependency: one fetch, not three
        let scanned = [&tx, &tx, &tx];
        let inputs: usize = scanned.iter().map(|tx| tx.consumes().len()).sum();
        assert_eq!(inputs, 3);

        {
            let _resolver = deps.prepare(&domain, scanned).await.expect("prepare");
        }

        assert_eq!(deps.fetches(), 1, "one fetch per distinct dependency hash");

        // a later block consuming an already-held dependency: no new fetch
        {
            let _resolver = deps.prepare(&domain, [&tx]).await.expect("prepare");
        }

        assert_eq!(deps.fetches(), 1, "held dependencies are not refetched");
    }

    #[tokio::test]
    async fn eviction_keeps_the_current_batch_resolvable() {
        let (domain, _) = facade();

        let (blocks, _, _) = build_synthetic_blocks(synthetic_cfg());
        let raw = blocks.first().expect("at least one synthetic block");
        let block = MultiEraBlock::decode(raw).expect("decodable block");

        let txs = block.txs();
        let (first, second) = (&txs[0], &txs[1]);

        let first_inputs = first.consumes();
        let second_inputs = second.consumes();

        assert_ne!(
            first_inputs[0].hash(),
            second_inputs[0].hash(),
            "the two txs must depend on different source txs"
        );

        // a store too small to hold anything alongside the current batch
        let mut deps = InputDeps::with_capacity(1);

        {
            let _resolver = deps.prepare(&domain, [first]).await.expect("prepare");
        }

        assert_eq!(deps.fetches(), 1);

        {
            // this batch needs a dependency the full store does not hold, so
            // the store is cleared and the batch fetched again
            let mut resolver = deps.prepare(&domain, [second]).await.expect("prepare");

            // whatever eviction did, every input of the prepared batch is
            // still answerable without hitting the unprepared path
            resolver.resolve(&second_inputs[0]).expect("resolve failed");
        }

        assert_eq!(deps.fetches(), 2, "the evicting batch is fetched again");
    }
}
