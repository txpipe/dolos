use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use blockfrost_openapi::models::account_transactions_content_inner::AccountTransactionsContentInner;
use dolos_cardano::{
    indexes::{archive_dimensions, AsyncCardanoQueryExt, SlotOrder},
    model::{AccountState, ProposalState},
    ChainSummary,
};
use dolos_core::{Domain, TxoRef, UtxoPosition};
use futures_util::StreamExt;
use pallas::ledger::traverse::{MultiEraBlock, MultiEraTx};

use crate::{
    error::Error,
    inputs::{for_each_touched_output, InputDeps, InputResolver},
    pagination::{Order, Pagination, PaginationParameters},
    Facade,
};

use super::{account_exists, address_belongs_to_account, parse_account_key_param};

fn account_addresses_in_tx(
    resolver: &mut InputResolver<'_>,
    account: &[u8],
    tx: &MultiEraTx<'_>,
    position: UtxoPosition,
) -> Result<Vec<String>, StatusCode> {
    let mut addresses = HashMap::new();

    for_each_touched_output(resolver, tx, |output, output_position| {
        let candidate = output
            .address()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        if address_belongs_to_account(&candidate, account) {
            let position = output_position.in_tx(position);
            addresses
                .entry(candidate.to_string())
                .and_modify(|earliest| *earliest = position.min(*earliest))
                .or_insert(position);
        }

        Ok(false)
    })?;

    let mut addresses: Vec<_> = addresses.into_iter().collect();
    addresses.sort_unstable_by_key(|(_, position)| *position);
    Ok(addresses.into_iter().map(|(address, _)| address).collect())
}

/// The account's outputs that a walk forward from slot 0 has passed and no tx
/// has spent yet: where each was produced, and its address.
///
/// Every output carrying the account's delegation part tags its block with the
/// account, and the walk reads every block so tagged, so it passes each such
/// output before any tx can spend it. An input it has not passed is not the
/// account's, and no dependency tx needs reading.
#[derive(Default)]
struct WalkedOutputs {
    unspent: HashMap<TxoRef, (UtxoPosition, String)>,
    peak: usize,
}

impl WalkedOutputs {
    /// [`account_addresses_in_tx`] for the next tx of the walk, resolving its
    /// inputs against the outputs passed so far, then adding its own.
    fn account_addresses_in_tx(
        &mut self,
        account: &[u8],
        tx: &MultiEraTx<'_>,
        position: UtxoPosition,
    ) -> Result<Vec<String>, StatusCode> {
        let mut addresses = HashMap::new();
        let mut note = |address: &String, at: (UtxoPosition, usize)| {
            addresses
                .entry(address.clone())
                .and_modify(|earliest| *earliest = at.min(*earliest))
                .or_insert(at);
        };

        // In Dijkstra, sub-transactions run before their parent. Track their
        // produced and consumed outputs without noting them on the parent so
        // child hashes stay hidden while later top-level spenders resolve.
        for sub in tx.sub_transactions() {
            let sub_hash = sub.hash();
            let mut sub_produced = vec![];
            for (index, output) in sub.produces() {
                let candidate = output
                    .address()
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

                if address_belongs_to_account(&candidate, account) {
                    sub_produced.push((
                        TxoRef(sub_hash, index as _),
                        (position, candidate.to_string()),
                    ));
                }
            }

            for input in sub.consumes() {
                self.unspent.remove(&TxoRef::from(&input));
            }

            self.unspent.extend(sub_produced);
            self.peak = self.peak.max(self.unspent.len());
        }

        let hash = tx.hash();
        let mut produced = vec![];
        for (index, output) in tx.produces() {
            let candidate = output
                .address()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

            if address_belongs_to_account(&candidate, account) {
                let address = candidate.to_string();
                note(&address, (position, index));
                produced.push((TxoRef(hash, index as _), (position, address)));
            }
        }

        for input in tx.consumes() {
            if let Some((source, address)) = self.unspent.remove(&TxoRef::from(&input)) {
                note(&address, (source, input.index() as usize));
            }
        }

        self.unspent.extend(produced);
        self.peak = self.peak.max(self.unspent.len());

        let mut addresses: Vec<_> = addresses.into_iter().collect();
        addresses.sort_unstable_by_key(|(_, position)| *position);
        Ok(addresses.into_iter().map(|(address, _)| address).collect())
    }
}

/// Where a scan finds the outputs the account's txs consume.
enum ConsumedOutputs {
    /// A walk forward from slot 0 has passed them itself.
    Walked(WalkedOutputs),
    /// Any other walk reads the dependency txs in blocks tagged with the
    /// account.
    Deps(InputDeps),
}

impl ConsumedOutputs {
    fn new(account: &[u8], pagination: &Pagination) -> Self {
        if matches!(pagination.order, Order::Asc) && pagination.from.is_none() {
            Self::Walked(WalkedOutputs::default())
        } else {
            Self::Deps(
                InputDeps::default().with_tag_filter(archive_dimensions::STAKE, account.to_vec()),
            )
        }
    }
}

async fn find_account_txs_in_block<D>(
    domain: &Facade<D>,
    consumed: &mut ConsumedOutputs,
    account: &[u8],
    chain: &ChainSummary,
    pagination: &Pagination,
    block: &[u8],
) -> Result<Vec<AccountTransactionsContentInner>, StatusCode>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let block = MultiEraBlock::decode(block).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let txs = block.txs();

    let scanned: Vec<_> = txs
        .iter()
        .enumerate()
        .filter(|(idx, _)| !pagination.should_skip(block.number(), *idx))
        .collect();

    let position = |idx| UtxoPosition::of_tx(block.slot(), idx);

    let addresses: Vec<Vec<String>> = match consumed {
        ConsumedOutputs::Walked(walked) => scanned
            .iter()
            .map(|(idx, tx)| walked.account_addresses_in_tx(account, tx, position(*idx)))
            .collect::<Result<_, _>>()?,
        ConsumedOutputs::Deps(deps) => {
            // only the txs that will actually be scanned contribute dependencies
            let mut resolver = deps
                .prepare(domain, scanned.iter().map(|(_, tx)| *tx))
                .await?;

            scanned
                .iter()
                .map(|(idx, tx)| {
                    account_addresses_in_tx(&mut resolver, account, tx, position(*idx))
                })
                .collect::<Result<_, _>>()?
        }
    };

    let mut matches = vec![];

    for ((idx, tx), addresses) in scanned.into_iter().zip(addresses) {
        let tx_hash = hex::encode(tx.hash().as_slice());
        let block_height = block.number() as i32;
        let block_time = chain.slot_time(block.slot()) as i32;

        for address in addresses {
            matches.push(AccountTransactionsContentInner {
                address,
                tx_hash: tx_hash.clone(),
                tx_index: idx as i32,
                block_height,
                block_time,
            });
        }
    }

    if matches!(pagination.order, Order::Desc) {
        matches.reverse();
    }

    Ok(matches)
}

pub async fn by_stake_transactions<D>(
    Path(stake_address): Path<String>,
    Query(params): Query<PaginationParameters>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<AccountTransactionsContentInner>>, Error>
where
    Option<AccountState>: From<D::Entity>,
    Option<ProposalState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    let pagination = Pagination::try_from(params.checked_from_to()?)?;
    pagination.enforce_max_scan_limit(domain.config.max_scan_items())?;

    let network = domain.get_network_id()?;
    let account_key = parse_account_key_param(&stake_address, network)?;
    if !account_exists(&domain, &account_key.account)? {
        return Err(StatusCode::NOT_FOUND.into());
    }

    let account = account_key.address.to_vec();

    let (start_slot, end_slot) = pagination.start_and_end_slots(&domain).await?;
    let chain = domain
        .get_chain_summary()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let stream = domain.query().blocks_by_stake_stream(
        &account,
        start_slot,
        end_slot,
        SlotOrder::from(pagination.order),
    );

    let mut matches = Vec::new();
    let mut consumed = ConsumedOutputs::new(&account, &pagination);
    let mut stream = Box::pin(stream);

    while let Some(res) = stream.next().await {
        let (_slot, block) = res.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let Some(block) = block else {
            continue;
        };

        let mut txs = find_account_txs_in_block(
            &domain,
            &mut consumed,
            &account,
            &chain,
            &pagination,
            &block,
        )
        .await?;
        matches.append(&mut txs);

        if matches.len() >= pagination.from() + pagination.count {
            break;
        }
    }

    if let ConsumedOutputs::Walked(walked) = &consumed {
        tracing::debug!(
            held = walked.unspent.len(),
            peak = walked.peak,
            "walked the account's outputs"
        );
    }

    let transactions = matches
        .into_iter()
        .skip(pagination.from())
        .take(pagination.count)
        .collect();

    Ok(Json(transactions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        routes::accounts::testing::*,
        test_support::{stake_address_accounts, TestApp, TestFault},
    };
    use blockfrost_openapi::models::account_transactions_content_inner::AccountTransactionsContentInner;
    use std::sync::Arc;

    use dolos_cardano::{indexes::CardanoIndexDeltaBuilder, owned::OwnedMultiEraOutput};
    use dolos_core::{
        ArchiveStore, ArchiveWriter, BlockSlot, ChainPoint, EraCbor, RawBlock, TxHash, UtxoValue,
    };
    use dolos_testing::blocks::make_conway_block_with_txs_at;
    use pallas::{
        codec::utils::{KeepRaw, NonEmptySet},
        ledger::{
            addresses::Address,
            primitives::conway::{
                PostAlonzoTransactionOutput, TransactionBody, TransactionInput, TransactionOutput,
                Value,
            },
            traverse::ComputeHash,
        },
    };

    fn output(address: &[u8]) -> TransactionOutput<'static> {
        TransactionOutput::PostAlonzo(KeepRaw::from(PostAlonzoTransactionOutput {
            address: address.to_vec().into(),
            value: Value::Coin(1_000_000),
            datum_option: None,
            script_ref: None,
        }))
    }

    fn tx_body(addresses: &[Vec<u8>]) -> TransactionBody<'static> {
        TransactionBody {
            inputs: vec![].into(),
            outputs: addresses.iter().map(|address| output(address)).collect(),
            fee: 200_000,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: None,
            script_data_hash: None,
            collateral: None,
            required_signers: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: None,
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
        }
    }

    fn input(transaction_id: TxHash, index: u64) -> TransactionInput {
        TransactionInput {
            transaction_id,
            index,
        }
    }

    /// Archive `blocks` indexed the way the roll indexes them: every consumed
    /// input resolved against the outputs the blocks produce.
    fn archive_indexed<D: Domain>(domain: &D, blocks: &[&RawBlock]) {
        let mut produced = HashMap::new();
        for raw in blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            for tx in block.txs() {
                for (index, output) in tx.produces() {
                    let value = UtxoValue::new(EraCbor::from(output), None);
                    let output = OwnedMultiEraOutput::decode(Arc::new(value)).unwrap();
                    produced.insert(TxoRef(tx.hash(), index as _), output);
                }
            }
        }

        let writer = domain.archive().start_writer().unwrap();
        let mut indexes = CardanoIndexDeltaBuilder::new();
        for raw in blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            writer
                .apply(&ChainPoint::Specific(block.slot(), block.hash()), raw)
                .unwrap();
            indexes.index_block(&block, &produced);
        }
        writer.apply_index(&indexes.build()).unwrap();
        writer.commit().unwrap();
    }

    fn tagged_deps(account: &[u8]) -> ConsumedOutputs {
        ConsumedOutputs::Deps(
            InputDeps::default().with_tag_filter(archive_dimensions::STAKE, account.to_vec()),
        )
    }

    fn deps(consumed: &ConsumedOutputs) -> &InputDeps {
        match consumed {
            ConsumedOutputs::Deps(deps) => deps,
            ConsumedOutputs::Walked(_) => unreachable!("a walk reads no dependency"),
        }
    }

    async fn assert_output_position_order(valid: bool) {
        let app = TestApp::new();
        let domain = app.facade();
        let account = Address::from_bech32(&app.vectors().stake_address)
            .unwrap()
            .to_vec();
        let mut addresses: Vec<_> = (0..8)
            .map(|payment| {
                stake_address_accounts::base(&stake_address_accounts::primary(), payment)
            })
            .collect();
        addresses.sort_by_key(|address| Address::from_bytes(address).unwrap().to_string());
        addresses.reverse();
        let [a, b, c, d, e, f, reference_only, inactive] = addresses.as_slice() else {
            unreachable!()
        };
        let oldest = tx_body(&[
            a.clone(),
            a.clone(),
            b.clone(),
            reference_only.clone(),
            inactive.clone(),
        ]);
        let oldest_hash = oldest.compute_hash();
        let mut collateral_source = tx_body(std::slice::from_ref(inactive));
        collateral_source.collateral_return = Some(output(c));
        let collateral_hash = collateral_source.compute_hash();
        let (_, older) = make_conway_block_with_txs_at(
            200_000,
            10,
            None,
            vec![(oldest, true), (collateral_source, false)],
            None,
        );

        let same_block = tx_body(std::slice::from_ref(d));
        let same_block_hash = same_block.compute_hash();
        let consumed = vec![
            input(same_block_hash, 0),
            input(collateral_hash, 1),
            input(oldest_hash, 2),
            input(oldest_hash, 1),
            input(oldest_hash, 0),
            input([0xff; 32].into(), 0),
        ];
        let foreign = stake_address_accounts::base(&stake_address_accounts::other(), 9);
        let mut spending = tx_body(&[e.clone(), a.clone(), f.clone(), e.clone(), foreign]);
        spending.reference_inputs = NonEmptySet::from_vec(vec![input(oldest_hash, 3)]);
        spending.collateral_return = Some(output(if valid { inactive } else { e }));
        if valid {
            spending.inputs = consumed.into();
            spending.collateral = NonEmptySet::from_vec(vec![input(oldest_hash, 4)]);
        } else {
            spending.inputs = vec![input(oldest_hash, 4)].into();
            spending.collateral = NonEmptySet::from_vec(consumed);
        }
        let spending_hash = spending.compute_hash().to_string();
        let (_, current) = make_conway_block_with_txs_at(
            200_010,
            11,
            None,
            vec![(same_block, true), (spending, valid)],
            None,
        );

        // tagged as the roll tags them: dependency reads follow the tags
        archive_indexed(&*domain, &[&older, &current]);

        let expected: Vec<_> = addresses[..if valid { 6 } else { 5 }]
            .iter()
            .map(|address| Address::from_bytes(address).unwrap().to_string())
            .collect();
        let chain = domain.get_chain_summary().unwrap();
        let mut consumed = tagged_deps(&account);
        for order in [Order::Asc, Order::Desc] {
            let pagination = Pagination {
                order,
                from: Some(crate::pagination::PaginationNumberAndIndex {
                    number: 11,
                    index: Some(1),
                }),
                ..Default::default()
            };
            let rows = find_account_txs_in_block(
                &domain,
                &mut consumed,
                &account,
                &chain,
                &pagination,
                &current,
            )
            .await
            .unwrap();
            assert!(rows
                .iter()
                .all(|row| row.tx_hash == spending_hash && row.tx_index == 1));
            let actual: Vec<_> = rows.into_iter().map(|row| row.address).collect();
            let mut expected = expected.clone();
            if matches!(order, Order::Desc) {
                expected.reverse();
            }
            assert_eq!(actual, expected, "order={order:?}, valid={valid}");
            // read once for both orders; the hash no block holds is located,
            // never read
            assert_eq!(deps(&consumed).fetches(), 3);
        }

        // the walk passes both blocks itself and answers the same order;
        // repeated, because a tie between two positions would fall to the
        // order of a hash map
        let walk = Pagination::default();
        for _ in 0..16 {
            let mut walked = ConsumedOutputs::new(&account, &walk);
            assert!(matches!(walked, ConsumedOutputs::Walked(_)));
            let mut rows = vec![];
            for block in [&older, &current] {
                rows.extend(
                    find_account_txs_in_block(&domain, &mut walked, &account, &chain, &walk, block)
                        .await
                        .unwrap(),
                );
            }
            let actual: Vec<_> = rows
                .into_iter()
                .filter(|row| row.tx_hash == spending_hash)
                .map(|row| row.address)
                .collect();
            assert_eq!(actual, expected, "walk, valid={valid}");
        }
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_orders_addresses_by_output_position() {
        assert_output_position_order(true).await;
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_orders_only_consumed_and_produced_collateral() {
        assert_output_position_order(false).await;
    }

    /// Blocks past the synthetic chain's tip where the account's outputs are
    /// spent in a later block and in the same block, by valid txs and through
    /// the collateral of phase-2-invalid ones, beside a block of outputs the
    /// account never owns.
    struct SpendingChain {
        app: TestApp,
        account: Vec<u8>,
        addresses: Vec<String>,
        heights: [u64; 4],
        /// The third block, which spends the account's outputs.
        spending: RawBlock,
        /// The tx of the untagged block, which the third block also spends.
        foreign: TxHash,
        hashes: HashMap<&'static str, String>,
    }

    impl SpendingChain {
        async fn new() -> Self {
            let app = TestApp::new();
            let domain = app.facade();
            let account = Address::from_bech32(&app.vectors().stake_address)
                .unwrap()
                .to_vec();
            let tip = app.tip_height().await;
            let tip_slot = domain.get_tip_slot().unwrap();
            let heights = [tip + 1, tip + 2, tip + 3, tip + 4];
            let slot = |n: u64| -> BlockSlot { tip_slot + 1_000 * n };

            let owned: Vec<_> = (0xc0..0xc6)
                .map(|payment| {
                    stake_address_accounts::base(&stake_address_accounts::primary(), payment)
                })
                .collect();
            let [a, b, c, d, e, f] = owned.as_slice() else {
                unreachable!()
            };
            let foreign = stake_address_accounts::base(&stake_address_accounts::other(), 0xc9);

            let paid = tx_body(&[a.clone(), a.clone(), b.clone(), foreign.clone()]);
            let paid_hash = paid.compute_hash();
            let mut refunded = tx_body(std::slice::from_ref(a));
            refunded.collateral_return = Some(output(c));
            let refunded_hash = refunded.compute_hash();
            let (_, first) = make_conway_block_with_txs_at(
                slot(1),
                heights[0],
                None,
                vec![(paid, true), (refunded, false)],
                None,
            );

            let unowned = tx_body(&[foreign.clone(), foreign.clone()]);
            let unowned_hash = unowned.compute_hash();
            let (_, second) = make_conway_block_with_txs_at(
                slot(2),
                heights[1],
                None,
                vec![(unowned, true)],
                None,
            );

            let same_block = tx_body(std::slice::from_ref(d));
            let same_block_hash = same_block.compute_hash();
            let mut spend = tx_body(&[e.clone(), foreign.clone()]);
            spend.inputs = vec![
                input(same_block_hash, 0),
                input(paid_hash, 1),
                input(refunded_hash, 1),
                input(unowned_hash, 0),
                input([0xff; 32].into(), 0),
            ]
            .into();
            spend.collateral = NonEmptySet::from_vec(vec![input(paid_hash, 2)]);
            let spend_hash = spend.compute_hash();
            let mut fail = tx_body(std::slice::from_ref(a));
            fail.inputs = vec![input(paid_hash, 0)].into();
            fail.collateral =
                NonEmptySet::from_vec(vec![input(paid_hash, 2), input(unowned_hash, 1)]);
            fail.collateral_return = Some(output(f));
            let fail_hash = fail.compute_hash();
            let (_, spending) = make_conway_block_with_txs_at(
                slot(3),
                heights[2],
                None,
                vec![(same_block, true), (spend, true), (fail, false)],
                None,
            );

            // a block the account is tagged in only through what it spends
            let mut later = tx_body(std::slice::from_ref(&foreign));
            later.inputs = vec![
                input(spend_hash, 0),
                input(fail_hash, 1),
                input(paid_hash, 0),
            ]
            .into();
            let later_hash = later.compute_hash();
            let (_, fourth) =
                make_conway_block_with_txs_at(slot(4), heights[3], None, vec![(later, true)], None);

            archive_indexed(&*domain, &[&first, &second, &spending, &fourth]);

            let addresses = owned
                .iter()
                .map(|address| Address::from_bytes(address).unwrap().to_string())
                .collect();
            let hashes = [
                ("paid", paid_hash),
                ("refunded", refunded_hash),
                ("same_block", same_block_hash),
                ("spend", spend_hash),
                ("fail", fail_hash),
                ("later", later_hash),
            ]
            .into_iter()
            .map(|(name, hash)| (name, hash.to_string()))
            .collect();

            Self {
                app,
                account,
                addresses,
                heights,
                spending,
                foreign: unowned_hash,
                hashes,
            }
        }

        /// Every row the route answers for `query`, page after page.
        async fn rows(&self, query: &str) -> Vec<AccountTransactionsContentInner> {
            let stake_address = self.app.vectors().stake_address.as_str();
            let mut rows = vec![];
            for page in 1.. {
                let path =
                    format!("/accounts/{stake_address}/transactions?count=100&page={page}&{query}");
                let (status, bytes) = self.app.get_bytes(&path).await;
                assert_eq!(status, StatusCode::OK, "{query}");
                let page: Vec<AccountTransactionsContentInner> =
                    serde_json::from_slice(&bytes).unwrap();
                let last = page.len() < 100;
                rows.extend(page);
                if last {
                    return rows;
                }
            }
            unreachable!()
        }

        /// The addresses of the rows of the tx named `name`.
        fn addresses_of(
            &self,
            rows: &[AccountTransactionsContentInner],
            name: &str,
        ) -> Vec<String> {
            rows.iter()
                .filter(|row| row.tx_hash == self.hashes[name])
                .map(|row| row.address.clone())
                .collect()
        }
    }

    /// `height` or `height:index`, as the `from` and `to` parameters take it.
    type Bound = (u64, Option<usize>);

    fn bound_param(name: &str, bound: Option<Bound>) -> String {
        match bound {
            None => String::new(),
            Some((height, None)) => format!("&{name}={height}"),
            Some((height, Some(index))) => format!("&{name}={height}:{index}"),
        }
    }

    fn within(
        row: &AccountTransactionsContentInner,
        from: Option<Bound>,
        to: Option<Bound>,
    ) -> bool {
        let at = (row.block_height as u64, row.tx_index as usize);
        let after_from = from.is_none_or(|(height, index)| at >= (height, index.unwrap_or(0)));
        let before_to = to.is_none_or(|(height, index)| match index {
            Some(index) => at <= (height, index),
            None => at.0 <= height,
        });
        after_from && before_to
    }

    /// The walk from slot 0 resolves the account's inputs from the outputs it
    /// has passed; every other request reads the dependency txs in blocks
    /// tagged with the account. Both answer the same rows, in every shape.
    #[tokio::test]
    async fn accounts_by_stake_transactions_walk_and_tagged_reads_agree() {
        let chain = SpendingChain::new().await;
        let [first, _, third, last] = chain.heights;
        let addresses: Vec<&str> = chain.addresses.iter().map(String::as_str).collect();
        let [a, b, c, d, e, f] = addresses[..] else {
            unreachable!()
        };

        // `from=0` lies below the history: the same blocks, read by tags
        let walked = chain.rows(&format!("order=asc&to={last}")).await;
        let tagged = chain.rows(&format!("order=asc&from=0&to={last}")).await;
        assert_eq!(walked, tagged);
        let mut desc = chain.rows(&format!("order=desc&to={last}")).await;
        desc.reverse();
        assert_eq!(desc, walked);

        assert_eq!(chain.addresses_of(&walked, "paid"), [a, b]);
        assert_eq!(chain.addresses_of(&walked, "refunded"), [c]);
        assert_eq!(chain.addresses_of(&walked, "same_block"), [d]);
        assert_eq!(chain.addresses_of(&walked, "spend"), [a, c, d, e]);
        assert_eq!(chain.addresses_of(&walked, "fail"), [b, f]);
        assert_eq!(chain.addresses_of(&walked, "later"), [a, e, f]);

        let bounds: [(Option<Bound>, Option<Bound>); 7] = [
            (None, Some((third, Some(1)))),
            (None, Some((third, Some(0)))),
            (Some((third, Some(1))), Some((last, None))),
            (Some((third, Some(2))), Some((last, None))),
            (Some((first, None)), Some((third, Some(1)))),
            (Some((third, Some(1))), Some((third, Some(1)))),
            (Some((first, Some(1))), Some((last, Some(0)))),
        ];
        for (from, to) in bounds {
            let range = format!("{}{}", bound_param("from", from), bound_param("to", to));
            let mut expected: Vec<_> = walked
                .iter()
                .filter(|row| within(row, from, to))
                .cloned()
                .collect();
            assert!(!expected.is_empty(), "{range}");
            assert_eq!(
                chain.rows(&format!("order=asc{range}")).await,
                expected,
                "{range}"
            );
            expected.reverse();
            assert_eq!(
                chain.rows(&format!("order=desc{range}")).await,
                expected,
                "{range}"
            );
        }
    }

    /// A dependency tx in a block the account is not tagged in produced none
    /// of its outputs: it is recorded as a miss and never read.
    #[tokio::test]
    async fn accounts_by_stake_transactions_never_read_a_dependency_in_an_untagged_block() {
        let chain = SpendingChain::new().await;
        let domain = chain.app.facade();
        let summary = domain.get_chain_summary().unwrap();
        let pagination = Pagination {
            order: Order::Desc,
            ..Default::default()
        };

        let mut tagged = tagged_deps(&chain.account);
        let rows = find_account_txs_in_block(
            &domain,
            &mut tagged,
            &chain.account,
            &summary,
            &pagination,
            &chain.spending,
        )
        .await
        .unwrap();

        // the same block, the first one and the unknown hash are located; the
        // untagged block's tx and the unknown hash are skipped
        let deps = deps(&tagged);
        assert_eq!(deps.fetches(), 3);
        assert_eq!(deps.skips(), 2);
        assert!(deps.held(&[chain.foreign])[&chain.foreign].is_none());

        let mut unfiltered = ConsumedOutputs::Deps(InputDeps::default());
        let expected = find_account_txs_in_block(
            &domain,
            &mut unfiltered,
            &chain.account,
            &summary,
            &pagination,
            &chain.spending,
        )
        .await
        .unwrap();
        assert_eq!(rows, expected);
        assert_eq!(super::tests::deps(&unfiltered).fetches(), 5);

        // the consumer the route builds for this request filters the same way
        let mut routed = ConsumedOutputs::new(&chain.account, &pagination);
        let routed_rows = find_account_txs_in_block(
            &domain,
            &mut routed,
            &chain.account,
            &summary,
            &pagination,
            &chain.spending,
        )
        .await
        .unwrap();
        assert_eq!(routed_rows, expected);
        let routed = super::tests::deps(&routed);
        assert_eq!((routed.fetches(), routed.skips()), (3, 2));
    }

    /// The route walks only `asc` with no `from`; every other shape reads the
    /// dependency txs in blocks tagged with the account.
    #[test]
    fn accounts_by_stake_transactions_walk_only_asc_without_from() {
        let from = || {
            Some(crate::pagination::PaginationNumberAndIndex {
                number: 1,
                index: None,
            })
        };
        for (order, from, walks) in [
            (Order::Asc, None, true),
            (Order::Asc, from(), false),
            (Order::Desc, None, false),
            (Order::Desc, from(), false),
        ] {
            let pagination = Pagination {
                order,
                from,
                ..Default::default()
            };
            let consumed = ConsumedOutputs::new(b"account", &pagination);
            assert_eq!(
                matches!(consumed, ConsumedOutputs::Walked(_)),
                walks,
                "order={order:?}, from={:?}",
                pagination.from.is_some()
            );
        }
    }

    /// Once more than seven in ten of the checked dependency txs turn out to be
    /// tagged, the request stops checking and reads every dependency; at or
    /// below that share it keeps skipping.
    #[tokio::test]
    async fn accounts_by_stake_transactions_stop_checking_tags_when_most_are_kept() {
        let app = TestApp::new();
        let domain = app.facade();
        let account = Address::from_bech32(&app.vectors().stake_address)
            .unwrap()
            .to_vec();
        let tip = app.tip_height().await;
        let tip_slot = domain.get_tip_slot().unwrap();
        let owned = stake_address_accounts::base(&stake_address_accounts::primary(), 0xd0);
        let foreign = stake_address_accounts::base(&stake_address_accounts::other(), 0xd1);

        let sources: Vec<_> = (0..180u64)
            .map(|fee| {
                let mut body = tx_body(std::slice::from_ref(&owned));
                body.fee += fee;
                (body, true)
            })
            .collect();
        let owned_hashes: Vec<TxHash> = sources.iter().map(|(tx, _)| tx.compute_hash()).collect();
        let unowned = tx_body(std::slice::from_ref(&foreign));
        let unowned_hash = unowned.compute_hash();
        let (_, tagged_block) =
            make_conway_block_with_txs_at(tip_slot + 1_000, tip + 1, None, sources, None);
        let (_, untagged_block) = make_conway_block_with_txs_at(
            tip_slot + 2_000,
            tip + 2,
            None,
            vec![(unowned, true)],
            None,
        );
        archive_indexed(&*domain, &[&tagged_block, &untagged_block]);

        let unknown = |count: usize| -> Vec<TxHash> {
            (0..count as u32)
                .map(|i| {
                    let mut bytes = [0xee; 32];
                    bytes[..4].copy_from_slice(&i.to_be_bytes());
                    TxHash::from(bytes)
                })
                .collect()
        };
        let filtered =
            || InputDeps::default().with_tag_filter(archive_dimensions::STAKE, account.clone());

        // 180 of 256 kept: more than seven in ten, so the next batch is read
        let mut deps = filtered();
        let checked: Vec<_> = owned_hashes.iter().copied().chain(unknown(76)).collect();
        deps.fetch(&domain, checked).await.unwrap();
        assert_eq!((deps.fetches(), deps.skips()), (180, 76));
        deps.fetch(&domain, vec![unowned_hash]).await.unwrap();
        assert_eq!((deps.fetches(), deps.skips()), (181, 76));
        assert!(deps.held(&[unowned_hash])[&unowned_hash].is_some());

        // 179 of 256 kept: the filter keeps checking
        let mut deps = filtered();
        let checked: Vec<_> = owned_hashes[..179]
            .iter()
            .copied()
            .chain(unknown(77))
            .collect();
        deps.fetch(&domain, checked).await.unwrap();
        assert_eq!((deps.fetches(), deps.skips()), (179, 77));
        deps.fetch(&domain, vec![unowned_hash]).await.unwrap();
        assert_eq!((deps.fetches(), deps.skips()), (179, 78));

        // below the sample size the filter keeps checking, whatever it kept
        let mut deps = filtered();
        deps.fetch(&domain, owned_hashes[..100].to_vec())
            .await
            .unwrap();
        deps.fetch(&domain, vec![unowned_hash]).await.unwrap();
        assert_eq!((deps.fetches(), deps.skips()), (100, 1));
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_happy_path() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/transactions?page=1");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let items: Vec<AccountTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse account transactions");
        assert!(!items.is_empty());
        for item in &items {
            assert!(!item.address.is_empty());
        }
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_slot_constrained() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let block = app.vectors().blocks.first().expect("missing block vectors");
        let path = format!(
            "/accounts/{stake_address}/transactions?from={}&to={}",
            block.block_number, block.block_number
        );
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let items: Vec<AccountTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse account transactions");
        for item in items {
            assert!(block.tx_hashes.contains(&item.tx_hash));
        }
    }

    /// A height past the tip: `from` there is an empty page, `to` there reads
    /// to the tip; `from` and `to` at the tip still hold the tip's block.
    #[tokio::test]
    async fn accounts_by_stake_transactions_bounds_past_tip() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let tip = app.tip_height().await;
        let get = |query: String| {
            let app = &app;
            async move {
                let path = format!("/accounts/{stake_address}/transactions?{query}");
                let (status, bytes) = app.get_bytes(&path).await;
                assert_eq!(status, StatusCode::OK, "{query}");
                serde_json::from_slice::<Vec<AccountTransactionsContentInner>>(&bytes)
                    .expect("failed to parse account transactions")
            }
        };

        for order in ["asc", "desc"] {
            assert!(get(format!("from=99999999&order={order}")).await.is_empty());
            assert!(get(format!("from={}&order={order}", tip + 1))
                .await
                .is_empty());
            assert_eq!(
                get(format!("to=99999999&count=2&order={order}")).await,
                get(format!("count=2&order={order}")).await
            );
        }

        let at_tip = get(format!("from={tip}&to={tip}")).await;
        assert!(!at_tip.is_empty(), "the account has txs in the tip block");
        assert!(at_tip.iter().all(|x| x.block_height as u64 == tip));
        assert_eq!(get(format!("from={tip}")).await, at_tip);
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_paginated() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let path_page_1 = format!("/accounts/{stake_address}/transactions?page=1&count=2");
        let path_page_2 = format!("/accounts/{stake_address}/transactions?page=2&count=2");

        let (status_1, bytes_1) = app.get_bytes(&path_page_1).await;
        let (status_2, bytes_2) = app.get_bytes(&path_page_2).await;

        assert_eq!(status_1, StatusCode::OK);
        assert_eq!(status_2, StatusCode::OK);

        let page_1: Vec<AccountTransactionsContentInner> =
            serde_json::from_slice(&bytes_1).expect("failed to parse transactions page 1");
        let page_2: Vec<AccountTransactionsContentInner> =
            serde_json::from_slice(&bytes_2).expect("failed to parse transactions page 2");

        let key = |x: &AccountTransactionsContentInner| (x.tx_hash.clone(), x.address.clone());
        let page_1_keys: std::collections::HashSet<_> = page_1.iter().map(key).collect();
        let page_2_keys: std::collections::HashSet<_> = page_2.iter().map(key).collect();
        assert!(page_1_keys.is_disjoint(&page_2_keys));
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_order_asc() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/transactions?order=asc&count=5");
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let asc: Vec<AccountTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse transactions asc");
        if asc.is_empty() {
            return;
        }
        let asc_pos: Vec<_> = asc.iter().map(|x| (x.block_height, x.tx_index)).collect();
        assert!(asc_pos.windows(2).all(|w| w[0] <= w[1]));
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_order_desc() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/transactions?order=desc&count=5");
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let desc: Vec<AccountTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse transactions desc");
        if desc.is_empty() {
            return;
        }
        let desc_pos: Vec<_> = desc.iter().map(|x| (x.block_height, x.tx_index)).collect();
        assert!(desc_pos.windows(2).all(|w| w[0] >= w[1]));
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_bad_request() {
        let app = TestApp::new();
        let path = format!("/accounts/{}/transactions", invalid_stake_address());
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_not_found() {
        let app = TestApp::new();
        let path = format!("/accounts/{}/transactions", missing_stake_address());
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/transactions");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    #[tokio::test]
    async fn accounts_by_stake_transactions_walk_tracks_sub_tx_outputs() {
        use dolos_core::indexes::{ArchiveIndexDelta, Tag};
        use dolos_testing::blocks::make_dijkstra_block_with_raw_txs;
        use pallas::{
            codec::{
                minicbor,
                utils::{MaybeIndefArray, Nullable},
            },
            ledger::primitives::dijkstra,
        };

        let app = TestApp::new();
        let domain = app.facade();
        let account = Address::from_bech32(&app.vectors().stake_address)
            .unwrap()
            .to_vec();
        let stake_address = app.vectors().stake_address.as_str();
        let owned = stake_address_accounts::base(&stake_address_accounts::primary(), 0xe1);
        let owned_str = Address::from_bytes(&owned).unwrap().to_string();
        let foreign = stake_address_accounts::base(&stake_address_accounts::other(), 0xe2);
        let tip = app.tip_height().await;
        let tip_slot = domain.get_tip_slot().unwrap();

        let empty_witness = || dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: None,
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: None,
        };

        let dijkstra_out = |addr: &[u8]| -> dijkstra::TransactionOutput<'static> {
            dijkstra::TransactionOutput::PostAlonzo(KeepRaw::from(
                dijkstra::PostAlonzoTransactionOutput {
                    address: addr.to_vec().into(),
                    value: dijkstra::Value::Coin(1_000_000),
                    datum_option: None,
                    script_ref: None,
                },
            ))
        };

        let sub_with_output = |addr: &[u8], input_seed: u8| -> dijkstra::SubTransaction<'static> {
            let body = dijkstra::SubTransactionBody {
                inputs: dijkstra::Set::from(vec![TransactionInput {
                    transaction_id: [input_seed; 32].into(),
                    index: 0,
                }]),
                outputs: MaybeIndefArray::Def(vec![dijkstra_out(addr)]),
                ttl: None,
                certificates: None,
                withdrawals: None,
                auxiliary_data_hash: None,
                validity_interval_start: None,
                mint: None,
                script_data_hash: None,
                guards: None,
                network_id: None,
                reference_inputs: None,
                voting_procedures: None,
                proposal_procedures: None,
                treasury_value: None,
                donation: None,
                required_top_level_guards: None,
                direct_deposits: None,
                account_balance_intervals: None,
            };
            dijkstra::SubTransaction {
                sub_transaction_body: KeepRaw::from(body),
                transaction_witness_set: KeepRaw::from(empty_witness()),
                auxiliary_data: Nullable::Null,
            }
        };

        let make_block = |slot: u64,
                          height: u64,
                          inputs: Vec<TransactionInput>,
                          outputs: Vec<dijkstra::TransactionOutput<'static>>,
                          subs: Option<Vec<dijkstra::SubTransaction<'static>>>,
                          success: bool| {
            let body = dijkstra::TransactionBody {
                inputs: dijkstra::Set::from(inputs),
                outputs: MaybeIndefArray::Def(outputs),
                fee: 200_000,
                ttl: None,
                certificates: None,
                withdrawals: None,
                auxiliary_data_hash: None,
                validity_interval_start: None,
                mint: None,
                script_data_hash: None,
                collateral: None,
                guards: None,
                network_id: None,
                collateral_return: None,
                total_collateral: None,
                reference_inputs: None,
                voting_procedures: None,
                proposal_procedures: None,
                treasury_value: None,
                donation: None,
                sub_transactions: subs.and_then(dijkstra::NonEmptySet::from_vec),
                required_top_level_guards: None,
                direct_deposits: None,
                account_balance_intervals: None,
                starting_account_balance_intervals: None,
            };
            let tx = dijkstra::BlockTransaction {
                transaction_body: KeepRaw::from(body),
                transaction_witness_set: KeepRaw::from(empty_witness()),
                auxiliary_data: Nullable::Null,
                success,
            };
            let raw_tx = minicbor::to_vec(&tx).unwrap();
            make_dijkstra_block_with_raw_txs(slot, height, None, &[&raw_tx], false, None)
        };

        // Block 1: valid parent pays only to foreign address; its child pays to
        // `account`.
        let (point1, raw1) = make_block(
            tip_slot + 1_000,
            tip + 1,
            vec![input([0x10; 32].into(), 0)],
            vec![dijkstra_out(&foreign)],
            Some(vec![sub_with_output(&owned, 0x11)]),
            true,
        );
        let block1 = MultiEraBlock::decode(&raw1).unwrap();
        let parent1_hash = block1.txs()[0].hash();
        let child1_hash = block1.txs()[0].sub_transactions()[0].hash();

        // Block 2: invalid parent carries a child paying to `account`.
        let (point2, raw2) = make_block(
            tip_slot + 2_000,
            tip + 2,
            vec![input([0x20; 32].into(), 0)],
            vec![dijkstra_out(&foreign)],
            Some(vec![sub_with_output(&owned, 0x21)]),
            false,
        );
        let block2 = MultiEraBlock::decode(&raw2).unwrap();
        let parent2_hash = block2.txs()[0].hash();
        let child2_hash = block2.txs()[0].sub_transactions()[0].hash();

        // Block 3: top-level spender consumes valid child1 output and invalid child2
        // output; pays only to foreign address.
        let (point3, raw3) = make_block(
            tip_slot + 3_000,
            tip + 3,
            vec![input(child1_hash, 0), input(child2_hash, 0)],
            vec![dijkstra_out(&foreign)],
            None,
            true,
        );
        let block3 = MultiEraBlock::decode(&raw3).unwrap();
        let spender_hash = block3.txs()[0].hash();

        // Block 4: top-level tx referencing only invalid child2 output must not match.
        let (point4, raw4) = make_block(
            tip_slot + 4_000,
            tip + 4,
            vec![input(child2_hash, 0)],
            vec![dijkstra_out(&foreign)],
            None,
            true,
        );
        let block4 = MultiEraBlock::decode(&raw4).unwrap();
        let invalid_ref_hash = block4.txs()[0].hash();

        let writer = domain.archive().start_writer().unwrap();
        for (point, raw) in [
            (&point1, &raw1),
            (&point2, &raw2),
            (&point3, &raw3),
            (&point4, &raw4),
        ] {
            writer.apply(point, raw).unwrap();
        }
        let stake_tag = Tag::new(archive_dimensions::STAKE, account.clone());
        let deltas = vec![
            ArchiveIndexDelta {
                slot: block1.slot(),
                block_hash: block1.hash().to_vec(),
                block_number: Some(block1.number()),
                tx_hashes: vec![parent1_hash.to_vec(), child1_hash.to_vec()],
                tags: vec![stake_tag.clone()],
            },
            ArchiveIndexDelta {
                slot: block2.slot(),
                block_hash: block2.hash().to_vec(),
                block_number: Some(block2.number()),
                tx_hashes: vec![parent2_hash.to_vec(), child2_hash.to_vec()],
                tags: vec![stake_tag.clone()],
            },
            ArchiveIndexDelta {
                slot: block3.slot(),
                block_hash: block3.hash().to_vec(),
                block_number: Some(block3.number()),
                tx_hashes: vec![spender_hash.to_vec()],
                tags: vec![stake_tag.clone()],
            },
            ArchiveIndexDelta {
                slot: block4.slot(),
                block_hash: block4.hash().to_vec(),
                block_number: Some(block4.number()),
                tx_hashes: vec![invalid_ref_hash.to_vec()],
                tags: vec![stake_tag],
            },
        ];
        writer.apply_index(&deltas).unwrap();
        writer.commit().unwrap();

        let fetch = |query: String| {
            let app = &app;
            async move {
                let path = format!("/accounts/{stake_address}/transactions?count=100&{query}");
                let (status, bytes) = app.get_bytes(&path).await;
                assert_eq!(status, StatusCode::OK, "{query}");
                serde_json::from_slice::<Vec<AccountTransactionsContentInner>>(&bytes).unwrap()
            }
        };

        let last = block4.number();
        let walked = fetch(format!("order=asc&to={last}")).await;
        let tagged = fetch(format!("order=asc&from=0&to={last}")).await;
        let mut desc = fetch(format!("order=desc&to={last}")).await;
        desc.reverse();

        assert_eq!(walked, tagged);
        assert_eq!(desc, walked);

        let spender_rows: Vec<_> = walked
            .iter()
            .filter(|row| row.tx_hash == spender_hash.to_string())
            .collect();
        assert_eq!(spender_rows.len(), 1);
        assert_eq!(spender_rows[0].address, owned_str);

        for excluded in [
            parent1_hash,
            child1_hash,
            parent2_hash,
            child2_hash,
            invalid_ref_hash,
        ] {
            assert!(
                walked.iter().all(|row| row.tx_hash != excluded.to_string()),
                "unexpected row for {excluded}"
            );
        }
    }
}
