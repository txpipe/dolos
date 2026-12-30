use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use dolos_cardano::{indexes::utxo_dimensions, network_from_genesis, pallas_extras};
use dolos_core::async_query::BlockMetaResolver;
use dolos_core::{
    ArchiveStore as _, AsyncQueryFacade, Domain, EraCbor, StateStore as _, Tag, TagDimension,
    TxoRef, UtxoSet,
};
use pallas::codec::minicbor;
use pallas::crypto::hash::Hash;
use pallas::ledger::{
    addresses::{Address, StakeAddress},
    primitives::{conway::DatumOption, StakeCredential},
    traverse::{Era, MultiEraOutput, MultiEraScriptRef, MultiEraValue, OriginalHash},
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};

use crate::{bad_request, heavy_scan_limit, patterns, Facade};

use window::{Budget, SlotWindow};

mod window;

#[cfg(test)]
mod filter_tests;
#[cfg(test)]
mod limit_tests;
#[cfg(test)]
mod window_tests;

/// UTxO refs read, decoded and filtered per blocking task. A heavy match
/// releases its permit between chunks, and a dropped one stops at the next
/// chunk.
const MATCH_CHUNK: usize = 1024;

pub async fn by_pattern<D: Domain>(
    State(facade): State<Facade<D>>,
    Path(pattern): Path<String>,
    Query(query): Query<MatchesQuery>,
) -> Response {
    let filters = match MatchesFilters::try_from_query(query, &facade).await {
        Ok(filters) => filters,
        Err(err) => return err.into_response(),
    };

    let parsed = match patterns::Pattern::parse(&pattern) {
        Ok(parsed) => parsed,
        Err(err) => return bad_request(err.to_string()),
    };

    // Output references are point lookups; every other pattern scans.
    let heavy = matches!(
        parsed,
        patterns::Pattern::Address(_) | patterns::Pattern::Asset(_)
    );

    if !heavy {
        return respond(&facade, parsed, filters).await;
    }

    match facade.query_limiter().admit_heavy().await {
        Some(admission) => admission.scope(respond(&facade, parsed, filters)).await,
        None => heavy_scan_limit(),
    }
}

async fn respond<D: Domain>(
    facade: &Facade<D>,
    parsed: patterns::Pattern,
    filters: MatchesFilters,
) -> Response {
    let query = facade.query();
    let window = SlotWindow::new(filters.created_after, filters.created_before);
    let limit = facade.config.max_match_items();
    let refs = match parsed {
        patterns::Pattern::OutputRef(pattern) => {
            refs_for_output_ref_pattern(facade, &pattern).await
        }
        patterns::Pattern::Any => return bad_request("wildcard patterns are not supported"),
        pattern => {
            let filter_side = match filter_side(&filters) {
                Ok(side) => side,
                Err(err) => return err.into_response(),
            };
            blocking(&query, move |domain| {
                let (pattern_sides, filter) = pattern_sides(&domain, &pattern)?;
                // The filter's side first: it is usually the narrowest.
                let mut sides: Vec<Side> = filter_side.into_iter().collect();
                for side in pattern_sides {
                    if !sides.contains(&side) {
                        sides.push(side);
                    }
                }
                Ok((match_refs(&domain, &sides, window, limit)?, filter))
            })
            .await
        }
    };

    let (refs, filter) = match refs {
        Ok(result) => result,
        Err(MatchError::OverLimit(limit)) => return over_limit(facade, limit),
        Err(err) => return err.into_response(),
    };

    let matches = match build_matches(facade, refs, filter, filters.resolve_hashes).await {
        Ok(matches) => matches,
        Err(err) => return err.into_response(),
    };

    let mut matches = apply_filters(matches, &filters);
    sort_matches(&mut matches, filters.order);

    Json(matches).into_response()
}

/// Refuses a match whose index walk found more than `limit` entries.
fn over_limit<D: Domain>(facade: &Facade<D>, limit: u64) -> Response {
    tracing::info!(
        target: "dolos::minikupo",
        limit,
        "match refused: its pattern matches more outputs than max_match_items"
    );
    facade.metrics.refused_match();

    bad_request(over_limit_hint(limit))
}

fn over_limit_hint(limit: u64) -> String {
    format!(
        "This pattern matches more than {limit} outputs, this node's limit. Narrow it with \
         created_after and created_before (slot windows), or use a more specific pattern."
    )
}

#[derive(Debug)]
enum MatchError {
    BadRequest(String),
    /// The index walk found more entries than this limit, `max_match_items`.
    OverLimit(u64),
    Internal,
}

impl MatchError {
    fn into_response(self) -> Response {
        match self {
            MatchError::BadRequest(hint) => bad_request(hint),
            MatchError::OverLimit(limit) => bad_request(over_limit_hint(limit)),
            MatchError::Internal => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    }
}

/// Run `f` on the blocking pool under the domain's query limiter, so a store
/// read never occupies an async worker.
async fn blocking<D, T, F>(query: &AsyncQueryFacade<D>, f: F) -> Result<T, MatchError>
where
    D: Domain,
    T: Send + 'static,
    F: FnOnce(D) -> Result<T, MatchError> + Send + 'static,
{
    query
        .run_blocking(move |domain| Ok(f(domain)))
        .await
        .map_err(|_| MatchError::Internal)?
}

#[derive(Serialize)]
struct MatchResponse {
    transaction_index: u32,
    transaction_id: String,
    output_index: u32,
    address: String,
    value: ValueResponse,
    datum_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    datum: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    datum_type: Option<String>,
    script_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    script: Option<serde_json::Value>,
    created_at: PointResponse,
    spent_at: Option<serde_json::Value>,
}

#[derive(Debug, PartialEq, Serialize)]
struct ValueResponse {
    coins: u64,
    assets: HashMap<String, u64>,
}

#[derive(Serialize)]
struct PointResponse {
    slot_no: u64,
    header_hash: String,
}

#[derive(Default, Debug, Deserialize)]
pub(crate) struct MatchesQuery {
    resolve_hashes: Option<String>,
    spent: Option<String>,
    unspent: Option<String>,
    order: Option<String>,
    created_after: Option<String>,
    created_before: Option<String>,
    spent_after: Option<String>,
    spent_before: Option<String>,
    policy_id: Option<String>,
    asset_name: Option<String>,
    transaction_id: Option<String>,
    output_index: Option<String>,
}

#[derive(Clone, Copy, Debug, Default)]
enum MatchOrder {
    #[default]
    MostRecentFirst,
    OldestFirst,
}

#[derive(Debug, Default)]
struct MatchesFilters {
    order: MatchOrder,
    created_after: Option<u64>,
    created_before: Option<u64>,
    policy_id: Option<String>,
    asset_name: Option<String>,
    transaction_id: Option<String>,
    output_index: Option<u32>,
    resolve_hashes: bool,
}

impl MatchesFilters {
    async fn try_from_query<D: Domain>(
        query: MatchesQuery,
        facade: &Facade<D>,
    ) -> Result<Self, MatchError> {
        let resolve_hashes = query.resolve_hashes.is_some();
        let _ = query.unspent;
        if query.spent.is_some() || query.spent_after.is_some() || query.spent_before.is_some() {
            return Err(MatchError::BadRequest(spent_hint()));
        }

        if query.asset_name.is_some() && query.policy_id.is_none() {
            return Err(MatchError::BadRequest(policy_asset_hint()));
        }

        if query.output_index.is_some() && query.transaction_id.is_none() {
            return Err(MatchError::BadRequest(tx_output_hint()));
        }

        let order = match query.order.as_deref() {
            None | Some("most_recent_first") => MatchOrder::MostRecentFirst,
            Some("oldest_first") => MatchOrder::OldestFirst,
            Some(_) => return Err(MatchError::BadRequest(order_hint())),
        };

        let created_after = match query.created_after.as_deref() {
            Some(value) => Some(parse_slot_or_point(value, facade).await?),
            None => None,
        };

        let created_before = match query.created_before.as_deref() {
            Some(value) => Some(parse_slot_or_point(value, facade).await?),
            None => None,
        };

        let policy_id = match query.policy_id.as_deref() {
            Some(value) => Some(parse_policy_id(value)?),
            None => None,
        };

        let asset_name = match query.asset_name.as_deref() {
            Some(value) => Some(parse_asset_name(value)?),
            None => None,
        };

        let transaction_id = match query.transaction_id.as_deref() {
            Some(value) => Some(parse_transaction_id(value)?),
            None => None,
        };

        let output_index = match query.output_index.as_deref() {
            Some(value) => Some(
                value
                    .parse::<u32>()
                    .map_err(|_| MatchError::BadRequest(tx_output_hint()))?,
            ),
            None => None,
        };

        Ok(Self {
            order,
            created_after,
            created_before,
            policy_id,
            asset_name,
            transaction_id,
            output_index,
            resolve_hashes,
        })
    }
}

#[derive(Clone)]
struct AssetFilter {
    policy: Vec<u8>,
    name: Option<Vec<u8>>,
}

enum OutputFilter {
    None,
    Address(patterns::AddressPattern),
    Asset(AssetFilter),
}

/// The live refs of the tag `(dimension, key)`: the whole tag, or with a
/// `window` only the refs created inside it (and those with no creation
/// position, see [`window::refs_in_window`]). Each ref takes one from
/// `budget`, and finding more than it holds is [`MatchError::OverLimit`].
fn tag_refs<D: Domain>(
    domain: &D,
    dimension: TagDimension,
    key: &[u8],
    window: Option<SlotWindow>,
    budget: &mut Budget,
) -> Result<UtxoSet, MatchError> {
    let state = domain.state();

    let refs = match window {
        None if budget.unlimited() => state.utxos_by_tag(dimension, key),
        window => window::refs_in_window(state, dimension, key, window.unwrap_or_default(), budget),
    }
    .map_err(|_| MatchError::Internal)?;

    if budget.over() {
        return Err(MatchError::OverLimit(budget.limit()));
    }

    Ok(refs)
}

/// One index a match can be read from: its tags, walked under one budget (the
/// stake keys of one credential share it).
#[derive(Debug, PartialEq)]
struct Side(Vec<Tag>);

impl Side {
    fn tag(dimension: TagDimension, key: impl Into<Vec<u8>>) -> Self {
        Self(vec![Tag::new(dimension, key)])
    }
}

/// The sides of `pattern`'s index, and the filter that checks the pattern on
/// an output read from any side.
fn pattern_sides<D: Domain>(
    domain: &D,
    pattern: &patterns::Pattern,
) -> Result<(Vec<Side>, OutputFilter), MatchError> {
    match pattern {
        patterns::Pattern::Address(patterns::AddressPattern::Full(bytes)) => {
            let address = Address::from_bytes(bytes)
                .map_err(|_| MatchError::BadRequest("invalid address".to_string()))?;

            match address {
                Address::Stake(stake) => {
                    let filter = patterns::AddressPattern::Credentials {
                        payment: patterns::CredentialPattern::Any,
                        delegation: stake_credential_pattern(&stake),
                    };
                    Ok((
                        vec![Side::tag(utxo_dimensions::STAKE, stake.to_vec())],
                        OutputFilter::Address(filter),
                    ))
                }
                _ => Ok((
                    vec![Side::tag(utxo_dimensions::ADDRESS, bytes.clone())],
                    OutputFilter::Address(patterns::AddressPattern::Full(bytes.clone())),
                )),
            }
        }
        patterns::Pattern::Address(
            credentials @ patterns::AddressPattern::Credentials {
                payment,
                delegation,
            },
        ) => {
            let mut sides = Vec::new();
            if let Some(key) = credential_hash(payment) {
                sides.push(Side::tag(utxo_dimensions::PAYMENT, key));
            }
            if let Some(keys) = stake_keys_for_credential(domain, delegation)? {
                let tags = keys
                    .into_iter()
                    .map(|key| Tag::new(utxo_dimensions::STAKE, key))
                    .collect();
                sides.push(Side(tags));
            }
            if sides.is_empty() {
                return Err(MatchError::BadRequest(
                    "wildcard credential patterns are not supported yet".to_string(),
                ));
            }

            Ok((sides, OutputFilter::Address(credentials.clone())))
        }
        patterns::Pattern::Asset(asset) => {
            let policy = asset.policy().to_vec();
            let (side, name) = match asset.name() {
                patterns::AssetNamePattern::Any => {
                    (Side::tag(utxo_dimensions::POLICY, policy.clone()), None)
                }
                patterns::AssetNamePattern::Exact(name) => {
                    let mut subject = policy.clone();
                    subject.extend_from_slice(name);
                    (
                        Side::tag(utxo_dimensions::ASSET, subject),
                        Some(name.clone()),
                    )
                }
            };

            Ok((
                vec![side],
                OutputFilter::Asset(AssetFilter { policy, name }),
            ))
        }
        patterns::Pattern::OutputRef(_) | patterns::Pattern::Any => Err(MatchError::Internal),
    }
}

/// The side of the `policy_id` filter: its asset's tag with `asset_name`,
/// else its policy's.
fn filter_side(filters: &MatchesFilters) -> Result<Option<Side>, MatchError> {
    let Some(policy) = filters.policy_id.as_deref() else {
        return Ok(None);
    };
    let decode =
        |value: &str| hex::decode(value).map_err(|_| MatchError::BadRequest(policy_asset_hint()));

    let mut key = decode(policy)?;
    let side = match filters.asset_name.as_deref() {
        None => Side::tag(utxo_dimensions::POLICY, key),
        Some(name) => {
            key.extend(decode(name)?);
            Side::tag(utxo_dimensions::ASSET, key)
        }
    };

    Ok(Some(side))
}

/// The budget the sides of a match first race under; it doubles each round.
const FIRST_PROBE: u64 = 16;

/// The refs a match reads. The sides race in `window` under a budget that
/// starts at [`FIRST_PROBE`] and doubles, never past `limit`, until a round in
/// which one finishes; within a round the budget also shrinks to the smallest
/// side found. The sides that finish are intersected, and those past the
/// budget are left to the output filters. A lone side walks under `limit` at
/// once. Over the limit when no side finishes within it.
fn match_refs<D: Domain>(
    domain: &D,
    sides: &[Side],
    window: Option<SlotWindow>,
    limit: Option<u64>,
) -> Result<UtxoSet, MatchError> {
    let mut probe = FIRST_PROBE;

    loop {
        let round = match limit {
            _ if sides.len() < 2 => limit,
            Some(limit) => Some(limit.min(probe)),
            None => Some(probe),
        };
        let mut found: Option<UtxoSet> = None;
        let mut cap = round;

        for side in sides {
            let mut budget = Budget::new(cap);
            let Some(refs) = within(side_refs(domain, side, window, &mut budget))? else {
                continue;
            };

            let size = refs.len() as u64;
            cap = Some(cap.map_or(size, |cap| cap.min(size)));
            found = Some(match found {
                None => refs,
                Some(found) => found.intersection(&refs).cloned().collect(),
            });
        }

        if let Some(found) = found {
            return Ok(found);
        }
        if round == limit {
            return Err(MatchError::OverLimit(limit.unwrap_or_default()));
        }
        probe = probe.saturating_mul(2);
    }
}

fn side_refs<D: Domain>(
    domain: &D,
    side: &Side,
    window: Option<SlotWindow>,
    budget: &mut Budget,
) -> Result<UtxoSet, MatchError> {
    let mut refs = UtxoSet::new();
    for tag in &side.0 {
        refs.extend(tag_refs(domain, tag.dimension, &tag.key, window, budget)?);
    }

    Ok(refs)
}

async fn refs_for_output_ref_pattern<D: Domain>(
    facade: &Facade<D>,
    pattern: &patterns::OutputRefPattern,
) -> Result<(UtxoSet, OutputFilter), MatchError> {
    let tx_id = pattern.tx_id();
    let tx_hash = pallas::crypto::hash::Hash::<32>::from(tx_id);

    let refs = match pattern.index() {
        patterns::OutputIndexPattern::Exact(index) => {
            let mut refs = UtxoSet::new();
            refs.insert(TxoRef(tx_hash, *index));
            refs
        }
        patterns::OutputIndexPattern::Any => {
            let Some(EraCbor(era, cbor)) = facade
                .query()
                .tx_cbor(tx_id.to_vec())
                .await
                .map_err(|_| MatchError::Internal)?
            else {
                return Ok((UtxoSet::new(), OutputFilter::None));
            };

            let era = Era::try_from(era).map_err(|_| MatchError::Internal)?;
            let Some(tx) = dolos_core::async_query::decode_tx_for_hash(era, &cbor, &tx_hash)
                .map_err(|_| MatchError::Internal)?
            else {
                return Ok((UtxoSet::new(), OutputFilter::None));
            };
            let mut refs = UtxoSet::new();
            for (index, _) in tx.outputs().iter().enumerate() {
                refs.insert(TxoRef(tx_hash, index as u32));
            }
            refs
        }
    };

    Ok((refs, OutputFilter::None))
}

/// `Some` refs within the limit, `None` over it; other errors pass through.
fn within(refs: Result<UtxoSet, MatchError>) -> Result<Option<UtxoSet>, MatchError> {
    match refs {
        Ok(refs) => Ok(Some(refs)),
        Err(MatchError::OverLimit(_)) => Ok(None),
        Err(err) => Err(err),
    }
}

fn credential_hash(pattern: &patterns::CredentialPattern) -> Option<Vec<u8>> {
    match pattern {
        patterns::CredentialPattern::Any => None,
        patterns::CredentialPattern::KeyHash(bytes) => Some(bytes.clone()),
        patterns::CredentialPattern::ScriptHash(bytes) => Some(bytes.clone()),
        patterns::CredentialPattern::AnyHash(bytes) => Some(bytes.clone()),
    }
}

fn stake_credential_pattern(stake: &StakeAddress) -> patterns::CredentialPattern {
    match pallas_extras::stake_address_to_cred(stake) {
        StakeCredential::AddrKeyhash(hash) => patterns::CredentialPattern::KeyHash(hash.to_vec()),
        StakeCredential::ScriptHash(hash) => patterns::CredentialPattern::ScriptHash(hash.to_vec()),
    }
}

fn stake_keys_for_credential<D: Domain>(
    domain: &D,
    credential: &patterns::CredentialPattern,
) -> Result<Option<Vec<Vec<u8>>>, MatchError> {
    let network = network_from_genesis(&domain.genesis());

    let build_key = |cred: StakeCredential| -> Vec<u8> {
        pallas_extras::stake_credential_to_address(network, &cred).to_vec()
    };

    let keys = match credential {
        patterns::CredentialPattern::Any => return Ok(None),
        patterns::CredentialPattern::KeyHash(bytes) => vec![build_key(
            StakeCredential::AddrKeyhash(bytes.as_slice().into()),
        )],
        patterns::CredentialPattern::ScriptHash(bytes) => vec![build_key(
            StakeCredential::ScriptHash(bytes.as_slice().into()),
        )],
        patterns::CredentialPattern::AnyHash(bytes) => vec![
            build_key(StakeCredential::AddrKeyhash(bytes.as_slice().into())),
            build_key(StakeCredential::ScriptHash(bytes.as_slice().into())),
        ],
    };

    Ok(Some(keys))
}

/// An output that passed the pattern's filter, owned so it can leave the
/// blocking task that decoded it.
#[derive(Debug, PartialEq)]
struct Candidate {
    txo_ref: TxoRef,
    address: String,
    value: ValueResponse,
    datum_hash: Option<String>,
    datum_type: Option<String>,
    /// Present only when the match resolves hashes.
    datum: Option<DatumSource>,
    script_hash: Option<Hash<28>>,
}

#[derive(Debug, PartialEq)]
enum DatumSource {
    Absent,
    /// The inline datum's CBOR, hex-encoded.
    Inline(String),
    Hash(Hash<32>),
}

async fn build_matches<D: Domain>(
    facade: &Facade<D>,
    refs: UtxoSet,
    filter: OutputFilter,
    resolve_hashes: bool,
) -> Result<Vec<MatchResponse>, MatchError> {
    let candidates =
        select_candidates(&facade.query(), refs, filter, resolve_hashes, MATCH_CHUNK).await?;

    let mut block_meta = BlockMetaResolver::new(facade.query());
    let block_deps = block_meta
        .resolve_batch(candidates.iter().map(|candidate| candidate.txo_ref.0))
        .await
        .map_err(|_| MatchError::Internal)?;
    let mut out = Vec::new();

    for candidate in candidates {
        let tx_hash = candidate.txo_ref.0;
        let block_info = block_deps.get(&tx_hash).ok_or(MatchError::Internal)?;

        let (datum, script) =
            resolve_output_extras(facade, candidate.datum, candidate.script_hash).await?;

        out.push(MatchResponse {
            transaction_index: block_info
                .tx_index
                .try_into()
                .map_err(|_| MatchError::Internal)?,
            transaction_id: tx_hash.to_string(),
            output_index: candidate.txo_ref.1,
            address: candidate.address,
            value: candidate.value,
            datum_hash: candidate.datum_hash,
            datum,
            datum_type: candidate.datum_type,
            script_hash: candidate.script_hash.map(|hash| hash.to_string()),
            script,
            created_at: PointResponse {
                slot_no: block_info.slot,
                header_hash: block_info.hash.to_string(),
            },
            spent_at: None,
        });
    }

    Ok(out)
}

/// Read, decode and filter the outputs behind `refs`, `chunk` refs per
/// blocking task.
async fn select_candidates<D: Domain>(
    query: &AsyncQueryFacade<D>,
    refs: UtxoSet,
    filter: OutputFilter,
    resolve_hashes: bool,
    chunk: usize,
) -> Result<Vec<Candidate>, MatchError> {
    let mut refs: Vec<_> = refs.into_iter().collect();
    refs.sort();

    let filter = Arc::new(filter);
    let mut candidates = Vec::new();

    for refs in refs.chunks(chunk.max(1)) {
        let refs = refs.to_vec();
        let filter = filter.clone();
        let selected = blocking(query, move |domain| {
            select_chunk(&domain, refs, &filter, resolve_hashes)
        })
        .await?;
        candidates.extend(selected);
    }

    Ok(candidates)
}

fn select_chunk<D: Domain>(
    domain: &D,
    refs: Vec<TxoRef>,
    filter: &OutputFilter,
    resolve_hashes: bool,
) -> Result<Vec<Candidate>, MatchError> {
    let utxos = domain
        .state()
        .get_utxos(refs)
        .map_err(|_| MatchError::Internal)?;

    let mut selected = Vec::new();
    for (txo_ref, cbor) in utxos {
        let cbor: &dolos_core::EraCbor = &cbor.output;
        let output = MultiEraOutput::try_from(cbor).map_err(|_| MatchError::Internal)?;
        let address = output.address().map_err(|_| MatchError::Internal)?;

        if !matches_output_filter(&output, &address, filter) {
            continue;
        }

        let (datum_hash, datum_type) = output_datum_info(&output);
        let datum = if resolve_hashes {
            Some(output_datum_source(&output)?)
        } else {
            None
        };

        selected.push(Candidate {
            txo_ref,
            address: address.to_string(),
            value: map_value(output.value()),
            datum_hash,
            datum_type,
            datum,
            script_hash: output_script_hash(&output),
        });
    }

    Ok(selected)
}

fn output_has_asset(output: &MultiEraOutput<'_>, filter: &AssetFilter) -> bool {
    for policy_assets in output.value().assets() {
        if policy_assets.policy().as_slice() != filter.policy.as_slice() {
            continue;
        }

        let Some(name) = filter.name.as_ref() else {
            return true;
        };

        for asset in policy_assets.assets() {
            if asset.name() == name.as_slice() {
                return true;
            }
        }
    }

    false
}

fn matches_output_filter(
    output: &MultiEraOutput<'_>,
    address: &Address,
    filter: &OutputFilter,
) -> bool {
    match filter {
        OutputFilter::None => true,
        OutputFilter::Address(filter_pattern) => {
            let pattern = patterns::Pattern::Address(filter_pattern.clone());
            pattern.matches_address(address)
        }
        OutputFilter::Asset(asset_filter) => output_has_asset(output, asset_filter),
    }
}

fn output_datum_info(output: &MultiEraOutput<'_>) -> (Option<String>, Option<String>) {
    match output.datum() {
        None => (None, None),
        Some(DatumOption::Hash(hash)) => (Some(hash.to_string()), Some("hash".to_string())),
        Some(DatumOption::Data(data)) => (
            Some(data.original_hash().to_string()),
            Some("inline".to_string()),
        ),
    }
}

fn output_script_hash(output: &MultiEraOutput<'_>) -> Option<pallas::crypto::hash::Hash<28>> {
    output.multi_era_script_ref().map(|script| match script {
        MultiEraScriptRef::Conway(_) | MultiEraScriptRef::Dijkstra(_) => script.hash(),
        // `MultiEraScriptRef` is `#[non_exhaustive]`; no later era is defined yet.
        _ => script.hash(),
    })
}

fn output_datum_source(output: &MultiEraOutput<'_>) -> Result<DatumSource, MatchError> {
    match output.datum() {
        None => Ok(DatumSource::Absent),
        Some(DatumOption::Data(data)) => minicbor::to_vec(&data.0)
            .map(hex::encode)
            .map(DatumSource::Inline)
            .map_err(|_| MatchError::Internal),
        Some(DatumOption::Hash(hash)) => Ok(DatumSource::Hash(hash)),
    }
}

async fn resolve_output_extras<D: Domain>(
    facade: &Facade<D>,
    datum: Option<DatumSource>,
    script_hash: Option<Hash<28>>,
) -> Result<(Option<serde_json::Value>, Option<serde_json::Value>), MatchError> {
    let Some(datum) = datum else {
        return Ok((None, None));
    };

    let datum = match datum {
        DatumSource::Absent => serde_json::Value::Null,
        DatumSource::Inline(cbor) => serde_json::Value::String(cbor),
        DatumSource::Hash(hash) => facade
            .resolve_datum(&hash)
            .await
            .map_err(|_| MatchError::Internal)?
            .map(|datum| serde_json::Value::String(datum.datum))
            .unwrap_or(serde_json::Value::Null),
    };

    let script = match script_hash {
        None => serde_json::Value::Null,
        Some(script_hash) => facade
            .resolve_script(&script_hash)
            .await
            .map_err(|_| MatchError::Internal)?
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| MatchError::Internal)?
            .unwrap_or(serde_json::Value::Null),
    };

    Ok((Some(datum), Some(script)))
}

fn map_value(value: MultiEraValue<'_>) -> ValueResponse {
    let mut assets: HashMap<String, u64> = HashMap::new();
    for policy in value.assets() {
        let policy_hex = hex::encode(policy.policy().as_slice());
        for asset in policy.assets() {
            let name_hex = hex::encode(asset.name());
            let unit = if name_hex.is_empty() {
                policy_hex.clone()
            } else {
                format!("{policy_hex}.{name_hex}")
            };
            let amount = asset.output_coin().unwrap_or_default();
            assets.insert(unit, amount);
        }
    }

    ValueResponse {
        coins: value.coin(),
        assets,
    }
}

fn apply_filters(mut matches: Vec<MatchResponse>, filters: &MatchesFilters) -> Vec<MatchResponse> {
    matches.retain(|item| {
        // A windowed walk already read only the window; these checks stay as
        // its backstop and serve the patterns that do not walk a tag.
        if let Some(min_slot) = filters.created_after {
            if item.created_at.slot_no < min_slot {
                return false;
            }
        }

        if let Some(max_slot) = filters.created_before {
            if item.created_at.slot_no > max_slot {
                return false;
            }
        }

        if let Some(tx_id) = filters.transaction_id.as_ref() {
            if &item.transaction_id != tx_id {
                return false;
            }
        }

        if let Some(output_index) = filters.output_index {
            if item.output_index != output_index {
                return false;
            }
        }

        if let Some(policy_id) = filters.policy_id.as_ref() {
            let policy_prefix = format!("{policy_id}.");
            let has_policy = item
                .value
                .assets
                .keys()
                .any(|key| key == policy_id || key.starts_with(&policy_prefix));
            if !has_policy {
                return false;
            }

            if let Some(asset_name) = filters.asset_name.as_ref() {
                let key = format!("{policy_id}.{asset_name}");
                if !item.value.assets.contains_key(&key) {
                    return false;
                }
            }
        }

        true
    });

    matches
}

fn sort_matches(matches: &mut [MatchResponse], order: MatchOrder) {
    match order {
        MatchOrder::MostRecentFirst => matches.sort_by_key(|item| {
            (
                std::cmp::Reverse(item.created_at.slot_no),
                std::cmp::Reverse(item.transaction_index),
                std::cmp::Reverse(item.output_index),
            )
        }),
        MatchOrder::OldestFirst => matches.sort_by_key(|item| {
            (
                item.created_at.slot_no,
                item.transaction_index,
                item.output_index,
            )
        }),
    }
}

async fn parse_slot_or_point<D: Domain>(
    value: &str,
    facade: &Facade<D>,
) -> Result<u64, MatchError> {
    if let Some((slot, hash)) = value.split_once('.') {
        let slot = slot
            .parse::<u64>()
            .map_err(|_| MatchError::BadRequest(slot_range_hint()))?;

        let bytes = hex::decode(hash).map_err(|_| MatchError::BadRequest(slot_range_hint()))?;
        if bytes.len() != 32 {
            return Err(MatchError::BadRequest(slot_range_hint()));
        }
        let found_slot = blocking(&facade.query(), move |domain| {
            domain
                .archive()
                .slot_by_block_hash(&bytes)
                .map_err(|_| MatchError::Internal)
        })
        .await?
        .ok_or_else(|| MatchError::BadRequest(slot_range_hint()))?;

        if found_slot != slot {
            return Err(MatchError::BadRequest(slot_range_hint()));
        }

        Ok(slot)
    } else {
        let slot = value
            .parse::<u64>()
            .map_err(|_| MatchError::BadRequest(slot_range_hint()))?;
        if slot < 1 {
            return Err(MatchError::BadRequest(slot_range_hint()));
        }
        Ok(slot)
    }
}

fn parse_policy_id(value: &str) -> Result<String, MatchError> {
    if value.len() != 56 {
        return Err(MatchError::BadRequest(policy_asset_hint()));
    }
    hex::decode(value)
        .map_err(|_| MatchError::BadRequest(policy_asset_hint()))
        .map(|_| value.to_lowercase())
}

fn parse_asset_name(value: &str) -> Result<String, MatchError> {
    let len = value.len();
    if !(2..=64).contains(&len) || !len.is_multiple_of(2) {
        return Err(MatchError::BadRequest(policy_asset_hint()));
    }
    hex::decode(value)
        .map_err(|_| MatchError::BadRequest(policy_asset_hint()))
        .map(|_| value.to_lowercase())
}

fn parse_transaction_id(value: &str) -> Result<String, MatchError> {
    if value.len() != 64 {
        return Err(MatchError::BadRequest(tx_output_hint()));
    }
    hex::decode(value)
        .map_err(|_| MatchError::BadRequest(tx_output_hint()))
        .map(|_| value.to_lowercase())
}

fn policy_asset_hint() -> String {
    "Invalid or incomplete filter query parameters! 'policy_id' and 'asset_name' query values must be encoded in base16. Be aware that you MUST specify a 'policy_id' if you specify an 'asset_name'. In case of doubts, check the documentation at: <https://cardanosolutions.github.io/kupo>!".to_string()
}

fn tx_output_hint() -> String {
    "Invalid or incomplete filter query parameters! 'transaction_id' query value must be encoded in base16 and 'output_index' must be an integer. Be aware that you MUST specify a 'transaction_id' if you specify an 'output_index'. In case of doubts, check the documentation at: <https://cardanosolutions.github.io/kupo>!".to_string()
}

fn order_hint() -> String {
    "Invalid sort direction provided as query parameter. You can specify either 'order=most_recent_first' or 'order=oldest_first'. Please refer to the API reference for details <https://cardanosolutions.github.io/kupo#operation/getAllMatches>.".to_string()
}

fn slot_range_hint() -> String {
    "Unprocessable slot range! Slot ranges can be specified in the form of lower and upper bound, in absolute slots. Either bound is optional and you can only provide each bound once. Anything else is an error. In case of doubts, check the documentation at: <https://cardanosolutions.github.io/kupo#operation/getAllMatches>!".to_string()
}

fn spent_hint() -> String {
    "Invalid or unsupported filter query parameters! 'spent', 'spent_after' and 'spent_before' are not supported. Only unspent results are available. In case of doubts, check the documentation at: <https://cardanosolutions.github.io/kupo>!".to_string()
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::Arc,
        time::{Duration, Instant},
    };

    use axum::http::StatusCode;
    use dolos_core::AsyncQueryFacade;
    use serde::Deserialize;
    use serde_json::{json, Value};

    use super::{match_refs, pattern_sides, select_candidates, Candidate};
    use crate::{
        patterns,
        test_support::{TestApp, TestFault},
    };

    #[derive(Debug, Deserialize)]
    struct MatchResponseTest {
        transaction_index: u32,
        transaction_id: String,
        output_index: u32,
        address: String,
        value: ValueResponseTest,
        datum_hash: Option<String>,
        datum_type: Option<String>,
        script_hash: Option<String>,
        created_at: PointResponseTest,
    }

    #[derive(Debug, Deserialize)]
    struct ValueResponseTest {
        coins: u64,
        assets: HashMap<String, u64>,
    }

    #[derive(Debug, Deserialize)]
    struct PointResponseTest {
        slot_no: u64,
        header_hash: String,
    }

    async fn assert_status(app: &TestApp, path: &str, expected: StatusCode) {
        let (status, bytes) = app.get_bytes(path).await;
        assert_eq!(
            status,
            expected,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn matches_address_happy_path() {
        let app = TestApp::new();
        let path = format!("/matches/{}", app.vectors().address);
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse matches response");
        assert_eq!(items.len(), app.vectors().blocks.len());
        assert!(items
            .iter()
            .all(|item| item.address == app.vectors().address));
        assert!(items.iter().all(|item| item.transaction_index == 0));
        assert!(items.iter().all(|item| item.value.coins > 0));
        assert!(items
            .iter()
            .all(|item| item.datum_hash.as_deref() == Some(app.vectors().datum_hash.as_str())));
        assert!(items
            .iter()
            .all(|item| item.datum_type.as_deref() == Some("hash")));
        assert!(items
            .iter()
            .all(|item| item.script_hash.as_deref() == Some(app.vectors().script_hash.as_str())));

        let actual_slots: Vec<_> = items.iter().map(|item| item.created_at.slot_no).collect();
        let expected_slots: Vec<_> = app
            .vectors()
            .blocks
            .iter()
            .rev()
            .map(|block| block.slot)
            .collect();
        assert_eq!(actual_slots, expected_slots);
    }

    #[tokio::test]
    async fn matches_asset_pattern_happy_path() {
        let app = TestApp::new();
        let asset_pattern = format!(
            "{}.{}",
            app.vectors().policy_id,
            app.vectors().asset_name_hex
        );
        let asset_key = asset_pattern.clone();
        let path = format!("/matches/{asset_pattern}");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse asset matches");
        assert!(!items.is_empty());
        assert!(items
            .iter()
            .all(|item| item.value.assets.contains_key(&asset_key)));
    }

    #[tokio::test]
    async fn matches_output_ref_happy_path() {
        let app = TestApp::new();
        let path = format!("/matches/0@{}", app.vectors().tx_hash);
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse output ref matches");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].transaction_id, app.vectors().tx_hash);
        assert_eq!(items[0].output_index, 0);
    }

    #[tokio::test]
    async fn matches_resolve_hashes_happy_path() {
        let app = TestApp::new();
        let path = format!("/matches/{}?resolve_hashes", app.vectors().address);
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<Value> =
            serde_json::from_slice(&bytes).expect("failed to parse resolved matches");
        assert_eq!(items.len(), app.vectors().blocks.len());

        for item in items {
            assert_eq!(
                item.get("datum_hash"),
                Some(&json!(app.vectors().datum_hash))
            );
            assert_eq!(item.get("datum_type"), Some(&json!("hash")));
            assert_eq!(
                item.get("datum"),
                Some(&json!(app.vectors().datum_cbor_hex))
            );
            assert_eq!(
                item.get("script_hash"),
                Some(&json!(app.vectors().script_hash))
            );
            assert_eq!(
                item.get("script"),
                Some(&json!({
                    "language": "native",
                    "script": app.vectors().script_cbor_hex,
                }))
            );
        }
    }

    #[tokio::test]
    async fn matches_order_oldest_first() {
        let app = TestApp::new();
        let path = format!("/matches/{}?order=oldest_first", app.vectors().address);
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse ordered matches");
        let slots: Vec<_> = items.iter().map(|item| item.created_at.slot_no).collect();
        assert!(slots.windows(2).all(|window| window[0] <= window[1]));
    }

    #[tokio::test]
    async fn matches_created_bounds_with_point() {
        let app = TestApp::new();
        let block = app
            .vectors()
            .blocks
            .get(2)
            .expect("missing bounded block vector");
        let point = format!("{}.{}", block.slot, block.block_hash);
        let path = format!(
            "/matches/{}?created_after={point}&created_before={point}",
            app.vectors().address
        );
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse bounded matches");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].created_at.slot_no, block.slot);
        assert_eq!(items[0].created_at.header_hash, block.block_hash);
    }

    #[tokio::test]
    async fn matches_policy_and_asset_filters() {
        let app = TestApp::new();
        let asset_key = format!(
            "{}.{}",
            app.vectors().policy_id,
            app.vectors().asset_name_hex
        );
        let path = format!(
            "/matches/{}?policy_id={}&asset_name={}",
            app.vectors().address,
            app.vectors().policy_id,
            app.vectors().asset_name_hex,
        );
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse filtered matches");
        assert_eq!(items.len(), app.vectors().blocks.len());
        assert!(items
            .iter()
            .all(|item| item.value.assets.contains_key(&asset_key)));
    }

    #[tokio::test]
    async fn matches_transaction_id_and_output_index_filters() {
        let app = TestApp::new();
        let path = format!(
            "/matches/{}?transaction_id={}&output_index=0",
            app.vectors().address,
            app.vectors().tx_hash,
        );
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);

        let items: Vec<MatchResponseTest> =
            serde_json::from_slice(&bytes).expect("failed to parse tx/output filtered matches");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].transaction_id, app.vectors().tx_hash);
        assert_eq!(items[0].output_index, 0);
    }

    #[tokio::test]
    async fn matches_wildcard_pattern_is_rejected() {
        let app = TestApp::new();
        assert_status(&app, "/matches/*", StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_metadata_tag_pattern_is_rejected() {
        let app = TestApp::new();
        assert_status(&app, "/matches/%7B42%7D", StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_spent_filters_are_rejected() {
        let app = TestApp::new();
        let path = format!("/matches/{}?spent_after=1", app.vectors().address);
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_bad_order_is_rejected() {
        let app = TestApp::new();
        let path = format!("/matches/{}?order=sideways", app.vectors().address);
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_asset_name_without_policy_id_is_rejected() {
        let app = TestApp::new();
        let path = format!(
            "/matches/{}?asset_name={}",
            app.vectors().address,
            app.vectors().asset_name_hex,
        );
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_output_index_without_transaction_id_is_rejected() {
        let app = TestApp::new();
        let path = format!("/matches/{}?output_index=0", app.vectors().address);
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_bad_created_point_is_rejected() {
        let app = TestApp::new();
        let path = format!(
            "/matches/{}?created_after=1.not-a-hash",
            app.vectors().address
        );
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn matches_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let path = format!("/matches/{}", app.vectors().address);
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    const SLOW_READ: Duration = Duration::from_secs(1);
    const LIGHT_BUDGET: Duration = Duration::from_millis(300);

    fn policy_match_path(app: &TestApp) -> String {
        format!("/matches/{}.*", app.vectors().policy_id)
    }

    /// A route that reads no UTxOs: the metadata of the tip block.
    fn light_path(app: &TestApp) -> String {
        let block = app.vectors().blocks.last().expect("missing block vectors");
        format!("/metadata/{}", block.slot)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn slow_match_does_not_stall_a_light_route_on_one_thread() {
        let app = TestApp::new_with_fault(Some(TestFault::SlowUtxoReads(SLOW_READ)));
        let path = policy_match_path(&app);

        let started = Instant::now();
        let matched = app.get_bytes(&path);
        let light_path = light_path(&app);
        let light = async {
            let (status, _) = app.get_bytes(&light_path).await;
            (status, started.elapsed())
        };
        let ((match_status, _), (light_status, light_took)) = tokio::join!(matched, light);

        assert_eq!(match_status, StatusCode::OK);
        assert_eq!(light_status, StatusCode::OK);
        assert!(
            light_took < LIGHT_BUDGET,
            "{light_path} took {light_took:?} behind a slow match"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_matches_do_not_stall_a_light_route_on_two_workers() {
        let app = Arc::new(TestApp::new_with_fault(Some(TestFault::SlowUtxoReads(
            SLOW_READ,
        ))));
        let path = policy_match_path(&app);

        let matches: Vec<_> = (0..4)
            .map(|_| {
                let app = app.clone();
                let path = path.clone();
                tokio::spawn(async move { app.get_bytes(&path).await.0 })
            })
            .collect();

        // Let the matches reach their store reads before the light route asks. The
        // clock starts first: workers stuck in a read drive no timers, so the
        // sleep itself stalls with them.
        let started = Instant::now();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let light_path = light_path(&app);
        let light = tokio::spawn({
            let (app, light_path) = (app.clone(), light_path.clone());
            async move {
                let (status, _) = app.get_bytes(&light_path).await;
                (status, started.elapsed())
            }
        });

        let (light_status, light_took) = light.await.expect("light task");
        assert_eq!(light_status, StatusCode::OK);
        assert!(
            light_took < LIGHT_BUDGET,
            "{light_path} took {light_took:?} behind four slow matches"
        );

        for matched in matches {
            assert_eq!(matched.await.expect("match task"), StatusCode::OK);
        }
    }

    async fn candidates(app: &TestApp, resolve_hashes: bool, chunk: usize) -> Vec<Candidate> {
        let pattern = patterns::Pattern::parse(&format!("{}.*", app.vectors().policy_id))
            .expect("policy pattern");
        let (sides, filter) = pattern_sides(app.domain(), &pattern).expect("policy sides");
        let refs = match_refs(app.domain(), &sides, None, None).expect("policy refs");
        let query = AsyncQueryFacade::new(app.domain().clone());

        let mut candidates = select_candidates(&query, refs, filter, resolve_hashes, chunk)
            .await
            .expect("candidates");
        candidates.sort_by(|a, b| a.txo_ref.cmp(&b.txo_ref));
        candidates
    }

    #[tokio::test]
    async fn chunked_selection_matches_unchunked() {
        let app = TestApp::new();

        for resolve_hashes in [false, true] {
            let whole = candidates(&app, resolve_hashes, usize::MAX).await;
            let chunked = candidates(&app, resolve_hashes, 2).await;

            assert!(whole.len() > 2, "too few candidates to split into chunks");
            assert_eq!(chunked, whole);
        }
    }

    #[tokio::test]
    async fn serves_dijkstra_block_and_sub_tx_output_ref() {
        use axum::{
            body::Body,
            http::{Method, Request, StatusCode},
        };
        use dolos_core::{
            config::MinikupoConfig,
            indexes::{ArchiveIndexDelta, Tag},
            ArchiveStore as _, ArchiveWriter as _, Domain as _, EraCbor, StateStore as _,
            StateWriter as _, TxoRef, UtxoPosition, UtxoValue,
        };
        use dolos_testing::{blocks::make_dijkstra_block_with_raw_txs, toy_domain::ToyDomain};
        use http_body_util::BodyExt as _;
        use pallas::ledger::traverse::MultiEraBlock;
        use tower::util::ServiceExt as _;

        let raw_tx =
            hex::decode(include_str!("../../../cardano/test_data/dijkstra-subtx.tx").trim())
                .unwrap();
        let (point, raw_block) =
            make_dijkstra_block_with_raw_txs(853_600, 10, None, &[&raw_tx], false, None);
        let block = MultiEraBlock::decode(&raw_block).unwrap();
        let parent_tx = &block.txs()[0];
        let sub_tx = parent_tx.sub_transactions()[0].clone();
        let sub_hash = sub_tx.hash();
        let output = sub_tx.outputs()[0].clone();
        let txo_ref = TxoRef(sub_hash, 0);

        let domain = ToyDomain::new(None, None);
        let archive = domain.archive().start_writer().unwrap();
        archive.apply(&point, &raw_block).unwrap();
        archive
            .apply_index(&[ArchiveIndexDelta {
                slot: block.slot(),
                block_hash: block.hash().to_vec(),
                block_number: Some(block.number()),
                tx_hashes: vec![parent_tx.hash().to_vec(), sub_hash.to_vec()],
                tags: vec![],
            }])
            .unwrap();
        archive.commit().unwrap();

        let state = domain.state().start_writer().unwrap();
        let value = UtxoValue::new(
            EraCbor(block.era().into(), output.encode()),
            Some(UtxoPosition::of_tx(block.slot(), 0)),
        );
        state
            .apply_utxoset(&dolos_core::UtxoSetDelta {
                produced_utxo: [(txo_ref.clone(), Arc::new(value))].into_iter().collect(),
                ..Default::default()
            })
            .unwrap();
        state
            .apply_utxo_tags(&dolos_core::UtxoIndexDelta {
                produced: vec![(
                    txo_ref.clone(),
                    Some(UtxoPosition::of_tx(block.slot(), 0)),
                    vec![Tag::new(
                        dolos_cardano::indexes::utxo_dimensions::ADDRESS,
                        output.address().unwrap().to_vec(),
                    )],
                )],
                ..Default::default()
            })
            .unwrap();
        state.set_cursor(point).unwrap();
        state.commit().unwrap();

        let metrics = dolos_testing::metrics::MetricsRecorder::default();
        let router = crate::test_support::router(
            domain,
            MinikupoConfig::new("[::]:0".parse().unwrap()),
            &metrics,
        );
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/matches/*@{sub_hash}"))
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        let matches: Vec<MatchResponseTest> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].transaction_id, sub_hash.to_string());
        assert_eq!(matches[0].created_at.slot_no, block.slot());
        assert_eq!(matches[0].created_at.header_hash, block.hash().to_string());
        assert_eq!(matches[0].transaction_index, 0);
    }

    #[test]
    fn output_script_hash_reads_conway_and_dijkstra_reference_scripts() {
        use super::{minicbor, output_script_hash, Era, MultiEraOutput};
        use pallas::{
            codec::utils::{Bytes, CborWrap, KeepRaw},
            ledger::{
                primitives::{
                    alonzo::NativeScript,
                    conway::{self, PostAlonzoTransactionOutput, Value},
                    dijkstra, PlutusScript,
                },
                traverse::ComputeHash,
            },
        };

        let native = NativeScript::InvalidBefore(7);
        let conway_native_bytes = minicbor::to_vec(PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(1_500_000),
            datum_option: None,
            script_ref: Some(CborWrap(conway::ScriptRef::NativeScript(KeepRaw::from(
                native.clone(),
            )))),
        })
        .unwrap();
        let conway_native_out = MultiEraOutput::decode(Era::Conway, &conway_native_bytes).unwrap();
        assert_eq!(
            output_script_hash(&conway_native_out),
            Some(native.compute_hash())
        );

        let v2 = PlutusScript::<2>(Bytes::from(vec![0x4d, 0x01, 0x00]));
        let conway_plutus_bytes = minicbor::to_vec(PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(1_500_000),
            datum_option: None,
            script_ref: Some(CborWrap(conway::ScriptRef::PlutusV2Script(v2.clone()))),
        })
        .unwrap();
        let conway_plutus_out = MultiEraOutput::decode(Era::Conway, &conway_plutus_bytes).unwrap();
        assert_eq!(
            output_script_hash(&conway_plutus_out),
            Some(v2.compute_hash())
        );

        let v4 = PlutusScript::<4>(Bytes::from(vec![0xd8, 0x79, 0x80]));
        let dijkstra_bytes = minicbor::to_vec(dijkstra::PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: dijkstra::Value::Coin(1_500_000),
            datum_option: None,
            script_ref: Some(CborWrap(dijkstra::ScriptRef::PlutusV4Script(v4.clone()))),
        })
        .unwrap();
        let dijkstra_out = MultiEraOutput::decode(Era::Dijkstra, &dijkstra_bytes).unwrap();
        assert_eq!(output_script_hash(&dijkstra_out), Some(v4.compute_hash()));
    }
}
