use axum::{
    extract::{Request, State},
    http::{header, HeaderValue, StatusCode},
    middleware::Next,
    response::{IntoResponse as _, Response},
    routing::{get, post},
    Router, ServiceExt,
};
use dolos_cardano::{
    model::{
        gov::GovState, AccountState, DRepState, EpochState, MetadataLabelState, PoolState,
        ProposalState,
    },
    ChainSummary, PParamsSet,
};
use pallas::{
    crypto::hash::Hash,
    ledger::{addresses::Network, primitives::Epoch},
};
use std::{
    collections::HashMap,
    ops::{Deref, Range},
};
use tower::Layer;
use tower_http::{
    cors::CorsLayer, normalize_path::NormalizePathLayer, timeout::TimeoutLayer, trace,
};
use tracing::Level;

use dolos_core::{
    config::MinibfConfig, telemetry::requests::RequestMetrics, ArchiveStore as _, AsyncQueryFacade,
    BlockSlot, CancelToken, Domain, EraCbor, LogEntity, QueryLimiter, RangeOf, ServeError,
    StateEntity, StateError, StateStore as _, SubmitExt, TxOrder,
};

mod error;
pub(crate) mod hacks;
#[cfg(test)]
mod heavy_scan_tests;
pub(crate) mod inputs;
mod live_stake;
pub(crate) mod mapping;
mod metrics;
pub(crate) mod offchain;
mod pagination;
mod routes;
pub(crate) mod scan;
#[cfg(test)]
mod test_support;
pub(crate) mod token_registry;
pub(crate) mod utxos;

/// Registers the live-stake namespace, as the router does, for tools that
/// work on the cache without serving.
pub use live_stake::register_cache as register_live_stake_cache;

/// Registers the off-chain metadata namespaces, as the router does, for tools
/// that work on the cache without serving.
pub use offchain::register as register_offchain_caches;

pub use offchain::{
    check_body, AnchorKind, BodyRejected, DREP_OFFCHAIN, OFFCHAIN_BODY_COST, POOL_OFFCHAIN,
    PROPOSAL_OFFCHAIN,
};

/// Registers the token registry namespace, as the router does, for tools that
/// work on the cache without serving.
pub use token_registry::register as register_token_registry_cache;

pub(crate) fn log_and_500<E: std::fmt::Debug>(context: &str) -> impl Fn(E) -> StatusCode + '_ {
    move |err| {
        tracing::error!(error = ?err, "{context}");
        StatusCode::INTERNAL_SERVER_ERROR
    }
}

#[derive(Clone)]
pub struct Facade<D: Domain> {
    pub inner: D,
    pub config: MinibfConfig,
}

impl<D: Domain> Deref for Facade<D> {
    type Target = D;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub type TxMap = HashMap<Hash<32>, Option<EraCbor>>;
pub type BlockWithTx = (Vec<u8>, TxOrder);
pub type BlockWithTxMap = HashMap<Hash<32>, BlockWithTx>;

impl<D: Domain> Facade<D> {
    pub fn query(&self) -> AsyncQueryFacade<D>
    where
        D: Clone + Send + Sync + 'static,
    {
        AsyncQueryFacade::new(self.inner.clone())
    }

    pub async fn get_block_by_tx_hash(
        &self,
        tx_hash: &[u8],
    ) -> Result<(Vec<u8>, TxOrder), StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        self.query()
            .block_by_tx_hash(tx_hash.to_vec())
            .await
            .map_err(log_and_500("failed to query block by tx hash"))?
            .ok_or(StatusCode::NOT_FOUND)
    }

    pub fn get_tip_slot(&self) -> Result<BlockSlot, StatusCode> {
        let tip = self
            .state()
            .read_cursor()
            .map_err(log_and_500("failed to read cursor from state"))?
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(tip.slot())
    }

    pub fn get_network_id(&self) -> Result<Network, StatusCode> {
        match self.genesis().shelley.network_id.as_ref() {
            Some(x) if x == "Mainnet" => Ok(Network::Mainnet),
            Some(x) if x == "Testnet" => Ok(Network::Testnet),
            _ => Err(StatusCode::INTERNAL_SERVER_ERROR),
        }
    }

    pub fn get_chain_summary(&self) -> Result<ChainSummary, StatusCode> {
        let summary = dolos_cardano::eras::load_era_summary::<D>(self.state())
            .map_err(log_and_500("failed to load era summary"))?;

        Ok(summary)
    }

    pub fn get_current_effective_pparams(&self) -> Result<PParamsSet, StatusCode> {
        let pparams = dolos_cardano::load_effective_pparams::<D>(self.state())
            .map_err(log_and_500("failed to load effective pparams"))?;

        Ok(pparams)
    }

    pub fn get_effective_pparams_for_epoch(
        &self,
        effective_in_epoch: Epoch,
        chain_summary: &ChainSummary,
    ) -> Result<PParamsSet, StatusCode> {
        let tip = self.get_tip_slot()?;
        let (current_epoch, _) = chain_summary.slot_epoch(tip);

        if effective_in_epoch == current_epoch {
            self.get_current_effective_pparams()
        } else {
            self.get_historical_effective_pparams(effective_in_epoch, chain_summary)
        }
    }

    pub fn get_epoch_log(
        &self,
        epoch: Epoch,
        chain_summary: &ChainSummary,
    ) -> Result<Option<EpochState>, StatusCode> {
        let slot = chain_summary.epoch_start(epoch);

        let log = self
            .archive()
            .read_log_typed::<EpochState>(slot, &())
            .map_err(log_and_500("failed to read epoch log from archive"))?;

        Ok(log)
    }

    pub fn get_historical_effective_pparams(
        &self,
        effective_in_epoch: Epoch,
        chain_summary: &ChainSummary,
    ) -> Result<PParamsSet, StatusCode> {
        let log = self
            .get_epoch_log(effective_in_epoch, chain_summary)?
            .ok_or_else(|| {
                tracing::error!(epoch = effective_in_epoch, "epoch log not found for epoch");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;

        // TODO: epoch logs should be its own structure without the excessive
        // multi-epoch values
        Ok(log.pparams.live().cloned().unwrap_or_default())
    }

    pub async fn get_tx(&self, hash: Hash<32>) -> Result<Option<EraCbor>, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let tx = self
            .query()
            .tx_cbor(hash.as_slice().to_vec())
            .await
            .map_err(log_and_500("failed to fetch tx cbor"))?;

        Ok(tx)
    }

    pub async fn get_tx_batch(
        &self,
        hashes: impl IntoIterator<Item = Hash<32>>,
    ) -> Result<TxMap, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let txs = self
            .query()
            .tx_cbor_batch(hashes)
            .await
            .map_err(log_and_500("failed to fetch tx cbor batch"))?;

        Ok(txs.into_iter().collect())
    }

    pub async fn get_block_with_tx_batch(
        &self,
        hashes: impl IntoIterator<Item = Hash<32>>,
    ) -> Result<BlockWithTxMap, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let mut out = BlockWithTxMap::new();
        for hash in hashes.into_iter() {
            let block = self
                .query()
                .block_by_tx_hash(hash.as_slice().to_vec())
                .await
                .map_err(log_and_500("failed to fetch block_with_tx batch"))?;
            if let Some(block) = block {
                out.insert(hash, block);
            }
        }

        Ok(out)
    }

    pub fn iter_cardano_entities<T>(
        &self,
        range: Option<RangeOf<T::Key>>,
    ) -> Result<impl Iterator<Item = Result<(T::Key, T), StateError>>, StatusCode>
    where
        T: StateEntity,
    {
        let mapped = self
            .state()
            .iter_entities_typed::<T>(range)
            .map_err(log_and_500("failed to iterate cardano entities"))?;

        Ok(mapped)
    }

    pub fn iter_cardano_logs_per_epoch<T>(
        &self,
        key: &T::Key,
        range: Range<Epoch>,
    ) -> Result<Vec<(Epoch, T)>, StatusCode>
    where
        T: LogEntity,
    {
        let summary = self.get_chain_summary()?;

        let mut out = vec![];
        for epoch in range {
            let slot = summary.epoch_start(epoch);
            if let Some(entity) = self
                .archive()
                .read_log_typed::<T>(slot, key)
                .map_err(log_and_500("failed to read log for epoch iteration"))?
            {
                out.push((epoch, entity));
            }
        }

        Ok(out)
    }

    pub fn read_cardano_entity<T>(&self, key: &T::Key) -> Result<Option<T>, StatusCode>
    where
        T: StateEntity,
    {
        self.state()
            .read_entity_typed::<T>(key)
            .map_err(log_and_500("failed to read cardano entity"))
    }

    pub fn cardano_entity_exists<T>(&self, key: &T::Key) -> Result<bool, StatusCode>
    where
        T: StateEntity,
    {
        Ok(self.read_cardano_entity::<T>(key)?.is_some())
    }
}

/// Runs a heavy-scan route under a slot of the domain's heavy-scan limit,
/// shared with every other API, or answers 503 once the queue for one runs
/// out.
async fn admit_heavy_scan(
    State(limiter): State<QueryLimiter>,
    request: Request,
    next: Next,
) -> Response {
    match limiter.admit_heavy().await {
        Some(admission) => admission.scope(next.run(request)).await,
        None => error::Error::HeavyScanLimit.into_response(),
    }
}

/// Gives the deadline's bodiless 504 the Blockfrost error body, which clients
/// parse.
async fn timeout_body(response: Response) -> Response {
    let bodiless = response.status() == StatusCode::GATEWAY_TIMEOUT
        && !response.headers().contains_key(header::CONTENT_TYPE);

    if bodiless {
        error::Error::RequestTimeout.into_response()
    } else {
        response
    }
}

/// Serves a JSON body as `application/json; charset=utf-8`, as hosted
/// Blockfrost does. Any other content type is left as it is.
async fn json_charset(mut response: Response) -> Response {
    let headers = response.headers_mut();
    if headers.get(header::CONTENT_TYPE) == Some(&HeaderValue::from_static("application/json")) {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
    }
    response
}

/// Answers the global invalid-path body for a path with a segment that
/// decodes to `[object Object]`, the trace of a client that put an object
/// into the URL, before any route parses that segment as its parameter.
async fn object_object_path(request: Request, next: Next) -> Response {
    let stringified_object = request.uri().path().split('/').any(|segment| {
        percent_encoding::percent_decode_str(segment).decode_utf8_lossy() == "[object Object]"
    });

    if stringified_object {
        error::Error::InvalidPath.into_response()
    } else {
        next.run(request).await
    }
}

pub struct Driver;

pub fn build_router<D>(cfg: MinibfConfig, domain: D) -> Router
where
    D: Domain + SubmitExt + Clone + Send + Sync + 'static,
    Option<AccountState>: From<D::Entity>,
    Option<PoolState>: From<D::Entity>,
    Option<EpochState>: From<D::Entity>,
    Option<DRepState>: From<D::Entity>,
    Option<ProposalState>: From<D::Entity>,
    Option<GovState>: From<D::Entity>,
    Option<MetadataLabelState>: From<D::Entity>,
{
    build_router_with_facade(Facade::<D> {
        inner: domain,
        config: cfg,
    })
}

pub(crate) fn build_router_with_facade<D>(facade: Facade<D>) -> Router
where
    D: Domain + SubmitExt + Clone + Send + Sync + 'static,
    Option<AccountState>: From<D::Entity>,
    Option<PoolState>: From<D::Entity>,
    Option<EpochState>: From<D::Entity>,
    Option<DRepState>: From<D::Entity>,
    Option<ProposalState>: From<D::Entity>,
    Option<GovState>: From<D::Entity>,
    Option<MetadataLabelState>: From<D::Entity>,
{
    build_router_with_metrics(facade, metrics::request_metrics())
}

/// The router, recording its requests on `requests`.
pub(crate) fn build_router_with_metrics<D>(facade: Facade<D>, requests: RequestMetrics) -> Router
where
    D: Domain + SubmitExt + Clone + Send + Sync + 'static,
    Option<AccountState>: From<D::Entity>,
    Option<PoolState>: From<D::Entity>,
    Option<EpochState>: From<D::Entity>,
    Option<DRepState>: From<D::Entity>,
    Option<ProposalState>: From<D::Entity>,
    Option<GovState>: From<D::Entity>,
    Option<MetadataLabelState>: From<D::Entity>,
{
    // tip-scoped, so it opens no disk tier and cannot fail in practice
    if let Err(error) = live_stake::register_cache(facade.cache()) {
        tracing::error!(%error, "failed to register the live-stake cache namespace");
    }

    offchain::register(facade.cache());

    // tip-scoped, so it opens no disk tier and cannot fail in practice;
    // without it the registry is asked on every request
    if let Err(error) = token_registry::register(facade.cache()) {
        tracing::warn!(%error, "token registry cache not registered");
    }

    // disposable: without the namespace the totals routes fold uncached
    if let Err(error) = dolos_cardano::periods::stats::register_totals_cache(&facade.inner) {
        tracing::warn!(%error, "totals cache not registered");
    }

    // disposable: without the namespace the asset routes fold uncached
    if let Err(error) = dolos_cardano::periods::assets::register_assets_cache(&facade.inner) {
        tracing::warn!(%error, "assets cache not registered");
    }

    // disposable: without the namespaces the pool routes read the archive
    if let Err(error) = dolos_cardano::pool_history::register_pool_caches(&facade.inner) {
        tracing::warn!(%error, "pool caches not registered");
    }

    let permissive_cors = facade.config.permissive_cors();
    let route_prefix = facade.config.route_prefix().cloned();
    let request_timeout = facade.config.request_timeout();
    let heavy = axum::middleware::from_fn_with_state(
        facade.inner.query_limiter().clone(),
        admit_heavy_scan,
    );
    let routes = Router::new()
        .route("/", get(routes::root::<D>))
        .route("/health", get(routes::health::naked))
        .route("/health/clock", get(routes::health::clock))
        .route("/genesis", get(routes::genesis::naked::<D>))
        .route("/network", get(routes::network::naked::<D>))
        .route("/network/eras", get(routes::network::eras::<D>))
        .route(
            "/accounts/{stake_address}",
            get(routes::accounts::by_stake::<D>),
        )
        .route(
            "/accounts/{stake_address}/registrations",
            get(routes::accounts::by_stake_registrations::<D>),
        )
        .route(
            "/accounts/{stake_address}/delegations",
            get(routes::accounts::by_stake_delegations::<D>),
        )
        .route(
            "/accounts/{stake_address}/addresses",
            get(routes::accounts::by_stake_addresses::<D>),
        )
        .route(
            "/accounts/{stake_address}/addresses/assets",
            get(routes::accounts::by_stake_addresses_assets::<D>).layer(heavy.clone()),
        )
        .route(
            "/accounts/{stake_address}/addresses/total",
            get(routes::accounts::by_stake_addresses_total::<D>),
        )
        .route(
            "/accounts/{stake_address}/utxos",
            get(routes::accounts::by_stake_utxos::<D>).layer(heavy.clone()),
        )
        .route(
            "/accounts/{stake_address}/history",
            get(routes::accounts::by_stake_history::<D>),
        )
        .route(
            "/accounts/{stake_address}/rewards",
            get(routes::accounts::by_stake_rewards::<D>),
        )
        .route(
            "/accounts/{stake_address}/mirs",
            get(routes::accounts::by_stake_mirs::<D>),
        )
        .route(
            "/accounts/{stake_address}/withdrawals",
            get(routes::accounts::by_stake_withdrawals::<D>),
        )
        .route(
            "/accounts/{stake_address}/transactions",
            get(routes::accounts::by_stake_transactions::<D>),
        )
        .route(
            "/addresses/{address}",
            get(routes::addresses::by_address::<D>).layer(heavy.clone()),
        )
        .route(
            "/addresses/{address}/extended",
            get(routes::addresses::extended::<D>).layer(heavy.clone()),
        )
        .route(
            "/addresses/{address}/utxos",
            get(routes::addresses::utxos::<D>).layer(heavy.clone()),
        )
        .route(
            "/addresses/{address}/utxos/{asset}",
            get(routes::addresses::utxos_with_asset::<D>).layer(heavy.clone()),
        )
        .route(
            "/addresses/{address}/transactions",
            get(routes::addresses::transactions::<D>),
        )
        .route(
            "/addresses/{address}/total",
            get(routes::addresses::total::<D>),
        )
        .route("/addresses/{address}/txs", get(routes::addresses::txs::<D>))
        .route(
            "/utils/addresses/xpub/{xpub}/{role}/{index}",
            get(routes::utils::xpub_address::<D>),
        )
        .route("/blocks/latest", get(routes::blocks::latest::<D>))
        .route("/blocks/latest/txs", get(routes::blocks::latest_txs::<D>))
        .route(
            "/blocks/latest/txs/cbor",
            get(routes::blocks::latest_txs_cbor::<D>),
        )
        .route(
            "/blocks/{hash_or_number}",
            get(routes::blocks::by_hash_or_number::<D>),
        )
        .route(
            "/blocks/{hash_or_number}/next",
            get(routes::blocks::by_hash_or_number_next::<D>),
        )
        .route(
            "/blocks/{hash_or_number}/previous",
            get(routes::blocks::by_hash_or_number_previous::<D>),
        )
        .route(
            "/blocks/{hash_or_number}/txs",
            get(routes::blocks::by_hash_or_number_txs::<D>),
        )
        .route(
            "/blocks/{hash_or_number}/txs/cbor",
            get(routes::blocks::by_hash_or_number_txs_cbor::<D>),
        )
        .route(
            "/blocks/{hash_or_number}/addresses",
            get(routes::blocks::by_hash_or_number_addresses::<D>),
        )
        .route(
            "/blocks/epoch/{epoch_number}/slot/{slot_number}",
            get(routes::blocks::by_epoch_slot::<D>),
        )
        .route(
            "/blocks/slot/{slot_number}",
            get(routes::blocks::by_slot::<D>),
        )
        .route("/epochs/latest", get(routes::epochs::latest::<D>))
        .route("/epochs/{epoch}", get(routes::epochs::by_number::<D>))
        .route(
            "/epochs/{epoch}/next",
            get(routes::epochs::by_number_next::<D>),
        )
        .route(
            "/epochs/{epoch}/previous",
            get(routes::epochs::by_number_previous::<D>),
        )
        .route(
            "/epochs/{epoch}/blocks",
            get(routes::epochs::by_number_blocks::<D>),
        )
        .route(
            "/epochs/{epoch}/blocks/{pool_id}",
            get(routes::epochs::by_number_blocks_pool::<D>),
        )
        .route(
            "/epochs/{epoch}/parameters",
            get(routes::epochs::by_number_parameters::<D>),
        )
        .route(
            "/epochs/{epoch}/stakes",
            get(routes::epochs::by_number_stakes::<D>),
        )
        .route(
            "/epochs/{epoch}/stakes/{pool_id}",
            get(routes::epochs::by_number_stakes_pool::<D>).layer(heavy.clone()),
        )
        .route(
            "/epochs/latest/parameters",
            get(routes::epochs::latest_parameters::<D>),
        )
        .route("/scripts", get(routes::scripts::all::<D>))
        .route("/scripts/{script_hash}", get(routes::scripts::by_hash::<D>))
        .route(
            "/scripts/{script_hash}/json",
            get(routes::scripts::by_hash_json::<D>),
        )
        .route(
            "/scripts/{script_hash}/cbor",
            get(routes::scripts::by_hash_cbor::<D>),
        )
        .route(
            "/scripts/{script_hash}/utxos",
            get(routes::scripts::by_hash_utxos::<D>).layer(heavy.clone()),
        )
        .route(
            "/scripts/{script_hash}/redeemers",
            get(routes::scripts::by_hash_redeemers::<D>),
        )
        .route(
            "/scripts/datum/{datum_hash}",
            get(routes::scripts::by_datum_hash::<D>),
        )
        .route(
            "/scripts/datum/{datum_hash}/cbor",
            get(routes::scripts::by_datum_hash_cbor::<D>),
        )
        .route("/tx/submit", post(routes::tx::submit::route::<D>))
        .route("/txs/{tx_hash}", get(routes::txs::by_hash::<D>))
        .route("/txs/{tx_hash}/cbor", get(routes::txs::by_hash_cbor::<D>))
        .route("/txs/{tx_hash}/utxos", get(routes::txs::by_hash_utxos::<D>))
        .route(
            "/txs/{tx_hash}/metadata",
            get(routes::txs::by_hash_metadata::<D>),
        )
        .route(
            "/txs/{tx_hash}/metadata/cbor",
            get(routes::txs::by_hash_metadata_cbor::<D>),
        )
        .route(
            "/txs/{tx_hash}/redeemers",
            get(routes::txs::by_hash_redeemers::<D>),
        )
        .route(
            "/txs/{tx_hash}/required_signers",
            get(routes::txs::by_hash_required_signers::<D>),
        )
        .route(
            "/txs/{tx_hash}/withdrawals",
            get(routes::txs::by_hash_withdrawals::<D>),
        )
        .route(
            "/txs/{tx_hash}/delegations",
            get(routes::txs::by_hash_delegations::<D>),
        )
        .route("/txs/{tx_hash}/mirs", get(routes::txs::by_hash_mirs::<D>))
        .route(
            "/txs/{tx_hash}/pool_updates",
            get(routes::txs::by_hash_pool_updates::<D>),
        )
        .route(
            "/txs/{tx_hash}/pool_retires",
            get(routes::txs::by_hash_pool_retires::<D>),
        )
        .route(
            "/txs/{tx_hash}/stakes",
            get(routes::txs::by_hash_stakes::<D>),
        )
        .route("/assets", get(routes::assets::all::<D>))
        .route(
            "/assets/policy/{policy_id}",
            get(routes::assets::by_policy::<D>),
        )
        .route("/assets/{subject}", get(routes::assets::by_subject::<D>))
        .route(
            "/assets/{subject}/addresses",
            get(routes::assets::by_subject_addresses::<D>).layer(heavy.clone()),
        )
        .route(
            "/assets/{subject}/history",
            get(routes::assets::by_subject_history::<D>),
        )
        .route(
            "/assets/{subject}/utxos",
            get(routes::assets::by_subject_utxos::<D>),
        )
        .route(
            "/assets/{subject}/transactions",
            get(routes::assets::by_subject_transactions::<D>),
        )
        .route(
            "/assets/{subject}/txs",
            get(routes::assets::by_subject_txs::<D>),
        )
        .route("/metadata/txs/labels", get(routes::metadata::labels::<D>))
        .route(
            "/metadata/txs/labels/{label}",
            get(routes::metadata::by_label_json::<D>),
        )
        .route(
            "/metadata/txs/labels/{label}/cbor",
            get(routes::metadata::by_label_cbor::<D>),
        )
        .route("/pools/{id}/blocks", get(routes::pools::by_id_blocks::<D>))
        .route(
            "/pools/{id}/delegators",
            get(routes::pools::by_id_delegators::<D>).layer(heavy.clone()),
        )
        .route(
            "/pools/{id}/history",
            get(routes::pools::by_id_history::<D>),
        )
        .route(
            "/pools/{id}/metadata",
            get(routes::pools::by_id_metadata::<D>),
        )
        .route("/pools/{id}/relays", get(routes::pools::by_id_relays::<D>))
        .route(
            "/pools/{id}/updates",
            get(routes::pools::by_id_updates::<D>),
        )
        .route("/pools/{id}/votes", get(routes::pools::by_id_votes::<D>))
        .route("/pools/extended", get(routes::pools::all_extended::<D>))
        .route("/pools/retiring", get(routes::pools::all_retiring::<D>))
        .route("/pools/retired", get(routes::pools::all_retired::<D>))
        .route("/pools", get(routes::pools::all::<D>))
        .route("/pools/{id}", get(routes::pools::by_id::<D>))
        .route("/governance/dreps", get(routes::governance::all_dreps::<D>))
        .route(
            "/governance/committee",
            get(routes::governance::committee::<D>),
        )
        .route(
            "/governance/committee/votes",
            get(routes::governance::committee_votes::<D>),
        )
        .route(
            "/governance/committee/{cc_id}/votes",
            get(routes::governance::committee_votes_by_id::<D>),
        )
        .route(
            "/governance/dreps/{drep_id}",
            get(routes::governance::drep_by_id::<D>),
        )
        .route(
            "/governance/dreps/{drep_id}/metadata",
            get(routes::governance::drep_metadata::<D>),
        )
        .route(
            "/governance/dreps/{drep_id}/delegators",
            get(routes::governance::drep_delegators::<D>).layer(heavy.clone()),
        )
        .route(
            "/governance/dreps/{drep_id}/votes",
            get(routes::governance::drep_votes::<D>),
        )
        .route(
            "/governance/dreps/{drep_id}/updates",
            get(routes::governance::drep_updates::<D>),
        )
        .route(
            "/governance/proposals",
            get(routes::governance::proposals::<D>),
        )
        .route(
            "/governance/proposals/{tx_hash}/{cert_index}",
            get(routes::governance::proposal_by_tx_index::<D>),
        )
        .route(
            "/governance/proposals/{gov_action_id}",
            get(routes::governance::proposal_by_gov_action_id::<D>),
        )
        .route(
            "/governance/proposals/{tx_hash}/{cert_index}/metadata",
            get(routes::governance::proposal_metadata::<D>),
        )
        .route(
            "/governance/proposals/{gov_action_id}/metadata",
            get(routes::governance::proposal_metadata_by_gov_action::<D>),
        )
        .route(
            "/governance/proposals/{tx_hash}/{cert_index}/withdrawals",
            get(routes::governance::proposal_withdrawals::<D>),
        )
        .route(
            "/governance/proposals/{gov_action_id}/withdrawals",
            get(routes::governance::proposal_withdrawals_by_gov_action::<D>),
        )
        .route(
            "/governance/proposals/{tx_hash}/{cert_index}/parameters",
            get(routes::governance::proposal_parameters::<D>),
        )
        .route(
            "/governance/proposals/{gov_action_id}/parameters",
            get(routes::governance::proposal_parameters_by_gov_action::<D>),
        )
        .route(
            "/governance/proposals/{tx_hash}/{cert_index}/votes",
            get(routes::governance::proposal_votes::<D>),
        )
        .route(
            "/governance/proposals/{gov_action_id}/votes",
            get(routes::governance::proposal_votes_by_gov_action::<D>),
        )
        // Blockfrost answers a route asked with a method it does not serve as
        // a path it does not serve, not with a `405`.
        .method_not_allowed_fallback(routes::invalid_path);

    // The fallback and layers go on the outer router, so a path outside the
    // prefix answers like any unmatched path, and the trace span sees the
    // whole request path. The nested routes inherit the fallback.
    let routes = match route_prefix {
        Some(prefix) => Router::new().nest(prefix.as_str(), routes),
        None => routes,
    };

    // Outside the heavy-scan admission, so the deadline counts the wait for
    // a slot.
    let app = routes
        .fallback(routes::invalid_path)
        .with_state(facade)
        .layer(axum::middleware::from_fn(object_object_path))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::GATEWAY_TIMEOUT,
            request_timeout,
        ))
        .layer(axum::middleware::map_response(timeout_body))
        .layer(axum::middleware::map_response(json_charset))
        .layer(
            trace::TraceLayer::new_for_http()
                .make_span_with(|request: &Request<_>| {
                    tracing::info_span!(
                        target: "minibf",
                        "request",
                        method = %request.method(),
                        uri = %request.uri(),
                        version = ?request.version(),
                    )
                })
                .on_response(
                    |response: &axum::http::Response<_>,
                     latency: std::time::Duration,
                     span: &tracing::Span| {
                        tracing::event!(
                            target: "minibf",
                            parent: span,
                            Level::INFO,
                            status = %response.status(),
                            latency_ms = latency.as_millis(),
                            "finished processing request"
                        );
                    },
                ),
        )
        .layer(if permissive_cors {
            CorsLayer::permissive()
        } else {
            CorsLayer::new()
        })
        // Outside the deadline, so a cut request is a 504 and a drop is the
        // client's; outside CORS, so preflights are counted too.
        .layer(axum::middleware::from_fn_with_state(
            requests,
            metrics::record,
        ));
    // Added via `Router::layer`, NormalizePathLayer runs *after* route matching
    // and never trims before routing (`/blocks/latest/` would miss its route).
    // Wrap the router with it and nest that behind an outer `Router` via
    // `fallback_service`, so trimming happens before routing while the public
    // return type stays `Router` (the wrapped type is an implementation detail).
    let normalized = NormalizePathLayer::trim_trailing_slash().layer(app);
    Router::new().fallback_service(normalized)
}

impl<D: Domain + SubmitExt, C: CancelToken> dolos_core::Driver<D, C> for Driver
where
    D: Clone + Send + Sync + 'static,
    Option<AccountState>: From<D::Entity>,
    Option<PoolState>: From<D::Entity>,
    Option<EpochState>: From<D::Entity>,
    Option<DRepState>: From<D::Entity>,
    Option<ProposalState>: From<D::Entity>,
    Option<GovState>: From<D::Entity>,
    Option<MetadataLabelState>: From<D::Entity>,
{
    type Config = MinibfConfig;

    async fn run(cfg: Self::Config, domain: D, cancel: C) -> Result<(), ServeError> {
        let storage_path = domain.storage_config().path.clone();
        let _ =
            tokio::task::spawn_blocking(move || offchain::remove_legacy_dir(&storage_path)).await;

        let app = build_router(cfg.clone(), domain);

        let listener = tokio::net::TcpListener::bind(cfg.listen_address)
            .await
            .map_err(ServeError::BindError)?;

        axum::serve(listener, ServiceExt::<Request>::into_make_service(app))
            .with_graceful_shutdown(async move { cancel.cancelled().await })
            .await
            .map_err(ServeError::ShutdownError)?;

        Ok(())
    }
}

#[cfg(test)]
mod route_prefix_tests {
    use axum::http::StatusCode;
    use serde_json::{json, Value};

    use crate::test_support::TestApp;

    async fn assert_invalid_path(app: &TestApp, path: &str) {
        let (status, bytes) = app.get_bytes(path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");

        let body: Value =
            serde_json::from_slice(&bytes).unwrap_or_else(|_| panic!("no json body for {path}"));
        assert_eq!(
            body,
            json!({
                "status_code": 400,
                "error": "Bad Request",
                "message": "Invalid path. Please check https://docs.txpipe.io/dolos/apis/minibf",
            }),
            "{path}"
        );
    }

    #[tokio::test]
    async fn every_route_is_served_under_the_prefix() {
        let app = TestApp::new_with_route_prefix("/api/v0/");

        for path in [
            "/api/v0",
            "/api/v0/",
            "/api/v0/network",
            "/api/v0/network/",
            "/api/v0/health",
        ] {
            let (status, _) = app.get_bytes(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
        }
    }

    #[tokio::test]
    async fn paths_outside_the_prefix_answer_invalid_path() {
        let app = TestApp::new_with_route_prefix("/api/v0");

        for path in [
            "/",
            "/network",
            "/health",
            "/api/v0x/network",
            "/api/v1/network",
        ] {
            assert_invalid_path(&app, path).await;
        }
    }

    #[tokio::test]
    async fn unmatched_paths_under_the_prefix_answer_invalid_path() {
        let app = TestApp::new_with_route_prefix("/api/v0");

        for path in [
            "/api/v0/nonexistent",
            "/api/v0/metrics",
            "/api/v0/blocks/latest/nope",
            "/api/v0/txs",
        ] {
            assert_invalid_path(&app, path).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use serde_json::{json, Value};

    use crate::test_support::TestApp;

    /// These paths match no route. `/metrics` was a route until the chain tip
    /// moved to the exported metrics. The next five paths are from issue
    /// #1323: unknown endpoints and paths with too few segments. The last path
    /// contains an empty segment in the middle. `NormalizePathLayer` removes
    /// only the slashes at the start and at the end of a path. As a result,
    /// the router receives `/blocks//latest` unchanged.
    const UNMATCHED_PATHS: &[&str] = &[
        "/metrics",
        "/nonexistent",
        "/foo/bar/baz",
        "/txs",
        "/blocks/latest/nope",
        "/blocks/epoch/2/slot",
        "/blocks//latest",
        "/blocks//txs/cbor",
        "/blocks/",
        "/blocks//",
    ];

    #[tokio::test]
    async fn unmatched_paths_answer_with_blockfrost_invalid_path() {
        let app = TestApp::new();

        for path in UNMATCHED_PATHS {
            let (status, bytes) = app.get_bytes(path).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "unexpected status {status} for {path} with body: {}",
                String::from_utf8_lossy(&bytes)
            );

            let body: Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| panic!("no json body for {path}"));
            assert_eq!(
                body,
                json!({
                    "status_code": 400,
                    "error": "Bad Request",
                    "message": "Invalid path. Please check https://docs.txpipe.io/dolos/apis/minibf",
                }),
                "unexpected body for {path}"
            );
        }
    }

    /// An empty block segment is a malformed hash on the routes Blockfrost
    /// answers that way. `/blocks//txs/cbor` is an invalid path there, see
    /// `UNMATCHED_PATHS`. Checked against live Blockfrost on 2026-11-18.
    #[tokio::test]
    async fn an_empty_block_hash_is_malformed() {
        let app = TestApp::new();

        for path in [
            "/blocks//txs",
            "/blocks//txs?count=1",
            "/blocks//addresses",
            "/blocks//next",
            "/blocks//previous",
        ] {
            let (status, bytes) = app.get_bytes(path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");

            let body: Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| panic!("no json body for {path}"));
            assert_eq!(
                body,
                json!({
                    "status_code": 400,
                    "error": "Bad Request",
                    "message": "Missing or malformed block hash.",
                }),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn a_stringified_object_segment_answers_invalid_path() {
        let app = TestApp::new();

        for path in [
            "/addresses/%5Bobject%20Object%5D",
            "/addresses/%5Bobject%20Object%5D/utxos",
            "/addresses/%5bobject%20Object%5d/transactions",
        ] {
            let (status, bytes) = app.get_bytes(path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");

            let body: Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| panic!("no json body for {path}"));
            assert_eq!(
                body,
                json!({
                    "status_code": 400,
                    "error": "Bad Request",
                    "message": "Invalid path. Please check https://docs.txpipe.io/dolos/apis/minibf",
                }),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn other_malformed_addresses_keep_the_address_message() {
        let app = TestApp::new();

        for path in [
            "/addresses/%5Bobject%20Array%5D",
            "/addresses/%5Bobject%20Object%5Dx/utxos",
            "/addresses/not_an_address",
        ] {
            let (status, bytes) = app.get_bytes(path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");

            let body: Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| panic!("no json body for {path}"));
            assert_eq!(
                body["message"],
                json!("Invalid address for this network or malformed address format."),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn trailing_slash_is_trimmed_before_routing() {
        let app = TestApp::new();

        // `/blocks/latest/` normalizes to `/blocks/latest` and resolves, the
        // same 200 Blockfrost returns — a regression guard for the layer order.
        let (status, _) = app.get_bytes("/blocks/latest/").await;
        assert_eq!(status, StatusCode::OK);

        // `/blocks/slot/` normalizes to `/blocks/slot`, which the
        // `/blocks/{hash_or_number}` route rejects as a malformed hash (the
        // same 400 Blockfrost returns), not the invalid-path fallback.
        let (status, bytes) = app.get_bytes("/blocks/slot/").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let body: Value = serde_json::from_slice(&bytes).expect("json body for /blocks/slot/");
        assert_eq!(body["message"], json!("Missing or malformed block hash."));
    }

    #[tokio::test]
    async fn get_tx_batch_reads_each_body_once_however_many_of_its_txs_are_asked() {
        use std::sync::atomic::Ordering;

        use dolos_core::{
            config::MinibfConfig, indexes::ArchiveIndexDelta, ArchiveStore as _,
            ArchiveWriter as _, ChainPoint, Domain as _,
        };
        use dolos_testing::{
            measured::MeasuredStores,
            synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
            toy_domain::{MemoryStores, ToyDomain, ToyStores as _},
        };
        use pallas::ledger::traverse::MultiEraBlock;

        use crate::Facade;

        let domain = ToyDomain::with_stores(
            ToyDomain::new(None, None).genesis(),
            dolos_cardano::CardanoLogicConfig::default(),
            None,
            None,
            MeasuredStores::new(MemoryStores::open()),
        );
        let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 3,
            txs_per_block: 4,
            ..Default::default()
        });
        let writer = domain.archive().start_writer().unwrap();
        let mut hashes = Vec::new();
        let mut indexes = Vec::new();
        for raw in &blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            let tx_hashes: Vec<_> = block.txs().iter().map(|tx| tx.hash()).collect();
            writer
                .apply(&ChainPoint::Specific(block.slot(), block.hash()), raw)
                .unwrap();
            indexes.push(ArchiveIndexDelta {
                slot: block.slot(),
                block_hash: block.hash().to_vec(),
                block_number: Some(block.number()),
                tx_hashes: tx_hashes.iter().map(|hash| hash.to_vec()).collect(),
                tags: Vec::new(),
            });
            hashes.extend(tx_hashes);
        }
        writer.apply_index(&indexes).unwrap();
        writer.commit().unwrap();

        let reads = || {
            domain
                .archive()
                .counters
                .block_reads
                .load(Ordering::Relaxed)
        };
        let facade = Facade {
            inner: domain.clone(),
            config: MinibfConfig::new("[::]:0".parse().expect("invalid listen address")),
        };

        let before = reads();
        let txs = facade.get_tx_batch(hashes.iter().copied()).await.unwrap();

        assert_eq!(txs.len(), 12);
        assert!(txs.values().all(Option::is_some));
        assert_eq!(reads() - before, 3);
    }
}

#[cfg(test)]
mod content_type_tests {
    use axum::{
        body::Body,
        http::{header, HeaderMap, Method, Request, StatusCode},
        response::IntoResponse as _,
    };
    use http_body_util::BodyExt as _;

    use crate::test_support::TestApp;

    const JSON: &str = "application/json; charset=utf-8";

    const XPUB: &str = "7ec9738746cb4708df52a455b43aa3fdee8955abaf37f68ffc79bb84fbf9e1b39d77e2deb9749faf890ff8326d350ed3fd0e4aa271b35cad063692af87102152";

    fn content_type(headers: &HeaderMap) -> Option<&str> {
        headers
            .get(header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap())
    }

    async fn assert_utf8_json(app: &TestApp, path: &str) -> StatusCode {
        let (status, headers, body) = app.get_with_headers(path).await;
        assert_eq!(content_type(&headers), Some(JSON), "{path}");
        serde_json::from_slice::<serde_json::Value>(&body).expect(path);
        status
    }

    /// Every route family serves its JSON bodies, from `Json`, `DirectJson`
    /// and `IntegralJson` handlers, as UTF-8 JSON, as hosted Blockfrost does.
    #[tokio::test]
    async fn json_bodies_are_served_as_utf8_json() {
        let app = TestApp::new();
        let v = app.vectors().clone();

        for path in [
            "/health".to_string(),
            "/genesis".to_string(),
            "/network".to_string(),
            format!("/accounts/{}", v.stake_address),
            format!("/accounts/{}/addresses/total", v.stake_address),
            format!("/addresses/{}", v.address),
            format!("/assets/{}", v.asset_unit),
            format!("/blocks/{}", v.block_hash),
            "/epochs/latest".to_string(),
            "/epochs/latest/parameters".to_string(),
            format!("/governance/dreps/{}", v.drep_id),
            format!("/metadata/txs/labels/{}", v.metadata_label),
            format!("/pools/{}", v.pool_id),
            format!("/scripts/{}", v.script_hash),
            format!("/scripts/{}/json", v.script_hash),
            format!("/txs/{}", v.tx_hash),
            format!("/utils/addresses/xpub/{XPUB}/0/0"),
        ] {
            assert_eq!(
                assert_utf8_json(&app, &path).await,
                StatusCode::OK,
                "{path}"
            );
        }
    }

    /// Error bodies are JSON too, and carry the same content type.
    #[tokio::test]
    async fn json_errors_are_served_as_utf8_json() {
        let app = TestApp::new();

        for path in [
            "/nonexistent",
            "/network/nonexistent",
            "/accounts/not-a-stake-address",
            "/addresses/not-an-address",
            "/assets/zz",
            "/blocks/zz",
            "/epochs/zz",
            "/epochs/999999/parameters",
            "/governance/proposals/zz",
            "/pools/zz",
            "/scripts/zz",
            "/metadata/txs/labels?count=0",
            "/metadata/txs/labels/9999999999",
            "/utils/addresses/xpub/zz/0/0",
        ] {
            let status = assert_utf8_json(&app, path).await;
            assert!(status.is_client_error(), "{path}: {status}");
        }
    }

    /// A route asked with a method it does not serve answers what an unknown
    /// path answers, under a route prefix too. The POST route keeps its method.
    #[tokio::test]
    async fn a_wrong_method_answers_invalid_path() {
        for (app, prefix) in [
            (TestApp::new(), ""),
            (TestApp::new_with_route_prefix("/api/v0"), "/api/v0"),
        ] {
            for (method, path) in [
                (Method::POST, "/health"),
                (Method::POST, "/network"),
                (Method::POST, "/blocks/latest"),
                (Method::POST, "/epochs/latest"),
                (Method::POST, "/governance/dreps"),
                (Method::POST, &format!("/txs/{}", "0".repeat(64))),
                (Method::DELETE, "/health"),
                (Method::GET, "/tx/submit"),
            ] {
                let path = format!("{prefix}{path}");
                let request = Request::builder()
                    .method(method.clone())
                    .uri(&path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap();
                let (status, headers, bytes) = app.respond(request).await;

                assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {path}");
                assert_eq!(content_type(&headers), Some(JSON), "{method} {path}");
                let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    body["message"],
                    "Invalid path. Please check https://docs.txpipe.io/dolos/apis/minibf",
                    "{method} {path}"
                );
            }

            // `/tx/submit` still takes a POST, and refuses a body not declared as CBOR
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("{prefix}/tx/submit"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap();
            let (status, _, _) = app.respond(request).await;
            assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
    }

    /// A response that is not JSON keeps its own content type, or none.
    #[tokio::test]
    async fn other_bodies_keep_their_content_type() {
        let response = super::json_charset(StatusCode::NO_CONTENT.into_response()).await;
        assert_eq!(content_type(response.headers()), None);

        for media_type in [
            "application/cbor",
            "text/plain; charset=utf-8",
            "application/json; charset=utf-8",
            "application/ld+json",
        ] {
            let response = ([(header::CONTENT_TYPE, media_type)], "body").into_response();
            let response = super::json_charset(response).await;
            assert_eq!(content_type(response.headers()), Some(media_type));
        }
    }

    /// The layer changes the header only: the body goes out byte for byte.
    #[tokio::test]
    async fn json_body_is_unchanged() {
        let body = r#"{"b":1,"a":"ü"}"#;
        let response = ([(header::CONTENT_TYPE, "application/json")], body).into_response();
        let response = super::json_charset(response).await;
        assert_eq!(content_type(response.headers()), Some(JSON));
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(bytes.as_ref(), body.as_bytes());
    }
}
