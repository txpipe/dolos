use axum::{extract::Request, http::StatusCode, ServiceExt};
use dolos_cardano::model::{
    gov::GovState, AccountState, DRepState, EpochState, MetadataLabelState, PoolState,
    ProposalState,
};

use dolos_core::{config::MinibfConfig, CancelToken, Domain, ServeError, SubmitExt};

#[cfg(test)]
mod dijkstra_tests;
mod drep_delegators;
mod error;
mod facade;
pub(crate) mod hacks;
#[cfg(test)]
mod heavy_scan_tests;
pub(crate) mod inputs;
mod live_stake;
pub(crate) mod mapping;
mod metrics;
pub(crate) mod offchain;
mod pagination;
mod router;
mod routes;
pub(crate) mod scan;
#[cfg(test)]
mod test_support;
pub(crate) mod token_registry;
pub(crate) mod utxos;

pub use facade::{BlockWithTx, BlockWithTxMap, Facade, TxMap};
pub use router::build_router;

/// Registers the DRep delegators namespace, as the router does, for tools that
/// work on the cache without serving.
pub use drep_delegators::register_cache as register_drep_delegators_cache;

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

pub struct Driver;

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
