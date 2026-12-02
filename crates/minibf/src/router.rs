//! The router: every route minibf serves, under the configured prefix, with
//! the layers around them.

use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    middleware::Next,
    response::{IntoResponse as _, Response},
    routing::{get, post},
    Router,
};
use dolos_cardano::model::{
    gov::GovState, AccountState, DRepState, EpochState, MetadataLabelState, PoolState,
    ProposalState,
};
use tower::Layer;
use tower_http::{
    cors::CorsLayer, normalize_path::NormalizePathLayer, timeout::TimeoutLayer, trace,
};
use tracing::Level;

use dolos_core::{
    config::MinibfConfig, telemetry::requests::RequestMetrics, Domain, QueryLimiter, SubmitExt,
};

use crate::{error, metrics, offchain, routes, Facade};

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
    if let Err(error) = routes::network::register_cache(facade.cache()) {
        tracing::error!(%error, "failed to register the /network cache namespace");
    }

    offchain::register(facade.cache());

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
        .route(
            "/pools/extended",
            get(routes::pools::all_extended::<D>).layer(heavy.clone()),
        )
        .route("/pools/retiring", get(routes::pools::all_retiring::<D>))
        .route("/pools/retired", get(routes::pools::all_retired::<D>))
        .route("/pools", get(routes::pools::all::<D>))
        .route(
            "/pools/{id}",
            get(routes::pools::by_id::<D>).layer(heavy.clone()),
        )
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
        );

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
        .layer(TimeoutLayer::with_status_code(
            StatusCode::GATEWAY_TIMEOUT,
            request_timeout,
        ))
        .layer(axum::middleware::map_response(timeout_body))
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
}
