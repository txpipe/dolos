use axum::{
    extract::Request,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router, ServiceExt,
};
use dolos_cardano::indexes::{AsyncCardanoQueryExt, ScriptLanguage as CardanoLanguage};
use dolos_core::telemetry::requests::RequestMetrics;
use dolos_core::{config::MinikupoConfig, AsyncQueryFacade, CancelToken, Domain, ServeError};
use pallas::{codec::minicbor, crypto::hash::Hash};
use std::ops::Deref;
use tower_http::{
    cors::CorsLayer, normalize_path::NormalizePathLayer, timeout::TimeoutLayer, trace,
};
use tracing::Level;

use crate::types::BadRequest;

#[cfg(test)]
mod heavy_scan_tests;
mod metrics;
pub mod patterns;
mod routes;
#[cfg(test)]
mod test_support;
mod types;

#[derive(Clone)]
pub struct Facade<D: Domain> {
    pub inner: D,
    pub config: MinikupoConfig,
    pub(crate) metrics: metrics::MatchMetrics,
}

impl<D: Domain> Deref for Facade<D> {
    type Target = D;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

fn map_script_language(language: CardanoLanguage) -> Option<types::ScriptLanguage> {
    match language {
        CardanoLanguage::Native => Some(types::ScriptLanguage::Native),
        CardanoLanguage::PlutusV1 => Some(types::ScriptLanguage::PlutusV1),
        CardanoLanguage::PlutusV2 => Some(types::ScriptLanguage::PlutusV2),
        CardanoLanguage::PlutusV3 => Some(types::ScriptLanguage::PlutusV3),
        // Kupo has no language string for PlutusV4 yet; leave it out.
        CardanoLanguage::PlutusV4 => None,
    }
}

impl<D: Domain> Facade<D> {
    pub fn query(&self) -> AsyncQueryFacade<D>
    where
        D: Clone + Send + Sync + 'static,
    {
        AsyncQueryFacade::new(self.inner.clone())
    }

    pub async fn resolve_script(
        &self,
        script_hash: &Hash<28>,
    ) -> Result<Option<types::Script>, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let script = self
            .query()
            .script_by_hash(script_hash)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(script.and_then(|data| {
            let language = map_script_language(data.language)?;

            Some(types::Script {
                language,
                script: hex::encode(data.script),
            })
        }))
    }

    pub async fn resolve_datum(
        &self,
        datum_hash: &Hash<32>,
    ) -> Result<Option<types::Datum>, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let datum = self
            .query()
            .plutus_data(datum_hash)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let datum = datum
            .map(minicbor::to_vec)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .map(|bytes| types::Datum {
                datum: hex::encode(bytes.as_slice()),
            });

        Ok(datum)
    }
}

pub struct Driver;

pub fn build_router<D>(cfg: MinikupoConfig, domain: D) -> Router
where
    D: Domain + Clone + Send + Sync + 'static,
{
    build_router_with_facade(Facade {
        inner: domain,
        config: cfg,
        metrics: metrics::MatchMetrics::new(),
    })
}

pub(crate) fn build_router_with_facade<D>(facade: Facade<D>) -> Router
where
    D: Domain + Clone + Send + Sync + 'static,
{
    build_router_with_metrics(facade, metrics::request_metrics())
}

/// The router, recording its requests on `requests`.
pub(crate) fn build_router_with_metrics<D>(facade: Facade<D>, requests: RequestMetrics) -> Router
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let permissive_cors = facade.config.permissive_cors();
    let request_timeout = facade.config.request_timeout();
    let app = Router::new()
        .merge(api_router::<D>())
        .nest("/v1", api_router::<D>())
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
                        target: "minikupo",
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
                            target: "minikupo",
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

    app.layer(NormalizePathLayer::trim_trailing_slash())
}

fn api_router<D>() -> Router<Facade<D>>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/matches/{*pattern}", get(routes::matches::by_pattern::<D>))
        .route("/datums/{datum-hash}", get(routes::datums::by_hash::<D>))
        .route("/scripts/{script-hash}", get(routes::scripts::by_hash::<D>))
        .route("/metadata/{slot-no}", get(routes::metadata::by_slot::<D>))
}

impl<D: Domain, C: CancelToken> dolos_core::Driver<D, C> for Driver
where
    D: Clone + Send + Sync + 'static,
{
    type Config = MinikupoConfig;

    async fn run(cfg: Self::Config, domain: D, cancel: C) -> Result<(), ServeError> {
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

/// Gives the deadline's bodiless 504 a `hint`, as Kupo's errors carry.
async fn timeout_body(response: Response) -> Response {
    let bodiless = response.status() == StatusCode::GATEWAY_TIMEOUT
        && !response.headers().contains_key(header::CONTENT_TYPE);

    if !bodiless {
        return response;
    }

    (
        StatusCode::GATEWAY_TIMEOUT,
        Json(BadRequest {
            hint: Some("The request took longer than this node's deadline.".into()),
        }),
    )
        .into_response()
}

/// Every heavy-scan slot stayed taken for the whole admission queue.
pub(crate) fn heavy_scan_limit() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        Json(BadRequest {
            hint: Some("The node is serving its limit of heavy requests. Retry later.".into()),
        }),
    )
        .into_response()
}

pub(crate) fn bad_request(hint: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(BadRequest {
            hint: Some(hint.into()),
        }),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_script_language_maps_conway_and_omits_plutus_v4() {
        assert_eq!(
            map_script_language(CardanoLanguage::Native),
            Some(types::ScriptLanguage::Native)
        );
        assert_eq!(
            map_script_language(CardanoLanguage::PlutusV1),
            Some(types::ScriptLanguage::PlutusV1)
        );
        assert_eq!(
            map_script_language(CardanoLanguage::PlutusV2),
            Some(types::ScriptLanguage::PlutusV2)
        );
        assert_eq!(
            map_script_language(CardanoLanguage::PlutusV3),
            Some(types::ScriptLanguage::PlutusV3)
        );
        assert_eq!(map_script_language(CardanoLanguage::PlutusV4), None);
    }
}
