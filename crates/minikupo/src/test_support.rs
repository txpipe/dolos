use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, HeaderMap, Method, Request, StatusCode},
    Router,
};
use dolos_core::{config::MinikupoConfig, import::ImportExt as _, Domain, QueryLimiter};
use dolos_testing::{
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig, SyntheticVectors},
    toy_domain::ToyDomain,
};
use http_body_util::BodyExt;
use tower::util::ServiceExt;

use dolos_core::telemetry::requests::{Family, RequestMetrics};
use dolos_testing::metrics::MetricsRecorder;

use crate::{build_router_with_metrics, metrics, Facade};

pub use dolos_testing::faults::TestFault;

pub struct TestDomainBuilder {
    domain: ToyDomain,
    vectors: SyntheticVectors,
}

impl TestDomainBuilder {
    pub fn new_with_synthetic(mut cfg: SyntheticBlockConfig) -> Self {
        let genesis = Arc::new(dolos_cardano::include::preview::load());
        let min_slot = {
            let temp = ToyDomain::new_with_genesis_and_config(
                genesis.clone(),
                dolos_cardano::CardanoLogicConfig::default(),
                None,
                None,
            );
            let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(temp.state())
                .expect("era summary");
            summary.epoch_start(2)
        };

        if cfg.slot < min_slot {
            cfg.slot = min_slot;
        }

        let (blocks, vectors, chain_config) = build_synthetic_blocks(cfg);
        let domain = ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None);
        domain
            .import_blocks(blocks)
            .expect("failed to import synthetic blocks");

        Self { domain, vectors }
    }

    pub fn finish(self) -> (ToyDomain, SyntheticVectors) {
        (self.domain, self.vectors)
    }
}

pub struct TestApp {
    router: Router,
    domain: dolos_testing::faults::FaultyToyDomain,
    vectors: SyntheticVectors,
    metrics: MetricsRecorder,
}

/// The router over `inner` configured by `config`, recording its requests
/// and match refusals on `recorder`.
pub fn router<D>(inner: D, config: MinikupoConfig, recorder: &MetricsRecorder) -> Router
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let meter = recorder.meter(metrics::METER);
    let requests = RequestMetrics::with_meter(Family::Http, &meter, metrics::SURFACE);
    let facade = Facade {
        inner,
        config,
        metrics: metrics::MatchMetrics::with_meter(&meter),
    };

    build_router_with_metrics(facade, requests)
}

impl TestApp {
    pub fn new() -> Self {
        Self::new_with_fault(None)
    }

    pub fn new_with_fault(fault: Option<TestFault>) -> Self {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };

        Self::new_with_cfg_and_fault(cfg, fault)
    }

    #[allow(dead_code)]
    pub fn new_with_cfg(cfg: SyntheticBlockConfig) -> Self {
        Self::new_with_cfg_and_fault(cfg, None)
    }

    pub fn new_with_cfg_and_fault(cfg: SyntheticBlockConfig, fault: Option<TestFault>) -> Self {
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();

        let domain = match fault {
            Some(fault) => dolos_testing::faults::FaultyToyDomain::new(domain, fault),
            None => dolos_testing::faults::FaultyToyDomain::new(domain, TestFault::None),
        };

        let metrics = MetricsRecorder::default();
        let router = router(domain.clone(), test_config(), &metrics);

        Self {
            metrics,
            router,
            domain,
            vectors,
        }
    }

    /// App on a query limiter of `limiter` whose requests time out after
    /// `request_timeout_seconds`.
    pub fn new_admitting(
        fault: Option<TestFault>,
        limiter: QueryLimiter,
        request_timeout_seconds: u64,
    ) -> Self {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
        let domain = dolos_testing::faults::FaultyToyDomain::new(
            domain.with_query_limiter(limiter),
            fault.unwrap_or_default(),
        );

        let metrics = MetricsRecorder::default();
        let router = router(
            domain.clone(),
            test_config().with_request_timeout_seconds(request_timeout_seconds),
            &metrics,
        );

        Self {
            metrics,
            router,
            domain,
            vectors,
        }
    }

    pub async fn get_response(&self, path: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
        self.get_response_with_accept(path, None).await
    }

    pub async fn get_response_with_accept(
        &self,
        path: &str,
        accept: Option<&str>,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let mut req = Request::builder().method(Method::GET).uri(path);

        if let Some(accept) = accept {
            req = req.header(header::ACCEPT, accept);
        }

        let req = req.body(Body::empty()).expect("failed to build request");
        let res = self
            .router
            .clone()
            .oneshot(req)
            .await
            .expect("request failed");

        let status = res.status();
        let headers = res.headers().clone();
        let bytes = res
            .into_body()
            .collect()
            .await
            .expect("failed to read response body")
            .to_bytes();

        (status, headers, bytes.to_vec())
    }

    pub async fn get_bytes(&self, path: &str) -> (StatusCode, Vec<u8>) {
        let (status, _, bytes) = self.get_response(path).await;
        (status, bytes)
    }

    /// The status of `request`, its body read to the end.
    pub async fn send(&self, request: Request<Body>) -> StatusCode {
        let res = self
            .router
            .clone()
            .oneshot(request)
            .await
            .expect("request failed");

        let status = res.status();
        res.into_body()
            .collect()
            .await
            .expect("failed to read response body");
        status
    }

    /// The exported points of the request instrument `name`; see
    /// [`MetricsRecorder::points_of`].
    pub fn metric_points(&self, name: &str) -> Vec<String> {
        self.metrics.points_of(name)
    }

    pub fn vectors(&self) -> &SyntheticVectors {
        &self.vectors
    }

    pub fn domain(&self) -> &dolos_testing::faults::FaultyToyDomain {
        &self.domain
    }
}

fn test_config() -> MinikupoConfig {
    MinikupoConfig::new("[::]:0".parse().expect("invalid listen address"))
}
