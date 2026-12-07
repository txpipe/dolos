//! The cache's hit and miss counters, collected through an in-memory exporter.
//!
//! The counters register on the global meter provider when a cache is built,
//! so this binary holds one test: the provider is installed before any cache.

use std::time::Duration;

use dolos_core::{
    config::CacheConfig, telemetry, CacheEntry, CacheNamespace, CacheStore, FillError,
    QueryLimiter, TieredCache,
};
use opentelemetry::global;
use opentelemetry_sdk::metrics::{
    data::{AggregatedMetrics, MetricData},
    InMemoryMetricExporter, SdkMeterProvider,
};

/// Every `name{namespace,tier} value` point of the cache's counters.
fn collect(provider: &SdkMeterProvider, exporter: &InMemoryMetricExporter) -> Vec<String> {
    exporter.reset();
    provider.force_flush().unwrap();

    let mut points = Vec::new();

    for resource in exporter.get_finished_metrics().unwrap() {
        for scope in resource.scope_metrics() {
            if scope.scope().name() != telemetry::METER {
                continue;
            }

            for metric in scope.metrics() {
                let name = metric.name();

                if name != "dolos.cache.hits" && name != "dolos.cache.misses" {
                    continue;
                }

                let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                    panic!("{name} is not a u64 sum");
                };

                for point in sum.data_points() {
                    let mut attributes: Vec<_> = point
                        .attributes()
                        .map(|kv| format!("{}={}", kv.key, kv.value))
                        .collect();
                    attributes.sort();
                    points.push(format!(
                        "{name}{{{}}} {}",
                        attributes.join(","),
                        point.value()
                    ));
                }
            }
        }
    }

    points.sort();
    points
}

async fn filled() -> Result<CacheEntry, FillError> {
    Ok(CacheEntry::new("filled", 1))
}

#[tokio::test]
async fn a_stale_entry_that_is_not_served_counts_as_a_miss() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    global::set_meter_provider(provider.clone());

    let cache = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());
    let stale = CacheNamespace::tip_scoped("stale", 1, Duration::ZERO);
    let fresh = CacheNamespace::tip_scoped("fresh", 1, Duration::from_secs(3600));
    let inline = CacheNamespace::tip_scoped("stale-inline", 1, Duration::ZERO);
    let now = CacheNamespace::tip_scoped("stale-now", 1, Duration::ZERO);

    for ns in [&stale, &fresh, &inline, &now] {
        cache.register(ns.clone()).unwrap();
    }

    for ns in [&stale, &fresh, &inline, &now] {
        cache
            .replace(ns.name, b"key", CacheEntry::new("value", 1))
            .unwrap();
    }

    for _ in 0..3 {
        assert_eq!(cache.get(stale.name, b"key"), None);
        assert!(cache.get(fresh.name, b"key").is_some());
    }

    // the stale entry is still held, and still served to a caller that asks
    // for it
    assert!(cache.peek(stale.name, b"key").is_some());

    // a fill over a stale entry does not serve it
    let value = cache.fill_inline(inline.name, b"key", filled()).await;
    assert_eq!(value.unwrap(), "filled");
    let value = cache
        .get_or_fill_now(now.name, b"key", filled(), Duration::from_secs(1))
        .await;
    assert_eq!(value.unwrap(), "filled");

    assert_eq!(
        collect(&provider, &exporter),
        [
            "dolos.cache.hits{namespace=fresh,tier=memory} 3",
            "dolos.cache.hits{namespace=stale,tier=memory} 1",
            "dolos.cache.misses{namespace=stale,tier=memory} 3",
            "dolos.cache.misses{namespace=stale-inline,tier=memory} 1",
            "dolos.cache.misses{namespace=stale-now,tier=memory} 1",
        ]
    );
}
