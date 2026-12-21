//! Cache-warming phase of `dolos bootstrap`, driven by `[bootstrap.cache]`.

use std::collections::HashSet;

use dolos_cardano::networks::KnownNetwork;
use dolos_core::{
    config::{BootstrapCacheConfig, BootstrapConfig, RootConfig, OFFCHAIN_CACHE_NAMESPACES},
    CacheDiskTier, Domain, TieredCache,
};
use dolos_snapshot::{node::anchors_source, restore::Source as RestoreSource};
use miette::{bail, Context as _, IntoDiagnostic as _};
use tracing::{info, warn};

use crate::{
    cache::{self, AnchorsOrigin, OutsideSource, Pace, Source, WarmRecord},
    registry::CredentialArgs,
};

/// Outcome of `[bootstrap.cache]` for the final `bootstrap:` summary line.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct CacheSummary {
    pub skipped: Vec<String>,
    pub adopted: Vec<String>,
    pub warmed: Vec<String>,
    pub failed: Vec<String>,
}

impl CacheSummary {
    pub(super) fn format_clauses(&self) -> Option<String> {
        let mut clauses = Vec::new();
        for (label, items) in [
            ("skipped", &self.skipped),
            ("adopted", &self.adopted),
            ("warmed", &self.warmed),
            ("failed", &self.failed),
        ] {
            if !items.is_empty() {
                clauses.push(format!("{label} {}", items.join(", ")));
            }
        }
        (!clauses.is_empty()).then(|| format!("cache: {}", clauses.join("; ")))
    }
}

fn describe_failures(failed: &[(String, String)]) -> String {
    let Some((_, first)) = failed.first() else {
        return String::new();
    };
    if failed.len() == 1 {
        first.clone()
    } else {
        format!("{first} ({} keys failed)", failed.len())
    }
}

fn resolve_outside(
    bootstrap: &BootstrapConfig,
    cache_cfg: &BootstrapCacheConfig,
    creds: &CredentialArgs,
    network: Option<&'static KnownNetwork>,
) -> miette::Result<OutsideSource> {
    let official = network.map(|known| known.stelae.registry);
    let resolved = anchors_source(Some(bootstrap), official)
        .map_err(|error| miette::miette!("resolving anchors source: {error}"))?;

    let stelae = bootstrap.stelae.as_ref();
    let explicit = stelae.and_then(|s| s.source.as_deref()).is_some();
    let scratch_dir = stelae.and_then(|s| s.scratch_dir.clone());

    let (origin, insecure, allow_absent) = match resolved {
        Some(anchors) => {
            let origin = match anchors.source {
                RestoreSource::Dir(path) => AnchorsOrigin::Dir(path),
                RestoreSource::Repo(repo) => AnchorsOrigin::Repo(repo),
            };
            (Some(origin), anchors.insecure, !explicit)
        }
        None => (None, false, true),
    };

    // Validate invocation credentials up front when an OCI anchors repository
    // is configured, so a bad credentials file stops `every_start` too.
    let uses_offchain = cache_cfg
        .once
        .iter()
        .chain(&cache_cfg.every_start)
        .any(|ns| OFFCHAIN_CACHE_NAMESPACES.contains(&ns.as_str()));
    if uses_offchain {
        if let Some(AnchorsOrigin::Repo(repo)) = &origin {
            creds.auth(repo, network)?;
        }
    }

    Ok(OutsideSource::for_bootstrap(
        origin,
        insecure,
        creds.clone(),
        allow_absent,
        scratch_dir,
        network,
    ))
}

/// Warms `namespace`, returning `Ok(true)` if warmed, `Ok(false)` if skipped
/// (nothing cacheable yet or no anchors repository), or `Err` on failure.
async fn warm_one<D, T>(
    domain: &D,
    namespaces: &cache::Namespaces<D>,
    namespace: &str,
    outside: &OutsideSource,
    record: WarmRecord,
) -> miette::Result<bool>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let cache_use = namespaces.use_of(namespace)?;
    if cache_use
        .current_watermark(domain)
        .map_err(|error| miette::miette!("{error}"))?
        .is_none()
    {
        info!(
            namespace,
            "nothing in namespace can be cached yet, skipping"
        );
        return Ok(false);
    }

    let default_outside = OutsideSource::default();
    let outside = if cache_use.outside_source() {
        outside
    } else {
        &default_outside
    };

    let warmed = cache::warm_paced_from_recording(
        domain,
        namespaces,
        namespace,
        &Source::Scan,
        outside,
        Pace::default(),
        record,
    )
    .await?;

    if let Some(reason) = warmed.no_repository {
        info!(namespace, reason, "no anchors repository; skipping warm");
        return Ok(false);
    }
    if !warmed.failed.is_empty() {
        bail!("{}", describe_failures(&warmed.failed));
    }

    info!(
        namespace,
        keys = warmed.keys,
        kept = warmed.kept,
        current = warmed.current,
        "warmed cache namespace"
    );
    Ok(true)
}

async fn warm_all<D, T>(
    domain: &D,
    cache_cfg: &BootstrapCacheConfig,
    outside: &OutsideSource,
) -> miette::Result<CacheSummary>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let namespaces = cache::register(domain)?;
    let disk = domain.cache().disk();

    // Batch-adopt before any warm runs so warming one namespace cannot create
    // `cache-warmed` before another pre-table namespace is checked.
    let once_versions: Vec<(&str, u32)> = cache_cfg
        .once
        .iter()
        .filter_map(|ns| {
            domain
                .cache()
                .namespace_version(ns)
                .map(|version| (ns.as_str(), version))
        })
        .collect();
    let adopted = disk
        .adopt_prewarmed(&once_versions)
        .into_diagnostic()
        .context("adopting pre-table cache namespaces")?;

    let mut summary = CacheSummary::default();
    let mut adopted_set = HashSet::with_capacity(adopted.len());
    for (ns, entries) in adopted {
        info!(namespace = %ns, entries, "adopted populated cache namespace");
        adopted_set.insert(ns.clone());
        summary.adopted.push(ns);
    }

    for ns in &cache_cfg.once {
        if adopted_set.contains(ns.as_str()) {
            continue;
        }
        if let Some(version) = domain.cache().namespace_version(ns) {
            if disk
                .warmed(ns)
                .into_diagnostic()?
                .is_some_and(|record| record.version == version)
            {
                summary.skipped.push(ns.clone());
                continue;
            }
        }
        if warm_one(domain, &namespaces, ns, outside, WarmRecord::Stamp)
            .await
            .with_context(|| format!("warming cache namespace `{ns}`"))?
        {
            summary.warmed.push(ns.clone());
        } else {
            summary.skipped.push(ns.clone());
        }
    }

    for ns in &cache_cfg.every_start {
        match warm_one(domain, &namespaces, ns, outside, WarmRecord::DoNotStamp).await {
            Ok(true) => summary.warmed.push(ns.clone()),
            Ok(false) => summary.skipped.push(ns.clone()),
            Err(cause) => {
                warn!(namespace = ns, %cause, "cache warm failed; continuing");
                summary.failed.push(ns.clone());
            }
        }
    }

    Ok(summary)
}

/// Opens the domain offline, adopts any pre-table `once` namespaces, warms
/// `[bootstrap.cache].once` and `[bootstrap.cache].every_start`, and shuts the
/// domain down cleanly.
pub(super) fn run(
    config: &RootConfig,
    bootstrap: &BootstrapConfig,
    cache_cfg: &BootstrapCacheConfig,
    creds: &CredentialArgs,
    network: Option<&'static KnownNetwork>,
) -> miette::Result<CacheSummary> {
    let outside = resolve_outside(bootstrap, cache_cfg, creds, network)?;
    let runtime = tokio::runtime::Runtime::new()
        .into_diagnostic()
        .context("starting runtime for cache warm")?;

    runtime.block_on(async {
        let domain = cache::open_offline(config)?;
        let result = warm_all(&domain, cache_cfg, &outside).await;
        let shutdown = domain
            .shutdown()
            .into_diagnostic()
            .context("shutting down stores after cache warm");

        match (result, shutdown) {
            (Ok(summary), Ok(())) => Ok(summary),
            (Err(err), Ok(())) => Err(err),
            (Ok(_), Err(err)) => Err(err),
            (Err(err), Err(shutdown_err)) => {
                warn!(%shutdown_err, "failed to shut down stores after cache warm error");
                Err(err)
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use dolos_cardano::networks;
    use dolos_core::config::StelaeBootstrapConfig;

    use super::*;

    #[test]
    fn resolve_outside_derives_anchors_from_stelae_or_official_registry() {
        let creds = CredentialArgs::default();

        let empty_cache = BootstrapCacheConfig::default();
        let explicit_dir = BootstrapConfig {
            stelae: Some(StelaeBootstrapConfig {
                source: Some("file:///srv/snap".into()),
                scratch_dir: Some(PathBuf::from("/var/scratch")),
                ..Default::default()
            }),
            cache: None,
        };
        let out = resolve_outside(
            &explicit_dir,
            &empty_cache,
            &creds,
            Some(&networks::PREVIEW),
        )
        .unwrap();
        assert_eq!(
            out.origin,
            Some(AnchorsOrigin::Dir(
                PathBuf::from("/srv/snap").join("anchors")
            ))
        );
        assert!(!out.insecure);
        assert!(out.pre_resolved);
        assert!(!out.allow_absent);
        assert_eq!(out.scratch_dir, Some(PathBuf::from("/var/scratch")));
        assert_eq!(out.network.map(|n| n.name), Some("preview"));

        let explicit_oci = BootstrapConfig {
            stelae: Some(StelaeBootstrapConfig {
                source: Some("oci://127.0.0.1:5000/cardano/preview".into()),
                insecure: true,
                ..Default::default()
            }),
            cache: None,
        };
        let out = resolve_outside(
            &explicit_oci,
            &empty_cache,
            &creds,
            Some(&networks::PREVIEW),
        )
        .unwrap();
        assert_eq!(
            out.origin.as_ref().map(ToString::to_string).as_deref(),
            Some("oci://127.0.0.1:5000/cardano/preview/anchors")
        );
        assert!(out.insecure);
        assert!(!out.allow_absent);

        // Cache-only on a known network falls back to its official anchors repo
        // with allow_absent = true.
        let cache_only = BootstrapConfig::default();
        let out =
            resolve_outside(&cache_only, &empty_cache, &creds, Some(&networks::PREVIEW)).unwrap();
        assert_eq!(
            out.origin.as_ref().map(ToString::to_string).as_deref(),
            Some("oci://oci.stelae.store/cardano/preview/anchors")
        );
        assert!(!out.insecure);
        assert!(out.pre_resolved);
        assert!(out.allow_absent);

        // Cache-only on a custom network resolves to no anchors repository.
        let out = resolve_outside(&cache_only, &empty_cache, &creds, None).unwrap();
        assert_eq!(out.origin, None);
        assert!(out.pre_resolved);
        assert!(out.allow_absent);
        assert!(out.network.is_none());
    }

    #[test]
    fn summary_formats_only_non_empty_clauses_in_order() {
        assert_eq!(CacheSummary::default().format_clauses(), None);

        let full = CacheSummary {
            skipped: vec!["totals".into()],
            adopted: vec!["assets".into()],
            warmed: vec!["pool-offchain".into(), "drep-offchain".into()],
            failed: vec!["proposal-offchain".into()],
        };
        assert_eq!(
            full.format_clauses().as_deref(),
            Some(
                "cache: skipped totals; adopted assets; warmed pool-offchain, drep-offchain; \
                 failed proposal-offchain"
            )
        );
    }
}
