//! `dolos cache`: fill, clear, inspect and check the disposable cache
//! (decision 0059) with the node stopped.
//!
//! Every subcommand opens the domain offline, registering the namespaces a
//! node registers. `clear` and `stats` work on each of them, and on those the
//! node leaves off, directly on the disk tier; `warm` and `verify` only on
//! those with a [`CacheUse`].

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use clap::{ArgGroup, Parser, Subcommand};
use dolos_cardano::{
    periods::{
        assets::{register_assets_cache, ASSETS},
        stats::{register_totals_cache, TOTALS},
    },
    pool_history::{register_pool_caches, POOL_BLOCKS, POOL_REGISTRATIONS},
};
use dolos_core::{
    cache::{Cost, FillError},
    config::{HistoryMode, RootConfig, StorageConfig},
    CacheDiskTier, CacheError, CacheStore as _, Domain, TieredCache,
};
use dolos_redb3::cache::RedbCacheTier;
use futures_util::{stream, StreamExt as _};
use miette::{bail, miette, Context as _, IntoDiagnostic as _};
use serde::Serialize;

use crate::{
    output::{FormatArgs, Unhealthy},
    registry::CredentialArgs,
};

mod uses;

pub use uses::{AnchorsOrigin, Assets, Built, CacheUse, OutsideSource, Totals, Watermark};
#[cfg(feature = "minibf")]
pub use uses::{DRepOffchain, PoolOffchain, ProposalOffchain};

#[derive(Debug, Subcommand)]
pub enum Command {
    /// builds a namespace's entries ahead of the reads that would miss them
    Warm(WarmArgs),

    /// wipes a namespace, or all, recording its keys for `warm --previous`
    Clear(ClearArgs),

    /// prints each namespace's entries, bytes on disk, format version and
    /// watermarks
    Stats(StatsArgs),

    /// rebuilds a sample of entries without the cache and compares them
    Verify(VerifyArgs),
}

#[derive(Debug, Parser)]
pub struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Args)]
#[command(group(ArgGroup::new("selection").required(true).args(["keys", "previous", "scan"])))]
pub struct WarmArgs {
    /// the namespace to warm
    #[arg(long)]
    namespace: String,

    /// a file of keys, one per line, in the namespace's text form
    #[arg(long)]
    keys: Option<PathBuf>,

    /// the keys the namespace held when it was last wiped
    #[arg(long)]
    previous: bool,

    /// the keys the namespace's use finds worth warming
    #[arg(long)]
    scan: bool,

    /// override the anchors repository itself (not a network root): `oci://HOST/PATH`, `file://DIR`, or a directory path
    #[arg(long, value_name = "SOURCE")]
    source: Option<AnchorsOrigin>,

    /// talk to the registry over plaintext HTTP rather than HTTPS
    #[arg(long, action)]
    insecure: bool,

    #[command(flatten)]
    credentials: CredentialArgs,
}

#[derive(Debug, clap::Args)]
#[command(group(ArgGroup::new("target").required(true).args(["namespace", "all"])))]
pub struct ClearArgs {
    /// the namespace to wipe
    #[arg(long)]
    namespace: Option<String>,

    /// wipe every namespace
    #[arg(long)]
    all: bool,
}

#[derive(Debug, clap::Args)]
pub struct StatsArgs {
    #[command(flatten)]
    format: FormatArgs,
}

#[derive(Debug, clap::Args)]
pub struct VerifyArgs {
    /// the namespace to check, every one with a use if omitted
    #[arg(long)]
    namespace: Option<String>,

    /// entries rebuilt per namespace
    #[arg(long, default_value_t = 100)]
    sample: usize,

    #[command(flatten)]
    format: FormatArgs,
}

#[tokio::main]
pub async fn run(config: &RootConfig, args: &Args) -> miette::Result<()> {
    crate::common::refuse_interrupted_restore(config)?;

    crate::common::setup_tracing_warnings()?;

    let domain = open_offline(config)?;
    let namespaces = register(&domain)?;

    match &args.command {
        Command::Warm(x) => {
            let source = match (&x.keys, x.previous) {
                (Some(path), _) => Source::Keys(path.clone()),
                (None, true) => Source::Previous,
                (None, false) => Source::Scan,
            };

            let outside = OutsideSource::new(x.source.clone(), x.insecure, x.credentials.clone());

            let warmed = warm_from(&domain, &namespaces, &x.namespace, &source, &outside).await?;
            print_warmed(&warmed)
        }
        Command::Clear(x) => {
            let target = match &x.namespace {
                Some(name) => Target::One(name),
                None => Target::All,
            };

            for (name, entries) in clear(&domain, &namespaces, &target)? {
                println!("{name}: wiped {entries} entries from disk");
            }

            Ok(())
        }
        Command::Stats(x) => crate::output::emit(&stats(&domain, &namespaces)?, &x.format),
        Command::Verify(x) => {
            let verified = verify(&domain, &namespaces, x.namespace.as_deref(), x.sample)?;
            report_verified(&verified, &x.format)
        }
    }
}

/// The domain the cache commands work on, once no other process holds the
/// cache file.
pub(crate) fn open_offline(config: &RootConfig) -> miette::Result<dolos::adapters::DomainAdapter> {
    ensure_offline(&config.storage)?;
    crate::common::setup_domain(config)
}

/// Fails while another process, such as a running node, holds the cache file,
/// and while the cache is off. It only probes the file's lock, so a cache of
/// another version is reset later, by the domain, once the state is admitted.
pub fn ensure_offline(storage: &StorageConfig) -> miette::Result<()> {
    let Some(dir) = storage.cache_path() else {
        bail!(
            help = "set `storage.cache.enabled = true`",
            "the cache is off"
        );
    };

    match RedbCacheTier::check_unheld(&dir) {
        Ok(_) => Ok(()),
        Err(CacheError::InUse(path)) => Err(miette!(
            help = "stop the node first, or wait for the other dolos command to finish: the cache commands run with the node stopped",
            "the cache file {path} is locked by another process: a running node, or another dolos command"
        )),
        Err(error) => Err(miette!("opening the cache: {error}")),
    }
}

/// A namespace a node leaves unregistered, and why.
#[derive(Debug, Clone, Copy)]
struct Off {
    name: &'static str,
    why: &'static str,
}

/// The namespaces registered on a domain, and the uses of those `warm` and
/// `verify` work on.
pub struct Namespaces<D> {
    uses: Vec<Arc<dyn CacheUse<D>>>,
    off: Vec<Off>,
}

impl<D: Domain> Namespaces<D> {
    pub(crate) fn use_of(&self, name: &str) -> miette::Result<Arc<dyn CacheUse<D>>> {
        self.check_on(name)?;

        if let Some(found) = self.uses.iter().find(|x| x.namespace() == name) {
            return Ok(found.clone());
        }

        let supported: Vec<_> = self.uses.iter().map(|x| x.namespace()).collect();

        let off: Vec<_> = self
            .off
            .iter()
            .map(|off| format!("{} is off: {}", off.name, off.why))
            .collect();

        match (supported.is_empty(), off.is_empty()) {
            (false, true) => bail!(
                "namespace {name} cannot be warmed or verified; these can: {}",
                supported.join(", ")
            ),
            (false, false) => bail!(
                "namespace {name} cannot be warmed or verified; these can: {} ({})",
                supported.join(", "),
                off.join("; ")
            ),
            (true, _) => bail!(
                "namespace {name} cannot be warmed or verified, and none can here ({})",
                off.join("; ")
            ),
        }
    }

    fn check_on(&self, name: &str) -> miette::Result<()> {
        match self.off.iter().find(|off| off.name == name) {
            Some(off) => bail!("namespace {name} is off: {}", off.why),
            None => Ok(()),
        }
    }
}

fn archive_off_reason(mode: HistoryMode) -> &'static str {
    match mode {
        HistoryMode::None => "history mode `none` keeps no archive",
        HistoryMode::Rolling => "rolling history prunes the archive",
        HistoryMode::Full => "the cache is off",
    }
}

/// Registers the namespaces a node registers.
pub fn register<D: Domain>(domain: &D) -> miette::Result<Namespaces<D>> {
    #[cfg(feature = "minibf")]
    {
        dolos_minibf::register_live_stake_cache(domain.cache()).into_diagnostic()?;
        dolos_minibf::register_drep_delegators_cache(domain.cache()).into_diagnostic()?;
        dolos_minibf::register_offchain_caches(domain.cache());
        dolos_minibf::register_token_registry_cache(domain.cache()).into_diagnostic()?;
    }

    let mut namespaces = Namespaces {
        uses: Vec::new(),
        off: Vec::new(),
    };
    let off_reason = archive_off_reason(domain.history_config().mode);

    if register_totals_cache(domain).into_diagnostic()? {
        let totals = Totals::new(domain).map_err(report)?;
        namespaces.uses.push(Arc::new(totals));
    } else {
        namespaces.off.push(Off {
            name: TOTALS.name,
            why: off_reason,
        });
    }

    if register_assets_cache(domain).into_diagnostic()? {
        let assets = Assets::new(domain).map_err(report)?;
        namespaces.uses.push(Arc::new(assets));
    } else {
        namespaces.off.push(Off {
            name: ASSETS.name,
            why: off_reason,
        });
    }

    if !register_pool_caches(domain).into_diagnostic()? {
        for ns in [POOL_REGISTRATIONS, POOL_BLOCKS] {
            namespaces.off.push(Off {
                name: ns.name,
                why: off_reason,
            });
        }
    }

    #[cfg(feature = "minibf")]
    {
        namespaces.uses.push(Arc::new(PoolOffchain::new()));
        namespaces.uses.push(Arc::new(DRepOffchain::new()));
        namespaces.uses.push(Arc::new(ProposalOffchain::new()));
    }

    Ok(namespaces)
}

fn report(error: FillError) -> miette::Report {
    miette!("{error}")
}

pub enum Source {
    Keys(PathBuf),
    Previous,
    Scan,
}

#[derive(Debug, Default)]
pub struct Warmed {
    pub namespace: &'static str,
    pub watermark: Watermark,
    pub outside_source: bool,
    /// Distinct keys of the source.
    pub keys: u64,
    /// Already stored at the watermark, so not rebuilt, and on disk after the
    /// run.
    pub current: u64,
    /// Built and on disk after the run.
    pub kept: u64,
    /// Bytes on disk of the kept entries' keys and values.
    pub bytes: u64,
    /// Built and not kept, below the admission threshold.
    pub below: u64,
    /// Built at or above the threshold, or already current, and not on disk
    /// after the run: the disk budget refused it, or evicted it for a later
    /// entry.
    pub refused: u64,
    /// Keys absent from the outside archive: nothing stored, no failure record.
    pub not_in_archive: u64,
    /// Archive bodies over the kind's size limit: nothing stored.
    pub over_limit: u64,
    /// Set when the network or repository holds no anchors snapshot.
    pub no_repository: Option<String>,
    pub failed: Vec<(String, String)>,
    pub took: Duration,
}

enum Warm {
    Current,
    Built(Cost),
    NotInArchive,
    OverLimit,
    NoRepository(String),
}

/// How often a running `warm` makes its entries durable, so an interrupted run
/// keeps what it built and a rerun resumes from there.
const FLUSH_EVERY: Duration = Duration::from_secs(30);

/// How `warm` paces a run: the keys it builds at once, and how often it
/// flushes.
#[derive(Debug, Clone, Copy)]
pub struct Pace {
    pub parallel: usize,
    pub flush_every: Duration,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            parallel: std::thread::available_parallelism().map_or(1, usize::from),
            flush_every: FLUSH_EVERY,
        }
    }
}

/// Builds each key of `source` up to the namespace's current watermark,
/// admitting by cost as a miss does, flushing every [`FLUSH_EVERY`] and at the
/// end.
#[cfg(test)]
pub async fn warm<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    namespace: &str,
    source: &Source,
) -> miette::Result<Warmed>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    warm_from(
        domain,
        namespaces,
        namespace,
        source,
        &OutsideSource::default(),
    )
    .await
}

/// [`warm`] with outside-source options (`--source`, `--insecure`,
/// credentials).
pub async fn warm_from<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    namespace: &str,
    source: &Source,
    outside: &OutsideSource,
) -> miette::Result<Warmed>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    warm_paced_from(
        domain,
        namespaces,
        namespace,
        source,
        outside,
        Pace::default(),
    )
    .await
}

/// [`warm`] at `pace`.
#[cfg(test)]
pub async fn warm_paced<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    namespace: &str,
    source: &Source,
    pace: Pace,
) -> miette::Result<Warmed>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    warm_paced_from(
        domain,
        namespaces,
        namespace,
        source,
        &OutsideSource::default(),
        pace,
    )
    .await
}

/// Whether a full scan updates the durable `cache-warmed` stamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WarmRecord {
    /// Clear any prior stamp before a scan and stamp on zero-failure completion
    /// (`dolos cache warm` and `[bootstrap.cache].once`).
    Stamp,
    /// Never stamp the namespace (`[bootstrap.cache].every_start`).
    DoNotStamp,
}

/// [`warm_from`] at `pace`.
pub async fn warm_paced_from<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    namespace: &str,
    source: &Source,
    outside: &OutsideSource,
    pace: Pace,
) -> miette::Result<Warmed>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    warm_paced_from_recording(
        domain,
        namespaces,
        namespace,
        source,
        outside,
        pace,
        WarmRecord::Stamp,
    )
    .await
}

/// [`warm_paced_from`] with explicit control over whether `cache-warmed` is
/// stamped.
pub(crate) async fn warm_paced_from_recording<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    namespace: &str,
    source: &Source,
    outside: &OutsideSource,
    pace: Pace,
    record: WarmRecord,
) -> miette::Result<Warmed>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let cache_use = namespaces.use_of(namespace)?;
    let name = cache_use.namespace();

    if !cache_use.outside_source() {
        if outside.origin.is_some() {
            bail!("namespace {name} does not read from an outside --source");
        }
        if outside.insecure {
            bail!("namespace {name} does not read from an outside registry (--insecure)");
        }
    }

    let cache_use = cache_use.for_run(domain, outside)?.unwrap_or(cache_use);

    let mut keys = match source {
        Source::Keys(path) => read_keys(cache_use.as_ref(), path)?,
        Source::Previous => domain
            .cache()
            .disk()
            .previous_keys(name)
            .into_diagnostic()?
            .into_iter()
            .map(|key| key.to_vec())
            .collect(),
        Source::Scan => cache_use.candidates(domain).map_err(report)?,
    };

    let mut seen = HashSet::new();
    keys.retain(|key| seen.insert(key.clone()));

    let Some(watermark) = cache_use.current_watermark(domain).map_err(report)? else {
        bail!("nothing in namespace {name} can be cached yet");
    };

    let disk = domain.cache().disk();
    if record == WarmRecord::Stamp
        && matches!(source, Source::Scan)
        && disk.warmed(name).into_diagnostic()?.is_some()
    {
        disk.clear_warmed(name).into_diagnostic()?;
        domain.cache().flush().into_diagnostic()?;
    }

    let started = Instant::now();

    let mut outcomes = Vec::with_capacity(keys.len());
    let mut flushed = Instant::now();

    let mut built = stream::iter(keys)
        .map(|key| {
            let cache_use = cache_use.clone();

            async move {
                let outcome = warm_key(domain, cache_use, &key, watermark).await;
                (key, outcome)
            }
        })
        .buffer_unordered(pace.parallel);

    while let Some(outcome) = built.next().await {
        outcomes.push(outcome);

        if flushed.elapsed() >= pace.flush_every {
            domain.cache().flush().into_diagnostic()?;
            flushed = Instant::now();
        }
    }

    domain.cache().flush().into_diagnostic()?;

    let admission = admission(domain, name, cache_use.admission());

    let mut warmed = Warmed {
        namespace: name,
        watermark,
        outside_source: cache_use.outside_source(),
        keys: outcomes.len() as u64,
        took: started.elapsed(),
        ..Warmed::default()
    };

    for (key, outcome) in outcomes {
        match outcome {
            Ok(Warm::Current) => match disk.get(name, &key).into_diagnostic()? {
                Some(_) => warmed.current += 1,
                None => warmed.refused += 1,
            },
            Ok(Warm::Built(cost)) => match disk.get(name, &key).into_diagnostic()? {
                Some(entry) => {
                    warmed.kept += 1;
                    warmed.bytes += (key.len() + entry.value.len()) as u64;
                }
                None if cost < admission => warmed.below += 1,
                None => warmed.refused += 1,
            },
            Ok(Warm::NotInArchive) => warmed.not_in_archive += 1,
            Ok(Warm::OverLimit) => warmed.over_limit += 1,
            Ok(Warm::NoRepository(reason)) => {
                warmed.no_repository.get_or_insert(reason);
            }
            Err(error) => warmed.failed.push((hex::encode(key), error.to_string())),
        }
    }

    if record == WarmRecord::Stamp
        && matches!(source, Source::Scan)
        && warmed.failed.is_empty()
        && warmed.no_repository.is_none()
    {
        if let Some(version) = domain.cache().namespace_version(name) {
            disk.mark_warmed(name, version).into_diagnostic()?;
            domain.cache().flush().into_diagnostic()?;
        }
    } else if !warmed.failed.is_empty() && disk.warmed(name).into_diagnostic()?.is_some() {
        disk.clear_warmed(name).into_diagnostic()?;
        domain.cache().flush().into_diagnostic()?;
    }

    Ok(warmed)
}

/// The least cost `namespace` keeps: the configured one, else its own.
fn admission<D: Domain>(domain: &D, namespace: &str, default: Cost) -> Cost {
    let configured = domain.storage_config().cache.admission.get(namespace);
    configured.copied().unwrap_or(default)
}

/// Rebuilds `key` unless it is stored at `watermark`.
async fn warm_key<D, T>(
    domain: &D,
    cache_use: Arc<dyn CacheUse<D>>,
    key: &[u8],
    watermark: Watermark,
) -> Result<Warm, CacheError>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let cache = domain.cache();
    let name = cache_use.namespace();

    if let Some(value) = cache.get(name, key) {
        let current = cache_use
            .is_current(domain, key, &value, watermark)
            .map_err(|error| CacheError::Fill(error.into()))?;

        if current {
            return Ok(Warm::Current);
        }

        cache.remove(name, key)?;
    }

    let built = {
        let (owned_domain, owned_key) = (domain.clone(), key.to_vec());

        domain
            .query_limiter()
            .run_blocking(move || cache_use.build(&owned_domain, &owned_key, watermark))
            .await
            .map_err(|error| CacheError::Limiter(error.to_string()))?
            .map_err(|error| CacheError::Fill(error.into()))?
    };

    let entry = match built {
        Built::Entry(entry) => entry,
        Built::NotInArchive => return Ok(Warm::NotInArchive),
        Built::OverLimit => return Ok(Warm::OverLimit),
        Built::NoRepository(reason) => return Ok(Warm::NoRepository(reason)),
    };

    let cost = entry.cost;

    cache
        .get_or_fill(name, key, move || Ok::<_, FillError>(entry))
        .await?;

    Ok(Warm::Built(cost))
}

fn read_keys<D: Domain>(cache_use: &dyn CacheUse<D>, path: &Path) -> miette::Result<Vec<Vec<u8>>> {
    let text = std::fs::read_to_string(path)
        .into_diagnostic()
        .with_context(|| format!("reading {}", path.display()))?;

    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(at, line)| {
            cache_use
                .parse_key(line.trim())
                .map_err(|error| miette!("{}:{}: {error}", path.display(), at + 1))
        })
        .collect()
}

fn print_warmed(warmed: &Warmed) -> miette::Result<()> {
    if let Some(reason) = &warmed.no_repository {
        println!("{}: no anchors repository: {reason}", warmed.namespace);
        return Ok(());
    }

    for (key, error) in &warmed.failed {
        eprintln!("{}: key {key} failed: {error}", warmed.namespace);
    }

    if warmed.outside_source {
        println!(
            "{}: {} keys up to watermark {} in {:.1?}: {} kept ({} bytes on disk), {} below the admission threshold, {} refused or evicted by the disk budget, {} already current, {} not in the archive, {} over the limit, {} failed",
            warmed.namespace,
            warmed.keys,
            warmed.watermark,
            warmed.took,
            warmed.kept,
            warmed.bytes,
            warmed.below,
            warmed.refused,
            warmed.current,
            warmed.not_in_archive,
            warmed.over_limit,
            warmed.failed.len(),
        );
    } else {
        println!(
            "{}: {} keys up to watermark {} in {:.1?}: {} kept ({} bytes on disk), {} below the admission threshold, {} refused or evicted by the disk budget, {} already current, {} failed",
            warmed.namespace,
            warmed.keys,
            warmed.watermark,
            warmed.took,
            warmed.kept,
            warmed.bytes,
            warmed.below,
            warmed.refused,
            warmed.current,
            warmed.failed.len(),
        );
    }

    if !warmed.failed.is_empty() {
        bail!("{} keys failed to build", warmed.failed.len());
    }

    Ok(())
}

pub enum Target<'a> {
    One(&'a str),
    All,
}

/// Wipes the target namespaces, recording their keys, then flushes. One the
/// node leaves off is wiped on the disk tier, where its entries from an
/// earlier run remain. Answers the entries each held on disk.
pub fn clear<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    target: &Target<'_>,
) -> miette::Result<Vec<(&'static str, u64)>>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let cache = domain.cache();
    let disk = cache.disk();
    let registered = cache.stats().into_diagnostic()?.namespaces;

    let (on, off): (Vec<_>, Vec<_>) = match target {
        Target::All => (registered, namespaces.off.clone()),
        Target::One(name) => {
            if let Some(off) = namespaces.off.iter().find(|off| off.name == *name) {
                (vec![], vec![*off])
            } else if let Some(found) = registered.iter().find(|ns| ns.name == *name) {
                (vec![found.clone()], vec![])
            } else {
                let known: Vec<_> = registered
                    .iter()
                    .map(|ns| ns.name)
                    .chain(namespaces.off.iter().map(|off| off.name))
                    .collect();

                bail!("unknown namespace {name}; known: {}", known.join(", "));
            }
        }
    };

    let mut wiped = Vec::new();

    for ns in on {
        cache.wipe(ns.name).into_diagnostic()?;
        wiped.push((ns.name, ns.disk.entries));
    }

    for off in off {
        let entries = disk.entries(off.name).into_diagnostic()?;
        disk.wipe(off.name).into_diagnostic()?;
        wiped.push((off.name, entries));
    }

    cache.flush().into_diagnostic()?;

    Ok(wiped)
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct NamespaceStats {
    pub name: &'static str,
    pub version: u32,
    pub entries: u64,
    pub bytes: u64,
    /// The oldest and newest watermark on disk, for a namespace with a use.
    pub watermarks: Option<(Watermark, Watermark)>,
}

/// A namespace the node leaves off, and what an earlier run left of it on
/// disk.
#[derive(Debug, Serialize)]
pub struct OffStats {
    pub name: &'static str,
    pub why: &'static str,
    pub entries: u64,
    pub bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct Stats {
    pub namespaces: Vec<NamespaceStats>,
    pub off: Vec<OffStats>,
}

pub fn stats<D, T>(domain: &D, namespaces: &Namespaces<D>) -> miette::Result<Stats>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let cache = domain.cache();
    let mut out = Vec::new();

    for ns in cache.stats().into_diagnostic()?.namespaces {
        let cache_use = namespaces.uses.iter().find(|x| x.namespace() == ns.name);

        let watermarks = match cache_use {
            Some(cache_use) => watermarks(cache.disk(), cache_use.as_ref())?,
            None => None,
        };

        out.push(NamespaceStats {
            name: ns.name,
            version: ns.version,
            entries: ns.disk.entries,
            bytes: ns.disk.bytes,
            watermarks,
        });
    }

    let mut off = Vec::new();

    for ns in &namespaces.off {
        off.push(OffStats {
            name: ns.name,
            why: ns.why,
            entries: cache.disk().entries(ns.name).into_diagnostic()?,
            bytes: cache.disk().bytes(ns.name).into_diagnostic()?,
        });
    }

    Ok(Stats {
        namespaces: out,
        off,
    })
}

fn watermarks<D: Domain>(
    disk: &impl CacheDiskTier,
    cache_use: &dyn CacheUse<D>,
) -> miette::Result<Option<(Watermark, Watermark)>> {
    let name = cache_use.namespace();
    let mut range: Option<(Watermark, Watermark)> = None;

    for key in disk.keys(name).into_diagnostic()? {
        let Some(entry) = disk.get(name, &key).into_diagnostic()? else {
            continue;
        };

        if let Some(at) = cache_use.watermark(&entry.value) {
            range = Some(match range {
                Some((oldest, newest)) => (oldest.min(at), newest.max(at)),
                None => (at, at),
            });
        }
    }

    Ok(range)
}

impl std::fmt::Display for Stats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names = self.namespaces.iter().map(|ns| ns.name);
        let names = names.chain(self.off.iter().map(|ns| ns.name));
        let width = names
            .chain(["namespace"])
            .map(str::len)
            .max()
            .unwrap_or_default();

        writeln!(
            f,
            "{:<width$} {:>8} {:>10} {:>14} {:>12}",
            "namespace", "version", "entries", "bytes on disk", "watermarks"
        )?;

        for ns in &self.namespaces {
            let watermarks = match ns.watermarks {
                Some((oldest, newest)) => format!("{oldest}..{newest}"),
                None => "-".to_string(),
            };

            writeln!(
                f,
                "{:<width$} {:>8} {:>10} {:>14} {:>12}",
                ns.name, ns.version, ns.entries, ns.bytes, watermarks
            )?;
        }

        for ns in &self.off {
            writeln!(
                f,
                "{:<width$} {:>8} {:>10} {:>14} {:>12}",
                ns.name, "off", ns.entries, ns.bytes, "-"
            )?;
        }

        for ns in &self.off {
            writeln!(f, "{} is off: {}", ns.name, ns.why)?;
        }

        writeln!(f)?;
        write!(
            f,
            "Hit rates are not kept on disk: read them from a running node's `dolos.cache` metrics."
        )
    }
}

#[derive(Debug, Serialize)]
pub struct Mismatch {
    pub namespace: &'static str,
    pub key: String,
    pub reason: String,
}

#[derive(Debug, Default, Serialize)]
pub struct Verified {
    pub checked: u64,
    pub mismatches: Vec<Mismatch>,
}

/// Rebuilds a random sample of `sample` entries per namespace without the
/// cache, each up to its own watermark, and compares what they answer by
/// digest.
pub fn verify<D, T>(
    domain: &D,
    namespaces: &Namespaces<D>,
    namespace: Option<&str>,
    sample: usize,
) -> miette::Result<Verified>
where
    D: Domain<Cache = TieredCache<T>>,
    T: CacheDiskTier,
{
    let uses = match namespace {
        Some(name) => vec![namespaces.use_of(name)?],
        None => namespaces.uses.clone(),
    };

    let disk = domain.cache().disk();
    let mut verified = Verified::default();

    for cache_use in uses {
        let name = cache_use.namespace();
        let keys = sampled(disk.keys(name).into_diagnostic()?, sample, seed());

        for key in keys {
            let Some(entry) = disk.get(name, &key).into_diagnostic()? else {
                continue;
            };

            verified.checked += 1;

            if let Some(reason) = cache_use.verify_entry(domain, &key, &entry.value) {
                verified.mismatches.push(Mismatch {
                    namespace: name,
                    key: hex::encode(&key),
                    reason,
                });
            }
        }
    }

    Ok(verified)
}

fn seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |now| now.as_nanos() as u64)
}

/// `n` of `keys`, picked by a partial shuffle from `seed`.
fn sampled(mut keys: Vec<Bytes>, n: usize, seed: u64) -> Vec<Bytes> {
    let n = n.min(keys.len());
    let mut state = seed | 1;

    for at in 0..n {
        // xorshift64
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;

        let pick = at + (state % (keys.len() - at) as u64) as usize;
        keys.swap(at, pick);
    }

    keys.truncate(n);
    keys
}

impl std::fmt::Display for Verified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for mismatch in &self.mismatches {
            writeln!(
                f,
                "{}: key {} mismatch: {}",
                mismatch.namespace, mismatch.key, mismatch.reason
            )?;
        }

        write!(
            f,
            "checked {} entries, {} mismatched",
            self.checked,
            self.mismatches.len()
        )
    }
}

/// Print `verified`, failing as unhealthy when an entry mismatched.
fn report_verified(verified: &Verified, format: &FormatArgs) -> miette::Result<()> {
    crate::output::emit(verified, format)?;

    if !verified.mismatches.is_empty() {
        return Err(Unhealthy(format!("{} entries mismatched", verified.mismatches.len())).into());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dolos_core::{
        config::{CacheConfig, HistoryConfig, HistoryWindow},
        import::ImportExt as _,
        ArchiveStore as _, CacheEntry,
    };
    use dolos_testing::{
        synthetic::{build_synthetic_blocks, SyntheticBlockConfig, SyntheticVectors},
        toy_domain::ToyDomain,
    };
    use pallas::ledger::addresses::{Address, ShelleyAddress, ShelleyPaymentPart};

    use super::*;

    /// A base address of the synthetic chain's own account, paid once in
    /// epoch 2.
    fn sibling() -> ShelleyAddress {
        let Address::Shelley(own) =
            Address::from_bech32(&SyntheticBlockConfig::default().address).unwrap()
        else {
            panic!("the synthetic address is a Shelley one");
        };

        ShelleyAddress::new(
            own.network(),
            ShelleyPaymentPart::Key([0x90; 28].into()),
            own.delegation().clone(),
        )
    }

    /// Twelve blocks over preview epochs 0 to 5: the tip seals 0 to 3.
    fn chain() -> SyntheticBlockConfig {
        let mut extra = vec![vec![vec![], vec![], vec![]]; 12];
        extra[0][1] = vec![sibling().to_vec()];

        SyntheticBlockConfig {
            block_count: 12,
            txs_per_block: 3,
            slot_step: 43_200,
            plain_txs: true,
            ada_only_by_block: vec![true; 12],
            extra_outputs_by_block: extra,
            seed_amount: dolos_testing::MIN_UTXO_AMOUNT + 7,
            ..Default::default()
        }
    }

    fn cache_config(admission: u64) -> CacheConfig {
        CacheConfig {
            admission: [(TOTALS.name.to_string(), admission)].into(),
            ..CacheConfig::default()
        }
    }

    /// The chain on a domain whose cache, under `cache`, keeps its disk tier
    /// in `dir`, within `disk_bytes` when given.
    fn domain_with(
        dir: &Path,
        cache: CacheConfig,
        disk_bytes: Option<u64>,
    ) -> (ToyDomain, SyntheticVectors) {
        let genesis = Arc::new(dolos_cardano::include::preview::load());
        let (blocks, vectors, chain_config) = build_synthetic_blocks(chain());
        let disk_bytes = disk_bytes.unwrap_or(cache.disk_bytes());

        let domain = ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None)
            .with_cache_config(cache)
            .with_persistent_cache_within(dir, disk_bytes)
            .unwrap();

        domain.import_blocks(blocks).unwrap();

        (domain, vectors)
    }

    /// The chain on a domain whose cache keeps its disk tier in `dir` and
    /// totals entries of at least `admission`.
    fn domain(dir: &Path, admission: u64) -> (ToyDomain, SyntheticVectors) {
        domain_with(dir, cache_config(admission), None)
    }

    /// A pruned node over the cache in `dir`, so with totals off.
    fn pruned(dir: &Path) -> ToyDomain {
        let genesis = Arc::new(dolos_cardano::include::preview::load());
        let (_, _, chain_config) = build_synthetic_blocks(chain());

        let history = HistoryConfig::rolling(HistoryWindow::slots(1_000));

        ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None)
            .with_history_config(history)
            .with_cache_config(cache_config(0))
            .with_persistent_cache(dir)
            .unwrap()
    }

    /// Two totals entries on disk in `dir`, from an unpruned run.
    async fn warmed_then_pruned(dir: &Path) -> ToyDomain {
        let (domain, file) = warmable(dir);
        let namespaces = register(&domain).unwrap();

        warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();
        drop(domain);

        let domain = pruned(&dir.join("cache"));
        assert_eq!(domain.cache().disk().entries(TOTALS.name).unwrap(), 2);
        domain
    }

    /// The test's keys in text form, cheapest first.
    fn keys(vectors: &SyntheticVectors) -> [String; 3] {
        [
            sibling().to_bech32().unwrap(),
            vectors.address.clone(),
            vectors.stake_address.clone(),
        ]
    }

    fn key(domain: &ToyDomain, text: &str) -> Vec<u8> {
        let totals = Totals::new(domain).unwrap();
        CacheUse::<ToyDomain>::parse_key(&totals, text).unwrap()
    }

    /// The key of `text` and its entry up to `watermark`.
    fn built_at(domain: &ToyDomain, text: &str, watermark: Watermark) -> (Vec<u8>, CacheEntry) {
        let totals = Totals::new(domain).unwrap();
        let key = key(domain, text);
        let Built::Entry(entry) =
            CacheUse::<ToyDomain>::build(&totals, domain, &key, watermark).unwrap()
        else {
            panic!("totals build always produces an entry");
        };
        (key, entry)
    }

    /// The key of `text` and its entry up to the current watermark.
    fn built(domain: &ToyDomain, text: &str) -> (Vec<u8>, CacheEntry) {
        let totals = Totals::new(domain).unwrap();
        let watermark = CacheUse::<ToyDomain>::current_watermark(&totals, domain)
            .unwrap()
            .unwrap();

        built_at(domain, text, watermark)
    }

    fn cost(domain: &ToyDomain, text: &str) -> u64 {
        built(domain, text).1.cost
    }

    fn keys_file(dir: &Path, keys: &[String]) -> PathBuf {
        let path = dir.join("keys.txt");
        std::fs::write(&path, keys.join("\n")).unwrap();
        path
    }

    /// A domain over the chain whose threshold keeps the address and the
    /// account and drops the sibling, and its keys file.
    fn warmable(dir: &Path) -> (ToyDomain, PathBuf) {
        let (probe, vectors) = domain(&dir.join("probe"), 0);
        let [sibling, address, account] = keys(&vectors);

        let threshold = cost(&probe, &address);
        assert!(cost(&probe, &sibling) < threshold);
        assert!(cost(&probe, &account) >= threshold);

        let (domain, _) = domain(&dir.join("cache"), threshold);
        let file = keys_file(dir, &keys(&vectors));

        (domain, file)
    }

    #[tokio::test]
    async fn warm_keys_stores_the_keys_at_or_above_the_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, file) = warmable(dir.path());
        let namespaces = register(&domain).unwrap();

        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        assert_eq!(warmed.watermark, 3);
        assert_eq!(
            (
                warmed.keys,
                warmed.kept,
                warmed.below,
                warmed.refused,
                warmed.current
            ),
            (3, 2, 1, 0, 0)
        );
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        assert_eq!(domain.cache().disk().entries(TOTALS.name).unwrap(), 2);
        assert_eq!(
            domain.cache().disk().bytes(TOTALS.name).unwrap(),
            warmed.bytes
        );

        // warm again: nothing to rebuild
        let path = dir.path().join("keys.txt");
        let again = warm(&domain, &namespaces, TOTALS.name, &Source::Keys(path))
            .await
            .unwrap();
        assert_eq!((again.current, again.below), (2, 1));
    }

    #[tokio::test]
    async fn warm_builds_a_repeated_key_once() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, vectors) = domain(dir.path(), 0);
        let namespaces = register(&domain).unwrap();

        let [_, address, _] = keys(&vectors);
        let file = keys_file(dir.path(), &[address.clone(), address]);

        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        assert_eq!((warmed.keys, warmed.kept), (1, 1));
        assert_eq!(
            warmed.bytes,
            domain.cache().disk().bytes(TOTALS.name).unwrap()
        );
    }

    #[tokio::test]
    async fn warm_tells_a_budget_refusal_from_the_threshold() {
        let dir = tempfile::tempdir().unwrap();

        let (domain, vectors) = domain_with(dir.path(), cache_config(0), Some(1));
        let namespaces = register(&domain).unwrap();
        let file = keys_file(dir.path(), &keys(&vectors));

        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        assert_eq!(
            (warmed.kept, warmed.bytes, warmed.below, warmed.refused),
            (0, 0, 0, 3)
        );
    }

    #[tokio::test]
    async fn warm_counts_a_current_entry_a_later_one_evicts_as_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (probe, vectors) = domain(&dir.path().join("probe"), 0);
        let [sibling, _, account] = keys(&vectors);

        let size = |(key, entry): &(Vec<u8>, CacheEntry)| (key.len() + entry.value.len()) as u64;
        let (a, b) = (built(&probe, &sibling), built(&probe, &account));

        // the one of lower cost per byte, which the other evicts
        let (low, high) = if u128::from(a.1.cost) * u128::from(size(&b))
            <= u128::from(b.1.cost) * u128::from(size(&a))
        {
            (sibling, account)
        } else {
            (account, sibling)
        };

        let budget = size(&a).max(size(&b));
        let (domain, _) = domain_with(&dir.path().join("cache"), cache_config(0), Some(budget));
        let namespaces = register(&domain).unwrap();
        let pace = Pace {
            parallel: 1,
            ..Pace::default()
        };

        let file = keys_file(dir.path(), std::slice::from_ref(&low));
        let first = warm_paced(&domain, &namespaces, TOTALS.name, &Source::Keys(file), pace)
            .await
            .unwrap();
        assert_eq!(first.kept, 1);

        let file = keys_file(dir.path(), &[low, high]);
        let second = warm_paced(&domain, &namespaces, TOTALS.name, &Source::Keys(file), pace)
            .await
            .unwrap();

        assert_eq!(
            (second.current, second.kept, second.refused),
            (0, 1, 1),
            "{second:?}"
        );
        assert_eq!(domain.cache().disk().entries(TOTALS.name).unwrap(), 1);
    }

    /// Copies the open cache file `file` into `dir`, as a kill now would leave
    /// it. The copy reads through a memory map, since Windows refuses a plain
    /// read of a file redb holds locked and its byte-range locks do not apply
    /// to mapped pages; either way it sees what the OS would write back.
    fn copy_left(file: &Path, dir: &Path) {
        let file = std::fs::File::open(file).unwrap();

        // SAFETY: the domain writes nothing to the file while the map lives
        let map = unsafe { memmap2::Mmap::map(&file) }.unwrap();

        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join(dolos_redb3::cache::FILE_NAME), &map[..]).unwrap();
    }

    /// Totals, copying the cache file aside as it starts building `at`: what a
    /// kill there would leave on disk.
    struct KilledAt {
        totals: Totals,
        at: Vec<u8>,
        file: PathBuf,
        left: PathBuf,
    }

    impl CacheUse<ToyDomain> for KilledAt {
        fn namespace(&self) -> &'static str {
            CacheUse::<ToyDomain>::namespace(&self.totals)
        }

        fn admission(&self) -> Cost {
            CacheUse::<ToyDomain>::admission(&self.totals)
        }

        fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
            CacheUse::<ToyDomain>::parse_key(&self.totals, text)
        }

        fn current_watermark(&self, domain: &ToyDomain) -> Result<Option<Watermark>, FillError> {
            self.totals.current_watermark(domain)
        }

        fn build(
            &self,
            domain: &ToyDomain,
            key: &[u8],
            watermark: Watermark,
        ) -> Result<Built, FillError> {
            if key == self.at {
                copy_left(&self.file, &self.left);
            }

            self.totals.build(domain, key, watermark)
        }

        fn watermark(&self, value: &[u8]) -> Option<Watermark> {
            CacheUse::<ToyDomain>::watermark(&self.totals, value)
        }

        fn candidates(&self, domain: &ToyDomain) -> Result<Vec<Vec<u8>>, FillError> {
            self.totals.candidates(domain)
        }
    }

    /// Warms the address then the account at `flush_every`, and answers the
    /// totals entries a kill as the account starts building would leave, and
    /// those a kill after the run would.
    async fn left_by_a_kill(dir: &Path, flush_every: Duration) -> (u64, u64) {
        let (domain, vectors) = domain(&dir.join("cache"), 0);
        register(&domain).unwrap();

        let [_, address, account] = keys(&vectors);

        let namespaces = Namespaces {
            uses: vec![Arc::new(KilledAt {
                totals: Totals::new(&domain).unwrap(),
                at: key(&domain, &account),
                file: dir.join("cache").join(dolos_redb3::cache::FILE_NAME),
                left: dir.join("midway"),
            }) as Arc<dyn CacheUse<ToyDomain>>],
            off: vec![],
        };

        let pace = Pace {
            parallel: 1,
            flush_every,
        };
        let file = keys_file(dir, &[address, account]);
        let warmed = warm_paced(&domain, &namespaces, TOTALS.name, &Source::Keys(file), pace)
            .await
            .unwrap();
        assert_eq!(warmed.kept, 2);

        copy_left(
            &dir.join("cache").join(dolos_redb3::cache::FILE_NAME),
            &dir.join("after"),
        );

        let entries = |name: &str| {
            let tier = RedbCacheTier::open(dir.join(name), 1 << 30).unwrap();
            tier.entries(TOTALS.name).unwrap()
        };

        (entries("midway"), entries("after"))
    }

    #[tokio::test]
    async fn warm_makes_its_entries_durable_as_it_goes() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(left_by_a_kill(dir.path(), Duration::ZERO).await, (1, 2));

        // the kill is seen: without a flush partway, nothing is left midway
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(left_by_a_kill(dir.path(), Duration::MAX).await, (0, 2));
    }

    #[tokio::test]
    async fn an_older_entry_is_verified_at_its_watermark_and_rewarmed() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");

        let (domain, vectors) = domain(&cache, 0);
        let namespaces = register(&domain).unwrap();
        let [_, address, account] = keys(&vectors);
        let file = keys_file(dir.path(), &[address.clone(), account]);

        warm(
            &domain,
            &namespaces,
            TOTALS.name,
            &Source::Keys(file.clone()),
        )
        .await
        .unwrap();

        // the address's entry as an earlier run, two epochs back, stored it
        let (key, older) = built_at(&domain, &address, 2);
        let disk = domain.cache().disk();
        disk.put(TOTALS.name, &key, &older.value, older.cost)
            .unwrap();
        disk.flush().unwrap();
        drop(domain);

        let (domain, _) = self::domain(&cache, 0);
        let namespaces = register(&domain).unwrap();

        let watermarks = |domain: &ToyDomain, namespaces: &Namespaces<ToyDomain>| {
            let stats = stats(domain, namespaces).unwrap();
            let totals = stats.namespaces.iter().find(|ns| ns.name == TOTALS.name);
            totals.unwrap().watermarks
        };
        assert_eq!(watermarks(&domain, &namespaces), Some((2, 3)));

        let verified = verify(&domain, &namespaces, Some(TOTALS.name), 100).unwrap();
        assert_eq!(verified.checked, 2);
        assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);

        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();
        assert_eq!((warmed.current, warmed.kept), (1, 1));

        assert_eq!(watermarks(&domain, &namespaces), Some((3, 3)));
    }

    #[tokio::test]
    async fn clear_then_warm_previous_restores_them() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, file) = warmable(dir.path());
        let namespaces = register(&domain).unwrap();

        warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        let disk = domain.cache().disk();
        let before: Vec<_> = disk
            .keys(TOTALS.name)
            .unwrap()
            .into_iter()
            .map(|key| (key.clone(), disk.get(TOTALS.name, &key).unwrap()))
            .collect();

        let wiped = clear(&domain, &namespaces, &Target::One(TOTALS.name)).unwrap();
        assert!(wiped.contains(&(TOTALS.name, 2)), "{wiped:?}");
        assert_eq!(disk.entries(TOTALS.name).unwrap(), 0);

        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Previous)
            .await
            .unwrap();
        assert_eq!((warmed.keys, warmed.kept), (2, 2));

        let after: Vec<_> = disk
            .keys(TOTALS.name)
            .unwrap()
            .into_iter()
            .map(|key| (key.clone(), disk.get(TOTALS.name, &key).unwrap()))
            .collect();
        assert_eq!(after, before);
    }

    #[tokio::test]
    async fn verify_passes_and_fails_on_a_corrupted_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, file) = warmable(dir.path());
        let namespaces = register(&domain).unwrap();

        warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        let verified = verify(&domain, &namespaces, None, 100).unwrap();
        assert_eq!(verified.checked, 2);
        assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);
        report_verified(&verified, &FormatArgs::default()).unwrap();

        // flip a byte of one entry's stats, keeping its trailer
        let disk = domain.cache().disk();
        let key = disk.keys(TOTALS.name).unwrap().remove(0);
        let entry = disk.get(TOTALS.name, &key).unwrap().unwrap();
        let mut corrupted = entry.value.to_vec();
        corrupted[1] ^= 0xff;
        disk.put(TOTALS.name, &key, &corrupted, entry.cost).unwrap();

        let verified = verify(&domain, &namespaces, Some(TOTALS.name), 100).unwrap();
        assert_eq!(verified.checked, 2);
        assert_eq!(verified.mismatches.len(), 1);
        assert_eq!(verified.mismatches[0].key, hex::encode(&key));
        let error = report_verified(&verified, &FormatArgs::default()).unwrap_err();
        assert_eq!(
            crate::output::ExitCode::of(&error),
            crate::output::ExitCode::Unhealthy
        );
    }

    #[tokio::test]
    async fn stats_reports_the_count_and_watermarks() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, file) = warmable(dir.path());
        let namespaces = register(&domain).unwrap();

        warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        let stats = stats(&domain, &namespaces).unwrap();
        let totals = stats
            .namespaces
            .iter()
            .find(|ns| ns.name == TOTALS.name)
            .unwrap();

        assert_eq!(totals.version, TOTALS.version);
        assert_eq!(totals.entries, 2);
        assert_eq!(
            totals.bytes,
            domain.cache().disk().bytes(TOTALS.name).unwrap()
        );
        assert_eq!(totals.watermarks, Some((3, 3)));

        // a namespace without a use shows no watermark
        for ns in stats.namespaces.iter().filter(|ns| ns.name != TOTALS.name) {
            assert_eq!(ns.watermarks, None, "{}", ns.name);
        }
    }

    #[tokio::test]
    async fn warm_and_verify_name_the_namespaces_they_support() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, _) = domain(dir.path(), 0);
        let namespaces = register(&domain).unwrap();

        let error = warm(&domain, &namespaces, "nowhere", &Source::Scan)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("these can: totals"), "{error}");

        let error = verify(&domain, &namespaces, Some("nowhere"), 1).unwrap_err();
        assert!(error.to_string().contains("these can: totals"), "{error}");
    }

    #[tokio::test]
    async fn warm_and_verify_on_a_pruned_node_list_off_namespaces() {
        let dir = tempfile::tempdir().unwrap();
        let domain = pruned(dir.path());
        let namespaces = register(&domain).unwrap();

        let error = warm(&domain, &namespaces, "nowhere", &Source::Scan)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("totals is off"), "{error}");

        #[cfg(feature = "minibf")]
        assert!(
            error.to_string().contains("these can: pool-offchain"),
            "{error}"
        );
        #[cfg(not(feature = "minibf"))]
        assert!(error.to_string().contains("none can here"), "{error}");

        let empty = Namespaces {
            uses: Vec::new(),
            off: namespaces.off.clone(),
        };
        let error = warm(&domain, &empty, "nowhere", &Source::Scan)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("none can here"), "{error}");

        let error = verify(&domain, &empty, Some("nowhere"), 1).unwrap_err();
        assert!(error.to_string().contains("none can here"), "{error}");
    }

    #[tokio::test]
    async fn stats_counts_an_off_namespace_left_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let domain = warmed_then_pruned(dir.path()).await;
        let namespaces = register(&domain).unwrap();

        let stats = stats(&domain, &namespaces).unwrap();
        assert!(stats.namespaces.iter().all(|ns| ns.name != TOTALS.name));

        let off: Vec<_> = stats.off.iter().map(|ns| ns.name).collect();
        assert_eq!(
            off,
            [
                TOTALS.name,
                ASSETS.name,
                POOL_REGISTRATIONS.name,
                POOL_BLOCKS.name
            ]
        );

        let totals = &stats.off[0];
        assert_eq!(totals.entries, 2);
        assert_eq!(
            totals.bytes,
            domain.cache().disk().bytes(TOTALS.name).unwrap()
        );
    }

    #[tokio::test]
    async fn clear_wipes_an_off_namespace_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let domain = warmed_then_pruned(dir.path()).await;
        let namespaces = register(&domain).unwrap();

        let wiped = clear(&domain, &namespaces, &Target::One(TOTALS.name)).unwrap();
        assert_eq!(wiped, vec![(TOTALS.name, 2)]);

        let disk = domain.cache().disk();
        assert_eq!(disk.entries(TOTALS.name).unwrap(), 0);
        assert_eq!(disk.previous_keys(TOTALS.name).unwrap().len(), 2);
    }

    /// The pool namespaces a node registers are registered here too, so
    /// `stats` reports them and `clear` wipes them by name.
    #[tokio::test]
    async fn the_pool_namespaces_are_registered() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, _) = domain(dir.path(), 0);
        let namespaces = register(&domain).unwrap();

        let stats = stats(&domain, &namespaces).unwrap();
        for name in [POOL_REGISTRATIONS.name, POOL_BLOCKS.name] {
            assert!(stats.namespaces.iter().any(|ns| ns.name == name), "{name}");
            assert!(stats.off.iter().all(|ns| ns.name != name), "{name}");

            let wiped = clear(&domain, &namespaces, &Target::One(name)).unwrap();
            assert_eq!(wiped, [(name, 0)]);
        }
    }

    /// The chain of [`chain`] with a new asset minted in every block.
    fn minting(dir: &Path) -> ToyDomain {
        let genesis = Arc::new(dolos_cardano::include::preview::load());

        let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
            ada_only_by_block: vec![],
            asset_names_by_block: (0..12).map(|i| format!("W{i:02}")).collect(),
            ..chain()
        });

        let domain = ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None)
            .with_cache_config(CacheConfig::default())
            .with_persistent_cache(dir)
            .unwrap();

        domain.import_blocks(blocks).unwrap();

        domain
    }

    /// Every subject the chain's blocks mint, in the order they first mint it.
    fn minted_subjects(domain: &ToyDomain) -> Vec<Vec<u8>> {
        use pallas::ledger::traverse::MultiEraBlock;

        let mut out: Vec<Vec<u8>> = vec![];

        for (_, body) in domain.archive().get_range(None, None).unwrap() {
            let block = MultiEraBlock::decode(&body).unwrap();

            for tx in block.txs() {
                for policy in tx.mints() {
                    for asset in policy.assets() {
                        let subject = [policy.policy().as_slice(), asset.name()].concat();

                        if !out.contains(&subject) {
                            out.push(subject);
                        }
                    }
                }
            }
        }

        out
    }

    /// The candidates of `warm --scan` are exactly the assets the entity index
    /// holds a first mint for, in mint order: every asset a sealed epoch first
    /// minted, and none of the unsealed ones.
    #[test]
    fn the_scan_takes_every_indexed_asset() {
        use dolos_cardano::{indexes::entities, AssetKey};

        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());

        let minted = minted_subjects(&domain);
        let keys: Vec<AssetKey> = minted.iter().map(|x| AssetKey::of(x)).collect();
        let keys: Vec<&[u8]> = keys.iter().map(|x| x.0.as_slice()).collect();
        let slots = domain
            .archive()
            .entity_slots(entities::ASSET, &keys)
            .unwrap();

        let indexed: Vec<Vec<u8>> = minted
            .iter()
            .zip(slots)
            .filter(|(_, slot)| slot.is_some())
            .map(|(subject, _)| subject.clone())
            .collect();

        assert_eq!(indexed.len(), 8, "of {} minted", minted.len());

        let sealed = dolos_cardano::periods::assets::sealed_subjects(&domain).unwrap();
        assert_eq!(sealed, indexed);
    }

    /// An archive whose seals listed an asset without indexing it, as seals
    /// before the asset index did, fails `warm --scan` once, naming the
    /// rebuild that indexes it, rather than once per key.
    #[tokio::test]
    async fn warm_scan_refuses_an_archive_without_the_asset_index() {
        use dolos_cardano::{model::FirstMintChunk, periods::ChunkRow as _};
        use dolos_core::ArchiveWriter as _;

        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());
        let namespaces = register(&domain).unwrap();

        let unindexed = [[0xee; 28].as_slice(), b"OLD"].concat();
        let writer = domain.archive().start_writer().unwrap();
        writer
            .write_log_typed(1, &0u32, &FirstMintChunk::new(1, vec![unindexed]))
            .unwrap();
        writer.commit().unwrap();

        let error = warm(&domain, &namespaces, ASSETS.name, &Source::Scan)
            .await
            .unwrap_err();

        let error = error.to_string();
        assert!(error.contains("1 of the 9 assets"), "{error}");
        assert!(error.contains("data rebuild --rewrite-logs"), "{error}");
        assert_eq!(domain.cache().disk().entries(ASSETS.name).unwrap(), 0);
    }

    /// `warm --scan` fills `assets` whole: one entry per asset a sealed epoch
    /// first minted, each the fold a read would keep, which `verify` rebuilds
    /// and a second run finds current. A key file takes subjects in hex.
    #[tokio::test]
    async fn warm_scan_fills_every_sealed_asset() {
        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());
        let namespaces = register(&domain).unwrap();

        let sealed = dolos_cardano::periods::assets::sealed_subjects(&domain).unwrap();
        assert!(sealed.len() > 1, "{} sealed subjects", sealed.len());

        let warmed = warm(&domain, &namespaces, ASSETS.name, &Source::Scan)
            .await
            .unwrap();

        assert_eq!(warmed.keys, sealed.len() as u64);
        assert_eq!(warmed.kept, sealed.len() as u64);
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        assert_eq!(
            domain.cache().disk().entries(ASSETS.name).unwrap(),
            sealed.len() as u64
        );

        let verified = verify(&domain, &namespaces, Some(ASSETS.name), 100).unwrap();
        assert_eq!(verified.checked, sealed.len() as u64);
        assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);

        let file = dir.path().join("subjects.txt");
        let text: Vec<_> = sealed.iter().map(hex::encode).collect();
        std::fs::write(&file, text.join("\n")).unwrap();

        let again = warm(&domain, &namespaces, ASSETS.name, &Source::Keys(file))
            .await
            .unwrap();
        assert_eq!(again.current, sealed.len() as u64);

        let bad = dir.path().join("bad.txt");
        std::fs::write(&bad, "abcd\n").unwrap();

        let error = warm(&domain, &namespaces, ASSETS.name, &Source::Keys(bad))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("not an asset subject"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn clear_all_wipes_an_off_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let domain = warmed_then_pruned(dir.path()).await;
        let namespaces = register(&domain).unwrap();

        let wiped = clear(&domain, &namespaces, &Target::All).unwrap();
        assert!(wiped.contains(&(TOTALS.name, 2)), "{wiped:?}");
        assert_eq!(domain.cache().disk().entries(TOTALS.name).unwrap(), 0);
    }

    #[tokio::test]
    async fn clear_all_wipes_totals_and_records_its_keys() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, file) = warmable(dir.path());
        let namespaces = register(&domain).unwrap();

        warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();

        let disk = domain.cache().disk();
        let mut held = disk.keys(TOTALS.name).unwrap();

        let wiped = clear(&domain, &namespaces, &Target::All).unwrap();
        assert!(wiped.contains(&(TOTALS.name, 2)), "{wiped:?}");
        assert_eq!(disk.entries(TOTALS.name).unwrap(), 0);

        let mut recorded = disk.previous_keys(TOTALS.name).unwrap();
        held.sort();
        recorded.sort();
        assert_eq!(recorded, held);
    }

    #[test]
    fn a_locked_cache_file_asks_to_stop_the_node() {
        let dir = tempfile::tempdir().unwrap();

        let storage = StorageConfig {
            path: dir.path().to_path_buf(),
            ..Default::default()
        };

        let running = RedbCacheTier::open(storage.cache_path().unwrap(), 1 << 20).unwrap();

        let error = ensure_offline(&storage).unwrap_err();
        let help = error
            .help()
            .map(|help| help.to_string())
            .unwrap_or_default();
        assert!(
            error.to_string().contains("locked by another process"),
            "{error}"
        );
        assert!(help.contains("stop the node first"), "{help}");

        drop(running);
        ensure_offline(&storage).unwrap();
    }

    /// The cache file of a config over `root`, recording another file version
    /// over a namespace, next to a state no release records an identity for.
    fn a_newer_cache_over_a_refused_state(root: &Path) -> (RootConfig, PathBuf) {
        use dolos_redb3::redb::{Database, TableDefinition};

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = root.to_path_buf();
        config.storage.cache.enabled = true;

        let state = dolos_fjall::StateStore::open(
            config.storage.state_path().unwrap(),
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        let writer = dolos_core::StateStore::start_writer(&state).unwrap();
        dolos_core::StateWriter::set_cursor(&writer, dolos_core::ChainPoint::Origin).unwrap();
        dolos_core::StateWriter::commit(writer).unwrap();
        state.shutdown().unwrap();
        drop(state);

        let dir = config.storage.cache_path().unwrap();
        let tier = RedbCacheTier::open(&dir, 1 << 20).unwrap();
        tier.open_namespace("ns", 1).unwrap();
        tier.put("ns", b"key", b"value", 1).unwrap();
        tier.flush().unwrap();
        drop(tier);

        let path = dir.join(dolos_redb3::cache::FILE_NAME);
        let db = Database::create(&path).unwrap();
        let wx = db.begin_write().unwrap();
        wx.open_table(TableDefinition::<&str, u32>::new("cache-versions"))
            .unwrap()
            .insert("", 99)
            .unwrap();
        wx.commit().unwrap();

        (config, path)
    }

    /// The cache commands reset an incompatible cache only once the state is
    /// admitted.
    #[test]
    fn a_refused_state_leaves_a_newer_cache_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let (config, path) = a_newer_cache_over_a_refused_state(&dir.path().join("data"));
        let before = std::fs::read(&path).unwrap();

        ensure_offline(&config.storage).unwrap();
        assert!(std::fs::read(&path).unwrap() == before, "probing the lock");

        let Err(error) = open_offline(&config) else {
            panic!("the cache commands opened a refused state");
        };
        assert!(
            error
                .to_string()
                .contains("records no compatibility identity"),
            "{error:?}"
        );
        assert!(
            std::fs::read(&path).unwrap() == before,
            "opening the domain"
        );
    }

    #[test]
    fn a_sample_takes_distinct_keys() {
        let keys: Vec<Bytes> = (0..50u8).map(|i| Bytes::from(vec![i])).collect();

        let mut picked = sampled(keys.clone(), 10, 42);
        assert_eq!(picked.len(), 10);
        picked.sort();
        picked.dedup();
        assert_eq!(picked.len(), 10);

        assert_eq!(sampled(keys, 100, 7).len(), 50);
    }

    /// An entry built from another first mint than the index's, as a read
    /// before `data rebuild --rewrite-logs` kept it, is not current at the
    /// same watermark: `warm` builds it again from the first mint, and
    /// `verify` then passes.
    #[tokio::test]
    async fn warm_builds_again_an_entry_from_another_first_mint() {
        use dolos_cardano::periods::assets::{build_asset_entry, first_mint_slot, AssetEntry};
        use dolos_core::StateStore as _;

        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());
        let namespaces = register(&domain).unwrap();

        let chain = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
        let assets = Assets::new(&domain).unwrap();
        let watermark = CacheUse::<ToyDomain>::current_watermark(&assets, &domain)
            .unwrap()
            .unwrap();

        let x = dolos_cardano::periods::assets::sealed_subjects(&domain).unwrap()[0].clone();
        let tip = domain.state().read_cursor().unwrap().unwrap().slot();
        let (tip, _) = chain.slot_epoch(tip);
        let first = first_mint_slot(&domain, &chain, tip, &x).unwrap().unwrap();
        let (start, _) = chain.slot_epoch(first);
        assert!(start < watermark, "start {start}, watermark {watermark}");

        let stale = build_asset_entry(&domain, &chain, &x, start + 1, watermark).unwrap();
        let disk = domain.cache().disk();
        disk.put(ASSETS.name, &x, &stale.value, stale.cost).unwrap();
        disk.flush().unwrap();

        let file = dir.path().join("x.txt");
        std::fs::write(&file, hex::encode(&x)).unwrap();

        let warmed = warm(&domain, &namespaces, ASSETS.name, &Source::Keys(file))
            .await
            .unwrap();
        assert_eq!((warmed.current, warmed.kept), (0, 1));

        let kept = AssetEntry::decode(&disk.get(ASSETS.name, &x).unwrap().unwrap().value).unwrap();
        assert_eq!(kept.start, start);

        let verified = verify(&domain, &namespaces, Some(ASSETS.name), 100).unwrap();
        assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);
    }

    /// `verify` compares an `assets` entry without its cost, which an
    /// extension across a label-100 update raises, and flags one whose fold
    /// differs.
    #[tokio::test]
    async fn verify_compares_an_asset_entry_without_its_cost() {
        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());
        let namespaces = register(&domain).unwrap();

        warm(&domain, &namespaces, ASSETS.name, &Source::Scan)
            .await
            .unwrap();

        let disk = domain.cache().disk();
        let keys = disk.keys(ASSETS.name).unwrap();
        let (a, b) = (keys[0].clone(), keys[1].clone());

        let entry = disk.get(ASSETS.name, &a).unwrap().unwrap();
        let mut costlier = entry.value.to_vec();
        let at = costlier.len() - 8;
        let cost = u64::from_be_bytes(costlier[at..].try_into().unwrap()) + 1;
        costlier[at..].copy_from_slice(&cost.to_be_bytes());
        disk.put(ASSETS.name, &a, &costlier, cost).unwrap();

        let verified = verify(&domain, &namespaces, Some(ASSETS.name), 100).unwrap();
        assert!(
            verified.mismatches.is_empty(),
            "the cost alone differs: {:?}",
            verified.mismatches
        );

        let entry = disk.get(ASSETS.name, &b).unwrap().unwrap();
        let mut corrupted = entry.value.to_vec();
        corrupted[1] ^= 0xff;
        disk.put(ASSETS.name, &b, &corrupted, entry.cost).unwrap();

        let verified = verify(&domain, &namespaces, Some(ASSETS.name), 100).unwrap();
        assert_eq!(verified.mismatches.len(), 1, "{:?}", verified.mismatches);
        assert_eq!(verified.mismatches[0].key, hex::encode(&b));
    }

    /// The count of unindexed subjects sums every batch it reads the index
    /// in: an un-rebuilt store lists its oldest subjects unindexed.
    #[test]
    fn the_unindexed_count_covers_every_batch() {
        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());

        let unindexed = [[0xee; 28].as_slice(), b"OLD"].concat();
        let mut subjects = vec![unindexed; 1_000];
        subjects.extend(dolos_cardano::periods::assets::sealed_subjects(&domain).unwrap());

        let missing = dolos_cardano::periods::assets::count_unindexed(&domain, &subjects).unwrap();
        assert_eq!(missing, 1_000);
    }

    #[tokio::test]
    async fn warm_scan_stamps_on_success_and_clear_removes_the_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let (domain, file) = warmable(dir.path());
        let namespaces = register(&domain).unwrap();

        // Partial warm (--keys) does not stamp.
        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Keys(file))
            .await
            .unwrap();
        assert!(warmed.failed.is_empty());
        assert_eq!(domain.cache().disk().warmed(TOTALS.name).unwrap(), None);

        // Full scan with zero failures stamps and survives reopening.
        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Scan)
            .await
            .unwrap();
        assert!(warmed.failed.is_empty());
        let record = domain
            .cache()
            .disk()
            .warmed(TOTALS.name)
            .unwrap()
            .expect("scan warm stamps namespace");
        assert_eq!(record.version, TOTALS.version);
        assert!(record.warmed_at > 0);
        drop(domain);

        let reopened = RedbCacheTier::open(dir.path().join("cache"), 1024 * 1024).unwrap();
        assert_eq!(
            reopened.warmed(TOTALS.name).unwrap().map(|r| r.version),
            Some(TOTALS.version)
        );
        drop(reopened);

        let (domain, _) = domain_with(&dir.path().join("cache"), cache_config(0), None);
        let namespaces = register(&domain).unwrap();
        clear(&domain, &namespaces, &Target::One(TOTALS.name)).unwrap();
        assert_eq!(domain.cache().disk().warmed(TOTALS.name).unwrap(), None);

        // Partial warm (--previous) does not stamp.
        let warmed = warm(&domain, &namespaces, TOTALS.name, &Source::Previous)
            .await
            .unwrap();
        assert!(warmed.failed.is_empty());
        assert_eq!(domain.cache().disk().warmed(TOTALS.name).unwrap(), None);

        // Full scan with WarmRecord::DoNotStamp does not stamp.
        let warmed = warm_paced_from_recording(
            &domain,
            &namespaces,
            TOTALS.name,
            &Source::Scan,
            &OutsideSource::default(),
            Pace::default(),
            WarmRecord::DoNotStamp,
        )
        .await
        .unwrap();
        assert!(warmed.failed.is_empty());
        assert_eq!(domain.cache().disk().warmed(TOTALS.name).unwrap(), None);
    }

    #[tokio::test]
    async fn warm_scan_do_not_stamp_fills_local_candidates_without_stamping() {
        let dir = tempfile::tempdir().unwrap();
        let domain = minting(dir.path());
        let namespaces = register(&domain).unwrap();

        let sealed = dolos_cardano::periods::assets::sealed_subjects(&domain).unwrap();
        assert!(sealed.len() > 1, "{} sealed subjects", sealed.len());

        let disk = domain.cache().disk();
        assert_eq!(disk.entries(ASSETS.name).unwrap(), 0);
        assert_eq!(disk.warmed(ASSETS.name).unwrap(), None);

        let warmed = warm_paced_from_recording(
            &domain,
            &namespaces,
            ASSETS.name,
            &Source::Scan,
            &OutsideSource::default(),
            Pace::default(),
            WarmRecord::DoNotStamp,
        )
        .await
        .unwrap();
        assert_eq!(warmed.keys, sealed.len() as u64);
        assert_eq!(warmed.kept, sealed.len() as u64);
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        assert_eq!(disk.entries(ASSETS.name).unwrap(), sealed.len() as u64);
        for subject in &sealed {
            assert!(
                disk.get(ASSETS.name, subject).unwrap().is_some(),
                "expected persisted asset entry after DoNotStamp scan"
            );
        }
        assert_eq!(disk.warmed(ASSETS.name).unwrap(), None);

        // Removing one candidate entry and re-running with DoNotStamp must
        // refill it while keeping the namespace unstamped.
        domain.cache().remove(ASSETS.name, &sealed[0]).unwrap();
        domain.cache().flush().unwrap();
        assert!(disk.get(ASSETS.name, &sealed[0]).unwrap().is_none());
        assert_eq!(
            disk.entries(ASSETS.name).unwrap(),
            (sealed.len() - 1) as u64
        );

        let refilled = warm_paced_from_recording(
            &domain,
            &namespaces,
            ASSETS.name,
            &Source::Scan,
            &OutsideSource::default(),
            Pace::default(),
            WarmRecord::DoNotStamp,
        )
        .await
        .unwrap();
        assert_eq!(refilled.keys, sealed.len() as u64);
        assert_eq!(refilled.kept, 1);
        assert_eq!(refilled.current, (sealed.len() - 1) as u64);
        assert!(refilled.failed.is_empty(), "{:?}", refilled.failed);
        assert!(disk.get(ASSETS.name, &sealed[0]).unwrap().is_some());
        assert_eq!(disk.entries(ASSETS.name).unwrap(), sealed.len() as u64);
        assert_eq!(disk.warmed(ASSETS.name).unwrap(), None);
    }

    #[tokio::test]
    async fn warm_scan_with_one_failing_record_stamps_nothing() {
        const NS: dolos_core::CacheNamespace = dolos_core::CacheNamespace::immutable("flaky", 1);

        struct FlakyUse;

        impl CacheUse<ToyDomain> for FlakyUse {
            fn namespace(&self) -> &'static str {
                NS.name
            }

            fn admission(&self) -> Cost {
                0
            }

            fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
                Ok(text.as_bytes().to_vec())
            }

            fn current_watermark(
                &self,
                _domain: &ToyDomain,
            ) -> Result<Option<Watermark>, FillError> {
                Ok(Some(1))
            }

            fn build(
                &self,
                _domain: &ToyDomain,
                key: &[u8],
                _watermark: Watermark,
            ) -> Result<Built, FillError> {
                if key == b"bad" {
                    return Err("synthetic failure".into());
                }
                Ok(Built::Entry(CacheEntry::new(b"ok".to_vec(), 1)))
            }

            fn watermark(&self, _value: &[u8]) -> Option<Watermark> {
                Some(1)
            }

            fn candidates(&self, _domain: &ToyDomain) -> Result<Vec<Vec<u8>>, FillError> {
                Ok(vec![b"good".to_vec(), b"bad".to_vec()])
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let (domain, _) = domain(dir.path(), 0);
        domain.cache().register(NS).unwrap();
        let namespaces = Namespaces {
            uses: vec![Arc::new(FlakyUse)],
            off: Vec::new(),
        };

        let warmed = warm(&domain, &namespaces, NS.name, &Source::Scan)
            .await
            .unwrap();
        assert_eq!(warmed.kept, 1);
        assert_eq!(warmed.failed.len(), 1);
        assert_eq!(domain.cache().disk().warmed(NS.name).unwrap(), None);
    }

    #[tokio::test]
    async fn warm_failure_clears_existing_stamp_without_wiping_entries_or_previous_keys() {
        const NS: dolos_core::CacheNamespace = dolos_core::CacheNamespace::immutable("flaky", 1);

        struct FlakyUse;

        impl CacheUse<ToyDomain> for FlakyUse {
            fn namespace(&self) -> &'static str {
                NS.name
            }

            fn admission(&self) -> Cost {
                0
            }

            fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
                Ok(text.as_bytes().to_vec())
            }

            fn current_watermark(
                &self,
                _domain: &ToyDomain,
            ) -> Result<Option<Watermark>, FillError> {
                Ok(Some(1))
            }

            fn build(
                &self,
                _domain: &ToyDomain,
                key: &[u8],
                _watermark: Watermark,
            ) -> Result<Built, FillError> {
                if key == b"bad" {
                    return Err("synthetic failure".into());
                }
                Ok(Built::Entry(CacheEntry::new(b"ok".to_vec(), 1)))
            }

            fn watermark(&self, _value: &[u8]) -> Option<Watermark> {
                Some(1)
            }

            fn candidates(&self, _domain: &ToyDomain) -> Result<Vec<Vec<u8>>, FillError> {
                Ok(vec![b"good".to_vec(), b"bad".to_vec()])
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let (domain, _) = domain(dir.path(), 0);
        domain.cache().register(NS).unwrap();
        let disk = domain.cache().disk();
        disk.put(NS.name, b"prior", b"v0", 1).unwrap();
        disk.wipe(NS.name).unwrap();
        disk.put(NS.name, b"kept", b"v1", 1).unwrap();
        disk.mark_warmed(NS.name, NS.version).unwrap();
        domain.cache().flush().unwrap();

        let namespaces = Namespaces {
            uses: vec![Arc::new(FlakyUse)],
            off: Vec::new(),
        };

        let warmed = warm(&domain, &namespaces, NS.name, &Source::Scan)
            .await
            .unwrap();
        assert_eq!(warmed.kept, 1);
        assert_eq!(warmed.failed.len(), 1);
        assert_eq!(disk.warmed(NS.name).unwrap(), None);
        assert!(disk.get(NS.name, b"kept").unwrap().is_some());
        assert!(disk.get(NS.name, b"good").unwrap().is_some());
        assert_eq!(
            disk.previous_keys(NS.name).unwrap(),
            vec![bytes::Bytes::from_static(b"prior")]
        );
        drop(domain);

        let reopened = RedbCacheTier::open(dir.path(), 1024 * 1024).unwrap();
        assert_eq!(reopened.warmed(NS.name).unwrap(), None);
        assert!(reopened.get(NS.name, b"kept").unwrap().is_some());
        assert_eq!(
            reopened.previous_keys(NS.name).unwrap(),
            vec![bytes::Bytes::from_static(b"prior")]
        );
        drop(reopened);

        // Failing Source::Keys also clears an existing stamp durably without wiping.
        let (domain, _) = self::domain(dir.path(), 0);
        domain.cache().register(NS).unwrap();
        let disk = domain.cache().disk();
        disk.mark_warmed(NS.name, NS.version).unwrap();
        domain.cache().flush().unwrap();

        let file = keys_file(dir.path(), &["good".to_string(), "bad".to_string()]);
        let warmed = warm(&domain, &namespaces, NS.name, &Source::Keys(file))
            .await
            .unwrap();
        assert_eq!(warmed.current, 1);
        assert_eq!(warmed.failed.len(), 1);
        assert_eq!(disk.warmed(NS.name).unwrap(), None);
        assert!(disk.get(NS.name, b"kept").unwrap().is_some());
        assert_eq!(
            disk.previous_keys(NS.name).unwrap(),
            vec![bytes::Bytes::from_static(b"prior")]
        );
        drop(domain);

        let reopened = RedbCacheTier::open(dir.path(), 1024 * 1024).unwrap();
        assert_eq!(reopened.warmed(NS.name).unwrap(), None);
        assert!(reopened.get(NS.name, b"kept").unwrap().is_some());
    }

    #[tokio::test]
    async fn warm_scan_durably_clears_existing_stamp_before_first_build() {
        use std::sync::atomic::{AtomicBool, Ordering};

        const NS: dolos_core::CacheNamespace =
            dolos_core::CacheNamespace::immutable("pre-clear", 1);

        struct SnapshottingUse {
            file: PathBuf,
            midway: PathBuf,
            copied: Arc<AtomicBool>,
        }

        impl CacheUse<ToyDomain> for SnapshottingUse {
            fn namespace(&self) -> &'static str {
                NS.name
            }

            fn admission(&self) -> Cost {
                0
            }

            fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
                Ok(text.as_bytes().to_vec())
            }

            fn current_watermark(
                &self,
                _domain: &ToyDomain,
            ) -> Result<Option<Watermark>, FillError> {
                Ok(Some(1))
            }

            fn build(
                &self,
                _domain: &ToyDomain,
                key: &[u8],
                _watermark: Watermark,
            ) -> Result<Built, FillError> {
                if key == b"target" && !self.copied.swap(true, Ordering::SeqCst) {
                    copy_left(&self.file, &self.midway);
                }

                Ok(Built::Entry(CacheEntry::new(b"v2".to_vec(), 1)))
            }

            fn watermark(&self, _value: &[u8]) -> Option<Watermark> {
                Some(1)
            }

            fn candidates(&self, _domain: &ToyDomain) -> Result<Vec<Vec<u8>>, FillError> {
                Ok(vec![b"target".to_vec()])
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache_dir = dir.path().join("cache");
        let cache_file = cache_dir.join(dolos_redb3::cache::FILE_NAME);
        let (domain, _) = domain(&cache_dir, 0);
        domain.cache().register(NS).unwrap();

        let disk = domain.cache().disk();
        disk.put(NS.name, b"prior", b"v0", 1).unwrap();
        disk.wipe(NS.name).unwrap();
        disk.put(NS.name, b"kept", b"v1", 1).unwrap();
        disk.mark_warmed(NS.name, NS.version).unwrap();
        domain.cache().flush().unwrap();

        copy_left(&cache_file, &dir.path().join("before"));
        let before = RedbCacheTier::open(dir.path().join("before"), 1 << 30).unwrap();
        assert_eq!(
            before.warmed(NS.name).unwrap().map(|r| r.version),
            Some(NS.version)
        );
        drop(before);

        let copied = Arc::new(AtomicBool::new(false));
        let namespaces = Namespaces {
            uses: vec![Arc::new(SnapshottingUse {
                file: cache_file.clone(),
                midway: dir.path().join("midway"),
                copied: Arc::clone(&copied),
            })],
            off: Vec::new(),
        };

        let warmed = warm_paced(
            &domain,
            &namespaces,
            NS.name,
            &Source::Scan,
            Pace {
                parallel: 1,
                flush_every: Duration::MAX,
            },
        )
        .await
        .unwrap();
        assert!(copied.load(Ordering::SeqCst));
        assert_eq!(warmed.kept, 1);
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);

        copy_left(&cache_file, &dir.path().join("after"));

        let midway = RedbCacheTier::open(dir.path().join("midway"), 1 << 30).unwrap();
        assert_eq!(midway.warmed(NS.name).unwrap(), None);
        assert!(midway.get(NS.name, b"kept").unwrap().is_some());
        assert_eq!(
            midway.previous_keys(NS.name).unwrap(),
            vec![bytes::Bytes::from_static(b"prior")]
        );

        let after = RedbCacheTier::open(dir.path().join("after"), 1 << 30).unwrap();
        assert_eq!(
            after.warmed(NS.name).unwrap().map(|r| r.version),
            Some(NS.version)
        );
        assert!(after.get(NS.name, b"kept").unwrap().is_some());
        assert!(after.get(NS.name, b"target").unwrap().is_some());
        assert_eq!(
            after.previous_keys(NS.name).unwrap(),
            vec![bytes::Bytes::from_static(b"prior")]
        );
    }

    #[tokio::test]
    async fn warm_scan_with_no_repository_stamps_nothing() {
        const NS: dolos_core::CacheNamespace = dolos_core::CacheNamespace::immutable("no-repo", 1);

        struct NoRepoUse;

        impl CacheUse<ToyDomain> for NoRepoUse {
            fn namespace(&self) -> &'static str {
                NS.name
            }

            fn admission(&self) -> Cost {
                0
            }

            fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
                Ok(text.as_bytes().to_vec())
            }

            fn current_watermark(
                &self,
                _domain: &ToyDomain,
            ) -> Result<Option<Watermark>, FillError> {
                Ok(Some(1))
            }

            fn build(
                &self,
                _domain: &ToyDomain,
                _key: &[u8],
                _watermark: Watermark,
            ) -> Result<Built, FillError> {
                Ok(Built::NoRepository("no repository".into()))
            }

            fn watermark(&self, _value: &[u8]) -> Option<Watermark> {
                Some(1)
            }

            fn candidates(&self, _domain: &ToyDomain) -> Result<Vec<Vec<u8>>, FillError> {
                Ok(vec![b"one".to_vec()])
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let (domain, _) = domain(dir.path(), 0);
        domain.cache().register(NS).unwrap();
        let namespaces = Namespaces {
            uses: vec![Arc::new(NoRepoUse)],
            off: Vec::new(),
        };

        let warmed = warm(&domain, &namespaces, NS.name, &Source::Scan)
            .await
            .unwrap();
        assert!(warmed.no_repository.is_some(), "{warmed:?}");
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        assert_eq!(domain.cache().disk().warmed(NS.name).unwrap(), None);
        drop(domain);

        let reopened = RedbCacheTier::open(dir.path(), 1024 * 1024).unwrap();
        assert_eq!(reopened.warmed(NS.name).unwrap(), None);
    }

    #[tokio::test]
    async fn registration_under_each_history_mode() {
        let archive_namespaces = [
            TOTALS.name,
            ASSETS.name,
            POOL_REGISTRATIONS.name,
            POOL_BLOCKS.name,
        ];

        let dir = tempfile::tempdir().unwrap();
        let (full, _) = domain(&dir.path().join("full"), 0);
        let full_ns = register(&full).unwrap();
        assert!(full_ns.off.is_empty());
        let full_registered: Vec<_> = full
            .cache()
            .stats()
            .unwrap()
            .namespaces
            .into_iter()
            .map(|ns| ns.name)
            .collect();
        for name in archive_namespaces {
            assert!(full_registered.contains(&name), "full missing {name}");
        }

        for (label, history, expected_why) in [
            (
                "rolling",
                HistoryConfig::rolling(HistoryWindow::slots(1_000)),
                "rolling",
            ),
            ("none", HistoryConfig::none(), "no archive"),
        ] {
            let genesis = Arc::new(dolos_cardano::include::preview::load());
            let (_, _, chain_config) = build_synthetic_blocks(chain());
            let domain = ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None)
                .with_history_config(history)
                .with_cache_config(cache_config(0))
                .with_persistent_cache(dir.path().join(label))
                .unwrap();
            let namespaces = register(&domain).unwrap();

            for name in archive_namespaces {
                let off = namespaces
                    .off
                    .iter()
                    .find(|off| off.name == name)
                    .unwrap_or_else(|| panic!("{label}: {name} should be off"));
                assert!(
                    off.why.contains(expected_why),
                    "{label}/{name}: unexpected reason {:?}",
                    off.why
                );
            }

            for name in [TOTALS.name, ASSETS.name] {
                let err = warm(&domain, &namespaces, name, &Source::Scan)
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("is off"), "{label}/{name}: {err}");
            }

            #[cfg(feature = "minibf")]
            {
                let registered: Vec<_> = domain
                    .cache()
                    .stats()
                    .unwrap()
                    .namespaces
                    .into_iter()
                    .map(|ns| ns.name)
                    .collect();
                for name in ["pool-offchain", "drep-offchain", "proposal-offchain"] {
                    assert!(
                        registered.contains(&name),
                        "{label}: missing off-chain {name}"
                    );
                    assert!(
                        namespaces.uses.iter().any(|u| u.namespace() == name),
                        "{label}: missing off-chain use {name}"
                    );
                }
            }
        }
    }
}

#[cfg(all(test, feature = "minibf"))]
mod anchors_tests {
    use std::sync::Arc;

    use dolos_cardano::model::{
        DRepExpiry, DRepKey, DRepObservationState, DRepState, EpochValue, PoolKey, PoolParams,
        PoolSnapshot, PoolState, ProposalAction, ProposalKey, ProposalState,
    };
    use dolos_core::{
        config::{CacheConfig, HistoryConfig, HistoryWindow, MinibfConfig},
        import::ImportExt as _,
        CacheDiskTier as _, StateStore as _, StateWriter as _,
    };
    use dolos_minibf::{DREP_OFFCHAIN, POOL_OFFCHAIN, PROPOSAL_OFFCHAIN};
    use dolos_testing::{
        synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
        toy_domain::ToyDomain,
        MIN_UTXO_AMOUNT,
    };
    use http_body_util::BodyExt as _;
    use pallas::{
        crypto::hash::Hash,
        ledger::primitives::{
            conway::{Anchor, Certificate, DRep, RationalNumber},
            PoolMetadata, StakeCredential,
        },
    };
    use stelae::{
        dir::SnapshotDir, inscription::Inscription, RecordSink as _, SnapshotReader as _,
        SnapshotWriter as _,
    };
    use stelae_anchors::{
        body_hash, compression, parameters, position, record, seal, shard_of, AnchorRecord,
        AnchorsProfile, Bodies, Coverage, Expected, Kind, Position, ShardScope, COMPRESSION_LEVEL,
    };
    use stelae_driver::place_layers;
    use tower::ServiceExt as _;

    use super::*;

    const PREVIEW_MAGIC: u64 = 2;

    fn preview_domain(dir: &Path, pruned: bool) -> ToyDomain {
        let genesis = Arc::new(dolos_cardano::include::preview::load());
        let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 2,
            txs_per_block: 1,
            slot_step: 43_200,
            plain_txs: true,
            seed_amount: MIN_UTXO_AMOUNT + 7,
            ..Default::default()
        });

        let mut domain = ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None)
            .with_cache_config(CacheConfig::default())
            .with_persistent_cache(dir)
            .unwrap();

        if pruned {
            domain = domain.with_history_config(HistoryConfig::rolling(HistoryWindow::slots(100)));
        }

        domain.import_blocks(blocks).unwrap();
        domain
    }

    fn seed_pool(domain: &ToyDomain, id_byte: u8, hash: [u8; 32], url: &str) -> Hash<28> {
        let operator = Hash::new([id_byte; 28]);
        let snapshot = PoolSnapshot {
            is_retired: false,
            blocks_minted: 0,
            params: PoolParams {
                vrf_keyhash: [0u8; 32].into(),
                pledge: 0,
                cost: 0,
                margin: RationalNumber {
                    numerator: 0,
                    denominator: 1,
                },
                reward_account: vec![0xe0; 29],
                pool_owners: vec![],
                relays: vec![],
                pool_metadata: Some(PoolMetadata {
                    url: url.to_owned(),
                    hash: hash.to_vec().into(),
                }),
            },
            is_new: false,
            stake: None,
            delegators: None,
            live_pledge: None,
        };

        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(
                &PoolKey(operator),
                &PoolState {
                    operator,
                    snapshot: EpochValue::with_live(1, snapshot),
                    retiring_epoch: None,
                    deposit: 500,
                    calidus: None,
                },
            )
            .unwrap();
        writer.commit().unwrap();
        operator
    }

    fn seed_drep(domain: &ToyDomain, id_byte: u8, hash: [u8; 32], url: &str) -> String {
        let raw_hash = [id_byte; 28];
        let cred = StakeCredential::AddrKeyhash(raw_hash.into());
        let drep_key = DRepKey(DRep::Key(raw_hash.into()));
        let anchor = Anchor {
            url: url.to_owned(),
            content_hash: hash.into(),
        };

        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(
                &drep_key,
                &DRepState {
                    registered_at: Some((10, 0)),
                    last_active_slot: Some(10),
                    unregistered_at: None,
                    expired: false,
                    deposit: 500,
                    identifier: DRep::Key(raw_hash.into()),
                    expiry: DRepExpiry::new(20, 1),
                },
            )
            .unwrap();
        writer
            .write_entity_typed(
                &drep_key,
                &DRepObservationState {
                    first_seen: (10, 0, 0),
                    anchor: Some(anchor),
                },
            )
            .unwrap();
        writer.commit().unwrap();

        let _ = cred;
        let mut cip129 = Vec::with_capacity(29);
        cip129.push(0x22);
        cip129.extend_from_slice(&raw_hash);
        bech32::encode::<bech32::Bech32>(bech32::Hrp::parse("drep").unwrap(), &cip129).unwrap()
    }

    fn seed_proposal(domain: &ToyDomain, tx_byte: u8, hash: [u8; 32], url: &str) -> Hash<32> {
        let tx = Hash::new([tx_byte; 32]);
        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(
                &ProposalKey::new(tx, 0),
                &ProposalState {
                    slot: 100,
                    tx,
                    idx: 0,
                    action: ProposalAction::Info,
                    max_epoch: Some(100),
                    ratified_epoch: None,
                    canceled_epoch: None,
                    deposit: Some(100_000),
                    reward_account: None,
                    proposed_in: 0,
                    parent: None,
                    purpose: None,
                    anchor: Some(Anchor {
                        url: url.to_owned(),
                        content_hash: hash.into(),
                    }),
                    cc_votes: Default::default(),
                    drep_votes: Default::default(),
                    spo_votes: Default::default(),
                },
            )
            .unwrap();
        writer.commit().unwrap();
        tx
    }

    /// Finds a body whose blake2b-256 hash starts with `target_shard`.
    fn body_in_shard(target_shard: u8, make: impl Fn(u32) -> Vec<u8>) -> ([u8; 32], Vec<u8>) {
        for nonce in 0..100_000u32 {
            let body = make(nonce);
            let hash = body_hash(&body);
            if shard_of(&hash) == target_shard {
                return (hash, body);
            }
        }
        panic!("could not find body in shard {target_shard}");
    }

    fn seal_repo(dir: &Path, magic: u64, expected: &Expected, bodies: &Bodies) {
        let repo = SnapshotDir::create(dir).unwrap();
        seal(&repo, magic, 1, None, expected, bodies).unwrap();
    }

    async fn get_json(app: &axum::Router, uri: &str) -> serde_json::Value {
        let response = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK, "{uri}");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn warm_scan_fills_all_three_namespaces_minibf_reads_them_and_second_run_opens_no_source()
    {
        let dir = tempfile::tempdir().unwrap();
        // Pruned node: `candidate_anchors` reads state alone.
        let domain = preview_domain(&dir.path().join("cache"), true);
        let namespaces = register(&domain).unwrap();

        let pool_body =
            br#"{"name":"Test Pool","description":"Anchor test","ticker":"TST","homepage":"https://pool.invalid"}"#
                .to_vec();
        let pool_hash = body_hash(&pool_body);
        let drep_body = br#"{"@context":{},"body":{"givenName":"Test DRep"}}"#.to_vec();
        let drep_hash = body_hash(&drep_body);
        let prop_body =
            br#"{"@context":{},"body":{"title":"Test Proposal","abstract":"abs","motivation":"mot","rationale":"rat"}}"#
                .to_vec();
        let prop_hash = body_hash(&prop_body);

        let pool_op = seed_pool(&domain, 0x11, pool_hash, "https://pool.invalid/meta.json");
        let drep_id = seed_drep(&domain, 0x22, drep_hash, "https://drep.invalid/meta.json");
        let prop_tx = seed_proposal(&domain, 0x33, prop_hash, "https://prop.invalid/meta.json");

        let mut expected = Expected::default();
        expected.pools.insert(pool_hash);
        expected.dreps.insert(drep_hash);
        expected.proposals.insert(prop_hash);

        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, pool_hash, pool_body);
        bodies.insert(Kind::Drep, drep_hash, drep_body);
        bodies.insert(Kind::Proposal, prop_hash, prop_body);

        let repo_dir = dir.path().join("anchors");
        seal_repo(&repo_dir, PREVIEW_MAGIC, &expected, &bodies);
        let outside = OutsideSource::dir(&repo_dir);

        for ns in [
            POOL_OFFCHAIN.name,
            DREP_OFFCHAIN.name,
            PROPOSAL_OFFCHAIN.name,
        ] {
            let warmed = warm_from(&domain, &namespaces, ns, &Source::Scan, &outside)
                .await
                .unwrap();
            assert_eq!(
                (warmed.keys, warmed.kept, warmed.current),
                (1, 1, 0),
                "{ns}"
            );
            assert!(warmed.failed.is_empty(), "{ns}: {:?}", warmed.failed);
            print_warmed(&warmed).unwrap();
        }

        // Every stored body is served through the real minibf read path without
        // touching the `.invalid` anchor URLs.
        let app = dolos_minibf::build_router(
            MinibfConfig::new(([127, 0, 0, 1], 0).into()),
            domain.clone(),
        );

        let pool_json = get_json(&app, &format!("/pools/{}/metadata", hex::encode(pool_op))).await;
        assert_eq!(pool_json["ticker"], "TST");
        assert_eq!(pool_json["name"], "Test Pool");

        let drep_json = get_json(&app, &format!("/governance/dreps/{drep_id}/metadata")).await;
        assert!(drep_json["error"].is_null(), "{drep_json}");
        assert_eq!(drep_json["json_metadata"]["body"]["givenName"], "Test DRep");

        let prop_json = get_json(
            &app,
            &format!("/governance/proposals/{}/0/metadata", hex::encode(prop_tx)),
        )
        .await;
        assert_eq!(prop_json["json_metadata"]["body"]["title"], "Test Proposal");

        // Delete the source layout and pass an `opened` probe: a second run
        // finds every candidate current and never opens the source.
        std::fs::remove_dir_all(&repo_dir).unwrap();
        for ns in [
            POOL_OFFCHAIN.name,
            DREP_OFFCHAIN.name,
            PROPOSAL_OFFCHAIN.name,
        ] {
            let opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut probe = OutsideSource::dir(&repo_dir);
            probe.test_opts.opened = Some(opened.clone());
            let again = warm_from(&domain, &namespaces, ns, &Source::Scan, &probe)
                .await
                .unwrap();
            assert_eq!(
                (again.keys, again.kept, again.current),
                (1, 0, 1),
                "{ns}: {again:?}"
            );
            assert!(again.failed.is_empty(), "{ns}: {:?}", again.failed);
            assert!(
                !opened.load(std::sync::atomic::Ordering::Acquire),
                "{ns}: second run opened its source"
            );
        }
    }

    #[tokio::test]
    async fn warm_counts_absent_candidate_with_no_entry_and_no_failure_record() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let present_body = br#"{"name":"Present","ticker":"PRS"}"#.to_vec();
        let present_hash = body_hash(&present_body);
        let missing_hash = [0xab; 32];

        seed_pool(&domain, 0x01, present_hash, "https://present.invalid");
        seed_pool(&domain, 0x02, missing_hash, "https://missing.invalid");

        let mut expected = Expected::default();
        expected.pools.insert(present_hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, present_hash, present_body);

        let repo_dir = dir.path().join("anchors");
        seal_repo(&repo_dir, PREVIEW_MAGIC, &expected, &bodies);

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&repo_dir),
        )
        .await
        .unwrap();

        assert_eq!(
            (
                warmed.keys,
                warmed.kept,
                warmed.not_in_archive,
                warmed.over_limit
            ),
            (2, 1, 1, 0),
            "{warmed:?}"
        );
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        print_warmed(&warmed).unwrap();

        let disk = domain.cache().disk();
        assert!(disk
            .get(POOL_OFFCHAIN.name, &present_hash)
            .unwrap()
            .is_some());
        assert!(disk
            .get(POOL_OFFCHAIN.name, &missing_hash)
            .unwrap()
            .is_none());
        assert_eq!(disk.entries("pool-offchain-failures").unwrap(), 0);
    }

    #[tokio::test]
    async fn warm_counts_over_limit_record_and_keeps_rest_of_layer_usable() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let shard = 0x42u8;
        let (ok_hash, ok_body) = body_in_shard(shard, |n| {
            format!(r#"{{"name":"Ok {n}","ticker":"OK"}}"#).into_bytes()
        });
        let (big_hash, big_body) = body_in_shard(shard, |n| {
            let pad = "x".repeat(600);
            format!(r#"{{"name":"Big {n}","description":"{pad}"}}"#).into_bytes()
        });
        assert!(ok_body.len() <= 512);
        assert!(big_body.len() > 512);

        seed_pool(&domain, 0x01, ok_hash, "https://ok.invalid");
        seed_pool(&domain, 0x02, big_hash, "https://big.invalid");

        let mut expected = Expected::default();
        expected.pools.insert(ok_hash);
        expected.pools.insert(big_hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, ok_hash, ok_body);
        bodies.insert(Kind::Pool, big_hash, big_body);

        let repo_dir = dir.path().join("anchors");
        seal_repo(&repo_dir, PREVIEW_MAGIC, &expected, &bodies);

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&repo_dir),
        )
        .await
        .unwrap();

        assert_eq!(
            (
                warmed.keys,
                warmed.kept,
                warmed.over_limit,
                warmed.not_in_archive
            ),
            (2, 1, 1, 0),
            "{warmed:?}"
        );
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        print_warmed(&warmed).unwrap();

        let disk = domain.cache().disk();
        assert!(disk.get(POOL_OFFCHAIN.name, &ok_hash).unwrap().is_some());
        assert!(disk.get(POOL_OFFCHAIN.name, &big_hash).unwrap().is_none());
        assert_eq!(disk.entries("pool-offchain-failures").unwrap(), 0);
    }

    #[tokio::test]
    async fn warm_refuses_bad_hash_layer_whole_while_storing_other_layers() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let bad_shard = 0x10u8;
        let good_shard = 0x20u8;

        let (victim_hash, victim_body) = body_in_shard(bad_shard, |n| {
            format!(r#"{{"name":"Victim {n}","ticker":"VIC"}}"#).into_bytes()
        });
        let (corrupt_hash, _) = body_in_shard(bad_shard, |n| {
            format!(r#"{{"name":"Original {n}","ticker":"COR"}}"#).into_bytes()
        });
        assert_ne!(victim_hash, corrupt_hash);
        let (other_hash, other_body) = body_in_shard(good_shard, |n| {
            format!(r#"{{"name":"Other {n}","ticker":"OTH"}}"#).into_bytes()
        });

        seed_pool(&domain, 0x01, victim_hash, "https://victim.invalid");
        seed_pool(&domain, 0x02, corrupt_hash, "https://corrupt.invalid");
        seed_pool(&domain, 0x03, other_hash, "https://other.invalid");

        // Build the corrupted shard with a raw layer sink, keeping hashes in
        // ascending order so only the body hash check fails.
        let repo_dir = dir.path().join("anchors");
        let repo = SnapshotDir::create(&repo_dir).unwrap();

        let mut bad_records = [
            AnchorRecord::new(victim_hash, victim_body),
            AnchorRecord::new(corrupt_hash, b"tampered-body".to_vec()),
        ];
        bad_records.sort_by_key(|r| r.hash);

        let bad_spec = ShardScope::new(PREVIEW_MAGIC, bad_shard)
            .layer_spec(Kind::Pool)
            .unwrap();
        let mut sink = repo
            .layer_sink(&AnchorsProfile, &bad_spec, COMPRESSION_LEVEL)
            .unwrap();
        for rec in &bad_records {
            sink.write_record(&record::encode(rec).unwrap()).unwrap();
        }
        let bad_layer = sink.finish().unwrap().descriptor;

        let good_spec = ShardScope::new(PREVIEW_MAGIC, good_shard)
            .layer_spec(Kind::Pool)
            .unwrap();
        let mut sink = repo
            .layer_sink(&AnchorsProfile, &good_spec, COMPRESSION_LEVEL)
            .unwrap();
        sink.write_record(&record::encode(&AnchorRecord::new(other_hash, other_body)).unwrap())
            .unwrap();
        let good_layer = sink.finish().unwrap().descriptor;

        let mut expected = Expected::default();
        expected
            .pools
            .extend([victim_hash, corrupt_hash, other_hash]);
        let mut cov = Coverage::for_expected(&expected);
        cov.pools.present = 3;

        let mut inscription = Inscription::new(
            &AnchorsProfile,
            1,
            position(&Position {
                network_magic: PREVIEW_MAGIC,
                epoch: 1,
            }),
            parameters(&cov),
            compression(),
        );
        place_layers(&AnchorsProfile, &mut inscription, [bad_layer, good_layer]).unwrap();
        repo.seal(&AnchorsProfile, &inscription).unwrap();

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&repo_dir),
        )
        .await
        .unwrap();

        assert_eq!(warmed.keys, 3);
        assert_eq!(warmed.kept, 1, "{warmed:?}");
        assert_eq!(warmed.failed.len(), 2, "{:?}", warmed.failed);
        for (_, err) in &warmed.failed {
            assert!(
                err.contains(&format!("anchors-pool shard {bad_shard}")),
                "{err}"
            );
        }
        assert!(print_warmed(&warmed).is_err());

        let disk = domain.cache().disk();
        assert!(disk.get(POOL_OFFCHAIN.name, &other_hash).unwrap().is_some());
        assert!(disk
            .get(POOL_OFFCHAIN.name, &victim_hash)
            .unwrap()
            .is_none());
        assert!(disk
            .get(POOL_OFFCHAIN.name, &corrupt_hash)
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn warm_refuses_layer_and_snapshot_of_another_network() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let body = br#"{"name":"Pool","ticker":"PL"}"#.to_vec();
        let hash = body_hash(&body);
        seed_pool(&domain, 0x01, hash, "https://pool.invalid");

        // 1. Snapshot position matches preview (2), but the layer header names preprod
        //    (1).
        let wrong_layer_dir = dir.path().join("wrong-layer");
        let repo = SnapshotDir::create(&wrong_layer_dir).unwrap();
        let shard = shard_of(&hash);
        let spec = ShardScope::new(1, shard).layer_spec(Kind::Pool).unwrap();
        let mut sink = repo
            .layer_sink(&AnchorsProfile, &spec, COMPRESSION_LEVEL)
            .unwrap();
        sink.write_record(&record::encode(&AnchorRecord::new(hash, body.clone())).unwrap())
            .unwrap();
        let layer = sink.finish().unwrap().descriptor;

        let mut expected = Expected::default();
        expected.pools.insert(hash);
        let mut cov = Coverage::for_expected(&expected);
        cov.pools.present = 1;
        let mut inscription = Inscription::new(
            &AnchorsProfile,
            1,
            position(&Position {
                network_magic: PREVIEW_MAGIC,
                epoch: 1,
            }),
            parameters(&cov),
            compression(),
        );
        place_layers(&AnchorsProfile, &mut inscription, [layer]).unwrap();
        repo.seal(&AnchorsProfile, &inscription).unwrap();

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&wrong_layer_dir),
        )
        .await
        .unwrap();
        assert_eq!((warmed.kept, warmed.failed.len()), (0, 1), "{warmed:?}");
        assert!(
            warmed.failed[0].1.contains("network 1, not 2"),
            "{:?}",
            warmed.failed
        );
        assert!(print_warmed(&warmed).is_err());
        assert_eq!(
            domain.cache().disk().entries(POOL_OFFCHAIN.name).unwrap(),
            0
        );

        // 2. Whole snapshot sealed for preprod (1) warmed on a preview (2) node.
        let wrong_snap_dir = dir.path().join("wrong-snap");
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash, body);
        seal_repo(&wrong_snap_dir, 1, &expected, &bodies);

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&wrong_snap_dir),
        )
        .await
        .unwrap();
        assert_eq!((warmed.kept, warmed.failed.len()), (0, 1), "{warmed:?}");
        assert!(
            warmed.failed[0].1.contains("network magic 1"),
            "{:?}",
            warmed.failed
        );
        assert!(print_warmed(&warmed).is_err());
    }

    #[tokio::test]
    async fn warm_drep_cleared_anchor_is_not_in_archive_and_retired_drep_is_not_a_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let mut genesis = dolos_cardano::include::preview::load();
        genesis.force_protocol = Some(9);
        genesis.shelley.epoch_length = Some(500);
        genesis.shelley.security_param = Some(5);
        genesis.byron.protocol_consts.k = 5;

        let active_body = br#"{"@context":{},"body":{"givenName":"Active"}}"#.to_vec();
        let active_hash = body_hash(&active_body);
        let cleared_hash = body_hash(br#"{"@context":{},"body":{"givenName":"Cleared"}}"#);
        let retired_body = br#"{"@context":{},"body":{"givenName":"Retired"}}"#.to_vec();
        let retired_hash = body_hash(&retired_body);

        let drep_active = StakeCredential::AddrKeyhash([0x11; 28].into());
        let drep_cleared = StakeCredential::AddrKeyhash([0x22; 28].into());
        let drep_retired = StakeCredential::AddrKeyhash([0x33; 28].into());

        let mk_anchor = |hash: [u8; 32], url: &str| Anchor {
            url: url.to_owned(),
            content_hash: hash.into(),
        };

        let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 2,
            txs_per_block: 1,
            slot: 250,
            slot_step: 250,
            plain_txs: true,
            seed_amount: MIN_UTXO_AMOUNT + 7,
            extra_certs_by_block: vec![
                vec![vec![
                    Certificate::RegDRepCert(
                        drep_active.clone(),
                        0,
                        Some(mk_anchor(active_hash, "https://active.invalid")),
                    ),
                    Certificate::RegDRepCert(
                        drep_cleared.clone(),
                        0,
                        Some(mk_anchor(cleared_hash, "https://cleared.invalid")),
                    ),
                    Certificate::RegDRepCert(
                        drep_retired.clone(),
                        0,
                        Some(mk_anchor(retired_hash, "https://retired.invalid")),
                    ),
                ]],
                vec![vec![
                    Certificate::UpdateDRepCert(drep_cleared, None),
                    Certificate::UnRegDRepCert(drep_retired, 0),
                ]],
            ],
            ..Default::default()
        });

        let domain =
            ToyDomain::new_with_genesis_and_config(Arc::new(genesis), chain_config, None, None)
                .with_cache_config(CacheConfig::default())
                .with_persistent_cache(dir.path().join("cache"))
                .unwrap();
        domain.import_blocks(blocks).unwrap();
        let namespaces = register(&domain).unwrap();

        // Confirm candidates exclude the retired DRep and retain the cleared one.
        let candidates = DRepOffchain::new().candidates(&domain).unwrap();
        assert!(candidates.contains(&active_hash.to_vec()));
        assert!(candidates.contains(&cleared_hash.to_vec()));
        assert!(!candidates.contains(&retired_hash.to_vec()));

        // Active set (from exact ledger read) holds only `active_hash`.
        let exact = dolos_cardano::active_anchors(domain.state(), domain.archive(), 1).unwrap();
        assert_eq!(exact.dreps.len(), 1);
        assert!(exact.dreps.contains_key(&active_hash));

        let mut expected = Expected::default();
        expected.dreps.insert(active_hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Drep, active_hash, active_body);

        let repo_dir = dir.path().join("anchors");
        seal_repo(&repo_dir, PREVIEW_MAGIC, &expected, &bodies);

        let warmed = warm_from(
            &domain,
            &namespaces,
            DREP_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&repo_dir),
        )
        .await
        .unwrap();

        assert_eq!(
            (warmed.keys, warmed.kept, warmed.not_in_archive),
            (2, 1, 1),
            "{warmed:?}"
        );
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        print_warmed(&warmed).unwrap();

        let disk = domain.cache().disk();
        assert!(disk
            .get(DREP_OFFCHAIN.name, &active_hash)
            .unwrap()
            .is_some());
        assert!(disk
            .get(DREP_OFFCHAIN.name, &cleared_hash)
            .unwrap()
            .is_none());
        assert!(disk
            .get(DREP_OFFCHAIN.name, &retired_hash)
            .unwrap()
            .is_none());
        assert_eq!(disk.entries("drep-offchain-failures").unwrap(), 0);
    }

    #[tokio::test]
    async fn warm_refuses_source_on_totals_and_parses_cli_flags() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let err = warm_from(
            &domain,
            &namespaces,
            TOTALS.name,
            &Source::Scan,
            &OutsideSource::dir(dir.path()),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("totals"), "{err}");
        assert!(err.to_string().contains("--source"), "{err}");

        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            args: WarmArgs,
        }

        let parsed = <Cli as clap::Parser>::try_parse_from([
            "warm",
            "--namespace",
            "pool-offchain",
            "--scan",
            "--source",
            "/tmp/anchors",
        ])
        .unwrap();
        assert_eq!(
            parsed.args.source,
            Some(AnchorsOrigin::Dir(PathBuf::from("/tmp/anchors")))
        );

        let parsed = <Cli as clap::Parser>::try_parse_from([
            "warm",
            "--namespace",
            "pool-offchain",
            "--scan",
            "--source",
            "file:///tmp/anchors",
        ])
        .unwrap();
        assert_eq!(
            parsed.args.source,
            Some(AnchorsOrigin::Dir(PathBuf::from("/tmp/anchors")))
        );

        let parsed = <Cli as clap::Parser>::try_parse_from([
            "warm",
            "--namespace",
            "pool-offchain",
            "--scan",
            "--source",
            "oci://oci.stelae.store/cardano/mainnet/anchors",
            "--registry-user",
            "reader",
        ])
        .unwrap();
        assert!(matches!(parsed.args.source, Some(AnchorsOrigin::Repo(_))));
        assert_eq!(
            parsed.args.credentials.registry_user.as_deref(),
            Some("reader")
        );

        assert!(<Cli as clap::Parser>::try_parse_from([
            "warm",
            "--namespace",
            "pool-offchain",
            "--scan",
            "--source",
            "https://example.invalid/anchors",
        ])
        .is_err());
    }

    #[tokio::test]
    async fn warm_keys_verify_and_clear_previous_work_for_offchain() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let body = br#"{"name":"Pool","ticker":"PL"}"#.to_vec();
        let hash = body_hash(&body);
        let absent = [0xee; 32];

        let mut expected = Expected::default();
        expected.pools.insert(hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash, body);

        let repo_dir = dir.path().join("anchors");
        seal_repo(&repo_dir, PREVIEW_MAGIC, &expected, &bodies);
        let outside = OutsideSource::dir(&repo_dir);

        let keys_path = dir.path().join("hashes.txt");
        std::fs::write(
            &keys_path,
            format!("{}\n{}\n", hex::encode(hash), hex::encode(absent)),
        )
        .unwrap();

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Keys(keys_path),
            &outside,
        )
        .await
        .unwrap();
        assert_eq!(
            (warmed.keys, warmed.kept, warmed.not_in_archive),
            (2, 1, 1),
            "{warmed:?}"
        );
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);

        // Bad key length is refused.
        let bad_keys = dir.path().join("bad.txt");
        std::fs::write(&bad_keys, "abcd\n").unwrap();
        let err = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Keys(bad_keys),
            &outside,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("32-byte"), "{err}");

        // `verify` re-hashes stored bodies locally without touching the source.
        let verified = verify(&domain, &namespaces, Some(POOL_OFFCHAIN.name), 100).unwrap();
        assert_eq!(verified.checked, 1);
        assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);
        report_verified(&verified, &FormatArgs::default()).unwrap();

        // Corrupt the stored entry and confirm `verify` flags it unhealthy.
        let disk = domain.cache().disk();
        let entry = disk.get(POOL_OFFCHAIN.name, &hash).unwrap().unwrap();
        let mut corrupted = entry.value.to_vec();
        corrupted[0] ^= 0xff;
        disk.put(POOL_OFFCHAIN.name, &hash, &corrupted, entry.cost)
            .unwrap();

        let verified = verify(&domain, &namespaces, Some(POOL_OFFCHAIN.name), 100).unwrap();
        assert_eq!(verified.checked, 1);
        assert_eq!(verified.mismatches.len(), 1);
        assert_eq!(verified.mismatches[0].key, hex::encode(hash));
        let err = report_verified(&verified, &FormatArgs::default()).unwrap_err();
        assert_eq!(
            crate::output::ExitCode::of(&err),
            crate::output::ExitCode::Unhealthy
        );

        // `cache clear` then `warm --previous` restores the valid entry.
        let wiped = clear(&domain, &namespaces, &Target::One(POOL_OFFCHAIN.name)).unwrap();
        assert_eq!(wiped, vec![(POOL_OFFCHAIN.name, 1)]);
        assert_eq!(disk.entries(POOL_OFFCHAIN.name).unwrap(), 0);

        let restored = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Previous,
            &outside,
        )
        .await
        .unwrap();
        assert_eq!((restored.keys, restored.kept), (1, 1), "{restored:?}");

        let verified = verify(&domain, &namespaces, Some(POOL_OFFCHAIN.name), 100).unwrap();
        assert_eq!(verified.checked, 1);
        assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);
    }

    #[tokio::test]
    async fn warm_on_network_without_anchors_repository_exits_zero() {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();

        let dir = tempfile::tempdir().unwrap();

        // 1. Custom network (devnet magic) with no default anchors repository.
        let mut genesis = dolos_cardano::include::devnet::load();
        genesis.force_protocol = Some(9);
        let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 1,
            txs_per_block: 1,
            plain_txs: true,
            seed_amount: MIN_UTXO_AMOUNT + 7,
            ..Default::default()
        });
        let custom =
            ToyDomain::new_with_genesis_and_config(Arc::new(genesis), chain_config, None, None)
                .with_cache_config(CacheConfig::default())
                .with_persistent_cache(dir.path().join("custom-cache"))
                .unwrap();
        custom.import_blocks(blocks).unwrap();
        let namespaces = register(&custom).unwrap();
        seed_pool(&custom, 0x01, [0xaa; 32], "https://custom.invalid");

        let warmed = warm_from(
            &custom,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::default(),
        )
        .await
        .unwrap();
        assert!(warmed.no_repository.is_some(), "{warmed:?}");
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        assert_eq!(
            custom.cache().disk().warmed(POOL_OFFCHAIN.name).unwrap(),
            None
        );
        print_warmed(&warmed).unwrap();
        drop(custom);

        let reopened_custom =
            dolos_redb3::cache::RedbCacheTier::open(dir.path().join("custom-cache"), 1024 * 1024)
                .unwrap();
        assert_eq!(reopened_custom.warmed(POOL_OFFCHAIN.name).unwrap(), None);
        drop(reopened_custom);

        // 2. Default official address whose repository is not published yet (404
        //    NAME_UNKNOWN) exits 0.
        let preview = preview_domain(&dir.path().join("preview-cache"), false);
        let namespaces = register(&preview).unwrap();
        seed_pool(&preview, 0x02, [0xbb; 32], "https://preview.invalid");

        let server = stub_registry(
            "404 Not Found",
            r#"{"errors":[{"code":"NAME_UNKNOWN","message":"repository name not known"}]}"#,
        );
        let mut default_addr = OutsideSource {
            origin: Some(
                format!("oci://{}/cardano/preview/anchors", server.addr)
                    .parse()
                    .unwrap(),
            ),
            insecure: true,
            ..OutsideSource::default()
        };
        default_addr.test_opts.treat_origin_as_default = true;
        let warmed = warm_from(
            &preview,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &default_addr,
        )
        .await
        .unwrap();
        drop(server);
        assert!(warmed.no_repository.is_some(), "{warmed:?}");
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        assert_eq!(
            preview.cache().disk().warmed(POOL_OFFCHAIN.name).unwrap(),
            None
        );
        print_warmed(&warmed).unwrap();

        // 3. An explicit `--source` directory holding no snapshot fails non-zero.
        let empty_repo = dir.path().join("empty-anchors");
        SnapshotDir::create(&empty_repo).unwrap();

        let warmed = warm_from(
            &preview,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&empty_repo),
        )
        .await
        .unwrap();
        assert!(warmed.no_repository.is_none(), "{warmed:?}");
        assert_eq!(warmed.failed.len(), 1, "{:?}", warmed.failed);
        assert!(print_warmed(&warmed).is_err());
        assert_eq!(
            preview.cache().disk().warmed(POOL_OFFCHAIN.name).unwrap(),
            None
        );
        drop(preview);

        let reopened_preview =
            dolos_redb3::cache::RedbCacheTier::open(dir.path().join("preview-cache"), 1024 * 1024)
                .unwrap();
        assert_eq!(reopened_preview.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    }

    struct StubRegistry {
        addr: std::net::SocketAddr,
        stop: Arc<std::sync::atomic::AtomicBool>,
        connections: Arc<std::sync::atomic::AtomicUsize>,
        blob_gets: Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl StubRegistry {
        fn connections(&self) -> usize {
            self.connections.load(std::sync::atomic::Ordering::Acquire)
        }

        fn blob_gets(&self) -> std::collections::HashMap<String, usize> {
            self.blob_gets.lock().unwrap().clone()
        }
    }

    impl Drop for StubRegistry {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::Release);
            std::net::TcpStream::connect(self.addr).ok();
            if let Some(handle) = self.handle.take() {
                handle.join().ok();
            }
        }
    }

    #[derive(Clone)]
    enum BlobFault {
        None,
        FailLayerBlobs503 { config_digest: String },
        CorruptBlob { target_digest: String },
    }

    fn read_http_request_line(stream: &mut std::net::TcpStream) -> Option<(String, String)> {
        use std::io::Read as _;

        let mut buf = Vec::with_capacity(1024);
        let mut chunk = [0u8; 1024];
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.len() < 16_384 {
            match stream.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(_) => break,
            }
        }
        let text = std::str::from_utf8(&buf).ok()?;
        let line = text.lines().next()?;
        let mut parts = line.split_whitespace();
        Some((parts.next()?.to_owned(), parts.next()?.to_owned()))
    }

    fn write_http_response(
        stream: &mut std::net::TcpStream,
        status: &str,
        content_type: &str,
        extra_headers: &str,
        body: &[u8],
        send_body: bool,
    ) {
        use std::io::Write as _;

        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).ok();
        if send_body {
            stream.write_all(body).ok();
        }
        stream.flush().ok();
    }

    /// Minimal HTTP stub that answers every request with `status` and `body`.
    fn stub_registry(status: &'static str, body: &'static str) -> StubRegistry {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_flag = stop.clone();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let conns_flag = connections.clone();
        let blob_gets = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));

        let handle = std::thread::spawn(move || {
            while !stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        if stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                            break;
                        }
                        conns_flag.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        stream.set_nonblocking(false).ok();
                        stream.set_read_timeout(Some(Duration::from_secs(2))).ok();
                        let Some((method, _)) = read_http_request_line(&mut stream) else {
                            continue;
                        };
                        write_http_response(
                            &mut stream,
                            status,
                            "application/json",
                            "",
                            body.as_bytes(),
                            method != "HEAD",
                        );
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        StubRegistry {
            addr,
            stop,
            connections,
            blob_gets,
            handle: Some(handle),
        }
    }

    /// OCI Distribution HTTP stub backed by an OCI image layout directory on
    /// disk, counting connections and per-digest blob GETs, with optional fault
    /// injection for layer blobs.
    fn layout_stub_registry(layout_dir: &Path, fault: BlobFault) -> StubRegistry {
        let root = layout_dir.to_path_buf();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_flag = stop.clone();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let conns_flag = connections.clone();
        let blob_gets = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let blob_gets_ref = blob_gets.clone();

        let handle = std::thread::spawn(move || {
            while !stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        if stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                            break;
                        }
                        conns_flag.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        stream.set_nonblocking(false).ok();
                        stream.set_read_timeout(Some(Duration::from_secs(2))).ok();
                        let Some((method, path)) = read_http_request_line(&mut stream) else {
                            continue;
                        };
                        let send_body = method != "HEAD";

                        if path == "/v2/" || path == "/v2" {
                            write_http_response(
                                &mut stream,
                                "200 OK",
                                "application/json",
                                "Docker-Distribution-Api-Version: registry/2.0\r\n",
                                b"{}",
                                send_body,
                            );
                            continue;
                        }

                        if let Some((_, reference)) = path.split_once("/manifests/") {
                            let index: serde_json::Value = serde_json::from_slice(
                                &std::fs::read(root.join("index.json")).unwrap(),
                            )
                            .unwrap();
                            let found = index["manifests"].as_array().and_then(|list| {
                                list.iter().find(|entry| {
                                    entry["digest"].as_str() == Some(reference)
                                        || entry["annotations"]["org.opencontainers.image.ref.name"]
                                            .as_str()
                                            == Some(reference)
                                })
                            });
                            let Some(entry) = found else {
                                write_http_response(
                                    &mut stream,
                                    "404 Not Found",
                                    "application/json",
                                    "",
                                    br#"{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown"}]}"#,
                                    send_body,
                                );
                                continue;
                            };
                            let digest = entry["digest"].as_str().unwrap();
                            let hex_part = digest.strip_prefix("sha256:").unwrap();
                            let bytes =
                                std::fs::read(root.join("blobs/sha256").join(hex_part)).unwrap();
                            let mt = entry["mediaType"]
                                .as_str()
                                .unwrap_or("application/vnd.oci.image.manifest.v1+json");
                            write_http_response(
                                &mut stream,
                                "200 OK",
                                mt,
                                &format!("Docker-Content-Digest: {digest}\r\n"),
                                &bytes,
                                send_body,
                            );
                            continue;
                        }

                        if let Some((_, digest)) = path.split_once("/blobs/") {
                            if method == "GET" {
                                *blob_gets_ref
                                    .lock()
                                    .unwrap()
                                    .entry(digest.to_owned())
                                    .or_insert(0) += 1;
                            }
                            match &fault {
                                BlobFault::FailLayerBlobs503 { config_digest }
                                    if digest != config_digest =>
                                {
                                    write_http_response(
                                        &mut stream,
                                        "503 Service Unavailable",
                                        "application/json",
                                        "",
                                        br#"{"errors":[{"code":"UNAVAILABLE","message":"service unavailable"}]}"#,
                                        send_body,
                                    );
                                    continue;
                                }
                                BlobFault::CorruptBlob { target_digest }
                                    if digest == target_digest =>
                                {
                                    write_http_response(
                                        &mut stream,
                                        "200 OK",
                                        "application/octet-stream",
                                        &format!("Docker-Content-Digest: {digest}\r\n"),
                                        b"corrupted-blob-bytes",
                                        send_body,
                                    );
                                    continue;
                                }
                                _ => {}
                            }
                            let Some(hex_part) = digest.strip_prefix("sha256:") else {
                                write_http_response(
                                    &mut stream,
                                    "404 Not Found",
                                    "application/json",
                                    "",
                                    br#"{"errors":[{"code":"BLOB_UNKNOWN","message":"blob unknown"}]}"#,
                                    send_body,
                                );
                                continue;
                            };
                            match std::fs::read(root.join("blobs/sha256").join(hex_part)) {
                                Ok(bytes) => write_http_response(
                                    &mut stream,
                                    "200 OK",
                                    "application/octet-stream",
                                    &format!("Docker-Content-Digest: {digest}\r\n"),
                                    &bytes,
                                    send_body,
                                ),
                                Err(_) => write_http_response(
                                    &mut stream,
                                    "404 Not Found",
                                    "application/json",
                                    "",
                                    br#"{"errors":[{"code":"BLOB_UNKNOWN","message":"blob unknown"}]}"#,
                                    send_body,
                                ),
                            }
                            continue;
                        }

                        write_http_response(
                            &mut stream,
                            "404 Not Found",
                            "application/json",
                            "",
                            br#"{"errors":[{"code":"NAME_UNKNOWN","message":"not found"}]}"#,
                            send_body,
                        );
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        StubRegistry {
            addr,
            stop,
            connections,
            blob_gets,
            handle: Some(handle),
        }
    }

    #[tokio::test]
    async fn warm_oci_registry_worker_handles_absent_and_error_without_tokio_panic() {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();

        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();
        seed_pool(&domain, 0x01, [0xaa; 32], "https://pool.invalid");

        // 1. Explicit `--source oci://...` returning 404 NAME_UNKNOWN fails non-zero.
        let server = stub_registry(
            "404 Not Found",
            r#"{"errors":[{"code":"NAME_UNKNOWN","message":"repository name not known"}]}"#,
        );
        let outside = OutsideSource {
            origin: Some(
                format!("oci://{}/cardano/preview/anchors", server.addr)
                    .parse()
                    .unwrap(),
            ),
            insecure: true,
            ..OutsideSource::default()
        };
        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &outside,
        )
        .await
        .unwrap();
        drop(server);
        assert!(warmed.no_repository.is_none(), "{warmed:?}");
        assert_eq!(warmed.failed.len(), 1, "{:?}", warmed.failed);
        assert!(
            warmed.failed[0].1.contains("holds no anchors snapshot"),
            "{:?}",
            warmed.failed
        );
        assert!(print_warmed(&warmed).is_err());

        // 2. 401 Unauthorized -> non-absent registry error, fails non-zero.
        let server = stub_registry(
            "401 Unauthorized",
            r#"{"errors":[{"code":"UNAUTHORIZED","message":"authentication required"}]}"#,
        );
        let outside = OutsideSource {
            origin: Some(
                format!("oci://{}/cardano/preview/anchors", server.addr)
                    .parse()
                    .unwrap(),
            ),
            insecure: true,
            ..OutsideSource::default()
        };
        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &outside,
        )
        .await
        .unwrap();
        drop(server);
        assert!(warmed.no_repository.is_none(), "{warmed:?}");
        assert_eq!(warmed.failed.len(), 1, "{:?}", warmed.failed);
        assert!(
            warmed.failed[0]
                .1
                .contains("pulling latest anchors snapshot"),
            "{:?}",
            warmed.failed
        );
        assert!(print_warmed(&warmed).is_err());
    }

    #[tokio::test]
    async fn warm_oci_worker_reads_two_shards_fetches_each_layer_once_and_second_run_opens_no_source(
    ) {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();

        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let shard_a = 0x10u8;
        let shard_b = 0x20u8;

        let (a1_hash, a1_body) = body_in_shard(shard_a, |n| {
            format!(r#"{{"name":"A1 {n}","ticker":"A1"}}"#).into_bytes()
        });
        let (a2_hash, a2_body) = body_in_shard(shard_a, |n| {
            format!(r#"{{"name":"A2 {n}","ticker":"A2"}}"#).into_bytes()
        });
        assert_ne!(a1_hash, a2_hash);
        let (b1_hash, b1_body) = body_in_shard(shard_b, |n| {
            format!(r#"{{"name":"B1 {n}","ticker":"B1"}}"#).into_bytes()
        });
        let (b2_hash, b2_body) = body_in_shard(shard_b, |n| {
            format!(r#"{{"name":"B2 {n}","ticker":"B2"}}"#).into_bytes()
        });
        assert_ne!(b1_hash, b2_hash);

        seed_pool(&domain, 0x01, a1_hash, "https://a1.invalid");
        seed_pool(&domain, 0x02, a2_hash, "https://a2.invalid");
        seed_pool(&domain, 0x03, b1_hash, "https://b1.invalid");
        seed_pool(&domain, 0x04, b2_hash, "https://b2.invalid");

        let mut expected = Expected::default();
        expected.pools.extend([a1_hash, a2_hash, b1_hash, b2_hash]);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, a1_hash, a1_body.clone());
        bodies.insert(Kind::Pool, a2_hash, a2_body.clone());
        bodies.insert(Kind::Pool, b1_hash, b1_body.clone());
        bodies.insert(Kind::Pool, b2_hash, b2_body.clone());

        let repo_dir = dir.path().join("anchors");
        let repo = SnapshotDir::create(&repo_dir).unwrap();
        let sealed = seal(&repo, PREVIEW_MAGIC, 1, None, &expected, &bodies).unwrap();
        let config_digest = sealed.digest.to_string();

        let server = layout_stub_registry(&repo_dir, BlobFault::None);
        let outside = OutsideSource {
            origin: Some(
                format!("oci://{}/cardano/preview/anchors", server.addr)
                    .parse()
                    .unwrap(),
            ),
            insecure: true,
            ..OutsideSource::default()
        };

        let pace = Pace {
            parallel: 1,
            ..Pace::default()
        };
        let warmed = warm_paced_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &outside,
            pace,
        )
        .await
        .unwrap();
        assert_eq!(
            (warmed.keys, warmed.kept, warmed.current),
            (4, 4, 0),
            "{warmed:?}"
        );
        assert!(warmed.failed.is_empty(), "{:?}", warmed.failed);
        print_warmed(&warmed).unwrap();

        let gets = server.blob_gets();
        let layer_gets: Vec<(&String, &usize)> = gets
            .iter()
            .filter(|(digest, _)| *digest != &config_digest)
            .collect();
        assert_eq!(
            layer_gets.len(),
            2,
            "expected 2 distinct shard blobs: {gets:?}"
        );
        for (digest, count) in layer_gets {
            assert_eq!(
                *count, 1,
                "shard blob {digest} fetched more than once in one run: {gets:?}"
            );
        }

        let disk = domain.cache().disk();
        for (hash, body) in [
            (a1_hash, a1_body),
            (a2_hash, a2_body),
            (b1_hash, b1_body),
            (b2_hash, b2_body),
        ] {
            let stored = disk.get(POOL_OFFCHAIN.name, &hash).unwrap().unwrap();
            assert_eq!(stored.value.as_ref(), body.as_slice());
        }

        // Second run against the live registry must open zero connections.
        let conns_before = server.connections();
        let opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut second_outside = outside.clone();
        second_outside.test_opts.opened = Some(opened.clone());
        let again = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &second_outside,
        )
        .await
        .unwrap();
        assert_eq!(
            (again.keys, again.kept, again.current),
            (4, 0, 4),
            "{again:?}"
        );
        assert!(again.failed.is_empty(), "{:?}", again.failed);
        assert_eq!(
            server.connections(),
            conns_before,
            "second run opened a network connection"
        );
        assert!(!opened.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn warm_oci_short_circuits_on_transport_failure_but_keeps_content_refusals_per_layer() {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();

        let dir = tempfile::tempdir().unwrap();
        let shard_a = 0x10u8;
        let shard_b = 0x20u8;

        let (a_hash, a_body) = body_in_shard(shard_a, |n| {
            format!(r#"{{"name":"A {n}","ticker":"A"}}"#).into_bytes()
        });
        let (b_hash, b_body) = body_in_shard(shard_b, |n| {
            format!(r#"{{"name":"B {n}","ticker":"B"}}"#).into_bytes()
        });

        let mut expected = Expected::default();
        expected.pools.extend([a_hash, b_hash]);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, a_hash, a_body);
        bodies.insert(Kind::Pool, b_hash, b_body);

        let repo_dir = dir.path().join("anchors");
        let repo = SnapshotDir::create(&repo_dir).unwrap();
        let sealed = seal(&repo, PREVIEW_MAGIC, 1, None, &expected, &bodies).unwrap();
        let config_digest = sealed.digest.to_string();

        // 1. 503 on every layer blob: after the first shard exhausts retries (2
        //    attempts), the second shard fails immediately with 0 blob GETs.
        let domain = preview_domain(&dir.path().join("cache-503"), false);
        let namespaces = register(&domain).unwrap();
        seed_pool(&domain, 0x01, a_hash, "https://a.invalid");
        seed_pool(&domain, 0x02, b_hash, "https://b.invalid");

        let server = layout_stub_registry(
            &repo_dir,
            BlobFault::FailLayerBlobs503 {
                config_digest: config_digest.clone(),
            },
        );
        let mut outside = OutsideSource {
            origin: Some(
                format!("oci://{}/cardano/preview/anchors", server.addr)
                    .parse()
                    .unwrap(),
            ),
            insecure: true,
            ..OutsideSource::default()
        };
        outside.test_opts.fast_read_retries = true;

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &outside,
        )
        .await
        .unwrap();
        let gets = server.blob_gets();
        drop(server);

        assert_eq!(
            (warmed.keys, warmed.kept, warmed.failed.len()),
            (2, 0, 2),
            "{warmed:?}"
        );
        assert!(print_warmed(&warmed).is_err());
        let layer_get_total: usize = gets
            .iter()
            .filter(|(d, _)| *d != &config_digest)
            .map(|(_, c)| *c)
            .sum();
        assert_eq!(
            layer_get_total, 2,
            "second shard should short-circuit without retrying: {gets:?}"
        );

        // 2. Content refusal (digest mismatch on shard_a's blob) stays per-layer so
        //    shard_b still succeeds and is stored.
        let snap = repo.pull_latest(&AnchorsProfile).unwrap();
        let blob_index = snap.blob_index().unwrap();
        let shard_a_desc = sealed
            .inscription
            .tip
            .iter()
            .find(|d| d.scope.get("shard").and_then(|v| v.as_u64()) == Some(u64::from(shard_a)))
            .unwrap();
        let shard_a_blob = blob_index
            .blob_for(&shard_a_desc.diff_id)
            .unwrap()
            .to_string();

        let domain2 = preview_domain(&dir.path().join("cache-corrupt"), false);
        let namespaces2 = register(&domain2).unwrap();
        seed_pool(&domain2, 0x01, a_hash, "https://a.invalid");
        seed_pool(&domain2, 0x02, b_hash, "https://b.invalid");

        let server2 = layout_stub_registry(
            &repo_dir,
            BlobFault::CorruptBlob {
                target_digest: shard_a_blob,
            },
        );
        let mut outside2 = OutsideSource {
            origin: Some(
                format!("oci://{}/cardano/preview/anchors", server2.addr)
                    .parse()
                    .unwrap(),
            ),
            insecure: true,
            ..OutsideSource::default()
        };
        outside2.test_opts.fast_read_retries = true;

        let warmed2 = warm_from(
            &domain2,
            &namespaces2,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &outside2,
        )
        .await
        .unwrap();
        drop(server2);

        assert_eq!(
            (warmed2.keys, warmed2.kept, warmed2.failed.len()),
            (2, 1, 1),
            "{warmed2:?}"
        );
        assert!(print_warmed(&warmed2).is_err());
        let disk2 = domain2.cache().disk();
        assert!(disk2.get(POOL_OFFCHAIN.name, &b_hash).unwrap().is_some());
        assert!(disk2.get(POOL_OFFCHAIN.name, &a_hash).unwrap().is_none());
    }

    #[tokio::test]
    async fn warm_refuses_swapped_shorter_layer_via_finish() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let shard = 0x30u8;
        let (h1, b1) = body_in_shard(shard, |n| {
            format!(r#"{{"name":"First {n}","ticker":"F1"}}"#).into_bytes()
        });
        let (h2, b2) = body_in_shard(shard, |n| {
            format!(r#"{{"name":"Second {n}","ticker":"F2"}}"#).into_bytes()
        });
        assert_ne!(h1, h2);

        seed_pool(&domain, 0x01, h1, "https://first.invalid");
        seed_pool(&domain, 0x02, h2, "https://second.invalid");

        let mut expected = Expected::default();
        expected.pools.extend([h1, h2]);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, h1, b1.clone());
        bodies.insert(Kind::Pool, h2, b2);

        let repo_dir = dir.path().join("anchors");
        let repo = SnapshotDir::create(&repo_dir).unwrap();
        let sealed = seal(&repo, PREVIEW_MAGIC, 1, None, &expected, &bodies).unwrap();
        let snap = repo.pull_latest(&AnchorsProfile).unwrap();
        let blob_index = snap.blob_index().unwrap();
        let orig_blob = blob_index
            .blob_for(&sealed.inscription.tip[0].diff_id)
            .unwrap()
            .to_string();
        let orig_hex = orig_blob.strip_prefix("sha256:").unwrap();

        // Build a completely valid 1-record layer for the same shard and swap
        // its compressed blob in under the 2-record layer's blob path.
        let mut short_expected = Expected::default();
        short_expected.pools.insert(h1);
        let mut short_bodies = Bodies::default();
        short_bodies.insert(Kind::Pool, h1, b1);

        let short_dir = dir.path().join("short");
        let short_repo = SnapshotDir::create(&short_dir).unwrap();
        let short_sealed = seal(
            &short_repo,
            PREVIEW_MAGIC,
            1,
            None,
            &short_expected,
            &short_bodies,
        )
        .unwrap();
        let short_snap = short_repo.pull_latest(&AnchorsProfile).unwrap();
        let short_blob = short_snap
            .blob_index()
            .unwrap()
            .blob_for(&short_sealed.inscription.tip[0].diff_id)
            .unwrap()
            .to_string();
        let short_hex = short_blob.strip_prefix("sha256:").unwrap();

        std::fs::copy(
            short_dir.join("blobs/sha256").join(short_hex),
            repo_dir.join("blobs/sha256").join(orig_hex),
        )
        .unwrap();

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&repo_dir),
        )
        .await
        .unwrap();

        assert_eq!(
            (warmed.keys, warmed.kept, warmed.failed.len()),
            (2, 0, 2),
            "{warmed:?}"
        );
        assert!(print_warmed(&warmed).is_err());
        let disk = domain.cache().disk();
        assert!(disk.get(POOL_OFFCHAIN.name, &h1).unwrap().is_none());
        assert!(disk.get(POOL_OFFCHAIN.name, &h2).unwrap().is_none());
    }

    #[tokio::test]
    async fn warm_fails_on_missing_or_damaged_source_directory() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let body = br#"{"name":"Pool","ticker":"PL"}"#.to_vec();
        let hash = body_hash(&body);
        seed_pool(&domain, 0x01, hash, "https://pool.invalid");

        // 1. Missing directory.
        let missing = dir.path().join("does-not-exist");
        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&missing),
        )
        .await
        .unwrap();
        assert!(warmed.no_repository.is_none(), "{warmed:?}");
        assert_eq!(warmed.failed.len(), 1, "{:?}", warmed.failed);
        assert!(print_warmed(&warmed).is_err());

        // 2. Damaged manifest (`index.json`).
        let mut expected = Expected::default();
        expected.pools.insert(hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash, body);

        let damaged_manifest = dir.path().join("damaged-manifest");
        seal_repo(&damaged_manifest, PREVIEW_MAGIC, &expected, &bodies);
        std::fs::write(damaged_manifest.join("index.json"), b"{not json").unwrap();

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&damaged_manifest),
        )
        .await
        .unwrap();
        assert!(warmed.no_repository.is_none(), "{warmed:?}");
        assert_eq!(warmed.failed.len(), 1, "{:?}", warmed.failed);
        assert!(print_warmed(&warmed).is_err());

        // 3. Damaged inscription blob.
        let damaged_inscription = dir.path().join("damaged-inscription");
        let repo = SnapshotDir::create(&damaged_inscription).unwrap();
        let sealed = seal(&repo, PREVIEW_MAGIC, 1, None, &expected, &bodies).unwrap();
        let insc_digest = sealed.digest.to_string();
        let insc_hex = insc_digest.strip_prefix("sha256:").unwrap();
        std::fs::write(
            damaged_inscription.join("blobs/sha256").join(insc_hex),
            b"{corrupt inscription",
        )
        .unwrap();

        let warmed = warm_from(
            &domain,
            &namespaces,
            POOL_OFFCHAIN.name,
            &Source::Scan,
            &OutsideSource::dir(&damaged_inscription),
        )
        .await
        .unwrap();
        assert!(warmed.no_repository.is_none(), "{warmed:?}");
        assert_eq!(warmed.failed.len(), 1, "{:?}", warmed.failed);
        assert!(print_warmed(&warmed).is_err());
    }

    #[tokio::test]
    async fn warm_keeps_drep_and_proposal_bodies_over_pool_limit() {
        let dir = tempfile::tempdir().unwrap();
        let domain = preview_domain(&dir.path().join("cache"), false);
        let namespaces = register(&domain).unwrap();

        let pad = "x".repeat(700);
        let drep_body =
            format!(r#"{{"@context":{{}},"body":{{"givenName":"Large DRep","bio":"{pad}"}}}}"#)
                .into_bytes();
        let prop_body = format!(
            r#"{{"@context":{{}},"body":{{"title":"Large Proposal","abstract":"{pad}","motivation":"m","rationale":"r"}}}}"#
        )
        .into_bytes();
        assert!(drep_body.len() > 512);
        assert!(prop_body.len() > 512);

        let drep_hash = body_hash(&drep_body);
        let prop_hash = body_hash(&prop_body);

        seed_drep(&domain, 0x22, drep_hash, "https://drep-large.invalid");
        seed_proposal(&domain, 0x33, prop_hash, "https://prop-large.invalid");

        let mut expected = Expected::default();
        expected.dreps.insert(drep_hash);
        expected.proposals.insert(prop_hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Drep, drep_hash, drep_body.clone());
        bodies.insert(Kind::Proposal, prop_hash, prop_body.clone());

        let repo_dir = dir.path().join("anchors");
        seal_repo(&repo_dir, PREVIEW_MAGIC, &expected, &bodies);
        let outside = OutsideSource::dir(&repo_dir);

        for (ns, hash, body) in [
            (DREP_OFFCHAIN.name, drep_hash, drep_body),
            (PROPOSAL_OFFCHAIN.name, prop_hash, prop_body),
        ] {
            let warmed = warm_from(&domain, &namespaces, ns, &Source::Scan, &outside)
                .await
                .unwrap();
            assert_eq!(
                (warmed.keys, warmed.kept, warmed.over_limit),
                (1, 1, 0),
                "{ns}: {warmed:?}"
            );
            assert!(warmed.failed.is_empty(), "{ns}: {:?}", warmed.failed);
            let stored = domain.cache().disk().get(ns, &hash).unwrap().unwrap();
            assert_eq!(stored.value.as_ref(), body.as_slice());
        }
    }
}
