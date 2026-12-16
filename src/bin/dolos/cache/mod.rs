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
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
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
    config::{RootConfig, StorageConfig},
    CacheDiskTier, CacheError, CacheStore as _, Domain, TieredCache,
};
use dolos_redb3::cache::RedbCacheTier;
use futures_util::{stream, StreamExt as _};
use miette::{bail, miette, Context as _, IntoDiagnostic as _};
use pallas::crypto::hash::Hasher;
use serde::Serialize;

use crate::output::{FormatArgs, Unhealthy};

mod uses;

pub use uses::{Assets, CacheUse, Totals, Watermark};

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
#[command(group(ArgGroup::new("source").required(true).args(["keys", "previous", "scan"])))]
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

            let warmed = warm(&domain, &namespaces, &x.namespace, &source).await?;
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
fn open_offline(config: &RootConfig) -> miette::Result<dolos::adapters::DomainAdapter> {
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
    fn use_of(&self, name: &str) -> miette::Result<Arc<dyn CacheUse<D>>> {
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

    if register_totals_cache(domain).into_diagnostic()? {
        let totals = Totals::new(domain).map_err(report)?;
        namespaces.uses.push(Arc::new(totals));
    } else {
        namespaces.off.push(Off {
            name: TOTALS.name,
            why: "rolling history prunes the archive",
        });
    }

    if register_assets_cache(domain).into_diagnostic()? {
        let assets = Assets::new(domain).map_err(report)?;
        namespaces.uses.push(Arc::new(assets));
    } else {
        namespaces.off.push(Off {
            name: ASSETS.name,
            why: "rolling history prunes the archive",
        });
    }

    if !register_pool_caches(domain).into_diagnostic()? {
        for ns in [POOL_REGISTRATIONS, POOL_BLOCKS] {
            namespaces.off.push(Off {
                name: ns.name,
                why: "rolling history prunes the archive",
            });
        }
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
    pub failed: Vec<(String, String)>,
    pub took: Duration,
}

enum Warm {
    Current,
    Built(Cost),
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
    warm_paced(domain, namespaces, namespace, source, Pace::default()).await
}

/// [`warm`] at `pace`.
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
    let cache_use = namespaces.use_of(namespace)?;
    let name = cache_use.namespace();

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
    let disk = domain.cache().disk();

    let mut warmed = Warmed {
        namespace: name,
        watermark,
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
            Err(error) => warmed.failed.push((hex::encode(key), error.to_string())),
        }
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

    let cost = Arc::new(AtomicU64::new(0));

    let fill = {
        let (domain, owned, cost) = (domain.clone(), key.to_vec(), cost.clone());

        move || {
            let entry = cache_use.build(&domain, &owned, watermark)?;
            cost.store(entry.cost, Ordering::Relaxed);
            Ok::<_, FillError>(entry)
        }
    };

    cache.get_or_fill(name, key, fill).await?;

    Ok(Warm::Built(cost.load(Ordering::Relaxed)))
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
    for (key, error) in &warmed.failed {
        eprintln!("{}: key {key} failed: {error}", warmed.namespace);
    }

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

            let reason = match cache_use.watermark(&entry.value) {
                None => Some("the stored entry names no watermark".to_string()),
                Some(watermark) => match cache_use.build(domain, &key, watermark) {
                    Err(error) => Some(format!("rebuilding failed: {error}")),
                    Ok(rebuilt) => {
                        let (stored, rebuilt) = (
                            digest(cache_use.compared(&entry.value)),
                            digest(cache_use.compared(&rebuilt.value)),
                        );

                        (stored != rebuilt).then(|| {
                            format!("stored digest {stored}, rebuilt {rebuilt} at watermark {watermark}")
                        })
                    }
                },
            };

            if let Some(reason) = reason {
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

fn digest(value: &[u8]) -> String {
    Hasher::<256>::hash(value).to_string()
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
        let entry = CacheUse::<ToyDomain>::build(&totals, domain, &key, watermark).unwrap();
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
        ) -> Result<CacheEntry, FillError> {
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
    async fn warm_and_verify_on_a_pruned_node_say_none_can() {
        let dir = tempfile::tempdir().unwrap();
        let domain = pruned(dir.path());
        let namespaces = register(&domain).unwrap();

        let error = warm(&domain, &namespaces, "nowhere", &Source::Scan)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("none can here"), "{error}");
        assert!(error.to_string().contains("totals is off"), "{error}");

        let error = verify(&domain, &namespaces, Some("nowhere"), 1).unwrap_err();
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
}
