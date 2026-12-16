use axum::body::Bytes;
use blockfrost_openapi::models::{DrepsInnerMetadata, DrepsInnerMetadataError};
use dolos_core::{cache::Cost, CacheEntry, CacheError, CacheNamespace, CacheStore};
use futures::{stream, FutureExt as _, StreamExt as _};
use pallas::{
    crypto::hash::Hasher,
    ledger::primitives::{conway::Anchor, PoolMetadata},
};
use serde::{Deserialize, Serialize};
use std::{
    future::Future,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::mapping::{
    anchor_fetch_budget, anchor_metadata_from_body, anchor_offchain_body,
    offchain_hash_mismatch_error, offchain_size_error, pool_fetch_error, pool_offchain_body,
    pool_size_error, PoolOffchainMetadata, MAX_ANCHOR_METADATA_BYTES, MAX_POOL_METADATA_BYTES,
};

// The fetch itself, with its public-address gate, redirect limit, `ipfs://`
// gateways and size cap, is the one `/governance/dreps/{drep_id}/metadata`
// runs (`anchor_offchain_body`). This module only keeps what it returns, since
// a list page asks for up to a hundred anchors at a time.
// Pool metadata is fetched by `pool_offchain_body`.

/// How many anchor fetches for list pages the whole process runs at a time,
/// in each of the DRep and proposal namespaces. A page answers by its deadline
/// and leaves the fetches it started running, so without this bound pages
/// served back to back could stack outbound connections well past what any
/// one page opens. Single-anchor requests ([`OnOverload::Inline`]) have as
/// many again of their own, so they never queue behind a page's fetches.
/// Cache hits never wait on either.
pub const MAX_CONCURRENT_FETCHES: usize = 16;

/// How many anchor fetches the whole process keeps under way, those waiting
/// to run included, in each of the DRep and proposal namespaces. A fetch
/// outlives the page that started it, so without this bound pages served back
/// to back, each missing on other anchors, would pile up detached fetches
/// faster than [`MAX_CONCURRENT_FETCHES`] drains them. A miss past it starts
/// no detached fetch, and its caller decides what it gets instead
/// ([`OnOverload`]); a miss on an anchor already under way still joins that
/// fetch.
pub const MAX_PENDING_LOADS: usize = 4 * MAX_CONCURRENT_FETCHES;

/// The concurrent fill limit of the pool bodies namespace. A pool body is at
/// most 512 bytes, so 64 fetches at once cost little memory.
pub const MAX_CONCURRENT_POOL_FETCHES: usize = 64;

/// The pending fill limit of the pool bodies namespace, twice the concurrent
/// one. A single-pool request is never refused by it, and never queues behind
/// list fetches ([`OnOverload::Inline`]).
pub const MAX_PENDING_POOL_LOADS: usize = 2 * MAX_CONCURRENT_POOL_FETCHES;

/// A failed fetch is answered from the cache for this long, so a dead host
/// costs one timeout per window instead of one per page render. Past it, list
/// rows and `/pools/{pool_id}/metadata` still answer the failure while a fetch
/// on its own task replaces it; other reads fetch again and wait.
const FAILURE_TTL: Duration = Duration::from_secs(10 * 60);

/// How long a single-pool request waits on a running fetch of its body before
/// it fetches its own url: twice the fetch's own timeout, so only a fetch
/// that overran it is given up on.
const POOL_REQUEST_DEADLINE: Duration = Duration::from_secs(10);

/// What a single-anchor request allows a running fetch of its body beyond the
/// fetch's own timeouts, for keeping its result, before it fetches its own url.
const ANCHOR_JOIN_MARGIN: Duration = Duration::from_secs(5);

/// How long a single-anchor request waits on a running fetch of its body.
fn anchor_request_deadline(url: &str, ipfs_gateways: &[String]) -> Duration {
    anchor_fetch_budget(url, ipfs_gateways) + ANCHOR_JOIN_MARGIN
}

/// Verified DRep bodies, keyed by the content hash of their anchor. The hash
/// pins the content, so a body is immutable input and is kept in both tiers;
/// every read checks it against the hash again.
pub const DREP_OFFCHAIN: CacheNamespace = CacheNamespace::immutable("drep-offchain", 1)
    .with_fill_limits(MAX_CONCURRENT_FETCHES, MAX_PENDING_LOADS)
    .formerly("offchain");

/// Failed DRep fetches, keyed by the content hash and url of their anchor. A
/// record carries the time of its failure, and after [`FAILURE_TTL`] a fetch
/// replaces it; it is kept in both tiers, so a full memory tier does not
/// make a dead host fetched again on every request.
pub const DREP_OFFCHAIN_FAILURES: CacheNamespace =
    CacheNamespace::immutable("drep-offchain-failures", 2).formerly("offchain-failures");

/// Verified proposal bodies, kept and checked as [`DREP_OFFCHAIN`] keeps DRep
/// bodies.
pub const PROPOSAL_OFFCHAIN: CacheNamespace = CacheNamespace::immutable("proposal-offchain", 1)
    .with_fill_limits(MAX_CONCURRENT_FETCHES, MAX_PENDING_LOADS);

/// Failed proposal fetches, keyed by content hash and url, kept as
/// [`DREP_OFFCHAIN_FAILURES`] keeps DRep failures.
pub const PROPOSAL_OFFCHAIN_FAILURES: CacheNamespace =
    CacheNamespace::immutable("proposal-offchain-failures", 2);

/// Verified pool bodies, keyed by advertised content hash, kept and checked as
/// [`DREP_OFFCHAIN`] keeps and checks DRep bodies.
pub const POOL_OFFCHAIN: CacheNamespace = CacheNamespace::immutable("pool-offchain", 1)
    .with_fill_limits(MAX_CONCURRENT_POOL_FETCHES, MAX_PENDING_POOL_LOADS);

/// Failed pool fetches, keyed by content hash and url, kept as
/// [`DREP_OFFCHAIN_FAILURES`] keeps DRep failures.
pub const POOL_OFFCHAIN_FAILURES: CacheNamespace =
    CacheNamespace::immutable("pool-offchain-failures", 2);

/// Admission cost of a verified off-chain metadata body, whether fetched or
/// loaded from the anchors archive.
///
/// Eviction orders entries by cost per byte. The minimum positive cost (1)
/// keeps a metadata body of any accepted size above cost-0 entries (such as
/// fetch failures) on both tiers while leaving it well below memory-only
/// `token-registry` answers (`1_000 / B`) and keeping its per-byte rank as low
/// as a positive `Cost` allows.
pub const OFFCHAIN_BODY_COST: Cost = 1;

/// Which on-chain metadata kind an off-chain body belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AnchorKind {
    Pool,
    DRep,
    Proposal,
}

impl AnchorKind {
    /// Largest off-chain body this kind accepts, in bytes.
    pub const fn max_bytes(self) -> usize {
        match self {
            Self::Pool => MAX_POOL_METADATA_BYTES,
            Self::DRep | Self::Proposal => MAX_ANCHOR_METADATA_BYTES,
        }
    }
}

/// Why an off-chain metadata body failed [`check_body`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyRejected {
    OverLimit {
        size: usize,
        limit: usize,
    },
    BadHash {
        expected: [u8; 32],
        actual: [u8; 32],
    },
}

impl std::fmt::Display for BodyRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OverLimit { size, limit } => {
                write!(f, "off-chain body is {size} bytes, exceeding limit {limit}")
            }
            Self::BadHash { expected, actual } => write!(
                f,
                "off-chain body hash mismatch: expected {}, got {}",
                hex::encode(expected),
                hex::encode(actual),
            ),
        }
    }
}

impl std::error::Error for BodyRejected {}

/// Checks that `body` fits `kind`'s size limit and hashes (blake2b-256) to
/// `hash`. The size limit runs first so an over-limit body is refused before
/// hashing it.
pub fn check_body(kind: AnchorKind, hash: [u8; 32], body: &[u8]) -> Result<(), BodyRejected> {
    let limit = kind.max_bytes();
    if body.len() > limit {
        return Err(BodyRejected::OverLimit {
            size: body.len(),
            limit,
        });
    }

    let actual = *Hasher::<256>::hash(body);
    if actual != hash {
        return Err(BodyRejected::BadHash {
            expected: hash,
            actual,
        });
    }

    Ok(())
}

/// Runs [`check_body`] for a fetched body whose expected hash arrived as a
/// byte slice, mapping rejections to Blockfrost's metadata error shapes.
pub(crate) fn check_fetched_body(
    kind: AnchorKind,
    url: &str,
    expected_hash: &[u8],
    body: &[u8],
) -> Result<(), DrepsInnerMetadataError> {
    let size_error = || match kind {
        AnchorKind::Pool => pool_size_error(url),
        AnchorKind::DRep | AnchorKind::Proposal => offchain_size_error(url),
    };

    let Ok(expected) = <[u8; 32]>::try_from(expected_hash) else {
        if body.len() > kind.max_bytes() {
            return Err(size_error());
        }
        let actual = Hasher::<256>::hash(body);
        return Err(offchain_hash_mismatch_error(
            url,
            expected_hash,
            actual.as_ref(),
        ));
    };

    check_body(kind, expected, body).map_err(|rejected| match rejected {
        BodyRejected::OverLimit { .. } => size_error(),
        BodyRejected::BadHash { expected, actual } => {
            offchain_hash_mismatch_error(url, &expected, &actual)
        }
    })
}

/// The bodies and failures namespaces of one metadata kind.
#[derive(Clone, Copy)]
struct MetadataCache {
    kind: AnchorKind,
    bodies: &'static str,
    failures: &'static str,
}

const DREP_CACHE: MetadataCache = MetadataCache {
    kind: AnchorKind::DRep,
    bodies: DREP_OFFCHAIN.name,
    failures: DREP_OFFCHAIN_FAILURES.name,
};

const PROPOSAL_CACHE: MetadataCache = MetadataCache {
    kind: AnchorKind::Proposal,
    bodies: PROPOSAL_OFFCHAIN.name,
    failures: PROPOSAL_OFFCHAIN_FAILURES.name,
};

const POOL_CACHE: MetadataCache = MetadataCache {
    kind: AnchorKind::Pool,
    bodies: POOL_OFFCHAIN.name,
    failures: POOL_OFFCHAIN_FAILURES.name,
};

/// The url of a body and the content hash it must match.
#[derive(Clone)]
struct MetadataLocation {
    url: String,
    hash: Vec<u8>,
}

impl MetadataLocation {
    fn holds_hash(&self, body: &[u8]) -> bool {
        Hasher::<256>::hash(body).as_ref() == self.hash
    }

    fn failure_key(&self) -> Vec<u8> {
        [self.hash.as_slice(), self.url.as_bytes()].concat()
    }
}

impl From<&Anchor> for MetadataLocation {
    fn from(anchor: &Anchor) -> Self {
        Self {
            url: anchor.url.clone(),
            hash: anchor.content_hash.to_vec(),
        }
    }
}

impl From<&PoolMetadata> for MetadataLocation {
    fn from(metadata: &PoolMetadata) -> Self {
        Self {
            url: metadata.url.clone(),
            hash: metadata.hash.to_vec(),
        }
    }
}

/// Where earlier versions kept verified bodies, under the storage path.
const LEGACY_DIR: &str = "offchain";

/// Registers the namespaces this module keeps. Without [`DREP_OFFCHAIN`]
/// anchors are fetched on every request, outside the cache and its fill limits;
/// without [`DREP_OFFCHAIN_FAILURES`] a failing anchor is fetched again on
/// every request. The proposal and pool namespaces work the same way.
pub fn register<C: CacheStore>(cache: &C) {
    for namespace in [
        DREP_OFFCHAIN,
        DREP_OFFCHAIN_FAILURES,
        PROPOSAL_OFFCHAIN,
        PROPOSAL_OFFCHAIN_FAILURES,
        POOL_OFFCHAIN,
        POOL_OFFCHAIN_FAILURES,
    ] {
        if let Err(error) = cache.register(namespace.clone()) {
            tracing::warn!(namespace = namespace.name, %error, "cannot register cache namespace");
        }
    }
}

/// Removes the directory earlier versions kept verified bodies in. The cache
/// holds them now, and the directory is disposable.
pub fn remove_legacy_dir(storage_path: &Path) {
    let dir = storage_path.join(LEGACY_DIR);

    if !dir.is_dir() {
        return;
    }

    tracing::info!(path = %dir.display(), "removing off-chain metadata directory, no longer used");

    if let Err(error) = std::fs::remove_dir_all(&dir) {
        tracing::warn!(path = %dir.display(), %error, "cannot remove off-chain metadata directory");
    }
}

/// What a miss gets while its namespace already has [`MAX_PENDING_LOADS`]
/// fetches under way, or [`MAX_PENDING_POOL_LOADS`] for pools, and what it
/// gets when its shared retry also failed at another url.
#[derive(Debug, Clone, Copy)]
pub enum OnOverload {
    /// Its anchor alone, unfetched, the way a list row past its page deadline
    /// goes out: a page shows what it has rather than wait on a backlog.
    Unfetched,
    /// The fetch all the same, never queued behind list fetches: an endpoint
    /// that serves one anchor owes its client the fetch or its error. It joins
    /// a fetch of the same body already under way, moving it ahead of the list
    /// fetches if it still waits, and waits for at most the duration once it
    /// runs. Then it fetches its own url, within that fetch's own timeouts,
    /// and later requests for the body share that fetch.
    Inline(Duration),
}

/// A failed fetch as a failures namespace keeps it: when it failed, in
/// seconds since the Unix epoch, and its error if Blockfrost reports one.
#[derive(Serialize, Deserialize)]
struct FailureRecord {
    failed_at: u64,
    error: Option<DrepsInnerMetadataError>,
}

impl FailureRecord {
    fn new(failed_at: SystemTime, error: Option<DrepsInnerMetadataError>) -> Self {
        let failed_at = failed_at
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());

        Self { failed_at, error }
    }

    /// Whether it is younger than [`FAILURE_TTL`], so no fetch replaces it
    /// yet. One from the future, after a clock change, is not.
    fn fresh(&self, now: SystemTime) -> bool {
        let failed_at = UNIX_EPOCH + Duration::from_secs(self.failed_at);

        now.duration_since(failed_at)
            .is_ok_and(|age| age < FAILURE_TTL)
    }
}

/// A failed fetch, as a cache fill reports it: the url it failed at, and its
/// error if Blockfrost reports one.
#[derive(Debug)]
struct FetchFailed {
    url: String,
    error: Option<DrepsInnerMetadataError>,
}

impl std::fmt::Display for FetchFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.error {
            Some(error) => f.write_str(&error.message),
            None => f.write_str("off-chain metadata fetch failed"),
        }
    }
}

impl std::error::Error for FetchFailed {}

/// What a load found for one location.
enum MetadataBody {
    Verified(Bytes),
    Failed(Option<DrepsInnerMetadataError>),
    Unfetched,
}

/// Pool metadata and the error of its last failed fetch.
pub type PoolMetadataLoad = (
    Option<PoolOffchainMetadata>,
    Option<DrepsInnerMetadataError>,
);

/// Runs `loads`, at most `concurrency` at a time, and returns, in order, what
/// each one settled to within `deadline`: `None` for a load still running or
/// never started. Every load is dropped at the deadline, so one that should
/// outlive it has to detach its own work, the way the metadata loaders do.
pub(crate) async fn settle_within<F: Future>(
    loads: Vec<F>,
    concurrency: usize,
    deadline: Duration,
) -> Vec<Option<F::Output>> {
    let mut settled: Vec<_> = loads.iter().map(|_| None).collect();

    let mut running = stream::iter(loads.into_iter().enumerate())
        .map(|(index, load)| load.map(move |value| (index, value)))
        .buffer_unordered(concurrency);

    let _ = tokio::time::timeout(deadline, async {
        while let Some((index, value)) = running.next().await {
            settled[index] = Some(value);
        }
    })
    .await;

    settled
}

/// The metadata of `anchor` before any fetch: the anchor fields alone.
pub fn unfetched(anchor: &Anchor) -> DrepsInnerMetadata {
    DrepsInnerMetadata {
        url: anchor.url.clone(),
        hash: hex::encode(anchor.content_hash),
        json_metadata: None,
        bytes: None,
        error: None,
    }
}

fn anchor_metadata(anchor: &Anchor, body: MetadataBody) -> DrepsInnerMetadata {
    let mut out = unfetched(anchor);

    match body {
        MetadataBody::Verified(body) => match anchor_metadata_from_body(&anchor.url, &body) {
            Ok(metadata) => {
                out.json_metadata = Some(metadata.json);
                out.bytes = Some(metadata.bytes);
            }
            // the spec keeps `json_metadata` and `bytes` null on failed
            // validation and reports the failure through `error`
            Err(error) => out.error = Some(Box::new(error)),
        },
        MetadataBody::Failed(error) => out.error = error.map(Box::new),
        MetadataBody::Unfetched => {}
    }

    out
}

/// What the cache answers for one location, and whether it is a failure past
/// [`FAILURE_TTL`] that a fetch should replace.
struct Cached {
    body: MetadataBody,
    expired: bool,
}

/// What the cache holds for `location`: its body, else a fresh failure. A
/// body that no longer matches its hash is removed. With `keep_expired`, a
/// failure past [`FAILURE_TTL`] answers too, flagged expired; without it, it
/// is removed and the read misses. Reads the disk tier.
fn cached_or_expired<C: CacheStore>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    keep_expired: bool,
) -> Option<Cached> {
    let answer = |body, expired| Some(Cached { body, expired });

    if let Some(body) = cache.get(namespaces.bodies, &location.hash) {
        if location.holds_hash(&body) {
            return answer(MetadataBody::Verified(body), false);
        }

        tracing::warn!(url = %location.url, "dropping cached off-chain metadata that fails its hash");

        if let Err(error) = cache.remove(namespaces.bodies, &location.hash) {
            tracing::warn!(%error, "cannot remove cached off-chain metadata");
        }
    }

    let key = location.failure_key();
    let failure = cache.get(namespaces.failures, &key)?;

    match serde_json::from_slice::<FailureRecord>(&failure) {
        Ok(record) if record.fresh(SystemTime::now()) => {
            answer(MetadataBody::Failed(record.error), false)
        }
        Ok(record) if keep_expired => answer(MetadataBody::Failed(record.error), true),
        // an expired record a read no longer answers, or one it cannot parse
        _ => {
            if let Err(error) = cache.remove(namespaces.failures, &key) {
                tracing::warn!(%error, "cannot remove an expired off-chain metadata failure");
            }

            None
        }
    }
}

/// [`cached_or_expired`] from a blocking task.
async fn read_cached<C: CacheStore>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    keep_expired: bool,
) -> Option<Cached> {
    let (cache, location) = (cache.clone(), location.clone());

    tokio::task::spawn_blocking(move || {
        cached_or_expired(&cache, &location, namespaces, keep_expired)
    })
    .await
    .ok()
    .flatten()
}

/// What the cache holds for `location`: its body, else a fresh failure.
async fn cached_body<C: CacheStore>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
) -> Option<MetadataBody> {
    read_cached(cache, location, namespaces, false)
        .await
        .map(|cached| cached.body)
}

/// Starts a fetch of `location`'s body on its own task, after a read answered
/// its expired failure, unless a fill of the body is under way already.
/// Nothing waits for it. It runs within the namespace's fill limits, and the
/// body or a new failure replaces the record. Past the pending fill limit
/// nothing starts, and the next read retries.
fn refresh_expired<C, Fut>(
    cache: &C,
    location: MetadataLocation,
    namespaces: MetadataCache,
    fetch: impl FnOnce() -> Fut,
) where
    C: CacheStore,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let start = || fill_body(cache.clone(), location.clone(), namespaces, fetch());

    match cache.refill_async(namespaces.bodies, &location.hash, start) {
        Ok(()) | Err(CacheError::Overloaded) => {}
        // a bodies namespace that failed to register: the next read misses
        // and fetches uncached, as `settle` does
        Err(CacheError::UnknownNamespace(_)) => {
            let cache = cache.clone();
            tokio::task::spawn_blocking(move || forget_failure(&cache, &location, namespaces));
        }
        Err(error) => {
            tracing::warn!(url = %location.url, %error, "cannot refresh off-chain metadata")
        }
    }
}

/// The metadata of `anchor` if the cache holds it already, for a
/// `/governance/dreps` row. It never waits on the network, so a page answers
/// these rows without spending a fetch slot on them. A failure past
/// [`FAILURE_TTL`] answers too, while a fetch behind the page replaces it.
pub async fn drep_metadata_at_hand<C: CacheStore>(
    cache: &C,
    ipfs_gateways: &[String],
    anchor: &Anchor,
) -> Option<DrepsInnerMetadata> {
    let fetch = |anchor| fetch_anchor_body(anchor, ipfs_gateways.to_vec());

    drep_metadata_at_hand_with(cache, anchor, fetch).await
}

/// [`drep_metadata_at_hand`] over `fetch`, the request for an anchor's body,
/// called only to refresh an expired failure.
pub(crate) async fn drep_metadata_at_hand_with<C, F, Fut>(
    cache: &C,
    anchor: &Anchor,
    fetch: F,
) -> Option<DrepsInnerMetadata>
where
    C: CacheStore,
    F: FnOnce(Anchor) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let location = MetadataLocation::from(anchor);
    let (blocking, rendered) = (cache.clone(), anchor.clone());
    let read = location.clone();

    // a DRep page renders up to 100 bodies, so the render stays off the worker
    let (metadata, expired) = tokio::task::spawn_blocking(move || {
        let cached = cached_or_expired(&blocking, &read, DREP_CACHE, true)?;
        Some((anchor_metadata(&rendered, cached.body), cached.expired))
    })
    .await
    .ok()
    .flatten()?;

    if expired {
        refresh_expired(cache, location, DREP_CACHE, || fetch(anchor.clone()));
    }

    Some(metadata)
}

/// The metadata of `anchor` for `/governance/dreps/{drep_id}/metadata`: from
/// the cache `/governance/dreps` fills, else fetched and kept there. Waits on
/// a running fetch of its body for at most [`anchor_request_deadline`].
pub async fn fetch_drep_metadata<C: CacheStore>(
    cache: &C,
    ipfs_gateways: &[String],
    anchor: &Anchor,
) -> DrepsInnerMetadata {
    let on_overload = OnOverload::Inline(anchor_request_deadline(&anchor.url, ipfs_gateways));

    fetch_anchor_metadata(cache, DREP_CACHE, ipfs_gateways, anchor, on_overload).await
}

/// The metadata of `anchor` for a `/governance/dreps` row that has just missed
/// the cache. A miss at the pending fill limit gets the anchor alone: a page
/// shows what it has rather than wait on a backlog of loads.
pub async fn fetch_listed_drep_metadata<C: CacheStore>(
    cache: &C,
    ipfs_gateways: &[String],
    anchor: &Anchor,
) -> DrepsInnerMetadata {
    let body = load_missed(
        cache,
        &MetadataLocation::from(anchor),
        DREP_CACHE,
        OnOverload::Unfetched,
        || fetch_anchor_body(anchor.clone(), ipfs_gateways.to_vec()),
    )
    .await;

    anchor_metadata(anchor, body)
}

async fn fetch_anchor_body(
    anchor: Anchor,
    ipfs_gateways: Vec<String>,
) -> Result<Vec<u8>, Option<DrepsInnerMetadataError>> {
    anchor_offchain_body(&anchor.url, anchor.content_hash.as_ref(), &ipfs_gateways)
        .await
        .map_err(Some)
}

/// The metadata of a proposal anchor, from the cache, else fetched and kept.
/// Waits on a running fetch of its body for at most
/// [`anchor_request_deadline`], then fetches its own url.
pub async fn fetch_proposal_metadata<C: CacheStore>(
    cache: &C,
    ipfs_gateways: &[String],
    anchor: &Anchor,
) -> DrepsInnerMetadata {
    let on_overload = OnOverload::Inline(anchor_request_deadline(&anchor.url, ipfs_gateways));

    fetch_anchor_metadata(cache, PROPOSAL_CACHE, ipfs_gateways, anchor, on_overload).await
}

async fn fetch_anchor_metadata<C: CacheStore>(
    cache: &C,
    namespaces: MetadataCache,
    ipfs_gateways: &[String],
    anchor: &Anchor,
    on_overload: OnOverload,
) -> DrepsInnerMetadata {
    let fetch = |anchor: Anchor| {
        let gateways = ipfs_gateways.to_vec();

        async move { anchor_offchain_body(&anchor.url, anchor.content_hash.as_ref(), &gateways).await }
    };

    load_anchor_metadata(cache, namespaces, anchor, on_overload, fetch).await
}

/// [`fetch_anchor_metadata`] over `fetch`, the request for an anchor's body.
async fn load_anchor_metadata<C, F, Fut>(
    cache: &C,
    namespaces: MetadataCache,
    anchor: &Anchor,
    on_overload: OnOverload,
    fetch: F,
) -> DrepsInnerMetadata
where
    C: CacheStore,
    F: Fn(Anchor) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, DrepsInnerMetadataError>> + Send + 'static,
{
    let body = load_body(
        cache,
        &MetadataLocation::from(anchor),
        namespaces,
        on_overload,
        || {
            let fetched = fetch(anchor.clone());
            async move { fetched.await.map_err(Some) }
        },
    )
    .await;

    anchor_metadata(anchor, body)
}

fn pool_metadata_of(body: MetadataBody) -> PoolMetadataLoad {
    match body {
        MetadataBody::Verified(body) => (serde_json::from_slice(&body).ok(), None),
        MetadataBody::Failed(error) => (None, error),
        MetadataBody::Unfetched => (None, None),
    }
}

/// The metadata of a pool and its last fetch error, if the cache holds them.
/// It never waits on the network. A failure past [`FAILURE_TTL`] answers too,
/// while a fetch on its own task replaces it.
pub async fn pool_metadata_at_hand<C: CacheStore>(
    cache: &C,
    metadata: &PoolMetadata,
) -> Option<PoolMetadataLoad> {
    pool_metadata_at_hand_with(cache, metadata, fetch_pool_body).await
}

/// [`pool_metadata_at_hand`] over `fetch`, the request for a pool's body,
/// called only to refresh an expired failure.
pub(crate) async fn pool_metadata_at_hand_with<C, F, Fut>(
    cache: &C,
    metadata: &PoolMetadata,
    fetch: F,
) -> Option<PoolMetadataLoad>
where
    C: CacheStore,
    F: FnOnce(PoolMetadata) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let location = MetadataLocation::from(metadata);
    let cached = read_cached(cache, &location, POOL_CACHE, true).await?;

    if cached.expired {
        refresh_expired(cache, location, POOL_CACHE, || fetch(metadata.clone()));
    }

    Some(pool_metadata_of(cached.body))
}

/// The metadata of a pool and its last fetch error, for
/// `/pools/{pool_id}/metadata`: what [`pool_metadata_at_hand`] answers, the
/// last failure included while a fetch replaces it. Only a miss fetches, as
/// [`fetch_pool_metadata`] does.
pub async fn fetch_pool_metadata_or_expired_failure<C: CacheStore>(
    cache: &C,
    metadata: &PoolMetadata,
) -> PoolMetadataLoad {
    load_pool_metadata_or_expired_failure(cache, metadata, fetch_pool_body).await
}

/// [`fetch_pool_metadata_or_expired_failure`] over `fetch`.
pub(crate) async fn load_pool_metadata_or_expired_failure<C, F, Fut>(
    cache: &C,
    metadata: &PoolMetadata,
    fetch: F,
) -> PoolMetadataLoad
where
    C: CacheStore,
    F: Fn(PoolMetadata) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    if let Some(load) = pool_metadata_at_hand_with(cache, metadata, &fetch).await {
        return load;
    }

    let body = load_missed(
        cache,
        &MetadataLocation::from(metadata),
        POOL_CACHE,
        OnOverload::Inline(POOL_REQUEST_DEADLINE),
        || fetch(metadata.clone()),
    )
    .await;

    pool_metadata_of(body)
}

/// The metadata of a pool and its last fetch error, for a single-pool request
/// such as `/txs/{hash}/pool_updates`, where a failure past [`FAILURE_TTL`] is
/// a miss. Waits on a running fetch of its body for at most
/// [`POOL_REQUEST_DEADLINE`], then fetches its own url, within the fetch's own
/// timeout.
pub async fn fetch_pool_metadata<C: CacheStore>(
    cache: &C,
    metadata: &PoolMetadata,
) -> PoolMetadataLoad {
    let on_overload = OnOverload::Inline(POOL_REQUEST_DEADLINE);

    load_pool_metadata(cache, metadata, on_overload, fetch_pool_body).await
}

/// The metadata of a pool and its last fetch error, for a list row that has
/// just missed the cache. A miss at the pending fill limit gets no metadata.
pub async fn fetch_listed_pool_metadata<C: CacheStore>(
    cache: &C,
    metadata: &PoolMetadata,
) -> PoolMetadataLoad {
    let body = load_missed(
        cache,
        &MetadataLocation::from(metadata),
        POOL_CACHE,
        OnOverload::Unfetched,
        || fetch_pool_body(metadata.clone()),
    )
    .await;

    pool_metadata_of(body)
}

async fn fetch_pool_body(
    metadata: PoolMetadata,
) -> Result<Vec<u8>, Option<DrepsInnerMetadataError>> {
    pool_offchain_body(&metadata.url)
        .await
        .map_err(|error| pool_fetch_error(&metadata.url, error))
}

pub(crate) async fn load_pool_metadata<C, F, Fut>(
    cache: &C,
    metadata: &PoolMetadata,
    on_overload: OnOverload,
    fetch: F,
) -> PoolMetadataLoad
where
    C: CacheStore,
    F: Fn(PoolMetadata) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let body = load_body(
        cache,
        &MetadataLocation::from(metadata),
        POOL_CACHE,
        on_overload,
        || fetch(metadata.clone()),
    )
    .await;

    pool_metadata_of(body)
}

/// The body of `location`: cached, joined from a flight, or fetched and kept.
/// At the pending fill limit, or when the shared retry also failed at another
/// url, `on_overload` decides.
async fn load_body<C, F, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    on_overload: OnOverload,
    fetch: F,
) -> MetadataBody
where
    C: CacheStore,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    if let Some(cached) = cached_body(cache, location, namespaces).await {
        return cached;
    }

    load_missed(cache, location, namespaces, on_overload, fetch).await
}

/// [`load_body`] for a caller that has just missed the cache for `location`.
async fn load_missed<C, F, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    on_overload: OnOverload,
    fetch: F,
) -> MetadataBody
where
    C: CacheStore,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    match on_overload {
        OnOverload::Unfetched => load_listed(cache, location, namespaces, fetch).await,
        OnOverload::Inline(deadline) => {
            load_now(cache, location, namespaces, deadline, fetch).await
        }
    }
}

/// [`load_missed`] for a list row: past the pending fill limit, or when its
/// shared retry also failed at another url, it goes out unfetched.
async fn load_listed<C, F, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    fetch: F,
) -> MetadataBody
where
    C: CacheStore,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let Some(filled) = shared_fill(cache, location, namespaces, &fetch).await else {
        return MetadataBody::Unfetched;
    };

    // a joined fill can fail at another url: retry the own url in one shared fill
    let filled = if failed_elsewhere(&filled, location) {
        match shared_fill(cache, location, namespaces, &fetch).await {
            Some(filled) if !failed_elsewhere(&filled, location) => filled,
            _ => return MetadataBody::Unfetched,
        }
    } else {
        filled
    };

    settle(cache, location, namespaces, filled, &fetch).await
}

/// [`load_missed`] for a single-item request. It waits on a fill of its body
/// already under way, at another url maybe, for at most `deadline` once that
/// fill runs, and otherwise fetches its own url ahead of list fills.
async fn load_now<C, F, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    deadline: Duration,
    fetch: F,
) -> MetadataBody
where
    C: CacheStore,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let fill = || {
        let fill = fill_body(cache.clone(), location.clone(), namespaces, fetch());

        cache.get_or_fill_now(namespaces.bodies, &location.hash, fill, deadline)
    };

    // a joined fill can fail at another url: retry the own url in one shared
    // fill, and past a second such failure fetch it alone
    let mut filled = fill().await;

    if failed_elsewhere(&filled, location) {
        filled = fill().await;
    }

    if failed_elsewhere(&filled, location) {
        return uncached(cache, location, namespaces, fetch()).await;
    }

    settle(cache, location, namespaces, filled, &fetch).await
}

/// The body a fill of `location` settled to. A fill that never ran its fetch,
/// on an unregistered namespace or dropped, falls back to an uncached fetch.
async fn settle<C, F, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    filled: Result<Bytes, CacheError>,
    fetch: &F,
) -> MetadataBody
where
    C: CacheStore,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    match filled {
        Ok(body) if location.holds_hash(&body) => MetadataBody::Verified(body),
        // the next read drops it
        Ok(_) => MetadataBody::Unfetched,
        // a namespace that failed to register, which `register` warned of
        Err(CacheError::UnknownNamespace(_)) => {
            uncached(cache, location, namespaces, fetch()).await
        }
        Err(error) => match error.downcast_fill::<FetchFailed>() {
            Some(failed) => MetadataBody::Failed(failed.error.clone()),
            // a fill that panicked or was dropped
            None => {
                tracing::warn!(
                    namespace = namespaces.bodies,
                    %error,
                    "off-chain metadata cache unavailable, fetching uncached"
                );
                uncached(cache, location, namespaces, fetch()).await
            }
        },
    }
}

/// The body of `location`, fetched without a cache fill.
async fn uncached<C, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    fetch: Fut,
) -> MetadataBody
where
    C: CacheStore,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>>,
{
    match fill_body(cache.clone(), location.clone(), namespaces, fetch).await {
        Ok(entry) => MetadataBody::Verified(entry.value),
        Err(failed) => MetadataBody::Failed(failed.error),
    }
}

/// Joins or starts the fill of `location` on its own task. `None` means the
/// pending fill limit refused it.
async fn shared_fill<C, F, Fut>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    fetch: &F,
) -> Option<Result<Bytes, CacheError>>
where
    C: CacheStore,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>> + Send + 'static,
{
    let fill = fill_body(cache.clone(), location.clone(), namespaces, fetch());

    // the fill runs on its own task, so it reaches its end, and fills the
    // cache, whether or not anyone still waits for it
    match cache
        .get_or_fill_async(namespaces.bodies, &location.hash, fill)
        .await
    {
        Err(CacheError::Overloaded) => None,
        filled => Some(filled),
    }
}

/// Whether `filled` failed at another url than `location`'s.
fn failed_elsewhere(filled: &Result<Bytes, CacheError>, location: &MetadataLocation) -> bool {
    filled.as_ref().is_err_and(|error| {
        error
            .downcast_fill::<FetchFailed>()
            .is_some_and(|failed| failed.url != location.url)
    })
}

/// The fill of `location`'s body: what `fetch` returns, once it matches the
/// location's hash. A failure is kept in the failures namespace and nothing in
/// the bodies namespace.
async fn fill_body<C, Fut>(
    cache: C,
    location: MetadataLocation,
    namespaces: MetadataCache,
    fetch: Fut,
) -> Result<CacheEntry, FetchFailed>
where
    C: CacheStore,
    Fut: Future<Output = Result<Vec<u8>, Option<DrepsInnerMetadataError>>>,
{
    let fetched = fetch.await.and_then(|body| {
        check_fetched_body(namespaces.kind, &location.url, &location.hash, &body)
            .map(|()| body)
            .map_err(Some)
    });

    match fetched {
        Ok(body) => {
            // reads answer an expired failure until its record is gone, so a
            // body drops it, whether or not the bodies namespace keeps one
            let forget = move || forget_failure(&cache, &location, namespaces);
            let _ = tokio::task::spawn_blocking(forget).await;

            Ok(CacheEntry::new(body, OFFCHAIN_BODY_COST))
        }
        Err(failure) => {
            keep_failure(&cache, &location, namespaces, &failure).await;
            Err(FetchFailed {
                url: location.url,
                error: failure,
            })
        }
    }
}

/// Keeps `failure` in the failures namespace before the fill answers.
async fn keep_failure<C: CacheStore>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    failure: &Option<DrepsInnerMetadataError>,
) {
    keep_failure_at(cache, location, namespaces, failure, SystemTime::now()).await
}

/// [`keep_failure`] as of `failed_at`.
async fn keep_failure_at<C: CacheStore>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
    failure: &Option<DrepsInnerMetadataError>,
    failed_at: SystemTime,
) {
    let record = FailureRecord::new(failed_at, failure.clone());

    let Ok(value) = serde_json::to_vec(&record) else {
        return;
    };

    // replaced in one write: an expired record a read still answers is
    // overwritten, where a fill would answer it and keep nothing
    let (cache, key) = (cache.clone(), location.failure_key());
    let kept = tokio::task::spawn_blocking(move || {
        cache.replace(namespaces.failures, &key, CacheEntry::new(value, 0))
    })
    .await
    .unwrap_or_else(|error| Err(CacheError::disk(error)));

    match kept {
        // a namespace that failed to register, which `register` warned of
        Ok(()) | Err(CacheError::UnknownNamespace(_)) => {}
        Err(error) => {
            tracing::warn!(url = %location.url, %error, "cannot keep off-chain metadata failure")
        }
    }
}

/// Removes the failure record of `location`. Blocks on the disk tier.
fn forget_failure<C: CacheStore>(
    cache: &C,
    location: &MetadataLocation,
    namespaces: MetadataCache,
) {
    match cache.remove(namespaces.failures, &location.failure_key()) {
        // a namespace that failed to register, which `register` warned of
        Ok(()) | Err(CacheError::UnknownNamespace(_)) => {}
        Err(error) => {
            tracing::warn!(url = %location.url, %error, "cannot remove off-chain metadata failure")
        }
    }
}

/// Keeps `body` in `namespace` as the verified body of `anchor`, as a fetch
/// would.
#[cfg(test)]
pub(crate) async fn cache_verified_body<C: CacheStore>(
    cache: &C,
    namespace: &str,
    anchor: &Anchor,
    body: &[u8],
) {
    let body = body.to_vec();

    cache
        .get_or_fill_async(namespace, anchor.content_hash.as_ref(), async move {
            Ok::<_, std::convert::Infallible>(CacheEntry::new(body, OFFCHAIN_BODY_COST))
        })
        .await
        .unwrap();
}

/// Keeps `error` as the failure of a pool fetch, as a failed fetch would.
#[cfg(test)]
pub(crate) async fn cache_pool_failure<C: CacheStore>(
    cache: &C,
    metadata: &PoolMetadata,
    error: DrepsInnerMetadataError,
) {
    keep_failure(
        cache,
        &MetadataLocation::from(metadata),
        POOL_CACHE,
        &Some(error),
    )
    .await;
}

/// Keeps `error` as the failure of a pool fetch past [`FAILURE_TTL`].
#[cfg(test)]
pub(crate) async fn cache_expired_pool_failure<C: CacheStore>(
    cache: &C,
    metadata: &PoolMetadata,
    error: DrepsInnerMetadataError,
) {
    let failed_at = SystemTime::now() - FAILURE_TTL - Duration::from_secs(1);
    let location = MetadataLocation::from(metadata);

    keep_failure_at(cache, &location, POOL_CACHE, &Some(error), failed_at).await;
}

/// Keeps `error` as the failure of a DRep anchor fetch past [`FAILURE_TTL`].
#[cfg(test)]
pub(crate) async fn cache_expired_drep_failure<C: CacheStore>(
    cache: &C,
    anchor: &Anchor,
    error: DrepsInnerMetadataError,
) {
    let failed_at = SystemTime::now() - FAILURE_TTL - Duration::from_secs(1);
    let location = MetadataLocation::from(anchor);

    keep_failure_at(cache, &location, DREP_CACHE, &Some(error), failed_at).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::POOL_FETCH_TIMEOUT;
    use blockfrost_openapi::models::dreps_inner_metadata_error::Code as MetadataError;
    use dolos_core::{config::CacheConfig, Domain as _, QueryLimiter, TieredCache};
    use dolos_testing::toy_domain::ToyDomain;
    use std::{
        convert::Infallible,
        path::PathBuf,
        sync::{
            atomic::{AtomicU64, AtomicUsize, Ordering},
            Arc,
        },
    };
    use tokio::sync::Semaphore;

    /// A single-item request's choice, with a deadline no test reaches.
    const INLINE: OnOverload = OnOverload::Inline(Duration::from_secs(30));

    fn memory_cache() -> impl CacheStore {
        let cache = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());
        register(&cache);
        cache
    }

    fn temp_root(name: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);

        std::env::temp_dir().join(format!(
            "dolos-offchain-{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn anchor(body: &[u8]) -> Anchor {
        Anchor {
            url: format!("https://example.invalid/{}", hex::encode(&body[..4])),
            content_hash: Hasher::<256>::hash(body),
        }
    }

    fn connection_error(url: &str) -> DrepsInnerMetadataError {
        DrepsInnerMetadataError::new(MetadataError::ConnectionError, url.to_string())
    }

    type Fetch = futures::future::BoxFuture<'static, Result<Vec<u8>, DrepsInnerMetadataError>>;

    /// A fetch that counts the calls that ran and answers `body`.
    fn serving(body: &'static [u8], calls: &Arc<AtomicUsize>) -> impl Fn(Anchor) -> Fetch {
        let calls = calls.clone();

        move |_| {
            let calls = calls.clone();

            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(body.to_vec())
            })
        }
    }

    /// A fetch that answers `body` once the gate gives it a permit, keeping
    /// count of those running and the most that ran at once.
    #[derive(Clone)]
    struct Gated {
        gate: Arc<Semaphore>,
        calls: Arc<AtomicUsize>,
        running: Arc<AtomicUsize>,
        most: Arc<AtomicUsize>,
    }

    impl Default for Gated {
        fn default() -> Self {
            Self {
                gate: Arc::new(Semaphore::new(0)),
                calls: Arc::default(),
                running: Arc::default(),
                most: Arc::default(),
            }
        }
    }

    impl Gated {
        fn fetch(&self, body: Vec<u8>) -> impl Fn(Anchor) -> Fetch {
            let this = self.clone();

            move |_| {
                let (this, body) = (this.clone(), body.clone());

                Box::pin(async move {
                    this.calls.fetch_add(1, Ordering::SeqCst);
                    let now = this.running.fetch_add(1, Ordering::SeqCst) + 1;
                    this.most.fetch_max(now, Ordering::SeqCst);
                    let _ = this.gate.acquire().await;
                    this.running.fetch_sub(1, Ordering::SeqCst);
                    Ok(body)
                })
            }
        }

        async fn wait_for_running(&self, n: usize) {
            while self.running.load(Ordering::SeqCst) < n {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn open(&self) {
            self.gate.add_permits(Semaphore::MAX_PERMITS / 2);
        }
    }

    const POOL_BODY: &[u8] = br#"{"name":"Pool","description":"A pool","ticker":"POOL","homepage":"https://example.com"}"#;

    fn pool_metadata(body: &[u8]) -> PoolMetadata {
        PoolMetadata {
            url: "https://example.invalid/pool.json".to_string(),
            hash: Hasher::<256>::hash(body).to_vec().into(),
        }
    }

    type PoolFetch =
        futures::future::BoxFuture<'static, Result<Vec<u8>, Option<DrepsInnerMetadataError>>>;

    fn serving_pool(
        body: &'static [u8],
        calls: &Arc<AtomicUsize>,
    ) -> impl Fn(PoolMetadata) -> PoolFetch {
        let calls = calls.clone();
        move |_| {
            let calls = calls.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(body.to_vec())
            })
        }
    }

    fn failing_pool(failure: &DrepsInnerMetadataError) -> impl Fn(PoolMetadata) -> PoolFetch {
        let failure = failure.clone();
        move |_| {
            let failure = failure.clone();
            Box::pin(async move { Err(Some(failure)) })
        }
    }

    #[tokio::test]
    async fn pool_metadata_uses_the_hash_when_the_url_body_changes() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let calls = Arc::new(AtomicUsize::new(0));
        let load = |metadata, body| {
            load_pool_metadata(&cache, metadata, INLINE, serving_pool(body, &calls))
        };
        load(&metadata, POOL_BODY).await;

        let changed = br#"{"name":"Other","description":"Changed","ticker":"NEW","homepage":"https://example.com"}"#;
        let (kept, error) = load(&metadata, changed).await;
        assert_eq!(kept.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        cache.wipe(POOL_OFFCHAIN.name).unwrap();
        let (missing, error) = load(&metadata, changed).await;
        assert!(missing.is_none());
        assert_eq!(error.unwrap().code, MetadataError::HashMismatch);
        assert!(cache
            .get(POOL_OFFCHAIN.name, metadata.hash.as_slice())
            .is_none());

        let updated = pool_metadata(changed);
        let (fetched, error) = load(&updated, changed).await;
        assert_eq!(fetched.unwrap().ticker, "NEW");
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_failure_at_one_url_does_not_hold_back_another() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let failure = crate::mapping::pool_connection_error(&metadata.url);
        let failing = failing_pool(&failure);
        load_pool_metadata(&cache, &metadata, INLINE, failing).await;

        let calls = Arc::new(AtomicUsize::new(0));
        let mut moved = metadata.clone();
        moved.url.push_str("?mirror");
        let serve = serving_pool(POOL_BODY, &calls);
        let (fetched, error) = load_pool_metadata(&cache, &moved, INLINE, serve).await;
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_failure_is_kept_before_the_fetch_answers() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let failure = crate::mapping::pool_connection_error(&metadata.url);
        load_pool_metadata(&cache, &metadata, INLINE, failing_pool(&failure)).await;

        let kept = cached_body(&cache, &MetadataLocation::from(&metadata), POOL_CACHE).await;
        assert!(matches!(kept, Some(MetadataBody::Failed(Some(error))) if error == failure));
    }

    #[tokio::test]
    async fn pool_metadata_keeps_silent_failures_and_invalid_json_behavior() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let (missing, error) =
            load_pool_metadata(&cache, &metadata, INLINE, |_| async { Err(None) }).await;
        assert!(missing.is_none());
        assert!(error.is_none());

        let calls = Arc::new(AtomicUsize::new(0));
        let (missing, error) =
            load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls)).await;
        assert!(missing.is_none());
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        for body in [b"not json".as_slice(), b"{}".as_slice()] {
            let (missing, error) = load_pool_metadata(
                &cache,
                &pool_metadata(body),
                INLINE,
                serving_pool(body, &calls),
            )
            .await;
            assert!(missing.is_none());
            assert!(error.is_none());
        }
    }

    #[tokio::test]
    async fn pool_and_drep_metadata_share_neither_entries_nor_failures() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let anchor = Anchor {
            url: metadata.url.clone(),
            content_hash: Hasher::<256>::hash(POOL_BODY),
        };
        cache_verified_body(&cache, DREP_OFFCHAIN.name, &anchor, POOL_BODY).await;

        let failure = crate::mapping::pool_connection_error(&metadata.url);
        let (missing, error) =
            load_pool_metadata(&cache, &metadata, INLINE, failing_pool(&failure)).await;
        assert!(missing.is_none());
        assert_eq!(error, Some(failure));

        let key = MetadataLocation::from(&metadata).failure_key();
        assert!(cache.get(POOL_OFFCHAIN_FAILURES.name, &key).is_some());
        assert!(cache.get(DREP_OFFCHAIN_FAILURES.name, &key).is_none());

        let calls = Arc::new(AtomicUsize::new(0));
        let drep = load_anchor_metadata(
            &cache,
            DREP_CACHE,
            &anchor,
            INLINE,
            serving(POOL_BODY, &calls),
        )
        .await;
        assert!(drep.error.is_none());
        assert!(drep.json_metadata.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn entries_carry_offchain_body_cost() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let fetch = async { Ok(POOL_BODY.to_vec()) };

        let entry = fill_body(cache, MetadataLocation::from(&metadata), POOL_CACHE, fetch)
            .await
            .unwrap();
        assert_eq!(entry.cost, OFFCHAIN_BODY_COST);
    }

    #[tokio::test]
    async fn an_unregistered_namespace_fetches_without_the_cache() {
        let cache = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());
        let metadata = pool_metadata(POOL_BODY);
        let calls = Arc::new(AtomicUsize::new(0));

        for expected in [1, 2] {
            let (fetched, error) =
                load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls))
                    .await;
            assert_eq!(fetched.unwrap().ticker, "POOL");
            assert!(error.is_none());
            assert_eq!(calls.load(Ordering::SeqCst), expected);
        }
    }

    #[tokio::test]
    async fn a_disabled_cache_fetches_on_every_request() {
        let config = CacheConfig {
            enabled: false,
            ..CacheConfig::default()
        };
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register(&cache);
        let metadata = pool_metadata(POOL_BODY);
        let failure = crate::mapping::pool_connection_error(&metadata.url);
        let calls = Arc::new(AtomicUsize::new(0));

        let (_, error) =
            load_pool_metadata(&cache, &metadata, INLINE, failing_pool(&failure)).await;
        assert_eq!(error, Some(failure));

        for expected in [1, 2] {
            let (fetched, _) =
                load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls))
                    .await;
            assert_eq!(fetched.unwrap().ticker, "POOL");
            assert_eq!(calls.load(Ordering::SeqCst), expected);
        }
    }

    #[tokio::test]
    async fn a_pool_fetch_outlives_a_cancelled_request() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let release = Arc::new(tokio::sync::Notify::new());
        let held = {
            let release = release.clone();
            move |_| {
                let release = release.clone();
                Box::pin(async move {
                    release.notified().await;
                    Ok(POOL_BODY.to_vec())
                }) as PoolFetch
            }
        };

        let request = load_pool_metadata(&cache, &metadata, INLINE, held);
        let cancelled = tokio::time::timeout(Duration::from_millis(100), request).await;
        assert!(cancelled.is_err());

        // the fetch outlives the request and keeps its body
        release.notify_one();
        let location = MetadataLocation::from(&metadata);
        tokio::time::timeout(Duration::from_secs(5), async {
            while cached_body(&cache, &location, POOL_CACHE).await.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the detached fetch never kept its body");
    }

    // The test runtime runs one task at a time. `load_body` calls the fetch
    // closure just before it joins the fetch under way, with no await between,
    // so a request that has called its closure has joined.
    #[tokio::test]
    async fn a_shared_failure_at_another_url_retries_the_own_url() {
        let cache = memory_cache();
        let dead = pool_metadata(POOL_BODY);
        let mut moved = dead.clone();
        moved.url = "https://mirror.invalid/pool.json".to_string();
        let failure = crate::mapping::pool_connection_error(&dead.url);
        let (started, ready) = tokio::sync::oneshot::channel::<()>();
        let release = Arc::new(tokio::sync::Notify::new());
        let first = tokio::spawn({
            let (cache, dead, failure, release) = (
                cache.clone(),
                dead.clone(),
                failure.clone(),
                release.clone(),
            );
            let started = std::sync::Mutex::new(Some(started));
            async move {
                load_pool_metadata(&cache, &dead, INLINE, move |_| {
                    let (failure, release) = (failure.clone(), release.clone());
                    let started = started.lock().unwrap().take();
                    async move {
                        if let Some(started) = started {
                            let _ = started.send(());
                        }
                        release.notified().await;
                        Err(Some(failure))
                    }
                })
                .await
            }
        });
        ready.await.unwrap();

        // the closure call marks the join, see the note above this test
        let calls = Arc::new(AtomicUsize::new(0));
        let (joining, joined) = tokio::sync::oneshot::channel::<()>();
        let joining = std::sync::Mutex::new(Some(joining));
        let serve = serving_pool(POOL_BODY, &calls);
        let second = tokio::spawn({
            let (cache, moved) = (cache.clone(), moved.clone());
            async move {
                load_pool_metadata(&cache, &moved, INLINE, move |metadata| {
                    if let Some(joining) = joining.lock().unwrap().take() {
                        let _ = joining.send(());
                    }
                    serve(metadata)
                })
                .await
            }
        });
        joined.await.unwrap();
        release.notify_one();

        let (missing, error) = first.await.unwrap();
        assert!(missing.is_none());
        assert_eq!(error.unwrap(), failure);
        let (fetched, error) = second.await.unwrap();
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    // see the note above `a_shared_failure_at_another_url_retries_the_own_url`.
    // A finished flight wakes its waiters in join order, so the request at
    // the third url starts the shared retry and the list row joins it.
    #[tokio::test]
    async fn a_list_row_whose_shared_retry_fails_elsewhere_goes_out_unfetched() {
        let cache = memory_cache();
        let dead = pool_metadata(POOL_BODY);
        let mut third = dead.clone();
        third.url = "https://third.invalid/pool.json".to_string();
        let mut row = dead.clone();
        row.url = "https://mirror.invalid/pool.json".to_string();

        // `failing(url)` fails at `url` once `release` opens
        let release = Arc::new(Semaphore::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let failing = |url: &str| {
            let (failure, release, calls) = (
                crate::mapping::pool_connection_error(url),
                release.clone(),
                calls.clone(),
            );
            move |_| {
                let (failure, release, calls) = (failure.clone(), release.clone(), calls.clone());
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // each permit releases one fetch
                    release.acquire().await.unwrap().forget();
                    Err(Some(failure))
                }
            }
        };

        let first = tokio::spawn({
            let (cache, dead, fetch) = (cache.clone(), dead.clone(), failing(&dead.url));
            async move { load_pool_metadata(&cache, &dead, INLINE, fetch).await }
        });
        within(async {
            while calls.load(Ordering::SeqCst) < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await;

        // each closure call marks a join: the first of the shared fetch, the
        // second of the shared retry
        let joins = |n: usize, joined: &Arc<AtomicUsize>| {
            let joined = joined.clone();
            within(async move {
                while joined.load(Ordering::SeqCst) < n {
                    tokio::task::yield_now().await;
                }
            })
        };
        let (third_joins, row_joins) =
            (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let retry = tokio::spawn({
            let (cache, third, joined, fetch) = (
                cache.clone(),
                third.clone(),
                third_joins.clone(),
                failing(&third.url),
            );
            async move {
                load_pool_metadata(&cache, &third, INLINE, move |metadata| {
                    joined.fetch_add(1, Ordering::SeqCst);
                    fetch(metadata)
                })
                .await
            }
        });
        joins(1, &third_joins).await;

        let served = Arc::new(AtomicUsize::new(0));
        let listed = tokio::spawn({
            let (cache, row, joined, serve) = (
                cache.clone(),
                row.clone(),
                row_joins.clone(),
                serving_pool(POOL_BODY, &served),
            );
            async move {
                load_pool_metadata(&cache, &row, OnOverload::Unfetched, move |metadata| {
                    joined.fetch_add(1, Ordering::SeqCst);
                    serve(metadata)
                })
                .await
            }
        });
        joins(1, &row_joins).await;

        // the shared fetch fails at the dead url, the retry at the third url
        release.add_permits(1);
        joins(2, &third_joins).await;
        joins(2, &row_joins).await;
        release.add_permits(1);

        let (fetched, error) = within(listed).await.unwrap();
        assert!(fetched.is_none());
        assert!(error.is_none());
        assert_eq!(served.load(Ordering::SeqCst), 0);
        assert!(within(first).await.unwrap().1.is_some());
        assert!(within(retry).await.unwrap().1.is_some());
    }

    /// `wait`'s output, or a test failure after five seconds rather than a
    /// hang.
    async fn within<F: Future>(wait: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("the test waited more than five seconds")
    }

    // see the note above `a_shared_failure_at_another_url_retries_the_own_url`:
    // each closure call marks a join, the first of the shared fetch, the second
    // of the shared retry
    #[tokio::test]
    async fn waiters_at_another_url_share_one_retry_that_outlives_them() {
        let cache = memory_cache();
        let dead = pool_metadata(POOL_BODY);
        let mut moved = dead.clone();
        moved.url = "https://mirror.invalid/pool.json".to_string();
        let failure = crate::mapping::pool_connection_error(&dead.url);
        let (started, ready) = tokio::sync::oneshot::channel::<()>();
        let release = Arc::new(tokio::sync::Notify::new());
        let first = tokio::spawn({
            let (cache, dead, failure, release) = (
                cache.clone(),
                dead.clone(),
                failure.clone(),
                release.clone(),
            );
            let started = std::sync::Mutex::new(Some(started));
            async move {
                load_pool_metadata(&cache, &dead, INLINE, move |_| {
                    let (failure, release) = (failure.clone(), release.clone());
                    let started = started.lock().unwrap().take();
                    async move {
                        if let Some(started) = started {
                            let _ = started.send(());
                        }
                        release.notified().await;
                        Err(Some(failure))
                    }
                })
                .await
            }
        });

        // the fetch at the dead URL holds the flight before any waiter comes
        within(ready).await.unwrap();

        let gated = Gated::default();
        let joined = Arc::new(AtomicUsize::new(0));
        let waiters: Vec<_> = (0..8)
            .map(|_| {
                let (cache, moved, gated, joined) =
                    (cache.clone(), moved.clone(), gated.clone(), joined.clone());
                tokio::spawn(async move {
                    load_pool_metadata(&cache, &moved, INLINE, |_| {
                        joined.fetch_add(1, Ordering::SeqCst);
                        let fetched = gated.fetch(POOL_BODY.to_vec())(anchor(POOL_BODY));
                        async move { fetched.await.map_err(Some) }
                    })
                    .await
                })
            })
            .collect();

        let joins = |n: usize| {
            let joined = joined.clone();
            within(async move {
                while joined.load(Ordering::SeqCst) < n {
                    tokio::task::yield_now().await;
                }
            })
        };
        joins(8).await;
        release.notify_one();
        assert_eq!(within(first).await.unwrap().1, Some(failure));
        joins(16).await;

        // every waiter is cancelled, as a page deadline would
        for waiter in waiters {
            waiter.abort();
            assert!(within(waiter).await.unwrap_err().is_cancelled());
        }
        gated.open();

        let location = MetadataLocation::from(&moved);
        within(async {
            while cached_body(&cache, &location, POOL_CACHE).await.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(gated.calls.load(Ordering::SeqCst), 1);
    }

    /// A page answers by its deadline: a slow load leaves its row unsettled,
    /// and the deadline drops it along with every load not started yet, so a
    /// page leaves nothing of its own running once it has answered.
    #[tokio::test]
    async fn settle_within_answers_by_the_deadline_and_drops_the_rest() {
        let (_release, released) = tokio::sync::oneshot::channel::<()>();
        let (dropped, was_dropped) = tokio::sync::oneshot::channel::<()>();

        let slow = async move {
            // dropped with the load, which closes the channel
            let _dropped = dropped;
            let _ = released.await;
            2
        }
        .boxed();

        let started = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        let queued = {
            let started = started.clone();

            async move {
                started.store(true, std::sync::atomic::Ordering::SeqCst);
                3
            }
            .boxed()
        };

        // one at a time: the slow load holds the only slot past the deadline
        let loads = vec![async { 1 }.boxed(), slow, queued];

        let settled = settle_within(loads, 1, Duration::from_millis(100)).await;

        assert_eq!(settled, vec![Some(1), None, None]);

        // the deadline dropped the slow load rather than leaving it running,
        // and the queued one never started
        assert!(was_dropped.await.is_err());
        assert!(!started.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_body_that_fails_its_hash_is_never_kept() {
        let cache = memory_cache();
        let calls = Arc::new(AtomicUsize::new(0));
        let anchor = anchor(br#"{"body":"expected"}"#);

        let fetch = serving(br#"{"body":"tampered"}"#, &calls);
        let got =
            load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch).await;

        assert_eq!(got.error.unwrap().code, MetadataError::HashMismatch);
        assert!(got.bytes.is_none());
        assert_eq!(
            cache.get(DREP_OFFCHAIN.name, anchor.content_hash.as_ref()),
            None
        );
    }

    #[tokio::test]
    async fn a_corrupted_stored_body_is_dropped_on_read() {
        let cache = memory_cache();
        let anchor = anchor(br#"{"body":"hello"}"#);

        cache_verified_body(&cache, DREP_OFFCHAIN.name, &anchor, b"corrupted").await;
        assert!(cache
            .get(DREP_OFFCHAIN.name, anchor.content_hash.as_ref())
            .is_some());

        assert_eq!(drep_metadata_at_hand(&cache, &[], &anchor).await, None);
        assert_eq!(
            cache.get(DREP_OFFCHAIN.name, anchor.content_hash.as_ref()),
            None
        );

        let calls = Arc::new(AtomicUsize::new(0));
        let fetch = serving(br#"{"body":"hello"}"#, &calls);
        let got =
            load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch).await;

        assert_eq!(
            got.json_metadata,
            Some(serde_json::json!({"body": "hello"}))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    fn persistent_domain(dir: &Path) -> ToyDomain {
        let domain = ToyDomain::new(Some(dolos_testing::fake_genesis_delta(1_000_000)), None)
            .with_persistent_cache(dir)
            .unwrap();

        register(domain.cache());
        domain
    }

    #[tokio::test]
    async fn a_verified_body_survives_a_restart() {
        let dir = temp_root("restart");
        let body: &'static [u8] = br#"{"body":"kept"}"#;
        let anchor = anchor(body);
        let calls = Arc::new(AtomicUsize::new(0));

        let domain = persistent_domain(&dir);
        let fetched = load_anchor_metadata(
            domain.cache(),
            DREP_CACHE,
            &anchor,
            OnOverload::Unfetched,
            serving(body, &calls),
        )
        .await;
        domain.cache().flush().unwrap();
        drop(domain);

        let domain = persistent_domain(&dir);
        let kept = load_anchor_metadata(
            domain.cache(),
            DREP_CACHE,
            &anchor,
            OnOverload::Unfetched,
            serving(body, &calls),
        )
        .await;

        assert_eq!(kept, fetched);
        assert!(kept.error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        drop(domain);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn metadata_namespaces_keep_their_validity_and_limits() {
        use dolos_core::cache::{FillLimits, Validity};

        for failures in [
            DREP_OFFCHAIN_FAILURES,
            PROPOSAL_OFFCHAIN_FAILURES,
            POOL_OFFCHAIN_FAILURES,
        ] {
            assert_eq!(failures.validity, Validity::Immutable, "{}", failures.name);
            assert_eq!(failures.version, 2, "{}", failures.name);
        }

        for (bodies, concurrent, pending) in [
            (DREP_OFFCHAIN, 16, 64),
            (PROPOSAL_OFFCHAIN, 16, 64),
            (POOL_OFFCHAIN, 64, 128),
        ] {
            assert_eq!(bodies.validity, Validity::Immutable, "{}", bodies.name);
            let limits = FillLimits {
                concurrent,
                pending,
            };
            assert_eq!(bodies.fill_limits, Some(limits), "{}", bodies.name);
        }

        assert_eq!(DREP_OFFCHAIN.formerly, Some("offchain"));
        assert_eq!(DREP_OFFCHAIN_FAILURES.formerly, Some("offchain-failures"));
    }

    /// A failure answers until it is [`FAILURE_TTL`] old. Then the anchor is
    /// fetched again, and a new failure takes the old one's place.
    #[tokio::test]
    async fn a_failure_is_served_until_its_ttl_then_refetched() {
        let cache = memory_cache();
        let anchor = anchor(br#"{"body":"later"}"#);
        let location = MetadataLocation::from(&anchor);
        let calls = Arc::new(AtomicUsize::new(0));

        let failing = {
            let calls = calls.clone();

            move |anchor: Anchor| -> Fetch {
                let calls = calls.clone();

                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(connection_error(&anchor.url))
                })
            }
        };

        let expired = SystemTime::now() - FAILURE_TTL - Duration::from_secs(1);
        let old = Some(connection_error("https://old.invalid"));
        keep_failure_at(&cache, &location, DREP_CACHE, &old, expired).await;

        let failed = load_anchor_metadata(&cache, DREP_CACHE, &anchor, INLINE, &failing).await;
        assert_eq!(
            failed.error.as_deref(),
            Some(&connection_error(&anchor.url))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // the failure is kept before the fetch answers
        assert!(drep_metadata_at_hand(&cache, &[], &anchor).await.is_some());

        let served = load_anchor_metadata(&cache, DREP_CACHE, &anchor, INLINE, &failing).await;
        assert_eq!(served, failed);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    type BodyFetch =
        futures::future::BoxFuture<'static, Result<Vec<u8>, Option<DrepsInnerMetadataError>>>;

    /// A fetch of any location that counts its calls and answers `answer`
    /// once `gate` gives it a permit.
    fn held<T>(
        gate: &Arc<Semaphore>,
        calls: &Arc<AtomicUsize>,
        answer: Result<Vec<u8>, Option<DrepsInnerMetadataError>>,
    ) -> impl Fn(T) -> BodyFetch + Clone + Send + Sync + 'static {
        let (gate, calls) = (gate.clone(), calls.clone());

        move |_| {
            let (gate, calls, answer) = (gate.clone(), calls.clone(), answer.clone());

            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let _ = gate.acquire().await;
                answer
            })
        }
    }

    /// A pool whose metadata names it, and the body its url serves.
    fn named_pool(name: &str) -> (PoolMetadata, Vec<u8>) {
        let body =
            format!(r#"{{"name":"{name}","description":"","ticker":"{name}","homepage":""}}"#)
                .into_bytes();
        let metadata = PoolMetadata {
            url: format!("https://example.invalid/{name}.json"),
            hash: Hasher::<256>::hash(&body).to_vec().into(),
        };

        (metadata, body)
    }

    /// A pool load as a client tells it apart: the ticker and the error.
    fn shown(load: PoolMetadataLoad) -> (Option<String>, Option<DrepsInnerMetadataError>) {
        (load.0.map(|metadata| metadata.ticker), load.1)
    }

    fn expired() -> SystemTime {
        SystemTime::now() - FAILURE_TTL - Duration::from_secs(1)
    }

    /// The fresh failure the cache holds for `location`, once a refresh has
    /// kept one, for at most 5 s.
    async fn refreshed_failure<C: CacheStore>(
        cache: &C,
        location: &MetadataLocation,
        namespaces: MetadataCache,
    ) -> Option<DrepsInnerMetadataError> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(Cached {
                    body: MetadataBody::Failed(error),
                    expired: false,
                }) = read_cached(cache, location, namespaces, true).await
                {
                    return error;
                }

                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refresh never replaced the expired failure")
    }

    /// Lets tasks spawned so far run, so a refresh that should not have
    /// started shows up in its fetch's count.
    async fn settle_spawned() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    /// A failure younger than [`FAILURE_TTL`] answers on a list row, the
    /// single-pool route and a DRep row, and starts no fetch.
    #[tokio::test]
    async fn a_fresh_failure_starts_no_refresh() {
        let cache = memory_cache();
        let old = Some(connection_error("https://old.invalid"));
        let (open, calls) = (Arc::new(Semaphore::new(64)), Arc::new(AtomicUsize::new(0)));

        let (metadata, body) = named_pool("FRESH");
        keep_failure(&cache, &MetadataLocation::from(&metadata), POOL_CACHE, &old).await;
        let fetch = held(&open, &calls, Ok(body));
        let listed = pool_metadata_at_hand_with(&cache, &metadata, fetch.clone()).await;
        assert_eq!(listed.map(shown), Some((None, old.clone())));
        let routed = load_pool_metadata_or_expired_failure(&cache, &metadata, fetch).await;
        assert_eq!(shown(routed), (None, old.clone()));

        let body = br#"{"body":"fresh"}"#;
        let anchor = anchor(body);
        keep_failure(&cache, &MetadataLocation::from(&anchor), DREP_CACHE, &old).await;
        let fetch = held(&open, &calls, Ok(body.to_vec()));
        let row = drep_metadata_at_hand_with(&cache, &anchor, fetch).await;
        assert_eq!(row.unwrap().error.map(|error| *error), old);

        settle_spawned().await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    /// `fetch`, counting in `built` the fetches it builds.
    fn counted<T>(
        built: &Arc<AtomicUsize>,
        fetch: impl Fn(T) -> BodyFetch,
    ) -> impl Fn(T) -> BodyFetch {
        let built = built.clone();

        move |item| {
            built.fetch_add(1, Ordering::SeqCst);
            fetch(item)
        }
    }

    /// Reads of an expired failure while its refresh runs start no other:
    /// one fetch is built and run, however many rows read the record.
    #[tokio::test]
    async fn reads_of_an_expired_failure_share_one_refresh() {
        let cache = memory_cache();
        let old = Some(connection_error("https://old.invalid"));
        let (gate, calls) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
        let built = Arc::new(AtomicUsize::new(0));

        let (metadata, body) = named_pool("SHARED");
        let location = MetadataLocation::from(&metadata);
        keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;
        let anchor = anchor(br#"{"body":"shared"}"#);
        let anchored = MetadataLocation::from(&anchor);
        keep_failure_at(&cache, &anchored, DREP_CACHE, &old, expired()).await;

        for _ in 0..50 {
            let fetch = counted(&built, held(&gate, &calls, Ok(body.clone())));
            let row = pool_metadata_at_hand_with(&cache, &metadata, fetch).await;
            assert_eq!(row.map(shown), Some((None, old.clone())));

            let fetch = counted(&built, held(&gate, &calls, Err(None)));
            let routed = load_pool_metadata_or_expired_failure(&cache, &metadata, fetch).await;
            assert_eq!(shown(routed), (None, old.clone()));

            let fetch = counted(&built, held(&gate, &calls, Err(None)));
            let row = drep_metadata_at_hand_with(&cache, &anchor, fetch).await;
            assert_eq!(row.unwrap().error.map(|error| *error), old);
        }

        settle_spawned().await;
        assert_eq!(built.load(Ordering::SeqCst), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        gate.add_permits(Semaphore::MAX_PERMITS / 2);
    }

    /// A refresh that fetches the body removes the failure record, so no read
    /// answers the old error again: not with a bodies namespace that keeps
    /// nothing, not after the bodies are wiped, and not with a bodies
    /// namespace that failed to register, where the next read fetches
    /// uncached.
    #[tokio::test]
    async fn a_refreshed_body_drops_the_failure_record() {
        let old = Some(connection_error("https://old.invalid"));
        let unkept = CacheConfig {
            admission: [(POOL_OFFCHAIN.name.to_string(), OFFCHAIN_BODY_COST + 1)].into(),
            ..CacheConfig::default()
        };
        let unkept = TieredCache::memory(&unkept, QueryLimiter::default());
        register(&unkept);
        let wiped = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());
        register(&wiped);
        let unregistered = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());
        unregistered.register(POOL_OFFCHAIN_FAILURES).unwrap();

        for (case, cache) in [
            ("UNKEPT", unkept),
            ("WIPED", wiped),
            ("UNREG", unregistered),
        ] {
            let (metadata, body) = named_pool(case);
            let location = MetadataLocation::from(&metadata);
            keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;

            let (open, calls) = (Arc::new(Semaphore::new(64)), Arc::new(AtomicUsize::new(0)));
            let fetch = held(&open, &calls, Ok(body));
            let row = pool_metadata_at_hand_with(&cache, &metadata, fetch.clone()).await;
            assert_eq!(row.map(shown), Some((None, old.clone())), "{case}");

            tokio::time::timeout(Duration::from_secs(5), async {
                while cache
                    .get(POOL_OFFCHAIN_FAILURES.name, &location.failure_key())
                    .is_some()
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the refresh never dropped the failure record");

            if case == "WIPED" {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while cache.get(POOL_OFFCHAIN.name, &location.hash).is_none() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the refresh never kept the body");
                cache.wipe(POOL_OFFCHAIN.name).unwrap();
            }

            let row = pool_metadata_at_hand_with(&cache, &metadata, fetch.clone()).await;
            assert!(row.is_none(), "{case}: a read answered after the refresh");
            let routed = load_pool_metadata_or_expired_failure(&cache, &metadata, fetch).await;
            assert_eq!(shown(routed), (Some(case.to_string()), None), "{case}");
        }
    }

    /// A list row answers a pool failure past its TTL at once, flagged for a
    /// refresh, and the refresh replaces the record with a fresh failure; a
    /// read that does not keep expired failures treats the record as a miss.
    #[tokio::test]
    async fn a_listed_row_answers_an_expired_failure_while_a_refresh_replaces_it() {
        let cache = memory_cache();
        let (metadata, _) = named_pool("OLD");
        let location = MetadataLocation::from(&metadata);
        let old = Some(connection_error("https://old.invalid"));
        let new = Some(connection_error(&metadata.url));

        keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;
        assert!(cached_body(&cache, &location, POOL_CACHE).await.is_none());
        keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;

        let (gate, calls) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
        let fetch = held(&gate, &calls, Err(new.clone()));
        let at_hand = || pool_metadata_at_hand_with(&cache, &metadata, fetch.clone());

        let first = tokio::time::timeout(Duration::from_secs(1), at_hand())
            .await
            .expect("the row waited on its refresh");
        assert_eq!(first.map(shown), Some((None, old.clone())));

        // a second row joins the refresh under way rather than fetch again
        let second = tokio::time::timeout(Duration::from_secs(1), at_hand())
            .await
            .expect("the row waited on its refresh");
        assert_eq!(second.map(shown), Some((None, old.clone())));

        gate.add_permits(Semaphore::MAX_PERMITS / 2);
        assert_eq!(refreshed_failure(&cache, &location, POOL_CACHE).await, new);
        assert_eq!(at_hand().await.map(shown), Some((None, new)));
        settle_spawned().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// A new failure replaces the record of an expired one in one write while
    /// the memory tier still holds it, where a fill would answer the old one.
    #[tokio::test]
    async fn a_refreshed_failure_replaces_the_record_the_memory_tier_holds() {
        let cache = memory_cache();
        let (metadata, _) = named_pool("MEM");
        let location = MetadataLocation::from(&metadata);
        let old = Some(connection_error("https://old.invalid"));
        let new = Some(connection_error(&metadata.url));

        keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;
        assert!(cache
            .get(POOL_OFFCHAIN_FAILURES.name, &location.failure_key())
            .is_some());

        keep_failure(&cache, &location, POOL_CACHE, &new).await;

        let cached = read_cached(&cache, &location, POOL_CACHE, true).await;
        assert!(matches!(
            cached,
            Some(Cached { body: MetadataBody::Failed(ref error), expired: false }) if *error == new
        ));
    }

    /// `/pools/{pool_id}/metadata` answers an expired failure without waiting
    /// on its refresh, and the refresh replaces it for the next call.
    #[tokio::test]
    async fn the_pool_route_answers_an_expired_failure_while_a_refresh_replaces_it() {
        let cache = memory_cache();
        let (metadata, _) = named_pool("ROUTE");
        let location = MetadataLocation::from(&metadata);
        let old = Some(connection_error("https://old.invalid"));
        let new = Some(connection_error(&metadata.url));
        keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;

        let (gate, calls) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
        let fetch = held(&gate, &calls, Err(new.clone()));
        let call = || load_pool_metadata_or_expired_failure(&cache, &metadata, fetch.clone());

        let first = tokio::time::timeout(Duration::from_secs(1), call())
            .await
            .expect("the request waited on the refresh of an expired failure");
        assert_eq!(shown(first), (None, old));

        gate.add_permits(Semaphore::MAX_PERMITS / 2);
        assert_eq!(refreshed_failure(&cache, &location, POOL_CACHE).await, new);
        assert_eq!(shown(call().await), (None, new));
        settle_spawned().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// A host that recovered shows its old error for one more request, on a
    /// list row and on the single-pool route, and its metadata after the
    /// refresh.
    #[tokio::test]
    async fn a_recovered_pool_host_shows_its_old_error_for_one_more_request() {
        let cache = memory_cache();
        let old = Some(connection_error("https://old.invalid"));
        for name in ["LISTED", "SINGLE"] {
            let (metadata, body) = named_pool(name);
            let location = MetadataLocation::from(&metadata);
            keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;

            let (gate, calls) = (Arc::new(Semaphore::new(64)), Arc::new(AtomicUsize::new(0)));
            let fetch = held(&gate, &calls, Ok(body));
            let call = || async {
                match name {
                    "LISTED" => pool_metadata_at_hand_with(&cache, &metadata, fetch.clone())
                        .await
                        .unwrap(),
                    _ => {
                        load_pool_metadata_or_expired_failure(&cache, &metadata, fetch.clone())
                            .await
                    }
                }
            };

            assert_eq!(shown(call().await), (None, old.clone()));

            tokio::time::timeout(Duration::from_secs(5), async {
                while !matches!(
                    read_cached(&cache, &location, POOL_CACHE, true).await,
                    Some(Cached {
                        body: MetadataBody::Verified(_),
                        ..
                    })
                ) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the refresh never kept the recovered body");

            assert_eq!(shown(call().await), (Some(name.to_string()), None));
            settle_spawned().await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    /// A pool with no record at all is fetched and waited for on the
    /// single-pool route, as before.
    #[tokio::test]
    async fn the_pool_route_still_waits_for_a_first_fetch() {
        let cache = memory_cache();
        let (metadata, body) = named_pool("FIRST");
        let (gate, calls) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
        let fetch = held(&gate, &calls, Ok(body));

        let call = tokio::spawn({
            let (cache, metadata) = (cache.clone(), metadata.clone());
            async move { load_pool_metadata_or_expired_failure(&cache, &metadata, fetch).await }
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!call.is_finished(), "a first fetch was not waited for");

        gate.add_permits(1);
        let (loaded, error) = call.await.unwrap();
        assert_eq!(loaded.unwrap().ticker, "FIRST");
        assert_eq!(error, None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// `/txs/{hash}/pool_updates`, a single DRep and a proposal keep treating
    /// an expired failure as a miss: they fetch again and wait for it.
    #[tokio::test]
    async fn single_item_loads_on_an_expired_failure_still_fetch() {
        let cache = memory_cache();
        let old = Some(connection_error("https://old.invalid"));

        let (metadata, body) = named_pool("UPDATE");
        let location = MetadataLocation::from(&metadata);
        keep_failure_at(&cache, &location, POOL_CACHE, &old, expired()).await;

        let (open, calls) = (Arc::new(Semaphore::new(64)), Arc::new(AtomicUsize::new(0)));
        let (loaded, error) =
            load_pool_metadata(&cache, &metadata, INLINE, held(&open, &calls, Ok(body))).await;
        assert_eq!(loaded.unwrap().ticker, "UPDATE");
        assert_eq!(error, None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        for namespaces in [DREP_CACHE, PROPOSAL_CACHE] {
            let body = br#"{"body":"anchored"}"#;
            let anchor = anchor(body);
            let location = MetadataLocation::from(&anchor);
            keep_failure_at(&cache, &location, namespaces, &old, expired()).await;

            let calls = Arc::new(AtomicUsize::new(0));
            let fetch = serving(body, &calls);
            let got = load_anchor_metadata(&cache, namespaces, &anchor, INLINE, fetch).await;
            assert!(got.bytes.is_some());
            assert_eq!(got.error, None);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    /// A `/governance/dreps` row answers an expired failure at once, and the
    /// refresh behind the page replaces it.
    #[tokio::test]
    async fn a_listed_drep_answers_an_expired_failure_while_a_refresh_replaces_it() {
        let cache = memory_cache();
        let anchor = anchor(br#"{"body":"drep"}"#);
        let location = MetadataLocation::from(&anchor);
        let old = connection_error("https://old.invalid");
        let new = connection_error(&anchor.url);
        keep_failure_at(&cache, &location, DREP_CACHE, &Some(old.clone()), expired()).await;

        let (gate, calls) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
        let fetch = held(&gate, &calls, Err(Some(new.clone())));

        let first = tokio::time::timeout(
            Duration::from_secs(1),
            drep_metadata_at_hand_with(&cache, &anchor, fetch.clone()),
        )
        .await
        .expect("the row waited on its refresh")
        .unwrap();
        assert_eq!(first.error.as_deref(), Some(&old));

        gate.add_permits(1);
        assert_eq!(
            refreshed_failure(&cache, &location, DREP_CACHE).await,
            Some(new.clone())
        );
        let next = drep_metadata_at_hand_with(&cache, &anchor, fetch)
            .await
            .unwrap();
        assert_eq!(next.error.as_deref(), Some(&new));
        settle_spawned().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// With the memory tier full of costlier entries, a failure is still
    /// kept, on disk, so the next request does not fetch the dead host again.
    #[tokio::test]
    async fn a_failure_is_kept_while_the_memory_tier_is_full() {
        use dolos_core::config::StorageConfig;

        let mut config = StorageConfig::default();
        config.cache.memory_mb = 1;
        let domain = ToyDomain::new(None, Some(config));
        let cache = domain.cache();
        register(cache);

        let costly = CacheNamespace::tip_scoped("costly", 1, Duration::from_secs(3600));
        cache.register(costly).unwrap();
        let filler = vec![0u8; (1 << 20) - 64];
        cache
            .get_or_fill_async("costly", b"k", async move {
                Ok::<_, Infallible>(CacheEntry::new(filler, u64::MAX))
            })
            .await
            .unwrap();
        assert!(cache.get("costly", b"k").is_some());

        let metadata = pool_metadata(POOL_BODY);
        let failure = crate::mapping::pool_connection_error(&metadata.url);
        load_pool_metadata(cache, &metadata, INLINE, failing_pool(&failure)).await;

        let calls = Arc::new(AtomicUsize::new(0));
        let serve = serving_pool(POOL_BODY, &calls);
        let (missing, error) = load_pool_metadata(cache, &metadata, INLINE, serve).await;
        assert!(missing.is_none());
        assert_eq!(error, Some(failure));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(cache.get("costly", b"k").is_some());
    }

    /// The admission keys of the DRep namespaces before their rename still
    /// apply: above each entry's cost, neither bodies nor failures are kept, so
    /// each request fetches.
    #[tokio::test]
    async fn the_former_drep_admission_keys_still_apply() {
        let config = CacheConfig {
            admission: [
                ("offchain".to_string(), OFFCHAIN_BODY_COST + 1),
                ("offchain-failures".to_string(), 1),
            ]
            .into(),
            ..CacheConfig::default()
        };
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register(&cache);
        let body: &'static [u8] = br#"{"body":"renamed"}"#;
        let anchor = anchor(body);
        let calls = Arc::new(AtomicUsize::new(0));

        let failing = {
            let calls = calls.clone();

            move |anchor: Anchor| -> Fetch {
                let calls = calls.clone();

                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(connection_error(&anchor.url))
                })
            }
        };

        for expected in [1, 2] {
            load_anchor_metadata(&cache, DREP_CACHE, &anchor, INLINE, &failing).await;
            assert_eq!(calls.load(Ordering::SeqCst), expected);
        }

        for expected in [3, 4] {
            let fetch = serving(body, &calls);
            let fetched = load_anchor_metadata(&cache, DREP_CACHE, &anchor, INLINE, fetch).await;
            assert!(fetched.json_metadata.is_some());
            assert_eq!(calls.load(Ordering::SeqCst), expected);
        }
    }

    #[tokio::test]
    async fn concurrent_misses_on_one_anchor_make_one_fetch() {
        let cache = memory_cache();
        let body = br#"{"body":"shared"}"#.to_vec();
        let anchor = anchor(&body);
        let gated = Gated::default();

        let requests: Vec<_> = (0..8)
            .map(|_| {
                let (cache, anchor, fetch) =
                    (cache.clone(), anchor.clone(), gated.fetch(body.clone()));
                tokio::spawn(async move {
                    load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch)
                        .await
                })
            })
            .collect();

        gated.wait_for_running(1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        gated.open();

        for request in requests {
            let got = request.await.unwrap();
            assert_eq!(
                got.json_metadata,
                Some(serde_json::json!({"body": "shared"}))
            );
        }

        assert_eq!(gated.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn no_more_than_the_fetch_bound_run_at_once() {
        let cache = memory_cache();
        let gated = Gated::default();

        let requests: Vec<_> = (0..MAX_CONCURRENT_FETCHES + 8)
            .map(|i| {
                let body = format!("{{\"body\":{i}}}").into_bytes();
                let (cache, anchor, fetch) = (cache.clone(), anchor(&body), gated.fetch(body));
                tokio::spawn(async move {
                    load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch)
                        .await
                })
            })
            .collect();

        gated.wait_for_running(MAX_CONCURRENT_FETCHES).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(gated.most.load(Ordering::SeqCst), MAX_CONCURRENT_FETCHES);
        gated.open();

        for request in requests {
            assert!(request.await.unwrap().error.is_none());
        }

        assert_eq!(
            gated.calls.load(Ordering::SeqCst),
            MAX_CONCURRENT_FETCHES + 8
        );
        assert_eq!(gated.most.load(Ordering::SeqCst), MAX_CONCURRENT_FETCHES);
    }

    /// Past the pending bound, a list row goes out unfetched and starts
    /// nothing, while the single-anchor endpoint still fetches;
    /// a miss on the anchor under way still joins its fetch. The bound is
    /// shortened here to one fetch.
    #[tokio::test]
    async fn misses_past_the_pending_bound_answer_by_their_choice() {
        let cache = memory_cache();
        cache
            .register(CacheNamespace::immutable(DREP_OFFCHAIN.name, 1).with_fill_limits(2, 1))
            .unwrap();

        let gated = Gated::default();
        let held_body = br#"{"body":"held"}"#.to_vec();
        let held = anchor(&held_body);

        let holding = tokio::spawn({
            let (cache, held, fetch) =
                (cache.clone(), held.clone(), gated.fetch(held_body.clone()));
            async move {
                load_anchor_metadata(&cache, DREP_CACHE, &held, OnOverload::Unfetched, fetch).await
            }
        });

        gated.wait_for_running(1).await;

        let calls = Arc::new(AtomicUsize::new(0));
        let body: &'static [u8] = br#"{"body":"past"}"#;
        let past = anchor(body);

        let unfetched_row = load_anchor_metadata(
            &cache,
            DREP_CACHE,
            &past,
            OnOverload::Unfetched,
            serving(body, &calls),
        )
        .await;
        assert_eq!(unfetched_row, unfetched(&past));
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let inline =
            load_anchor_metadata(&cache, DREP_CACHE, &past, INLINE, serving(body, &calls)).await;
        assert_eq!(
            inline.json_metadata,
            Some(serde_json::json!({"body": "past"}))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let joined = tokio::spawn({
            let (cache, held, fetch) = (cache.clone(), held.clone(), gated.fetch(held_body));
            async move {
                load_anchor_metadata(&cache, DREP_CACHE, &held, OnOverload::Unfetched, fetch).await
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        gated.open();

        assert_eq!(holding.await.unwrap(), joined.await.unwrap());
        assert_eq!(gated.calls.load(Ordering::SeqCst), 1);
    }

    /// With every fill permit held by slow fetches, a single-proposal request
    /// fetches at once, and answers within its budget with one call.
    #[tokio::test]
    async fn an_inline_fetch_never_waits_for_a_fill_permit() {
        let cache = memory_cache();
        let gated = Gated::default();

        let held: Vec<_> = (0..MAX_CONCURRENT_FETCHES)
            .map(|i| {
                let body = format!("{{\"held\":{i}}}").into_bytes();
                let (cache, anchor, fetch) = (cache.clone(), anchor(&body), gated.fetch(body));
                tokio::spawn(async move {
                    load_anchor_metadata(
                        &cache,
                        PROPOSAL_CACHE,
                        &anchor,
                        OnOverload::Unfetched,
                        fetch,
                    )
                    .await
                })
            })
            .collect();
        gated.wait_for_running(MAX_CONCURRENT_FETCHES).await;

        let body: &'static [u8] = br#"{"body":"now"}"#;
        let anchor = anchor(body);
        let budget = anchor_fetch_budget(&anchor.url, &[]);
        let calls = Arc::new(AtomicUsize::new(0));
        let on_overload = OnOverload::Inline(budget);
        let load = load_anchor_metadata(
            &cache,
            PROPOSAL_CACHE,
            &anchor,
            on_overload,
            serving(body, &calls),
        );

        let fetched = tokio::time::timeout(budget, load)
            .await
            .expect("the request waited out its budget");
        assert!(fetched.json_metadata.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        gated.open();
        for request in held {
            assert!(request.await.unwrap().json_metadata.is_some());
        }
    }

    /// Past the pending limit, single-item requests for one anchor share one
    /// fetch. The limits are shortened here to three fetches at once and one
    /// pending.
    #[tokio::test]
    async fn inline_misses_past_the_pending_limit_share_one_fetch() {
        let cache = memory_cache();
        cache
            .register(CacheNamespace::immutable(DREP_OFFCHAIN.name, 1).with_fill_limits(3, 1))
            .unwrap();

        let holding = Gated::default();
        let held_body = br#"{"body":"held"}"#.to_vec();
        let held = tokio::spawn({
            let (cache, anchor, fetch) = (
                cache.clone(),
                anchor(&held_body),
                holding.fetch(held_body.clone()),
            );
            async move {
                load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch)
                    .await
            }
        });
        holding.wait_for_running(1).await;

        let gated = Gated::default();
        let body = br#"{"body":"shared"}"#.to_vec();
        let requests: Vec<_> = (0..2)
            .map(|_| {
                let (cache, anchor, fetch) =
                    (cache.clone(), anchor(&body), gated.fetch(body.clone()));
                tokio::spawn(async move {
                    load_anchor_metadata(&cache, DREP_CACHE, &anchor, INLINE, fetch).await
                })
            })
            .collect();

        gated.wait_for_running(1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        gated.open();

        for request in requests {
            assert!(within(request).await.unwrap().json_metadata.is_some());
        }
        assert_eq!(gated.calls.load(Ordering::SeqCst), 1);

        holding.open();
        assert!(within(held).await.unwrap().json_metadata.is_some());
    }

    /// A single-pool request that joins a fetch of its body at another url
    /// waits on it only until its deadline, then fetches its own url.
    #[tokio::test]
    async fn a_request_waits_on_another_urls_fetch_until_its_deadline() {
        let cache = memory_cache();
        let held = pool_metadata(POOL_BODY);
        let mut own = held.clone();
        own.url = "https://mirror.invalid/pool.json".to_string();

        let holding = Gated::default();
        let started = tokio::spawn({
            let (cache, held, fetch) = (
                cache.clone(),
                held.clone(),
                holding.fetch(POOL_BODY.to_vec()),
            );
            async move {
                load_pool_metadata(&cache, &held, OnOverload::Unfetched, move |_| {
                    let fetched = fetch(anchor(POOL_BODY));
                    async move { fetched.await.map_err(Some) }
                })
                .await
            }
        });
        holding.wait_for_running(1).await;

        let calls = Arc::new(AtomicUsize::new(0));
        let deadline = Duration::from_millis(200);
        let serve = serving_pool(POOL_BODY, &calls);
        let request = load_pool_metadata(&cache, &own, OnOverload::Inline(deadline), serve);
        let (fetched, error) = within(request).await;
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        holding.open();
        within(started).await.unwrap();
        assert_eq!(holding.calls.load(Ordering::SeqCst), 1);
    }

    /// Past the pending limit, the single-pool and single-proposal endpoints
    /// still fetch, and answer the fetch's error. Their fetches fail at once
    /// here, without the network: a loopback url and an `ipfs://` url without
    /// a gateway.
    #[tokio::test]
    async fn single_item_endpoints_fetch_past_the_pending_limit() {
        let cache = memory_cache();

        for bodies in [POOL_OFFCHAIN, PROPOSAL_OFFCHAIN] {
            cache
                .register(CacheNamespace::immutable(bodies.name, 1).with_fill_limits(1, 1))
                .unwrap();
        }

        let holding = Gated::default();
        let held_body = br#"{"body":"held"}"#.to_vec();
        let mut held = Vec::new();

        for namespace in [POOL_OFFCHAIN.name, PROPOSAL_OFFCHAIN.name] {
            let (cache, fetch) = (cache.clone(), holding.fetch(held_body.clone()));
            let key = Hasher::<256>::hash(&held_body);
            held.push(tokio::spawn(async move {
                let fill = async move {
                    let fetched = fetch(anchor(&[0; 4])).await;
                    Ok::<_, Infallible>(CacheEntry::new(fetched.unwrap(), 0))
                };
                cache.get_or_fill_async(namespace, key.as_ref(), fill).await
            }));
        }
        holding.wait_for_running(2).await;

        let pool = PoolMetadata {
            url: "http://127.0.0.1:9/pool.json".to_string(),
            hash: Hasher::<256>::hash(POOL_BODY).to_vec().into(),
        };
        let (missing, error) = within(fetch_pool_metadata(&cache, &pool)).await;
        assert!(missing.is_none());
        assert_eq!(error.unwrap().code, MetadataError::ConnectionError);

        // `/pools/{pool_id}/metadata`, on a pool with no record
        let routed = PoolMetadata {
            url: "http://127.0.0.1:9/routed.json".to_string(),
            hash: Hasher::<256>::hash(b"routed").to_vec().into(),
        };
        let (missing, error) =
            within(fetch_pool_metadata_or_expired_failure(&cache, &routed)).await;
        assert!(missing.is_none());
        assert_eq!(error.unwrap().code, MetadataError::ConnectionError);

        let proposal = Anchor {
            url: "ipfs://bafyproposal".to_string(),
            content_hash: Hasher::<256>::hash(b"proposal"),
        };
        let fetched = within(fetch_proposal_metadata(&cache, &[], &proposal)).await;
        assert!(fetched.json_metadata.is_none());
        assert!(fetched.error.is_some());

        holding.open();
        for fill in held {
            within(fill).await.unwrap().unwrap();
        }
    }

    /// A single-anchor request that finds a list fetch of its anchor still
    /// waiting for a fill slot moves it ahead and shares it: it answers at
    /// once, with one fetch. The limits are shortened here to one fetch at
    /// once and four pending.
    #[tokio::test]
    async fn a_single_anchor_request_moves_a_queued_list_fetch_ahead() {
        let cache = memory_cache();
        cache
            .register(CacheNamespace::immutable(DREP_OFFCHAIN.name, 1).with_fill_limits(1, 4))
            .unwrap();

        let holding = Gated::default();
        let held_body = br#"{"body":"held"}"#.to_vec();
        let held = tokio::spawn({
            let (cache, anchor, fetch) = (
                cache.clone(),
                anchor(&held_body),
                holding.fetch(held_body.clone()),
            );
            async move {
                load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch)
                    .await
            }
        });
        holding.wait_for_running(1).await;

        let calls = Arc::new(AtomicUsize::new(0));
        let body: &'static [u8] = br#"{"body":"queued"}"#;
        let queued = tokio::spawn({
            let (cache, anchor, fetch) = (cache.clone(), anchor(body), serving(body, &calls));
            async move {
                load_anchor_metadata(&cache, DREP_CACHE, &anchor, OnOverload::Unfetched, fetch)
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0, "the list fetch is queued");

        let requested = anchor(body);
        let request = load_anchor_metadata(
            &cache,
            DREP_CACHE,
            &requested,
            INLINE,
            serving(body, &calls),
        );
        let fetched = tokio::time::timeout(Duration::from_secs(1), request)
            .await
            .expect("the request waited on the queued list fetch");
        assert!(fetched.json_metadata.is_some());
        assert!(within(queued).await.unwrap().json_metadata.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        holding.open();
        assert!(within(held).await.unwrap().json_metadata.is_some());
    }

    /// Holds a running fill of `key` in `namespace` until `holding` opens.
    async fn hold_a_running_fill<C: CacheStore>(
        cache: &C,
        namespace: &'static str,
        key: Vec<u8>,
        holding: &Gated,
    ) -> tokio::task::JoinHandle<Result<Bytes, CacheError>> {
        let running = holding.running.load(Ordering::SeqCst);
        let (cache, fetch) = (cache.clone(), holding.fetch(b"held".to_vec()));

        let fill = tokio::spawn(async move {
            let fill = async move {
                let fetched = fetch(anchor(&[0; 4])).await;
                Ok::<_, Infallible>(CacheEntry::new(fetched.unwrap(), 0))
            };
            cache.get_or_fill_async(namespace, &key, fill).await
        });

        holding.wait_for_running(running + 1).await;
        fill
    }

    /// The single-pool, single-proposal and single-DRep endpoints wait on a
    /// running fetch of their body for their deadline, no less and not much
    /// more, then fetch their own url. Time is paused, so the held fetches
    /// never end and the deadlines pass at once; the own fetches fail at a
    /// loopback url, without the network.
    #[tokio::test(start_paused = true)]
    async fn single_item_endpoints_wait_their_deadline_on_a_running_fetch() {
        let cache = memory_cache();
        let holding = Gated::default();
        let url = "http://127.0.0.1:9/metadata.json".to_string();

        let answers_by = |deadline: Duration| {
            let started = tokio::time::Instant::now();
            move || {
                let waited = started.elapsed();
                assert!(waited >= deadline, "answered after {waited:?}");
                assert!(
                    waited < deadline + Duration::from_secs(1),
                    "answered after {waited:?}"
                );
            }
        };

        let pool = PoolMetadata {
            url: url.clone(),
            hash: Hasher::<256>::hash(POOL_BODY).to_vec().into(),
        };
        let held_pool =
            hold_a_running_fill(&cache, POOL_OFFCHAIN.name, pool.hash.to_vec(), &holding).await;
        let check = answers_by(POOL_REQUEST_DEADLINE);
        let (missing, error) = fetch_pool_metadata(&cache, &pool).await;
        check();
        assert!(missing.is_none());
        assert_eq!(error.unwrap().code, MetadataError::ConnectionError);

        let anchor = Anchor {
            url,
            content_hash: Hasher::<256>::hash(b"anchor"),
        };
        let deadline = anchor_fetch_budget(&anchor.url, &[]) + ANCHOR_JOIN_MARGIN;
        let key = anchor.content_hash.to_vec();
        let mut held = vec![held_pool];

        held.push(hold_a_running_fill(&cache, PROPOSAL_OFFCHAIN.name, key.clone(), &holding).await);
        let check = answers_by(deadline);
        let proposal = fetch_proposal_metadata(&cache, &[], &anchor).await;
        check();
        assert_eq!(proposal.error.unwrap().code, MetadataError::ConnectionError);

        held.push(hold_a_running_fill(&cache, DREP_OFFCHAIN.name, key, &holding).await);
        let check = answers_by(deadline);
        let drep = fetch_drep_metadata(&cache, &[], &anchor).await;
        check();
        assert_eq!(drep.error.unwrap().code, MetadataError::ConnectionError);

        holding.open();
        for fill in held {
            fill.await.unwrap().unwrap();
        }
    }

    /// A single-item request waits on a running fetch of its body past all of
    /// that fetch's own timeouts, so a request that joins a fetch of a dead
    /// host shares its failure rather than fetch the host again, and gives up
    /// a few seconds after them at most.
    #[test]
    fn single_item_deadlines_outlast_the_fetch_timeouts() {
        assert!(POOL_REQUEST_DEADLINE > POOL_FETCH_TIMEOUT);
        assert!(POOL_REQUEST_DEADLINE <= 2 * POOL_FETCH_TIMEOUT);

        let gateways = [
            "https://ipfs.io".to_string(),
            "https://gateway.pinata.cloud".to_string(),
        ];

        for url in ["https://example.com/a.json", "ipfs://bafyfoo"] {
            let budget = anchor_fetch_budget(url, &gateways);
            let deadline = anchor_request_deadline(url, &gateways);

            assert!(deadline >= budget + Duration::from_secs(1), "{url}");
            assert!(deadline <= budget + Duration::from_secs(5), "{url}");
        }
    }

    /// A second request for one pool's metadata makes no outbound fetch.
    #[tokio::test]
    async fn a_second_request_for_a_pools_metadata_fetches_nothing() {
        let cache = memory_cache();
        let metadata = pool_metadata(POOL_BODY);
        let calls = Arc::new(AtomicUsize::new(0));

        for _ in 0..2 {
            let serve = serving_pool(POOL_BODY, &calls);
            let (fetched, error) = load_pool_metadata(&cache, &metadata, INLINE, serve).await;
            assert_eq!(fetched.unwrap().ticker, "POOL");
            assert!(error.is_none());
        }

        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn the_legacy_directory_is_removed() {
        let root = temp_root("legacy");
        std::fs::create_dir_all(root.join(LEGACY_DIR)).unwrap();
        std::fs::write(root.join(LEGACY_DIR).join("body"), b"{}").unwrap();

        remove_legacy_dir(&root);
        assert!(!root.join(LEGACY_DIR).exists());

        // a storage path without one is left alone
        remove_legacy_dir(&root);
        assert!(root.exists());

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn verified_bodies_render_json_or_a_decode_error() {
        let anchor = anchor(br#"{"a":1}"#);
        let json = anchor_metadata(
            &anchor,
            MetadataBody::Verified(Bytes::from_static(br#"{"a":1}"#)),
        );
        assert_eq!(json.json_metadata, Some(serde_json::json!({"a": 1})));
        assert_eq!(json.bytes.as_deref(), Some("\\x7b2261223a317d"));
        assert!(json.error.is_none());

        let broken = anchor_metadata(
            &anchor,
            MetadataBody::Verified(Bytes::from_static(b"not json")),
        );
        assert_eq!(broken.json_metadata, None);
        assert_eq!(broken.bytes, None);
        assert_eq!(broken.error.unwrap().code, MetadataError::DecodeError);
    }

    #[test]
    fn check_body_accepts_matching_and_refuses_over_limit_and_bad_hash() {
        for (kind, limit) in [
            (AnchorKind::Pool, MAX_POOL_METADATA_BYTES),
            (AnchorKind::DRep, MAX_ANCHOR_METADATA_BYTES),
            (AnchorKind::Proposal, MAX_ANCHOR_METADATA_BYTES),
        ] {
            let small = b"{\"ok\":true}";
            let small_hash = *Hasher::<256>::hash(small);
            assert_eq!(check_body(kind, small_hash, small), Ok(()), "{kind:?}");

            let at_limit = vec![b'a'; limit];
            let at_limit_hash = *Hasher::<256>::hash(&at_limit);
            assert_eq!(
                check_body(kind, at_limit_hash, &at_limit),
                Ok(()),
                "{kind:?} at limit"
            );

            let over_limit = vec![b'b'; limit + 1];
            let over_limit_hash = *Hasher::<256>::hash(&over_limit);
            assert_eq!(
                check_body(kind, over_limit_hash, &over_limit),
                Err(BodyRejected::OverLimit {
                    size: limit + 1,
                    limit,
                }),
                "{kind:?} over limit with matching hash"
            );

            let wrong_hash = [0xff; 32];
            assert_eq!(
                check_body(kind, wrong_hash, &over_limit),
                Err(BodyRejected::OverLimit {
                    size: limit + 1,
                    limit,
                }),
                "{kind:?} over limit checked before hash"
            );

            assert_eq!(
                check_body(kind, wrong_hash, small),
                Err(BodyRejected::BadHash {
                    expected: wrong_hash,
                    actual: small_hash,
                }),
                "{kind:?} bad hash"
            );
        }
    }

    #[tokio::test]
    async fn a_fetched_body_is_stored_at_offchain_body_cost_and_still_answers() {
        use dolos_core::CacheDiskTier as _;

        let domain = ToyDomain::new(None, None);
        let cache = domain.cache();
        register(cache);

        let pool = pool_metadata(POOL_BODY);
        let pool_calls = Arc::new(AtomicUsize::new(0));
        let (fetched, error) =
            load_pool_metadata(cache, &pool, INLINE, serving_pool(POOL_BODY, &pool_calls)).await;
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());

        let stored = cache
            .disk()
            .get(POOL_OFFCHAIN.name, pool.hash.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(stored.cost, OFFCHAIN_BODY_COST);
        assert_eq!(stored.value.as_ref(), POOL_BODY);

        let (cached, error) =
            load_pool_metadata(cache, &pool, INLINE, serving_pool(POOL_BODY, &pool_calls)).await;
        assert_eq!(cached.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert_eq!(pool_calls.load(Ordering::SeqCst), 1);

        for (namespaces, body) in [
            (DREP_CACHE, &br#"{"kind":"drep"}"#[..]),
            (PROPOSAL_CACHE, &br#"{"kind":"proposal"}"#[..]),
        ] {
            let anchor = anchor(body);
            let calls = Arc::new(AtomicUsize::new(0));
            let fetched =
                load_anchor_metadata(cache, namespaces, &anchor, INLINE, serving(body, &calls))
                    .await;
            assert!(fetched.json_metadata.is_some());
            assert!(fetched.error.is_none());

            let stored = cache
                .disk()
                .get(namespaces.bodies, anchor.content_hash.as_ref())
                .unwrap()
                .unwrap();
            assert_eq!(stored.cost, OFFCHAIN_BODY_COST);
            assert_eq!(stored.value.as_ref(), body);

            let cached =
                load_anchor_metadata(cache, namespaces, &anchor, INLINE, serving(body, &calls))
                    .await;
            assert_eq!(cached.json_metadata, fetched.json_metadata);
            assert!(cached.error.is_none());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn fill_body_refuses_an_over_limit_pool_body() {
        let cache = memory_cache();
        let oversized = vec![b'x'; MAX_POOL_METADATA_BYTES + 1];
        let metadata = pool_metadata(&oversized);

        let (loaded, error) = load_pool_metadata(&cache, &metadata, INLINE, move |_| {
            let oversized = oversized.clone();
            Box::pin(async move { Ok(oversized) })
        })
        .await;

        assert!(loaded.is_none());
        let error = error.unwrap();
        assert_eq!(error.code, MetadataError::SizeExceeded);
        assert!(
            error.message.starts_with("Error Offchain Pool:"),
            "unexpected pool size error message: {}",
            error.message
        );
        assert_eq!(
            cache.get(POOL_OFFCHAIN.name, metadata.hash.as_slice()),
            None
        );
        assert!(cache
            .get(
                POOL_OFFCHAIN_FAILURES.name,
                &MetadataLocation::from(&metadata).failure_key()
            )
            .is_some());
    }

    #[tokio::test]
    async fn fill_body_accepts_governance_anchors_above_pool_limit_and_refuses_over_anchor_limit() {
        let cache = memory_cache();

        for (namespaces, tag) in [(DREP_CACHE, "drep"), (PROPOSAL_CACHE, "proposal")] {
            let valid_body = format!(
                r#"{{"kind":"{tag}","padding":"{}"}}"#,
                "a".repeat(MAX_POOL_METADATA_BYTES + 64)
            )
            .into_bytes();
            assert!(valid_body.len() > MAX_POOL_METADATA_BYTES);
            let valid_anchor = anchor(&valid_body);

            let body_for_fetch = valid_body.clone();
            let loaded =
                load_anchor_metadata(&cache, namespaces, &valid_anchor, INLINE, move |_| {
                    let body = body_for_fetch.clone();
                    Box::pin(async move { Ok(body) })
                })
                .await;

            assert!(loaded.error.is_none(), "{tag}: {:?}", loaded.error);
            assert!(loaded.json_metadata.is_some(), "{tag}");
            assert_eq!(
                cache
                    .get(namespaces.bodies, valid_anchor.content_hash.as_ref())
                    .as_deref(),
                Some(valid_body.as_slice()),
                "{tag}"
            );

            let oversized = vec![b'x'; MAX_ANCHOR_METADATA_BYTES + 1];
            let oversized_anchor = anchor(&oversized);
            let oversized_for_fetch = oversized.clone();
            let rejected =
                load_anchor_metadata(&cache, namespaces, &oversized_anchor, INLINE, move |_| {
                    let body = oversized_for_fetch.clone();
                    Box::pin(async move { Ok(body) })
                })
                .await;

            assert!(rejected.json_metadata.is_none(), "{tag}");
            assert!(rejected.bytes.is_none(), "{tag}");
            let error = rejected.error.expect("oversized anchor must error");
            assert_eq!(error.code, MetadataError::SizeExceeded, "{tag}");
            assert!(
                error.message.starts_with("Error Offchain Voting Anchor:"),
                "{tag}: unexpected anchor size error message: {}",
                error.message
            );
            assert_eq!(
                cache.get(namespaces.bodies, oversized_anchor.content_hash.as_ref()),
                None,
                "{tag}"
            );
            assert!(
                cache
                    .get(
                        namespaces.failures,
                        &MetadataLocation::from(&oversized_anchor).failure_key()
                    )
                    .is_some(),
                "{tag}"
            );
        }
    }

    #[tokio::test]
    async fn fetched_body_outlives_cost_zero_failures_in_a_full_memory_tier() {
        let config = CacheConfig {
            memory_mb: 1,
            ..CacheConfig::default()
        };
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register(&cache);

        // Fill the 1 MiB memory tier with cost-0 failure entries (256 × 4 KiB).
        for i in 0..300u32 {
            cache
                .replace(
                    POOL_OFFCHAIN_FAILURES.name,
                    &i.to_be_bytes(),
                    CacheEntry::new(vec![0; 4092], 0),
                )
                .unwrap();
        }

        let metadata = pool_metadata(POOL_BODY);
        let calls = Arc::new(AtomicUsize::new(0));
        let (fetched, error) =
            load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls)).await;
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert!(cache
            .get(POOL_OFFCHAIN.name, metadata.hash.as_slice())
            .is_some());

        // Flood the tier with more than 1 MiB of newer cost-0 failures.
        // Because the metadata body carries OFFCHAIN_BODY_COST > 0, cost-0
        // failures cannot displace it.
        for i in 300..600u32 {
            cache
                .replace(
                    POOL_OFFCHAIN_FAILURES.name,
                    &i.to_be_bytes(),
                    CacheEntry::new(vec![0; 4092], 0),
                )
                .unwrap();
        }

        assert!(cache
            .get(POOL_OFFCHAIN.name, metadata.hash.as_slice())
            .is_some());
        let (cached, error) =
            load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls)).await;
        assert_eq!(cached.unwrap().ticker, "POOL");
        assert!(error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fetched_pool_body_does_not_evict_token_registry_or_derived_caches_in_memory() {
        use crate::token_registry::{costed, register as register_token_registry, TOKEN_REGISTRY};

        let config = CacheConfig {
            memory_mb: 1,
            ..CacheConfig::default()
        };

        // 1. Memory-only token-registry answers (1_000 / B) must not be
        // evicted by a fetched pool body.
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register(&cache);
        register_token_registry(&cache).unwrap();

        for i in 0..256usize {
            let unit = format!("{i:064x}");
            cache
                .replace(
                    TOKEN_REGISTRY.name,
                    unit.as_bytes(),
                    costed(&unit, vec![b't'; 4032]),
                )
                .unwrap();
        }

        let oldest_unit = format!("{:064x}", 0usize);
        let before = cache.stats().unwrap();
        let tr_before = before
            .namespaces
            .iter()
            .find(|x| x.name == TOKEN_REGISTRY.name)
            .unwrap();
        assert_eq!(tr_before.memory.bytes, 1 << 20);

        let metadata = pool_metadata(POOL_BODY);
        let calls = Arc::new(AtomicUsize::new(0));
        let (fetched, error) =
            load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls)).await;
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());

        assert!(cache
            .get(TOKEN_REGISTRY.name, oldest_unit.as_bytes())
            .is_some());
        let held = cache.stats().unwrap();
        let tr = held
            .namespaces
            .iter()
            .find(|x| x.name == TOKEN_REGISTRY.name)
            .unwrap();
        assert_eq!(tr.memory.bytes, 1 << 20);

        // 2. Derived archive entries at ~0.01 / B must not be evicted by a
        // fetched pool body either.
        const DERIVED: CacheNamespace = CacheNamespace::immutable("derived-archive", 1);
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register(&cache);
        cache.register(DERIVED).unwrap();

        for i in 0..256u32 {
            cache
                .replace(
                    DERIVED.name,
                    &i.to_be_bytes(),
                    CacheEntry::new(vec![b'd'; 4092], 40),
                )
                .unwrap();
        }

        let oldest_derived = 0u32.to_be_bytes();
        let before = cache.stats().unwrap();
        let derived_before = before
            .namespaces
            .iter()
            .find(|x| x.name == DERIVED.name)
            .unwrap();
        assert_eq!(derived_before.memory.bytes, 1 << 20);

        let calls = Arc::new(AtomicUsize::new(0));
        let (fetched, error) =
            load_pool_metadata(&cache, &metadata, INLINE, serving_pool(POOL_BODY, &calls)).await;
        assert_eq!(fetched.unwrap().ticker, "POOL");
        assert!(error.is_none());

        assert!(cache.get(DERIVED.name, &oldest_derived).is_some());
        let held = cache.stats().unwrap();
        let derived = held
            .namespaces
            .iter()
            .find(|x| x.name == DERIVED.name)
            .unwrap();
        assert_eq!(derived.memory.bytes, 1 << 20);
    }
}
