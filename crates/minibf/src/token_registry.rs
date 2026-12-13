//! The off-chain token registry that `token_registry_url` names: the metadata
//! of `/assets/{asset}` and the decimals of `/addresses/{address}/extended`.
//!
//! Nothing on chain pins a registry entry, and its owner can change it at any
//! time, so an answer is kept for [`TTL`] rather than checked against a hash.
//! Past it, the old answer is served while one request replaces it, and a
//! failed request keeps it, so a registry outage does not empty the cache.
//! "Not registered" is an answer too, the one most units get.
//!
//! A request that fails is no answer either: the unit's older answer is served
//! if the cache holds one, and no metadata otherwise. The unit is not asked for
//! again for [`FAILURE_TTL`], so a registry that is down costs each unit one
//! request rather than one per response.
//!
//! Each request adds to one of two counters, answered or failed by
//! [`Kind`], and a failure logs one warn line, at most one per kind every
//! [`LOG_INTERVAL`].

use std::{
    convert::Infallible,
    sync::{Mutex, OnceLock, PoisonError},
    time::Duration,
};

use blockfrost_openapi::models::asset_metadata::AssetMetadata;
use dolos_core::{cache::Cost, CacheEntry, CacheError, CacheNamespace, CacheStore};
use opentelemetry::{
    global,
    metrics::{Counter, Meter},
    KeyValue,
};
use reqwest::StatusCode;
use serde::Deserialize;
use tokio::time::Instant;

/// How long an answer is served before the registry is asked again. "Not
/// registered" is an answer, so a unit registered after it was asked for
/// shows its entry once this has passed.
const TTL: Duration = Duration::from_secs(60 * 60);

/// How long a unit whose request failed is not asked for again.
const FAILURE_TTL: Duration = Duration::from_secs(60);

/// What an entry costs per byte of its key and value. An entry stands for a
/// request to another host and is in no other tier: evicted, it costs that
/// request again, where the other namespaces' entries come back from disk. An
/// unregistered unit's entry, about 100 bytes, counts about 100,000, the sums
/// a `totals` entry must have read to be kept.
///
/// The memory tier makes room only from entries that cost less per byte, then
/// from the least recently used among equals. Every entry here costs the same
/// per byte, so a full tier makes room for a new answer from the least
/// recently used ones, whether they say "not registered" or hold metadata.
const COST_PER_BYTE: Cost = 1_000;

/// How many registry requests the whole process runs at a time, whichever
/// requests asked for them. Every one goes to the same host, so this bounds
/// the load the node puts on it. Cache hits never wait on it.
pub const MAX_CONCURRENT_FETCHES: usize = 16;

/// How many registry requests the whole process keeps under way, those
/// waiting to run included. A request outlives the response that started it,
/// so it fills the cache for the next one. A miss past this bound is asked
/// within its own response instead, under [`MAX_CONCURRENT_FETCHES`] still.
pub const MAX_PENDING_FETCHES: usize = 4 * MAX_CONCURRENT_FETCHES;

/// The registry's answers, keyed by unit: the JSON of the metadata, or `null`
/// for a unit the registry holds no entry for. Kept in memory only.
pub const TOKEN_REGISTRY: CacheNamespace = CacheNamespace::tip_scoped("token-registry", 1, TTL)
    .with_fill_limits(MAX_CONCURRENT_FETCHES, MAX_PENDING_FETCHES)
    .reporting_its_fill_failures();

/// The units whose last request failed. Kept in memory only.
pub const TOKEN_REGISTRY_FAILURES: CacheNamespace =
    CacheNamespace::tip_scoped("token-registry-failures", 1, FAILURE_TTL);

/// Registers the namespaces this module keeps. Without [`TOKEN_REGISTRY`] the
/// registry is asked on every request; without [`TOKEN_REGISTRY_FAILURES`] a
/// unit it fails on is asked for again on every request.
pub fn register<C: CacheStore>(cache: &C) -> Result<(), CacheError> {
    cache.register(TOKEN_REGISTRY)?;
    cache.register(TOKEN_REGISTRY_FAILURES)
}

/// The registry's base URL as the configuration names it: without the slashes
/// it ends in, which would start the request path with two, and none when
/// there is nothing left to ask.
pub fn base_url(configured: Option<&str>) -> Option<String> {
    let url = configured?.trim_end_matches('/');

    (!url.is_empty()).then(|| url.to_string())
}

/// The time limit for one registry request, and for one lookup: a lookup's
/// wait for its turn among the requests under way counts too, so a registry
/// that hangs holds no response longer than one request takes. The client
/// applies this limit. Each request also applies it, so the limit holds even
/// if the client falls back to the default and loses its own limit.
const TIMEOUT: Duration = Duration::from_secs(10);

/// The HTTP client that every registry request shares. `reqwest::Client`
/// holds an internal connection pool, so one instance reuses DNS and TLS across
/// the many concurrent lookups that `/addresses/{address}/extended` starts.
///
/// `get_or_init` builds the client one time. Two concurrent calls do not
/// build two clients. The builder fails only when the TLS backend does not
/// start. In that case, this function uses the default client. As a result,
/// the caller gets a client and does not handle a `Result`. The default
/// client has no time limit, so each request applies [`TIMEOUT`] on its own.
fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();

    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(TIMEOUT)
            .user_agent("Dolos MiniBF")
            .build()
            .unwrap_or_default()
    })
}

#[derive(Debug, Deserialize)]
struct Value<T> {
    value: T,
}

/// A registry entry, as `/metadata/{unit}` serves it.
#[derive(Debug, Deserialize)]
struct Entry {
    name: Option<Value<String>>,
    description: Option<Value<String>>,
    ticker: Option<Value<String>>,
    url: Option<Value<String>>,
    logo: Option<Value<String>>,
    decimals: Option<Value<i32>>,
}

impl Entry {
    /// The entry as Blockfrost serves it, which needs a name and a
    /// description: without either, the unit has no metadata.
    fn into_metadata(self) -> Option<AssetMetadata> {
        Some(AssetMetadata {
            name: self.name?.value,
            description: self.description?.value,
            ticker: self.ticker.map(|x| x.value),
            url: self.url.map(|x| x.value),
            logo: self.logo.map(|x| x.value),
            decimals: self.decimals.map(|x| x.value),
        })
    }
}

/// How often a failure of one kind is logged. A registry that is down fails
/// every unit asked for, so one line per failure would flood the log; the
/// next line logged for the kind says how many it left out.
const LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Why a registry request gave a unit no metadata: the `kind` of its log line
/// and of the failures counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// No answer was read: connect, DNS, TLS, the body, or [`TIMEOUT`].
    Send,
    /// A status that says nothing about the unit.
    Status,
    /// A 200 whose body is no entry.
    Parse,
    /// An entry without the name or the description Blockfrost needs. It is
    /// kept as "not registered", which is how Blockfrost serves it.
    Incomplete,
}

impl Kind {
    const COUNT: usize = 4;

    fn label(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Status => "status",
            Self::Parse => "parse",
            Self::Incomplete => "incomplete",
        }
    }
}

/// A registry request that gave a unit no metadata, with the status the
/// registry answered, when it answered one.
#[derive(Debug)]
struct Failure {
    kind: Kind,
    status: Option<StatusCode>,
    error: String,
}

impl Failure {
    fn new(kind: Kind, status: Option<StatusCode>, error: impl ToString) -> Self {
        Self {
            kind,
            status,
            error: error.to_string(),
        }
    }

    /// A failure whose `error` holds `error`'s message and each cause under
    /// it that the message does not already hold: reqwest's own message
    /// leaves out why a request was not sent.
    fn caused(kind: Kind, status: Option<StatusCode>, error: &dyn std::error::Error) -> Self {
        let mut text = error.to_string();
        let mut cause = error.source();

        while let Some(source) = cause {
            let message = source.to_string();

            if !text.contains(&message) {
                text = format!("{text}: {message}");
            }

            cause = source.source();
        }

        Self::new(kind, status, text)
    }
}

/// When a kind was last logged, and how many of its failures were not since.
#[derive(Debug, Clone, Copy, Default)]
struct Logged {
    last: Option<Instant>,
    left_out: u64,
}

/// The counters and the log of the registry requests: answered, and failed by
/// kind, labelled with the MiniBF `surface`.
struct Reports {
    answered: Counter<u64>,
    failed: Counter<u64>,
    logged: Mutex<[Logged; Kind::COUNT]>,
}

impl Reports {
    /// The reports on the global MiniBF meter.
    fn global() -> &'static Self {
        static REPORTS: OnceLock<Reports> = OnceLock::new();

        REPORTS.get_or_init(|| Self::with_meter(&global::meter(crate::metrics::METER)))
    }

    fn with_meter(meter: &Meter) -> Self {
        Self {
            answered: meter
                .u64_counter("dolos.minibf.token_registry.answered")
                .with_unit("{request}")
                .build(),
            failed: meter
                .u64_counter("dolos.minibf.token_registry.failed")
                .with_unit("{request}")
                .build(),
            logged: Mutex::default(),
        }
    }

    fn surface() -> KeyValue {
        KeyValue::new(dolos_core::telemetry::SURFACE, crate::metrics::SURFACE)
    }

    fn answered(&self) {
        self.answered.add(1, &[Self::surface()]);
    }

    fn failed(&self, unit: &str, failure: &Failure) {
        let kind = failure.kind.label();
        self.failed
            .add(1, &[Self::surface(), KeyValue::new("kind", kind)]);

        if let Some(left_out) = self.turn_to_log(failure.kind, Instant::now()) {
            tracing::warn!(
                kind,
                status = failure.status.map(|status| status.as_u16()),
                unit,
                error = %failure.error,
                left_out,
                "token registry request failed"
            );
        }
    }

    /// Whether a failure of `kind` at `now` is logged, and if so how many of
    /// the kind were left out since the last line.
    fn turn_to_log(&self, kind: Kind, now: Instant) -> Option<u64> {
        let mut logged = self.logged.lock().unwrap_or_else(PoisonError::into_inner);
        let logged = &mut logged[kind as usize];

        match logged.last {
            Some(last) if now.duration_since(last) < LOG_INTERVAL => {
                logged.left_out += 1;
                None
            }
            _ => {
                logged.last = Some(now);
                Some(std::mem::take(&mut logged.left_out))
            }
        }
    }
}

/// A registry request that gave no answer to keep: it failed, or the registry
/// answered a status that says nothing about the unit, or a body that does
/// not parse.
#[derive(Debug)]
struct Unanswered(String);

impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "token registry: {}", self.0)
    }
}

impl std::error::Error for Unanswered {}

/// The entry the registry at `url` holds for `unit`: `None` for a unit it
/// holds no entry for.
async fn request(url: &str, unit: &str) -> Result<Option<Entry>, Failure> {
    let res = client()
        .get(format!("{url}/metadata/{unit}"))
        .timeout(TIMEOUT)
        .send()
        .await
        .map_err(|error| Failure::caused(Kind::Send, None, &error))?;

    match res.status() {
        StatusCode::OK => {}
        // tokens.cardano.org answers 204 for a unit without an entry, the
        // testnet registry 404
        StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => return Ok(None),
        status => {
            let error = format!("answered {status}");
            return Err(Failure::new(Kind::Status, Some(status), error));
        }
    }

    let body = res
        .bytes()
        .await
        .map_err(|error| Failure::caused(Kind::Send, Some(StatusCode::OK), &error))?;

    serde_json::from_slice(&body)
        .map(Some)
        .map_err(|error| Failure::new(Kind::Parse, Some(StatusCode::OK), error))
}

/// Asks the registry at `url` for `unit`'s metadata, `None` for a unit
/// without any, and counts and logs the request on `reports`.
async fn fetch(
    url: &str,
    unit: &str,
    reports: &Reports,
) -> Result<Option<AssetMetadata>, Unanswered> {
    let failure = match request(url, unit).await {
        Ok(None) => {
            reports.answered();
            return Ok(None);
        }
        Ok(Some(entry)) => match entry.into_metadata() {
            Some(metadata) => {
                reports.answered();
                return Ok(Some(metadata));
            }
            None => Failure::new(
                Kind::Incomplete,
                Some(StatusCode::OK),
                "the entry has no name or no description",
            ),
        },
        Err(failure) => failure,
    };

    reports.failed(unit, &failure);

    match failure.kind {
        Kind::Incomplete => Ok(None),
        _ => Err(Unanswered(failure.error)),
    }
}

/// `unit`'s entry holding `value`, at [`COST_PER_BYTE`].
pub(crate) fn costed(unit: &str, value: Vec<u8>) -> CacheEntry {
    let size = (unit.len() + value.len()) as Cost;

    CacheEntry::new(value, size.saturating_mul(COST_PER_BYTE))
}

/// The fill of `unit`'s entry: what the registry at `url` answers, encoded. It
/// is the one place a request is made, so a failure is kept here, once per
/// request, and only when the registry was asked and gave no answer. It is
/// kept before the fill ends, so the lookup after it does not ask again.
async fn fill<C: CacheStore>(
    cache: C,
    url: String,
    unit: String,
    reports: &'static Reports,
) -> Result<CacheEntry, Unanswered> {
    // the fill runs once it has its turn among the requests under way, and
    // the unit's request may have failed while it waited
    if cache
        .get(TOKEN_REGISTRY_FAILURES.name, unit.as_bytes())
        .is_some()
    {
        return Err(Unanswered("its last request failed".to_string()));
    }

    let metadata = match fetch(&url, &unit, reports).await {
        Ok(metadata) => metadata,
        Err(error) => {
            keep_failure(&cache, &unit).await;
            return Err(error);
        }
    };

    let value = serde_json::to_vec(&metadata).map_err(|error| Unanswered(error.to_string()))?;

    Ok(costed(&unit, value))
}

/// Keeps `unit` from being asked for again for [`FAILURE_TTL`]. The entry is
/// in memory when this returns: it is written in the caller's task, outside
/// the query limiter, which a busy node would hold a background write behind.
async fn keep_failure<C: CacheStore>(cache: &C, unit: &str) {
    let entry = costed(unit, Vec::new());
    let failure = async move { Ok::<_, Infallible>(entry) };
    let kept = cache
        .fill_inline(TOKEN_REGISTRY_FAILURES.name, unit.as_bytes(), failure)
        .await;

    if let Err(error) = kept {
        tracing::warn!(unit, %error, "cannot keep token registry failure");
    }
}

/// The metadata a cached answer holds. One that does not decode is removed,
/// so the next lookup asks again.
fn decoded<C: CacheStore>(cache: &C, unit: &str, value: &[u8]) -> Option<AssetMetadata> {
    serde_json::from_slice(value).unwrap_or_else(|error| {
        tracing::warn!(unit, %error, "dropping a token registry entry that does not decode");

        if let Err(error) = cache.remove(TOKEN_REGISTRY.name, unit.as_bytes()) {
            tracing::warn!(unit, %error, "cannot remove token registry entry");
        }

        None
    })
}

/// `unit`'s entry in the registry at `url`: from the cache, else asked for
/// and kept. A lookup waits at most [`TIMEOUT`] and then gets no metadata,
/// while the request goes on and fills the cache for the next one. A unit
/// whose last request failed is not asked for until [`FAILURE_TTL`] has
/// passed, and gets its older answer meanwhile, if the cache holds one.
pub async fn metadata<C: CacheStore>(cache: &C, url: &str, unit: &str) -> Option<AssetMetadata> {
    lookup(cache, url, unit, TIMEOUT, Reports::global()).await
}

/// [`metadata`], waiting at most `patience` for the answer, a lookup that
/// joins a request and then asks within its own response included. Its
/// requests are counted and logged on `reports`.
async fn lookup<C: CacheStore>(
    cache: &C,
    url: &str,
    unit: &str,
    patience: Duration,
    reports: &'static Reports,
) -> Option<AssetMetadata> {
    let deadline = Instant::now() + patience;
    let key = unit.as_bytes();

    // neither namespace is on disk, so these reads do not block
    if cache.get(TOKEN_REGISTRY_FAILURES.name, key).is_some() {
        let value = cache.peek(TOKEN_REGISTRY.name, key)?;
        return decoded(cache, unit, &value);
    }

    // the request runs on a task of its own, shared by every lookup of the
    // unit: a lookup that gives up or goes away leaves it running
    let fill = fill(cache.clone(), url.to_string(), unit.to_string(), reports);
    let asked = cache.get_or_fill_async(TOKEN_REGISTRY.name, key, fill);

    match tokio::time::timeout_at(deadline, asked).await {
        Ok(Ok(value)) => decoded(cache, unit, &value),
        Ok(Err(CacheError::Overloaded)) => asked_inline(cache, url, unit, deadline, reports).await,
        Ok(Err(CacheError::UnknownNamespace(_))) => fetch(url, unit, reports).await.ok().flatten(),
        Ok(Err(error)) => unanswered(unit, &error),
        Err(_) => None,
    }
}

/// The answer for a unit past [`MAX_PENDING_FETCHES`]: the response needs
/// it, so it asks within its own task, under the same bound on requests at
/// once, and the request stops with the response. The lookups of the unit
/// meanwhile share the request, and one of them asks in its place when the
/// response goes away. It waits until the lookup's `deadline`.
async fn asked_inline<C: CacheStore>(
    cache: &C,
    url: &str,
    unit: &str,
    deadline: Instant,
    reports: &'static Reports,
) -> Option<AssetMetadata> {
    let fill = fill(cache.clone(), url.to_string(), unit.to_string(), reports);
    let filling = cache.fill_inline(TOKEN_REGISTRY.name, unit.as_bytes(), fill);

    match tokio::time::timeout_at(deadline, filling).await {
        Ok(Ok(value)) => decoded(cache, unit, &value),
        Ok(Err(error)) => unanswered(unit, &error),
        Err(_) => None,
    }
}

/// No metadata for `unit`, logging what the cache did not: it logs a failed
/// fill, and nothing else.
fn unanswered(unit: &str, error: &CacheError) -> Option<AssetMetadata> {
    if error.downcast_fill::<Unanswered>().is_none() {
        tracing::warn!(unit, %error, "token registry lookup failed");
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::Path, routing::get, Router};
    use dolos_core::{config::CacheConfig, QueryLimiter, TieredCache};
    use dolos_testing::metrics::MetricsRecorder;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    };
    use tokio::{sync::Semaphore, task::JoinHandle};

    /// [`metadata`], waiting at most `patience`, counted on the global
    /// reports.
    async fn metadata_within<C: CacheStore>(
        cache: &C,
        url: &str,
        unit: &str,
        patience: Duration,
    ) -> Option<AssetMetadata> {
        lookup(cache, url, unit, patience, Reports::global()).await
    }

    /// A unit with an entry and a unit without one.
    const REGISTERED: &str = "7c7c7c7c";
    const UNREGISTERED: &str = "0000";

    /// A unit the registry answers 404 for, as the testnet registry does.
    const UNLISTED: &str = "1111";

    /// A unit the registry answers 200 for, with a page that is no entry.
    const GARBLED: &str = "garbled";

    /// The name that makes the registry fail on [`REGISTERED`].
    const FAILING: &str = "fail";

    /// The turns of a registry that holds no request.
    const OPEN: usize = 1 << 20;

    /// A memory cache that keeps answers under `namespace` and failures
    /// under [`TOKEN_REGISTRY_FAILURES`].
    fn memory_cache(namespace: CacheNamespace) -> impl CacheStore {
        let cache = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());
        cache.register(namespace).unwrap();
        cache.register(TOKEN_REGISTRY_FAILURES).unwrap();
        cache
    }

    /// Waits until the cache keeps `unit`'s failure, which it does on a task
    /// of its own.
    async fn failure_kept(cache: &impl CacheStore, unit: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);

        while cache
            .get(TOKEN_REGISTRY_FAILURES.name, unit.as_bytes())
            .is_none()
        {
            assert!(Instant::now() < deadline, "the failure of {unit} not kept");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The URL of a host that refuses connections.
    async fn refusing() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

        format!("http://{}", listener.local_addr().unwrap())
    }

    fn entry(name: &str) -> serde_json::Value {
        serde_json::json!({
            "subject": REGISTERED,
            "name": { "value": name, "sequenceNumber": 0, "signatures": [] },
            "description": { "value": "a registered token" },
            "ticker": { "value": "REG" },
            "decimals": { "value": 4 },
        })
    }

    fn metadata_named(name: &str) -> AssetMetadata {
        AssetMetadata {
            name: name.to_string(),
            description: "a registered token".to_string(),
            ticker: Some("REG".to_string()),
            url: None,
            logo: None,
            decimals: Some(4),
        }
    }

    /// A registry that answers [`REGISTERED`] with the entry named `name`, or
    /// 502 while that is [`FAILING`], [`UNREGISTERED`] with 204, [`UNLISTED`]
    /// with 404, [`GARBLED`] with a page, `undescribed` with an entry that has
    /// no description, and any other unit with 500. It records the units it
    /// is asked for, and a closed one holds each request until it opens.
    struct Registry {
        url: String,
        name: Arc<Mutex<String>>,
        asked: Arc<Mutex<Vec<String>>>,
        gate: Arc<Semaphore>,
        server: JoinHandle<()>,
    }

    impl Registry {
        async fn start(name: &str) -> Self {
            Self::serve(name, OPEN).await
        }

        async fn closed(name: &str) -> Self {
            Self::serve(name, 0).await
        }

        async fn serve(name: &str, turns: usize) -> Self {
            let name = Arc::new(Mutex::new(name.to_string()));
            let asked: Arc<Mutex<Vec<String>>> = Default::default();
            let gate = Arc::new(Semaphore::new(turns));

            let router = Router::new().route(
                "/metadata/{unit}",
                get({
                    let (name, asked, gate) = (name.clone(), asked.clone(), gate.clone());

                    move |Path(unit): Path<String>| {
                        let (name, asked, gate) = (name.clone(), asked.clone(), gate.clone());

                        async move {
                            asked.lock().unwrap().push(unit.clone());
                            let _turn = gate.acquire().await.unwrap();
                            let name = name.lock().unwrap().clone();

                            match unit.as_str() {
                                REGISTERED if name == FAILING => {
                                    (StatusCode::BAD_GATEWAY, String::new())
                                }
                                REGISTERED => (StatusCode::OK, entry(&name).to_string()),
                                UNREGISTERED => (StatusCode::NO_CONTENT, String::new()),
                                UNLISTED => (StatusCode::NOT_FOUND, String::new()),
                                GARBLED => (StatusCode::OK, "<html>Bad Gateway</html>".to_string()),
                                "undescribed" => (
                                    StatusCode::OK,
                                    serde_json::json!({ "name": { "value": "x" } }).to_string(),
                                ),
                                _ => (StatusCode::INTERNAL_SERVER_ERROR, String::new()),
                            }
                        }
                    }
                }),
            );

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

            Self {
                url,
                name,
                asked,
                gate,
                server,
            }
        }

        fn answer(&self, name: &str) {
            *self.name.lock().unwrap() = name.to_string();
        }

        fn open(&self) {
            self.gate.add_permits(OPEN);
        }

        /// Waits until the registry has been asked `n` times.
        async fn wait_for_asked(&self, n: usize) {
            let deadline = Instant::now() + Duration::from_secs(10);

            while self.asked_in_all() < n {
                assert!(Instant::now() < deadline, "asked {}", self.asked_in_all());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn asked_in_all(&self) -> usize {
            self.asked.lock().unwrap().len()
        }

        fn asked(&self, unit: &str) -> usize {
            self.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|x| *x == unit)
                .count()
        }
    }

    impl Drop for Registry {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    #[tokio::test]
    async fn an_entry_is_asked_for_once() {
        let registry = Registry::start("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        for _ in 0..3 {
            let found = metadata(&cache, &registry.url, REGISTERED).await;
            assert_eq!(found, Some(metadata_named("first")));
        }

        assert_eq!(registry.asked(REGISTERED), 1);
    }

    /// 204, 404, and an entry Blockfrost could not serve, are answers: the
    /// unit has no metadata, "not registered" is kept for it rather than a
    /// failure, and the registry is not asked again.
    #[tokio::test]
    async fn not_registered_is_kept_too() {
        let registry = Registry::start("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        for unit in [UNREGISTERED, UNLISTED, "undescribed"] {
            for _ in 0..3 {
                assert_eq!(metadata(&cache, &registry.url, unit).await, None);
            }

            assert_eq!(registry.asked(unit), 1, "{unit}");

            let kept = cache.get(TOKEN_REGISTRY.name, unit.as_bytes());
            assert_eq!(kept.as_deref(), Some(&b"null"[..]), "{unit}");

            let failed = cache.get(TOKEN_REGISTRY_FAILURES.name, unit.as_bytes());
            assert_eq!(failed, None, "{unit}");
        }
    }

    /// A 200 whose body is no entry, such as an error page, is no answer:
    /// nothing is kept as the unit's entry, and its failure is.
    #[tokio::test]
    async fn a_body_that_does_not_parse_is_no_answer() {
        let registry = Registry::start("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        for _ in 0..3 {
            assert_eq!(metadata(&cache, &registry.url, GARBLED).await, None);
        }

        assert_eq!(registry.asked(GARBLED), 1);
        assert_eq!(cache.get(TOKEN_REGISTRY.name, GARBLED.as_bytes()), None);

        let failed = cache.get(TOKEN_REGISTRY_FAILURES.name, GARBLED.as_bytes());
        assert!(failed.is_some());
    }

    /// A failed request is no answer: the unit has no metadata for now and
    /// nothing is kept as its entry. It is not asked for again for a while.
    #[tokio::test]
    async fn a_failure_is_no_answer_and_is_not_asked_again_at_once() {
        let registry = Registry::start("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        assert_eq!(metadata(&cache, &registry.url, "elsewhere").await, None);
        failure_kept(&cache, "elsewhere").await;

        for _ in 0..3 {
            assert_eq!(metadata(&cache, &registry.url, "elsewhere").await, None);
        }

        assert_eq!(registry.asked("elsewhere"), 1);
        assert_eq!(cache.get(TOKEN_REGISTRY.name, b"elsewhere"), None);

        let refusing = refusing().await;
        assert_eq!(metadata(&cache, &refusing, REGISTERED).await, None);
        assert_eq!(cache.get(TOKEN_REGISTRY.name, REGISTERED.as_bytes()), None);

        // the unit answers once its failure is no longer kept
        failure_kept(&cache, REGISTERED).await;
        assert_eq!(metadata(&cache, &registry.url, REGISTERED).await, None);
        cache
            .remove(TOKEN_REGISTRY_FAILURES.name, REGISTERED.as_bytes())
            .unwrap();

        let found = metadata(&cache, &registry.url, REGISTERED).await;
        assert_eq!(found, Some(metadata_named("first")));
    }

    /// A failure is kept before the lookup that met it returns, so the next
    /// lookup, right after it, does not ask again. The query limiter is busy
    /// throughout, as on a node serving heavy reads: a failure written behind
    /// it would not be there yet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failure_is_kept_before_its_lookup_returns() {
        let registry = Registry::start("first").await;
        let limiter = QueryLimiter::new(1);
        let cache = TieredCache::memory(&CacheConfig::default(), limiter.clone());
        register(&cache).unwrap();

        let (open, gate) = std::sync::mpsc::channel::<()>();
        let (started, running) = tokio::sync::oneshot::channel();
        let holder = tokio::spawn({
            let limiter = limiter.clone();

            async move {
                limiter
                    .run_blocking(move || {
                        let _ = started.send(());
                        let _ = gate.recv();
                    })
                    .await
            }
        });

        running.await.unwrap();

        for _ in 0..2 {
            assert_eq!(metadata(&cache, &registry.url, "elsewhere").await, None);
        }

        assert_eq!(registry.asked("elsewhere"), 1);

        open.send(()).unwrap();
        holder.await.unwrap().unwrap();
    }

    /// A failure is kept when the lookup that asked is gone before its
    /// request fails: the registry holds the request, the lookup is dropped,
    /// and only then does the registry answer 502.
    #[tokio::test]
    async fn a_failure_is_kept_after_its_lookup_is_gone() {
        let gate = Arc::new(Semaphore::new(0));
        let asked = Arc::new(AtomicUsize::new(0));

        let router = Router::new().route(
            "/metadata/{unit}",
            get({
                let (gate, asked) = (gate.clone(), asked.clone());

                move || {
                    let (gate, asked) = (gate.clone(), asked.clone());

                    async move {
                        asked.fetch_add(1, Ordering::SeqCst);
                        let _permit = gate.acquire().await.unwrap();

                        StatusCode::BAD_GATEWAY
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let cache = memory_cache(TOKEN_REGISTRY);

        let lookup = tokio::spawn({
            let (cache, url) = (cache.clone(), url.clone());

            async move { metadata(&cache, &url, REGISTERED).await }
        });

        let deadline = Instant::now() + Duration::from_secs(10);
        while asked.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the registry was not asked");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        lookup.abort();
        assert!(lookup.await.unwrap_err().is_cancelled());

        gate.add_permits(1);
        failure_kept(&cache, REGISTERED).await;

        assert_eq!(metadata(&cache, &url, REGISTERED).await, None);
        assert_eq!(asked.load(Ordering::SeqCst), 1);

        server.abort();
    }

    /// A request that waited for its turn while the unit's last request
    /// failed is not made: the failure is checked again once the turn comes.
    /// The registry holds the requests that keep every turn taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_unit_that_failed_while_its_request_waited_is_not_asked() {
        let registry = Registry::closed("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        let crawl: Vec<_> = (0..MAX_CONCURRENT_FETCHES)
            .map(|i| {
                let (cache, url) = (cache.clone(), registry.url.clone());

                tokio::spawn(async move { metadata(&cache, &url, &format!("c{i:03x}")).await })
            })
            .collect();

        registry.wait_for_asked(MAX_CONCURRENT_FETCHES).await;

        let lookup = tokio::spawn({
            let (cache, url) = (cache.clone(), registry.url.clone());

            async move { metadata(&cache, &url, REGISTERED).await }
        });

        // the lookup waits for its turn, and the unit fails meanwhile
        tokio::time::sleep(Duration::from_millis(50)).await;
        keep_failure(&cache, REGISTERED).await;
        registry.open();

        assert_eq!(lookup.await.unwrap(), None);
        assert_eq!(registry.asked(REGISTERED), 0);

        for lookup in crawl {
            assert_eq!(lookup.await.unwrap(), None);
        }
    }

    /// Once the time a failure is kept for has passed, the unit is asked for
    /// again.
    #[tokio::test]
    async fn a_failed_unit_is_asked_for_again_later() {
        let registry = Registry::start("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);
        let passed = CacheNamespace::tip_scoped(TOKEN_REGISTRY_FAILURES.name, 1, Duration::ZERO);
        cache.register(passed).unwrap();

        for _ in 0..3 {
            assert_eq!(metadata(&cache, &registry.url, "elsewhere").await, None);
        }

        assert_eq!(registry.asked("elsewhere"), 3);
    }

    /// A lookup gives up after its patience, whatever the requests ahead of
    /// it take, and keeps no failure: the registry gave no answer yet, and a
    /// unit past the bound on requests under way was never asked for. The
    /// registry accepts connections and never answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lookup_waits_no_longer_than_its_patience() {
        const UNITS: usize = MAX_PENDING_FETCHES + 36;
        const PATIENCE: Duration = Duration::from_millis(300);

        let accepted = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());

        let registry = tokio::spawn({
            let accepted = accepted.clone();

            async move {
                let mut held = vec![];

                while let Ok((stream, _)) = listener.accept().await {
                    accepted.fetch_add(1, Ordering::SeqCst);
                    held.push(stream);
                }
            }
        });

        let cache = memory_cache(TOKEN_REGISTRY);
        let started = Instant::now();

        let lookups: Vec<_> = (0..UNITS)
            .map(|i| {
                let (cache, url) = (cache.clone(), url.clone());

                tokio::spawn(async move {
                    metadata_within(&cache, &url, &format!("{i:04x}"), PATIENCE).await
                })
            })
            .collect();

        for lookup in lookups {
            assert_eq!(lookup.await.unwrap(), None);
        }

        // far less than the one request the registry is holding takes
        assert!(started.elapsed() < TIMEOUT / 2, "{:?}", started.elapsed());

        // a lookup past the bound on requests under way gives its turn up
        // with its patience, and a request that was waiting takes it
        let asked = accepted.load(Ordering::SeqCst);
        assert!(asked <= 2 * MAX_CONCURRENT_FETCHES, "{asked}");

        for i in 0..UNITS {
            let unit = format!("{i:04x}");
            let kept = cache.get(TOKEN_REGISTRY_FAILURES.name, unit.as_bytes());
            assert_eq!(kept, None, "{unit}");
        }

        // so the next lookup waits for the registry again
        let last = format!("{:04x}", UNITS - 1);
        let again = Instant::now();
        assert_eq!(metadata_within(&cache, &url, &last, PATIENCE).await, None);
        assert!(again.elapsed() >= PATIENCE, "{:?}", again.elapsed());

        registry.abort();
    }

    /// Lookups of one unit share one request, and a lookup that gives up
    /// leaves nothing behind: no task keeps waiting for the request in its
    /// place. The registry holds the request until the lookups are gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lookup_that_gives_up_leaves_nothing_behind() {
        const LOOKUPS: usize = 100;
        const PATIENCE: Duration = Duration::from_millis(50);

        let gate = Arc::new(Semaphore::new(0));
        let asked = Arc::new(AtomicUsize::new(0));

        let router = Router::new().route(
            "/metadata/{unit}",
            get({
                let (gate, asked) = (gate.clone(), asked.clone());

                move || {
                    let (gate, asked) = (gate.clone(), asked.clone());

                    async move {
                        asked.fetch_add(1, Ordering::SeqCst);
                        let _permit = gate.acquire().await.unwrap();

                        (StatusCode::OK, entry("first").to_string())
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let cache = memory_cache(TOKEN_REGISTRY);

        let tasks = tokio::runtime::Handle::current().metrics();
        let before = tasks.num_alive_tasks();

        let lookups: Vec<_> = (0..LOOKUPS)
            .map(|_| {
                let (cache, url) = (cache.clone(), url.clone());

                tokio::spawn(
                    async move { metadata_within(&cache, &url, REGISTERED, PATIENCE).await },
                )
            })
            .collect();

        for lookup in lookups {
            assert_eq!(lookup.await.unwrap(), None);
        }

        // what is left is the request: its fill, and a connection task on
        // each side of it
        let deadline = Instant::now() + Duration::from_secs(10);

        loop {
            let left = tasks.num_alive_tasks().saturating_sub(before);

            if left <= 4 {
                break;
            }

            assert!(Instant::now() < deadline, "{left} tasks left");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        gate.add_permits(1);

        while cache
            .get(TOKEN_REGISTRY.name, REGISTERED.as_bytes())
            .is_none()
        {
            assert!(Instant::now() < deadline, "the answer was not kept");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        let found = metadata(&cache, &url, REGISTERED).await;
        assert_eq!(found, Some(metadata_named("first")));
        assert_eq!(asked.load(Ordering::SeqCst), 1);

        server.abort();
    }

    /// An answer is kept in a memory tier that entries with a cost of their
    /// own fill, as `assets` entries do on a node that serves assets.
    #[tokio::test]
    async fn an_answer_is_kept_in_a_full_memory_tier() {
        const FILLER: CacheNamespace =
            CacheNamespace::tip_scoped("filler", 1, Duration::from_secs(3600));

        let config = CacheConfig {
            memory_mb: 1,
            ..CacheConfig::default()
        };

        let cache = TieredCache::memory(&config, QueryLimiter::default());
        cache.register(TOKEN_REGISTRY).unwrap();
        cache.register(TOKEN_REGISTRY_FAILURES).unwrap();
        cache.register(FILLER).unwrap();

        // more than the tier holds, a kibibyte each with its key, so that
        // they leave no room: each costs a hundredth per byte
        for i in 0..1100u16 {
            cache
                .get_or_fill(FILLER.name, &i.to_be_bytes(), || {
                    Ok::<_, Infallible>(CacheEntry::new(vec![0; 1022], 10))
                })
                .await
                .unwrap();
        }

        let held = cache.stats().unwrap();
        let filler = held.namespaces.iter().find(|x| x.name == FILLER.name);
        assert_eq!(filler.unwrap().memory.bytes, 1 << 20, "{held:?}");

        let registry = Registry::start("first").await;

        for unit in [REGISTERED, UNREGISTERED] {
            for _ in 0..3 {
                metadata(&cache, &registry.url, unit).await;
            }

            assert_eq!(registry.asked(unit), 1, "{unit}");
        }
    }

    /// An answer is kept in a memory tier that "not registered" answers fill:
    /// each is smaller than an entry with metadata, which must still find
    /// room among them. The units are spelt in 64 digits, as policy ids are.
    #[tokio::test]
    async fn an_answer_is_kept_in_a_tier_full_of_unregistered_units() {
        const NOT_REGISTERED: &[u8] = b"null";

        let config = CacheConfig {
            memory_mb: 1,
            ..CacheConfig::default()
        };

        let cache = TieredCache::memory(&config, QueryLimiter::default());
        cache.register(TOKEN_REGISTRY).unwrap();
        cache.register(TOKEN_REGISTRY_FAILURES).unwrap();

        // more than the tier holds, so the room they leave is less than one
        // of them takes
        let size = 64 + NOT_REGISTERED.len();

        for i in 0..(1 << 20) / size + 100 {
            let unit = format!("{i:064x}");

            cache
                .get_or_fill_async(TOKEN_REGISTRY.name, unit.clone().as_bytes(), async move {
                    Ok::<_, Infallible>(costed(&unit, NOT_REGISTERED.to_vec()))
                })
                .await
                .unwrap();
        }

        let held = cache.stats().unwrap();
        let answers = held
            .namespaces
            .iter()
            .find(|x| x.name == TOKEN_REGISTRY.name);
        let bytes = answers.unwrap().memory.bytes;
        assert!(bytes > (1 << 20) - size as u64, "{held:?}");

        let registry = Registry::start("first").await;

        for _ in 0..3 {
            let found = metadata(&cache, &registry.url, REGISTERED).await;
            assert_eq!(found, Some(metadata_named("first")));
        }

        assert_eq!(registry.asked(REGISTERED), 1);
    }

    /// An entry that does not decode is removed, and its unit asked for
    /// again.
    #[tokio::test]
    async fn an_entry_that_does_not_decode_is_dropped() {
        let registry = Registry::start("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);
        let key = REGISTERED.as_bytes();

        cache
            .get_or_fill_async(TOKEN_REGISTRY.name, key, async {
                Ok::<_, Infallible>(costed(REGISTERED, b"not json".to_vec()))
            })
            .await
            .unwrap();

        assert_eq!(metadata(&cache, &registry.url, REGISTERED).await, None);
        assert_eq!(cache.get(TOKEN_REGISTRY.name, key), None);
        assert_eq!(registry.asked(REGISTERED), 0);

        let found = metadata(&cache, &registry.url, REGISTERED).await;
        assert_eq!(found, Some(metadata_named("first")));
    }

    #[test]
    fn the_base_url_ends_in_no_slash_and_is_not_empty() {
        assert_eq!(base_url(None), None);
        assert_eq!(base_url(Some("")), None);
        assert_eq!(base_url(Some("/")), None);

        for configured in [
            "https://tokens.example.com",
            "https://tokens.example.com/",
            "https://tokens.example.com//",
        ] {
            let url = base_url(Some(configured));
            assert_eq!(url.as_deref(), Some("https://tokens.example.com"));
        }

        let nested = base_url(Some("https://example.com/registry/"));
        assert_eq!(nested.as_deref(), Some("https://example.com/registry"));
    }

    /// Past its time limit an answer is served while one request replaces
    /// it. A request that fails keeps it, and the unit is not asked for again
    /// for a while: every lookup gets the old answer meanwhile.
    #[tokio::test]
    async fn an_old_answer_is_served_until_a_new_one_arrives() {
        let registry = Registry::start("first").await;
        let stale = CacheNamespace::tip_scoped(TOKEN_REGISTRY.name, 1, Duration::ZERO)
            .with_fill_limits(MAX_CONCURRENT_FETCHES, MAX_PENDING_FETCHES);
        let cache = memory_cache(stale);

        let first = Some(metadata_named("first"));
        assert_eq!(metadata(&cache, &registry.url, REGISTERED).await, first);

        // the registry fails: the lookup that starts the refill gets the old
        // answer, and so does every lookup once the refill failed
        registry.answer(FAILING);
        assert_eq!(metadata(&cache, &registry.url, REGISTERED).await, first);
        failure_kept(&cache, REGISTERED).await;

        for _ in 0..3 {
            assert_eq!(metadata(&cache, &registry.url, REGISTERED).await, first);
        }

        assert_eq!(registry.asked(REGISTERED), 2);

        // the registry answers again, and the failure is no longer kept: the
        // lookup that starts the refill gets the old answer, a later one the
        // new
        registry.answer("second");
        cache
            .remove(TOKEN_REGISTRY_FAILURES.name, REGISTERED.as_bytes())
            .unwrap();

        let second = Some(metadata_named("second"));
        let deadline = Instant::now() + Duration::from_secs(10);

        loop {
            let found = metadata(&cache, &registry.url, REGISTERED).await;

            if found == second {
                break;
            }

            assert_eq!(found, first);
            assert!(Instant::now() < deadline, "the new answer never arrived");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Lookups of many units ask the registry at most
    /// [`MAX_CONCURRENT_FETCHES`] at a time, those past
    /// [`MAX_PENDING_FETCHES`] included, and each gets its answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_registry_is_asked_a_bounded_number_at_once() {
        const UNITS: usize = MAX_PENDING_FETCHES + 36;

        let gate = Arc::new(Semaphore::new(0));
        let (running, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));

        let router = Router::new().route(
            "/metadata/{unit}",
            get({
                let (gate, running, most) = (gate.clone(), running.clone(), most.clone());

                move || {
                    let (gate, running, most) = (gate.clone(), running.clone(), most.clone());

                    async move {
                        let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(now, Ordering::SeqCst);
                        let _permit = gate.acquire().await.unwrap();
                        running.fetch_sub(1, Ordering::SeqCst);

                        (StatusCode::OK, entry("first").to_string())
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let cache = memory_cache(TOKEN_REGISTRY);

        let lookups: Vec<_> = (0..UNITS)
            .map(|i| {
                let (cache, url) = (cache.clone(), url.clone());
                tokio::spawn(async move { metadata(&cache, &url, &format!("{i:04x}")).await })
            })
            .collect();

        let deadline = Instant::now() + Duration::from_secs(10);
        while running.load(Ordering::SeqCst) < MAX_CONCURRENT_FETCHES {
            assert!(Instant::now() < deadline, "{running:?}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        // room for any request past the bound to arrive
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(most.load(Ordering::SeqCst), MAX_CONCURRENT_FETCHES);

        gate.add_permits(UNITS);

        for lookup in lookups {
            assert_eq!(lookup.await.unwrap(), Some(metadata_named("first")));
        }

        server.abort();
        assert_eq!(most.load(Ordering::SeqCst), MAX_CONCURRENT_FETCHES);
    }

    /// No more than [`MAX_PENDING_FETCHES`] requests outlive the lookups
    /// that started them: a lookup past the bound asks within its own task,
    /// and its request goes away with it. The registry holds every request
    /// until the lookups are gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_requests_under_way_are_bounded() {
        const UNITS: usize = MAX_PENDING_FETCHES + 36;
        const PATIENCE: Duration = Duration::from_millis(300);

        let registry = Registry::closed("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        let lookups: Vec<_> = (0..UNITS)
            .map(|i| {
                let (cache, url) = (cache.clone(), registry.url.clone());

                tokio::spawn(async move {
                    metadata_within(&cache, &url, &format!("u{i:03x}"), PATIENCE).await
                })
            })
            .collect();

        for lookup in lookups {
            assert_eq!(lookup.await.unwrap(), None);
        }

        registry.open();
        registry.wait_for_asked(MAX_PENDING_FETCHES).await;

        // room for any other request to arrive
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(registry.asked_in_all(), MAX_PENDING_FETCHES);
    }

    /// Lookups of one unit past [`MAX_PENDING_FETCHES`] ask the registry
    /// once, whether it answers or fails, and each gets the answer. The
    /// registry holds every request until all the lookups wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lookups_of_one_unit_past_the_bound_ask_once() {
        const LOOKUPS: usize = 8;

        let registry = Registry::closed("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        // a crawl of other units keeps the bound full
        let crawl: Vec<_> = (0..MAX_PENDING_FETCHES)
            .map(|i| {
                let (cache, url) = (cache.clone(), registry.url.clone());

                tokio::spawn(async move { metadata(&cache, &url, &format!("c{i:03x}")).await })
            })
            .collect();

        registry.wait_for_asked(MAX_CONCURRENT_FETCHES).await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        let lookups: Vec<_> = [REGISTERED, "elsewhere"]
            .into_iter()
            .flat_map(|unit| std::iter::repeat_n(unit, LOOKUPS))
            .map(|unit| {
                let (cache, url) = (cache.clone(), registry.url.clone());

                tokio::spawn(async move { (unit, metadata(&cache, &url, unit).await) })
            })
            .collect();

        // room for every lookup to wait for its turn
        tokio::time::sleep(Duration::from_millis(100)).await;
        registry.open();

        for lookup in lookups {
            let (unit, found) = lookup.await.unwrap();
            let answer = (unit == REGISTERED).then(|| metadata_named("first"));
            assert_eq!(found, answer, "{unit}");
        }

        assert_eq!(registry.asked(REGISTERED), 1);
        assert_eq!(registry.asked("elsewhere"), 1);

        for lookup in crawl {
            assert_eq!(lookup.await.unwrap(), None);
        }
    }

    /// A lookup that joins a unit's request past [`MAX_PENDING_FETCHES`], and
    /// asks within its own response once the lookup that made that request
    /// goes away, still waits no longer than its patience in all. The
    /// registry never answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lookup_that_joins_and_then_asks_waits_one_patience() {
        const PATIENCE: Duration = Duration::from_millis(1_000);

        let registry = Registry::closed("first").await;
        let cache = memory_cache(TOKEN_REGISTRY);

        // a crawl of other units keeps the bound full
        let crawl: Vec<_> = (0..MAX_PENDING_FETCHES)
            .map(|i| {
                let (cache, url) = (cache.clone(), registry.url.clone());

                tokio::spawn(async move { metadata(&cache, &url, &format!("c{i:03x}")).await })
            })
            .collect();

        registry.wait_for_asked(MAX_CONCURRENT_FETCHES).await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        // past the bound, the first lookup asks within its own response
        let first = tokio::spawn({
            let (cache, url) = (cache.clone(), registry.url.clone());
            async move { metadata_within(&cache, &url, REGISTERED, PATIENCE).await }
        });

        tokio::time::sleep(PATIENCE / 2).await;

        // the joiner shares that request until the first lookup gives up, and
        // then asks within its own response
        let started = Instant::now();
        let joined = metadata_within(&cache, &registry.url, REGISTERED, PATIENCE).await;
        let waited = started.elapsed();

        assert_eq!(joined, None);
        assert_eq!(first.await.unwrap(), None);
        assert!(waited >= PATIENCE, "{waited:?}");
        assert!(waited < PATIENCE * 5 / 4, "{waited:?}");

        for lookup in crawl {
            lookup.abort();
        }
    }

    /// Without the namespace, the registry is asked on every lookup.
    #[tokio::test]
    async fn without_the_namespace_every_lookup_asks() {
        let registry = Registry::start("first").await;
        let cache = TieredCache::memory(&CacheConfig::default(), QueryLimiter::default());

        for _ in 0..2 {
            let found = metadata(&cache, &registry.url, REGISTERED).await;
            assert_eq!(found, Some(metadata_named("first")));
        }

        assert_eq!(registry.asked(REGISTERED), 2);
    }
    const ANSWERED: &str = "dolos.minibf.token_registry.answered";
    const FAILED: &str = "dolos.minibf.token_registry.failed";
    const LOGGED: &str = "token registry request failed";

    /// Reports on a meter of their own, so parallel tests share no counter
    /// and no log interval.
    fn reports(recorder: &MetricsRecorder) -> &'static Reports {
        let meter = recorder.meter(crate::metrics::METER);
        Box::leak(Box::new(Reports::with_meter(&meter)))
    }

    fn failed(kind: &str, n: u64) -> String {
        format!("{FAILED}{{kind={kind},surface=minibf}} {n}")
    }

    /// The WARN and more severe events logged on this thread while the guard
    /// lives, each as its fields.
    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<String>>>);

    struct Fields(String);

    impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.push_str(&format!("{}={value:?} ", field.name()));
        }
    }

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() <= tracing::Level::WARN
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() <= tracing::Level::WARN {
                let mut fields = Fields(String::new());
                event.record(&mut fields);
                self.0.lock().unwrap().push(fields.0);
            }
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// The warnings `lookups` logs on this thread, the cache's included.
    async fn warnings_of(lookups: impl std::future::Future<Output = ()>) -> Vec<String> {
        // A callsite caches its interest per process: with a second
        // dispatcher alive, every one asks the thread's subscriber instead.
        let _second = tracing::Dispatch::new(Warnings::default());
        let warnings = Warnings::default();
        let guard = tracing::subscriber::set_default(warnings.clone());

        lookups.await;
        drop(guard);

        let mut logged = warnings.0.lock().unwrap();
        std::mem::take(&mut *logged)
    }

    /// Each kind of failure adds one to its own count and logs one line that
    /// names the kind, the status when there is one, and the unit. The cache
    /// does not log the failures a second time.
    #[tokio::test(flavor = "current_thread")]
    async fn each_kind_of_failure_is_counted_and_logged_once() {
        let registry = Registry::start("first").await;
        let refused = refusing().await;
        let recorder = MetricsRecorder::default();
        let reports = reports(&recorder);
        let cache = memory_cache(TOKEN_REGISTRY);

        let warnings = warnings_of(async {
            for (url, unit) in [
                (refused.as_str(), REGISTERED),
                (registry.url.as_str(), "aa"),
                (registry.url.as_str(), GARBLED),
                (registry.url.as_str(), "undescribed"),
            ] {
                assert_eq!(lookup(&cache, url, unit, TIMEOUT, reports).await, None);
            }
        })
        .await;

        assert_eq!(
            recorder.points_of(FAILED),
            [
                failed("incomplete", 1),
                failed("parse", 1),
                failed("send", 1),
                failed("status", 1),
            ]
        );
        assert!(recorder.points_of(ANSWERED).is_empty());

        assert_eq!(warnings.len(), 4, "{warnings:#?}");
        for (warning, kind, status, unit) in [
            (&warnings[0], "send", None, REGISTERED),
            (&warnings[1], "status", Some(500), "aa"),
            (&warnings[2], "parse", Some(200), GARBLED),
            (&warnings[3], "incomplete", Some(200), "undescribed"),
        ] {
            assert!(warning.contains(LOGGED), "{warning}");
            assert!(warning.contains(&format!("kind=\"{kind}\"")), "{warning}");
            assert!(warning.contains(&format!("unit=\"{unit}\"")), "{warning}");
            assert!(warning.contains("left_out=0"), "{warning}");

            match status {
                Some(status) => assert!(warning.contains(&format!("status={status}")), "{warning}"),
                None => assert!(!warning.contains("status="), "{warning}"),
            }
        }

        // the send line says why the request was not sent, not only that
        // reqwest could not send it
        assert!(
            warnings[0].to_lowercase().contains("refused"),
            "{}",
            warnings[0]
        );
    }

    /// An entry, 204 and 404 are answers: each adds one to the answered
    /// count, none to the failures, and nothing is logged.
    #[tokio::test(flavor = "current_thread")]
    async fn an_answer_is_counted_and_not_logged() {
        let registry = Registry::start("first").await;
        let recorder = MetricsRecorder::default();
        let reports = reports(&recorder);
        let cache = memory_cache(TOKEN_REGISTRY);

        let warnings = warnings_of(async {
            for unit in [REGISTERED, UNREGISTERED, UNLISTED] {
                lookup(&cache, &registry.url, unit, TIMEOUT, reports).await;
            }

            // a cached answer asks nothing, so it counts nothing
            lookup(&cache, &registry.url, REGISTERED, TIMEOUT, reports).await;
        })
        .await;

        assert_eq!(
            recorder.points_of(ANSWERED),
            [format!("{ANSWERED}{{surface=minibf}} 3")]
        );
        assert!(recorder.points_of(FAILED).is_empty());
        assert!(warnings.is_empty(), "{warnings:#?}");
    }

    /// Failures of one kind past the first within the log interval are
    /// counted, not logged; another kind is logged meanwhile.
    #[tokio::test(flavor = "current_thread")]
    async fn repeats_of_a_kind_are_counted_and_not_logged() {
        let registry = Registry::start("first").await;
        let recorder = MetricsRecorder::default();
        let reports = reports(&recorder);
        let cache = memory_cache(TOKEN_REGISTRY);

        let warnings = warnings_of(async {
            // the registry answers 500 for every unit it does not know
            for unit in ["aa", "bb", "cc", GARBLED] {
                lookup(&cache, &registry.url, unit, TIMEOUT, reports).await;
            }
        })
        .await;

        assert_eq!(
            recorder.points_of(FAILED),
            [failed("parse", 1), failed("status", 3)]
        );
        assert_eq!(warnings.len(), 2, "{warnings:#?}");
        assert!(warnings[0].contains("kind=\"status\""), "{warnings:#?}");
        assert!(warnings[0].contains("unit=\"aa\""), "{warnings:#?}");
        assert!(warnings[1].contains("kind=\"parse\""), "{warnings:#?}");
    }

    /// Once the log interval has passed, the next failure of the kind is
    /// logged with the number left out since the last line.
    #[test]
    fn a_kind_is_logged_again_after_the_interval() {
        let reports = Reports::with_meter(&MetricsRecorder::default().meter("test"));
        let start = Instant::now();
        let within = start + LOG_INTERVAL - Duration::from_millis(1);

        assert_eq!(reports.turn_to_log(Kind::Send, start), Some(0));
        assert_eq!(reports.turn_to_log(Kind::Send, within), None);
        assert_eq!(reports.turn_to_log(Kind::Send, within), None);
        assert_eq!(reports.turn_to_log(Kind::Status, within), Some(0));
        assert_eq!(
            reports.turn_to_log(Kind::Send, start + LOG_INTERVAL),
            Some(2)
        );
        assert_eq!(reports.turn_to_log(Kind::Send, start + LOG_INTERVAL), None);
    }
}
