//! Off-chain metadata namespaces filled from the `cardano.anchors` archive.
//!
//! Each of `pool-offchain`, `drep-offchain` and `proposal-offchain` is one
//! instantiation of [`Offchain`], backed for a single `warm` run by a lazy
//! [`AnchorsSource`] that reads the latest snapshot at most once and caches
//! each verified `(kind, shard)` layer for the duration of the run.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Display,
    marker::PhantomData,
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Mutex, OnceLock},
};

use bytes::Bytes;
use dolos_cardano::{
    candidate_anchors, eras::load_era_summary, model::EpochState, networks::KnownNetwork,
    read_singleton, ActiveAnchors,
};
use dolos_core::{
    cache::{Cost, FillError},
    CacheEntry, CacheNamespace, Domain, StateStore as _,
};
use dolos_minibf::{
    check_body, AnchorKind, BodyRejected, DREP_OFFCHAIN, OFFCHAIN_BODY_COST, POOL_OFFCHAIN,
    PROPOSAL_OFFCHAIN,
};
use dolos_snapshot::{
    dir::{Snapshot as DirSnapshot, SnapshotDir},
    inscription::{Inscription, LayerDescriptor},
    node::scratch_dir,
    registry::{self, Auth, Repository, Tuning},
    restore::{profile_repository, ANCHORS_REPOSITORY},
    stelae_anchors::{self, AnchorsProfile, Kind, ShardScope},
    transport::BlobIndex,
    SnapshotReader, StelaeError,
};
use miette::miette;
use pallas::crypto::hash::Hasher;

use super::{AnchorsOrigin, Built, CacheUse, OutsideSource, Watermark};

enum StoredRecord {
    Body(Bytes),
    OverLimit,
}

#[derive(Debug, Clone)]
struct LayerError {
    message: String,
    transport_exhausted: bool,
}

impl LayerError {
    fn from_anchors(label: &str, error: stelae_anchors::Error) -> Self {
        let transport_exhausted = is_exhausted_transport(&error);
        Self {
            message: format!("{label}: {error}"),
            transport_exhausted,
        }
    }

    fn content(message: String) -> Self {
        Self {
            message,
            transport_exhausted: false,
        }
    }

    fn transport(message: String) -> Self {
        Self {
            message,
            transport_exhausted: true,
        }
    }
}

fn is_exhausted_transport(error: &stelae_anchors::Error) -> bool {
    match error {
        stelae_anchors::Error::Stelae(err) => {
            matches!(err, StelaeError::RetriesExhausted { .. }) && !err.is_blob_refusal()
        }
        _ => false,
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub(crate) struct TestSourceOpts {
    pub(crate) treat_origin_as_default: bool,
    pub(crate) fast_read_retries: bool,
    pub(crate) opened: Option<Arc<std::sync::atomic::AtomicBool>>,
}

type Descriptors = BTreeMap<(Kind, u8), LayerDescriptor>;
type LayerRecords = HashMap<[u8; 32], StoredRecord>;
type LayerSlot = Arc<OnceLock<Result<LayerRecords, LayerError>>>;

/// Kind-specific metadata for one of the three off-chain namespaces.
pub trait OffchainKind: Send + Sync + 'static {
    const NAMESPACE: CacheNamespace;
    const ANCHOR_KIND: AnchorKind;
    const STELAE_KIND: Kind;

    fn select(anchors: ActiveAnchors) -> BTreeMap<[u8; 32], BTreeSet<String>>;
}

pub struct PoolKind;
pub struct DRepKind;
pub struct ProposalKind;

impl OffchainKind for PoolKind {
    const NAMESPACE: CacheNamespace = POOL_OFFCHAIN;
    const ANCHOR_KIND: AnchorKind = AnchorKind::Pool;
    const STELAE_KIND: Kind = Kind::Pool;

    fn select(anchors: ActiveAnchors) -> BTreeMap<[u8; 32], BTreeSet<String>> {
        anchors.pools
    }
}

impl OffchainKind for DRepKind {
    const NAMESPACE: CacheNamespace = DREP_OFFCHAIN;
    const ANCHOR_KIND: AnchorKind = AnchorKind::DRep;
    const STELAE_KIND: Kind = Kind::Drep;

    fn select(anchors: ActiveAnchors) -> BTreeMap<[u8; 32], BTreeSet<String>> {
        anchors.dreps
    }
}

impl OffchainKind for ProposalKind {
    const NAMESPACE: CacheNamespace = PROPOSAL_OFFCHAIN;
    const ANCHOR_KIND: AnchorKind = AnchorKind::Proposal;
    const STELAE_KIND: Kind = Kind::Proposal;

    fn select(anchors: ActiveAnchors) -> BTreeMap<[u8; 32], BTreeSet<String>> {
        anchors.proposals
    }
}

/// Off-chain metadata bodies filled from the `cardano.anchors` archive.
pub struct Offchain<K: OffchainKind> {
    source: Option<Arc<AnchorsSource>>,
    _kind: PhantomData<K>,
}

pub type PoolOffchain = Offchain<PoolKind>;
pub type DRepOffchain = Offchain<DRepKind>;
pub type ProposalOffchain = Offchain<ProposalKind>;

impl<K: OffchainKind> Default for Offchain<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: OffchainKind> Offchain<K> {
    pub fn new() -> Self {
        Self {
            source: None,
            _kind: PhantomData,
        }
    }

    fn with_source(source: Arc<AnchorsSource>) -> Self {
        Self {
            source: Some(source),
            _kind: PhantomData,
        }
    }
}

fn current_epoch<D: Domain>(domain: &D) -> Result<u64, FillError> {
    if let Some(tip) = domain.state().read_cursor()? {
        let chain = load_era_summary::<D>(domain.state())?;
        if !chain.is_empty() {
            return Ok(chain.slot_epoch(tip.slot()).0);
        }
    }
    Ok(read_singleton::<D, EpochState>(domain.state())?.map_or(0, |epoch| epoch.number))
}

impl<D: Domain, K: OffchainKind> CacheUse<D> for Offchain<K> {
    fn namespace(&self) -> &'static str {
        K::NAMESPACE.name
    }

    fn admission(&self) -> Cost {
        K::NAMESPACE.admission
    }

    fn outside_source(&self) -> bool {
        true
    }

    fn for_run(
        &self,
        domain: &D,
        outside: &OutsideSource,
    ) -> miette::Result<Option<Arc<dyn CacheUse<D>>>> {
        let source = Arc::new(AnchorsSource::new(domain, outside)?);
        Ok(Some(Arc::new(Self::with_source(source))))
    }

    fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
        let hash = hex::decode(text)?;
        if hash.len() != 32 {
            return Err(format!("not a 32-byte blake2b-256 hash: {text}").into());
        }
        Ok(hash)
    }

    fn current_watermark(&self, _domain: &D) -> Result<Option<Watermark>, FillError> {
        Ok(Some(0))
    }

    fn build(&self, _domain: &D, key: &[u8], _watermark: Watermark) -> Result<Built, FillError> {
        let hash: [u8; 32] = key
            .try_into()
            .map_err(|_| format!("invalid anchor hash length: {} bytes", key.len()))?;
        let source = self
            .source
            .as_ref()
            .ok_or("off-chain namespace has no anchors source bound for this run")?;

        let body = match source.lookup(K::STELAE_KIND, K::ANCHOR_KIND, hash)? {
            Lookup::Body(body) => body,
            Lookup::OverLimit => return Ok(Built::OverLimit),
            Lookup::NotInArchive => return Ok(Built::NotInArchive),
            Lookup::NoRepository(reason) => return Ok(Built::NoRepository(reason)),
        };

        match check_body(K::ANCHOR_KIND, hash, &body) {
            Ok(()) => Ok(Built::Entry(CacheEntry::new(body, OFFCHAIN_BODY_COST))),
            Err(BodyRejected::OverLimit { .. }) => Ok(Built::OverLimit),
            Err(error) => Err(error.into()),
        }
    }

    fn watermark(&self, _value: &[u8]) -> Option<Watermark> {
        Some(0)
    }

    fn is_current(
        &self,
        _domain: &D,
        key: &[u8],
        value: &[u8],
        _watermark: Watermark,
    ) -> Result<bool, FillError> {
        Ok(Hasher::<256>::hash(value).as_ref() == key)
    }

    fn verify_entry(&self, _domain: &D, key: &[u8], value: &[u8]) -> Option<String> {
        let actual = Hasher::<256>::hash(value);
        (actual.as_ref() != key).then(|| {
            format!(
                "stored body hashes to {actual}, expected {}",
                hex::encode(key)
            )
        })
    }

    fn candidates(&self, domain: &D) -> Result<Vec<Vec<u8>>, FillError> {
        let epoch = current_epoch(domain)?;
        let anchors = candidate_anchors(domain.state(), epoch)?;
        Ok(K::select(anchors).into_keys().map(|h| h.to_vec()).collect())
    }
}

enum Target {
    None(String),
    Dir(PathBuf),
    Repo {
        repository: Repository,
        insecure: bool,
        auth: Auth,
        scratch_dir: PathBuf,
        explicit: bool,
    },
}

enum Lookup {
    Body(Bytes),
    OverLimit,
    NotInArchive,
    NoRepository(String),
}

#[derive(Debug)]
enum OpenErr {
    NoRepository(String),
    Failed(String),
}

enum OpenState {
    NoRepository(String),
    Failed(String),
    Ready(Box<Opened>),
}

impl From<Result<Opened, OpenErr>> for OpenState {
    fn from(result: Result<Opened, OpenErr>) -> Self {
        match result {
            Ok(opened) => Self::Ready(Box::new(opened)),
            Err(OpenErr::NoRepository(reason)) => Self::NoRepository(reason),
            Err(OpenErr::Failed(error)) => Self::Failed(error),
        }
    }
}

struct Opened {
    backend: Backend,
    network_magic: u64,
    descriptors: Descriptors,
    layers: Mutex<HashMap<(Kind, u8), LayerSlot>>,
    transport_failure: OnceLock<String>,
}

enum Backend {
    Dir {
        snapshot: Box<DirSnapshot>,
        index: BlobIndex,
    },
    Oci(OciWorker),
}

/// Lazy, per-run reader of the latest `cardano.anchors` snapshot.
///
/// Opens its source only on the first lookup and fetches each `(kind, shard)`
/// layer at most once, keeping verified records in memory for the run.
struct AnchorsSource {
    target: Target,
    network_magic: u64,
    state: OnceLock<OpenState>,
    #[cfg(test)]
    test_opts: TestSourceOpts,
}

impl AnchorsSource {
    fn new<D: Domain>(domain: &D, outside: &OutsideSource) -> miette::Result<Self> {
        let genesis = domain.genesis();
        let network_magic = u64::from(genesis.network_magic());
        let known = if outside.pre_resolved {
            outside.network
        } else {
            KnownNetwork::by_magic(network_magic).filter(|n| n.is_genesis_of(&genesis))
        };
        let repo_target = |repository: Repository, network, explicit| -> miette::Result<Target> {
            Ok(Target::Repo {
                auth: outside.credentials.auth(&repository, network)?,
                repository,
                insecure: outside.insecure,
                scratch_dir: scratch_dir(domain.storage_config(), outside.scratch_dir.as_deref()),
                explicit,
            })
        };

        let target = match &outside.origin {
            Some(AnchorsOrigin::Dir(path)) => Target::Dir(path.clone()),
            Some(AnchorsOrigin::Repo(repo)) => {
                #[cfg(test)]
                let explicit = !outside.allow_absent && !outside.test_opts.treat_origin_as_default;
                #[cfg(not(test))]
                let explicit = !outside.allow_absent;
                repo_target(repo.clone(), known, explicit)?
            }
            None if outside.pre_resolved => Target::None(format!(
                "network magic {network_magic} has no default anchors repository"
            )),
            None => match known.filter(|n| !n.stelae.registry.is_empty()) {
                Some(network) => {
                    let root: Repository = network.stelae.registry.parse().map_err(|e| {
                        miette!("invalid official registry for {}: {e}", network.name)
                    })?;
                    let repo = profile_repository(&root, ANCHORS_REPOSITORY).map_err(|e| {
                        miette!("naming anchors repository for {}: {e}", network.name)
                    })?;
                    repo_target(repo, Some(network), false)?
                }
                None => Target::None(format!(
                    "network magic {network_magic} has no default anchors repository"
                )),
            },
        };

        Ok(Self {
            target,
            network_magic,
            state: OnceLock::new(),
            #[cfg(test)]
            test_opts: outside.test_opts.clone(),
        })
    }

    fn lookup(
        &self,
        kind: Kind,
        anchor_kind: AnchorKind,
        hash: [u8; 32],
    ) -> Result<Lookup, String> {
        let opened = match self.state.get_or_init(|| self.open()) {
            OpenState::NoRepository(reason) => return Ok(Lookup::NoRepository(reason.clone())),
            OpenState::Failed(error) => return Err(error.clone()),
            OpenState::Ready(opened) => opened,
        };

        let shard = stelae_anchors::shard_of(&hash);
        let Some(descriptor) = opened.descriptors.get(&(kind, shard)) else {
            return Ok(Lookup::NotInArchive);
        };

        let slot = {
            let mut layers = opened.layers.lock().unwrap_or_else(|p| p.into_inner());
            layers
                .entry((kind, shard))
                .or_insert_with(|| Arc::new(OnceLock::new()))
                .clone()
        };

        let result = slot.get_or_init(|| {
            if let Some(error) = opened.transport_failure.get() {
                return Err(LayerError::transport(error.clone()));
            }
            let res = opened.load_layer(descriptor, kind, anchor_kind, shard);
            if let Err(err) = &res {
                if err.transport_exhausted {
                    opened.transport_failure.get_or_init(|| err.message.clone());
                }
            }
            res
        });

        match result {
            Ok(records) => Ok(match records.get(&hash) {
                Some(StoredRecord::Body(body)) => Lookup::Body(body.clone()),
                Some(StoredRecord::OverLimit) => Lookup::OverLimit,
                None => Lookup::NotInArchive,
            }),
            Err(error) => Err(error.message.clone()),
        }
    }

    fn open(&self) -> OpenState {
        #[cfg(test)]
        if let Some(flag) = &self.test_opts.opened {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }

        match &self.target {
            Target::None(reason) => OpenState::NoRepository(reason.clone()),
            Target::Dir(path) => open_dir(path, self.network_magic).into(),
            Target::Repo {
                repository,
                insecure,
                auth,
                scratch_dir,
                explicit,
            } => OciWorker::open(
                repository,
                *insecure,
                auth.clone(),
                scratch_dir.clone(),
                self.network_magic,
                !*explicit,
                #[cfg(test)]
                self.test_opts.fast_read_retries,
            )
            .into(),
        }
    }
}

impl Opened {
    fn load_layer(
        &self,
        descriptor: &LayerDescriptor,
        kind: Kind,
        anchor_kind: AnchorKind,
        shard: u8,
    ) -> Result<LayerRecords, LayerError> {
        match &self.backend {
            Backend::Dir { snapshot, index } => read_verified_layer(
                snapshot.as_ref(),
                index,
                descriptor,
                self.network_magic,
                kind,
                anchor_kind,
                shard,
            ),
            Backend::Oci(worker) => worker.read_layer(descriptor.clone(), kind, anchor_kind, shard),
        }
    }
}

fn open_dir(path: &Path, expected_magic: u64) -> Result<Opened, OpenErr> {
    let dir = SnapshotDir::open(path).map_err(|e| {
        OpenErr::Failed(format!("opening anchors directory {}: {e}", path.display()))
    })?;
    let snapshot = dir.pull_latest(&AnchorsProfile).map_err(|e| {
        if e.is_absent() {
            OpenErr::Failed(format!("{} holds no anchors snapshot", path.display()))
        } else {
            OpenErr::Failed(format!(
                "pulling latest anchors snapshot from {}: {e}",
                path.display()
            ))
        }
    })?;
    let (descriptors, index) = inspect_snapshot(&snapshot, path.display(), expected_magic)?;

    Ok(Opened {
        backend: Backend::Dir {
            snapshot: Box::new(snapshot),
            index,
        },
        network_magic: expected_magic,
        descriptors,
        layers: Mutex::default(),
        transport_failure: OnceLock::new(),
    })
}

fn inspect_snapshot<S: SnapshotReader>(
    snapshot: &S,
    source: impl Display,
    expected_magic: u64,
) -> Result<(Descriptors, BlobIndex), OpenErr> {
    let inscription = snapshot
        .read_inscription()
        .map_err(|e| OpenErr::Failed(format!("reading anchors inscription from {source}: {e}")))?;
    let descriptors = parse_inscription(&inscription, expected_magic).map_err(OpenErr::Failed)?;
    let index = snapshot
        .blob_index()
        .map_err(|e| OpenErr::Failed(format!("reading anchors blob index from {source}: {e}")))?;

    Ok((descriptors, index))
}

fn parse_inscription(
    inscription: &Inscription,
    expected_magic: u64,
) -> Result<Descriptors, String> {
    inscription
        .validate()
        .map_err(|e| format!("invalid anchors inscription: {e}"))?;
    inscription
        .check_profile(&AnchorsProfile)
        .map_err(|e| format!("invalid anchors profile: {e}"))?;

    if !inscription.diff.is_empty() {
        return Err("anchors snapshot must carry no diff layers".to_owned());
    }

    if let Some(layer) = inscription
        .unknown_layers(&AnchorsProfile)
        .into_iter()
        .find(|layer| layer.scope.get("required") == Some(&serde_json::Value::Bool(true)))
    {
        return Err(format!(
            "anchors snapshot requires unknown layer kind {:?} with scope {}",
            layer.kind, layer.scope
        ));
    }

    let pos = stelae_anchors::read_position(&inscription.position).map_err(|e| e.to_string())?;
    if pos.epoch != inscription.sequence {
        return Err(format!(
            "anchors snapshot position.epoch ({}) does not equal sequence ({})",
            pos.epoch, inscription.sequence
        ));
    }
    if pos.network_magic != expected_magic {
        return Err(format!(
            "anchors snapshot is for network magic {}, expected {expected_magic}",
            pos.network_magic
        ));
    }

    let declared_present = read_declared_present(&inscription.parameters)?;

    let mut descriptors = BTreeMap::new();
    let mut listed_present = [0u64; 3];
    for descriptor in &inscription.tip {
        let Ok(kind) = descriptor.kind.parse::<Kind>() else {
            continue;
        };
        let expected_mt = kind.media_type();
        if descriptor.media_type != expected_mt {
            return Err(format!(
                "layer {kind} has media type {:?}, expected {expected_mt:?}",
                descriptor.media_type
            ));
        }
        let scope = ShardScope::read_descriptor(pos.network_magic, &descriptor.scope)
            .map_err(|e| format!("{kind}: {e}"))?;
        if descriptor.records <= 1 {
            return Err(format!(
                "anchors snapshot layer {kind} shard {} declares {} record(s), expected at least 2",
                scope.shard, descriptor.records
            ));
        }
        let count = descriptor.records - 1;
        let slot = &mut listed_present[kind as usize];
        *slot = slot
            .checked_add(count)
            .ok_or_else(|| format!("anchors snapshot layer record count overflows for {kind}"))?;
        if descriptors
            .insert((kind, scope.shard), descriptor.clone())
            .is_some()
        {
            return Err(format!(
                "anchors snapshot lists duplicate layer for {kind} shard {}",
                scope.shard
            ));
        }
    }

    for kind in Kind::ALL {
        let declared = declared_present[kind as usize];
        let listed = listed_present[kind as usize];
        if declared != listed {
            return Err(format!(
                "anchors snapshot parameters.coverage.{kind}.present is {declared}, \
                 but tip layers declare {listed} anchor record(s)"
            ));
        }
    }

    Ok(descriptors)
}

/// Validates `parameters.schemas` (integer revision >= 1 for each known kind)
/// and `parameters.coverage` (`expected`, `present <= expected`, and 64-digit
/// lowercase hex `expectedDigest` for each known kind), while allowing schema
/// revisions above 1 and unknown optional kinds.
fn read_declared_present(parameters: &serde_json::Value) -> Result<[u64; 3], String> {
    let root = parameters
        .as_object()
        .ok_or_else(|| "anchors snapshot parameters is not an object".to_owned())?;

    let schemas = root
        .get("schemas")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            "anchors snapshot parameters.schemas is missing or not an object".to_owned()
        })?;

    for kind in Kind::ALL {
        let Some(rev) = schemas.get(kind.as_str()) else {
            return Err(format!(
                "anchors snapshot parameters.schemas.{kind} is missing"
            ));
        };
        match rev.as_u64() {
            Some(0) => {
                return Err(format!(
                    "anchors snapshot retired kind {kind} (schema revision 0)"
                ));
            }
            Some(_) => {}
            None => {
                return Err(format!(
                    "anchors snapshot parameters.schemas.{kind} is not a positive integer"
                ));
            }
        }
    }

    let coverage = root
        .get("coverage")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            "anchors snapshot parameters.coverage is missing or not an object".to_owned()
        })?;

    let mut present_counts = [0u64; 3];
    for kind in Kind::ALL {
        let entry = coverage
            .get(kind.as_str())
            .and_then(|v| v.as_object())
            .ok_or_else(|| {
                format!("anchors snapshot parameters.coverage.{kind} is missing or not an object")
            })?;
        let expected = entry
            .get("expected")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| {
                format!(
                    "anchors snapshot parameters.coverage.{kind}.expected is missing or not a u64"
                )
            })?;
        let present = entry
            .get("present")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| {
                format!(
                    "anchors snapshot parameters.coverage.{kind}.present is missing or not a u64"
                )
            })?;
        if present > expected {
            return Err(format!(
                "anchors snapshot parameters.coverage.{kind}.present ({present}) exceeds expected ({expected})"
            ));
        }
        let digest = entry
            .get("expectedDigest")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                format!(
                    "anchors snapshot parameters.coverage.{kind}.expectedDigest is missing or not a string"
                )
            })?;
        if digest.len() != 64
            || digest
                .bytes()
                .any(|b| !b.is_ascii_digit() && !(b'a'..=b'f').contains(&b))
        {
            return Err(format!(
                "anchors snapshot parameters.coverage.{kind}.expectedDigest must be 64 lowercase hex digits"
            ));
        }
        present_counts[kind as usize] = present;
    }

    Ok(present_counts)
}

/// Reads and confirms an entire anchors layer before exposing any record.
///
/// Checks header network against `expected_magic`, validates every record's
/// hash, shard and ascending order through `stelae-anchors`, drops bodies over
/// `anchor_kind`'s size limit on the fly, and confirms the layer's digest, size
/// and record count via `AnchorsReader::finish`.
fn read_verified_layer<S: SnapshotReader>(
    snapshot: &S,
    index: &BlobIndex,
    descriptor: &LayerDescriptor,
    expected_magic: u64,
    kind: Kind,
    anchor_kind: AnchorKind,
    shard: u8,
) -> Result<LayerRecords, LayerError> {
    let label = format!("{kind} shard {shard}");
    let mut reader = stelae_anchors::read_layer(snapshot, index, descriptor)
        .map_err(|e| LayerError::from_anchors(&label, e))?;

    if reader.scope().network_magic != expected_magic {
        return Err(LayerError::content(format!(
            "{label}: {}",
            stelae_anchors::Error::NetworkMismatch {
                kind,
                shard,
                expected: expected_magic,
                found: reader.scope().network_magic,
            }
        )));
    }

    let limit = anchor_kind.max_bytes();
    let mut records = HashMap::new();
    for item in reader.by_ref() {
        let record = item.map_err(|e| LayerError::from_anchors(&label, e))?;
        let stored = if record.body.len() > limit {
            StoredRecord::OverLimit
        } else {
            StoredRecord::Body(Bytes::from(record.body))
        };
        records.insert(record.hash, stored);
    }

    reader
        .finish()
        .map_err(|e| LayerError::from_anchors(&label, e))?;
    Ok(records)
}

struct OciRequest {
    descriptor: LayerDescriptor,
    kind: Kind,
    anchor_kind: AnchorKind,
    shard: u8,
    reply: mpsc::Sender<Result<LayerRecords, LayerError>>,
}

/// Runs `stelae::oci::Registry` strictly on a dedicated non-Tokio OS thread,
/// since `Registry` owns its own runtime and panics if used or dropped from
/// inside an async context.
struct OciWorker {
    tx: Mutex<Option<mpsc::Sender<OciRequest>>>,
    join: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl OciWorker {
    fn open(
        repository: &Repository,
        insecure: bool,
        auth: Auth,
        scratch_dir: PathBuf,
        expected_magic: u64,
        allow_absent: bool,
        #[cfg(test)] fast_read_retries: bool,
    ) -> Result<Opened, OpenErr> {
        let (req_tx, req_rx) = mpsc::channel::<OciRequest>();
        let (init_tx, init_rx) = mpsc::channel::<Result<Descriptors, OpenErr>>();
        let repo = repository.clone();

        let handle = std::thread::Builder::new()
            .name("anchors-oci".to_owned())
            .spawn(move || {
                let open = || -> Result<_, OpenErr> {
                    #[cfg(test)]
                    let reg = if fast_read_retries {
                        let options = stelae::oci::Options {
                            insecure,
                            auth,
                            scratch_dir: Some(scratch_dir),
                            read_attempts: 2,
                            read_delay: std::time::Duration::from_millis(10),
                            ..stelae::oci::Options::default()
                        };
                        stelae::oci::Registry::open(&repo, options).map_err(|e| {
                            OpenErr::Failed(format!("opening anchors repository {repo}: {e}"))
                        })?
                    } else {
                        registry::open(&repo, insecure, auth, scratch_dir, Tuning::default())
                            .map_err(|e| {
                                OpenErr::Failed(format!("opening anchors repository {repo}: {e}"))
                            })?
                    };
                    #[cfg(not(test))]
                    let reg = registry::open(&repo, insecure, auth, scratch_dir, Tuning::default())
                        .map_err(|e| {
                            OpenErr::Failed(format!("opening anchors repository {repo}: {e}"))
                        })?;

                    let snap = reg.pull_latest(&AnchorsProfile).map_err(|e| {
                        if e.is_absent() && allow_absent {
                            OpenErr::NoRepository(format!("{repo} holds no anchors snapshot"))
                        } else if e.is_absent() {
                            OpenErr::Failed(format!("{repo} holds no anchors snapshot"))
                        } else {
                            OpenErr::Failed(format!(
                                "pulling latest anchors snapshot from {repo}: {e}"
                            ))
                        }
                    })?;
                    let (descriptors, index) = inspect_snapshot(&snap, &repo, expected_magic)?;
                    Ok((reg, snap, descriptors, index))
                };

                let (_reg, snapshot, descriptors, index) = match open() {
                    Ok(ready) => ready,
                    Err(err) => {
                        init_tx.send(Err(err)).ok();
                        return;
                    }
                };
                if init_tx.send(Ok(descriptors)).is_err() {
                    return;
                }

                let mut transport_failure: Option<String> = None;
                while let Ok(req) = req_rx.recv() {
                    let res = if let Some(error) = &transport_failure {
                        Err(LayerError::transport(error.clone()))
                    } else {
                        let res = read_verified_layer(
                            &snapshot,
                            &index,
                            &req.descriptor,
                            expected_magic,
                            req.kind,
                            req.anchor_kind,
                            req.shard,
                        );
                        if let Err(err) = &res {
                            if err.transport_exhausted {
                                transport_failure = Some(err.message.clone());
                            }
                        }
                        res
                    };
                    req.reply.send(res).ok();
                }
            })
            .map_err(|e| OpenErr::Failed(format!("spawning anchors registry thread: {e}")))?;

        match init_rx.recv() {
            Ok(Ok(descriptors)) => Ok(Opened {
                backend: Backend::Oci(Self {
                    tx: Mutex::new(Some(req_tx)),
                    join: Mutex::new(Some(handle)),
                }),
                network_magic: expected_magic,
                descriptors,
                layers: Mutex::default(),
                transport_failure: OnceLock::new(),
            }),
            Ok(Err(err)) => {
                handle.join().ok();
                Err(err)
            }
            Err(_) => {
                handle.join().ok();
                Err(OpenErr::Failed(
                    "anchors registry thread exited unexpectedly".to_owned(),
                ))
            }
        }
    }

    fn read_layer(
        &self,
        descriptor: LayerDescriptor,
        kind: Kind,
        anchor_kind: AnchorKind,
        shard: u8,
    ) -> Result<LayerRecords, LayerError> {
        let (reply_tx, reply_rx) = mpsc::channel();
        {
            let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
            let tx = guard.as_ref().ok_or_else(|| {
                LayerError::transport("anchors registry worker has stopped".to_owned())
            })?;
            tx.send(OciRequest {
                descriptor,
                kind,
                anchor_kind,
                shard,
                reply: reply_tx,
            })
            .map_err(|_| LayerError::transport("anchors registry worker has stopped".to_owned()))?;
        }

        reply_rx.recv().map_err(|_| {
            LayerError::transport("anchors registry worker exited while reading layer".to_owned())
        })?
    }
}

impl Drop for OciWorker {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tx.lock() {
            guard.take();
        }
        if let Ok(mut guard) = self.join.lock() {
            if let Some(handle) = guard.take() {
                handle.join().ok();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use dolos_cardano::networks;
    use dolos_core::config::CacheConfig;
    use dolos_snapshot::node::OFFICIAL_REGISTRY_PASSWORD;
    use dolos_testing::toy_domain::ToyDomain;
    use serde_json::json;
    use stelae::dir::SnapshotDir;
    use stelae_anchors::{body_hash, seal, shard_of, Bodies, Expected, Kind};

    use super::*;

    #[test]
    fn default_source_uses_official_anchors_repository_and_read_user() {
        let _guard = crate::common::ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let saved: Vec<_> = [
            "DOLOS_STELAE_USER",
            crate::registry::PASSWORD_ENV,
            crate::registry::TOKEN_ENV,
        ]
        .into_iter()
        .map(|key| {
            let prev = std::env::var_os(key);
            std::env::remove_var(key);
            (key, prev)
        })
        .collect();

        let dir = tempfile::tempdir().unwrap();
        let genesis = Arc::new(dolos_cardano::include::preview::load());
        let domain =
            ToyDomain::new_with_genesis_and_config(genesis, Default::default(), None, None)
                .with_cache_config(CacheConfig::default())
                .with_persistent_cache(dir.path().join("cache"))
                .unwrap();

        let result = AnchorsSource::new(&domain, &OutsideSource::default());

        for (key, prev) in saved {
            if let Some(val) = prev {
                std::env::set_var(key, val);
            }
        }

        let source = result.unwrap();
        assert!(source.state.get().is_none(), "source must open lazily");
        match &source.target {
            Target::Repo {
                repository,
                insecure,
                auth,
                explicit,
                ..
            } => {
                assert_eq!(
                    repository.to_string(),
                    format!("{}/anchors", networks::PREVIEW.stelae.registry)
                );
                assert!(!insecure);
                assert!(!explicit);
                assert_eq!(
                    *auth,
                    Auth::Basic {
                        user: networks::PREVIEW.stelae.user.to_owned(),
                        password: OFFICIAL_REGISTRY_PASSWORD.to_owned(),
                    }
                );
            }
            other => panic!(
                "expected Target::Repo, got {}",
                match other {
                    Target::None(r) => format!("Target::None({r})"),
                    Target::Dir(p) => format!("Target::Dir({})", p.display()),
                    Target::Repo { .. } => unreachable!(),
                }
            ),
        }
    }

    #[test]
    fn read_verified_layer_drops_over_limit_body_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let shard = 0x55u8;

        let find = |make: &dyn Fn(u32) -> Vec<u8>| {
            for n in 0..100_000u32 {
                let body = make(n);
                let hash = body_hash(&body);
                if shard_of(&hash) == shard {
                    return (hash, body);
                }
            }
            panic!("could not find body in shard {shard}");
        };

        let (small_hash, small_body) = find(&|n| format!(r#"{{"name":"Small {n}"}}"#).into_bytes());
        let (big_hash, big_body) = find(&|n| {
            let pad = "a".repeat(2048);
            format!(r#"{{"name":"Big {n}","pad":"{pad}"}}"#).into_bytes()
        });
        let limit = AnchorKind::Pool.max_bytes();
        let (full_hash, full_body) = find(&|n| format!("{n:0limit$}").into_bytes());
        assert!(small_body.len() <= AnchorKind::Pool.max_bytes());
        assert_eq!(full_body.len(), limit);
        assert!(big_body.len() > AnchorKind::Pool.max_bytes());

        let mut expected = Expected::default();
        expected.pools.extend([small_hash, full_hash, big_hash]);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, small_hash, small_body.clone());
        bodies.insert(Kind::Pool, full_hash, full_body.clone());
        bodies.insert(Kind::Pool, big_hash, big_body);

        let repo_dir = dir.path().join("anchors");
        let repo = SnapshotDir::create(&repo_dir).unwrap();
        seal(&repo, 2, 1, None, &expected, &bodies).unwrap();

        let snap = repo.pull_latest(&AnchorsProfile).unwrap();
        let (descriptors, index) = inspect_snapshot(&snap, repo_dir.display(), 2).unwrap();
        let descriptor = descriptors.get(&(Kind::Pool, shard)).unwrap();

        let records = read_verified_layer(
            &snap,
            &index,
            descriptor,
            2,
            Kind::Pool,
            AnchorKind::Pool,
            shard,
        )
        .unwrap();

        assert!(matches!(
            records.get(&small_hash),
            Some(StoredRecord::Body(bytes)) if bytes.as_ref() == small_body.as_slice()
        ));
        assert!(matches!(
            records.get(&full_hash),
            Some(StoredRecord::Body(bytes)) if bytes.as_ref() == full_body.as_slice()
        ));
        assert!(matches!(
            records.get(&big_hash),
            Some(StoredRecord::OverLimit)
        ));
    }

    #[test]
    fn parse_inscription_validates_schemas_coverage_and_forward_compat() {
        let dir = tempfile::tempdir().unwrap();
        let pool_body = br#"{"name":"Pool","ticker":"PL"}"#.to_vec();
        let pool_hash = body_hash(&pool_body);
        let drep_body = br#"{"@context":{},"body":{"givenName":"DRep"}}"#.to_vec();
        let drep_hash = body_hash(&drep_body);

        let mut expected = Expected::default();
        expected.pools.insert(pool_hash);
        expected.dreps.insert(drep_hash);
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, pool_hash, pool_body);
        bodies.insert(Kind::Drep, drep_hash, drep_body);

        let repo_dir = dir.path().join("anchors");
        let repo = SnapshotDir::create(&repo_dir).unwrap();
        let sealed = seal(&repo, 2, 1, None, &expected, &bodies).unwrap();
        let base = sealed.inscription;

        // Baseline valid inscription parses cleanly.
        assert_eq!(parse_inscription(&base, 2).unwrap().len(), 2);

        // Missing anchors-drep in schemas is refused.
        let mut missing_schema = base.clone();
        missing_schema
            .parameters
            .get_mut("schemas")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("anchors-drep");
        let err = parse_inscription(&missing_schema, 2).unwrap_err();
        assert!(err.contains("anchors-drep"), "{err}");

        // Schema revision 0 (retired) is refused.
        let mut zero_schema = base.clone();
        zero_schema.parameters["schemas"]["anchors-drep"] = json!(0);
        let err = parse_inscription(&zero_schema, 2).unwrap_err();
        assert!(err.contains("retired"), "{err}");

        // Non-integer schema revision is refused.
        let mut bad_type_schema = base.clone();
        bad_type_schema.parameters["schemas"]["anchors-drep"] = json!("1");
        let err = parse_inscription(&bad_type_schema, 2).unwrap_err();
        assert!(err.contains("positive integer"), "{err}");

        // Missing coverage is refused.
        let mut missing_cov = base.clone();
        missing_cov
            .parameters
            .as_object_mut()
            .unwrap()
            .remove("coverage");
        let err = parse_inscription(&missing_cov, 2).unwrap_err();
        assert!(err.contains("coverage"), "{err}");

        // Coverage present mismatch against tip layers' (records - 1) is refused.
        let mut wrong_present = base.clone();
        wrong_present.parameters["coverage"]["anchors-pool"]["present"] = json!(0);
        let err = parse_inscription(&wrong_present, 2).unwrap_err();
        assert!(err.contains("present"), "{err}");

        // A tip that lost a layer its coverage still declares is refused.
        let mut lost_layer = base.clone();
        lost_layer.tip.retain(|layer| layer.kind != "anchors-pool");
        let err = parse_inscription(&lost_layer, 2).unwrap_err();
        assert!(err.contains("tip layers declare 0"), "{err}");

        // Schema revisions above 1 and unknown optional kinds are accepted.
        let mut forward = base.clone();
        forward.parameters["schemas"]["anchors-pool"] = json!(2);
        forward.parameters["schemas"]["anchors-drep"] = json!(3);
        forward.parameters["schemas"]["anchors-proposal"] = json!(2);
        forward.parameters["schemas"]["anchors-future"] = json!(1);
        forward.parameters["coverage"]["anchors-future"] = json!({
            "expected": 0,
            "expectedDigest": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "present": 0
        });
        forward.tip.push(LayerDescriptor {
            kind: "anchors-future".to_owned(),
            scope: json!({"shard": 0}),
            diff_id: base.tip[0].diff_id,
            uncompressed_size: 16,
            records: 2,
            media_type: "application/vnd.cardano.stelae.anchors-future.v1+zstd".to_owned(),
        });
        assert_eq!(parse_inscription(&forward, 2).unwrap().len(), 2);

        // Unknown required tip layer is refused.
        let mut required_unknown = forward;
        required_unknown.tip.last_mut().unwrap().scope = json!({"shard": 0, "required": true});
        let err = parse_inscription(&required_unknown, 2).unwrap_err();
        assert!(err.contains("requires unknown layer kind"), "{err}");
    }
}
