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
    restore::profile_repository,
    stelae_anchors::{self, AnchorsProfile, Kind, ShardScope},
    transport::BlobIndex,
    SnapshotReader,
};
use miette::miette;
use pallas::crypto::hash::Hasher;

use super::{AnchorsOrigin, Built, CacheUse, OutsideSource, Watermark};

const ANCHORS_REPOSITORY: &str = "anchors";

type Descriptors = BTreeMap<(Kind, u8), LayerDescriptor>;
type LayerRecords = HashMap<[u8; 32], Bytes>;
type LayerSlot = Arc<OnceLock<Result<LayerRecords, String>>>;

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

        let body = match source.lookup(K::STELAE_KIND, hash)? {
            Lookup::Body(body) => body,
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
    },
}

enum Lookup {
    Body(Bytes),
    NotInArchive,
    NoRepository(String),
}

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
}

impl AnchorsSource {
    fn new<D: Domain>(domain: &D, outside: &OutsideSource) -> miette::Result<Self> {
        let genesis = domain.genesis();
        let network_magic = u64::from(genesis.network_magic());
        let known = KnownNetwork::by_magic(network_magic).filter(|n| n.is_genesis_of(&genesis));
        let repo_target = |repository: Repository, network| -> miette::Result<Target> {
            Ok(Target::Repo {
                auth: outside.credentials.auth(&repository, network)?,
                repository,
                insecure: outside.insecure,
                scratch_dir: scratch_dir(domain.storage_config(), None),
            })
        };

        let target = match &outside.origin {
            Some(AnchorsOrigin::Dir(path)) => Target::Dir(path.clone()),
            Some(AnchorsOrigin::Repo(repo)) => repo_target(repo.clone(), known)?,
            None => match known.filter(|n| !n.stelae.registry.is_empty()) {
                Some(network) => {
                    let root: Repository = network.stelae.registry.parse().map_err(|e| {
                        miette!("invalid official registry for {}: {e}", network.name)
                    })?;
                    let repo = profile_repository(&root, ANCHORS_REPOSITORY).map_err(|e| {
                        miette!("naming anchors repository for {}: {e}", network.name)
                    })?;
                    repo_target(repo, Some(network))?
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
        })
    }

    fn lookup(&self, kind: Kind, hash: [u8; 32]) -> Result<Lookup, String> {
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

        match slot.get_or_init(|| opened.load_layer(descriptor, kind, shard)) {
            Ok(records) => Ok(records
                .get(&hash)
                .map_or(Lookup::NotInArchive, |body| Lookup::Body(body.clone()))),
            Err(error) => Err(error.clone()),
        }
    }

    fn open(&self) -> OpenState {
        match &self.target {
            Target::None(reason) => OpenState::NoRepository(reason.clone()),
            Target::Dir(path) => open_dir(path, self.network_magic).into(),
            Target::Repo {
                repository,
                insecure,
                auth,
                scratch_dir,
            } => OciWorker::open(
                repository,
                *insecure,
                auth.clone(),
                scratch_dir.clone(),
                self.network_magic,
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
        shard: u8,
    ) -> Result<LayerRecords, String> {
        match &self.backend {
            Backend::Dir { snapshot, index } => read_verified_layer(
                snapshot.as_ref(),
                index,
                descriptor,
                self.network_magic,
                kind,
                shard,
            ),
            Backend::Oci(worker) => worker.read_layer(descriptor.clone(), kind, shard),
        }
    }
}

fn open_dir(path: &Path, expected_magic: u64) -> Result<Opened, OpenErr> {
    let dir = SnapshotDir::open(path).map_err(|e| {
        OpenErr::Failed(format!("opening anchors directory {}: {e}", path.display()))
    })?;
    let snapshot = dir.pull_latest(&AnchorsProfile).map_err(|e| {
        if e.is_absent() {
            OpenErr::NoRepository(format!("{} holds no anchors snapshot", path.display()))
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

    if let Some(schemas) = inscription
        .parameters
        .get("schemas")
        .and_then(|v| v.as_object())
    {
        for kind in Kind::ALL {
            if schemas.get(kind.as_str()).and_then(|v| v.as_u64()) == Some(0) {
                return Err(format!(
                    "anchors snapshot retired kind {kind} (schema revision 0)"
                ));
            }
        }
    }

    let mut descriptors = BTreeMap::new();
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

    Ok(descriptors)
}

/// Reads and confirms an entire anchors layer before exposing any record.
///
/// Checks header network against `expected_magic`, validates every record's
/// hash, shard and ascending order through `stelae-anchors`, and confirms the
/// layer's digest, size and record count via `AnchorsReader::finish`.
fn read_verified_layer<S: SnapshotReader>(
    snapshot: &S,
    index: &BlobIndex,
    descriptor: &LayerDescriptor,
    expected_magic: u64,
    kind: Kind,
    shard: u8,
) -> Result<LayerRecords, String> {
    let label = format!("{kind} shard {shard}");
    let mut reader = stelae_anchors::read_layer(snapshot, index, descriptor)
        .map_err(|e| format!("{label}: {e}"))?;

    if reader.scope().network_magic != expected_magic {
        return Err(format!(
            "{label}: {}",
            stelae_anchors::Error::NetworkMismatch {
                kind,
                shard,
                expected: expected_magic,
                found: reader.scope().network_magic,
            }
        ));
    }

    let mut records = HashMap::new();
    for item in reader.by_ref() {
        let record = item.map_err(|e| format!("{label}: {e}"))?;
        records.insert(record.hash, Bytes::from(record.body));
    }

    reader.finish().map_err(|e| format!("{label}: {e}"))?;
    Ok(records)
}

struct OciRequest {
    descriptor: LayerDescriptor,
    kind: Kind,
    shard: u8,
    reply: mpsc::Sender<Result<LayerRecords, String>>,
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
    ) -> Result<Opened, OpenErr> {
        let (req_tx, req_rx) = mpsc::channel::<OciRequest>();
        let (init_tx, init_rx) = mpsc::channel::<Result<Descriptors, OpenErr>>();
        let repo = repository.clone();

        let handle = std::thread::Builder::new()
            .name("anchors-oci".to_owned())
            .spawn(move || {
                let open = || -> Result<_, OpenErr> {
                    let reg = registry::open(&repo, insecure, auth, scratch_dir, Tuning::default())
                        .map_err(|e| {
                            OpenErr::Failed(format!("opening anchors repository {repo}: {e}"))
                        })?;
                    let snap = reg.pull_latest(&AnchorsProfile).map_err(|e| {
                        if e.is_absent() {
                            OpenErr::NoRepository(format!("{repo} holds no anchors snapshot"))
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

                while let Ok(req) = req_rx.recv() {
                    let res = read_verified_layer(
                        &snapshot,
                        &index,
                        &req.descriptor,
                        expected_magic,
                        req.kind,
                        req.shard,
                    );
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
        shard: u8,
    ) -> Result<LayerRecords, String> {
        let (reply_tx, reply_rx) = mpsc::channel();
        {
            let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
            let tx = guard
                .as_ref()
                .ok_or_else(|| "anchors registry worker has stopped".to_owned())?;
            tx.send(OciRequest {
                descriptor,
                kind,
                shard,
                reply: reply_tx,
            })
            .map_err(|_| "anchors registry worker has stopped".to_owned())?;
        }

        reply_rx
            .recv()
            .map_err(|_| "anchors registry worker exited while reading layer".to_owned())?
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
