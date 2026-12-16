use crate::{make_custom_utxo_delta, TestAddress, UtxoGenerator};
use dolos_cardano::indexes::utxo_index_delta_from_utxo_delta;
use dolos_core::{
    builtin::{MemoryArchiveStore, MemoryStateStore},
    config::{CacheConfig, HistoryConfig, MempoolConfig, StorageConfig},
    sync::execute_work_unit,
    BootstrapExt, *,
};
use dolos_redb3::cache::RedbCacheTier;
use std::sync::Arc;
use std::sync::RwLock;

/// A bare in-memory state store with the Cardano schema and no cursor —
/// the "genesis never ran" starting condition, typed as `ToyDomain`'s
/// state so domain-generic code can run against it.
pub fn empty_state_store() -> MemoryStateStore {
    MemoryStateStore::new()
}

pub fn seed_random_memory_store(utxo_generator: impl UtxoGenerator) -> impl StateStore {
    let store = MemoryStateStore::new();

    let everyone = TestAddress::everyone();
    let utxos_per_address = 2..4;

    let delta = make_custom_utxo_delta(everyone, utxos_per_address, utxo_generator);

    let writer = store.start_writer().unwrap();
    writer.apply_utxoset(&delta).unwrap();
    writer.commit().unwrap();

    store
}

#[derive(Clone)]
pub struct Mempool {
    pending: Arc<RwLock<Vec<MempoolTx>>>,
}

impl Default for Mempool {
    fn default() -> Self {
        Self {
            pending: Arc::new(RwLock::new(Vec::new())),
        }
    }
}

pub struct EmptyMempoolStream;

impl futures_core::Stream for EmptyMempoolStream {
    type Item = Result<MempoolEvent, MempoolError>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(None)
    }
}

impl dolos_core::MempoolStore for Mempool {
    type Stream = EmptyMempoolStream;

    fn receive(&self, tx: MempoolTx) -> Result<(), MempoolError> {
        let mut pending = self.pending.write().map_err(|_| {
            MempoolError::Internal(Box::new(std::io::Error::other("mempool lock poisoned")))
        })?;
        pending.push(tx);
        Ok(())
    }

    fn has_pending(&self) -> bool {
        self.pending.read().map(|p| !p.is_empty()).unwrap_or(false)
    }

    fn peek_pending(&self) -> Vec<MempoolTx> {
        self.pending.read().map(|p| p.to_vec()).unwrap_or_default()
    }

    fn count(&self) -> MempoolCount {
        MempoolCount {
            pending: self.pending.read().map(|p| p.len()).unwrap_or(0),
            inflight: 0,
        }
    }

    fn mark_inflight(&self, _hashes: &[TxHash]) -> Result<(), MempoolError> {
        Ok(())
    }

    fn mark_acknowledged(&self, _hashes: &[TxHash]) -> Result<(), MempoolError> {
        Ok(())
    }

    fn requeue_propagated(&self, _except: &[TxHash]) -> Result<(), MempoolError> {
        Ok(())
    }

    fn find_inflight(&self, _tx_hash: &TxHash) -> Option<MempoolTx> {
        None
    }

    fn peek_inflight(&self) -> Vec<MempoolTx> {
        vec![]
    }

    fn confirm(
        &self,
        _point: &ChainPoint,
        _seen_txs: &[TxHash],
        _unseen_txs: &[TxHash],
        _finalize_threshold: u32,
        _drop_threshold: u32,
    ) -> Result<(), MempoolError> {
        Ok(())
    }

    fn check_status(&self, tx_hash: &TxHash) -> TxStatus {
        let stage = if let Ok(pending) = self.pending.read() {
            if pending.iter().any(|tx| &tx.hash == tx_hash) {
                MempoolTxStage::Pending
            } else {
                MempoolTxStage::Unknown
            }
        } else {
            MempoolTxStage::Unknown
        };

        TxStatus {
            stage,
            confirmations: 0,
            non_confirmations: 0,
            confirmed_at: None,
        }
    }

    fn dump_finalized(&self, _cursor: u64, _limit: usize) -> dolos_core::MempoolPage {
        dolos_core::MempoolPage {
            items: vec![],
            next_cursor: None,
        }
    }

    fn subscribe(&self) -> Self::Stream {
        EmptyMempoolStream
    }
}

/// The state and archive backends a [`ToyDomain`] is bound to.
///
/// A binding, not a variant: there is one harness domain, and this is the axis
/// along which it is pointed at a backend. The two implementations below are
/// the two the node actually ships (see `adrs`/storage config), so a suite
/// running on either is running on a live configuration rather than on a
/// test-only store.
///
/// The set is one trait rather than separate parameters because the stores are
/// always chosen together, and because [`FjallStores`] has to keep a temporary
/// directory alive for all of them.
pub trait ToyStores: Clone + Send + Sync + 'static {
    type State: StateStore;
    type Archive: dolos_core::ArchiveStore;

    /// Open a fresh, empty set.
    fn open() -> Self;

    fn state(&self) -> &Self::State;
    fn archive(&self) -> &Self::Archive;
}

/// The builtin in-memory stores: the default, and what almost every suite
/// wants.
///
/// They serve the same contract as the on-disk ones — including the snapshot
/// export seam, which is why this harness cannot go back to the redb in-memory
/// store it used before — but need no filesystem, no compaction threads and no
/// cache, so building a domain costs about what allocating a map costs. A suite
/// builds hundreds of these.
#[derive(Clone)]
pub struct MemoryStores {
    state: MemoryStateStore,
    archive: MemoryArchiveStore,
}

impl ToyStores for MemoryStores {
    type State = MemoryStateStore;
    type Archive = MemoryArchiveStore;

    fn open() -> Self {
        Self {
            state: MemoryStateStore::new(),
            archive: MemoryArchiveStore::new(dolos_cardano::model::build_log_schema()),
        }
    }

    fn state(&self) -> &Self::State {
        &self.state
    }

    fn archive(&self) -> &Self::Archive {
        &self.archive
    }
}

/// The persistent stores the node runs on, in a temporary directory.
///
/// Slower to build by orders of magnitude, so this is for the tests whose
/// subject *is* the backend — above all the snapshot export's determinism
/// check, which only means anything if two different backends are asked the
/// same question.
///
/// The directory is held by the value and removed when the last clone drops,
/// which is why it is an `Arc` and not a field the caller has to keep alive.
#[derive(Clone)]
pub struct FjallStores {
    state: dolos_fjall::StateStore,
    archive: dolos_fjall::archive::ArchiveStore,
    _dir: Arc<tempfile::TempDir>,
}

impl FjallStores {
    pub fn open_in(
        parent: &std::path::Path,
        preset: dolos_fjall::Preset,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let dir = tempfile::tempdir_in(parent)?;
        let state = dolos_fjall::StateStore::open(dir.path().join("state"), preset)?;
        let archive = dolos_fjall::archive::ArchiveStore::open(
            dolos_cardano::model::build_log_schema(),
            dir.path().join("archive"),
            None,
            preset,
        )?;
        Ok(Self {
            state,
            archive,
            _dir: Arc::new(dir),
        })
    }

    /// Where the stores live: `state/` and `archive/` under it.
    pub fn path(&self) -> &std::path::Path {
        self._dir.path()
    }
}

impl ToyStores for FjallStores {
    type State = dolos_fjall::StateStore;
    type Archive = dolos_fjall::archive::ArchiveStore;

    fn open() -> Self {
        let dir = tempfile::tempdir().expect("temp dir for the fjall stores");

        let state =
            dolos_fjall::StateStore::open(dir.path().join("state"), dolos_fjall::Preset::Standard)
                .expect("opening the fjall state store");

        let archive = dolos_fjall::archive::ArchiveStore::open(
            dolos_cardano::model::build_log_schema(),
            dir.path().join("archive"),
            None,
            dolos_fjall::Preset::Standard,
        )
        .expect("opening the fjall archive store");

        Self {
            state,
            archive,
            _dir: Arc::new(dir),
        }
    }

    fn state(&self) -> &Self::State {
        &self.state
    }

    fn archive(&self) -> &Self::Archive {
        &self.archive
    }
}

/// Minimal `Domain` implementation, with the state and archive stores chosen
/// by [`ToyStores`].
///
/// Defaults to [`MemoryStores`], so `ToyDomain` unqualified is the cheap
/// in-memory harness every existing suite already binds.
#[derive(Clone)]
pub struct ToyDomain<B: ToyStores = MemoryStores> {
    wal: dolos_redb3::wal::RedbWalStore<dolos_cardano::CardanoDelta>,
    chain: Arc<RwLock<dolos_cardano::CardanoLogic>>,
    stores: B,
    mempool: Mempool,
    storage_config: StorageConfig,
    history_config: HistoryConfig,
    mempool_config: MempoolConfig,
    genesis: Arc<dolos_core::Genesis>,
    tip_broadcast: tokio::sync::broadcast::Sender<TipEvent>,
    query_limiter: QueryLimiter,
    cache: TieredCache<RedbCacheTier>,
}

impl ToyDomain<MemoryStores> {
    /// Create a new MockDomain with the provided state implementation
    pub fn new(initial_delta: Option<UtxoSetDelta>, storage_config: Option<StorageConfig>) -> Self {
        let genesis = Arc::new(dolos_cardano::include::devnet::load());
        Self::new_with_genesis(genesis, initial_delta, storage_config)
    }

    pub fn new_with_genesis(
        genesis: Arc<dolos_core::Genesis>,
        initial_delta: Option<UtxoSetDelta>,
        storage_config: Option<StorageConfig>,
    ) -> Self {
        Self::new_with_genesis_and_config(
            genesis,
            dolos_cardano::CardanoLogicConfig::default(),
            initial_delta,
            storage_config,
        )
    }

    pub fn new_with_genesis_and_config(
        genesis: Arc<dolos_core::Genesis>,
        config: dolos_cardano::CardanoLogicConfig,
        initial_delta: Option<UtxoSetDelta>,
        storage_config: Option<StorageConfig>,
    ) -> Self {
        Self::with_backend(genesis, config, initial_delta, storage_config)
    }
}

impl<B: ToyStores> ToyDomain<B> {
    pub fn with_persistent_wal(
        mut self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<Self, DomainError> {
        self.wal = dolos_redb3::wal::RedbWalStore::open(
            path,
            &dolos_core::config::RedbWalConfig::default(),
        )?;
        self.bootstrap()?;
        Ok(self)
    }

    /// The general constructor: the backend is named by the caller.
    ///
    /// `ToyDomain::new` and friends are this with [`MemoryStores`] filled in.
    /// Rust does not apply a type parameter's default to a generic impl, so the
    /// convenience names live on the memory binding and this one is the shape a
    /// caller reaches for when it wants a different backend.
    pub fn with_backend(
        genesis: Arc<dolos_core::Genesis>,
        config: dolos_cardano::CardanoLogicConfig,
        initial_delta: Option<UtxoSetDelta>,
        storage_config: Option<StorageConfig>,
    ) -> Self {
        let stores = B::open();
        Self::with_stores(genesis, config, initial_delta, storage_config, stores)
    }

    pub fn with_stores(
        genesis: Arc<dolos_core::Genesis>,
        config: dolos_cardano::CardanoLogicConfig,
        initial_delta: Option<UtxoSetDelta>,
        storage_config: Option<StorageConfig>,
        stores: B,
    ) -> Self {
        let (tip_broadcast, _) = tokio::sync::broadcast::channel(100);
        let storage_config = storage_config.unwrap_or_default();
        let query_limiter = QueryLimiter::default();
        let disk = RedbCacheTier::memory(storage_config.cache.disk_bytes()).unwrap();
        let cache = TieredCache::new(&storage_config.cache, disk, query_limiter.clone());

        let chain = dolos_cardano::CardanoLogic::initialize::<Self>(
            config.clone(),
            stores.state(),
            &genesis,
        )
        .unwrap();

        // Create the domain first (genesis work unit needs it for execution)
        let domain = Self {
            stores,
            wal: dolos_redb3::wal::RedbWalStore::memory().unwrap(),
            chain: Arc::new(RwLock::new(chain)),
            mempool: Mempool {
                pending: Arc::new(RwLock::new(Vec::new())),
            },
            storage_config,
            history_config: HistoryConfig::default(),
            mempool_config: MempoolConfig::default(),
            genesis: genesis.clone(),
            tip_broadcast,
            query_limiter,
            cache,
        };

        // Apply genesis state using the work unit pattern.
        // Note: We're bypassing the normal pop_work flow here, so we need to
        // manually trigger the cache refresh that would normally happen.
        let mut genesis_work = dolos_cardano::CardanoWorkUnit::Genesis(Box::new(
            dolos_cardano::genesis::GenesisWorkUnit::new(config, genesis),
        ));
        execute_work_unit(&domain, &mut genesis_work).unwrap();

        // Manually refresh the chain cache after genesis since we bypassed pop_work.
        // In normal operation, the cache refresh happens automatically via the
        // needs_cache_refresh flag in CardanoLogic::pop_work.
        {
            let mut chain = domain.chain.write().expect("chain lock poisoned");
            chain.refresh_cache::<Self>(domain.stores.state()).unwrap();
        }

        domain.bootstrap().unwrap();

        // Ensure the current epoch state is available as an archive log entry.
        let chain = dolos_cardano::eras::load_era_summary::<Self>(domain.stores.state()).unwrap();
        let epoch = dolos_cardano::load_epoch::<Self>(domain.stores.state()).unwrap();
        let epoch_start = chain.epoch_start(epoch.number);
        let writer = domain.stores.archive().start_writer().unwrap();
        writer.write_log_typed(epoch_start, &(), &epoch).unwrap();
        writer.commit().unwrap();

        if let Some(delta) = initial_delta {
            let writer = domain.stores.state().start_writer().unwrap();
            writer.apply_utxoset(&delta).unwrap();
            writer
                .apply_utxo_tags(&utxo_index_delta_from_utxo_delta(&delta))
                .unwrap();
            writer.commit().unwrap();
        }

        domain
    }

    /// Swap the genesis the domain serves under, keeping its stores as genesis
    /// left them: a node restarted under an edited config.
    pub fn with_genesis(mut self, genesis: Arc<dolos_core::Genesis>) -> Self {
        self.genesis = genesis;
        self
    }

    /// Override the history policy so tests can exercise archive pruning;
    /// the default keeps everything.
    pub fn with_history_config(mut self, history_config: HistoryConfig) -> Self {
        self.history_config = history_config;
        self
    }

    /// Override the query limiter so tests can bound blocking query work;
    /// clones of the domain share it. The cache is rebuilt to fill under it.
    pub fn with_query_limiter(mut self, query_limiter: QueryLimiter) -> Self {
        let disk = self.cache.disk().clone();
        self.cache = TieredCache::new(&self.storage_config.cache, disk, query_limiter.clone());
        self.query_limiter = query_limiter;
        self
    }

    /// Override the cache config, admission thresholds included. The cache is
    /// rebuilt under it, empty and with no namespace registered.
    pub fn with_cache_config(mut self, cache: CacheConfig) -> Self {
        self.storage_config.cache = cache;
        let disk = RedbCacheTier::memory(self.storage_config.cache.disk_bytes()).unwrap();
        self.cache = TieredCache::new(&self.storage_config.cache, disk, self.query_limiter.clone());
        self
    }

    /// Keeps the cache's disk tier in `dir`, as a node does, in place of
    /// memory. Reopening the directory is a restart of the cache.
    pub fn with_persistent_cache(
        self,
        dir: impl AsRef<std::path::Path>,
    ) -> Result<Self, CacheError> {
        let disk_bytes = self.storage_config.cache.disk_bytes();
        self.with_persistent_cache_within(dir, disk_bytes)
    }

    /// [`Self::with_persistent_cache`] within `disk_bytes`, a budget finer than
    /// the configuration's MiB.
    pub fn with_persistent_cache_within(
        mut self,
        dir: impl AsRef<std::path::Path>,
        disk_bytes: u64,
    ) -> Result<Self, CacheError> {
        let disk = RedbCacheTier::open(dir, disk_bytes)?;
        self.cache = TieredCache::new(&self.storage_config.cache, disk, self.query_limiter.clone());
        Ok(self)
    }
}

pub struct TipSubscription {
    replay: Vec<(ChainPoint, RawBlock)>,
    receiver: tokio::sync::broadcast::Receiver<TipEvent>,
}

impl TipSubscription {
    pub fn new(
        replay: Vec<(ChainPoint, RawBlock)>,
        receiver: tokio::sync::broadcast::Receiver<TipEvent>,
    ) -> Self {
        Self { replay, receiver }
    }
}

impl dolos_core::TipSubscription for TipSubscription {
    async fn next_tip(&mut self) -> TipEvent {
        if !self.replay.is_empty() {
            let (point, block) = self.replay.pop().unwrap();
            dbg!(&point, "running replay");
            return TipEvent::Apply(point, block);
        }

        self.receiver.recv().await.unwrap()
    }
}

impl<B: ToyStores> dolos_core::Domain for ToyDomain<B> {
    type Entity = dolos_cardano::CardanoEntity;
    type EntityDelta = dolos_cardano::CardanoDelta;
    type Wal = dolos_redb3::wal::RedbWalStore<dolos_cardano::CardanoDelta>;
    type Archive = B::Archive;
    type State = B::State;
    type Chain = dolos_cardano::CardanoLogic;
    type WorkUnit = dolos_cardano::CardanoWorkUnit;
    type TipSubscription = TipSubscription;
    type Mempool = Mempool;
    type Cache = TieredCache<RedbCacheTier>;

    fn storage_config(&self) -> &StorageConfig {
        &self.storage_config
    }

    fn history_config(&self) -> &HistoryConfig {
        &self.history_config
    }

    fn mempool_config(&self) -> &MempoolConfig {
        &self.mempool_config
    }

    fn genesis(&self) -> Arc<dolos_core::Genesis> {
        self.genesis.clone()
    }

    fn query_limiter(&self) -> &QueryLimiter {
        &self.query_limiter
    }

    fn read_chain(&self) -> std::sync::RwLockReadGuard<'_, Self::Chain> {
        self.chain.read().expect("chain lock poisoned")
    }

    fn write_chain(&self) -> std::sync::RwLockWriteGuard<'_, Self::Chain> {
        self.chain.write().expect("chain lock poisoned")
    }

    fn wal(&self) -> &Self::Wal {
        &self.wal
    }

    fn state(&self) -> &Self::State {
        self.stores.state()
    }

    fn archive(&self) -> &Self::Archive {
        self.stores.archive()
    }

    fn mempool(&self) -> &Self::Mempool {
        &self.mempool
    }

    fn cache(&self) -> &Self::Cache {
        &self.cache
    }

    fn watch_tip(&self, from: Option<ChainPoint>) -> Result<Self::TipSubscription, DomainError> {
        let receiver = self.tip_broadcast.subscribe();

        let replay = self
            .wal()
            .iter_blocks(from.clone(), None)?
            .filter(|(point, _)| match from.as_ref() {
                Some(from) => from != point,
                None => true,
            })
            .collect::<Vec<_>>();

        Ok(TipSubscription { replay, receiver })
    }

    fn notify_tip(&self, tip: TipEvent) {
        if self.tip_broadcast.receiver_count() > 0 {
            self.tip_broadcast.send(tip).unwrap();
        }
    }
}

impl<B: ToyStores> pallas::interop::utxorpc::LedgerContext for ToyDomain<B> {
    fn get_utxos(
        &self,
        refs: &[pallas::interop::utxorpc::TxoRef],
    ) -> Option<pallas::interop::utxorpc::UtxoMap> {
        let refs: Vec<TxoRef> = refs.iter().map(|x| (*x).into()).collect();
        let utxos = dolos_cardano::utxoset::resolve_utxos(self, &refs)?;

        Some(
            utxos
                .into_iter()
                .map(|(k, EraCbor(era, cbor))| {
                    let era = era.try_into().expect("era out of range");
                    (k.into(), (era, cbor))
                })
                .collect(),
        )
    }

    fn get_slot_timestamp(&self, slot: u64) -> Option<u64> {
        dolos_cardano::eras::slot_timestamp(self, slot)
    }
}
