pub mod metrics;
pub mod storage;

use std::sync::Arc;

use dolos_cardano::CardanoLogic;
use dolos_core::{
    archive::ArchiveStore as _,
    config::{Compatibility, HistoryConfig, MempoolConfig, StorageConfig},
    *,
};
use pallas::ledger::traverse::MultiEraBlock;

pub use storage::{
    ArchiveStoreBackend, CacheBackend, MempoolBackend, StateStoreBackend, WalStoreBackend,
};

/// Type alias for the WAL store specialized for Cardano.
pub type WalAdapter = WalStoreBackend<dolos_cardano::CardanoDelta>;

pub struct TipSubscription {
    replay: Vec<(ChainPoint, RawBlock)>,
    receiver: tokio::sync::broadcast::Receiver<TipEvent>,
}

impl dolos_core::TipSubscription for TipSubscription {
    async fn next_tip(&mut self) -> TipEvent {
        if !self.replay.is_empty() {
            let (point, block) = self.replay.pop().unwrap();
            return TipEvent::Apply(point, block);
        }

        self.receiver.recv().await.unwrap()
    }
}

#[derive(Clone)]
pub struct DomainAdapter {
    /// The configuration contract the node runs under.
    pub compatibility: Compatibility,
    pub storage_config: Arc<StorageConfig>,
    pub history_config: HistoryConfig,
    pub mempool_config: MempoolConfig,
    pub genesis: Arc<Genesis>,
    pub wal: WalAdapter,
    pub chain: Arc<std::sync::RwLock<CardanoLogic>>,
    pub state: StateStoreBackend,
    pub archive: ArchiveStoreBackend,
    pub mempool: MempoolBackend,
    pub cache: CacheBackend,
    pub tip_broadcast: tokio::sync::broadcast::Sender<TipEvent>,
    pub query_limiter: QueryLimiter,
    /// The chain tip gauges over `archive`, reporting while the domain lives.
    pub tip_gauges: Arc<dolos_core::telemetry::TipGauges>,
    /// The storage gauges over `wal` and `archive`, reporting while the
    /// domain lives.
    pub storage_gauges: Arc<metrics::StorageGauges>,
}

/// The slot and block number of the archive's tip block, if it has one.
pub fn archive_tip(archive: &ArchiveStoreBackend) -> Option<(u64, u64)> {
    let (_, body) = archive.get_tip().ok()??;
    let block = MultiEraBlock::decode(&body).ok()?;

    Some((block.slot(), block.number()))
}

/// Registers the `dolos.sync.tip.*` gauges over the archive's tip block.
pub fn tip_gauges(archive: &ArchiveStoreBackend) -> Arc<dolos_core::telemetry::TipGauges> {
    let archive = archive.clone();

    Arc::new(dolos_core::telemetry::TipGauges::register(move || {
        archive_tip(&archive)
    }))
}

/// Registers the `dolos` meter's storage gauges over `wal`, whose file is at
/// `wal_path` when it has one, and `archive`.
pub fn storage_gauges(
    wal: &WalAdapter,
    wal_path: Option<std::path::PathBuf>,
    archive: &ArchiveStoreBackend,
) -> Arc<metrics::StorageGauges> {
    Arc::new(metrics::StorageGauges::register(wal, wal_path, archive))
}

impl DomainAdapter {
    /// Gracefully shutdown all storage backends.
    ///
    /// This method should be called before the DomainAdapter goes out of scope,
    /// especially after heavy write operations like bulk imports. This ensures
    /// that storage backends complete any pending background work before being
    /// dropped.
    pub fn shutdown(&self) -> Result<(), DomainError> {
        tracing::info!("domain adapter: starting graceful shutdown");

        self.wal.shutdown().map_err(DomainError::WalError)?;
        self.state.shutdown().map_err(DomainError::StateError)?;
        self.archive.shutdown().map_err(DomainError::ArchiveError)?;

        // disposable: a failed flush only loses the entries since the last one
        if let Err(error) = self.cache.flush() {
            tracing::warn!(%error, "domain adapter: cache flush failed");
        }

        tracing::info!("domain adapter: graceful shutdown complete");
        Ok(())
    }
}

impl Domain for DomainAdapter {
    type Entity = dolos_cardano::CardanoEntity;
    type EntityDelta = dolos_cardano::CardanoDelta;
    type Chain = CardanoLogic;
    type WorkUnit = dolos_cardano::CardanoWorkUnit;
    type Wal = WalAdapter;
    type State = StateStoreBackend;
    type Archive = ArchiveStoreBackend;
    type Mempool = MempoolBackend;
    type Cache = CacheBackend;
    type TipSubscription = TipSubscription;

    fn genesis(&self) -> Arc<Genesis> {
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
        &self.state
    }

    fn archive(&self) -> &Self::Archive {
        &self.archive
    }

    fn mempool(&self) -> &Self::Mempool {
        &self.mempool
    }

    fn cache(&self) -> &Self::Cache {
        &self.cache
    }

    fn storage_config(&self) -> &StorageConfig {
        &self.storage_config
    }

    fn history_config(&self) -> &HistoryConfig {
        &self.history_config
    }

    fn mempool_config(&self) -> &MempoolConfig {
        &self.mempool_config
    }

    fn watch_tip(&self, from: Option<ChainPoint>) -> Result<Self::TipSubscription, DomainError> {
        // TODO: do a more thorough analysis to understand if this approach is
        // susceptible to race conditions. Things to explore:
        // - a mutex to block the sending of events while gathering the replay.
        // - storing the previous block hash in the db to use for consistency checks.

        // We first create the receiver so that the subscriber internal ring-buffer
        // position is defined.
        let receiver = self.tip_broadcast.subscribe();

        // We then collect any gap between the from point and the current tip. This
        // assumes that no event will be sent between the creation of the receiver and
        // the collection of the replay. It holds what follows `from`, not `from`
        // itself: a client at `from` already has that block, and
        // `ChainCrawler::start` passes the WAL tip for a client with no intersect.
        // `None` replays the whole WAL.
        let replay = self
            .wal()
            .iter_blocks(from.clone(), None)?
            .filter(|(point, _)| from.as_ref() != Some(point))
            .collect::<Vec<_>>();

        Ok(TipSubscription { replay, receiver })
    }

    fn notify_tip(&self, tip: TipEvent) {
        if self.tip_broadcast.receiver_count() > 0 {
            self.tip_broadcast.send(tip).unwrap();
        }
    }
}

impl pallas::interop::utxorpc::LedgerContext for DomainAdapter {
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
