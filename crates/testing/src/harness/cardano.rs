use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use dolos_cardano::{CardanoDelta, CardanoLogic, CardanoWorkUnit};
use dolos_core::{
    builtin::NoDiskTier,
    config::{HistoryConfig, MempoolConfig, StorageConfig},
    BootstrapExt, ChainLogic, Domain, DomainError, Genesis, MempoolError, MempoolEvent,
    MempoolStore, MempoolTx, MempoolTxStage, StateStore as CoreStateStore, TipEvent,
    TipSubscription as CoreTipSubscription, *,
};

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

pub struct Config {
    /// Writable state directory (fjall) — caller is responsible for setup.
    pub state_dir: PathBuf,
    /// Path to Mithril immutable DB directory.
    pub immutable_dir: PathBuf,
    /// Pre-loaded genesis data.
    pub genesis: Genesis,
    /// Cardano chain config (stop_epoch, custom_utxos, etc).
    pub chain: dolos_cardano::CardanoLogicConfig,
}

// ---------------------------------------------------------------------------
// Stub Mempool (same pattern as ToyDomain)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Mempool {}

pub struct MempoolStream;

impl futures_core::Stream for MempoolStream {
    type Item = Result<MempoolEvent, MempoolError>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Pending
    }
}

impl MempoolStore for Mempool {
    type Stream = MempoolStream;

    fn receive(&self, _tx: MempoolTx) -> Result<(), MempoolError> {
        Ok(())
    }

    fn has_pending(&self) -> bool {
        false
    }

    fn peek_pending(&self) -> Vec<MempoolTx> {
        vec![]
    }

    fn count(&self) -> dolos_core::MempoolCount {
        dolos_core::MempoolCount::default()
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

    fn check_status(&self, _tx_hash: &TxHash) -> TxStatus {
        TxStatus {
            stage: MempoolTxStage::Unknown,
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
        MempoolStream
    }
}

// ---------------------------------------------------------------------------
// Stub TipSubscription
// ---------------------------------------------------------------------------

pub struct StubTipSubscription;

impl CoreTipSubscription for StubTipSubscription {
    async fn next_tip(&mut self) -> TipEvent {
        std::future::pending().await
    }
}

// ---------------------------------------------------------------------------
// HarnessDomain
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct HarnessDomain {
    wal: dolos_redb3::wal::RedbWalStore<CardanoDelta>,
    chain: Arc<RwLock<CardanoLogic>>,
    state: dolos_fjall::StateStore,
    archive: dolos_core::builtin::NoOpArchiveStore,
    mempool: Mempool,
    storage_config: StorageConfig,
    history_config: HistoryConfig,
    mempool_config: MempoolConfig,
    genesis: Arc<Genesis>,
    query_limiter: QueryLimiter,
    cache: TieredCache<NoDiskTier>,
}

impl Domain for HarnessDomain {
    type Entity = dolos_cardano::CardanoEntity;
    type EntityDelta = CardanoDelta;
    type Wal = dolos_redb3::wal::RedbWalStore<CardanoDelta>;
    type Archive = dolos_core::builtin::NoOpArchiveStore;
    type State = dolos_fjall::StateStore;
    type Chain = CardanoLogic;
    type WorkUnit = CardanoWorkUnit;
    type TipSubscription = StubTipSubscription;
    type Mempool = Mempool;
    type Cache = TieredCache<NoDiskTier>;

    fn storage_config(&self) -> &StorageConfig {
        &self.storage_config
    }

    fn history_config(&self) -> &HistoryConfig {
        &self.history_config
    }

    fn mempool_config(&self) -> &MempoolConfig {
        &self.mempool_config
    }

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

    fn watch_tip(&self, _from: Option<ChainPoint>) -> Result<Self::TipSubscription, DomainError> {
        Ok(StubTipSubscription)
    }

    fn notify_tip(&self, _tip: TipEvent) {
        // no-op: we don't need tip notifications in the harness
    }
}

// ---------------------------------------------------------------------------
// LedgerHarness
// ---------------------------------------------------------------------------

pub struct LedgerHarness {
    domain: HarnessDomain,
    immutable_path: PathBuf,
}

impl LedgerHarness {
    pub fn new(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        // 1. Open fjall StateStore from provided dir
        let state =
            dolos_fjall::StateStore::open(&config.state_dir, dolos_fjall::Preset::Standard)?;

        // 3. Initialize chain logic
        let genesis = Arc::new(config.genesis);
        let chain = CardanoLogic::initialize::<HarnessDomain>(config.chain, &state, &genesis)?;

        // 4. Assemble domain
        let storage_config = StorageConfig::default();
        let query_limiter = QueryLimiter::default();
        let cache = TieredCache::memory(&storage_config.cache, query_limiter.clone());

        let domain = HarnessDomain {
            wal: dolos_redb3::wal::RedbWalStore::memory()?,
            chain: Arc::new(RwLock::new(chain)),
            state,
            archive: dolos_core::builtin::NoOpArchiveStore,
            mempool: Mempool {},
            storage_config,
            history_config: HistoryConfig::default(),
            mempool_config: MempoolConfig::default(),
            genesis,
            query_limiter,
            cache,
        };

        // 5. Bootstrap (integrity check + drain pending work)
        domain.bootstrap()?;

        Ok(Self {
            domain,
            immutable_path: config.immutable_dir,
        })
    }

    /// Process blocks from the immutable DB, calling `on_work` after each
    /// shard's commit phase, plus once more after `finalize()` completes.
    /// Uses the import lifecycle (skips WAL, no tip events).
    ///
    /// The `u32` argument is a phase marker: values `0..work.total_shards()`
    /// are per-shard callbacks; the value `work.total_shards()` is the
    /// post-finalize callback. For non-sharded work units the callback
    /// fires twice — at `0` (after the single shard) and at `1` (after
    /// finalize).
    pub fn run<F>(
        &self,
        chunk_size: usize,
        mut on_work: F,
    ) -> Result<(), Box<dyn std::error::Error>>
    where
        F: FnMut(&HarnessDomain, &CardanoWorkUnit, u32),
    {
        use pallas::network::miniprotocols::Point;

        let cursor = self
            .domain
            .state
            .read_cursor()?
            .map(|c| c.try_into().unwrap())
            .unwrap_or(Point::Origin);

        let mut iter = pallas::interop::hardano::storage::immutable::read_blocks_from_point(
            &self.immutable_path,
            cursor.clone(),
        )?;

        // Skip first block when resuming (cursor points at last processed block)
        if cursor != Point::Origin {
            iter.next();
        }

        for chunk in itertools::Itertools::chunks(iter, chunk_size).into_iter() {
            let raw_blocks: Vec<_> = chunk.collect::<Result<Vec<_>, _>>()?;
            let raw_blocks: Vec<_> = raw_blocks.into_iter().map(Arc::new).collect();

            // Feed blocks and process work units one at a time for callback
            for block in raw_blocks {
                // Check capacity under a short-lived lock, then drop before
                // calling drain_with_callback which re-acquires the same lock.
                let can_receive = self.domain.write_chain().can_receive_block();
                if !can_receive && self.drain_with_callback(&mut on_work)? {
                    return Ok(());
                }
                self.domain.write_chain().receive_block(block)?;
                if self.drain_with_callback(&mut on_work)? {
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    fn drain_with_callback<F>(&self, on_work: &mut F) -> Result<bool, Box<dyn std::error::Error>>
    where
        F: FnMut(&HarnessDomain, &CardanoWorkUnit, u32),
    {
        loop {
            let work = {
                let mut chain = self.domain.write_chain();
                chain.pop_work(&self.domain)
            };

            let Some(mut work) = work else { break };

            // Use import-style execution (no WAL, no tip notify), per the
            // shard-aware WorkUnit lifecycle.
            use dolos_core::WorkUnit;
            WorkUnit::<HarnessDomain>::initialize(&mut work, &self.domain)?;

            let total_shards = WorkUnit::<HarnessDomain>::total_shards(&work).get();
            for shard in 0..total_shards {
                WorkUnit::<HarnessDomain>::load(&mut work, &self.domain, shard)?;
                WorkUnit::<HarnessDomain>::compute(&mut work, shard)?;

                match WorkUnit::<HarnessDomain>::commit_state(&mut work, &self.domain, shard) {
                    Ok(()) => {}
                    Err(DomainError::StopEpochReached) => return Ok(true),
                    Err(e) => return Err(e.into()),
                }

                WorkUnit::<HarnessDomain>::commit_archive(&mut work, &self.domain, shard)?;

                on_work(&self.domain, &work, shard);
            }

            WorkUnit::<HarnessDomain>::finalize(&mut work, &self.domain)?;

            // Post-finalize callback: index `total_shards` is the sentinel
            // that signals "all shards plus finalize have run" — used by
            // tests that need to introspect global teardown state.
            on_work(&self.domain, &work, total_shards);
        }

        Ok(false)
    }

    pub fn state(&self) -> &dolos_fjall::StateStore {
        &self.domain.state
    }

    pub fn domain(&self) -> &HarnessDomain {
        &self.domain
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;

    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let dest_path = dst.join(entry.file_name());

        if file_type.is_dir() {
            copy_dir_recursive(&entry.path(), &dest_path)?;
        } else {
            std::fs::copy(entry.path(), &dest_path)?;
        }
    }

    Ok(())
}
