use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU32, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use dolos_core::{
    builtin::{MemoryArchiveStore, MemoryStateStore},
    ArchiveError, ArchiveIndexDelta, ArchiveStore, ArchiveWriter, BlockBody, BlockSlot, ChainPoint,
    Domain, DomainError, EraCbor, IndexRecord, LogEntry, LogKey, LogValue, Namespace, RawBlock,
    StateError, StateStore, StateWriter, TagDimension, TagEntry, TipEvent, TxoRef, UtxoIndexDelta,
    WalError, WalStore,
};

use crate::toy_domain::{Mempool, TipSubscription, ToyDomain};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TestFault {
    #[default]
    None,
    StateStoreError,
    ArchiveStoreError,
    /// Only [`StateWriter::apply_utxo_tags`] fails; every other state call
    /// succeeds.
    ///
    /// The narrow one, for a caller that has to reach a specific write and
    /// would never get there if opening the store failed too — a snapshot
    /// restore above all, which writes tags alongside each incoming UTxO
    /// batch.
    StateTagsApplyError,
    /// Only reads and scans of this namespace fail; every other state call
    /// succeeds.
    ///
    /// For a caller whose later read has to fail while an earlier one, of
    /// another entity, succeeds.
    StateNamespaceError(Namespace),
    /// Only [`ArchiveStore::get_oldest_slot`] fails; every other archive
    /// call succeeds.
    ///
    /// For a caller that must not take a failed read of the oldest slot for
    /// an empty archive while its other archive reads still answer.
    ArchiveOldestSlotError,
    WalStoreError,
    GenesisError,
    /// The process dies after this many store commits: the first `n` state or
    /// archive commits land, and every later one fails without writing.
    ///
    /// Counted across both stores of one [`FaultyToyDomain`], so a test can
    /// stop a work unit between the two commits of a phase, whichever store
    /// that phase commits first.
    CrashAfterCommits(u32),
    /// [`StateStore::utxos_by_tag`], [`StateStore::utxos_by_tag_page`],
    /// [`StateStore::utxos_with_tag`] and [`StateStore::get_utxos`] sleep this
    /// long before answering, as a heavy lookup on a large store would.
    SlowUtxoReads(Duration),
    /// [`StateStore::iter_entities`] sleeps this long before answering, as a
    /// scan of a large store would.
    SlowStateScans(Duration),
    /// [`StateStore::read_cursor`] answers `None`, as before the first block
    /// is applied; every other call succeeds.
    NoCursor,
}

/// Whether a commit under `fault` comes after the crash, counting it if not.
fn past_crash(fault: TestFault, commits: &AtomicU32) -> bool {
    let TestFault::CrashAfterCommits(limit) = fault else {
        return false;
    };

    commits.fetch_add(1, Ordering::SeqCst) >= limit
}

#[derive(Clone)]
pub struct FaultyToyDomain {
    inner: ToyDomain,
    genesis_override: Option<Arc<dolos_core::Genesis>>,
    state: FaultyStateStore,
    archive: FaultyArchiveStore,
    wal: FaultyWalStore,
}

impl FaultyToyDomain {
    pub fn new(inner: ToyDomain, fault: TestFault) -> Self {
        let commits = Arc::new(AtomicU32::new(0));
        let state = FaultyStateStore::counting(inner.state().clone(), fault, commits.clone());
        let archive = FaultyArchiveStore::counting(inner.archive().clone(), fault, commits);
        let wal = FaultyWalStore::new(inner.wal().clone(), fault);
        let genesis_override = match fault {
            TestFault::GenesisError => {
                let mut genesis = (*inner.genesis()).clone();
                genesis.shelley.system_start = Some("invalid-date".to_string());
                Some(Arc::new(genesis))
            }
            _ => None,
        };
        Self {
            inner,
            genesis_override,
            state,
            archive,
            wal,
        }
    }

    /// How many entity scans the state store has started.
    pub fn entity_scans(&self) -> usize {
        self.state.scans.load(Ordering::SeqCst)
    }

    /// How many scans of the entities of `ns` the state store has started.
    pub fn entity_scans_of(&self, ns: Namespace) -> usize {
        let counts = self.state.scans_by_ns.lock().expect("scan counts");
        counts.get(ns).copied().unwrap_or_default()
    }

    /// How many tx hashes the archive has looked up by
    /// [`ArchiveStore::slot_by_tx_hash`].
    pub fn tx_lookups(&self) -> usize {
        self.archive.tx_lookups.load(Ordering::SeqCst)
    }

    /// Runs `hook` after every [`StateStore::utxos_by_tag_page`] read, with the
    /// entries read and the store under the adapter, before the caller gets
    /// them: a write that lands between a listing's tag read and its value
    /// read.
    pub fn after_tag_page(
        &self,
        hook: impl FnMut(&[TagEntry], &MemoryStateStore) + Send + 'static,
    ) {
        *self.state.tag_page_hook.lock().expect("tag page hook") = Some(Box::new(hook));
    }

    /// Runs `hook` after every [`StateStore::read_entities`] read of `ns`,
    /// with the store under the adapter, before the caller gets the values: a
    /// write that lands between two reads of one lookup.
    pub fn after_entity_read(
        &self,
        ns: Namespace,
        hook: impl FnMut(&MemoryStateStore) + Send + 'static,
    ) {
        *self
            .state
            .entity_read_hook
            .lock()
            .expect("entity read hook") = Some((ns, Box::new(hook)));
    }

    /// Runs `hook` once, after the next [`ArchiveStore::entity_slots`] read
    /// answers and before the caller gets the slots: a write that lands
    /// between a lookup's index read and its next read.
    pub fn after_entity_slots(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .archive
            .entity_slots_hook
            .lock()
            .expect("entity slots hook") = Some(Box::new(hook));
    }

    /// Runs `hook` once, after the next [`ArchiveStore::read_logs`] read
    /// answers and before the caller gets the rows: a seal that lands between
    /// a read of sealed rows and the reader's next read.
    pub fn after_read_logs(&self, hook: impl FnOnce() + Send + 'static) {
        *self.archive.read_logs_hook.lock().expect("read logs hook") = Some(Box::new(hook));
    }

    /// Runs `hook` after every [`ArchiveStore::entity_slots`] read, before the
    /// caller gets the slots, and at once for reads that run at once: how many
    /// readers are in flight.
    pub fn during_entity_slots(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self
            .archive
            .each_entity_slots_hook
            .lock()
            .expect("entity slots hook") = Some(Arc::new(hook));
    }
}

type TagPageHook = Box<dyn FnMut(&[TagEntry], &MemoryStateStore) + Send>;

type EntityReadHook = (Namespace, Box<dyn FnMut(&MemoryStateStore) + Send>);

type EntitySlotsHook = Box<dyn FnOnce() + Send>;

type ReadLogsHook = Box<dyn FnOnce() + Send>;

type EachEntitySlotsHook = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone)]
pub struct FaultyStateStore {
    inner: MemoryStateStore,
    fault: TestFault,
    commits: Arc<AtomicU32>,
    scans: Arc<AtomicUsize>,
    scans_by_ns: Arc<Mutex<HashMap<Namespace, usize>>>,
    tag_page_hook: Arc<Mutex<Option<TagPageHook>>>,
    entity_read_hook: Arc<Mutex<Option<EntityReadHook>>>,
}

impl FaultyStateStore {
    pub fn new(inner: MemoryStateStore, fault: TestFault) -> Self {
        Self::counting(inner, fault, Default::default())
    }

    fn counting(inner: MemoryStateStore, fault: TestFault, commits: Arc<AtomicU32>) -> Self {
        Self {
            inner,
            fault,
            commits,
            scans: Default::default(),
            scans_by_ns: Default::default(),
            tag_page_hook: Default::default(),
            entity_read_hook: Default::default(),
        }
    }

    fn should_fault_ns(&self, ns: dolos_core::Namespace) -> bool {
        self.should_fault() || self.fault == TestFault::StateNamespaceError(ns)
    }

    fn should_fault(&self) -> bool {
        matches!(self.fault, TestFault::StateStoreError)
    }

    fn fault_err(&self) -> StateError {
        StateError::InternalStoreError("fault injection: state store".into())
    }

    fn slow_utxo_read(&self) {
        if let TestFault::SlowUtxoReads(delay) = self.fault {
            std::thread::sleep(delay);
        }
    }

    fn slow_state_scan(&self) {
        if let TestFault::SlowStateScans(delay) = self.fault {
            std::thread::sleep(delay);
        }
    }
}

impl StateStore for FaultyStateStore {
    type EntityIter = <MemoryStateStore as StateStore>::EntityIter;
    type EntityValueIter = <MemoryStateStore as StateStore>::EntityValueIter;
    type UtxoIter = <MemoryStateStore as StateStore>::UtxoIter;
    type Writer = FaultyStateWriter;

    fn read_cursor(&self) -> Result<Option<ChainPoint>, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        if matches!(self.fault, TestFault::NoCursor) {
            return Ok(None);
        }
        self.inner.read_cursor()
    }

    fn read_entities(
        &self,
        ns: dolos_core::Namespace,
        keys: &[&dolos_core::EntityKey],
    ) -> Result<Vec<Option<dolos_core::EntityValue>>, StateError> {
        if self.should_fault_ns(ns) {
            return Err(self.fault_err());
        }
        let values = self.inner.read_entities(ns, keys)?;

        if let Some((hooked, hook)) = self
            .entity_read_hook
            .lock()
            .expect("entity read hook")
            .as_mut()
        {
            if *hooked == ns {
                hook(&self.inner);
            }
        }

        Ok(values)
    }

    fn start_writer(&self) -> Result<Self::Writer, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        Ok(FaultyStateWriter {
            inner: self.inner.start_writer()?,
            fault: self.fault,
            commits: self.commits.clone(),
        })
    }

    fn iter_entities(
        &self,
        ns: dolos_core::Namespace,
        range: dolos_core::KeyRange,
    ) -> Result<Self::EntityIter, StateError> {
        if self.should_fault_ns(ns) {
            return Err(self.fault_err());
        }
        self.scans.fetch_add(1, Ordering::SeqCst);
        *self
            .scans_by_ns
            .lock()
            .expect("scan counts")
            .entry(ns)
            .or_default() += 1;
        self.slow_state_scan();
        self.inner.iter_entities(ns, range)
    }

    fn iter_entity_values(
        &self,
        ns: dolos_core::Namespace,
        key: impl AsRef<[u8]>,
    ) -> Result<Self::EntityValueIter, StateError> {
        if self.should_fault_ns(ns) {
            return Err(self.fault_err());
        }
        self.inner.iter_entity_values(ns, key)
    }

    fn get_utxos(&self, refs: Vec<dolos_core::TxoRef>) -> Result<dolos_core::UtxoMap, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.slow_utxo_read();
        self.inner.get_utxos(refs)
    }

    fn utxos_by_tag(
        &self,
        dimension: TagDimension,
        key: &[u8],
    ) -> Result<dolos_core::UtxoSet, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.slow_utxo_read();
        self.inner.utxos_by_tag(dimension, key)
    }

    fn utxos_by_tag_page(
        &self,
        dimension: TagDimension,
        key: &[u8],
        order: dolos_core::TagOrder,
        start: dolos_core::TagStart,
        count: usize,
    ) -> Result<Vec<TagEntry>, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.slow_utxo_read();
        let entries = self
            .inner
            .utxos_by_tag_page(dimension, key, order, start, count)?;

        if let Some(hook) = self.tag_page_hook.lock().expect("tag page hook").as_mut() {
            hook(&entries, &self.inner);
        }

        Ok(entries)
    }

    fn utxos_with_tag(
        &self,
        dimension: TagDimension,
        key: &[u8],
        entries: Vec<TagEntry>,
    ) -> Result<Vec<TagEntry>, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.slow_utxo_read();
        self.inner.utxos_with_tag(dimension, key, entries)
    }

    fn iter_utxos(&self) -> Result<Self::UtxoIter, StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_utxos()
    }

    fn persist(&self) -> Result<(), StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.persist()
    }

    fn require_format(&self, format: u32) -> Result<(), StateError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.require_format(format)
    }
}

pub struct FaultyStateWriter {
    inner: <MemoryStateStore as StateStore>::Writer,
    fault: TestFault,
    commits: Arc<AtomicU32>,
}

impl StateWriter for FaultyStateWriter {
    fn set_cursor(&self, cursor: ChainPoint) -> Result<(), StateError> {
        self.inner.set_cursor(cursor)
    }

    fn write_entity(
        &self,
        ns: Namespace,
        key: &dolos_core::EntityKey,
        value: &dolos_core::EntityValue,
    ) -> Result<(), StateError> {
        self.inner.write_entity(ns, key, value)
    }

    fn delete_entity(&self, ns: Namespace, key: &dolos_core::EntityKey) -> Result<(), StateError> {
        self.inner.delete_entity(ns, key)
    }

    fn apply_utxoset(&self, delta: &dolos_core::UtxoSetDelta) -> Result<(), StateError> {
        self.inner.apply_utxoset(delta)
    }

    fn apply_utxo_tags(&self, delta: &UtxoIndexDelta) -> Result<(), StateError> {
        if matches!(self.fault, TestFault::StateTagsApplyError) {
            return Err(StateError::InternalStoreError(
                "fault injection: state tags apply".into(),
            ));
        }
        self.inner.apply_utxo_tags(delta)
    }

    fn undo_utxo_tags(&self, delta: &UtxoIndexDelta) -> Result<(), StateError> {
        self.inner.undo_utxo_tags(delta)
    }

    fn require_format(&self, format: u32) -> Result<(), StateError> {
        self.inner.require_format(format)
    }

    fn commit(self) -> Result<(), StateError> {
        if past_crash(self.fault, &self.commits) {
            return Err(StateError::InternalStoreError(
                "fault injection: crashed before state commit".into(),
            ));
        }
        self.inner.commit()
    }
}

#[derive(Clone)]
pub struct FaultyArchiveStore {
    inner: MemoryArchiveStore,
    fault: TestFault,
    commits: Arc<AtomicU32>,
    tx_lookups: Arc<AtomicUsize>,
    entity_slots_hook: Arc<Mutex<Option<EntitySlotsHook>>>,
    each_entity_slots_hook: Arc<Mutex<Option<EachEntitySlotsHook>>>,
    read_logs_hook: Arc<Mutex<Option<ReadLogsHook>>>,
}

impl FaultyArchiveStore {
    pub fn new(inner: MemoryArchiveStore, fault: TestFault) -> Self {
        Self::counting(inner, fault, Default::default())
    }

    fn counting(inner: MemoryArchiveStore, fault: TestFault, commits: Arc<AtomicU32>) -> Self {
        Self {
            inner,
            fault,
            commits,
            tx_lookups: Default::default(),
            entity_slots_hook: Default::default(),
            each_entity_slots_hook: Default::default(),
            read_logs_hook: Default::default(),
        }
    }

    fn should_fault(&self) -> bool {
        matches!(self.fault, TestFault::ArchiveStoreError)
    }

    fn fault_err(&self) -> ArchiveError {
        ArchiveError::InternalError("fault injection: archive store".into())
    }
}

impl ArchiveStore for FaultyArchiveStore {
    type BlockIter<'a> = <MemoryArchiveStore as ArchiveStore>::BlockIter<'a>;
    type Writer = FaultyArchiveWriter;
    type LogIter = <MemoryArchiveStore as ArchiveStore>::LogIter;
    type EntityValueIter = <MemoryArchiveStore as ArchiveStore>::EntityValueIter;
    type SlotIter = <MemoryArchiveStore as ArchiveStore>::SlotIter;
    type TagIter = <MemoryArchiveStore as ArchiveStore>::TagIter;
    type ExactIter = <MemoryArchiveStore as ArchiveStore>::ExactIter;
    type EntityRecordIter = <MemoryArchiveStore as ArchiveStore>::EntityRecordIter;

    fn start_writer(&self) -> Result<Self::Writer, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        Ok(FaultyArchiveWriter {
            inner: self.inner.start_writer()?,
            fault: self.fault,
            commits: self.commits.clone(),
        })
    }

    fn read_logs(
        &self,
        ns: Namespace,
        keys: &[&LogKey],
    ) -> Result<Vec<Option<dolos_core::EntityValue>>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        let rows = self.inner.read_logs(ns, keys)?;

        let hook = self.read_logs_hook.lock().expect("read logs hook").take();

        if let Some(hook) = hook {
            hook();
        }

        Ok(rows)
    }

    fn iter_logs(
        &self,
        ns: Namespace,
        range: dolos_core::KeyRange,
    ) -> Result<Self::LogIter, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_logs(ns, range)
    }

    fn get_block_by_slot(&self, slot: &BlockSlot) -> Result<Option<BlockBody>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.get_block_by_slot(slot)
    }

    fn get_blocks_by_slot(&self, slot: &BlockSlot) -> Result<Vec<BlockBody>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.get_blocks_by_slot(slot)
    }

    fn get_range<'a>(
        &self,
        from: Option<BlockSlot>,
        to: Option<BlockSlot>,
    ) -> Result<Self::BlockIter<'a>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.get_range(from, to)
    }

    fn blocks_after<'a>(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.blocks_after(point)
    }

    fn blocks_before<'a>(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.blocks_before(point)
    }

    fn block_after(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.block_after(point)
    }

    fn block_before(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.block_before(point)
    }

    fn find_intersect(&self, intersect: &[ChainPoint]) -> Result<Option<ChainPoint>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.find_intersect(intersect)
    }

    fn get_tip(&self) -> Result<Option<(BlockSlot, BlockBody)>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.get_tip()
    }

    fn get_oldest_slot(&self) -> Result<Option<BlockSlot>, ArchiveError> {
        if self.should_fault() || matches!(self.fault, TestFault::ArchiveOldestSlotError) {
            return Err(self.fault_err());
        }
        self.inner.get_oldest_slot()
    }

    fn prune_history(
        &self,
        max_slots: u64,
        max_prune_slots: Option<u64>,
        max_prune_index_rows: Option<u64>,
    ) -> Result<bool, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner
            .prune_history(max_slots, max_prune_slots, max_prune_index_rows)
    }

    fn truncate_front(&self, after: &ChainPoint) -> Result<(), ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.truncate_front(after)
    }

    fn persist(&self) -> Result<(), ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.persist()
    }

    fn require_format(&self, format: u32) -> Result<(), ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.require_format(format)
    }

    fn slot_by_block_hash(&self, hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.slot_by_block_hash(hash)
    }

    fn slot_by_block_number(&self, number: u64) -> Result<Option<BlockSlot>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.slot_by_block_number(number)
    }

    fn slot_by_tx_hash(&self, hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.tx_lookups.fetch_add(1, Ordering::SeqCst);
        self.inner.slot_by_tx_hash(hash)
    }

    fn entity_slots(
        &self,
        kind: dolos_core::EntityKind,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<BlockSlot>>, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        let slots = self.inner.entity_slots(kind, keys)?;

        let hook = self
            .entity_slots_hook
            .lock()
            .expect("entity slots hook")
            .take();

        if let Some(hook) = hook {
            hook();
        }

        // cloned out, so that readers in flight run it at once
        let each = self
            .each_entity_slots_hook
            .lock()
            .expect("entity slots hook")
            .clone();

        if let Some(each) = each {
            each();
        }

        Ok(slots)
    }

    fn slots_by_tag(
        &self,
        dimension: TagDimension,
        key: &[u8],
        start: BlockSlot,
        end: BlockSlot,
    ) -> Result<Self::SlotIter, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.slots_by_tag(dimension, key, start, end)
    }

    fn iter_archive_tags(
        &self,
        dimensions: &[TagDimension],
        slots: std::ops::Range<BlockSlot>,
    ) -> Result<Self::TagIter, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_archive_tags(dimensions, slots)
    }

    fn iter_exact_records(
        &self,
        slots: std::ops::Range<BlockSlot>,
    ) -> Result<Self::ExactIter, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_exact_records(slots)
    }

    fn iter_entity_records(
        &self,
        kinds: &[dolos_core::EntityKind],
        slots: std::ops::Range<BlockSlot>,
    ) -> Result<Self::EntityRecordIter, ArchiveError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_entity_records(kinds, slots)
    }
}

pub struct FaultyArchiveWriter {
    inner: <MemoryArchiveStore as ArchiveStore>::Writer,
    fault: TestFault,
    commits: Arc<AtomicU32>,
}

impl ArchiveWriter for FaultyArchiveWriter {
    fn apply(&self, point: &ChainPoint, block: &RawBlock) -> Result<(), ArchiveError> {
        self.inner.apply(point, block)
    }

    fn apply_index(&self, deltas: &[ArchiveIndexDelta]) -> Result<(), ArchiveError> {
        self.inner.apply_index(deltas)
    }

    fn undo_index(&self, deltas: &[ArchiveIndexDelta]) -> Result<(), ArchiveError> {
        self.inner.undo_index(deltas)
    }

    fn append_prehashed(
        &self,
        records: impl IntoIterator<Item = IndexRecord>,
    ) -> Result<(), ArchiveError> {
        self.inner.append_prehashed(records)
    }

    fn write_log(
        &self,
        ns: Namespace,
        key: &LogKey,
        value: &dolos_core::EntityValue,
    ) -> Result<(), ArchiveError> {
        self.inner.write_log(ns, key, value)
    }

    fn delete_log(&self, ns: Namespace, key: &LogKey) -> Result<(), ArchiveError> {
        self.inner.delete_log(ns, key)
    }

    fn undo(&self, point: &ChainPoint) -> Result<(), ArchiveError> {
        self.inner.undo(point)
    }

    fn write_entity(
        &self,
        kind: dolos_core::EntityKind,
        key: &[u8],
        slot: BlockSlot,
    ) -> Result<(), ArchiveError> {
        self.inner.write_entity(kind, key, slot)
    }

    fn require_format(&self, format: u32) -> Result<(), ArchiveError> {
        self.inner.require_format(format)
    }

    fn commit(self) -> Result<(), ArchiveError> {
        if past_crash(self.fault, &self.commits) {
            return Err(ArchiveError::InternalError(
                "fault injection: crashed before archive commit".into(),
            ));
        }
        self.inner.commit()
    }
}

#[derive(Clone)]
pub struct FaultyWalStore {
    inner: dolos_redb3::wal::RedbWalStore<dolos_cardano::CardanoDelta>,
    fault: TestFault,
}

impl FaultyWalStore {
    pub fn new(
        inner: dolos_redb3::wal::RedbWalStore<dolos_cardano::CardanoDelta>,
        fault: TestFault,
    ) -> Self {
        Self { inner, fault }
    }

    fn should_fault(&self) -> bool {
        matches!(self.fault, TestFault::WalStoreError)
    }

    fn fault_err(&self) -> WalError {
        WalError::internal("fault injection: wal store")
    }
}

impl WalStore for FaultyWalStore {
    type Delta = dolos_cardano::CardanoDelta;
    type LogIterator<'a> =
        <dolos_redb3::wal::RedbWalStore<dolos_cardano::CardanoDelta> as WalStore>::LogIterator<'a>;
    type BlockIterator<'a> =
        <dolos_redb3::wal::RedbWalStore<dolos_cardano::CardanoDelta> as WalStore>::BlockIterator<
            'a,
        >;

    fn reset_to(&self, point: &ChainPoint) -> Result<(), WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.reset_to(point)
    }

    fn truncate_front(&self, after: &ChainPoint) -> Result<(), WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.truncate_front(after)
    }

    fn remove_points(&self, points: &[ChainPoint]) -> Result<(), WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        WalStore::remove_points(&self.inner, points)
    }

    fn prune_history(&self, max_slots: u64, max_prune: Option<u64>) -> Result<bool, WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner
            .prune_history(max_slots, max_prune)
            .map_err(WalError::from)
    }

    fn locate_point(&self, around: BlockSlot) -> Result<Option<ChainPoint>, WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.locate_point(around)
    }

    fn read_entry(&self, key: &ChainPoint) -> Result<Option<LogValue<Self::Delta>>, WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.read_entry(key)
    }

    fn iter_logs<'a>(
        &self,
        start: Option<ChainPoint>,
        end: Option<ChainPoint>,
    ) -> Result<Self::LogIterator<'a>, WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_logs(start, end)
    }

    fn iter_blocks<'a>(
        &self,
        start: Option<ChainPoint>,
        end: Option<ChainPoint>,
    ) -> Result<Self::BlockIterator<'a>, WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.iter_blocks(start, end)
    }

    fn append_entries(&self, logs: Vec<LogEntry<Self::Delta>>) -> Result<(), WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.append_entries(&logs).map_err(WalError::from)
    }

    fn remove_entries(&mut self, after: &ChainPoint) -> Result<(), WalError> {
        if self.should_fault() {
            return Err(self.fault_err());
        }
        self.inner.remove_entries(after)
    }
}

impl Domain for FaultyToyDomain {
    type Entity = dolos_cardano::CardanoEntity;
    type EntityDelta = dolos_cardano::CardanoDelta;
    type Wal = FaultyWalStore;
    type Archive = FaultyArchiveStore;
    type State = FaultyStateStore;
    type Chain = dolos_cardano::CardanoLogic;
    type WorkUnit = dolos_cardano::CardanoWorkUnit;
    type TipSubscription = TipSubscription;
    type Mempool = Mempool;
    type Cache = <ToyDomain as Domain>::Cache;

    fn storage_config(&self) -> &dolos_core::config::StorageConfig {
        self.inner.storage_config()
    }

    fn history_config(&self) -> &dolos_core::config::HistoryConfig {
        self.inner.history_config()
    }

    fn mempool_config(&self) -> &dolos_core::config::MempoolConfig {
        self.inner.mempool_config()
    }

    fn genesis(&self) -> Arc<dolos_core::Genesis> {
        self.genesis_override
            .as_ref()
            .cloned()
            .unwrap_or_else(|| self.inner.genesis())
    }

    fn query_limiter(&self) -> &dolos_core::QueryLimiter {
        self.inner.query_limiter()
    }

    fn read_chain(&self) -> std::sync::RwLockReadGuard<'_, Self::Chain> {
        self.inner.read_chain()
    }

    fn write_chain(&self) -> std::sync::RwLockWriteGuard<'_, Self::Chain> {
        self.inner.write_chain()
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
        self.inner.mempool()
    }

    fn cache(&self) -> &Self::Cache {
        self.inner.cache()
    }

    fn watch_tip(&self, from: Option<ChainPoint>) -> Result<Self::TipSubscription, DomainError> {
        self.inner.watch_tip(from)
    }

    fn notify_tip(&self, tip: TipEvent) {
        self.inner.notify_tip(tip)
    }
}

impl pallas::interop::utxorpc::LedgerContext for FaultyToyDomain {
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
