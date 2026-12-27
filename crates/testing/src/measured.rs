use std::{
    ops::Range,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use dolos_core::{
    archive::Skippable, ArchiveError, ArchiveStore, BlockBody, BlockSlot, ChainPoint, EntityKey,
    EntityValue, LogKey, Namespace, StateError, StateStore, TagDimension, TagEntry, TagOrder,
    TagStart, TxoRef, UtxoMap, UtxoSet,
};
use serde::Serialize;

use crate::toy_domain::ToyStores;

#[derive(Clone, Default)]
pub struct WorkCounters {
    pub log_rows: Arc<AtomicU64>,
    pub log_reads: Arc<AtomicU64>,
    pub block_reads: Arc<AtomicU64>,
    pub tip_reads: Arc<AtomicU64>,
    pub decoded_bytes: Arc<AtomicU64>,
    pub exact_lookups: Arc<AtomicU64>,
    pub tag_candidates: Arc<AtomicU64>,
    pub state_entities: Arc<AtomicU64>,
    pub utxo_refs: Arc<AtomicU64>,
    pub utxo_reads: Arc<AtomicU64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WorkSnapshot {
    pub log_rows: u64,
    pub log_reads: u64,
    pub block_reads: u64,
    pub tip_reads: u64,
    pub decoded_bytes: u64,
    pub exact_lookups: u64,
    pub tag_candidates: u64,
    pub state_entities: u64,
    pub utxo_refs: u64,
    pub utxo_reads: u64,
}

impl WorkCounters {
    pub fn snapshot(&self) -> WorkSnapshot {
        WorkSnapshot {
            log_rows: self.log_rows.load(Ordering::Relaxed),
            log_reads: self.log_reads.load(Ordering::Relaxed),
            block_reads: self.block_reads.load(Ordering::Relaxed),
            tip_reads: self.tip_reads.load(Ordering::Relaxed),
            decoded_bytes: self.decoded_bytes.load(Ordering::Relaxed),
            exact_lookups: self.exact_lookups.load(Ordering::Relaxed),
            tag_candidates: self.tag_candidates.load(Ordering::Relaxed),
            state_entities: self.state_entities.load(Ordering::Relaxed),
            utxo_refs: self.utxo_refs.load(Ordering::Relaxed),
            utxo_reads: self.utxo_reads.load(Ordering::Relaxed),
        }
    }

    pub fn reset(&self) {
        self.log_rows.store(0, Ordering::Relaxed);
        self.log_reads.store(0, Ordering::Relaxed);
        self.block_reads.store(0, Ordering::Relaxed);
        self.tip_reads.store(0, Ordering::Relaxed);
        self.decoded_bytes.store(0, Ordering::Relaxed);
        self.exact_lookups.store(0, Ordering::Relaxed);
        self.tag_candidates.store(0, Ordering::Relaxed);
        self.state_entities.store(0, Ordering::Relaxed);
        self.utxo_refs.store(0, Ordering::Relaxed);
        self.utxo_reads.store(0, Ordering::Relaxed);
    }

    fn body(&self, body: &[u8]) {
        self.block_reads.fetch_add(1, Ordering::Relaxed);
        self.decoded_bytes
            .fetch_add(body.len() as u64, Ordering::Relaxed);
    }
}

pub struct CountedIter<Inner> {
    inner: Inner,
    count: Arc<AtomicU64>,
}

impl<Inner: Iterator> Iterator for CountedIter<Inner> {
    type Item = Inner::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next()?;
        self.count.fetch_add(1, Ordering::Relaxed);
        Some(item)
    }
}

impl<Inner: DoubleEndedIterator> DoubleEndedIterator for CountedIter<Inner> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let item = self.inner.next_back()?;
        self.count.fetch_add(1, Ordering::Relaxed);
        Some(item)
    }
}

pub struct CountedBlocks<Inner> {
    inner: Inner,
    counters: WorkCounters,
}

impl<Inner: Iterator<Item = (BlockSlot, BlockBody)>> Iterator for CountedBlocks<Inner> {
    type Item = (BlockSlot, BlockBody);

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next()?;
        self.counters.body(&item.1);
        Some(item)
    }
}

impl<Inner: DoubleEndedIterator<Item = (BlockSlot, BlockBody)>> DoubleEndedIterator
    for CountedBlocks<Inner>
{
    fn next_back(&mut self) -> Option<Self::Item> {
        let item = self.inner.next_back()?;
        self.counters.body(&item.1);
        Some(item)
    }
}

impl<Inner: Skippable> Skippable for CountedBlocks<Inner> {
    fn skip_forward(&mut self, count: usize) {
        self.inner.skip_forward(count);
    }

    fn skip_backward(&mut self, count: usize) {
        self.inner.skip_backward(count);
    }
}

#[derive(Clone)]
pub struct MeasuredArchive<Inner> {
    inner: Inner,
    pub counters: WorkCounters,
}

impl<Inner> MeasuredArchive<Inner> {
    /// Access the wrapped store for benchmark-only backend diagnostics that
    /// are intentionally not part of the generic archive contract.
    pub fn inner(&self) -> &Inner {
        &self.inner
    }
}

impl<Inner: ArchiveStore> ArchiveStore for MeasuredArchive<Inner> {
    type BlockIter<'a> = CountedBlocks<Inner::BlockIter<'a>>;
    type Writer = Inner::Writer;
    type LogIter = CountedIter<Inner::LogIter>;
    type EntityValueIter = Inner::EntityValueIter;
    type SlotIter = CountedIter<Inner::SlotIter>;
    type TagIter = Inner::TagIter;
    type ExactIter = Inner::ExactIter;
    type EntityRecordIter = Inner::EntityRecordIter;

    fn start_writer(&self) -> Result<Self::Writer, ArchiveError> {
        self.inner.start_writer()
    }

    fn read_logs(
        &self,
        ns: Namespace,
        keys: &[&LogKey],
    ) -> Result<Vec<Option<EntityValue>>, ArchiveError> {
        self.counters
            .log_reads
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        self.inner.read_logs(ns, keys)
    }

    fn iter_logs(
        &self,
        ns: Namespace,
        range: dolos_core::KeyRange,
    ) -> Result<Self::LogIter, ArchiveError> {
        Ok(CountedIter {
            inner: self.inner.iter_logs(ns, range)?,
            count: self.counters.log_rows.clone(),
        })
    }

    fn get_block_by_slot(&self, slot: &BlockSlot) -> Result<Option<BlockBody>, ArchiveError> {
        let body = self.inner.get_block_by_slot(slot)?;
        if let Some(body) = &body {
            self.counters.body(body);
        }
        Ok(body)
    }

    fn get_blocks_by_slot(&self, slot: &BlockSlot) -> Result<Vec<BlockBody>, ArchiveError> {
        let bodies = self.inner.get_blocks_by_slot(slot)?;
        for body in &bodies {
            self.counters.body(body);
        }
        Ok(bodies)
    }

    fn get_range<'a>(
        &self,
        from: Option<BlockSlot>,
        to: Option<BlockSlot>,
    ) -> Result<Self::BlockIter<'a>, ArchiveError> {
        Ok(CountedBlocks {
            inner: self.inner.get_range(from, to)?,
            counters: self.counters.clone(),
        })
    }

    fn blocks_after<'a>(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        Ok(self.inner.blocks_after(point)?.map(|inner| CountedBlocks {
            inner,
            counters: self.counters.clone(),
        }))
    }

    fn blocks_before<'a>(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        Ok(self.inner.blocks_before(point)?.map(|inner| CountedBlocks {
            inner,
            counters: self.counters.clone(),
        }))
    }

    fn block_after(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        let next = self.inner.block_after(point)?;
        if let Some(Some((_, body))) = &next {
            self.counters.body(body);
        }
        Ok(next)
    }

    fn block_before(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        let previous = self.inner.block_before(point)?;
        if let Some(Some((_, body))) = &previous {
            self.counters.body(body);
        }
        Ok(previous)
    }

    fn find_intersect(&self, intersect: &[ChainPoint]) -> Result<Option<ChainPoint>, ArchiveError> {
        self.inner.find_intersect(intersect)
    }

    fn get_tip(&self) -> Result<Option<(BlockSlot, BlockBody)>, ArchiveError> {
        let tip = self.inner.get_tip()?;
        if let Some((_, body)) = &tip {
            self.counters.tip_reads.fetch_add(1, Ordering::Relaxed);
            self.counters.body(body);
        }
        Ok(tip)
    }

    fn get_oldest_slot(&self) -> Result<Option<BlockSlot>, ArchiveError> {
        self.inner.get_oldest_slot()
    }

    fn prune_history(
        &self,
        max_slots: u64,
        max_prune_slots: Option<u64>,
        max_prune_index_rows: Option<u64>,
    ) -> Result<bool, ArchiveError> {
        self.inner
            .prune_history(max_slots, max_prune_slots, max_prune_index_rows)
    }

    fn truncate_front(&self, after: &ChainPoint) -> Result<(), ArchiveError> {
        self.inner.truncate_front(after)
    }

    fn persist(&self) -> Result<(), ArchiveError> {
        self.inner.persist()
    }

    fn require_format(&self, format: u32) -> Result<(), ArchiveError> {
        self.inner.require_format(format)
    }

    fn slot_by_block_hash(&self, hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        self.counters.exact_lookups.fetch_add(1, Ordering::Relaxed);
        self.inner.slot_by_block_hash(hash)
    }

    fn slot_by_tx_hash(&self, hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        self.counters.exact_lookups.fetch_add(1, Ordering::Relaxed);
        self.inner.slot_by_tx_hash(hash)
    }

    fn entity_slots(
        &self,
        kind: dolos_core::EntityKind,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<BlockSlot>>, ArchiveError> {
        self.inner.entity_slots(kind, keys)
    }

    fn slot_by_block_number(&self, number: u64) -> Result<Option<BlockSlot>, ArchiveError> {
        self.counters.exact_lookups.fetch_add(1, Ordering::Relaxed);
        self.inner.slot_by_block_number(number)
    }

    fn slots_by_tag(
        &self,
        dimension: TagDimension,
        key: &[u8],
        start: BlockSlot,
        end: BlockSlot,
    ) -> Result<Self::SlotIter, ArchiveError> {
        Ok(CountedIter {
            inner: self.inner.slots_by_tag(dimension, key, start, end)?,
            count: self.counters.tag_candidates.clone(),
        })
    }

    fn iter_archive_tags(
        &self,
        dimensions: &[TagDimension],
        slots: Range<BlockSlot>,
    ) -> Result<Self::TagIter, ArchiveError> {
        self.inner.iter_archive_tags(dimensions, slots)
    }

    fn iter_exact_records(&self, slots: Range<BlockSlot>) -> Result<Self::ExactIter, ArchiveError> {
        self.inner.iter_exact_records(slots)
    }

    fn iter_entity_records(
        &self,
        kinds: &[dolos_core::EntityKind],
        slots: Range<BlockSlot>,
    ) -> Result<Self::EntityRecordIter, ArchiveError> {
        self.inner.iter_entity_records(kinds, slots)
    }
}

#[derive(Clone)]
pub struct MeasuredState<Inner> {
    inner: Inner,
    pub counters: WorkCounters,
}

impl<Inner: StateStore> StateStore for MeasuredState<Inner> {
    type EntityIter = CountedIter<Inner::EntityIter>;
    type EntityValueIter = CountedIter<Inner::EntityValueIter>;
    type UtxoIter = Inner::UtxoIter;
    type Writer = Inner::Writer;

    fn read_cursor(&self) -> Result<Option<ChainPoint>, StateError> {
        self.inner.read_cursor()
    }

    fn start_writer(&self) -> Result<Self::Writer, StateError> {
        self.inner.start_writer()
    }

    fn read_entities(
        &self,
        ns: Namespace,
        keys: &[&EntityKey],
    ) -> Result<Vec<Option<EntityValue>>, StateError> {
        self.counters
            .state_entities
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        self.inner.read_entities(ns, keys)
    }

    fn iter_entities(
        &self,
        ns: Namespace,
        range: dolos_core::KeyRange,
    ) -> Result<Self::EntityIter, StateError> {
        Ok(CountedIter {
            inner: self.inner.iter_entities(ns, range)?,
            count: self.counters.state_entities.clone(),
        })
    }

    fn iter_entity_values(
        &self,
        ns: Namespace,
        key: impl AsRef<[u8]>,
    ) -> Result<Self::EntityValueIter, StateError> {
        Ok(CountedIter {
            inner: self.inner.iter_entity_values(ns, key)?,
            count: self.counters.state_entities.clone(),
        })
    }

    fn get_utxos(&self, refs: Vec<TxoRef>) -> Result<UtxoMap, StateError> {
        self.counters
            .utxo_reads
            .fetch_add(refs.len() as u64, Ordering::Relaxed);
        self.inner.get_utxos(refs)
    }

    fn utxos_by_tag(&self, dimension: TagDimension, key: &[u8]) -> Result<UtxoSet, StateError> {
        let refs = self.inner.utxos_by_tag(dimension, key)?;
        self.counters
            .utxo_refs
            .fetch_add(refs.len() as u64, Ordering::Relaxed);
        Ok(refs)
    }

    fn utxos_by_tag_page(
        &self,
        dimension: TagDimension,
        key: &[u8],
        order: TagOrder,
        start: TagStart,
        count: usize,
    ) -> Result<Vec<TagEntry>, StateError> {
        let entries = self
            .inner
            .utxos_by_tag_page(dimension, key, order, start, count)?;
        self.counters
            .utxo_refs
            .fetch_add(entries.len() as u64, Ordering::Relaxed);
        Ok(entries)
    }

    /// Each probed entry is one tag key read, counted with the refs.
    fn utxos_with_tag(
        &self,
        dimension: TagDimension,
        key: &[u8],
        entries: Vec<TagEntry>,
    ) -> Result<Vec<TagEntry>, StateError> {
        self.counters
            .utxo_refs
            .fetch_add(entries.len() as u64, Ordering::Relaxed);
        self.inner.utxos_with_tag(dimension, key, entries)
    }

    fn iter_utxos(&self) -> Result<Self::UtxoIter, StateError> {
        self.inner.iter_utxos()
    }

    fn persist(&self) -> Result<(), StateError> {
        self.inner.persist()
    }

    fn require_format(&self, format: u32) -> Result<(), StateError> {
        self.inner.require_format(format)
    }
}

#[derive(Clone)]
pub struct MeasuredStores<Inner: ToyStores> {
    _inner: Inner,
    state: MeasuredState<Inner::State>,
    archive: MeasuredArchive<Inner::Archive>,
}

impl<Inner: ToyStores> MeasuredStores<Inner> {
    pub fn new(inner: Inner) -> Self {
        let counters = WorkCounters::default();
        Self {
            state: MeasuredState {
                inner: inner.state().clone(),
                counters: counters.clone(),
            },
            archive: MeasuredArchive {
                inner: inner.archive().clone(),
                counters,
            },
            _inner: inner,
        }
    }
}

impl<Inner: ToyStores> ToyStores for MeasuredStores<Inner> {
    type State = MeasuredState<Inner::State>;
    type Archive = MeasuredArchive<Inner::Archive>;

    fn open() -> Self {
        Self::new(Inner::open())
    }

    fn state(&self) -> &Self::State {
        &self.state
    }

    fn archive(&self) -> &Self::Archive {
        &self.archive
    }
}
