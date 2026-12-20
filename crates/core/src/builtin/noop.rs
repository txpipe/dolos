//! No-op storage implementations.
//!
//! These implementations silently accept all writes and return empty results
//! for all reads. Useful when you want to disable certain storage backends
//! (e.g., the archive) while still keeping the system functional.

use std::ops::Range;

use bytes::Bytes;

use crate::{
    archive::{
        ArchiveError, ArchiveStore, ArchiveWriter, EmptyEntityRecordIter, EmptyExactIter,
        EmptyTagIter,
    },
    cache::{CacheDiskTier, CacheEntry, CacheError, Cost, WarmedRecord},
    indexes::{ArchiveIndexDelta, EntityKind, IndexRecord},
    BlockBody, BlockSlot, ChainPoint, EntityValue, KeyRange, LogKey, Namespace, RawBlock,
    TagDimension,
};

// ============================================================================
// NoOp Archive Store
// ============================================================================

/// No-op archive writer that accepts all operations but does nothing.
#[derive(Debug, Default)]
pub struct NoOpArchiveWriter;

impl ArchiveWriter for NoOpArchiveWriter {
    fn apply(&self, _point: &ChainPoint, _block: &RawBlock) -> Result<(), ArchiveError> {
        Ok(())
    }

    fn write_log(
        &self,
        _ns: Namespace,
        _key: &LogKey,
        _value: &EntityValue,
    ) -> Result<(), ArchiveError> {
        Ok(())
    }

    fn delete_log(&self, _ns: Namespace, _key: &LogKey) -> Result<(), ArchiveError> {
        Ok(())
    }

    fn undo(&self, _point: &ChainPoint) -> Result<(), ArchiveError> {
        Ok(())
    }

    /// Discarded like every other write here: a node with no archive keeps no
    /// entity index, and its seal still runs.
    fn write_entity(
        &self,
        kind: EntityKind,
        key: &[u8],
        _slot: BlockSlot,
    ) -> Result<(), ArchiveError> {
        crate::archive::check_entity_key(kind, key)
    }

    fn apply_index(&self, _deltas: &[ArchiveIndexDelta]) -> Result<(), ArchiveError> {
        Ok(())
    }

    fn undo_index(&self, _deltas: &[ArchiveIndexDelta]) -> Result<(), ArchiveError> {
        Ok(())
    }

    /// A restore against a store that discards every record must fail, not
    /// report success: `Ok` here would let a snapshot restore complete
    /// "cleanly" having written nothing. See
    /// [`NoOpArchiveStore::iter_archive_tags`] for the read-side twin.
    fn append_prehashed(
        &self,
        _records: impl IntoIterator<Item = IndexRecord>,
    ) -> Result<(), ArchiveError> {
        Err(ArchiveError::Unsupported("append_prehashed"))
    }

    fn commit(self) -> Result<(), ArchiveError> {
        Ok(())
    }
}

/// No-op archive store that returns empty results for all queries.
#[derive(Debug, Clone, Default)]
pub struct NoOpArchiveStore;

impl NoOpArchiveStore {
    pub fn new() -> Self {
        Self
    }

    pub fn shutdown(&self) -> Result<(), ArchiveError> {
        Ok(())
    }
}

/// Empty iterator for slot queries.
pub struct EmptySlotIter;

impl Iterator for EmptySlotIter {
    type Item = Result<BlockSlot, ArchiveError>;

    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

impl DoubleEndedIterator for EmptySlotIter {
    fn next_back(&mut self) -> Option<Self::Item> {
        None
    }
}

/// Empty iterator for block queries.
pub struct EmptyBlockIter;

impl Iterator for EmptyBlockIter {
    type Item = (BlockSlot, BlockBody);

    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

impl DoubleEndedIterator for EmptyBlockIter {
    fn next_back(&mut self) -> Option<Self::Item> {
        None
    }
}

impl crate::archive::Skippable for EmptyBlockIter {
    fn skip_forward(&mut self, _n: usize) {}
    fn skip_backward(&mut self, _n: usize) {}
}

/// Empty iterator for log queries.
pub struct EmptyLogIter;

impl Iterator for EmptyLogIter {
    type Item = Result<(LogKey, EntityValue), ArchiveError>;

    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

/// Empty iterator for entity value queries.
pub struct EmptyEntityValueIter;

impl Iterator for EmptyEntityValueIter {
    type Item = Result<EntityValue, ArchiveError>;

    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

impl ArchiveStore for NoOpArchiveStore {
    type BlockIter<'a> = EmptyBlockIter;
    type Writer = NoOpArchiveWriter;
    type LogIter = EmptyLogIter;
    type EntityValueIter = EmptyEntityValueIter;
    type SlotIter = EmptySlotIter;
    type TagIter = EmptyTagIter;
    type ExactIter = EmptyExactIter;
    type EntityRecordIter = EmptyEntityRecordIter;

    fn start_writer(&self) -> Result<Self::Writer, ArchiveError> {
        Ok(NoOpArchiveWriter)
    }

    fn read_logs(
        &self,
        _ns: Namespace,
        keys: &[&LogKey],
    ) -> Result<Vec<Option<EntityValue>>, ArchiveError> {
        Ok(vec![None; keys.len()])
    }

    fn iter_logs(&self, _ns: Namespace, _range: KeyRange) -> Result<Self::LogIter, ArchiveError> {
        Ok(EmptyLogIter)
    }

    fn get_block_by_slot(&self, _slot: &BlockSlot) -> Result<Option<BlockBody>, ArchiveError> {
        Ok(None)
    }

    fn get_range<'a>(
        &self,
        _from: Option<BlockSlot>,
        _to: Option<BlockSlot>,
    ) -> Result<Self::BlockIter<'a>, ArchiveError> {
        Ok(EmptyBlockIter)
    }

    fn blocks_after<'a>(
        &self,
        _point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        Ok(None)
    }

    fn blocks_before<'a>(
        &self,
        _point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        Ok(None)
    }

    fn block_after(
        &self,
        _point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        Ok(None)
    }

    fn block_before(
        &self,
        _point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        Ok(None)
    }

    fn find_intersect(
        &self,
        _intersect: &[ChainPoint],
    ) -> Result<Option<ChainPoint>, ArchiveError> {
        Ok(None)
    }

    fn get_tip(&self) -> Result<Option<(BlockSlot, BlockBody)>, ArchiveError> {
        Ok(None)
    }

    fn get_oldest_slot(&self) -> Result<Option<BlockSlot>, ArchiveError> {
        Ok(None)
    }

    fn prune_history(
        &self,
        _max_slots: u64,
        _max_prune_slots: Option<u64>,
        _max_prune_index_rows: Option<u64>,
    ) -> Result<bool, ArchiveError> {
        // Nothing to prune, always "done"
        Ok(true)
    }

    fn truncate_front(&self, _after: &ChainPoint) -> Result<(), ArchiveError> {
        Ok(())
    }

    fn persist(&self) -> Result<(), ArchiveError> {
        Ok(())
    }

    fn slot_by_block_hash(&self, _hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        Ok(None)
    }

    fn slot_by_block_number(&self, _number: u64) -> Result<Option<BlockSlot>, ArchiveError> {
        Ok(None)
    }

    fn slot_by_tx_hash(&self, _hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        Ok(None)
    }

    fn entity_slots(
        &self,
        kind: EntityKind,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<BlockSlot>>, ArchiveError> {
        for key in keys {
            crate::archive::check_entity_key(kind, key)?;
        }

        Ok(vec![None; keys.len()])
    }

    fn slots_by_tag(
        &self,
        _dimension: TagDimension,
        _key: &[u8],
        _start: BlockSlot,
        _end: BlockSlot,
    ) -> Result<Self::SlotIter, ArchiveError> {
        Ok(EmptySlotIter)
    }

    /// Errors rather than yielding an empty iteration: this seam's callers
    /// publish the iterated records as a signed snapshot layer, and a
    /// well-formed *empty* layer from an index-less node is indistinguishable
    /// from a genuinely tag-free epoch. Matches the loud-failure precedent of
    /// `data stats` / `data export` on noop backends.
    fn iter_archive_tags(
        &self,
        _dimensions: &[TagDimension],
        _slots: Range<BlockSlot>,
    ) -> Result<Self::TagIter, ArchiveError> {
        Err(ArchiveError::Unsupported("iter_archive_tags"))
    }

    /// See [`NoOpArchiveStore::iter_archive_tags`].
    fn iter_exact_records(
        &self,
        _slots: Range<BlockSlot>,
    ) -> Result<Self::ExactIter, ArchiveError> {
        Err(ArchiveError::Unsupported("iter_exact_records"))
    }

    /// See [`NoOpArchiveStore::iter_archive_tags`].
    fn iter_entity_records(
        &self,
        _kinds: &[EntityKind],
        _slots: Range<BlockSlot>,
    ) -> Result<Self::EntityRecordIter, ArchiveError> {
        Err(ArchiveError::Unsupported("iter_entity_records"))
    }
}

/// A disk tier that keeps nothing: the cache holds its entries in memory only.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoDiskTier;

impl CacheDiskTier for NoDiskTier {
    fn open_namespace(&self, _namespace: &str, _version: u32) -> Result<(), CacheError> {
        Ok(())
    }

    fn get(&self, _namespace: &str, _key: &[u8]) -> Result<Option<CacheEntry>, CacheError> {
        Ok(None)
    }

    fn put(
        &self,
        _namespace: &str,
        _key: &[u8],
        _value: &[u8],
        _cost: Cost,
    ) -> Result<(), CacheError> {
        Ok(())
    }

    fn remove(&self, _namespace: &str, _key: &[u8]) -> Result<(), CacheError> {
        Ok(())
    }

    fn wipe(&self, _namespace: &str) -> Result<(), CacheError> {
        Ok(())
    }

    fn previous_keys(&self, _namespace: &str) -> Result<Vec<Bytes>, CacheError> {
        Ok(Vec::new())
    }

    fn keys(&self, _namespace: &str) -> Result<Vec<Bytes>, CacheError> {
        Ok(Vec::new())
    }

    fn bytes(&self, _namespace: &str) -> Result<u64, CacheError> {
        Ok(0)
    }

    fn flush(&self) -> Result<(), CacheError> {
        Ok(())
    }

    fn has_warmed_table(&self) -> Result<bool, CacheError> {
        Ok(true)
    }

    fn warmed(&self, _namespace: &str) -> Result<Option<WarmedRecord>, CacheError> {
        Ok(None)
    }

    fn mark_warmed(&self, _namespace: &str, _version: u32) -> Result<(), CacheError> {
        Ok(())
    }

    fn clear_warmed(&self, _namespace: &str) -> Result<(), CacheError> {
        Ok(())
    }

    fn adopt_prewarmed(
        &self,
        _namespaces: &[(&str, u32)],
    ) -> Result<Vec<(String, u64)>, CacheError> {
        Ok(Vec::new())
    }
}
