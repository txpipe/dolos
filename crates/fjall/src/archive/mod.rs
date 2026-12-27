//! Fjall-based archive store implementation for Dolos.
//!
//! The archive keeps block bodies in flat segment files ([`dolos_flatfiles`],
//! one zstd frame per body, named by the frame's physical location) and
//! holds the rows that point into the history — a blocks location table,
//! the derived-log namespaces, the index projections of the blocks and the
//! entity index — in an LSM tree. Behavior is pinned by the shared conformance
//! suite (`tests/archive_conformance.rs`), with the builtin memory archive as
//! the oracle.
//!
//! ## Keyspace Design
//!
//! 1. **`archive-blocks`**: slot → packed 16-byte [`BlockLocation`]s, newest
//!    first. Key is the 8-byte big-endian slot; the value encoding is
//!    byte-identical to the redb blocks table, including the multi-location
//!    case (a Byron epoch-boundary block sharing its slot with the first main
//!    block of the epoch it opens).
//!
//! 2. **`archive-logs`**: all log namespaces with namespace hash prefix. Key:
//!    `[ns_hash:8][slot:8][key:var]`, mirroring the state store's unified
//!    entities keyspace — one keyspace, not one per namespace, because
//!    per-namespace LSM trees blow the file-descriptor limit during heavy
//!    compaction.
//!
//! 3. **`archive-tags`**: block tag queries (append-only). Key:
//!    `[dim_hash:8][key_hash:8][slot:8]` → empty. See [`tags`].
//!
//! 4. **`index-exact`**: exact-match lookups (block hash, block number, tx hash
//!    → slot). Key: `[dim_hash:8][key_data:var]` → `[slot:8]`. See [`exact`].
//!
//! 5. **`index-entity`**: the entity index (an entity's id → the slot it was
//!    first seen at). Key: `[kind_hash:8][id:kind width]` → `[slot:8]`. See
//!    [`entity`].
//!
//! 6. **`archive-meta`**: the compatibility identity and internal format the
//!    store recorded when it was created, under the keys `identity` and
//!    `format`.
//!
//! The tag and exact keyspaces are projections of the blocks and are written
//! in the same batch as the block locations, so the history and its lookups
//! commit together. They keep the compaction settings the standalone index
//! store gave them. A rollback removes their entries through
//! [`CoreArchiveWriter::undo_index`]; `truncate_front` does not touch them.
//! The entity index is written by the seal of an immutable epoch with the
//! epoch's sealed logs, and nothing but a prune removes an entry.
//!
//! ## Pruning the index keyspaces
//!
//! The slot is the *last* key component of a tag entry and the *value* of an
//! exact or entity entry, so none of the index keyspaces can be range-deleted
//! by slot the way the blocks and logs are. `prune_history` walks them in
//! resumable chunks, one keyspace after another, examining at most the
//! caller's index row budget across all of them per call. Retained rows consume
//! the same budget as expired rows. Each pass fixes its cutoff; subsequent
//! calls resume with fresh snapshots so block application can run between
//! chunks, including during history catch-up. Passes under a budget are
//! amortized over a sixteenth of the retained window. Without a budget, all due
//! work finishes synchronously.
//!
//! Unlike the redb writer, log batches are not reordered before insertion:
//! shuffling exists to work around redb's half-split of ascending B-tree
//! leaves, and an LSM memtable sorts its batch regardless of arrival order.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::ops::{Bound, Range};
use std::path::Path;
use std::sync::{Arc, Mutex};

use dolos_core::{
    blocks_through, key_hash, position_in_slot, ArchiveError, ArchiveIndexDelta, ArchiveIngest,
    ArchiveStore as CoreArchiveStore, ArchiveWriter as CoreArchiveWriter, BlockBody, BlockSlot,
    ChainPoint, EntityValue, ExactKind, IndexRecord, KeyRange, LogKey, Namespace, RawBlock,
    Settling, StateSchema, TagDimension,
};
use fjall::{Database, Keyspace, OwnedWriteBatch, PersistMode, Readable, Snapshot};
use pallas::ledger::traverse::MultiEraBlock;

use dolos_flatfiles::{decode_locations, encode_locations, BlockLocation, FlatFileStore};

use crate::keys::{dim_prefix, hash_dimension, DIM_HASH_SIZE};
use crate::metrics::StoreMetrics;
use crate::preset::{Preset, Tuning};
use crate::view::{View, Viewed};
use crate::Error;

pub mod entity;
pub mod exact;
pub mod ingest;
pub mod log_keys;
pub mod scan;
pub mod tags;

use log_keys::{
    build_log_key, build_range, build_temporal_bound, decode_log_key, namespace_end,
    namespace_start,
};

pub use entity::EntityRecordIterator as EntityRecordIter;
pub use exact::ExactRecordIterator as ExactIter;
pub use tags::{SlotIterator as SlotIter, TagRecordIterator as TagIter};

/// The index keyspaces are swept once the prune cutoff has advanced by this
/// fraction of the retained window since the last sweep.
const INDEX_SWEEP_WINDOW_DIVISOR: u64 = 16;

/// Maximum rows examined per deletion batch.
const INDEX_SWEEP_CHUNK_ENTRIES: usize = 100_000;

#[derive(Default)]
struct IndexSweepState {
    last_completed: Option<BlockSlot>,
    active: Option<IndexSweep>,
}

struct IndexSweep {
    cutoff: BlockSlot,
    phase: SweepPhase,
    after: Option<fjall::UserKey>,
    tags_removed: u64,
    exact_removed: u64,
    entity_removed: u64,
}

/// The keyspace a sweep pass is walking, in the order it walks them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SweepPhase {
    Tags,
    Exact,
    Entity,
}

struct SweepChunk {
    after: Option<fjall::UserKey>,
    visited: usize,
    removed: u64,
    exhausted: bool,
}

/// Keyspace names for the archive store
mod keyspace_names {
    /// Blocks location table (slot → packed BlockLocations)
    pub const BLOCKS: &str = "archive-blocks";
    /// Unified log namespaces keyspace
    pub const LOGS: &str = "archive-logs";
    /// Archive tags keyspace (append-only)
    pub const TAGS: &str = "archive-tags";
    /// Exact-match keyspace (block hash, tx hash, block number -> slot)
    pub const EXACT: &str = "index-exact";
    /// Entity index keyspace (entity id -> first-seen slot)
    pub const ENTITY: &str = "index-entity";
    /// Store metadata keyspace (the compatibility identity and format)
    pub const META: &str = "archive-meta";
}

/// Key for the compatibility identity in the metadata keyspace
const IDENTITY_KEY: &[u8] = b"identity";

/// Key for the internal format the store was written in, beside the identity
const FORMAT_KEY: &[u8] = b"format";

fn io_err(e: std::io::Error) -> ArchiveError {
    ArchiveError::InternalError(e.to_string())
}

fn fjall_err(e: fjall::Error) -> ArchiveError {
    ArchiveError::from(Error::Fjall(e))
}

/// The slot a `blocks` key starts with.
fn block_key_slot(key: &[u8]) -> Result<BlockSlot, ArchiveError> {
    key.get(..8)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_be_bytes)
        .ok_or_else(|| ArchiveError::InternalError("malformed blocks key".to_string()))
}

/// The locations at one slot before a block, and those after it.
type SlotSplit = (Vec<BlockLocation>, Vec<BlockLocation>);

/// Fjall-based archive store.
///
/// Block bodies live in flat segment files; the location table, the log
/// namespaces and the index keyspaces live in the LSM tree.
#[derive(Clone)]
pub struct ArchiveStore {
    db: Database,
    blocks: Keyspace,
    logs: Keyspace,
    tags: Keyspace,
    exact: Keyspace,
    entity: Keyspace,
    meta: Keyspace,
    flatfiles: Arc<FlatFileStore>,
    schema: Arc<StateSchema>,
    preset: Preset,
    /// Shared progress only; no snapshot or iterator survives a prune call.
    /// ponytail: reopen rescans; persist cursors only if restart rescans prove
    /// material.
    index_sweep: Arc<Mutex<IndexSweepState>>,
    /// The metrics of a writable store, dropped before the tempdir.
    metrics: Option<Arc<StoreMetrics>>,
    _tempdir: Option<Arc<tempfile::TempDir>>,
    /// The mirror a read-only store opened over, dropped after the database
    /// and every iterator over it.
    view: Option<Arc<View>>,
}

impl ArchiveStore {
    /// Open or create an archive store, tuned by `preset`.
    ///
    /// `path` is the archive **directory** (e.g. `<storage.path>/archive/`).
    /// The fjall database is stored at `<path>/index`. Segment files are
    /// stored in `blocks_path` if set, otherwise in `<path>/`. The views
    /// beside the archive that killed observers left are removed.
    pub fn open(
        schema: StateSchema,
        path: impl AsRef<Path>,
        blocks_path: Option<&Path>,
        preset: Preset,
    ) -> Result<Self, Error> {
        let path = path.as_ref();
        std::fs::create_dir_all(path).map_err(|e| Error::Io(e.to_string()))?;

        let segments_dir = blocks_path.unwrap_or(path).to_path_buf();
        let flatfiles = FlatFileStore::new(segments_dir).map_err(|e| Error::Io(e.to_string()))?;

        let store =
            Self::from_database(&path.join("index"), schema, flatfiles, preset, None, None)?;
        crate::view::remove_views(path);

        tracing::info!(tuning = %store.tuning(), "archive store opened");

        Ok(store)
    }

    /// Open the archive store at `path` without writing to it: its index
    /// over a [`View`] beside the archive, and its segment files where they
    /// are. Both have to exist. The store refuses writers, prunes and
    /// truncation, which would cut the real segment files.
    pub fn open_view(
        schema: StateSchema,
        path: impl AsRef<Path>,
        blocks_path: Option<&Path>,
        preset: Preset,
    ) -> Result<Self, Error> {
        let path = path.as_ref();
        let view = Arc::new(View::of(&path.join("index"), path)?);

        let segments_dir = blocks_path.unwrap_or(path);

        if !segments_dir.is_dir() {
            return Err(Error::Io(format!(
                "{} does not exist",
                segments_dir.display()
            )));
        }

        let flatfiles = FlatFileStore::new(segments_dir).map_err(|e| Error::Io(e.to_string()))?;

        let store = Self::from_database(
            view.path(),
            schema,
            flatfiles,
            preset,
            None,
            Some(Arc::clone(&view)),
        )?;

        tracing::info!(tuning = %store.tuning(), "archive store opened read-only");

        Ok(store)
    }

    /// Create an archive store over temporary directories, for tests.
    ///
    /// Fjall has no in-memory backend; the tempdir guard is held by the
    /// store and cleaned up when the last clone drops.
    pub fn for_tempdir(schema: StateSchema) -> Result<Self, Error> {
        let dir = tempfile::TempDir::new().map_err(|e| Error::Io(e.to_string()))?;

        let flatfiles =
            FlatFileStore::new(dir.path().to_path_buf()).map_err(|e| Error::Io(e.to_string()))?;

        Self::from_database(
            &dir.path().join("index"),
            schema,
            flatfiles,
            Preset::Standard,
            Some(Arc::new(dir)),
            None,
        )
    }

    fn from_database(
        index_path: &Path,
        schema: StateSchema,
        flatfiles: FlatFileStore,
        preset: Preset,
        tempdir: Option<Arc<tempfile::TempDir>>,
        view: Option<Arc<View>>,
    ) -> Result<Self, Error> {
        let tuning = preset.archive();
        let builder = match view {
            Some(_) => tuning.database.view_builder(index_path),
            None => tuning.database.builder(index_path),
        };
        let db = crate::open_database(builder, index_path, || {
            view.as_ref()
                .map_or(index_path.to_path_buf(), |view| view.source_of(index_path))
        })?;

        let mut store = Self {
            blocks: db.keyspace(keyspace_names::BLOCKS, || tuning.blocks.options())?,
            logs: db.keyspace(keyspace_names::LOGS, || tuning.logs.options())?,
            tags: db.keyspace(keyspace_names::TAGS, || tuning.tags.options())?,
            exact: db.keyspace(keyspace_names::EXACT, || tuning.exact.options())?,
            entity: db.keyspace(keyspace_names::ENTITY, || tuning.entity.options())?,
            meta: db.keyspace(keyspace_names::META, || tuning.meta.options())?,
            db,
            flatfiles: Arc::new(flatfiles),
            schema: Arc::new(schema),
            preset,
            index_sweep: Arc::new(Mutex::new(IndexSweepState::default())),
            metrics: None,
            _tempdir: tempdir,
            view,
        };

        if store.view.is_none() {
            let metrics = StoreMetrics::report("archive", store.db.clone(), store.keyspaces());
            store.metrics = Some(Arc::new(metrics));
        }

        Ok(store)
    }

    /// The tuning the store opened with.
    pub fn tuning(&self) -> Tuning {
        let tuning = self.preset.archive();

        Tuning::new(
            self.preset,
            &tuning.database,
            vec![
                (keyspace_names::BLOCKS, tuning.blocks),
                (keyspace_names::LOGS, tuning.logs),
                (keyspace_names::TAGS, tuning.tags),
                (keyspace_names::EXACT, tuning.exact),
                (keyspace_names::ENTITY, tuning.entity),
                (keyspace_names::META, tuning.meta),
            ],
        )
    }

    /// Automatic encoding decisions and peak per-batch encoding resources.
    pub fn append_stats(&self) -> dolos_flatfiles::AppendStats {
        self.flatfiles.append_stats()
    }

    /// Get a reference to the underlying database
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// The compatibility identity the store recorded when it was created.
    pub fn identity(&self) -> Result<Option<String>, Error> {
        let value = self.meta.get(IDENTITY_KEY)?;

        Ok(value.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
    }

    /// The internal format the store recorded beside its identity, a
    /// big-endian `u32`; `None` for a store that records none.
    pub fn format(&self) -> Result<Option<u32>, Error> {
        let Some(bytes) = self.meta.get(FORMAT_KEY)? else {
            return Ok(None);
        };

        let bytes: [u8; 4] = bytes
            .as_ref()
            .try_into()
            .map_err(|_| Error::Codec(format!("a store format of {} bytes, not 4", bytes.len())))?;

        Ok(Some(u32::from_be_bytes(bytes)))
    }

    /// Record the compatibility identity and the internal format in one
    /// batch, synced to disk before it returns.
    pub fn record_identity(&self, identity: &str, format: u32) -> Result<(), Error> {
        self.writable()?;

        let mut batch = self.db.batch();
        batch.insert(&self.meta, IDENTITY_KEY, identity.as_bytes());
        batch.insert(&self.meta, FORMAT_KEY, format.to_be_bytes());
        batch.commit()?;
        self.db.persist(PersistMode::SyncAll)?;

        Ok(())
    }

    /// Raise the store's recorded internal format to at least `format` durably
    /// before returning.
    ///
    /// Never lowers the recorded format, and leaves unmarked stores (those
    /// without a recorded format key) untouched.
    pub fn require_format(&self, format: u32) -> Result<(), Error> {
        self.writable()?;

        let Some(persisted) = self.format()? else {
            return Ok(());
        };
        if format > persisted {
            let mut batch = self.db.batch();
            batch.insert(&self.meta, FORMAT_KEY, format.to_be_bytes());
            batch.durability(Some(PersistMode::SyncAll)).commit()?;
        }

        Ok(())
    }

    /// The newest block the index locates, without reading its frame: its
    /// slot and the location of that slot's canonical block, as the tip read
    /// takes them.
    pub fn newest_block(&self) -> Result<Option<(BlockSlot, BlockLocation)>, ArchiveError> {
        let snapshot = self.db.snapshot();

        let Some(guard) = snapshot.last_key_value(&self.blocks) else {
            return Ok(None);
        };

        let (key, value) = guard.into_inner().map_err(fjall_err)?;

        Ok(Some((
            block_key_slot(key.as_ref())?,
            BlockLocation::from_bytes(&value),
        )))
    }

    /// The slot of the oldest block the index locates.
    pub fn oldest_block_slot(&self) -> Result<Option<BlockSlot>, ArchiveError> {
        self.oldest_slot_in(&self.db.snapshot())
    }

    /// [`Self::oldest_block_slot`] as `snapshot` sees it.
    fn oldest_slot_in(&self, snapshot: &Snapshot) -> Result<Option<BlockSlot>, ArchiveError> {
        let Some(guard) = snapshot.first_key_value(&self.blocks) else {
            return Ok(None);
        };

        let key = guard.key().map_err(fjall_err)?;

        Ok(Some(block_key_slot(key.as_ref())?))
    }

    /// The directory holding the block segment files.
    pub fn segments_dir(&self) -> &Path {
        self.flatfiles.segments_dir()
    }

    /// Whether the index holds any block location, log row or index entry.
    pub fn holds_data(&self) -> Result<bool, Error> {
        for keyspace in [
            &self.blocks,
            &self.logs,
            &self.tags,
            &self.exact,
            &self.entity,
        ] {
            if !keyspace.is_empty()? {
                return Ok(true);
            }
        }

        Ok(false)
    }

    /// Every keyspace, with its name.
    fn keyspaces(&self) -> Vec<(&'static str, Keyspace)> {
        vec![
            (keyspace_names::BLOCKS, self.blocks.clone()),
            (keyspace_names::LOGS, self.logs.clone()),
            (keyspace_names::TAGS, self.tags.clone()),
            (keyspace_names::EXACT, self.exact.clone()),
            (keyspace_names::ENTITY, self.entity.clone()),
            (keyspace_names::META, self.meta.clone()),
        ]
    }

    /// Per-keyspace disk footprint: `(name, bytes, path)`, the path in the
    /// store's own folder.
    pub fn disk_usage(&self) -> Vec<(&'static str, u64, std::path::PathBuf)> {
        self.keyspaces()
            .into_iter()
            .map(|(name, ks)| (name, ks.disk_space(), self.source_of(ks.path())))
            .collect()
    }

    /// Where `path` is in the store itself, when it is in a view's mirror.
    fn source_of(&self, path: &Path) -> std::path::PathBuf {
        match &self.view {
            Some(view) => view.source_of(path),
            None => path.to_path_buf(),
        }
    }

    /// Fully compact every keyspace and sync the result to disk.
    ///
    /// The export path runs this as its sanitization step — the LSM analogue
    /// of redb's pre-export compaction — so an exported database directory
    /// carries settled segments rather than journal backlog and stale levels.
    pub fn compact(&self) -> Result<(), Error> {
        self.writable()?;
        self.blocks.major_compact()?;
        self.logs.major_compact()?;
        self.tags.major_compact()?;
        self.exact.major_compact()?;
        self.entity.major_compact()?;
        self.meta.major_compact()?;
        self.db.persist(PersistMode::SyncAll)?;

        Ok(())
    }

    /// Gracefully shutdown the archive store.
    ///
    /// Persists all data and waits for outstanding flushes so fjall's drop
    /// implementation cannot hang on a full worker channel.
    pub fn shutdown(&self) -> Result<(), Error> {
        use std::time::Duration;

        tracing::info!("archive store: starting graceful shutdown");

        self.db.persist(PersistMode::SyncAll)?;

        let mut wait_count = 0;
        while self.db.outstanding_flushes() > 0 {
            std::thread::sleep(Duration::from_millis(10));
            wait_count += 1;
            if wait_count % 100 == 0 {
                tracing::debug!(
                    "archive store: waiting for {} outstanding flushes",
                    self.db.outstanding_flushes()
                );
            }
            if wait_count > 6000 {
                tracing::warn!("archive store: timeout waiting for flushes, proceeding");
                break;
            }
        }

        tracing::info!("archive store: graceful shutdown complete");
        Ok(())
    }

    /// Refuse a write on a store opened read-only.
    fn writable(&self) -> Result<(), Error> {
        match self.view {
            Some(_) => Err(Error::ReadOnly),
            None => Ok(()),
        }
    }

    fn viewed<I>(&self, iter: I) -> Viewed<I> {
        Viewed::new(iter, self.view.as_ref())
    }

    fn check_namespace(&self, ns: Namespace) -> Result<(), ArchiveError> {
        if !self.schema.contains_key(ns) {
            return Err(ArchiveError::NamespaceNotFound(ns));
        }
        Ok(())
    }

    /// Every location recorded at `slot`, in stored order (newest first).
    fn stored_locations(
        &self,
        snapshot: &Snapshot,
        slot: BlockSlot,
    ) -> Result<Vec<BlockLocation>, ArchiveError> {
        let value = snapshot
            .get(&self.blocks, slot.to_be_bytes())
            .map_err(fjall_err)?;

        match value {
            Some(bytes) => Ok(decode_locations(&bytes).collect()),
            None => Ok(vec![]),
        }
    }

    /// The locations at `point`'s slot in chain order, split around the
    /// block `point` names: those before it and those after it. None if the
    /// slot does not hold it. Reads the slot's bodies to match the hash, no
    /// others.
    fn split_at_point(
        &self,
        snapshot: &Snapshot,
        point: &ChainPoint,
    ) -> Result<Option<SlotSplit>, ArchiveError> {
        if point.hash().is_none() {
            return Ok(None);
        }

        let mut locations = self.stored_locations(snapshot, point.slot())?;
        locations.reverse();

        let bodies = locations
            .iter()
            .map(|loc| self.flatfiles.read(loc).map_err(io_err))
            .collect::<Result<Vec<_>, _>>()?;

        let Some(at) = position_in_slot(&bodies, point) else {
            return Ok(None);
        };

        let after = locations.split_off(at + 1);
        locations.truncate(at);

        Ok(Some((locations, after)))
    }

    /// A block walk over the `blocks` rows `range` covers, with `front` and
    /// `back`, locations at a slot the range leaves out, walked first from
    /// the front and from the back.
    fn block_iter(
        &self,
        snapshot: &Snapshot,
        range: (Bound<[u8; 8]>, Bound<[u8; 8]>),
        front: VecDeque<IndexEntry>,
        back: VecDeque<IndexEntry>,
    ) -> Viewed<BlockIter> {
        self.viewed(BlockIter {
            inner: snapshot.range(&self.blocks, range),
            front,
            back,
            flatfiles: self.flatfiles.clone(),
        })
    }

    /// Resume one pass within a shared row budget, or finish all work when
    /// uncapped. `true` means no active or currently due pass remains; a
    /// sub-threshold tail of expired entries can still await the next
    /// amortized pass.
    fn sweep_indexes(
        &self,
        snapshot: &Snapshot,
        prune_before: BlockSlot,
        max_slots: u64,
        max_entries: Option<usize>,
    ) -> Result<bool, ArchiveError> {
        let mut state = self.index_sweep.lock().map_err(|_| Error::LockPoisoned)?;
        if state
            .active
            .as_ref()
            .is_some_and(|x| x.cutoff > prune_before)
            || state.last_completed.is_some_and(|x| x > prune_before)
        {
            *state = IndexSweepState::default();
        }
        if prune_before == 0 {
            return Ok(true);
        }

        let threshold = if max_entries.is_some() {
            (max_slots / INDEX_SWEEP_WINDOW_DIVISOR).max(1)
        } else {
            1
        };
        let due = |last: Option<BlockSlot>| {
            last.is_none_or(|last| prune_before.saturating_sub(last) >= threshold)
        };
        // A zero budget would report pending work without ever advancing.
        let mut remaining = max_entries.map_or(INDEX_SWEEP_CHUNK_ENTRIES, |rows| rows.max(1));

        loop {
            if state.active.is_none() {
                if !due(state.last_completed) {
                    return Ok(true);
                }
                state.active = Some(IndexSweep {
                    cutoff: prune_before,
                    phase: SweepPhase::Tags,
                    after: None,
                    tags_removed: 0,
                    exact_removed: 0,
                    entity_removed: 0,
                });
            }
            if remaining == 0 {
                if max_entries.is_some() {
                    return Ok(false);
                }
                remaining = INDEX_SWEEP_CHUNK_ENTRIES;
            }

            let active = state.active.as_mut().unwrap();
            let limit = remaining.min(INDEX_SWEEP_CHUNK_ENTRIES);
            let chunk = match active.phase {
                SweepPhase::Tags => self.sweep_below(
                    snapshot,
                    &self.tags,
                    active.cutoff,
                    active.after.as_deref(),
                    limit,
                    |key, _| tags::slot_of_entry(key),
                )?,
                SweepPhase::Exact => self.sweep_below(
                    snapshot,
                    &self.exact,
                    active.cutoff,
                    active.after.as_deref(),
                    limit,
                    |_, value| exact::slot_of_entry(value),
                )?,
                SweepPhase::Entity => self.sweep_below(
                    snapshot,
                    &self.entity,
                    active.cutoff,
                    active.after.as_deref(),
                    limit,
                    |_, value| entity::slot_of_entry(value),
                )?,
            };

            // A chunk publishes progress only after its removal batch commits.
            remaining -= chunk.visited;
            active.after = chunk.after;
            match active.phase {
                SweepPhase::Tags => active.tags_removed += chunk.removed,
                SweepPhase::Exact => active.exact_removed += chunk.removed,
                SweepPhase::Entity => active.entity_removed += chunk.removed,
            }
            if !chunk.exhausted {
                continue;
            }
            let next = match active.phase {
                SweepPhase::Tags => Some(SweepPhase::Exact),
                SweepPhase::Exact => Some(SweepPhase::Entity),
                SweepPhase::Entity => None,
            };
            if let Some(next) = next {
                active.phase = next;
                active.after = None;
                continue;
            }

            tracing::info!(
                cutoff_slot = active.cutoff,
                tags = active.tags_removed,
                exact = active.exact_removed,
                entity = active.entity_removed,
                "swept archive index entries below cutoff"
            );
            state.last_completed = Some(active.cutoff);
            state.active = None;
            if max_entries.is_some() {
                // Leave any newer due pass for the next maintenance unit.
                return Ok(!due(state.last_completed));
            }
        }
    }

    /// Examine at most `limit` rows strictly after `after`, deleting only
    /// slots below the fixed cutoff. Errors leave the whole chunk uncommitted.
    fn sweep_below(
        &self,
        snapshot: &Snapshot,
        keyspace: &Keyspace,
        prune_before: BlockSlot,
        after: Option<&[u8]>,
        limit: usize,
        slot_of: impl Fn(&[u8], &[u8]) -> Result<BlockSlot, Error>,
    ) -> Result<SweepChunk, ArchiveError> {
        let lower = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut entries = snapshot.range::<&[u8], _>(keyspace, (lower, Bound::Unbounded));
        let mut chunk = SweepChunk {
            after: None,
            visited: 0,
            removed: 0,
            exhausted: false,
        };
        let mut batch = self.db.batch();

        for _ in 0..limit {
            let Some(guard) = entries.next() else {
                chunk.exhausted = true;
                break;
            };
            let (key, value) = guard.into_inner().map_err(fjall_err)?;
            let slot = slot_of(&key, &value)?;
            chunk.visited += 1;
            if slot < prune_before {
                batch.remove(keyspace, key.clone());
                chunk.removed += 1;
            }
            chunk.after = Some(key);
        }

        if !batch.is_empty() {
            batch
                .durability(Some(PersistMode::Buffer))
                .commit()
                .map_err(fjall_err)?;
        }

        Ok(chunk)
    }
}

/// Writer for batched archive operations.
///
/// Log writes and index entries go straight into the shared write batch:
/// fjall applies a batch's items to the memtable in order, and the memtable
/// replaces on an identical key, so the last write to a key within one batch
/// is the one that survives — the same end state redb's writer reaches by
/// collapsing each batch to its last writes. Blocks are buffered until
/// `commit` so their bodies can be appended to the segment files (and
/// fsynced) before any entry that points at them is committed, the same
/// crash window the redb writer keeps.
///
/// `overlay` is the writer-local view of every blocks-table slot this
/// writer has touched. The write batch is invisible to reads until commit,
/// so a second block landing at the same slot within one batch (a Byron
/// boundary) and consecutive `undo`s at one slot resolve against the
/// overlay first and the committed state second — the reads redb gets for
/// free from its transaction seeing its own writes.
struct ArchiveBatch {
    batch: OwnedWriteBatch,
    /// Minimum format raised during this batch, if any. When set, the batch
    /// commits with `PersistMode::SyncAll` so the format bump and the data
    /// that requires it land together durably.
    min_format: Option<u32>,
}

pub struct ArchiveWriter {
    store: ArchiveStore,
    batch: Mutex<ArchiveBatch>,
    pending_blocks: Mutex<Vec<(ChainPoint, RawBlock)>>,
    overlay: Mutex<HashMap<BlockSlot, Vec<BlockLocation>>>,
    #[cfg(test)]
    fail_index_commit: bool,
}

impl ArchiveWriter {
    fn new(store: &ArchiveStore) -> Self {
        Self {
            batch: Mutex::new(ArchiveBatch {
                batch: store.db.batch(),
                min_format: None,
            }),
            store: store.clone(),
            pending_blocks: Mutex::new(Vec::new()),
            overlay: Mutex::new(HashMap::new()),
            #[cfg(test)]
            fail_index_commit: false,
        }
    }

    fn resolve_locations(
        &self,
        overlay: &HashMap<BlockSlot, Vec<BlockLocation>>,
        slot: BlockSlot,
    ) -> Result<Vec<BlockLocation>, ArchiveError> {
        if let Some(locations) = overlay.get(&slot) {
            return Ok(locations.clone());
        }

        let snapshot = self.store.db.snapshot();
        self.store.stored_locations(&snapshot, slot)
    }
}

impl CoreArchiveWriter for ArchiveWriter {
    fn apply(&self, point: &ChainPoint, block: &RawBlock) -> Result<(), ArchiveError> {
        self.pending_blocks
            .lock()
            .unwrap()
            .push((point.clone(), block.clone()));
        Ok(())
    }

    fn write_log(
        &self,
        ns: Namespace,
        key: &LogKey,
        value: &EntityValue,
    ) -> Result<(), ArchiveError> {
        // The namespace is resolved here so an unknown one fails at the call
        // that names it rather than at commit.
        self.store.check_namespace(ns)?;

        let mut guard = self.batch.lock().unwrap();
        guard.batch.insert(
            &self.store.logs,
            build_log_key(ns, key).as_slice(),
            value.as_slice(),
        );

        Ok(())
    }

    fn delete_log(&self, ns: Namespace, key: &LogKey) -> Result<(), ArchiveError> {
        self.store.check_namespace(ns)?;

        let mut guard = self.batch.lock().unwrap();
        guard
            .batch
            .remove(&self.store.logs, build_log_key(ns, key).as_slice());

        Ok(())
    }

    /// Undo the block at `point`.
    ///
    /// A rollback walks the chain backwards, so at a slot holding more than
    /// one block the one to remove is the newest — position 0 — and the slot
    /// survives until its last block is gone. The segment file is cut at the
    /// removed block's frame immediately.
    fn undo(&self, point: &ChainPoint) -> Result<(), ArchiveError> {
        let slot = point.slot();

        let mut overlay = self.overlay.lock().unwrap();
        let mut locations = self.resolve_locations(&overlay, slot)?;

        if locations.is_empty() {
            return Ok(());
        }

        let removed = locations.remove(0);

        let mut guard = self.batch.lock().unwrap();
        if locations.is_empty() {
            guard.batch.remove(&self.store.blocks, slot.to_be_bytes());
        } else {
            guard.batch.insert(
                &self.store.blocks,
                slot.to_be_bytes(),
                encode_locations(&locations),
            );
        }
        drop(guard);

        overlay.insert(slot, locations);

        self.store
            .flatfiles
            .truncate(removed.segment_id, removed.offset)
            .map_err(io_err)?;

        Ok(())
    }

    fn apply_index(&self, deltas: &[ArchiveIndexDelta]) -> Result<(), ArchiveError> {
        let mut guard = self.batch.lock().unwrap();

        exact::apply(&mut guard.batch, &self.store.exact, deltas)?;
        tags::apply(&mut guard.batch, &self.store.tags, deltas)?;

        Ok(())
    }

    fn undo_index(&self, deltas: &[ArchiveIndexDelta]) -> Result<(), ArchiveError> {
        let mut guard = self.batch.lock().unwrap();

        exact::undo(&mut guard.batch, &self.store.exact, deltas)?;
        tags::undo(&mut guard.batch, &self.store.tags, deltas)?;

        Ok(())
    }

    fn write_entity(
        &self,
        kind: dolos_core::EntityKind,
        key: &[u8],
        slot: BlockSlot,
    ) -> Result<(), ArchiveError> {
        let mut guard = self.batch.lock().unwrap();

        entity::insert(&mut guard.batch, &self.store.entity, kind, key, slot)
    }

    fn require_format(&self, format: u32) -> Result<(), ArchiveError> {
        let mut guard = self.batch.lock().unwrap();
        let Some(persisted) = self.store.format()? else {
            return Ok(());
        };
        let current = guard.min_format.unwrap_or(persisted);
        if format > current {
            guard
                .batch
                .insert(&self.store.meta, FORMAT_KEY, format.to_be_bytes());
            guard.min_format = Some(format);
        }

        Ok(())
    }

    fn append_prehashed(
        &self,
        records: impl IntoIterator<Item = IndexRecord>,
    ) -> Result<(), ArchiveError> {
        let mut guard = self.batch.lock().unwrap();

        // Records arrive sorted, hence grouped by dimension/kind: hash each
        // group's dimension once instead of once per record. The cached
        // dimension is owned because a record no longer outlives its own
        // iteration step — the clone is one per group, not one per record.
        let mut tag_dim: Option<(Cow<'static, str>, [u8; DIM_HASH_SIZE])> = None;
        let mut exact_dim: Option<(ExactKind, [u8; DIM_HASH_SIZE])> = None;

        for record in records {
            match record {
                IndexRecord::Tag(tag) => {
                    let dim_hash = match &tag_dim {
                        Some((cached, hash)) if cached == &tag.dimension => *hash,
                        _ => {
                            let hash = hash_dimension(dim_prefix::BLOCK, tag.dimension());
                            tag_dim = Some((tag.dimension.clone(), hash));
                            hash
                        }
                    };

                    tags::insert_prehashed(&mut guard.batch, &self.store.tags, &tag, dim_hash);
                }
                IndexRecord::Exact(exact) => {
                    let dim_hash = match exact_dim {
                        Some((cached, hash)) if cached == exact.kind => hash,
                        _ => {
                            let hash = hash_dimension(dim_prefix::EXACT, exact.kind.as_str());
                            exact_dim = Some((exact.kind, hash));
                            hash
                        }
                    };

                    exact::insert_prehashed(&mut guard.batch, &self.store.exact, &exact, dim_hash);
                }
            }
        }

        Ok(())
    }

    fn commit(self) -> Result<(), ArchiveError> {
        // 1. Batch-append all pending blocks to flat files (fsync inside).
        // 2. Insert all location entries into the write batch.
        // 3. Commit the batch (log rows and index entries are already in it).
        let pending = self.pending_blocks.into_inner().unwrap();
        let mut overlay = self.overlay.into_inner().unwrap();
        let ArchiveBatch {
            mut batch,
            min_format,
        } = self.batch.into_inner().unwrap();

        if !pending.is_empty() {
            let items: Vec<(u32, &[u8])> = pending
                .iter()
                .map(|(point, block)| {
                    let segment_id = BlockLocation::segment_for_slot(point.slot());
                    (segment_id, block.as_slice())
                })
                .collect();

            let locations = self.store.flatfiles.append_batch(&items).map_err(io_err)?;

            let snapshot = self.store.db.snapshot();

            for (i, (point, body)) in pending.iter().enumerate() {
                let slot = point.slot();
                let incoming = locations[i];

                let existing = match overlay.get(&slot) {
                    Some(locations) => locations.clone(),
                    None => self.store.stored_locations(&snapshot, slot)?,
                };

                let merged = merge_location(existing, incoming, body, &self.store.flatfiles)?;

                batch.insert(
                    &self.store.blocks,
                    slot.to_be_bytes(),
                    encode_locations(&merged),
                );
                overlay.insert(slot, merged);
            }
        }

        #[cfg(test)]
        if self.fail_index_commit {
            return Err(io_err(std::io::Error::other(
                "injected index commit failure",
            )));
        }
        let mode = if min_format.is_some() {
            PersistMode::SyncAll
        } else {
            PersistMode::Buffer
        };
        batch.durability(Some(mode)).commit().map_err(fjall_err)?;

        if min_format.is_none() && self.store.preset.archive().database.flush_on_commit {
            self.store
                .db
                .persist(PersistMode::Buffer)
                .map_err(fjall_err)?;
        }

        Ok(())
    }
}

/// Fold a newly written block into the locations already held at its slot.
///
/// An identical body means this block is being written again (a resumed
/// restore rewriting the layer it was in the middle of): the entry that
/// points at the original stays exactly where it is, and the frame just
/// appended is the one nothing points at — dead space, not corruption.
/// Repointing would move an index entry forward in the segment past a block
/// it precedes in the chain, and `undo` truncates at the offset it removes,
/// so that block's bytes would go with the cut. A location names a frame,
/// not a body length, so the comparison decodes each candidate.
///
/// Anything else is a second block at the same slot, and it takes position
/// 0: blocks arrive in chain order, so the newcomer is the one the slot
/// should resolve to.
fn merge_location(
    existing: Vec<BlockLocation>,
    incoming: BlockLocation,
    body: &RawBlock,
    flatfiles: &FlatFileStore,
) -> Result<Vec<BlockLocation>, ArchiveError> {
    if existing.is_empty() {
        return Ok(vec![incoming]);
    }

    for loc in existing.iter() {
        let stored = flatfiles.read(loc).map_err(io_err)?;

        if stored == **body {
            return Ok(existing);
        }
    }

    let mut merged = existing;
    merged.insert(0, incoming);

    Ok(merged)
}

/// Iterator over a range of log rows within one namespace.
///
/// Fuses after the first error: a range scan that failed mid-way must not
/// look like a shorter, complete result to a consumer that signs or
/// compares what it read.
pub struct LogIter {
    inner: fjall::Iter,
    done: bool,
}

impl Iterator for LogIter {
    type Item = Result<(LogKey, EntityValue), ArchiveError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }

        let guard = self.inner.next()?;

        let item = match guard.into_inner() {
            Ok((key, value)) => decode_log_key(&key)
                .map(|key| (key, value.to_vec()))
                .map_err(ArchiveError::from),
            Err(e) => Err(fjall_err(e)),
        };

        self.done = item.is_err();

        Some(item)
    }
}

/// Empty iterator for the unused multimap read surface.
///
/// The trait declares the associated type but no trait method returns it,
/// and no log namespace is a multimap today.
pub struct EmptyEntityValueIter;

impl Iterator for EmptyEntityValueIter {
    type Item = Result<EntityValue, ArchiveError>;

    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

type IndexEntry = (BlockSlot, BlockLocation);

/// Iterator over a range of blocks, reading lazily from flat files.
///
/// A slot can hold more than one block, so an index entry expands to a run
/// of locations and whatever is left of the entry each end is working
/// through is buffered here. When one end's range runs dry it drains the
/// other end's buffer, which is what keeps a forward and a backward walk
/// from yielding a block twice or dropping one where they meet.
pub struct BlockIter {
    inner: fjall::Iter,
    front: VecDeque<IndexEntry>,
    back: VecDeque<IndexEntry>,
    flatfiles: Arc<FlatFileStore>,
}

impl BlockIter {
    fn decode_guard(guard: fjall::Guard) -> Option<(BlockSlot, Vec<BlockLocation>)> {
        let (key, value) = guard.into_inner().ok()?;

        let slot_bytes: [u8; 8] = key.as_ref().get(..8)?.try_into().ok()?;
        let slot = u64::from_be_bytes(slot_bytes);

        Some((slot, decode_locations(&value).collect()))
    }

    fn next_entry(&mut self) -> Option<IndexEntry> {
        loop {
            if let Some(entry) = self.front.pop_front() {
                return Some(entry);
            }

            let Some(guard) = self.inner.next() else {
                return self.back.pop_front();
            };

            let (slot, locations) = Self::decode_guard(guard)?;

            self.front
                .extend(locations.into_iter().rev().map(|loc| (slot, loc)));
        }
    }

    fn next_entry_back(&mut self) -> Option<IndexEntry> {
        loop {
            if let Some(entry) = self.back.pop_back() {
                return Some(entry);
            }

            let Some(guard) = self.inner.next_back() else {
                return self.front.pop_back();
            };

            let (slot, locations) = Self::decode_guard(guard)?;

            self.back
                .extend(locations.into_iter().rev().map(|loc| (slot, loc)));
        }
    }
}

impl Iterator for BlockIter {
    type Item = (BlockSlot, BlockBody);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (slot, loc) = self.next_entry()?;
            match self.flatfiles.read(&loc) {
                Ok(data) => return Some((slot, data)),
                Err(_) => continue, // skip unreadable blocks
            }
        }
    }
}

impl DoubleEndedIterator for BlockIter {
    fn next_back(&mut self) -> Option<Self::Item> {
        loop {
            let (slot, loc) = self.next_entry_back()?;
            match self.flatfiles.read(&loc) {
                Ok(data) => return Some((slot, data)),
                Err(_) => continue,
            }
        }
    }
}

impl dolos_core::archive::Skippable for BlockIter {
    fn skip_forward(&mut self, n: usize) {
        for _ in 0..n {
            if self.next_entry().is_none() {
                break;
            }
        }
    }

    fn skip_backward(&mut self, n: usize) {
        for _ in 0..n {
            if self.next_entry_back().is_none() {
                break;
            }
        }
    }
}

impl CoreArchiveStore for ArchiveStore {
    type BlockIter<'a> = Viewed<BlockIter>;
    type Writer = ArchiveWriter;
    type LogIter = Viewed<LogIter>;
    type EntityValueIter = EmptyEntityValueIter;
    type SlotIter = Viewed<SlotIter>;
    type TagIter = Viewed<TagIter>;
    type ExactIter = Viewed<ExactIter>;
    type EntityRecordIter = Viewed<EntityRecordIter>;

    fn start_writer(&self) -> Result<Self::Writer, ArchiveError> {
        self.writable()?;

        Ok(ArchiveWriter::new(self))
    }

    fn read_logs(
        &self,
        ns: Namespace,
        keys: &[&LogKey],
    ) -> Result<Vec<Option<EntityValue>>, ArchiveError> {
        self.check_namespace(ns)?;

        let snapshot = self.db.snapshot();
        let mut out = Vec::with_capacity(keys.len());

        for key in keys {
            let value = snapshot
                .get(&self.logs, build_log_key(ns, key))
                .map_err(fjall_err)?;
            out.push(value.map(|v| v.as_ref().to_vec()));
        }

        Ok(out)
    }

    fn iter_logs(&self, ns: Namespace, range: KeyRange) -> Result<Self::LogIter, ArchiveError> {
        self.check_namespace(ns)?;

        let snapshot = self.db.snapshot();
        let inner = snapshot.range(&self.logs, build_range(ns, &range));

        Ok(self.viewed(LogIter { inner, done: false }))
    }

    fn get_block_by_slot(&self, slot: &BlockSlot) -> Result<Option<BlockBody>, ArchiveError> {
        let snapshot = self.db.snapshot();
        let locations = self.stored_locations(&snapshot, *slot)?;

        match locations.first() {
            Some(loc) => Ok(Some(self.flatfiles.read(loc).map_err(io_err)?)),
            None => Ok(None),
        }
    }

    /// Every block the archive holds at `slot`, in chain order.
    fn get_blocks_by_slot(&self, slot: &BlockSlot) -> Result<Vec<BlockBody>, ArchiveError> {
        let snapshot = self.db.snapshot();
        let locations = self.stored_locations(&snapshot, *slot)?;

        locations
            .into_iter()
            .rev()
            .map(|loc| self.flatfiles.read(&loc).map_err(io_err))
            .collect()
    }

    fn get_range<'a>(
        &self,
        from: Option<BlockSlot>,
        to: Option<BlockSlot>,
    ) -> Result<Self::BlockIter<'a>, ArchiveError> {
        let start = match from {
            Some(slot) => Bound::Included(slot.to_be_bytes()),
            None => Bound::Unbounded,
        };
        let end = match to {
            Some(slot) => Bound::Excluded(slot.to_be_bytes()),
            None => Bound::Unbounded,
        };

        let snapshot = self.db.snapshot();

        Ok(self.block_iter(&snapshot, (start, end), VecDeque::new(), VecDeque::new()))
    }

    fn blocks_after<'a>(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        let snapshot = self.db.snapshot();

        let Some((_, after)) = self.split_at_point(&snapshot, point)? else {
            return Ok(None);
        };

        let slot = point.slot();
        let front = after.into_iter().map(|loc| (slot, loc)).collect();
        let range = (Bound::Excluded(slot.to_be_bytes()), Bound::Unbounded);

        Ok(Some(self.block_iter(
            &snapshot,
            range,
            front,
            VecDeque::new(),
        )))
    }

    fn blocks_before<'a>(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Self::BlockIter<'a>>, ArchiveError> {
        let snapshot = self.db.snapshot();

        let Some((before, _)) = self.split_at_point(&snapshot, point)? else {
            return Ok(None);
        };

        let slot = point.slot();
        let back = before.into_iter().map(|loc| (slot, loc)).collect();
        let range = (Bound::Unbounded, Bound::Excluded(slot.to_be_bytes()));

        Ok(Some(self.block_iter(
            &snapshot,
            range,
            VecDeque::new(),
            back,
        )))
    }

    /// The walk is lazy, so only the block it yields is read past the slot.
    fn block_after(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        Ok(self.blocks_after(point)?.map(|mut blocks| blocks.next()))
    }

    /// The walk is lazy, so only the block it yields is read past the slot.
    fn block_before(
        &self,
        point: &ChainPoint,
    ) -> Result<Option<Option<(BlockSlot, BlockBody)>>, ArchiveError> {
        Ok(self
            .blocks_before(point)?
            .map(|mut blocks| blocks.next_back()))
    }

    fn find_intersect(&self, intersect: &[ChainPoint]) -> Result<Option<ChainPoint>, ArchiveError> {
        for point in intersect {
            let ChainPoint::Specific(slot, hash) = point else {
                return Ok(Some(ChainPoint::Origin));
            };

            // A slot can hold more than one block, and an intersect names one
            // of them by hash, so every block recorded there is a candidate.
            for body in self.get_blocks_by_slot(slot)? {
                let decoded =
                    MultiEraBlock::decode(&body).map_err(ArchiveError::BlockDecodingError)?;

                if decoded.hash().eq(hash) {
                    return Ok(Some(ChainPoint::Specific(decoded.slot(), decoded.hash())));
                }
            }
        }

        Ok(None)
    }

    fn get_tip(&self) -> Result<Option<(BlockSlot, BlockBody)>, ArchiveError> {
        let Some((slot, loc)) = self.newest_block()? else {
            return Ok(None);
        };

        let body = self.flatfiles.read(&loc).map_err(io_err)?;

        Ok(Some((slot, body)))
    }

    fn get_oldest_slot(&self) -> Result<Option<BlockSlot>, ArchiveError> {
        self.oldest_block_slot()
    }

    fn prune_history(
        &self,
        max_slots: u64,
        max_prune_slots: Option<u64>,
        max_prune_index_rows: Option<u64>,
    ) -> Result<bool, ArchiveError> {
        self.writable()?;

        let snapshot = self.db.snapshot();
        let max_entries =
            max_prune_index_rows.map(|rows| usize::try_from(rows).unwrap_or(usize::MAX));

        let Some(start) = self.oldest_slot_in(&snapshot)? else {
            *self.index_sweep.lock().map_err(|_| Error::LockPoisoned)? = IndexSweepState::default();
            tracing::debug!("no start point found on chain, skipping housekeeping");
            return Ok(true);
        };

        let last = snapshot
            .last_key_value(&self.blocks)
            .map(|guard| guard.key())
            .transpose()
            .map_err(fjall_err)?;

        let Some(last) = last else {
            tracing::debug!("no tip found on chain, skipping housekeeping");
            return Ok(true);
        };

        let last = u64::from_be_bytes(last.as_ref()[..8].try_into().unwrap());

        let delta = last.saturating_sub(start);
        let excess = delta.saturating_sub(max_slots);

        if excess == 0 {
            tracing::debug!(delta, max_slots, "no pruning necessary on chain");
            return self.sweep_indexes(&snapshot, start, max_slots, max_entries);
        }

        let (blocks_done, max_prune) = match max_prune_slots {
            Some(max) => (excess <= max, core::cmp::min(excess, max)),
            None => (true, excess),
        };

        let prune_before = start + max_prune;
        if max_prune == 0 {
            let indexes_done = self.sweep_indexes(&snapshot, start, max_slots, max_entries)?;
            return Ok(blocks_done && indexes_done);
        }

        tracing::info!(
            cutoff_slot = prune_before,
            start,
            excess,
            "pruning archive for excess history"
        );

        let mut batch = self.db.batch();

        // Blocks strictly before the cutoff slot.
        let to_remove = snapshot.range(&self.blocks, ..prune_before.to_be_bytes().to_vec());
        for guard in to_remove {
            let key = guard.key().map_err(fjall_err)?;
            batch.remove(&self.blocks, key);
        }

        let threshold_segment = BlockLocation::segment_for_slot(prune_before);
        self.flatfiles
            .delete_segments_before(threshold_segment)
            .map_err(io_err)?;

        // Log rows with a temporal prefix strictly before the cutoff, per
        // namespace — the price of the shared keyspace's hash prefix.
        for (&ns, _) in self.schema.iter() {
            let range = snapshot.range(
                &self.logs,
                namespace_start(ns)..build_temporal_bound(ns, prune_before),
            );
            for guard in range {
                let key = guard.key().map_err(fjall_err)?;
                batch.remove(&self.logs, key);
            }
        }

        let batch = batch.durability(Some(PersistMode::Buffer));
        batch.commit().map_err(fjall_err)?;

        // Index work shares one row budget, even after block pruning converges.
        let indexes_done = self.sweep_indexes(&snapshot, prune_before, max_slots, max_entries)?;

        Ok(blocks_done && indexes_done)
    }

    /// Commits are journaled with [`PersistMode::Buffer`]; this fsyncs the
    /// journal. Block bodies are synced by the commit that appends them, before
    /// the index entries pointing at them. A read-only view committed nothing.
    fn persist(&self) -> Result<(), ArchiveError> {
        if self.view.is_some() {
            return Ok(());
        }

        self.db.persist(PersistMode::SyncAll).map_err(fjall_err)?;

        Ok(())
    }

    fn require_format(&self, format: u32) -> Result<(), ArchiveError> {
        ArchiveStore::require_format(self, format).map_err(ArchiveError::from)
    }

    /// Ingested runs for `archive-blocks` and `archive-logs` ([`ingest`]);
    /// a finished run's tables and version are synced by `finish`.
    fn start_ingest(&self) -> Result<Box<dyn ArchiveIngest + '_>, ArchiveError> {
        self.writable()?;

        Ok(Box::new(ingest::Ingest::new(self, ingest::L0_GUARD)))
    }

    fn settle_ingested(&self) -> Result<Settling, ArchiveError> {
        self.writable()?;

        Ok(Settling::of(ingest::settle(self)?))
    }

    /// Drop everything the archive holds after `after`.
    ///
    /// Blocks are cut at `after` itself: at a slot holding more than one, the
    /// ones the chain puts after it go. Log rows *at* the slot go with the
    /// cut — the exact boundary redb's `remove_after` draws by comparing full
    /// log keys against the bare 8-byte temporal prefix.
    fn truncate_front(&self, after: &ChainPoint) -> Result<(), ArchiveError> {
        self.writable()?;

        let slot = after.slot();
        let snapshot = self.db.snapshot();

        let mut batch = self.db.batch();

        // Find the earliest location dropped to know where to truncate the
        // segment file: a slot holding more than one block contributes every
        // one it drops, so the cut lands before the earliest body it has to
        // drop and none survives.
        let mut earliest_after: Option<BlockLocation> = None;
        let mut drop_location = |loc: BlockLocation| match &earliest_after {
            Some(prev)
                if prev.segment_id < loc.segment_id
                    || (prev.segment_id == loc.segment_id && prev.offset <= loc.offset) => {}
            _ => earliest_after = Some(loc),
        };

        // Stored newest first, so the blocks the chain puts after `after`
        // lead.
        let mut at_slot = self.stored_locations(&snapshot, slot)?;
        if at_slot.len() > 1 {
            let bodies = at_slot
                .iter()
                .rev()
                .map(|loc| self.flatfiles.read(loc).map_err(io_err))
                .collect::<Result<Vec<_>, _>>()?;

            let dropped = at_slot.len() - blocks_through(&bodies, after);

            if dropped > 0 {
                at_slot.drain(..dropped).for_each(&mut drop_location);
                batch.insert(&self.blocks, slot.to_be_bytes(), encode_locations(&at_slot));
            }
        }

        if let Some(from) = slot.checked_add(1) {
            let range = snapshot.range(&self.blocks, from.to_be_bytes().to_vec()..);

            for guard in range {
                let (key, value) = guard.into_inner().map_err(fjall_err)?;

                decode_locations(&value).for_each(&mut drop_location);

                batch.remove(&self.blocks, key);
            }
        }

        // Log rows with a temporal prefix at or after the cut slot.
        for (&ns, _) in self.schema.iter() {
            let range = snapshot.range(
                &self.logs,
                (
                    Bound::Included(build_temporal_bound(ns, slot)),
                    namespace_end(ns),
                ),
            );
            for guard in range {
                let key = guard.key().map_err(fjall_err)?;
                batch.remove(&self.logs, key);
            }
        }

        if let Some(loc) = earliest_after {
            self.flatfiles
                .truncate(loc.segment_id, loc.offset)
                .map_err(io_err)?;
        }

        let batch = batch.durability(Some(PersistMode::Buffer));
        batch.commit().map_err(fjall_err)?;

        Ok(())
    }

    fn slot_by_block_hash(&self, block_hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        let snapshot = self.db.snapshot();
        exact::get_by_block_hash(&snapshot, &self.exact, block_hash).map_err(ArchiveError::from)
    }

    fn slot_by_block_number(&self, number: u64) -> Result<Option<BlockSlot>, ArchiveError> {
        let snapshot = self.db.snapshot();
        exact::get_by_block_number(&snapshot, &self.exact, number).map_err(ArchiveError::from)
    }

    fn slot_by_tx_hash(&self, tx_hash: &[u8]) -> Result<Option<BlockSlot>, ArchiveError> {
        let snapshot = self.db.snapshot();
        exact::get_by_tx_hash(&snapshot, &self.exact, tx_hash).map_err(ArchiveError::from)
    }

    fn entity_slots(
        &self,
        kind: dolos_core::EntityKind,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<BlockSlot>>, ArchiveError> {
        let snapshot = self.db.snapshot();
        entity::get_many(&snapshot, &self.entity, kind, keys)
    }

    fn slots_by_tag(
        &self,
        dimension: TagDimension,
        key: &[u8],
        start: BlockSlot,
        end: BlockSlot,
    ) -> Result<Self::SlotIter, ArchiveError> {
        // The stored key form is the write path's, not this method's: the same
        // `key_hash` an insert used, so a query cannot look under bytes an
        // insert would not have written.
        let hash = key_hash(key);

        let snapshot = self.db.snapshot();

        let iter = SlotIter::new(&snapshot, &self.tags, dimension, hash, start, end)?;

        Ok(self.viewed(iter))
    }

    fn iter_archive_tags(
        &self,
        dimensions: &[TagDimension],
        slots: Range<BlockSlot>,
    ) -> Result<Self::TagIter, ArchiveError> {
        // One snapshot for the whole traversal: every dimension prefix is read
        // from the same MVCC view, so the record set is consistent even under
        // concurrent writes.
        let snapshot = self.db.snapshot();

        Ok(self.viewed(TagIter::new(snapshot, &self.tags, dimensions, slots)))
    }

    fn iter_exact_records(&self, slots: Range<BlockSlot>) -> Result<Self::ExactIter, ArchiveError> {
        let snapshot = self.db.snapshot();

        Ok(self.viewed(ExactIter::new(snapshot, &self.exact, slots)))
    }

    fn iter_entity_records(
        &self,
        kinds: &[dolos_core::EntityKind],
        slots: Range<BlockSlot>,
    ) -> Result<Self::EntityRecordIter, ArchiveError> {
        let snapshot = self.db.snapshot();

        Ok(self.viewed(EntityRecordIter::new(snapshot, &self.entity, kinds, slots)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn point(slot: u64) -> ChainPoint {
        ChainPoint::Specific(slot, pallas::crypto::hash::Hash::new([0u8; 32]))
    }

    fn body(slot: BlockSlot, tag: u8) -> RawBlock {
        Arc::new(
            format!("block at slot {slot} tag {tag} ")
                .repeat(12)
                .into_bytes(),
        )
    }

    fn write(store: &ArchiveStore, blocks: &[(BlockSlot, RawBlock)]) {
        let writer = store.start_writer().unwrap();
        for (slot, body) in blocks {
            writer.apply(&point(*slot), body).unwrap();
        }
        writer.commit().unwrap();
    }

    fn locations(store: &ArchiveStore, slot: BlockSlot) -> Vec<BlockLocation> {
        store.stored_locations(&store.db.snapshot(), slot).unwrap()
    }

    fn segment_bytes(store: &ArchiveStore, segment: u32) -> Vec<u8> {
        std::fs::read(store.flatfiles.segment_path(segment)).unwrap()
    }

    fn number_delta(slot: u64, number: u64) -> ArchiveIndexDelta {
        ArchiveIndexDelta {
            slot,
            block_number: Some(number),
            ..Default::default()
        }
    }

    fn write_indexes(store: &ArchiveStore, deltas: &[ArchiveIndexDelta]) {
        let writer = store.start_writer().unwrap();
        writer.apply_index(deltas).unwrap();
        writer.commit().unwrap();
    }

    fn tagged_slots(store: &ArchiveStore, key: &[u8]) -> Vec<u64> {
        store
            .slots_by_tag("address", key, 0, u64::MAX)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// The oldest slot comes from the index alone, so a block whose body no
    /// longer reads still bounds a walk, and reading that body fails.
    #[test]
    fn the_oldest_slot_counts_a_block_whose_body_does_not_read() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write(&store, &[(100, body(100, 0)), (200, body(200, 0))]);

        let oldest = locations(&store, 100)[0];
        let mut segment = segment_bytes(&store, oldest.segment_id);
        let frame = oldest.offset as usize;
        segment[frame..frame + 4].fill(0);
        std::fs::write(store.flatfiles.segment_path(oldest.segment_id), segment).unwrap();

        assert_eq!(store.get_oldest_slot().unwrap(), Some(100));
        assert!(store.get_block_by_slot(&100).is_err());
        assert_eq!(
            store.get_block_by_slot(&200).unwrap(),
            Some(body(200, 0).to_vec())
        );
    }

    #[test]
    fn index_chunks_share_budget_and_cursor_and_read_fresh_values() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        let mut deltas: Vec<_> = (1..=4).map(|number| number_delta(10, number)).collect();
        deltas[0]
            .tags
            .push(dolos_core::Tag::new("address", vec![1; 28]));
        write_indexes(&store, &deltas);

        assert!(!store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(2))
            .unwrap());
        assert!(tagged_slots(&store, &[1; 28]).is_empty());
        assert_eq!(store.slot_by_block_number(1).unwrap(), None);
        assert_eq!(store.slot_by_block_number(2).unwrap(), Some(10));

        write_indexes(&store, &[number_delta(20, 2)]);
        let clone = store.clone();
        assert!(!clone
            .sweep_indexes(&clone.db.snapshot(), 20, 1_600, Some(1))
            .unwrap());
        assert_eq!(store.slot_by_block_number(2).unwrap(), Some(20));
        assert_eq!(store.slot_by_block_number(3).unwrap(), Some(10));

        write_indexes(&store, &[number_delta(30, 3)]);
        assert!(!store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(1))
            .unwrap());
        assert_eq!(store.slot_by_block_number(3).unwrap(), Some(30));
        assert_eq!(store.slot_by_block_number(4).unwrap(), Some(10));

        // Ending exactly on the budget cannot peek to discover exhaustion.
        assert!(!store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(1))
            .unwrap());
        assert_eq!(store.slot_by_block_number(4).unwrap(), None);
        assert!(store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(1))
            .unwrap());
        assert_eq!(store.slot_by_block_number(2).unwrap(), Some(20));
        assert_eq!(store.slot_by_block_number(3).unwrap(), Some(30));

        let empty = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        assert!(empty
            .sweep_indexes(&empty.db.snapshot(), 20, 1_600, Some(1))
            .unwrap());
    }

    #[test]
    fn failed_index_chunk_keeps_deletions_and_cursor_retryable() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        let mut deltas = vec![
            number_delta(10, 1),
            number_delta(10, 2),
            number_delta(30, 3),
        ];
        deltas[0]
            .tags
            .push(dolos_core::Tag::new("address", vec![1; 28]));
        write_indexes(&store, &deltas);
        let (key, value) = store
            .db
            .snapshot()
            .iter(&store.exact)
            .nth(1)
            .unwrap()
            .into_inner()
            .unwrap();
        store.exact.insert(key.clone(), [0u8]).unwrap();

        let error = store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(4))
            .unwrap_err();
        assert!(matches!(error, ArchiveError::InternalError(_)));
        assert_eq!(store.slot_by_block_number(1).unwrap(), Some(10));
        assert_eq!(store.slot_by_block_number(3).unwrap(), Some(30));
        // The earlier tag chunk committed, unlike the failed exact chunk.
        assert!(tagged_slots(&store, &[1; 28]).is_empty());

        store.exact.insert(key, value).unwrap();
        assert!(store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(4))
            .unwrap());
        assert_eq!(store.slot_by_block_number(1).unwrap(), None);
        assert_eq!(store.slot_by_block_number(2).unwrap(), None);
        assert_eq!(store.slot_by_block_number(3).unwrap(), Some(30));
    }

    #[test]
    fn index_sweep_resets_unsafe_cutoffs_and_uncapped_prune_finishes_newer_work() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write_indexes(&store, &[number_delta(10, 1), number_delta(70, 2)]);
        assert!(!store
            .sweep_indexes(&store.db.snapshot(), 100, 1_600, Some(1))
            .unwrap());
        assert!(store
            .sweep_indexes(&store.db.snapshot(), 50, 1_600, Some(10))
            .unwrap());
        assert_eq!(store.slot_by_block_number(2).unwrap(), Some(70));

        // A newer uncapped cutoff must clean even a sub-threshold tail.
        assert!(store
            .sweep_indexes(&store.db.snapshot(), 80, 1_600, None)
            .unwrap());
        assert_eq!(store.slot_by_block_number(2).unwrap(), None);
        write_indexes(&store, &[number_delta(190, 3), number_delta(210, 4)]);
        assert!(!store
            .sweep_indexes(&store.db.snapshot(), 180, 1_600, Some(1))
            .unwrap());
        // Finish the older active pass, then the newer cutoff in the same call.
        assert!(store
            .sweep_indexes(&store.db.snapshot(), 200, 1_600, None)
            .unwrap());
        assert_eq!(store.slot_by_block_number(3).unwrap(), None);
        assert_eq!(store.slot_by_block_number(4).unwrap(), Some(210));

        // Regression must also reset an already completed pass.
        write_indexes(&store, &[number_delta(90, 5), number_delta(110, 6)]);
        assert!(store
            .sweep_indexes(&store.db.snapshot(), 100, 1_600, Some(10))
            .unwrap());
        assert_eq!(store.slot_by_block_number(5).unwrap(), None);
        assert_eq!(store.slot_by_block_number(6).unwrap(), Some(110));
    }

    #[test]
    fn zero_prune_budget_only_cleans_indexes_below_retained_blocks() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write(&store, &[(10, body(10, 0)), (100, body(100, 0))]);
        write_indexes(
            &store,
            &[
                number_delta(0, 0),
                number_delta(10, 10),
                number_delta(100, 100),
            ],
        );
        assert!(!store.prune_history(10, Some(0), Some(100_000)).unwrap());
        assert_eq!(
            store.get_block_by_slot(&10).unwrap(),
            Some((*body(10, 0)).clone())
        );
        assert_eq!(
            store.get_block_by_slot(&100).unwrap(),
            Some((*body(100, 0)).clone())
        );
        assert_eq!(store.slot_by_block_number(0).unwrap(), None);
        assert_eq!(store.slot_by_block_number(10).unwrap(), Some(10));
        assert_eq!(store.slot_by_block_number(100).unwrap(), Some(100));
    }

    #[test]
    fn slot_capped_prune_without_index_budget_finishes_every_chunk() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write(&store, &[(10, body(10, 0)), (1_000, body(1_000, 0))]);
        let expired = INDEX_SWEEP_CHUNK_ENTRIES as u64 + 1;
        let mut deltas: Vec<_> = (1..=expired)
            .map(|number| number_delta(10, number))
            .collect();
        deltas.push(number_delta(1_000, expired + 1));
        write_indexes(&store, &deltas);

        // One slot of block pruning, yet the index cleanup below it completes.
        assert!(!store.prune_history(100, Some(1), None).unwrap());
        assert_eq!(store.slot_by_block_number(1).unwrap(), None);
        assert_eq!(store.slot_by_block_number(expired).unwrap(), None);
        assert_eq!(
            store.slot_by_block_number(expired + 1).unwrap(),
            Some(1_000)
        );
    }

    #[test]
    fn zero_index_budget_still_advances() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write_indexes(&store, &[number_delta(10, 1), number_delta(10, 2)]);

        let mut done = false;
        for _ in 0..10 {
            done = store
                .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(0))
                .unwrap();
            if done {
                break;
            }
        }
        assert!(done, "a zero budget must not stall the sweep");
        assert_eq!(store.slot_by_block_number(1).unwrap(), None);
        assert_eq!(store.slot_by_block_number(2).unwrap(), None);
    }

    #[test]
    fn empty_archive_clears_progress_without_sweeping_orphan_indexes() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write_indexes(&store, &[number_delta(10, 1), number_delta(10, 2)]);
        assert!(!store
            .sweep_indexes(&store.db.snapshot(), 20, 1_600, Some(1))
            .unwrap());
        assert!(store.prune_history(100, Some(1), Some(100_000)).unwrap());
        assert_eq!(store.slot_by_block_number(2).unwrap(), Some(10));

        // Slot zero is not a safe deletion cutoff either.
        write(&store, &[(0, body(0, 0))]);
        assert!(store.prune_history(100, Some(1), Some(100_000)).unwrap());
        assert_eq!(store.slot_by_block_number(2).unwrap(), Some(10));
        // Reintroducing a key before the old cursor proves that it was reset.
        write_indexes(&store, &[number_delta(10, 1)]);
        write(&store, &[(100, body(100, 0))]);
        assert!(store.prune_history(0, Some(100), Some(100_000)).unwrap());
        assert_eq!(store.slot_by_block_number(1).unwrap(), None);
        assert_eq!(store.slot_by_block_number(2).unwrap(), None);
    }

    #[test]
    fn a_reopened_store_holds_its_preset() {
        let dir = tempfile::tempdir().unwrap();
        let open =
            || ArchiveStore::open(StateSchema::default(), dir.path(), None, Preset::Standard);

        let store = open().unwrap();
        store.shutdown().unwrap();
        drop(store);

        let store = open().unwrap();
        crate::preset::assert_fjall_holds(store.database(), &store.tuning());
        crate::preset::assert_memtables_hold(store.database(), &store.tuning());
    }

    fn files(dir: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let mut found = Vec::new();

        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();

            if path.is_dir() {
                found.extend(files(&path));
            } else {
                found.push((path.clone(), std::fs::read(&path).unwrap()));
            }
        }

        found.sort();
        found
    }

    const TAGGED: [u8; 28] = [1; 28];

    fn schema() -> StateSchema {
        let mut schema = StateSchema::default();
        schema.insert("logs", dolos_core::NamespaceType::KeyValue);
        schema
    }

    /// An archive holding, at each of `slots`, a block, a log row, a tag and
    /// a block number, its index flushed to tables, shut down by its writer.
    fn archived(path: &Path, slots: std::ops::Range<BlockSlot>) {
        let store = ArchiveStore::open(schema(), path, None, Preset::Standard).unwrap();
        let blocks: Vec<_> = slots.clone().map(|slot| (slot, body(slot, 0))).collect();

        write(&store, &blocks);

        let deltas: Vec<_> = slots
            .clone()
            .map(|slot| ArchiveIndexDelta {
                tags: vec![dolos_core::Tag::new("address", TAGGED.to_vec())],
                ..number_delta(slot, slot)
            })
            .collect();

        let writer = store.start_writer().unwrap();
        writer.apply_index(&deltas).unwrap();
        for slot in slots {
            writer
                .write_log("logs", &LogKey::of(slot, &1u32), &vec![1])
                .unwrap();
        }
        writer.commit().unwrap();

        for keyspace in [&store.blocks, &store.logs, &store.tags, &store.exact] {
            keyspace.rotate_memtable_and_wait().unwrap();
        }
        store.shutdown().unwrap();
    }

    fn open_view(path: &Path) -> ArchiveStore {
        ArchiveStore::open_view(schema(), path, None, Preset::Standard).unwrap()
    }

    fn left(dir: &Path) -> Vec<std::ffi::OsString> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    }

    /// A view over an index keyspace past its L0 threshold leaves its runs as
    /// they are: fjall queues a compaction for it on open, and a view has no
    /// workers to run one in its mirror.
    #[test]
    fn a_view_leaves_a_compaction_backlog_alone() {
        use fjall::AbstractTree;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");
        let runs = usize::from(Preset::Standard.archive().tags.l0_threshold) + 2;

        {
            let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();

            // Keys at both ends make every table overlap, so each flush is its
            // own L0 run; a manual flush queues no compaction.
            for run in 0..runs as u32 {
                store.tags.insert("a", run.to_be_bytes()).unwrap();
                store.tags.insert("z", run.to_be_bytes()).unwrap();
                store.tags.tree.flush_active_memtable(0).unwrap();
            }
            assert_eq!(store.tags.tree.l0_run_count(), runs);
            store.shutdown().unwrap();
        }

        let view = open_view(&path);
        std::thread::sleep(std::time::Duration::from_secs(1));
        assert_eq!(
            view.tags.tree.l0_run_count(),
            runs,
            "the view compacted its mirror"
        );
    }

    /// A writer, a prune, a truncation, a compaction or an identity on a
    /// read-only archive is refused and changes no file, the segments'
    /// included.
    #[test]
    fn a_read_only_archive_refuses_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");
        archived(&path, 100..103);

        let before = files(dir.path());

        {
            let store = open_view(&path);

            let errors = [
                store.start_writer().err().unwrap(),
                store.prune_history(0, None, None).err().unwrap(),
                store.truncate_front(&point(100)).err().unwrap(),
            ];

            for error in errors {
                assert!(error.to_string().contains("read-only"), "{error:?}");
            }

            // Nothing was committed through the view, so there is nothing to sync.
            store.persist().unwrap();

            for error in [
                store.compact().unwrap_err(),
                store.record_identity("other", 1).unwrap_err(),
            ] {
                assert!(matches!(error, Error::ReadOnly), "{error:?}");
            }
        }

        assert!(
            files(dir.path()) == before,
            "a read-only archive changed a file"
        );

        let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
        assert_eq!(store.get_tip().unwrap().unwrap().0, 102);
    }

    #[test]
    fn the_identity_and_format_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");

        {
            let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
            assert_eq!(store.identity().unwrap(), None);
            assert_eq!(store.format().unwrap(), None);

            store.record_identity("v2-beta.1", 7).unwrap();
        }

        let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
        assert_eq!(store.identity().unwrap().as_deref(), Some("v2-beta.1"));
        assert_eq!(store.format().unwrap(), Some(7));
        assert_eq!(
            store.meta.get(FORMAT_KEY).unwrap().unwrap().as_ref(),
            7u32.to_be_bytes()
        );
    }

    #[test]
    fn require_format_raises_atomically_and_never_lowers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");

        {
            let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
            store.record_identity("v2-beta.1", 1).unwrap();

            let writer = store.start_writer().unwrap();
            writer.require_format(2).unwrap();
            writer.require_format(1).unwrap();
            writer
                .write_log("logs", &LogKey::of(10, &1u32), &vec![42])
                .unwrap();
            writer.commit().unwrap();
            assert_eq!(store.format().unwrap(), Some(2));

            let writer = store.start_writer().unwrap();
            writer.require_format(1).unwrap();
            writer.require_format(2).unwrap();
            writer.commit().unwrap();
            assert_eq!(store.format().unwrap(), Some(2));
        }

        let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
        assert_eq!(store.identity().unwrap().as_deref(), Some("v2-beta.1"));
        assert_eq!(store.format().unwrap(), Some(2));
        let rows = store.read_logs("logs", &[&LogKey::of(10, &1u32)]).unwrap();
        assert_eq!(rows, vec![Some(vec![42])]);
    }

    #[test]
    fn store_require_format_raises_durably_leaves_unmarked_and_refuses_view() {
        let dir = tempfile::tempdir().unwrap();
        let marked = dir.path().join("marked");
        let unmarked = dir.path().join("unmarked");

        {
            let store = ArchiveStore::open(schema(), &marked, None, Preset::Standard).unwrap();
            store.record_identity("v2-beta.1", 1).unwrap();
            store.require_format(2).unwrap();
            assert_eq!(store.format().unwrap(), Some(2));
            store.require_format(1).unwrap();
            assert_eq!(store.format().unwrap(), Some(2));
        }

        let reopened = ArchiveStore::open(schema(), &marked, None, Preset::Standard).unwrap();
        assert_eq!(reopened.identity().unwrap().as_deref(), Some("v2-beta.1"));
        assert_eq!(reopened.format().unwrap(), Some(2));
        reopened.shutdown().unwrap();
        drop(reopened);

        let view = ArchiveStore::open_view(schema(), &marked, None, Preset::Standard).unwrap();
        assert!(matches!(view.require_format(3), Err(Error::ReadOnly)));
        drop(view);

        let store = ArchiveStore::open(schema(), &unmarked, None, Preset::Standard).unwrap();
        store.require_format(2).unwrap();
        assert_eq!(store.identity().unwrap(), None);
        assert_eq!(store.format().unwrap(), None);
    }

    #[test]
    fn batch_ingest_logs_raises_format_atomically() {
        use dolos_core::{compat::STORE_FORMAT, ArchiveIngest as _, BatchIngest};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");

        {
            let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
            store.record_identity("v2-beta.1", 1).unwrap();

            let mut ingest = BatchIngest::new(&store);
            ingest.logs("logs", vec![]).unwrap();
            assert_eq!(store.format().unwrap(), Some(1));

            ingest
                .logs("logs", vec![(LogKey::of(10, &1u32), vec![7])])
                .unwrap();
            Box::new(ingest).finish().unwrap();
            assert_eq!(store.format().unwrap(), Some(STORE_FORMAT));
        }

        let reopened = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
        assert_eq!(reopened.format().unwrap(), Some(STORE_FORMAT));
        assert_eq!(
            reopened
                .read_logs("logs", &[&LogKey::of(10, &1u32)])
                .unwrap(),
            vec![Some(vec![7])]
        );
    }

    /// Blocks committed and persisted are there when the archive is reopened
    /// without a shutdown. The fsync itself shows only after a power loss, so
    /// this pins that `persist` succeeds on a writable archive.
    #[test]
    fn a_persisted_commit_survives_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");

        {
            let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
            write(&store, &[(100, body(100, 0)), (101, body(101, 0))]);
            store.persist().unwrap();
        }

        let store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
        assert_eq!(store.get_tip().unwrap().unwrap().0, 101);
        assert_eq!(
            store.get_block_by_slot(&100).unwrap(),
            Some(body(100, 0).to_vec())
        );
    }

    /// An archive a stopped removal marked refuses every open, its views'
    /// included, naming the archive's database and the command to run
    /// again, a message the archive's own error keeps.
    #[test]
    fn an_archive_marked_as_being_removed_names_the_rerun() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");
        let index = path.join("index");
        archived(&path, 100..103);
        std::fs::write(index.join("version"), crate::REMOVING_VERSION).unwrap();

        for opened in [
            ArchiveStore::open(schema(), &path, None, Preset::Standard).err(),
            ArchiveStore::open_view(schema(), &path, None, Preset::Standard).err(),
        ] {
            let error = opened.expect("a marked archive does not open");

            assert!(
                matches!(&error, Error::BeingRemoved(at) if *at == index),
                "{error:?}"
            );
            assert!(ArchiveError::from(error)
                .to_string()
                .contains("run that command again"));
        }
    }

    /// The rows of the iterator `make` takes from a read-only open of the
    /// archive in `dir`, drained after the store is dropped, so that it alone
    /// holds the view; the view goes with it, not before.
    ///
    /// The view is checked as well as the rows: a table lsm-tree already
    /// opened stays readable on unix once its link is removed.
    fn drained<I: Iterator>(dir: &Path, make: impl FnOnce(&ArchiveStore) -> I) -> Vec<I::Item> {
        let store = open_view(&dir.join("archive"));
        let iter = make(&store);
        drop(store);
        assert_eq!(left(dir).len(), 2, "the view went before its iterator");

        let rows = iter.collect();
        assert_eq!(left(dir), ["archive"]);

        rows
    }

    fn read<T>(rows: Vec<Result<T, ArchiveError>>) -> u64 {
        rows.into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len() as u64
    }

    /// Each iterator, drained after its read-only archive is dropped, reads
    /// every row.
    #[test]
    fn an_iterator_outlives_its_read_only_archive() {
        const ROWS: u64 = 20_000;

        let dir = tempfile::tempdir().unwrap();
        archived(&dir.path().join("archive"), 0..ROWS);
        let dir = dir.path();

        let blocks = drained(dir, |store| store.get_range(None, None).unwrap());
        assert_eq!(blocks.len() as u64, ROWS);

        let logs = drained(dir, |store| {
            store.iter_logs("logs", KeyRange::all()).unwrap()
        });
        assert_eq!(read(logs), ROWS);

        let slots = drained(dir, |store| {
            store.slots_by_tag("address", &TAGGED, 0, u64::MAX).unwrap()
        });
        assert_eq!(read(slots), ROWS);

        let tags = drained(dir, |store| {
            store.iter_archive_tags(&["address"], 0..u64::MAX).unwrap()
        });
        assert_eq!(read(tags), ROWS);

        let exact = drained(dir, |store| store.iter_exact_records(0..u64::MAX).unwrap());
        assert!(read(exact) >= ROWS);
    }

    /// A writable open removes the view a killed observer left, which would
    /// otherwise keep the tables the writer compacts away on disk.
    #[test]
    fn a_writable_open_removes_a_killed_observers_view() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");
        archived(&path, 100..103);

        crate::view::left_by_a_kill(&path.join("index"), &path);
        assert_eq!(left(dir.path()).len(), 2);

        let _store = ArchiveStore::open(schema(), &path, None, Preset::Standard).unwrap();
        assert_eq!(left(dir.path()), ["archive"]);
    }

    #[test]
    fn reopen_finishes_index_cleanup_without_new_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let mut deltas = vec![
            number_delta(0, 0),
            number_delta(10, 10),
            number_delta(1_000, 1_000),
        ];
        for delta in &mut deltas {
            delta.block_hash = vec![0; 32];
            delta.block_hash[..8].copy_from_slice(&delta.slot.to_be_bytes());
            delta.tx_hashes = vec![delta.block_hash.clone()];
            delta
                .tags
                .push(dolos_core::Tag::new("address", vec![1; 28]));
        }
        {
            let store =
                ArchiveStore::open(StateSchema::default(), dir.path(), None, Preset::Standard)
                    .unwrap();
            write(&store, &[(1_000, body(1_000, 0))]);
            write_indexes(&store, &deltas);
            let clone = store.clone();
            assert!(!clone
                .sweep_indexes(&clone.db.snapshot(), 1_000, 100, Some(1))
                .unwrap());
            assert_eq!(tagged_slots(&store, &[1; 28]), [10, 1_000]);
            store.shutdown().unwrap();
        }
        let store =
            ArchiveStore::open(StateSchema::default(), dir.path(), None, Preset::Standard).unwrap();
        let mut done = false;
        for _ in 0..20 {
            done = store
                .prune_history(100, Some(10_000), Some(100_000))
                .unwrap();
            if done {
                break;
            }
        }
        assert!(
            done,
            "reopened cleanup must converge without importing blocks"
        );
        assert_eq!(tagged_slots(&store, &[1; 28]), [1_000]);
        assert_eq!(
            store.get_block_by_slot(&1_000).unwrap(),
            Some((*body(1_000, 0)).clone())
        );
        for delta in &deltas {
            let expected = (delta.slot == 1_000).then_some(1_000);
            assert_eq!(store.slot_by_block_number(delta.slot).unwrap(), expected);
            assert_eq!(
                store.slot_by_block_hash(&delta.block_hash).unwrap(),
                expected
            );
            assert_eq!(
                store.slot_by_tx_hash(&delta.tx_hashes[0]).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn automatic_index_failure_leaves_only_unindexed_frames_and_retry_keeps_original_locations() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write(&store, &[(1, body(1, 0))]);
        let original = locations(&store, 1);
        let second = Arc::new(vec![2; 128 << 10]);
        let third = Arc::new(vec![3; 128 << 10]);
        let mut writer = store.start_writer().unwrap();
        writer.apply(&point(2), &second).unwrap();
        writer.apply(&point(3), &third).unwrap();
        writer.fail_index_commit = true;
        assert!(writer.commit().is_err());
        assert!(locations(&store, 2).is_empty());
        assert!(locations(&store, 3).is_empty());
        let dead_end = segment_bytes(&store, 0).len() as u64;
        let writer = store.start_writer().unwrap();
        writer.apply(&point(1), &body(1, 0)).unwrap();
        writer.apply(&point(2), &second).unwrap();
        writer.apply(&point(3), &third).unwrap();
        writer.commit().unwrap();
        assert_eq!(locations(&store, 1), original);
        assert!(locations(&store, 2)[0].offset >= dead_end);
        assert_eq!(store.get_block_by_slot(&2).unwrap().unwrap(), *second);
        assert_eq!(store.get_block_by_slot(&3).unwrap().unwrap(), *third);
    }

    #[test]
    fn a_repeated_import_keeps_the_original_frame_and_leaves_the_copy_unnamed() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write(&store, &[(5, body(5, 0)), (9, body(9, 0))]);
        let original = locations(&store, 5);
        let len_before = segment_bytes(&store, 0).len();

        write(&store, &[(5, body(5, 0))]);

        assert_eq!(locations(&store, 5), original);
        assert!(
            segment_bytes(&store, 0).len() > len_before,
            "the copy is appended"
        );
        assert_eq!(store.get_block_by_slot(&5).unwrap().unwrap(), *body(5, 0));

        // A different body at the same slot is a second block, newest first.
        write(&store, &[(5, body(5, 1))]);
        let both = locations(&store, 5);
        assert_eq!(both.len(), 2);
        assert_eq!(both[1], original[0]);
        assert_eq!(
            store.get_blocks_by_slot(&5).unwrap(),
            vec![(*body(5, 0)).clone(), (*body(5, 1)).clone()]
        );
    }

    #[test]
    fn a_rollback_cuts_at_the_frame_and_retained_frames_are_not_rewritten() {
        let store = ArchiveStore::for_tempdir(StateSchema::default()).unwrap();
        write(&store, &[(1, body(1, 0)), (2, body(2, 0)), (3, body(3, 0))]);
        let before = segment_bytes(&store, 0);
        let cut = locations(&store, 3)[0].offset;
        let retained = locations(&store, 2);

        let writer = store.start_writer().unwrap();
        writer.undo(&point(3)).unwrap();
        writer.commit().unwrap();

        assert_eq!(segment_bytes(&store, 0), before[..cut as usize]);
        assert!(locations(&store, 3).is_empty());

        write(&store, &[(3, body(3, 1))]);
        let after = segment_bytes(&store, 0);
        assert_eq!(after[..cut as usize], before[..cut as usize]);
        assert_eq!(locations(&store, 3)[0].offset, cut);
        assert_eq!(locations(&store, 2), retained);
        assert_eq!(store.get_block_by_slot(&3).unwrap().unwrap(), *body(3, 1));
        assert_eq!(store.get_block_by_slot(&2).unwrap().unwrap(), *body(2, 0));
    }

    /// Any one keyspace of history counts as data: a block location, a log
    /// row, a tag or an exact lookup, each alone.
    #[test]
    fn every_history_keyspace_holds_data() {
        let mut schema = StateSchema::default();
        schema.insert("logs", dolos_core::NamespaceType::KeyValue);

        let empty = ArchiveStore::for_tempdir(schema.clone()).unwrap();
        assert!(!empty.holds_data().unwrap());

        let blocks = ArchiveStore::for_tempdir(schema.clone()).unwrap();
        write(&blocks, &[(10, body(10, 0))]);

        let logs = ArchiveStore::for_tempdir(schema.clone()).unwrap();
        let writer = logs.start_writer().unwrap();
        writer
            .write_log("logs", &LogKey::of(10, &1u32), &vec![1])
            .unwrap();
        writer.commit().unwrap();

        let tags = ArchiveStore::for_tempdir(schema.clone()).unwrap();
        write_indexes(
            &tags,
            &[ArchiveIndexDelta {
                slot: 10,
                tags: vec![dolos_core::Tag::new("address", vec![1; 28])],
                ..Default::default()
            }],
        );

        let exact = ArchiveStore::for_tempdir(schema).unwrap();
        write_indexes(&exact, &[number_delta(10, 1)]);

        for (only, store) in [&blocks, &logs, &tags, &exact].into_iter().enumerate() {
            let filled = [&store.blocks, &store.logs, &store.tags, &store.exact]
                .map(|keyspace| !keyspace.is_empty().unwrap());
            let mut expected = [false; 4];
            expected[only] = true;

            assert_eq!(filled, expected, "keyspace {only}");
            assert!(store.holds_data().unwrap(), "keyspace {only}");
        }
    }
}
