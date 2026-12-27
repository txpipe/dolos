//! Reading a snapshot back into an empty store set.
//!
//! [`crate::export`]'s inverse, and the half that closes the loop: a node with
//! no data rebuilds itself from a directory of layers and is indistinguishable
//! from one built by replaying the chain.
//!
//! ## The order is the specification
//!
//! PROFILE.md §"Restore pipeline" fixes the sequence, and it is not an
//! implementation preference — each step exists because of what the one before
//! it established:
//!
//! 1. Resolve the snapshot's chain — every inscription from the head back to
//!    the first of its lineage, each linked by digest — check the profile, and
//!    refuse a snapshot whose `position.network.magic` is not this node's —
//!    **before anything is written**, because half a mainnet ledger under a
//!    preprod configuration is not a state a node recovers from.
//! 2. Select layers over the chain's layer set ([`plan`]) and preflight free
//!    space ([`Plan::preflight`]). Selection is profile-side by necessity: a
//!    layer's `scope` is opaque to the protocol, so nothing but this crate can
//!    read an epoch out of one.
//! 3. Per epoch: `blocks`, then the `log-{ns}` layers the epoch carries, then
//!    its `entity-{kind}` layers, then `indexes` — all into the archive store.
//!    A closed epoch's `blocks` may come from a second repository; see below.
//!    The `blocks` and `log-{ns}` layers arrive in key order and go through
//!    [`ArchiveStore::start_ingest`]; after the last epoch the archive settles
//!    what it ingested ([`ArchiveStore::settle_ingested`]) while the tip is
//!    restored, and the restore joins it before the cursor.
//! 4. The state tip — every shard of every `state-{ns}` kind. Derive the
//!    live-UTxO tags from each incoming UTxO chunk and commit them with the
//!    set. They are never shipped — ADR-004's Amendment 2.
//! 5. Set the cursor as the last write, after all state and tags have landed.
//!
//! Nothing is added for the WAL: `bootstrap::run` reseeds it from the state
//! cursor after a Stelae restore.
//!
//! ## The transport reads ahead, and the restore keeps that order
//!
//! A registry transport downloads a layer's whole blob before it yields a
//! record, so read one at a time a restore waits on the network once per
//! layer. A restore therefore reads through one
//! [`SnapshotReader::stream_layers`], opened over the layers it will drain
//! (every layer of the plan the checkpoint has not recorded, in plan order) at
//! its read-ahead depth `K`. A registry downloads up to `K` of them on its own
//! runtime while the restore drains the current one; a directory, whose blobs
//! are already local, reads each when it is taken. The restore takes each
//! layer from the stream at its turn, refuses one that is not the layer whose
//! turn it is, and drains it as above, so the writes, each layer's persist and
//! record, the state tip and the cursor keep the order of steps 3 to 5. A layer
//! whose read failed, after the transport's own retries, fails the restore at
//! its turn, once every layer before it is recorded. The stream is dropped
//! before the restore returns, however it returns, which cancels the reads
//! still in flight and drops what they staged. A depth of 0 or 1 reads one
//! layer at a time.
//!
//! ## Closed epochs' blocks can be in a blocks repository
//!
//! Decision 0080 moves the blocks of closed epochs to the
//! `io.txpipe.cardano.blocks` profile, and a Dolos snapshot names the blocks
//! snapshot at its own sequence in `position.blocks`. [`plan`] then takes each
//! kept epoch's `blocks` layer from that snapshot's chain, and refuses a chain
//! whose head is not the snapshot named, or no chain at all, before anything
//! is written. The blocks layers are read through a second stream, bound to
//! the blocks profile, and the two streams share the restore's read-ahead
//! ([`ReadAhead`]). Nothing else moves: the order per epoch is the same, the
//! tip's boundary block is still the snapshot's own and is written after the
//! last epoch from the blocks repository, and the progress file is one file
//! keyed by the snapshot's digest, which covers the reference.
//!
//! A snapshot that lists a closed epoch's `blocks` layer is refused, as no
//! export writes one. No blocks repository is read for a snapshot that names no
//! blocks snapshot, or when the history window keeps no epoch before the cut.
//!
//! ## Why `set_cursor` is the last write
//!
//! `has_existing_data()` reads the state cursor and nothing else, so a node
//! reads as restored exactly when that cursor is there. Writing it after step 4
//! makes it the completion marker for the whole restore rather than for the
//! state tip alone: a node whose ledger is complete and whose live-UTxO
//! dimensions are not has no cursor, and `has_existing_data()` reports no node
//! — which is what it is.
//!
//! No state or tag write needs the cursor. The tip is never checkpointed, so
//! every resume rewrites its UTxOs and their tags together.
//!
//! What it leaves is worth stating rather than discovering: an interruption
//! anywhere in a restore leaves a node `has_existing_data()` reports as empty.
//! A resumed restore repairs it cheaply, because the epoch layers stay
//! checkpointed; without one the snapshot is restored again from the top over
//! keyed writes, which is a rewrite and not a duplication — the behaviour
//! every interruption before the tip already had.
//!
//! ## Resume, and where the checkpoint goes
//!
//! [`Checkpoint`] carries the progress file. Its rule is
//! [`stelae::plan::Resume`]'s — a layer is done when its `diffId` is recorded,
//! which is a fact about bytes and not about the snapshot they were published
//! in — and this module supplies the half the protocol cannot: **which layers
//! may be skipped at all.**
//!
//! Epoch layers may. A `diffId` names bytes, so the same `diffId` under a
//! newer inscription is the same layer. A `log-account-epochs` window is in the
//! tip until it settles two snapshots after it opens ([`crate::roles`]); its
//! settled layer is new bytes under a new `diffId`, which the checkpoint has
//! not recorded and so restores.
//!
//! **The state tip never may.** It is the tip: it is rewritten by every
//! publish, and — independently of that — a tip layer's descriptor scope is
//! `{"shard": n}` and names no epoch, so nothing in a shard's identity could
//! distinguish one publish's tip from another's even if a caller wanted it to.
//! So the tip's layers are never asked about and never recorded; every resumed
//! restore writes them and derives their live-UTxO tags again.
//!
//! The checkpoint lands after each epoch layer's own commit, which is possible
//! only because the driver commits per layer. That is the ownership split
//! ADR-004 draws: the file's shape is protocol, and what counts as *complete*
//! is this profile's commit boundary.
//!
//! **A layer is recorded only once it is durable.** The stores commit to
//! buffered journals, so a commit that returned survives a killed process but
//! can still be lost to a power loss or an OS crash. Each epoch layer therefore
//! ends with [`ArchiveStore::persist`] before the checkpoint records its
//! `diffId`: anything the progress file names is on disk, and a stop between a
//! layer's writes and its record refetches that layer rather than skipping it.
//! An ingested layer is finished inside the same step, before that persist.
//! The same rule holds at the end: the state and the archive are persisted
//! after the cursor commit and before the progress file is removed, so a stop
//! leaves a durable cursor or a progress file.
//!
//! ### A redone layer is rewritten, not appended
//!
//! The layer that was in flight when a restore stopped is not recorded, so a
//! resume reads it again from its first record — over chunks that were already
//! committed. Every write path this driver drives is keyed, so that is a
//! rewrite and not a duplication: blocks by slot, logs by namespace and key,
//! index records by their own stored key, entity index entries by kind and id,
//! entities by namespace and key, UTxOs by their `TxoRef`.
//!
//! One cost is real and worth stating rather than discovering. The fjall
//! archive appends block bodies to flat files and keeps a slot-keyed table of
//! offsets, so a redone `blocks` layer leaves the superseded bodies in the
//! segment file with nothing pointing at them. Reads go through the table, so
//! the node is correct; the dead space is bounded by one layer and is the price
//! of not starting over. The preflight carries no addend for it; the reason is
//! on [`Plan::estimate`].
//!
//! ## Memory
//!
//! Nothing here holds a layer. Every layer is read through
//! [`SnapshotReader::stream_layers`] under [`Limits`] and drained into bounded
//! chunks — a mainnet state shard is 402 MB and one epoch of blocks runs past
//! a gigabyte, so [`stelae::dir::SnapshotDir::read_layer`] is never on this
//! path. A registry reading ahead holds at most `K` staged blobs beside the
//! layer being drained, each a scratch file and nothing more: a layer's header
//! is read and its decoder built only when the restore takes it.
//!
//! Tags are derived from the incoming UTxO chunks, without scanning the state
//! store. Holding `iter_utxos()` open while writing tags to the same Fjall
//! database pins its snapshot GC watermark for the entire rebuild, retaining
//! historical memtables even after they have been flushed to disk.
//!
//! ## A layer is only proven by `finish`
//!
//! A layer's `diffId` covers its whole byte string, so it cannot be confirmed
//! until the last record has gone past; [`stelae::LayerReader`] states the
//! consequence plainly, that records are consumable before the layer is proven.
//! [`drain`] therefore withholds the final chunk until `finish` returns `Ok`,
//! and any earlier chunk that was already committed is harmless for the same
//! reason `set_cursor` is last: a restore that fails leaves no cursor, so what
//! it wrote is not a node.
//!
//! ## External-host initialization
//!
//! Restoration is deliberately not node initialization. An embedding
//! application should open isolated scratch stores, call [`execute`], close
//! those stores, recover the replay checkpoint/WAL through its engine facade,
//! and only then open a replay session. A failed restore never selects genesis,
//! writes an application initialization marker or removes a directory. Genesis
//! fallback, marker ownership and destructive cleanup are host policy and must
//! remain explicit at that boundary.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use dolos_cardano::indexes::utxo_index_delta_from_utxo_delta;
use dolos_core::{
    compat::STORE_FORMAT, ArchiveStore, ArchiveWriter, BlockSlot, ChainPoint, EntityKind,
    EntityRecord, IndexRecord, Namespace, Settling, StateStore, StateWriter, UtxoSetDelta,
};
use stelae::{
    frame::Limits,
    inscription::{Inscription, LayerDescriptor},
    plan::{Remaining, Resume},
    progress::{Event, Observer, Outcome},
    transport::{BlobIndex, LayerStream, SnapshotReader},
    Chain, Digest, LayerHeader, LayerReader, Profile,
};
use stelae_blocks::{BlocksProfile, EpochScope, OrderCheck};
use tracing::info;

use crate::{
    entity_kind_for,
    layers::{blocks, entities, indexes, logs, state},
    log_ns_for, read_position,
    reporting::Cursor,
    state_ns_for, DolosProfile, Error, Position, BLOCKS, ENTITY_KINDS, INDEXES, NAMESPACES,
    RETIRED_SCHEMA_REV, SCOPE_REQUIRED, STATE_KINDS, UTXOS,
};
use stelae_driver::preflight;

pub use stelae_driver::restore::{Budget, Checkpoint, Outlook};

/// How many layers a restore reads ahead of the one it drains, unless its
/// caller says otherwise. A restore that stages lowers it to fit
/// [`STAGING_BUDGET`], never below [`MIN_DEFAULT_READ_AHEAD`].
pub const DEFAULT_READ_AHEAD: usize = 64;

/// The compressed bytes a restore at the default depth may stage at once
/// ([`Plan::staging_peak`]) before it lowers that depth. An explicit depth is
/// held to the preflight alone.
pub const STAGING_BUDGET: u64 = 4 * 1024 * 1024 * 1024;

/// The depth below which a default restore never lowers its read-ahead to fit
/// [`STAGING_BUDGET`].
pub const MIN_DEFAULT_READ_AHEAD: usize = 8;

/// This profile's restore [`Budget`].
///
/// The driver deliberately gives `Budget` no default — the read limits are
/// the publishing profile's ceilings, not the protocol's — so this is where
/// the numbers live.
pub fn default_budget() -> Budget {
    Budget {
        // The profile's ceiling, not the protocol's default: a restore that
        // read under a tighter limit than the publisher wrote under would
        // refuse this profile's own snapshots.
        limits: Limits {
            max_record: crate::MAX_RECORD,
            ..Limits::default()
        },
        commit_records: 500_000,
        commit_bytes: 512 * 1024 * 1024,
    }
}

/// The per-epoch layers a restore consumes, for one epoch.
///
/// Every kind is optional: ADR-004 makes layers individually non-mandatory, so
/// a ledger-only snapshot carrying no `blocks` is valid and restores into a
/// node with no chain history rather than into a refusal.
#[derive(Debug, Clone)]
pub struct EpochLayers {
    pub epoch: u64,
    pub start_slot: BlockSlot,
    pub end_slot: BlockSlot,
    pub blocks: Option<LayerDescriptor>,
    /// The `log-{ns}` layers this epoch carries, by the namespace their kind
    /// names — at most one per log namespace, and commonly fewer.
    ///
    /// A map rather than six fields, and an absent key rather than an empty
    /// layer: an epoch that wrote nothing under a namespace publishes no layer
    /// for it, so "not there" is the ordinary case and not a defect to report.
    /// Ordered by namespace, which is the order the kinds are listed in.
    pub logs: BTreeMap<Namespace, LayerDescriptor>,
    /// The `entity-{kind}` layers this epoch carries, by the entity kind their
    /// layer kind names — at most one per kind, and none for an epoch that
    /// first saw no entity of a kind, exactly as for [`EpochLayers::logs`].
    pub entities: BTreeMap<EntityKind, LayerDescriptor>,
    pub indexes: Option<LayerDescriptor>,
}

impl EpochLayers {
    fn descriptors(&self) -> impl Iterator<Item = &LayerDescriptor> {
        self.blocks
            .iter()
            .chain(self.logs.values())
            .chain(self.entities.values())
            .chain(self.indexes.iter())
    }
}

/// What a restore will consume, decided before a single byte is written.
///
/// The mirror of [`crate::export::Plan`]: built up front so a report of what
/// *would* happen and the restore itself agree by construction. It is drawn
/// from the snapshot's whole layer set, every inscription's `diff` up to the
/// head and the head's `tip`.
#[derive(Debug, Clone)]
pub struct Plan {
    /// Where the snapshot stands. Its magic has already been checked against
    /// the node's — [`plan`] refuses a mismatch rather than recording one.
    pub position: Position,
    /// The snapshot's `sequence`, which for this profile is the epoch its
    /// cursor has just entered.
    pub sequence: u64,
    /// The epochs whose layers this restore consumes, ascending.
    pub epochs: Vec<EpochLayers>,
    /// The state tip, by the namespace each kind names — every kind, with its
    /// shards ascending inside. Namespace byte order is kind byte order, so
    /// iterating the map is iterating the inscription's own layer order.
    pub state: BTreeMap<Namespace, Vec<LayerDescriptor>>,
    /// Epochs the snapshot carries and the history window excludes.
    pub skipped_epochs: usize,
    /// Layers of a kind this build does not implement, which it skips rather
    /// than refuses — see [`unknown_layers`].
    ///
    /// Empty for every snapshot this profile publishes today, and reported
    /// rather than silent whenever it is not: a restore that quietly
    /// dropped a layer is a node missing data nothing downstream would
    /// notice.
    pub skipped_unknown: Vec<LayerDescriptor>,
    /// The `diffId`s of the selected layers whose inscription published them
    /// under another compression than this profile's, which [`Plan::estimate`]
    /// sizes from their declared size rather than their compressed one. Each
    /// inscription's compression describes its own layers.
    pub foreign_compression: BTreeSet<Digest>,
    /// The blocks snapshot the kept epochs before the cut take their `blocks`
    /// layer from: the digest `position.blocks` names, which [`plan`] has held
    /// against the blocks chain it was given. `None` when the restore reads no
    /// blocks repository.
    pub blocks: Option<Digest>,
}

/// The repository a planned layer is read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Repo {
    /// The snapshot's own chain.
    Dolos,
    /// The blocks snapshot the Dolos snapshot names.
    Blocks,
}

/// The blocks snapshot a restore reads, beside the Dolos snapshot: the
/// transport and its blob index, as [`SnapshotReader::blob_index`] gave it.
#[derive(Debug)]
pub struct Blocks<'a, R> {
    pub snapshot: &'a R,
    pub index: &'a BlobIndex,
}

impl<R> Clone for Blocks<'_, R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R> Copy for Blocks<'_, R> {}

/// How a restore that reads two repositories shares its read-ahead between
/// their streams.
///
/// The two depths add up to the restore's own, so reading both never fetches
/// more at once than one stream at that depth did. Most of a plan's layers are
/// the snapshot's, so from a depth of 4 the blocks stream takes a quarter of
/// it, between 2 and 8: enough to keep the next epochs' blocks downloading
/// while this epoch's other layers drain, without starving it at depth. Below
/// 4 it reads one layer at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAhead {
    pub dolos: usize,
    /// 0 when the restore reads no blocks repository, or reads at depth 0.
    pub blocks: usize,
}

impl ReadAhead {
    pub fn split(read_ahead: usize, reads_blocks: bool) -> Self {
        if !reads_blocks {
            return Self {
                dolos: read_ahead,
                blocks: 0,
            };
        }

        let blocks = match read_ahead {
            // 0 and 1 both read one layer at a time.
            0..4 => read_ahead.min(1),
            depth => (depth / 4).clamp(2, 8),
        };

        Self {
            dolos: read_ahead.saturating_sub(blocks),
            blocks,
        }
    }

    /// Whether both streams read one layer at a time, and so hold one layer
    /// between them: each takes its layer only once the other's is drained.
    pub fn serial(&self) -> bool {
        self.dolos <= 1 && self.blocks <= 1
    }

    /// How many layers the streams hold staged at once between them.
    pub fn at_once(&self) -> usize {
        if self.serial() {
            return 1;
        }

        let blocks = match self.blocks {
            0 => 0,
            depth => Staging::at_once(depth),
        };

        Staging::at_once(self.dolos) + blocks
    }
}

impl Plan {
    /// Every layer this restore will read.
    pub fn layers(&self) -> impl Iterator<Item = &LayerDescriptor> {
        self.immutable_layers().chain(self.tip_layers())
    }

    /// The layers a resume may skip: the epoch kinds.
    ///
    /// Immutable in the sense that matters — an epoch's window has closed, so
    /// the layer describing it cannot be published differently later. That is
    /// what makes a recorded `diffId` still true under a newer inscription.
    pub fn immutable_layers(&self) -> impl Iterator<Item = &LayerDescriptor> {
        self.epochs.iter().flat_map(EpochLayers::descriptors)
    }

    /// The layers a resume never skips: the state tip's, every kind and shard.
    ///
    /// A separate method rather than a comment on a `filter`, because "the tip
    /// is always redone" is a rule and not a detail — see the module
    /// documentation for the two independent reasons it holds.
    pub fn tip_layers(&self) -> impl Iterator<Item = &LayerDescriptor> {
        self.state.values().flatten()
    }

    /// The distinct layer kinds this restore skipped for want of a codec,
    /// byte-sorted.
    ///
    /// Derived here rather than in a report, because it is what an operator
    /// acts on: an epoch dropped by the history window is this node's own
    /// configuration, and a layer dropped for a kind this build does not
    /// implement is a snapshot from a publisher ahead of it. Empty for every
    /// snapshot this profile publishes today.
    pub fn skipped_kinds(&self) -> Vec<&str> {
        let mut kinds: Vec<&str> = self
            .skipped_unknown
            .iter()
            .map(|layer| layer.kind.as_str())
            .collect();

        kinds.sort_unstable();
        kinds.dedup();

        kinds
    }

    /// Compressed bytes this restore still has to move, given what is done.
    ///
    /// The number an operator wants at the start of a resumed run, and the one
    /// thing that makes a resumed restore's report honest rather than a repeat
    /// of the original total. The tip is always in it; the epoch layers a
    /// `resume` accounts for are not.
    ///
    /// Numbers only. Rendering them is a caller's, and belongs with
    /// [`stelae::progress`] — the seam the export and restore commands share,
    /// and the one [`restore`] reports this run's own byte deltas through.
    ///
    /// Over both repositories: `blocks` sizes the layers the blocks snapshot
    /// serves, and is needed when the plan reads one.
    pub fn remaining<R: SnapshotReader>(
        &self,
        snapshot: &R,
        index: &BlobIndex,
        blocks: Option<Blocks<'_, R>>,
        resume: &Resume,
    ) -> Result<Remaining, Error> {
        let dolos = Remaining::of(snapshot, index, self.remaining_in(Repo::Dolos, resume))?;

        let Some(blocks) = self.paired(blocks)? else {
            return Ok(dolos);
        };

        let more = Remaining::of(
            blocks.snapshot,
            blocks.index,
            self.remaining_in(Repo::Blocks, resume),
        )?;

        Ok(Remaining {
            layers: dolos.layers + more.layers,
            compressed_bytes: dolos.compressed_bytes + more.compressed_bytes,
            unsized_layers: dolos.unsized_layers + more.unsized_layers,
            largest_compressed: dolos.largest_compressed.max(more.largest_compressed),
        })
    }

    /// The layers a run with `resume` behind it still has to read: the
    /// immutable ones it has not recorded, and every tip layer.
    ///
    /// One definition for both halves of "what is left" — the compressed bytes
    /// [`Plan::remaining`] reports and the layers [`Plan::staging_peak`]
    /// stages. Two filters saying the same thing is two places for the resume
    /// rule to drift; [`Plan::estimate`] applies the same rule kind by kind.
    pub fn remaining_layers<'a>(
        &'a self,
        resume: &'a Resume,
    ) -> impl Iterator<Item = &'a LayerDescriptor> {
        self.immutable_layers()
            .filter(|descriptor| !resume.is_done(&descriptor.diff_id))
            .chain(self.tip_layers())
    }

    /// Whether the plan carries a `blocks` or a `log-*` layer, the layers
    /// a restore ingests and then settles.
    ///
    /// Asked of the plan rather than of what this run fetched: a resume whose
    /// earlier run stopped during the settle has nothing left to fetch.
    pub fn ingests(&self) -> bool {
        self.epochs
            .iter()
            .any(|epoch| epoch.blocks.is_some() || !epoch.logs.is_empty())
    }

    /// [`Plan::remaining_layers`], for the layers `repo` serves, in plan order.
    pub fn remaining_in<'a>(
        &'a self,
        repo: Repo,
        resume: &'a Resume,
    ) -> impl Iterator<Item = &'a LayerDescriptor> {
        let tip = (repo == Repo::Dolos).then(|| self.tip_layers());

        self.epochs
            .iter()
            .flat_map(move |epoch| self.epoch_layers_in(epoch, repo))
            .filter(|descriptor| !resume.is_done(&descriptor.diff_id))
            .chain(tip.into_iter().flatten())
    }

    /// The repository `epoch`'s `blocks` layer is read from. Every kept epoch
    /// before the cut reads the blocks repository once the plan reads one; the
    /// tip's epoch, which holds the boundary block, never does.
    pub fn blocks_repo(&self, epoch: &EpochLayers) -> Repo {
        match self.blocks.is_some() && epoch.epoch < self.sequence {
            true => Repo::Blocks,
            false => Repo::Dolos,
        }
    }

    /// `epoch`'s layers that `repo` serves, in plan order.
    fn epoch_layers_in<'a>(
        &'a self,
        epoch: &'a EpochLayers,
        repo: Repo,
    ) -> impl Iterator<Item = &'a LayerDescriptor> {
        let blocks = epoch
            .blocks
            .iter()
            .filter(move |_| self.blocks_repo(epoch) == repo);

        let others = (repo == Repo::Dolos).then(|| {
            epoch
                .logs
                .values()
                .chain(epoch.entities.values())
                .chain(epoch.indexes.iter())
        });

        blocks.chain(others.into_iter().flatten())
    }

    /// `blocks`, when this plan reads a blocks repository, refused when it
    /// reads one and `blocks` is `None`.
    fn paired<'b, R>(&self, blocks: Option<Blocks<'b, R>>) -> Result<Option<Blocks<'b, R>>, Error> {
        match (self.blocks, blocks) {
            (None, _) => Ok(None),
            (Some(_), Some(blocks)) => Ok(Some(blocks)),
            (Some(reference), None) => Err(Error::BlocksMissing {
                reference,
                reason: "this restore was given no blocks snapshot to read them from".to_owned(),
            }),
        }
    }

    /// `descriptor`'s compressed size, asked of the transport `repo` names.
    fn compressed_size<R: SnapshotReader>(
        &self,
        snapshot: &R,
        index: &BlobIndex,
        blocks: Option<Blocks<'_, R>>,
        repo: Repo,
        descriptor: &LayerDescriptor,
    ) -> Result<Option<u64>, Error> {
        match (repo, self.paired(blocks)?) {
            (Repo::Blocks, Some(blocks)) => {
                Ok(blocks.snapshot.compressed_size(blocks.index, descriptor)?)
            }
            _ => Ok(snapshot.compressed_size(index, descriptor)?),
        }
    }

    /// Uncompressed bytes across the selected layers.
    ///
    /// Not [`Inscription::uncompressed_size`], which sums the whole document:
    /// what a restore needs room for is what it is going to read, and an epoch
    /// dropped by the history window is never fetched.
    pub fn uncompressed_size(&self) -> u64 {
        self.layers().map(|l| l.uncompressed_size).sum()
    }

    /// What a run with `resume` behind it will occupy on the destination
    /// volume at its peak, sized from the snapshot's layers.
    ///
    /// Over the layers that run still writes, by [`Plan::remaining_layers`]'s
    /// rule: see [`Estimate`] for what each term counts. `journals` is what the
    /// destination stores' journals may hold between them; the transport
    /// states each layer's compressed size, when it can.
    ///
    /// **No addend for a redone layer.** Every write path is keyed except the
    /// fjall archive's block bodies, which an interrupted `blocks` layer leaves
    /// as dead space in its segment file. That is past spend: free space is
    /// read at check time, so those bytes are already out of it, and the layer
    /// is not recorded as done, so it is charged again in full.
    ///
    /// **One exception to "still writes": the settle.** It rewrites every
    /// ingested log layer, recorded or not, so its copy is sized over the
    /// whole plan.
    ///
    /// A layer the blocks snapshot serves is sized by `blocks`.
    pub fn estimate<R: SnapshotReader>(
        &self,
        snapshot: &R,
        index: &BlobIndex,
        blocks: Option<Blocks<'_, R>>,
        resume: &Resume,
        journals: u64,
    ) -> Result<Estimate, Error> {
        self.estimate_with(resume, journals, |repo, descriptor| {
            self.compressed_size(snapshot, index, blocks, repo, descriptor)
        })
    }

    /// [`Plan::estimate`] over a compressed-size lookup rather than a
    /// transport, so the arithmetic is testable without one.
    fn estimate_with(
        &self,
        resume: &Resume,
        journals: u64,
        mut compressed: impl FnMut(Repo, &LayerDescriptor) -> Result<Option<u64>, Error>,
    ) -> Result<Estimate, Error> {
        let mut estimate = Estimate {
            journals,
            ..Estimate::default()
        };

        let mut size =
            |kind: OnDisk, repo: Repo, descriptor: &LayerDescriptor| -> Result<u64, Error> {
                // The compressed factors were fitted to this profile's own level;
                // a layer compressed otherwise is sized from what it declares.
                let sized = match self.foreign_compression.contains(&descriptor.diff_id) {
                    false => compressed(repo, descriptor)?,
                    true => None,
                };

                Ok(match sized {
                    Some(bytes) => scaled(bytes, kind.per_compressed),
                    None => {
                        estimate.fallback_layers += 1;
                        scaled(descriptor.uncompressed_size, kind.per_uncompressed)
                    }
                })
            };

        let remaining = |descriptor: &&LayerDescriptor| !resume.is_done(&descriptor.diff_id);

        let (mut blocks, mut logs, mut entities, mut indexes) = (0u64, 0u64, 0u64, 0u64);
        let mut settled = 0u64;

        for epoch in &self.epochs {
            for descriptor in epoch.blocks.iter().filter(remaining) {
                let repo = self.blocks_repo(epoch);
                blocks = blocks.saturating_add(size(BLOCKS_ON_DISK, repo, descriptor)?);
            }

            for descriptor in epoch.logs.values() {
                let bytes = size(LOGS_ON_DISK, Repo::Dolos, descriptor)?;

                settled = settled.saturating_add(bytes);

                if remaining(&descriptor) {
                    logs = logs.saturating_add(bytes);
                }
            }

            for descriptor in epoch.entities.values().filter(remaining) {
                let bytes = size(ENTITIES_ON_DISK, Repo::Dolos, descriptor)?;
                entities = entities.saturating_add(bytes);
            }

            for descriptor in epoch.indexes.iter().filter(remaining) {
                let bytes = size(INDEXES_ON_DISK, Repo::Dolos, descriptor)?;
                indexes = indexes.saturating_add(bytes);
            }
        }

        estimate.blocks = blocks;
        estimate.logs = logs;
        estimate.entities = entities;
        estimate.indexes = indexes;

        estimate.state = self
            .tip_layers()
            .fold(0, |sum, layer| sum.saturating_add(layer.uncompressed_size));

        let utxo_records = self
            .state
            .get(&UTXOS)
            .into_iter()
            .flatten()
            .fold(0u64, |sum, layer| sum.saturating_add(layer.records));

        estimate.derived_tags = utxo_records.saturating_mul(DERIVED_TAG_BYTES_PER_UTXO);
        // The settle holds the ingested logs, uncompressed, beside their
        // rewrite until it ends: one copy of the whole plan's logs, which
        // overstates the ingested copy (about 66 GB on mainnet's full history
        // to 75).
        estimate.headroom = scaled(estimate.before_headroom(), COMPACTION_HEADROOM_PER_MILLE)
            .saturating_add(settled);

        Ok(estimate)
    }

    /// Compressed bytes a run with `resume` behind it stages at once at
    /// `read_ahead`: per stream, its [`Staging::at_once`] largest remaining
    /// layers at the depth [`ReadAhead`] gives it, summed.
    ///
    /// `None` when the transports can size none of them. Layers they cannot
    /// size are left out, as [`Remaining`] leaves them out of its total.
    pub fn staging_peak<R: SnapshotReader>(
        &self,
        snapshot: &R,
        index: &BlobIndex,
        blocks: Option<Blocks<'_, R>>,
        resume: &Resume,
        read_ahead: usize,
    ) -> Result<Option<u64>, Error> {
        let depths = ReadAhead::split(read_ahead, self.paired(blocks)?.is_some());

        let mut streams = Vec::new();

        for (repo, depth) in [(Repo::Dolos, depths.dolos), (Repo::Blocks, depths.blocks)] {
            let mut sizes = Vec::new();

            for descriptor in self.remaining_in(repo, resume) {
                sizes.extend(self.compressed_size(snapshot, index, blocks, repo, descriptor)?);
            }

            streams.push((sizes, Staging::at_once(depth)));
        }

        if depths.serial() {
            streams = vec![(
                streams.into_iter().flat_map(|(sizes, _)| sizes).collect(),
                1,
            )];
        }

        let mut peak = None;

        for (mut sizes, at_once) in streams {
            if sizes.is_empty() {
                continue;
            }

            sizes.sort_unstable_by(|a, b| b.cmp(a));

            let staged: u64 = sizes.iter().take(at_once).sum();
            peak = Some(peak.unwrap_or(0) + staged);
        }

        Ok(peak)
    }

    /// Refuse a restore that cannot fit, before it starts writing.
    ///
    /// Two needs, one policy ([`stelae_driver::preflight`]): the stores this
    /// restore will write, and — for a transport that stages — the layers it
    /// holds on disk at once while it drains them. Both are handed to the
    /// same check rather than compared separately, because whenever the
    /// scratch directory sits on the storage filesystem they are two claims
    /// on one pool of free bytes, and the default `<storage.path>/scratch`
    /// makes that the ordinary case.
    ///
    /// The destination's need is `estimate` ([`Plan::estimate`]): what the
    /// stores will occupy at their peak, per kind from calibrated factors, the
    /// derived tags no layer ships, the journals and compaction headroom. Not
    /// the declared uncompressed size, which overstates history several-fold
    /// and understates the state tip. The staging volume's need is
    /// [`Plan::staging_peak`] of the layers still to pull. Both are
    /// resume-aware, and what was compared is logged whatever the outcome.
    pub fn preflight(
        &self,
        path: &Path,
        estimate: &Estimate,
        staging: Option<Staging<'_>>,
    ) -> Result<(), Error> {
        info!(
            sequence = self.sequence,
            blocks = estimate.blocks,
            indexes = estimate.indexes,
            logs = estimate.logs,
            entities = estimate.entities,
            state = estimate.state,
            derived_tags = estimate.derived_tags,
            journals = estimate.journals,
            headroom = estimate.headroom,
            destination = estimate.total(),
            fallback_layers = estimate.fallback_layers,
            staging = staging.and_then(|staging| staging.peak),
            free = preflight::available(path),
            "restore disk-space preflight"
        );

        let mut needs = vec![preflight::Need::of("restoring it", path, estimate.total())];

        if let Some(staging) = staging {
            if staging.unsized_layers > 0 {
                tracing::warn!(
                    unsized_layers = staging.unsized_layers,
                    "this snapshot's transport states no compressed size for some of the layers it \
                     would pull; the staging estimate is a floor"
                );
            }

            let what = match ReadAhead::split(staging.read_ahead, staging.blocks).at_once() {
                1 => "staging the layers it pulls, one at a time".to_owned(),
                at_once => format!(
                    "staging the layers it pulls, {at_once} at once at read-ahead {}",
                    staging.read_ahead
                ),
            };

            needs.push(preflight::Need::or_unsized(
                what,
                staging.dir,
                staging.peak,
                "this snapshot's transport states no compressed size for the layers it would pull",
            ));
        }

        preflight::check(&needs).map_err(|error| match Error::from(error) {
            Error::NotEnoughSpace(reason) => {
                Error::NotEnoughSpace(format!("{reason}; the destination estimate is {estimate}"))
            }
            other => other,
        })
    }
}

/// What a restore will occupy on its destination volume, by term, in bytes.
///
/// Calibrated, not derived: the epoch kinds use per-kind factors fitted
/// against measured mainnet restores (full history and a 10-epoch window), on
/// the compressed size where the transport states it and the snapshot is at
/// this profile's compression level, and on the declared uncompressed size
/// otherwise.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Estimate {
    pub blocks: u64,
    pub indexes: u64,
    pub logs: u64,
    pub entities: u64,
    /// The state tip's layers, at their declared uncompressed size.
    pub state: u64,
    /// The live-UTxO tags the restore derives and no layer ships, per
    /// `state-utxos` record.
    pub derived_tags: u64,
    /// What the destination stores' journals may hold.
    pub journals: u64,
    /// Compaction headroom over every term above, and the ingested logs the
    /// settle rewrites.
    pub headroom: u64,
    /// Epoch layers sized from their uncompressed size: no compressed size
    /// stated, or a snapshot not at this profile's compression level.
    pub fallback_layers: usize,
}

impl Estimate {
    /// The destination need.
    pub fn total(&self) -> u64 {
        self.before_headroom().saturating_add(self.headroom)
    }

    fn before_headroom(&self) -> u64 {
        [
            self.blocks,
            self.indexes,
            self.logs,
            self.entities,
            self.state,
            self.derived_tags,
            self.journals,
        ]
        .into_iter()
        .fold(0, u64::saturating_add)
    }
}

impl std::fmt::Display for Estimate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} bytes: blocks {}, indexes {}, logs {}, entities {}, state tip {}, derived UTxO \
             tags {}, journals {}, compaction headroom {}",
            self.total(),
            self.blocks,
            self.indexes,
            self.logs,
            self.entities,
            self.state,
            self.derived_tags,
            self.journals,
            self.headroom,
        )?;

        if self.fallback_layers > 0 {
            write!(
                f,
                " ({} layers sized from their uncompressed size)",
                self.fallback_layers
            )?;
        }

        Ok(())
    }
}

/// On-disk bytes per layer byte for one epoch kind, in thousandths.
#[derive(Debug, Clone, Copy)]
struct OnDisk {
    /// Per compressed byte, at this profile's compression level.
    per_compressed: u64,
    /// Per declared uncompressed byte: the fallback.
    per_uncompressed: u64,
}

// Fitted against full-history and 10-epoch mainnet restores of one tip, then
// rounded up; still to be re-validated on testnet snapshots.
const BLOCKS_ON_DISK: OnDisk = OnDisk {
    per_compressed: 1_800,
    per_uncompressed: 550,
};

const INDEXES_ON_DISK: OnDisk = OnDisk {
    per_compressed: 2_200,
    per_uncompressed: 700,
};

const LOGS_ON_DISK: OnDisk = OnDisk {
    per_compressed: 2_100,
    per_uncompressed: 930,
};

const ENTITIES_ON_DISK: OnDisk = OnDisk {
    per_compressed: 1_400,
    per_uncompressed: 1_250,
};

/// Bytes of derived live-UTxO tags per `state-utxos` record, measured at about
/// 306 on mainnet.
const DERIVED_TAG_BYTES_PER_UTXO: u64 = 310;

/// Headroom over the final size for compaction and the state-tip phase, in
/// thousandths; measured peaks ran up to about 7% above it.
const COMPACTION_HEADROOM_PER_MILLE: u64 = 75;

/// `bytes` times `per_mille` thousandths, rounded up and saturating.
fn scaled(bytes: u64, per_mille: u64) -> u64 {
    let scaled = (u128::from(bytes) * u128::from(per_mille)).div_ceil(1_000);

    u64::try_from(scaled).unwrap_or(u64::MAX)
}

/// Where a restore stages pulled layers, and how much it stages at once.
///
/// Absent for a directory restore, which stages nothing: a `SnapshotDir` reads
/// its blobs where they already are. A registry restore pulls each layer to a
/// file first and drops it once drained, so the peak it has to fit is the
/// layers it holds at once ([`Staging::at_once`]) and not the download.
#[derive(Debug, Clone, Copy)]
pub struct Staging<'a> {
    /// The transport's scratch directory, as the operator or the default named
    /// it. Need not exist yet; the transport creates it lazily.
    pub dir: &'a Path,
    /// The restore's read-ahead depth.
    pub read_ahead: usize,
    /// Whether the restore reads a blocks repository too, whose stream shares
    /// `read_ahead` ([`ReadAhead`]).
    pub blocks: bool,
    /// What this run stages at once, compressed: [`Plan::staging_peak`].
    /// `None` when the transport could size none of its layers, which warns
    /// rather than refuses.
    pub peak: Option<u64>,
    /// How many of the layers it will stage the transport could not size.
    ///
    /// Carried beside `peak` rather than folded into it: a run where one
    /// layer is sized and another is not has a `peak` that is a floor, and a
    /// floor that says so is worth more than a `None` that abandons the check.
    /// The count is what makes it say so.
    pub unsized_layers: usize,
}

impl Staging<'_> {
    /// How many layers a restore at `read_ahead` holds staged at once: the one
    /// it drains and the ones read ahead of it.
    pub fn at_once(read_ahead: usize) -> usize {
        match read_ahead {
            0 | 1 => 1,
            depth => depth + 1,
        }
    }
}

/// Read a snapshot's chain and decide what restoring it into this node means.
///
/// `chain` is the snapshot resolved back to the first of its lineage; its head
/// is the inscription the operator named. `network_magic` is the node's own,
/// from its genesis; a snapshot that disagrees is refused here, which is the
/// whole reason this function exists separately from [`restore`].
/// `max_history` is the rolling `history.window` in slots: epochs whose layers
/// fall entirely below `cursor - max_history` are dropped, which is what
/// ADR-004 replaced the old `full`/`ledger` snapshot variants with.
///
/// The head's `parameters` speak for the whole layer set: they gate which
/// namespaces and entity kinds must be present, while each inscription's own
/// map describes only the layers it lists, so a lineage continues across a
/// namespace added along the way (`SPEC.md`, "Restore planning").
///
/// `blocks` is the blocks repository's chain at the snapshot's sequence, when
/// the caller has one. It is read only when [`blocks_wanted`] names a
/// snapshot, and then it is required and its head must be that snapshot.
pub fn plan(
    chain: &Chain,
    blocks: Option<&Chain>,
    network_magic: u64,
    max_history: Option<u64>,
) -> Result<Plan, Error> {
    let head = chain.head();

    // Refuses a foreign profile and a profile major above this one — both
    // before a store is opened. The walk asked the same of every inscription
    // of the chain. A kind this build does not define is decided a few lines
    // down instead, where the profile can read its scope.
    head.check_profile(&DolosProfile)?;

    // The other half of the compatibility rule: `check_profile` decides about
    // kinds the snapshot *carries*, and this decides about the ones it does not.
    check_namespaces(head)?;
    check_entities(head)?;

    let mut skipped_unknown = unknown_layers(chain, &DolosProfile)?;
    let position = read_position(&head.position)?;

    if position.network.magic() != network_magic {
        return Err(Error::NetworkMismatch {
            expected: network_magic,
            found: position.network.magic(),
        });
    }

    let (mut epochs, skipped_epochs, reference) =
        select(chain, head.sequence, &position, max_history)?;
    let state = select_state(chain.descriptors())?;
    let mut foreign_compression = foreign_compression_of(chain);

    if let Some(reference) = reference {
        let blocks = blocks.ok_or_else(|| Error::BlocksMissing {
            reference,
            reason: "this restore was given no blocks repository".to_owned(),
        })?;

        pair_blocks(&mut epochs, blocks, reference, head.sequence, network_magic)?;

        skipped_unknown.extend(unknown_layers(blocks, &BlocksProfile)?);
        foreign_compression.extend(foreign_compression_of(blocks));
    }

    Ok(Plan {
        sequence: head.sequence,
        state,
        epochs,
        skipped_epochs,
        skipped_unknown,
        position,
        foreign_compression,
        blocks: reference,
    })
}

/// The blocks snapshot a restore of `chain` reads the closed epochs' blocks
/// from: the one its `position.blocks` names, when the history window keeps an
/// epoch before the cut. `None` when it reads no blocks repository.
///
/// What a transport asks before [`plan`], to know whether to resolve the
/// blocks repository at all.
pub fn blocks_wanted(chain: &Chain, max_history: Option<u64>) -> Result<Option<Digest>, Error> {
    let head = chain.head();
    let position = read_position(&head.position)?;

    Ok(select(chain, head.sequence, &position, max_history)?.2)
}

/// The epochs a restore of `chain` keeps, how many it drops, and the blocks
/// snapshot it reads their blocks from ([`blocks_wanted`]).
fn select(
    chain: &Chain,
    sequence: u64,
    position: &Position,
    max_history: Option<u64>,
) -> Result<(Vec<EpochLayers>, usize, Option<Digest>), Error> {
    let epochs = select_epochs(chain.descriptors())?;

    // A snapshot lists the boundary window's blocks alone (decision 0080, point
    // 11); a closed epoch's are the blocks profile's.
    if let Some(closed) = epochs
        .iter()
        .find(|epoch| epoch.epoch < sequence && epoch.blocks.is_some())
    {
        return Err(Error::malformed_inscription(
            "layer list",
            format!(
                "it lists a `blocks` layer for closed epoch {}; a snapshot carries only its boundary \
                 block, and the blocks snapshot its `position.blocks` names carries the rest. \
                 Restore from a snapshot a current Dolos exported",
                closed.epoch
            ),
        ));
    }

    let (kept, skipped) = retain_history(epochs, position.point.slot(), max_history);

    let wanted = kept.iter().any(|epoch| epoch.epoch < sequence);
    let reference = position.blocks.filter(|_| wanted);

    Ok((kept, skipped, reference))
}

/// The `diffId`s of `chain`'s layers whose inscription published them under
/// another compression than this profile's.
fn foreign_compression_of(chain: &Chain) -> BTreeSet<Digest> {
    chain
        .layers()
        .iter()
        .filter(|layer| {
            chain
                .origin(layer)
                .is_some_and(|origin| origin.compression != crate::compression())
        })
        .map(|layer| layer.descriptor.diff_id)
        .collect()
}

/// Give each kept epoch before the cut its `blocks` layer from `blocks`, the
/// blocks repository's chain, refusing a chain whose head is not `reference`.
///
/// The head must also stand at the snapshot's sequence and network, and every
/// kept epoch before the cut must have its layer there, over the same slots
/// as the snapshot's own layers of that epoch. The blocks of epochs the history
/// window dropped are not read.
fn pair_blocks(
    epochs: &mut [EpochLayers],
    blocks: &Chain,
    reference: Digest,
    sequence: u64,
    network_magic: u64,
) -> Result<(), Error> {
    if blocks.identity() != reference {
        return Err(Error::BlocksMismatch {
            expected: reference,
            found: blocks.identity(),
        });
    }

    let head = blocks.head();
    head.check_profile(&BlocksProfile)?;

    if head.sequence != sequence {
        return Err(Error::malformed_inscription(
            "position.blocks",
            format!(
                "it names the blocks snapshot at sequence {}, not the one at this Dolos snapshot's \
                 sequence {sequence}",
                head.sequence
            ),
        ));
    }

    let found = stelae_blocks::read_position(&head.position)?.network_magic;

    if found != network_magic {
        return Err(Error::NetworkMismatch {
            expected: network_magic,
            found,
        });
    }

    let mut by_epoch = BTreeMap::new();

    for descriptor in blocks
        .descriptors()
        .filter(|descriptor| descriptor.kind == stelae_blocks::BLOCKS)
    {
        let scope = stelae_blocks::EpochScope::read_descriptor(network_magic, &descriptor.scope)?;

        if by_epoch.insert(scope.epoch, (scope, descriptor)).is_some() {
            return Err(Error::malformed_inscription(
                "the blocks snapshot's layers",
                format!("epoch {} is described twice", scope.epoch),
            ));
        }
    }

    for epoch in epochs.iter_mut().filter(|epoch| epoch.epoch < sequence) {
        let Some((scope, descriptor)) = by_epoch.get(&epoch.epoch) else {
            return Err(Error::IncompleteSnapshot(format!(
                "the blocks snapshot {reference} holds no blocks for epoch {}",
                epoch.epoch
            )));
        };

        if (scope.start_slot, scope.end_slot) != (epoch.start_slot, epoch.end_slot) {
            return Err(Error::malformed_inscription(
                "the blocks snapshot's layers",
                format!(
                    "epoch {} is {}..={} in this Dolos snapshot and {}..={} in the blocks snapshot",
                    epoch.epoch, epoch.start_slot, epoch.end_slot, scope.start_slot, scope.end_slot,
                ),
            ));
        }

        epoch.blocks = Some((*descriptor).clone());
    }

    Ok(())
}

/// The chain of a snapshot read through [`stelae::dir::SnapshotDir::resolve`]
/// or [`stelae::oci::Registry::resolve`], which always hold one.
pub(crate) fn chain_of(chain: Option<&Chain>) -> Result<&Chain, Error> {
    chain.ok_or_else(|| {
        Error::malformed_inscription("the snapshot", "it was read without resolving its chain")
    })
}

/// Refuse a snapshot that has retired a namespace this build still models.
///
/// The removed-kind rule (ADR-0027). `parameters.schemas` is the publisher's
/// statement of which namespaces its profile version defines; a namespace it
/// has retired stays in the map at [`RETIRED_SCHEMA_REV`] instead of
/// disappearing from it. Read from this side, an entry that is missing or zero
/// for a namespace this build models means the snapshot carries no records for
/// it and never will — which is indistinguishable, layer by layer, from an
/// epoch that genuinely had none.
///
/// Only presence is judged, never the revision's *value*: a revision the reader
/// has not seen describes bytes it can still parse and is deliberately not a
/// gate (ADR-004). What is a gate is a namespace that is gone. The map judged
/// is the head's, which states what the whole snapshot defines; an earlier
/// inscription's lists only its own layers.
///
/// A map that is absent or holds a value of the wrong type is a different
/// failure and reports as one. This is the first check `plan` runs over
/// `parameters`, so nothing upstream would catch it, and "the publisher retired
/// this namespace" is not what happened.
fn check_namespaces(inscription: &Inscription) -> Result<(), Error> {
    let schemas = inscription
        .parameters
        .get("schemas")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            Error::malformed_inscription("parameters.schemas", "missing or not an object")
        })?;

    for namespace in NAMESPACES {
        let rev = match schemas.get(namespace) {
            None => None,
            Some(value) => Some(value.as_u64().ok_or_else(|| {
                Error::malformed_inscription(
                    format!("parameters.schemas.{namespace}"),
                    "not a schema revision",
                )
            })?),
        };

        // A namespace absent from a well-formed map says the same thing as one
        // declared at the retired revision.
        if matches!(rev, None | Some(RETIRED_SCHEMA_REV)) {
            return Err(Error::RetiredNamespace { namespace });
        }
    }

    Ok(())
}

/// Refuse a snapshot that does not declare an entity kind this build registers,
/// or declares one at another id width.
///
/// `parameters.entities` is the publisher's statement of the entity index
/// kinds it writes. An entity layer exists only when it holds a record, so a
/// snapshot whose publisher never wrote a kind looks, layer by layer, like one
/// whose epochs first saw nothing of it — and the first-seen witness reads
/// that kind's entries. So a kind this build registers has to be declared,
/// and at its width, before a store is opened.
///
/// A declared kind this build does not register is not a refusal: its layers
/// are of a kind this build does not implement, which [`unknown_layers`]
/// skips and reports, and nothing here reads it.
fn check_entities(inscription: &Inscription) -> Result<(), Error> {
    let declared =
        match inscription.parameters.get("entities") {
            None => None,
            Some(value) => Some(value.as_object().ok_or_else(|| {
                Error::malformed_inscription("parameters.entities", "not an object")
            })?),
        };

    for (_, kind) in ENTITY_KINDS {
        let width = match declared.and_then(|map| map.get(kind.name())) {
            None => return Err(Error::UndeclaredEntityKind { kind: kind.name() }),
            Some(value) => value.as_u64().ok_or_else(|| {
                Error::malformed_inscription(
                    format!("parameters.entities.{}", kind.name()),
                    "not an id width",
                )
            })?,
        };

        if usize::try_from(width).ok() != Some(kind.key_len()) {
            return Err(Error::EntityWidthMismatch {
                kind: kind.name(),
                declared: width,
                registered: kind.key_len(),
            });
        }
    }

    Ok(())
}

/// The layers of the chain's layer set this build has no kind for, once any
/// required one has refused.
///
/// The profile's half of the rule decision 0026 sets. The protocol reports
/// which layers are unknown ([`Inscription::unknown_layers`]) and interprets
/// nothing about them; reading [`SCOPE_REQUIRED`] out of a profile-owned scope
/// is this side's job, and it is the only field of an unknown layer's scope
/// anything here looks at.
///
/// Skipping is a *consumption* choice and never an integrity one. A skipped
/// layer is still a layer of the snapshot: its `diffId` is still cross-checked
/// against the manifest and still covered by the inscription digest a publisher
/// signs. What this decides is only whether its records are read into a store.
///
/// `profile` is the chain's: this profile for the snapshot, the blocks profile
/// for the blocks repository's chain.
fn unknown_layers(chain: &Chain, profile: &dyn Profile) -> Result<Vec<LayerDescriptor>, Error> {
    let unknown: Vec<&LayerDescriptor> = chain
        .descriptors()
        .filter(|layer| !profile.kinds().contains(&layer.kind.as_str()))
        .collect();

    if let Some(required) = unknown
        .iter()
        .find(|layer| layer.scope.get(SCOPE_REQUIRED) == Some(&serde_json::Value::Bool(true)))
    {
        return Err(Error::RequiredUnknownLayer {
            kind: required.kind.clone(),
            scope: required.scope.clone(),
        });
    }

    Ok(unknown.into_iter().cloned().collect())
}

/// Group the epoch-scoped layers by the epoch their scope names.
fn select_epochs<'a>(
    layers: impl IntoIterator<Item = &'a LayerDescriptor>,
) -> Result<Vec<EpochLayers>, Error> {
    let mut by_epoch: BTreeMap<u64, EpochLayers> = BTreeMap::new();

    for descriptor in layers {
        let kind = descriptor.kind.as_str();
        let log_ns = log_ns_for(kind);
        let entity = entity_kind_for(kind);

        // The tip kinds, which are not epoch-scoped, plus any kind this build
        // does not define — `plan` has already collected those into
        // `Plan.skipped_unknown` and refused the required ones.
        if log_ns.is_none() && entity.is_none() && !matches!(kind, BLOCKS | INDEXES) {
            continue;
        }

        let epoch = scope_uint(descriptor, "epoch")?;
        let start_slot = scope_uint(descriptor, "startSlot")?;
        let end_slot = scope_uint(descriptor, "endSlot")?;

        let entry = by_epoch.entry(epoch).or_insert_with(|| EpochLayers {
            epoch,
            start_slot,
            end_slot,
            blocks: None,
            logs: BTreeMap::new(),
            entities: BTreeMap::new(),
            indexes: None,
        });

        // One epoch, one window: two of the epoch's kinds describing the same
        // epoch with different bounds is a snapshot nobody can reason about, and
        // picking one of them would be this crate inventing an answer.
        if (entry.start_slot, entry.end_slot) != (start_slot, end_slot) {
            return Err(Error::malformed_inscription(
                format!("layers[{kind}].scope"),
                format!(
                    "epoch {epoch} is {}..={} in one layer and {start_slot}..={end_slot} in another",
                    entry.start_slot, entry.end_slot,
                ),
            ));
        }

        if let Some(ns) = log_ns {
            if entry.logs.insert(ns, descriptor.clone()).is_some() {
                return Err(Error::malformed_inscription(
                    format!("layers[{kind}].scope"),
                    format!("epoch {epoch} is described twice"),
                ));
            }

            continue;
        }

        if let Some(entity) = entity {
            if entry.entities.insert(entity, descriptor.clone()).is_some() {
                return Err(Error::malformed_inscription(
                    format!("layers[{kind}].scope"),
                    format!("epoch {epoch} is described twice"),
                ));
            }

            continue;
        }

        let slot = match kind {
            BLOCKS => &mut entry.blocks,
            _ => &mut entry.indexes,
        };

        if slot.is_some() {
            return Err(Error::malformed_inscription(
                format!("layers[{kind}].scope"),
                format!("epoch {epoch} is described twice"),
            ));
        }

        *slot = Some(descriptor.clone());
    }

    Ok(by_epoch.into_values().collect())
}

/// The state tip: every state layer whose descriptor scope is `{"shard": n}`.
///
/// A state layer whose scope names an epoch is a retained dump, which earlier
/// publishers wrote beside the tip and published lineages still carry. It is
/// skipped unread: counted with the tip it would be a duplicate shard and
/// refuse the restore.
///
/// Completeness is structural, in both dimensions. Every state kind must be
/// there, and per kind exactly the shards its spec'd count promises, empty
/// ones included. A missing piece is a missing slice of the ledger that no
/// later step would notice — the write path dispatches on the kind, not the
/// shard — so it is refused rather than restored into a node whose queries
/// quietly miss part of the state.
fn select_state<'a>(
    layers: impl IntoIterator<Item = &'a LayerDescriptor>,
) -> Result<BTreeMap<Namespace, Vec<LayerDescriptor>>, Error> {
    let mut tip: BTreeMap<Namespace, BTreeMap<u64, LayerDescriptor>> = BTreeMap::new();

    for descriptor in layers {
        let Some(ns) = state_ns_for(&descriptor.kind) else {
            continue;
        };

        if descriptor.scope.get("epoch").is_some() {
            continue;
        }

        let shard = scope_uint(descriptor, "shard")?;
        let shards = tip.entry(ns).or_default();

        if shards.insert(shard, descriptor.clone()).is_some() {
            return Err(Error::malformed_inscription(
                format!("layers[{}].scope", descriptor.kind),
                format!("{} is described twice", descriptor.scope),
            ));
        }
    }

    for (kind, ns, shards, _) in STATE_KINDS {
        let expected: Vec<u64> = (0..u64::from(shards)).collect();
        let found: Vec<u64> = tip
            .get(ns)
            .map(|layers| layers.keys().copied().collect())
            .unwrap_or_default();

        if found != expected {
            return Err(Error::IncompleteSnapshot(format!(
                "the state tip needs {kind} shards {expected:?}, and this snapshot carries {found:?}",
            )));
        }
    }

    Ok(tip
        .into_iter()
        .map(|(ns, layers)| (ns, layers.into_values().collect()))
        .collect())
}

/// Drop the epochs the history window puts out of reach.
///
/// `max_history` is a slot window measured back from the tip — the same unit
/// the node prunes its archive by — so an epoch survives if any of its slots
/// falls inside it.
fn retain_history(
    epochs: Vec<EpochLayers>,
    tip: BlockSlot,
    max_history: Option<u64>,
) -> (Vec<EpochLayers>, usize) {
    let Some(max_history) = max_history else {
        return (epochs, 0);
    };

    let floor = tip.saturating_sub(max_history);
    let total = epochs.len();

    let kept: Vec<EpochLayers> = epochs
        .into_iter()
        .filter(|window| window.end_slot >= floor)
        .collect();

    let skipped = total - kept.len();

    (kept, skipped)
}

/// A `u64` field of a layer's profile-owned scope.
fn scope_uint(descriptor: &LayerDescriptor, field: &str) -> Result<u64, Error> {
    descriptor
        .scope
        .get(field)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| {
            Error::malformed_inscription(
                format!("layers[{}].scope.{field}", descriptor.kind),
                format!("missing or not a u64 in {}", descriptor.scope),
            )
        })
}

/// Name of the progress file inside a node's storage directory.
///
/// PROFILE.md's, spelled exactly as it spells it. The file name belongs to this
/// profile, which is why it lives here and not in `stelae`, whose
/// [`stelae::plan::RestoreProgress`] takes a path a caller chose.
///
/// It sits inside `storage.path` so that anything clearing a node's storage
/// clears this too. A progress file that outlived the stores it describes would
/// resume onto nothing, skipping layers whose data is gone.
pub const PROGRESS_FILE: &str = ".snapshot-restore.json";

/// What a restore wrote.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Summary {
    pub blocks: u64,
    pub logs: u64,
    pub index_records: u64,
    /// Entity index entries, from the `entity-{kind}` layers.
    pub entity_index: u64,
    pub entities: u64,
    pub utxos: u64,

    /// Layers this restore read out of the snapshot.
    pub layers_fetched: usize,

    /// Layers it skipped because an earlier attempt had already committed them.
    ///
    /// Counted by the code as it decides, rather than inferred afterwards from
    /// a duration or from what the stores hold: "a resume refetches only
    /// what it had not finished" is a claim about the decisions, and only
    /// the decisions can evidence it.
    pub layers_skipped: usize,
}

impl Summary {
    /// Tally [`Checkpoint::fetch`]'s decision.
    ///
    /// The driver returns the outcome precisely so the count cannot drift
    /// from the checkpoint's own choice.
    fn count(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Skipped => self.layers_skipped += 1,
            _ => self.layers_fetched += 1,
        }
    }
}

/// Where a node with storage at `storage_path` keeps its progress file.
///
/// The [`Checkpoint`] takes the path it is given — the driver never derives
/// dolos layout — and this is where dolos derives it. Clearing storage removes
/// this file with the rest of it, and a restore that doesn't resume removes it
/// before its first write. A resume honours it whatever the stores hold, so
/// checking that they still hold its layers is the caller's.
pub fn progress_path_in(storage_path: &Path) -> PathBuf {
    storage_path.join(PROGRESS_FILE)
}

pub use stelae::RestoreProgress;

/// Name of the source record inside a node's storage directory.
///
/// Beside [`PROGRESS_FILE`] and inside `storage.path` for the same reason:
/// clearing a node's storage clears it too. The progress file's shape is
/// protocol and names only the snapshot's digest, so where that snapshot is
/// read from is this record's, and Dolos layout.
pub const SOURCE_FILE: &str = ".snapshot-restore-source.json";

/// Where a node with storage at `storage_path` keeps its source record.
pub fn source_path_in(storage_path: &Path) -> PathBuf {
    storage_path.join(SOURCE_FILE)
}

/// The records of an interrupted restore under `storage_path`: its source
/// record and its progress file, whichever exist.
///
/// A restore removes both when it finishes, so either one means the stores
/// under it are incomplete. Only their presence is checked; [`unfinished`]
/// reads them.
pub fn records_in(storage_path: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();

    for path in [source_path_in(storage_path), progress_path_in(storage_path)] {
        if path.try_exists()? {
            found.push(path);
        }
    }

    Ok(found)
}

/// Which snapshot a restore in flight reads, and from where.
///
/// Durable before the first layer is fetched and removed after the progress
/// file, so every progress file it leaves has one beside it. A resume reads
/// the snapshot it names, by sequence, and only if its digest is still the one
/// recorded.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRecord {
    /// The network root as a URL: `oci://HOST/PATH`, or `file://DIR` with
    /// `DIR` absolute.
    pub source: String,
    /// The repository under the root the snapshot is read from.
    pub dolos: String,
    /// The repository under the root closed epochs' blocks are read from.
    pub blocks: String,
    /// The snapshot's sequence, which names its immutable tag in a registry.
    pub sequence: u64,
    pub inscription_digest: Digest,
}

impl SourceRecord {
    /// The record of reading the snapshot at `sequence` from the network root
    /// `source`, naming both of its repositories.
    pub fn new(source: &Source, sequence: u64, inscription_digest: Digest) -> Result<Self, Error> {
        Ok(Self {
            source: source.to_string(),
            dolos: source.profile(DOLOS_REPOSITORY)?.to_string(),
            blocks: source.profile(BLOCKS_REPOSITORY)?.to_string(),
            sequence,
            inscription_digest,
        })
    }

    /// The record at `path`, or `None` if there is none. A file that does not
    /// parse is an error, as a progress file that does not parse is.
    pub fn load(path: &Path) -> Result<Option<Self>, Error> {
        let raw = match std::fs::read(path) {
            Ok(raw) => raw,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(stelae::Error::Io(error).into()),
        };

        serde_json::from_slice(&raw).map(Some).map_err(|error| {
            ResumeRefusal::Unreadable {
                path: path.to_path_buf(),
                reason: error.to_string(),
            }
            .into()
        })
    }

    /// Write the record at `path` through a synced temporary file, a rename
    /// and a sync of the directory, so a hard stop leaves the old file or the
    /// new one and a resume after a power loss still finds it.
    pub fn save(&self, path: &Path) -> Result<(), Error> {
        use std::io::Write as _;

        let staging = path.with_file_name(format!(".{SOURCE_FILE}.{}.tmp", std::process::id()));
        let bytes = serde_json::to_vec(self).map_err(stelae::Error::Json)?;

        let write = || -> std::io::Result<()> {
            // Closed before the rename: Windows refuses to rename an open file.
            {
                let mut file = std::fs::File::create(&staging)?;
                file.write_all(&bytes)?;
                file.sync_all()?;
            }

            std::fs::rename(&staging, path)?;

            sync_dir(path.parent().unwrap_or(Path::new(".")))
        };

        write().map_err(|error| stelae::Error::Io(error).into())
    }

    /// Delete the record at `path`; one that is not there is not an error.
    pub fn remove(path: &Path) -> Result<(), Error> {
        match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(stelae::Error::Io(error).into()),
        }
    }
}

/// Make a rename in `dir` durable. Windows can't open a directory to sync
/// it, and there the rename itself is the durability point.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    if cfg!(unix) {
        std::fs::File::open(dir)?.sync_all()
    } else {
        Ok(())
    }
}

/// What an interrupted restore left in a node's storage directory.
#[derive(Debug, Clone, Default)]
pub struct Unfinished {
    pub record: Option<SourceRecord>,
    pub progress: Option<RestoreProgress>,
}

/// Read the source record and the progress file in `storage_path`, writing
/// nothing.
pub fn unfinished(storage_path: &Path) -> Result<Unfinished, Error> {
    let progress_path = progress_path_in(storage_path);

    let progress = match RestoreProgress::load(&progress_path) {
        Ok(progress) => progress,
        Err(stelae::Error::Json(error)) => {
            return Err(ResumeRefusal::Unreadable {
                path: progress_path,
                reason: error.to_string(),
            }
            .into())
        }
        Err(error) => return Err(error.into()),
    };

    Ok(Unfinished {
        record: SourceRecord::load(&source_path_in(storage_path))?,
        progress,
    })
}

/// Why a restore asked to resume won't, before it writes anything.
#[derive(Debug, thiserror::Error)]
pub enum ResumeRefusal {
    /// A progress file with no source record beside it, as a release that
    /// wrote none leaves: nothing says which snapshot its layers came from.
    #[error(
        "the restore progress in {} has no source record beside it, so which snapshot its layers \
         came from is unknown",
        .storage.display()
    )]
    Unrecorded { storage: PathBuf },

    /// A record that does not parse.
    #[error("the restore record at {} can't be read: {reason}", .path.display())]
    Unreadable { path: PathBuf, reason: String },

    /// A source other than the recorded one.
    #[error("the restore being resumed reads {recorded}, not {given}")]
    OtherSource { recorded: String, given: String },

    /// The recorded snapshot is not in its source any more: its tag or
    /// directory is gone, or names another snapshot now.
    #[error(
        "the snapshot this restore started from ({}, epoch-{}) is no longer in {}",
        .0.inscription_digest,
        .0.sequence,
        .0.source
    )]
    Gone(SourceRecord),

    /// A progress file for another snapshot than its source record names.
    #[error(
        "the restore progress names snapshot {progress}, and its source record names {recorded}"
    )]
    Disagrees { progress: Digest, recorded: Digest },

    /// A state cursor other than the snapshot's point. A restore sets the
    /// cursor last and only to that point, so something else wrote these
    /// stores.
    #[error(
        "the state's cursor is at {cursor}, not at {point} where this snapshot leaves it, so \
         something other than the restore wrote these stores after it was interrupted"
    )]
    Written {
        cursor: ChainPoint,
        point: ChainPoint,
    },
}

/// The record a restore that resumes against one has to match: `None` when
/// the restore isn't resuming, records nothing, or finds no record.
pub(crate) fn pinned(node: &Restoring<'_>) -> Result<Option<SourceRecord>, Error> {
    match (node.resume, node.source) {
        (true, Some(_)) => SourceRecord::load(&source_path_in(node.storage_path)),
        _ => Ok(None),
    }
}

/// Refuse a resume whose records do not name `reading`, the snapshot it is
/// about to read: a progress file with no record, a record for another
/// source or another snapshot, or a progress file the record disagrees with.
/// With a record, a `state` cursor other than `point`, the snapshot's, is
/// refused too.
fn check_resume<S: StateStore>(
    storage_path: &Path,
    reading: &SourceRecord,
    point: &ChainPoint,
    state: &S,
) -> Result<(), Error> {
    let Unfinished { record, progress } = unfinished(storage_path)?;

    let Some(record) = record else {
        return match progress {
            Some(_) => Err(ResumeRefusal::Unrecorded {
                storage: storage_path.to_path_buf(),
            }
            .into()),
            None => Ok(()),
        };
    };

    fn read_from(record: &SourceRecord) -> (&str, &str, &str) {
        (&record.source, &record.dolos, &record.blocks)
    }

    if read_from(&record) != read_from(reading) {
        return Err(ResumeRefusal::OtherSource {
            recorded: record.source,
            given: reading.source.clone(),
        }
        .into());
    }

    if record.inscription_digest != reading.inscription_digest {
        return Err(ResumeRefusal::Gone(record).into());
    }

    if let Some(progress) = progress {
        if progress.inscription_digest != record.inscription_digest {
            return Err(ResumeRefusal::Disagrees {
                progress: progress.inscription_digest,
                recorded: record.inscription_digest,
            }
            .into());
        }
    }

    match state.read_cursor()? {
        Some(cursor) if cursor != *point => Err(ResumeRefusal::Written {
            cursor,
            point: point.clone(),
        }
        .into()),
        _ => Ok(()),
    }
}

/// The two stores a restore writes into.
///
/// One value because they are one node. Threading them separately through four
/// call layers is what took every signature here to the edge, and they have
/// never once been supplied from different places.
#[derive(Debug, Clone, Copy)]
pub struct Target<'a, A, S> {
    pub archive: &'a A,
    pub state: &'a S,
}

impl<'a, A, S> Target<'a, A, S> {
    pub fn new(archive: &'a A, state: &'a S) -> Self {
        Self { archive, state }
    }
}

/// What a node reading a snapshot knows about itself.
///
/// Everything a restore needs that comes from *this node* rather than from the
/// snapshot: the magic it refuses a foreign snapshot against, the history
/// window it bothers to fetch, where its stores live, and whether the operator
/// asked to resume. The snapshot supplies all the rest, which is the split that
/// makes a restore checkable — nothing about the node is read out of the
/// artifact.
#[derive(Debug, Clone, Copy)]
pub struct Restoring<'a> {
    /// The node's own network magic, from genesis and never from a file an
    /// operator can edit.
    pub network_magic: u64,
    /// The rolling `history.window` in slots, bounding how much chain history
    /// is read.
    pub max_history: Option<u64>,
    /// `storage.path` — where the stores live, and with them the progress file.
    pub storage_path: &'a Path,
    /// Whether to honour the progress file an interrupted restore left.
    pub resume: bool,
    /// The operator explicitly accepted the risk of restoring without checking
    /// the destination and staging volumes against what the restore will
    /// occupy.
    pub skip_space_check: bool,
    /// Bytes the destination stores' journals may hold between them, which
    /// the space preflight adds to the destination: each fjall store's
    /// `journal_mb`, and nothing for a store that keeps no journal.
    pub journals: u64,
    /// How many layers to read ahead of the one being drained; 0 and 1 read
    /// one layer at a time. `None` when the operator named no depth: the
    /// restore reads at [`DEFAULT_READ_AHEAD`], lowered to fit
    /// [`STAGING_BUDGET`] where the transport stages. A transport whose blobs
    /// are local reads one at a time whatever it says.
    pub read_ahead: Option<usize>,
    /// The network root the snapshot is read from, for the [`SourceRecord`]:
    /// recorded before the first layer and, on a resume, the record the
    /// snapshot has to match. `None` records and checks nothing, so a resume
    /// honours any progress file whatever snapshot it was written for.
    pub source: Option<&'a Source>,
}

/// Restore `plan`'s layers into a store set.
///
/// The stores are the caller's and this writes into them; it never clears.
/// Which store set is legitimate depends on `checkpoint`: an empty one always
/// is, and one carrying what an interrupted attempt left behind is exactly what
/// a [`Checkpoint`] opened with `resume` describes. Deciding between them is
/// the caller's.
///
/// `observer` hears about it as it happens, and is forwarded to `snapshot`:
/// this loop knows which layer of how many and whether the resume skipped it,
/// while the download that dominates a registry restore is only visible to the
/// transport. [`Observer::silent`] is what a caller with nothing to render
/// passes, and a silent run is byte-for-byte the run this was before the seam.
///
/// `read_ahead` is the depth of the layer stream the transport reads ahead
/// on, as the module documentation describes; 0 and 1 read one layer at a
/// time.
///
/// `blocks` is the blocks snapshot the plan reads closed epochs' blocks from,
/// required when it reads one. Its layers stream on their own, and the two
/// streams share `read_ahead` ([`ReadAhead`]).
#[allow(clippy::too_many_arguments)]
pub fn restore<R, A, S>(
    snapshot: &R,
    index: &BlobIndex,
    blocks: Option<Blocks<'_, R>>,
    plan: &Plan,
    target: Target<'_, A, S>,
    budget: Budget,
    read_ahead: usize,
    checkpoint: &mut Checkpoint,
    observer: &Observer,
) -> Result<Summary, Error>
where
    R: SnapshotReader,
    A: ArchiveStore,
    S: StateStore,
{
    let Target { archive, state } = target;
    let blocks = plan.paired(blocks)?;
    let depths = ReadAhead::split(read_ahead, blocks.is_some());
    let magic = plan.position.network.magic();

    // Opaque snapshot payloads can carry values up to this binary's
    // `STORE_FORMAT`, and a resumed restore can skip archive layers written by
    // an older binary. Raise both targets durably before any layer writes so an
    // older binary never admits a store holding unreadable bytes.
    archive.require_format(STORE_FORMAT)?;
    state.require_format(STORE_FORMAT)?;

    snapshot.observe(observer.clone());

    // Exactly the layers the loop below drains from each repository, in its
    // order: the checkpoint skips on the same `Resume`, which no record
    // changes during the run.
    let remaining = |repo| {
        plan.remaining_in(repo, checkpoint.resume())
            .cloned()
            .collect::<Vec<_>>()
    };

    // Dropped on every return, which ends the reads their streams have in
    // flight before this function hands back.
    let reader = Reader::new(
        snapshot,
        index,
        Repo::Dolos,
        remaining(Repo::Dolos),
        magic,
        budget,
        depths.dolos,
        observer,
    );

    let blocks_reader = blocks.map(|blocks| {
        blocks.snapshot.observe(observer.clone());

        Reader::new(
            blocks.snapshot,
            blocks.index,
            Repo::Blocks,
            remaining(Repo::Blocks),
            magic,
            budget,
            depths.blocks,
            observer,
        )
    });

    let cursor = Cursor::new(observer, plan.layers().count());
    let mut summary = Summary::default();

    for epoch in &plan.epochs {
        info!(
            epoch = epoch.epoch,
            slots = format!("{}..={}", epoch.start_slot, epoch.end_slot),
            "restoring epoch"
        );

        if let Some(descriptor) = &epoch.blocks {
            let at = cursor.open(BLOCKS, &descriptor.scope);

            let from = match (plan.blocks_repo(epoch), &blocks_reader) {
                (Repo::Blocks, Some(blocks)) => blocks,
                _ => &reader,
            };

            let (count, outcome) = fetch_durable(checkpoint, descriptor, archive, || {
                restore_blocks(from, descriptor, archive)
            })?;

            cursor.close(at, BLOCKS, outcome);
            summary.count(outcome);
            summary.blocks += count;
        }

        for (ns, descriptor) in &epoch.logs {
            let kind = descriptor.kind.as_str();
            let at = cursor.open(kind, &descriptor.scope);

            let (count, outcome) = fetch_durable(checkpoint, descriptor, archive, || {
                restore_logs(&reader, descriptor, archive, ns)
            })?;

            cursor.close(at, kind, outcome);
            summary.count(outcome);
            summary.logs += count;
        }

        for (entity, descriptor) in &epoch.entities {
            let kind = descriptor.kind.as_str();
            let at = cursor.open(kind, &descriptor.scope);

            let (count, outcome) = fetch_durable(checkpoint, descriptor, archive, || {
                restore_entities(&reader, descriptor, archive, *entity)
            })?;

            cursor.close(at, kind, outcome);
            summary.count(outcome);
            summary.entity_index += count;
        }

        if let Some(descriptor) = &epoch.indexes {
            let at = cursor.open(INDEXES, &descriptor.scope);

            let (count, outcome) = fetch_durable(checkpoint, descriptor, archive, || {
                restore_indexes(&reader, descriptor, archive)
            })?;

            cursor.close(at, INDEXES, outcome);
            summary.count(outcome);
            summary.index_records += count;
        }
    }

    // The ingested keyspaces are rewritten while the tip, which writes only
    // the state store, restores.
    let settling = match plan.ingests() {
        true => archive.settle_ingested()?,
        false => Settling::none(),
    };

    info!(
        layers = plan.tip_layers().count(),
        "restoring the state tip"
    );

    for (ns, layers) in &plan.state {
        for descriptor in layers {
            let kind = descriptor.kind.as_str();
            let at = cursor.open(kind, &descriptor.scope);

            let (entities, utxos) = restore_state(&reader, descriptor, state, ns)?;

            cursor.close(at, kind, Outcome::Transferred);

            summary.entities += entities;
            summary.utxos += utxos;
            summary.layers_fetched += 1;
        }
    }

    settling.join()?;

    // The last write of the restore, the live-utxo dimensions above included:
    // until this commit lands `has_existing_data()` reports an empty node
    // rather than a half-restored one.
    let writer = state.start_writer()?;
    writer.require_format(STORE_FORMAT)?;
    writer.set_cursor(plan.position.point.clone())?;
    writer.commit()?;

    // The progress file goes only once the cursor and the tip are durable: a
    // hard stop must leave one or the other on disk.
    state.persist()?;
    archive.persist()?;

    // After the cursor, because the cursor is what says the restore finished.
    // A progress file deleted before it would take away the resume that makes
    // an interruption cheap.
    checkpoint.clear()?;

    Ok(summary)
}

/// [`Checkpoint::fetch`] one epoch layer, syncing the archive after its writes.
///
/// The persist runs inside the closure, so the progress file records a layer's
/// `diffId` only after everything the layer wrote is on disk.
fn fetch_durable<A: ArchiveStore>(
    checkpoint: &mut Checkpoint,
    descriptor: &LayerDescriptor,
    archive: &A,
    write: impl FnOnce() -> Result<u64, Error>,
) -> Result<(u64, Outcome), Error> {
    checkpoint.fetch(descriptor, || {
        let count = write()?;
        archive.persist()?;

        Ok(count)
    })
}

/// Open, verify and read a snapshot into the stores, in one call.
///
/// The front door for a caller holding a source and a configuration — the
/// bootstrap command above all — so the profile stays the only thing in the
/// binary that names the protocol crate. [`restore_dir`] and
/// [`crate::registry::restore_registry`] are the two transports' spellings of
/// it, and they share this body so a directory restore and a registry one
/// cannot come to differ in anything but where the bytes came from.
///
/// `scratch_dir` is the one thing they legitimately differ in, and it comes
/// from the transport rather than from the caller: a directory snapshot reads
/// its blobs where they already are and stages nothing, so it passes `None`,
/// while a registry hands over the directory it was opened with. Asking the
/// transport is what keeps the volume the preflight sizes and the volume the
/// transport writes to the same volume.
///
/// `blocks` is the blocks repository's snapshot at the Dolos snapshot's
/// sequence and its chain, when the transport resolved one; both repositories
/// share the scratch directory.
#[allow(clippy::too_many_arguments)]
pub(crate) fn restore_snapshot<R, A, S>(
    snapshot: &R,
    chain: &Chain,
    blocks: Option<(&R, &Chain)>,
    node: Restoring<'_>,
    scratch_dir: Option<&Path>,
    target: Target<'_, A, S>,
    observer: &Observer,
) -> Result<(Plan, Outlook, Summary), Error>
where
    R: SnapshotReader,
    A: ArchiveStore,
    S: StateStore,
{
    let plan = plan(
        chain,
        blocks.map(|(_, chain)| chain),
        node.network_magic,
        node.max_history,
    )?;

    let identity = chain.identity();

    let record = node
        .source
        .map(|source| SourceRecord::new(source, plan.sequence, identity))
        .transpose()?;

    if let (true, Some(record)) = (node.resume, &record) {
        check_resume(
            node.storage_path,
            record,
            &plan.position.point,
            target.state,
        )?;
    }

    let mut checkpoint =
        Checkpoint::open(progress_path_in(node.storage_path), identity, node.resume)?;

    let index = snapshot.blob_index()?;

    let blocks_index = match blocks {
        Some((snapshot, _)) if plan.blocks.is_some() => Some((snapshot, snapshot.blob_index()?)),
        _ => None,
    };

    let blocks = blocks_index.as_ref().map(|(snapshot, index)| Blocks {
        snapshot: *snapshot,
        index,
    });

    let outlook = Outlook {
        remaining: plan.remaining(snapshot, &index, blocks, checkpoint.resume())?,
        inherited: checkpoint.resume().len(),
    };

    // Below the checkpoint rather than above it, and still ADR-004's step 2:
    // both needs are questions about what this run will actually move — the
    // largest layers it will pull, and the layers it still has to write — so
    // neither can be asked before the resume is known. Nothing between the plan
    // and here writes — `Checkpoint::open` only reads the progress file and
    // `blob_index` only reads the snapshot — so the preflight still refuses before
    // the first byte is written, which is the whole of its promise.
    let (read_ahead, staging) = match scratch_dir {
        Some(dir) => {
            let (read_ahead, peak) = staged_read_ahead(node.read_ahead, |depth| {
                plan.staging_peak(snapshot, &index, blocks, checkpoint.resume(), depth)
            })?;

            let staging = Staging {
                dir,
                read_ahead,
                blocks: blocks.is_some(),
                peak,
                unsized_layers: outlook.remaining.unsized_layers,
            };

            (read_ahead, Some(staging))
        }
        None => (node.read_ahead.unwrap_or(DEFAULT_READ_AHEAD), None),
    };

    check_restore_space(
        &plan,
        node,
        || plan.estimate(snapshot, &index, blocks, checkpoint.resume(), node.journals),
        staging,
    )?;

    // A restore that doesn't resume starts its progress over before it writes
    // anything, so this run's record is never beside an earlier run's layers.
    // The record's save syncs the directory, and with it this removal.
    if !node.resume {
        checkpoint.clear()?;
    }

    let record_path = source_path_in(node.storage_path);

    if let Some(record) = &record {
        record.save(&record_path)?;
    }

    let summary = restore(
        snapshot,
        &index,
        blocks,
        &plan,
        target,
        default_budget(),
        read_ahead,
        &mut checkpoint,
        observer,
    )?;

    // After the progress file: a stop between the two leaves a record over a
    // finished node, which a resume reads again in full, rather than progress
    // with no record, which it refuses.
    if record.is_some() {
        SourceRecord::remove(&record_path)?;
    }

    Ok((plan, outlook, summary))
}

/// The depth a restore that stages reads ahead at, and the staging peak
/// `peak` gives at it: the operator's depth as given, else the default fitted
/// to [`STAGING_BUDGET`] ([`fit_staging_budget`]).
fn staged_read_ahead<E>(
    requested: Option<usize>,
    mut peak: impl FnMut(usize) -> Result<Option<u64>, E>,
) -> Result<(usize, Option<u64>), E> {
    match requested {
        Some(depth) => Ok((depth, peak(depth)?)),
        None => fit_staging_budget(DEFAULT_READ_AHEAD, peak),
    }
}

/// `start`, halved while the staging peak `peak` gives at the depth exceeds
/// [`STAGING_BUDGET`] and half of it is still [`MIN_DEFAULT_READ_AHEAD`] or
/// more, with the peak at the depth chosen. A peak nothing could size keeps
/// the depth. Logs the change when it lowers the depth.
fn fit_staging_budget<E>(
    start: usize,
    mut peak: impl FnMut(usize) -> Result<Option<u64>, E>,
) -> Result<(usize, Option<u64>), E> {
    let start_peak = peak(start)?;
    let (mut depth, mut depth_peak) = (start, start_peak);

    while depth_peak.is_some_and(|bytes| bytes > STAGING_BUDGET)
        && depth / 2 >= MIN_DEFAULT_READ_AHEAD
    {
        depth /= 2;
        depth_peak = peak(depth)?;
    }

    if depth < start {
        info!(
            default = start,
            chosen = depth,
            default_peak = start_peak,
            chosen_peak = depth_peak,
            budget = STAGING_BUDGET,
            "lowered the read-ahead to fit the staging budget"
        );
    }

    Ok((depth, depth_peak))
}

fn check_restore_space(
    plan: &Plan,
    node: Restoring<'_>,
    estimate: impl FnOnce() -> Result<Estimate, Error>,
    staging: Option<Staging<'_>>,
) -> Result<(), Error> {
    if node.skip_space_check {
        tracing::warn!("skipping restore disk-space preflight by operator request");
        Ok(())
    } else {
        plan.preflight(node.storage_path, &estimate()?, staging)
    }
}

/// Restore from a directory holding an OCI image layout.
///
/// The snapshot read is the layout's `latest`, resolved through its chain, or
/// the sequence a resume's source record names, refused as gone when that
/// sequence is absent or holds another snapshot. The layout's manifests map
/// each layer's identity to the blob holding it, as a registry's do.
///
/// `blocks` is the blocks repository's layout. It is read at the snapshot's
/// sequence only when [`blocks_wanted`] names a snapshot, and a restore that
/// needs it and has none, or finds no snapshot there, is refused.
pub fn restore_dir<A, S>(
    root: impl Into<std::path::PathBuf>,
    blocks: Option<&Path>,
    node: Restoring<'_>,
    target: Target<'_, A, S>,
    observer: &Observer,
) -> Result<(Plan, Outlook, Summary), Error>
where
    A: ArchiveStore,
    S: StateStore,
{
    let record = pinned(&node)?;

    let layout = match stelae::dir::SnapshotDir::open(root) {
        Ok(layout) => layout,
        Err(error) => return Err(record.map_or(error.into(), gone)),
    };

    // A resume reads its recorded sequence, and refuses another snapshot under
    // its tag before walking that snapshot's chain.
    if let Some(record) = &record {
        let head = match layout.pull_sequence(&DolosProfile, record.sequence) {
            Ok(head) => head.read_inscription()?.digest()?,
            Err(error) if error.is_absent() => return Err(gone(record.clone())),
            Err(error) => return Err(error.into()),
        };

        if head != record.inscription_digest {
            return Err(gone(record.clone()));
        }
    }

    let resolved = match &record {
        Some(record) => layout.resolve_sequence(&DolosProfile, record.sequence),
        None => layout.resolve_latest(&DolosProfile),
    };

    let snapshot = match resolved {
        Ok(snapshot) => snapshot,
        Err(error) => {
            return Err(match record {
                Some(record) if error.is_absent() => gone(record),
                _ => error.into(),
            })
        }
    };

    let chain = chain_of(snapshot.chain())?;

    let blocks = match (blocks_wanted(chain, node.max_history)?, blocks) {
        (Some(reference), Some(root)) => Some(blocks_dir(root, reference, chain.head().sequence)?),
        // Wanted and not given: `plan` refuses it, naming the reference.
        _ => None,
    };

    let paired = match &blocks {
        Some(snapshot) => Some((snapshot, chain_of(snapshot.chain())?)),
        None => None,
    };

    restore_snapshot(&snapshot, chain, paired, node, None, target, observer)
}

/// The blocks snapshot at `sequence` in the layout at `root`, resolved through
/// its chain, or [`Error::BlocksMissing`] naming `root` when there is none.
pub fn blocks_dir(
    root: &Path,
    reference: Digest,
    sequence: u64,
) -> Result<stelae::dir::Snapshot, Error> {
    let missing = |reason: String| Error::BlocksMissing { reference, reason };

    let layout = stelae::dir::SnapshotDir::open(root).map_err(|error| {
        missing(format!(
            "{} is not a blocks repository: {error}",
            root.display()
        ))
    })?;

    layout
        .resolve_sequence(&BlocksProfile, sequence)
        .map_err(|error| match error.is_absent() {
            true => missing(format!(
                "{} holds no blocks snapshot at epoch-{sequence}",
                root.display()
            )),
            false => error.into(),
        })
}

/// The refusal for a resume whose recorded snapshot its source no longer has.
pub(crate) fn gone(record: SourceRecord) -> Error {
    ResumeRefusal::Gone(record).into()
}

/// A fully resolved restore input.
///
/// The repository arm holds an already-opened client, so credentials, TLS
/// policy, staging and transport tuning have been decided before destination
/// stores are touched.
///
/// Each arm may name the blocks repository beside the snapshot's, which a
/// snapshot whose closed epochs' blocks are there needs.
pub enum Input<'a> {
    Directory {
        path: &'a Path,
        blocks: Option<&'a Path>,
    },
    Repository {
        repository: &'a crate::registry::SnapshotRepository,
        point: crate::registry::Point,
        blocks: Option<&'a crate::registry::SnapshotRepository>,
    },
    /// A registry snapshot, and its blocks, resolved before the stores were
    /// touched by [`crate::registry::SnapshotRepository::check`]: restored as
    /// checked, with no chain walked again.
    Checked(&'a crate::registry::Checked),
}

/// The structured result of a completed restore.
#[derive(Debug)]
pub struct RestoreOutcome {
    pub plan: Plan,
    pub outlook: Outlook,
    pub summary: Summary,
}

/// Restore from either supported transport through one headless entry point.
///
/// `node` contains the explicit resume and space-check policy. Passing no
/// observer selects the protocol's silent observer and never constructs a
/// terminal renderer.
pub fn execute<A, S>(
    input: Input<'_>,
    node: Restoring<'_>,
    target: Target<'_, A, S>,
    observer: Option<&Observer>,
) -> Result<RestoreOutcome, Error>
where
    A: ArchiveStore,
    S: StateStore,
{
    let silent = Observer::silent();
    let observer = observer.unwrap_or(&silent);

    let (plan, outlook, summary) = match input {
        Input::Directory { path, blocks } => restore_dir(path, blocks, node, target, observer)?,
        Input::Repository {
            repository,
            point,
            blocks,
        } => repository.restore(point, blocks, node, target, observer)?,
        Input::Checked(checked) => checked.restore(node, target, observer)?,
    };

    Ok(RestoreOutcome {
        plan,
        outlook,
        summary,
    })
}

/// The snapshot a restore is reading, and the terms it reads under.
///
/// Carried as one value because every layer is read the same way, and because
/// the alternative is threading the stream and three unchanging arguments
/// through each of the four per-kind drivers.
struct Reader<'a, R: SnapshotReader> {
    /// The repository the stream reads, which decides the profile its layers
    /// are read under.
    repo: Repo,
    /// The magic every layer's header has to name. Taken from the snapshot's
    /// `position`, which [`plan`] has already held against the node's — so
    /// checking a layer against it checks the layer against the node.
    magic: u64,
    budget: Budget,
    observer: &'a Observer,
    turns: RefCell<Turns<'a, R::Blob>>,
}

/// The layers a restore still has to drain, and the stream they come from.
struct Turns<'a, B: std::io::Read> {
    /// The layers `stream` was opened over, in its order.
    order: std::vec::IntoIter<LayerDescriptor>,
    stream: LayerStream<'a, B>,
}

impl<'a, R: SnapshotReader> Reader<'a, R> {
    /// A reader of `layers` from `repo`, in that order, through one stream
    /// that reads `read_ahead` of them ahead where the transport can.
    #[allow(clippy::too_many_arguments)]
    fn new(
        snapshot: &'a R,
        index: &'a BlobIndex,
        repo: Repo,
        layers: Vec<LayerDescriptor>,
        magic: u64,
        budget: Budget,
        read_ahead: usize,
        observer: &'a Observer,
    ) -> Self {
        let profile: &'static dyn Profile = match repo {
            Repo::Dolos => &DolosProfile,
            Repo::Blocks => &BlocksProfile,
        };

        let stream =
            snapshot.stream_layers(index, profile, layers.clone(), budget.limits, read_ahead);

        Self {
            repo,
            magic,
            budget,
            observer,
            turns: RefCell::new(Turns {
                order: layers.into_iter(),
                stream,
            }),
        }
    }

    /// Stream one layer's records into `flush`, one bounded chunk at a time.
    ///
    /// The single read path for every kind, so the verification discipline is
    /// stated once: the layer is the stream's next ([`Reader::take`]), the
    /// header's network magic is checked against the node's before a record
    /// is handed out, and the layer's own `finish` — which is what proves its
    /// identity digest, its size and its record count — runs *before* the
    /// final chunk is written. A blocks-repository layer's header scope must
    /// also be its descriptor's ([`check_blocks_scope`]).
    fn drain<T>(
        &self,
        descriptor: &LayerDescriptor,
        mut decode: impl FnMut(&[u8]) -> Result<T, Error>,
        size: impl Fn(&T) -> usize,
        mut flush: impl FnMut(Vec<T>) -> Result<(), Error>,
    ) -> Result<u64, Error> {
        let mut layer = self.take(descriptor)?;

        check_layer_magic(descriptor, layer.header(), self.magic)?;

        if self.repo == Repo::Blocks {
            check_blocks_scope(descriptor, layer.header(), self.magic)?;
        }

        let mut count = 0u64;
        let mut chunk: Vec<T> = Vec::new();
        let mut bytes = 0usize;

        while let Some(record) = layer.next_record() {
            let record = decode(record?)?;

            count += 1;
            bytes += size(&record);
            chunk.push(record);

            if chunk.len() >= self.budget.commit_records || bytes >= self.budget.commit_bytes {
                let committed = chunk.len() as u64;

                flush(std::mem::take(&mut chunk))?;
                bytes = 0;

                // On the commit boundary rather than on a cadence of its own:
                // what a watcher of a restore wants to see move is records that
                // have reached a store, and this is where they do.
                self.observer.emit(Event::Records(committed));
            }
        }

        layer.finish()?;

        if !chunk.is_empty() {
            let committed = chunk.len() as u64;

            flush(chunk)?;
            self.observer.emit(Event::Records(committed));
        }

        Ok(count)
    }

    /// Take `descriptor`'s layer from the stream, refusing it unless its turn
    /// has come.
    ///
    /// The stream hands layers back in the order it was opened over, that of
    /// [`Plan::remaining_layers`], and the restore loop drains them in its
    /// own. Were the two to drift, the next reader would hold another layer's
    /// records, so the order is checked here rather than trusted.
    fn take(&self, descriptor: &LayerDescriptor) -> Result<LayerReader<R::Blob>, Error> {
        let mut turns = self.turns.borrow_mut();

        let out_of_turn = |reason: String| Error::LayerOutOfTurn {
            kind: descriptor.kind.clone(),
            scope: descriptor.scope.to_string(),
            reason,
        };

        match turns.order.next() {
            Some(next) if next.diff_id == descriptor.diff_id => {}
            Some(next) => {
                return Err(out_of_turn(format!(
                    "the {} layer at {} is next",
                    next.kind, next.scope
                )))
            }
            None => return Err(out_of_turn("no layer is left to read".into())),
        }

        match turns.stream.next() {
            Some(layer) => Ok(layer?),
            None => Err(out_of_turn("the layer stream has already ended".into())),
        }
    }
}

/// A layer whose header names another chain, refused before its records reach a
/// store.
///
/// The inscription's `position` is checked once, in [`plan`]; this is the same
/// question asked of every blob, because the magic is the only field of a
/// layer's scope that is *not* in the descriptor — it rides in the header
/// record alone. The `diffId` already binds that header to the signed document,
/// so this catches a publisher mistake rather than an attack, and it catches it
/// at the layer that made it.
fn check_layer_magic(
    descriptor: &LayerDescriptor,
    header: &LayerHeader,
    expected: u64,
) -> Result<(), Error> {
    let bytes = header.scope.as_bytes();
    let mut decoder = minicbor::Decoder::new(bytes);

    let malformed = |reason: &str| {
        Error::malformed_inscription(format!("layers[{}] header scope", descriptor.kind), reason)
    };

    decoder
        .array()
        .map_err(|e| malformed(&format!("expected an array: {e}")))?
        .ok_or_else(|| malformed("indefinite-length array"))?;

    let found = decoder
        .u64()
        .map_err(|e| malformed(&format!("network_magic: {e}")))?;

    if found != expected {
        return Err(Error::NetworkMismatch { expected, found });
    }

    Ok(())
}

/// A blocks-repository layer whose header scope is not its descriptor's,
/// refused before its records reach a store, as the blocks profile's reader
/// rule asks. [`plan`] held the descriptor's bounds against the snapshot's
/// epoch; the header is in the blob alone.
fn check_blocks_scope(
    descriptor: &LayerDescriptor,
    header: &LayerHeader,
    magic: u64,
) -> Result<(), Error> {
    let found = EpochScope::read_header(header.scope.as_bytes())?;

    if found != EpochScope::read_descriptor(magic, &descriptor.scope)? {
        return Err(stelae::Error::LayerMismatch {
            kind: descriptor.kind.clone(),
            reason: format!(
                "header scope {found:?} disagrees with descriptor scope {}",
                descriptor.scope
            ),
        }
        .into());
    }

    Ok(())
}

/// One epoch's blocks, appended to the archive in stream order: a layer of
/// this profile's, or a closed epoch's from the blocks repository, read with
/// that profile's decoder. Both carry each block's slot, hash and body.
///
/// A blocks-repository layer is also held to that profile's record rules:
/// every block inside the layer's epoch, and no slot going backwards.
///
/// Through [`ArchiveStore::start_ingest`], as the layer arrives in slot order;
/// finished before the layer's persist. An equal slot (a Byron repeat) passes
/// the blocks profile's order rule and ends the ingest's run.
fn restore_blocks<R: SnapshotReader, A: ArchiveStore>(
    reader: &Reader<'_, R>,
    descriptor: &LayerDescriptor,
    archive: &A,
) -> Result<u64, Error> {
    let mut rules = match reader.repo {
        Repo::Dolos => None,
        Repo::Blocks => Some((
            EpochScope::read_descriptor(reader.magic, &descriptor.scope)?,
            OrderCheck::default(),
        )),
    };

    let decode = move |bytes: &[u8]| {
        let Some((scope, order)) = &mut rules else {
            return blocks::decode(bytes);
        };

        let block = stelae_blocks::record::decode(bytes)?;

        if !scope.covers(block.slot) {
            return Err(stelae_blocks::Error::OutsideEpoch {
                slot: block.slot,
                epoch: scope.epoch,
                start_slot: scope.start_slot,
                end_slot: scope.end_slot,
            }
            .into());
        }

        order.check(block.slot)?;

        Ok(blocks::BlockRecord::new(
            block.slot,
            block.hash.into(),
            block.body,
        ))
    };

    let mut ingest = archive.start_ingest()?;

    let count = reader.drain(
        descriptor,
        decode,
        |record| record.body.len(),
        |chunk| {
            let blocks = chunk
                .into_iter()
                .map(|record| {
                    let point = ChainPoint::Specific(record.slot, record.hash);

                    (point, Arc::new(record.body))
                })
                .collect();

            Ok(ingest.blocks(blocks)?)
        },
    )?;

    ingest.finish()?;

    Ok(count)
}

/// One epoch's ledger logs for one namespace.
///
/// `ns` comes from the layer's kind, not from its records — the split moved it
/// there — so a layer restores into exactly the namespace the inscription said
/// it holds. Ingested as the blocks are: the layer arrives in key order.
fn restore_logs<R: SnapshotReader, A: ArchiveStore>(
    reader: &Reader<'_, R>,
    descriptor: &LayerDescriptor,
    archive: &A,
    ns: Namespace,
) -> Result<u64, Error> {
    let mut ingest = archive.start_ingest()?;

    let count = reader.drain(
        descriptor,
        |bytes: &[u8]| logs::decode(ns, bytes),
        |record| record.key.as_ref().len() + record.value.len(),
        |chunk| {
            let rows = chunk
                .into_iter()
                .map(|record| (record.key, record.value))
                .collect();

            Ok(ingest.logs(ns, rows)?)
        },
    )?;

    ingest.finish()?;

    Ok(count)
}

/// One epoch's entity index entries for one kind, written through
/// `write_entity`.
///
/// `kind` comes from the layer's kind, as a log layer's namespace does, and
/// the codec holds every id to its width. An entry is keyed by its id, so a
/// redone layer rewrites the entries it wrote before.
fn restore_entities<R: SnapshotReader, A: ArchiveStore>(
    reader: &Reader<'_, R>,
    descriptor: &LayerDescriptor,
    archive: &A,
    kind: EntityKind,
) -> Result<u64, Error> {
    reader.drain(
        descriptor,
        |bytes: &[u8]| entities::decode(kind, bytes),
        |_| std::mem::size_of::<EntityRecord>(),
        |chunk| {
            let writer = archive.start_writer()?;

            for record in chunk {
                writer.write_entity(record.kind, record.key(), record.slot)?;
            }

            writer.commit()?;

            Ok(())
        },
    )
}

/// One epoch's index records, appended in the stored key form they travel in.
///
/// `append_prehashed` takes the records as they came off the wire: there is no
/// logical key to recover, and recomputing the stored form from it would need
/// the logical keys the store never kept. Chunking
/// is this caller's, which is what the trait says, and the sort order the
/// backends want holds across the whole layer because that is what the codec's
/// `OrderCheck` made the exporter prove.
///
/// The records go into the archive, beside the blocks they project — the same
/// store `restore_blocks` wrote the epoch's `blocks` layer into.
fn restore_indexes<R: SnapshotReader, A: ArchiveStore>(
    reader: &Reader<'_, R>,
    descriptor: &LayerDescriptor,
    archive: &A,
) -> Result<u64, Error> {
    reader.drain(
        descriptor,
        indexes::decode,
        |_| std::mem::size_of::<IndexRecord>(),
        |chunk| {
            let writer = archive.start_writer()?;

            writer.append_prehashed(chunk)?;
            writer.commit()?;

            Ok(())
        },
    )
}

/// One state layer, written through the path its kind names.
///
/// `ns` comes from the layer's kind, not from its records — the split moved it
/// there — so the dispatch is per layer rather than per record: the
/// `state-utxos` kind goes through `apply_utxoset` and `apply_utxo_tags` in the
/// same chunked writer, and every other kind through `write_entity`.
///
/// Returns the entities and the UTxOs it wrote, separately, because they are
/// the two halves the cross-check compares and a layer that restored one and
/// silently dropped the other would still add up.
fn restore_state<R: SnapshotReader, S: StateStore>(
    reader: &Reader<'_, R>,
    descriptor: &LayerDescriptor,
    state: &S,
    ns: Namespace,
) -> Result<(u64, u64), Error> {
    let decode = |bytes: &[u8]| state::decode(ns, bytes);
    let size = |record: &state::StateRecord| record.key.len() + record.value.len();

    if ns == UTXOS {
        let utxos = reader.drain(descriptor, decode, size, |chunk| {
            let writer = state.start_writer()?;

            let mut produced = UtxoSetDelta::default();

            for record in chunk {
                let (txo, value) = state::as_utxo(&record)?;

                produced.produced_utxo.insert(txo, Arc::new(value));
            }

            writer.apply_utxoset(&produced)?;
            writer.apply_utxo_tags(&utxo_index_delta_from_utxo_delta(&produced))?;
            writer.commit()?;

            Ok(())
        })?;

        return Ok((0, utxos));
    }

    let entities = reader.drain(descriptor, decode, size, |chunk| {
        let writer = state.start_writer()?;
        writer.require_format(STORE_FORMAT)?;

        for record in chunk {
            let key = state::as_entity(&record);

            writer.write_entity(ns, &key, &record.value)?;
        }

        writer.commit()?;

        Ok(())
    })?;

    Ok((entities, 0))
}

/// Where a `--source` points.
///
/// The scheme is what selects a restore path, which is why this is parsed
/// rather than sniffed: a directory that happens to look like a snapshot and a
/// URL that says it is one are different claims, and only the second is the
/// operator's.
///
/// Parsed by a command's argument parser rather than inside its body, so an
/// unusable source is refused before `--force` has cleared anything. The flags
/// that decide what to do with existing data are handled a layer above, and a
/// source rejected any later would have cost the operator the node they still
/// had.
///
/// A source names a network root, and each profile's repository is under it
/// ([`Source::profile`]): `oci://HOST/PATH` holds `PATH/dolos` and
/// `PATH/blocks`, and `file://DIR` holds `DIR/dolos` and `DIR/blocks`, each an
/// OCI image layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// A network root directory on this filesystem.
    Dir(std::path::PathBuf),
    /// A network root in an OCI registry.
    Repo(crate::registry::Repository),
}

/// The repository under a network root that holds this profile's snapshots.
pub const DOLOS_REPOSITORY: &str = "dolos";

/// The repository under a network root that holds the blocks profile's
/// snapshots.
pub const BLOCKS_REPOSITORY: &str = "blocks";

/// The repository under a network root that holds the anchors profile's
/// snapshots.
pub const ANCHORS_REPOSITORY: &str = "anchors";

impl Source {
    /// The repository `name` under this network root: `PATH/name` in a
    /// registry ([`profile_repository`]), the subdirectory `name` on disk.
    pub fn profile(&self, name: &str) -> Result<Self, Error> {
        match self {
            Self::Dir(dir) => Ok(Self::Dir(dir.join(name))),
            Self::Repo(root) => Ok(Self::Repo(profile_repository(root, name)?)),
        }
    }
}

/// The repository `name` under the registry path `root`, refused when the
/// path it makes is not a valid repository name.
pub fn profile_repository(
    root: &crate::registry::Repository,
    name: &str,
) -> Result<crate::registry::Repository, Error> {
    Ok(format!("{root}/{name}").parse()?)
}

/// The URL [`FromStr`](std::str::FromStr) reads back.
impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dir(dir) => write!(f, "file://{}", dir.display()),
            Self::Repo(repo) => write!(f, "{repo}"),
        }
    }
}

impl std::str::FromStr for Source {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        use crate::registry::{Repository, SCHEME};

        // `file:///abs/path` is the spelled-out form and leaves a leading slash
        // behind, which is the absolute path. `file://relative/path` is the one
        // an operator actually types, and leaves a relative one. Both work, and
        // neither is guessed at: what follows the scheme is the path.
        if let Some(path) = raw.strip_prefix("file://") {
            if path.is_empty() {
                return Err(format!("{raw:?} names no directory"));
            }

            return Ok(Self::Dir(std::path::PathBuf::from(path)));
        }

        if raw.starts_with(SCHEME) {
            return raw
                .parse::<Repository>()
                .map(Self::Repo)
                .map_err(|e| e.to_string());
        }

        Err(format!(
            "{raw:?} is not a snapshot source; it is `file://DIR` or `{SCHEME}HOST/PATH`",
        ))
    }
}

#[cfg(test)]
mod source_tests {
    use std::path::PathBuf;

    use super::Source;

    #[test]
    fn a_file_source_names_a_directory() {
        for (raw, expected) in [
            ("file:///var/lib/dolos/snapshot", "/var/lib/dolos/snapshot"),
            ("file://snapshot", "snapshot"),
            ("file://./snapshot", "./snapshot"),
        ] {
            let Source::Dir(dir) = raw.parse::<Source>().unwrap() else {
                panic!("{raw:?} did not parse as a directory");
            };

            assert_eq!(dir, PathBuf::from(expected), "{raw:?}");
        }
    }

    #[test]
    fn an_oci_source_names_a_repository() {
        let Source::Repo(repo) = "oci://ghcr.io/txpipe/dolos-snapshots/mainnet"
            .parse::<Source>()
            .unwrap()
        else {
            panic!("an oci url did not parse as a repository");
        };

        assert_eq!(repo.registry(), "ghcr.io");
        assert_eq!(repo.repository(), "txpipe/dolos-snapshots/mainnet");
    }

    /// A network root names each profile's repository under it, in a
    /// registry and on disk alike.
    #[test]
    fn a_source_names_the_repositories_under_its_root() {
        use super::{BLOCKS_REPOSITORY, DOLOS_REPOSITORY};

        let root: Source = "oci://oci.stelae.store/cardano/mainnet".parse().unwrap();

        assert_eq!(
            root.profile(DOLOS_REPOSITORY).unwrap().to_string(),
            "oci://oci.stelae.store/cardano/mainnet/dolos"
        );
        assert_eq!(
            root.profile(BLOCKS_REPOSITORY).unwrap().to_string(),
            "oci://oci.stelae.store/cardano/mainnet/blocks"
        );

        let root: Source = "file:///srv/preview".parse().unwrap();

        let Source::Dir(blocks) = root.profile(BLOCKS_REPOSITORY).unwrap() else {
            panic!("a directory root named a repository");
        };
        assert_eq!(blocks, PathBuf::from("/srv/preview/blocks"));
    }

    /// The record names the root and both repositories under it.
    #[test]
    fn a_source_record_names_both_repositories() {
        let root: Source = "oci://127.0.0.1:5000/cardano/preview".parse().unwrap();

        let record =
            super::SourceRecord::new(&root, 7, stelae::Digest::from_bytes([7; 32])).unwrap();

        assert_eq!(record.source, "oci://127.0.0.1:5000/cardano/preview");
        assert_eq!(record.dolos, "oci://127.0.0.1:5000/cardano/preview/dolos");
        assert_eq!(record.blocks, "oci://127.0.0.1:5000/cardano/preview/blocks");
    }

    /// A source a restore cannot use is refused by the parse, not carried to
    /// the registry — the whole reason `--source` is a parsed type, and what
    /// makes the refusal land before `--force` clears anything.
    ///
    /// Only the scheme dispatch is this type's. What makes a *repository*
    /// usable is the transport's and is tested there; these are the two cases
    /// that get here either way, plus one that proves an unusable repository
    /// does propagate.
    #[test]
    fn an_unusable_source_is_refused() {
        for raw in [
            "https://example.invalid/snapshot", // not a scheme this understands
            "/var/lib/dolos/snapshot",          // a path is not a URL
            "file://",
            "",
            // And a repository the transport refuses is refused here too,
            // rather than being carried as far as a connection.
            "oci://ghcr.io",
            "oci://ghcr.io/txpipe/dolos:v1",
        ] {
            assert!(raw.parse::<Source>().is_err(), "{raw:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use serde_json::json;
    use stelae::{inscription::LayerDescriptor, Digest, RestoreProgress};

    use super::*;
    use crate::MAINNET_MAGIC;

    fn descriptor(kind: &str, scope: serde_json::Value, byte: u8) -> LayerDescriptor {
        LayerDescriptor {
            kind: kind.to_owned(),
            media_type: crate::payload_media_type(kind),
            diff_id: Digest::from_bytes([byte; 32]),
            records: 1,
            uncompressed_size: 100,
            scope,
        }
    }

    fn epoch_descriptor(kind: &str, epoch: u64, byte: u8) -> LayerDescriptor {
        descriptor(
            kind,
            json!({
                "epoch": epoch,
                "startSlot": epoch * 100,
                "endSlot": epoch * 100 + 99,
            }),
            byte,
        )
    }

    fn inscription(layers: Vec<LayerDescriptor>) -> Inscription {
        let mut inscription = Inscription::new(
            &DolosProfile,
            3,
            crate::position(
                &crate::Network::for_magic(MAINNET_MAGIC),
                &ChainPoint::Specific(250, [0x0b; 32].into()),
                2,
                None,
            )
            .unwrap(),
            crate::parameters(),
            crate::compression(),
        );

        inscription.tip = layers;
        inscription
    }

    /// `snapshot` as the whole of its lineage.
    fn alone(snapshot: Inscription) -> Chain {
        Chain::walk(&DolosProfile, snapshot, |_| Ok(None)).unwrap()
    }

    fn state_of(
        snapshot: &Inscription,
    ) -> Result<BTreeMap<Namespace, Vec<LayerDescriptor>>, Error> {
        select_state(snapshot.layers())
    }

    fn epochs_of(snapshot: &Inscription) -> Result<Vec<EpochLayers>, Error> {
        select_epochs(snapshot.layers())
    }

    fn unknown_of(snapshot: &Inscription) -> Result<Vec<LayerDescriptor>, Error> {
        unknown_layers(&alone(snapshot.clone()), &DolosProfile)
    }

    /// A blocks snapshot at `sequence` on `magic`, as the whole of its lineage,
    /// with a `blocks` layer for each `(epoch, start_slot, end_slot)`.
    fn blocks_chain(magic: u64, sequence: u64, epochs: &[(u64, u64, u64)]) -> Chain {
        Chain::walk(&BlocksProfile, blocks_head(magic, sequence, epochs), |_| {
            Ok(None)
        })
        .unwrap()
    }

    /// The inscription of [`blocks_chain`].
    fn blocks_head(magic: u64, sequence: u64, epochs: &[(u64, u64, u64)]) -> Inscription {
        let mut head = Inscription::new(
            &BlocksProfile,
            sequence,
            stelae_blocks::position(&stelae_blocks::Position {
                network_magic: magic,
                epoch: sequence,
            }),
            stelae_blocks::parameters(),
            stelae_blocks::compression(),
        );

        head.diff = epochs
            .iter()
            .zip(0xb0u8..)
            .map(|((epoch, start, end), byte)| LayerDescriptor {
                kind: stelae_blocks::BLOCKS.to_owned(),
                media_type: stelae_blocks::BLOCKS_MEDIA_TYPE.to_owned(),
                diff_id: Digest::from_bytes([byte; 32]),
                records: 1,
                uncompressed_size: 100,
                scope: json!({"epoch": epoch, "startSlot": start, "endSlot": end}),
            })
            .collect();

        head
    }

    /// A snapshot's kept epochs at sequence 2: 0 and 1 closed, 100 slots each,
    /// and the cut's, none of them with a `blocks` layer yet.
    fn kept_epochs() -> Vec<EpochLayers> {
        (0..3)
            .map(|epoch| EpochLayers {
                epoch,
                start_slot: epoch * 100,
                end_slot: epoch * 100 + 99,
                blocks: None,
                logs: BTreeMap::new(),
                entities: BTreeMap::new(),
                indexes: Some(epoch_descriptor(INDEXES, epoch, epoch as u8)),
            })
            .collect()
    }

    /// Each closed epoch takes its layer from the blocks snapshot, and the
    /// cut's epoch none. A blocks snapshot that does not fit the Dolos snapshot
    /// is refused: another one, another network or sequence, a kept epoch
    /// it lacks or holds over other slots, and an epoch it lists twice.
    #[test]
    fn a_blocks_snapshot_that_does_not_fit_the_dolos_snapshot_is_refused() {
        let closed = [(0, 0, 99), (1, 100, 199)];

        let pair = |blocks: &Chain| {
            let mut epochs = kept_epochs();
            pair_blocks(&mut epochs, blocks, blocks.identity(), 2, MAINNET_MAGIC).map(|()| epochs)
        };

        let fits = blocks_chain(MAINNET_MAGIC, 2, &closed);
        let taken: Vec<Option<Digest>> = pair(&fits)
            .unwrap()
            .iter()
            .map(|epoch| epoch.blocks.as_ref().map(|layer| layer.diff_id))
            .collect();
        let listed: Vec<Option<Digest>> = fits.descriptors().map(|l| Some(l.diff_id)).collect();
        assert_eq!(taken, [listed, vec![None]].concat());

        let mut epochs = kept_epochs();
        let other = Digest::from_bytes([0xee; 32]);
        let err = pair_blocks(&mut epochs, &fits, other, 2, MAINNET_MAGIC).unwrap_err();
        assert!(
            matches!(err, Error::BlocksMismatch { expected, .. } if expected == other),
            "{err:?}"
        );

        let refused = |blocks: Chain| pair(&blocks).unwrap_err();

        let err = refused(blocks_chain(1, 2, &closed));
        assert!(
            matches!(err, Error::NetworkMismatch { found: 1, .. }),
            "{err:?}"
        );

        let err = refused(blocks_chain(
            MAINNET_MAGIC,
            3,
            &[(0, 0, 99), (1, 100, 199), (2, 200, 299)],
        ));
        assert!(
            matches!(&err, Error::MalformedInscription { field, .. } if field == "position.blocks"),
            "{err:?}"
        );

        let err = refused(blocks_chain(MAINNET_MAGIC, 2, &[(0, 0, 99)]));
        assert!(matches!(err, Error::IncompleteSnapshot(_)), "{err:?}");

        let err = refused(blocks_chain(MAINNET_MAGIC, 2, &[(0, 0, 99), (1, 100, 198)]));
        assert!(
            err.to_string().contains("100..=199 in this Dolos snapshot"),
            "{err}"
        );

        let err = refused(blocks_chain(
            MAINNET_MAGIC,
            2,
            &[(0, 0, 99), (1, 100, 199), (1, 100, 198)],
        ));
        assert!(err.to_string().contains("described twice"), "{err}");
    }

    /// A plan reading a blocks snapshot sizes each closed epoch's `blocks`
    /// layer through that snapshot's transport and the cut's through the
    /// snapshot's, in the space estimate and in what is left to download. A
    /// blocks inscription compressed at another level has its layers
    /// estimated from what they declare.
    #[test]
    fn a_blocks_snapshot_is_sized_through_its_own_transport() {
        let closed = [(0, 0, 99), (1, 100, 199), (2, 200, 299)];

        let mut head = blocks_head(MAINNET_MAGIC, 3, &closed);
        head.compression.level = 3;
        let blocks = Chain::walk(&BlocksProfile, head, |_| Ok(None)).unwrap();

        let mut snapshot = inscription(state_layers());
        snapshot.position = crate::position(
            &crate::Network::for_magic(MAINNET_MAGIC),
            &ChainPoint::Specific(350, [0x0b; 32].into()),
            3,
            Some(&blocks.identity()),
        )
        .unwrap();
        snapshot.diff = (0..4)
            .map(|epoch| epoch_descriptor(INDEXES, epoch, 0xd0 + epoch as u8))
            .chain([epoch_descriptor(BLOCKS, 3, 0xe3)])
            .collect();

        let mut plan = plan(&alone(snapshot), Some(&blocks), MAINNET_MAGIC, None).unwrap();
        assert_eq!(plan.blocks, Some(blocks.identity()));
        assert_eq!(
            plan.foreign_compression,
            blocks.descriptors().map(|layer| layer.diff_id).collect()
        );

        let lookup = |repo: Repo, _: &LayerDescriptor| {
            Ok(Some(match repo {
                Repo::Blocks => 1_000_000,
                Repo::Dolos => 1_000,
            }))
        };
        let own = scaled(1_000, BLOCKS_ON_DISK.per_compressed);

        let elsewhere = plan.estimate_with(&Resume::none(), 0, lookup).unwrap();
        assert_eq!(
            elsewhere.blocks,
            3 * scaled(100, BLOCKS_ON_DISK.per_uncompressed) + own
        );
        assert_eq!(elsewhere.fallback_layers, 3);

        plan.foreign_compression.clear();

        let sized = plan.estimate_with(&Resume::none(), 0, lookup).unwrap();
        assert_eq!(
            sized.blocks,
            3 * scaled(1_000_000, BLOCKS_ON_DISK.per_compressed) + own
        );
        assert_eq!(sized.fallback_layers, 0);

        // What is left to download adds both transports up, and its largest
        // layer is the blocks snapshot's. The tip is stated by neither.
        let snapshot = Stated((0xd0..=0xd3).chain([0xe3]).map(|b| (b, 1_000)).collect());
        let blocks = Stated((0xb0..=0xb2).map(|b| (b, 1_000_000)).collect());
        let index: BlobIndex = std::iter::empty().collect();
        let pair = Blocks {
            snapshot: &blocks,
            index: &index,
        };

        let left = plan
            .remaining(&snapshot, &index, Some(pair), &Resume::none())
            .unwrap();

        assert_eq!(left.layers, plan.layers().count());
        assert_eq!(left.compressed_bytes, 3 * 1_000_000 + 5 * 1_000);
        assert_eq!(left.largest_compressed, Some(1_000_000));
        assert_eq!(left.unsized_layers, plan.tip_layers().count());

        // A blocks-snapshot layer its transport cannot size is counted as
        // unsized beside the tip, and adds nothing to the bytes.
        let partial = Stated((0xb0..=0xb1).map(|b| (b, 1_000_000)).collect());
        let pair = Blocks {
            snapshot: &partial,
            index: &index,
        };

        let short = plan
            .remaining(&snapshot, &index, Some(pair), &Resume::none())
            .unwrap();

        assert_eq!(short.compressed_bytes, 2 * 1_000_000 + 5 * 1_000);
        assert_eq!(short.unsized_layers, plan.tip_layers().count() + 1);
    }

    /// Every state layer a complete tip carries: each kind, shards ascending.
    fn state_layers() -> Vec<LayerDescriptor> {
        let mut byte = 0u8;

        STATE_KINDS
            .into_iter()
            .flat_map(|(kind, _, shards, _)| (0..shards).map(move |shard| (kind, shard)))
            .map(|(kind, shard)| {
                byte = byte.wrapping_add(1);
                descriptor(kind, json!({ "shard": shard }), byte)
            })
            .collect()
    }

    /// Every layer of one retained dump, at `epoch`: the tip's shard set under
    /// the scope shape that names an epoch.
    fn dump_layers(epoch: u64, first_byte: u8) -> Vec<LayerDescriptor> {
        let mut byte = first_byte;

        STATE_KINDS
            .into_iter()
            .flat_map(|(kind, _, shards, _)| (0..shards).map(move |shard| (kind, shard)))
            .map(|(kind, shard)| {
                byte = byte.wrapping_add(1);
                descriptor(kind, json!({"epoch": epoch, "shard": shard}), byte)
            })
            .collect()
    }

    /// Done criterion 2: completeness per kind and per shard, and the grouping
    /// a complete tip selects into.
    #[test]
    fn the_state_tip_requires_every_kind_and_every_shard() {
        let selected = state_of(&inscription(state_layers())).unwrap();

        assert_eq!(selected.len(), STATE_KINDS.len(), "one entry per kind");

        for (kind, ns, shards, _) in STATE_KINDS {
            let layers = &selected[ns];

            assert_eq!(layers.len(), shards as usize, "{kind}");

            for (shard, layer) in layers.iter().enumerate() {
                assert_eq!(layer.kind, kind);
                assert_eq!(layer.scope["shard"], shard as u64, "{kind}");
            }
        }

        // A missing shard of a sixteen-way kind.
        let mut short = state_layers();
        let dropped = short
            .iter()
            .rposition(|layer| layer.kind == "state-utxos")
            .unwrap();
        short.remove(dropped);

        let err = state_of(&inscription(short)).unwrap_err();
        assert!(matches!(err, Error::IncompleteSnapshot(_)), "{err:?}");

        // An absent kind: tip completeness is every kind, not "what's there".
        let absent: Vec<LayerDescriptor> = state_layers()
            .into_iter()
            .filter(|layer| layer.kind != "state-epochs")
            .collect();

        let err = state_of(&inscription(absent)).unwrap_err();
        assert!(matches!(err, Error::IncompleteSnapshot(_)), "{err:?}");
        assert!(err.to_string().contains("state-epochs"), "{err}");

        // A shard past a single-blob kind's count.
        let mut oversharded = state_layers();
        oversharded.push(descriptor("state-pools", json!({"shard": 1}), 0xfe));

        let err = state_of(&inscription(oversharded)).unwrap_err();
        assert!(matches!(err, Error::IncompleteSnapshot(_)), "{err:?}");

        // One shard described twice.
        let mut doubled = state_layers();
        doubled.push(descriptor("state-utxos", json!({"shard": 0}), 0xff));

        let err = state_of(&inscription(doubled)).unwrap_err();
        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
    }

    /// A state layer whose scope names an epoch stays out of the tip, whole
    /// or short, including one at the snapshot's own epoch.
    #[test]
    fn a_dump_is_skipped_rather_than_read_as_the_tip() {
        let mut short = dump_layers(1, 0xc0);
        short.retain(|layer| !(layer.kind == "state-utxos" && layer.scope["shard"] == 15));

        let mut layers = state_layers();
        layers.extend(dump_layers(3, 0x80));
        layers.extend(short);

        let tip = state_of(&inscription(layers)).unwrap();
        let plain = state_of(&inscription(state_layers())).unwrap();

        assert_eq!(tip, plain);

        // The order earlier publishers listed a kind's layers in: its dumps
        // by ascending epoch, then its tip. Each dump comes before the tip
        // shard it shares a shard number with.
        let mut published = Vec::new();
        for (kind, ..) in STATE_KINDS {
            for layers in [dump_layers(1, 0xc0), dump_layers(3, 0x80), state_layers()] {
                published.extend(layers.into_iter().filter(|layer| layer.kind == kind));
            }
        }

        assert_eq!(state_of(&inscription(published)).unwrap(), plain);
    }

    #[test]
    fn epoch_layers_group_by_the_epoch_their_scope_names() {
        let layers = vec![
            epoch_descriptor(BLOCKS, 0, 1),
            epoch_descriptor(BLOCKS, 1, 2),
            epoch_descriptor("log-pool-epochs", 0, 3),
            epoch_descriptor("log-epochs", 0, 5),
            epoch_descriptor(INDEXES, 1, 4),
        ];

        let epochs = epochs_of(&inscription(layers)).unwrap();

        assert_eq!(epochs.len(), 2);

        assert_eq!(epochs[0].epoch, 0);
        assert!(epochs[0].blocks.is_some());
        assert!(epochs[0].indexes.is_none(), "a kind nobody published");

        // Grouped by the namespace the kind names, and only the two kinds that
        // were published: the other log kinds are absent, not empty.
        assert_eq!(
            epochs[0].logs.keys().copied().collect::<Vec<_>>(),
            ["epochs", "pool-epochs"]
        );
        assert_eq!(epochs[0].logs["pool-epochs"].kind, "log-pool-epochs");

        assert_eq!(epochs[1].epoch, 1);
        assert_eq!((epochs[1].start_slot, epochs[1].end_slot), (100, 199));
    }

    #[test]
    fn one_epoch_described_twice_is_refused() {
        let doubled = vec![
            epoch_descriptor(BLOCKS, 0, 1),
            epoch_descriptor(BLOCKS, 0, 2),
        ];

        let err = epochs_of(&inscription(doubled)).unwrap_err();
        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");

        // And so is one epoch carrying two different slot windows.
        let mut disagreeing = vec![epoch_descriptor(BLOCKS, 0, 1)];
        disagreeing.push(descriptor(
            "log-pool-epochs",
            json!({"epoch": 0, "startSlot": 0, "endSlot": 50}),
            2,
        ));

        let err = epochs_of(&inscription(disagreeing)).unwrap_err();
        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
    }

    #[test]
    fn a_scope_without_an_epoch_is_refused() {
        let nonsense = vec![descriptor(BLOCKS, json!({"shard": 0}), 1)];

        let err = epochs_of(&inscription(nonsense)).unwrap_err();
        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
    }

    /// `max_history` is a slot window measured back from the tip, so what
    /// survives is what reaches into it — not a count of epochs.
    #[test]
    fn max_history_drops_the_epochs_below_its_window() {
        let epochs: Vec<EpochLayers> = (0..3)
            .map(|epoch| EpochLayers {
                epoch,
                start_slot: epoch * 100,
                end_slot: epoch * 100 + 99,
                blocks: None,
                logs: BTreeMap::new(),
                entities: BTreeMap::new(),
                indexes: None,
            })
            .collect();

        let (kept, skipped) = retain_history(epochs.clone(), 250, None);
        assert_eq!(kept.len(), 3);
        assert_eq!(skipped, 0);

        // 150 slots back from 250 is slot 100, which epoch 1 covers and epoch 0
        // does not.
        let (kept, skipped) = retain_history(epochs.clone(), 250, Some(150));
        assert_eq!(kept.iter().map(|e| e.epoch).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(skipped, 1);

        // A window wider than the chain keeps everything; a window of nothing
        // still keeps the epoch the tip stands in.
        assert_eq!(
            retain_history(epochs.clone(), 250, Some(u64::MAX)).0.len(),
            3
        );
        assert_eq!(
            retain_history(epochs, 250, Some(0))
                .0
                .iter()
                .map(|e| e.epoch)
                .collect::<Vec<_>>(),
            vec![2]
        );
    }

    #[test]
    fn the_selected_size_is_the_selected_layers_and_not_the_document() {
        let mut layers = state_layers();
        layers.push(epoch_descriptor(BLOCKS, 0, 0xa0));
        layers.push(epoch_descriptor(BLOCKS, 2, 0xa2));

        let snapshot = inscription(layers);
        let epochs = epochs_of(&snapshot).unwrap();
        let (epochs, skipped) = retain_history(epochs, 250, Some(100));

        let plan = Plan {
            position: read_position(&snapshot.position).unwrap(),
            sequence: snapshot.sequence,
            epochs,
            state: state_of(&snapshot).unwrap(),
            skipped_epochs: skipped,
            skipped_unknown: Vec::new(),
            foreign_compression: BTreeSet::new(),
            blocks: None,
        };

        let tip = crate::state_layer_count() as u64;

        assert_eq!(plan.skipped_epochs, 1);
        assert_eq!(plan.layers().count() as u64, tip + 1);
        assert_eq!(plan.uncompressed_size(), (tip + 1) * 100);
        assert!(plan.uncompressed_size() < snapshot.uncompressed_size());
    }

    /// A node asked to restore another chain's snapshot stops before it opens a
    /// store, not after it has written half a ledger.
    #[test]
    fn a_foreign_network_is_refused_by_the_plan() {
        let snapshot = inscription(state_layers());
        let position = read_position(&snapshot.position).unwrap();

        assert_eq!(position.network.magic(), MAINNET_MAGIC);

        // `plan` needs a directory; the refusal it makes is this comparison,
        // which is checked here against the same reader the plan uses.
        assert_ne!(position.network.magic(), crate::PREPROD_MAGIC);
    }

    #[test]
    fn a_layer_header_naming_another_network_is_refused() {
        use crate::{EpochScope, Scope as _};

        let scope = EpochScope {
            network_magic: MAINNET_MAGIC,
            epoch: 0,
            start_slot: 0,
            end_slot: 99,
        };

        let header = LayerHeader::new(crate::PROFILE_NAME, BLOCKS, scope.header().unwrap());
        let descriptor = epoch_descriptor(BLOCKS, 0, 1);

        check_layer_magic(&descriptor, &header, MAINNET_MAGIC).unwrap();

        let err = check_layer_magic(&descriptor, &header, crate::PREVIEW_MAGIC).unwrap_err();
        assert!(
            matches!(
                err,
                Error::NetworkMismatch {
                    expected: crate::PREVIEW_MAGIC,
                    found: MAINNET_MAGIC
                }
            ),
            "{err:?}"
        );
    }

    /// Every scope shape leads with the magic, so one reader covers both.
    #[test]
    fn the_magic_check_reads_every_scope_shape() {
        use crate::{EpochScope, Scope as _, StateScope};

        let shapes: Vec<(&str, stelae::CanonicalCbor)> = vec![
            (
                BLOCKS,
                EpochScope {
                    network_magic: MAINNET_MAGIC,
                    epoch: 1,
                    start_slot: 2,
                    end_slot: 3,
                }
                .header()
                .unwrap(),
            ),
            (
                crate::state_kind_for(UTXOS).unwrap(),
                StateScope::tip(MAINNET_MAGIC, 1, 9).header().unwrap(),
            ),
        ];

        for (kind, scope) in shapes {
            let header = LayerHeader::new(crate::PROFILE_NAME, kind, scope);
            let descriptor = descriptor(kind, json!({}), 1);

            check_layer_magic(&descriptor, &header, MAINNET_MAGIC).unwrap();
            assert!(
                check_layer_magic(&descriptor, &header, 42).is_err(),
                "{kind}"
            );
        }
    }

    /// A kind published after this build shipped is skipped and reported, not
    /// refused — the client half of decision 0026's additive-change rule.
    #[test]
    fn a_kind_this_build_does_not_implement_is_skipped_and_reported() {
        let mut layers = state_layers();
        layers.push(epoch_descriptor(BLOCKS, 0, 0xa0));
        layers.push(descriptor("log-votes", json!({"epoch": 0}), 0xb0));
        layers.push(descriptor("state-treasury", json!({"epoch": 0}), 0xb1));

        let snapshot = inscription(layers);
        let skipped = unknown_of(&snapshot).unwrap();

        assert_eq!(
            skipped
                .iter()
                .map(|layer| layer.kind.as_str())
                .collect::<Vec<_>>(),
            vec!["log-votes", "state-treasury"],
        );

        // The two halves of the rule compose: a `state-{ns}` this build has no
        // namespace for is skipped like any other unknown kind, and the tip is
        // still complete, because completeness is counted over the kinds this
        // profile defines rather than over the state layers present.
        assert_eq!(state_of(&snapshot).unwrap().len(), STATE_KINDS.len());

        // And a snapshot written by a publisher this build keeps up with skips
        // nothing at all.
        let mut known = state_layers();
        known.push(epoch_descriptor(BLOCKS, 0, 0xa0));

        assert!(unknown_of(&inscription(known)).unwrap().is_empty());
    }

    /// The one unknown kind a restore refuses.
    #[test]
    fn a_required_unknown_kind_refuses_the_restore() {
        let mut layers = state_layers();
        layers.push(descriptor(
            "log-votes",
            json!({"epoch": 7, "required": true}),
            0xb0,
        ));

        let err = unknown_of(&inscription(layers)).unwrap_err();

        let Error::RequiredUnknownLayer { kind, scope } = &err else {
            panic!("{err:?}");
        };

        assert_eq!(kind, "log-votes");
        assert_eq!(scope, &json!({"epoch": 7, "required": true}));

        // `required` is a flag, not a truthy field: only `true` refuses, so a
        // publisher cannot brick a reader by writing the key at all.
        for benign in [json!(false), json!("true"), json!(1), json!(null)] {
            let mut layers = state_layers();
            layers.push(descriptor("log-votes", json!({"required": benign}), 0xb0));

            assert_eq!(unknown_of(&inscription(layers)).unwrap().len(), 1);
        }
    }

    /// The other direction, and the one `required` cannot reach: a namespace
    /// this build models that the publisher has retired.
    ///
    /// There is no layer to mark, because the whole point is that there is no
    /// layer. What the snapshot says instead is `schemas.{ns} = 0`, and a
    /// reader that still models the namespace refuses on it rather than
    /// restoring a history it would report as empty.
    #[test]
    fn a_retired_namespace_refuses_the_restore() {
        let retired = NAMESPACES[0];

        let mut inscription = inscription(state_layers());
        inscription.parameters["schemas"][retired] = json!(RETIRED_SCHEMA_REV);

        let err = check_namespaces(&inscription).unwrap_err();

        let Error::RetiredNamespace { namespace } = &err else {
            panic!("{err:?}");
        };

        assert_eq!(*namespace, retired);
    }

    /// `plan` asks before a store could be opened.
    #[test]
    fn plan_refuses_a_retired_namespace() {
        let retired = NAMESPACES[0];

        let mut bare = inscription(vec![]);
        bare.parameters["schemas"][retired] = json!(RETIRED_SCHEMA_REV);

        assert!(matches!(
            plan(&alone(bare), None, MAINNET_MAGIC, None),
            Err(Error::RetiredNamespace { namespace }) if namespace == retired
        ));
    }

    /// A namespace this build does not model is not a refusal, at any
    /// revision: a newer publisher's addition and an older one's retirement
    /// are both namespaces this reader has no history to lose in.
    #[test]
    fn a_namespace_this_build_does_not_model_is_not_a_refusal() {
        let unmodeled = "not-a-namespace";
        assert!(!NAMESPACES.contains(&unmodeled));

        for rev in [json!(RETIRED_SCHEMA_REV), json!(1)] {
            let mut inscription = inscription(state_layers());
            inscription.parameters["schemas"][unmodeled] = rev;

            check_namespaces(&inscription).unwrap();
        }
    }

    /// A namespace dropped from `schemas` outright says the same thing as one
    /// declared retired, and is refused the same way: the rule is that a
    /// publisher declares what it carries, not that it declares what it lost.
    #[test]
    fn a_namespace_missing_from_schemas_refuses_the_restore() {
        let dropped = NAMESPACES[1];

        let mut inscription = inscription(state_layers());
        inscription.parameters["schemas"]
            .as_object_mut()
            .unwrap()
            .remove(dropped);

        assert!(matches!(
            check_namespaces(&inscription),
            Err(Error::RetiredNamespace { namespace }) if namespace == dropped
        ));
    }

    /// No `schemas` map at all is a malformed inscription, not a retirement.
    /// This is the first `parameters` check `plan` runs, so reporting it as a
    /// retired namespace would name a publisher act that never happened.
    #[test]
    fn an_absent_schemas_map_is_malformed_rather_than_retired() {
        let mut inscription = inscription(state_layers());
        inscription
            .parameters
            .as_object_mut()
            .unwrap()
            .remove("schemas");

        let err = check_namespaces(&inscription).unwrap_err();

        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
    }

    /// A revision that is not a number says nothing about whether the
    /// namespace is carried, so it reports as the malformed field it is.
    #[test]
    fn a_non_numeric_schema_revision_is_malformed() {
        let mut inscription = inscription(state_layers());
        inscription.parameters["schemas"][NAMESPACES[0]] = json!("1");

        let err = check_namespaces(&inscription).unwrap_err();

        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
    }

    /// A revision this build has never seen is not a gate. `.v{x}` is a
    /// contract on record *content*, so a reader skips fields it does not know
    /// and keeps going; only a namespace that is gone fails closed.
    #[test]
    fn an_unfamiliar_schema_revision_is_not_a_refusal() {
        let mut inscription = inscription(state_layers());

        for namespace in NAMESPACES {
            inscription.parameters["schemas"][namespace] = json!(99);
        }

        check_namespaces(&inscription).unwrap();
    }

    /// What this profile publishes today passes its own check — the property
    /// that keeps the two tables from drifting apart.
    #[test]
    fn the_profiles_own_parameters_satisfy_the_rule() {
        check_namespaces(&inscription(state_layers())).unwrap();
        check_entities(&inscription(state_layers())).unwrap();
    }

    /// A snapshot that does not declare a kind this build indexes is refused
    /// naming the kind: its entity layers being absent would read as epochs
    /// that first saw nothing.
    #[test]
    fn an_undeclared_entity_kind_refuses_the_restore() {
        let (_, kind) = ENTITY_KINDS[1];

        let mut declared = inscription(state_layers());
        declared.parameters["entities"]
            .as_object_mut()
            .unwrap()
            .remove(kind.name());

        assert!(matches!(
            check_entities(&declared),
            Err(Error::UndeclaredEntityKind { kind: refused }) if refused == kind.name()
        ));

        // A snapshot without the map declares no kind at all.
        let mut undeclared = inscription(state_layers());
        undeclared
            .parameters
            .as_object_mut()
            .unwrap()
            .remove("entities");

        assert!(matches!(
            check_entities(&undeclared),
            Err(Error::UndeclaredEntityKind { .. })
        ));

        // And `plan` asks before a store could be opened.
        let mut bare = inscription(vec![]);
        bare.parameters.as_object_mut().unwrap().remove("entities");

        assert!(matches!(
            plan(&alone(bare), None, MAINNET_MAGIC, None),
            Err(Error::UndeclaredEntityKind { .. })
        ));
    }

    #[test]
    fn a_declared_width_other_than_the_registered_one_refuses_the_restore() {
        let (_, kind) = ENTITY_KINDS[0];

        let mut inscription = inscription(state_layers());
        inscription.parameters["entities"][kind.name()] = json!(kind.key_len() + 1);

        let err = check_entities(&inscription).unwrap_err();

        assert!(
            matches!(
                err,
                Error::EntityWidthMismatch { kind: refused, declared, registered }
                    if refused == kind.name()
                        && declared == kind.key_len() as u64 + 1
                        && registered == kind.key_len()
            ),
            "{err:?}"
        );
    }

    /// A kind this build does not register is the publisher's business: its
    /// layers are skipped and reported as a kind this build does not
    /// implement.
    #[test]
    fn a_declared_kind_this_build_does_not_register_is_not_a_refusal() {
        let mut inscription = inscription(state_layers());
        inscription.parameters["entities"]["datum"] = json!(32);

        check_entities(&inscription).unwrap();
    }

    #[test]
    fn a_malformed_entity_declaration_is_malformed_rather_than_undeclared() {
        let mut not_a_map = inscription(state_layers());
        not_a_map.parameters["entities"] = json!(["asset", "script"]);

        let mut not_a_width = inscription(state_layers());
        not_a_width.parameters["entities"][ENTITY_KINDS[0].1.name()] = json!("32");

        for inscription in [not_a_map, not_a_width] {
            let err = check_entities(&inscription).unwrap_err();
            assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
        }
    }

    /// Entity layers group by epoch beside the logs, keyed by the entity kind
    /// their layer kind names.
    #[test]
    fn entity_layers_group_by_epoch_and_kind() {
        let (asset_layer, asset) = ENTITY_KINDS[0];
        let (script_layer, script) = ENTITY_KINDS[1];

        let layers = vec![
            epoch_descriptor(asset_layer, 4, 1),
            epoch_descriptor(asset_layer, 5, 2),
            epoch_descriptor(script_layer, 5, 3),
        ];

        let epochs = epochs_of(&inscription(layers)).unwrap();

        assert_eq!(epochs.len(), 2);
        assert_eq!(
            epochs[0].entities.keys().copied().collect::<Vec<_>>(),
            [asset]
        );
        assert_eq!(
            epochs[1].entities.keys().copied().collect::<Vec<_>>(),
            [asset, script]
        );
        assert_eq!(epochs[1].entities[&script].kind, script_layer);

        let twice = vec![
            epoch_descriptor(asset_layer, 4, 1),
            epoch_descriptor(asset_layer, 4, 2),
        ];

        let err = epochs_of(&inscription(twice)).unwrap_err();
        assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");
    }

    /// A plan over `snapshot`'s epochs and tip, every epoch kept.
    fn plan_of(snapshot: &Inscription) -> Plan {
        Plan {
            position: read_position(&snapshot.position).unwrap(),
            sequence: snapshot.sequence,
            epochs: epochs_of(snapshot).unwrap(),
            state: state_of(snapshot).unwrap(),
            skipped_epochs: 0,
            skipped_unknown: Vec::new(),
            foreign_compression: BTreeSet::new(),
            blocks: None,
        }
    }

    /// An estimate with no compressed sizes and no journals.
    fn declared_only(plan: &Plan, resume: &Resume) -> Estimate {
        plan.estimate_with(resume, 0, |_, _| Ok(None)).unwrap()
    }

    /// The preflight is a refusal for a doomed run, not a promise about a
    /// tight one: an impossible requirement is refused and a plausible one is
    /// allowed through.
    #[test]
    fn the_preflight_refuses_what_cannot_fit() {
        let temp = tempfile::tempdir().unwrap();

        let mut plan = plan_of(&inscription(state_layers()));
        let estimate = declared_only(&plan, &Resume::none());

        plan.preflight(temp.path(), &estimate, None).unwrap();

        // A directory that does not exist yet is measured through its parent,
        // which is the shape a fresh node's storage path has.
        plan.preflight(
            &temp.path().join("not").join("created").join("yet"),
            &estimate,
            None,
        )
        .unwrap();

        let tip = crate::state_layer_count() as u64;

        for descriptor in plan.state.values_mut().flatten() {
            descriptor.uncompressed_size = u64::MAX / tip;
        }

        let estimate = declared_only(&plan, &Resume::none());

        let err = plan.preflight(temp.path(), &estimate, None).unwrap_err();

        // The refusal names what was compared, term by term.
        let Error::NotEnoughSpace(message) = err else {
            panic!("{err:?}");
        };
        assert!(
            message.contains(&format!("the destination estimate is {estimate}")),
            "{message}"
        );

        check_restore_space(
            &plan,
            Restoring {
                network_magic: 0,
                max_history: None,
                storage_path: temp.path(),
                resume: false,
                skip_space_check: true,
                journals: 0,
                read_ahead: None,
                source: None,
            },
            || panic!("a skipped check estimates nothing"),
            None,
        )
        .unwrap();
    }

    /// The destination need is the resume's, not the plan's: a resumed
    /// restore is charged for the layers it still has to write and not for the
    /// ones an earlier attempt already put on the volume.
    ///
    /// Two-sided, because both directions are failures. Charging for committed
    /// layers refuses a run that would finish; charging for none of them would
    /// pass a run that dies at hour eight.
    #[test]
    fn the_preflight_charges_a_resume_only_for_what_is_left() {
        let temp = tempfile::tempdir().unwrap();

        let mut layers = state_layers();
        layers.push(epoch_descriptor(BLOCKS, 0, 0xa0));
        layers.push(epoch_descriptor(BLOCKS, 1, 0xa1));
        layers.push(epoch_descriptor(BLOCKS, 2, 0xa2));

        let mut plan = plan_of(&inscription(layers));

        // Epochs 0 and 1 are each larger than any volume; epoch 2 and the tip
        // keep their hundred bytes. So the whole plan cannot fit anywhere, and
        // what is left once the first two are committed fits everywhere.
        for epoch in plan.epochs.iter_mut().take(2) {
            epoch.blocks.as_mut().unwrap().uncompressed_size = u64::MAX / 4;
        }

        let blocks_of = |epochs: std::ops::Range<usize>| {
            let mut progress = RestoreProgress::new(Digest::from_bytes([0xdd; 32]));

            for epoch in &plan.epochs[epochs] {
                progress.record(epoch.blocks.as_ref().unwrap().diff_id);
            }

            Resume::from_progress(Some(&progress))
        };

        let tip = crate::state_layer_count() as u64;

        let whole = declared_only(&plan, &Resume::none());
        let err = plan.preflight(temp.path(), &whole, None).unwrap_err();
        assert!(matches!(err, Error::NotEnoughSpace(_)), "{err:?}");

        // Both impossible epochs committed: what is left is epoch 2 and the
        // tip, and the run proceeds on a volume that could never have held the
        // whole snapshot.
        let resume = blocks_of(0..2);
        let left = declared_only(&plan, &resume);
        assert_eq!(left.blocks, scaled(100, BLOCKS_ON_DISK.per_uncompressed));
        assert_eq!(
            left.state,
            tip * 100,
            "the tip is always redone and is always charged"
        );
        plan.preflight(temp.path(), &left, None).unwrap();

        // One of them committed: the other is still ahead of this run, and it
        // is still refused. Subtracting too much is the dangerous direction.
        let one = declared_only(&plan, &blocks_of(0..1));
        let err = plan.preflight(temp.path(), &one, None).unwrap_err();
        assert!(matches!(err, Error::NotEnoughSpace(_)), "{err:?}");

        // Every epoch committed leaves the tip, which no resume ever skips.
        let none_left = declared_only(&plan, &blocks_of(0..3));
        assert_eq!(none_left.blocks, 0);
        assert_eq!(none_left.state, tip * 100);
    }

    /// The estimate is the documented sum, term by term: compressed factors
    /// where a size is stated, uncompressed factors where it is not or the
    /// snapshot is at another level, the tip at its declared size plus the tags
    /// per UTxO record, the journals, and the headroom over all of it.
    #[test]
    fn the_estimate_is_the_hand_computed_sum() {
        let (entity_kind, _) = ENTITY_KINDS[0];

        let sized = |kind: &str, epoch: u64, byte: u8, uncompressed: u64| LayerDescriptor {
            uncompressed_size: uncompressed,
            ..epoch_descriptor(kind, epoch, byte)
        };

        let mut layers = state_layers();
        layers.extend([
            sized(BLOCKS, 0, 0xa0, 10_000),
            sized("log-pool-epochs", 0, 0xa1, 4_000),
            sized(entity_kind, 0, 0xa2, 1_000),
            sized(INDEXES, 0, 0xa3, 3_000),
            // Stated without a compressed size.
            sized(BLOCKS, 1, 0xb0, 20_000),
            // Recorded by the resume below, so never charged.
            sized(BLOCKS, 2, 0xc0, 1_000_000),
        ]);

        let utxo_shards = STATE_KINDS
            .iter()
            .find(|(_, ns, _, _)| *ns == UTXOS)
            .map(|(_, _, shards, _)| u64::from(*shards))
            .unwrap();

        for layer in layers
            .iter_mut()
            .filter(|l| state_ns_for(&l.kind) == Some(UTXOS))
        {
            layer.records = 1_000;
        }

        let mut plan = plan_of(&inscription(layers));

        let compressed: BTreeMap<u8, u64> = [
            (0xa0, 2_000),
            (0xa1, 1_000),
            (0xa2, 500),
            (0xa3, 1_000),
            (0xc0, 1),
        ]
        .into();
        let asked = std::cell::Cell::new(0);
        let lookup = |_: Repo, descriptor: &LayerDescriptor| {
            asked.set(asked.get() + 1);
            Ok(compressed.get(&descriptor.diff_id.as_bytes()[0]).copied())
        };

        let mut progress = RestoreProgress::new(Digest::from_bytes([0xdd; 32]));
        progress.record(Digest::from_bytes([0xc0; 32]));
        let resume = Resume::from_progress(Some(&progress));

        let tip = crate::state_layer_count() as u64;
        let state = tip * 100;
        let derived_tags = utxo_shards * 1_000 * 310;
        let journals = 1 << 20;

        let at_level = plan.estimate_with(&resume, journals, lookup).unwrap();

        let terms = 3_600 + 11_000 + 2_200 + 2_100 + 700 + state + derived_tags + journals;
        // And the settle's copy of the logs.
        let headroom = (terms * 75).div_ceil(1_000) + 2_100;
        assert_eq!(
            at_level,
            Estimate {
                blocks: 3_600 + 11_000,
                indexes: 2_200,
                logs: 2_100,
                entities: 700,
                state,
                derived_tags,
                journals,
                headroom,
                fallback_layers: 1,
            }
        );
        assert_eq!(at_level.total(), terms + headroom);
        assert_eq!(asked.get(), 5, "the recorded layer is never sized");

        // A resume past the log layer writes no logs, but the settle still
        // rewrites them: its copy stays in the headroom.
        progress.record(Digest::from_bytes([0xa1; 32]));
        let past_logs = Resume::from_progress(Some(&progress));
        asked.set(0);

        let resumed = plan.estimate_with(&past_logs, journals, lookup).unwrap();

        let resumed_terms = terms - 2_100;
        assert_eq!(resumed.logs, 0);
        assert_eq!(
            resumed.headroom,
            (resumed_terms * 75).div_ceil(1_000) + 2_100
        );
        assert_eq!(
            asked.get(),
            5,
            "the recorded log layer is sized for the settle"
        );

        // Another level: every epoch layer falls back, and the transport is
        // never asked.
        plan.foreign_compression = plan.layers().map(|layer| layer.diff_id).collect();
        asked.set(0);

        let elsewhere = plan.estimate_with(&resume, journals, lookup).unwrap();

        let terms = 5_500 + 11_000 + 2_100 + 3_720 + 1_250 + state + derived_tags + journals;
        assert_eq!(elsewhere.blocks, 5_500 + 11_000);
        assert_eq!(elsewhere.indexes, 2_100);
        assert_eq!(elsewhere.logs, 3_720);
        assert_eq!(elsewhere.entities, 1_250);
        assert_eq!(elsewhere.fallback_layers, 5);
        assert_eq!(
            elsewhere.total(),
            terms + (terms * 75).div_ceil(1_000) + 3_720
        );
        assert_eq!(asked.get(), 0);
    }

    /// A snapshot that states each layer's compressed size from a table keyed
    /// by the first byte of its diff id, and is asked nothing else.
    struct Stated(BTreeMap<u8, u64>);

    impl SnapshotReader for Stated {
        type Blob = std::io::Empty;

        fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
            unreachable!("an estimate reads no inscription")
        }

        fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
            unreachable!("an estimate reads no blob index")
        }

        fn compressed_size(
            &self,
            _: &BlobIndex,
            descriptor: &LayerDescriptor,
        ) -> Result<Option<u64>, stelae::Error> {
            Ok(self.0.get(&descriptor.diff_id.as_bytes()[0]).copied())
        }

        fn stream_layer(
            &self,
            _: &BlobIndex,
            _: &dyn stelae::profile::Profile,
            _: &LayerDescriptor,
            _: Limits,
        ) -> Result<LayerReader<Self::Blob>, stelae::Error> {
            unreachable!("an estimate streams no layer")
        }
    }

    /// The estimate sizes each epoch layer from the compressed size the
    /// transport states for it, and falls back only where none is stated. It
    /// charges nothing for a layer the resume records, and charges the journals
    /// it is handed as given.
    #[test]
    fn the_estimate_sizes_layers_from_the_transport() {
        let (entity_kind, _) = ENTITY_KINDS[0];

        let sized = |kind: &str, epoch: u64, byte: u8, uncompressed: u64| LayerDescriptor {
            uncompressed_size: uncompressed,
            ..epoch_descriptor(kind, epoch, byte)
        };

        let mut layers = state_layers();
        layers.extend([
            sized(BLOCKS, 0, 0xa0, 10_000),
            sized("log-pool-epochs", 0, 0xa1, 4_000),
            sized(entity_kind, 0, 0xa2, 1_000),
            sized(INDEXES, 0, 0xa3, 3_000),
            // Stated without a compressed size.
            sized(BLOCKS, 1, 0xb0, 20_000),
            // Recorded by the resume below, so never charged.
            sized(BLOCKS, 2, 0xc0, 1_000_000),
        ]);

        let plan = plan_of(&inscription(layers));
        let snapshot = Stated(
            [
                (0xa0, 2_000),
                (0xa1, 1_000),
                (0xa2, 500),
                (0xa3, 1_000),
                (0xc0, 500_000),
            ]
            .into(),
        );
        let index: BlobIndex = std::iter::empty().collect();

        let mut progress = RestoreProgress::new(Digest::from_bytes([0xdd; 32]));
        progress.record(Digest::from_bytes([0xc0; 32]));
        let resume = Resume::from_progress(Some(&progress));

        let estimate = plan
            .estimate(&snapshot, &index, None, &resume, 1 << 20)
            .unwrap();

        assert_eq!(estimate.journals, 1 << 20);
        assert_eq!(estimate.blocks, 3_600 + 11_000);
        assert_eq!(estimate.indexes, 2_200);
        assert_eq!(estimate.logs, 2_100);
        assert_eq!(estimate.entities, 700);
        assert_eq!(estimate.fallback_layers, 1);
    }

    /// The factors against the restores they were fitted to: mainnet at epoch
    /// 666, full history and a 10-epoch rolling window, as per-kind declared
    /// and compressed sizes. The estimate plus one staged layer (what those
    /// runs staged) covers each measured peak plus staging, and stays within
    /// a fifth of it on full history once the settle's copy of the ingested
    /// logs, measured at 66 GB there, is added to the peak.
    #[test]
    fn the_estimate_covers_the_measured_mainnet_restores() {
        const GIB: f64 = (1u64 << 30) as f64;
        const STAGED: u64 = 507_016_167; // the snapshot's largest compressed layer
        const TIP_UNCOMPRESSED: u64 = 2_884_489_232;
        const TIP_UTXO_RECORDS: u64 = 10_850_435;
        const JOURNALS: u64 = 2 * (512 << 20);

        struct Run {
            // (uncompressed, compressed) per kind.
            blocks: (u64, u64),
            indexes: (u64, u64),
            logs: (u64, u64),
            entities: (u64, u64),
            // Peak on disk, and that plus staging, in GiB.
            peak: f64,
            peak_and_staging: f64,
        }

        let full = Run {
            blocks: (233_781_288_667, 58_613_985_987),
            indexes: (73_465_292_183, 18_751_443_803),
            logs: (95_241_902_989, 35_937_513_226),
            entities: (682_193_394, 603_288_293),
            peak: 197.70,
            peak_and_staging: 198.17,
        };

        let rolling = Run {
            blocks: (2_581_200_339, 872_178_058),
            indexes: (908_087_152, 291_623_701),
            logs: (1_502_982_184, 661_579_814),
            entities: (2_740_726, 2_463_471),
            peak: 10.60,
            peak_and_staging: 11.07,
        };

        let estimate = |run: &Run| {
            let (entity_kind, _) = ENTITY_KINDS[0];
            let mut compressed = BTreeMap::new();

            let mut layers: Vec<LayerDescriptor> = [
                (BLOCKS, run.blocks, 0xa0),
                ("log-pool-epochs", run.logs, 0xa1),
                (entity_kind, run.entities, 0xa2),
                (INDEXES, run.indexes, 0xa3),
            ]
            .into_iter()
            .map(|(kind, (uncompressed, packed), byte)| {
                compressed.insert(byte, packed);
                LayerDescriptor {
                    uncompressed_size: uncompressed,
                    ..epoch_descriptor(kind, 0, byte)
                }
            })
            .collect();

            // The tip, its whole declared size on one UTxO shard.
            let mut tip = state_layers();
            for layer in &mut tip {
                let utxos = state_ns_for(&layer.kind) == Some(UTXOS) && layer.scope["shard"] == 0;
                layer.uncompressed_size = if utxos { TIP_UNCOMPRESSED } else { 0 };
                layer.records = if utxos { TIP_UTXO_RECORDS } else { 0 };
            }
            layers.extend(tip);

            plan_of(&inscription(layers))
                .estimate_with(&Resume::none(), JOURNALS, |_, descriptor| {
                    Ok(compressed.get(&descriptor.diff_id.as_bytes()[0]).copied())
                })
                .unwrap()
        };

        for (name, run) in [("full", &full), ("rolling", &rolling)] {
            let destination = estimate(run).total() as f64 / GIB;
            let checked = destination + STAGED as f64 / GIB;

            assert!(destination >= run.peak, "{name}: {destination} GiB");
            assert!(checked >= run.peak_and_staging, "{name}: {checked} GiB");
        }

        const SETTLED_COPY: f64 = 66e9 / GIB;

        let checked = (estimate(&full).total() + STAGED) as f64 / GIB;
        assert!(
            checked <= (full.peak_and_staging + SETTLED_COPY) * 1.2,
            "full: {checked} GiB"
        );
    }

    /// The staging half: a scratch volume that cannot hold the largest layer
    /// this run will pull is refused, and one nothing could size is not.
    ///
    /// The destination need is nil here — no layers, so nothing to write — so
    /// what the refusal is about is unambiguous. That the two needs are
    /// *summed* when they share a volume is the policy's own property and is
    /// tested where the policy lives, in [`stelae_driver::preflight`].
    #[test]
    fn the_preflight_refuses_a_scratch_volume_that_cannot_hold_a_layer() {
        let temp = tempfile::tempdir().unwrap();
        let scratch = temp.path().join("scratch");

        let plan = Plan {
            state: BTreeMap::new(),
            ..plan_of(&inscription(state_layers()))
        };

        let staging = |read_ahead, peak, unsized_layers| {
            plan.preflight(
                temp.path(),
                &Estimate::default(),
                Some(Staging {
                    dir: &scratch,
                    read_ahead,
                    blocks: false,
                    peak,
                    unsized_layers,
                }),
            )
        };

        staging(1, Some(0), 0).unwrap();

        // Nothing could size the layers, so nothing refuses: what cannot be
        // measured warns and proceeds. Nor does a partial sizing, where the
        // number is a floor and the warning says so.
        staging(1, None, 3).unwrap();
        staging(1, Some(0), 1).unwrap();

        let refusal = |read_ahead| {
            let err = staging(read_ahead, Some(u64::MAX), 0).unwrap_err();

            let Error::NotEnoughSpace(message) = err else {
                panic!("{err:?}");
            };

            assert!(
                message.contains(&scratch.display().to_string()),
                "{message}"
            );
            assert!(message.contains("short"), "{message}");

            message
        };

        let serial = refusal(1);
        assert!(
            serial.contains("staging the layers it pulls, one at a time"),
            "{serial}"
        );

        let ahead = refusal(MIN_DEFAULT_READ_AHEAD);
        assert!(
            ahead.contains("staging the layers it pulls, 9 at once at read-ahead 8"),
            "{ahead}"
        );

        // An operator's depth is not fitted to the budget: it is used as
        // given, and the preflight is what refuses it.
        let (explicit, peak) =
            staged_read_ahead(Some(64), |_| Ok::<_, Infallible>(Some(u64::MAX))).unwrap();
        assert_eq!((explicit, peak), (64, Some(u64::MAX)));

        // The peak it is preflighted against is its own depth's, not the
        // default's.
        assert_eq!(
            staged_read_ahead(Some(64), |depth| Ok::<_, Infallible>(Some(depth as u64))).unwrap(),
            (64, Some(64))
        );

        let deep = refusal(explicit);
        assert!(
            deep.contains("staging the layers it pulls, 65 at once at read-ahead 64"),
            "{deep}"
        );
    }

    #[test]
    fn a_restore_stages_the_layer_it_drains_and_its_read_ahead() {
        assert_eq!(Staging::at_once(0), 1);
        assert_eq!(Staging::at_once(1), 1);
        assert_eq!(Staging::at_once(2), 3);
        assert_eq!(Staging::at_once(8), 9);
        assert_eq!(Staging::at_once(DEFAULT_READ_AHEAD), 65);
    }

    #[test]
    fn the_blocks_stream_takes_a_quarter_of_the_depth_between_2_and_8() {
        let paired = [
            (0, 0, 0),
            (1, 0, 1),
            (3, 2, 1),
            (4, 2, 2),
            (7, 5, 2),
            (8, 6, 2),
            (16, 12, 4),
            (32, 24, 8),
            (64, 56, 8),
            (128, 120, 8),
        ];

        for (depth, dolos, blocks) in paired {
            let split = ReadAhead::split(depth, true);
            assert_eq!(split, ReadAhead { dolos, blocks }, "paired at {depth}");
            assert_eq!(split.dolos + split.blocks, depth, "paired at {depth}");

            let alone = ReadAhead::split(depth, false);
            assert_eq!(
                alone,
                ReadAhead {
                    dolos: depth,
                    blocks: 0
                },
                "unpaired at {depth}"
            );
        }
    }

    /// The depth [`fit_staging_budget`] chooses from `start` when `peak` gives
    /// the staging peak at each depth, and the depths it asked the peak of.
    fn fitted(start: usize, peak: impl Fn(usize) -> Option<u64>) -> (usize, Vec<usize>) {
        let mut asked = Vec::new();

        let (depth, at) = fit_staging_budget(start, |depth| {
            asked.push(depth);
            Ok::<_, Infallible>(peak(depth))
        })
        .unwrap();

        assert_eq!(at, peak(depth), "the peak is the chosen depth's");

        (depth, asked)
    }

    #[test]
    fn a_default_read_ahead_halves_until_its_staging_fits_the_budget() {
        const QUARTER_GIB: u64 = 256 * 1024 * 1024;

        // Under the budget: kept.
        assert_eq!(fitted(64, |_| Some(STAGING_BUDGET)), (64, vec![64]));

        // Over it: halved to the first depth that fits, 16 at 4 GiB.
        let by_depth = |depth: usize| Some(depth as u64 * QUARTER_GIB);
        assert_eq!(fitted(64, by_depth), (16, vec![64, 32, 16]));

        // Never below the floor, even when the floor does not fit.
        assert_eq!(
            fitted(64, |_| Some(u64::MAX)),
            (MIN_DEFAULT_READ_AHEAD, vec![64, 32, 16, 8])
        );

        // Nothing could be sized: kept.
        assert_eq!(fitted(64, |_| None), (64, vec![64]));

        // A start at the floor never moves.
        assert_eq!(
            fitted(MIN_DEFAULT_READ_AHEAD, |_| Some(u64::MAX)),
            (8, vec![8])
        );

        // No depth named: the default, fitted.
        assert_eq!(
            staged_read_ahead(None, |_| Ok::<_, Infallible>(Some(u64::MAX))).unwrap(),
            (MIN_DEFAULT_READ_AHEAD, Some(u64::MAX))
        );

        // A default restore whose staging at 64 is over the budget reads
        // shallower than 64, but never below the floor.
        let (chosen, _) = staged_read_ahead(None, |depth| {
            Ok::<_, Infallible>(Some(depth as u64 * QUARTER_GIB))
        })
        .unwrap();
        assert_eq!(DEFAULT_READ_AHEAD, 64);
        assert!(chosen < DEFAULT_READ_AHEAD, "{chosen}");
        assert!(chosen >= MIN_DEFAULT_READ_AHEAD, "{chosen}");
        assert_eq!(chosen, 16);
    }

    /// A snapshot none of whose layers opens: each read fails naming the layer
    /// it was asked for, and nothing else is ever asked of it.
    struct Unopenable;

    impl SnapshotReader for Unopenable {
        type Blob = std::io::Empty;

        fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
            unreachable!("a reader reads no inscription")
        }

        fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
            unreachable!("a reader reads no blob index")
        }

        fn compressed_size(
            &self,
            _: &BlobIndex,
            _: &LayerDescriptor,
        ) -> Result<Option<u64>, stelae::Error> {
            unreachable!("a reader sizes no layer")
        }

        fn stream_layer(
            &self,
            _: &BlobIndex,
            _: &dyn stelae::profile::Profile,
            descriptor: &LayerDescriptor,
            _: Limits,
        ) -> Result<LayerReader<Self::Blob>, stelae::Error> {
            Err(stelae::Error::Io(std::io::Error::other(format!(
                "read {}",
                descriptor.diff_id
            ))))
        }
    }

    #[test]
    fn a_layer_is_taken_from_the_stream_only_at_its_turn() {
        let blocks = epoch_descriptor(BLOCKS, 1, 1);
        let indexes = epoch_descriptor(INDEXES, 1, 2);
        let index: BlobIndex = std::iter::empty().collect();
        let observer = Observer::silent();

        let reader = |layers: &[LayerDescriptor]| {
            Reader::new(
                &Unopenable,
                &index,
                Repo::Dolos,
                layers.to_vec(),
                MAINNET_MAGIC,
                default_budget(),
                DEFAULT_READ_AHEAD,
                &observer,
            )
        };

        let out_of_turn = |err: Error| match err {
            Error::LayerOutOfTurn { kind, reason, .. } => (kind, reason),
            other => panic!("{other:?}"),
        };

        let both = [blocks.clone(), indexes.clone()];

        // Its turn has come: the stream reads it, and its error is the take's.
        let err = reader(&both).take(&blocks).unwrap_err();
        assert!(
            err.to_string()
                .contains(&format!("read {}", blocks.diff_id)),
            "{err}"
        );

        // Its turn has not: refused before the stream reads anything.
        let (kind, reason) = out_of_turn(reader(&both).take(&indexes).unwrap_err());
        assert_eq!(kind, INDEXES);
        assert!(reason.contains("the blocks layer at"), "{reason}");

        // No turn is left.
        let (_, reason) = out_of_turn(reader(&[]).take(&blocks).unwrap_err());
        assert!(reason.contains("no layer is left"), "{reason}");
    }
}
