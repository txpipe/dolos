//! The restore driver, against real store sets.
//!
//! Six properties, and the order they are stated in is the order they get
//! harder to satisfy:
//!
//! 1. **A snapshot for another chain is refused before anything is written.**
//!    The one refusal whose timing is part of the requirement: half a mainnet
//!    ledger under a preprod configuration is not a state a node recovers from.
//! 2. **A failed restore leaves no cursor**, so `has_existing_data()` reports
//!    an empty node rather than a half-restored one — including a restore that
//!    failed while writing the tags of an incoming UTxO batch.
//! 3. **Roundtrip.** A node built by the harness, exported, and restored into
//!    an empty store set is the node it came from: same cursor, same entities,
//!    same UTxO set, same archive, same index records, same tag queries. And it
//!    re-exports to the same inscription — the check that a restore did not
//!    merely land something self-consistent.
//! 4. **Cross-check against a node that never saw the snapshot.** An
//!    independently replayed ledger, compared against the restored one. This is
//!    what catches a restore that agrees with its own export and is wrong: the
//!    roundtrip cannot, because it compares against the same bytes.
//! 5. **A killed restore, resumed, is an uninterrupted one** — and refetches
//!    only what it had not finished. Both halves are needed and neither implies
//!    the other: a resume that redid everything would pass the first, and one
//!    that skipped a layer it had not written would pass the second.
//! 6. **The resume rule survives an inscription change.** A layer completed
//!    under an older snapshot stays completed, because a `diffId` names bytes;
//!    the state tip is redone regardless, because it is the tip.
//!
//! Every property runs on both live backend bindings — the builtin memory pair
//! and the on-disk fjall pair — because `append_prehashed` and `apply_utxoset`
//! are backend code and the restore is the only caller that drives them from a
//! wire format.
//!
//! ## The interruption is a layer boundary, never a moment
//!
//! [`Interrupted`] wraps a reader and fails on a **chosen `diffId`**. A test
//! that killed a restore after a duration would sometimes interrupt nothing and
//! pass for the wrong reason; this one stops at a layer the test named, so what
//! the resume has left to do is known before it runs.

mod node;
mod watcher;

use dolos_cardano::{
    indexes::{archive_dimensions, utxo_index_delta_from_utxo_delta},
    periods::stats,
    AccountKey, AccountStats, AddressKey, AddressStats,
};
use dolos_core::{
    ArchiveStore, ArchiveWriter as _, ChainPoint, Domain as _, EntityKey, EntityRecord,
    ExactRecord, LogKey, StateStore, StateWriter as _, TagOrder, TagRecord, TagStart, TxoRef,
    UtxoSet, UtxoSetDelta, UtxoValue,
};
use dolos_snapshot::{
    is_state_kind,
    restore::{self, default_budget, progress_path_in, Budget, Checkpoint},
    state_layer_count, state_ns_for, DolosProfile, Error, COMPRESSION_LEVEL, ENTITY_INDEX_KINDS,
    ENTITY_KINDS, KINDS, LOG_NAMESPACES, MEDIA_TYPE_CODEC, MEDIA_TYPE_VENDOR, MEDIA_TYPE_VERSION,
    NAMESPACES, STATE_KINDS, UTXOS,
};
use dolos_testing::{
    faults::{FaultyStateStore, TestFault},
    toy_domain::{FjallStores, MemoryStores, ToyDomain, ToyStores},
};
use node::{export_to, harness, plan_at_boundary, resolved, stand_at_boundary, Blank};
use serde_json::json;
use stelae::{
    dir::{LayerSpec, Snapshot, SnapshotDir, WrittenLayer, INDEX_FILE, REF_NAME_ANNOTATION},
    frame::{encode, Limits},
    inscription::{link_for, Inscription, LayerDescriptor},
    plan::RestoreProgress,
    profile::MediaType,
    progress::{Event, Observer, Outcome, Progress},
    transport::BlobIndex,
    Chain, Digest, LayerDigests, LayerReader, Profile, SnapshotReader, SnapshotWriter,
};

use watcher::Watcher;

/// Every layer read through a window far below one record and every write
/// batch committed after a single record.
///
/// Both loops the restore owns — the refill inside a layer, and the chunking
/// that bounds a write batch — only run more than once when the data is bigger
/// than the budget. On a fixture that fits in one chunk they would never
/// execute at all, so the budget is shrunk to the fixture rather than the
/// fixture grown to a mainnet epoch.
fn shredded() -> Budget {
    Budget {
        limits: Limits {
            window: 8,
            ..Limits::default()
        },
        commit_records: 1,
        commit_bytes: 1,
    }
}

fn magic_of<B: ToyStores>(domain: &ToyDomain<B>) -> u64 {
    u64::from(domain.genesis().network_magic())
}

fn chain(snapshot: &Snapshot) -> &Chain {
    snapshot
        .chain()
        .expect("a resolved snapshot holds its chain")
}

/// Drop every tag of the layout at `root` and carry `layers` from its blobs
/// into the next seal, so an inscription edited over them seals afresh.
fn retag<'a>(
    root: &std::path::Path,
    layers: impl IntoIterator<Item = &'a LayerDescriptor>,
) -> SnapshotDir {
    let (layout, index) = untag(root);
    carry(&layout, &index, layers);

    layout
}

/// The layout at `root` with its tags dropped and its blobs kept, and where
/// it kept the layers of every sequence it held, tips included.
fn untag(root: &std::path::Path) -> (SnapshotDir, BlobIndex) {
    let root = &node::dolos(root);
    let held = SnapshotDir::open(root).unwrap();
    let mut index = BlobIndex::default();

    for tag in held.tags().unwrap().keys() {
        if !tag.ends_with(stelae::TIP_SUFFIX) {
            index.extend(held.pull(&DolosProfile, tag).unwrap().blob_index().unwrap());
        }
    }

    std::fs::write(
        root.join(INDEX_FILE),
        br#"{"schemaVersion":2,"manifests":[]}"#,
    )
    .unwrap();

    (SnapshotDir::create(root).unwrap(), index)
}

/// Carry `layers`, whose blobs `index` places in `layout`, into its next seal.
fn carry<'a>(
    layout: &SnapshotDir,
    index: &BlobIndex,
    layers: impl IntoIterator<Item = &'a LayerDescriptor>,
) {
    for descriptor in layers {
        let blob = index
            .blob_for(&descriptor.diff_id)
            .expect("a layer of the layout");
        let compressed_size = std::fs::metadata(layout.blob_path(&blob)).unwrap().len();

        let carried = layout
            .adopt_carried(WrittenLayer {
                descriptor: descriptor.clone(),
                digests: LayerDigests {
                    diff_id: descriptor.diff_id,
                    blob_digest: blob,
                    uncompressed_size: descriptor.uncompressed_size,
                    compressed_size,
                },
            })
            .unwrap();

        assert!(carried, "{} is not in the layout", descriptor.kind);
    }
}

/// Export `domain` into a fresh directory and restore it into an empty store
/// set.
fn round_trip<B: ToyStores>(budget: Budget) -> (ToyDomain<B>, Blank<B>, restore::Summary) {
    let domain: ToyDomain<B> = harness();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let blank = Blank::<B>::open();
    let summary = restore_into(temp.path(), magic_of(&domain), &blank, budget).unwrap();

    // The directory is dropped with the tempdir at the end of this function, so
    // nothing below can be reading from it: a restored store set stands on its
    // own.
    (domain, blank, summary)
}

fn restore_into<B: ToyStores>(
    root: &std::path::Path,
    magic: u64,
    blank: &Blank<B>,
    budget: Budget,
) -> Result<restore::Summary, Error> {
    let snapshot = SnapshotDir::open(node::dolos(root))?.resolve_latest(&DolosProfile)?;
    let blocks = beside(root);

    let plan = restore::plan(chain(&snapshot), blocks_chain(&blocks), magic, None)?;
    let index = snapshot.blob_index()?;

    // A directory snapshot stages nothing — its blobs are read where they are —
    // so the only volume this restore has a need on is the destination.
    let estimate = plan.estimate(
        &snapshot,
        &index,
        paired(&blocks),
        &stelae::Resume::none(),
        0,
    )?;
    plan.preflight(root, &estimate, None)?;

    restore::restore(
        &snapshot,
        &index,
        paired(&blocks),
        &plan,
        target(blank),
        budget,
        restore::DEFAULT_READ_AHEAD,
        &mut Checkpoint::none(),
        &Observer::silent(),
    )
}

/// The blocks snapshot of the network root at `root` and its blob index,
/// where the export wrote one.
fn beside(root: &std::path::Path) -> Option<(Snapshot, BlobIndex)> {
    node::resolved_blocks(root).map(|snapshot| {
        let index = snapshot.blob_index().unwrap();

        (snapshot, index)
    })
}

/// Every layer a whole restore of the network root at `root` reads: the
/// snapshot's layer set, then the blocks snapshot's.
fn layers_read_at(root: &std::path::Path) -> Vec<LayerDescriptor> {
    let mut layers: Vec<_> = chain(&resolved(root)).descriptors().cloned().collect();

    if let Some((blocks, _)) = beside(root) {
        layers.extend(chain(&blocks).descriptors().cloned());
    }

    layers
}

/// The chain of what [`beside`] found, as [`restore::plan`] takes it.
fn blocks_chain(blocks: &Option<(Snapshot, BlobIndex)>) -> Option<&Chain> {
    blocks.as_ref().map(|(snapshot, _)| chain(snapshot))
}

/// What [`beside`] found, as [`restore::restore`] reads it.
fn paired(blocks: &Option<(Snapshot, BlobIndex)>) -> Option<restore::Blocks<'_, Snapshot>> {
    blocks
        .as_ref()
        .map(|(snapshot, index)| restore::Blocks { snapshot, index })
}

/// Where a restore writes, for a blank store set.
fn target<B: ToyStores>(blank: &Blank<B>) -> restore::Target<'_, impl ArchiveStore, B::State> {
    restore::Target::new(&blank.archive, blank.state())
}

/// The public assembly path accepts an explicit directory source and target
/// and can run without constructing a terminal observer.
#[test]
fn the_headless_facade_restores_a_directory_without_an_observer() {
    let domain: ToyDomain = harness();
    let source = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    export_to(source.path(), &domain);

    let blank = Blank::<MemoryStores>::open();
    let outcome = restore::execute(
        restore::Input::Directory {
            path: &node::dolos(source.path()),
            blocks: node::blocks(source.path()).as_deref(),
        },
        restore::Restoring {
            network_magic: magic_of(&domain),
            max_history: None,
            storage_path: storage.path(),
            resume: false,
            skip_space_check: false,
            journals: 0,
            read_ahead: None,
            source: None,
        },
        target(&blank),
        None,
    )
    .unwrap();

    assert_eq!(
        outcome.plan.position.point,
        domain.state().read_cursor().unwrap().unwrap()
    );
    assert_eq!(
        blank.state().read_cursor().unwrap(),
        domain.state().read_cursor().unwrap()
    );
    assert_eq!(outcome.summary.layers_skipped, 0);
    assert_eq!(
        outcome.summary.layers_fetched,
        outcome.plan.layers().count()
    );
}

/// The facade charges the journals it is handed to the destination: journals
/// no volume can hold refuse the restore before it writes, and the refusal
/// names them.
#[test]
fn the_headless_facade_charges_the_journals_it_is_given() {
    let domain: ToyDomain = harness();
    let source = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    export_to(source.path(), &domain);

    let journals = u64::MAX / 4;

    let blank = Blank::<MemoryStores>::open();
    let Err(err) = restore::execute(
        restore::Input::Directory {
            path: &node::dolos(source.path()),
            blocks: node::blocks(source.path()).as_deref(),
        },
        restore::Restoring {
            network_magic: magic_of(&domain),
            max_history: None,
            storage_path: storage.path(),
            resume: false,
            skip_space_check: false,
            journals,
            read_ahead: None,
            source: None,
        },
        target(&blank),
        None,
    ) else {
        panic!("the restore passed a preflight its journals cannot fit");
    };

    let Error::NotEnoughSpace(message) = err else {
        panic!("expected a space refusal, got {err:?}");
    };

    assert!(
        message.contains(&format!("journals {journals}")),
        "{message}"
    );
    assert_eq!(blank.state().read_cursor().unwrap(), None);
}

/// A directory snapshot restored into on-disk stores passes the preflight, and
/// what the stores then occupy is within the estimate the preflight compared,
/// journals counted as the stores' own tuning sizes them.
#[test]
fn a_restored_fixture_fits_within_its_estimate() {
    let domain: ToyDomain = harness();
    let source = tempfile::tempdir().unwrap();
    export_to(source.path(), &domain);

    let storage = tempfile::tempdir().unwrap();
    let preset = dolos_fjall::Preset::Standard;
    let journals =
        (preset.state().database.journal_mb + preset.archive().database.journal_mb) << 20;

    let snapshot = resolved(source.path());
    let blocks = beside(source.path());
    let plan = restore::plan(
        chain(&snapshot),
        blocks_chain(&blocks),
        magic_of(&domain),
        None,
    )
    .unwrap();
    let index = snapshot.blob_index().unwrap();
    let estimate = plan
        .estimate(
            &snapshot,
            &index,
            paired(&blocks),
            &stelae::Resume::none(),
            journals,
        )
        .unwrap();

    // Export writes at the profile's level and a directory sizes every blob,
    // so no epoch layer may fall back to its uncompressed size.
    assert!(plan.immutable_layers().next().is_some());
    assert_eq!(estimate.fallback_layers, 0, "{estimate}");

    plan.preflight(storage.path(), &estimate, None).unwrap();

    let stores = FjallStores::open_in(storage.path(), preset).unwrap();

    // The restore persists both stores before it returns.
    restore::restore(
        &snapshot,
        &index,
        paired(&blocks),
        &plan,
        restore::Target::new(stores.archive(), stores.state()),
        default_budget(),
        restore::DEFAULT_READ_AHEAD,
        &mut Checkpoint::none(),
        &Observer::silent(),
    )
    .unwrap();

    let restored = allocated(storage.path());

    assert!(restored > 0);
    assert!(
        restored <= estimate.total(),
        "restored {restored} bytes against an estimate of {estimate}"
    );
}

/// Bytes allocated under `dir`, as `du` counts them where the platform says.
fn allocated(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();

            if metadata.is_dir() {
                allocated(&entry.path())
            } else {
                #[cfg(unix)]
                let bytes = std::os::unix::fs::MetadataExt::blocks(&metadata) * 512;
                #[cfg(not(unix))]
                let bytes = metadata.len();

                bytes
            }
        })
        .sum()
}

// --------------------------------------------------------------------------
// 1. Refusals
// --------------------------------------------------------------------------

/// Done criterion 3, first half.
///
/// The snapshot is preview's; the node claims to be mainnet. Nothing may be
/// written, and "nothing" is checked against the stores rather than inferred
/// from the error.
#[test]
fn a_snapshot_for_another_network_is_refused_before_anything_is_written() {
    let domain: ToyDomain = harness();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let blank = Blank::<MemoryStores>::open();

    let err = restore_into(
        temp.path(),
        dolos_snapshot::MAINNET_MAGIC,
        &blank,
        default_budget(),
    )
    .unwrap_err();

    assert!(
        matches!(
            err,
            Error::NetworkMismatch {
                expected: dolos_snapshot::MAINNET_MAGIC,
                ..
            }
        ),
        "{err:?}"
    );

    assert_untouched(&blank);
}

/// The layer kind a publisher one version ahead of this build would carry.
///
/// Spelled as a `log-{ns}` kind because that is the shape decision 0026 makes
/// additive: a namespace that starts producing logs arrives as a new kind on a
/// new layer, not as a change to an existing one.
const AHEAD_KIND: &str = "log-future";

/// The Dolos profile as a publisher one kind ahead of this build implements it.
///
/// Same profile name and same major version — an additive kind is precisely the
/// change that does not need either to move, which is the claim under test.
struct AheadProfile {
    kinds: Vec<&'static str>,
}

impl AheadProfile {
    fn new() -> Self {
        let mut kinds = KINDS.to_vec();
        kinds.push(AHEAD_KIND);

        Self { kinds }
    }
}

impl Profile for AheadProfile {
    fn name(&self) -> &str {
        DolosProfile.name()
    }

    fn version(&self) -> u64 {
        DolosProfile.version()
    }

    fn kinds(&self) -> &[&str] {
        &self.kinds
    }

    fn layer_media_type(&self, kind: &str) -> Result<String, stelae::Error> {
        match kind {
            AHEAD_KIND => Ok(MediaType {
                vendor: MEDIA_TYPE_VENDOR.to_owned(),
                kind: AHEAD_KIND.to_owned(),
                version: MEDIA_TYPE_VERSION,
                codec: MEDIA_TYPE_CODEC.to_owned(),
            }
            .to_string()),
            known => DolosProfile.layer_media_type(known),
        }
    }

    fn tag_for_sequence(&self, sequence: u64) -> Result<String, stelae::Error> {
        DolosProfile.tag_for_sequence(sequence)
    }

    fn max_record(&self) -> usize {
        DolosProfile.max_record()
    }
}

/// Export `domain` into `root`, then have [`AheadProfile`] add its extra layer
/// and re-seal.
///
/// The layer is written through the ordinary writer and the snapshot re-sealed
/// through the ordinary seal, so what the restore below reads is an artifact a
/// newer publisher could have produced — not an inscription with a descriptor
/// pasted into it, which would say nothing about the layer being real.
fn export_one_kind_ahead<B: ToyStores>(
    root: &std::path::Path,
    domain: &ToyDomain<B>,
    scope: serde_json::Value,
) -> Inscription {
    let mut inscription = export_to(root, domain);

    let snapshot = retag(root, inscription.layers());
    let ahead = AheadProfile::new();

    // Shapes this build has no reader for, which is the situation: an unknown
    // kind's records and header scope are the newer profile's business.
    let header = encode(|e| {
        e.array(2)?.u64(0)?.u64(0)?;
        Ok(())
    })
    .unwrap();

    let record = encode(|e| {
        e.array(2)?
            .u64(0)?
            .str("a log this build has never heard of")?;
        Ok(())
    })
    .unwrap();

    let written = snapshot
        .write_layer(
            &ahead,
            &LayerSpec::new(AHEAD_KIND, header, scope),
            COMPRESSION_LEVEL,
            &[record],
        )
        .unwrap();

    inscription.diff.push(written.descriptor);
    snapshot.seal(&ahead, &inscription).unwrap();

    inscription
}

/// Decision 0026's client rule, end to end: a snapshot carrying a kind this
/// build does not implement restores without it, and reports the skip.
///
/// The alternative it replaces is the one worth naming — before this, an
/// additive kind bricked every deployed reader, which is the blast radius the
/// decision exists to remove.
#[test]
fn an_unknown_layer_kind_is_skipped_and_reported() {
    let domain: ToyDomain = harness();
    let magic = magic_of(&domain);

    let temp = tempfile::tempdir().unwrap();
    let inscription = export_one_kind_ahead(temp.path(), &domain, json!({"epoch": 0}));

    let snapshot = resolved(temp.path());
    let blocks = beside(temp.path());
    let plan = restore::plan(chain(&snapshot), blocks_chain(&blocks), magic, None).unwrap();

    assert_eq!(plan.skipped_unknown.len(), 1);
    assert_eq!(plan.skipped_unknown[0].kind, AHEAD_KIND);
    assert_eq!(plan.skipped_unknown[0].scope, json!({"epoch": 0}));

    // Skipped is about consumption and nothing else. The layer is still in the
    // document, still covered by the digest that is the snapshot's identity, and
    // still a blob on disk — it is simply never read into a store.
    assert!(plan.layers().all(|layer| layer.kind != AHEAD_KIND));
    // The plan holds the blocks snapshot's layers too.
    let blocks_layers = blocks_chain(&blocks).unwrap().descriptors().count();
    assert_eq!(
        inscription.layers().count() + blocks_layers,
        plan.layers().count() + plan.skipped_unknown.len()
    );
    assert_eq!(
        snapshot.blob_index().unwrap().len(),
        inscription.layers().count()
    );

    let blank = Blank::<MemoryStores>::open();
    let summary = restore_into(temp.path(), magic, &blank, default_budget()).unwrap();

    assert_eq!(summary.layers_fetched, plan.layers().count());

    // And the node it lands in is the node the snapshot came from, so what was
    // skipped cost the restore nothing it needed.
    assert_eq!(
        blank.state().read_cursor().unwrap(),
        domain.state().read_cursor().unwrap()
    );
}

/// The one unknown kind a restore refuses. `required: true` is a publisher
/// saying this layer is not optional, so a reader that cannot store it must
/// stop rather than restore a node quietly missing a slice of the chain.
#[test]
fn a_required_unknown_layer_kind_is_refused_before_anything_is_written() {
    let domain: ToyDomain = harness();
    let magic = magic_of(&domain);

    let temp = tempfile::tempdir().unwrap();
    export_one_kind_ahead(temp.path(), &domain, json!({"epoch": 0, "required": true}));

    let blank = Blank::<MemoryStores>::open();
    let err = restore_into(temp.path(), magic, &blank, default_budget()).unwrap_err();

    let Error::RequiredUnknownLayer { kind, scope } = &err else {
        panic!("{err:?}");
    };

    assert_eq!(kind, AHEAD_KIND);
    assert_eq!(scope, &json!({"epoch": 0, "required": true}));

    assert_untouched(&blank);
}

/// Done criterion 3, second half.
///
/// One state layer's blob is removed, so the restore fails partway through the
/// tip — after epochs and other layers have landed. `set_cursor` is the last
/// write a restore makes, so what it leaves behind is a store set with data in
/// it and no cursor, which is what `bootstrap`'s `has_existing_data()` reads.
#[test]
fn a_restore_that_fails_partway_leaves_no_cursor() {
    let domain: ToyDomain = harness();

    let temp = tempfile::tempdir().unwrap();
    let inscription = export_to(temp.path(), &domain);

    // The last state layer, so the failure lands after every other one has
    // committed.
    let last = inscription
        .tip
        .iter()
        .rfind(|layer| is_state_kind(&layer.kind))
        .expect("a snapshot has state layers");

    let snapshot = resolved(temp.path());
    let blob = snapshot
        .blob_index()
        .unwrap()
        .blob_for(&last.diff_id)
        .expect("the shard's blob");

    std::fs::remove_file(
        SnapshotDir::open(node::dolos(temp.path()))
            .unwrap()
            .blob_path(&blob),
    )
    .unwrap();

    let blank = Blank::<MemoryStores>::open();
    let err = restore_into(temp.path(), magic_of(&domain), &blank, default_budget()).unwrap_err();

    assert!(
        matches!(err, Error::Stelae(stelae::Error::LayerNotFound { .. })),
        "{err:?}"
    );

    assert!(
        blank.state().read_cursor().unwrap().is_none(),
        "a failed restore left a cursor behind"
    );

    // And it really did get far enough to write: an assertion about what is
    // *not* there is worth nothing if nothing was ever attempted.
    assert!(
        blank
            .archive
            .get_range(None, None)
            .unwrap()
            .next()
            .is_some(),
        "the restore failed before it wrote anything, so the cursor proves nothing"
    );
}

/// Done criterion 1: the state cursor is the last write of the restore.
///
/// A tag-write failure must commit neither the UTxO batch nor the completion
/// cursor. Resuming replays the state tip and restores the same tags as replay.
#[test]
fn a_restore_interrupted_in_utxo_tags_commits_neither_utxos_nor_cursor_and_resumes() {
    let domain: ToyDomain = harness();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let blank = Blank::<MemoryStores>::open();
    let state = FaultyStateStore::new(blank.state().clone(), TestFault::StateTagsApplyError);

    let snapshot = resolved(temp.path());
    let blocks = beside(temp.path());
    let plan = restore::plan(
        chain(&snapshot),
        blocks_chain(&blocks),
        magic_of(&domain),
        None,
    )
    .unwrap();
    let index = snapshot.blob_index().unwrap();
    let storage = tempfile::tempdir().unwrap();
    let mut checkpoint = Checkpoint::open(
        progress_path_in(storage.path()),
        snapshot.read_inscription().unwrap().digest().unwrap(),
        false,
    )
    .unwrap();

    let err = restore::restore(
        &snapshot,
        &index,
        paired(&blocks),
        &plan,
        restore::Target::new(&blank.archive, &state),
        default_budget(),
        restore::DEFAULT_READ_AHEAD,
        &mut checkpoint,
        &Observer::silent(),
    )
    .unwrap_err();

    assert!(
        matches!(&err, Error::State(dolos_core::StateError::InternalStoreError(reason)) if reason.contains("fault injection")),
        "{err:?}"
    );

    assert!(
        blank.state().read_cursor().unwrap().is_none(),
        "a restore that never finished rebuilding the live-utxo indexes left a cursor behind"
    );

    assert!(
        blank.state().iter_utxos().unwrap().next().is_none(),
        "the UTxO batch committed despite its tag-write failure"
    );

    drop(checkpoint);
    let resumed = restore_checkpointed(
        temp.path(),
        storage.path(),
        magic_of(&domain),
        &blank,
        true,
        None,
    )
    .unwrap();
    assert_eq!(
        resumed.layers_skipped,
        plan.layers()
            .filter(|layer| !is_state_kind(&layer.kind))
            .count()
    );
    assert_stores_match(&blank, &domain);
}

/// Check the projection after every commit, before the completion cursor. A
/// deferred rebuild leaves each committed UTxO temporarily missing its tags.
struct UtxoBatchObserver<S> {
    state: S,
    checked: std::sync::atomic::AtomicUsize,
}

impl<S: StateStore> Progress for UtxoBatchObserver<S> {
    fn on(&self, event: Event<'_>) {
        if !matches!(event, Event::Records(_)) {
            return;
        }

        assert!(self.state.read_cursor().unwrap().is_none());
        // Fully drain the test's small fixture before querying its tags.
        let delta = UtxoSetDelta {
            produced_utxo: utxos_of(&self.state)
                .into_iter()
                .map(|(txo, value)| (txo, std::sync::Arc::new(value)))
                .collect(),
            ..Default::default()
        };
        for (txo, _, tags) in utxo_index_delta_from_utxo_delta(&delta).produced {
            for tag in tags {
                assert!(
                    self.state
                        .utxos_by_tag(tag.dimension, &tag.key)
                        .unwrap()
                        .contains(&txo),
                    "committed UTxO {txo:?} is missing its {} tag",
                    tag.dimension,
                );
                self.checked
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
}

fn utxo_tags_commit_with_each_batch<B: ToyStores>() {
    let domain: ToyDomain<B> = harness();
    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);
    let blank = Blank::<B>::open();
    let watcher = std::sync::Arc::new(UtxoBatchObserver {
        state: blank.state().clone(),
        checked: std::sync::atomic::AtomicUsize::new(0),
    });
    let snapshot = resolved(temp.path());
    let blocks = beside(temp.path());
    let plan = restore::plan(
        chain(&snapshot),
        blocks_chain(&blocks),
        magic_of(&domain),
        None,
    )
    .unwrap();

    let summary = restore::restore(
        &snapshot,
        &snapshot.blob_index().unwrap(),
        paired(&blocks),
        &plan,
        target(&blank),
        shredded(),
        restore::DEFAULT_READ_AHEAD,
        &mut Checkpoint::none(),
        &Observer::new(watcher.clone()),
    )
    .unwrap();

    assert!(
        summary.utxos > 1,
        "the fixture must span multiple UTxO batches"
    );
    assert!(watcher.checked.load(std::sync::atomic::Ordering::Relaxed) > 0);
    assert_stores_match(&blank, &domain);
}

#[test]
fn utxo_tags_are_queryable_after_each_batch_on_memory() {
    utxo_tags_commit_with_each_batch::<MemoryStores>();
}

#[test]
fn utxo_tags_are_queryable_after_each_batch_on_fjall() {
    utxo_tags_commit_with_each_batch::<FjallStores>();
}

/// A node holding the UTxO set without its tags is repaired by the
/// unconditional state-tip replay.
#[test]
fn resume_repairs_utxos_written_without_tags() {
    let domain: ToyDomain<FjallStores> = harness();
    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);
    let blank = Blank::<FjallStores>::open();
    let delta = UtxoSetDelta {
        produced_utxo: utxos_of(domain.state())
            .into_iter()
            .map(|(txo, value)| (txo, std::sync::Arc::new(value)))
            .collect(),
        ..Default::default()
    };
    let writer = blank.state().start_writer().unwrap();
    writer.apply_utxoset(&delta).unwrap();
    writer.commit().unwrap();

    let tags = utxo_index_delta_from_utxo_delta(&delta);
    assert!(!tags.produced.is_empty());
    for (_, _, tags) in &tags.produced {
        for tag in tags {
            assert!(blank
                .state()
                .utxos_by_tag(tag.dimension, &tag.key)
                .unwrap()
                .is_empty());
        }
    }
    assert!(blank.state().read_cursor().unwrap().is_none());

    let storage = tempfile::tempdir().unwrap();
    restore_checkpointed(
        temp.path(),
        storage.path(),
        magic_of(&domain),
        &blank,
        true,
        None,
    )
    .unwrap();
    assert_stores_match(&blank, &domain);
}

fn assert_untouched<B: ToyStores>(blank: &Blank<B>) {
    assert!(blank.state().read_cursor().unwrap().is_none(), "a cursor");
    assert!(
        blank
            .archive
            .get_range(None, None)
            .unwrap()
            .next()
            .is_none(),
        "a block"
    );

    for ns in NAMESPACES {
        if ns == UTXOS {
            continue;
        }

        assert!(
            blank
                .state()
                .iter_entities(ns, dolos_core::KeyRange::all())
                .unwrap()
                .next()
                .is_none(),
            "an entity under {ns}"
        );
    }

    assert!(
        blank.state().iter_utxos().unwrap().next().is_none(),
        "a utxo"
    );
}

// --------------------------------------------------------------------------
// 2. Roundtrip
// --------------------------------------------------------------------------

/// Done criterion 1.
fn roundtrip<B: ToyStores>() {
    let (domain, blank, summary) = round_trip::<B>(shredded());

    assert_stores_match(&blank, &domain);

    // The summary is what an operator reads, so it has to be the truth rather
    // than a count of loop iterations.
    assert_eq!(summary.blocks, blocks_of(domain.archive()).len() as u64);
    assert_eq!(summary.utxos, utxos_of(domain.state()).len() as u64);
    assert!(summary.entities > 0, "the fixture restored no entities");
    assert!(summary.logs > 0, "the fixture restored no logs");
    assert!(
        summary.index_records > 0,
        "the fixture restored no index records"
    );

    // And the restored node publishes the snapshot it was restored from. A restore
    // that landed something merely self-consistent moves this digest.
    let from_original = tempfile::tempdir().unwrap();
    let from_restored = tempfile::tempdir().unwrap();

    let original = export_to(from_original.path(), &domain);

    let restored = {
        let plan = dolos_snapshot::export::plan(
            blank.state(),
            magic_of(&domain),
            dolos_cardano::mutable_slots(&domain.genesis()),
        )
        .unwrap();

        // Into a network root, so the blocks snapshot it names is rebuilt
        // from the restored archive too.
        dolos_snapshot::export::publish(
            from_restored.path(),
            &plan,
            &blank.archive,
            blank.state(),
            &Observer::silent(),
        )
        .unwrap()
    };

    assert_eq!(
        original.digest().unwrap(),
        restored.digest().unwrap(),
        "the restored node does not publish the snapshot it was restored from"
    );
}

#[test]
fn a_restored_node_is_the_node_it_came_from_on_memory() {
    roundtrip::<MemoryStores>();
}

#[test]
fn a_restored_node_is_the_node_it_came_from_on_fjall() {
    roundtrip::<FjallStores>();
}

// --------------------------------------------------------------------------
// The entity index
// --------------------------------------------------------------------------

/// Entries as a seal writes them, straight into `domain`'s archive: both kinds,
/// across the snapshot's complete window and its boundary sliver, in an id
/// order that is not their slot order. Returns them as the index yields them.
fn seed_entity_index<B: ToyStores>(domain: &ToyDomain<B>) -> Vec<EntityRecord> {
    let summary = dolos_cardano::eras::load_chain_summary_from_state(domain.state()).unwrap();
    let sliver = summary.epoch_start(1);

    let (_, asset) = ENTITY_KINDS[0];
    let (_, script) = ENTITY_KINDS[1];

    let mut entries: Vec<EntityRecord> = [
        (asset, 0x02, 100),
        (asset, 0x01, 300),
        (script, 0x08, 200),
        (script, 0x07, sliver),
    ]
    .into_iter()
    .map(|(kind, byte, slot)| EntityRecord::new(kind, &vec![byte; kind.key_len()], slot).unwrap())
    .collect();

    let writer = domain.archive().start_writer().unwrap();

    for entry in &entries {
        writer
            .write_entity(entry.kind, entry.key(), entry.slot)
            .unwrap();
    }

    writer.commit().unwrap();

    entries.sort();
    entries
}

fn entity_index_of<A: ArchiveStore>(store: &A) -> Vec<EntityRecord> {
    store
        .iter_entity_records(&ENTITY_INDEX_KINDS, 0..u64::MAX)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The entity index survives the trip: one layer per kind and window that
/// first saw an entity, written back through `write_entity`, and the restored
/// node publishes the same snapshot.
///
/// An entity layer first appears at the seal of its window, so the snapshot is
/// cut at boundary 3, which on preview's geometry has sealed windows 0 and 1;
/// the one at boundary 1 has sealed neither and lists none.
fn entity_index_round_trip<B: ToyStores>() {
    let domain: ToyDomain<B> = harness();
    let seeded = seed_entity_index(&domain);

    let unsealed = tempfile::tempdir().unwrap();
    let early = export_to(unsealed.path(), &domain);
    assert!(early
        .layers()
        .all(|layer| !layer.kind.starts_with("entity-")));

    stand_at_boundary(&domain, 3);

    let temp = tempfile::tempdir().unwrap();
    let original = export_to(temp.path(), &domain);

    let layers: Vec<(&str, u64)> = original
        .layers()
        .filter(|layer| layer.kind.starts_with("entity-"))
        .map(|layer| (layer.kind.as_str(), layer.scope["epoch"].as_u64().unwrap()))
        .collect();

    assert_eq!(
        layers,
        [
            ("entity-asset", 0),
            ("entity-script", 0),
            ("entity-script", 1)
        ]
    );

    let blank = Blank::<B>::open();
    let summary = restore_into(temp.path(), magic_of(&domain), &blank, shredded()).unwrap();

    assert_eq!(summary.entity_index, seeded.len() as u64);
    assert_eq!(entity_index_of(domain.archive()), seeded);
    assert_eq!(entity_index_of(&blank.archive), seeded);

    let again = tempfile::tempdir().unwrap();
    let republished = {
        let plan = dolos_snapshot::export::plan(
            blank.state(),
            magic_of(&domain),
            dolos_cardano::mutable_slots(&domain.genesis()),
        )
        .unwrap();

        // Into a network root, so the blocks snapshot it names is rebuilt
        // from the restored archive too.
        dolos_snapshot::export::publish(
            again.path(),
            &plan,
            &blank.archive,
            blank.state(),
            &Observer::silent(),
        )
        .unwrap()
    };

    assert_eq!(original.digest().unwrap(), republished.digest().unwrap());
}

#[test]
fn the_entity_index_round_trips_on_memory() {
    entity_index_round_trip::<MemoryStores>();
}

#[test]
fn the_entity_index_round_trips_on_fjall() {
    entity_index_round_trip::<FjallStores>();
}

/// Restore the harness's snapshot with `edit` applied to its inscription, which
/// has to be refused before anything is written, and return the refusal.
fn refuse_edited_snapshot(edit: impl FnOnce(&mut Inscription)) -> Error {
    let domain: ToyDomain = harness();
    let magic = magic_of(&domain);

    let temp = tempfile::tempdir().unwrap();
    let mut inscription = export_to(temp.path(), &domain);

    let layout = retag(temp.path(), inscription.layers());

    edit(&mut inscription);
    layout.seal(&DolosProfile, &inscription).unwrap();

    let blank = Blank::<MemoryStores>::open();
    let err = restore_into(temp.path(), magic, &blank, default_budget()).unwrap_err();

    assert_untouched(&blank);

    err
}

/// A snapshot that does not declare an entity kind this build indexes, or
/// declares one at another id width, is refused before anything is written:
/// the restored node would otherwise take every repeat for a first sighting.
#[test]
fn a_snapshot_without_the_entity_kinds_is_refused_before_anything_is_written() {
    let undeclared = refuse_edited_snapshot(|inscription| {
        inscription
            .parameters
            .as_object_mut()
            .unwrap()
            .remove("entities");
    });

    assert!(
        matches!(undeclared, Error::UndeclaredEntityKind { kind: "asset" }),
        "{undeclared:?}"
    );

    let narrower = refuse_edited_snapshot(|inscription| {
        inscription.parameters["entities"]["script"] = json!(32);
    });

    assert!(
        matches!(
            narrower,
            Error::EntityWidthMismatch {
                kind: "script",
                declared: 32,
                registered: 28,
            }
        ),
        "{narrower:?}"
    );
}

/// The address and account totals of every key the harness's stats name.
fn stats_totals<B: ToyStores>(
    domain: &ToyDomain<B>,
    addresses: &[AddressKey],
    accounts: &[AccountKey],
) -> Vec<AddressStats> {
    let chain = dolos_cardano::eras::load_era_summary::<ToyDomain<B>>(domain.state()).unwrap();
    let epochs = || 0..=2;

    let mut out: Vec<_> = addresses
        .iter()
        .map(|key| stats::address_totals(domain, &chain, epochs(), key).unwrap())
        .collect();

    out.extend(
        accounts
            .iter()
            .map(|key| stats::account_totals(domain, &chain, epochs(), key).unwrap()),
    );

    out
}

/// A restored store answers the totals endpoints as the node it came from,
/// with its stats staged in the state tip and with them sealed into logs.
fn stats_survive_a_restore<B: ToyStores>() {
    for seal in [false, true] {
        let domain: ToyDomain<B> = harness();

        let addresses: Vec<AddressKey> = domain
            .state()
            .iter_entities_typed::<AddressStats>(None)
            .unwrap()
            .map(|row| row.unwrap().0 .1)
            .collect();

        let accounts: Vec<AccountKey> = domain
            .state()
            .iter_entities_typed::<AccountStats>(None)
            .unwrap()
            .map(|row| row.unwrap().0 .1)
            .collect();

        assert!(!accounts.is_empty(), "the fixture moved no staked value");

        let before = stats_totals(&domain, &addresses, &accounts);
        assert!(before.iter().all(|totals| totals.tx_count > 0));

        if seal {
            let chain =
                dolos_cardano::eras::load_era_summary::<ToyDomain<B>>(domain.state()).unwrap();

            dolos_cardano::periods::seal_staged::<ToyDomain<B>>(
                domain.state(),
                domain.archive(),
                &chain,
                &domain.genesis(),
                2,
            )
            .unwrap();

            let staged = domain
                .state()
                .iter_entities_typed::<AddressStats>(None)
                .unwrap()
                .count();
            assert_eq!(staged, 0, "epoch 0 did not seal");

            // the seal's own boundary, the first snapshot that lists its logs
            stand_at_boundary(&domain, 2);
        }

        let temp = tempfile::tempdir().unwrap();
        export_to(temp.path(), &domain);

        let blank = Blank::<B>::open();
        restore_into(temp.path(), magic_of(&domain), &blank, default_budget()).unwrap();

        // a domain over the restored stores; the genesis it applies writes no
        // stats
        let restored = ToyDomain::with_stores(
            domain.genesis(),
            Default::default(),
            None,
            None,
            blank.stores,
        );

        assert_eq!(
            stats_totals(&restored, &addresses, &accounts),
            before,
            "sealed: {seal}"
        );
    }
}

#[test]
fn a_restored_store_answers_the_totals_on_memory() {
    stats_survive_a_restore::<MemoryStores>();
}

#[test]
fn a_restored_store_answers_the_totals_on_fjall() {
    stats_survive_a_restore::<FjallStores>();
}

/// Every segment file under `archive` is nothing but zstd frames for the
/// bundled dictionary, and every body the store answers with is one of them.
fn assert_segments_are_frames<A: ArchiveStore>(archive: &std::path::Path, store: &A) {
    use dolos_fjall::flatfiles::{BUNDLED_DICTIONARY, MAX_BODY_BYTES};

    let dictionary_id = zstd::zstd_safe::get_dict_id_from_dict(BUNDLED_DICTIONARY).unwrap();
    let mut decompressor = zstd::bulk::Decompressor::with_dictionary(BUNDLED_DICTIONARY).unwrap();
    let mut on_disk: Vec<Vec<u8>> = Vec::new();
    let mut files: Vec<_> = std::fs::read_dir(archive)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "segment"))
        .collect();
    files.sort();
    assert!(
        !files.is_empty(),
        "no segment file under {}",
        archive.display()
    );
    for file in files {
        let bytes = std::fs::read(&file).unwrap();
        let mut cursor = 0;
        while cursor < bytes.len() {
            let size = zstd::zstd_safe::find_frame_compressed_size(&bytes[cursor..])
                .unwrap_or_else(|_| panic!("{}: not a frame at {cursor}", file.display()));
            let frame = &bytes[cursor..cursor + size];
            assert_eq!(
                zstd::zstd_safe::get_dict_id_from_frame(frame),
                Some(dictionary_id),
                "{}: frame at {cursor} was not written with the bundled dictionary",
                file.display()
            );
            on_disk.push(decompressor.decompress(frame, MAX_BODY_BYTES).unwrap());
            cursor += size;
        }
    }
    on_disk.sort();
    for (slot, body) in blocks_of(store) {
        assert!(
            on_disk.binary_search(&body).is_ok(),
            "the block at slot {slot} is not a frame on disk"
        );
    }
}

/// A logical snapshot restored into a fresh store lands as frames, in the
/// order and with the hashes it left with, and the restored archive then
/// appends, answers, rolls back and prunes like any other — a duplicate
/// import included.
#[test]
fn a_restored_fjall_archive_is_frames_and_keeps_working() {
    use dolos_core::ArchiveWriter as _;
    use dolos_testing::blocks::make_conway_block_with_prev;
    use pallas::ledger::traverse::MultiEraBlock;

    let (domain, blank, _) = round_trip::<FjallStores>(default_budget());
    let archive_dir = blank.stores.path().join("archive");

    let appends = blank.archive.append_stats();
    assert!(appends.serial_batches > 0, "{appends:?}");
    assert_eq!(appends.parallel_batches, 0, "{appends:?}");

    let restored = blocks_of(&blank.archive);
    assert_eq!(restored, blocks_of(domain.archive()), "order and bodies");
    let hashes = |blocks: &[(u64, Vec<u8>)]| -> Vec<String> {
        blocks
            .iter()
            .map(|(_, b)| MultiEraBlock::decode(b).unwrap().hash().to_string())
            .collect()
    };
    assert_eq!(hashes(&restored), hashes(&blocks_of(domain.archive())));
    assert_segments_are_frames(&archive_dir, &blank.archive);

    // Append past the restored tip.
    let (tip_slot, tip_body) = restored.last().cloned().unwrap();
    let tip = MultiEraBlock::decode(&tip_body).unwrap();
    let next = make_conway_block_with_prev(tip_slot + 20, Some(tip.hash()), tip.number() + 1);
    let writer = blank.archive.start_writer().unwrap();
    writer.apply(&next.0, &next.1).unwrap();
    writer.commit().unwrap();
    assert_eq!(
        blank.archive.get_tip().unwrap().map(|(s, _)| s),
        Some(tip_slot + 20)
    );
    let after = blank.archive.append_stats();
    assert_eq!(
        (after.serial_batches, after.parallel_batches),
        (appends.serial_batches + 1, appends.parallel_batches),
        "an ordinary append after the restore is serial"
    );
    assert_eq!(
        blank
            .archive
            .get_block_by_slot(&(tip_slot + 20))
            .unwrap()
            .as_deref(),
        Some(next.1.as_ref().as_slice())
    );
    let mut appended = restored.clone();
    appended.push((tip_slot + 20, next.1.as_ref().clone()));
    assert_eq!(blocks_of(&blank.archive), appended);
    assert_segments_are_frames(&archive_dir, &blank.archive);

    // A block imported again (a resumed restore rewriting a layer) keeps
    // its original frame: the store answers the same, and only dead space
    // grows.
    let segment_bytes = || -> u64 {
        std::fs::read_dir(&archive_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "segment"))
            .map(|e| e.metadata().unwrap().len())
            .sum()
    };
    let before = segment_bytes();
    let (again_slot, again_body) = restored[restored.len() / 2].clone();
    let again_point = ChainPoint::Specific(
        again_slot,
        MultiEraBlock::decode(&again_body).unwrap().hash(),
    );
    let writer = blank.archive.start_writer().unwrap();
    writer
        .apply(&again_point, &std::sync::Arc::new(again_body))
        .unwrap();
    writer.commit().unwrap();
    assert_eq!(
        blocks_of(&blank.archive),
        appended,
        "a duplicate changes no answer"
    );
    assert!(
        segment_bytes() > before,
        "the duplicate frame is dead space"
    );

    // Roll the appended block back.
    let writer = blank.archive.start_writer().unwrap();
    writer.undo(&next.0).unwrap();
    writer.commit().unwrap();
    assert_eq!(
        blocks_of(&blank.archive),
        restored,
        "the rollback restores the history"
    );
    assert_eq!(
        blank.archive.get_tip().unwrap().map(|(s, _)| s),
        Some(tip_slot)
    );
    assert_segments_are_frames(&archive_dir, &blank.archive);

    // Prune to the last slot only: whatever the fixture spans, what remains
    // is a suffix of the history and still frames.
    blank.archive.prune_history(1, None, None).unwrap();
    let pruned = blocks_of(&blank.archive);
    assert!(!pruned.is_empty());
    assert!(restored.ends_with(&pruned), "pruning keeps a suffix");
    assert_segments_are_frames(&archive_dir, &blank.archive);
}

#[test]
fn large_snapshot_block_chunks_use_automatic_parallel_encoding() {
    use dolos_core::ImportExt;
    use dolos_testing::synthetic::{build_synthetic_blocks, SyntheticBlockConfig};
    let (blocks, _, config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 8,
        slot: 100,
        metadata_value: "payload".repeat(32 << 10),
        ..Default::default()
    });
    let domain: ToyDomain<FjallStores> = ToyDomain::with_backend(
        std::sync::Arc::new(dolos_cardano::include::preview::load()),
        config,
        None,
        None,
    );
    domain.import_blocks(blocks).unwrap();
    stand_at_boundary(&domain, 1);
    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);
    let blank = Blank::<FjallStores>::open();
    restore_into(temp.path(), magic_of(&domain), &blank, default_budget()).unwrap();
    assert_eq!(blocks_of(&blank.archive), blocks_of(domain.archive()));
    let stats = blank.archive.append_stats();
    assert_eq!(
        stats.parallel_batches > 0,
        domain.archive().append_stats().parallel_batches > 0
    );
}

// --------------------------------------------------------------------------
// 3. Cross-check
// --------------------------------------------------------------------------

/// Done criterion 2.
///
/// The comparison is against a node built by `ImportExt::import_blocks` over
/// the same blocks and seeded the same way — [`harness`] itself, run a second
/// time — which has never seen the snapshot. The roundtrip above compares a
/// restore against the export it came from and so cannot tell a faithful
/// restore from one that reproduced the export's own mistake; this can.
fn cross_check<B: ToyStores>() {
    let (_, blank, _) = round_trip::<B>(default_budget());
    let replayed: ToyDomain<B> = harness();

    assert_stores_match(&blank, &replayed);
}

#[test]
fn a_restored_node_matches_a_replayed_one_on_memory() {
    cross_check::<MemoryStores>();
}

#[test]
fn a_restored_node_matches_a_replayed_one_on_fjall() {
    cross_check::<FjallStores>();
}

// --------------------------------------------------------------------------
// The comparison
// --------------------------------------------------------------------------

fn assert_stores_match<B: ToyStores>(restored: &Blank<B>, original: &ToyDomain<B>) {
    assert_state_matches(restored.state(), original.state());
    assert_archive_matches(&restored.archive, original.archive());
    assert_indexes_match(&restored.archive, original.archive());
    assert_utxo_tags_match(restored.state(), original.state());
}

fn assert_state_matches<S: StateStore>(restored: &S, original: &S) {
    assert_eq!(
        restored.read_cursor().unwrap(),
        original.read_cursor().unwrap(),
        "cursor"
    );

    assert!(
        matches!(
            restored.read_cursor().unwrap(),
            Some(ChainPoint::Specific(..))
        ),
        "a restored cursor has to be anchored, or the WAL cannot be reseeded from it"
    );

    let mut any = false;

    for ns in NAMESPACES {
        if ns == UTXOS {
            continue;
        }

        let left = entities_of(restored, ns);
        let right = entities_of(original, ns);

        any |= !right.is_empty();

        assert_eq!(left, right, "entities under {ns}");
    }

    assert!(any, "the fixture has no entities, so this proves nothing");

    let utxos = utxos_of(original);
    assert!(!utxos.is_empty(), "the fixture has no utxos");
    assert!(
        utxos.values().any(|value| value.position().is_some()),
        "no fixture utxo has a creation position, so its trip proves nothing"
    );
    // the values compare whole: the creation position rides the record
    assert_eq!(utxos_of(restored), utxos, "the utxo set");
}

fn assert_archive_matches<A: ArchiveStore>(restored: &A, original: &A) {
    let blocks = blocks_of(original);
    assert!(!blocks.is_empty(), "the fixture archived no blocks");
    assert_eq!(blocks_of(restored), blocks, "blocks");

    let mut any = false;

    for ns in LOG_NAMESPACES {
        let left = logs_of(restored, ns);
        let right = logs_of(original, ns);

        any |= !right.is_empty();

        assert_eq!(left, right, "logs under {ns}");
    }

    assert!(any, "the fixture wrote no logs, so this proves nothing");
}

/// The index half of the archive: the records the `indexes` layers carry.
fn assert_indexes_match<A: ArchiveStore>(restored: &A, original: &A) {
    let tags = tags_of(original);
    assert!(!tags.is_empty(), "the fixture produced no archive tags");
    assert_eq!(tags_of(restored), tags, "archive tags");

    let exact = exact_of(original);
    assert!(!exact.is_empty(), "the fixture produced no exact records");
    assert_eq!(exact_of(restored), exact, "exact records");
}

/// The live-UTxO tags, which the layers deliberately do not carry.
///
/// This is the point. `utxo::*` tags are never shipped — ADR-004's Amendment
/// 2 — so they exist in a restored node only because the restore rebuilt
/// them, and only a query proves it did. The ordered reads compare too: the
/// rebuilt keys carry the creation positions the sync wrote.
fn assert_utxo_tags_match<S: StateStore>(restored: &S, original: &S) {
    // Every dimension the ledger tagged the restored UTxO set under, asked of
    // both stores.
    let delta = UtxoSetDelta {
        produced_utxo: utxos_of(original)
            .into_iter()
            .map(|(txo, value)| (txo, std::sync::Arc::new(value)))
            .collect(),
        ..Default::default()
    };

    let rebuilt = utxo_index_delta_from_utxo_delta(&delta);
    let mut asked = 0usize;

    for (txo, _, tags) in &rebuilt.produced {
        for tag in tags {
            let left: UtxoSet = restored.utxos_by_tag(tag.dimension, &tag.key).unwrap();
            let right: UtxoSet = original.utxos_by_tag(tag.dimension, &tag.key).unwrap();

            assert!(
                left.contains(txo),
                "the rebuilt index lost {txo:?} under {}",
                tag.dimension
            );
            assert_eq!(left, right, "utxos under {}", tag.dimension);

            for order in [TagOrder::Asc, TagOrder::Desc] {
                let page = |store: &S| {
                    store
                        .utxos_by_tag_page(
                            tag.dimension,
                            &tag.key,
                            order,
                            TagStart::Skip(0),
                            usize::MAX,
                        )
                        .unwrap()
                };

                assert_eq!(
                    page(restored),
                    page(original),
                    "{order:?} order under {}",
                    tag.dimension
                );
            }

            asked += 1;
        }
    }

    assert!(
        asked > 0,
        "the fixture's utxos carry no tags, so the rebuild proves nothing"
    );
}

fn entities_of<S: StateStore>(store: &S, ns: &'static str) -> Vec<(EntityKey, Vec<u8>)> {
    store
        .iter_entities(ns, dolos_core::KeyRange::all())
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn utxos_of<S: StateStore>(store: &S) -> std::collections::BTreeMap<TxoRef, UtxoValue> {
    store.iter_utxos().unwrap().map(Result::unwrap).collect()
}

fn blocks_of<A: ArchiveStore>(store: &A) -> Vec<(u64, Vec<u8>)> {
    store.get_range(None, None).unwrap().collect()
}

fn logs_of<A: ArchiveStore>(store: &A, ns: &'static str) -> Vec<(LogKey, Vec<u8>)> {
    store
        .iter_logs(ns, dolos_core::KeyRange::all())
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn tags_of<A: ArchiveStore>(store: &A) -> Vec<TagRecord> {
    let mut found: Vec<TagRecord> = store
        .iter_archive_tags(&archive_dimensions::ALL, 0..u64::MAX)
        .unwrap()
        .map(Result::unwrap)
        .collect();

    found.sort();
    found
}

fn exact_of<A: ArchiveStore>(store: &A) -> Vec<ExactRecord> {
    let mut found: Vec<ExactRecord> = store
        .iter_exact_records(0..u64::MAX)
        .unwrap()
        .map(Result::unwrap)
        .collect();

    found.sort_by_key(|record| (record.kind, record.key().to_vec()));
    found
}

// --------------------------------------------------------------------------
// The chain
// --------------------------------------------------------------------------

/// Publish `domain` into the layout at `root` on each of `boundaries`, each
/// snapshot chained onto the one before.
fn publish_chain<B: ToyStores>(
    root: &std::path::Path,
    domain: &ToyDomain<B>,
    boundaries: impl IntoIterator<Item = u64>,
) -> Vec<Inscription> {
    boundaries
        .into_iter()
        .map(|epoch| {
            let plan = plan_at_boundary(domain, epoch);

            dolos_snapshot::export::publish(
                root,
                &plan,
                domain.archive(),
                domain.state(),
                &Observer::silent(),
            )
            .unwrap()
        })
        .collect()
}

/// Layers by kind and scope, with the bytes each names.
fn by_scope<'a>(
    layers: impl IntoIterator<Item = &'a LayerDescriptor>,
) -> std::collections::BTreeMap<(String, String), Digest> {
    layers
        .into_iter()
        .map(|layer| ((layer.kind.clone(), layer.scope.to_string()), layer.diff_id))
        .collect()
}

/// Three snapshots chained in one layout restore the union of their layers:
/// every diff up to the head, then the head's tip. That is what a lineage
/// starting at the head lists, and the node they were published from.
fn a_chain_restores_its_layer_set<B: ToyStores>() {
    let domain: ToyDomain<B> = harness();
    let magic = magic_of(&domain);

    let chained = tempfile::tempdir().unwrap();
    let snapshots = publish_chain(chained.path(), &domain, 1..=3);

    assert_eq!(snapshots[0].previous, None);

    for (at, snapshot) in snapshots.iter().enumerate().skip(1) {
        assert_eq!(
            snapshot.previous,
            link_for(Some(&snapshots[at - 1]), snapshot.sequence).unwrap()
        );
    }

    let head = resolved(chained.path());
    assert_eq!(chain(&head).inscriptions(), &snapshots[..]);

    let alone = tempfile::tempdir().unwrap();
    let whole = export_to(alone.path(), &domain);

    assert_eq!((whole.sequence, whole.previous), (3, None));
    assert_eq!(
        by_scope(chain(&head).descriptors()),
        by_scope(whole.layers())
    );
    assert!(
        snapshots[2].layers().count() < whole.layers().count(),
        "the head lists only its own layers"
    );

    // The blocks lineage beside it holds the same closed epochs' layers as
    // the one a single export wrote, one snapshot per boundary.
    let blocks_layers = |root: &std::path::Path| -> Vec<LayerDescriptor> {
        let blocks = node::resolved_blocks(root).unwrap();

        chain(&blocks).descriptors().cloned().collect()
    };
    let chained_blocks = node::resolved_blocks(chained.path()).unwrap();

    assert_eq!(chain(&chained_blocks).inscriptions().len(), 3);
    assert_eq!(blocks_layers(chained.path()), blocks_layers(alone.path()));
    assert_eq!(blocks_layers(chained.path()).len(), 3);

    let blank = Blank::<B>::open();
    let summary = restore_into(chained.path(), magic, &blank, shredded()).unwrap();

    assert_eq!(summary.layers_fetched, whole.layers().count() + 3);
    assert_stores_match(&blank, &domain);
}

#[test]
fn a_chain_restores_its_layer_set_on_memory() {
    a_chain_restores_its_layer_set::<MemoryStores>();
}

#[test]
fn a_chain_restores_its_layer_set_on_fjall() {
    a_chain_restores_its_layer_set::<FjallStores>();
}

/// A two-snapshot lineage sealed again with `ns` left out of the
/// `parameters.schemas` of the first snapshot, of the head, or of neither.
fn lineage_without(ns: &str, first: bool, head: bool) -> tempfile::TempDir {
    let domain: ToyDomain = harness();
    let temp = tempfile::tempdir().unwrap();
    let mut snapshots = publish_chain(temp.path(), &domain, 1..=2);

    let (layout, index) = untag(temp.path());

    for (at, without) in [first, head].into_iter().enumerate() {
        if without {
            snapshots[at].parameters["schemas"]
                .as_object_mut()
                .unwrap()
                .remove(ns);
        }

        if at > 0 {
            let link = link_for(Some(&snapshots[at - 1]), snapshots[at].sequence).unwrap();
            snapshots[at].previous = link;
        }

        carry(&layout, &index, snapshots[at].layers());
        layout.seal(&DolosProfile, &snapshots[at]).unwrap();
    }

    temp
}

/// The head's map speaks for the snapshot, and each earlier one only for its
/// own layers: a lineage continues across a namespace added partway, and a
/// head that does not declare one is refused whatever came before it.
#[test]
fn a_lineage_continues_across_an_added_namespace() {
    let magic = magic_of(&harness::<MemoryStores>());
    let ns = NAMESPACES[0];

    let added = lineage_without(ns, true, false);
    let blank = Blank::<MemoryStores>::open();

    restore_into(added.path(), magic, &blank, default_budget()).unwrap();
    assert!(blank.state().read_cursor().unwrap().is_some());

    let dropped = lineage_without(ns, false, true);
    let blank = Blank::<MemoryStores>::open();

    let err = restore_into(dropped.path(), magic, &blank, default_budget()).unwrap_err();

    assert!(
        matches!(err, Error::RetiredNamespace { namespace } if namespace == ns),
        "{err:?}"
    );
    assert_untouched(&blank);
}

/// A snapshot whose tip manifest is gone is refused with its own error, before
/// anything is written: its diff is still published, so it is not absent.
#[test]
fn a_snapshot_whose_tip_is_gone_is_refused() {
    let domain: ToyDomain = harness();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let path = node::dolos(temp.path()).join(INDEX_FILE);
    let mut index: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();

    let manifests = index["manifests"].as_array_mut().unwrap();
    let tagged = manifests.len();
    manifests.retain(|entry| entry["annotations"][REF_NAME_ANNOTATION] != "epoch-1.tip");
    assert_eq!(manifests.len(), tagged - 1, "the fixture has no tip tag");

    std::fs::write(&path, serde_json::to_vec(&index).unwrap()).unwrap();

    let storage = tempfile::tempdir().unwrap();
    let blank = Blank::<MemoryStores>::open();

    let err = restore::execute(
        restore::Input::Directory {
            path: &node::dolos(temp.path()),
            blocks: node::blocks(temp.path()).as_deref(),
        },
        restore::Restoring {
            network_magic: magic_of(&domain),
            max_history: None,
            storage_path: storage.path(),
            resume: false,
            skip_space_check: false,
            journals: 0,
            read_ahead: None,
            source: None,
        },
        target(&blank),
        None,
    )
    .unwrap_err();

    assert!(
        matches!(&err, Error::TipGone { sequence: 1, tag } if tag == "epoch-1.tip"),
        "{err:?}"
    );
    assert_untouched(&blank);
}

// --------------------------------------------------------------------------
// 4. Resume
// --------------------------------------------------------------------------

/// A reader that stops at a layer the test chose.
///
/// The deterministic half of the kill-and-resume property. Every call is
/// delegated except [`SnapshotReader::stream_layer`], which refuses the moment
/// it is asked for `stop_at` — so an interrupted restore has committed exactly
/// the layers ahead of that one in the driver's order, and nothing of it.
///
/// Refusing at `stream_layer` rather than partway through the records is the
/// stronger placement, not the weaker one: it means the layer being interrupted
/// contributed *nothing*, so anything the resume gets wrong about it shows up
/// as a difference in the stores rather than being masked by a partial write
/// that happened to be enough.
struct Interrupted<'a> {
    inner: &'a Snapshot,
    stop_at: Digest,
}

impl SnapshotReader for Interrupted<'_> {
    type Blob = std::fs::File;

    fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
        self.inner.read_inscription()
    }

    fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
        self.inner.blob_index()
    }

    fn compressed_size(
        &self,
        index: &BlobIndex,
        descriptor: &LayerDescriptor,
    ) -> Result<Option<u64>, stelae::Error> {
        self.inner.compressed_size(index, descriptor)
    }

    fn stream_layer(
        &self,
        index: &BlobIndex,
        profile: &dyn Profile,
        descriptor: &LayerDescriptor,
        limits: Limits,
    ) -> Result<LayerReader<Self::Blob>, stelae::Error> {
        if descriptor.diff_id == self.stop_at {
            return Err(stelae::Error::Io(std::io::Error::other(
                "the machine went away",
            )));
        }

        self.inner.stream_layer(index, profile, descriptor, limits)
    }
}

/// Restore into `blank`, checkpointing into `storage`, optionally stopping at a
/// chosen layer.
fn restore_checkpointed<B: ToyStores>(
    root: &std::path::Path,
    storage: &std::path::Path,
    magic: u64,
    blank: &Blank<B>,
    resume: bool,
    stop_at: Option<Digest>,
) -> Result<restore::Summary, Error> {
    restore_watched(
        root,
        storage,
        magic,
        blank,
        resume,
        stop_at,
        &Observer::silent(),
    )
}

/// The same restore, with somebody listening.
///
/// Separate so every suite above stays exactly as it was: an observer is meant
/// to change nothing but what is said, and the tests that prove a restore
/// correct should not be the ones that prove it talks.
#[allow(clippy::too_many_arguments)]
fn restore_watched<B: ToyStores>(
    root: &std::path::Path,
    storage: &std::path::Path,
    magic: u64,
    blank: &Blank<B>,
    resume: bool,
    stop_at: Option<Digest>,
    observer: &Observer,
) -> Result<restore::Summary, Error> {
    let snapshot = SnapshotDir::open(node::dolos(root))?.resolve_latest(&DolosProfile)?;
    let blocks = beside(root);
    let identity = chain(&snapshot).identity();

    let plan = restore::plan(chain(&snapshot), blocks_chain(&blocks), magic, None)?;
    let index = snapshot.blob_index()?;

    let mut checkpoint = Checkpoint::open(progress_path_in(storage), identity, resume)?;

    // Both repositories stop at the same layer: a blocks layer's `diffId` is
    // never a snapshot layer's.
    let interrupted = stop_at.map(|stop_at| {
        let blocks = blocks.as_ref().map(|(snapshot, index)| {
            let reader = Interrupted {
                inner: snapshot,
                stop_at,
            };

            (reader, index)
        });

        (
            Interrupted {
                inner: &snapshot,
                stop_at,
            },
            blocks,
        )
    });

    match &interrupted {
        Some((snapshot, blocks)) => restore::restore(
            snapshot,
            &index,
            blocks
                .as_ref()
                .map(|(snapshot, index)| restore::Blocks { snapshot, index }),
            &plan,
            target(blank),
            default_budget(),
            restore::DEFAULT_READ_AHEAD,
            &mut checkpoint,
            observer,
        ),
        None => restore::restore(
            &snapshot,
            &index,
            paired(&blocks),
            &plan,
            target(blank),
            default_budget(),
            restore::DEFAULT_READ_AHEAD,
            &mut checkpoint,
            observer,
        ),
    }
}

/// An interrupted low-level read can be resumed through the public assembly
/// facade, proving the facade honors the same checkpoint contract.
#[test]
fn the_headless_facade_resumes_an_interrupted_directory_restore() {
    let domain: ToyDomain = harness();
    let magic = magic_of(&domain);
    let snapshot = tempfile::tempdir().unwrap();
    export_to(snapshot.path(), &domain);

    let (epoch_layers, _) = layers_in_driver_order(snapshot.path(), magic);
    let storage = tempfile::tempdir().unwrap();
    let blank = Blank::<MemoryStores>::open();

    restore_checkpointed(
        snapshot.path(),
        storage.path(),
        magic,
        &blank,
        false,
        Some(epoch_layers[1]),
    )
    .unwrap_err();

    let resumed = restore::execute(
        restore::Input::Directory {
            path: &node::dolos(snapshot.path()),
            blocks: node::blocks(snapshot.path()).as_deref(),
        },
        restore::Restoring {
            network_magic: magic,
            max_history: None,
            storage_path: storage.path(),
            resume: true,
            skip_space_check: false,
            journals: 0,
            read_ahead: None,
            source: None,
        },
        target(&blank),
        None,
    )
    .unwrap();

    assert_eq!(resumed.summary.layers_skipped, 1);
    assert_eq!(
        blank.state().read_cursor().unwrap(),
        domain.state().read_cursor().unwrap()
    );
}

/// Done criterion 2: killed mid-way, resumed, and the same node — having
/// refetched only what it had not finished.
///
/// The interruption is at the *second epoch layer the driver reaches*, taken
/// from the plan rather than from the inscription: the document's layer order
/// is the export's and the driver's is epoch-by-epoch, kind-by-kind, and only
/// the second one says what has committed by the time a given layer is asked
/// for.
///
/// Both numbers come from the driver's own counters rather than from the stores
/// afterwards, which is what the criterion asks for: "counted, not asserted".
fn kill_and_resume<B: ToyStores>() {
    let domain: ToyDomain<B> = harness();
    let magic = magic_of(&domain);

    let snapshot = tempfile::tempdir().unwrap();
    let inscription = export_to(snapshot.path(), &domain);

    let (epoch_layers, _) = layers_in_driver_order(snapshot.path(), magic);
    assert!(
        epoch_layers.len() >= 2,
        "the fixture needs at least two epoch layers to interrupt between"
    );

    let storage = tempfile::tempdir().unwrap();
    let blank = Blank::<B>::open();

    // The interruption. The first epoch layer commits; the second refuses.
    let err = restore_checkpointed(
        snapshot.path(),
        storage.path(),
        magic,
        &blank,
        false,
        Some(epoch_layers[1]),
    )
    .unwrap_err();

    assert!(
        matches!(err, Error::Stelae(stelae::Error::Io(_))),
        "{err:?}"
    );

    // What the killed run left behind: a progress file naming exactly the
    // layers that committed, and no cursor.
    let progress = RestoreProgress::load(&progress_path_in(storage.path()))
        .unwrap()
        .expect("a killed restore left no progress file");

    assert_eq!(
        progress.completed,
        [epoch_layers[0]].into_iter().collect(),
        "exactly the one epoch layer that committed before the interruption"
    );
    assert_eq!(progress.inscription_digest, inscription.digest().unwrap());

    assert!(
        blank.state().read_cursor().unwrap().is_none(),
        "an interrupted restore left a cursor behind"
    );

    // The resume.
    let resumed =
        restore_checkpointed(snapshot.path(), storage.path(), magic, &blank, true, None).unwrap();

    assert_eq!(
        resumed.layers_skipped, 1,
        "the resume refetched a layer the first attempt had already committed"
    );
    assert_eq!(
        resumed.layers_fetched,
        layers_read_at(snapshot.path()).len() - 1,
        "and refetched everything else, the state tip included"
    );

    // The progress file is gone: the restore finished.
    assert_eq!(
        RestoreProgress::load(&progress_path_in(storage.path())).unwrap(),
        None,
        "a finished restore left its progress file behind"
    );

    // And the node is the one an uninterrupted restore would have produced.
    assert_stores_match(&blank, &domain);
}

/// Retained state dumps as earlier publishers wrote them beside the tip: the
/// tip's own blobs under a second descriptor whose scope names an epoch, the
/// snapshot's own for a dump cut at that publish, or a past one.
///
/// `published_order` lists each kind's dumps, by ascending epoch, before its
/// tip, as earlier publishers did; otherwise they follow every other layer.
fn add_dump_descriptors(
    root: &std::path::Path,
    inscription: &mut Inscription,
    published_order: bool,
) {
    let mut epochs = vec![inscription.sequence.saturating_sub(1), inscription.sequence];
    epochs.dedup();

    let dumps_of = |kind: &str| -> Vec<LayerDescriptor> {
        epochs
            .iter()
            .flat_map(|epoch| {
                inscription
                    .tip
                    .iter()
                    .filter(move |layer| layer.kind == kind)
                    .map(move |layer| {
                        let mut dump = layer.clone();
                        dump.scope = json!({"epoch": epoch, "shard": layer.scope["shard"]});
                        dump
                    })
            })
            .collect()
    };

    let mut layers = Vec::new();
    let mut trailing = Vec::new();
    let mut seen = std::collections::BTreeSet::new();

    for layer in &inscription.tip {
        if state_ns_for(&layer.kind).is_some() && seen.insert(layer.kind.clone()) {
            match published_order {
                true => layers.extend(dumps_of(&layer.kind)),
                false => trailing.extend(dumps_of(&layer.kind)),
            }
        }

        layers.push(layer.clone());
    }

    layers.extend(trailing);

    let layout = retag(root, inscription.diff.iter().chain(&layers));

    inscription.tip = layers;
    layout.seal(&DolosProfile, inscription).unwrap();
}

/// A snapshot that carries dump descriptors restores its tip and ignores them:
/// same layers read, same bytes planned, same node as the snapshot without
/// them.
#[test]
fn a_snapshot_with_dump_descriptors_restores_the_tip_and_ignores_them() {
    restores_like_the_plain_snapshot(false);
}

/// The same, with the dumps where earlier publishers listed them: before the
/// tip shards they share a shard number with.
#[test]
fn a_snapshot_with_dumps_in_the_published_order_restores_the_tip_and_ignores_them() {
    restores_like_the_plain_snapshot(true);
}

fn restores_like_the_plain_snapshot(published_order: bool) {
    let domain: ToyDomain<MemoryStores> = harness();
    let magic = magic_of(&domain);

    let plain_root = tempfile::tempdir().unwrap();
    let dumped_root = tempfile::tempdir().unwrap();

    export_to(plain_root.path(), &domain);
    let mut dumped = export_to(dumped_root.path(), &domain);
    let plain_count = dumped.layers().count();

    add_dump_descriptors(dumped_root.path(), &mut dumped, published_order);
    assert!(dumped.layers().count() > plain_count, "no dump was added");

    let plan_of = |root: &std::path::Path| {
        let blocks = beside(root);

        restore::plan(chain(&resolved(root)), blocks_chain(&blocks), magic, None).unwrap()
    };
    let (plain_plan, dumped_plan) = (plan_of(plain_root.path()), plan_of(dumped_root.path()));

    assert_eq!(dumped_plan.layers().count(), plain_plan.layers().count());
    assert_eq!(dumped_plan.tip_layers().count(), state_layer_count());
    assert_eq!(
        dumped_plan.uncompressed_size(),
        plain_plan.uncompressed_size(),
        "a dump was counted against the disk a restore needs",
    );

    for layer in dumped_plan.layers() {
        assert!(layer.scope.get("epoch").is_none() || state_ns_for(&layer.kind).is_none());
    }

    let plain_blank = Blank::<MemoryStores>::open();
    let dumped_blank = Blank::<MemoryStores>::open();

    let from_plain =
        restore_into(plain_root.path(), magic, &plain_blank, default_budget()).unwrap();
    let from_dumped =
        restore_into(dumped_root.path(), magic, &dumped_blank, default_budget()).unwrap();

    assert_eq!(from_plain, from_dumped);
    assert_state_matches(dumped_blank.state(), plain_blank.state());
    assert_archive_matches(&dumped_blank.archive, &plain_blank.archive);
}

#[test]
fn a_killed_restore_resumes_into_the_same_node_on_memory() {
    kill_and_resume::<MemoryStores>();
}

#[test]
fn a_killed_restore_resumes_into_the_same_node_on_fjall() {
    kill_and_resume::<FjallStores>();
}

/// Done criteria 3 and 4, which are one scenario asked two ways.
///
/// A node carrying a progress file from an earlier snapshot restores a *newer*
/// one. The epoch layers it already has are kept — that is the resume rule, and
/// it holds because a `diffId` names bytes and an epoch's window has closed —
/// and the state tip is redone, because the tip is what a new snapshot changes.
///
/// The harness ledger is one epoch, so "a newer inscription" is built the way
/// `node::Node` builds its second publish: the same stores, published on the
/// epoch-1 boundary and again once they stand on the epoch-2 one.
///
/// That geometry is what makes the assertions mean anything. Epoch 0's layers
/// are byte-identical across the two snapshots, because its window closed and a
/// closed window cannot be published differently. Epoch 1's are not — the
/// first snapshot carries its boundary sliver, the second the whole epoch — and
/// neither are the state shards, because a shard's header record names the
/// epoch it is the tip of. So the resume has genuinely different bytes on both
/// sides of the rule: layers it may skip, and layers it must not.
#[test]
fn a_newer_inscription_keeps_the_epoch_layers_and_redoes_the_tip() {
    let domain: ToyDomain = harness();
    let magic = magic_of(&domain);

    let older = tempfile::tempdir().unwrap();
    let newer = tempfile::tempdir().unwrap();

    let first = export_to(older.path(), &domain);
    stand_at_boundary(&domain, 2);
    let second = export_to(newer.path(), &domain);

    // Two snapshots, not one. The whole test is about a `diffId` recorded under
    // the first staying true under the second, and that says nothing unless
    // the second is a different document.
    assert_ne!(first.digest().unwrap(), second.digest().unwrap());
    assert_eq!(first.sequence, 1, "the cursor stands in epoch 1");
    assert_eq!(second.sequence, 2, "and then in epoch 2");

    // And the two sides of the rule, as bytes. Epoch 0's layers carry forward;
    // every state layer is new.
    // A set: the first snapshot lists window 0's account rows in its tip, and
    // the second, which starts its lineage, in its diff.
    // Both restores read epoch 0's blocks from their blocks snapshots.
    let epoch_zero = |root: &std::path::Path| -> std::collections::BTreeSet<Digest> {
        layers_read_at(root)
            .iter()
            .filter(|l| !is_state_kind(&l.kind) && l.scope["epoch"] == 0)
            .map(|l| l.diff_id)
            .collect()
    };

    assert_eq!(
        epoch_zero(older.path()),
        epoch_zero(newer.path()),
        "epoch 0's window closed, so its layers cannot differ"
    );

    assert!(
        state_diff_ids(&first)
            .iter()
            .all(|layer| !state_diff_ids(&second).contains(layer)),
        "a state layer names the epoch it is the tip of, so none can be shared"
    );

    let storage = tempfile::tempdir().unwrap();
    let blank = Blank::<MemoryStores>::open();

    // The node is pre-seeded by an actual interrupted restore of the older
    // snapshot, stopped at its first state layer, rather than by a hand-written
    // progress file. That matters: a hand-written one would claim layers whose
    // records were never committed, and the store comparison at the end would
    // then be checking that a resume skipped work nobody had done.
    let (_, tip_layers) = layers_in_driver_order(older.path(), magic);

    let err = restore_checkpointed(
        older.path(),
        storage.path(),
        magic,
        &blank,
        false,
        Some(tip_layers[0]),
    )
    .unwrap_err();

    assert!(
        matches!(err, Error::Stelae(stelae::Error::Io(_))),
        "{err:?}"
    );

    let seeded = RestoreProgress::load(&progress_path_in(storage.path()))
        .unwrap()
        .expect("the interrupted restore left no progress file")
        .completed
        .len();

    assert_eq!(
        seeded,
        layers_read_at(older.path()).len() - state_layer_count(),
        "every epoch layer committed before the tip was reached"
    );

    // Now the newer snapshot, resumed.
    let resumed =
        restore_checkpointed(newer.path(), storage.path(), magic, &blank, true, None).unwrap();

    let kept = epoch_zero(older.path()).len();

    assert_eq!(
        resumed.layers_skipped, kept,
        "every layer of the closed epoch the older snapshot had completed was kept"
    );

    assert_eq!(
        resumed.layers_fetched,
        layers_read_at(newer.path()).len() - kept,
        "and everything else the newer snapshot carries was fetched: epoch 1 whole, \
         epoch 2's sliver, and every state layer because a state layer is never inherited"
    );

    assert!(
        resumed.layers_fetched > state_layer_count(),
        "the newer snapshot has to add an epoch, or the tip is all this proves"
    );

    // Against an uninterrupted restore of the *same* snapshot, which is
    // everything a restore of `second` produces.
    let reference = Blank::<MemoryStores>::open();
    let reference_storage = tempfile::tempdir().unwrap();

    restore_checkpointed(
        newer.path(),
        reference_storage.path(),
        magic,
        &reference,
        false,
        None,
    )
    .unwrap();

    assert_state_matches(blank.state(), reference.state());
    assert_archive_matches(&blank.archive, &reference.archive);
    assert_indexes_match(&blank.archive, &reference.archive);
    assert_utxo_tags_match(blank.state(), reference.state());
}

/// The resume is the caller's `resume` and nobody else's.
///
/// A progress file sitting beside the stores does not make the next restore
/// skip anything. That is what makes `--force` safe: a wipe removes the file,
/// and even a file that somehow survived one cannot cause layers to be skipped
/// onto stores that no longer hold them.
#[test]
fn a_restore_that_is_not_resuming_honours_no_progress_file() {
    let domain: ToyDomain = harness();
    let magic = magic_of(&domain);

    let snapshot = tempfile::tempdir().unwrap();
    let inscription = export_to(snapshot.path(), &domain);

    let storage = tempfile::tempdir().unwrap();
    let path = progress_path_in(storage.path());

    // A progress file claiming every epoch layer is done, over empty stores.
    let mut progress = RestoreProgress::new(inscription.digest().unwrap());

    for diff_id in epoch_diff_ids(&inscription) {
        progress.record(diff_id);
    }

    progress.save(&path).unwrap();
    let read = layers_read_at(snapshot.path()).len();

    let blank = Blank::<MemoryStores>::open();
    let summary =
        restore_checkpointed(snapshot.path(), storage.path(), magic, &blank, false, None).unwrap();

    assert_eq!(
        summary.layers_skipped, 0,
        "a restore that was not asked to resume skipped a layer anyway"
    );
    assert_eq!(summary.layers_fetched, read);

    // And the node is whole, which is the point: had the file been honoured
    // here, this comparison is what would have failed.
    assert_stores_match(&blank, &domain);
}

/// The remaining-download figure drops by what a resume inherits.
///
/// Compressed bytes, from the blobs on disk, because the inscription carries
/// only uncompressed sizes. The state tip is in both totals — it is always
/// refetched — so the difference is exactly the epoch layers the resume skips.
#[test]
fn the_remaining_download_excludes_what_is_already_done() {
    let domain: ToyDomain = harness();

    let temp = tempfile::tempdir().unwrap();
    let inscription = export_to(temp.path(), &domain);

    let snapshot = resolved(temp.path());
    let blocks = beside(temp.path());
    let index = snapshot.blob_index().unwrap();
    let plan = restore::plan(
        chain(&snapshot),
        blocks_chain(&blocks),
        magic_of(&domain),
        None,
    )
    .unwrap();

    let fresh = plan
        .remaining(&snapshot, &index, paired(&blocks), &stelae::Resume::none())
        .unwrap();

    assert_eq!(fresh.layers, layers_read_at(temp.path()).len());
    assert_eq!(
        fresh.unsized_layers, 0,
        "every blob is on disk to be stat'd"
    );
    assert!(fresh.compressed_bytes > 0);

    // Compressed, not uncompressed: the two are what a download costs and what
    // a disk needs, and confusing them is how an estimate becomes fiction.
    assert!(
        fresh.compressed_bytes < plan.uncompressed_size(),
        "the fixture's layers did not compress, so this proves nothing"
    );

    // One pass, two numbers, and they answer different questions: the sum is
    // what the download costs, and the largest single layer is what a transport
    // staging one layer at a time has to fit on disk while it drains it.
    let widest = |descriptors: &mut dyn Iterator<Item = &stelae::LayerDescriptor>| {
        descriptors
            .map(|d| {
                let held = snapshot.compressed_size(&index, d).unwrap();
                let beside = || {
                    let (snapshot, index) = blocks.as_ref().unwrap();
                    snapshot.compressed_size(index, d).unwrap()
                };

                held.or_else(beside).unwrap()
            })
            .max()
    };

    assert_eq!(fresh.largest_compressed, widest(&mut plan.layers()));
    assert!(
        fresh.largest_compressed.unwrap() < fresh.compressed_bytes,
        "a fixture of one layer would make the peak and the total the same number"
    );

    let mut progress = RestoreProgress::new(inscription.digest().unwrap());
    let epochs: Vec<Digest> = layers_read_at(temp.path())
        .iter()
        .filter(|layer| !is_state_kind(&layer.kind))
        .map(|layer| layer.diff_id)
        .collect();
    assert!(epochs.len() > epoch_diff_ids(&inscription).len());

    for diff_id in &epochs {
        progress.record(*diff_id);
    }

    let resumed = plan
        .remaining(&snapshot, &index, paired(&blocks), &progress.resume())
        .unwrap();

    assert_eq!(resumed.layers, fresh.layers - epochs.len());
    assert!(resumed.compressed_bytes < fresh.compressed_bytes);

    // The tip is still in it, always.
    assert_eq!(resumed.layers, state_layer_count());

    // So the peak a resumed run stages is the widest state layer, not the widest
    // layer of the snapshot — the epoch layers it skips are not staged either.
    assert_eq!(resumed.largest_compressed, widest(&mut plan.tip_layers()));
    assert!(resumed.largest_compressed <= fresh.largest_compressed);
}

/// The epoch layers and the state tip's layers, each in the order the driver
/// reaches them.
///
/// Read off the [`restore::Plan`] and not the inscription. The document's order
/// is whatever the export wrote; the driver's is epoch by epoch and, within an
/// epoch, blocks then logs then indexes. Only the second answers "what has
/// committed by the time this layer is asked for", which is the question every
/// interruption below is built on.
fn layers_in_driver_order(root: &std::path::Path, magic: u64) -> (Vec<Digest>, Vec<Digest>) {
    let snapshot = resolved(root);
    let blocks = beside(root);
    let plan = restore::plan(chain(&snapshot), blocks_chain(&blocks), magic, None).unwrap();

    (
        plan.immutable_layers().map(|l| l.diff_id).collect(),
        plan.tip_layers().map(|l| l.diff_id).collect(),
    )
}

fn state_diff_ids(inscription: &Inscription) -> Vec<Digest> {
    inscription
        .layers()
        .filter(|layer| is_state_kind(&layer.kind))
        .map(|layer| layer.diff_id)
        .collect()
}

fn epoch_diff_ids(inscription: &Inscription) -> Vec<Digest> {
    inscription
        .layers()
        .filter(|layer| !is_state_kind(&layer.kind))
        .map(|layer| layer.diff_id)
        .collect()
}

// --------------------------------------------------------------------------
// Selection
// --------------------------------------------------------------------------

/// A snapshot always carries the whole tip, whatever history travels with it,
/// so The history window never touches the state layers — only the epoch
/// layers.
#[test]
fn max_history_selects_epochs_and_never_the_tip() {
    let domain: ToyDomain = harness();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let snapshot = resolved(temp.path());
    let blocks = beside(temp.path());

    // Epochs dropped and kept, per window: the fixture covers epoch 0 whole and
    // epoch 1's boundary sliver.
    for (max_history, dropped, kept) in [(None, 0, 2), (Some(0), 1, 1), (Some(u64::MAX), 0, 2)] {
        let plan = restore::plan(
            chain(&snapshot),
            blocks_chain(&blocks),
            magic_of(&domain),
            max_history,
        )
        .unwrap();

        // Keyed by namespace now, so the tip is one entry per state kind and
        // every layer under them.
        assert_eq!(plan.state.len(), STATE_KINDS.len(), "{max_history:?}");
        assert_eq!(
            plan.tip_layers().count(),
            state_layer_count(),
            "{max_history:?}"
        );

        // A zero window drops epoch 0 and keeps the sliver: the epoch the
        // cursor stands in must survive any window.
        assert_eq!(plan.skipped_epochs, dropped, "{max_history:?}");
        assert_eq!(plan.epochs.len(), kept, "{max_history:?}");
    }
}

/// A restore announces every layer its plan names, and says which of them a
/// resume skipped.
///
/// The scenario is [`kill_and_resume`]'s, because that is the only one in which
/// the two outcomes a restore can report both occur — and the tallies are held
/// against `Summary`'s own counters, which the driver keeps for its report and
/// not for this. A stream asserted against itself would pass with the skip
/// reported as a fetch.
fn a_resumed_restore_reports_what_it_skipped<B: ToyStores>() {
    let domain: ToyDomain<B> = harness();
    let magic = magic_of(&domain);

    let snapshot = tempfile::tempdir().unwrap();
    export_to(snapshot.path(), &domain);

    let (epoch_layers, _) = layers_in_driver_order(snapshot.path(), magic);

    let storage = tempfile::tempdir().unwrap();
    let blank = Blank::<B>::open();

    restore_checkpointed(
        snapshot.path(),
        storage.path(),
        magic,
        &blank,
        false,
        Some(epoch_layers[1]),
    )
    .unwrap_err();

    let watcher = std::sync::Arc::new(Watcher::default());

    let resumed = restore_watched(
        snapshot.path(),
        storage.path(),
        magic,
        &blank,
        true,
        None,
        &watcher.observer(),
    )
    .unwrap();

    // The plan is every layer the restore will consider, skipped ones included,
    // and it is what a bar's length has to be for the bar to be honest.
    watcher.assert_well_formed(layers_read_at(snapshot.path()).len());

    assert_eq!(
        watcher.ended(Outcome::Skipped),
        resumed.layers_skipped,
        "layers reported as skipped, against the driver's own count"
    );
    assert_eq!(
        watcher.ended(Outcome::Transferred),
        resumed.layers_fetched,
        "layers reported as fetched, against the driver's own count"
    );
    assert_eq!(
        watcher.ended(Outcome::Inherited),
        0,
        "a restore inherits nothing; that is the publish side's word"
    );

    assert_eq!(
        resumed.layers_skipped, 1,
        "the scenario has to produce a skip, or the tally above proves nothing"
    );

    // Records are the ones that reached a store, so a skipped layer contributes
    // none of them — which is what makes the total below smaller than the
    // document's and not equal to it.
    let content: u64 = layers_read_at(snapshot.path())
        .iter()
        .map(|layer| layer.records - 1)
        .sum();

    assert!(watcher.records() > 0);
    assert!(
        watcher.records() < content,
        "a resumed restore reported as many records as a whole one"
    );

    // A directory reader stages nothing and reports no bytes: it inherits the
    // default no-op attach, exactly as the writer half does.
    assert_eq!(watcher.bytes(), 0);
    assert!(watcher.blobs(true).is_empty());
}

#[test]
fn a_resumed_restore_reports_what_it_skipped_on_memory() {
    a_resumed_restore_reports_what_it_skipped::<MemoryStores>();
}

/// A whole restore reports every record the snapshot carries.
///
/// The unresumed half of the pair above, and the one that pins the record
/// stream exactly rather than as an inequality: nothing is skipped, so the
/// records that reach the stores are the records the document says the layers
/// hold.
#[test]
fn a_whole_restore_reports_every_record_the_document_carries() {
    let domain: ToyDomain<MemoryStores> = harness();
    let magic = magic_of(&domain);

    let snapshot = tempfile::tempdir().unwrap();
    export_to(snapshot.path(), &domain);

    let storage = tempfile::tempdir().unwrap();
    let blank = Blank::<MemoryStores>::open();
    let watcher = std::sync::Arc::new(Watcher::default());

    let summary = restore_watched(
        snapshot.path(),
        storage.path(),
        magic,
        &blank,
        false,
        None,
        &watcher.observer(),
    )
    .unwrap();

    watcher.assert_well_formed(layers_read_at(snapshot.path()).len());

    assert_eq!(watcher.ended(Outcome::Transferred), summary.layers_fetched);
    assert_eq!(watcher.ended(Outcome::Skipped), 0);

    let content: u64 = layers_read_at(snapshot.path())
        .iter()
        .map(|layer| layer.records - 1)
        .sum();

    assert_eq!(
        watcher.records(),
        content,
        "records reported, against what the document says the layers hold"
    );
}

/// Restoring a snapshot that holds Dijkstra protocol parameter variants
/// round-trips those values without touching the stores' recorded internal
/// format — format raising belongs to writable store admission, not restore.
#[test]
fn restoring_new_parameter_values_round_trips_without_raising_format() {
    use dolos_cardano::{EpochState, PParamValue};

    let domain: ToyDomain<MemoryStores> = harness();
    let magic = magic_of(&domain);

    let mut epoch = domain
        .state()
        .read_entity_typed::<EpochState>(&())
        .unwrap()
        .unwrap();
    let updated = epoch
        .pparams
        .unwrap_live()
        .clone()
        .with(PParamValue::MaxRefScriptSizePerBlock(1_048_576))
        .with(PParamValue::CostModelsPlutusV4(vec![10, 20, 30]));
    epoch.pparams.replace(updated, epoch.number);

    let sw = domain.state().start_writer().unwrap();
    sw.write_entity_typed(&(), &epoch).unwrap();
    sw.commit().unwrap();

    let summary = dolos_cardano::eras::load_chain_summary_from_state(domain.state()).unwrap();
    let aw = domain.archive().start_writer().unwrap();
    aw.write_log_typed(summary.epoch_start(0), &(), &epoch)
        .unwrap();
    aw.commit().unwrap();

    let snapshot_dir = tempfile::tempdir().unwrap();
    export_to(snapshot_dir.path(), &domain);

    // 1. Raw empty `v2-beta.1` format-1 stores stay at format 1 during
    //    `restore::restore` and decode the restored Dijkstra parameters on reopen.
    {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state");
        let archive_path = dir.path().join("archive");

        {
            let state =
                dolos_fjall::StateStore::open(&state_path, dolos_fjall::Preset::Standard).unwrap();
            let archive = dolos_fjall::archive::ArchiveStore::open(
                dolos_cardano::model::build_log_schema(),
                &archive_path,
                None,
                dolos_fjall::Preset::Standard,
            )
            .unwrap();
            state.record_identity("v2-beta.1", 1).unwrap();
            archive.record_identity("v2-beta.1", 1).unwrap();
            assert!(!state.holds_data().unwrap());
            assert!(!archive.holds_data().unwrap());

            let snap = resolved(snapshot_dir.path());
            let blocks = beside(snapshot_dir.path());
            let plan = restore::plan(chain(&snap), blocks_chain(&blocks), magic, None).unwrap();
            let index = snap.blob_index().unwrap();
            restore::restore(
                &snap,
                &index,
                paired(&blocks),
                &plan,
                restore::Target::new(&archive, &state),
                default_budget(),
                restore::DEFAULT_READ_AHEAD,
                &mut Checkpoint::none(),
                &Observer::silent(),
            )
            .unwrap();

            assert_eq!(
                (state.format().unwrap(), archive.format().unwrap()),
                (Some(1), Some(1))
            );
            assert_eq!(
                (
                    state.identity().unwrap().as_deref(),
                    archive.identity().unwrap().as_deref(),
                ),
                (Some("v2-beta.1"), Some("v2-beta.1"))
            );
        }

        // Reopen without shutdown to verify restored Dijkstra values and
        // unchanged raw format markers.
        let state =
            dolos_fjall::StateStore::open(&state_path, dolos_fjall::Preset::Standard).unwrap();
        let archive = dolos_fjall::archive::ArchiveStore::open(
            dolos_cardano::model::build_log_schema(),
            &archive_path,
            None,
            dolos_fjall::Preset::Standard,
        )
        .unwrap();

        assert_eq!(
            (state.format().unwrap(), archive.format().unwrap()),
            (Some(1), Some(1))
        );
        assert_eq!(
            (
                state.identity().unwrap().as_deref(),
                archive.identity().unwrap().as_deref(),
            ),
            (Some("v2-beta.1"), Some("v2-beta.1"))
        );

        let restored_state = state.read_entity_typed::<EpochState>(&()).unwrap().unwrap();
        assert_eq!(
            restored_state
                .pparams
                .unwrap_live()
                .max_ref_script_size_per_block(),
            Some(1_048_576)
        );
        assert_eq!(
            restored_state.pparams.unwrap_live().cost_models_plutus_v4(),
            Some(vec![10, 20, 30])
        );
        let restored_logs: Vec<_> = archive
            .iter_logs_typed::<EpochState>(None)
            .unwrap()
            .map(|r| r.unwrap().2)
            .collect();
        assert!(restored_logs.iter().any(|e| e
            .pparams
            .unwrap_live()
            .max_ref_script_size_per_block()
            == Some(1_048_576)));
    }

    // 2. Interrupted and resumed restore leaves raw format markers untouched and
    //    finishes cleanly.
    {
        let storage = tempfile::tempdir().unwrap();
        let blank = Blank::<FjallStores>::open();
        blank.state().record_identity("v2-beta.1", 1).unwrap();
        blank.archive.record_identity("v2-beta.1", 1).unwrap();

        let snap = resolved(snapshot_dir.path());
        let blocks = beside(snapshot_dir.path());
        let plan = restore::plan(chain(&snap), blocks_chain(&blocks), magic, None).unwrap();
        let stop_at = plan
            .tip_layers()
            .find(|layer| layer.kind == "state-epochs")
            .unwrap()
            .diff_id;

        let err = restore_checkpointed(
            snapshot_dir.path(),
            storage.path(),
            magic,
            &blank,
            false,
            Some(stop_at),
        )
        .unwrap_err();
        assert!(err.to_string().contains("the machine went away"), "{err}");
        assert_eq!(blank.state().read_cursor().unwrap(), None);
        assert_eq!(
            (
                blank.state().format().unwrap(),
                blank.archive.format().unwrap(),
            ),
            (Some(1), Some(1))
        );

        restore_checkpointed(
            snapshot_dir.path(),
            storage.path(),
            magic,
            &blank,
            true,
            None,
        )
        .unwrap();
        assert_eq!(
            (
                blank.state().format().unwrap(),
                blank.archive.format().unwrap(),
            ),
            (Some(1), Some(1))
        );
    }

    // 3. Resumed restore skipping all epoch layers still decodes the archived
    //    Dijkstra parameters without touching the raw format markers.
    {
        let storage = tempfile::tempdir().unwrap();
        let blank = Blank::<FjallStores>::open();
        blank.state().record_identity("v2-beta.1", 1).unwrap();
        blank.archive.record_identity("v2-beta.1", 1).unwrap();

        let snap = resolved(snapshot_dir.path());
        let blocks = beside(snapshot_dir.path());
        let plan = restore::plan(chain(&snap), blocks_chain(&blocks), magic, None).unwrap();
        let stop_at = plan.tip_layers().next().unwrap().diff_id;

        let _ = restore_checkpointed(
            snapshot_dir.path(),
            storage.path(),
            magic,
            &blank,
            false,
            Some(stop_at),
        )
        .unwrap_err();

        let epoch_layer_count = plan.immutable_layers().count();
        assert!(epoch_layer_count > 0);
        let progress = RestoreProgress::load(&progress_path_in(storage.path()))
            .unwrap()
            .unwrap();
        assert_eq!(progress.completed.len(), epoch_layer_count);

        let resumed = restore_checkpointed(
            snapshot_dir.path(),
            storage.path(),
            magic,
            &blank,
            true,
            None,
        )
        .unwrap();

        assert_eq!(resumed.layers_skipped, epoch_layer_count);
        assert_eq!(
            (
                blank.state().format().unwrap(),
                blank.archive.format().unwrap(),
            ),
            (Some(1), Some(1))
        );
        let restored_logs: Vec<_> = blank
            .archive
            .iter_logs_typed::<EpochState>(None)
            .unwrap()
            .map(|r| r.unwrap().2)
            .collect();
        assert!(restored_logs.iter().any(|e| e
            .pparams
            .unwrap_live()
            .max_ref_script_size_per_block()
            == Some(1_048_576)));
    }
}

fn dijkstra_utxo_roundtrip<B: ToyStores>() {
    use dolos_cardano::indexes::utxo_dimensions;
    use dolos_core::{EraCbor, UtxoPosition};
    use pallas::codec::utils::{Bytes, CborWrap};
    use pallas::ledger::addresses::{
        Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
    };
    use pallas::ledger::primitives::{dijkstra, PlutusScript};
    use pallas::ledger::traverse::{ComputeHash, Era, MultiEraOutput};

    let payment_hash = [0x11; 28];
    let stake_hash = [0x22; 28];
    let shelley_addr = ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::Key(payment_hash.into()),
        ShelleyDelegationPart::Key(stake_hash.into()),
    );
    let stake_addr = dolos_cardano::pallas_extras::shelley_address_to_stake_address(&shelley_addr)
        .expect("base address carries a stake credential");
    let v4_script = PlutusScript::<4>(Bytes::from(vec![0xd8, 0x79, 0x80]));
    let script_hash = v4_script.compute_hash();

    let output_cbor = minicbor::to_vec(dijkstra::PostAlonzoTransactionOutput {
        address: shelley_addr.to_vec().into(),
        value: dijkstra::Value::Coin(2_000_000),
        datum_option: None,
        script_ref: Some(CborWrap(dijkstra::ScriptRef::PlutusV4Script(v4_script))),
    })
    .unwrap();
    // Confirm the fixture requires Dijkstra decoding (Conway refuses Plutus V4).
    assert!(MultiEraOutput::decode(Era::Conway, &output_cbor).is_err());
    assert_eq!(
        MultiEraOutput::decode(Era::Dijkstra, &output_cbor)
            .unwrap()
            .era(),
        Era::Dijkstra
    );

    let era = u16::from(Era::Dijkstra);
    assert_eq!(era, 8);

    let positioned_ref = TxoRef([0xd8; 32].into(), 0);
    let positioned_val = UtxoValue::new(
        EraCbor(era, output_cbor.clone()),
        Some(UtxoPosition::new(42, 1)),
    );
    let unpositioned_ref = TxoRef([0xd9; 32].into(), 2);
    let unpositioned_val = UtxoValue::new(EraCbor(era, output_cbor), None);

    let domain: ToyDomain<B> = harness();
    let delta = UtxoSetDelta {
        produced_utxo: [
            (
                positioned_ref.clone(),
                std::sync::Arc::new(positioned_val.clone()),
            ),
            (
                unpositioned_ref.clone(),
                std::sync::Arc::new(unpositioned_val.clone()),
            ),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    let writer = domain.state().start_writer().unwrap();
    writer.apply_utxoset(&delta).unwrap();
    writer
        .apply_utxo_tags(&utxo_index_delta_from_utxo_delta(&delta))
        .unwrap();
    writer.commit().unwrap();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let blank = Blank::<B>::open();
    restore_into(temp.path(), magic_of(&domain), &blank, shredded()).unwrap();

    assert_stores_match(&blank, &domain);

    let restored_utxos = utxos_of(blank.state());
    for (txo, expected) in [
        (&positioned_ref, &positioned_val),
        (&unpositioned_ref, &unpositioned_val),
    ] {
        let actual = restored_utxos.get(txo).expect("restored Dijkstra UTxO");
        assert_eq!(actual, expected);
        assert_eq!(actual.era(), 8);
        let decoded = MultiEraOutput::try_from(actual).unwrap();
        assert_eq!(decoded.era(), Era::Dijkstra);
    }

    for (dimension, key) in [
        (utxo_dimensions::ADDRESS, shelley_addr.to_vec()),
        (utxo_dimensions::PAYMENT, shelley_addr.payment().to_vec()),
        (utxo_dimensions::STAKE, stake_addr.to_vec()),
        (utxo_dimensions::SCRIPT_REF, script_hash.to_vec()),
    ] {
        let tagged = blank.state().utxos_by_tag(dimension, &key).unwrap();
        assert!(
            tagged.contains(&positioned_ref),
            "missing positioned Dijkstra UTxO under {dimension}"
        );
        assert!(
            tagged.contains(&unpositioned_ref),
            "missing unpositioned Dijkstra UTxO under {dimension}"
        );
    }
}

#[test]
fn dijkstra_utxos_roundtrip_on_memory() {
    dijkstra_utxo_roundtrip::<MemoryStores>();
}

#[test]
fn dijkstra_utxos_roundtrip_on_fjall() {
    dijkstra_utxo_roundtrip::<FjallStores>();
}

#[test]
fn era_9_utxo_is_refused_on_restore() {
    use dolos_core::EraCbor;

    let domain: ToyDomain<MemoryStores> = harness();
    let delta = UtxoSetDelta {
        produced_utxo: [(
            TxoRef([0xe9; 32].into(), 0),
            std::sync::Arc::new(UtxoValue::new(EraCbor(9, vec![0xa0]), None)),
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    let writer = domain.state().start_writer().unwrap();
    writer.apply_utxoset(&delta).unwrap();
    writer.commit().unwrap();

    let temp = tempfile::tempdir().unwrap();
    export_to(temp.path(), &domain);

    let blank = Blank::<MemoryStores>::open();
    let err = restore_into(temp.path(), magic_of(&domain), &blank, shredded()).unwrap_err();
    assert!(
        matches!(err, Error::MalformedRecord { .. })
            && err
                .to_string()
                .contains("era 9 is outside 1 (Byron) to 8 (Dijkstra)"),
        "{err:?}"
    );
    assert!(blank.state().read_cursor().unwrap().is_none());
}
