//! The `data` group's WAL commands over datasets a live sync wrote: in
//! agreement, left behind the WAL by a crash, beside a WAL that cannot replay
//! them, and with a WAL whose blocks do not chain.

mod node;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;

use dolos::engine::DomainBuilder;
use dolos_cardano::{
    indexes::{archive_dimensions, utxo_tags},
    CardanoDelta, CardanoEntity, CardanoLogic,
};
use dolos_core::{
    ArchiveStore, ArchiveWriter as _, ChainLogic as _, ChainPoint, Domain, EntityKey, EntityMap,
    ExactRecord, Genesis, KeyRange, LogValue, RawBlock, StateStore, StateWriter as _, SyncExt as _,
    TagEntry, TagOrder, TagRecord, TagStart, UtxoEntry, WalStore as _,
};
use node::{
    feed_until_crash, fixture, open_data_stores, opening, point, spawn, start, store_positions,
    CrashAfter, Node,
};

const EPHEMERAL_ARCHIVE: &str = r#"
[storage.archive]
type = "ephemeral"
"#;

const NO_HISTORY: &str = r#"
[history]
mode = "none"
"#;

/// A rolling archive one slot wide, which housekeeping prunes to the last two
/// blocks while the WAL keeps more, as `dolos init`'s day does against
/// mainnet's 3k/f.
const ROLLING: &str = r#"
[history]
mode = "rolling"
window = { unit = "slot", value = 1 }
"#;

/// The four synthetic blocks synced live over `tables`, the stores in
/// agreement at the last.
fn synced_on(tables: &str) -> (Node, Arc<Genesis>, Vec<RawBlock>) {
    let (node, genesis, blocks) = fixture(tables);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks.clone()).unwrap();
    domain.shutdown().unwrap();

    (node, genesis, blocks)
}

fn synced() -> (Node, Vec<RawBlock>) {
    let (node, _, blocks) = synced_on("");

    (node, blocks)
}

/// Two blocks synced over `tables`, then two more the WAL committed and a
/// crash kept from the stores `crash` names: the state and the archive stand
/// at the second, or only the archive does.
fn lagging_on(crash: CrashAfter, tables: &str) -> (Node, Vec<RawBlock>) {
    let (node, genesis, blocks) = fixture(tables);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[..2].to_vec()).unwrap();
    feed_until_crash(&domain, &blocks[2..], crash);
    domain.shutdown().unwrap();

    (node, blocks)
}

fn lagging(crash: CrashAfter) -> (Node, Vec<RawBlock>) {
    lagging_on(crash, "")
}

/// Reset the WAL to `to`, as a pruned or reseeded WAL leaves it: one entry,
/// and none of the blocks before it.
fn reset_wal(node: &Node, to: &ChainPoint) {
    let wal = dolos::storage::open_wal_store::<CardanoDelta>(&node.config).unwrap();
    wal.reset_to(to).unwrap();
    wal.shutdown().unwrap();
}

/// Empty the WAL, as a version wipe leaves it.
fn empty_wal(node: &Node) {
    std::fs::remove_file(node.config.wal_path().unwrap()).unwrap();

    let wal = dolos::storage::open_wal_store::<CardanoDelta>(&node.config).unwrap();
    wal.shutdown().unwrap();
}

/// Move the state cursor to `to` and nothing else.
fn set_state_cursor(node: &Node, to: ChainPoint) {
    use dolos_core::{StateStore as _, StateWriter as _};

    let state = opening(|| dolos::storage::open_state_store(&node.config).unwrap());

    let writer = state.start_writer().unwrap();
    writer.set_cursor(to).unwrap();
    writer.commit().unwrap();

    state.shutdown().unwrap();
}

/// Every UTxO in the state, as text.
fn utxo_set(node: &Node) -> Vec<String> {
    use dolos_core::StateStore as _;

    let state = opening(|| dolos::storage::open_state_store(&node.config).unwrap());

    let mut utxos: Vec<_> = state
        .iter_utxos()
        .unwrap()
        .map(|utxo| format!("{:?}", utxo.unwrap()))
        .collect();
    utxos.sort();

    state.shutdown().unwrap();

    utxos
}

/// Empty the state store, as deleting a corrupt one leaves it once a node
/// recreates it.
fn empty_state(node: &Node) {
    std::fs::remove_dir_all(node.config.storage.state_path().unwrap()).unwrap();

    let state = dolos::storage::open_state_store(&node.config).unwrap();
    state.shutdown().unwrap();
}

/// Append `count` entries without a block past `past`, one a slot.
#[cfg(feature = "utils")]
fn pad_wal(node: &Node, past: &ChainPoint, count: u64) {
    let wal = dolos::storage::open_wal_store::<CardanoDelta>(&node.config).unwrap();

    let entries = (1..=count)
        .map(|n| {
            let point = ChainPoint::Specific(past.slot() + n, [9u8; 32].into());
            (point, LogValue::origin())
        })
        .collect();
    wal.append_entries(entries).unwrap();

    wal.shutdown().unwrap();
}

/// Roll the WAL and the state back to `to` and leave the archive where it
/// is, ahead of them.
fn roll_back_past_the_archive(node: &Node, genesis: &Arc<Genesis>, to: &ChainPoint) {
    let mut stores = open_data_stores(&node.config);
    stores.archive.shutdown().unwrap();
    stores.archive = dolos::storage::ArchiveStoreBackend::noop();

    let domain = DomainBuilder::new(&node.config, genesis.clone())
        .assemble(&stores)
        .unwrap();
    domain.rollback(to).unwrap();
    domain.shutdown().unwrap();
}

/// Replace the block of the WAL entry at `at` with `block`.
fn rewrite_wal_block(node: &Node, at: &ChainPoint, block: Vec<u8>) {
    let wal = dolos::storage::open_wal_store::<CardanoDelta>(&node.config).unwrap();

    let mut entry = wal.read_entry(at).unwrap().unwrap();
    entry.block = block;
    wal.append_entries(vec![(at.clone(), entry)]).unwrap();

    wal.shutdown().unwrap();
}

/// Every file under `dir`, with its bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];

    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();

            if path.is_dir() {
                pending.push(path);
            } else {
                found.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }

    found
}

fn assert_unchanged(
    args: &[&str],
    before: &BTreeMap<PathBuf, Vec<u8>>,
    after: &BTreeMap<PathBuf, Vec<u8>>,
) {
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>(),
        "{args:?} added or removed a file"
    );

    for (path, bytes) in before {
        assert!(after[path] == *bytes, "{args:?} changed {}", path.display());
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// stderr with every run of whitespace one space, so a phrase the diagnostic
/// renderer wrapped across lines still reads as one.
fn stderr_words(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr)
        .replace('│', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn code(output: &Output) -> Option<i32> {
    output.status.code()
}

fn json(output: &Output) -> serde_json::Value {
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error}: {}{}", stdout(output), stderr_words(output)))
}

fn hash_of(point: &ChainPoint) -> String {
    point.hash().unwrap().to_string()
}

#[test]
fn a_synced_dataset_is_healthy_and_left_as_it_was() {
    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    let before = files(&node.config.storage.path);

    let output = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));

    let status = json(&output);
    assert_eq!(status["wal"]["tip_slot"], tip.slot());
    assert_eq!(status["state"]["tip_slot"], tip.slot());
    assert_eq!(status["archive"]["tip_slot"], tip.slot());
    assert_eq!(status["disagreements"], serde_json::json!([]));
    assert_eq!(status["integrity"]["complete"], true);
    assert_eq!(status["integrity"]["blocks"], 4);
    // From Origin, a rollback reaches the first block and undoes the rest.
    assert_eq!(
        status["rollback_window"]["from_slot"],
        point(&blocks[0]).slot()
    );
    assert_eq!(status["rollback_window"]["to_slot"], tip.slot());
    assert_eq!(status["rollback_window"]["blocks"], 3);
    assert_eq!(status["healthy"], true);

    let text = node.run(&["data", "status"]);
    assert_eq!(code(&text), Some(0));
    assert!(stdout(&text).ends_with("healthy\n"), "{}", stdout(&text));

    for args in [
        &["data", "status"][..],
        #[cfg(feature = "utils")]
        &["data", "dump", "wal"],
        &["data", "recover", "--dry-run"],
    ] {
        let output = node.run(args);
        assert_eq!(
            code(&output),
            Some(0),
            "{args:?}: {}",
            stderr_words(&output)
        );
        assert_unchanged(args, &before, &files(&node.config.storage.path));
    }
}

#[test]
fn a_wal_whose_blocks_do_not_chain_is_unhealthy() {
    // One block's bytes swapped for its predecessor's: the scan reads on
    // past the broken link.
    let (node, blocks) = synced();
    rewrite_wal_block(&node, &point(&blocks[1]), blocks[0].to_vec());

    let output = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&output), Some(3), "{}", stderr_words(&output));

    let status = json(&output);
    assert_eq!(status["disagreements"], serde_json::json!([]));
    assert_eq!(status["integrity"]["complete"], true);
    assert_eq!(status["integrity"]["failures"][0]["kind"], "discontinuity");
    assert_eq!(status["healthy"], false);
    assert!(stderr_words(&output).contains("do not chain"));

    // A block that does not decode, where the scan stops.
    let (node, blocks) = synced();
    rewrite_wal_block(&node, &point(&blocks[2]), vec![0x80]);

    let output = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&output), Some(3), "{}", stderr_words(&output));

    let status = json(&output);
    assert_eq!(status["integrity"]["complete"], false);
    assert_eq!(status["integrity"]["failures"][0]["kind"], "undecodable");
    assert!(stderr_words(&output).contains("cannot decode"));
}

#[test]
fn a_missing_dataset_is_refused_and_left_missing() {
    let node = Node::new();
    let data = node.config.storage.path.clone();
    let tip = ChainPoint::Specific(100, [1; 32].into());
    let hash = hash_of(&tip);

    for args in [
        &["data", "status"][..],
        #[cfg(feature = "utils")]
        &["data", "dump", "wal"],
        &["data", "recover"],
        &["data", "recover", "--dry-run"],
        &[
            "data", "rollback", "--slot", "100", "--hash", &hash, "--yes",
        ],
    ] {
        let output = node.run(args);

        assert_eq!(
            code(&output),
            Some(1),
            "{args:?}: {}",
            stderr_words(&output)
        );
        assert!(
            stderr_words(&output).contains("run `dolos bootstrap`"),
            "{args:?}: {}",
            stderr_words(&output)
        );
        assert!(!data.exists(), "{args:?} created {}", data.display());
    }
}

#[derive(Clone, Copy, Debug)]
enum RollbackInterruption {
    State,
    Indexes,
    Archive,
}

fn interrupt_rollback<D>(domain: &D, to: &ChainPoint, after: RollbackInterruption)
where
    D: Domain<Entity = CardanoEntity, EntityDelta = CardanoDelta, Chain = CardanoLogic>,
{
    let writer = domain.state().start_writer().unwrap();
    let archive = domain.archive().start_writer().unwrap();
    let mut entities = EntityMap::default();

    for (at, log) in domain
        .wal()
        .iter_logs(Some(to.clone()), None)
        .unwrap()
        .rev()
    {
        if at == *to {
            writer.set_cursor(at).unwrap();
            break;
        }

        dolos_core::state::undo_delta_chunk::<D>(&mut entities, domain.state(), &log.delta)
            .unwrap();
        let undo = CardanoLogic::compute_undo(&log.block, &log.inputs, at).unwrap();
        writer.apply_utxoset(&undo.utxo_delta).unwrap();
        writer.undo_utxo_tags(&undo.utxo_index_delta).unwrap();
        archive.undo_index(&undo.archive_index_deltas).unwrap();
    }

    CardanoLogic::settle_undo(domain.state(), &mut entities).unwrap();
    dolos_core::state::save_entities::<D>(&writer, &entities).unwrap();
    writer.commit().unwrap();

    if matches!(after, RollbackInterruption::State) {
        return;
    }

    archive.commit().unwrap();

    if matches!(after, RollbackInterruption::Archive) {
        domain.archive().truncate_front(to).unwrap();
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayContents {
    cursor: Option<ChainPoint>,
    entities: BTreeMap<&'static str, Vec<(EntityKey, Vec<u8>)>>,
    utxos: Vec<UtxoEntry>,
    utxo_tags: BTreeMap<(&'static str, Vec<u8>), Vec<TagEntry>>,
    blocks: Vec<(u64, Vec<u8>)>,
    tags: Vec<TagRecord>,
    exact: Vec<ExactRecord>,
}

impl ReplayContents {
    fn read<D>(domain: &D) -> Self
    where
        D: Domain<Entity = CardanoEntity, EntityDelta = CardanoDelta, Chain = CardanoLogic>,
    {
        let entities = dolos_cardano::model::build_schema()
            .keys()
            .map(|ns| {
                let rows = domain
                    .state()
                    .iter_entities(ns, KeyRange::all())
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap();
                (*ns, rows)
            })
            .collect();
        let mut utxos: Vec<_> = domain
            .state()
            .iter_utxos()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        utxos.sort_by(|a, b| a.0.cmp(&b.0));

        let mut probes = BTreeSet::new();
        for (_, value) in &utxos {
            let output = (&value.output).try_into().unwrap();
            probes.extend(
                utxo_tags(&output)
                    .into_iter()
                    .map(|tag| (tag.dimension, tag.key)),
            );
        }
        for (at, log) in domain.wal().iter_logs(None, None).unwrap() {
            if log.block.is_empty() {
                continue;
            }
            let catchup = CardanoLogic::compute_catchup(&log.block, &log.inputs, at).unwrap();
            for (_, _, tags) in catchup
                .utxo_index_delta
                .produced
                .into_iter()
                .chain(catchup.utxo_index_delta.consumed)
            {
                probes.extend(tags.into_iter().map(|tag| (tag.dimension, tag.key)));
            }
        }
        let utxo_tags = probes
            .into_iter()
            .map(|(dimension, key)| {
                let entries = domain
                    .state()
                    .utxos_by_tag_page(
                        dimension,
                        &key,
                        TagOrder::Asc,
                        TagStart::Skip(0),
                        usize::MAX,
                    )
                    .unwrap();
                let refs = domain.state().utxos_by_tag(dimension, &key).unwrap();
                assert_eq!(
                    refs,
                    entries.iter().map(|entry| entry.txo.clone()).collect()
                );
                ((dimension, key), entries)
            })
            .filter(|(_, entries)| !entries.is_empty())
            .collect();

        Self {
            cursor: domain.state().read_cursor().unwrap(),
            entities,
            utxos,
            utxo_tags,
            blocks: domain
                .archive()
                .get_range(None, None)
                .unwrap()
                .map(|(slot, body)| (slot, body.to_vec()))
                .collect(),
            tags: domain
                .archive()
                .iter_archive_tags(&archive_dimensions::ALL, 0..u64::MAX)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap(),
            exact: domain
                .archive()
                .iter_exact_records(0..u64::MAX)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap(),
        }
    }

    fn read_node(node: &Node, genesis: &Arc<Genesis>) -> Self {
        let stores = open_data_stores(&node.config);
        let domain = DomainBuilder::new(&node.config, genesis.clone())
            .assemble(&stores)
            .unwrap();
        let contents = Self::read(&domain);
        domain.shutdown().unwrap();
        contents
    }
}

fn wal_bytes(node: &Node) -> Vec<(ChainPoint, Vec<u8>)> {
    use dolos_redb3::{
        redb::{ReadOnlyDatabase, ReadableDatabase as _, ReadableTable as _, TableDefinition},
        wal::{DbChainPoint, DbLogValue},
    };

    // Read and closed under `opening`: redb never unlocks a read-only
    // database, so a child started while it is open would keep the WAL in use.
    opening(|| {
        let db = ReadOnlyDatabase::open(node.config.wal_path().unwrap()).unwrap();
        let tx = db.begin_read().unwrap();
        let table = tx
            .open_table(TableDefinition::<DbChainPoint, DbLogValue>::new("wal"))
            .unwrap();
        table
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value().into(), value.value())
            })
            .collect()
    })
}

fn segment_bytes(node: &Node) -> BTreeMap<PathBuf, Vec<u8>> {
    let segments: BTreeMap<_, _> = files(&node.config.storage.archive_path().unwrap())
        .into_iter()
        .filter(|(path, _)| {
            path.extension()
                .is_some_and(|extension| extension == "segment")
        })
        .collect();
    assert!(!segments.is_empty());
    segments
}

#[test]
fn interrupted_rollback_reconciles_existing_and_missing_archive_blocks() {
    for after in [
        RollbackInterruption::State,
        RollbackInterruption::Indexes,
        RollbackInterruption::Archive,
    ] {
        let (node, genesis, blocks) = fixture("");
        let to = point(&blocks[1]);
        let expected_rollback;
        {
            let domain = start(&node, &genesis);
            domain.roll_forward_batch(blocks[..2].to_vec()).unwrap();
            expected_rollback = ReplayContents::read(&domain);
            domain.roll_forward_batch(blocks[2..].to_vec()).unwrap();
            domain.shutdown().unwrap();
        }
        let expected = ReplayContents::read_node(&node, &genesis);
        assert!(!expected.utxos.is_empty());
        assert!(!expected.tags.is_empty());
        assert!(dolos_core::ExactKind::ALL
            .iter()
            .all(|kind| expected.exact.iter().any(|record| record.kind == *kind)));
        let wal = wal_bytes(&node);
        let segments = segment_bytes(&node);

        {
            let stores = open_data_stores(&node.config);
            assert!(matches!(
                stores.state,
                dolos::storage::StateStoreBackend::Fjall(_)
            ));
            assert!(matches!(
                stores.archive,
                dolos::storage::ArchiveStoreBackend::Fjall(_)
            ));
            let domain = DomainBuilder::new(&node.config, genesis.clone())
                .assemble(&stores)
                .unwrap();
            interrupt_rollback(&domain, &to, after);
            domain.shutdown().unwrap();
        }

        let interrupted = ReplayContents::read_node(&node, &genesis);
        assert_eq!(interrupted.cursor, Some(to.clone()));
        assert_eq!(interrupted.entities, expected_rollback.entities);
        assert_eq!(interrupted.utxos, expected_rollback.utxos);
        assert_eq!(interrupted.utxo_tags, expected_rollback.utxo_tags);
        if matches!(after, RollbackInterruption::State) {
            assert_eq!(interrupted.tags, expected.tags);
            assert_eq!(interrupted.exact, expected.exact);
        } else {
            assert_eq!(interrupted.tags, expected_rollback.tags);
            assert_eq!(interrupted.exact, expected_rollback.exact);
            assert_ne!(interrupted.tags, expected.tags);
            assert_ne!(interrupted.exact, expected.exact);
        }
        assert_eq!(wal_bytes(&node), wal, "{after:?}");
        let before_recovery_segments = segment_bytes(&node);
        if !matches!(after, RollbackInterruption::Archive) {
            assert_eq!(before_recovery_segments, segments, "{after:?}");
        }
        let output = node.run(&["data", "recover"]);
        assert_eq!(
            code(&output),
            Some(0),
            "{after:?}: {}",
            stderr_words(&output)
        );
        assert_eq!(
            ReplayContents::read_node(&node, &genesis),
            expected,
            "{after:?}"
        );
        assert_eq!(wal_bytes(&node), wal, "{after:?}");
        if !matches!(after, RollbackInterruption::Archive) {
            assert_eq!(segment_bytes(&node), before_recovery_segments, "{after:?}");
        }
        assert_eq!(segment_bytes(&node), segments, "{after:?}");

        let output = node.run(&["data", "recover"]);
        assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
        assert_eq!(ReplayContents::read_node(&node, &genesis), expected);
        assert_eq!(wal_bytes(&node), wal);
        assert_eq!(segment_bytes(&node), segments);

        let slot = to.slot().to_string();
        let hash = hash_of(&to);
        let output = node.run(&[
            "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
        ]);
        assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
        assert_eq!(
            ReplayContents::read_node(&node, &genesis),
            expected_rollback
        );
    }
}

#[test]
fn archive_reconciliation_commits_before_state_and_survives_retries() {
    use dolos_testing::{
        faults::{FaultyToyDomain, TestFault},
        synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
        toy_domain::ToyDomain,
    };

    for commits in 0..4 {
        let (blocks, _, config) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 4,
            slot: 100,
            ..Default::default()
        });
        let domain = ToyDomain::new_with_genesis_and_config(
            Arc::new(dolos_cardano::include::preview::load()),
            config,
            None,
            None,
        );
        domain.roll_forward_batch(blocks.clone()).unwrap();
        let expected = ReplayContents::read(&domain);
        let to = point(&blocks[1]);
        interrupt_rollback(&domain, &to, RollbackInterruption::Indexes);
        let before = ReplayContents::read(&domain);
        let faulty = FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(commits));
        assert!(dolos_core::bootstrap::catch_up_stores(&faulty).is_err());
        let interrupted = ReplayContents::read(&domain);
        let state_tip = if commits < 2 {
            to.clone()
        } else {
            point(&blocks[2])
        };
        assert_eq!(interrupted.cursor, Some(state_tip), "{commits}");
        if commits < 2 {
            assert_eq!(interrupted.entities, before.entities, "{commits}");
            assert_eq!(interrupted.utxos, before.utxos, "{commits}");
            assert_eq!(interrupted.utxo_tags, before.utxo_tags, "{commits}");
        }
        for (index, block) in blocks.iter().enumerate().skip(2) {
            let at = point(block).slot();
            let applied = commits > 2 * (index as u32 - 2);
            let expected_tags: Vec<_> = expected.tags.iter().filter(|tag| tag.slot == at).collect();
            let expected_exact: Vec<_> = expected
                .exact
                .iter()
                .filter(|entry| entry.slot == at)
                .collect();
            let tags: Vec<_> = interrupted
                .tags
                .iter()
                .filter(|tag| tag.slot == at)
                .collect();
            let exact: Vec<_> = interrupted
                .exact
                .iter()
                .filter(|entry| entry.slot == at)
                .collect();
            if applied {
                assert_eq!(tags, expected_tags, "{commits}");
                assert_eq!(exact, expected_exact, "{commits}");
            } else {
                assert!(tags.is_empty(), "{commits}");
                assert!(exact.is_empty(), "{commits}");
            }
        }
        dolos_core::bootstrap::catch_up_stores(&domain).unwrap();
        assert_eq!(ReplayContents::read(&domain), expected, "{commits}");
        domain.rollback(&to).unwrap();
        let rolled_back = ReplayContents::read(&domain);
        assert_eq!(rolled_back.entities, before.entities);
        assert_eq!(rolled_back.utxos, before.utxos);
        assert_eq!(rolled_back.utxo_tags, before.utxo_tags);
        assert_eq!(rolled_back.tags, before.tags);
        assert_eq!(rolled_back.exact, before.exact);
    }
}

#[test]
fn a_conflicting_archived_suffix_is_refused_before_any_state_replay() {
    let (node, genesis, blocks) = synced_on("");
    let to = point(&blocks[1]);
    {
        let stores = open_data_stores(&node.config);
        let domain = DomainBuilder::new(&node.config, genesis.clone())
            .assemble(&stores)
            .unwrap();
        interrupt_rollback(&domain, &to, RollbackInterruption::Indexes);
        let slot = point(&blocks[3]).slot();
        let (conflict, body) = dolos_testing::blocks::make_conway_block(slot);
        let writer = domain.archive().start_writer().unwrap();
        writer.undo(&point(&blocks[3])).unwrap();
        writer.apply(&conflict, &body).unwrap();
        writer.commit().unwrap();
        domain.shutdown().unwrap();
    }
    let before = ReplayContents::read_node(&node, &genesis);
    let wal = wal_bytes(&node);
    let segments = segment_bytes(&node);
    let output = node.run(&["data", "recover"]);
    assert!(!output.status.success(), "{}", stdout(&output));
    assert_eq!(ReplayContents::read_node(&node, &genesis), before);
    assert_eq!(wal_bytes(&node), wal);
    assert_eq!(segment_bytes(&node), segments);
}

#[test]
fn an_uncovered_state_replay_is_refused_before_any_commit() {
    let (node, genesis, blocks) = synced_on("");
    let to = point(&blocks[1]);
    {
        let stores = open_data_stores(&node.config);
        let domain = DomainBuilder::new(&node.config, genesis.clone())
            .assemble(&stores)
            .unwrap();
        interrupt_rollback(&domain, &to, RollbackInterruption::Indexes);
        domain
            .wal()
            .append_entries(vec![(point(&blocks[3]), LogValue::origin())])
            .unwrap();
        let before = ReplayContents::read(&domain);
        assert!(matches!(
            dolos_core::bootstrap::catch_up_stores(&domain),
            Err(dolos_core::DomainError::WalGap { .. })
        ));
        assert_eq!(ReplayContents::read(&domain), before);
        domain.shutdown().unwrap();
    }
}

#[test]
fn a_lag_the_wal_covers_is_replayed() {
    for crash in [CrashAfter::Wal, CrashAfter::State] {
        let (node, blocks) = lagging(crash);
        let tip = point(&blocks[3]);

        let status = node.run(&["data", "status", "--format", "json"]);
        assert_eq!(code(&status), Some(3), "{crash:?}");
        assert!(!json(&status)["disagreements"]
            .as_array()
            .unwrap()
            .is_empty());

        let before = files(&node.config.storage.path);
        let args = ["data", "recover", "--dry-run", "--format", "json"];
        let dry_run = node.run(&args);
        assert_eq!(code(&dry_run), Some(0), "{}", stderr_words(&dry_run));
        assert_eq!(json(&dry_run)["action"], "replay", "{crash:?}");
        assert_unchanged(&args, &before, &files(&node.config.storage.path));

        let output = node.run(&["data", "recover", "--format", "json"]);
        assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
        assert_eq!(json(&output)["action"], "replay");

        assert_eq!(
            store_positions(&node),
            (Some(tip.clone()), Some(tip.clone()), Some(tip.slot())),
            "{crash:?}"
        );

        let status = node.run(&["data", "status"]);
        assert_eq!(code(&status), Some(0), "{crash:?}: {}", stdout(&status));
    }
}

/// ESTART leaves the state cursor holding only the slot of the epoch's first
/// block, which a crash after that block's WAL commit keeps it at: the state
/// has every block before the slot and not the one at it. `data status` says
/// so, and `data recover` replays the block.
#[test]
fn a_state_at_a_slot_without_its_block_replays_it() {
    let (node, genesis, blocks) = fixture("");
    let tip = point(&blocks[3]);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[..3].to_vec()).unwrap();
    feed_until_crash(&domain, &blocks[3..], CrashAfter::Wal);
    domain.shutdown().unwrap();
    drop(domain);

    set_state_cursor(&node, ChainPoint::Slot(tip.slot()));

    let status = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&status), Some(3), "{}", stdout(&status));
    let disagreements = json(&status)["disagreements"].to_string();
    assert!(
        disagreements.contains("the state, at slot")
            && disagreements.contains("its block not applied"),
        "{disagreements}"
    );

    let dry_run = node.run(&["data", "recover", "--dry-run", "--format", "json"]);
    assert_eq!(code(&dry_run), Some(0), "{}", stderr_words(&dry_run));
    let planned = json(&dry_run);
    assert_eq!(planned["action"], "replay");
    assert_eq!(planned["steps"][0]["store"], "state", "{planned}");
    assert_eq!(planned["steps"][0]["entries"], 1, "{planned}");

    let output = node.run(&["data", "recover"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));

    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(tip.clone()), Some(tip.slot()))
    );
    assert_eq!(utxo_set(&node), utxo_set(&synced().0));

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
}

/// The disagreements `data status` reports, with its exit code.
fn disagreements(node: &Node) -> (Option<i32>, Vec<String>) {
    let status = node.run(&["data", "status", "--format", "json"]);
    let found = json(&status)["disagreements"]
        .as_array()
        .unwrap()
        .iter()
        .map(|found| found.as_str().unwrap().to_string())
        .collect();

    (code(&status), found)
}

/// A Byron boundary block opening epoch 1 after the block at `tip`, and the
/// main block numbered `number` chained onto it at the same slot.
fn boundary_pair(tip: &ChainPoint, number: u64) -> [(ChainPoint, RawBlock); 2] {
    use dolos_testing::blocks::{make_byron_ebb, make_conway_block_with_prev};

    let ebb = make_byron_ebb(1, tip.hash().unwrap());
    let main = make_conway_block_with_prev(ebb.0.slot(), ebb.0.hash(), number);

    [ebb, main]
}

/// A Byron boundary block and the main block sharing its slot, past the
/// synced blocks, both in the WAL and the archive. A state at the boundary
/// block, as a crash between the main block's WAL and state commits leaves
/// it, is behind the WAL; so is an archive holding only the boundary block.
/// Either of the pair can sort last in the WAL.
#[test]
fn a_store_at_a_boundary_block_is_behind_the_block_sharing_its_slot() {
    let tip = point(synced().1.last().unwrap());
    let main_sorts_last = |number: &u64| {
        let [(ebb, _), (main, _)] = boundary_pair(&tip, *number);
        ebb.into_bytes() < main.into_bytes()
    };

    let main_last = (0..).find(main_sorts_last).unwrap();
    let ebb_last = (0..).find(|number| !main_sorts_last(number)).unwrap();

    for number in [main_last, ebb_last] {
        a_store_at_a_boundary_block_is_behind(number);
    }
}

fn a_store_at_a_boundary_block_is_behind(number: u64) {
    let (node, blocks) = synced();
    let tip = point(blocks.last().unwrap());
    let [(ebb, ebb_block), (main, main_block)] = boundary_pair(&tip, number);
    assert!(tip.slot() < ebb.slot());

    let entry = |block: &RawBlock| LogValue::<CardanoDelta> {
        block: block.to_vec(),
        delta: vec![],
        inputs: Default::default(),
    };

    let stores = open_data_stores(&node.config);
    stores
        .wal
        .append_entries(vec![
            (ebb.clone(), entry(&ebb_block)),
            (main.clone(), entry(&main_block)),
        ])
        .unwrap();

    let writer = stores.archive.start_writer().unwrap();
    writer.apply(&ebb, &ebb_block).unwrap();
    writer.apply(&main, &main_block).unwrap();
    writer.commit().unwrap();

    let writer = stores.state.start_writer().unwrap();
    writer.set_cursor(ebb.clone()).unwrap();
    writer.commit().unwrap();

    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
    stores.wal.shutdown().unwrap();
    drop(stores);

    let slot = ebb.slot();
    let behind = |store: &str| {
        format!(
            "the {store}, at slot {slot}, is behind the WAL tip at slot {slot} (its first 2 blocks applied)"
        )
    };

    let case = format!("main block numbered {number}");

    let (code, found) = disagreements(&node);
    assert_eq!(code, Some(3), "{case}: {found:?}");
    assert_eq!(found, vec![behind("state")], "{case}");

    set_state_cursor(&node, main.clone());
    assert_eq!(disagreements(&node), (Some(0), vec![]), "{case}");

    let stores = open_data_stores(&node.config);
    let writer = stores.archive.start_writer().unwrap();
    writer.undo(&main).unwrap();
    writer.commit().unwrap();
    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
    stores.wal.shutdown().unwrap();
    drop(stores);

    let (code, found) = disagreements(&node);
    assert_eq!(code, Some(3), "{case}: {found:?}");
    assert_eq!(found, vec![behind("archive")], "{case}");
}

/// The state and the archive two blocks back, and a WAL reset to the tip, so
/// it holds none of the blocks between.
#[test]
fn a_wal_that_cannot_replay_the_stores_is_discarded_only_when_asked() {
    let (node, blocks) = lagging(CrashAfter::Wal);
    let tip = point(&blocks[3]);
    let state = point(&blocks[1]);
    reset_wal(&node, &tip);

    let refused = node.run(&["data", "recover"]);
    let message = stderr_words(&refused);
    assert_eq!(code(&refused), Some(2), "{message}");
    assert!(
        message.contains(&format!("history starts at slot {}", tip.slot())),
        "{message}"
    );
    assert!(
        message.contains(&format!("state at slot {}", state.slot())),
        "{message}"
    );
    assert!(message.contains("--discard-wal"), "{message}");
    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(state.clone()), Some(state.slot()))
    );

    let before = files(&node.config.storage.path);
    let args = [
        "data",
        "recover",
        "--discard-wal",
        "--dry-run",
        "--format",
        "json",
    ];
    let dry_run = node.run(&args);
    assert_eq!(code(&dry_run), Some(0), "{}", stderr_words(&dry_run));
    assert_eq!(json(&dry_run)["action"], "discard_wal");
    assert_unchanged(&args, &before, &files(&node.config.storage.path));

    let discarded = node.run(&["data", "recover", "--discard-wal"]);
    assert_eq!(code(&discarded), Some(0), "{}", stderr_words(&discarded));
    assert!(
        stderr_words(&discarded).contains("rollback history is lost"),
        "{}",
        stderr_words(&discarded)
    );

    assert_eq!(
        store_positions(&node),
        (Some(state.clone()), Some(state.clone()), Some(state.slot()))
    );

    // The reset point is as far back as a rollback reaches, undoing nothing.
    let status = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
    assert_eq!(json(&status)["rollback_window"]["from_slot"], state.slot());
    assert_eq!(json(&status)["rollback_window"]["blocks"], 0);
}

/// The WAL discarded at the state, then the last two blocks synced again: a
/// reset point holds no block, so a rollback to it undoes both, as the window
/// says.
#[test]
fn a_rollback_window_past_a_reset_point_counts_every_block() {
    let (node, genesis, blocks) = fixture("");

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[..2].to_vec()).unwrap();
    feed_until_crash(&domain, &blocks[2..], CrashAfter::Wal);
    domain.shutdown().unwrap();
    drop(domain);

    let tip = point(&blocks[3]);
    let floor = point(&blocks[1]);
    reset_wal(&node, &tip);

    let discarded = node.run(&["data", "recover", "--discard-wal"]);
    assert_eq!(code(&discarded), Some(0), "{}", stderr_words(&discarded));

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[2..].to_vec()).unwrap();
    domain.shutdown().unwrap();
    drop(domain);

    let status = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
    let window = &json(&status)["rollback_window"];
    assert_eq!(window["from_slot"], floor.slot(), "{window}");
    assert_eq!(window["to_slot"], tip.slot(), "{window}");
    assert_eq!(window["blocks"], 2, "{window}");

    let (slot, hash) = (floor.slot().to_string(), hash_of(&floor));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(
        store_positions(&node),
        (Some(floor.clone()), Some(floor.clone()), Some(floor.slot()))
    );
}

/// A WAL emptied beside a state with a cursor, as a version wipe leaves it:
/// it held no rollback history, so recovery seeds it without the flag, as the
/// daemon would.
#[test]
fn a_wal_without_blocks_is_seeded_without_the_flag() {
    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    empty_wal(&node);

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(3), "{}", stdout(&status));

    let dry_run = node.run(&["data", "recover", "--dry-run", "--format", "json"]);
    assert_eq!(code(&dry_run), Some(0), "{}", stderr_words(&dry_run));
    assert_eq!(json(&dry_run)["action"], "seed_wal");
    assert_eq!(json(&dry_run)["gap"], serde_json::Value::Null);

    let output = node.run(&["data", "recover"]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(0), "{message}");
    assert!(!message.contains("rollback history is lost"), "{message}");

    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(tip.clone()), Some(tip.slot()))
    );

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
}

/// A WAL holding only Origin, as an interrupted in-place `rebuild-state`
/// leaves it, beside a state at the tip: the text calls it empty, as the
/// agreement line does, while the JSON keeps the slots it read.
#[test]
fn a_wal_holding_only_origin_reads_as_empty() {
    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    reset_wal(&node, &ChainPoint::Origin);

    let status = node.run(&["data", "status"]);
    let text = stdout(&status);
    assert_eq!(code(&status), Some(3), "{text}");
    assert!(text.contains("wal        empty"), "{text}");
    assert!(!text.contains("slot 0"), "{text}");
    assert!(
        text.contains("rollback   none: the WAL holds nothing past Origin"),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "the state, at slot {}, is ahead of the WAL, which is empty",
            tip.slot()
        )),
        "{text}"
    );

    let status = json(&node.run(&["data", "status", "--format", "json"]));
    assert_eq!(status["wal"]["start_slot"], 0, "{status}");
    assert_eq!(status["wal"]["tip_slot"], 0, "{status}");
    assert_eq!(status["rollback_window"], serde_json::Value::Null);
}

/// Genesis applied and no block yet, as a crash in a node's first block
/// leaves it: the state cursor at Origin reads as empty, as the WAL does.
#[test]
fn a_genesis_only_dataset_reads_as_empty() {
    let (node, genesis, blocks) = fixture("");

    let domain = start(&node, &genesis);
    feed_until_crash(&domain, &blocks[..1], CrashAfter::Compute);
    domain.shutdown().unwrap();
    drop(domain);

    assert_eq!(
        store_positions(&node),
        (Some(ChainPoint::Origin), Some(ChainPoint::Origin), None)
    );

    let status = node.run(&["data", "status"]);
    let text = stdout(&status);
    assert_eq!(code(&status), Some(0), "{text}");
    assert!(text.contains("wal        empty"), "{text}");
    assert!(text.contains("state      empty"), "{text}");
    assert!(!text.contains("slot 0"), "{text}");

    let status = json(&node.run(&["data", "status", "--format", "json"]));
    assert_eq!(status["state"]["tip_slot"], 0, "{status}");
}

/// Genesis applied, then every block the WAL committed and a crash kept from
/// the state: its cursor at Origin reads as empty, and the WAL replays into
/// it.
#[test]
fn a_state_at_origin_behind_the_wal_reads_as_empty_and_replays() {
    let (node, genesis, blocks) = fixture("");
    let tip = point(&blocks[3]);

    let domain = start(&node, &genesis);
    feed_until_crash(&domain, &blocks, CrashAfter::Wal);
    domain.shutdown().unwrap();
    drop(domain);

    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(ChainPoint::Origin), None)
    );

    let status = node.run(&["data", "status"]);
    let text = stdout(&status);
    assert_eq!(code(&status), Some(3), "{text}");
    assert!(text.contains("state      empty"), "{text}");
    assert!(
        text.contains(&format!(
            "the state, empty, is behind the WAL tip at slot {}",
            tip.slot()
        )),
        "{text}"
    );

    let output = node.run(&["data", "recover"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(tip.clone()), Some(tip.slot()))
    );
}

/// A state store emptied beside a WAL holding blocks from Origin: the state
/// never applied genesis, which the WAL does not hold, so recovery refuses
/// it, as the daemon does.
#[test]
fn a_state_without_a_cursor_is_refused() {
    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    empty_state(&node);

    let emptied = (Some(tip.clone()), None, Some(tip.slot()));
    assert_eq!(store_positions(&node), emptied);

    let dry_run = node.run(&["data", "recover", "--dry-run", "--format", "json"]);
    assert_eq!(code(&dry_run), Some(0), "{}", stderr_words(&dry_run));
    assert_eq!(json(&dry_run)["action"], "refuse");

    for args in [
        &["data", "recover"][..],
        &["data", "recover", "--discard-wal"],
    ] {
        let output = node.run(args);
        let message = stderr_words(&output);

        assert_eq!(code(&output), Some(1), "{args:?}: {message}");
        assert!(message.contains("the state has no cursor"), "{message}");
        assert!(message.contains("dolos data reset --yes"), "{message}");
        assert!(message.contains("dolos bootstrap"), "{message}");
        assert_eq!(store_positions(&node), emptied, "{args:?}");
    }
}

/// An archive with blocks under an empty state and an empty WAL, as an
/// interrupted state rebuild or store reset leaves them, stops a start before
/// it reaches for a peer, naming the rebuild that recovers the state from the
/// archive, which then does.
#[test]
#[cfg_attr(
    feature = "debug",
    ignore = "the debug feature's console subscriber panics a sync built without tokio_unstable"
)]
fn a_start_refuses_an_archive_without_a_state() {
    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    empty_state(&node);
    empty_wal(&node);

    let stranded = (None, None, Some(tip.slot()));
    assert_eq!(store_positions(&node), stranded);

    for args in [&["sync", "upstream"][..], &["daemon"], &["serve"]] {
        let output = node.run(args);
        let message = stderr_words(&output);

        assert_eq!(code(&output), Some(1), "{args:?}: {message}");
        assert!(!message.contains("panicked"), "{args:?}: {message}");
        for said in [
            format!("the archive holds blocks up to slot {}", tip.slot()),
            "the state has no cursor".to_string(),
            "rebuild the state from the archive with `dolos data rebuild`".to_string(),
            "`dolos data reset --yes`".to_string(),
            "`dolos bootstrap`".to_string(),
        ] {
            assert!(message.contains(&said), "{args:?}: {said:?} in {message}");
        }
        assert!(!message.contains("--continue"), "{args:?}: {message}");
        assert_eq!(store_positions(&node), stranded, "{args:?}");
    }

    #[cfg(feature = "utils")]
    {
        let output = node.run(&["data", "rebuild", "--yes"]);
        assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
        assert_eq!(
            store_positions(&node),
            (Some(tip.clone()), Some(tip.clone()), Some(tip.slot()))
        );
    }
}

/// The state at the tip, the archive two blocks back, and a WAL reset to the
/// tip: resetting the WAL to the state cannot fill the archive.
#[test]
fn an_archive_behind_the_state_is_refused_even_with_the_flag() {
    let (node, blocks) = lagging(CrashAfter::State);
    let tip = point(&blocks[3]);
    let archive = point(&blocks[1]).slot();
    reset_wal(&node, &tip);

    for args in [
        &["data", "recover"][..],
        &["data", "recover", "--discard-wal"],
    ] {
        let output = node.run(args);
        let message = stderr_words(&output);

        assert_eq!(code(&output), Some(1), "{args:?}: {message}");
        assert!(message.contains("is behind the state"), "{message}");
        assert!(message.contains("dolos data rebuild"), "{message}");
        assert!(message.contains("dolos data reset --yes"), "{message}");
        assert!(message.contains("dolos bootstrap"), "{message}");
        assert_eq!(
            store_positions(&node),
            (Some(tip.clone()), Some(tip.clone()), Some(archive)),
            "{args:?}"
        );
    }
}

/// Stamp the WAL `version`, its entries as they are, as a release reading
/// another version leaves it.
fn stamp_wal(node: &Node, version: u32) {
    use dolos_redb3::redb::{Database, TableDefinition};

    let db = Database::create(node.config.wal_path().unwrap()).unwrap();
    let wx = db.begin_write().unwrap();
    wx.open_table(TableDefinition::<&str, u32>::new("wal_metadata"))
        .unwrap()
        .insert("version", version)
        .unwrap();
    wx.commit().unwrap();
}

/// Replace the WAL entry at `at` with bytes no release decodes.
fn break_wal_entry(node: &Node, at: &ChainPoint) {
    use dolos_redb3::{
        redb::{Database, TableDefinition},
        wal::DbChainPoint,
    };

    let db = Database::create(node.config.wal_path().unwrap()).unwrap();
    let wx = db.begin_write().unwrap();
    wx.open_table(TableDefinition::<DbChainPoint, Vec<u8>>::new("wal"))
        .unwrap()
        .insert(DbChainPoint::from(at.clone()), vec![0xde, 0xad])
        .unwrap();
    wx.commit().unwrap();
}

/// A WAL this release can't read is kept while a store still needs a block
/// it holds: after a crash between the state's commit and the archive's, of
/// another version or failing to decode where the archive's replay reads
/// it, and under a state cursor holding only a slot. `data recover` stops,
/// saying why and what to do, and leaves the WAL byte for byte; its dry run
/// reads it as empty, warning that a writable open keeps it.
#[test]
fn a_wal_a_store_still_needs_is_kept_by_recover() {
    let reads = dolos_redb3::wal::CURRENT_WAL_VERSION;
    let mut cases = vec![];

    for version in [reads - 1, reads + 1] {
        let (node, _) = lagging(CrashAfter::State);
        stamp_wal(&node, version);
        cases.push((format!("version {version}"), node, "is behind the state"));
    }

    let (node, blocks) = lagging(CrashAfter::State);
    break_wal_entry(&node, &point(&blocks[2]));
    cases.push(("undecodable".into(), node, "is behind the state"));

    let (node, genesis, blocks) = fixture("");
    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[..3].to_vec()).unwrap();
    feed_until_crash(&domain, &blocks[3..], CrashAfter::Wal);
    domain.shutdown().unwrap();
    drop(domain);
    set_state_cursor(&node, ChainPoint::Slot(point(&blocks[3]).slot()));
    stamp_wal(&node, reads + 1);
    cases.push(("hashless".into(), node, "has no block hash"));

    for (case, node, why) in cases {
        let wal = node.config.wal_path().unwrap();
        let before = std::fs::read(&wal).unwrap();

        let dry_run = node.run(&["data", "recover", "--dry-run"]);
        let warned = stderr_words(&dry_run);
        assert!(
            warned.contains("a writable open keeps it"),
            "{case}: {warned}"
        );
        assert!(std::fs::read(&wal).unwrap() == before, "{case}: dry run");

        let output = node.run(&["data", "recover"]);
        let message = stderr_words(&output);
        assert_eq!(code(&output), Some(1), "{case}: {message}");

        for said in [
            "is kept as it is",
            why,
            "start that release once",
            "dolos data rebuild",
        ] {
            assert!(message.contains(said), "{case}: {said:?} in {message}");
        }

        assert!(
            std::fs::read(&wal).unwrap() == before,
            "{case}: the WAL changed"
        );
    }
}

/// After a crash before the state's commit, the state and the archive agree
/// and a start syncs the WAL's blocks again: a WAL of another version is
/// wiped, and `data recover` seeds it at the state cursor.
#[test]
fn a_wal_no_store_needs_is_reset_by_recover() {
    let (node, blocks) = lagging(CrashAfter::Wal);
    let at = point(&blocks[1]);
    stamp_wal(&node, dolos_redb3::wal::CURRENT_WAL_VERSION + 1);

    let output = node.run(&["data", "recover", "--format", "json"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(json(&output)["action"], "seed_wal");

    assert_eq!(
        store_positions(&node),
        (Some(at.clone()), Some(at.clone()), Some(at.slot()))
    );
}

/// A Byron boundary block and the main block sharing its slot, past the
/// synced blocks, in the WAL, and the state at the main block, as a crash
/// before the main block's archive commit leaves them. An archive holding
/// only the boundary block lacks the main one at its own tip slot, so
/// `data recover` keeps a WAL of another version byte for byte; with both
/// archived, it resets it and seeds it at the state cursor.
#[test]
fn a_wal_holding_the_block_an_archive_lacks_at_its_tip_slot_is_kept() {
    for archived_main in [false, true] {
        let (node, blocks) = synced();
        let tip = point(blocks.last().unwrap());
        let [(ebb, ebb_block), (main, main_block)] = boundary_pair(&tip, blocks.len() as u64);
        assert_eq!(ebb.slot(), main.slot());

        let entry = |block: &RawBlock| LogValue::<CardanoDelta> {
            block: block.to_vec(),
            delta: vec![],
            inputs: Default::default(),
        };

        let stores = open_data_stores(&node.config);
        stores
            .wal
            .append_entries(vec![
                (ebb.clone(), entry(&ebb_block)),
                (main.clone(), entry(&main_block)),
            ])
            .unwrap();

        let writer = stores.archive.start_writer().unwrap();
        writer.apply(&ebb, &ebb_block).unwrap();
        if archived_main {
            writer.apply(&main, &main_block).unwrap();
        }
        writer.commit().unwrap();

        let writer = stores.state.start_writer().unwrap();
        writer.set_cursor(main.clone()).unwrap();
        writer.commit().unwrap();

        stores.state.shutdown().unwrap();
        stores.archive.shutdown().unwrap();
        stores.wal.shutdown().unwrap();
        drop(stores);

        stamp_wal(&node, dolos_redb3::wal::CURRENT_WAL_VERSION + 1);
        let wal = node.config.wal_path().unwrap();
        let before = std::fs::read(&wal).unwrap();

        let output = node.run(&["data", "recover", "--format", "json"]);
        let message = stderr_words(&output);

        if archived_main {
            assert_eq!(code(&output), Some(0), "{message}");
            assert_eq!(json(&output)["action"], "seed_wal");
            assert_eq!(store_positions(&node).0, Some(main));
            continue;
        }

        assert_eq!(code(&output), Some(1), "{message}");

        let lacks = format!(
            "the archive, at slot {}, lacks the block the state applied there",
            main.slot()
        );

        for said in ["is kept as it is", &lacks, "start that release once"] {
            assert!(message.contains(said), "{said:?} in {message}");
        }

        assert!(std::fs::read(&wal).unwrap() == before, "the WAL changed");
    }
}

/// A start, as `sync upstream` makes one, stops on a WAL a store still needs
/// before it reaches for a peer, and leaves it byte for byte.
#[test]
#[cfg_attr(
    feature = "debug",
    ignore = "the debug feature's console subscriber panics a sync built without tokio_unstable"
)]
fn a_start_stops_on_a_wal_a_store_still_needs() {
    let (node, _) = lagging(CrashAfter::State);
    stamp_wal(&node, dolos_redb3::wal::CURRENT_WAL_VERSION + 1);

    let wal = node.config.wal_path().unwrap();
    let before = std::fs::read(&wal).unwrap();

    let output = node.run(&["sync", "upstream"]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(1), "{message}");

    for said in [
        "is kept as it is",
        "is behind the state",
        "start that release once",
    ] {
        assert!(message.contains(said), "{said:?} in {message}");
    }

    assert!(std::fs::read(&wal).unwrap() == before, "the WAL changed");
}

/// A WAL of another version that no store needs is reset, and the start
/// seeds it at the state cursor: one point, with none before it to roll back
/// to. A peer past that point that doesn't hold it, as after a fork dropped
/// the node's last block, ends `sync upstream` at its first answer, naming a
/// forced bootstrap as the fix.
#[test]
#[cfg_attr(
    feature = "debug",
    ignore = "the debug feature's console subscriber panics a sync built without tokio_unstable"
)]
fn a_reset_wal_whose_point_a_fork_dropped_stops_the_sync_naming_a_forced_bootstrap() {
    use dolos_testing::peer::{PeerFixture, PeerOptions};

    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    stamp_wal(&node, dolos_redb3::wal::CURRENT_WAL_VERSION + 1);

    // The fixture's chain has another block at every slot, and one past the
    // node's tip.
    let peer = PeerFixture::start(
        "127.0.0.1:0",
        2,
        PeerOptions {
            initial_blocks: tip.slot() + 1,
            ..Default::default()
        },
    )
    .unwrap();

    let config_path = node.config_path();
    let mut document: toml::Value =
        toml::from_str(&std::fs::read_to_string(&config_path).unwrap()).unwrap();
    document["upstream"] =
        toml::from_str(&format!("peer_address = \"{}\"", peer.address())).unwrap();
    document.as_table_mut().unwrap().insert(
        "sync".into(),
        toml::from_str("retry = { max_retries = 3, backoff_unit_seconds = 0 }").unwrap(),
    );
    std::fs::write(&config_path, toml::to_string(&document).unwrap()).unwrap();

    let output = node.run(&["sync", "upstream"]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(1), "{message}");

    for said in [
        format!("the WAL holds only {tip}, with no earlier point to roll back to"),
        format!("the peer, past it at {}, does not hold it", peer.tip()),
        "`dolos data reset --yes`".to_string(),
        "`dolos bootstrap`".to_string(),
    ] {
        assert!(message.contains(&said), "{said:?} in {message}");
    }

    assert_eq!(peer.intersects(), 1, "no retry: {message}");
    assert_eq!(store_positions(&node).0, Some(tip));
}

#[test]
fn a_rollback_moves_every_store_to_the_point() {
    let (node, blocks) = synced();
    let tip = point(&blocks[3]);
    let to = point(&blocks[1]);
    let slot = to.slot().to_string();
    let hash = hash_of(&to);

    let before = files(&node.config.storage.path);
    let unconfirmed = ["data", "rollback", "--slot", &slot, "--hash", &hash];
    let output = node.run(&unconfirmed);
    assert_eq!(code(&output), Some(2), "{}", stderr_words(&output));
    assert!(stderr_words(&output).contains("--yes"));
    assert_unchanged(&unconfirmed, &before, &files(&node.config.storage.path));

    // The tip's slot under another block's hash: not a point the WAL holds.
    let elsewhere = hash_of(&point(&blocks[0]));
    let tip_slot = tip.slot().to_string();
    let outside = [
        "data", "rollback", "--slot", &tip_slot, "--hash", &elsewhere, "--yes",
    ];
    let output = node.run(&outside);
    assert_eq!(code(&output), Some(1), "{}", stderr_words(&output));
    assert!(stderr_words(&output).contains("is not in the WAL"));
    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(tip.clone()), Some(tip.slot()))
    );

    // The all-zero point, which names the WAL's Origin entry, not a block.
    let zeros = "0".repeat(64);
    let origin = ["data", "rollback", "--slot", "0", "--hash", &zeros, "--yes"];
    let output = node.run(&origin);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(1), "{message}");
    assert!(message.contains("is not in the WAL"), "{message}");
    assert!(
        message.contains(&format!("holds slot {}", point(&blocks[0]).slot())),
        "{message}"
    );
    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(tip.clone()), Some(tip.slot()))
    );

    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));

    assert_eq!(
        store_positions(&node),
        (Some(to.clone()), Some(to.clone()), Some(to.slot()))
    );

    let status = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
    assert_eq!(json(&status)["rollback_window"]["blocks"], 1);
}

/// The WAL and the state rolled back past the archive, which keeps its later
/// blocks: only a sync past the archive tip brings the stores together, and
/// rollback and recovery both say so.
#[test]
fn an_archive_ahead_of_the_wal_points_to_a_sync() {
    let (node, genesis, blocks) = synced_on("");
    let to = point(&blocks[1]);
    let archive = point(&blocks[3]).slot();
    roll_back_past_the_archive(&node, &genesis, &to);

    assert_eq!(
        store_positions(&node),
        (Some(to.clone()), Some(to.clone()), Some(archive))
    );

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(3), "{}", stdout(&status));
    assert!(stdout(&status).contains("is ahead of the WAL tip"));

    let first = point(&blocks[0]);
    let (slot, hash) = (first.slot().to_string(), hash_of(&first));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(1), "{message}");
    assert!(message.contains("dolos sync upstream"), "{message}");
    assert!(!message.contains("data recover"), "{message}");

    let output = node.run(&["data", "recover"]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(0), "{message}");
    assert!(message.contains("dolos sync upstream"), "{message}");

    assert_eq!(
        store_positions(&node),
        (Some(to.clone()), Some(to.clone()), Some(archive))
    );
}

/// An ephemeral archive holds only what the running node refills from the
/// WAL, so no command weighs the stores against it.
#[test]
fn an_ephemeral_archive_is_left_out() {
    let (node, _, blocks) = synced_on(EPHEMERAL_ARCHIVE);
    let to = point(&blocks[1]);

    let status = node.run(&["data", "status", "--format", "json"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
    assert_eq!(json(&status)["archive_kept"], false);

    let (slot, hash) = (to.slot().to_string(), hash_of(&to));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(store_positions(&node), (Some(to.clone()), Some(to), None));

    // A lag the WAL cannot cover is discarded without an archive to refuse it.
    let (node, blocks) = lagging_on(CrashAfter::Wal, EPHEMERAL_ARCHIVE);
    let state = point(&blocks[1]);
    reset_wal(&node, &point(&blocks[3]));

    let output = node.run(&["data", "recover", "--discard-wal"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(
        store_positions(&node),
        (Some(state.clone()), Some(state), None)
    );
}

/// A lag the WAL covers, over a dataset that keeps no archive, is replayed
/// into the state alone, with no archive left to report behind.
#[test]
fn a_replay_without_a_kept_archive_reaches_the_state_alone() {
    for tables in [EPHEMERAL_ARCHIVE, NO_HISTORY] {
        let (node, blocks) = lagging_on(CrashAfter::Wal, tables);
        let tip = point(&blocks[3]);

        let dry_run = node.run(&["data", "recover", "--dry-run", "--format", "json"]);
        assert_eq!(
            code(&dry_run),
            Some(0),
            "{tables}{}",
            stderr_words(&dry_run)
        );
        let plan = json(&dry_run);
        assert_eq!(plan["action"], "replay", "{tables}{plan}");
        assert_eq!(plan["steps"].as_array().unwrap().len(), 1, "{tables}{plan}");
        assert_eq!(plan["steps"][0]["store"], "state", "{tables}{plan}");

        let output = node.run(&["data", "recover"]);
        let message = stderr_words(&output);
        assert_eq!(code(&output), Some(0), "{tables}{message}");
        assert!(!message.contains("ERROR"), "{tables}{message}");
        assert!(!message.contains("still behind"), "{tables}{message}");
        assert_eq!(
            store_positions(&node),
            (Some(tip.clone()), Some(tip), None),
            "{tables}"
        );

        let status = node.run(&["data", "status"]);
        assert_eq!(code(&status), Some(0), "{tables}{}", stdout(&status));
    }
}

#[test]
fn a_rollback_refuses_stores_behind_the_wal() {
    let (node, blocks) = lagging(CrashAfter::Wal);
    let to = point(&blocks[1]);
    let slot = to.slot().to_string();
    let hash = hash_of(&to);

    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    let message = stderr_words(&output);

    assert_eq!(code(&output), Some(1), "{message}");
    assert!(message.contains("the stores disagree"), "{message}");
    assert!(message.contains("dolos data recover"), "{message}");
    assert_eq!(
        store_positions(&node),
        (Some(point(&blocks[3])), Some(to.clone()), Some(to.slot()))
    );
}

/// The WAL and the state at the tip, the archive behind them: recovery, not
/// a sync, brings the archive up, so that is the remedy a rollback names.
#[test]
fn a_rollback_with_only_the_archive_behind_points_to_recover() {
    let (node, blocks) = lagging(CrashAfter::State);
    let tip = point(&blocks[3]);
    let to = point(&blocks[1]);

    let (slot, hash) = (to.slot().to_string(), hash_of(&to));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(1), "{message}");
    assert!(message.contains("archive, at slot"), "{message}");
    assert!(message.contains("is behind the WAL tip"), "{message}");
    assert!(message.contains("dolos data recover"), "{message}");
    assert!(!message.contains("sync upstream"), "{message}");
    assert_eq!(
        store_positions(&node),
        (Some(tip.clone()), Some(tip), Some(to.slot()))
    );
}

/// The four blocks synced over a rolling archive and housekeeping run: the
/// archive keeps the last two, and the WAL, pruned past Origin, all four.
fn rolling() -> (Node, Vec<RawBlock>) {
    let (node, genesis, blocks) = fixture(ROLLING);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks.clone()).unwrap();
    domain.drain_housekeeping(Some(10)).unwrap();
    // As housekeeping prunes it on a chain long enough to drop Origin.
    domain.wal().prune_history(3, None).unwrap();
    domain.shutdown().unwrap();

    (node, blocks)
}

/// A rollback past a rolling archive's first block empties it. It keeps only
/// the latest blocks, so recovery refills it from the WAL, as a boot does,
/// and the rest of the window stays open.
#[test]
fn an_emptied_rolling_archive_is_refilled_from_the_wal() {
    let (node, blocks) = rolling();
    let to = point(&blocks[1]);

    let (slot, hash) = (to.slot().to_string(), hash_of(&to));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(
        store_positions(&node),
        (Some(to.clone()), Some(to.clone()), None)
    );

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(3), "{}", stdout(&status));

    let dry_run = node.run(&["data", "recover", "--dry-run", "--format", "json"]);
    let plan = json(&dry_run);
    assert_eq!(plan["action"], "replay", "{plan}");
    assert_eq!(plan["steps"][0]["store"], "archive", "{plan}");
    assert_eq!(plan["steps"][0]["covered"], true, "{plan}");

    let output = node.run(&["data", "recover"]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(0), "{message}");
    assert!(!message.contains("ERROR"), "{message}");
    assert_eq!(
        store_positions(&node),
        (Some(to.clone()), Some(to.clone()), Some(to.slot()))
    );

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));

    let first = point(&blocks[0]);
    let (slot, hash) = (first.slot().to_string(), hash_of(&first));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
}

/// A rollback to a reset point a rolling archive pruned past empties it, and
/// leaves the WAL no block to refill it with: recovery leaves it to a sync,
/// which brings the stores together.
#[test]
fn an_emptied_rolling_archive_with_nothing_to_replay_waits_for_a_sync() {
    let (node, genesis, blocks) = fixture(ROLLING);
    let reset = point(&blocks[0]);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[..1].to_vec()).unwrap();
    domain.shutdown().unwrap();
    drop(domain);

    reset_wal(&node, &reset);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[1..3].to_vec()).unwrap();
    domain.drain_housekeeping(Some(10)).unwrap();
    domain.shutdown().unwrap();
    drop(domain);

    let (slot, hash) = (reset.slot().to_string(), hash_of(&reset));
    let output = node.run(&[
        "data", "rollback", "--slot", &slot, "--hash", &hash, "--yes",
    ]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));

    let emptied = (Some(reset.clone()), Some(reset.clone()), None);
    assert_eq!(store_positions(&node), emptied);

    let output = node.run(&["data", "recover", "--format", "json"]);
    let message = stderr_words(&output);
    assert_eq!(code(&output), Some(0), "{message}");
    assert_eq!(json(&output)["action"], "none");
    assert!(message.contains("dolos sync upstream"), "{message}");
    assert_eq!(store_positions(&node), emptied);

    let domain = start(&node, &genesis);
    domain.roll_forward_batch(blocks[1..].to_vec()).unwrap();
    domain.shutdown().unwrap();
    drop(domain);

    let status = node.run(&["data", "status"]);
    assert_eq!(code(&status), Some(0), "{}", stdout(&status));
}

#[cfg(feature = "utils")]
#[test]
fn a_dump_is_bounded_by_its_limit() {
    let (node, blocks) = synced();

    let output = node.run(&["data", "dump", "wal", "--limit", "2", "--format", "json"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));

    let records: Vec<serde_json::Value> = stdout(&output)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 2, "{}", stdout(&output));

    for record in &records {
        for field in ["slot", "hash", "block_size", "state_deltas", "inputs"] {
            assert!(record.get(field).is_some(), "{field}: {record}");
        }
    }

    // Origin, then every block.
    let output = node.run(&["data", "dump", "wal", "--limit", "0", "--format", "json"]);
    assert_eq!(stdout(&output).lines().count(), blocks.len() + 1);

    let start = point(&blocks[2]).slot().to_string();
    let output = node.run(&["data", "dump", "wal", "--start", &start, "--format", "json"]);
    let first: serde_json::Value =
        serde_json::from_str(stdout(&output).lines().next().unwrap()).unwrap();
    assert_eq!(first["slot"], point(&blocks[2]).slot());
    assert_eq!(first["hash"], hash_of(&point(&blocks[2])));
}

/// Data rows of the text tables in `text`, and how many tables hold them.
#[cfg(feature = "utils")]
fn table_rows(text: &str) -> (usize, usize) {
    let tables = text.lines().filter(|line| line.contains("Slot")).count();
    let rows = text.lines().filter(|line| line.starts_with("| ")).count();

    (rows - tables, tables)
}

#[cfg(feature = "utils")]
#[test]
fn a_dump_is_bounded_unless_told_otherwise() {
    let (node, blocks) = synced();
    let padding = 1100;
    pad_wal(&node, &point(&blocks[3]), padding);

    // Origin, every block, then the padding.
    let entries = 1 + blocks.len() + padding as usize;

    let output = node.run(&["data", "dump", "wal", "--format", "json"]);
    assert_eq!(stdout(&output).lines().count(), 100);

    let output = node.run(&["data", "dump", "wal", "--limit", "0", "--format", "json"]);
    assert_eq!(stdout(&output).lines().count(), entries);

    let output = node.run(&["data", "dump", "wal"]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(table_rows(&stdout(&output)), (100, 1));

    // A bounded dump is one table, however long.
    let output = node.run(&["data", "dump", "wal", "--limit", "1050"]);
    assert_eq!(table_rows(&stdout(&output)), (1050, 1));

    // Every entry, a table at a time.
    let output = node.run(&["data", "dump", "wal", "--limit", "0"]);
    assert_eq!(table_rows(&stdout(&output)), (entries, 2));
}

/// The long options a command's `--help` lists, in order.
fn listed_options(help: &str) -> Vec<&str> {
    help.lines()
        .skip_while(|line| !line.starts_with("Options:"))
        .skip(1)
        .filter(|line| line.trim_start().starts_with('-'))
        .filter_map(|line| line.split_whitespace().find(|word| word.starts_with("--")))
        .collect()
}

#[test]
fn upstream_takes_only_peer_and_stop_epoch_and_daemon_no_stop_flag() {
    let node = Node::new();

    let output = node.run(&["sync", "upstream", "--help"]);
    assert_eq!(code(&output), Some(0));
    assert_eq!(
        listed_options(&stdout(&output)),
        ["--peer", "--stop-epoch", "--config", "--help"],
        "{}",
        stdout(&output)
    );

    let output = node.run(&["daemon", "--help"]);
    assert_eq!(code(&output), Some(0));
    assert_eq!(
        listed_options(&stdout(&output)),
        ["--config", "--help"],
        "{}",
        stdout(&output)
    );

    for removed in [
        &["daemon", "--stop-epoch", "1"][..],
        &["daemon", "--until-tip"],
        &["daemon", "--max-blocks", "1"],
        &["sync", "upstream", "--follow"],
        &["sync", "upstream", "--until-tip"],
        &["sync", "catchup"],
    ] {
        let output = node.run(removed);
        assert_eq!(code(&output), Some(2), "{removed:?}");
    }
}

/// A node whose upstream is an emulator.
fn emulator_node() -> Node {
    let node = Node::new();
    node.write_chain(&node.custom_chain(2, Vec::new()));

    let config_path = node.config_path();
    let mut document: toml::Value =
        toml::from_str(&std::fs::read_to_string(&config_path).unwrap()).unwrap();
    document["upstream"] =
        toml::from_str("type = \"emulator\"\nblock_production_interval = 1").unwrap();
    std::fs::write(&config_path, toml::to_string(&document).unwrap()).unwrap();

    node
}

/// An emulator produces the chain itself: there is no upstream tip to catch
/// up to, so only `--stop-epoch` or `--peer` runs `sync upstream` on one.
#[test]
fn upstream_refuses_an_emulator_without_stop_epoch_or_peer() {
    let node = emulator_node();

    let output = node.run(&["sync", "upstream"]);
    assert_eq!(code(&output), Some(2), "{}", stderr_words(&output));
    assert!(
        stderr_words(&output).contains("an emulator upstream has no tip to catch up to"),
        "{}",
        stderr_words(&output)
    );
    assert!(
        !stderr_words(&output).contains("--follow"),
        "{}",
        stderr_words(&output)
    );
    assert!(
        !node.root.path().join("data").exists(),
        "the refusal opened the stores"
    );
}

/// `--peer` overrides `[upstream]` (peer or emulator) for this run only and
/// leaves `dolos.toml` untouched.
#[test]
#[cfg_attr(
    feature = "debug",
    ignore = "the debug feature's console subscriber panics a sync built without tokio_unstable"
)]
fn upstream_peer_overrides_configured_upstream() {
    use dolos_testing::peer::{PeerFixture, PeerOptions};

    let peer = PeerFixture::start(
        "127.0.0.1:0",
        2,
        PeerOptions {
            initial_blocks: 5,
            ..Default::default()
        },
    )
    .unwrap();
    let peer_addr = peer.address().to_string();

    // Case 1: overrides a configured unreachable peer.
    let node = Node::new();
    let config_path = node.config_path();
    let mut document: toml::Value =
        toml::from_str(&std::fs::read_to_string(&config_path).unwrap()).unwrap();
    document["upstream"] = toml::from_str("peer_address = \"127.0.0.1:1\"").unwrap();
    document.as_table_mut().unwrap().insert(
        "sync".into(),
        toml::from_str("retry = { max_retries = 0, backoff_unit_seconds = 0 }").unwrap(),
    );
    let config_before = toml::to_string(&document).unwrap();
    std::fs::write(&config_path, &config_before).unwrap();

    let output = node.run(&["sync", "upstream", "--peer", &peer_addr]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(store_positions(&node).0, Some(peer.tip()));
    assert_eq!(
        std::fs::read_to_string(&config_path).unwrap(),
        config_before
    );

    // Case 2: overrides a configured emulator (no --stop-epoch needed).
    let emu = emulator_node();
    let emu_config_before = std::fs::read_to_string(emu.config_path()).unwrap();
    let output = emu.run(&["sync", "upstream", "--peer", &peer_addr]);
    assert_eq!(code(&output), Some(0), "{}", stderr_words(&output));
    assert_eq!(store_positions(&emu).0, Some(peer.tip()));
    assert_eq!(
        std::fs::read_to_string(emu.config_path()).unwrap(),
        emu_config_before
    );

    // Case 3: empty --peer is a usage error and creates no data directory.
    let empty = Node::new();
    let output = empty.run(&["sync", "upstream", "--peer", ""]);
    assert_eq!(code(&output), Some(2), "{}", stderr_words(&output));
    assert!(!empty.root.path().join("data").exists());
}

/// Shorten the emulator node's epochs to `slots`, with a security parameter
/// and an active slot coefficient whose stability windows fit in one.
fn shorten_epochs(node: &Node, slots: u64) {
    let edit = |file: &str, change: &dyn Fn(&mut serde_json::Value)| {
        let path = node.root.path().join(file);
        let mut genesis = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        change(&mut genesis);
        std::fs::write(&path, serde_json::to_string(&genesis).unwrap()).unwrap();
    };

    edit("shelley.json", &|genesis| {
        genesis["epochLength"] = slots.into();
        genesis["securityParam"] = 1.into();
        genesis["activeSlotsCoeff"] = 0.5.into();
    });

    edit("byron.json", &|genesis| {
        genesis["protocolConsts"]["k"] = 1.into();
    });
}

/// With a stop epoch, `sync upstream` syncs from an emulator until the ledger
/// reaches it, and exits 0: the emulator is not refused, and its run has no
/// catch-up target to wait for.
#[test]
#[cfg_attr(
    feature = "debug",
    ignore = "the debug feature's console subscriber panics a sync built without tokio_unstable"
)]
fn upstream_syncs_from_an_emulator_to_a_stop_epoch() {
    let node = emulator_node();
    shorten_epochs(&node, 10);

    let log = node.root.path().join("upstream.log");

    let mut child = spawn(
        std::process::Command::new(env!("CARGO_BIN_EXE_dolos"))
            .arg("--config")
            .arg(node.config_path())
            .args(["sync", "upstream", "--stop-epoch", "1"])
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap()),
    );

    // One block a second, ten slots an epoch.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }

        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("{}", std::fs::read_to_string(&log).unwrap());
        }

        std::thread::sleep(std::time::Duration::from_millis(100));
    };

    let log = std::fs::read_to_string(&log).unwrap();
    assert!(status.success(), "{status}: {log}");
    assert!(!log.contains("target:"), "{log}");
}

/// The commands under `dolos sync --help`.
fn listed_commands(help: &str) -> Vec<&str> {
    help.lines()
        .skip_while(|line| !line.starts_with("Commands:"))
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.strip_prefix("  "))
        .filter(|line| !line.starts_with(' '))
        .filter_map(|line| line.split_whitespace().next())
        .collect()
}

#[test]
fn sync_lists_its_commands_and_runs_none_bare() {
    let node = Node::new();
    let expected = [
        "upstream",
        #[cfg(feature = "mithril")]
        "mithril",
        "immutabledb",
        "help",
    ];

    let output = node.run(&["sync", "--help"]);
    assert_eq!(code(&output), Some(0));
    assert_eq!(
        listed_commands(&stdout(&output)),
        expected,
        "{}",
        stdout(&output)
    );

    let output = node.run(&["sync"]);
    let help = String::from_utf8_lossy(&output.stderr);
    assert_eq!(code(&output), Some(2), "{help}");
    assert_eq!(listed_commands(&help), expected, "{help}");

    for removed in [
        &["sync", "--until-tip"][..],
        &["sync", "catchup"],
        &["sync", "status"],
        &["sync", "recover"],
        &["sync", "dump"],
        &["sync", "rollback"],
        &["sync", "upstream", "--follow"],
        &["sync", "upstream", "--max-blocks", "1"],
    ] {
        let output = node.run(removed);
        assert_eq!(code(&output), Some(2), "{removed:?}");
    }
}
