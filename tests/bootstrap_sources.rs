//! `dolos bootstrap` over its three sources, end to end against real on-disk
//! stores: a local ImmutableDB, the same database through the Mithril path with
//! its download and verification skipped, and a directory snapshot. One
//! existing-data policy holds for all of them.

mod node;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use dolos_core::{
    config::CustomUtxo, ArchiveStore as _, ChainPoint, RawBlock, StateStore as _, WalStore as _,
};
use dolos_testing::{
    blocks::write_immutable_chunks,
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
};
use node::{assert_ok, Node};
use pallas::ledger::traverse::MultiEraBlock;

/// The network magic of the preview genesis files a [`Node`] writes.
const MAGIC: u32 = 2;

/// A synthetic chain from the origin, which a replay of the ImmutableDB reads
/// from its first block, written as a Cardano node database.
struct Fixture {
    blocks: Vec<RawBlock>,
    utxos: Vec<CustomUtxo>,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self::over(SyntheticBlockConfig {
            block_count: 6,
            txs_per_block: 2,
            slot: 0,
            start_block: 0,
            ..Default::default()
        })
    }

    /// Blocks half an epoch apart, so the chain enters epochs 1 and 2 on its
    /// way to the tip. Their txs carry no certificates, which a chain before
    /// Conway can't carry across a boundary, and each seed pays exactly the
    /// fee of 7, so the pots hold at each boundary.
    fn spanning_epochs() -> Self {
        Self::over(SyntheticBlockConfig {
            block_count: 6,
            txs_per_block: 2,
            slot: 0,
            start_block: 0,
            slot_step: 43_200,
            plain_txs: true,
            seed_amount: dolos_testing::MIN_UTXO_AMOUNT + 7,
            ..Default::default()
        })
    }

    fn over(config: SyntheticBlockConfig) -> Self {
        let (blocks, _, chain) = build_synthetic_blocks(config);

        let fixture = Self {
            blocks,
            utxos: chain.custom_utxos,
            dir: tempfile::tempdir().unwrap(),
        };

        fixture.write(fixture.blocks.len(), MAGIC.into());

        fixture
    }

    /// The database directory `--source` names.
    fn db(&self) -> PathBuf {
        self.dir.path().join("db")
    }

    fn source(&self) -> String {
        self.db().display().to_string()
    }

    /// Write the database over the first `count` blocks, recording `magic`.
    fn write(&self, count: usize, magic: u64) {
        self.write_at(&self.db(), &[&self.blocks[..count]], magic);
    }

    /// Write a database of `chunks` at `db`, recording `magic`.
    fn write_at(&self, db: &Path, chunks: &[&[RawBlock]], magic: u64) {
        let immutable = db.join("immutable");
        let _ = std::fs::remove_dir_all(&immutable);
        std::fs::create_dir_all(&immutable).unwrap();
        write_immutable_chunks(&immutable, chunks);
        std::fs::write(db.join("protocolMagicId"), magic.to_string()).unwrap();
    }

    /// The first block the chain holds in `epoch`, as the ledger `node`
    /// replayed it into counts epochs: where a stop at `epoch` leaves it.
    fn first_in_epoch(&self, node: &Node, epoch: u64) -> ChainPoint {
        let state = dolos::storage::open_state_store(&node.config).unwrap();
        let start = dolos_cardano::eras::load_chain_summary_from_state(&state)
            .unwrap()
            .epoch_start(epoch);
        drop(state);

        (0..self.blocks.len())
            .map(|index| self.point(index))
            .find(|point| point.slot() >= start)
            .expect("the chain reaches the epoch")
    }

    /// An empty node on the chain's network, whose genesis seeds what the
    /// chain spends.
    fn node(&self) -> Node {
        let mut node = Node::new();
        node.config.chain = node.custom_chain(MAGIC, self.utxos.clone());
        node.write_chain(&node.config.chain);
        node
    }

    fn point(&self, index: usize) -> ChainPoint {
        let block = MultiEraBlock::decode(&self.blocks[index]).unwrap();
        ChainPoint::Specific(block.slot(), block.hash())
    }

    fn tip(&self) -> ChainPoint {
        self.point(self.blocks.len() - 1)
    }

    fn bodies(&self, count: usize) -> Vec<Vec<u8>> {
        self.blocks[..count]
            .iter()
            .map(|body| body.as_ref().clone())
            .collect()
    }

    /// `node` replayed from the database over the first `count` blocks: data
    /// a bootstrap then finds in storage.
    fn populate(&self, node: &Node, count: usize) {
        self.write(count, MAGIC.into());
        assert_ok(&immutabledb(node, &self.source(), &[]));
        self.write(self.blocks.len(), MAGIC.into());

        assert_eq!(contents(node).cursor, Some(self.point(count - 1)));
    }
}

/// `dolos sync immutabledb <source> <extra>`.
fn immutabledb(node: &Node, source: &str, extra: &[&str]) -> std::process::Output {
    let mut args = vec!["sync", "immutabledb", source];
    args.extend_from_slice(extra);
    node.run(&args)
}

/// `sync mithril` over a database already on disk, with no download and
/// no certificate check.
#[cfg(feature = "mithril")]
fn mithril(node: &Node, source: &str, extra: &[&str]) -> std::process::Output {
    let mut args = vec![
        "sync",
        "mithril",
        "--skip-download",
        "--skip-validation",
        "--download-dir",
        source,
        "--aggregator",
        "https://aggregator.invalid",
        "--genesis-vkey",
        "5b31",
    ];
    args.extend_from_slice(extra);
    node.run(&args)
}

/// What a node holds, read with every store closed again afterwards.
#[derive(Debug, PartialEq, Eq)]
struct Contents {
    cursor: Option<ChainPoint>,
    blocks: Vec<Vec<u8>>,
    utxos: usize,
    wal: Option<ChainPoint>,
}

fn contents(node: &Node) -> Contents {
    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();

    let contents = Contents {
        cursor: stores.state.read_cursor().unwrap(),
        blocks: stores
            .archive
            .get_range(None, None)
            .unwrap()
            .map(|(_, body)| body.to_vec())
            .collect(),
        utxos: stores.state.iter_utxos().unwrap().count(),
        wal: stores.wal.find_tip().unwrap().map(|(point, _)| point),
    };

    drop(stores);

    contents
}

/// Every file under `dir`, by its path relative to `dir`, with its bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];

    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();

            if path.is_dir() {
                pending.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                files.insert(path.strip_prefix(dir).unwrap().to_path_buf(), bytes);
            }
        }
    }

    files
}

/// The node reports healthy at `tip`: `data status` finds its WAL intact and
/// the stores in agreement, and the WAL, state and archive all stand on `tip`.
fn assert_healthy_at(node: &Node, tip: &ChainPoint) {
    let status = node.run(&["data", "status", "--format", "json"]);
    let summary: dolos::cli::DataSummary = serde_json::from_str(&assert_ok(&status)).unwrap();

    assert_eq!(summary.wal.tip_slot, Some(tip.slot()));
    assert_eq!(summary.state.tip_slot, Some(tip.slot()));
    assert_eq!(summary.archive.tip_slot, Some(tip.slot()));
}

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// [`stderr`] with miette's wrapping undone: its lines joined without the
/// bar that starts each wrapped one, a space apart unless miette broke the
/// line at a hyphen, and its words one space apart.
fn said(output: &std::process::Output) -> String {
    let mut said = String::new();

    for line in stderr(output).lines() {
        if !said.is_empty() && !said.ends_with('-') {
            said.push(' ');
        }

        said.push_str(line.trim().trim_start_matches('│').trim_start());
    }

    said.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn an_immutabledb_replay_reaches_the_tip_and_leaves_its_source_alone() {
    let fixture = Fixture::new();
    let node = fixture.node();

    let before = files(&fixture.db());

    assert_ok(&immutabledb(
        &node,
        &fixture.source(),
        &["--chunk-size", "4"],
    ));

    assert_eq!(
        files(&fixture.db()),
        before,
        "the replay wrote under its source"
    );

    let replayed = contents(&node);
    assert_eq!(replayed.cursor, Some(fixture.tip()));
    assert_eq!(replayed.blocks, fixture.bodies(fixture.blocks.len()));
    assert!(replayed.utxos > 0, "no utxos");

    assert_healthy_at(&node, &fixture.tip());
}

/// The Mithril path, past the download and verification it skips here, is
/// the same replay: over the same database it leaves the same node.
#[cfg(feature = "mithril")]
#[test]
fn mithril_replays_through_the_immutabledb_path() {
    let fixture = Fixture::new();

    let replayed = fixture.node();
    assert_ok(&immutabledb(&replayed, &fixture.source(), &[]));

    let downloaded = fixture.node();
    assert_ok(&mithril(
        &downloaded,
        &fixture.source(),
        &["--retain-snapshot"],
    ));

    assert_eq!(contents(&downloaded), contents(&replayed));
    assert!(
        fixture.db().join("immutable").is_dir(),
        "the database was removed"
    );

    assert_healthy_at(&downloaded, &fixture.tip());
}

#[test]
fn a_snapshot_restores_through_bootstrap() {
    let synced = Node::new();
    synced.sync();
    synced.stand_at_boundary();

    let snapshot = synced.root.path().join("snapshot");
    synced.write_snapshot(&snapshot);

    let restored = Node::new();
    let stdout = assert_ok(&restored.bootstrap_from(&format!("file://{}", snapshot.display())));
    assert!(stdout.contains("restored:"), "{stdout}");
    assert!(stdout.contains("bootstrap: restored snapshot"), "{stdout}");

    let (synced, restored) = (contents(&synced), contents(&restored));
    assert_eq!(restored.cursor, synced.cursor);
    assert_eq!(restored.blocks, synced.blocks);
    assert_eq!(restored.utxos, synced.utxos);
    assert_eq!(restored.wal, restored.cursor);
}

/// Over a node holding data, replay sources refuse without `--continue`,
/// naming `--continue` and `dolos data reset --yes`, and succeed after
/// `dolos data reset --yes`.
#[test]
fn replay_sources_refuse_existing_data_and_reset_clears_it() {
    let fixture = Fixture::new();
    let source = fixture.source();

    #[cfg_attr(not(feature = "mithril"), allow(unused_mut))]
    let mut sources: Vec<(&str, Vec<&str>)> =
        vec![("immutabledb", vec!["sync", "immutabledb", &source])];

    #[cfg(feature = "mithril")]
    sources.push((
        "mithril",
        vec![
            "sync",
            "mithril",
            "--skip-download",
            "--skip-validation",
            "--retain-snapshot",
            "--download-dir",
            &source,
            "--aggregator",
            "https://aggregator.invalid",
            "--genesis-vkey",
            "5b31",
        ],
    ));

    for (name, command) in sources {
        let node = fixture.node();
        fixture.populate(&node, 3);
        let before = contents(&node);

        let refused = node.run(&command);
        assert_eq!(
            refused.status.code(),
            Some(1),
            "{name}: {}",
            stderr(&refused)
        );
        for named in [
            "existing data detected",
            "--continue",
            "dolos data reset --yes",
        ] {
            assert!(
                said(&refused).contains(named),
                "{name}: {}",
                stderr(&refused)
            );
        }
        assert_eq!(
            contents(&node),
            before,
            "{name}: the refusal changed the node"
        );

        assert_ok(&node.run(&["data", "reset", "--yes"]));
        assert_ok(&node.run(&command));
        assert_eq!(
            contents(&node).cursor,
            Some(fixture.tip()),
            "{name}: replay after reset failed"
        );
    }
}

/// Data without a node — a state holding rows but no cursor — is refused by
/// replay sources (even with `--continue`) and by bare `dolos bootstrap`,
/// naming `dolos data reset --yes`, and replaced once `dolos data reset --yes`
/// clears it.
#[test]
fn data_without_a_node_is_refused_naming_data_reset() {
    use dolos_core::{
        EraCbor, StateStore as _, StateWriter as _, TxHash, TxoRef, UtxoSetDelta, UtxoValue,
    };

    let fixture = Fixture::new();
    let source = fixture.source();

    #[cfg_attr(not(feature = "mithril"), allow(unused_mut))]
    let mut sources: Vec<(&str, Vec<&str>, bool)> = vec![
        ("immutabledb", vec!["sync", "immutabledb", &source], true),
        (
            "immutabledb --continue",
            vec!["sync", "immutabledb", &source, "--continue"],
            true,
        ),
        ("bootstrap", vec!["bootstrap"], false),
    ];

    #[cfg(feature = "mithril")]
    sources.push((
        "mithril --continue",
        vec![
            "sync",
            "mithril",
            "--skip-download",
            "--skip-validation",
            "--retain-snapshot",
            "--download-dir",
            &source,
            "--aggregator",
            "https://aggregator.invalid",
            "--genesis-vkey",
            "5b31",
            "--continue",
        ],
        true,
    ));

    for (name, command, is_replay) in sources {
        let node = fixture.node();
        node.set_bootstrap_stelae(&dolos_core::config::StelaeBootstrapConfig {
            source: Some("file:///no/snapshot/is/read".to_owned()),
            ..Default::default()
        });

        let state = dolos::storage::open_state_store(&node.config).unwrap();
        let writer = state.start_writer().unwrap();
        writer
            .apply_utxoset(&UtxoSetDelta {
                produced_utxo: [(
                    TxoRef(TxHash::from([1u8; 32]), 0),
                    std::sync::Arc::new(UtxoValue::new(EraCbor(0, vec![0x80]), None)),
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            })
            .unwrap();
        writer.commit().unwrap();
        state.shutdown().unwrap();
        drop(state);

        let before = contents(&node);
        assert_eq!(before.cursor, None);

        let refused = node.run(&command);
        assert_eq!(
            refused.status.code(),
            Some(1),
            "{name}: {}",
            stderr(&refused)
        );
        assert!(
            said(&refused).contains("dolos data reset --yes"),
            "{name}: {}",
            stderr(&refused)
        );
        assert_eq!(
            contents(&node),
            before,
            "{name}: the refusal changed the node"
        );

        if is_replay {
            assert_ok(&node.run(&["data", "reset", "--yes"]));
            assert_ok(&node.run(&command));
            assert_eq!(contents(&node).cursor, Some(fixture.tip()), "{name}");
        }
    }
}

/// An interrupted replay resumes from its committed position under
/// `--continue`, and imports each block once.
#[test]
fn continue_resumes_an_interrupted_immutabledb_replay() {
    let fixture = Fixture::new();
    let node = fixture.node();
    fixture.populate(&node, 3);

    assert_ok(&immutabledb(&node, &fixture.source(), &["--continue"]));

    let resumed = contents(&node);
    assert_eq!(resumed.cursor, Some(fixture.tip()));
    assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));

    assert_healthy_at(&node, &fixture.tip());
}

/// Copy an open redb WAL to `target` so the copy is left unclean on disk.
#[cfg(unix)]
fn copy_unclean_wal(target: &Node, point: Option<&ChainPoint>) {
    let donor_dir = tempfile::tempdir().unwrap();
    let mut donor_cfg = target.config.clone();
    donor_cfg.storage.path = donor_dir.path().to_path_buf();
    donor_cfg.sync.wal_path = None;
    let donor_wal =
        dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&donor_cfg).unwrap();
    if let Some(point) = point {
        donor_wal.reset_to(point).unwrap();
    }
    let dst = target.config.wal_path().unwrap();
    std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
    std::fs::copy(donor_cfg.wal_path().unwrap(), &dst).unwrap();
    drop(donor_wal);
    assert_eq!(
        dolos::storage::inspect_storage(&target.config).unwrap().wal,
        dolos::storage::WalState::Unclean
    );
}

/// A replay interrupted after genesis wrote WAL `Origin` and before it
/// committed its state cursor (either with empty state or partial genesis
/// rows) resumes under `--continue`, while non-origin WAL entries and
/// cursorless archive data remain refused.
#[test]
fn continue_resumes_an_interrupted_genesis_replay() {
    use dolos_core::StateWriter as _;

    let fixture = Fixture::new();

    // 1. Crash right after `GenesisWorkUnit::commit_wal` (empty admitted state, WAL
    //    at Origin).
    let after_wal = fixture.node();
    after_wal.set_bootstrap_stelae(&dolos_core::config::StelaeBootstrapConfig {
        source: Some("file:///unused".to_owned()),
        ..Default::default()
    });
    let state = dolos::storage::open_state_store(&after_wal.config).unwrap();
    state.shutdown().unwrap();
    drop(state);
    let wal =
        dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&after_wal.config).unwrap();
    wal.reset_to(&ChainPoint::Origin).unwrap();
    drop(wal);

    // Declarative `dolos bootstrap` still refuses it as foreign data.
    let bare = after_wal.bootstrap();
    assert_eq!(bare.status.code(), Some(1), "{}", stderr(&bare));
    assert!(
        said(&bare).contains("dolos data reset --yes"),
        "{}",
        stderr(&bare)
    );

    // Without `--continue`, replay refuses and offers `--continue`.
    let fresh = immutabledb(&after_wal, &fixture.source(), &[]);
    assert_eq!(fresh.status.code(), Some(1), "{}", stderr(&fresh));
    assert!(said(&fresh).contains("--continue"), "{}", stderr(&fresh));
    assert!(
        said(&fresh).contains("dolos data reset --yes"),
        "{}",
        stderr(&fresh)
    );

    assert_ok(&immutabledb(&after_wal, &fixture.source(), &["--continue"]));
    let resumed = contents(&after_wal);
    assert_eq!(resumed.cursor, Some(fixture.tip()));
    assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));
    assert_healthy_at(&after_wal, &fixture.tip());

    // 2. Crash mid-`genesis::execute` (WAL at Origin, partial genesis state written
    //    before `set_cursor(Origin)`).
    let mid_genesis = fixture.node();
    let wal =
        dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&mid_genesis.config).unwrap();
    wal.reset_to(&ChainPoint::Origin).unwrap();
    drop(wal);
    let state = dolos::storage::open_state_store(&mid_genesis.config).unwrap();
    let writer = state.start_writer().unwrap();
    writer
        .write_entity_typed(&(), &dolos_cardano::GovState::default())
        .unwrap();
    writer.commit().unwrap();
    state.shutdown().unwrap();
    drop(state);

    assert_ok(&immutabledb(
        &mid_genesis,
        &fixture.source(),
        &["--continue"],
    ));
    let resumed = contents(&mid_genesis);
    assert_eq!(resumed.cursor, Some(fixture.tip()));
    assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));
    assert_healthy_at(&mid_genesis, &fixture.tip());

    #[cfg(feature = "mithril")]
    {
        let mithril_node = fixture.node();
        let wal =
            dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&mithril_node.config)
                .unwrap();
        wal.reset_to(&ChainPoint::Origin).unwrap();
        drop(wal);

        assert_ok(&mithril(
            &mithril_node,
            &fixture.source(),
            &["--retain-snapshot", "--continue"],
        ));
        assert_eq!(contents(&mithril_node).cursor, Some(fixture.tip()));
        assert_healthy_at(&mithril_node, &fixture.tip());
    }

    // 3. Negative cases: non-origin WAL without cursor, or archive blocks with
    //    Origin WAL and no cursor, remain refused under `--continue`.
    let specific_wal = fixture.node();
    let wal = dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&specific_wal.config)
        .unwrap();
    wal.reset_to(&ChainPoint::Specific(1, [7u8; 32].into()))
        .unwrap();
    drop(wal);
    let refused = immutabledb(&specific_wal, &fixture.source(), &["--continue"]);
    assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
    assert!(
        said(&refused).contains("dolos data reset --yes"),
        "{}",
        stderr(&refused)
    );

    let archive_with_origin_wal = fixture.node();
    fixture.populate(&archive_with_origin_wal, 2);
    std::fs::remove_dir_all(archive_with_origin_wal.config.storage.state_path().unwrap()).unwrap();
    let wal = dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(
        &archive_with_origin_wal.config,
    )
    .unwrap();
    wal.reset_to(&ChainPoint::Origin).unwrap();
    drop(wal);
    let refused = immutabledb(&archive_with_origin_wal, &fixture.source(), &["--continue"]);
    assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
    assert!(
        said(&refused).contains("dolos data reset --yes"),
        "{}",
        stderr(&refused)
    );

    // 4. Actual crash state (unclean redb WAL copied while its writer is open):
    //    unclean Origin-only WAL (with empty or partial genesis state) resumes
    //    under `--continue`, while unclean non-origin WAL and unclean Origin WAL
    //    with archive data remain refused without modifying the WAL file.
    #[cfg(unix)]
    {
        // 4a. Unclean Origin-only WAL with empty admitted state.
        let crashed = fixture.node();
        crashed.set_bootstrap_stelae(&dolos_core::config::StelaeBootstrapConfig {
            source: Some("file:///unused".to_owned()),
            ..Default::default()
        });
        let state = dolos::storage::open_state_store(&crashed.config).unwrap();
        state.shutdown().unwrap();
        drop(state);
        copy_unclean_wal(&crashed, Some(&ChainPoint::Origin));
        let wal_before = std::fs::read(crashed.config.wal_path().unwrap()).unwrap();

        let bare = crashed.bootstrap();
        assert_eq!(bare.status.code(), Some(1), "{}", stderr(&bare));
        assert!(
            said(&bare).contains("dolos data reset --yes"),
            "{}",
            stderr(&bare)
        );
        assert_eq!(
            std::fs::read(crashed.config.wal_path().unwrap()).unwrap(),
            wal_before
        );

        let fresh = immutabledb(&crashed, &fixture.source(), &[]);
        assert_eq!(fresh.status.code(), Some(1), "{}", stderr(&fresh));
        assert!(said(&fresh).contains("--continue"), "{}", stderr(&fresh));
        assert_eq!(
            std::fs::read(crashed.config.wal_path().unwrap()).unwrap(),
            wal_before
        );

        assert_ok(&immutabledb(&crashed, &fixture.source(), &["--continue"]));
        let resumed = contents(&crashed);
        assert_eq!(resumed.cursor, Some(fixture.tip()));
        assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));
        assert_healthy_at(&crashed, &fixture.tip());

        // 4b. Unclean Origin-only WAL with partial genesis state rows.
        let crashed_mid = fixture.node();
        copy_unclean_wal(&crashed_mid, Some(&ChainPoint::Origin));
        let state = dolos::storage::open_state_store(&crashed_mid.config).unwrap();
        let writer = state.start_writer().unwrap();
        writer
            .write_entity_typed(&(), &dolos_cardano::GovState::default())
            .unwrap();
        writer.commit().unwrap();
        state.shutdown().unwrap();
        drop(state);

        assert_ok(&immutabledb(
            &crashed_mid,
            &fixture.source(),
            &["--continue"],
        ));
        assert_eq!(contents(&crashed_mid).cursor, Some(fixture.tip()));
        assert_healthy_at(&crashed_mid, &fixture.tip());

        // 4c. Unclean non-origin WAL remains refused without modifying disk.
        let crashed_specific = fixture.node();
        copy_unclean_wal(
            &crashed_specific,
            Some(&ChainPoint::Specific(1, [7u8; 32].into())),
        );
        let wal_before = std::fs::read(crashed_specific.config.wal_path().unwrap()).unwrap();
        let refused = immutabledb(&crashed_specific, &fixture.source(), &["--continue"]);
        assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
        assert!(
            said(&refused).contains("dolos data reset --yes"),
            "{}",
            stderr(&refused)
        );
        assert_eq!(
            std::fs::read(crashed_specific.config.wal_path().unwrap()).unwrap(),
            wal_before
        );

        // 4d. Unclean Origin-only WAL beside archive blocks remains refused
        //     without modifying the WAL file.
        let crashed_archive = fixture.node();
        fixture.populate(&crashed_archive, 2);
        std::fs::remove_dir_all(crashed_archive.config.storage.state_path().unwrap()).unwrap();
        copy_unclean_wal(&crashed_archive, Some(&ChainPoint::Origin));
        let wal_before = std::fs::read(crashed_archive.config.wal_path().unwrap()).unwrap();
        let refused = immutabledb(&crashed_archive, &fixture.source(), &["--continue"]);
        assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
        assert!(
            said(&refused).contains("dolos data reset --yes"),
            "{}",
            stderr(&refused)
        );
        assert_eq!(
            std::fs::read(crashed_archive.config.wal_path().unwrap()).unwrap(),
            wal_before
        );
    }
}

/// An unclean initialized empty WAL beside admitted cursorless state rows is
/// refused under `--continue` (preserving both logical state and WAL bytes),
/// while the same WAL beside an empty admitted state resumes under
/// `--continue`.
#[cfg(unix)]
#[test]
fn unclean_empty_wal_refuses_foreign_state_and_resumes_empty_state() {
    use dolos_core::{EraCbor, StateWriter as _, TxHash, TxoRef, UtxoSetDelta, UtxoValue};
    use dolos_redb3::wal::{probe_repaired, WalProbe};

    let fixture = Fixture::new();

    // 1. Admitted cursorless foreign state rows beside an unclean initialized empty
    //    WAL and no archive: refused with reset advice, preserving both logical
    //    state and exact WAL bytes.
    let foreign = fixture.node();
    foreign.set_bootstrap_stelae(&dolos_core::config::StelaeBootstrapConfig {
        source: Some("file:///unused".to_owned()),
        ..Default::default()
    });
    let foreign_txo = TxoRef(TxHash::from([0xABu8; 32]), 7);
    let foreign_utxo = UtxoValue::new(EraCbor(6, vec![0xCA, 0xFE, 0xBA, 0xBE]), None);
    let foreign_gov = dolos_cardano::GovState {
        num_dormant_epochs: 42,
        ..Default::default()
    };
    let state = dolos::storage::open_state_store(&foreign.config).unwrap();
    let writer = state.start_writer().unwrap();
    writer
        .apply_utxoset(&UtxoSetDelta {
            produced_utxo: [(
                foreign_txo.clone(),
                std::sync::Arc::new(foreign_utxo.clone()),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        })
        .unwrap();
    writer.write_entity_typed(&(), &foreign_gov).unwrap();
    writer.commit().unwrap();
    state.shutdown().unwrap();
    drop(state);

    copy_unclean_wal(&foreign, None);
    let wal_path = foreign.config.wal_path().unwrap();
    assert_eq!(probe_repaired(&wal_path).unwrap(), WalProbe::Empty);
    let archive_path = foreign.config.storage.archive_path().unwrap();
    assert!(!archive_path.exists());
    let wal_before = std::fs::read(&wal_path).unwrap();

    let bare = foreign.bootstrap();
    assert_eq!(bare.status.code(), Some(1), "{}", stderr(&bare));
    assert!(
        said(&bare).contains("dolos data reset --yes"),
        "{}",
        stderr(&bare)
    );
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);

    let fresh = immutabledb(&foreign, &fixture.source(), &[]);
    assert_eq!(fresh.status.code(), Some(1), "{}", stderr(&fresh));
    assert!(
        said(&fresh).contains("dolos data reset --yes"),
        "{}",
        stderr(&fresh)
    );
    assert!(!said(&fresh).contains("--continue"), "{}", stderr(&fresh));
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);

    let refused = immutabledb(&foreign, &fixture.source(), &["--continue"]);
    assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
    assert!(
        said(&refused).contains("no committed state cursor"),
        "{}",
        stderr(&refused)
    );
    assert!(
        said(&refused).contains("dolos data reset --yes"),
        "{}",
        stderr(&refused)
    );
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);

    #[cfg(feature = "mithril")]
    {
        let refused_mithril = mithril(
            &foreign,
            &fixture.source(),
            &["--retain-snapshot", "--continue"],
        );
        assert_eq!(
            refused_mithril.status.code(),
            Some(1),
            "{}",
            stderr(&refused_mithril)
        );
        assert!(
            said(&refused_mithril).contains("no committed state cursor"),
            "{}",
            stderr(&refused_mithril)
        );
        assert!(
            said(&refused_mithril).contains("dolos data reset --yes"),
            "{}",
            stderr(&refused_mithril)
        );
        assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
    }

    assert!(!archive_path.exists());
    let state = dolos::storage::open_state_store(&foreign.config).unwrap();
    assert_eq!(state.read_cursor().unwrap(), None);
    let utxos: Vec<_> = state
        .iter_utxos()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(utxos, vec![(foreign_txo, foreign_utxo)]);
    assert_eq!(
        state
            .read_entity_typed::<dolos_cardano::GovState>(&())
            .unwrap(),
        Some(foreign_gov)
    );
    assert_eq!(
        state
            .read_entity_typed::<dolos_cardano::EpochState>(&())
            .unwrap(),
        None
    );
    state.shutdown().unwrap();
    drop(state);
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);

    // 2. Positive counterpart: empty admitted state beside an unclean initialized
    //    empty WAL offers and resumes under `--continue`.
    let empty_state = fixture.node();
    let state = dolos::storage::open_state_store(&empty_state.config).unwrap();
    state.shutdown().unwrap();
    drop(state);

    copy_unclean_wal(&empty_state, None);
    let wal_path = empty_state.config.wal_path().unwrap();
    assert_eq!(probe_repaired(&wal_path).unwrap(), WalProbe::Empty);
    let wal_before = std::fs::read(&wal_path).unwrap();

    let fresh = immutabledb(&empty_state, &fixture.source(), &[]);
    assert_eq!(fresh.status.code(), Some(1), "{}", stderr(&fresh));
    assert!(said(&fresh).contains("--continue"), "{}", stderr(&fresh));
    assert!(
        said(&fresh).contains("dolos data reset --yes"),
        "{}",
        stderr(&fresh)
    );
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);

    assert_ok(&immutabledb(
        &empty_state,
        &fixture.source(),
        &["--continue"],
    ));
    let resumed = contents(&empty_state);
    assert_eq!(resumed.cursor, Some(fixture.tip()));
    assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));
    assert_healthy_at(&empty_state, &fixture.tip());
}

/// `--stop-epoch` stops the replay on the epoch's first block, and
/// `--continue` carries on from there, to a later stop or to the tip. A stop
/// the ledger already stands at or past is refused before anything is
/// written, since the replay would never reach it.
#[test]
fn a_stop_epoch_stops_the_replay_and_continue_carries_on() {
    let fixture = Fixture::spanning_epochs();
    let source = fixture.source();

    let empty = fixture.node();
    let output = immutabledb(&empty, &source, &["--stop-epoch", "0"]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("already behind the replay"),
        "{}",
        stderr(&output)
    );
    assert!(!empty.config.storage.path.exists());

    let node = fixture.node();

    assert_ok(&immutabledb(&node, &source, &["--stop-epoch", "1"]));
    let first = fixture.first_in_epoch(&node, 1);
    assert_eq!(contents(&node).cursor, Some(first.clone()));
    assert_healthy_at(&node, &first);

    let stopped = contents(&node);
    for stop in ["0", "1"] {
        let output = immutabledb(&node, &source, &["--continue", "--stop-epoch", stop]);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            said(&output).contains("the ledger stands in epoch 1"),
            "{}",
            stderr(&output)
        );
        assert_eq!(contents(&node), stopped, "--stop-epoch {stop} ran past");
    }

    assert_ok(&immutabledb(
        &node,
        &source,
        &["--continue", "--stop-epoch", "2"],
    ));
    assert_eq!(
        contents(&node).cursor,
        Some(fixture.first_in_epoch(&node, 2))
    );

    assert_ok(&immutabledb(&node, &source, &["--continue"]));
    let resumed = contents(&node);
    assert_eq!(resumed.cursor, Some(fixture.tip()));
    assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));

    assert_healthy_at(&node, &fixture.tip());
}

/// A Mithril replay that stops keeps the snapshot it was to delete, since
/// the resume reads the rest of it. A stop the ledger already stands at is
/// refused with the snapshot kept, and `--continue --skip-download` then
/// reaches the tip and deletes it.
#[cfg(feature = "mithril")]
#[test]
fn a_mithril_stop_keeps_the_snapshot_for_the_resume() {
    let fixture = Fixture::spanning_epochs();
    let source = fixture.source();
    let node = fixture.node();

    assert_ok(&mithril(&node, &source, &["--stop-epoch", "1"]));
    assert_eq!(
        contents(&node).cursor,
        Some(fixture.first_in_epoch(&node, 1))
    );
    assert!(
        fixture.db().join("immutable").is_dir(),
        "the stop deleted the snapshot"
    );

    let stopped = contents(&node);
    for stop in ["1", "0"] {
        let output = mithril(&node, &source, &["--continue", "--stop-epoch", stop]);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            said(&output).contains("the ledger stands in epoch 1"),
            "{}",
            stderr(&output)
        );
        assert_eq!(contents(&node), stopped, "--stop-epoch {stop} ran past");
        assert!(
            fixture.db().join("immutable").is_dir(),
            "the refusal deleted the snapshot"
        );
    }

    assert_ok(&mithril(&node, &source, &["--continue"]));
    let resumed = contents(&node);
    assert_eq!(resumed.cursor, Some(fixture.tip()));
    assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));
    assert!(!fixture.db().exists(), "the snapshot outlived the replay");

    assert_healthy_at(&node, &fixture.tip());
}

/// A chunk that fails to open ends the read early. The replay reports it
/// rather than a whole import, keeps what it imported, and `--continue`
/// finishes once the database is whole.
#[test]
fn a_replay_that_ends_short_of_the_tip_fails() {
    let fixture = Fixture::new();
    let node = fixture.node();
    let chunks: Vec<&[RawBlock]> = fixture.blocks.chunks(2).collect();

    fixture.write_at(&fixture.db(), &chunks, MAGIC.into());
    std::fs::remove_file(fixture.db().join("immutable").join("00001.secondary")).unwrap();

    let output = immutabledb(&node, &fixture.source(), &[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("short of the ImmutableDB's tip"),
        "{}",
        stderr(&output)
    );
    assert_eq!(contents(&node).cursor, Some(fixture.point(1)));

    fixture.write_at(&fixture.db(), &chunks, MAGIC.into());
    assert_ok(&immutabledb(&node, &fixture.source(), &["--continue"]));
    assert_eq!(contents(&node).blocks, fixture.bodies(fixture.blocks.len()));
    assert_healthy_at(&node, &fixture.tip());
}

/// A database in 2-block chunks at `db`, without `files`.
fn chunked_without(fixture: &Fixture, db: &Path, files: &[&str]) {
    let chunks: Vec<&[RawBlock]> = fixture.blocks.chunks(2).collect();
    fixture.write_at(db, &chunks, MAGIC.into());

    for file in files {
        std::fs::remove_file(db.join("immutable").join(file)).unwrap();
    }
}

/// An unusable ImmutableDB source is refused before anything is written to
/// storage.
#[test]
fn replay_refuses_an_unusable_source_before_writing() {
    let fixture = Fixture::new();
    let node = fixture.node();
    let source_before = files(&fixture.db());

    let missing = tempfile::tempdir().unwrap();

    let empty = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(empty.path().join("immutable")).unwrap();

    let later = tempfile::tempdir().unwrap();
    chunked_without(
        &fixture,
        later.path(),
        &["00000.chunk", "00000.primary", "00000.secondary"],
    );

    let unopened = tempfile::tempdir().unwrap();
    chunked_without(&fixture, unopened.path(), &["00000.secondary"]);

    let unread = tempfile::tempdir().unwrap();
    chunked_without(&fixture, unread.path(), &[]);
    let chunk = unread.path().join("immutable").join("00000.chunk");
    let bytes = std::fs::read(&chunk).unwrap();
    std::fs::write(&chunk, &bytes[..10]).unwrap();

    let sources = vec![
        (missing.path().to_path_buf(), "no `immutable` directory"),
        (empty.path().to_path_buf(), "holds no blocks"),
        (
            later.path().to_path_buf(),
            "does not start at the chain's origin",
        ),
        (unopened.path().to_path_buf(), "fails to open"),
        (
            unread.path().to_path_buf(),
            "reading the ImmutableDB's first block",
        ),
    ];

    for (source, named) in &sources {
        let source = source.display().to_string();
        let output = immutabledb(&node, &source, &[]);

        assert_eq!(
            output.status.code(),
            Some(1),
            "{source}: {}",
            stderr(&output)
        );
        assert!(
            said(&output).contains(named),
            "{source}: {}",
            stderr(&output)
        );
        assert!(
            !node.config.storage.path.exists(),
            "{source}: refusal created storage"
        );
    }

    #[cfg(feature = "mithril")]
    for (source, named) in &sources {
        let source = source.display().to_string();
        let output = mithril(&node, &source, &[]);

        assert_eq!(
            output.status.code(),
            Some(1),
            "{source}: {}",
            stderr(&output)
        );
        assert!(
            said(&output).contains(named),
            "{source}: {}",
            stderr(&output)
        );
        assert!(
            !node.config.storage.path.exists(),
            "{source}: refusal created storage"
        );
    }

    #[cfg(feature = "mithril")]
    {
        let cut = tempfile::tempdir().unwrap();
        chunked_without(&fixture, cut.path(), &[]);
        let chunk = cut.path().join("immutable").join("00000.chunk");
        let bytes = std::fs::read(&chunk).unwrap();
        std::fs::write(&chunk, &bytes[..bytes.len() - 1]).unwrap();

        let dirs = vec![
            (node.root.path().join("snapshot"), "immutable file 0 in"),
            (cut.path().to_path_buf(), "fails its checksum"),
        ];

        for (dir, named) in &dirs {
            let dir = dir.display().to_string();
            let output = node.run(&[
                "sync",
                "mithril",
                "--download-dir",
                &dir,
                "--download-start",
                "1",
                "--aggregator",
                "https://aggregator.invalid",
                "--genesis-vkey",
                "5b31",
            ]);

            assert_eq!(output.status.code(), Some(1), "{dir}: {}", stderr(&output));
            assert!(said(&output).contains(named), "{dir}: {}", stderr(&output));
            assert!(
                !node.config.storage.path.exists(),
                "{dir}: refusal created storage"
            );
        }
    }

    assert_eq!(files(&fixture.db()), source_before, "the source changed");
}

/// A database the bootstrap would write under is refused before anything
/// is written, whatever the flags: one a store is configured inside, by its
/// own name or through a directory not made yet and back out of it, as the
/// OS makes the store, and one holding the storage root, which Mithril would
/// delete with the node at the end.
#[test]
fn a_source_the_bootstrap_would_write_under_is_refused() {
    let fixture = Fixture::new();
    let before = files(&fixture.db());
    let missing = fixture.dir.path().join("missing");

    let stores = [
        ("archive", "the archive at", fixture.db().join("archive")),
        (
            "state",
            "the state store at",
            missing.join("..").join("db").join("state"),
        ),
    ];

    for (table, named, path) in stores {
        let mut node = Node::with_tables(&format!(
            "[storage.{table}]\npath = {}\n",
            node::toml_string(&path)
        ));
        node.config.chain = node.custom_chain(MAGIC, fixture.utxos.clone());
        node.write_chain(&node.config.chain);

        #[allow(unused_mut)]
        let mut runs = vec![immutabledb(&node, &fixture.source(), &[])];
        #[cfg(feature = "mithril")]
        runs.push(mithril(&node, &fixture.source(), &[]));

        for output in runs {
            assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
            assert!(
                said(&output).contains(named) && said(&output).contains("lies in the database"),
                "{}",
                stderr(&output)
            );
        }

        assert_eq!(files(&fixture.db()), before, "the source was written");
    }

    assert!(!missing.exists(), "the refusal made the store's way");

    let node = fixture.node();
    let home = node.root.path().to_path_buf();
    fixture.write_at(&home, &[&fixture.blocks], MAGIC.into());

    #[allow(unused_mut)]
    let mut runs = vec![immutabledb(&node, &home.display().to_string(), &[])];
    #[cfg(feature = "mithril")]
    runs.push(mithril(&node, &home.display().to_string(), &[]));

    for output in runs {
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            said(&output).contains("lies in the database"),
            "{}",
            stderr(&output)
        );
        assert!(node.config_path().is_file(), "the node's home was deleted");
        assert!(!node.config.storage.path.exists());
    }
}

/// Without a clear, a database may lie in the storage root beside the
/// stores, as a Mithril download into it does: the replay reads it, stops,
/// and resumes over it to the tip.
#[test]
fn a_database_beside_the_stores_replays_and_resumes() {
    let fixture = Fixture::spanning_epochs();
    let node = fixture.node();
    let inside = node.config.storage.path.join("node-db");
    fixture.write_at(&inside, &[&fixture.blocks], MAGIC.into());
    let source = inside.display().to_string();

    assert_ok(&immutabledb(&node, &source, &["--stop-epoch", "1"]));
    assert_ok(&immutabledb(&node, &source, &["--continue"]));
    assert_eq!(contents(&node).cursor, Some(fixture.tip()));
    assert_healthy_at(&node, &fixture.tip());

    #[cfg(feature = "mithril")]
    {
        let node = fixture.node();
        let snapshot = node.config.storage.path.join("snapshot");
        fixture.write_at(&snapshot, &[&fixture.blocks], MAGIC.into());
        let source = snapshot.display().to_string();

        assert_ok(&mithril(&node, &source, &["--stop-epoch", "1"]));
        assert!(
            snapshot.join("immutable").is_dir(),
            "the stop deleted the snapshot"
        );

        assert_ok(&mithril(&node, &source, &["--continue"]));
        assert_eq!(contents(&node).cursor, Some(fixture.tip()));
        assert!(!snapshot.exists(), "the snapshot outlived the replay");
        assert_healthy_at(&node, &fixture.tip());
    }
}

/// A resumed replay reads on from its committed position, so a database
/// whose early chunks are gone, as a download from a later immutable file
/// leaves it, serves through either command.
#[test]
fn continue_reads_a_database_without_its_origin_chunk() {
    let fixture = Fixture::new();
    let gone = ["00000.chunk", "00000.primary", "00000.secondary"];

    type Run = fn(&Node, &str, &[&str]) -> std::process::Output;

    #[allow(unused_mut)]
    let mut runs: Vec<Run> = vec![immutabledb];
    #[cfg(feature = "mithril")]
    runs.push(mithril);

    for run in runs {
        let node = fixture.node();
        fixture.populate(&node, 3);

        let later = tempfile::tempdir().unwrap();
        chunked_without(&fixture, later.path(), &gone);

        assert_ok(&run(
            &node,
            &later.path().display().to_string(),
            &["--continue"],
        ));

        let resumed = contents(&node);
        assert_eq!(resumed.cursor, Some(fixture.tip()));
        assert_eq!(resumed.blocks, fixture.bodies(fixture.blocks.len()));
    }
}

/// A node whose committed position is past the database's tip, as one
/// synced on from it leaves, has nothing to replay, and `--continue` exits
/// 0 with the node as it was.
#[test]
fn continue_past_the_source_tip_has_nothing_to_replay() {
    let fixture = Fixture::new();
    let node = fixture.node();

    assert_ok(&immutabledb(&node, &fixture.source(), &[]));
    let synced = contents(&node);

    fixture.write(3, MAGIC.into());
    assert_ok(&immutabledb(&node, &fixture.source(), &["--continue"]));
    assert_eq!(contents(&node), synced);
}

/// A replay that fails says why, down to the cause pallas reports, and a
/// chunk that fails to open is named rather than taken for no blocks.
#[test]
fn a_failed_replay_names_its_cause() {
    let fixture = Fixture::new();

    let node = fixture.node();
    let chunks: Vec<&[RawBlock]> = fixture.blocks.chunks(3).collect();
    fixture.write_at(&fixture.db(), &chunks, MAGIC.into());
    let chunk = fixture.db().join("immutable").join("00000.chunk");
    let bytes = std::fs::read(&chunk).unwrap();
    let cut = fixture.blocks[0].len() + fixture.blocks[1].len() / 2;
    std::fs::write(&chunk, &bytes[..cut]).unwrap();

    let output = immutabledb(&node, &fixture.source(), &[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("reading block data") && said(&output).contains("Cannot read block"),
        "{}",
        stderr(&output)
    );

    let node = fixture.node();
    fixture.populate(&node, 3);
    chunked_without(
        &fixture,
        &fixture.db(),
        &[
            "00000.chunk",
            "00000.primary",
            "00000.secondary",
            "00001.chunk",
            "00001.primary",
            "00001.secondary",
        ],
    );

    let output = immutabledb(&node, &fixture.source(), &["--continue"]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("finding the start position")
            && said(&output).contains("Cannot find block"),
        "{}",
        stderr(&output)
    );

    let node = fixture.node();
    chunked_without(&fixture, &fixture.db(), &["00002.secondary"]);

    let output = immutabledb(&node, &fixture.source(), &[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("chunk 00002 of the ImmutableDB")
            && said(&output).contains("fails to open"),
        "{}",
        stderr(&output)
    );
}

/// A snapshot restore interrupted before its first layer leaves its records
/// over stores that hold no data. Replay commands refuse those records until
/// `dolos data reset --yes` clears them, after which the replay succeeds.
#[test]
fn data_reset_removes_an_interrupted_restores_records_for_replay() {
    let fixture = Fixture::new();
    let source = fixture.source();

    #[cfg_attr(not(feature = "mithril"), allow(unused_mut))]
    let mut replays: Vec<Vec<&str>> = vec![vec!["sync", "immutabledb", &source]];

    #[cfg(feature = "mithril")]
    replays.push(vec![
        "sync",
        "mithril",
        "--skip-download",
        "--skip-validation",
        "--retain-snapshot",
        "--download-dir",
        &source,
        "--aggregator",
        "https://aggregator.invalid",
        "--genesis-vkey",
        "5b31",
    ]);

    let records = [
        dolos_snapshot::restore::SOURCE_FILE,
        dolos_snapshot::restore::PROGRESS_FILE,
    ];

    for replay in &replays {
        let node = fixture.node();
        drop(
            dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap(),
        );
        for name in records {
            std::fs::write(node.config.storage.path.join(name), "{}").unwrap();
        }

        let refused = node.run(replay);
        assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
        assert!(
            said(&refused).contains("was interrupted"),
            "{replay:?}: {}",
            stderr(&refused)
        );
        assert!(
            said(&refused).contains("dolos data reset --yes"),
            "{replay:?}: {}",
            stderr(&refused)
        );

        assert_ok(&node.run(&["data", "reset", "--yes"]));
        assert_ok(&node.run(replay));

        for name in records {
            let path = node.config.storage.path.join(name);
            assert!(!path.exists(), "{replay:?}: {} left", path.display());
        }
        assert_healthy_at(&node, &fixture.tip());

        let recover = node.run(&["data", "recover", "--dry-run"]);
        assert!(
            !said(&recover).contains("was interrupted"),
            "{replay:?}: {}",
            stderr(&recover)
        );
    }
}

/// A node synced on past its database: the first three blocks by the
/// replay, the rest through the live path, which writes the WAL entries a
/// rollback undoes.
fn synced_past_the_db(fixture: &Fixture) -> Node {
    use dolos_core::SyncExt as _;

    let node = fixture.node();
    fixture.write(3, MAGIC.into());
    assert_ok(&immutabledb(&node, &fixture.source(), &[]));

    let domain = dolos::engine::DomainBuilder::new(&node.config, preview())
        .build()
        .unwrap();

    for block in &fixture.blocks[3..] {
        domain.roll_forward(block.clone()).unwrap();
    }

    domain.shutdown().unwrap();

    node
}

fn preview() -> std::sync::Arc<dolos_core::Genesis> {
    std::sync::Arc::new(dolos_cardano::include::preview::load())
}

/// The points the WAL holds, oldest first.
fn wal_points(node: &Node) -> Vec<ChainPoint> {
    let wal = dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&node.config).unwrap();
    let points = wal.iter_all().unwrap().map(|(point, _)| point).collect();
    wal.shutdown().unwrap();

    points
}

/// A `--continue` with nothing to replay, over a node synced on past its
/// database, leaves the node's WAL as it was, with the window a rollback
/// needs. Mithril deletes the snapshot all the same, as at any tip.
#[test]
fn continue_past_the_source_tip_keeps_the_wal_window() {
    use dolos_core::SyncExt as _;

    let fixture = Fixture::new();

    type Run = fn(&Node, &str, &[&str]) -> std::process::Output;

    #[allow(unused_mut)]
    let mut runs: Vec<Run> = vec![immutabledb];
    #[cfg(feature = "mithril")]
    runs.push(mithril);

    for run in runs {
        let node = synced_past_the_db(&fixture);
        let before = wal_points(&node);
        assert!(before.len() > 3, "{before:?}");

        assert_ok(&run(&node, &fixture.source(), &["--continue"]));
        assert_eq!(wal_points(&node), before);
        assert_eq!(contents(&node).cursor, Some(fixture.tip()));

        let domain = dolos::engine::DomainBuilder::new(&node.config, preview())
            .build()
            .unwrap();
        domain.rollback(&fixture.point(4)).unwrap();
        domain.shutdown().unwrap();
    }

    #[cfg(feature = "mithril")]
    assert!(!fixture.db().exists(), "the snapshot outlived the resume");
}

/// A snapshot may lie in the storage root beside the stores when restored
/// into an empty node, and the snapshot stays intact.
#[test]
fn a_snapshot_beside_the_stores_restores() {
    let synced = Node::new();
    synced.sync();
    synced.stand_at_boundary();

    let node = Node::new();
    let snapshot = node.config.storage.path.join("snapshot");
    synced.write_snapshot(&snapshot);

    assert_ok(&node.bootstrap_from(&format!("file://{}", snapshot.display())));
    assert_eq!(contents(&node).cursor, contents(&synced).cursor);
    assert!(
        snapshot.join("dolos").join("blobs").is_dir(),
        "the snapshot was taken"
    );
}

/// A directory in the source that can't be listed, as a volume root's
/// `lost+found` is to whoever isn't root, is passed over: the replay never
/// reads it, so it refuses no run.
#[cfg(unix)]
#[test]
fn a_directory_in_the_source_that_cant_be_listed_is_passed_over() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    let locked = fixture.db().join("lost+found");
    std::fs::create_dir_all(&locked).unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();

    let listed = std::fs::read_dir(&locked).is_ok();

    let node = fixture.node();
    let replayed = immutabledb(&node, &fixture.source(), &[]);

    #[cfg(feature = "mithril")]
    let kept = {
        let node = fixture.node();
        mithril(&node, &fixture.source(), &["--retain-snapshot"])
    };

    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();

    if listed {
        return;
    }

    assert_ok(&replayed);
    assert_eq!(contents(&node).cursor, Some(fixture.tip()));

    #[cfg(feature = "mithril")]
    assert_ok(&kept);
}

/// An empty download directory names no directory, and is a usage error.
#[cfg(feature = "mithril")]
#[test]
fn an_empty_download_directory_is_a_usage_error() {
    let node = Node::new();
    let output = node.run(&["sync", "mithril", "--download-dir", ""]);

    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    assert!(
        said(&output).contains("--download-dir"),
        "{}",
        stderr(&output)
    );
}

/// Retired flags (`--force`, `--skip-if-data`, `--continue`), retired
/// subcommands (`bootstrap stelae|mithril|immutabledb`, `sync catchup`),
/// `sync immutabledb --source`, and `sync upstream --follow` are usage errors
/// (exit 2).
#[test]
fn retired_surface_and_misplaced_continue_are_usage_errors() {
    let fixture = Fixture::new();
    let node = fixture.node();
    let source = fixture.source();

    for args in [
        &["bootstrap", "--continue"][..],
        &["bootstrap", "--force"][..],
        &["bootstrap", "--skip-if-data"][..],
        &["bootstrap", "stelae"][..],
        &["bootstrap", "stelae", "--continue"][..],
        &["bootstrap", "mithril"][..],
        &["bootstrap", "immutabledb", &source][..],
        &["sync", "catchup"][..],
        &["sync", "immutabledb", "--source", &source][..],
        &["sync", "upstream", "--follow"][..],
    ] {
        let output = node.run(args);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: {}",
            stderr(&output)
        );
    }

    assert!(!node.config.storage.path.exists());
}

/// A database for another network, one that does not say which network it is
/// for, and a configuration for another protocol are refused before anything
/// is written.
#[test]
fn a_foreign_source_is_refused_before_any_write() {
    let fixture = Fixture::new();
    let source = fixture.source();

    fixture.write(fixture.blocks.len(), 764_824_073);

    let empty = fixture.node();
    let output = immutabledb(&empty, &source, &[]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        said(&output).contains("network magic 764824073"),
        "{}",
        stderr(&output)
    );
    assert!(!empty.config.storage.path.exists());

    std::fs::remove_file(fixture.db().join("protocolMagicId")).unwrap();
    let output = immutabledb(&empty, &source, &[]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        said(&output).contains("protocolMagicId"),
        "{}",
        stderr(&output)
    );
    assert!(!empty.config.storage.path.exists());

    let other = Node::new();
    let config = other.config_path();
    let written = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        written.replace(r#"protocol = "cardano""#, r#"protocol = "bitcoin""#),
    )
    .unwrap();
    fixture.write(fixture.blocks.len(), MAGIC.into());
    let output = immutabledb(&other, &source, &[]);
    assert_eq!(output.status.code(), Some(1));
    assert!(said(&output).contains("bitcoin"), "{}", stderr(&output));
    assert!(!other.config.storage.path.exists());
}

#[test]
fn bootstrap_lists_no_subcommands_or_retired_flags_and_sync_lists_its_sources() {
    let node = Node::new();

    let output = node.run(&["bootstrap", "--help"]);
    let help = assert_ok(&output);
    assert!(!help.contains("Commands:"), "{help}");
    assert!(!help.contains("--force"), "{help}");
    assert!(!help.contains("--skip-if-data"), "{help}");
    assert!(!help.contains("--continue"), "{help}");

    let output = node.run(&["sync", "--help"]);
    let sync_help = assert_ok(&output);
    let commands: Vec<_> = sync_help
        .lines()
        .skip_while(|line| !line.starts_with("Commands:"))
        .skip(1)
        .take_while(|line| line.starts_with("  "))
        .filter_map(|line| line.split_whitespace().next())
        .filter(|command| *command != "help")
        .collect();

    assert!(commands.contains(&"upstream"), "{sync_help}");
    assert!(commands.contains(&"immutabledb"), "{sync_help}");
    #[cfg(feature = "mithril")]
    assert!(commands.contains(&"mithril"), "{sync_help}");
}

fn view_store_formats(node: &Node) -> (Option<u32>, Option<u32>) {
    node::opening(|| {
        let state = dolos_fjall::StateStore::open_view(
            node.config.storage.state_path().unwrap(),
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        let archive = dolos_fjall::archive::ArchiveStore::open_view(
            dolos_cardano::model::build_log_schema(),
            node.config.storage.archive_path().unwrap(),
            None,
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        (state.format().unwrap(), archive.format().unwrap())
    })
}

fn prepare_format_1_state_ahead_of_archive(
    fixture: &Fixture,
    node: &Node,
    wal_version: u32,
) -> Vec<u8> {
    use dolos_core::{ArchiveWriter as _, SyncExt as _};
    use dolos_redb3::redb::TableDefinition;

    node::opening(|| {
        let domain = dolos::engine::DomainBuilder::new(&node.config, preview())
            .build()
            .unwrap();
        for block in &fixture.blocks[..3] {
            domain.roll_forward(block.clone()).unwrap();
        }
        domain.shutdown().unwrap();
        drop(domain);

        let archive_path = node.config.storage.archive_path().unwrap();
        std::fs::remove_dir_all(&archive_path).unwrap();
        let archive = dolos_fjall::archive::ArchiveStore::open(
            dolos_cardano::model::build_log_schema(),
            &archive_path,
            None,
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        let writer = archive.start_writer().unwrap();
        writer.apply(&fixture.point(0), &fixture.blocks[0]).unwrap();
        writer.commit().unwrap();
        archive.record_identity("v2-beta.1", 1).unwrap();
        archive.shutdown().unwrap();

        let state = dolos_fjall::StateStore::open(
            node.config.storage.state_path().unwrap(),
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        state.record_identity("v2-beta.1", 1).unwrap();
        state.shutdown().unwrap();

        let wal_path = node.config.wal_path().unwrap();
        if wal_version != dolos_redb3::wal::CURRENT_WAL_VERSION {
            let db = dolos_redb3::redb::Database::create(&wal_path).unwrap();
            let wx = db.begin_write().unwrap();
            wx.open_table(TableDefinition::<&str, u32>::new("wal_metadata"))
                .unwrap()
                .insert("version", wal_version)
                .unwrap();
            wx.commit().unwrap();
        }

        std::fs::read(&wal_path).unwrap()
    })
}

/// `--stop-epoch` validation reads the committed epoch without opening state
/// writable, so a format-1 dataset with state ahead of archive and an older
/// WAL keeps both stores at format 1 for the recovery release.
#[test]
fn stop_epoch_validation_leaves_format_1_stores_unchanged() {
    const { assert!(dolos_core::compat::STORE_FORMAT > 1) };

    let fixture = Fixture::new();
    let source = fixture.source();
    let node = fixture.node();
    let wal_before = prepare_format_1_state_ahead_of_archive(
        &fixture,
        &node,
        dolos_redb3::wal::CURRENT_WAL_VERSION - 1,
    );
    let wal_path = node.config.wal_path().unwrap();
    assert_eq!(view_store_formats(&node), (Some(1), Some(1)));

    let output = immutabledb(&node, &source, &["--continue", "--stop-epoch", "10"]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("start that release once"),
        "{}",
        stderr(&output)
    );
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
    assert_eq!(view_store_formats(&node), (Some(1), Some(1)));

    let output = immutabledb(&node, &source, &["--continue", "--stop-epoch", "0"]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("already behind the replay"),
        "{}",
        stderr(&output)
    );
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
    assert_eq!(view_store_formats(&node), (Some(1), Some(1)));

    #[cfg(feature = "mithril")]
    {
        let output = mithril(&node, &source, &["--continue", "--stop-epoch", "10"]);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            said(&output).contains("start that release once"),
            "{}",
            stderr(&output)
        );
        assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
        assert_eq!(view_store_formats(&node), (Some(1), Some(1)));

        let output = mithril(&node, &source, &["--continue", "--stop-epoch", "0"]);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            said(&output).contains("already behind the replay"),
            "{}",
            stderr(&output)
        );
        assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
        assert_eq!(view_store_formats(&node), (Some(1), Some(1)));
    }
}

/// Unclean WAL preflight repairs in memory without relying on `TMPDIR`,
/// preserving format-1 stores for kept WALs and recovering readable ones.
#[cfg(unix)]
#[test]
fn unclean_wal_preflight_works_without_temp_directory() {
    const { assert!(dolos_core::compat::STORE_FORMAT > 1) };

    let make_unclean = |wal_path: &Path| {
        let copy = wal_path.with_extension("unclean");
        let held = dolos_redb3::redb::Database::create(wal_path).unwrap();
        std::fs::copy(wal_path, &copy).unwrap();
        drop(held);
        std::fs::rename(&copy, wal_path).unwrap();
        let err = dolos_redb3::wal::RedbWalStore::<dolos_cardano::CardanoDelta>::open_read_only(
            wal_path,
            &dolos_core::config::RedbWalConfig::default(),
        )
        .unwrap_err();
        assert!(dolos_redb3::handle::needs_repair(&err), "{err}");
    };

    let scratch = tempfile::tempdir().unwrap();
    let not_a_dir = scratch.path().join("not-a-dir");
    std::fs::write(&not_a_dir, b"file").unwrap();

    // 1. Unclean unreadable WAL keeps both format-1 stores and WAL bytes intact.
    let fixture = Fixture::new();
    let source = fixture.source();
    let node = fixture.node();
    prepare_format_1_state_ahead_of_archive(
        &fixture,
        &node,
        dolos_redb3::wal::CURRENT_WAL_VERSION - 1,
    );
    let wal_path = node.config.wal_path().unwrap();
    node::opening(|| make_unclean(&wal_path));
    let wal_before = std::fs::read(&wal_path).unwrap();

    let output = node::output(node.command().env("TMPDIR", &not_a_dir).args([
        "sync",
        "immutabledb",
        &source,
        "--continue",
        "--stop-epoch",
        "10",
    ]));
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        said(&output).contains("start that release once"),
        "{}",
        stderr(&output)
    );
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
    assert_eq!(view_store_formats(&node), (Some(1), Some(1)));

    // 2. Unclean readable WAL recovers cleanly and raises both stores without
    //    TMPDIR.
    let node = fixture.node();
    prepare_format_1_state_ahead_of_archive(&fixture, &node, dolos_redb3::wal::CURRENT_WAL_VERSION);
    let wal_path = node.config.wal_path().unwrap();
    node::opening(|| make_unclean(&wal_path));

    let output = node::output(node.command().env("TMPDIR", &not_a_dir).args([
        "sync",
        "immutabledb",
        &source,
        "--continue",
    ]));
    assert_ok(&output);
    assert_eq!(
        view_store_formats(&node),
        (
            Some(dolos_core::compat::STORE_FORMAT),
            Some(dolos_core::compat::STORE_FORMAT)
        )
    );
}
