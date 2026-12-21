//! End-to-end convergence tests for `dolos bootstrap` with `[bootstrap.cache]`:
//! restore + `once` / `every_start` warming, pre-table 0.1.x adoption,
//! `dolos cache clear` re-warming, cache-only `[bootstrap]`, and OCI anchors
//! resolution with credentials.

#[path = "../crates/snapshot/tests/fault_registry/mod.rs"]
mod fault_registry;
mod node;
#[path = "../crates/snapshot/tests/paired/mod.rs"]
mod paired;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use dolos_cardano::{
    model::{EpochValue, PoolKey, PoolParams, PoolSnapshot, PoolState},
    pallas::crypto::hash::Hash,
    periods::{assets::ASSETS, stats::TOTALS, ChunkRow as _},
};
use dolos_core::{
    config::{BootstrapCacheConfig, BootstrapConfig, GenesisConfig, StelaeBootstrapConfig},
    ArchiveStore as _, ArchiveWriter as _, CacheDiskTier as _, Domain as _, StateStore as _,
    StateWriter as _, WalStore as _,
};
use dolos_redb3::cache::{RedbCacheTier, FILE_NAME as CACHE_FILE_NAME};
use dolos_testing::synthetic::SyntheticBlockConfig;
use node::{assert_ok, Node};
use pallas::ledger::primitives::conway::{PoolMetadata, RationalNumber};

#[cfg(feature = "minibf")]
use dolos_minibf::{DREP_OFFCHAIN, POOL_OFFCHAIN};

const PREVIEW_MAGIC: u64 = 2;
const CACHE_BUDGET: u64 = 16 * 1024 * 1024;
const SENTINEL_VALUE: &[u8] = b"sentinel-not-rewarmed";

/// Twelve blocks over preview epochs 0..=5, minting a distinct asset per block
/// so epochs 0..=3 seal and `assets` has real indexed candidates.
fn sealed_minting_chain() -> SyntheticBlockConfig {
    SyntheticBlockConfig {
        block_count: 12,
        txs_per_block: 3,
        slot_step: 43_200,
        plain_txs: true,
        ada_only_by_block: vec![],
        asset_names_by_block: (0..12).map(|i| format!("A{i:02}")).collect(),
        seed_amount: dolos_testing::MIN_UTXO_AMOUNT + 7,
        ..Default::default()
    }
}

fn seed_pool(node: &Node, id_byte: u8, hash: [u8; 32], url: &str) {
    let operator = Hash::new([id_byte; 28]);
    let snapshot = PoolSnapshot {
        is_retired: false,
        blocks_minted: 0,
        params: PoolParams {
            vrf_keyhash: [0u8; 32].into(),
            pledge: 0,
            cost: 0,
            margin: RationalNumber {
                numerator: 0,
                denominator: 1,
            },
            reward_account: vec![0xe0; 29],
            pool_owners: vec![],
            relays: vec![],
            pool_metadata: Some(PoolMetadata {
                url: url.to_owned(),
                hash: hash.to_vec().into(),
            }),
        },
        is_new: false,
        stake: None,
        delegators: None,
        live_pledge: None,
    };

    let stores = node::open_data_stores(&node.config);
    let writer = stores.state.start_writer().unwrap();
    writer
        .write_entity_typed(
            &PoolKey(operator),
            &PoolState {
                operator,
                snapshot: EpochValue::with_live(1, snapshot),
                retiring_epoch: None,
                deposit: 500,
                calidus: None,
            },
        )
        .unwrap();
    writer.commit().unwrap();
    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
}

/// A synced preview node holding sealed epochs (with 8 indexed minted assets)
/// and a registered pool metadata anchor, exported into `<root>/{dolos,blocks}`
/// with a matching `<root>/anchors` archive.
struct CacheFixture {
    _origin: Node,
    root: PathBuf,
    url: String,
    pool_hash: [u8; 32],
    pool_body: Vec<u8>,
    expected_cursor: dolos_core::ChainPoint,
    asset_keys: Vec<Vec<u8>>,
}

impl CacheFixture {
    fn new() -> Self {
        let origin = Node::new();
        origin.sync_chain(
            Arc::new(dolos_cardano::include::preview::load()),
            GenesisConfig::in_dir(origin.root.path()),
            sealed_minting_chain(),
        );

        let pool_body = br#"{"name":"Bootstrap Pool","ticker":"BPL"}"#.to_vec();
        let pool_hash = stelae_anchors::body_hash(&pool_body);
        seed_pool(&origin, 0x11, pool_hash, "https://pool.example/meta.json");

        origin.stand_at_boundary_of(6);

        let stores = node::open_data_stores(&origin.config);
        let expected_cursor = stores.state.read_cursor().unwrap().unwrap();
        let asset_keys: Vec<Vec<u8>> = stores
            .archive
            .iter_logs_typed::<dolos_cardano::model::FirstMintChunk>(None)
            .unwrap()
            .flat_map(|row| row.unwrap().2.into_items())
            .collect();
        assert!(
            !asset_keys.is_empty(),
            "fixture must carry sealed indexed assets"
        );
        stores.state.shutdown().unwrap();
        stores.archive.shutdown().unwrap();
        drop(stores);

        let root = origin.root.path().join("snapshot");
        origin.write_snapshot(&root);
        seal_pool_anchors(&root.join("anchors"), &[(pool_hash, pool_body.clone())]);

        let url = format!("file://{}", root.display());

        Self {
            _origin: origin,
            root,
            url,
            pool_hash,
            pool_body,
            expected_cursor,
            asset_keys,
        }
    }

    fn node(&self) -> Node {
        // Admit every built asset entry so `assets` warming writes real entries
        // to `cache.redb` on disk.
        Node::with_tables("[storage.cache.admission]\nassets = 0\ntotals = 0\n")
    }

    fn configure(&self, node: &Node, once: &[&str], every_start: &[&str]) {
        node.set_bootstrap(Some(&BootstrapConfig {
            stelae: Some(StelaeBootstrapConfig {
                source: Some(self.url.clone()),
                ..Default::default()
            }),
            cache: Some(BootstrapCacheConfig {
                once: once.iter().map(|s| (*s).to_owned()).collect(),
                every_start: every_start.iter().map(|s| (*s).to_owned()).collect(),
            }),
        }));
    }

    #[cfg(unix)]
    fn layers(&self) -> Vec<PathBuf> {
        use dolos_snapshot::{dir::SnapshotDir, DolosProfile, SnapshotReader as _};

        let layout = SnapshotDir::open(self.root.join("dolos")).unwrap();
        let snapshot = layout.resolve_latest(&DolosProfile).unwrap();
        let blocks_layout = SnapshotDir::open(self.root.join("blocks")).unwrap();
        let blocks = blocks_layout
            .resolve_latest(&stelae_blocks::BlocksProfile)
            .unwrap();
        let plan = dolos_snapshot::restore::plan(
            snapshot.chain().unwrap(),
            blocks.chain(),
            PREVIEW_MAGIC,
            None,
        )
        .unwrap();
        let (index, blocks_index) = (snapshot.blob_index().unwrap(), blocks.blob_index().unwrap());

        plan.immutable_layers()
            .map(|layer| match index.blob_for(&layer.diff_id) {
                Some(blob) => layout.blob_path(&blob),
                None => blocks_layout.blob_path(&blocks_index.blob_for(&layer.diff_id).unwrap()),
            })
            .collect()
    }
}

fn seal_pool_anchors(dir: &Path, pools: &[([u8; 32], Vec<u8>)]) {
    use stelae::dir::SnapshotDir;
    use stelae_anchors::{seal, Bodies, Expected, Kind};

    if dir.exists() {
        std::fs::remove_dir_all(dir).unwrap();
    }
    let mut expected = Expected::default();
    let mut bodies = Bodies::default();
    for (hash, body) in pools {
        expected.pools.insert(*hash);
        bodies.insert(Kind::Pool, *hash, body.clone());
    }
    let repo = SnapshotDir::create(dir).unwrap();
    seal(&repo, PREVIEW_MAGIC, 1, None, &expected, &bodies).unwrap();
}

fn open_cache(node: &Node) -> RedbCacheTier {
    let dir = node.config.storage.cache_path().unwrap();
    RedbCacheTier::open(dir, CACHE_BUDGET).unwrap()
}

fn wal_tip(node: &Node) -> Option<dolos_core::ChainPoint> {
    let stores = node::open_data_stores(&node.config);
    let tip = stores.wal.find_tip().unwrap().map(|(point, _)| point);
    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
    tip
}

fn state_cursor(node: &Node) -> Option<dolos_core::ChainPoint> {
    let stores = node::open_data_stores(&node.config);
    let cursor = stores.state.read_cursor().unwrap();
    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
    cursor
}

/// Replaces one candidate `assets` key with sentinel bytes without touching the
/// `cache-warmed` stamp. If a subsequent `dolos bootstrap` re-warms `assets`,
/// `warm_key` sees no valid watermark and overwrites the sentinel.
fn plant_asset_sentinel(node: &Node, key: &[u8]) {
    let tier = open_cache(node);
    tier.open_namespace(ASSETS.name, ASSETS.version).unwrap();
    tier.put(ASSETS.name, key, SENTINEL_VALUE, 1).unwrap();
    tier.flush().unwrap();
}

fn assert_asset_sentinel_intact(node: &Node, key: &[u8]) {
    let tier = open_cache(node);
    let entry = tier
        .get(ASSETS.name, key)
        .unwrap()
        .expect("sentinel key missing from cache");
    assert_eq!(
        entry.value.as_ref(),
        SENTINEL_VALUE,
        "namespace was re-warmed when it should have been skipped or adopted"
    );
}

/// Removes the `cache-warmed` table from an existing v1 `cache.redb` so it
/// matches a volume created by a 0.1.x release before the table existed.
fn strip_warmed_table(node: &Node) {
    use dolos_redb3::redb::{Database, TableDefinition};

    let path = node
        .config
        .storage
        .cache_path()
        .unwrap()
        .join(CACHE_FILE_NAME);
    let db = Database::create(&path).unwrap();
    let wx = db.begin_write().unwrap();
    let table: TableDefinition<&str, (u32, u64)> = TableDefinition::new("cache-warmed");
    wx.delete_table(table).unwrap();
    wx.commit().unwrap();
}

fn assert_node_starts_cleanly(node: &Node, expected_cursor: &dolos_core::ChainPoint) {
    let genesis = Arc::new(dolos_cardano::include::preview::load());
    let domain = node::start(node, &genesis);
    assert_eq!(
        domain.state().read_cursor().unwrap().as_ref(),
        Some(expected_cursor)
    );
    domain.shutdown().unwrap();
    drop(domain);

    let status = node.run(&["data", "status", "--format", "json"]);
    let summary: dolos::cli::DataSummary = serde_json::from_str(&assert_ok(&status)).unwrap();
    assert_eq!(summary.wal.tip_slot, Some(expected_cursor.slot()));
    assert_eq!(summary.state.tip_slot, Some(expected_cursor.slot()));
}

fn reports(stderr: &[u8], text: &str) -> bool {
    let squash = |s: &str| -> String {
        s.chars()
            .filter(|c| !c.is_whitespace() && !matches!(c, '│' | '×'))
            .collect()
    };
    squash(&String::from_utf8_lossy(stderr)).contains(&squash(text))
}

/// Empty store: restores snapshot, seeds WAL, warms & stamps `once`, warms
/// `every_start` without stamping. Second run skips both restore and `once`.
#[cfg(feature = "minibf")]
#[test]
fn empty_store_converges_and_second_run_skips_restore_and_once_warm() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    fixture.configure(&node, &[ASSETS.name], &[POOL_OFFCHAIN.name]);

    let first = assert_ok(&node.bootstrap());
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert!(
        first.contains("cache: warmed assets, pool-offchain"),
        "{first}"
    );
    assert_eq!(state_cursor(&node), Some(fixture.expected_cursor.clone()));
    assert_eq!(wal_tip(&node), Some(fixture.expected_cursor.clone()));

    let tier = open_cache(&node);
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(
        tier.get(POOL_OFFCHAIN.name, &fixture.pool_hash)
            .unwrap()
            .map(|e| e.value.to_vec()),
        Some(fixture.pool_body.clone())
    );
    assert_eq!(
        tier.warmed(POOL_OFFCHAIN.name).unwrap(),
        None,
        "every_start must never stamp cache-warmed"
    );
    drop(tier);

    // Plant sentinel in `assets` and remove the `pool-offchain` entry: on the
    // second run, `once` must keep the sentinel (not re-warmed) while
    // `every_start` refills `pool-offchain` and still leaves it unstamped.
    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let tier = open_cache(&node);
    tier.remove(POOL_OFFCHAIN.name, &fixture.pool_hash).unwrap();
    tier.flush().unwrap();
    drop(tier);

    let second = assert_ok(&node.bootstrap());
    assert!(second.contains("bootstrap: skipped restore"), "{second}");
    assert!(
        second.contains("cache: skipped assets; warmed pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);

    let tier = open_cache(&node);
    assert_eq!(
        tier.get(POOL_OFFCHAIN.name, &fixture.pool_hash)
            .unwrap()
            .map(|e| e.value.to_vec()),
        Some(fixture.pool_body.clone())
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}

/// Interrupted restore: killed mid-restore before any cache warm runs; the next
/// `dolos bootstrap` resumes, seeds WAL, and runs the cache warms; a following
/// run skips both restore and `once`.
#[cfg(all(unix, feature = "minibf"))]
#[test]
fn interrupted_restore_resumes_then_warms_and_converges() {
    let fixture = CacheFixture::new();
    let blobs = fixture.layers();
    let k = blobs.len() / 2;
    assert!(k >= 1, "fixture needs an epoch layer to record first");

    let node = fixture.node();
    fixture.configure(&node, &[ASSETS.name], &[POOL_OFFCHAIN.name]);

    let blob = &blobs[k];
    let aside = blob.with_extension("aside");
    std::fs::rename(blob, &aside).unwrap();
    assert!(std::process::Command::new("mkfifo")
        .arg(blob)
        .status()
        .unwrap()
        .success());

    let mut child = node
        .command()
        .arg("bootstrap")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let progress_path = node
        .config
        .storage
        .path
        .join(dolos_snapshot::restore::PROGRESS_FILE);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while dolos_snapshot::restore::RestoreProgress::load(&progress_path)
        .ok()
        .flatten()
        .map(|p| p.completed.len())
        != Some(k)
    {
        assert!(
            child.try_wait().unwrap().is_none(),
            "restore ended before layer {k}"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "restore never reached layer {k}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    std::thread::sleep(std::time::Duration::from_millis(200));
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success());

    std::fs::remove_file(blob).unwrap();
    std::fs::rename(&aside, blob).unwrap();

    assert!(
        !node
            .config
            .storage
            .cache_path()
            .unwrap()
            .join(CACHE_FILE_NAME)
            .exists(),
        "interrupted restore must not have touched the cache"
    );

    let resumed = assert_ok(&node.bootstrap());
    assert!(
        resumed.contains("bootstrap: resumed snapshot restore"),
        "{resumed}"
    );
    assert!(
        resumed.contains("cache: warmed assets, pool-offchain"),
        "{resumed}"
    );
    assert_eq!(wal_tip(&node), Some(fixture.expected_cursor.clone()));

    let tier = open_cache(&node);
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let again = assert_ok(&node.bootstrap());
    assert!(again.contains("bootstrap: skipped restore"), "{again}");
    assert!(
        again.contains("cache: skipped assets; warmed pool-offchain"),
        "{again}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);
    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}

/// A restore killed after finishing state/archive and before WAL seeding:
/// `dolos bootstrap` skips restore, seeds the WAL, and runs the cache warms;
/// the next run skips restore and `once`.
#[cfg(feature = "minibf")]
#[test]
fn restore_killed_before_wal_seed_seeds_wal_then_warms_and_converges() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    // Restore without cache first, then remove the WAL to simulate a kill right
    // after restore completed and before WAL seed / cache warm.
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        ..Default::default()
    });
    assert_ok(&node.bootstrap());

    let wal = node.config.wal_path().unwrap();
    std::fs::remove_file(&wal).unwrap();
    assert!(!wal.exists());

    fixture.configure(&node, &[ASSETS.name], &[POOL_OFFCHAIN.name]);
    let first = assert_ok(&node.bootstrap());
    assert!(
        first.contains("bootstrap: skipped restore, seeded WAL"),
        "{first}"
    );
    assert!(
        first.contains("cache: warmed assets, pool-offchain"),
        "{first}"
    );
    assert_eq!(wal_tip(&node), Some(fixture.expected_cursor.clone()));

    let tier = open_cache(&node);
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let second = assert_ok(&node.bootstrap());
    assert!(
        second.contains("bootstrap: skipped restore (node at "),
        "{second}"
    );
    assert!(
        second.contains("cache: skipped assets; warmed pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);
    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}

/// A finished node (store and WAL intact, cache never warmed): skips restore,
/// warms `once` + `every_start`, and skips both restore and `once` on rerun.
#[cfg(feature = "minibf")]
#[test]
fn finished_node_skips_restore_warms_cache_and_skips_once_on_rerun() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        ..Default::default()
    });
    assert_ok(&node.bootstrap());

    fixture.configure(&node, &[ASSETS.name], &[POOL_OFFCHAIN.name]);
    let first = assert_ok(&node.bootstrap());
    assert!(
        first.contains("bootstrap: skipped restore (node at "),
        "{first}"
    );
    assert!(
        first.contains("cache: warmed assets, pool-offchain"),
        "{first}"
    );

    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let second = assert_ok(&node.bootstrap());
    assert!(
        second.contains("bootstrap: skipped restore (node at "),
        "{second}"
    );
    assert!(
        second.contains("cache: skipped assets; warmed pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);
    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}

/// Clearing a once-warmed namespace with `dolos cache clear` removes its stamp
/// so the next `dolos bootstrap` warms it again, and the run after skips it.
#[test]
fn once_warmed_namespace_after_cache_clear_is_warmed_again() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    fixture.configure(&node, &[ASSETS.name], &[]);

    let first = assert_ok(&node.bootstrap());
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert!(first.contains("cache: warmed assets"), "{first}");

    let tier = open_cache(&node);
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    drop(tier);

    assert_ok(&node.run(&["cache", "clear", "--namespace", ASSETS.name]));

    let tier = open_cache(&node);
    assert_eq!(tier.entries(ASSETS.name).unwrap(), 0);
    assert_eq!(tier.warmed(ASSETS.name).unwrap(), None);
    drop(tier);

    let rewarmed = assert_ok(&node.bootstrap());
    assert!(
        rewarmed.contains("bootstrap: skipped restore"),
        "{rewarmed}"
    );
    assert!(rewarmed.contains("cache: warmed assets"), "{rewarmed}");

    let tier = open_cache(&node);
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    drop(tier);

    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let third = assert_ok(&node.bootstrap());
    assert!(third.contains("bootstrap: skipped restore"), "{third}");
    assert!(third.contains("cache: skipped assets"), "{third}");
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);
    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}

/// A failing `every_start` warm logs the namespace and cause, stamps nothing,
/// continues through remaining `every_start` namespaces, exits 0, and leaves a
/// node that starts cleanly and skips `once` on a second run.
#[cfg(feature = "minibf")]
#[test]
fn failing_every_start_warm_logs_and_exits_zero_and_node_starts() {
    let fixture = CacheFixture::new();
    // Break the anchors repository under the network root so `pool-offchain`
    // fails when warming from `<stelae.source>/anchors`.
    std::fs::remove_dir_all(fixture.root.join("anchors")).unwrap();

    let node = fixture.node();
    fixture.configure(
        &node,
        &[ASSETS.name],
        &[POOL_OFFCHAIN.name, DREP_OFFCHAIN.name],
    );

    let first_out = node.bootstrap();
    let first = assert_ok(&first_out);
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert!(
        first.contains("cache: warmed assets, drep-offchain; failed pool-offchain"),
        "{first}"
    );

    let stderr = String::from_utf8_lossy(&first_out.stderr);
    assert!(stderr.contains(POOL_OFFCHAIN.name), "{stderr}");
    assert!(stderr.contains("anchors"), "{stderr}");

    let tier = open_cache(&node);
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    assert_eq!(tier.warmed(DREP_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    // Node starts cleanly despite the failed every_start warm.
    assert_node_starts_cleanly(&node, &fixture.expected_cursor);

    // Second run skips restore and `once` (`assets`), retries `every_start`
    // (still failing cleanly), and exits 0.
    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let second_out = node.bootstrap();
    let second = assert_ok(&second_out);
    assert!(second.contains("bootstrap: skipped restore"), "{second}");
    assert!(
        second.contains("cache: skipped assets; warmed drep-offchain; failed pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);

    // Restoring the anchors archive lets the next run warm `pool-offchain`.
    seal_pool_anchors(
        &fixture.root.join("anchors"),
        &[(fixture.pool_hash, fixture.pool_body.clone())],
    );
    let third = assert_ok(&node.bootstrap());
    assert!(third.contains("bootstrap: skipped restore"), "{third}");
    assert!(
        third.contains("cache: skipped assets; warmed pool-offchain, drep-offchain"),
        "{third}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);
    let tier = open_cache(&node);
    assert_eq!(
        tier.get(POOL_OFFCHAIN.name, &fixture.pool_hash)
            .unwrap()
            .map(|e| e.value.to_vec()),
        Some(fixture.pool_body.clone())
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
}

/// A failing `once` warm stops `dolos bootstrap` (exit non-zero) and stamps
/// nothing for the failing namespace (covering both per-key failures and
/// candidate-scan errors). Once fixed, a rerun converges cleanly.
#[cfg(feature = "minibf")]
#[test]
fn failing_once_warm_exits_nonzero_and_stamps_nothing() {
    let fixture = CacheFixture::new();
    std::fs::remove_dir_all(fixture.root.join("anchors")).unwrap();

    // 1. Per-key failure on `pool-offchain` in `once` after `assets` succeeds:
    //    `assets` stays stamped, `pool-offchain` stamps nothing, exit 1.
    let node = fixture.node();
    fixture.configure(&node, &[ASSETS.name, POOL_OFFCHAIN.name], &[]);

    let failed = node.bootstrap();
    assert_eq!(failed.status.code(), Some(1));
    assert!(
        reports(&failed.stderr, POOL_OFFCHAIN.name),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert!(
        reports(&failed.stderr, "anchors"),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );

    let tier = open_cache(&node);
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    // Fix anchors: rerun skips restore and `assets`, warms & stamps
    // `pool-offchain`.
    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    seal_pool_anchors(
        &fixture.root.join("anchors"),
        &[(fixture.pool_hash, fixture.pool_body.clone())],
    );

    let recovered = assert_ok(&node.bootstrap());
    assert!(
        recovered.contains("bootstrap: skipped restore"),
        "{recovered}"
    );
    assert!(
        recovered.contains("cache: skipped assets; warmed pool-offchain"),
        "{recovered}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);

    let tier = open_cache(&node);
    assert_eq!(
        tier.warmed(POOL_OFFCHAIN.name).unwrap().map(|r| r.version),
        Some(POOL_OFFCHAIN.version)
    );
    drop(tier);

    let converged = assert_ok(&node.bootstrap());
    assert!(
        converged.contains("bootstrap: skipped restore"),
        "{converged}"
    );
    assert!(
        converged.contains("cache: skipped assets, pool-offchain"),
        "{converged}"
    );

    // 2. Candidate-scan error on `assets` in `once` (unindexed sealed asset): exits
    //    1 and stamps nothing.
    let unindexed_node = fixture.node();
    unindexed_node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        ..Default::default()
    });
    assert_ok(&unindexed_node.bootstrap());

    let stores = node::open_data_stores(&unindexed_node.config);
    let writer = stores.archive.start_writer().unwrap();
    let stray = [[0xee; 28].as_slice(), b"OLD"].concat();
    writer
        .write_log_typed(
            1,
            &999u32,
            &dolos_cardano::model::FirstMintChunk::new(1, vec![stray]),
        )
        .unwrap();
    writer.commit().unwrap();
    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
    drop(stores);

    fixture.configure(&unindexed_node, &[ASSETS.name], &[]);
    let failed = unindexed_node.bootstrap();
    assert_eq!(failed.status.code(), Some(1));
    assert!(
        reports(&failed.stderr, ASSETS.name),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert!(
        reports(&failed.stderr, "rebuild"),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );

    let tier = open_cache(&unindexed_node);
    assert_eq!(tier.warmed(ASSETS.name).unwrap(), None);
}

/// A 0.1.x volume carrying a populated `cache.redb` without the `cache-warmed`
/// table: populated `once` namespaces are adopted in one batch without
/// re-warming, unpopulated `once` namespaces are warmed, and a second run skips
/// every `once` namespace. A pre-table file with empty `once` closes the
/// adoption window against later lazy hits.
#[cfg(feature = "minibf")]
#[test]
fn pre_table_volume_adopts_populated_once_namespaces_without_rewarming() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        ..Default::default()
    });
    assert_ok(&node.bootstrap());

    // Populate `assets` with a sentinel entry and leave `totals` empty, then
    // strip `cache-warmed` to match a 0.1.x volume.
    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    strip_warmed_table(&node);

    let tier = open_cache(&node);
    assert!(!tier.has_warmed_table().unwrap());
    assert_eq!(tier.entries(ASSETS.name).unwrap(), 1);
    assert_eq!(tier.entries(TOTALS.name).unwrap(), 0);
    drop(tier);

    // Put `totals` (unpopulated) BEFORE `assets` (populated) in `once` to prove
    // batch adoption runs before any warm creates `cache-warmed`.
    fixture.configure(&node, &[TOTALS.name, ASSETS.name], &[POOL_OFFCHAIN.name]);

    let first = assert_ok(&node.bootstrap());
    assert!(first.contains("bootstrap: skipped restore"), "{first}");
    assert!(
        first.contains("cache: adopted assets; warmed totals, pool-offchain"),
        "{first}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);

    let tier = open_cache(&node);
    assert!(tier.has_warmed_table().unwrap());
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(
        tier.warmed(TOTALS.name).unwrap().map(|r| r.version),
        Some(TOTALS.version)
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    // Second run skips both restore and every `once` namespace.
    let second = assert_ok(&node.bootstrap());
    assert!(second.contains("bootstrap: skipped restore"), "{second}");
    assert!(
        second.contains("cache: skipped totals, assets; warmed pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);
    assert_node_starts_cleanly(&node, &fixture.expected_cursor);

    // Pre-table volume upgraded with `once = []` and `every_start =
    // ["pool-offchain"]` closes the adoption window so later lazy `assets` hits
    // are NOT adopted.
    let window_node = fixture.node();
    window_node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        ..Default::default()
    });
    assert_ok(&window_node.bootstrap());
    let tier = open_cache(&window_node);
    tier.flush().unwrap();
    drop(tier);
    strip_warmed_table(&window_node);
    assert!(!open_cache(&window_node).has_warmed_table().unwrap());

    fixture.configure(&window_node, &[], &[POOL_OFFCHAIN.name]);
    assert_ok(&window_node.bootstrap());
    assert!(open_cache(&window_node).has_warmed_table().unwrap());

    // Simulate a lazy hit in `assets`, then add `assets` to `once`: it must
    // warm (overwriting the sentinel) rather than adopting the lazy hit.
    plant_asset_sentinel(&window_node, &fixture.asset_keys[0]);
    fixture.configure(&window_node, &[ASSETS.name], &[]);
    let after = assert_ok(&window_node.bootstrap());
    assert!(after.contains("cache: warmed assets"), "{after}");

    let tier = open_cache(&window_node);
    assert_ne!(
        tier.get(ASSETS.name, &fixture.asset_keys[0])
            .unwrap()
            .unwrap()
            .value
            .as_ref(),
        SENTINEL_VALUE,
        "lazy hit after adoption window closed must be warmed, not adopted"
    );
}

/// Cache-only `[bootstrap]` (no `[bootstrap.stelae]`, a node fed by `dolos
/// sync`): does nothing on an empty store, skips without stamping before a
/// sealed epoch exists, warms and converges on a synced node, and refuses
/// interrupted restores and foreign data.
#[cfg(feature = "minibf")]
#[test]
fn cache_only_bootstrap_skips_empty_store_and_warms_synced_node() {
    // 1. Empty store: does nothing, creates no files, exits 0.
    let empty = Node::with_tables("[storage.cache.admission]\nassets = 0\n");
    empty.set_bootstrap(Some(&BootstrapConfig {
        stelae: None,
        cache: Some(BootstrapCacheConfig {
            once: vec![ASSETS.name.to_owned()],
            every_start: vec![],
        }),
    }));
    let stdout = assert_ok(&empty.bootstrap());
    assert!(stdout.contains("bootstrap: nothing to do"), "{stdout}");
    assert!(!empty.config.storage.path.exists());

    // 2. Synced node still in epoch 0 (no sealed epoch yet): skips `once` without
    //    stamping and exits 0.
    let early = Node::with_tables("[storage.cache.admission]\nassets = 0\n");
    early.sync();
    early.set_bootstrap(Some(&BootstrapConfig {
        stelae: None,
        cache: Some(BootstrapCacheConfig {
            once: vec![ASSETS.name.to_owned()],
            every_start: vec![],
        }),
    }));
    let stdout = assert_ok(&early.bootstrap());
    assert!(stdout.contains("bootstrap: no restore"), "{stdout}");
    assert!(stdout.contains("cache: skipped assets"), "{stdout}");
    assert_eq!(open_cache(&early).warmed(ASSETS.name).unwrap(), None);

    // 3. Synced node with sealed epochs (custom network -> no official anchors):
    //    warms and stamps `assets`, skips `pool-offchain` cleanly without stamping,
    //    and skips `assets` on a second run.
    let synced = Node::with_tables("[storage.cache.admission]\nassets = 0\n");
    synced.sync_chain(
        Arc::new(dolos_cardano::include::preview::load()),
        GenesisConfig::in_dir(synced.root.path()),
        sealed_minting_chain(),
    );
    let pool_hash = stelae_anchors::body_hash(br#"{"name":"Synced Pool","ticker":"SPL"}"#);
    seed_pool(&synced, 0x22, pool_hash, "https://synced-pool.invalid");

    let stores = node::open_data_stores(&synced.config);
    let asset_keys: Vec<Vec<u8>> = stores
        .archive
        .iter_logs_typed::<dolos_cardano::model::FirstMintChunk>(None)
        .unwrap()
        .flat_map(|row| row.unwrap().2.into_items())
        .collect();
    stores.state.shutdown().unwrap();
    stores.archive.shutdown().unwrap();
    drop(stores);

    synced.set_bootstrap(Some(&BootstrapConfig {
        stelae: None,
        cache: Some(BootstrapCacheConfig {
            once: vec![ASSETS.name.to_owned()],
            every_start: vec![POOL_OFFCHAIN.name.to_owned()],
        }),
    }));
    let first = assert_ok(&synced.bootstrap());
    assert!(
        first.contains("bootstrap: no restore, seeded WAL"),
        "{first}"
    );
    assert!(
        first.contains("cache: skipped pool-offchain; warmed assets"),
        "{first}"
    );

    let tier = open_cache(&synced);
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        asset_keys.len()
    );
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    plant_asset_sentinel(&synced, &asset_keys[0]);
    let second = assert_ok(&synced.bootstrap());
    assert!(
        second.contains("bootstrap: no restore (node at "),
        "{second}"
    );
    assert!(
        second.contains("cache: skipped assets, pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&synced, &asset_keys[0]);

    // 4. Interrupted restore records on a cache-only config are refused.
    let interrupted = Node::with_tables("[storage.cache.admission]\nassets = 0\n");
    std::fs::create_dir_all(&interrupted.config.storage.path).unwrap();
    std::fs::write(
        interrupted
            .config
            .storage
            .path
            .join(dolos_snapshot::restore::SOURCE_FILE),
        "{}",
    )
    .unwrap();
    interrupted.set_bootstrap(Some(&BootstrapConfig {
        stelae: None,
        cache: Some(BootstrapCacheConfig {
            once: vec![ASSETS.name.to_owned()],
            every_start: vec![],
        }),
    }));
    let refused = interrupted.bootstrap();
    assert_eq!(refused.status.code(), Some(1));
    assert!(
        reports(&refused.stderr, "was interrupted"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );

    // 5. Foreign data without a state cursor is refused naming `data reset`.
    let foreign = Node::with_tables("[storage.cache.admission]\nassets = 0\n");
    let wal =
        dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&foreign.config).unwrap();
    wal.reset_to(&dolos_core::ChainPoint::Specific(1, [7; 32].into()))
        .unwrap();
    drop(wal);
    foreign.set_bootstrap(Some(&BootstrapConfig {
        stelae: None,
        cache: Some(BootstrapCacheConfig {
            once: vec![ASSETS.name.to_owned()],
            every_start: vec![],
        }),
    }));
    let refused = foreign.bootstrap();
    assert_eq!(refused.status.code(), Some(1));
    assert!(
        reports(&refused.stderr, "dolos data reset --yes"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
}

/// An `oci://` Stelae source with `insecure = true` restores from
/// `<source>/dolos` + `<source>/blocks` and warms off-chain anchors from
/// `<source>/anchors`, forwarding invocation credentials; a second run makes
/// zero restore requests and skips `once`.
#[cfg(feature = "minibf")]
#[test]
fn oci_source_derives_anchors_repo_forwards_credentials_and_converges() {
    use stelae_anchors::{seal, Bodies, Expected, Kind};

    static PROVIDER: std::sync::Once = std::sync::Once::new();
    PROVIDER.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });

    let fixture = CacheFixture::new();
    let registry = fault_registry::FaultRegistry::spawn();
    let scratch = fixture._origin.root.path().join("oci-scratch");
    let open_repo = |name: &str| {
        dolos_snapshot::registry::open(
            &registry.repository(name),
            true,
            Default::default(),
            scratch.clone(),
            Default::default(),
        )
        .unwrap()
    };

    paired::pair(
        &fixture.root,
        &open_repo("net/dolos"),
        &open_repo("net/blocks"),
    );

    // Publish `net/anchors` on the same registry.
    let anchors_repo = open_repo("net/anchors");
    let mut expected = Expected::default();
    expected.pools.insert(fixture.pool_hash);
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, fixture.pool_hash, fixture.pool_body.clone());
    seal(&anchors_repo, PREVIEW_MAGIC, 1, None, &expected, &bodies).unwrap();

    let repo = registry.repository("net");
    let oci_url = format!("oci://{}/{}", repo.registry(), repo.repository());

    let node = fixture.node();
    node.set_bootstrap(Some(&BootstrapConfig {
        stelae: Some(StelaeBootstrapConfig {
            source: Some(oci_url.clone()),
            insecure: true,
            ..Default::default()
        }),
        cache: Some(BootstrapCacheConfig {
            once: vec![ASSETS.name.to_owned()],
            every_start: vec![POOL_OFFCHAIN.name.to_owned()],
        }),
    }));

    // Run with explicit credentials (user + credentials file) to confirm they
    // pass cleanly through both the restore and the anchors warm.
    let creds_file = node.root.path().join("creds.toml");
    std::fs::write(&creds_file, "password = \"test-secret\"\n").unwrap();
    let first_out = node::output(
        node.command()
            .args([
                "bootstrap",
                "--registry-user",
                "reader",
                "--registry-credentials-file",
                creds_file.to_str().unwrap(),
            ])
            .env_remove("DOLOS_STELAE_USER")
            .env_remove("DOLOS_STELAE_PASSWORD")
            .env_remove("DOLOS_STELAE_TOKEN"),
    );
    let first = assert_ok(&first_out);
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert!(
        first.contains("cache: warmed assets, pool-offchain"),
        "{first}"
    );

    let tier = open_cache(&node);
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap().map(|r| r.version),
        Some(ASSETS.version)
    );
    assert_eq!(
        tier.get(POOL_OFFCHAIN.name, &fixture.pool_hash)
            .unwrap()
            .map(|e| e.value.to_vec()),
        Some(fixture.pool_body.clone())
    );
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), None);
    drop(tier);

    // Second run with all anchors already cached makes zero manifest GETs at
    // all (neither restore nor anchors) and keeps the `once` sentinel intact.
    plant_asset_sentinel(&node, &fixture.asset_keys[0]);
    let manifests_before = registry.manifest_gets();
    let second = assert_ok(&node.bootstrap());
    assert_eq!(
        registry.manifest_gets(),
        manifests_before,
        "second run contacted the registry unexpectedly"
    );
    assert!(second.contains("bootstrap: skipped restore"), "{second}");
    assert!(
        second.contains("cache: skipped assets; warmed pool-offchain"),
        "{second}"
    );
    assert_asset_sentinel_intact(&node, &fixture.asset_keys[0]);

    // Verify credentials actually arrive on the wire when fetching
    // `<stelae.source>/anchors` on an already-restored node.
    {
        use base64::Engine as _;
        use std::io::{BufRead as _, BufReader, Write as _};
        use std::net::TcpListener;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Mutex,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));

        let stop_bg = Arc::clone(&stop);
        let seen_bg = Arc::clone(&seen);
        let handle = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).ok();
                        stream
                            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                            .ok();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut request_line = String::new();
                        if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                            continue;
                        }
                        let path = request_line
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or_default()
                            .to_owned();
                        let mut auth = None;
                        loop {
                            let mut line = String::new();
                            if reader.read_line(&mut line).unwrap_or(0) == 0
                                || line.trim().is_empty()
                            {
                                break;
                            }
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("authorization") {
                                    auth = Some(v.trim().to_owned());
                                }
                            }
                        }
                        seen_bg.lock().unwrap().push((path.clone(), auth.clone()));
                        let (status, extra, body): (&str, &str, &[u8]) = if auth.is_none() {
                            (
                                "401 Unauthorized",
                                "WWW-Authenticate: Basic realm=\"test\"\r\n",
                                br#"{"errors":[{"code":"UNAUTHORIZED","message":"auth required"}]}"#,
                            )
                        } else if path == "/v2/" {
                            (
                                "200 OK",
                                "Docker-Distribution-Api-Version: registry/2.0\r\n",
                                b"{}",
                            )
                        } else {
                            (
                                "404 Not Found",
                                "",
                                br#"{"errors":[{"code":"NAME_UNKNOWN","message":"not found"}]}"#,
                            )
                        };
                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.write_all(body);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let tier = open_cache(&node);
        tier.remove(POOL_OFFCHAIN.name, &fixture.pool_hash).unwrap();
        tier.flush().unwrap();
        drop(tier);

        node.set_bootstrap(Some(&BootstrapConfig {
            stelae: Some(StelaeBootstrapConfig {
                source: Some(format!("oci://{addr}/net")),
                insecure: true,
                ..Default::default()
            }),
            cache: Some(BootstrapCacheConfig {
                once: vec![],
                every_start: vec![POOL_OFFCHAIN.name.to_owned()],
            }),
        }));

        let out = node::output(
            node.command()
                .args([
                    "bootstrap",
                    "--registry-user",
                    "reader",
                    "--registry-credentials-file",
                    creds_file.to_str().unwrap(),
                ])
                .env_remove("DOLOS_STELAE_USER")
                .env_remove("DOLOS_STELAE_PASSWORD")
                .env_remove("DOLOS_STELAE_TOKEN"),
        );
        stop.store(true, Ordering::Release);
        handle.join().unwrap();

        // `every_start` logs the 404 and exits 0.
        let stdout = assert_ok(&out);
        assert!(stdout.contains("failed pool-offchain"), "{stdout}");

        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("reader:test-secret")
        );
        let requests = seen.lock().unwrap();
        assert!(
            requests
                .iter()
                .any(|(path, auth)| path.starts_with("/v2/net/anchors/")
                    && auth.as_deref() == Some(expected_auth.as_str())),
            "expected authenticated /v2/net/anchors/ request, saw: {requests:?}"
        );
    }

    // Missing credentials file on an already-restored node with an `oci://`
    // off-chain warm (both `once` and `every_start`) fails cleanly before
    // opening the registry.
    let missing_creds = node.root.path().join("missing-creds.toml");
    for (once, every_start) in [
        (vec![POOL_OFFCHAIN.name.to_owned()], vec![]),
        (vec![], vec![POOL_OFFCHAIN.name.to_owned()]),
    ] {
        node.set_bootstrap(Some(&BootstrapConfig {
            stelae: Some(StelaeBootstrapConfig {
                source: Some(oci_url.clone()),
                insecure: true,
                ..Default::default()
            }),
            cache: Some(BootstrapCacheConfig { once, every_start }),
        }));
        let bad_creds = node::output(
            node.command()
                .args([
                    "bootstrap",
                    "--registry-credentials-file",
                    missing_creds.to_str().unwrap(),
                ])
                .env_remove("DOLOS_STELAE_USER")
                .env_remove("DOLOS_STELAE_PASSWORD")
                .env_remove("DOLOS_STELAE_TOKEN"),
        );
        assert_eq!(bad_creds.status.code(), Some(1));
        assert!(
            reports(&bad_creds.stderr, "registry credentials"),
            "{}",
            String::from_utf8_lossy(&bad_creds.stderr)
        );
        assert_eq!(open_cache(&node).warmed(POOL_OFFCHAIN.name).unwrap(), None);
    }
}

/// A local namespace configured under `every_start` fills absent candidates on
/// the first run, refills removed candidates on subsequent runs, and never
/// stamps `cache-warmed`.
#[test]
fn local_namespace_in_every_start_fills_and_refills_without_stamping() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    fixture.configure(&node, &[], &[ASSETS.name]);

    let first = assert_ok(&node.bootstrap());
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert!(first.contains("cache: warmed assets"), "{first}");

    let tier = open_cache(&node);
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    for key in &fixture.asset_keys {
        assert!(
            tier.get(ASSETS.name, key).unwrap().is_some(),
            "expected persisted asset entry after first every_start warm"
        );
    }
    assert_eq!(
        tier.warmed(ASSETS.name).unwrap(),
        None,
        "every_start must never stamp cache-warmed"
    );

    // Remove a real candidate entry; the next bootstrap must refill it while
    // leaving the namespace unstamped.
    tier.remove(ASSETS.name, &fixture.asset_keys[0]).unwrap();
    tier.flush().unwrap();
    assert!(tier
        .get(ASSETS.name, &fixture.asset_keys[0])
        .unwrap()
        .is_none());
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len() - 1
    );
    drop(tier);

    let second = assert_ok(&node.bootstrap());
    assert!(second.contains("bootstrap: skipped restore"), "{second}");
    assert!(second.contains("cache: warmed assets"), "{second}");

    let tier = open_cache(&node);
    assert!(
        tier.get(ASSETS.name, &fixture.asset_keys[0])
            .unwrap()
            .is_some(),
        "every_start must refill removed local candidate entry"
    );
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    assert_eq!(tier.warmed(ASSETS.name).unwrap(), None);
    drop(tier);

    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}

/// Moving namespaces that already carry a `cache-warmed` stamp (for example
/// from a prior `once` run or a manual full-scan warm) into `every_start` must
/// still warm them and restore removed entries rather than skipping on the
/// stamp.
#[cfg(feature = "minibf")]
#[test]
fn every_start_refills_stamped_namespace_when_entries_are_missing() {
    let fixture = CacheFixture::new();
    let node = fixture.node();
    fixture.configure(&node, &[ASSETS.name, POOL_OFFCHAIN.name], &[]);

    let first = assert_ok(&node.bootstrap());
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert!(
        first.contains("cache: warmed assets, pool-offchain"),
        "{first}"
    );

    let tier = open_cache(&node);
    let assets_stamp = tier
        .warmed(ASSETS.name)
        .unwrap()
        .expect("once warm stamps assets");
    let pool_stamp = tier
        .warmed(POOL_OFFCHAIN.name)
        .unwrap()
        .expect("once warm stamps pool-offchain");
    assert_eq!(assets_stamp.version, ASSETS.version);
    assert_eq!(pool_stamp.version, POOL_OFFCHAIN.version);
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    assert_eq!(
        tier.get(POOL_OFFCHAIN.name, &fixture.pool_hash)
            .unwrap()
            .map(|e| e.value.to_vec()),
        Some(fixture.pool_body.clone())
    );

    // Remove a real candidate entry from each namespace while keeping both
    // durable `cache-warmed` stamps intact.
    tier.remove(ASSETS.name, &fixture.asset_keys[0]).unwrap();
    tier.remove(POOL_OFFCHAIN.name, &fixture.pool_hash).unwrap();
    tier.flush().unwrap();
    assert!(tier
        .get(ASSETS.name, &fixture.asset_keys[0])
        .unwrap()
        .is_none());
    assert!(tier
        .get(POOL_OFFCHAIN.name, &fixture.pool_hash)
        .unwrap()
        .is_none());
    assert_eq!(tier.warmed(ASSETS.name).unwrap(), Some(assets_stamp));
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), Some(pool_stamp));
    drop(tier);

    // Reconfigure both stamped namespaces under `every_start` and run
    // bootstrap: both missing entries must be restored instead of skipped.
    fixture.configure(&node, &[], &[ASSETS.name, POOL_OFFCHAIN.name]);
    let second = assert_ok(&node.bootstrap());
    assert!(second.contains("bootstrap: skipped restore"), "{second}");
    assert!(
        second.contains("cache: warmed assets, pool-offchain"),
        "{second}"
    );

    let tier = open_cache(&node);
    assert!(
        tier.get(ASSETS.name, &fixture.asset_keys[0])
            .unwrap()
            .is_some(),
        "every_start must refill removed assets entry despite prior stamp"
    );
    assert_eq!(
        tier.entries(ASSETS.name).unwrap() as usize,
        fixture.asset_keys.len()
    );
    assert_eq!(
        tier.get(POOL_OFFCHAIN.name, &fixture.pool_hash)
            .unwrap()
            .map(|e| e.value.to_vec()),
        Some(fixture.pool_body.clone()),
        "every_start must refill removed pool-offchain entry despite prior stamp"
    );
    assert_eq!(tier.warmed(ASSETS.name).unwrap(), Some(assets_stamp));
    assert_eq!(tier.warmed(POOL_OFFCHAIN.name).unwrap(), Some(pool_stamp));
    drop(tier);

    assert_node_starts_cleanly(&node, &fixture.expected_cursor);
}
