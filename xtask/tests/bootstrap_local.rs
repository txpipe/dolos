//! Regression checks for `cargo xtask bootstrap-mithril-local` through the
//! compiled `cargo-xtask` CLI binary.

use std::process::Command;

use dolos::storage::{open_data_stores, open_state_store, open_wal_store};
use dolos_cardano::CardanoDelta;
use dolos_core::{
    config::RootConfig, ChainPoint, StateStore as _, StateWriter as _, WalStore as _,
};
use dolos_testing::{
    blocks::write_immutable_chunks,
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
};

const TEMPLATE: &str = r#"
compatibility = "v2-beta.6"

[chain]
protocol = "cardano"
network = "preview"

[upstream]
peer_address = "preview-node.world.dev.cardano.org:30002"

[storage]
path = "data"
"#;

fn setup_repo() -> (tempfile::TempDir, RootConfig) {
    let root = tempfile::tempdir().unwrap();
    let templates = root.path().join("xtask").join("templates");
    std::fs::create_dir_all(&templates).unwrap();
    std::fs::write(templates.join("default-preview.toml"), TEMPLATE).unwrap();
    std::fs::write(
        root.path().join("xtask.toml"),
        r#"
instances_root = "./instances"

[snapshots]
mainnet = "./snapshots/mainnet"
preview = "./snapshots/preview"
preprod = "./snapshots/preprod"
"#,
    )
    .unwrap();

    let instance_dir = root.path().join("instances").join("test-preview-1");
    let data_dir = instance_dir.join("data");
    std::fs::create_dir_all(&instance_dir).unwrap();

    let mut config: RootConfig = toml::from_str(TEMPLATE).unwrap();
    config.storage.path = data_dir.clone();

    let stores = open_data_stores::<CardanoDelta>(&config).unwrap();
    let writer = stores.state.start_writer().unwrap();
    writer
        .set_cursor(ChainPoint::Specific(17, [3u8; 32].into()))
        .unwrap();
    writer.commit().unwrap();
    stores
        .wal
        .reset_to(&ChainPoint::Specific(17, [3u8; 32].into()))
        .unwrap();
    drop(stores);

    (root, config)
}

#[test]
fn bootstrap_mithril_local_preserves_dataset_on_bad_source_and_active_store() {
    let (root, config) = setup_repo();
    let snapshot = root.path().join("snapshots").join("preview");
    std::fs::create_dir_all(&snapshot).unwrap();

    // 1. Snapshot dir exists without `immutable/`: refused, dataset intact.
    let output = Command::new(env!("CARGO_BIN_EXE_cargo-xtask"))
        .current_dir(root.path())
        .args([
            "bootstrap-mithril-local",
            "--network",
            "preview",
            "--stop-epoch",
            "1",
            "--force",
            "--skip-seed",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("no `immutable` directory"), "{stderr}");

    let state = open_state_store(&config).unwrap();
    assert_eq!(
        state.read_cursor().unwrap(),
        Some(ChainPoint::Specific(17, [3u8; 32].into()))
    );
    state.shutdown().unwrap();
    drop(state);

    // 2. Valid snapshot with an active WAL held open: refused, dataset intact.
    let immutable = snapshot.join("immutable");
    std::fs::create_dir_all(&immutable).unwrap();
    let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 4,
        slot: 0,
        start_block: 0,
        ..Default::default()
    });
    write_immutable_chunks(&immutable, &[&blocks[..2], &blocks[2..]]);

    let held_wal = open_wal_store::<CardanoDelta>(&config).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_cargo-xtask"))
        .current_dir(root.path())
        .args([
            "bootstrap-mithril-local",
            "--network",
            "preview",
            "--stop-epoch",
            "1",
            "--force",
            "--skip-seed",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("in use by another process"), "{stderr}");
    drop(held_wal);

    let state = open_state_store(&config).unwrap();
    assert_eq!(
        state.read_cursor().unwrap(),
        Some(ChainPoint::Specific(17, [3u8; 32].into()))
    );
    state.shutdown().unwrap();
}
