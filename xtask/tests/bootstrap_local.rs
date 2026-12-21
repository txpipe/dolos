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
    drop(state);

    // 3. Ambient root and per-store `DOLOS_*` overrides pointing to an idle
    //    innocent dataset do not bypass the held-store refusal or touch the
    //    innocent dataset.
    let innocent_dir = root.path().join("innocent-data");
    let mut innocent_cfg = config.clone();
    innocent_cfg.storage.path = innocent_dir.clone();
    let stores = open_data_stores::<CardanoDelta>(&innocent_cfg).unwrap();
    let writer = stores.state.start_writer().unwrap();
    writer
        .set_cursor(ChainPoint::Specific(99, [8u8; 32].into()))
        .unwrap();
    writer.commit().unwrap();
    drop(stores);

    let held_wal = open_wal_store::<CardanoDelta>(&config).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_cargo-xtask"))
        .current_dir(root.path())
        .env("DOLOS_STORAGE__PATH", &innocent_dir)
        .env("DOLOS_STORAGE__STATE__PATH", innocent_dir.join("state"))
        .env("DOLOS_SYNC__WAL_PATH", innocent_dir.join("wal"))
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

    let innocent_state = open_state_store(&innocent_cfg).unwrap();
    assert_eq!(
        innocent_state.read_cursor().unwrap(),
        Some(ChainPoint::Specific(99, [8u8; 32].into()))
    );
    innocent_state.shutdown().unwrap();
    drop(innocent_state);

    // 4. End-to-end `cargo-xtask` child execution with ambient root + per-store
    //    `DOLOS_*` overrides: a fake `cargo` in PATH verifies that zero `DOLOS_*`
    //    env vars reach the spawned reset/replay child and exact argv is passed.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let shim_dir = root.path().join("shim-bin");
        std::fs::create_dir_all(&shim_dir).unwrap();
        let calls_log = root.path().join("cargo-calls.log");
        let env_log = root.path().join("cargo-env.log");
        let shim = shim_dir.join("cargo");
        std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\nenv | grep -i '^DOLOS_' >> '{}' || true\nprintf '%s\\n' \"$*\" >> '{}'\n",
                env_log.display(),
                calls_log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_env = format!(
            "{}:{}",
            shim_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = Command::new(env!("CARGO_BIN_EXE_cargo-xtask"))
            .current_dir(root.path())
            .env("PATH", path_env)
            .env("DOLOS_STORAGE__PATH", &innocent_dir)
            .env("DOLOS_STORAGE__STATE__PATH", innocent_dir.join("state"))
            .env("DOLOS_STORAGE__ARCHIVE__PATH", innocent_dir.join("archive"))
            .env(
                "DOLOS_STORAGE__ARCHIVE__BLOCKS_PATH",
                innocent_dir.join("blocks"),
            )
            .env("DOLOS_SYNC__WAL_PATH", innocent_dir.join("wal"))
            .env("DOLOS_STORAGE__CACHE__PATH", innocent_dir.join("cache"))
            .env("DOLOS_MEMPOOL__PATH", innocent_dir.join("mempool"))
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
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let leaked = std::fs::read_to_string(&env_log).unwrap_or_default();
        assert!(
            leaked.trim().is_empty(),
            "ambient DOLOS_* vars leaked to child: {leaked}"
        );
        let calls: Vec<String> = std::fs::read_to_string(&calls_log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert!(calls[0].contains(" data reset --yes"), "{calls:?}");
        let snap_str = std::fs::canonicalize(&snapshot)
            .unwrap()
            .display()
            .to_string();
        assert!(
            calls[1].contains(&format!("--download-dir {snap_str} --stop-epoch 1")),
            "{calls:?}"
        );
    }
}
