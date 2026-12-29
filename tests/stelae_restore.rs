//! `dolos bootstrap` convergence over `[bootstrap.stelae]`, end to end against
//! real on-disk stores and both `file://` and in-process `oci://` sources.
//!
//! The restore driver itself is covered by `cargo test -p dolos-snapshot`,
//! which runs it against both live backend bindings. What only this suite
//! reaches is the operator's binary path: `dolos.toml`, `open_state_store` /
//! `open_archive_store` backend enums standing in for the store traits,
//! declarative convergence from the stores' own state (restore, resume, skip,
//! WAL seed, and foreign-data / missing-config refusals), and `dolos data
//! reset --yes` as the sole destructive wipe.

#[path = "../crates/snapshot/tests/fault_registry/mod.rs"]
mod fault_registry;
mod node;
#[path = "../crates/snapshot/tests/paired/mod.rs"]
mod paired;

use dolos_core::{
    config::{BootstrapCacheConfig, BootstrapConfig, StelaeBootstrapConfig},
    ArchiveStore as _, StateStore as _, WalStore as _,
};
use node::{assert_ok, Node};

/// What a node holds, in the four numbers a restore has to reproduce.
///
/// Deliberately not a `data summary`: that reports tips, and a restore that
/// landed the right cursor over an empty ledger would pass it.
///
/// The WAL is deliberately not here — see
/// `a_restored_node_has_a_wal_seeded_from_its_own_cursor`, which is a claim
/// about the restored node rather than a comparison against this fixture.
#[derive(Debug, PartialEq, Eq)]
struct Contents {
    cursor: Option<dolos_core::ChainPoint>,
    blocks: usize,
    utxos: usize,
    exact_records: usize,
}

impl Contents {
    fn read(node: &Node) -> Self {
        let stores =
            dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();

        let contents = Self {
            cursor: stores.state.read_cursor().unwrap(),
            blocks: stores.archive.get_range(None, None).unwrap().count(),
            utxos: stores.state.iter_utxos().unwrap().count(),
            exact_records: stores
                .archive
                .iter_exact_records(0..u64::MAX)
                .unwrap()
                .count(),
        };

        // Every store is closed before the caller does anything else: the next
        // step is usually a separate process opening the same directory.
        drop(stores);

        contents
    }

    fn assert_populated(&self) {
        assert!(self.cursor.is_some(), "no cursor");
        assert!(self.blocks > 0, "no blocks");
        assert!(self.utxos > 0, "no utxos");
        assert!(self.exact_records > 0, "no exact index records");
    }
}

/// The compatibility identity the node's state and archive record.
fn identities(node: &Node) -> [Option<String>; 2] {
    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();

    [
        stores.state.identity().unwrap(),
        stores.archive.identity().unwrap(),
    ]
}

fn current_identity() -> Option<String> {
    Some(dolos_core::config::Compatibility::current().to_string())
}

/// The WAL tip of a node, which `Contents` deliberately leaves out.
fn wal_tip(node: &Node) -> Option<dolos_core::ChainPoint> {
    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();

    let tip = stores.wal.find_tip().unwrap().map(|(point, _)| point);

    drop(stores);

    tip
}

/// Done criterion 1 and 3, at the CLI.
#[test]
fn a_directory_snapshot_restores_the_node_that_encoded_it() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();

    let before = Contents::read(&origin);
    before.assert_populated();

    let snapshot = origin.root.path().join("snapshot");
    origin.write_snapshot(&snapshot);

    let restored = Node::new();
    let output = restored.bootstrap_from(&format!("file://{}", snapshot.display()));
    let stdout = assert_ok(&output);

    // The name comes from the magic, the same on both sides of the roundtrip.
    assert!(stdout.contains("preview (2)"), "{stdout}");
    assert!(stdout.contains("restored:"), "{stdout}");
    assert!(stdout.contains("bootstrap: restored snapshot"), "{stdout}");

    // Stderr is a pipe here, not a terminal, so progress comes as plain lines,
    // one report to a line.
    let stderr = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<&str> = stderr.lines().collect();
    let line_of = |needle: &str| lines.iter().position(|line| line.contains(needle));
    let start = line_of(" progress: restoring ");
    let end = line_of(" progress: done, ");
    assert!(start.is_some() && end.is_some(), "{stderr}");
    assert!(start < end, "{stderr}");
    assert!(
        lines
            .iter()
            .all(|line| line.matches(" progress: ").count() <= 1),
        "{stderr}"
    );

    assert_eq!(Contents::read(&restored), before);

    // The stores are the restoring binary's, whatever wrote the snapshot.
    assert_eq!(
        identities(&restored),
        [current_identity(), current_identity()]
    );
}

/// The remedy a refused store names: commands that open it refuse it, and
/// `dolos data reset --yes` followed by `dolos bootstrap` replaces it with
/// stores recording this release's identity.
#[test]
fn a_refused_store_is_replaced_after_data_reset() {
    use dolos_core::StateWriter as _;

    let node = Node::new();
    node.sync();
    node.stand_at_boundary();

    let before = Contents::read(&node);

    let snapshot = node.root.path().join("snapshot");
    node.write_snapshot(&snapshot);
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(format!("file://{}", snapshot.display())),
        ..Default::default()
    });

    // A state store as a release that predates store identities left it.
    let state = node.config.storage.state_path().unwrap();
    std::fs::remove_dir_all(&state).unwrap();

    let unmarked = dolos_fjall::StateStore::open(&state, dolos_fjall::Preset::Standard).unwrap();
    let writer = unmarked.start_writer().unwrap();
    writer.set_cursor(dolos_core::ChainPoint::Origin).unwrap();
    writer.commit().unwrap();
    unmarked.shutdown().unwrap();
    drop(unmarked);

    for refused in [
        node.run(&["data", "status"]),
        node.bootstrap(),
        node.run(&["sync", "immutabledb", "db", "--continue"]),
    ] {
        assert!(!refused.status.success());

        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            reports(&refused.stderr, "no compatibility identity"),
            "{stderr}"
        );
        assert!(
            reports(&refused.stderr, "dolos data reset --yes"),
            "{stderr}"
        );
        assert!(reports(&refused.stderr, "dolos bootstrap"), "{stderr}");
    }

    assert_ok(&node.run(&["data", "reset", "--yes"]));
    assert_ok(&node.bootstrap());

    assert_eq!(Contents::read(&node), before);
    assert_eq!(identities(&node), [current_identity(), current_identity()]);
}

/// A node whose storage directory does not exist yet restores into it cleanly.
#[test]
fn a_snapshot_restores_into_a_directory_that_does_not_exist() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();
    let before = Contents::read(&origin);

    let snapshot = origin.root.path().join("snapshot");
    origin.write_snapshot(&snapshot);

    let restored = Node::new();
    assert!(!restored.config.storage.path.exists());
    assert_ok(&restored.bootstrap_from(&format!("file://{}", snapshot.display())));

    assert_eq!(Contents::read(&restored), before);
}

/// An unusable `bootstrap.stelae.source` or `bootstrap.stelae.point` in
/// `dolos.toml` is refused at configuration load before any store is opened.
#[test]
fn an_unusable_source_or_point_in_config_is_refused_untouched() {
    let node = Node::new();
    node.sync();
    let before = Contents::read(&node);

    for source in [
        "https://example.invalid/snapshot",
        "/var/lib/dolos/snapshot",
        "oci://ghcr.io",
        "oci:///txpipe/dolos",
        "oci://ghcr.io/txpipe/dolos:v1",
        "oci://ghcr.io/TxPipe/dolos",
        "oci://dolos/mainnet",
    ] {
        node.set_bootstrap_stelae(&StelaeBootstrapConfig {
            source: Some(source.to_owned()),
            ..Default::default()
        });

        let output = node.bootstrap();
        assert!(!output.status.success(), "{source}");

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("bootstrap.stelae.source"),
            "{source}: {stderr}"
        );
        assert_eq!(Contents::read(&node), before);
    }

    for point in ["tip", "500", "epoch", "epoch-abc", "epoch--1"] {
        node.set_bootstrap_stelae(&StelaeBootstrapConfig {
            source: Some("oci://ghcr.io/txpipe/dolos-snapshots/preview".to_owned()),
            point: point.to_owned(),
            ..Default::default()
        });

        let output = node.bootstrap();
        assert!(!output.status.success(), "{point}");

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("bootstrap.stelae.point"),
            "{point}: {stderr}"
        );
        assert_eq!(Contents::read(&node), before);
    }
}

/// A well-formed `oci://` source gets past config validation and reaches the
/// registry, failing there when nothing is listening.
#[test]
fn a_well_formed_repository_reaches_the_registry() {
    let node = Node::new();
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some("oci://127.0.0.1:1/txpipe/dolos-snapshots/preview".to_owned()),
        ..Default::default()
    });

    let output = node.bootstrap();
    assert_eq!(output.status.code(), Some(1));

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("is not an OCI repository") && !stderr.contains("bootstrap.stelae.source"),
        "a well-formed repository was refused before reaching the registry: {stderr}"
    );
}

/// A missing credentials file is refused before the registry is opened.
#[test]
fn a_missing_credentials_file_is_refused() {
    let node = Node::new();
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some("oci://127.0.0.1:1/txpipe/dolos-snapshots/preview".to_owned()),
        ..Default::default()
    });

    let missing = node.root.path().join("no-such-credentials.toml");
    let output = node.run(&[
        "bootstrap",
        "--registry-credentials-file",
        missing.to_str().unwrap(),
    ]);

    assert!(!output.status.success());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("registry credentials"),
        "expected the credentials to be refused, got: {stderr}"
    );
    assert!(!node.config.storage.path.exists());
}

// ---------------------------------------------------------------------------
// Missing `[bootstrap]` and no-`[bootstrap.stelae]` configurations
// ---------------------------------------------------------------------------

/// With no `[bootstrap]` section in `dolos.toml`, bare `dolos bootstrap`
/// refuses (exit 1), names `dolos init`, and touches no stores.
#[test]
fn bootstrap_without_config_section_refuses_naming_init() {
    let empty = Node::new();
    let output = empty.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "dolos init"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!empty.config.storage.path.exists());

    let populated = Node::new();
    populated.sync();
    let before = Contents::read(&populated);
    let output = populated.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "dolos init"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(Contents::read(&populated), before);
}

/// With `[bootstrap]` present and no `[bootstrap.stelae]`, an empty
/// `[bootstrap]` touches no stores on either an empty or populated node, and a
/// cache-only `[bootstrap]` does nothing on an empty store.
#[test]
fn bootstrap_without_stelae_section_does_nothing_and_exits_zero() {
    for bootstrap in [
        BootstrapConfig::default(),
        BootstrapConfig {
            stelae: None,
            cache: Some(BootstrapCacheConfig::default()),
        },
    ] {
        let empty = Node::new();
        empty.set_bootstrap(Some(&bootstrap));

        let stdout = assert_ok(&empty.bootstrap());
        assert!(stdout.contains("bootstrap: nothing to do"), "{stdout}");
        assert!(!empty.config.storage.path.exists());

        let populated = Node::new();
        populated.sync();
        let before = Contents::read(&populated);
        populated.set_bootstrap(Some(&bootstrap));

        let stdout = assert_ok(&populated.bootstrap());
        assert!(stdout.contains("bootstrap: nothing to do"), "{stdout}");
        assert_eq!(Contents::read(&populated), before);
        assert_eq!(wal_tip(&populated), None);
    }

    let cache_only = BootstrapConfig {
        stelae: None,
        cache: Some(BootstrapCacheConfig {
            once: vec!["totals".to_owned()],
            every_start: vec![],
        }),
    };
    let empty = Node::new();
    empty.set_bootstrap(Some(&cache_only));

    let stdout = assert_ok(&empty.bootstrap());
    assert!(stdout.contains("bootstrap: nothing to do"), "{stdout}");
    assert!(!empty.config.storage.path.exists());
}

// ---------------------------------------------------------------------------
// Registry source & declarative convergence
// ---------------------------------------------------------------------------

/// The network root the registry tests publish, `oci://HOST/net`.
const ROOT: &str = "net";

/// A network root published into an in-process registry from a synced node.
struct Published {
    _origin: Node,
    registry: fault_registry::FaultRegistry,
    url: String,
    /// The origin's contents, which a restore of the head reproduces.
    contents: Contents,
    /// The head's sequence.
    head: u64,
}

impl Published {
    /// The origin's snapshots at boundaries `1..=boundaries`, the last the
    /// head, paired into `net/dolos` and the repository `blocks` on the same
    /// registry.
    fn new(boundaries: u64, blocks: &str) -> Self {
        static PROVIDER: std::sync::Once = std::sync::Once::new();
        PROVIDER.call_once(|| {
            let _ = rustls::crypto::ring::default_provider().install_default();
        });

        let origin = Node::new();
        origin.sync();

        let root = origin.root.path().join("root");
        for boundary in 1..=boundaries {
            origin.stand_at_boundary_of(boundary);
            origin.write_snapshot(&root);
        }

        let registry = fault_registry::FaultRegistry::spawn();
        let scratch = origin.root.path().join("scratch");
        let open = |name: &str| {
            dolos_snapshot::registry::open(
                &registry.repository(name),
                true,
                Default::default(),
                scratch.clone(),
                Default::default(),
            )
            .unwrap()
        };

        let paired = paired::pair(&root, &open(&format!("{ROOT}/dolos")), &open(blocks));

        let url = url_of(&registry, ROOT);

        Self {
            contents: Contents::read(&origin),
            head: paired.head().0,
            _origin: origin,
            registry,
            url,
        }
    }

    fn configure(&self, node: &Node, point: &str) {
        node.set_bootstrap_stelae(&StelaeBootstrapConfig {
            source: Some(self.url.clone()),
            point: point.to_owned(),
            insecure: true,
            ..Default::default()
        });
    }

    /// Configure `node` for this root at `point` and run bare `dolos
    /// bootstrap`.
    fn restore_into(&self, node: &Node, point: &str) -> std::process::Output {
        self.configure(node, point);
        node.bootstrap()
    }
}

/// The URL of the root `name` on `registry`.
fn url_of(registry: &fault_registry::FaultRegistry, name: &str) -> String {
    let repository = registry.repository(name);

    format!(
        "oci://{}/{}",
        repository.registry(),
        repository.repository()
    )
}

/// Configure `node` for `url` at `point` (plaintext HTTP) and run bare
/// `dolos bootstrap`.
fn restore_from(node: &Node, url: &str, point: &str) -> std::process::Output {
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(url.to_owned()),
        point: point.to_owned(),
        insecure: true,
        ..Default::default()
    });
    node.bootstrap()
}

/// A registry restore of a whole snapshot reproduces the node at `latest` and
/// at its epoch tag.
#[test]
fn a_registry_restore_of_a_whole_snapshot_reproduces_the_node() {
    let published = Published::new(1, "net/blocks");

    for point in ["latest".to_owned(), format!("epoch-{}", published.head)] {
        let node = Node::new();

        let stdout = assert_ok(&published.restore_into(&node, &point));
        assert!(
            stdout.contains(&format!(
                "bootstrap: restored snapshot (epoch-{},",
                published.head
            )),
            "{point}: {stdout}"
        );
        assert_eq!(Contents::read(&node), published.contents, "{point}");
        assert_eq!(wal_tip(&node), published.contents.cursor, "{point}");
    }
}

/// Running bare `dolos bootstrap` again on a finished node skips the restore
/// with zero registry requests and exits 0 with a summary.
#[test]
fn a_finished_node_is_skipped_without_contacting_the_registry() {
    let published = Published::new(1, "net/blocks");
    let node = Node::new();

    let first = assert_ok(&published.restore_into(&node, "latest"));
    assert!(first.contains("bootstrap: restored snapshot"), "{first}");
    assert_eq!(Contents::read(&node), published.contents);

    let manifests_before = published.registry.manifest_gets();
    let second = assert_ok(&node.bootstrap());
    assert_eq!(
        published.registry.manifest_gets(),
        manifests_before,
        "a finished node contacted the registry"
    );
    assert!(
        second.contains("bootstrap: skipped restore (node at "),
        "{second}"
    );
    assert_eq!(Contents::read(&node), published.contents);
    assert_eq!(wal_tip(&node), published.contents.cursor);
}

/// A finished node with an empty or absent WAL (as a kill after the restore
/// completed and before WAL seeding leaves) skips the restore and seeds its
/// WAL from the state cursor.
#[test]
fn a_finished_node_with_no_wal_skips_restore_and_seeds_wal() {
    let published = Published::new(1, "net/blocks");
    let node = Node::new();

    assert_ok(&published.restore_into(&node, "latest"));

    // Simulate a kill after restore finished and before WAL seeding.
    let wal = node.config.wal_path().unwrap();
    std::fs::remove_file(&wal).unwrap();
    assert!(!wal.exists());

    let manifests_before = published.registry.manifest_gets();
    let stdout = assert_ok(&node.bootstrap());
    assert_eq!(
        published.registry.manifest_gets(),
        manifests_before,
        "seeding the WAL re-read the registry"
    );
    assert!(
        stdout.contains("bootstrap: skipped restore, seeded WAL (node at "),
        "{stdout}"
    );
    assert_eq!(wal_tip(&node), published.contents.cursor);
    assert_ok(&node.run(&["data", "status", "--format", "json"]));
}

/// A WAL-seeding failure is fatal both after a fresh restore and on a
/// finished-node skip. Once the WAL path is fixed, the next `dolos bootstrap`
/// skips the restore, seeds the WAL, and leaves a healthy node.
#[test]
fn wal_seed_failure_is_fatal_after_restore_and_on_skip_and_recovers_once_fixed() {
    let published = Published::new(1, "net/blocks");
    let node = Node::with_tables("[sync]\nwal_path = \"blocker/wal\"\n");
    published.configure(&node, "latest");

    // Put a regular file where the WAL's parent directory would be created so
    // opening the WAL fails even when running as root.
    std::fs::create_dir_all(&node.config.storage.path).unwrap();
    let blocker = node.config.storage.path.join("blocker");
    std::fs::write(&blocker, b"not a directory").unwrap();

    // 1. Fresh restore finishes state & archive, then WAL seed fails fatally.
    let first = node.bootstrap();
    assert_eq!(
        first.status.code(),
        Some(1),
        "WAL seed failure after restore was not fatal\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr),
    );
    assert!(
        reports(&first.stderr, "WAL"),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_eq!(
        recorded_layers(&node),
        None,
        "restore records were left behind"
    );
    assert!(!storage_file(&node, dolos_snapshot::restore::SOURCE_FILE).exists());

    // 2. Re-running on the finished node skips the restore and fails fatally when
    //    attempting to seed the WAL.
    let manifests_before = published.registry.manifest_gets();
    let second = node.bootstrap();
    assert_eq!(
        second.status.code(),
        Some(1),
        "WAL seed failure on finished-node skip was not fatal\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&second.stdout),
        String::from_utf8_lossy(&second.stderr),
    );
    assert_eq!(
        published.registry.manifest_gets(),
        manifests_before,
        "finished-node skip contacted the registry"
    );
    assert!(
        reports(&second.stderr, "WAL"),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );

    // 3. Removing the blocker lets the next `dolos bootstrap` skip the restore and
    //    seed the WAL cleanly.
    std::fs::remove_file(&blocker).unwrap();
    let manifests_before = published.registry.manifest_gets();
    let third = assert_ok(&node.bootstrap());
    assert_eq!(published.registry.manifest_gets(), manifests_before);
    assert!(
        third.contains("bootstrap: skipped restore, seeded WAL (node at "),
        "{third}"
    );
    assert_eq!(wal_tip(&node), published.contents.cursor);
    assert_ok(&node.run(&["data", "status", "--format", "json"]));
}

/// Foreign data — storage holding data that is neither a finished node (no
/// state cursor) nor a resumable restore (no restore records) — is refused,
/// naming `dolos data reset --yes`.
#[test]
fn bootstrap_refuses_foreign_data_naming_data_reset() {
    use dolos_core::{EraCbor, StateWriter as _, TxHash, TxoRef, UtxoSetDelta, UtxoValue};

    // 1. State holding UTxOs without a cursor.
    let utxo_only = Node::new();
    utxo_only.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some("file:///unused".to_owned()),
        ..Default::default()
    });
    let state = dolos::storage::open_state_store(&utxo_only.config).unwrap();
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

    let output = utxo_only.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // 2. Archive holding blocks with no state cursor.
    let archive_only = Node::new();
    archive_only.sync();
    archive_only.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some("file:///unused".to_owned()),
        ..Default::default()
    });
    std::fs::remove_dir_all(archive_only.config.storage.state_path().unwrap()).unwrap();
    let wal_path = archive_only.config.wal_path().unwrap();
    if wal_path.exists() {
        std::fs::remove_file(&wal_path).unwrap();
    }

    let output = archive_only.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // 3. WAL holding entries with no state cursor.
    let wal_only = Node::new();
    wal_only.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some("file:///unused".to_owned()),
        ..Default::default()
    });
    let wal =
        dolos::storage::open_wal_store::<dolos_cardano::CardanoDelta>(&wal_only.config).unwrap();
    wal.reset_to(&dolos_core::ChainPoint::Specific(1, [7; 32].into()))
        .unwrap();
    drop(wal);

    let output = wal_only.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// An empty zero-byte WAL file (left by a crash while creating the WAL) counts
/// as empty storage rather than foreign data: bare `dolos bootstrap` restores
/// over it on an empty node and seeds it on a finished node, while a non-empty
/// unreadable file at the WAL path is still refused.
#[test]
fn bootstrap_restores_over_an_empty_zero_byte_wal() {
    let published = Published::new(1, "net/blocks");

    // 1. Empty node with only a zero-byte WAL restores cleanly.
    let node = Node::new();
    let wal = node.config.wal_path().unwrap();
    std::fs::create_dir_all(wal.parent().unwrap()).unwrap();
    std::fs::write(&wal, b"").unwrap();

    let inspected = dolos::storage::inspect_storage(&node.config).unwrap();
    assert_eq!(inspected.wal, dolos::storage::WalState::Empty);
    assert!(inspected.held.is_empty(), "{inspected:?}");

    let stdout = assert_ok(&published.restore_into(&node, "latest"));
    assert!(stdout.contains("bootstrap: restored snapshot"), "{stdout}");
    assert_eq!(Contents::read(&node), published.contents);
    assert_eq!(wal_tip(&node), published.contents.cursor);
    assert_ok(&node.run(&["data", "status", "--format", "json"]));

    // 2. Finished node whose WAL is a zero-byte file skips restore and seeds it.
    std::fs::write(&wal, b"").unwrap();
    let manifests_before = published.registry.manifest_gets();
    let stdout = assert_ok(&node.bootstrap());
    assert_eq!(published.registry.manifest_gets(), manifests_before);
    assert!(
        stdout.contains("bootstrap: skipped restore, seeded WAL (node at "),
        "{stdout}"
    );
    assert_eq!(wal_tip(&node), published.contents.cursor);

    // 3. Non-empty garbage at the WAL path on an empty node is still refused.
    let garbage = Node::new();
    let garbage_wal = garbage.config.wal_path().unwrap();
    std::fs::create_dir_all(garbage_wal.parent().unwrap()).unwrap();
    std::fs::write(&garbage_wal, b"not a wal").unwrap();

    let output = published.restore_into(&garbage, "latest");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A manifest read retried during a registry restore is announced to the
/// operator, and the restore completes whole.
#[test]
fn a_retried_manifest_read_is_announced() {
    let published = Published::new(2, "net/blocks");
    let node = Node::new();

    published.registry.fail_next_manifest(1);

    let output = published.restore_into(&node, "latest");
    assert_ok(&output);

    // A stderr that is not a terminal gets the plain lines.
    let stderr = String::from_utf8_lossy(&output.stderr);
    let retry = "progress: retry 1 (";

    assert_eq!(stderr.matches(retry).count(), 1, "{stderr}");
    assert_eq!(Contents::read(&node), published.contents);
}

/// A repository the registry does not hold is refused.
#[test]
fn a_restore_from_an_absent_repository_is_refused() {
    let published = Published::new(1, "net/blocks");
    let url = url_of(&published.registry, "nonexistent");

    for point in ["latest", "epoch-1"] {
        let node = Node::new();
        let output = restore_from(&node, &url, point);
        assert_eq!(output.status.code(), Some(1));
        assert!(
            reports(
                &output.stderr,
                "nonexistent/dolos holds no snapshot: it does not exist, or nothing has been \
                 published to it",
            ),
            "{point}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// An epoch the repository holds no snapshot at is refused, naming the latest
/// it holds.
#[test]
fn a_restore_at_an_absent_epoch_is_refused() {
    let published = Published::new(1, "net/blocks");
    let node = Node::new();

    let output = published.restore_into(&node, "epoch-99999");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(
            &output.stderr,
            &format!(
                "holds no snapshot at epoch-99999; the latest it holds is epoch-{}",
                published.head
            )
        ),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A head whose tip the registry no longer holds is refused, at its epoch tag
/// and at `latest`.
#[test]
fn a_restore_whose_tip_is_gone_is_refused() {
    let published = Published::new(1, "net/blocks");
    let tip = format!("epoch-{}.tip", published.head);
    published.registry.untag("net/dolos", &tip);

    for point in ["latest".to_owned(), format!("epoch-{}", published.head)] {
        let node = Node::new();
        let output = published.restore_into(&node, &point);
        assert_eq!(output.status.code(), Some(1));
        assert!(
            reports(
                &output.stderr,
                &format!(
                    "the tip of the snapshot at epoch-{} is gone",
                    published.head
                )
            ),
            "{point}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// A head whose predecessor the registry no longer holds is refused.
#[test]
fn a_restore_whose_chain_is_broken_is_refused() {
    let published = Published::new(2, "net/blocks");
    assert_eq!(published.head, 2);

    for tag in ["epoch-1", "epoch-1.tip"] {
        published.registry.untag("net/dolos", tag);
    }

    let node = Node::new();
    let output = published.restore_into(&node, "latest");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "its chain is broken"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A root whose blocks repository lacks the blocks snapshot the Dolos snapshot
/// reads is refused.
#[test]
fn a_restore_whose_blocks_are_elsewhere_is_refused() {
    let published = Published::new(1, "elsewhere/blocks");
    let node = Node::new();

    let output = published.restore_into(&node, "latest");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(
            &output.stderr,
            &format!(
                "the blocks repository {}/blocks holds no snapshot at epoch-{}",
                published.url, published.head
            )
        ),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A directory that is not a network root is a clean refusal before any store
/// directory is created.
#[test]
fn a_source_that_is_not_a_network_root_is_refused() {
    let node = Node::new();
    let empty = node.root.path().join("not-a-root");
    std::fs::create_dir_all(&empty).unwrap();

    let output = node.bootstrap_from(&format!("file://{}", empty.display()));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "holds no `dolos` directory"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!node.config.storage.path.exists());
}

/// A root whose `blocks` directory is missing is refused, naming it.
#[test]
fn a_root_without_its_blocks_directory_is_refused_naming_it() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();

    let root = origin.root.path().join("root");
    origin.write_snapshot(&root);
    std::fs::remove_dir_all(root.join("blocks")).unwrap();

    let node = Node::new();
    let output = node.bootstrap_from(&format!("file://{}", root.display()));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(
            &output.stderr,
            &format!("{} holds no `blocks` directory", root.display())
        ),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!node.config.storage.path.exists());
}

/// Write `root` as a network root whose snapshot reads its closed epochs'
/// blocks from its `blocks` repository: the node's own root export. Unless
/// `with_blocks`, the root's `blocks` is an empty image layout, and the blocks
/// lineage goes elsewhere.
fn write_paired_root(node: &Node, root: &std::path::Path, with_blocks: bool) {
    use dolos_snapshot::dir::SnapshotDir;

    node.write_snapshot(root);

    let paired = paired::digests(root);
    assert!(!paired.blocks.is_empty(), "the snapshot closed no epoch");

    if !with_blocks {
        let blocks = root.join("blocks");
        std::fs::rename(&blocks, node.root.path().join("elsewhere")).unwrap();
        SnapshotDir::create(blocks).unwrap();
    }
}

/// A snapshot whose closed epochs' blocks are in its root's `blocks`
/// repository restores them from there, at the CLI.
#[test]
fn a_paired_root_restores_its_blocks_from_its_blocks_repository() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();
    let before = Contents::read(&origin);
    before.assert_populated();

    let root = origin.root.path().join("root");
    write_paired_root(&origin, &root, true);

    let restored = Node::new();
    assert_ok(&restored.bootstrap_from(&format!("file://{}", root.display())));

    assert_eq!(Contents::read(&restored), before);
}

/// A root whose `blocks` layout lacks the blocks snapshot the Dolos snapshot
/// reads is refused.
#[test]
fn a_root_whose_blocks_lack_the_dolos_snapshots_blocks_is_refused() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();

    let root = origin.root.path().join("root");
    write_paired_root(&origin, &root, false);

    let node = Node::new();
    let output = node.bootstrap_from(&format!("file://{}", root.display()));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(
            &output.stderr,
            &format!(
                "{} holds no blocks snapshot at epoch-",
                root.join("blocks").display()
            )
        ),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!node.config.storage.path.exists());
}

/// A `blocks` directory that is not an image layout is refused too.
#[test]
fn a_root_whose_blocks_directory_is_no_layout_is_refused() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();

    let root = origin.root.path().join("root");
    origin.write_snapshot(&root);
    std::fs::remove_dir_all(root.join("blocks")).unwrap();
    std::fs::create_dir_all(root.join("blocks")).unwrap();

    let node = Node::new();
    let output = node.bootstrap_from(&format!("file://{}", root.display()));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "is not a blocks repository"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!node.config.storage.path.exists());
}

/// An image layout that holds no snapshot, as a refused publish leaves one, is
/// refused.
#[test]
fn a_layout_with_no_snapshot_is_refused() {
    let node = Node::new();

    let layout = node.root.path().join("no-snapshot");
    for name in ["dolos", "blocks"] {
        dolos_snapshot::dir::SnapshotDir::create(layout.join(name)).unwrap();
    }

    let output = node.bootstrap_from(&format!("file://{}", layout.display()));
    assert_eq!(output.status.code(), Some(1));

    let stderr = String::from_utf8_lossy(&output.stderr);
    let said: Vec<_> = stderr
        .split_whitespace()
        .filter(|word| *word != "│")
        .collect();
    assert!(said.join(" ").contains("holds no snapshot"), "{stderr}");
    assert!(!node.config.storage.path.exists());
}

/// A layout whose latest snapshot links to one it no longer holds, as a copy of
/// a lineage cut short leaves one, is refused.
#[test]
fn a_layout_whose_chain_is_broken_is_refused() {
    use dolos_snapshot::{
        dir::{SnapshotDir, INDEX_FILE, REF_NAME_ANNOTATION},
        DolosProfile, SnapshotReader as _,
    };

    let origin = Node::new();
    origin.sync();

    // Boundaries 1 and 2 into one layout, the second linked to the first.
    let snapshot = origin.root.path().join("snapshot");
    origin.stand_at_boundary();
    origin.write_snapshot(&snapshot);
    origin.stand_at_boundary_of(2);
    origin.write_snapshot(&snapshot);

    let head = SnapshotDir::open(snapshot.join("dolos"))
        .unwrap()
        .resolve_latest(&DolosProfile)
        .unwrap()
        .read_inscription()
        .unwrap();
    assert_eq!(head.sequence, 2);
    assert_eq!(head.previous.map(|link| link.sequence), Some(1));

    // Sequence 1's tags leave the index, and the head keeps its own.
    let index_path = snapshot.join("dolos").join(INDEX_FILE);
    let mut index: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&index_path).unwrap()).unwrap();
    let manifests = index["manifests"].as_array_mut().unwrap();
    let held = manifests.len();
    manifests.retain(|entry| {
        let tag = entry["annotations"][REF_NAME_ANNOTATION]
            .as_str()
            .unwrap_or_default();
        tag != "epoch-1" && !tag.starts_with("epoch-1.")
    });
    assert!(
        manifests.len() < held,
        "the index held no tag for sequence 1"
    );
    std::fs::write(&index_path, serde_json::to_vec(&index).unwrap()).unwrap();

    let layout = SnapshotDir::open(snapshot.join("dolos")).unwrap();
    assert!(layout.pull_latest(&DolosProfile).is_ok());
    let broken = layout
        .resolve_latest(&DolosProfile)
        .unwrap_err()
        .to_string();
    assert!(broken.contains("chain is broken"), "{broken}");

    let node = Node::new();
    let output = node.bootstrap_from(&format!("file://{}", snapshot.display()));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        reports(&output.stderr, "its chain is broken"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!node.config.storage.path.exists());
}

/// The WAL is not in a snapshot, and does not need to be: `dolos bootstrap`
/// seeds the WAL from the state cursor after a restore.
#[test]
fn a_restored_node_has_a_wal_seeded_from_its_own_cursor() {
    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();

    assert_eq!(
        wal_tip(&origin),
        None,
        "the fixture gained a WAL; this test no longer shows what it claims to"
    );

    let snapshot = origin.root.path().join("snapshot");
    origin.write_snapshot(&snapshot);

    let restored = Node::new();
    assert_ok(&restored.bootstrap_from(&format!("file://{}", snapshot.display())));

    let contents = Contents::read(&restored);
    contents.assert_populated();

    assert_eq!(
        wal_tip(&restored),
        contents.cursor,
        "the restored WAL does not stand where the restored cursor does"
    );
}

// ---------------------------------------------------------------------------
// Convergent resume of interrupted restores
// ---------------------------------------------------------------------------

/// One digest over what a restore writes into a node: the cursor, every
/// namespace's entities, the UTxO set, the blocks, every log namespace, the
/// archive tags, the exact records and the entity index.
fn digest(node: &Node) -> String {
    use dolos_cardano::indexes::archive_dimensions;
    use dolos_core::KeyRange;
    use dolos_snapshot::{ENTITY_INDEX_KINDS, LOG_NAMESPACES, NAMESPACES, UTXOS};

    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();
    let (state, archive) = (&stores.state, &stores.archive);

    let mut seen = vec![format!("cursor {:?}", state.read_cursor().unwrap())];

    for ns in NAMESPACES.iter().filter(|ns| **ns != UTXOS) {
        let entities: Vec<_> = state
            .iter_entities(ns, KeyRange::all())
            .unwrap()
            .map(Result::unwrap)
            .collect();
        seen.push(format!("{ns} {entities:?}"));
    }

    let utxos: std::collections::BTreeMap<_, _> =
        state.iter_utxos().unwrap().map(Result::unwrap).collect();
    seen.push(format!("utxos {utxos:?}"));

    let blocks: Vec<_> = archive.get_range(None, None).unwrap().collect();
    seen.push(format!("blocks {blocks:?}"));

    for ns in LOG_NAMESPACES {
        let logs: Vec<_> = archive
            .iter_logs(ns, KeyRange::all())
            .unwrap()
            .map(Result::unwrap)
            .collect();
        seen.push(format!("{ns} {logs:?}"));
    }

    let mut tags: Vec<_> = archive
        .iter_archive_tags(&archive_dimensions::ALL, 0..u64::MAX)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    tags.sort();
    seen.push(format!("tags {tags:?}"));

    let mut exact: Vec<_> = archive
        .iter_exact_records(0..u64::MAX)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    exact.sort_by_key(|record| (record.kind, record.key().to_vec()));
    seen.push(format!("exact {exact:?}"));

    let entity_index: Vec<_> = archive
        .iter_entity_records(&ENTITY_INDEX_KINDS, 0..u64::MAX)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    seen.push(format!("entity index {entity_index:?}"));

    drop(stores);

    seen.sort();

    pallas::crypto::hash::Hasher::<256>::hash(seen.join("\n").as_bytes()).to_string()
}

/// A network root holding a snapshot cut from a synced node, and the node an
/// uninterrupted restore of it builds.
struct Fixture {
    _origin: Node,
    snapshot: std::path::PathBuf,
    url: String,
    control: String,
}

impl Fixture {
    fn new() -> Self {
        let origin = Node::new();
        origin.sync();
        origin.stand_at_boundary();

        let snapshot = origin.root.path().join("snapshot");
        origin.write_snapshot(&snapshot);
        let url = format!("file://{}", snapshot.display());

        let control = Node::new();
        assert_ok(&control.bootstrap_from(&url));

        Self {
            control: digest(&control),
            _origin: origin,
            snapshot,
            url,
        }
    }

    fn configure(&self, node: &Node) {
        node.set_bootstrap_stelae(&StelaeBootstrapConfig {
            source: Some(self.url.clone()),
            ..Default::default()
        });
    }

    /// The snapshot's digest and sequence, and the epoch layers in the order
    /// the restore reads them.
    fn layers(&self) -> (String, u64, Vec<std::path::PathBuf>) {
        use dolos_snapshot::{dir::SnapshotDir, DolosProfile, SnapshotReader as _};

        let layout = SnapshotDir::open(self.snapshot.join("dolos")).unwrap();
        let snapshot = layout.resolve_latest(&DolosProfile).unwrap();
        let blocks_layout = SnapshotDir::open(self.snapshot.join("blocks")).unwrap();
        let blocks = blocks_layout
            .resolve_latest(&stelae_blocks::BlocksProfile)
            .unwrap();
        let inscription = snapshot.read_inscription().unwrap();
        let plan =
            dolos_snapshot::restore::plan(snapshot.chain().unwrap(), blocks.chain(), 2, None)
                .unwrap();
        let (index, blocks_index) = (snapshot.blob_index().unwrap(), blocks.blob_index().unwrap());

        // A closed epoch's blocks layer is in the root's blocks repository.
        let blobs = plan
            .immutable_layers()
            .map(|layer| match index.blob_for(&layer.diff_id) {
                Some(blob) => layout.blob_path(&blob),
                None => blocks_layout.blob_path(&blocks_index.blob_for(&layer.diff_id).unwrap()),
            })
            .collect();

        (
            inscription.digest().unwrap().to_string(),
            inscription.sequence,
            blobs,
        )
    }
}

/// Whether a report holds `text`, however it was wrapped: the report's
/// gutters and all whitespace are dropped from both.
fn reports(stderr: &[u8], text: &str) -> bool {
    let squash = |text: &str| -> String {
        text.chars()
            .filter(|c| !c.is_whitespace() && !matches!(c, '│' | '×'))
            .collect()
    };

    squash(&String::from_utf8_lossy(stderr)).contains(&squash(text))
}

fn storage_file(node: &Node, name: &str) -> std::path::PathBuf {
    node.config.storage.path.join(name)
}

fn recorded_layers(node: &Node) -> Option<usize> {
    let path = storage_file(node, dolos_snapshot::restore::PROGRESS_FILE);

    dolos_snapshot::restore::RestoreProgress::load(&path)
        .ok()
        .flatten()
        .map(|progress| progress.completed.len())
}

/// The commands that would run on a node's stores: the node, a sync, a
/// rollback, store housekeeping, a state rebuild, the cache, and a replay.
const RUNS_ON_STORES: &[&[&str]] = &[
    &["daemon"],
    &["serve"],
    &["sync", "upstream"],
    &["data", "recover"],
    &["data", "recover", "--dry-run"],
    &[
        "data",
        "rollback",
        "--slot",
        "1",
        "--hash",
        "0000000000000000000000000000000000000000000000000000000000000001",
        "--yes",
    ],
    &["data", "housekeeping"],
    &["data", "rebuild", "--yes"],
    &["data", "rebuild", "--ephemeral", "--yes"],
    &["cache", "stats"],
    &["cache", "clear", "--all"],
    &["cache", "warm", "--namespace", "assets", "--scan"],
    &["cache", "verify"],
    &["sync", "immutabledb", "immutable"],
    &["sync", "immutabledb", "immutable", "--continue"],
    #[cfg(feature = "mithril")]
    &["sync", "mithril"],
    #[cfg(feature = "mithril")]
    &["sync", "mithril", "--continue"],
];

/// Each of [`RUNS_ON_STORES`] refuses `node`'s storage as an interrupted
/// restore, without a panic, naming the commands that finish or replace it.
fn refuses_to_run_on_an_interrupted_restore(node: &Node) {
    for args in RUNS_ON_STORES {
        let output = node.run(args);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert_eq!(output.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(!stderr.contains("panicked"), "{args:?}: {stderr}");
        assert!(
            reports(&output.stderr, "was interrupted"),
            "{args:?}: {stderr}"
        );
        for named in ["dolos bootstrap", "dolos data reset --yes"] {
            assert!(reports(&output.stderr, named), "{args:?}: {stderr}");
        }
    }
}

/// Either record of an interrupted restore is enough to refuse, and the
/// refusal comes before any store is opened: storage holding only the record
/// holds only it afterwards.
#[test]
fn a_command_that_runs_on_the_stores_refuses_an_interrupted_restores_records() {
    for name in [
        dolos_snapshot::restore::SOURCE_FILE,
        dolos_snapshot::restore::PROGRESS_FILE,
    ] {
        let node = Node::new();
        std::fs::create_dir_all(&node.config.storage.path).unwrap();
        std::fs::write(storage_file(&node, name), "{}").unwrap();

        refuses_to_run_on_an_interrupted_restore(&node);

        let left: Vec<_> = std::fs::read_dir(&node.config.storage.path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, [std::ffi::OsString::from(name)], "{name}");
    }
}

/// SIGKILL a restore of `fixture` into `node` while it waits on the blob of
/// the `k`-th epoch layer, with the `k` before it recorded.
///
/// The blob is a FIFO while the restore runs, so it blocks opening it at a
/// layer the test chose, and the kill lands on a process that is mid-run.
#[cfg(unix)]
fn kill_at_layer(fixture: &Fixture, node: &Node, k: usize) {
    fixture.configure(node);

    let (_, _, blobs) = fixture.layers();
    let blob = &blobs[k];
    let aside = blob.with_extension("aside");

    std::fs::rename(blob, &aside).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(blob)
        .status()
        .unwrap();
    assert!(made.success());

    let mut child = node
        .command()
        .arg("bootstrap")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);

    while recorded_layers(node) != Some(k) {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the restore ended before the layer"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "the restore never reached layer {k}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(
        child.try_wait().unwrap().is_none(),
        "the restore ended at the layer"
    );

    // `kill` is SIGKILL on unix.
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success());

    std::fs::remove_file(blob).unwrap();
    std::fs::rename(&aside, blob).unwrap();
}

/// Killed mid-run with a layer recorded, and bare `dolos bootstrap` resumes
/// it: the recorded snapshot read again, its recorded layers skipped, WAL
/// seeded, and the node an uninterrupted restore builds. Commands that would
/// run on the partial stores refuse them first, without changing what the
/// resume reads. Running `dolos bootstrap` a third time skips the finished
/// node.
#[cfg(unix)]
#[test]
fn a_killed_restore_resumes_through_bootstrap() {
    let fixture = Fixture::new();
    let (digest_of_snapshot, sequence, blobs) = fixture.layers();
    let k = blobs.len() / 2;
    assert!(k >= 1, "the fixture needs an epoch layer to record first");

    let node = Node::new();
    kill_at_layer(&fixture, &node, k);

    assert_eq!(recorded_layers(&node), Some(k));
    assert!(storage_file(&node, ".snapshot-restore-source.json").exists());

    // Every command that would run on it refuses, and leaves it resumable.
    refuses_to_run_on_an_interrupted_restore(&node);

    let output = node.bootstrap();
    let stdout = assert_ok(&output);

    assert!(
        stdout.contains(&format!(
            "resuming: {} epoch-{sequence} ({digest_of_snapshot}), {k} layers recorded",
            fixture.url
        )),
        "{stdout}"
    );
    assert!(stdout.contains(&format!("({k} skipped)")), "{stdout}");
    assert!(
        stdout.contains(&format!(
            "bootstrap: resumed snapshot restore (epoch-{sequence},"
        )),
        "{stdout}"
    );

    assert_eq!(digest(&node), fixture.control);
    assert!(!storage_file(&node, ".snapshot-restore-source.json").exists());
    assert_eq!(recorded_layers(&node), None);
    assert_eq!(wal_tip(&node), Contents::read(&node).cursor);

    // Running `dolos bootstrap` again on the finished node skips cleanly.
    let again = assert_ok(&node.bootstrap());
    assert!(again.contains("bootstrap: skipped restore"), "{again}");
}

/// A restore killed after committing the state cursor and before deleting its
/// restore records (so both the cursor and restore records are present, with no
/// WAL) is resumed rather than misclassified as a finished skip: the records
/// are cleaned up and the WAL is seeded.
#[test]
fn a_restore_killed_after_cursor_commit_resumes_and_cleans_up_records() {
    let fixture = Fixture::new();
    let (digest_of_snapshot, sequence, _) = fixture.layers();

    let node = Node::new();
    assert_ok(&node.bootstrap_from(&fixture.url));

    // Remove the WAL and plant the source record as a kill right after
    // `set_cursor` leaves the directory.
    let wal = node.config.wal_path().unwrap();
    if wal.exists() {
        std::fs::remove_file(&wal).unwrap();
    }
    let record = dolos_snapshot::restore::SourceRecord::new(
        &fixture.url.parse().unwrap(),
        sequence,
        digest_of_snapshot.parse().unwrap(),
    )
    .unwrap();
    record
        .save(&dolos_snapshot::restore::source_path_in(
            &node.config.storage.path,
        ))
        .unwrap();

    let stdout = assert_ok(&node.bootstrap());
    assert!(
        stdout.contains("bootstrap: resumed snapshot restore"),
        "{stdout}"
    );
    assert!(!storage_file(&node, dolos_snapshot::restore::SOURCE_FILE).exists());
    assert_eq!(digest(&node), fixture.control);
    assert_eq!(wal_tip(&node), Contents::read(&node).cursor);
}

/// A progress file with no source record, as an earlier release leaves, is
/// refused, naming `dolos data reset --yes`.
#[test]
fn bootstrap_refuses_progress_without_a_source_record() {
    let fixture = Fixture::new();
    let (digest_of_snapshot, _, _) = fixture.layers();

    let node = Node::new();
    fixture.configure(&node);
    std::fs::create_dir_all(&node.config.storage.path).unwrap();

    dolos_snapshot::restore::RestoreProgress::new(digest_of_snapshot.parse().unwrap())
        .save(&storage_file(&node, dolos_snapshot::restore::PROGRESS_FILE))
        .unwrap();

    let output = node.bootstrap();
    assert!(!output.status.success());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(reports(&output.stderr, "no source record"), "{stderr}");
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{stderr}"
    );
}

/// The recorded snapshot gone from its directory, or another one under it, is
/// refused, naming the recorded snapshot and `dolos data reset --yes`. After
/// `dolos data reset --yes`, `dolos bootstrap` starts over cleanly.
#[cfg(unix)]
#[test]
fn bootstrap_refuses_a_snapshot_no_longer_in_its_source() {
    let fixture = Fixture::new();
    let (digest_of_snapshot, sequence, _) = fixture.layers();

    let node = Node::new();
    kill_at_layer(&fixture, &node, 1);

    let expected = format!(
        "the snapshot this restore started from ({digest_of_snapshot}, epoch-{sequence}) is no longer \
         in {}",
        fixture.url
    );

    // Another snapshot under the same path.
    let original = fixture.snapshot.with_extension("original");
    std::fs::rename(&fixture.snapshot, &original).unwrap();

    let other = Node::new();
    other.sync_chain(
        std::sync::Arc::new(dolos_cardano::include::preview::load()),
        dolos_core::config::GenesisConfig::in_dir(other.root.path()),
        dolos_testing::synthetic::SyntheticBlockConfig {
            block_count: 4,
            txs_per_block: 1,
            slot: 100,
            ..Default::default()
        },
    );
    other.stand_at_boundary();
    other.write_snapshot(&fixture.snapshot);

    let refused = || {
        let output = node.bootstrap();
        assert!(!output.status.success());

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(reports(&output.stderr, &expected), "{stderr}");
        assert!(
            reports(&output.stderr, "dolos data reset --yes"),
            "{stderr}"
        );

        assert_eq!(recorded_layers(&node), Some(1));
    };

    refused();

    // And no snapshot there at all.
    std::fs::remove_dir_all(&fixture.snapshot).unwrap();
    refused();

    // `dolos data reset --yes` starts over from what `[bootstrap.stelae]` names.
    std::fs::rename(&original, &fixture.snapshot).unwrap();
    assert_ok(&node.run(&["data", "reset", "--yes"]));
    assert_ok(&node.bootstrap());
    assert_eq!(digest(&node), fixture.control);
}

/// With records, a `[bootstrap.stelae].source` or `point = "epoch-N"` other
/// than the recorded one is refused, naming the recorded value and `dolos data
/// reset --yes`; `point = "latest"` and the recorded epoch agree and resume.
#[cfg(unix)]
#[test]
fn bootstrap_refuses_another_source_or_point_than_the_record() {
    let fixture = Fixture::new();
    let (_, sequence, _) = fixture.layers();

    let node = Node::new();
    kill_at_layer(&fixture, &node, 1);

    let elsewhere = node.root.path().join("elsewhere");
    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(format!("file://{}", elsewhere.display())),
        ..Default::default()
    });
    let output = node.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(reports(&output.stderr, &fixture.url), "{stderr}");
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{stderr}"
    );

    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        point: format!("epoch-{}", sequence + 7),
        ..Default::default()
    });
    let output = node.bootstrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        reports(&output.stderr, &format!("epoch-{sequence}")),
        "{stderr}"
    );
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{stderr}"
    );

    assert_eq!(recorded_layers(&node), Some(1));

    node.set_bootstrap_stelae(&StelaeBootstrapConfig {
        source: Some(fixture.url.clone()),
        point: format!("epoch-{sequence}"),
        ..Default::default()
    });
    let stdout = assert_ok(&node.bootstrap());

    assert!(stdout.contains("(1 skipped)"), "{stdout}");
    assert_eq!(digest(&node), fixture.control);
}

/// Every non-hidden entry of `node`'s storage directory removed, as
/// `rm -rf <storage.path>/*` does: the stores go and the records stay.
fn remove_the_stores(node: &Node) {
    for entry in std::fs::read_dir(&node.config.storage.path).unwrap() {
        let entry = entry.unwrap();

        if entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }

        match entry.file_type().unwrap().is_dir() {
            true => std::fs::remove_dir_all(entry.path()).unwrap(),
            false => std::fs::remove_file(entry.path()).unwrap(),
        }
    }
}

/// Bare `dolos bootstrap` over `node` refused, naming `dolos data reset --yes`,
/// with a report holding `why` and the `k` recorded layers kept.
fn refuses_resume(node: &Node, k: usize, why: &str) {
    let output = node.bootstrap();
    assert!(!output.status.success());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(reports(&output.stderr, why), "{stderr}");
    assert!(
        reports(&output.stderr, "dolos data reset --yes"),
        "{stderr}"
    );
    assert_eq!(recorded_layers(node), Some(k));
}

/// Bare `dolos bootstrap` over `node` refused, naming `dolos data reset --yes`,
/// for its `k` recorded layers over an archive index holding no data, with the
/// records kept.
fn refuses_recorded_layers(node: &Node, k: usize) {
    refuses_resume(
        node,
        k,
        &format!("records {k} layers, and the archive index they were written to holds no data"),
    );
}

/// The block segment files in `dir`, oldest first.
fn segments_in(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut segments: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "segment"))
        .collect();

    segments.sort();
    segments
}

/// Recorded layers over an archive that is gone are refused, naming `dolos
/// data reset --yes`, rather than skipped onto empty stores: its index alone,
/// with the segments kept beside it, an empty archive directory, as a lost
/// volume's mount point leaves, the archive directory itself, and every
/// store. `dolos data reset --yes` followed by `dolos bootstrap` then starts
/// over.
#[cfg(unix)]
#[test]
fn bootstrap_refuses_recorded_layers_over_stores_that_are_gone() {
    let fixture = Fixture::new();
    let (_, _, blobs) = fixture.layers();
    let k = blobs.len() / 2;
    assert!(k >= 1, "the fixture needs an epoch layer to record first");

    let node = Node::new();
    kill_at_layer(&fixture, &node, k);

    let archive = node.config.storage.archive_path().unwrap();

    std::fs::remove_dir_all(archive.join("index")).unwrap();
    assert!(!segments_in(&archive).is_empty(), "{}", archive.display());
    refuses_recorded_layers(&node, k);

    std::fs::remove_dir_all(&archive).unwrap();
    std::fs::create_dir_all(&archive).unwrap();
    refuses_recorded_layers(&node, k);

    std::fs::remove_dir_all(&archive).unwrap();
    refuses_recorded_layers(&node, k);

    remove_the_stores(&node);
    refuses_recorded_layers(&node, k);

    assert_ok(&node.run(&["data", "reset", "--yes"]));
    assert_ok(&node.bootstrap());
    assert_eq!(digest(&node), fixture.control);
}

/// Block segments that outlive their archive index don't hold the recorded
/// layers, whose rows were all in the index. With a `blocks_path` in the
/// root and the archive directory gone, and with one outside the root and
/// every store in the root gone, the resume is refused as it is over the
/// default layout.
#[cfg(unix)]
#[test]
fn bootstrap_refuses_recorded_layers_over_segments_without_their_index() {
    let fixture = Fixture::new();
    let (_, _, blobs) = fixture.layers();
    let k = blobs.len() / 2;
    assert!(k >= 1, "the fixture needs an epoch layer to record first");

    let has_segments = |dir: &std::path::Path| {
        std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".segment"))
    };

    let inside = Node::with_tables("[storage.archive]\nblocks_path = \"blocks\"\n");
    kill_at_layer(&fixture, &inside, k);

    let blocks = inside.config.storage.blocks_path().unwrap();
    assert!(has_segments(&blocks), "{}", blocks.display());

    std::fs::remove_dir_all(inside.config.storage.archive_path().unwrap()).unwrap();
    refuses_recorded_layers(&inside, k);
    assert!(has_segments(&blocks), "{}", blocks.display());

    let elsewhere = tempfile::tempdir().unwrap();
    let outside = Node::with_tables(&format!(
        "[storage.archive]\nblocks_path = {}\n",
        node::toml_string(elsewhere.path())
    ));
    kill_at_layer(&fixture, &outside, k);
    assert!(has_segments(elsewhere.path()));

    remove_the_stores(&outside);
    refuses_recorded_layers(&outside, k);
    assert!(has_segments(elsewhere.path()));
}

/// An archive index whose block segments are gone or cut short doesn't hold
/// the recorded layers either. With a `blocks_path` outside the root whose
/// segments are moved away, and with the default layout's newest segment
/// removed, then cut short by a byte, the resume is refused, naming that
/// segment and `dolos data reset --yes`. With the segments back whole, it
/// resumes.
#[cfg(unix)]
#[test]
fn bootstrap_refuses_recorded_layers_over_an_index_whose_segments_are_gone() {
    let fixture = Fixture::new();
    let (_, _, blobs) = fixture.layers();
    let k = blobs.len() / 2;
    assert!(k >= 1, "the fixture needs an epoch layer to record first");

    let missing = |node: &Node, segment: &std::path::Path| {
        refuses_resume(
            node,
            k,
            &format!(
                "records {k} layers, and {}, where the archive index locates their newest block, \
                 is missing or ends before that block",
                segment.display()
            ),
        );
    };

    let resumes = |node: &Node| {
        let stdout = assert_ok(&node.bootstrap());
        assert!(stdout.contains(&format!("({k} skipped)")), "{stdout}");
        assert_eq!(digest(node), fixture.control);
    };

    let elsewhere = tempfile::tempdir().unwrap();
    let outside = Node::with_tables(&format!(
        "[storage.archive]\nblocks_path = {}\n",
        node::toml_string(elsewhere.path())
    ));
    kill_at_layer(&fixture, &outside, k);

    let segments = segments_in(elsewhere.path());
    let newest = segments
        .last()
        .expect("no recorded layer wrote blocks")
        .clone();
    let aside = tempfile::tempdir().unwrap();
    let away = |segment: &std::path::Path| aside.path().join(segment.file_name().unwrap());

    for segment in &segments {
        std::fs::rename(segment, away(segment)).unwrap();
    }
    missing(&outside, &newest);

    for segment in &segments {
        std::fs::rename(away(segment), segment).unwrap();
    }
    resumes(&outside);

    let node = Node::new();
    kill_at_layer(&fixture, &node, k);

    let segments = segments_in(&node.config.storage.archive_path().unwrap());
    let newest = segments
        .last()
        .expect("no recorded layer wrote blocks")
        .clone();
    let whole = std::fs::read(&newest).unwrap();

    std::fs::remove_file(&newest).unwrap();
    missing(&node, &newest);

    std::fs::write(&newest, &whole[..whole.len() - 1]).unwrap();
    missing(&node, &newest);

    std::fs::write(&newest, &whole).unwrap();
    resumes(&node);
}

/// A node whose archive is in memory resumes its recorded layers: an
/// uninterrupted run leaves nothing in that archive either, and the resumed
/// node is the one an uninterrupted restore builds.
#[cfg(unix)]
#[test]
fn bootstrap_resumes_a_node_whose_archive_is_in_memory() {
    let fixture = Fixture::new();
    let (_, _, blobs) = fixture.layers();
    let k = blobs.len() / 2;
    assert!(k >= 1, "the fixture needs an epoch layer to record first");

    let tables = "[storage.archive]\ntype = \"ephemeral\"\n";

    let control = Node::with_tables(tables);
    assert_ok(&control.bootstrap_from(&fixture.url));

    let node = Node::with_tables(tables);
    kill_at_layer(&fixture, &node, k);
    assert_eq!(recorded_layers(&node), Some(k));

    let stdout = assert_ok(&node.bootstrap());
    assert!(stdout.contains(&format!("({k} skipped)")), "{stdout}");

    assert_eq!(digest(&node), digest(&control));
}

/// Stores something else wrote after the restore was interrupted are refused,
/// naming `dolos data reset --yes`: a WAL with entries, which a restore never
/// writes, and a state cursor other than the snapshot's, as a daemon syncing
/// from genesis over them leaves.
#[cfg(unix)]
#[test]
fn bootstrap_refuses_stores_another_writer_touched() {
    use dolos_core::StateWriter as _;

    let fixture = Fixture::new();
    let node = Node::new();
    kill_at_layer(&fixture, &node, 1);

    let theirs = dolos_core::ChainPoint::Specific(1, [7; 32].into());

    let refused = |text: &str| {
        let output = node.bootstrap();
        assert!(!output.status.success());

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(reports(&output.stderr, text), "{stderr}");
        assert!(
            reports(&output.stderr, "dolos data reset --yes"),
            "{stderr}"
        );

        assert_eq!(recorded_layers(&node), Some(1));
    };

    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();
    stores.wal.reset_to(&theirs).unwrap();
    drop(stores);

    refused("has entries, which a snapshot restore never writes");

    let wal = node.config.wal_path().unwrap();
    match wal.is_dir() {
        true => std::fs::remove_dir_all(&wal).unwrap(),
        false => std::fs::remove_file(&wal).unwrap(),
    }

    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&node.config).unwrap();
    let writer = stores.state.start_writer().unwrap();
    writer.set_cursor(theirs).unwrap();
    writer.commit().unwrap();
    drop(stores);

    assert_eq!(wal_tip(&node), None);
    refused("the state's cursor is at");
}

/// Restoring into pre-existing empty `v2-beta.1` format-1 stores (as an older
/// bootstrap that failed before writing leaves behind) succeeds and raises both
/// stores' recorded format to `STORE_FORMAT`.
#[test]
fn bootstrap_into_empty_format_1_stores_raises_recorded_format() {
    use dolos_core::compat::STORE_FORMAT;

    let origin = Node::new();
    origin.sync();
    origin.stand_at_boundary();
    let before = Contents::read(&origin);
    before.assert_populated();

    let snapshot = origin.root.path().join("snapshot");
    origin.write_snapshot(&snapshot);

    let restored = Node::new();
    let state_path = restored.config.storage.state_path().unwrap();
    let archive_path = restored.config.storage.archive_path().unwrap();
    std::fs::create_dir_all(&state_path).unwrap();
    std::fs::create_dir_all(&archive_path).unwrap();

    {
        let state =
            dolos_fjall::StateStore::open(&state_path, dolos_fjall::Preset::Standard).unwrap();
        state.record_identity("v2-beta.1", 1).unwrap();
        state.shutdown().unwrap();

        let archive = dolos_fjall::archive::ArchiveStore::open(
            dolos_cardano::model::build_log_schema(),
            &archive_path,
            None,
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        archive.record_identity("v2-beta.1", 1).unwrap();
        archive.shutdown().unwrap();
    }

    assert_ok(&restored.bootstrap_from(&format!("file://{}", snapshot.display())));

    // Inspect both stores over raw read-only views before Contents::read or
    // any other writable open could raise their recorded format.
    {
        let state_view =
            dolos_fjall::StateStore::open_view(&state_path, dolos_fjall::Preset::Standard).unwrap();
        assert_eq!(state_view.identity().unwrap().as_deref(), Some("v2-beta.1"));
        assert_eq!(state_view.format().unwrap(), Some(STORE_FORMAT));

        let archive_view = dolos_fjall::archive::ArchiveStore::open_view(
            dolos_cardano::model::build_log_schema(),
            &archive_path,
            None,
            dolos_fjall::Preset::Standard,
        )
        .unwrap();
        assert_eq!(
            archive_view.identity().unwrap().as_deref(),
            Some("v2-beta.1")
        );
        assert_eq!(archive_view.format().unwrap(), Some(STORE_FORMAT));
    }

    assert_eq!(Contents::read(&restored), before);
    assert_ok(&restored.run(&["data", "status"]));

    let stores =
        dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&restored.config).unwrap();
    assert_eq!(
        stores.state.identity().unwrap().as_deref(),
        Some("v2-beta.1")
    );
    assert_eq!(stores.state.format().unwrap(), Some(STORE_FORMAT));
    assert_eq!(
        stores.archive.identity().unwrap().as_deref(),
        Some("v2-beta.1")
    );
    assert_eq!(stores.archive.format().unwrap(), Some(STORE_FORMAT));
}
