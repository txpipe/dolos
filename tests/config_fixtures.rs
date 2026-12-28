//! The configuration fixtures under `tests/fixtures/config/`: the reference
//! examples parse to their values, each validation rule refuses its fixture,
//! and `compatibility` and older files get their diagnostics.
//!
//! Every test that loads in-process is `#[serial]`: some set `DOLOS_`
//! variables, which every load reads. The binary runs without them.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use dolos_cardano::networks::{KnownNetwork, ResolvedNetwork};
use dolos_core::compat::SUPPORTED_CONTRACTS;
use dolos_core::config::{
    load, load_checked, override_variables, ArchiveStoreConfig, CacheConfig, ChainConfig,
    ConfigError, CustomUtxo, FjallPreset, HealthConfig, HistoryConfig, HistoryMode, HistoryWindow,
    LoggingConfig, MempoolConfig, Protocol, RetryConfig, RootConfig, StateStoreConfig, StoreType,
    SyncConfig, TelemetryConfig, UpstreamConfig, MIGRATION_GUIDE_URL,
};
use dolos_core::Genesis;
use serial_test::serial;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/config")
        .join(name)
}

/// What the binary does before it opens a store: load, resolve the network
/// and read its genesis.
fn check(path: &Path) -> Result<RootConfig, String> {
    let config = load(Some(path)).map_err(|error| error.to_string())?;

    ResolvedNetwork::resolve(&config.chain)
        .and_then(|network| network.genesis())
        .map_err(|error| error.to_string())?;

    Ok(config)
}

fn rejection(path: &Path) -> String {
    match check(path) {
        Ok(_) => panic!("{} was accepted", path.display()),
        Err(message) => message,
    }
}

/// `name` copied beside a `genesis/` directory holding the devnet genesis with
/// `magic` as its network magic.
fn beside_genesis(name: &str, magic: u32) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let genesis = dir.path().join("genesis");
    std::fs::create_dir(&genesis).unwrap();
    dolos_cardano::include::devnet::save(&genesis).unwrap();

    let shelley = genesis.join("shelley.json");
    let patched = std::fs::read_to_string(&shelley).unwrap().replace(
        "\"networkMagic\": 1,",
        &format!("\"networkMagic\": {magic},"),
    );
    std::fs::write(&shelley, patched).unwrap();

    let path = dir.path().join("dolos.toml");
    std::fs::copy(fixture(name), &path).unwrap();

    (dir, path)
}

fn rolling_month() -> HistoryConfig {
    HistoryConfig::rolling(HistoryWindow::slots(2_592_000))
}

#[test]
#[serial]
fn the_ordinary_example_parses() {
    let config = check(&fixture("ordinary.toml")).unwrap();

    let mut expected = RootConfig::new(ChainConfig::known("mainnet"));
    expected.history = rolling_month();
    expected.serve.minibf = Some(dolos_core::config::MinibfConfig::new(
        "[::]:3000".parse().unwrap(),
    ));

    assert_eq!(config, expected);
    assert_eq!(config.compatibility().as_str(), "v2-beta.6");
}

#[test]
#[serial]
fn the_full_reference_parses() {
    let config = check(&fixture("full.toml")).unwrap();

    assert_eq!(config.chain, ChainConfig::known("mainnet"));
    assert_eq!(
        config.upstream,
        Some(UpstreamConfig::peer(
            "backbone.mainnet.cardanofoundation.org:3001"
        ))
    );
    assert_eq!(
        config.sync,
        SyncConfig {
            wal_path: Some("wal".into()),
            pull_batch_size: 100,
            retry: RetryConfig::default(),
        }
    );

    assert_eq!(config.storage.path, PathBuf::from("data"));
    assert_eq!(
        config.storage.state,
        StateStoreConfig {
            kind: StoreType::Fjall {
                preset: FjallPreset::Standard
            },
            path: Some("state".into()),
        }
    );
    assert_eq!(
        config.storage.archive,
        ArchiveStoreConfig {
            kind: StoreType::Fjall {
                preset: FjallPreset::Standard
            },
            path: Some("archive".into()),
            blocks_path: Some("blocks".into()),
        }
    );
    assert_eq!(
        config.storage.cache,
        CacheConfig {
            path: Some("cache".into()),
            admission: [("totals".to_string(), 100_000)].into(),
            ..CacheConfig::default()
        }
    );

    assert_eq!(config.history, rolling_month());
    assert_eq!(
        config.mempool,
        MempoolConfig {
            persistent: true,
            path: Some("mempool".into()),
            retain_confirmed_blocks: 200,
        }
    );

    let serve = &config.serve;
    assert_eq!(serve.max_concurrent_queries, 32);
    assert_eq!(serve.max_concurrent_heavy_scans, 32);
    assert_eq!(serve.heavy_scan_queue_seconds, 5);

    let grpc = serve.grpc.as_ref().unwrap();
    assert_eq!(grpc.listen_address, "[::]:50051");
    assert!(grpc.permissive_cors());
    assert!(!grpc.http2_adaptive_window());
    assert_eq!(grpc.http2_initial_stream_window_size, Some(8_388_608));
    assert_eq!(grpc.http2_initial_connection_window_size, Some(16_777_216));
    assert_eq!(grpc.http2_max_frame_size, Some(16_384));
    assert_eq!(grpc.http2_max_concurrent_streams, Some(256));

    let minibf = serve.minibf.as_ref().unwrap();
    assert_eq!(minibf.listen_address, "[::]:3000".parse().unwrap());
    assert!(minibf.permissive_cors());
    assert_eq!(
        minibf.public_url.as_deref(),
        Some("https://api.example.com")
    );
    assert_eq!(
        minibf.token_registry_url.as_deref(),
        Some("https://tokens.example.com")
    );
    assert_eq!(minibf.max_scan_items(), 3000);
    assert_eq!(
        minibf.route_prefix().map(|prefix| prefix.as_str()),
        Some("/api/v0")
    );
    assert_eq!(
        minibf.ipfs_gateways(),
        ["https://ipfs.io", "https://gateway.pinata.cloud"]
    );
    assert_eq!(minibf.request_timeout(), Duration::from_secs(120));

    let minikupo = serve.minikupo.as_ref().unwrap();
    assert_eq!(minikupo.listen_address, "[::]:1442".parse().unwrap());
    assert!(minikupo.permissive_cors());
    assert_eq!(minikupo.request_timeout(), Duration::from_secs(120));
    assert_eq!(minikupo.max_match_items(), Some(10_000));

    let ouroboros = serve.ouroboros.as_ref().unwrap();
    assert_eq!(ouroboros.listen_path, PathBuf::from("./dolos.socket"));

    let trp = serve.trp.as_ref().unwrap();
    assert_eq!(trp.listen_address, "[::]:8164".parse().unwrap());
    assert!(trp.permissive_cors());
    assert_eq!(trp.max_optimize_rounds(), 10);
    assert_eq!(trp.extra_fees_lovelace, Some(200_000));

    assert_eq!(
        config.logging,
        LoggingConfig {
            level: tracing::Level::INFO,
            filter: Some("dolos=debug,fjall=warn".into()),
        }
    );
    assert_eq!(
        config.telemetry,
        Some(TelemetryConfig {
            otlp_endpoint: "http://localhost:4317".into(),
            service_name: "dolos-mainnet".into(),
            ..Default::default()
        })
    );
    assert_eq!(
        config.health,
        HealthConfig {
            path: Some("status.json".into()),
            ..HealthConfig::default()
        }
    );
    assert_eq!(config.status_path(), PathBuf::from("data/status.json"));
    assert_eq!(
        config.status_lock_path(),
        PathBuf::from("data/status.json.lock")
    );
}

#[test]
#[serial]
fn the_custom_example_parses_with_genesis_beside_it() {
    let (dir, path) = beside_genesis("custom.toml", 42);

    let config = check(&path).unwrap();

    let cardano = config.chain.cardano.as_ref().unwrap();
    assert_eq!(config.chain.protocol, Protocol::Cardano);
    assert!(config.chain.is_custom());
    assert_eq!((cardano.magic, cardano.is_testnet), (42, true));
    assert_eq!(
        cardano.genesis.shelley_path,
        dir.path().join("./genesis/shelley.json")
    );
    assert_eq!(cardano.genesis.force_protocol, Some(9));
    assert_eq!(
        cardano.custom_utxos,
        [CustomUtxo {
            ref_: dolos_core::TxoRef([1; 32].into(), 0),
            era: Some(7),
            cbor: vec![],
        }]
    );
    assert_eq!(
        config.upstream,
        Some(UpstreamConfig::peer("127.0.0.1:3001"))
    );

    let network = ResolvedNetwork::resolve(&config.chain).unwrap();
    assert_eq!(network.magic(), 42);
    assert_eq!(network.default_peer(), None);
}

#[test]
#[serial]
fn the_ephemeral_example_parses() {
    let config = check(&fixture("ephemeral.toml")).unwrap();

    assert_eq!(config.storage.state, StateStoreConfig::ephemeral());
    assert_eq!(config.storage.archive, ArchiveStoreConfig::ephemeral());
    assert!(!config.storage.cache.enabled);
    assert_eq!(config.storage.state_path(), None);
    assert_eq!(config.storage.archive_path(), None);
    assert_eq!(config.wal_path(), None);
}

#[test]
#[serial]
fn omitted_sections_take_their_defaults() {
    let config = check(&fixture("minimal.toml")).unwrap();

    assert_eq!(config, RootConfig::new(ChainConfig::known("preprod")));

    assert_eq!(config.upstream, None);
    assert_eq!(config.sync.pull_batch_size, 100);
    assert_eq!(
        config.sync.retry,
        RetryConfig {
            max_retries: 20,
            backoff_unit_seconds: 2,
            backoff_factor: 2,
            max_backoff_seconds: 60,
            dismissible: false,
        }
    );
    assert_eq!(config.storage.path, PathBuf::from("data"));
    for kind in [config.storage.state.kind, config.storage.archive.kind] {
        assert_eq!(
            kind,
            StoreType::Fjall {
                preset: FjallPreset::Standard
            }
        );
    }
    assert!(config.storage.cache.enabled);
    assert_eq!(config.storage.cache.memory_mb, 512);
    assert_eq!(config.storage.cache.disk_mb, 4096);
    assert_eq!(config.history.mode, HistoryMode::Full);
    assert!(!config.mempool.persistent);
    assert_eq!(config.mempool.retain_confirmed_blocks, 6);
    assert_eq!(config.serve.max_concurrent_queries, 32);
    assert_eq!(config.serve.max_concurrent_heavy_scans, 32);
    assert_eq!(config.serve.heavy_scan_queue_seconds, 5);
    assert!(config.serve.grpc.is_none() && config.serve.minibf.is_none());
    assert_eq!(config.logging.level, tracing::Level::INFO);
    assert!(config.telemetry.is_none());

    let root = PathBuf::from("data");
    assert_eq!(config.wal_path(), Some(root.join("wal")));
    assert_eq!(config.storage.state_path(), Some(root.join("state")));
    assert_eq!(config.storage.archive_path(), Some(root.join("archive")));
    assert_eq!(config.storage.cache_path(), Some(root.join("cache")));
    assert_eq!(config.mempool_path(), None);

    let network = ResolvedNetwork::resolve(&config.chain).unwrap();
    assert_eq!(network.magic(), 1);
    assert_eq!(
        network.default_peer(),
        Some(dolos_cardano::networks::PREPROD.default_peer)
    );
}

#[test]
#[serial]
fn each_rule_refuses_its_fixture() {
    for (name, message) in [
        ("custom-without-cardano", "requires `[chain.cardano]`"),
        (
            "cardano-on-a-known-network",
            "`[chain.cardano]` is only for `network = \"custom\"`, found `network = \"preview\"`",
        ),
        (
            "unknown-network",
            "unknown network `sanchonet`; known networks are `mainnet`, `preprod`, `preview`",
        ),
        ("custom-without-upstream", "has no default peer"),
        (
            "custom-peer-without-address",
            "`upstream.peer_address` is required",
        ),
        (
            "emulator-on-a-known-network",
            "`upstream.type = \"emulator\"` is only valid with `network = \"custom\"`",
        ),
        (
            "window-without-rolling",
            "`history.window` is only valid with `mode = \"rolling\"`",
        ),
        ("rolling-without-window", "requires a `window`"),
        (
            "no-concurrent-queries",
            "`serve.max_concurrent_queries` must be between 1 and 64, found 0",
        ),
        (
            "too-many-concurrent-queries",
            "`serve.max_concurrent_queries` must be between 1 and 64, found 65",
        ),
        (
            "fractional-concurrent-queries",
            "floating point `64.4`, expected a non-negative whole number for key \
             `serve.max_concurrent_queries`",
        ),
        (
            "no-heavy-scans",
            "`serve.max_concurrent_heavy_scans` must be between 1 and 64, found 0",
        ),
        (
            "long-heavy-scan-queue",
            "`serve.heavy_scan_queue_seconds` must be between 0 and 60, found 61",
        ),
        (
            "zero-request-timeout",
            "`serve.minikupo.request_timeout_seconds` must be between 1 and 3600, found 0",
        ),
        (
            "write-age-within-the-interval",
            "`health.max_write_age_seconds` must be greater than \
             `health.write_interval_seconds`, found 10 with an interval of 30",
        ),
        (
            "ephemeral-store-with-a-path",
            "an ephemeral store takes no other field; remove `path`",
        ),
        (
            "store-tuning-field",
            "in `[storage.state]`, tuning is set by `preset`; remove `cache`",
        ),
        (
            "archive-tuning-field",
            "in `[storage.archive]`, tuning is set by `preset`; remove `worker_threads`",
        ),
        (
            "ephemeral-state-over-fjall-archive",
            "an ephemeral state needs an ephemeral archive",
        ),
        (
            "ephemeral-state-with-a-wal-path",
            "with an ephemeral state the WAL is kept in memory; remove `sync.wal_path`",
        ),
        (
            "route-prefix-dot-segment",
            "`/api/..` is not a route prefix: `.` and `..` segments are not allowed for key \
             `serve.minibf.route_prefix`",
        ),
        ("unknown-field", "unknown field `version`"),
        ("moved-section", "[mithril] moved to"),
        ("moved-stelae", "[stelae] is now `[bootstrap.stelae]`"),
        ("bootstrap-unknown-namespace", "unknown cache namespace"),
        (
            "bootstrap-duplicate-namespace",
            "both `bootstrap.cache.once` and `bootstrap.cache.every_start`",
        ),
        (
            "bootstrap-cache-disabled",
            "`storage.cache.enabled = false`",
        ),
        (
            "bootstrap-archive-cache-no-history",
            "`history.mode = \"none\"`",
        ),
        (
            "bootstrap-archive-cache-rolling",
            "`history.mode = \"rolling\"`",
        ),
        ("bootstrap-malformed-point", "`bootstrap.stelae.point"),
        (
            "bootstrap-custom-without-source",
            "`bootstrap.stelae.source` is required on a custom network",
        ),
        ("bootstrap-invalid-source", "`bootstrap.stelae.source"),
    ] {
        let found = rejection(&fixture(&format!("reject/{name}.toml")));
        assert!(found.contains(message), "{name}: {found}");
    }
}

#[test]
#[serial]
fn a_custom_magic_must_match_its_genesis() {
    let (_dir, path) = beside_genesis("reject/magic-mismatch.toml", 42);

    let found = rejection(&path);

    assert!(
        found.contains("network magic 43 does not match the Shelley genesis networkMagic 42"),
        "{found}"
    );
}

#[test]
#[serial]
fn compatibility_is_checked_first() {
    let missing = load(Some(&fixture("compatibility/missing.toml"))).unwrap_err();
    assert!(matches!(missing, ConfigError::MissingCompatibility));
    let message = missing.to_string();
    assert!(message.contains("`compatibility`"), "{message}");
    assert!(message.contains("\"v2-beta.6\""), "{message}");

    let malformed = load(Some(&fixture("compatibility/malformed.toml"))).unwrap_err();
    assert!(matches!(malformed, ConfigError::MalformedCompatibility(_)));
    assert!(malformed.to_string().contains("found 2"), "{malformed}");

    for (file, declared) in [
        ("compatibility/unsupported.toml", "v2-alpha.0"),
        ("compatibility/previous-alpha.toml", "v2-alpha.1"),
        ("compatibility/previous-prerelease.toml", "v2-alpha.2"),
    ] {
        let unsupported = load(Some(&fixture(file))).unwrap_err();
        assert!(matches!(
            unsupported,
            ConfigError::UnsupportedCompatibility(_)
        ));
        let message = unsupported.to_string();
        assert!(message.contains(&format!("\"{declared}\"")), "{message}");
        assert!(
            message.contains("supports \"v2-beta.6\", \"v2-beta.1\""),
            "{message}"
        );
    }

    let supported = load(Some(&fixture("ordinary.toml"))).unwrap();
    assert_eq!(supported.compatibility().as_str(), "v2-beta.6");

    let dir = tempfile::tempdir().unwrap();
    let beta1 = dir.path().join("beta1.toml");
    std::fs::write(
        &beta1,
        "compatibility = \"v2-beta.1\"\n\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n",
    )
    .unwrap();
    let older = load(Some(&beta1)).unwrap();
    assert_eq!(older.compatibility().as_str(), "v2-beta.1");
}

#[test]
#[serial]
fn older_files_point_to_the_migration_guide() {
    for name in [
        "legacy/v1.6-sync-preview.toml",
        "legacy/v2.0.0-alpha.0-sync-mainnet.toml",
    ] {
        let error = load(Some(&fixture(name))).unwrap_err();

        assert!(matches!(error, ConfigError::LegacyShape), "{name}: {error}");

        let message = error.to_string();
        assert!(message.contains(MIGRATION_GUIDE_URL), "{name}: {message}");
        assert!(
            message.contains(&format!("compatibility = \"{}\"", SUPPORTED_CONTRACTS[0])),
            "{name}: {message}"
        );
    }
}

/// The binary in `cwd`, without the `DOLOS_` variables the in-process tests
/// set.
fn run_dolos(cwd: &Path, args: &[&str]) -> std::process::Output {
    run_dolos_with_env(cwd, args, &[])
}

/// [`run_dolos`] with `variables` as its only `DOLOS_` variables.
fn run_dolos_with_env(
    cwd: &Path,
    args: &[&str],
    variables: &[(&str, &str)],
) -> std::process::Output {
    let inherited =
        std::env::vars_os().filter(|(key, _)| !key.to_string_lossy().starts_with("DOLOS_"));

    Command::new(env!("CARGO_BIN_EXE_dolos"))
        .current_dir(cwd)
        .args(args)
        .env_clear()
        .envs(inherited)
        .envs(variables.iter().copied())
        .output()
        .unwrap()
}

/// A file in each store directory under `dir/data`, for checking that a
/// refused command removed nothing.
fn plant_store_markers(dir: &Path) -> Vec<PathBuf> {
    ["state", "archive", "wal"]
        .iter()
        .map(|store| {
            let marker = dir.join("data").join(store).join("marker");
            std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
            std::fs::write(&marker, "kept").unwrap();
            marker
        })
        .collect()
}

/// Commands that clear or rewrite storage before they need genesis, and one
/// that only reads.
const STORE_COMMANDS: [&[&str]; 4] = [
    &["sync", "immutabledb", "db"],
    &["data", "rebuild", "--yes"],
    &["data", "recover", "--discard-wal"],
    &["data", "status"],
];

fn assert_refused_with_stores_intact(dir: &Path, markers: &[PathBuf], message: &str) {
    for args in STORE_COMMANDS {
        let output = run_dolos(dir, args);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success(), "{args:?}: {stderr}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");

        for marker in markers {
            assert!(marker.exists(), "{args:?} removed {}", marker.display());
        }
    }
}

#[test]
fn a_mismatched_custom_magic_stops_every_command_before_its_stores() {
    let (dir, _) = beside_genesis("reject/magic-mismatch.toml", 42);
    let markers = plant_store_markers(dir.path());

    assert_refused_with_stores_intact(dir.path(), &markers, "network magic 43");
}

#[test]
fn an_invalid_log_filter_stops_every_command_before_its_stores() {
    let dir = tempfile::tempdir().unwrap();
    let config = std::fs::read_to_string(fixture("minimal.toml")).unwrap()
        + "\n[logging]\nfilter = \"dolos=loud\"\n";
    std::fs::write(dir.path().join("dolos.toml"), config).unwrap();
    let markers = plant_store_markers(dir.path());

    assert_refused_with_stores_intact(dir.path(), &markers, "logging.filter");

    let output = run_dolos(dir.path(), &["config", "check"]);
    assert!(!output.status.success());
}

/// The embedded genesis files of a known network.
fn embedded_genesis(network: &str) -> Vec<(&'static str, &'static [u8])> {
    use dolos_cardano::include::{mainnet, preprod, preview};

    match network {
        "mainnet" => vec![
            ("byron.json", mainnet::BYRON),
            ("shelley.json", mainnet::SHELLEY),
            ("alonzo.json", mainnet::ALONZO),
            ("conway.json", mainnet::CONWAY),
        ],
        "preprod" => vec![
            ("byron.json", preprod::BYRON),
            ("shelley.json", preprod::SHELLEY),
            ("alonzo.json", preprod::ALONZO),
            ("conway.json", preprod::CONWAY),
        ],
        "preview" => vec![
            ("byron.json", preview::BYRON),
            ("shelley.json", preview::SHELLEY),
            ("alonzo.json", preview::ALONZO),
            ("conway.json", preview::CONWAY),
            ("dijkstra.json", preview::DIJKSTRA),
        ],
        other => panic!("no embedded genesis for {other}"),
    }
}

fn assert_embedded_genesis(dir: &Path, network: &str) {
    for (name, bytes) in embedded_genesis(network) {
        assert_eq!(
            std::fs::read(dir.join(name)).unwrap(),
            bytes,
            "{network} {name}"
        );
    }
}

/// The names in `dir`, sorted.
fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// With `--network` no configuration is read: from an empty directory the
/// four embedded files are written and nothing else. A second run refuses and
/// keeps them; `--force` overwrites.
#[test]
fn write_genesis_for_a_named_network_needs_no_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let args = [
        "config",
        "write-genesis",
        "--network",
        "preview",
        "--dir",
        "out",
    ];

    let output = run_dolos(dir.path(), &args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let out = dir.path().join("out");
    assert_embedded_genesis(&out, "preview");
    assert_eq!(entries(dir.path()), ["out"]);

    let stdout = String::from_utf8_lossy(&output.stdout);
    for (name, _) in embedded_genesis("preview") {
        let path = Path::new("out").join(name);
        assert!(stdout.contains(&path.display().to_string()), "{stdout}");
    }

    let shelley = out.join("shelley.json");
    std::fs::write(&shelley, "edited").unwrap();

    let output = run_dolos(dir.path(), &args);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("shelley.json"), "{stderr}");
    assert!(stderr.contains("--force"), "{stderr}");
    assert_eq!(std::fs::read(&shelley).unwrap(), b"edited");

    let output = run_dolos(dir.path(), &[&args[..], &["--force"]].concat());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_embedded_genesis(&out, "preview");
}

/// One existing file is enough to refuse: only it is named, and none of the
/// others is written.
#[test]
fn write_genesis_refuses_naming_only_the_existing_files() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir(&out).unwrap();
    std::fs::write(out.join("conway.json"), "edited").unwrap();

    let output = run_dolos(
        dir.path(),
        &[
            "config",
            "write-genesis",
            "--network",
            "preview",
            "--dir",
            "out",
        ],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("conway.json"), "{stderr}");

    for name in ["byron.json", "shelley.json", "alonzo.json", "dijkstra.json"] {
        assert!(!stderr.contains(name), "{name}: {stderr}");
    }

    assert_eq!(entries(&out), ["conway.json"]);
    assert_eq!(std::fs::read(out.join("conway.json")).unwrap(), b"edited");
}

/// Without `--network` the configuration's network is written to
/// `./genesis`, and nothing appears under `storage.path`.
#[test]
fn write_genesis_writes_the_configured_network() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(fixture("minimal.toml"), dir.path().join("dolos.toml")).unwrap();

    let output = run_dolos(dir.path(), &["config", "write-genesis"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    assert_embedded_genesis(&dir.path().join("genesis"), "preprod");
    assert_eq!(entries(dir.path()), ["dolos.toml", "genesis"]);
}

/// A custom network's genesis is never generated, whether it is configured
/// or named, and not even when its magic is a known network's.
#[test]
fn write_genesis_refuses_a_custom_network() {
    let dir = tempfile::tempdir().unwrap();
    let config = std::fs::read_to_string(fixture("custom.toml"))
        .unwrap()
        .replace("magic = 42", "magic = 2");
    std::fs::write(dir.path().join("dolos.toml"), config).unwrap();

    let message = "custom genesis is never generated; provide the files";

    let output = run_dolos(dir.path(), &["config", "write-genesis"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains(message), "{stderr}");

    let output = run_dolos(
        dir.path(),
        &["config", "write-genesis", "--network", "custom"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains(message), "{stderr}");

    assert_eq!(entries(dir.path()), ["dolos.toml"]);
}

/// `config --help` lists the configuration commands.
#[test]
fn config_help_lists_check_and_write_genesis() {
    let dir = tempfile::tempdir().unwrap();

    let output = run_dolos(dir.path(), &["config", "--help"]);
    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let commands: Vec<&str> = stdout
        .lines()
        .skip_while(|line| !line.starts_with("Commands:"))
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.strip_prefix("  "))
        .filter(|line| !line.starts_with(' '))
        .filter_map(|line| line.split_whitespace().next())
        .collect();

    assert_eq!(commands, ["check", "write-genesis", "help"], "{stdout}");
}

/// What tells the known networks' genesis apart. Their Alonzo genesis is the
/// same, so for it parsing is the check.
fn fingerprint(genesis: &Genesis) -> impl PartialEq + std::fmt::Debug {
    let mut committee: Vec<String> = genesis.conway.committee.members.keys().cloned().collect();
    committee.sort();

    (
        genesis.byron.protocol_consts.protocol_magic,
        genesis.byron.start_time,
        genesis.shelley_hash,
        genesis.conway.committee_min_size,
        committee,
        genesis.dijkstra.clone(),
    )
}

/// The files `config write-genesis` writes for a network load to the genesis
/// Dolos embeds for it.
#[test]
fn every_known_network_saves_the_genesis_it_embeds() {
    for network in KnownNetwork::all() {
        let dir = tempfile::tempdir().unwrap();
        let files = network.genesis_paths_in(&dir.path().join("genesis"));

        network.save_genesis_to(&files).unwrap();

        let saved = Genesis::from_file_paths(
            &files.byron_path,
            &files.shelley_path,
            &files.alonzo_path,
            &files.conway_path,
            files.dijkstra_path.as_deref(),
            None,
        )
        .unwrap();
        assert_eq!(
            fingerprint(&saved),
            fingerprint(&network.genesis()),
            "{}",
            network.name
        );
    }
}

#[test]
#[serial]
fn a_missing_genesis_file_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    std::fs::copy(fixture("custom.toml"), &path).unwrap();

    let found = rejection(&path);

    let shelley = dir.path().join("./genesis/shelley.json");
    assert!(found.contains(&shelley.display().to_string()), "{found}");
}

#[test]
#[serial]
fn custom_config_loads_optional_dijkstra_genesis_and_names_it_when_missing() {
    let dir = tempfile::tempdir().unwrap();
    let genesis_dir = dir.path().join("genesis");
    dolos_cardano::networks::PREVIEW
        .save_genesis(&genesis_dir)
        .unwrap();

    // Without dijkstra_path: existing configuration shape stays valid.
    let base_toml = std::fs::read_to_string(fixture("custom.toml"))
        .unwrap()
        .replace("magic = 42", "magic = 2");
    let config_path = dir.path().join("dolos.toml");
    std::fs::write(&config_path, &base_toml).unwrap();

    let loaded = load(Some(&config_path)).unwrap();
    let genesis = ResolvedNetwork::resolve(&loaded.chain)
        .unwrap()
        .genesis()
        .unwrap();
    assert!(genesis.dijkstra.is_none());

    // With dijkstra_path pointing to the saved Preview file: loads identically.
    let with_dijkstra = base_toml.replace(
        "conway_path = \"./genesis/conway.json\"",
        "conway_path = \"./genesis/conway.json\"\ndijkstra_path = \"./genesis/dijkstra.json\"",
    );
    std::fs::write(&config_path, &with_dijkstra).unwrap();

    let loaded = load(Some(&config_path)).unwrap();
    let genesis = ResolvedNetwork::resolve(&loaded.chain)
        .unwrap()
        .genesis()
        .unwrap();
    assert_eq!(
        genesis.dijkstra,
        dolos_cardano::networks::PREVIEW.genesis().dijkstra
    );

    // When the configured dijkstra_path file is missing, the error names it.
    std::fs::remove_file(genesis_dir.join("dijkstra.json")).unwrap();
    let found = rejection(&config_path);
    let dijkstra = dir.path().join("./genesis/dijkstra.json");
    assert!(found.contains(&dijkstra.display().to_string()), "{found}");
}

#[test]
fn an_older_file_opens_no_store() {
    for name in [
        "legacy/v1.6-sync-preview.toml",
        "legacy/v2.0.0-alpha.0-sync-mainnet.toml",
    ] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::copy(fixture(name), dir.path().join("dolos.toml")).unwrap();

        let output = run_dolos(dir.path(), &["data", "status"]);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success(), "{name}");
        assert!(stderr.contains(MIGRATION_GUIDE_URL), "{name}: {stderr}");
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            1,
            "{name}: only the config file is there"
        );
    }
}

#[test]
fn only_the_selected_file_is_read() {
    let dir = tempfile::tempdir().unwrap();

    let output = run_dolos(dir.path(), &["data", "status"]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(
        stderr.contains("no configuration file at dolos.toml"),
        "{stderr}"
    );

    let elsewhere = dir.path().join("elsewhere.toml");
    let output = run_dolos(
        dir.path(),
        &["--config", elsewhere.to_str().unwrap(), "data", "status"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("no configuration file at"), "{stderr}");
    assert!(stderr.contains("elsewhere.toml"), "{stderr}");
}

/// `--config` is read alone: a `./dolos.toml` beside it that would be refused
/// if it were merged underneath is not read.
#[test]
fn the_given_file_is_not_merged_with_the_default_one() {
    let dir = tempfile::tempdir().unwrap();

    let default = std::fs::read_to_string(fixture("minimal.toml")).unwrap()
        + "\n[serve]\nmax_concurrent_queries = 0\n";
    std::fs::write(dir.path().join("dolos.toml"), default).unwrap();

    let given = dir.path().join("given.toml");
    std::fs::copy(fixture("ephemeral.toml"), &given).unwrap();

    let output = run_dolos(dir.path(), &["config", "check"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(stderr.contains("max_concurrent_queries"), "{stderr}");

    let output = run_dolos(
        dir.path(),
        &["--config", given.to_str().unwrap(), "config", "check"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Every fixture, as a path under `tests/fixtures/config/`.
fn every_fixture(dir: &Path, prefix: &str, found: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = format!("{prefix}{}", path.file_name().unwrap().to_string_lossy());

        if path.is_dir() {
            every_fixture(&path, &format!("{name}/"), found);
        } else {
            found.push(name);
        }
    }
}

/// The reference examples at the top of `tests/fixtures/config/` pass; every
/// fixture in a subdirectory is refused. Neither creates anything, though no
/// store directory exists.
#[test]
fn config_check_exits_by_each_fixtures_verdict() {
    let mut fixtures = Vec::new();
    every_fixture(&fixture(""), "", &mut fixtures);
    assert!(fixtures.len() > 20, "{fixtures:?}");

    for name in fixtures {
        let (dir, path) = beside_genesis(&name, 42);
        let before = std::fs::read_dir(dir.path()).unwrap().count();

        let output = run_dolos(
            dir.path(),
            &["--config", path.to_str().unwrap(), "config", "check"],
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        let accepted = !name.contains('/');
        assert_eq!(
            output.status.success(),
            accepted,
            "{name}: {stdout}{stderr}"
        );

        if accepted {
            let valid = format!("valid: {}\n", path.display());
            assert!(stdout.starts_with(&valid), "{name}: {stdout}");
        }

        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            before,
            "{name}: check created a file"
        );
    }
}

/// `config check` in `dir`, which must pass, with each of `lines` printed.
fn assert_check_prints(dir: &Path, args: &[&str], lines: &[&str]) {
    let output = run_dolos(dir, args);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(output.status.success(), "{stdout}{stderr}");
    for line in lines {
        assert!(stdout.lines().any(|x| x == *line), "{line}: {stdout}");
    }
}

/// `line` followed by `path` in the platform's spelling, as the binary joins
/// and prints store paths.
fn with_path(line: &str, path: &str) -> String {
    let path: PathBuf = path.split('/').collect();
    format!("{line}{}", path.display())
}

/// What `config check` resolves each reference example's network and stores
/// to.
#[test]
fn config_check_prints_the_network_and_stores() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(fixture("ordinary.toml"), dir.path().join("dolos.toml")).unwrap();

    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "valid: dolos.toml",
            "network: mainnet (magic 764824073, mainnet)",
            &with_path("state: fjall (standard) at ", "data/state"),
            &with_path("wal: ", "data/wal"),
            &with_path("archive: fjall (standard) at ", "data/archive"),
            &with_path("cache: ", "data/cache"),
            "mempool: in memory",
        ],
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

    let (dir, _) = beside_genesis("custom.toml", 42);
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &["network: custom (magic 42, testnet)"],
    );

    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(fixture("ephemeral.toml"), dir.path().join("dolos.toml")).unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "network: preview (magic 2, testnet)",
            "state: ephemeral",
            "wal: in memory",
            "archive: ephemeral",
        ],
    );

    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(fixture("full.toml"), dir.path().join("dolos.toml")).unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &["blocks: blocks", &with_path("mempool: ", "data/mempool")],
    );

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("dolos.toml"),
        "compatibility = \"v2-beta.1\"\n\n[chain]\nprotocol = \"cardano\"\nnetwork = \"PreView\"\n\n[storage.cache]\nenabled = false\n",
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &["network: preview (magic 2, testnet)", "cache: off"],
    );

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("other.toml"),
        "compatibility = \"v2-beta.1\"\n\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n\n[history]\nmode = \"none\"\n",
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["--config", "other.toml", "config", "check"],
        &[
            "valid: other.toml",
            "archive: none (history.mode = \"none\")",
        ],
    );
    assert!(!dir.path().join("dolos.toml").exists());
}

fn repo_path(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(path)
}

/// The directories under `dir` that hold a `dolos.toml`.
fn config_dirs(dir: &Path) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.join("dolos.toml").is_file())
        .collect();
    dirs.sort();
    dirs
}

/// The files of `source`, copied into a fresh directory.
fn copy_files(source: &Path) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();

    for entry in std::fs::read_dir(source).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            std::fs::copy(&path, dir.path().join(path.file_name().unwrap())).unwrap();
        }
    }

    dir
}

/// `config check` on `dir/dolos.toml`, run from `dir`, which must pass and
/// create nothing.
fn assert_config_check_passes(dir: &Path, name: &str) {
    let path = dir.join("dolos.toml");
    let before = std::fs::read_dir(dir).unwrap().count();

    let output = run_dolos(
        dir,
        &["--config", path.to_str().unwrap(), "config", "check"],
    );
    assert!(
        output.status.success(),
        "{name}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    assert_eq!(
        std::fs::read_dir(dir).unwrap().count(),
        before,
        "{name}: check created a file"
    );
}

/// Every configuration the repository ships passes `config check`: each
/// example with the files beside it, each e2e scenario once its genesis is
/// written as the e2e harness writes it, and each `xtask` template.
#[test]
fn shipped_configurations_pass_config_check() {
    let examples = config_dirs(&repo_path("examples"));
    assert!(!examples.is_empty());

    for example in examples {
        let dir = copy_files(&example);
        assert_config_check_passes(dir.path(), &example.display().to_string());
    }

    let scenarios = config_dirs(&repo_path("tests/e2e/scenarios"));
    assert!(!scenarios.is_empty());

    for scenario in scenarios {
        let name = scenario.display().to_string();
        let dir = copy_files(&scenario);

        // A custom scenario runs on preview's genesis; a known network's is
        // built in.
        let config = std::fs::read_to_string(dir.path().join("dolos.toml")).unwrap();

        if config.contains("network = \"custom\"") {
            let output = run_dolos(
                dir.path(),
                &[
                    "config",
                    "write-genesis",
                    "--network",
                    "preview",
                    "--dir",
                    ".",
                    "--force",
                ],
            );
            assert!(
                output.status.success(),
                "{name}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        assert_config_check_passes(dir.path(), &name);
    }

    let mut templates: Vec<PathBuf> = std::fs::read_dir(repo_path("xtask/templates"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "toml"))
        .collect();
    templates.sort();
    assert!(!templates.is_empty());

    for template in templates {
        let dir = tempfile::tempdir().unwrap();
        std::fs::copy(&template, dir.path().join("dolos.toml")).unwrap();
        assert_config_check_passes(dir.path(), &template.display().to_string());
    }
}

/// The TOML blocks of a Markdown page, in order.
fn toml_blocks(page: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut lines = page.lines();

    while let Some(line) = lines.next() {
        if line.trim() == "```toml" {
            let block: Vec<&str> = lines.by_ref().take_while(|x| x.trim() != "```").collect();
            blocks.push(block.join("\n"));
        }
    }

    blocks
}

/// A block of the reference as a whole file: as written when it declares
/// `compatibility`, else over the least file the schema accepts, whose
/// `[chain]` it may replace.
fn as_config_file(block: &str) -> String {
    if block.contains("compatibility") {
        return block.to_string();
    }

    let mut file = String::from("compatibility = \"v2-beta.1\"\n\n");

    if !block.lines().any(|line| line.trim() == "[chain]") {
        file.push_str("[chain]\nprotocol = \"cardano\"\nnetwork = \"mainnet\"\n\n");
    }

    file.push_str(block);
    file.push('\n');
    file
}

/// Every TOML block in the schema reference loads and validates, and the
/// ordinary, full and ephemeral examples there are the fixtures' own.
#[test]
#[serial]
fn every_toml_block_in_the_schema_reference_parses() {
    let page = std::fs::read_to_string(repo_path("docs/content/configuration/schema.mdx")).unwrap();
    let blocks = toml_blocks(&page);
    assert!(!blocks.is_empty());

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");

    let configs: Vec<RootConfig> = blocks
        .iter()
        .map(|block| {
            std::fs::write(&path, as_config_file(block)).unwrap();
            load(Some(&path)).unwrap_or_else(|error| panic!("{error}:\n{block}"))
        })
        .collect();

    for name in ["ordinary.toml", "full.toml", "ephemeral.toml"] {
        let fixture = load(Some(&fixture(name))).unwrap();
        assert!(configs.contains(&fixture), "{name} is not on the page");
    }
}

/// `init` reads a custom network's genesis like any other command, so a
/// custom config whose genesis files are missing is refused and kept.
#[test]
fn init_refuses_a_custom_config_without_its_genesis() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    std::fs::copy(fixture("custom.toml"), &path).unwrap();
    let before = std::fs::read(&path).unwrap();

    let output = run_dolos(dir.path(), &["init", "--known-network", "preview"]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("loading genesis"), "{stderr}");
    assert!(stderr.contains("untouched"), "{stderr}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

/// Without a terminal, `init --known-network` writes the selected file and
/// nothing else: no store, no genesis, no prompt. It names the next step.
#[test]
#[serial]
fn init_without_a_terminal_writes_only_the_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");

    let output = run_dolos(
        dir.path(),
        &[
            "--config",
            path.to_str().unwrap(),
            "init",
            "--known-network",
            "preview",
        ],
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");

    assert_eq!(entries(dir.path()), ["node.toml"]);
    assert_eq!(
        load(Some(&path)).unwrap().chain,
        ChainConfig::known("preview")
    );

    let bootstrap = format!("dolos --config {} bootstrap", path.display());
    assert!(stdout.contains(&bootstrap), "{stdout}");
    assert!(!stderr.contains("Which network"), "{stderr}");
}

/// An unattended re-run keeps the file's history window unless
/// `--max-chain-history` replaces it.
#[test]
#[serial]
fn init_without_a_terminal_keeps_the_history_window() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    let init = ["init", "--known-network", "preview"];

    let output = run_dolos(
        dir.path(),
        &[&init[..], &["--max-chain-history", "86400"]].concat(),
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let day = HistoryConfig::rolling(HistoryWindow::slots(86_400));
    assert_eq!(load(Some(&path)).unwrap().history, day);

    let output = run_dolos(dir.path(), &init);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(load(Some(&path)).unwrap().history, day);

    let output = run_dolos(
        dir.path(),
        &[&init[..], &["--max-chain-history", "3600"]].concat(),
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        load(Some(&path)).unwrap().history,
        HistoryConfig::rolling(HistoryWindow::slots(3_600))
    );
}

/// Without a terminal and without `--known-network`, `init` is a usage error
/// naming the flags, and writes nothing.
#[test]
fn init_without_a_terminal_needs_a_network() {
    let dir = tempfile::tempdir().unwrap();

    let output = run_dolos(dir.path(), &["init"]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("--known-network"), "{stderr}");
    assert_eq!(entries(dir.path()), Vec::<String>::new());
}

/// `init --config` checks the file it names: an alpha.0 file there is
/// reported and kept, and no `./dolos.toml` appears.
#[test]
fn init_refuses_an_older_file_at_the_selected_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.toml");
    std::fs::copy(fixture("legacy/v2.0.0-alpha.0-sync-mainnet.toml"), &path).unwrap();
    let before = std::fs::read(&path).unwrap();

    let output = run_dolos(
        dir.path(),
        &[
            "--config",
            path.to_str().unwrap(),
            "init",
            "--known-network",
            "preview",
        ],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains(MIGRATION_GUIDE_URL), "{stderr}");
    assert!(stderr.contains("untouched"), "{stderr}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(!dir.path().join("dolos.toml").exists());
}

/// `run` with `variables` set, and unset again whatever it returns.
fn with_env<T>(variables: &[(&str, &std::ffi::OsStr)], run: impl FnOnce() -> T) -> T {
    for (name, value) in variables {
        std::env::set_var(name, value);
    }

    let result = run();

    for (name, _) in variables {
        std::env::remove_var(name);
    }

    result
}

/// `path` loaded with `variables` set.
fn load_with_env(
    path: &Path,
    variables: &[(&str, &std::ffi::OsStr)],
) -> Result<RootConfig, ConfigError> {
    with_env(variables, || load(Some(path)))
}

fn variables(
    pairs: &[(&'static str, &'static str)],
) -> Vec<(&'static str, &'static std::ffi::OsStr)> {
    pairs
        .iter()
        .map(|(name, value)| (*name, std::ffi::OsStr::new(*value)))
        .collect()
}

/// The overrides a process started without them would not read, by name,
/// for a warning that reads the same each time.
#[test]
#[serial]
fn override_variables_are_listed_in_order() {
    let names = [
        "DOLOS_UPSTREAM__PEER_ADDRESS",
        "DOLOS_STORAGE__PATH",
        "DOLOS_SERVE__MINIBF__LISTEN_ADDRESS",
        "DOLOS_CHAIN__NETWORK",
        "DOLOS_SYNC__PULL_BATCH_SIZE",
        "DOLOS_LOGGING__MAX_LEVEL",
        "DOLOS_MEMPOOL__PATH",
    ];
    let mut set: Vec<_> = names
        .iter()
        .map(|name| (*name, std::ffi::OsStr::new("x")))
        .collect();
    // Not an override: it names no key within a table.
    set.push(("DOLOS_MITHRIL_AGGREGATOR", std::ffi::OsStr::new("x")));

    let listed = with_env(&set, override_variables).unwrap();

    let mut sorted = names.to_vec();
    sorted.sort();
    assert_eq!(listed, sorted);
}

/// Every overridden key is one `full.toml` sets, so the file losing shows.
#[test]
#[serial]
fn nested_environment_variables_override_the_file() {
    let overrides = [
        ("DOLOS_UPSTREAM__PEER_ADDRESS", "relay.example:3001"),
        ("DOLOS_SERVE__MINIBF__LISTEN_ADDRESS", "127.0.0.1:4000"),
        ("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "8"),
        ("DOLOS_SERVE__MAX_CONCURRENT_HEAVY_SCANS", "2"),
        ("DOLOS_SERVE__HEAVY_SCAN_QUEUE_SECONDS", "0"),
        ("DOLOS_SERVE__MINIBF__REQUEST_TIMEOUT_SECONDS", "30"),
        ("DOLOS_MITHRIL_AGGREGATOR", "https://aggregator.example"),
        ("DOLOS_COMPATIBILITY", "v2-alpha.0"),
    ]
    .map(|(name, value)| (name, std::ffi::OsStr::new(value)));

    let config = load_with_env(&fixture("full.toml"), &overrides).unwrap();

    assert_eq!(
        config.upstream,
        Some(UpstreamConfig::peer("relay.example:3001"))
    );
    assert_eq!(
        config.serve.minibf.as_ref().unwrap().listen_address,
        "127.0.0.1:4000".parse().unwrap()
    );
    assert_eq!(config.serve.max_concurrent_queries, 8);
    assert_eq!(config.serve.max_concurrent_heavy_scans, 2);
    assert_eq!(config.serve.heavy_scan_queue_seconds, 0);
    assert_eq!(
        config.serve.minibf.as_ref().unwrap().request_timeout(),
        Duration::from_secs(30)
    );

    let limiter = config.serve.query_limiter();
    assert_eq!(limiter.cap(), 8);
    assert_eq!(limiter.heavy_limit(), 2);
    assert_eq!(limiter.heavy_queue(), Duration::ZERO);
    assert_eq!(config.compatibility().as_str(), "v2-beta.6");
}

#[test]
#[serial]
fn an_error_an_override_causes_names_the_override() {
    let typo = [(
        "DOLOS_SERVE__MINIBF__LISTEN_ADRESS",
        std::ffi::OsStr::new("127.0.0.1:4000"),
    )];

    let error = load_with_env(&fixture("full.toml"), &typo).unwrap_err();

    assert!(matches!(error, ConfigError::Environment { .. }), "{error}");
    let message = error.to_string();
    assert!(
        message.contains("DOLOS_SERVE__MINIBF__LISTEN_ADRESS"),
        "{message}"
    );
    assert!(
        message.contains("unknown field `listen_adress`"),
        "{message}"
    );

    let error = load_with_env(
        &fixture("full.toml"),
        &[(
            "DOLOS_SERVE__MAX_CONCURRENT_QUERIES",
            std::ffi::OsStr::new("0"),
        )],
    )
    .unwrap_err();

    assert!(matches!(error, ConfigError::Environment { .. }), "{error}");
    let message = error.to_string();
    assert!(
        message.contains("DOLOS_SERVE__MAX_CONCURRENT_QUERIES"),
        "{message}"
    );
    assert!(message.contains("between 1 and 64, found 0"), "{message}");
}

/// With the file refused on its own, its error is reported, never one about
/// the override's key. The merged tables come in no fixed order, so a
/// regression shows only on some loads.
#[test]
#[serial]
fn a_refused_file_is_reported_over_a_refused_override() {
    let typo = [(
        "DOLOS_SERVE__MINIBF__LISTEN_ADRESS",
        std::ffi::OsStr::new("127.0.0.1:4000"),
    )];

    for _ in 0..32 {
        let error = load_with_env(&fixture("reject/unknown-field.toml"), &typo).unwrap_err();

        assert!(matches!(error, ConfigError::Read { .. }), "{error}");
        let message = error.to_string();
        assert!(message.contains("unknown field `version`"), "{message}");
        assert!(!message.contains("listen_adress"), "{message}");
    }
}

/// Overrides can complete a file that is refused on its own. A wrong override
/// beside them is then named alone, never the file.
#[test]
#[serial]
fn an_override_the_file_needs_does_not_hide_a_wrong_one() {
    let dir = tempfile::tempdir().unwrap();
    let windowless = dir.path().join("dolos.toml");
    let config = std::fs::read_to_string(fixture("minimal.toml")).unwrap()
        + "\n[history]\nmode = \"rolling\"\nwindow = { unit = \"slot\" }\n";
    std::fs::write(&windowless, config).unwrap();

    // A rule the file breaks alone, and a key it lacks.
    for (path, completing, wrong, message) in [
        (
            fixture("reject/custom-without-upstream.toml"),
            &[("DOLOS_UPSTREAM__PEER_ADDRESS", "127.0.0.1:3001")][..],
            ("DOLOS_SERVE__MINIBF__LISTEN_ADRESS", "127.0.0.1:4000"),
            "listen_adress",
        ),
        (
            fixture("reject/rolling-without-window.toml"),
            &[
                ("DOLOS_HISTORY__WINDOW__UNIT", "slot"),
                ("DOLOS_HISTORY__WINDOW__VALUE", "100"),
            ][..],
            ("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "0"),
            "found 0",
        ),
        (
            windowless,
            &[("DOLOS_HISTORY__WINDOW__VALUE", "100")][..],
            ("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "0"),
            "found 0",
        ),
    ] {
        load_with_env(&path, &variables(completing)).unwrap();

        let error = load_with_env(&path, &variables(&[completing, &[wrong]].concat())).unwrap_err();

        assert!(
            matches!(&error, ConfigError::Environment { variables, .. } if *variables == [wrong.0]),
            "{}: {error}",
            path.display()
        );
        assert!(error.to_string().contains(message), "{error}");
    }
}

/// Two overrides that are each fine alone and clash together are both named.
#[test]
#[serial]
fn clashing_overrides_are_named_together() {
    let clash = [
        ("DOLOS_STORAGE__ARCHIVE__TYPE", "ephemeral"),
        ("DOLOS_STORAGE__ARCHIVE__PATH", "archive"),
    ];

    for single in &clash {
        load_with_env(&fixture("minimal.toml"), &variables(&[*single])).unwrap();
    }

    let error = load_with_env(&fixture("minimal.toml"), &variables(&clash)).unwrap_err();

    assert!(
        matches!(&error, ConfigError::Environment { variables, .. }
            if *variables == ["DOLOS_STORAGE__ARCHIVE__PATH", "DOLOS_STORAGE__ARCHIVE__TYPE"]),
        "{error}"
    );
    assert!(error.to_string().contains("an ephemeral store"), "{error}");
}

/// With no one variable to blame, the file is named only when the overrides
/// leave its own error standing.
#[test]
#[serial]
fn a_file_error_is_named_only_when_the_overrides_leave_it() {
    let error = load_with_env(
        &fixture("reject/custom-without-upstream.toml"),
        &variables(&[
            ("DOLOS_UPSTREAM__PEER_ADDRESS", "127.0.0.1:3001"),
            ("DOLOS_SERVE__MINIBF__LISTEN_ADRESS", "127.0.0.1:4000"),
            ("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "0"),
        ]),
    )
    .unwrap_err();
    assert!(
        matches!(&error, ConfigError::Environment { variables, .. } if variables.len() == 3),
        "{error}"
    );

    let error = load_with_env(
        &fixture("reject/rolling-without-window.toml"),
        &variables(&[("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "8")]),
    )
    .unwrap_err();
    assert!(
        matches!(&error, ConfigError::Invalid { message, .. } if message.contains("requires a `window`")),
        "{error}"
    );
}

/// A key the file lacks or has wrong is not put down to the file when an
/// override sets it, even with no one variable to blame.
#[test]
#[serial]
fn a_key_an_override_sets_is_not_put_down_to_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();
    let write = |name: &str, config: String| {
        let path = dir.path().join(name);
        std::fs::write(&path, config).unwrap();
        path
    };

    // As the binary checks it.
    let networkless = write(
        "networkless.toml",
        minimal.replace("network = \"preprod\"\n", ""),
    );
    let error = with_env(&variables(&[("DOLOS_CHAIN__NETWORK", "preveiw")]), || {
        load_checked(Some(&networkless), |config| {
            ResolvedNetwork::resolve(&config.chain)
                .map(|_| ())
                .map_err(|error| ConfigError::invalid(["chain.network"], error.to_string()))
        })
    })
    .unwrap_err();
    assert!(
        matches!(&error, ConfigError::Environment { variables, .. } if *variables == ["DOLOS_CHAIN__NETWORK"]),
        "{error}"
    );
    assert!(
        error.to_string().contains("unknown network `preveiw`"),
        "{error}"
    );

    let wrong = [
        ("DOLOS_SERVE__MINIBF__LISTEN_ADRESS", "127.0.0.1:4000"),
        ("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "0"),
    ];
    let read: fn(&ConfigError) -> bool = |error| matches!(error, ConfigError::Read { .. });
    let invalid: fn(&ConfigError) -> bool = |error| matches!(error, ConfigError::Invalid { .. });

    let intervalless = write(
        "intervalless.toml",
        std::fs::read_to_string(fixture("reject/custom-without-upstream.toml")).unwrap()
            + "\n[upstream]\ntype = \"emulator\"\n",
    );
    let interval = "DOLOS_UPSTREAM__BLOCK_PRODUCTION_INTERVAL";
    let fjall = ("DOLOS_STORAGE__STATE__TYPE", "fjall");

    // A missing key, a wrong value, and fields of one table that do not go
    // together, which the table's own setting reconciles.
    for (path, setting, alone) in [
        (
            write(
                "windowless.toml",
                minimal.clone() + "\n[history]\nmode = \"rolling\"\nwindow = { unit = \"slot\" }\n",
            ),
            ("DOLOS_HISTORY__WINDOW__VALUE", "100"),
            read,
        ),
        (
            write(
                "wrong-type.toml",
                minimal.clone() + "\n[sync]\npull_batch_size = \"lots\"\n",
            ),
            ("DOLOS_SYNC__PULL_BATCH_SIZE", "100"),
            read,
        ),
        (intervalless.clone(), (interval, "20"), invalid),
        (
            fixture("reject/ephemeral-store-with-a-path.toml"),
            fjall,
            invalid,
        ),
        (
            write(
                "ephemeral-with-a-preset.toml",
                minimal.clone()
                    + "\n[storage.state]\ntype = \"ephemeral\"\npreset = \"standard\"\n",
            ),
            fjall,
            invalid,
        ),
    ] {
        load_with_env(&path, &variables(&[setting])).unwrap();

        let error =
            load_with_env(&path, &variables(&[&wrong[..], &[setting]].concat())).unwrap_err();
        assert!(
            matches!(&error, ConfigError::Environment { variables, .. } if variables.len() == 3),
            "{}: {error}",
            path.display()
        );

        // Without the setting, the file's error stands.
        let error = load_with_env(&path, &variables(&wrong)).unwrap_err();
        assert!(alone(&error), "{}: {error}", path.display());
    }

    // The setting the file needs is named for its own wrong value.
    let error = load_with_env(&intervalless, &variables(&[(interval, "5s")])).unwrap_err();
    assert!(
        matches!(&error, ConfigError::Environment { variables, .. } if *variables == [interval]),
        "{error}"
    );
    assert!(error.to_string().contains("5s"), "{error}");
}

/// An override that supplies what the file lacks takes no blame for the
/// file's other errors. The merged tables come in no fixed order, so a
/// regression shows only on some loads.
#[test]
#[serial]
fn an_override_the_file_needs_leaves_it_its_own_errors() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, config: String| {
        let path = dir.path().join(name);
        std::fs::write(&path, config).unwrap();
        path
    };
    let networkless = std::fs::read_to_string(fixture("minimal.toml"))
        .unwrap()
        .replace("network = \"preprod\"\n", "");
    let custom = std::fs::read_to_string(fixture("reject/custom-without-upstream.toml")).unwrap();
    let network = ("DOLOS_CHAIN__NETWORK", "preview");
    let cap = "\n[serve]\nmax_concurrent_queries = 100\n";

    for (path, needed) in [
        (
            write("networkless.toml", networkless.clone() + cap),
            network,
        ),
        (
            write("peerless.toml", custom + cap),
            ("DOLOS_UPSTREAM__PEER_ADDRESS", "127.0.0.1:3001"),
        ),
    ] {
        for _ in 0..32 {
            let error = load_with_env(&path, &variables(&[needed])).unwrap_err();
            assert!(
                matches!(&error, ConfigError::Invalid { message, .. } if message.contains("found 100")),
                "{}: {error}",
                path.display()
            );
        }
    }

    for (name, extra, unknown) in [
        (
            "url.toml",
            "\n[serve.minibf]\nlisten_address = \"[::]:3000\"\nurl = \"x\"\n",
            "unknown field `url`",
        ),
        (
            "max-history.toml",
            "\n[sync]\nmax_history = 10\n",
            "unknown field `max_history`",
        ),
    ] {
        let path = write(name, networkless.clone() + extra);

        for _ in 0..32 {
            let error = load_with_env(&path, &variables(&[network])).unwrap_err();
            assert!(
                matches!(&error, ConfigError::Read { .. }),
                "{name}: {error}"
            );
            assert!(error.to_string().contains(unknown), "{name}: {error}");
        }
    }
}

/// A variable that repeats the file's text changes nothing, so the error the
/// file has stays the file's, and is reported as the file's.
#[test]
#[serial]
fn a_variable_repeating_the_file_is_not_named() {
    let error = load_with_env(
        &fixture("reject/custom-without-upstream.toml"),
        &variables(&[("DOLOS_CHAIN__NETWORK", "custom")]),
    )
    .unwrap_err();

    assert!(
        matches!(&error, ConfigError::Invalid { message, .. } if message.contains("has no default peer")),
        "{error}"
    );

    let dir = tempfile::tempdir().unwrap();
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();
    let lots = dir.path().join("lots.toml");
    std::fs::write(
        &lots,
        minimal.clone() + "\n[sync]\npull_batch_size = \"lots\"\n",
    )
    .unwrap();

    let error = load_with_env(
        &lots,
        &variables(&[("DOLOS_SYNC__PULL_BATCH_SIZE", "lots")]),
    )
    .unwrap_err();

    assert!(matches!(&error, ConfigError::Read { .. }), "{error}");
    let message = error.to_string();
    assert!(message.ends_with("lots.toml"), "{message}");
    assert!(!message.contains("environment"), "{message}");

    // A fraction in the file is not repeated by the whole number config
    // renders it as: this variable stands in for it, and is read.
    let fraction = dir.path().join("fraction.toml");
    std::fs::write(
        &fraction,
        minimal + "\n[serve]\nmax_concurrent_queries = 32.0\n",
    )
    .unwrap();
    let whole = ("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "32");

    load_with_env(&fraction, &variables(&[whole])).unwrap();

    let error = load_with_env(
        &fraction,
        &variables(&[whole, ("DOLOS_HISTORY__MODE", "rolling")]),
    )
    .unwrap_err();

    assert!(
        matches!(&error, ConfigError::Environment { variables, .. } if *variables == ["DOLOS_HISTORY__MODE"]),
        "{error}"
    );
}

/// A variable the file needs, wrong whatever the file holds, is named with
/// its own error, also where the file has nothing at its key or has the table
/// holding it. The merged tables come in no fixed order, so a regression
/// shows only on some loads.
#[test]
#[serial]
fn a_variable_wrong_on_its_own_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, config: String| {
        let path = dir.path().join(name);
        std::fs::write(&path, config).unwrap();
        path
    };
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();
    let upstreamless =
        std::fs::read_to_string(fixture("reject/custom-without-upstream.toml")).unwrap();
    let cardano_variables = [
        ("DOLOS_CHAIN__CARDANO__MAGIC", "42"),
        ("DOLOS_CHAIN__CARDANO__IS_TESTNET", "true"),
        ("DOLOS_CHAIN__CARDANO__GENESIS__BYRON_PATH", "byron.json"),
        ("DOLOS_CHAIN__CARDANO__GENESIS__SHELLY_PATH", "shelley.json"),
        ("DOLOS_CHAIN__CARDANO__GENESIS__ALONZO_PATH", "alonzo.json"),
        ("DOLOS_CHAIN__CARDANO__GENESIS__CONWAY_PATH", "conway.json"),
    ];

    for (path, set, wrong, message) in [
        (
            fixture("reject/custom-without-upstream.toml"),
            &[("DOLOS_UPSTREAM__PEER_ADRESS", "127.0.0.1:3001")][..],
            "DOLOS_UPSTREAM__PEER_ADRESS",
            "unknown field `peer_adress`",
        ),
        (
            write(
                "typed-upstream.toml",
                upstreamless.clone() + "\n[upstream]\ntype = \"peer\"\n",
            ),
            &[("DOLOS_UPSTREAM__PEER_ADRESS", "127.0.0.1:3001")][..],
            "DOLOS_UPSTREAM__PEER_ADRESS",
            "unknown field `peer_adress`",
        ),
        (
            write(
                "chainless.toml",
                "compatibility = \"v2-beta.1\"\n".to_string(),
            ),
            &[("DOLOS_CHAIN__NETWROK", "preview")][..],
            "DOLOS_CHAIN__NETWROK",
            "unknown field `netwrok`",
        ),
        (
            write(
                "networkless.toml",
                minimal.replace("network = \"preprod\"\n", ""),
            ),
            &[("DOLOS_CHAIN__NETWORK__NAME", "preview")][..],
            "DOLOS_CHAIN__NETWORK__NAME",
            "invalid type: map",
        ),
        (
            fixture("reject/custom-without-cardano.toml"),
            &cardano_variables[..],
            "DOLOS_CHAIN__CARDANO__GENESIS__SHELLY_PATH",
            "unknown field `shelly_path`",
        ),
    ] {
        for _ in 0..20 {
            let error = load_with_env(&path, &variables(set)).unwrap_err();

            assert!(
                matches!(&error, ConfigError::Environment { variables, .. } if *variables == [wrong]),
                "{}: {error}",
                path.display()
            );
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}

/// A key nobody sets, in a table only the variables hold, is theirs to set.
#[test]
#[serial]
fn a_key_missing_from_a_table_only_variables_hold_is_theirs() {
    for (path, set, message) in [
        (
            fixture("reject/custom-without-cardano.toml"),
            ("DOLOS_CHAIN__CARDANO__MAGIC", "42"),
            "chain.cardano.is_testnet",
        ),
        (
            fixture("reject/custom-without-upstream.toml"),
            ("DOLOS_UPSTREAM__TYPE", "emulator"),
            "requires `block_production_interval`",
        ),
    ] {
        for _ in 0..20 {
            let error = load_with_env(&path, &variables(&[set])).unwrap_err();

            assert!(
                matches!(&error, ConfigError::Environment { variables, .. } if *variables == [set.0]),
                "{}: {error}",
                path.display()
            );
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}

/// A rule is put down to the variables only when they set every key it is
/// about. One the file sets, or nobody sets outside a table only they hold,
/// leaves it the file's, also when a variable the file needs comes with it.
#[test]
#[serial]
fn a_rule_with_a_key_the_file_holds_is_the_files() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, config: String| {
        let path = dir.path().join(name);
        std::fs::write(&path, config).unwrap();
        path
    };
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();
    let upstreamless =
        std::fs::read_to_string(fixture("reject/custom-without-upstream.toml")).unwrap();
    let peer = ("DOLOS_UPSTREAM__TYPE", "peer");

    for (path, set, message) in [
        (
            write(
                "empty-upstream.toml",
                upstreamless.clone() + "\n[upstream]\n",
            ),
            peer,
            "custom network",
        ),
        (
            write(
                "interval.toml",
                minimal + "\n[upstream]\nblock_production_interval = 20\n",
            ),
            peer,
            "belongs to `type = \"emulator\"`",
        ),
        (
            write(
                "networkless-custom.toml",
                upstreamless.replace("network = \"custom\"\n", ""),
            ),
            ("DOLOS_CHAIN__NETWORK", "custom"),
            "has no default peer",
        ),
    ] {
        for _ in 0..20 {
            let error = load_with_env(&path, &variables(&[set])).unwrap_err();

            assert!(
                matches!(&error, ConfigError::Invalid { message: found, .. } if found.contains(message)),
                "{}: {error}",
                path.display()
            );
        }
    }
}

/// config reads a subscript or a dot in a variable's name as part of its
/// key's path, so one could turn a table into a list. Such a name is refused;
/// `-`, which config takes as part of a key name, is not.
#[test]
#[serial]
fn an_override_name_is_a_key_name() {
    for name in ["DOLOS_SERVE__GRPC[0]", "DOLOS_SERVE__GRPC.LISTEN_ADDRESS"] {
        let error = load_with_env(
            &fixture("minimal.toml"),
            &[(name, std::ffi::OsStr::new("127.0.0.1:50051"))],
        )
        .unwrap_err();

        assert!(
            matches!(&error, ConfigError::MalformedOverride(found) if found == name),
            "{name}: {error}"
        );
    }

    let config = load_with_env(
        &fixture("minimal.toml"),
        &variables(&[(
            "DOLOS_STORAGE__CACHE__ADMISSION__DREP-OFFCHAIN-FAILURES",
            "5",
        )]),
    )
    .unwrap();

    assert_eq!(config.storage.cache.admission["drep-offchain-failures"], 5);
}

/// A variable that sets a table and one that sets a key in it would apply in
/// no fixed order, and on some loads the file's other keys in that table would
/// be lost. The pair is refused on every load.
#[test]
#[serial]
fn a_table_and_a_key_in_it_are_not_overridden_together() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    let config = std::fs::read_to_string(fixture("minimal.toml")).unwrap()
        + "\n[serve.grpc]\nlisten_address = \"[::]:50051\"\npermissive_cors = false\n";
    std::fs::write(&path, config).unwrap();

    let overlapping = variables(&[
        ("DOLOS_SERVE__GRPC", "off"),
        ("DOLOS_SERVE__GRPC__LISTEN_ADDRESS", "127.0.0.1:50052"),
    ]);

    for _ in 0..32 {
        let error = load_with_env(&path, &overlapping).unwrap_err();

        assert!(
            matches!(&error, ConfigError::OverlappingOverrides { table, key }
                if table == "DOLOS_SERVE__GRPC" && key == "DOLOS_SERVE__GRPC__LISTEN_ADDRESS"),
            "{error}"
        );
    }
}

/// `serve.grpc.tls_client_ca_root` is removed: TLS is terminated at a proxy.
/// A file that still sets it is refused, naming the field.
#[test]
#[serial]
fn a_grpc_tls_client_ca_root_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    let config = std::fs::read_to_string(fixture("minimal.toml")).unwrap()
        + "\n[serve.grpc]\nlisten_address = \"[::]:50051\"\ntls_client_ca_root = \"ca.pem\"\n";
    std::fs::write(&path, config).unwrap();

    let error = load_with_env(&path, &[]).unwrap_err();

    assert!(matches!(error, ConfigError::Read { .. }), "{error}");
    assert!(
        error
            .to_string()
            .contains("unknown field `tls_client_ca_root`"),
        "{error}"
    );
}

/// `[relay]` is removed. A file that still sets it is refused, naming the
/// section.
#[test]
#[serial]
fn a_relay_section_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    let config = std::fs::read_to_string(fixture("minimal.toml")).unwrap()
        + "\n[relay]\nlisten_address = \"[::]:30031\"\n";
    std::fs::write(&path, config).unwrap();

    let error = load_with_env(&path, &[]).unwrap_err();

    assert!(matches!(error, ConfigError::Read { .. }), "{error}");
    assert!(
        error.to_string().contains("unknown field `relay`"),
        "{error}"
    );
}

/// `DOLOS_RELAY__*` overrides are refused, naming the variable and unknown
/// section.
#[test]
#[serial]
fn a_relay_env_override_is_refused() {
    let error = load_with_env(
        &fixture("minimal.toml"),
        &[(
            "DOLOS_RELAY__LISTEN_ADDRESS",
            std::ffi::OsStr::new("[::]:30031"),
        )],
    )
    .unwrap_err();

    assert!(matches!(error, ConfigError::Environment { .. }), "{error}");
    let message = error.to_string();
    assert!(message.contains("DOLOS_RELAY__LISTEN_ADDRESS"), "{message}");
    assert!(message.contains("unknown field `relay`"), "{message}");
}

/// The environment is read in lowercase, so two variables that differ only in
/// case set one key. The later one wins, on every load.
#[cfg(unix)]
#[test]
#[serial]
fn of_two_variables_differing_in_case_the_later_wins() {
    let upper = ("DOLOS_STORAGE__PATH", std::ffi::OsStr::new("upper"));
    let lower = ("DOLOS_storage__path", std::ffi::OsStr::new("lower"));

    for (earlier, later) in [(upper, lower), (lower, upper)] {
        for _ in 0..32 {
            let config = load_with_env(&fixture("minimal.toml"), &[earlier, later]).unwrap();

            assert_eq!(config.storage.path, PathBuf::from(later.1));
        }
    }
}

/// The binary also refuses an unknown network and a bad log filter, and names
/// an override that brings either in.
#[test]
fn an_override_the_binary_refuses_is_named() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(fixture("full.toml"), dir.path().join("dolos.toml")).unwrap();

    for (name, value, message) in [
        ("DOLOS_CHAIN__NETWORK", "preveiw", "`preveiw`"),
        ("DOLOS_LOGGING__FILTER", "dolos=loud", "logging.filter"),
    ] {
        let output = run_dolos_with_env(dir.path(), &["data", "status"], &[(name, value)]);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success(), "{name}: {stderr}");
        assert!(stderr.contains(name), "{name}: {stderr}");
        assert!(stderr.contains(message), "{name}: {stderr}");
    }

    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        1,
        "only the config file is there"
    );
}

#[cfg(unix)]
#[test]
#[serial]
fn an_override_that_is_not_utf8_is_refused() {
    use std::os::unix::ffi::OsStrExt as _;

    let value = std::ffi::OsStr::from_bytes(b"relay\xff.example:3001");

    let error = load_with_env(
        &fixture("full.toml"),
        &[("DOLOS_UPSTREAM__PEER_ADDRESS", value)],
    )
    .unwrap_err();

    assert!(
        matches!(&error, ConfigError::NonUnicodeOverride(name) if name == "DOLOS_UPSTREAM__PEER_ADDRESS"),
        "{error}"
    );
}

/// Keys an older file had, removed or renamed since, in each table that had
/// them.
#[test]
#[serial]
fn removed_and_renamed_keys_are_refused() {
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");

    for (table, lines, key) in [
        // `minimal.toml` ends inside `[chain]`.
        ("", "magic = 1", "magic"),
        ("[upstream]", "network_magic = 1", "network_magic"),
        ("[sync]", "max_history = 1000", "max_history"),
        ("[sync]", "max_rollback = 1000", "max_rollback"),
        ("[sync]", "sync_limit = \"until_tip\"", "sync_limit"),
        ("[sync.retry]", "backoff_unit_sec = 2", "backoff_unit_sec"),
        ("[storage]", "wal = {}", "wal"),
        ("[storage.state]", "backend = \"fjall\"", "backend"),
        ("[storage.archive]", "max_history = 1000", "max_history"),
        (
            "[storage.cache]",
            "memory_budget_bytes = 1",
            "memory_budget_bytes",
        ),
        ("[mempool]", "prune_height = 200", "prune_height"),
        (
            "[serve.minibf]",
            "listen_address = \"[::]:3000\"\nurl = \"https://api.example.com\"",
            "url",
        ),
        (
            "[serve.trp]",
            "listen_address = \"[::]:8164\"\nextra_fees = 1",
            "extra_fees",
        ),
        ("[logging]", "max_level = \"info\"", "max_level"),
        ("[logging]", "include_grpc = true", "include_grpc"),
        ("[telemetry]", "enabled = true", "enabled"),
        ("[submit]", "prune_height = 200", "submit"),
        ("[retries]", "max_retries = 20", "retries"),
    ] {
        std::fs::write(&path, format!("{minimal}\n{table}\n{lines}\n")).unwrap();

        let found = rejection(&path);

        assert!(
            found.contains(&format!("unknown field `{key}`")),
            "{table} {lines}: {found}"
        );
    }
}

/// `config check --format json` prints one JSON object on stdout, and only
/// that; a configuration it refuses exits 1 with nothing on stdout.
#[test]
fn config_check_prints_json_on_request() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(fixture("ordinary.toml"), dir.path().join("dolos.toml")).unwrap();

    let output = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(stdout.lines().count(), 1, "{stdout}");

    let checked: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let data: PathBuf = ["data"].iter().collect();

    assert_eq!(checked["valid"], "dolos.toml");
    assert_eq!(
        checked["network"],
        serde_json::json!({"name": "mainnet", "magic": 764824073, "testnet": false})
    );
    assert_eq!(checked["state"]["kind"], "fjall");
    assert_eq!(
        checked["state"]["path"],
        data.join("state").display().to_string()
    );
    assert_eq!(checked["mempool"], serde_json::Value::Null);

    let (dir, path) = beside_genesis("reject/cardano-on-a-known-network.toml", 42);
    let output = run_dolos(
        dir.path(),
        &[
            "--config",
            path.to_str().unwrap(),
            "config",
            "check",
            "--format",
            "json",
        ],
    );

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty(), "{:?}", output.stdout);
}

#[test]
#[serial]
fn bootstrap_accepts_each_valid_shape() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();

    for extra in [
        "\n[bootstrap]\n",
        "\n[bootstrap.stelae]\n",
        "\n[bootstrap.stelae]\nsource = \"oci://mirror.internal/cardano/preprod\"\npoint = \"epoch-12\"\ninsecure = true\nscratch_dir = \"/tmp/scratch\"\nskip_space_check = true\n\n[bootstrap.cache]\nonce = [\"totals\", \"assets\"]\nevery_start = [\"pool-offchain\", \"drep-offchain\", \"proposal-offchain\"]\n",
        "\n[bootstrap.stelae]\nsource = \"file:///srv/snapshots/preprod\"\n",
        "\n[history]\nmode = \"rolling\"\nwindow = { unit = \"slot\", value = 2592000 }\n\n[bootstrap.cache]\nevery_start = [\"pool-offchain\", \"drep-offchain\", \"proposal-offchain\"]\n",
        "\n[history]\nmode = \"none\"\n\n[bootstrap.cache]\nonce = [\"pool-offchain\"]\nevery_start = [\"drep-offchain\", \"proposal-offchain\"]\n",
        "\n[storage.cache]\nenabled = false\n\n[bootstrap.cache]\n",
    ] {
        std::fs::write(&path, format!("{minimal}{extra}")).unwrap();
        check(&path).unwrap_or_else(|e| panic!("rejected valid config:\n{extra}\nerror: {e}"));
    }

    let (dir, custom_path) = beside_genesis("custom.toml", 42);
    let custom = std::fs::read_to_string(&custom_path).unwrap();
    for source in ["oci://mirror.internal/cardano/custom", "file:///srv/custom"] {
        std::fs::write(
            &custom_path,
            format!("{custom}\n[bootstrap.stelae]\nsource = \"{source}\"\n"),
        )
        .unwrap();
        check(&custom_path).unwrap_or_else(|e| panic!("rejected custom {source}: {e}"));
    }
    drop(dir);
}

#[test]
#[serial]
fn bootstrap_refuses_removed_and_secret_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();

    for (section, key, value) in [
        ("[bootstrap.stelae]", "read_ahead", "32"),
        ("[bootstrap.stelae]", "user", "\"alice\""),
        ("[bootstrap.stelae]", "password", "\"secret\""),
        ("[bootstrap.stelae]", "token", "\"tok\""),
        (
            "[bootstrap.cache]",
            "source",
            "\"oci://mirror.internal/anchors\"",
        ),
        ("[bootstrap.cache]", "insecure", "true"),
        ("[bootstrap.cache]", "once_on_error", "\"warn\""),
        ("[bootstrap.cache]", "every_start_on_error", "\"fail\""),
    ] {
        std::fs::write(&path, format!("{minimal}\n{section}\n{key} = {value}\n")).unwrap();
        let found = rejection(&path);
        assert!(
            found.contains(&format!("unknown field `{key}`")),
            "{section}.{key}: {found}"
        );
    }
}

#[test]
fn config_check_refuses_invalid_oci_sources_and_attributes_env_overrides() {
    let dir = tempfile::tempdir().unwrap();
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();

    for bad in ["oci://ghcr.io/TxPipe/mainnet", "oci://notahost/repo"] {
        std::fs::write(
            dir.path().join("dolos.toml"),
            format!("{minimal}\n[bootstrap.stelae]\nsource = \"{bad}\"\n"),
        )
        .unwrap();
        let output = run_dolos(dir.path(), &["config", "check"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{bad}: {stderr}");
        assert!(
            stderr.contains("bootstrap.stelae.source"),
            "{bad}: {stderr}"
        );
    }

    std::fs::write(
        dir.path().join("dolos.toml"),
        format!("{minimal}\n[bootstrap.stelae]\n"),
    )
    .unwrap();
    for (var, value, key) in [
        (
            "DOLOS_BOOTSTRAP__STELAE__SOURCE",
            "oci://ghcr.io/TxPipe/mainnet",
            "bootstrap.stelae.source",
        ),
        (
            "DOLOS_BOOTSTRAP__STELAE__POINT",
            "epoch-bad",
            "bootstrap.stelae.point",
        ),
    ] {
        let output = run_dolos_with_env(dir.path(), &["config", "check"], &[(var, value)]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{var}: {stderr}");
        assert!(stderr.contains(var), "{var}: {stderr}");
        assert!(stderr.contains(key), "{var}: {stderr}");
    }
}

#[test]
fn config_check_prints_resolved_bootstrap() {
    // Known network with empty [bootstrap.stelae].
    let dir = tempfile::tempdir().unwrap();
    let minimal = std::fs::read_to_string(fixture("minimal.toml")).unwrap();
    std::fs::write(
        dir.path().join("dolos.toml"),
        format!("{minimal}\n[bootstrap.stelae]\n"),
    )
    .unwrap();

    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: oci://oci.stelae.store/cardano/preprod (point latest)",
            "bootstrap.anchors: oci://oci.stelae.store/cardano/preprod/anchors",
            "bootstrap.cache.once: none",
            "bootstrap.cache.every_start: none",
        ],
    );

    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(json_out.status.success());
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(
        checked["bootstrap"]["stelae"]["source"],
        "oci://oci.stelae.store/cardano/preprod"
    );
    assert_eq!(
        checked["bootstrap"]["anchors"]["source"],
        "oci://oci.stelae.store/cardano/preprod/anchors"
    );
    assert_eq!(checked["bootstrap"]["anchors"]["insecure"], false);

    // Custom oci:// source with point, insecure, once and every_start.
    let (dir, custom_path) = beside_genesis("custom.toml", 42);
    let custom = std::fs::read_to_string(&custom_path).unwrap();
    std::fs::write(
        &custom_path,
        format!(
            "{custom}\n[bootstrap.stelae]\nsource = \"oci://mirror.internal/cardano/custom\"\npoint = \"epoch-540\"\ninsecure = true\nskip_space_check = true\n\n[bootstrap.cache]\nonce = [\"totals\", \"assets\"]\nevery_start = [\"pool-offchain\", \"drep-offchain\"]\n"
        ),
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: oci://mirror.internal/cardano/custom (point epoch-540, insecure, skip_space_check)",
            "bootstrap.anchors: oci://mirror.internal/cardano/custom/anchors (insecure)",
            "bootstrap.cache.once: totals, assets",
            "bootstrap.cache.every_start: pool-offchain, drep-offchain",
        ],
    );

    // file:// source on custom network.
    std::fs::write(
        &custom_path,
        format!("{custom}\n[bootstrap.stelae]\nsource = \"file:///srv/custom\"\n"),
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: file:///srv/custom (point latest)",
            &format!(
                "bootstrap.anchors: file://{}",
                Path::new("/srv/custom").join("anchors").display()
            ),
        ],
    );

    // [bootstrap.cache] only on custom network has no anchors source.
    std::fs::write(
        &custom_path,
        format!("{custom}\n[bootstrap.cache]\nevery_start = [\"pool-offchain\"]\n"),
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: none",
            "bootstrap.anchors: none",
            "bootstrap.cache.every_start: pool-offchain",
        ],
    );

    // [bootstrap.cache] only on known network uses the official anchors registry.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("dolos.toml"),
        format!("{minimal}\n[bootstrap.cache]\nevery_start = [\"drep-offchain\"]\n"),
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: none",
            "bootstrap.anchors: oci://oci.stelae.store/cardano/preprod/anchors",
            "bootstrap.cache.every_start: drep-offchain",
        ],
    );

    // examples/full/dolos.toml (history.mode = "rolling") with [bootstrap]
    // appended.
    let dir = tempfile::tempdir().unwrap();
    let full = std::fs::read_to_string(repo_path("examples/full/dolos.toml")).unwrap();
    std::fs::write(
        dir.path().join("dolos.toml"),
        format!(
            "{full}\n[bootstrap.stelae]\n\n[bootstrap.cache]\nevery_start = [\"pool-offchain\", \"drep-offchain\", \"proposal-offchain\"]\n"
        ),
    )
    .unwrap();
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: oci://oci.stelae.store/cardano/mainnet (point latest)",
            "bootstrap.anchors: oci://oci.stelae.store/cardano/mainnet/anchors",
            "bootstrap.cache.once: none",
            "bootstrap.cache.every_start: pool-offchain, drep-offchain, proposal-offchain",
        ],
    );
}

#[test]
#[serial]
fn init_mainnet_unattended_writes_bootstrap_stelae_for_config_check() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");

    let output = run_dolos(dir.path(), &["init", "--known-network", "mainnet"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("dolos bootstrap"), "{stdout}");
    assert!(stdout.contains("dolos daemon"), "{stdout}");

    let written = std::fs::read_to_string(&path).unwrap();
    assert!(written.contains("[bootstrap.stelae]"), "{written}");
    assert!(!written.contains("source ="), "{written}");
    assert!(!written.contains("point ="), "{written}");
    assert!(!written.contains("[bootstrap.cache]"), "{written}");

    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: oci://oci.stelae.store/cardano/mainnet (point latest)",
            "bootstrap.anchors: oci://oci.stelae.store/cardano/mainnet/anchors",
            "bootstrap.cache.once: none",
            "bootstrap.cache.every_start: none",
        ],
    );

    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(
        json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(
        checked["bootstrap"]["stelae"]["source"],
        "oci://oci.stelae.store/cardano/mainnet"
    );
    assert_eq!(checked["bootstrap"]["stelae"]["point"], "latest");
    assert_eq!(
        checked["bootstrap"]["anchors"]["source"],
        "oci://oci.stelae.store/cardano/mainnet/anchors"
    );
}

#[test]
#[serial]
fn init_snapshot_with_overrides_and_warms_passes_config_check() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_dolos(
        dir.path(),
        &[
            "init",
            "--known-network",
            "mainnet",
            "--snapshot-source",
            "oci://mirror.example/cardano/mainnet",
            "--snapshot-point",
            "epoch-500",
            "--warm-once",
            "totals,assets",
            "--warm-every-start",
            "pool-offchain",
        ],
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("dolos bootstrap"), "{stdout}");
    assert!(stdout.contains("dolos daemon"), "{stdout}");

    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(
        json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(
        checked["bootstrap"]["stelae"]["source"],
        "oci://mirror.example/cardano/mainnet"
    );
    assert_eq!(checked["bootstrap"]["stelae"]["point"], "epoch-500");
    assert_eq!(
        checked["bootstrap"]["anchors"]["source"],
        "oci://mirror.example/cardano/mainnet/anchors"
    );
    assert_eq!(
        checked["bootstrap"]["cache"]["once"],
        serde_json::json!(["totals", "assets"])
    );
    assert_eq!(
        checked["bootstrap"]["cache"]["every_start"],
        serde_json::json!(["pool-offchain"])
    );
}

#[test]
#[serial]
fn init_sync_sources_omit_stelae_and_pass_config_check() {
    for (source, expected_cmd) in [
        ("mithril", "dolos sync mithril"),
        ("immutabledb", "dolos sync immutabledb <PATH>"),
        ("upstream", "dolos sync upstream"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = run_dolos(
            dir.path(),
            &["init", "--known-network", "preview", "--bootstrap", source],
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{source}: {stdout}{stderr}");
        assert!(stdout.contains(expected_cmd), "{source}: {stdout}");
        assert!(stdout.contains("dolos daemon"), "{source}: {stdout}");

        let written = std::fs::read_to_string(dir.path().join("dolos.toml")).unwrap();
        assert!(!written.contains("[bootstrap"), "{source}: {written}");

        let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
        assert!(
            json_out.status.success(),
            "{source}: {}",
            String::from_utf8_lossy(&json_out.stderr)
        );
        let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
        assert!(checked["bootstrap"].is_null(), "{source}: {checked}");
    }

    let dir = tempfile::tempdir().unwrap();
    let output = run_dolos(
        dir.path(),
        &[
            "init",
            "--known-network",
            "preview",
            "--bootstrap",
            "upstream",
            "--warm-once",
            "pool-offchain",
        ],
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("dolos sync upstream"), "{stdout}");
    assert!(stdout.contains("dolos bootstrap"), "{stdout}");
    assert!(stdout.contains("dolos daemon"), "{stdout}");

    let written = std::fs::read_to_string(dir.path().join("dolos.toml")).unwrap();
    assert!(!written.contains("[bootstrap.stelae]"), "{written}");
    assert!(written.contains("[bootstrap.cache]"), "{written}");

    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(
        json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert!(checked["bootstrap"]["stelae"].is_null(), "{checked}");
    assert_eq!(
        checked["bootstrap"]["cache"]["once"],
        serde_json::json!(["pool-offchain"])
    );
}

#[test]
#[serial]
fn init_custom_network_unattended_defaults_and_snapshot_override() {
    let (dir, path) = beside_genesis("custom.toml", 42);

    let output = run_dolos(dir.path(), &["init"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(
        !std::fs::read_to_string(&path)
            .unwrap()
            .contains("[bootstrap"),
        "custom network defaults to no [bootstrap]"
    );
    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(
        json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert!(checked["bootstrap"].is_null(), "{checked}");

    let before = std::fs::read(&path).unwrap();
    let missing = run_dolos(dir.path(), &["init", "--bootstrap", "snapshot"]);
    assert!(!missing.status.success());
    assert_eq!(std::fs::read(&path).unwrap(), before);

    let with_source = run_dolos(
        dir.path(),
        &[
            "init",
            "--bootstrap",
            "snapshot",
            "--snapshot-source",
            "oci://registry.example/custom",
        ],
    );
    assert!(
        with_source.status.success(),
        "{}",
        String::from_utf8_lossy(&with_source.stderr)
    );
    assert_check_prints(
        dir.path(),
        &["config", "check"],
        &[
            "bootstrap.stelae: oci://registry.example/custom (point latest)",
            "bootstrap.anchors: oci://registry.example/custom/anchors",
        ],
    );
}

#[test]
#[serial]
fn init_refuses_contradictory_and_invalid_bootstrap_flags() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_dolos(
        dir.path(),
        &[
            "init",
            "--known-network",
            "preview",
            "--bootstrap",
            "mithril",
            "--snapshot-source",
            "oci://registry.example/x",
        ],
    );
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(entries(dir.path()), Vec::<String>::new());

    let output = run_dolos(
        dir.path(),
        &[
            "init",
            "--known-network",
            "preview",
            "--max-chain-history",
            "86400",
            "--warm-once",
            "totals",
        ],
    );
    assert!(!output.status.success());
    assert_eq!(entries(dir.path()), Vec::<String>::new());
}

#[test]
#[serial]
fn init_network_switch_resets_insecure_transport_and_keeps_local_policy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dolos.toml");

    let output = run_dolos(
        dir.path(),
        &[
            "init",
            "--known-network",
            "preview",
            "--snapshot-source",
            "oci://127.0.0.1:5000/preview",
            "--snapshot-point",
            "epoch-500",
            "--warm-once",
            "pool-offchain",
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let initial = std::fs::read_to_string(&path).unwrap();
    let marker = "[bootstrap.stelae]\n";
    assert!(initial.contains(marker), "{initial}");
    let updated = initial.replacen(
        marker,
        "[bootstrap.stelae]\ninsecure = true\nscratch_dir = \"staging\"\nskip_space_check = true\n",
        1,
    );
    std::fs::write(&path, updated).unwrap();

    // Same-network init keeps source, point, insecure transport, and local policy.
    let same = run_dolos(dir.path(), &["init", "--known-network", "preview"]);
    assert!(
        same.status.success(),
        "{}",
        String::from_utf8_lossy(&same.stderr)
    );

    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(
        json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(
        checked["bootstrap"]["stelae"]["source"],
        "oci://127.0.0.1:5000/preview"
    );
    assert_eq!(checked["bootstrap"]["stelae"]["point"], "epoch-500");
    assert_eq!(checked["bootstrap"]["stelae"]["insecure"], true);
    assert_eq!(checked["bootstrap"]["stelae"]["scratch_dir"], "staging");
    assert_eq!(checked["bootstrap"]["stelae"]["skip_space_check"], true);
    assert_eq!(checked["bootstrap"]["anchors"]["insecure"], true);
    assert_eq!(
        checked["bootstrap"]["cache"]["once"],
        serde_json::json!(["pool-offchain"])
    );

    // Switching networks resets source, point, and insecure transport while
    // preserving local staging, space-check, and cache policy.
    let switched = run_dolos(dir.path(), &["init", "--known-network", "mainnet"]);
    assert!(
        switched.status.success(),
        "{}",
        String::from_utf8_lossy(&switched.stderr)
    );

    let written = std::fs::read_to_string(&path).unwrap();
    assert!(written.contains("[bootstrap.stelae]"), "{written}");
    assert!(written.contains("scratch_dir = \"staging\""), "{written}");
    assert!(written.contains("skip_space_check = true"), "{written}");
    assert!(written.contains("[bootstrap.cache]"), "{written}");
    for absent in ["insecure =", "source =", "point ="] {
        assert!(!written.contains(absent), "{absent} in {written}");
    }

    let json_out = run_dolos(dir.path(), &["config", "check", "--format", "json"]);
    assert!(
        json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let checked: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(
        checked["bootstrap"]["stelae"]["source"],
        "oci://oci.stelae.store/cardano/mainnet"
    );
    assert_eq!(checked["bootstrap"]["stelae"]["point"], "latest");
    assert_eq!(checked["bootstrap"]["stelae"]["insecure"], false);
    assert_eq!(checked["bootstrap"]["stelae"]["scratch_dir"], "staging");
    assert_eq!(checked["bootstrap"]["stelae"]["skip_space_check"], true);
    assert_eq!(
        checked["bootstrap"]["anchors"]["source"],
        "oci://oci.stelae.store/cardano/mainnet/anchors"
    );
    assert_eq!(checked["bootstrap"]["anchors"]["insecure"], false);
    assert_eq!(
        checked["bootstrap"]["cache"]["once"],
        serde_json::json!(["pool-offchain"])
    );
}
