//! bootstrap-mithril-local command implementation.
//!
//! Bootstraps a Dolos instance from a pre-downloaded Mithril snapshot.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Args;
use dolos::storage::Removal;
use dolos_core::config::RootConfig;
use pallas::interop::hardano::storage::immutable;
use pallas::network::miniprotocols::Point;
use xshell::{cmd, Shell};

use crate::config::{load_xtask_config, Network};
use crate::util::{copy_dir_recursive, dir_has_entries, resolve_path};

/// Arguments for the bootstrap-mithril-local command.
#[derive(Debug, Args)]
pub struct BootstrapArgs {
    /// Target network
    #[arg(long, value_enum)]
    pub network: Network,

    /// Stop syncing at the beginning of this epoch
    #[arg(long)]
    pub stop_epoch: u64,

    /// Optional instance name; defaults to "test-{network}-{epoch}"
    #[arg(long)]
    pub name: Option<String>,

    /// Overwrite existing instance data
    #[arg(long, action)]
    pub force: bool,

    /// Enable verbose output
    #[arg(long, action)]
    pub verbose: bool,

    /// Skip using the seed and bootstrap from scratch
    #[arg(long, action)]
    pub skip_seed: bool,
}

/// Run the bootstrap-mithril-local command.
pub fn run(sh: &Shell, args: &BootstrapArgs) -> Result<()> {
    let repo_root = std::env::current_dir().context("detecting repo root")?;
    let sh = sh.clone();
    let _dir_guard = sh.push_dir(&repo_root);
    run_with(&repo_root, args, |dolos_args| {
        cmd!(sh, "cargo run --release --bin dolos -- {dolos_args...}")
            .run()
            .map_err(Into::into)
    })
}

fn run_with<F>(repo_root: &Path, args: &BootstrapArgs, mut run_dolos: F) -> Result<()>
where
    F: FnMut(&[OsString]) -> Result<()>,
{
    let xtask_config = load_xtask_config(repo_root)?;
    let instances_root = resolve_path(repo_root, &xtask_config.instances_root);

    let snapshot_dir = resolve_path(
        repo_root,
        xtask_config.snapshots.path_for_network(&args.network),
    );

    if !snapshot_dir.exists() {
        bail!("snapshot directory not found: {}", snapshot_dir.display());
    }

    let instance_name = args
        .name
        .clone()
        .unwrap_or_else(|| format!("test-{}-{}", args.network.as_str(), args.stop_epoch));

    let instance_dir = instances_root.join(&instance_name);
    let data_dir = instance_dir.join("data");
    let config_path = instance_dir.join("dolos.toml");

    let seed_path = xtask_config
        .seeds
        .path_for_network(&args.network)
        .map(|p| resolve_path(repo_root, p));
    let active_seed = if args.skip_seed {
        None
    } else {
        seed_path.as_deref()
    };
    let will_seed = active_seed.is_some();

    if data_dir.exists() && dir_has_entries(&data_dir)? && !args.force && !will_seed {
        bail!(
            "instance data already exists (use --force to overwrite): {}",
            data_dir.display()
        );
    }

    if let Some(seed) = active_seed {
        if !seed.exists() {
            bail!("seed directory not found: {}", seed.display());
        }
    }

    let template_path = repo_root
        .join("xtask")
        .join("templates")
        .join(format!("default-{}.toml", args.network.as_str()));

    let template = std::fs::read_to_string(&template_path)
        .with_context(|| format!("reading template file: {}", template_path.display()))?;

    let mut config: RootConfig = toml::from_str(&template)
        .with_context(|| format!("parsing template: {}", template_path.display()))?;

    config.storage.path = data_dir.clone();

    if let Some(ref mut ouroboros) = config.serve.ouroboros {
        ouroboros.listen_path = instance_dir.join("dolos.socket");
    }

    let snapshot_dir = validate_replay_inputs(&config, &snapshot_dir, args.stop_epoch, will_seed)?;
    if data_dir.exists() {
        check_stores_idle(&config)?;
    }

    std::fs::create_dir_all(&instance_dir)
        .with_context(|| format!("creating instance dir: {}", instance_dir.display()))?;

    let serialized = toml::to_string_pretty(&config).context("serializing config")?;
    std::fs::write(&config_path, serialized)
        .with_context(|| format!("writing config: {}", config_path.display()))?;

    // Only use seed if not skipped and configured
    let mut seeded = false;
    if let Some(seed) = active_seed {
        println!("Copying seed data: {}", seed.display());
        copy_dir_recursive(seed, &data_dir)?;
        seeded = true;
    } else if args.skip_seed {
        println!("Skipping seed (--skip-seed specified), bootstrapping from scratch");
    }

    println!("Bootstrapping instance: {}", instance_name);
    println!("  Config: {}", config_path.display());
    println!("  Snapshot: {}", snapshot_dir.display());
    if let Some(ref seed) = seed_path {
        if !args.skip_seed {
            println!("  Seed: {}", seed.display());
        } else {
            println!("  Seed: (skipped)");
        }
    }

    // A seeded instance resumes the replay from the seed's position; otherwise
    // `--force` clears managed stores through `dolos data reset --yes`.
    if !seeded && args.force && data_dir.exists() {
        run_dolos(&[
            "--config".into(),
            config_path.as_os_str().to_owned(),
            "data".into(),
            "reset".into(),
            "--yes".into(),
        ])?;
    }

    let mut dolos_args: Vec<OsString> = vec![
        "--config".into(),
        config_path.as_os_str().to_owned(),
        "bootstrap".into(),
    ];
    if args.verbose {
        dolos_args.push("--verbose".into());
    }
    dolos_args.extend([
        "mithril".into(),
        "--skip-download".into(),
        "--skip-validation".into(),
        "--retain-snapshot".into(),
        "--download-dir".into(),
        snapshot_dir.as_os_str().to_owned(),
        "--stop-epoch".into(),
        args.stop_epoch.to_string().into(),
    ]);
    if seeded {
        dolos_args.push("--continue".into());
    }

    run_dolos(&dolos_args)?;

    println!("Bootstrap complete: {}", instance_dir.display());

    Ok(())
}

/// Validate stop epoch and local ImmutableDB source before modifying instance
/// state or clearing existing data.
fn validate_replay_inputs(
    config: &RootConfig,
    snapshot_dir: &Path,
    stop_epoch: u64,
    resume: bool,
) -> Result<PathBuf> {
    if stop_epoch == 0 {
        bail!(
            "--stop-epoch 0 is already behind the replay: a stop fires on entering a later epoch"
        );
    }

    let resolved = dolos::storage::resolve_parent_dirs(snapshot_dir)
        .with_context(|| format!("resolving snapshot directory: {}", snapshot_dir.display()))?;
    let immutable = resolved.join("immutable");
    if !immutable.is_dir() {
        bail!(
            "{} holds no `immutable` directory, so it is no Cardano node database",
            resolved.display()
        );
    }

    check_snapshot_placement(config, &resolved, &immutable)?;

    let tip = immutable::get_tip(&immutable)
        .map_err(|err| anyhow::anyhow!("{err}"))
        .with_context(|| format!("reading ImmutableDB tip at {}", immutable.display()))?;
    if tip.is_none() {
        bail!(
            "the ImmutableDB at {} holds no blocks or fails to open",
            immutable.display()
        );
    }

    if !resume {
        let first = immutable::read_blocks_from_point(&immutable, Point::Origin)
            .map_err(|err| anyhow::anyhow!("{err}"))
            .with_context(|| {
                format!(
                    "the ImmutableDB at {} does not start at the chain's origin",
                    immutable.display()
                )
            })?
            .next();
        match first {
            Some(Ok(_)) => {}
            Some(Err(err)) => bail!(
                "reading the first block of ImmutableDB at {}: {err}",
                immutable.display()
            ),
            None => bail!("the ImmutableDB at {} holds no blocks", immutable.display()),
        }
    }

    Ok(resolved)
}

/// Refuse a snapshot directory that overlaps the instance's storage root or
/// managed stores.
fn check_snapshot_placement(config: &RootConfig, db: &Path, immutable: &Path) -> Result<()> {
    let mut stores: Vec<PathBuf> = [
        config.storage.state_path(),
        config.wal_path(),
        config.mempool_path(),
        config.storage.cache_path(),
    ]
    .into_iter()
    .flatten()
    .collect();
    if config.keeps_archive() {
        stores.extend(
            [config.storage.archive_path(), config.storage.blocks_path()]
                .into_iter()
                .flatten(),
        );
    }

    for dir in [db, immutable] {
        let real = std::fs::canonicalize(dir).ok();
        for name in std::iter::once(dir).chain(real.as_deref()) {
            let removal = Removal::of_readable(name)
                .with_context(|| format!("reading {}", name.display()))?;
            for store in std::iter::once(&config.storage.path).chain(&stores) {
                if removal.takes(store)? {
                    bail!(
                        "snapshot directory {} overlaps storage at {}",
                        dir.display(),
                        store.display()
                    );
                }
            }
        }
    }

    for store in &stores {
        let removal =
            Removal::of_readable(store).with_context(|| format!("reading {}", store.display()))?;
        for dir in [db, immutable] {
            if removal.takes(dir)? {
                bail!(
                    "snapshot directory {} lies inside store at {}",
                    dir.display(),
                    store.display()
                );
            }
        }
    }

    Ok(())
}

/// Refuse to reset or overwrite stores currently held open by another process.
fn check_stores_idle(config: &RootConfig) -> Result<()> {
    for db in [
        config.storage.state_path(),
        config.storage.archive_path().map(|path| path.join("index")),
    ]
    .into_iter()
    .flatten()
    {
        if let Err(err) = dolos_fjall::view::lock_out(&db) {
            bail!(
                "store at {} is in use by another process ({err}); stop it before replacing data",
                db.display()
            );
        }
    }

    let mut redb_files: Vec<PathBuf> = [
        config.wal_path(),
        Some(
            config
                .storage
                .resolve(config.mempool.path.as_ref(), "mempool"),
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    let cache_dir = config
        .storage
        .resolve(config.storage.cache.path.as_ref(), "cache");
    if let Ok(entries) = std::fs::read_dir(&cache_dir) {
        redb_files.extend(
            entries
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "redb")),
        );
    }

    for path in redb_files {
        if !path.is_file() {
            continue;
        }
        match std::fs::File::open(&path) {
            Ok(file) => match file.try_lock() {
                Ok(()) => {}
                Err(std::fs::TryLockError::WouldBlock) => bail!(
                    "store at {} is in use by another process; stop it before replacing data",
                    path.display()
                ),
                Err(std::fs::TryLockError::Error(err))
                    if err.kind() == std::io::ErrorKind::Unsupported => {}
                Err(err) => return Err(err).with_context(|| format!("locking {}", path.display())),
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err).with_context(|| format!("opening {}", path.display())),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolos::storage::{open_archive_store, open_data_stores, open_state_store, open_wal_store};
    use dolos_cardano::CardanoDelta;
    use dolos_core::{ChainPoint, StateStore as _, StateWriter as _, WalStore as _};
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

    struct Fixture {
        root: tempfile::TempDir,
        snapshot: PathBuf,
        instance_dir: PathBuf,
        data_dir: PathBuf,
        config: RootConfig,
    }

    impl Fixture {
        fn new(snapshot_rel: &str) -> Self {
            let root = tempfile::tempdir().unwrap();
            let templates = root.path().join("xtask").join("templates");
            std::fs::create_dir_all(&templates).unwrap();
            std::fs::write(templates.join("default-preview.toml"), TEMPLATE).unwrap();

            let xtask_toml = format!(
                r#"
instances_root = "./instances"

[snapshots]
mainnet = "./snapshots/mainnet"
preview = "{snapshot_rel}"
preprod = "./snapshots/preprod"
"#
            );
            std::fs::write(root.path().join("xtask.toml"), xtask_toml).unwrap();

            let snapshot = root.path().join(snapshot_rel);
            let instance_dir = root.path().join("instances").join("test-preview-1");
            let data_dir = instance_dir.join("data");
            std::fs::create_dir_all(&instance_dir).unwrap();

            let mut config: RootConfig = toml::from_str(TEMPLATE).unwrap();
            config.storage.path = data_dir.clone();
            std::fs::write(
                instance_dir.join("dolos.toml"),
                toml::to_string_pretty(&config).unwrap(),
            )
            .unwrap();

            let stores = open_data_stores::<CardanoDelta>(&config).unwrap();
            let writer = stores.state.start_writer().unwrap();
            writer
                .set_cursor(ChainPoint::Specific(42, [9u8; 32].into()))
                .unwrap();
            writer.commit().unwrap();
            stores
                .wal
                .reset_to(&ChainPoint::Specific(42, [9u8; 32].into()))
                .unwrap();
            drop(stores);
            std::fs::write(data_dir.join("keep.txt"), b"unmanaged").unwrap();

            Self {
                root,
                snapshot,
                instance_dir,
                data_dir,
                config,
            }
        }

        fn write_valid_snapshot(&self) {
            let immutable = self.snapshot.join("immutable");
            std::fs::create_dir_all(&immutable).unwrap();
            let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
                block_count: 4,
                slot: 0,
                start_block: 0,
                ..Default::default()
            });
            write_immutable_chunks(&immutable, &[&blocks[..2], &blocks[2..]]);
        }

        fn args(&self, stop_epoch: u64) -> BootstrapArgs {
            BootstrapArgs {
                network: Network::Preview,
                stop_epoch,
                name: Some("test-preview-1".to_owned()),
                force: true,
                verbose: false,
                skip_seed: true,
            }
        }

        fn assert_dataset_preserved(&self) {
            let state = open_state_store(&self.config).unwrap();
            assert_eq!(
                state.read_cursor().unwrap(),
                Some(ChainPoint::Specific(42, [9u8; 32].into()))
            );
            state.shutdown().unwrap();
            assert_eq!(
                std::fs::read(self.data_dir.join("keep.txt")).unwrap(),
                b"unmanaged"
            );
        }
    }

    #[test]
    fn bad_source_or_stop_epoch_refuses_without_clearing_existing_data() {
        // 1. Snapshot directory exists without `immutable/`.
        let missing_immutable = Fixture::new("./snapshots/preview");
        std::fs::create_dir_all(&missing_immutable.snapshot).unwrap();
        let err = run_with(
            missing_immutable.root.path(),
            &missing_immutable.args(1),
            |cmd| panic!("dolos must not run on bad source: {cmd:?}"),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("no `immutable` directory"),
            "{err}"
        );
        missing_immutable.assert_dataset_preserved();

        // 2. Empty `immutable/` directory.
        let empty_immutable = Fixture::new("./snapshots/preview");
        std::fs::create_dir_all(empty_immutable.snapshot.join("immutable")).unwrap();
        let err = run_with(
            empty_immutable.root.path(),
            &empty_immutable.args(1),
            |cmd| panic!("dolos must not run on empty immutable dir: {cmd:?}"),
        )
        .unwrap_err();
        assert!(err.to_string().contains("holds no blocks"), "{err}");
        empty_immutable.assert_dataset_preserved();

        // 3. ImmutableDB missing chunk 00000 (does not start at origin).
        let no_origin = Fixture::new("./snapshots/preview");
        no_origin.write_valid_snapshot();
        for ext in ["chunk", "primary", "secondary"] {
            std::fs::remove_file(
                no_origin
                    .snapshot
                    .join("immutable")
                    .join(format!("00000.{ext}")),
            )
            .unwrap();
        }
        let err = run_with(no_origin.root.path(), &no_origin.args(1), |cmd| {
            panic!("dolos must not run without origin: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("does not start at the chain's origin"),
            "{err}"
        );
        no_origin.assert_dataset_preserved();

        // 4. Invalid stop epoch (0) with a valid snapshot.
        let bad_epoch = Fixture::new("./snapshots/preview");
        bad_epoch.write_valid_snapshot();
        let err = run_with(bad_epoch.root.path(), &bad_epoch.args(0), |cmd| {
            panic!("dolos must not run for --stop-epoch 0: {cmd:?}")
        })
        .unwrap_err();
        assert!(err.to_string().contains("--stop-epoch 0"), "{err}");
        bad_epoch.assert_dataset_preserved();

        // 5. Snapshot directory overlapping instance data directory.
        let overlapping = Fixture::new("./instances/test-preview-1");
        overlapping.write_valid_snapshot();
        let err = run_with(overlapping.root.path(), &overlapping.args(1), |cmd| {
            panic!("dolos must not run when snapshot overlaps storage: {cmd:?}")
        })
        .unwrap_err();
        assert!(err.to_string().contains("overlaps storage"), "{err}");
        overlapping.assert_dataset_preserved();
    }

    #[test]
    fn active_store_is_refused_before_clearing_existing_data() {
        let fixture = Fixture::new("./snapshots/preview");
        fixture.write_valid_snapshot();

        // Held state store.
        let held_state = open_state_store(&fixture.config).unwrap();
        let err = run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            panic!("dolos must not run while state is held: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("in use by another process"),
            "{err}"
        );
        held_state.shutdown().unwrap();
        drop(held_state);
        fixture.assert_dataset_preserved();

        // Held archive store.
        let held_archive = open_archive_store(&fixture.config).unwrap();
        let err = run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            panic!("dolos must not run while archive is held: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("in use by another process"),
            "{err}"
        );
        drop(held_archive);
        fixture.assert_dataset_preserved();

        // Held WAL store.
        let held_wal = open_wal_store::<CardanoDelta>(&fixture.config).unwrap();
        let err = run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            panic!("dolos must not run while WAL is held: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("in use by another process"),
            "{err}"
        );
        drop(held_wal);
        fixture.assert_dataset_preserved();

        // Held read-only fjall view.
        let state_path = fixture.config.storage.state_path().unwrap();
        let held_view = dolos_fjall::view::View::of(&state_path, &state_path).unwrap();
        let err = run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            panic!("dolos must not run while a view holds state: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("in use by another process"),
            "{err}"
        );
        drop(held_view);
        fixture.assert_dataset_preserved();
    }

    #[test]
    fn force_delegates_reset_to_dolos_data_reset_without_retired_flags() {
        let fixture = Fixture::new("./snapshots/preview");
        fixture.write_valid_snapshot();

        let mut calls: Vec<Vec<String>> = Vec::new();
        run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            let argv: Vec<String> = cmd
                .iter()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect();
            if calls.is_empty() {
                // Dataset must still be intact until `dolos data reset --yes` runs.
                assert!(fixture.data_dir.join("state").is_dir());
                assert!(fixture.data_dir.join("wal").is_file());
            }
            calls.push(argv);
            Ok(())
        })
        .unwrap();

        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0][0], "--config");
        assert_eq!(
            std::fs::canonicalize(&calls[0][1]).unwrap(),
            std::fs::canonicalize(fixture.instance_dir.join("dolos.toml")).unwrap()
        );
        assert_eq!(&calls[0][2..], ["data", "reset", "--yes"]);
        assert!(calls[1].contains(&"bootstrap".to_owned()), "{calls:?}");
        assert!(calls[1].contains(&"mithril".to_owned()), "{calls:?}");
        assert!(!calls[1].contains(&"--force".to_owned()), "{calls:?}");
        assert!(
            !calls[1].contains(&"--skip-if-data".to_owned()),
            "{calls:?}"
        );

        // If `dolos data reset --yes` fails, bootstrap must not proceed.
        let mut reset_calls = 0;
        let err = run_with(fixture.root.path(), &fixture.args(1), |_| {
            reset_calls += 1;
            bail!("simulated reset refusal")
        })
        .unwrap_err();
        assert_eq!(reset_calls, 1);
        assert!(err.to_string().contains("simulated reset refusal"), "{err}");
    }
}
