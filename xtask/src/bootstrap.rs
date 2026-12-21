//! bootstrap-mithril-local command implementation.
//!
//! Bootstraps a Dolos instance from a pre-downloaded Mithril snapshot.

use std::ffi::OsStr;
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};
use clap::Args;
use dolos::storage::Removal;
use dolos_core::config::RootConfig;
use pallas::interop::hardano::storage::immutable;
use pallas::network::miniprotocols::Point;
use xshell::Shell;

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
pub fn run(_sh: &Shell, args: &BootstrapArgs) -> Result<()> {
    let repo_root = std::env::current_dir().context("detecting repo root")?;
    run_with(&repo_root, args, |dolos_args| {
        let ok = dolos_command(&repo_root, "cargo")
            .args(["run", "--release", "--bin", "dolos", "--"])
            .args(dolos_args)
            .status()?
            .success();
        anyhow::ensure!(ok, "dolos command failed");
        Ok(())
    })
}

/// Child command with `DOLOS_*` overrides removed so `data reset` stays scoped.
fn dolos_command(repo_root: &Path, program: impl AsRef<OsStr>) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(repo_root);
    for (k, _) in std::env::vars_os() {
        let b = k.as_encoded_bytes();
        if b.len() >= 6 && b[..6].eq_ignore_ascii_case(b"DOLOS_") {
            cmd.env_remove(k);
        }
    }
    cmd
}

/// Validate stop epoch, ImmutableDB source, placement, and idle store locks.
fn preflight(cfg: &RootConfig, snap: &Path, stop: u64, resume: bool) -> Result<PathBuf> {
    if stop == 0 {
        bail!("--stop-epoch 0 is already behind the replay");
    }
    let resolved = dolos::storage::resolve_parent_dirs(snap)?;
    let imm = resolved.join("immutable");
    if !imm.is_dir() {
        bail!("{} holds no `immutable` directory", resolved.display());
    }
    let root = &cfg.storage.path;
    for dir in [&resolved, &imm] {
        let real = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
        for p in [dir, &real] {
            if Removal::of_readable(p)?.takes(root)? || Removal::of_readable(root)?.takes(p)? {
                bail!("snapshot {} overlaps storage", resolved.display());
            }
        }
    }
    let err = |e: &dyn std::fmt::Display| anyhow::anyhow!("{e}");
    if immutable::get_tip(&imm).map_err(|e| err(&e))?.is_none() {
        bail!("ImmutableDB at {} holds no blocks", imm.display());
    }
    if !resume {
        let mut it = immutable::read_blocks_from_point(&imm, Point::Origin)
            .map_err(|e| err(&e))
            .with_context(|| format!("{} does not start at the chain's origin", imm.display()))?;
        if it.next().transpose().map_err(|e| err(&e))?.is_none() {
            bail!("{} holds no blocks", imm.display());
        }
    }
    if root.exists() {
        let st = &cfg.storage;
        let mem = st.resolve(cfg.mempool.path.as_ref(), "mempool");
        let cache = st
            .resolve(st.cache.path.as_ref(), "cache")
            .join("cache.redb");
        let fjall = [st.state_path(), st.archive_path().map(|p| p.join("index"))]
            .into_iter()
            .flatten()
            .find(|db| dolos_fjall::view::lock_out(db).is_err());
        let redb = cfg.wal_path().into_iter().chain([mem, cache]).find(|p| {
            File::open(p).is_ok_and(|f| matches!(f.try_lock(), Err(TryLockError::WouldBlock)))
        });
        if let Some(p) = fjall.or(redb) {
            bail!("store at {} is in use by another process", p.display());
        }
    }
    Ok(resolved)
}

fn run_with(
    repo_root: &Path,
    args: &BootstrapArgs,
    mut run_dolos: impl FnMut(&[&OsStr]) -> Result<()>,
) -> Result<()> {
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
    let active_seed = (!args.skip_seed).then_some(seed_path.as_deref()).flatten();

    if data_dir.exists() && dir_has_entries(&data_dir)? && !args.force && active_seed.is_none() {
        bail!(
            "instance data already exists (use --force to overwrite): {}",
            data_dir.display()
        );
    }
    if let Some(seed) = active_seed.filter(|s| !s.exists()) {
        bail!("seed directory not found: {}", seed.display());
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

    let seeded = active_seed.is_some();
    let snapshot_dir = preflight(&config, &snapshot_dir, args.stop_epoch, seeded)?;

    std::fs::create_dir_all(&instance_dir)
        .with_context(|| format!("creating instance dir: {}", instance_dir.display()))?;

    let serialized = toml::to_string_pretty(&config).context("serializing config")?;
    std::fs::write(&config_path, serialized)
        .with_context(|| format!("writing config: {}", config_path.display()))?;

    // Only use seed if not skipped and configured
    if let Some(seed) = active_seed {
        println!("Copying seed data: {}", seed.display());
        copy_dir_recursive(seed, &data_dir)?;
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

    let (cfg, s) = (config_path.as_os_str(), OsStr::new);
    let ep = args.stop_epoch.to_string();
    if !seeded && args.force && data_dir.exists() {
        run_dolos(&[s("--config"), cfg, s("data"), s("reset"), s("--yes")])?;
    }
    let mut replay = vec![s("--config"), cfg, s("bootstrap")];
    replay.extend(args.verbose.then_some(s("--verbose")));
    replay.extend(["mithril", "--skip-download", "--skip-validation"].map(s));
    replay.extend(["--retain-snapshot", "--download-dir"].map(s));
    replay.extend([snapshot_dir.as_os_str(), s("--stop-epoch"), s(&ep)]);
    replay.extend(seeded.then_some(s("--continue")));
    run_dolos(&replay)?;

    println!("Bootstrap complete: {}", instance_dir.display());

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
    use std::ffi::OsString;

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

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

    struct EnvGuard(Vec<(String, Option<OsString>)>);

    impl EnvGuard {
        fn set(vars: &[(&str, PathBuf)]) -> Self {
            let mut prev = Vec::with_capacity(vars.len());
            for (k, v) in vars {
                prev.push(((*k).to_owned(), std::env::var_os(k)));
                std::env::set_var(k, v);
            }
            Self(prev)
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in self.0.drain(..) {
                match v {
                    Some(val) => std::env::set_var(&k, val),
                    None => std::env::remove_var(&k),
                }
            }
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

        // 6. Symlinked `immutable/` pointing into instance storage.
        #[cfg(unix)]
        {
            let sym = Fixture::new("./snapshots/preview");
            std::fs::create_dir_all(&sym.snapshot).unwrap();
            std::os::unix::fs::symlink(&sym.data_dir, sym.snapshot.join("immutable")).unwrap();
            let err = run_with(sym.root.path(), &sym.args(1), |cmd| {
                panic!("dolos must not run when immutable symlink overlaps storage: {cmd:?}")
            })
            .unwrap_err();
            assert!(err.to_string().contains("overlaps storage"), "{err}");
            sym.assert_dataset_preserved();
        }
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

        // Held WAL store (exclusive writer and shared read-only holder).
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

        let ro_wal = File::open(fixture.config.wal_path().unwrap()).unwrap();
        ro_wal.try_lock_shared().unwrap();
        let err = run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            panic!("dolos must not run while WAL has a shared reader: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("in use by another process"),
            "{err}"
        );
        drop(ro_wal);
        fixture.assert_dataset_preserved();

        // Held mempool file even when `mempool.persistent` is false in template.
        let mempool_path = fixture.data_dir.join("mempool");
        let held_mempool = File::create(&mempool_path).unwrap();
        held_mempool.try_lock().unwrap();
        let err = run_with(fixture.root.path(), &fixture.args(1), |cmd| {
            panic!("dolos must not run while mempool is held: {cmd:?}")
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("in use by another process"),
            "{err}"
        );
        drop(held_mempool);
        std::fs::remove_file(&mempool_path).unwrap();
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

        let expected_config = std::fs::canonicalize(fixture.instance_dir.join("dolos.toml"))
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let expected_snapshot = std::fs::canonicalize(&fixture.snapshot)
            .unwrap()
            .to_string_lossy()
            .into_owned();

        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0][0], "--config");
        assert_eq!(
            std::fs::canonicalize(&calls[0][1])
                .unwrap()
                .to_string_lossy(),
            expected_config
        );
        assert_eq!(&calls[0][2..], ["data", "reset", "--yes"]);

        assert_eq!(calls[1][0], "--config");
        assert_eq!(
            std::fs::canonicalize(&calls[1][1])
                .unwrap()
                .to_string_lossy(),
            expected_config
        );
        assert_eq!(
            &calls[1][2..8],
            [
                "bootstrap",
                "mithril",
                "--skip-download",
                "--skip-validation",
                "--retain-snapshot",
                "--download-dir",
            ]
        );
        assert_eq!(
            std::fs::canonicalize(&calls[1][8])
                .unwrap()
                .to_string_lossy(),
            expected_snapshot
        );
        assert_eq!(&calls[1][9..], ["--stop-epoch", "1"]);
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

    #[test]
    fn ambient_dolos_overrides_cannot_redirect_child_reset_or_replay() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let fixture = Fixture::new("./snapshots/preview");
        fixture.write_valid_snapshot();

        let innocent = tempfile::tempdir().unwrap();
        let innocent_root = innocent.path().join("other-root");
        let innocent_state = innocent.path().join("other-state");
        let innocent_archive = innocent.path().join("other-archive");
        let innocent_blocks = innocent.path().join("other-blocks");
        let innocent_wal = innocent.path().join("other-wal");
        let innocent_cache = innocent.path().join("other-cache");
        let innocent_mempool = innocent.path().join("other-mempool");

        let overrides = [
            ("DOLOS_STORAGE__PATH", innocent_root.clone()),
            ("DOLOS_STORAGE__STATE__PATH", innocent_state.clone()),
            ("DOLOS_STORAGE__ARCHIVE__PATH", innocent_archive.clone()),
            (
                "DOLOS_STORAGE__ARCHIVE__BLOCKS_PATH",
                innocent_blocks.clone(),
            ),
            ("DOLOS_SYNC__WAL_PATH", innocent_wal.clone()),
            ("DOLOS_STORAGE__CACHE__PATH", innocent_cache.clone()),
            ("DOLOS_MEMPOOL__PATH", innocent_mempool.clone()),
        ];

        // Non-ASCII env key whose byte 6 is not a UTF-8 char boundary must not panic.
        let _utf8 = EnvGuard::set(&[("a€€", innocent_root.clone())]);

        // 1. Root override alone, then all per-store overrides together.
        for slice in [&overrides[..1], &overrides[1..], &overrides[..]] {
            let _env = EnvGuard::set(slice);

            let cmd = dolos_command(fixture.root.path(), "cargo");
            let removed: std::collections::HashSet<String> = cmd
                .get_envs()
                .filter(|(_, v)| v.is_none())
                .map(|(k, _)| k.to_string_lossy().into_owned())
                .collect();
            for (name, _) in slice {
                assert!(
                    removed.contains(*name),
                    "dolos_command did not scrub {name}: {removed:?}"
                );
            }

            // Spawn a real child process through `dolos_command` and verify
            // `dolos_core::config::load` resolves every store path to the
            // intended instance rather than any innocent override path.
            let mut probe = dolos_command(fixture.root.path(), std::env::current_exe().unwrap());
            probe
                .args([
                    "--exact",
                    "bootstrap::tests::env_probe_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env(
                    "XTASK_ENV_PROBE_CONFIG",
                    fixture.instance_dir.join("dolos.toml"),
                )
                .env("XTASK_ENV_PROBE_DATA", &fixture.data_dir);
            let output = probe.output().unwrap();
            assert!(
                output.status.success(),
                "child probe failed:\nstdout: {}\nstderr: {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    #[ignore = "helper child process invoked by ambient_dolos_overrides_cannot_redirect_child_reset_or_replay"]
    fn env_probe_child() {
        let Some(config_path) = std::env::var_os("XTASK_ENV_PROBE_CONFIG") else {
            return;
        };
        let expected_data = PathBuf::from(std::env::var_os("XTASK_ENV_PROBE_DATA").unwrap());
        assert!(
            dolos_core::config::override_variables().unwrap().is_empty(),
            "ambient DOLOS_ overrides leaked into child"
        );
        let loaded = dolos_core::config::load(Some(Path::new(&config_path))).unwrap();
        assert_eq!(loaded.storage.path, expected_data);
        assert_eq!(
            loaded.storage.state_path(),
            Some(expected_data.join("state"))
        );
        assert_eq!(
            loaded.storage.archive_path(),
            Some(expected_data.join("archive"))
        );
        assert_eq!(loaded.wal_path(), Some(expected_data.join("wal")));
        assert_eq!(loaded.storage.blocks_path(), None);
        assert_eq!(
            loaded
                .storage
                .resolve(loaded.mempool.path.as_ref(), "mempool"),
            expected_data.join("mempool")
        );
        assert_eq!(
            loaded
                .storage
                .resolve(loaded.storage.cache.path.as_ref(), "cache"),
            expected_data.join("cache")
        );
    }
}
