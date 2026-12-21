use std::path::PathBuf;

use clap::{Parser, Subcommand};
use miette::{bail, Context, IntoDiagnostic};
use tracing::info;

use crate::feedback::Feedback;
use crate::registry::CredentialArgs;
use dolos::storage::WalState;
use dolos_cardano::networks::KnownNetwork;
use dolos_core::config::RootConfig;
use dolos_core::{seed_wal_from_state, WalSeed};

mod cache;
mod immutable;
mod immutabledb;
#[cfg(feature = "mithril")]
pub(crate) mod mithril;
mod stelae;

#[derive(Debug, Subcommand, Clone)]
pub enum Command {
    /// Download a Mithril-certified ImmutableDB and replay it
    #[cfg(feature = "mithril")]
    Mithril(mithril::Args),

    /// Replay the ImmutableDB of a local Cardano node database
    Immutabledb(immutabledb::Args),
}

impl Command {
    /// `--continue`, which each replay source takes.
    fn resumes(&self) -> bool {
        match self {
            #[cfg(feature = "mithril")]
            Command::Mithril(args) => args.replay.resume,
            Command::Immutabledb(args) => args.replay.resume,
        }
    }
}

#[derive(Debug, Parser, Default)]
pub struct Args {
    /// Enable verbose logging output
    #[arg(long, action, global = true)]
    verbose: bool,

    #[command(flatten)]
    credentials: CredentialArgs,

    #[command(subcommand)]
    command: Option<Command>,
}

enum Resolved<'a> {
    #[cfg(feature = "mithril")]
    Mithril(&'a mithril::Args, dolos_mithril::MithrilSource, PathBuf),
    Immutabledb(&'a immutabledb::Args, PathBuf),
}

fn resolve<'a>(config: &RootConfig, command: &'a Command) -> miette::Result<Resolved<'a>> {
    let resolved = match command {
        #[cfg(feature = "mithril")]
        Command::Mithril(args) => {
            let network = KnownNetwork::by_name(&config.chain.network);
            let (source, download_dir) = mithril::resolve(config, args, network)?;
            Resolved::Mithril(args, source, download_dir)
        }
        Command::Immutabledb(args) => {
            Resolved::Immutabledb(args, immutabledb::resolve(config, args)?)
        }
    };

    Ok(resolved)
}

fn dispatch(
    config: &RootConfig,
    resolved: Resolved<'_>,
    feedback: &Feedback,
) -> miette::Result<()> {
    match resolved {
        #[cfg(feature = "mithril")]
        Resolved::Mithril(args, source, download_dir) => {
            mithril::run(config, args, &source, &download_dir, feedback)
        }
        Resolved::Immutabledb(args, immutable) => {
            immutabledb::run(config, args, &immutable, feedback)
        }
    }
}

fn inspect_for_bootstrap(
    config: &RootConfig,
    reset: &str,
) -> miette::Result<dolos::storage::StorageState> {
    use dolos::prelude::Error;
    use dolos_core::{ArchiveError, StateError};

    dolos::storage::inspect_storage(config).map_err(|e| match e {
        Error::InUse { .. }
        | Error::Message(_)
        | Error::StateError(StateError::IncompatibleStore(_))
        | Error::ArchiveError(ArchiveError::IncompatibleStore(_)) => e.into(),
        other => miette::miette!(help = reset, "{other}"),
    })
}

fn check_existing_wal(
    config: &RootConfig,
    wal: &WalState,
    prefix: &str,
    cursor: &dolos_core::ChainPoint,
) -> miette::Result<String> {
    match wal {
        WalState::Empty => {
            seed_wal(config)?;
            Ok(format!("{prefix}, seeded WAL (node at {cursor})"))
        }
        WalState::Unreadable(r) => bail!(
            help = "fix the WAL or run `dolos data reset --yes`",
            "cannot read WAL at {}: {r}",
            config.wal_path().unwrap_or_default().display()
        ),
        _ => Ok(format!("{prefix} (node at {cursor})")),
    }
}

fn refuse_foreign_data(held: &[PathBuf], reset: &str) -> miette::Result<()> {
    if !held.is_empty() {
        let held = itertools::join(held.iter().map(|p| p.display()), ", ");
        bail!(
            help = reset,
            "storage holds data ({held}) that is neither a node nor a resumable restore"
        );
    }
    Ok(())
}

/// Converge storage to `[bootstrap]` from the stores' own state.
fn converge(config: &RootConfig, creds: &CredentialArgs, fb: &Feedback) -> miette::Result<()> {
    let Some(bootstrap) = &config.bootstrap else {
        bail!(
            help = "run `dolos init` or add `[bootstrap]` to `dolos.toml`",
            "no `[bootstrap]` section in configuration"
        );
    };

    let cache_cfg = bootstrap.cache.as_ref().filter(|c| !c.is_empty());
    if bootstrap.stelae.is_none() && cache_cfg.is_none() {
        println!(
            "bootstrap: nothing to do (no `[bootstrap.stelae]` or `[bootstrap.cache]` configured)"
        );
        return Ok(());
    }

    let reset = "clear storage with `dolos data reset --yes`, then run `dolos bootstrap`";
    let network = KnownNetwork::by_name(&config.chain.network);

    let store_summary = match &bootstrap.stelae {
        Some(stelae_cfg) => {
            let storage = inspect_for_bootstrap(config, reset)?;
            let resuming = stelae::unfinished(config, stelae_cfg, network, &storage)?;
            if resuming.is_none() {
                if let Some(cursor) = &storage.cursor {
                    check_existing_wal(config, &storage.wal, "skipped restore", cursor)?
                } else {
                    refuse_foreign_data(&storage.held, reset)?;
                    let inputs = stelae::resolve(config, stelae_cfg, creds, network, None)?;
                    let (seq, cursor) = stelae::run(config, stelae_cfg, inputs, fb)?;
                    seed_wal(config)?;
                    format!("restored snapshot (epoch-{seq}, cursor {cursor})")
                }
            } else {
                let inputs = stelae::resolve(config, stelae_cfg, creds, network, resuming)?;
                let (seq, cursor) = stelae::run(config, stelae_cfg, inputs, fb)?;
                seed_wal(config)?;
                format!("resumed snapshot restore (epoch-{seq}, cursor {cursor})")
            }
        }
        None => {
            crate::common::refuse_interrupted_restore(config)?;
            let storage = inspect_for_bootstrap(config, reset)?;
            if let Some(cursor) = &storage.cursor {
                check_existing_wal(config, &storage.wal, "no restore", cursor)?
            } else {
                refuse_foreign_data(&storage.held, reset)?;
                println!(
                    "bootstrap: nothing to do (empty store, no `[bootstrap.stelae]` configured)"
                );
                return Ok(());
            }
        }
    };

    let cache_summary = match cache_cfg {
        Some(cache_cfg) => Some(cache::run(config, bootstrap, cache_cfg, creds, network)?),
        None => None,
    };

    match cache_summary
        .as_ref()
        .and_then(cache::CacheSummary::format_clauses)
    {
        Some(cache_part) => println!("bootstrap: {store_summary}; {cache_part}"),
        None => println!("bootstrap: {store_summary}"),
    }

    Ok(())
}

/// Seed the WAL from the state cursor so that `find_intersect` works after
/// bootstrap.
///
/// The seed itself is [`dolos_core::seed_wal_from_state`], beside the bulk
/// import that leaves the gap; what is here is opening the two stores and
/// saying what happened.
fn seed_wal(config: &RootConfig) -> miette::Result<()> {
    let state = crate::common::open_state_store(config).context("opening state to seed WAL")?;
    let wal = crate::common::open_wal_store(config).context("opening WAL to seed it")?;
    let outcome = seed_wal_from_state(&state, &wal).into_diagnostic();
    let closed = state.shutdown().into_diagnostic();
    match outcome
        .and_then(|o| closed.map(|()| o))
        .context("seeding the WAL")?
    {
        WalSeed::NoCursor => info!("no state cursor after bootstrap, skipping WAL seed"),
        WalSeed::Seeded(cursor) => info!(%cursor, "seeded WAL from state cursor"),
    }

    Ok(())
}

fn setup_tracing(
    config: &RootConfig,
    verbose: bool,
) -> miette::Result<crate::common::TracingGuard> {
    if verbose {
        crate::common::setup_tracing(config)
    } else {
        crate::common::setup_tracing_warnings()?;
        Ok(crate::common::TracingGuard::default())
    }
}

pub fn run(config: &RootConfig, args: &Args, feedback: &Feedback) -> miette::Result<()> {
    let _tracing = setup_tracing(config, args.verbose)?;

    match &args.command {
        Some(command) => {
            crate::common::refuse_interrupted_restore(config)?;
            dolos::storage::inspect_for_replay(config, command.resumes()).into_diagnostic()?;
            let resolved = resolve(config, command)?;
            dispatch(config, resolved, feedback)
        }
        None => converge(config, &args.credentials, feedback),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(flags: &[&str]) -> Result<Args, clap::Error> {
        Args::try_parse_from(std::iter::once("bootstrap").chain(flags.iter().copied()))
    }

    #[test]
    fn continue_belongs_to_each_replay_source() {
        let sources = [
            #[cfg(feature = "mithril")]
            &["mithril", "--continue"][..],
            &["immutabledb", "--source", "db", "--continue"][..],
        ];

        for flags in sources {
            let command = parsed(flags).unwrap().command.unwrap();
            assert!(command.resumes(), "{flags:?}");
        }

        // A replay source's flag, not `bootstrap`'s.
        assert_eq!(parsed(&["--continue"]).unwrap_err().exit_code(), 2);
    }

    #[test]
    fn retired_flags_and_stelae_subcommand_are_usage_errors() {
        for flags in [
            &["--force"][..],
            &["--skip-if-data"][..],
            &["stelae"][..],
            &["stelae", "--continue"][..],
            &["--force", "immutabledb", "--source", "db"][..],
            &["immutabledb", "--source", "db", "--skip-if-data"][..],
        ] {
            assert_eq!(parsed(flags).unwrap_err().exit_code(), 2, "{flags:?}");
        }
    }

    #[test]
    fn bare_bootstrap_accepts_verbose_and_credentials() {
        for flags in [
            &[][..],
            &["--verbose"][..],
            &["--registry-user", "reader"][..],
            &["--registry-credentials-file", "creds.toml"][..],
        ] {
            let args = parsed(flags).unwrap();
            assert!(args.command.is_none(), "{flags:?}");
        }
    }
}
