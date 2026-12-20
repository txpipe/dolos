use std::path::PathBuf;

use clap::{Parser, Subcommand};
use miette::{bail, Context, IntoDiagnostic};
use tracing::info;

use crate::feedback::Feedback;
use crate::registry::CredentialArgs;
use dolos::storage::{StorageState, WalState};
use dolos_cardano::networks::KnownNetwork;
use dolos_core::config::RootConfig;
use dolos_core::{seed_wal_from_state, WalSeed};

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

/// A replay command with its inputs resolved before the run starts.
enum ResolvedReplay<'a> {
    #[cfg(feature = "mithril")]
    Mithril(&'a mithril::Args, dolos_mithril::MithrilSource, PathBuf),
    Immutabledb(&'a immutabledb::Args, PathBuf),
}

fn resolve_replay<'a>(
    config: &RootConfig,
    command: &'a Command,
) -> miette::Result<ResolvedReplay<'a>> {
    let resolved = match command {
        #[cfg(feature = "mithril")]
        Command::Mithril(args) => {
            let network = KnownNetwork::by_name(&config.chain.network);
            let (source, download_dir) = mithril::resolve(config, args, network)?;
            ResolvedReplay::Mithril(args, source, download_dir)
        }
        Command::Immutabledb(args) => {
            ResolvedReplay::Immutabledb(args, immutabledb::resolve(config, args)?)
        }
    };

    Ok(resolved)
}

fn run_replay(config: &RootConfig, command: &Command, feedback: &Feedback) -> miette::Result<()> {
    crate::common::refuse_interrupted_restore(config)?;
    dolos::storage::inspect_for_replay(config, command.resumes()).into_diagnostic()?;

    match resolve_replay(config, command)? {
        #[cfg(feature = "mithril")]
        ResolvedReplay::Mithril(args, source, download_dir) => {
            mithril::run(config, args, &source, &download_dir, feedback)
        }
        ResolvedReplay::Immutabledb(args, immutable) => {
            immutabledb::run(config, args, &immutable, feedback)
        }
    }
}

/// Inspect storage for declarative convergence, keeping incompatibility and
/// lock refusals verbatim and pointing other state-open failures at
/// `dolos data reset --yes`.
fn inspect_storage_for_converge(config: &RootConfig) -> miette::Result<StorageState> {
    use dolos::prelude::Error;
    use dolos_core::{ArchiveError, StateError};

    match dolos::storage::inspect_storage(config) {
        Ok(storage) => Ok(storage),
        Err(
            error @ (Error::InUse { .. }
            | Error::Message(_)
            | Error::StateError(StateError::IncompatibleStore(_))
            | Error::ArchiveError(ArchiveError::IncompatibleStore(_))),
        ) => Err(error).into_diagnostic(),
        Err(error) => Err(miette::miette!(
            help = "clear storage with `dolos data reset --yes`, then run `dolos bootstrap`",
            "{error}"
        )),
    }
}

/// Converge storage to `[bootstrap]` from the stores' own state.
fn converge(
    config: &RootConfig,
    credentials: &CredentialArgs,
    feedback: &Feedback,
) -> miette::Result<()> {
    let Some(bootstrap) = &config.bootstrap else {
        bail!(
            help = "run `dolos init` to create a configuration with `[bootstrap]`, or add a \
                    `[bootstrap]` section to `dolos.toml`",
            "no `[bootstrap]` section in configuration"
        );
    };

    let Some(stelae_config) = &bootstrap.stelae else {
        println!("bootstrap: nothing to do (no `[bootstrap.stelae]` configured)");
        return Ok(());
    };

    let storage = inspect_storage_for_converge(config)?;
    let network = KnownNetwork::by_name(&config.chain.network);

    // Check for an unfinished restore before treating a state cursor as a
    // finished node: a restore killed between writing the cursor and removing
    // its records still needs its cleanup, and a restore whose stores another
    // writer touched must be refused rather than silently skipped.
    if let Some(resuming) = stelae::unfinished(config, stelae_config, network, &storage)? {
        let inputs = stelae::resolve(config, stelae_config, credentials, network, Some(resuming))?;
        let restored = stelae::run(config, stelae_config, inputs, feedback)?;
        seed_wal(config)?;
        println!(
            "bootstrap: resumed snapshot restore (epoch-{}, cursor {})",
            restored.sequence, restored.cursor
        );
        return Ok(());
    }

    if let Some(cursor) = &storage.cursor {
        match &storage.wal {
            WalState::Empty => {
                seed_wal(config)?;
                println!("bootstrap: skipped restore, seeded WAL (node at {cursor})");
            }
            WalState::Populated | WalState::Unclean | WalState::Ephemeral => {
                println!("bootstrap: skipped restore (node at {cursor})");
            }
            WalState::Unreadable(reason) => {
                let wal = config.wal_path().unwrap_or_default();
                bail!(
                    help = "fix the WAL or clear storage with `dolos data reset --yes`",
                    "cannot read WAL at {}: {reason}",
                    wal.display()
                );
            }
        }

        return Ok(());
    }

    if !storage.held.is_empty() {
        let held: Vec<_> = storage
            .held
            .iter()
            .map(|path| path.display().to_string())
            .collect();

        bail!(
            help = "clear storage with `dolos data reset --yes`, then run `dolos bootstrap`",
            "storage holds data ({}) that is neither a node nor a resumable snapshot restore",
            held.join(", ")
        );
    }

    let inputs = stelae::resolve(config, stelae_config, credentials, network, None)?;
    let restored = stelae::run(config, stelae_config, inputs, feedback)?;
    seed_wal(config)?;
    println!(
        "bootstrap: restored snapshot (epoch-{}, cursor {})",
        restored.sequence, restored.cursor
    );

    Ok(())
}

/// Seed the WAL from the state cursor so that `find_intersect` works after
/// bootstrap.
///
/// The seed itself is [`dolos_core::seed_wal_from_state`], beside the bulk
/// import that leaves the gap; what is here is opening the two stores and
/// propagating any failure fatally.
fn seed_wal(config: &RootConfig) -> miette::Result<()> {
    let state = crate::common::open_state_store(config)
        .into_diagnostic()
        .context("opening the state store to seed the WAL")?;
    let wal = crate::common::open_wal_store(config)
        .into_diagnostic()
        .context("opening the WAL store to seed it")?;

    let seeded = seed_wal_from_state(&state, &wal)
        .into_diagnostic()
        .context("seeding the WAL from the state cursor");

    let shutdown = state
        .shutdown()
        .into_diagnostic()
        .context("closing the state store after seeding the WAL");

    let outcome = seeded?;
    shutdown?;

    match outcome {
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
        crate::common::setup_tracing_error_only()?;
        Ok(crate::common::TracingGuard::default())
    }
}

pub fn run(config: &RootConfig, args: &Args, feedback: &Feedback) -> miette::Result<()> {
    let _tracing = setup_tracing(config, args.verbose)?;

    match &args.command {
        Some(command) => run_replay(config, command, feedback),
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
