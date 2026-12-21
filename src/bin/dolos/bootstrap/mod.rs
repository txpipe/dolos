use clap::Parser;
use miette::{bail, Context, IntoDiagnostic};
use tracing::info;

use crate::feedback::Feedback;
use crate::registry::CredentialArgs;
use dolos::storage::WalState;
use dolos_cardano::networks::KnownNetwork;
use dolos_core::config::RootConfig;
use dolos_core::{seed_wal_from_state, WalSeed};

mod stelae;

#[derive(Debug, Parser, Default)]
pub struct Args {
    /// Enable verbose logging output
    #[arg(long, action)]
    verbose: bool,

    #[command(flatten)]
    credentials: CredentialArgs,
}

/// Converge storage to `[bootstrap]` from the stores' own state.
fn converge(config: &RootConfig, creds: &CredentialArgs, fb: &Feedback) -> miette::Result<()> {
    use dolos::prelude::Error;
    use dolos_core::{ArchiveError, StateError};

    let Some(bootstrap) = &config.bootstrap else {
        bail!(
            help = "run `dolos init` or add `[bootstrap]` to `dolos.toml`",
            "no `[bootstrap]` section in configuration"
        );
    };
    let Some(stelae_cfg) = &bootstrap.stelae else {
        println!("bootstrap: nothing to do (no `[bootstrap.stelae]` configured)");
        return Ok(());
    };
    let reset = "clear storage with `dolos data reset --yes`, then run `dolos bootstrap`";
    let storage = dolos::storage::inspect_storage(config).map_err(|e| match e {
        Error::InUse { .. }
        | Error::Message(_)
        | Error::StateError(StateError::IncompatibleStore(_))
        | Error::ArchiveError(ArchiveError::IncompatibleStore(_)) => e.into(),
        other => miette::miette!(help = reset, "{other}"),
    })?;
    let network = KnownNetwork::by_name(&config.chain.network);
    let resuming = stelae::unfinished(config, stelae_cfg, network, &storage)?;
    if resuming.is_none() {
        if let Some(cursor) = &storage.cursor {
            match &storage.wal {
                WalState::Empty => {
                    seed_wal(config)?;
                    println!("bootstrap: skipped restore, seeded WAL (node at {cursor})");
                }
                WalState::Unreadable(r) => bail!(
                    help = "fix the WAL or run `dolos data reset --yes`",
                    "cannot read WAL at {}: {r}",
                    config.wal_path().unwrap_or_default().display()
                ),
                _ => println!("bootstrap: skipped restore (node at {cursor})"),
            }
            return Ok(());
        }
        if !storage.held.is_empty() {
            let held = itertools::join(storage.held.iter().map(|p| p.display()), ", ");
            bail!(
                help = reset,
                "storage holds data ({held}) that is neither a node nor a resumable restore"
            );
        }
    }
    let verb = if resuming.is_some() {
        "resumed snapshot restore"
    } else {
        "restored snapshot"
    };
    let inputs = stelae::resolve(config, stelae_cfg, creds, network, resuming)?;
    let (seq, cursor) = stelae::run(config, stelae_cfg, inputs, fb)?;
    seed_wal(config)?;
    println!("bootstrap: {verb} (epoch-{seq}, cursor {cursor})");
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
        crate::common::setup_tracing_error_only()?;
        Ok(crate::common::TracingGuard::default())
    }
}

pub fn run(config: &RootConfig, args: &Args, feedback: &Feedback) -> miette::Result<()> {
    let _tracing = setup_tracing(config, args.verbose)?;
    converge(config, &args.credentials, feedback)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(flags: &[&str]) -> Result<Args, clap::Error> {
        Args::try_parse_from(std::iter::once("bootstrap").chain(flags.iter().copied()))
    }

    #[test]
    fn retired_flags_and_subcommands_are_usage_errors() {
        for flags in [
            &["--continue"][..],
            &["--force"][..],
            &["--skip-if-data"][..],
            &["stelae"][..],
            &["stelae", "--continue"][..],
            &["mithril"][..],
            &["mithril", "--continue"][..],
            &["immutabledb"][..],
            &["immutabledb", "db"][..],
            &["immutabledb", "--source", "db"][..],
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
            assert!(parsed(flags).is_ok(), "{flags:?}");
        }
    }
}
