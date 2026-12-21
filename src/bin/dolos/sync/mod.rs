//! `sync`: pull the chain from an upstream peer, Mithril or a local
//! ImmutableDB.

use clap::{Parser, Subcommand};
use dolos_core::config::RootConfig;
use miette::IntoDiagnostic;

use crate::feedback::Feedback;

mod immutable;
mod immutabledb;
#[cfg(feature = "mithril")]
pub(crate) mod mithril;
mod upstream;

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Pull blocks from the upstream peer up to its tip, or to `--stop-epoch`
    Upstream(upstream::Args),

    /// Download a Mithril-certified ImmutableDB and replay it
    #[cfg(feature = "mithril")]
    Mithril(mithril::Args),

    /// Replay the ImmutableDB of a local Cardano node database
    Immutabledb(immutabledb::Args),
}

#[derive(Debug, Parser)]
pub struct Args {
    #[command(subcommand)]
    command: Command,
}

fn setup_replay_tracing(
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
    match &args.command {
        Command::Upstream(x) => upstream::run(config, x),
        #[cfg(feature = "mithril")]
        Command::Mithril(x) => {
            let _tracing = setup_replay_tracing(config, x.replay.verbose)?;
            crate::common::refuse_interrupted_restore(config)?;
            dolos::storage::inspect_for_replay(config, x.replay.resume).into_diagnostic()?;
            let network = dolos_cardano::networks::KnownNetwork::by_name(&config.chain.network);
            let (source, download_dir) = mithril::resolve(config, x, network)?;
            mithril::run(config, x, &source, &download_dir, feedback)
        }
        Command::Immutabledb(x) => {
            let _tracing = setup_replay_tracing(config, x.replay.verbose)?;
            crate::common::refuse_interrupted_restore(config)?;
            dolos::storage::inspect_for_replay(config, x.replay.resume).into_diagnostic()?;
            let immutable = immutabledb::resolve(config, x)?;
            immutabledb::run(config, x, &immutable, feedback)
        }
    }
}
