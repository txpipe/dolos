// Keeps a `TracingGuard` from being discarded with `let _ =`, which shuts
// telemetry down at startup; `#[must_use]` alone does not catch that.
#![warn(clippy::let_underscore_must_use)]

use clap::{Parser, Subcommand};
use miette::Result;

use crate::output::ExitCode;

#[cfg(all(feature = "jemalloc", target_os = "linux"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod banner;
mod bootstrap;
mod cache;
mod common;
mod config;
mod daemon;
mod feedback;
mod health;
mod output;
mod registry;
mod serve;
mod service;
mod sync;
mod telemetry;

#[cfg(feature = "utils")]
mod init;

#[cfg(feature = "utils")]
mod data;

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize the node configuration
    #[cfg(feature = "utils")]
    Init(init::Args),

    /// Run the node in all its glory
    Daemon(daemon::Args),

    /// Sync from the upstream peer, and inspect, recover or roll back the WAL
    #[command(arg_required_else_help = true)]
    Sync(sync::Args),

    /// Just serve data through apis
    Serve(serve::Args),

    /// Commands to interact with data
    #[cfg(feature = "utils")]
    Data(data::Args),

    /// Commands over the configuration file
    Config(config::Args),

    /// Fill, clear, inspect and check the cache, with the node stopped
    Cache(cache::Args),

    /// Install the node as an OS service, or uninstall it
    Service(service::Args),

    /// Fill the node's stores from a Stelae snapshot, Mithril or a local
    /// ImmutableDB
    Bootstrap(bootstrap::Args),

    /// Check that the running node is live, or ready to serve, from its
    /// status file, without opening the stores
    Health(health::Args),
}

/// What `dolos --version` and `-V` print after the name: the release and the
/// compatibility contract it implements.
static VERSION: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "{} (compatibility {})",
        env!("CARGO_PKG_VERSION"),
        dolos_core::config::Compatibility::current()
    )
});

#[derive(Debug, Parser)]
#[clap(name = "dolos")]
#[clap(bin_name = "dolos")]
#[clap(author, about, long_about = None)]
#[clap(version = VERSION.as_str())]
struct Cli {
    #[command(subcommand)]
    command: Command,

    #[arg(short, long, global = true)]
    config: Option<std::path::PathBuf>,
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => ExitCode::Ok.into(),
        Err(report) => {
            match report.downcast_ref::<crate::output::Probe>() {
                Some(probe) => eprintln!("{probe}"),
                // What returning the error from `main` prints.
                None => eprintln!("Error: {report:?}"),
            }
            ExitCode::of(&report).into()
        }
    }
}

fn run() -> Result<()> {
    // reqwest 0.13 (via mithril-client) uses `rustls-no-provider`: it reads the
    // process-default provider and panics if none is installed.
    #[allow(clippy::let_underscore_must_use)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let args = Cli::parse();
    let explicit_config = args.config.as_deref();
    let config_file = crate::common::config_file(explicit_config);

    let feedback = crate::feedback::Feedback::default();

    // A `storage.temporary` root lives exactly as long as the command: it is
    // removed when this guard drops on the way out of `run`, after the
    // command has returned and closed its stores, whether it ended normally,
    // on an error or on SIGINT / SIGTERM.
    let mut temporary_storage = None;

    // Each command loads the configuration it runs on, so `config
    // write-genesis --network` runs without one.
    let mut load = || {
        let mut config = crate::common::load_and_check_config(config_file)?;
        temporary_storage = crate::common::temporary_storage(&mut config)?;
        Ok(config)
    };

    match args.command {
        Command::Daemon(args) => daemon::run(load()?, &args),
        Command::Sync(args) => sync::run(&load()?, &args, &feedback),
        Command::Serve(args) => serve::run(load()?, &args),
        Command::Cache(args) => cache::run(&load()?, &args),
        Command::Config(args) => config::run(config_file, &args),
        Command::Service(args) => service::run(explicit_config, &args),

        // the init command is special because it knows how to execute with or without a valid
        // configuration, that is why we pass the whole result and let the command logic decide what
        // to do with it.
        #[cfg(feature = "utils")]
        Command::Init(args) => init::run(load(), config_file, &args),

        #[cfg(feature = "utils")]
        Command::Data(args) => data::run(&load()?, &args, &feedback),

        Command::Bootstrap(args) => bootstrap::run(&load()?, &args, &feedback),
        Command::Health(args) => health::run(&load()?, &args),
    }
}
