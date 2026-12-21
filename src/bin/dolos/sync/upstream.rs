//! `sync upstream`: pull the chain from the upstream peer until the WAL and the
//! state commit the tip it reported on reaching it, or until `--stop-epoch`.

use std::borrow::Cow;
use std::time::Duration;

use dolos::adapters::DomainAdapter;
use dolos::prelude::*;
use dolos::sync::{metrics::ExportedDaemon, SyncLimit, SyncProgress};
use dolos_core::config::{RootConfig, UpstreamConfig};
use gasket::daemon::Daemon;
use miette::{Context, IntoDiagnostic};

use crate::output::Usage;

#[derive(Debug, clap::Args)]
pub struct Args {
    /// Override `[upstream]` with this peer address for this run only
    #[arg(
        long,
        value_name = "HOST:PORT",
        value_parser = clap::builder::NonEmptyStringValueParser::new(),
    )]
    peer: Option<String>,

    /// Stop once the ledger reaches this epoch, on its first block: the only
    /// state a Stelae snapshot of that epoch is cut from
    #[arg(long, value_name = "N")]
    stop_epoch: Option<u64>,
}

impl Args {
    /// What the sync ends on, said of a sync that ended without it. An
    /// emulator upstream has no catch-up target, only a stop epoch.
    fn unmet(&self, emulator: bool) -> &'static str {
        match (!emulator, self.stop_epoch) {
            (true, None) => "before the stores committed the catch-up target",
            (true, Some(_)) => {
                "before the stores committed the catch-up target or the ledger reached the stop epoch"
            }
            (false, _) => "before the ledger reached the stop epoch",
        }
    }
}

fn effective_config<'a>(config: &'a RootConfig, peer: Option<&str>) -> Cow<'a, RootConfig> {
    match peer {
        Some(address) => {
            let mut overridden = config.clone();
            overridden.upstream = Some(UpstreamConfig::peer(address));
            Cow::Owned(overridden)
        }
        None => Cow::Borrowed(config),
    }
}

/// How often the pipeline is checked on.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[tokio::main]
pub async fn run(config: &RootConfig, args: &Args) -> miette::Result<()> {
    crate::common::refuse_interrupted_restore(config)?;

    let effective = effective_config(config, args.peer.as_deref());
    let emulator = matches!(effective.upstream, Some(UpstreamConfig::Emulator(_)));

    if args.stop_epoch.is_none() && emulator {
        return Err(Usage::new(
            "an emulator upstream has no tip to catch up to",
            Some(
                "pass `--stop-epoch` to sync from it, `--peer` to pull from a peer, or run `dolos daemon` to follow"
                    .into(),
            ),
        )
        .into());
    }

    let telemetry = crate::common::setup_tracing(&effective)?;

    let domain = crate::common::setup_domain_with_stop_epoch(&effective, args.stop_epoch)?;

    let sync = dolos::sync::pipeline(
        &effective,
        SyncLimit::CatchUp,
        domain.clone(),
        telemetry.metrics_flush(),
    )
    .into_diagnostic()
    .context("bootstrapping sync pipeline")?;

    let progress = sync.progress;
    let _gauges = sync.gauges;
    let daemon = ExportedDaemon::new(Daemon::new(sync.tethers));

    let end = wait(&daemon, &progress);

    // The guard's flush on exit comes after the gauges and the bridge are
    // gone, so export their final values first. The flush is bounded, so a
    // stalled collector delays the teardown by its bound at most.
    telemetry.metrics_flush().flush();
    daemon.teardown();

    eprintln!("committed: {}", committed(&domain));

    if progress.succeeded(SyncLimit::CatchUp) {
        return Ok(());
    }

    let unmet = args.unmet(emulator);

    match end {
        End::Interrupted => Err(miette::miette!("interrupted {unmet}")),
        End::Stopped(stages) => Err(crate::common::sync_failure(
            &format!("the sync ended {unmet}"),
            progress.upstream_failure(),
            &stages,
        )),
    }
}

/// How the pipeline ended.
enum End {
    /// A signal ended it.
    Interrupted,
    /// These stages ended on their own.
    Stopped(Vec<String>),
}

/// Wait for the pipeline to end, saying when the target is fixed and when it
/// is committed.
fn wait(daemon: &Daemon, progress: &SyncProgress) -> End {
    let mut said = Said::default();

    loop {
        said.update(progress);

        if daemon.is_terminated() {
            return End::Interrupted;
        }

        if daemon.has_ended() {
            said.update(progress);
            return End::Stopped(crate::common::ended_stages(daemon));
        }

        std::thread::sleep(POLL_INTERVAL);
    }
}

/// What has been said about the target so far.
#[derive(Default)]
struct Said {
    target: bool,
    caught_up: bool,
}

impl Said {
    fn update(&mut self, progress: &SyncProgress) {
        if !self.target {
            if let Some(target) = progress.target() {
                eprintln!("target: {}", describe(&target));
                self.target = true;
            }
        }

        if self.target && !self.caught_up && progress.caught_up() {
            eprintln!("target committed");
            self.caught_up = true;
        }
    }
}

/// Where the state stands, and the WAL tip beside it when that differs.
fn committed(domain: &DomainAdapter) -> String {
    let state = domain.state().read_cursor();
    let wal = domain
        .wal()
        .find_tip()
        .map(|tip| tip.map(|(point, _)| point));

    match (state, wal) {
        (Ok(state), Ok(wal)) if state == wal => describe_cursor(state.as_ref()),
        (Ok(state), Ok(wal)) => format!(
            "{}; the WAL at {}",
            describe_cursor(state.as_ref()),
            describe_cursor(wal.as_ref())
        ),
        (Err(error), _) => format!("unknown, reading the state cursor failed: {error}"),
        (_, Err(error)) => format!("unknown, reading the WAL tip failed: {error}"),
    }
}

fn describe_cursor(point: Option<&ChainPoint>) -> String {
    point.map_or_else(|| "nothing".into(), describe)
}

fn describe(point: &ChainPoint) -> String {
    match point {
        ChainPoint::Origin => "Origin".into(),
        ChainPoint::Slot(slot) => format!("slot {slot}"),
        ChainPoint::Specific(slot, hash) => format!("slot {slot}, block {hash}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use dolos_core::config::{ChainConfig, EmulatorConfig};

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: Args,
    }

    fn parsed(flags: &[&str]) -> Result<Args, clap::Error> {
        Cli::try_parse_from(std::iter::once("upstream").chain(flags.iter().copied()))
            .map(|c| c.args)
    }

    #[test]
    fn effective_config_overrides_upstream_without_mutating_input() {
        let base = RootConfig::new(ChainConfig::known("preview"));
        let peer_cfg = {
            let mut cfg = base.clone();
            cfg.upstream = Some(UpstreamConfig::peer("127.0.0.1:3000"));
            cfg
        };
        let emulator_cfg = {
            let mut cfg = base.clone();
            cfg.upstream = Some(UpstreamConfig::Emulator(EmulatorConfig {
                block_production_interval: 1,
            }));
            cfg
        };

        for config in [&base, &peer_cfg, &emulator_cfg] {
            let before = config.upstream.clone();
            let effective = effective_config(config, Some("127.0.0.1:9000"));
            assert_eq!(
                effective.upstream,
                Some(UpstreamConfig::peer("127.0.0.1:9000"))
            );
            assert_eq!(config.upstream, before);
        }

        let untouched = effective_config(&peer_cfg, None);
        assert!(matches!(untouched, Cow::Borrowed(_)));
        assert_eq!(untouched.upstream, peer_cfg.upstream);
    }

    #[test]
    fn args_accept_peer_and_stop_epoch_and_reject_follow_or_empty_peer() {
        let args = parsed(&["--peer", "127.0.0.1:3001", "--stop-epoch", "2"]).unwrap();
        assert_eq!(args.peer.as_deref(), Some("127.0.0.1:3001"));
        assert_eq!(args.stop_epoch, Some(2));

        assert_eq!(parsed(&["--follow"]).unwrap_err().exit_code(), 2);
        assert_eq!(parsed(&["--peer", ""]).unwrap_err().exit_code(), 2);
    }
}
