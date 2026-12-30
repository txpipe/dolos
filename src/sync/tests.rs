//! The catch-up criterion and the upstream retries, over the real pull and
//! apply stages syncing from a local peer.

use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dolos_core::config::{ArchiveStoreConfig, ChainConfig, RetryConfig, StateStoreConfig};
use dolos_testing::blocks::make_conway_block_with_prev;
use dolos_testing::peer::{PeerFixture, PeerOptions};
use gasket::messaging::OutputPort;
use gasket::metrics::Reading;
use gasket::runtime::{Tether, TetherState};
use itertools::Itertools as _;

use super::*;
use crate::engine::DomainBuilder;
use crate::health::{self, SyncReport as _};

const PREVIEW_MAGIC: u64 = 2;

fn domain_over(root: &Path, retry: RetryConfig) -> (RootConfig, DomainAdapter) {
    domain_with_mempool(root, retry, false)
}

fn domain_with_mempool(
    root: &Path,
    retry: RetryConfig,
    persistent_mempool: bool,
) -> (RootConfig, DomainAdapter) {
    let mut config = RootConfig::new(ChainConfig::known("preview"));
    config.storage.path = root.to_path_buf();
    config.storage.state = StateStoreConfig::ephemeral();
    config.storage.archive = ArchiveStoreConfig::ephemeral();
    config.mempool.persistent = persistent_mempool;
    config.sync.retry = retry;

    let genesis = dolos_cardano::networks::PREVIEW.genesis();
    let domain = DomainBuilder::new(&config, Arc::new(genesis))
        .build()
        .unwrap();

    (config, domain)
}

fn no_backoff(max_retries: usize) -> RetryConfig {
    RetryConfig {
        max_retries,
        backoff_unit_seconds: 0,
        ..Default::default()
    }
}

/// Retry `n` waits `unit × factor^n` seconds.
fn backing_off(max_retries: usize, unit: u64, factor: u32) -> RetryConfig {
    RetryConfig {
        max_retries,
        backoff_unit_seconds: unit,
        backoff_factor: factor,
        max_backoff_seconds: 60,
        dismissible: false,
    }
}

fn peer(options: PeerOptions) -> PeerFixture {
    PeerFixture::start("127.0.0.1:0", PREVIEW_MAGIC, options).unwrap()
}

/// A pipeline's stages, watched without a `Daemon`, whose signal hooks would
/// leave this test binary deaf to Ctrl-C.
struct Stages(Vec<Tether>);

impl Stages {
    fn ended(&self, name: &str) -> bool {
        self.0
            .iter()
            .any(|tether| tether.name() == name && is_ended(tether))
    }

    fn any_ended(&self) -> bool {
        self.0.iter().any(is_ended)
    }

    fn names(&self) -> Vec<&str> {
        self.0.iter().map(Tether::name).collect()
    }

    /// The housekeeping rounds the apply stage is over with.
    fn housekeeping_rounds(&self) -> u64 {
        self.0
            .iter()
            .filter_map(|tether| tether.read_metrics().ok())
            .flatten()
            .find_map(|(name, reading)| match (name, reading) {
                ("housekeeping_runs", Reading::Count(count)) => Some(count),
                _ => None,
            })
            .unwrap_or(0)
    }

    fn teardown(self) {
        for tether in &self.0 {
            let _ = tether.dismiss_stage();
        }

        for tether in self.0 {
            tether.join_stage();
        }
    }
}

fn is_ended(tether: &Tether) -> bool {
    !matches!(tether.check_state(), TetherState::Alive(phase) if phase.end_cause().is_none())
}

fn start(
    config: &RootConfig,
    peer: &PeerFixture,
    limit: SyncLimit,
    domain: &DomainAdapter,
) -> (Arc<SyncProgress>, Stages) {
    let pipeline = sync(
        &config.sync,
        PREVIEW_MAGIC,
        peer.address().to_string(),
        limit,
        domain.clone(),
        Default::default(),
    )
    .unwrap();

    (pipeline.progress, Stages(pipeline.tethers))
}

/// Run a catch-up until a stage ends, or panic after a minute.
fn catch_up(
    config: &RootConfig,
    peer: &PeerFixture,
    domain: &DomainAdapter,
) -> (Arc<SyncProgress>, Stages) {
    let (progress, stages) = start(config, peer, SyncLimit::CatchUp, domain);

    wait_until("the catch-up ends", Duration::from_secs(60), || {
        stages.any_ended()
    });

    (progress, stages)
}

/// Wait until `done` holds, or panic naming `what` after `limit`.
fn wait_until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;

    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn state_cursor(domain: &DomainAdapter) -> Option<ChainPoint> {
    domain.state().read_cursor().unwrap()
}

fn wal_tip(domain: &DomainAdapter) -> Option<ChainPoint> {
    domain.wal().find_tip().unwrap().map(|(point, _)| point)
}

/// An apply stage on its own, catching up to whatever target `progress`
/// gets, fed through the returned port. Its housekeeping tick is an hour
/// apart, and the first is at once.
fn apply_alone(
    domain: &DomainAdapter,
    progress: &Arc<SyncProgress>,
) -> (OutputPort<PullEvent>, Stages) {
    let mut apply = apply::Stage::new(
        domain.clone(),
        SyncLimit::CatchUp,
        progress.clone(),
        Duration::from_secs(3600),
    );

    let mut feed = OutputPort::default();
    let (to_apply, from_feed) = gasket::messaging::tokio::mpsc_channel(50);
    feed.connect(to_apply);
    apply.upstream.connect(from_feed);

    let policy = define_gasket_policy(&no_backoff(0));
    let tether = gasket::runtime::spawn_stage(apply, policy);

    (feed, Stages(vec![tether]))
}

/// A submit stage on its own toward `address`, with its own progress.
fn submit_alone(
    config: &RootConfig,
    address: String,
    domain: &DomainAdapter,
) -> (Arc<SyncProgress>, Stages) {
    let progress = Arc::new(SyncProgress::default());

    let submit = submit::Stage::new(
        address,
        PREVIEW_MAGIC,
        domain.mempool().clone(),
        &config.sync.retry,
        progress.clone(),
    );

    let tether = gasket::runtime::spawn_stage(submit, define_gasket_policy(&config.sync.retry));

    (progress, Stages(vec![tether]))
}

/// An address nothing listens on.
fn closed_port() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// An address that accepts every connection and closes it at once, like a
/// proxy whose backend is down.
fn accepting_and_closing() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    std::thread::spawn(move || {
        for stream in listener.incoming() {
            drop(stream);
        }
    });

    address
}

fn send_blocks(feed: &mut OutputPort<PullEvent>, blocks: Vec<RawBlock>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    runtime.block_on(async {
        for block in blocks {
            feed.send(PullEvent::RollForward(block).into())
                .await
                .unwrap();
        }
    });
}

fn point(slot: u64) -> ChainPoint {
    ChainPoint::Specific(slot, dolos_testing::blocks::slot_to_hash(slot))
}

#[test]
fn a_catch_up_ends_once_the_first_observed_tip_is_committed_while_the_tip_advances() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        // Long enough a drain for the peer to produce blocks during it.
        initial_blocks: 200,
        produce_every: Some(Duration::from_millis(10)),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    // The apply stage ended it; the pull stage stopped pulling, but waited.
    assert!(stages.ended("apply"));
    assert!(!stages.ended("pull"));
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));

    let target = progress.target().expect("the target was fixed");
    assert!(target.slot() >= 200, "{target}");

    // Nothing past the target was pulled, so it is where both stores stand.
    assert_eq!(state_cursor(&domain), Some(target.clone()));
    assert_eq!(wal_tip(&domain), Some(target.clone()));

    // Nor asked for: one request for the rollback to the intersection, one
    // per block through the target (block `n` sits at slot `n`), and the one
    // answered with an await.
    assert_eq!(peer.next_requests() as u64, target.slot() + 2);

    // The peer kept producing: its tip left the target behind, and the sync
    // succeeded anyway.
    wait_until("the peer's tip moves on", Duration::from_secs(5), || {
        peer.tip().slot() > target.slot()
    });
}

#[test]
fn a_catch_up_runs_no_submit_stage_and_a_follow_does() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));
    let peer = peer(PeerOptions::default());

    let (_, stages) = start(&config, &peer, SyncLimit::CatchUp, &domain);
    assert_eq!(stages.names(), ["pull", "apply"]);
    stages.teardown();

    let (_, stages) = start(&config, &peer, SyncLimit::Follow, &domain);
    assert_eq!(stages.names(), ["pull", "apply", "submit"]);
    stages.teardown();
}

#[test]
fn a_peer_that_stops_once_the_target_is_fixed_leaves_the_drain_to_finish() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    // Enough blocks that some are still queued for the apply stage when the
    // target is fixed.
    let mut peer = peer(PeerOptions {
        initial_blocks: 300,
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::CatchUp, &domain);

    let deadline = Instant::now() + Duration::from_secs(60);
    while progress.target().is_none() {
        assert!(Instant::now() < deadline, "the target was never fixed");
        assert!(!stages.any_ended(), "the catch-up ended short of a target");
        std::thread::sleep(Duration::from_micros(200));
    }

    let tip = peer.tip();
    peer.stop();

    wait_until("the catch-up ends", Duration::from_secs(60), || {
        stages.any_ended()
    });
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(state_cursor(&domain), Some(tip));
}

#[test]
fn a_follow_commits_the_target_and_keeps_going() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        produce_every: Some(Duration::from_millis(20)),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until("the target is committed", Duration::from_secs(60), || {
        progress.caught_up()
    });

    let target = progress.target().unwrap();

    wait_until(
        "the state passes the target",
        Duration::from_secs(10),
        || state_cursor(&domain).is_some_and(|cursor| cursor.slot() > target.slot() + 3),
    );

    assert!(!stages.any_ended(), "a follow never ends on its own");
    assert!(!progress.succeeded(SyncLimit::Follow));

    stages.teardown();
}

#[test]
fn a_catch_up_of_a_store_at_the_tip_ends_at_once() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));
    let peer = peer(PeerOptions {
        initial_blocks: 50,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();
    assert!(progress.succeeded(SyncLimit::CatchUp));

    // The session's opening rollback to the stores' tip reaches the apply
    // stage, usually after the target is fixed, so this does not pin the
    // target's own wake; the apply stage's own case below does.
    let started = Instant::now();
    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(progress.target(), Some(peer.tip()));
    assert!(started.elapsed() < Duration::from_secs(20));
}

#[test]
fn a_catch_up_whose_peer_stops_ends_without_success_once_retries_run_out() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 50,
        stop_after_headers: Some(5),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    // The pull stage gave up; the apply stage followed it.
    wait_until("the pull stage ends", Duration::from_secs(5), || {
        stages.ended("pull")
    });
    stages.teardown();

    // The fixture's thread may still be closing its sockets.
    wait_until("the peer stops", Duration::from_secs(5), || {
        peer.is_stopped()
    });
    assert_eq!(peer.headers_sent(), 5);
    assert!(
        progress.target().is_none(),
        "the peer stopped short of its tip"
    );
    assert!(!progress.succeeded(SyncLimit::CatchUp));

    // The session ended on headers, before any block: the one attempt.
    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(failure.message.contains("chain-sync failed"), "{failure}");
}

#[test]
fn a_dropped_intersection_is_retried() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_at_intersects: vec![1],
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 2);
}

#[test]
fn a_session_that_delivered_reconnects_without_counting_a_failure() {
    let temp = tempfile::tempdir().unwrap();
    let (mut config, domain) = domain_over(temp.path(), no_backoff(1));

    // Small batches, so that the first session delivers blocks before it
    // closes after five headers, uncounted; the reconnect's intersection is
    // dropped, the one failure allowed.
    config.sync.pull_batch_size = 2;

    let peer = peer(PeerOptions {
        initial_blocks: 50,
        close_first_session_after_headers: Some(5),
        close_at_intersects: vec![2],
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 3);
}

#[test]
fn a_peer_that_fails_every_session_is_given_up_once_retries_run_out() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(2));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_at_first_request: true,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 3, "one session and two retries");

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure
            .message
            .starts_with("the pull stage gave up on the upstream peer"),
        "{failure}"
    );
    assert!(
        failure.message.contains("after 3 failed attempts in a row"),
        "{failure}"
    );
}

#[test]
fn a_peer_that_serves_headers_but_no_block_is_given_up() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(2));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        refuse_block_fetch: true,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(wal_tip(&domain), None);

    // Headers are not a delivery: every session counts.
    assert_eq!(peer.intersects(), 3, "one session and two retries");
    assert!(progress.upstream_failure().is_some());
}

#[test]
fn a_peer_whose_chain_grows_but_serves_no_block_is_given_up() {
    let temp = tempfile::tempdir().unwrap();

    // A second between attempts, so that every session gets a header no
    // earlier one did.
    let (config, domain) = domain_over(temp.path(), backing_off(2, 1, 1));

    let peer = peer(PeerOptions {
        initial_blocks: 5,
        produce_every: Some(Duration::from_millis(250)),
        refuse_block_fetch: true,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(wal_tip(&domain), None);
    assert_eq!(peer.intersects(), 3, "one session and two retries");
    assert!(progress.upstream_failure().is_some());
}

#[test]
fn a_delivering_session_starts_the_count_again() {
    let temp = tempfile::tempdir().unwrap();
    let (mut config, domain) = domain_over(temp.path(), no_backoff(1));
    config.sync.pull_batch_size = 2;

    // A dropped intersection, a session that delivers blocks and closes,
    // then another dropped intersection: with the count started again,
    // each failure is the first in a row, which one retry allows.
    let peer = peer(PeerOptions {
        initial_blocks: 50,
        close_at_intersects: vec![1, 3],
        close_first_session_after_headers: Some(5),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();

    assert!(
        progress.succeeded(SyncLimit::CatchUp),
        "{:?}",
        progress.upstream_failure()
    );
    assert_eq!(peer.intersects(), 4);
}

#[test]
fn every_failed_attempt_in_a_row_waits_its_own_backoff() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), backing_off(2, 1, 2));

    // The first session fails at its first request; the intersections after
    // it are dropped.
    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_at_first_request: true,
        close_at_intersects: vec![2, 3],
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));

    // Failure `n` waits 2^n s: 2 s after the session, then 4 s after the
    // first dropped intersection, whatever failed before it. The third
    // failure gives up.
    let times = peer.intersection_times();
    assert_eq!(times.len(), 3);

    let gaps = times.windows(2).map(|w| w[1] - w[0]).collect_vec();
    let within = |gap: Duration, wait: u64| {
        gap >= Duration::from_secs(wait) && gap < Duration::from_secs(wait + 1)
    };

    assert!(within(gaps[0], 2), "{gaps:?}");
    assert!(within(gaps[1], 4), "{gaps:?}");
}

#[test]
fn a_dropped_intersection_with_no_retries_left_gives_up() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_at_intersects: vec![1],
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 1);

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure.message.contains("finding the intersection"),
        "{failure}"
    );
}

#[test]
fn a_peer_that_drops_every_intersection_is_given_up() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_at_intersects: (1..=10).collect(),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 2);

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure.message.contains("after 2 failed attempts in a row"),
        "{failure}"
    );
}

#[test]
fn a_peer_that_holds_none_of_the_wal_is_given_up_once_retries_run_out() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));

    let ahead = peer(PeerOptions {
        initial_blocks: 50,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &ahead, &domain);
    stages.teardown();
    assert!(progress.succeeded(SyncLimit::CatchUp));

    // A peer still syncing, behind every point the WAL offers.
    let behind = peer(PeerOptions {
        initial_blocks: 10,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &behind, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(behind.intersects(), 2, "one attempt and one retry");
    assert_eq!(state_cursor(&domain), Some(ahead.tip()));

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure
            .message
            .contains("holds none of the WAL's recent points"),
        "{failure}"
    );
    assert!(!failure.stranded, "{failure}");
}

/// The block at `slot` on a chain other than the peer fixture's.
fn off_the_peer(slot: u64) -> ChainPoint {
    make_conway_block_with_prev(slot, None, 0).0
}

/// Leave the WAL holding `points` alone, oldest first, as a reset or a
/// bootstrap leaves it holding one.
fn wal_holding(domain: &DomainAdapter, points: &[ChainPoint]) {
    let (first, rest) = points.split_first().expect("a point");
    domain.wal().reset_to(first).unwrap();

    let entries = rest
        .iter()
        .map(|point| (point.clone(), dolos_core::LogValue::origin()))
        .collect();
    domain.wal().append_entries(entries).unwrap();
}

/// A WAL holding one point alone, which the peer, past it, does not hold, as
/// after a fork dropped the block a reset WAL was seeded at: no retry can
/// help, so the pull stage gives up at the first answer, retries left.
#[test]
fn a_lone_wal_point_a_peer_past_it_lacks_is_given_up_at_once() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(3));

    let dropped = off_the_peer(30);
    wal_holding(&domain, std::slice::from_ref(&dropped));

    let peer = peer(PeerOptions {
        initial_blocks: 31,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 1, "no retry");
    assert_eq!(wal_tip(&domain), Some(dropped.clone()));

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(failure.stranded, "{failure}");
    assert!(!failure.refused, "{failure}");

    for said in [
        format!("the WAL holds only {dropped}, with no earlier point"),
        format!("the peer, past it at {}, does not hold it", peer.tip()),
    ] {
        assert!(failure.message.contains(&said), "{said:?} in {failure}");
    }
}

/// A peer behind the WAL's one point, or at its slot, may yet hold it, and a
/// WAL holding more points than it offers may hold one the peer does: each is
/// an ordinary failed intersection, retried.
#[test]
fn a_wal_point_the_peer_may_yet_hold_is_retried() {
    let cases = [
        ("a peer behind the one point", vec![off_the_peer(30)], 29),
        ("a peer at the one point's slot", vec![off_the_peer(30)], 30),
        (
            "a WAL holding two points, one offered",
            vec![off_the_peer(20), off_the_peer(30)],
            31,
        ),
        // Its oldest point is offered last, and isn't all it holds.
        (
            "a WAL holding three points, two offered",
            vec![off_the_peer(10), off_the_peer(20), off_the_peer(30)],
            31,
        ),
    ];

    for (case, points, blocks) in cases {
        let temp = tempfile::tempdir().unwrap();
        let (config, domain) = domain_over(temp.path(), no_backoff(1));
        wal_holding(&domain, &points);

        let peer = peer(PeerOptions {
            initial_blocks: blocks,
            ..Default::default()
        });

        let (progress, stages) = catch_up(&config, &peer, &domain);

        assert!(stages.ended("pull"), "{case}");
        stages.teardown();

        assert_eq!(peer.intersects(), 2, "{case}: one attempt and one retry");

        let failure = progress.upstream_failure().expect(case);
        assert!(!failure.stranded, "{case}: {failure}");
        assert!(
            failure
                .message
                .contains("holds none of the WAL's recent points"),
            "{case}: {failure}"
        );
    }
}

/// A WAL holding one point alone that the peer holds, as a reset or a
/// bootstrap leaves it, is the usual start: the sync intersects there and
/// goes on, giving up nothing.
#[test]
fn a_lone_wal_point_the_peer_holds_syncs_on_from_it() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(3));

    let behind = peer(PeerOptions {
        initial_blocks: 30,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &behind, &domain);
    stages.teardown();
    assert!(progress.succeeded(SyncLimit::CatchUp));

    // Empty the WAL and seed it at the state cursor, as a start does after a
    // reset.
    let seed = behind.tip();
    assert_eq!(state_cursor(&domain), Some(seed.clone()));

    let held = domain
        .wal()
        .iter_logs(None, None)
        .unwrap()
        .map(|(point, _)| point)
        .collect_vec();
    domain.wal().remove_points(&held).unwrap();
    wal_holding(&domain, std::slice::from_ref(&seed));

    // The fixture's chain is the same at every length, so this peer holds
    // the seed.
    let ahead = peer(PeerOptions {
        initial_blocks: 40,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &ahead, &domain);
    stages.teardown();

    if let Some(failure) = progress.upstream_failure() {
        panic!("the sync gave up: {failure}");
    }

    assert!(progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(ahead.intersects(), 1);
    assert_eq!(state_cursor(&domain), Some(ahead.tip()));
}

#[test]
fn a_peer_of_another_network_is_given_up_in_the_handshake() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let mainnet = PeerFixture::start("127.0.0.1:0", 764824073, PeerOptions::default()).unwrap();

    let (progress, stages) = catch_up(&config, &mainnet, &domain);

    assert!(stages.ended("pull"));
    stages.teardown();

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(failure.refused, "{failure}");
    assert_eq!(mainnet.handshakes(), 1);
    assert!(
        failure
            .message
            .ends_with("connecting: handshake version not accepted"),
        "{failure}"
    );
}

#[test]
fn a_connection_dropped_in_the_handshake_is_no_refusal() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let pipeline = sync(
        &config.sync,
        PREVIEW_MAGIC,
        accepting_and_closing().to_string(),
        SyncLimit::CatchUp,
        domain.clone(),
        Default::default(),
    )
    .unwrap();

    let (progress, stages) = (pipeline.progress, Stages(pipeline.tethers));

    wait_until("the pull stage ends", Duration::from_secs(30), || {
        stages.ended("pull")
    });
    stages.teardown();

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(!failure.refused, "{failure}");
    assert!(
        failure.message.ends_with(
            "connecting: handshake protocol error: error while sending or receiving data \
             through the channel: the connection closed"
        ),
        "{failure}"
    );
}

#[test]
fn a_follow_whose_peer_closes_every_tx_submission_gives_up_on_it() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_tx_submission: Some(Duration::ZERO),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until("the submit stage ends", Duration::from_secs(60), || {
        stages.ended("submit")
    });

    let pull_ended = stages.ended("pull");
    stages.teardown();

    // The pull stage's deliveries on its way to the tip may start the count
    // again once or twice; past the tip it delivers nothing more.
    assert!(!pull_ended, "only the submit stage's sessions were closed");
    assert!(peer.tx_submissions() >= 2, "one session and one retry");

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure
            .message
            .starts_with("the submit stage gave up on the upstream peer"),
        "{failure}"
    );
    assert!(
        failure.message.contains("after 2 failed attempts in a row"),
        "{failure}"
    );
}

#[test]
fn a_follow_whose_pull_keeps_delivering_keeps_retrying_tx_submission() {
    let temp = tempfile::tempdir().unwrap();

    // A second between attempts, during which the pull stage delivers the
    // blocks the peer produces.
    let (config, domain) = domain_over(temp.path(), backing_off(1, 1, 1));

    // Like a real node, the peer asks for nothing at first; the link drops
    // every session before it would.
    let peer = peer(PeerOptions {
        initial_blocks: 20,
        produce_every: Some(Duration::from_millis(100)),
        close_tx_submission: Some(Duration::from_millis(200)),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until(
        "four tx-submission sessions failed",
        Duration::from_secs(30),
        || peer.tx_submissions() > 4 || stages.any_ended(),
    );

    let ended = stages.any_ended();
    stages.teardown();

    assert!(!ended, "{:?}", progress.upstream_failure());
    assert_eq!(progress.upstream_failure(), None);
}

#[test]
fn a_tx_submission_session_the_peer_asked_in_starts_the_count_again() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));

    // Sessions 2 and 4 ask once and close; the rest close at once. Each
    // asking session starts the count again, so only sessions 5 and 6 fail
    // twice in a row.
    let peer = peer(PeerOptions {
        close_tx_submission: Some(Duration::ZERO),
        request_tx_ids_at: vec![2, 4],
        ..Default::default()
    });

    let (progress, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    wait_until("the submit stage ends", Duration::from_secs(30), || {
        stages.any_ended()
    });
    stages.teardown();

    assert_eq!(peer.tx_submissions(), 6);

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure.message.contains("after 2 failed attempts in a row"),
        "{failure}"
    );
}

#[test]
fn a_new_submit_session_offers_again_what_the_last_one_left_unacknowledged() {
    offers_again_on_a_new_session(false);
}

#[test]
fn a_new_submit_session_offers_again_on_a_persistent_mempool() {
    offers_again_on_a_new_session(true);
}

fn offers_again_on_a_new_session(persistent_mempool: bool) {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_with_mempool(temp.path(), no_backoff(10), persistent_mempool);

    let tx = dolos_testing::mempool::make_test_mempool_tx(dolos_testing::tx_sequence_to_hash(1));
    let hash = tx.hash;
    domain.mempool().receive(tx).unwrap();

    // Sessions 1 and 2 ask once and close before acknowledging the reply.
    let peer = peer(PeerOptions {
        request_tx_ids_at: vec![1, 2],
        ..Default::default()
    });

    let (_, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    wait_until("session 3 starts", Duration::from_secs(30), || {
        peer.tx_submissions() >= 3
    });
    wait_until("session 3 re-queues", Duration::from_secs(5), || {
        domain.mempool().check_status(&hash).stage == MempoolTxStage::Pending
    });
    stages.teardown();

    let offered = peer.tx_ids_offered();
    assert_eq!(offered, [(1, hash.to_vec()), (2, hash.to_vec())]);
}

/// A stale block on the mempool: nothing in it is seen on chain.
fn stale_block(domain: &DomainAdapter, slot: u64) {
    domain
        .mempool()
        .confirm(&point(slot), &[], &[], 10, 2)
        .unwrap();
}

fn put_propagated(domain: &DomainAdapter, n: u64) -> TxHash {
    let tx = dolos_testing::mempool::make_test_mempool_tx(dolos_testing::tx_sequence_to_hash(n));
    let hash = tx.hash;
    domain.mempool().receive(tx).unwrap();
    domain.mempool().mark_inflight(&[hash]).unwrap();
    hash
}

#[test]
fn a_tx_in_flight_returns_to_pending_even_if_no_connection_succeeds() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));
    let hash = put_propagated(&domain, 1);

    let (_, stages) = submit_alone(&config, closed_port().to_string(), &domain);

    wait_until("the stage gives up", Duration::from_secs(30), || {
        stages.ended("submit")
    });
    stages.teardown();

    assert_eq!(
        domain.mempool().check_status(&hash).stage,
        MempoolTxStage::Pending
    );
}

#[test]
fn blocks_during_an_outage_do_not_drop_a_tx_left_in_flight() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));
    let hash = put_propagated(&domain, 1);

    let (_, stages) = submit_alone(&config, closed_port().to_string(), &domain);

    wait_until("the stage gives up", Duration::from_secs(30), || {
        stages.ended("submit")
    });
    stages.teardown();

    for slot in 1..=4 {
        stale_block(&domain, slot);
    }

    assert_eq!(domain.mempool().dump_finalized(0, 10).items.len(), 0);
    assert_eq!(domain.mempool().peek_pending()[0].hash, hash);
}

/// Each element is a session: the ids offered in it, in order.
fn offers_by_session(peer: &PeerFixture) -> Vec<Vec<Vec<u8>>> {
    peer.tx_ids_offered()
        .into_iter()
        .chunk_by(|(session, _)| *session)
        .into_iter()
        .map(|(_, ids)| ids.map(|(_, id)| id).collect())
        .collect()
}

fn a_tx_whose_offers_end_sessions_leaves_the_queue(persistent_mempool: bool) {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_with_mempool(temp.path(), no_backoff(100), persistent_mempool);
    let mempool = domain.mempool();

    let make =
        |n| dolos_testing::mempool::make_test_mempool_tx(dolos_testing::tx_sequence_to_hash(n));
    let (poison, other) = (make(1), make(2));
    let (poison_hash, other_hash) = (poison.hash, other.hash);
    mempool.receive(poison).unwrap();
    mempool.receive(other).unwrap();

    let peer = peer(PeerOptions {
        close_at_offer_of: Some(poison_hash.to_vec()),
        tx_ids_per_request: 5,
        ..Default::default()
    });

    let (_, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    let (first, later) = (poison_hash.to_vec(), other_hash.to_vec());

    // Session 4 starts only after a re-queue that passed over the poison.
    wait_until("session 4 starts", Duration::from_secs(30), || {
        peer.tx_submissions() >= 4
    });
    wait_until(
        "the other tx is acknowledged",
        Duration::from_secs(5),
        || mempool.check_status(&other_hash).stage == MempoolTxStage::Acknowledged,
    );

    // Each offer of the poison ends its session. Once suspect, a tx goes alone,
    // so the other one is acknowledged instead of ending with it.
    let expected = [
        vec![first.clone(), later.clone()],
        vec![first.clone()],
        vec![later.clone(), first.clone()],
    ];
    assert_eq!(offers_by_session(&peer), expected);
    assert_eq!(
        mempool.check_status(&poison_hash).stage,
        MempoolTxStage::Propagated
    );

    // The normal drop takes it, and it isn't offered again.
    for slot in 1..=2 {
        mempool
            .confirm(&point(slot), &[other_hash], &[], 10, 2)
            .unwrap();
    }
    stages.teardown();

    assert_eq!(offers_by_session(&peer), expected);
    let finalized = mempool.dump_finalized(0, 10).items;
    assert_eq!(finalized.len(), 1);
    assert_eq!(finalized[0].hash, poison_hash);
    assert_eq!(finalized[0].stage, MempoolTxStage::Dropped);
}

#[test]
fn a_tx_whose_offers_end_sessions_leaves_the_queue_and_holds_nothing_back() {
    a_tx_whose_offers_end_sessions_leaves_the_queue(false);
}

#[test]
fn a_tx_whose_offers_end_sessions_leaves_a_persistent_mempool() {
    a_tx_whose_offers_end_sessions_leaves_the_queue(true);
}

/// As a real node behaves: `poison` is fetched and only then ends the session,
/// after the node has already asked for more. `poison` is queued first and has
/// the lower hash, so it comes first on either backend.
fn a_tx_whose_body_ends_sessions_spares_the_one_behind_it(persistent_mempool: bool) {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_with_mempool(temp.path(), no_backoff(100), persistent_mempool);
    let mempool = domain.mempool();

    let make =
        |n| dolos_testing::mempool::make_test_mempool_tx(dolos_testing::tx_sequence_to_hash(n));
    let (poison, other) = {
        let (a, b) = (make(1), make(2));
        if a.hash < b.hash {
            (a, b)
        } else {
            (b, a)
        }
    };
    let (poison_hash, other_hash) = (poison.hash, other.hash);
    mempool.receive(poison).unwrap();
    mempool.receive(other).unwrap();

    let peer = peer(PeerOptions {
        close_at_body_of: Some(poison_hash.to_vec()),
        tx_ids_per_request: 5,
        ..Default::default()
    });

    let (_, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    wait_until("session 4 starts", Duration::from_secs(30), || {
        peer.tx_submissions() >= 4
    });
    wait_until(
        "the other tx is acknowledged",
        Duration::from_secs(5),
        || mempool.check_status(&other_hash).stage == MempoolTxStage::Acknowledged,
    );

    let (first, later) = (poison_hash.to_vec(), other_hash.to_vec());
    let expected = [
        vec![first.clone(), later.clone()],
        vec![first.clone()],
        vec![later.clone(), first.clone()],
    ];
    assert_eq!(offers_by_session(&peer), expected);
    assert_eq!(
        mempool.check_status(&poison_hash).stage,
        MempoolTxStage::Propagated
    );

    for slot in 1..=2 {
        mempool
            .confirm(&point(slot), &[other_hash], &[], 10, 2)
            .unwrap();
    }
    stages.teardown();

    assert_eq!(offers_by_session(&peer), expected);
    let finalized = mempool.dump_finalized(0, 10).items;
    assert_eq!(finalized.len(), 1);
    assert_eq!(finalized[0].hash, poison_hash);
    assert_eq!(finalized[0].stage, MempoolTxStage::Dropped);
}

#[test]
fn a_tx_whose_body_ends_sessions_spares_the_one_behind_it_on_the_ephemeral_mempool() {
    a_tx_whose_body_ends_sessions_spares_the_one_behind_it(false);
}

#[test]
fn a_tx_whose_body_ends_sessions_spares_the_one_behind_it_on_a_persistent_mempool() {
    a_tx_whose_body_ends_sessions_spares_the_one_behind_it(true);
}

/// `honest` has two offers behind it when fresh `poison` comes first: the node
/// asks for more before it judges the poison, and a third offer then would
/// cost `honest` its last one for a session already ending.
fn a_counted_tx_behind_a_poison_is_judged(persistent_mempool: bool) {
    use dolos_testing::mempool::make_test_mempool_tx_spending as spending;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_with_mempool(temp.path(), no_backoff(100), persistent_mempool);
    let mempool = domain.mempool();

    let poison = spending(&[dolos_testing::tx_sequence_to_hash(1)], 1);
    let honest = spending(&[dolos_testing::tx_sequence_to_hash(2)], 2);
    let (poison_hash, honest_hash) = (poison.hash, honest.hash);
    let honest_body = honest.payload.1.clone();

    // As after a session that ended: the re-queue puts `honest` behind `poison`.
    mempool.receive(poison).unwrap();
    mempool.receive(honest).unwrap();
    mempool.mark_inflight(&[honest_hash]).unwrap();

    let peer = peer(PeerOptions {
        close_at_body_of: Some(poison_hash.to_vec()),
        tx_ids_per_request: 3,
        ..Default::default()
    });

    let submit = submit::Stage::new(
        peer.address().to_string(),
        PREVIEW_MAGIC,
        mempool.clone(),
        &config.sync.retry,
        Arc::default(),
    );
    submit.count_offers(&[honest_hash, honest_hash]);
    let tether = gasket::runtime::spawn_stage(submit, define_gasket_policy(&config.sync.retry));
    let stages = Stages(vec![tether]);

    wait_until("session 4 starts", Duration::from_secs(30), || {
        peer.tx_submissions() >= 4
    });
    wait_until(
        "the honest tx is acknowledged",
        Duration::from_secs(5),
        || mempool.check_status(&honest_hash).stage == MempoolTxStage::Acknowledged,
    );

    let (poison_id, honest_id) = (poison_hash.to_vec(), honest_hash.to_vec());
    let expected = vec![
        (1, vec![poison_id.clone()]),
        (1, vec![]),
        (2, vec![honest_id.clone()]),
        (2, vec![]),
        (2, vec![poison_id.clone()]),
        (2, vec![]),
        (3, vec![poison_id.clone()]),
        (3, vec![]),
    ];
    assert_eq!(peer.tx_id_replies(), expected);
    assert!(peer
        .tx_bodies_served()
        .contains(&(vec![honest_id], vec![honest_body])));
    assert_eq!(
        mempool.check_status(&poison_hash).stage,
        MempoolTxStage::Propagated
    );

    for slot in 1..=2 {
        mempool
            .confirm(&point(slot), &[honest_hash], &[], 10, 2)
            .unwrap();
    }
    stages.teardown();

    assert_eq!(peer.tx_id_replies(), expected);
    let finalized = mempool.dump_finalized(0, 10).items;
    assert_eq!(finalized.len(), 1);
    assert_eq!(finalized[0].hash, poison_hash);
    assert_eq!(finalized[0].stage, MempoolTxStage::Dropped);
}

#[test]
fn a_counted_tx_behind_a_poison_is_judged_on_the_ephemeral_mempool() {
    a_counted_tx_behind_a_poison_is_judged(false);
}

#[test]
fn a_counted_tx_behind_a_poison_is_judged_on_a_persistent_mempool() {
    a_counted_tx_behind_a_poison_is_judged(true);
}

/// A healthy session keeps its batches: a first offer holds nothing back. Each
/// reply stays within what was asked, and each id asked for gets its body.
#[test]
fn a_node_that_judges_each_offer_gets_every_tx_in_one_session() {
    use dolos_testing::mempool::make_test_mempool_tx_spending as spending;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(10));
    let mempool = domain.mempool();

    let txs = [1, 2, 3, 4, 5].map(|n| spending(&[dolos_testing::tx_sequence_to_hash(n)], n));
    let ids = txs.clone().map(|tx| tx.hash.to_vec());
    let bodies = txs.clone().map(|tx| tx.payload.1);
    let hashes = txs.clone().map(|tx| tx.hash);
    for tx in txs {
        mempool.receive(tx).unwrap();
    }

    let peer = peer(PeerOptions {
        close_at_body_of: Some(dolos_testing::tx_sequence_to_hash(9).to_vec()),
        tx_ids_per_request: 2,
        ..Default::default()
    });

    let (_, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    wait_until("all are acknowledged", Duration::from_secs(30), || {
        hashes
            .iter()
            .all(|hash| mempool.check_status(hash).stage == MempoolTxStage::Acknowledged)
    });
    stages.teardown();

    assert_eq!(offers_by_session(&peer), [ids.to_vec()]);
    assert_eq!(peer.tx_submissions(), 1);
    assert_eq!(
        peer.tx_id_replies(),
        [
            (1, ids[..2].to_vec()),
            (1, ids[2..4].to_vec()),
            (1, ids[4..].to_vec()),
            (1, vec![]),
        ]
    );
    assert_eq!(
        peer.tx_bodies_served(),
        [
            (ids[..2].to_vec(), bodies[..2].to_vec()),
            (ids[2..4].to_vec(), bodies[2..4].to_vec()),
            (ids[4..].to_vec(), bodies[4..].to_vec()),
        ]
    );
}

#[test]
fn a_child_is_offered_after_its_parent_whichever_was_queued_first() {
    a_child_is_offered_after_its_parent(false);
}

#[test]
fn a_blocking_first_request_offers_a_child_after_its_parent() {
    a_child_is_offered_after_its_parent(true);
}

fn a_child_is_offered_after_its_parent(blocking_tx_ids_request: bool) {
    use dolos_testing::mempool::make_test_mempool_tx_spending as spending;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(10));
    let mempool = domain.mempool();

    let unrelated = spending(&[dolos_testing::tx_sequence_to_hash(1)], 1);
    let parent = spending(&[dolos_testing::tx_sequence_to_hash(2)], 2);
    let child = spending(&[parent.hash, dolos_testing::tx_sequence_to_hash(3)], 3);
    let grandchild = spending(&[child.hash, parent.hash], 4);

    let ids = [&unrelated, &parent, &child, &grandchild].map(|tx| tx.hash.to_vec());

    // As after a re-queue: what was in flight went behind what wasn't.
    for tx in [grandchild, unrelated, child, parent] {
        mempool.receive(tx).unwrap();
    }

    let peer = peer(PeerOptions {
        request_tx_ids_at: vec![1],
        blocking_tx_ids_request,
        tx_ids_per_request: 10,
        ..Default::default()
    });

    let (_, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    wait_until("the offer arrives", Duration::from_secs(30), || {
        !peer.tx_ids_offered().is_empty()
    });
    stages.teardown();

    assert_eq!(offers_by_session(&peer), [ids.to_vec()]);
}

#[test]
fn a_submit_stage_whose_peer_is_unreachable_gives_up_on_it() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(1));

    let (progress, stages) = submit_alone(&config, closed_port().to_string(), &domain);

    wait_until("the submit stage ends", Duration::from_secs(30), || {
        stages.any_ended()
    });
    stages.teardown();

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure
            .message
            .starts_with("the submit stage gave up on the upstream peer"),
        "{failure}"
    );
    assert!(
        failure.message.contains(
            "after 2 failed attempts in a row; the last: connecting: error connecting bearer"
        ),
        "{failure}"
    );
}

#[test]
fn a_tx_submission_session_the_peer_closed_closes_its_connection() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), backing_off(20, 1, 1));

    let peer = peer(PeerOptions {
        close_tx_submission: Some(Duration::ZERO),
        close_with_fin: true,
        ..Default::default()
    });

    let (_progress, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    // A stage that gives up closes its connections with it, so only the
    // count before that shows they close as their sessions end.
    wait_until(
        "the node closed the first three sessions",
        Duration::from_secs(30),
        || peer.closed_by_node() >= 3 || stages.any_ended(),
    );

    let ended = stages.any_ended();
    stages.teardown();

    assert!(!ended, "the submit stage gave up first");
}

#[test]
fn a_submit_stage_waiting_for_txs_reconnects_once_its_connection_ends() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    // Session 1 asks with nothing to offer, then closes the connection.
    let peer = peer(PeerOptions {
        request_tx_ids_at: vec![1],
        blocking_tx_ids_request: true,
        close_unanswered_after: Some(Duration::from_millis(100)),
        ..Default::default()
    });

    let (progress, stages) = submit_alone(&config, peer.address().to_string(), &domain);

    // The keep-alive loop pings every 20 seconds.
    wait_until("the stage reconnects", Duration::from_secs(45), || {
        peer.tx_submissions() >= 2 || stages.any_ended()
    });

    let ended = stages.any_ended();
    stages.teardown();

    assert!(!ended, "{:?}", progress.upstream_failure());
    assert!(peer.tx_id_replies().is_empty());
}

#[test]
fn a_follow_at_the_tip_whose_peer_drops_idle_sessions_keeps_reconnecting() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    // Reaching the tip is a delivery: every session does, before the peer
    // drops it, so none counts. An empty chain leaves no block to fetch
    // inside the drop's window.
    let peer = peer(PeerOptions {
        close_after_await: Some(Duration::from_millis(50)),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until(
        "four sessions reach the tip",
        Duration::from_secs(30),
        || peer.intersects() >= 4 || stages.any_ended(),
    );

    let ended = stages.any_ended();
    stages.teardown();

    assert!(!ended, "{:?}", progress.upstream_failure());
    assert_eq!(progress.upstream_failure(), None);
}

#[test]
fn a_block_that_fails_to_apply_ends_a_catch_up_without_success() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 50,
        corrupt_body: Some(10),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);

    assert!(stages.ended("apply"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(progress.upstream_failure(), None);
    assert_eq!(state_cursor(&domain).map(|cursor| cursor.slot()), Some(9));
}

#[test]
fn the_apply_stage_ends_a_catch_up_once_a_target_it_holds_is_fixed() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));
    let peer = peer(PeerOptions {
        initial_blocks: 20,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();
    assert!(progress.succeeded(SyncLimit::CatchUp));

    // Past its first housekeeping round, no event reaches it and the next
    // is an hour away: only the target's wake can end it.
    let progress = Arc::new(SyncProgress::default());
    let (_feed, stages) = apply_alone(&domain, &progress);

    wait_until(
        "the first housekeeping round is over",
        Duration::from_secs(10),
        || stages.housekeeping_rounds() >= 1,
    );
    assert!(!stages.any_ended());

    assert!(progress.fix_target(peer.tip()));

    wait_until("the apply stage ends", Duration::from_secs(10), || {
        stages.any_ended()
    });
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));
}

/// Blocks at slots `1..n`, then a pair at slot `n`: the twin, like a Byron
/// epoch boundary block, and the tip chained on it, like the epoch's first
/// block.
fn chain_ending_in_twins(n: u64) -> (Vec<RawBlock>, ChainPoint, ChainPoint) {
    let mut blocks = Vec::new();
    let mut parent = None;

    for slot in 1..n {
        let (point, block) = make_conway_block_with_prev(slot, parent, slot);
        parent = point.hash();
        blocks.push(block);
    }

    let (twin, twin_block) = make_conway_block_with_prev(n, parent, n);
    let (tip, tip_block) = make_conway_block_with_prev(n, twin.hash(), n + 1);
    blocks.extend([twin_block, tip_block]);

    (blocks, twin, tip)
}

#[test]
fn a_target_whose_slot_twin_sorts_after_it_in_the_wal_is_committed() {
    let temp = tempfile::tempdir().unwrap();
    let (_, domain) = domain_over(temp.path(), no_backoff(0));

    let (blocks, twin, target) = (5..200)
        .map(chain_ending_in_twins)
        .find(|(_, twin, tip)| twin.clone().into_bytes() > tip.clone().into_bytes())
        .expect("a pair whose twin sorts after the tip");

    let progress = Arc::new(SyncProgress::default());
    progress.fix_target(target.clone());

    let (mut feed, stages) = apply_alone(&domain, &progress);
    send_blocks(&mut feed, blocks);

    wait_until("the target is committed", Duration::from_secs(30), || {
        stages.any_ended()
    });
    stages.teardown();

    assert!(progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(state_cursor(&domain), Some(target));
    assert_eq!(
        wal_tip(&domain),
        Some(twin),
        "the WAL's last entry is the twin"
    );
}

#[test]
fn the_target_is_the_first_tip_fixed() {
    let progress = SyncProgress::default();

    assert!(progress.fix_target(point(10)));
    assert!(!progress.fix_target(point(12)));
    assert_eq!(progress.target(), Some(point(10)));
}

#[test]
fn the_target_is_committed_only_where_both_stores_stand_on_it() {
    let target = point(10);
    let at = |state: &ChainPoint, wal_tip: &ChainPoint, holds: bool| {
        committed(&target, Some(state), Some(wal_tip), holds)
    };

    assert!(at(&target, &target, true));

    // Short of it, past it, or on one store only.
    assert!(!at(&point(9), &point(9), false));
    assert!(!at(&point(11), &point(11), true));
    assert!(!at(&target, &point(11), true));
    assert!(!at(&point(9), &target, true));
    assert!(!committed(&target, None, None, false));

    // A rollback below the target moves the stores off it, the target stays.
    assert!(!at(&point(5), &point(5), false));

    // A twin in the target's slot, like a Byron epoch boundary block before
    // the epoch's first block, can be the WAL's last entry.
    let twin = ChainPoint::Specific(10, dolos_testing::blocks::slot_to_hash(1010));
    assert!(at(&target, &twin, true));
    assert!(!at(&twin, &twin, true), "the state stands on the twin");
    assert!(!at(&target, &twin, false), "the WAL lacks the target");

    // Origin, while no block is applied.
    let origin = ChainPoint::Origin;
    assert!(committed(&origin, None, None, false));
    assert!(committed(&origin, None, Some(&origin), true));
    assert!(!committed(&origin, Some(&target), Some(&target), false));
}

#[test]
fn a_session_cause_says_what_the_multiplexer_saw() {
    use pallas::network::miniprotocols::chainsync::ClientError;
    use pallas::network::multiplexer::Error as Plexer;

    let cause = |error: ClientError| retry::Failure::new("chain-sync failed", &error).to_string();
    let channel = "chain-sync failed: error while sending or receiving data through the channel";

    assert_eq!(
        cause(ClientError::Plexer(Plexer::Decoding("bad tag".into()))),
        format!("{channel}: a message did not decode: bad tag")
    );
    assert_eq!(
        cause(ClientError::Plexer(Plexer::BearerIo(
            std::io::ErrorKind::ConnectionReset.into()
        ))),
        format!("{channel}: the connection failed: connection reset")
    );
    assert_eq!(
        cause(ClientError::Plexer(Plexer::AgentDequeue)),
        format!("{channel}: the connection closed")
    );
    assert_eq!(
        cause(ClientError::IntersectionNotFound),
        "chain-sync failed: no intersection point found"
    );

    let fetched = retry::Failure::new(
        "block-fetch failed",
        &pallas::network::miniprotocols::blockfetch::ClientError::Plexer(Plexer::AgentDequeue),
    );
    assert!(
        fetched.to_string().ends_with(": the connection closed"),
        "{fetched}"
    );

    let submitted = retry::Failure::new(
        "waiting for the peer's first request",
        &pallas::network::miniprotocols::txsubmission::Error::Plexer(Plexer::AgentDequeue),
    );
    assert!(
        submitted.to_string().ends_with(": the connection closed"),
        "{submitted}"
    );

    let leios_closed = retry::Failure::new(
        "leios-fetch failed",
        &pallas::network::miniprotocols::leiosfetch::ClientError::Plexer(Plexer::AgentDequeue),
    );
    assert_eq!(
        leios_closed.to_string(),
        "leios-fetch failed: error while sending or receiving data through the multiplexer: the \
         connection closed"
    );

    let leios_decode = retry::Failure::new(
        "leios-fetch failed",
        &pallas::network::miniprotocols::leiosfetch::ClientError::Plexer(Plexer::Decoding(
            "bad cbor".into(),
        )),
    );
    assert_eq!(
        leios_decode.to_string(),
        "leios-fetch failed: error while sending or receiving data through the multiplexer: a \
         message did not decode: bad cbor"
    );
}

#[tokio::test]
async fn only_a_delivery_since_the_last_failure_starts_the_count_again() {
    let progress = Arc::new(SyncProgress::default());
    let attempts = retry::Attempts::new("pull", "peer".into(), no_backoff(1), progress.clone());
    let failure = || retry::Failure::message("the session failed".into());

    progress.note_delivery();
    assert!(attempts.failed(failure()).await.is_ok());

    progress.note_delivery();
    assert!(attempts.failed(failure()).await.is_ok());
    assert!(attempts.failed(failure()).await.is_err());

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(
        failure.message.contains("after 2 failed attempts in a row"),
        "{failure}"
    );
}

#[test]
fn retries_back_off_as_configured() {
    let retry = RetryConfig::default();

    assert_eq!(retry::backoff(&retry, 1), Duration::from_secs(4));
    assert_eq!(retry::backoff(&retry, 4), Duration::from_secs(32));
    assert_eq!(retry::backoff(&retry, 5), Duration::from_secs(60));
    assert_eq!(retry::backoff(&retry, 1000), Duration::from_secs(60));
}

#[test]
fn the_tip_lag_is_the_clock_minus_the_tip_slot_time() {
    use pallas::interop::utxorpc::LedgerContext as _;
    use std::time::UNIX_EPOCH;

    let temp = tempfile::tempdir().unwrap();
    let (_, domain) = domain_over(temp.path(), no_backoff(0));

    let recorder = dolos_testing::metrics::MetricsRecorder::default();
    let now = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    let progress = Arc::new(SyncProgress::default());
    let gauges =
        metrics::SyncGauges::over_on(&recorder.meter("test"), &progress, &domain, move || now);

    // An empty store has no tip, so no lag.
    let points = recorder.collect();
    assert_eq!(points.value("dolos.sync.tip.lag", &[]), None);
    assert_eq!(points.value("dolos.sync.caught_up", &[]), Some(0.0));

    let mut parent = None;
    for slot in 1..=3 {
        let (point, block) = make_conway_block_with_prev(slot, parent, slot);
        parent = point.hash();
        domain.roll_forward(block).unwrap();
    }

    let tip_time = domain.get_slot_timestamp(3).unwrap();
    assert_eq!(
        recorder.collect().value("dolos.sync.tip.lag", &[]),
        Some(2_000_000_000.0 - tip_time as f64)
    );

    // The gauges report nothing once dropped.
    drop(gauges);
    let points = recorder.collect();
    assert_eq!(points.value("dolos.sync.caught_up", &[]), None);
}

/// The distinct states `progress` passes through, sampled every millisecond
/// until it reaches `last` or a minute passes.
fn states_until(progress: &SyncProgress, last: SyncState) -> Vec<SyncState> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seen = vec![progress.state()];

    while seen.last() != Some(&last) {
        assert!(Instant::now() < deadline, "timed out at {seen:?}");
        std::thread::sleep(Duration::from_millis(1));

        let state = progress.state();
        if seen.last() != Some(&state) {
            seen.push(state);
        }
    }

    seen
}

#[test]
fn the_state_moves_from_starting_through_catching_up_to_following() {
    let temp = tempfile::tempdir().unwrap();
    let (mut config, domain) = domain_over(temp.path(), no_backoff(0));

    // One block per request, so the catch-up spans many round trips, and an
    // intersection held long enough to see the start.
    config.sync.pull_batch_size = 1;

    let peer = peer(PeerOptions {
        initial_blocks: 200,
        intersect_delay: Some(Duration::from_millis(300)),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    let seen = states_until(&progress, SyncState::Following);
    assert_eq!(
        seen,
        [
            SyncState::Starting,
            SyncState::CatchingUp,
            SyncState::Following
        ]
    );

    assert_eq!(progress.upstream_tip_slot(), Some(peer.tip().slot()));
    assert!(progress.heard_at().is_some());
    assert!(progress.advanced_at().is_some());

    stages.teardown();
}

#[test]
fn a_session_that_ends_leaves_the_upstream_lost_until_the_next_opens() {
    let temp = tempfile::tempdir().unwrap();
    let (mut config, domain) = domain_over(temp.path(), backing_off(5, 1, 1));

    // One block per request, so the first session delivers blocks before it
    // ends after a few headers, and reconnects at once. Every intersection
    // succeeds, held long enough to see the start and the reconnection: only
    // the session's end can report the upstream lost.
    config.sync.pull_batch_size = 1;

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_first_session_after_headers: Some(5),
        intersect_delay: Some(Duration::from_millis(300)),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    let seen = states_until(&progress, SyncState::UpstreamLost);
    assert_eq!(seen.first(), Some(&SyncState::Starting));
    assert!(
        progress.deliveries() > 0,
        "the session that ended delivered blocks"
    );

    let seen = states_until(&progress, SyncState::Following);
    assert_eq!(peer.intersects(), 2, "one reconnection");
    assert!(
        !seen.contains(&SyncState::Starting),
        "a session that ended never starts again: {seen:?}"
    );

    stages.teardown();
}

#[test]
fn an_unreachable_upstream_is_lost_from_the_first_attempt() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), backing_off(5, 1, 1));

    let pipeline = sync(
        &config.sync,
        PREVIEW_MAGIC,
        closed_port().to_string(),
        SyncLimit::Follow,
        domain.clone(),
        Default::default(),
    )
    .unwrap();

    let progress = pipeline.progress;
    let stages = Stages(pipeline.tethers);

    wait_until("the upstream is lost", Duration::from_secs(10), || {
        progress.state() == SyncState::UpstreamLost
    });

    assert_eq!(progress.upstream_tip_slot(), None);
    assert_eq!(progress.heard_at(), None);
    assert_eq!(progress.advanced_at(), None);

    stages.teardown();
}

#[test]
fn an_answer_at_the_tip_is_no_progress_until_the_stores_hold_it() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 5,
        ..Default::default()
    });

    let progress = Arc::new(SyncProgress::over(&domain).unwrap());

    let mut pull = pull::Stage::new(
        &config.sync,
        peer.address().to_string(),
        PREVIEW_MAGIC,
        SyncLimit::Follow,
        progress.clone(),
        domain.wal().clone(),
        domain.archive().clone(),
    );

    // Nothing applies what the stage pulls, as if the apply stage hung.
    let (to_apply, _unread) = gasket::messaging::tokio::mpsc_channel(50);
    pull.downstream.connect(to_apply);

    let policy = define_gasket_policy(&config.sync.retry);
    let stages = Stages(vec![gasket::runtime::spawn_stage(pull, policy)]);

    wait_until("the pull reaches the tip", Duration::from_secs(10), || {
        progress.target().is_some()
    });

    assert_eq!(progress.upstream_tip_slot(), Some(peer.tip().slot()));
    assert!(progress.heard_at().is_some());
    assert_eq!(progress.advanced_at(), None);

    // The status file reads the same: the upstream heard, the pipeline never
    // advanced.
    let status = health::Pipeline::new(&progress, &domain).report();
    assert_eq!(status.state, SyncState::CatchingUp);
    assert_eq!(status.local_tip_slot, None);
    assert_eq!(status.upstream_tip_slot, Some(peer.tip().slot()));
    assert_eq!(status.lag_slots, Some(peer.tip().slot()));
    assert!(status.heard_unix_ms.is_some());
    assert_eq!(status.advanced_unix_ms, None);

    stages.teardown();
}

#[test]
fn a_node_already_at_the_tip_advances_on_the_upstream_answer() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 5,
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);
    wait_until("the first run follows", Duration::from_secs(60), || {
        progress.state() == SyncState::Following
    });
    stages.teardown();

    // Nothing is left to apply: the upstream's answer at its tip is the
    // progress.
    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);
    wait_until("the second run advances", Duration::from_secs(60), || {
        progress.advanced_at().is_some() && progress.state() == SyncState::Following
    });

    assert_eq!(
        state_cursor(&domain).map(|cursor| cursor.slot()),
        Some(peer.tip().slot())
    );

    stages.teardown();
}

#[test]
fn an_emulator_upstream_is_followed_from_its_first_block() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    // The emulator produces its first block as soon as it runs, so the state
    // before it is read off a progress of the same kind.
    assert_eq!(
        SyncProgress::emulated(&domain).unwrap().state(),
        SyncState::Starting
    );

    let pipeline = devnet(
        &EmulatorConfig {
            block_production_interval: 1,
        },
        domain.clone(),
        &config.sync.retry,
        Default::default(),
    )
    .unwrap();

    let progress = pipeline.progress;
    let stages = Stages(pipeline.tethers);

    wait_until(
        "the first block is applied",
        Duration::from_secs(30),
        || progress.advanced_at().is_some(),
    );

    assert_eq!(progress.state(), SyncState::Following);

    let applied = state_cursor(&domain).expect("a block is applied").slot();
    assert!(
        progress
            .upstream_tip_slot()
            .is_some_and(|tip| tip >= applied),
        "{:?} against {applied}",
        progress.upstream_tip_slot()
    );
    assert!(progress.heard_at().is_some());

    stages.teardown();
}

fn unix_millis(time: Option<SystemTime>) -> Option<u64> {
    time.map(|time| time.duration_since(UNIX_EPOCH).unwrap().as_millis() as u64)
}

#[test]
fn a_following_sync_keeps_its_tips_and_its_advance_in_the_status_file() {
    let temp = tempfile::tempdir().unwrap();
    let (mut config, domain) = domain_over(temp.path(), no_backoff(0));
    config.health.write_interval_seconds = NonZeroU64::new(1).unwrap();

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        ..Default::default()
    });
    let tip = peer.tip();

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until("the stores follow the tip", Duration::from_secs(60), || {
        progress.state() == SyncState::Following && state_cursor(&domain).as_ref() == Some(&tip)
    });

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();

    let lock = health::StatusLock::acquire(&config.status_lock_path()).unwrap();
    let file = health::StatusFile::keep(
        &config,
        lock,
        health::Command::Daemon,
        Some(Box::new(health::Pipeline::new(&progress, &domain))),
    )
    .unwrap();

    let first = health::read(file.path()).unwrap();
    let sync = first.sync.clone().expect("a syncing node reports its sync");

    assert_eq!(sync.state, SyncState::Following);
    assert_eq!(sync.local_tip_slot, Some(tip.slot()));
    assert_eq!(sync.upstream_tip_slot, Some(tip.slot()));
    assert_eq!(sync.lag_slots, Some(0));
    assert!(sync.heard_unix_ms.is_some());
    assert!(sync.advanced_unix_ms.is_some());
    assert_eq!(sync.advanced_unix_ms, unix_millis(progress.advanced_at()));

    // Nothing new upstream: the writes move on while the advance holds.
    let mut later = None;
    wait_until("the file is rewritten", Duration::from_secs(10), || {
        later = health::read(file.path())
            .ok()
            .filter(|later| later.written_unix_ms >= first.written_unix_ms + 1500);
        later.is_some()
    });

    let later = later.unwrap().sync.unwrap();
    assert_eq!(later.state, SyncState::Following);
    assert_eq!(later.advanced_unix_ms, sync.advanced_unix_ms);

    drop(file);
    stages.teardown();
}

// Leios-certified blocks (pull stage + LeiosFetch + apply stage)

fn dijkstra_domain(root: &Path, retry: RetryConfig) -> (RootConfig, DomainAdapter) {
    let mut config = RootConfig::new(ChainConfig::known("preview"));
    config.storage.path = root.to_path_buf();
    config.storage.state = StateStoreConfig::ephemeral();
    config.storage.archive = ArchiveStoreConfig::ephemeral();
    config.sync.retry = retry;

    let mut genesis = dolos_cardano::networks::PREVIEW.genesis();
    genesis.force_protocol = Some(12);
    let domain = DomainBuilder::new(&config, Arc::new(genesis))
        .build()
        .unwrap();

    (config, domain)
}

fn dijkstra_addr(seed: u8) -> Vec<u8> {
    use pallas::ledger::addresses::{
        Address, Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
    };

    Address::Shelley(ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::Key([seed; 28].into()),
        ShelleyDelegationPart::Key([seed.wrapping_add(0x40); 28].into()),
    ))
    .to_vec()
}

/// Build a valid four-element Dijkstra `block_transaction` spending `inputs`
/// and producing one coin output at `addr_seed`, optionally carrying `pad`
/// bytes of auxiliary metadata to control serialized size.
fn make_dijkstra_raw_tx(
    inputs: Vec<(pallas::crypto::hash::Hash<32>, u64)>,
    addr_seed: u8,
    coin: u64,
    pad: usize,
) -> (TxHash, Vec<u8>) {
    use pallas::codec::minicbor;
    use pallas::codec::utils::{Bytes, KeepRaw, MaybeIndefArray, Nullable};
    use pallas::ledger::primitives::{alonzo, babbage, conway, dijkstra, TransactionInput};
    use pallas::ledger::traverse::{Era, MultiEraTx};

    let output = dijkstra::TransactionOutput::PostAlonzo(KeepRaw::from(
        babbage::GenPostAlonzoTransactionOutput {
            address: dijkstra_addr(addr_seed).into(),
            value: conway::Value::Coin(coin),
            datum_option: None,
            script_ref: None,
        },
    ));

    let auxiliary_data = if pad > 0 {
        let chunks = (0..pad.div_ceil(64))
            .map(|i| {
                let len = (pad - i * 64).min(64);
                alonzo::Metadatum::Bytes(Bytes::from(vec![addr_seed; len]))
            })
            .collect();
        let aux = dijkstra::AuxiliaryData::Shelley(
            [(1u64, alonzo::Metadatum::Array(chunks))]
                .into_iter()
                .collect(),
        );
        Nullable::Some(KeepRaw::from(aux))
    } else {
        Nullable::Null
    };

    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(
                inputs
                    .into_iter()
                    .map(|(transaction_id, index)| TransactionInput {
                        transaction_id,
                        index,
                    })
                    .collect::<Vec<_>>(),
            ),
            outputs: MaybeIndefArray::Def(vec![output]),
            fee: 200_000,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: None,
            script_data_hash: None,
            collateral: None,
            guards: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: None,
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
            sub_transactions: None,
            required_top_level_guards: None,
            direct_deposits: None,
            account_balance_intervals: None,
            starting_account_balance_intervals: None,
        }),
        transaction_witness_set: KeepRaw::from(dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: None,
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: None,
        }),
        auxiliary_data,
        success: true,
    };

    let raw = minicbor::to_vec(&tx).unwrap();
    let decoded = MultiEraTx::decode_for_era(Era::Dijkstra, &raw).unwrap();
    (decoded.hash(), raw)
}

fn archived_tx_hashes(domain: &DomainAdapter, slot: u64) -> Vec<TxHash> {
    let body = domain
        .archive()
        .get_block_by_slot(&slot)
        .unwrap()
        .expect("block stored in archive");
    let block = pallas::ledger::traverse::MultiEraBlock::decode(&body).unwrap();
    assert!(block.leios_certificate().is_some());
    block.txs().iter().map(|tx| tx.hash()).collect()
}

fn wal_tx_hashes(domain: &DomainAdapter, point: &ChainPoint) -> Vec<TxHash> {
    let entry = domain
        .wal()
        .read_entry(point)
        .unwrap()
        .expect("block stored in WAL");
    let block = pallas::ledger::traverse::MultiEraBlock::decode(&entry.block).unwrap();
    block.txs().iter().map(|tx| tx.hash()).collect()
}

#[test]
fn a_certified_block_inlines_endorser_txs_spends_their_output_and_undoes_on_rollback() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

    let (tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (tx_b_hash, tx_b) = make_dijkstra_raw_tx(vec![], 2, 3_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a, &tx_b]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (tx_spend_hash, tx_spend) = make_dijkstra_raw_tx(vec![(tx_a_hash, 0)], 3, 4_800_000, 0);
    let (p3, b3) = make_dijkstra_block_with_raw_txs(3, 3, p2.hash(), &[&tx_spend], false, None);

    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);
    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2, b3],
        endorser_blocks: [(
            eb_key,
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![tx_a, tx_b],
            },
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until("block 3 is committed", Duration::from_secs(30), || {
        state_cursor(&domain).as_ref() == Some(&p3) || stages.any_ended()
    });
    assert!(
        !stages.any_ended(),
        "sync failed: {:?}",
        progress.upstream_failure()
    );

    assert_eq!(archived_tx_hashes(&domain, 2), [tx_a_hash, tx_b_hash]);
    assert_eq!(wal_tx_hashes(&domain, &p2), [tx_a_hash, tx_b_hash]);

    let ref_a = TxoRef(tx_a_hash, 0);
    let ref_b = TxoRef(tx_b_hash, 0);
    let ref_spend = TxoRef(tx_spend_hash, 0);
    let utxos = domain
        .state()
        .get_utxos(vec![ref_a.clone(), ref_b.clone(), ref_spend.clone()])
        .unwrap();
    assert!(
        !utxos.contains_key(&ref_a),
        "tx_a output was spent by block 3"
    );
    assert!(utxos.contains_key(&ref_b), "tx_b output is live");
    assert!(utxos.contains_key(&ref_spend), "block 3 output is live");

    // Roll back to the announcing block and verify the certifying block's
    // endorser transactions and the spending block are completely undone.
    peer.roll_back_to(&p1);

    wait_until(
        "stores roll back to the announcing block",
        Duration::from_secs(30),
        || state_cursor(&domain).as_ref() == Some(&p1) && wal_tip(&domain).as_ref() == Some(&p1),
    );
    stages.teardown();

    assert!(domain.archive().get_block_by_slot(&1).unwrap().is_some());
    assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
    assert!(domain.archive().get_block_by_slot(&3).unwrap().is_none());

    let utxos = domain
        .state()
        .get_utxos(vec![ref_a, ref_b, ref_spend])
        .unwrap();
    assert!(utxos.is_empty(), "rolled-back outputs remain: {utxos:?}");
}

#[test]
fn a_wrong_endorser_block_and_a_wrong_transaction_each_lose_the_session_and_commit_nothing() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let (tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (_p3, b3) = make_dijkstra_block_with_raw_txs(3, 3, p2.hash(), &[], false, None);

    let mut wrong_eb = eb_bytes.clone();
    *wrong_eb.last_mut().unwrap() ^= 0x01;

    let mut wrong_tx = tx_a.clone();
    *wrong_tx.last_mut().unwrap() ^= 0x01;

    let cases = [
        (
            "wrong endorser block",
            ServedEndorserBlock {
                eb_bytes: wrong_eb,
                txs: vec![tx_a.clone()],
            },
            "checking endorser block",
        ),
        (
            "wrong transaction",
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![wrong_tx],
            },
            "checking transactions",
        ),
    ];

    for (label, served, expected_cause) in cases {
        let temp = tempfile::tempdir().unwrap();
        let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

        // Commit the announcing block first so the peer sends [b2, b3] in one
        // batch after intersection at p1.
        domain.roll_forward(b1.clone()).unwrap();
        assert_eq!(state_cursor(&domain), Some(p1.clone()));

        let eb_key = ChainPoint::Specific(1, announcement.eb_hash);
        let peer = peer(PeerOptions {
            custom_blocks: vec![b1.clone(), b2.clone(), b3.clone()],
            endorser_blocks: [(eb_key, served)].into_iter().collect(),
            ..Default::default()
        });

        let (progress, stages) = catch_up(&config, &peer, &domain);
        assert!(stages.ended("pull"), "{label}");
        stages.teardown();

        assert!(!progress.succeeded(SyncLimit::CatchUp), "{label}");
        let failure = progress
            .upstream_failure()
            .unwrap_or_else(|| panic!("{label}: expected upstream failure"));
        assert!(!failure.stranded, "{label}: {failure}");
        assert!(
            failure.message.contains(expected_cause),
            "{label}: {failure}"
        );

        // Nothing from the certifying block on was sent or committed.
        assert_eq!(state_cursor(&domain), Some(p1.clone()), "{label}");
        assert_eq!(wal_tip(&domain), Some(p1.clone()), "{label}");
        assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
        assert!(domain.archive().get_block_by_slot(&3).unwrap().is_none());
        assert!(domain
            .state()
            .get_utxos(vec![TxoRef(tx_a_hash, 0)])
            .unwrap()
            .is_empty());
    }
}

#[test]
fn a_restarted_pull_reads_the_announcement_from_wal_then_from_archive() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let (tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);

    for (reset_wal, wal_only) in [(false, false), (true, false), (false, true)] {
        let temp = tempfile::tempdir().unwrap();
        let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

        // First run commits only the announcing block.
        let peer_initial = peer(PeerOptions {
            custom_blocks: vec![b1.clone()],
            ..Default::default()
        });
        let (progress, stages) = catch_up(&config, &peer_initial, &domain);
        stages.teardown();
        assert!(progress.succeeded(SyncLimit::CatchUp));
        assert_eq!(state_cursor(&domain), Some(p1.clone()));

        if reset_wal {
            let held = domain
                .wal()
                .iter_logs(None, None)
                .unwrap()
                .map(|(point, _)| point)
                .collect_vec();
            domain.wal().remove_points(&held).unwrap();
            wal_holding(&domain, std::slice::from_ref(&p1));
            assert!(domain
                .wal()
                .read_entry(&p1)
                .unwrap()
                .unwrap()
                .block
                .is_empty());
        } else {
            assert!(!domain
                .wal()
                .read_entry(&p1)
                .unwrap()
                .unwrap()
                .block
                .is_empty());
        }

        if wal_only {
            domain
                .archive()
                .truncate_front(&ChainPoint::Origin)
                .unwrap();
            assert!(domain.archive().get_block_by_slot(&1).unwrap().is_none());
        }

        // Restart the pull stage against a peer now holding the certifying block.
        let peer_next = peer(PeerOptions {
            custom_blocks: vec![b1.clone(), b2.clone()],
            endorser_blocks: [(
                eb_key.clone(),
                ServedEndorserBlock {
                    eb_bytes: eb_bytes.clone(),
                    txs: vec![tx_a.clone()],
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let (progress, stages) = catch_up(&config, &peer_next, &domain);
        stages.teardown();

        assert!(
            progress.succeeded(SyncLimit::CatchUp),
            "reset_wal={reset_wal}, wal_only={wal_only}: {:?}",
            progress.upstream_failure()
        );
        assert_eq!(state_cursor(&domain), Some(p2.clone()));
        assert_eq!(archived_tx_hashes(&domain, 2), [tx_a_hash]);
        assert!(domain
            .state()
            .get_utxos(vec![TxoRef(tx_a_hash, 0)])
            .unwrap()
            .contains_key(&TxoRef(tx_a_hash, 0)));
    }
}

#[test]
fn a_certified_block_after_an_unstored_intersection_strands_the_session() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(3));

    let (_tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (_p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);

    // Commit p1 to state, then reset the WAL to empty bytes and clear the
    // archive so neither store holds p1's block bytes.
    domain.roll_forward(b1.clone()).unwrap();
    domain
        .archive()
        .truncate_front(&ChainPoint::Origin)
        .unwrap();
    assert!(domain.archive().get_block_by_slot(&1).unwrap().is_none());
    let held = domain
        .wal()
        .iter_logs(None, None)
        .unwrap()
        .map(|(point, _)| point)
        .collect_vec();
    domain.wal().remove_points(&held).unwrap();
    wal_holding(&domain, std::slice::from_ref(&p1));

    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);
    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2],
        endorser_blocks: [(
            eb_key,
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![tx_a],
            },
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.intersects(), 1, "stranded store does not retry");
    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(failure.stranded, "{failure}");
    assert!(failure.message.contains("not stored"), "{failure}");
    assert!(failure.message.contains("dolos bootstrap"), "{failure}");
}

#[test]
fn a_pending_rollback_replacing_a_certifier_commits_the_second_with_its_transactions() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::{ChainSyncStep, ServedEndorserBlock};

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

    let (tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2a, b2a) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (p2b, b2b) = make_dijkstra_block_with_raw_txs(3, 2, p1.hash(), &[], true, None);
    assert_ne!(p2a, p2b);

    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);
    let peer = peer(PeerOptions {
        scripted_chainsync: vec![
            ChainSyncStep::RollForward(b1),
            ChainSyncStep::RollForward(b2a),
            ChainSyncStep::RollBackward(p1.clone()),
            ChainSyncStep::RollForward(b2b),
        ],
        endorser_blocks: [(
            eb_key,
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![tx_a],
            },
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    stages.teardown();

    assert!(
        progress.succeeded(SyncLimit::CatchUp),
        "{:?}",
        progress.upstream_failure()
    );
    assert_eq!(state_cursor(&domain), Some(p2b.clone()));
    assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
    assert_eq!(archived_tx_hashes(&domain, 3), [tx_a_hash]);
    assert_eq!(wal_tx_hashes(&domain, &p2b), [tx_a_hash]);
    assert!(domain
        .state()
        .get_utxos(vec![TxoRef(tx_a_hash, 0)])
        .unwrap()
        .contains_key(&TxoRef(tx_a_hash, 0)));
}

#[test]
fn a_certified_block_fetches_transactions_in_500kb_bitmap_batches() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    for tx_count in [40u8, 80] {
        let temp = tempfile::tempdir().unwrap();
        let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

        // Forty transactions stay in bitmap window 0; eighty require a second
        // window. Each transaction is about 15 KB.
        let mut hashes = Vec::with_capacity(usize::from(tx_count));
        let mut raw_txs = Vec::with_capacity(usize::from(tx_count));
        for i in 0..tx_count {
            let (h, raw) = make_dijkstra_raw_tx(vec![], i.wrapping_add(1), 2_000_000, 15_000);
            hashes.push(h);
            raw_txs.push(raw);
        }

        let refs: Vec<&[u8]> = raw_txs.iter().map(Vec::as_slice).collect();
        let (eb_bytes, announcement) = make_endorser_block(&refs);

        let (p1, b1) =
            make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
        let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
        let eb_key = ChainPoint::Specific(1, announcement.eb_hash);

        let peer = peer(PeerOptions {
            custom_blocks: vec![b1, b2],
            endorser_blocks: [(
                eb_key,
                ServedEndorserBlock {
                    eb_bytes,
                    txs: raw_txs.clone(),
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let (progress, stages) = catch_up(&config, &peer, &domain);
        stages.teardown();

        assert!(
            progress.succeeded(SyncLimit::CatchUp),
            "{:?}",
            progress.upstream_failure()
        );
        assert_eq!(state_cursor(&domain), Some(p2));
        assert_eq!(archived_tx_hashes(&domain, 2), hashes);

        let reqs = peer.leios_txs_requests();
        assert_eq!(
            reqs.len(),
            if tx_count == 40 { 2 } else { 3 },
            "unexpected <=500KB bitmap requests for {tx_count} transactions: {reqs:?}"
        );

        let mut seen_indices = Vec::new();
        for (_, bitmaps) in &reqs {
            let mut batch_bytes = 0u64;
            for (&window, &mask) in &bitmaps.0 {
                for bit in 0..64 {
                    if (mask & (1u64 << (63 - bit))) != 0 {
                        let index = usize::from(window) * 64 + bit;
                        seen_indices.push(index);
                        batch_bytes += raw_txs[index].len() as u64;
                    }
                }
            }
            assert!(
                batch_bytes <= 500_000,
                "batch exceeded 500KB: {batch_bytes}"
            );
        }
        assert_eq!(seen_indices, (0..usize::from(tx_count)).collect_vec());
        if tx_count > 64 {
            assert!(reqs
                .iter()
                .any(|(_, bitmaps)| bitmaps.0.keys().any(|&window| window > 0)));
        }
    }
}

#[test]
fn an_oversized_leios_transaction_is_rejected_before_requesting_it() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));
    let (_, raw_tx) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 500_000);
    assert!(raw_tx.len() > 500_000);
    let (eb_bytes, announcement) = make_endorser_block(&[&raw_tx]);
    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (_, b3) = make_dijkstra_block_with_raw_txs(3, 3, p2.hash(), &[], false, None);
    domain.roll_forward(b1.clone()).unwrap();

    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2, b3],
        endorser_blocks: [(
            ChainPoint::Specific(1, announcement.eb_hash),
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![raw_tx],
            },
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    assert!(stages.ended("pull"));
    stages.teardown();
    let failure = progress
        .upstream_failure()
        .expect("oversized reference refused");
    assert!(!failure.stranded, "{failure}");
    assert!(
        failure
            .message
            .contains("exceeding the leios-fetch request limit"),
        "{failure}"
    );
    assert_eq!(peer.leios_block_requests().len(), 1);
    assert!(peer.leios_txs_requests().is_empty());
    assert_eq!(state_cursor(&domain), Some(p1.clone()));
    assert_eq!(wal_tip(&domain), Some(p1));
    assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
    assert!(domain.archive().get_block_by_slot(&3).unwrap().is_none());
}

#[test]
fn a_leios_fetch_connection_error_retries_and_keeps_the_certifying_batch_uncommitted() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(2));
    let (_, raw_tx) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (_, announcement) = make_endorser_block(&[&raw_tx]);
    let (p1, b1) = make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (_, b3) = make_dijkstra_block_with_raw_txs(3, 3, p2.hash(), &[], false, None);
    domain.roll_forward(b1.clone()).unwrap();

    // The fixture closes the session when the requested endorser block is absent.
    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2, b3],
        ..Default::default()
    });
    let (progress, stages) = catch_up(&config, &peer, &domain);
    assert!(stages.ended("pull"));
    stages.teardown();

    let failure = progress
        .upstream_failure()
        .expect("client error recorded after retries");
    assert!(!failure.stranded, "{failure}");
    assert!(
        failure.message.contains("leios-fetch endorser block"),
        "{failure}"
    );
    assert!(
        failure.message.contains("the connection closed"),
        "{failure}"
    );
    assert_eq!(peer.intersects(), 3);
    assert_eq!(peer.leios_block_requests().len(), 3);
    assert_eq!(state_cursor(&domain), Some(p1.clone()));
    assert_eq!(wal_tip(&domain), Some(p1));
    assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
    assert!(domain.archive().get_block_by_slot(&3).unwrap().is_none());
}

#[test]
fn a_certified_block_without_a_previous_announcement_fails_naming_both_points() {
    use dolos_testing::blocks::make_dijkstra_block_with_raw_txs;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

    let (p1, b1) = make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, None);
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);

    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2],
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(!failure.stranded, "{failure}");
    assert!(failure.message.contains(&p1.to_string()), "{failure}");
    assert!(failure.message.contains(&p2.to_string()), "{failure}");
}

#[test]
fn a_peer_that_refuses_v16_falls_back_below_16_and_syncs() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), no_backoff(0));

    let peer = peer(PeerOptions {
        initial_blocks: 5,
        produce_every: Some(Duration::from_millis(20)),
        refuse_v16: true,
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::Follow, &domain);

    wait_until(
        "the node follows past block 8",
        Duration::from_secs(30),
        || state_cursor(&domain).is_some_and(|c| c.slot() >= 8) || stages.any_ended(),
    );
    assert!(
        !stages.any_ended(),
        "sync failed: {:?}",
        progress.upstream_failure()
    );
    stages.teardown();

    let versions = peer.negotiated_versions();
    assert!(!versions.is_empty());
    assert!(
        versions.iter().all(|&v| v == 14),
        "expected only v14 sessions, got {versions:?}"
    );
    assert!(
        peer.handshakes() > versions.len(),
        "expected rejected v16 handshake before fallback: {} handshakes, {versions:?}",
        peer.handshakes()
    );
}

#[test]
fn a_certified_block_on_a_session_below_v16_loses_the_session_and_commits_nothing() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));

    let (tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (_p3, b3) = make_dijkstra_block_with_raw_txs(3, 3, p2.hash(), &[], false, None);

    domain.roll_forward(b1.clone()).unwrap();
    assert_eq!(state_cursor(&domain), Some(p1.clone()));

    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);
    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2, b3],
        endorser_blocks: [(
            eb_key,
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![tx_a],
            },
        )]
        .into_iter()
        .collect(),
        refuse_v16: true,
        ..Default::default()
    });

    let (progress, stages) = catch_up(&config, &peer, &domain);
    assert!(stages.ended("pull"));
    stages.teardown();

    assert!(!progress.succeeded(SyncLimit::CatchUp));
    assert_eq!(peer.negotiated_versions(), [14]);
    assert_eq!(peer.handshakes(), 2);
    assert!(peer.leios_block_requests().is_empty());

    let failure = progress
        .upstream_failure()
        .expect("the upstream was given up");
    assert!(!failure.stranded, "{failure}");
    assert!(!failure.refused, "{failure}");
    assert!(failure.message.contains(&p2.to_string()), "{failure}");
    assert!(failure.message.contains("14"), "{failure}");

    assert_eq!(state_cursor(&domain), Some(p1.clone()));
    assert_eq!(wal_tip(&domain), Some(p1));
    assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
    assert!(domain.archive().get_block_by_slot(&3).unwrap().is_none());
    assert!(domain
        .state()
        .get_utxos(vec![TxoRef(tx_a_hash, 0)])
        .unwrap()
        .is_empty());
}

#[test]
fn a_peer_that_refuses_both_v16_and_earlier_versions_is_a_refused_handshake() {
    let cases = [
        (
            "wrong magic without v16",
            764824073,
            PeerOptions {
                initial_blocks: 5,
                refuse_v16: true,
                ..Default::default()
            },
        ),
        (
            "no overlapping versions",
            PREVIEW_MAGIC,
            PeerOptions {
                initial_blocks: 5,
                refuse_all_versions: true,
                ..Default::default()
            },
        ),
    ];

    for (label, magic, options) in cases {
        let temp = tempfile::tempdir().unwrap();
        let (config, domain) = domain_over(temp.path(), no_backoff(0));
        let peer = PeerFixture::start("127.0.0.1:0", magic, options).unwrap();

        let (progress, stages) = catch_up(&config, &peer, &domain);
        assert!(stages.ended("pull"), "{label}");
        stages.teardown();

        let failure = progress
            .upstream_failure()
            .unwrap_or_else(|| panic!("{label}: expected upstream failure"));
        assert!(failure.refused, "{label}: {failure}");
        assert!(
            failure
                .message
                .ends_with("connecting: handshake version not accepted"),
            "{label}: {failure}"
        );
        assert_eq!(peer.handshakes(), 2, "{label}");
        assert!(peer.negotiated_versions().is_empty(), "{label}");
    }
}

#[test]
fn a_reconnecting_pull_tries_v16_first_and_uses_it_after_peer_upgrade() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let temp = tempfile::tempdir().unwrap();
    let (mut config, domain) = dijkstra_domain(temp.path(), backing_off(3, 1, 1));
    config.sync.pull_batch_size = 1;

    let (tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let (p3, b3) = make_dijkstra_block_with_raw_txs(3, 3, p2.hash(), &[], false, None);

    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);
    let peer = peer(PeerOptions {
        custom_blocks: vec![b1, b2, b3],
        endorser_blocks: [(
            eb_key,
            ServedEndorserBlock {
                eb_bytes,
                txs: vec![tx_a],
            },
        )]
        .into_iter()
        .collect(),
        refuse_v16: true,
        ..Default::default()
    });

    let (progress, stages) = start(&config, &peer, SyncLimit::CatchUp, &domain);

    wait_until(
        "block 1 is committed at version 14",
        Duration::from_secs(30),
        || state_cursor(&domain).as_ref() == Some(&p1) || stages.any_ended(),
    );
    assert!(
        !stages.any_ended(),
        "sync failed before upgrade: {:?}",
        progress.upstream_failure()
    );

    peer.set_refuse_v16(false);

    wait_until("the catch-up ends", Duration::from_secs(30), || {
        stages.any_ended()
    });
    stages.teardown();

    assert!(
        progress.succeeded(SyncLimit::CatchUp),
        "{:?}",
        progress.upstream_failure()
    );
    assert_eq!(state_cursor(&domain), Some(p3));
    assert_eq!(archived_tx_hashes(&domain, 2), [tx_a_hash]);

    let versions = peer.negotiated_versions();
    assert_eq!(versions.first(), Some(&14), "{versions:?}");
    assert_eq!(versions.last(), Some(&16), "{versions:?}");
}

#[test]
fn a_pull_session_the_peer_closed_closes_its_connection() {
    let temp = tempfile::tempdir().unwrap();
    let (config, domain) = domain_over(temp.path(), backing_off(20, 1, 1));

    let peer = peer(PeerOptions {
        initial_blocks: 20,
        close_at_first_request: true,
        close_with_fin: true,
        ..Default::default()
    });

    let (_progress, stages) = start(&config, &peer, SyncLimit::CatchUp, &domain);

    wait_until(
        "the node closed the first three sessions",
        Duration::from_secs(30),
        || peer.closed_by_node() >= 3 || stages.any_ended(),
    );

    let ended = stages.any_ended();
    stages.teardown();

    assert!(!ended, "the pull stage gave up first");
}

#[test]
fn a_stalled_leios_fetch_reply_times_out_and_loses_the_session() {
    use dolos_testing::blocks::{make_dijkstra_block_with_raw_txs, make_endorser_block};
    use dolos_testing::peer::ServedEndorserBlock;

    let (_tx_a_hash, tx_a) = make_dijkstra_raw_tx(vec![], 1, 5_000_000, 0);
    let (eb_bytes, announcement) = make_endorser_block(&[&tx_a]);

    let (p1, b1) =
        make_dijkstra_block_with_raw_txs(1, 1, None, &[], false, Some(announcement.clone()));
    let (_p2, b2) = make_dijkstra_block_with_raw_txs(2, 2, p1.hash(), &[], true, None);
    let eb_key = ChainPoint::Specific(1, announcement.eb_hash);

    for (label, stall_block, stall_txs) in
        [("block reply", true, false), ("txs reply", false, true)]
    {
        let temp = tempfile::tempdir().unwrap();
        let (config, domain) = dijkstra_domain(temp.path(), no_backoff(0));
        domain.roll_forward(b1.clone()).unwrap();

        let peer = peer(PeerOptions {
            custom_blocks: vec![b1.clone(), b2.clone()],
            endorser_blocks: [(
                eb_key.clone(),
                ServedEndorserBlock {
                    eb_bytes: eb_bytes.clone(),
                    txs: vec![tx_a.clone()],
                },
            )]
            .into_iter()
            .collect(),
            stall_leios_fetch: stall_block,
            stall_leios_fetch_txs: stall_txs,
            ..Default::default()
        });

        let progress = Arc::new(SyncProgress::over(&domain).unwrap());
        let mut pull = pull::Stage::new(
            &config.sync,
            peer.address().to_string(),
            PREVIEW_MAGIC,
            SyncLimit::CatchUp,
            progress.clone(),
            domain.wal().clone(),
            domain.archive().clone(),
        )
        .with_leios_fetch_timeout(Duration::from_millis(200));
        let mut apply = apply::Stage::new(
            domain.clone(),
            SyncLimit::CatchUp,
            progress.clone(),
            HOUSEKEEPING_INTERVAL,
        );
        let (to_apply, from_pull) = gasket::messaging::tokio::mpsc_channel(50);
        pull.downstream.connect(to_apply);
        apply.upstream.connect(from_pull);

        let policy = define_gasket_policy(&config.sync.retry);
        let stages = Stages(vec![
            gasket::runtime::spawn_stage(pull, policy.clone()),
            gasket::runtime::spawn_stage(apply, policy),
        ]);

        wait_until("the pull stage times out", Duration::from_secs(10), || {
            stages.ended("pull")
        });
        stages.teardown();

        let failure = progress
            .upstream_failure()
            .unwrap_or_else(|| panic!("{label}: expected upstream failure"));
        assert!(failure.message.contains("timed out"), "{label}: {failure}");
        assert_eq!(state_cursor(&domain), Some(p1.clone()), "{label}");
        assert!(domain.archive().get_block_by_slot(&2).unwrap().is_none());
    }
}
