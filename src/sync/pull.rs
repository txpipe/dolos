use std::sync::Arc;

use dolos_cardano::consensus::{ChainFragment, RollbackResult};
use dolos_core::config::SyncConfig;
use dolos_core::ChainPoint;
use gasket::framework::*;
use itertools::Itertools;
use pallas::ledger::traverse::MultiEraHeader;
use pallas::network::facades::PeerClient;
use pallas::network::miniprotocols::chainsync::{HeaderContent, NextResponse, Tip};
use pallas::network::miniprotocols::Point;
use tracing::{debug, info, warn};

use super::metrics::UpstreamSessions;
use super::retry::{keepalive_failure, Attempts, Failure};
use super::{SyncLimit, SyncProgress};
use crate::adapters::WalAdapter;
use crate::prelude::*;

fn to_traverse(header: &HeaderContent) -> Result<MultiEraHeader<'_>, WorkerError> {
    let out = match header.byron_prefix {
        Some((subtag, _)) => MultiEraHeader::decode(header.variant, Some(subtag), &header.cbor),
        None => MultiEraHeader::decode(header.variant, None, &header.cbor),
    };

    out.or_panic()
}

/// The points offered to the peer for an intersection.
struct Candidates {
    points: Vec<Point>,
    /// The WAL's point when it holds no other, as a reset or a bootstrap
    /// leaves it: there is no earlier point to roll back to.
    lone: Option<ChainPoint>,
}

/// Why the peer, at `tip`, holds none of the points offered. When the WAL
/// holds one point alone and the peer is past its slot, a fork dropped that
/// block: no retry finds an intersection, and the store can't sync on.
fn no_intersection(lone: Option<&ChainPoint>, tip: &ChainPoint) -> Failure {
    match lone {
        Some(point) if tip.slot() > point.slot() => Failure::stranded(format!(
            "finding the intersection: the WAL holds only {point}, with no earlier point to \
             roll back to, and the peer, past it at {tip}, does not hold it"
        )),
        _ => Failure::message(format!(
            "finding the intersection: the peer, at {tip}, holds none of the WAL's recent points"
        )),
    }
}

// ============================================================================
// Pull stage
// ============================================================================

pub type DownstreamPort = gasket::messaging::OutputPort<PullEvent>;

enum PullResult {
    Blocks(Vec<ChainPoint>),
    Rollback(ChainPoint),
    Empty,
}

pub enum WorkUnit {
    Pull,
    Await,
}

pub struct Worker {
    peer_session: PeerClient,
    chain: ChainFragment,
    /// The tip the peer reported last.
    tip: ChainPoint,
    /// Whether this session delivered something: a block, or the tip.
    /// Headers alone are not enough: a peer whose chain grows sends new ones
    /// to every session, and may never serve their blocks.
    delivered: bool,
    /// Why this session failed, once it has.
    lost: Option<Failure>,
}

impl Worker {
    /// Note why the session failed, for the stage to reconnect or give up.
    fn lose(&mut self, what: &str, error: &(dyn std::error::Error + 'static)) -> WorkerError {
        self.lose_to(Failure::new(what, error))
    }

    fn lose_to(&mut self, failure: Failure) -> WorkerError {
        self.lost = Some(failure);
        WorkerError::Restart
    }

    /// The session delivered something: the failed attempts start again,
    /// the submit stage's too.
    fn deliver(&mut self, stage: &Stage) {
        self.delivered = true;
        stage.attempts.reset();
        stage.progress.note_delivery();
    }

    /// Receive the next chainsync response, using the appropriate method
    /// depending on whether we have agency (catching up) or not (at the tip).
    /// A keep-alive loop that ends first loses the session: chain-sync alone
    /// may keep waiting on a connection whose keep-alive failed.
    async fn recv_next_header(
        &mut self,
        stage: &Stage,
    ) -> Result<NextResponse<HeaderContent>, WorkerError> {
        let PeerClient {
            chainsync,
            keepalive,
            ..
        } = &mut self.peer_session;

        let next = async {
            if chainsync.has_agency() {
                chainsync.request_next().await
            } else {
                chainsync.recv_while_must_reply().await
            }
        };

        // A resolved handle is never polled again: the session is lost.
        let next = tokio::select! {
            next = next => next,
            ended = keepalive => return Err(self.lose_to(keepalive_failure(ended))),
        };

        let next = next.map_err(|error| self.lose("chain-sync failed", &error))?;
        stage.progress.note_heard();

        Ok(next)
    }

    /// Gather up to `max_headers` headers from the upstream peer.
    ///
    /// For each chainsync response:
    /// - RollForward: validate chain continuity, track in fragment
    /// - RollBackward: update fragment; if out of scope, return as rollback
    /// - Await: stop gathering (peer has no more blocks)
    ///
    /// Returns the gathered points to fetch, a rollback to propagate, or empty.
    async fn pull_headers(
        &mut self,
        max_headers: usize,
        stage: &mut Stage,
    ) -> Result<PullResult, WorkerError> {
        let mut gathered = 0;

        while gathered < max_headers {
            let next = self.recv_next_header(stage).await?;

            match next {
                NextResponse::RollForward(header, tip) => {
                    let header = to_traverse(&header).or_panic()?;
                    let point = ChainPoint::Specific(header.slot(), header.hash());
                    let prev_hash = header.previous_hash();

                    if let Err(error) = self.chain.roll_forward(point.clone(), prev_hash) {
                        return Err(
                            self.lose("the upstream sent a header that does not chain", &error)
                        );
                    }

                    debug!(%point, "header received from upstream peer");
                    gathered += 1;

                    self.track_tip(&tip, stage);
                }
                NextResponse::RollBackward(point, tip) => {
                    debug!(?point, "rollback sent by upstream peer");

                    self.track_tip(&tip, stage);

                    let chain_point = ChainPoint::from(point);

                    match self.chain.roll_back(&chain_point) {
                        RollbackResult::OutOfScope(point) => {
                            return Ok(PullResult::Rollback(point))
                        }
                        RollbackResult::Handled => (),
                    }
                }
                NextResponse::Await => break,
            }
        }

        let points = self.chain.take_pending();

        if points.is_empty() {
            Ok(PullResult::Empty)
        } else {
            Ok(PullResult::Blocks(points))
        }
    }

    /// Fetch block bodies for the given points and flush them downstream.
    async fn fetch_and_flush(
        &mut self,
        points: &[ChainPoint],
        stage: &mut Stage,
    ) -> Result<(), WorkerError> {
        let to_pallas = |cp: &ChainPoint| -> Point {
            Point::try_from(cp.clone()).expect("pending points are always Specific")
        };

        let fetched = match points {
            [single] => self
                .peer_session
                .blockfetch()
                .fetch_single(to_pallas(single))
                .await
                .map(|block| vec![block]),
            [first, .., last] => {
                self.peer_session
                    .blockfetch()
                    .fetch_range((to_pallas(first), to_pallas(last)))
                    .await
            }
            [] => return Ok(()),
        };

        let blocks = fetched.map_err(|error| self.lose("block-fetch failed", &error))?;

        debug!(len = blocks.len(), "block batch pulled from peer");

        stage.flush_blocks(blocks).await?;
        self.deliver(stage);

        Ok(())
    }

    async fn pull(&mut self, unit: &WorkUnit, stage: &mut Stage) -> Result<(), WorkerError> {
        let max_headers = match unit {
            WorkUnit::Pull => stage.block_fetch_batch_size,
            WorkUnit::Await => 1,
        };

        match self.pull_headers(max_headers, stage).await? {
            PullResult::Blocks(points) => self.fetch_and_flush(&points, stage).await?,
            PullResult::Rollback(point) => stage.flush_rollback(point).await?,
            PullResult::Empty => (),
        }

        if !self.peer_session.chainsync().has_agency() {
            self.deliver(stage);

            // An answer at the tip is progress once the stores hold that tip;
            // until then the blocks they apply are.
            if stage.progress.stands_on(&self.tip) {
                stage.progress.note_advance();
            }

            if stage.progress.fix_target(self.tip.clone()) {
                info!(tip = %self.tip, "reached the upstream tip, the catch-up target");
            }
        }

        Ok(())
    }

    fn track_tip(&mut self, tip: &Tip, stage: &Stage) {
        self.tip = ChainPoint::from(tip.0.clone());
        stage.upstream_tip_slot.set(tip.0.slot_or_default() as i64);
        stage.progress.note_upstream_tip(tip.0.slot_or_default());
    }

    /// Connect to the peer and find the intersection: one attempt.
    async fn open(stage: &Stage, candidates: Candidates) -> Result<Self, Failure> {
        let Candidates { points, lone } = candidates;

        debug!("connecting to peer");

        let mut peer_session = PeerClient::connect(&stage.peer_address, stage.network_magic)
            .await
            .map_err(|error| Failure::connecting(&error))?;

        info!(
            address = stage.peer_address,
            magic = stage.network_magic,
            "connected to peer"
        );

        debug!("finding intersect");

        let found = peer_session.chainsync().find_intersect(points).await;

        let (point, tip) = match found {
            Ok(found) => found,
            Err(error) => {
                peer_session.abort().await;
                return Err(Failure::new("finding the intersection", &error));
            }
        };

        stage.progress.note_upstream_tip(tip.0.slot_or_default());
        let tip = ChainPoint::from(tip.0);

        let Some(intersection) = point else {
            peer_session.abort().await;

            return Err(no_intersection(lone.as_ref(), &tip));
        };

        info!(?intersection, "found intersection");

        Ok(Self {
            peer_session,
            chain: ChainFragment::start(ChainPoint::from(intersection)),
            tip,
            delivered: false,
            lost: None,
        })
    }
}

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    /// Retried here rather than by gasket, so that a failed connection or
    /// intersection waits the backoff of its place in the count.
    async fn bootstrap(stage: &Stage) -> Result<Self, WorkerError> {
        loop {
            let candidates = stage.intersect_candidates()?;

            match Self::open(stage, candidates).await {
                Ok(worker) => {
                    stage.sessions.connected();
                    stage.progress.note_session_open();
                    return Ok(worker);
                }
                Err(failure) => {
                    stage.sessions.failed();
                    stage.progress.note_session_retrying();
                    stage.attempts.failed(failure).await?
                }
            }
        }
    }

    async fn schedule(&mut self, stage: &mut Stage) -> Result<WorkSchedule<WorkUnit>, WorkerError> {
        if stage.limit == SyncLimit::CatchUp && stage.progress.target().is_some() {
            // Nothing past the target is pulled. The apply stage ends the
            // pipeline once it commits the target; until then this stage
            // waits, so that its end is never taken for the pipeline's.
            std::future::pending::<()>().await;
        }

        let client = self.peer_session.chainsync();

        if client.has_agency() {
            debug!("should request next batch of blocks");
            Ok(WorkSchedule::Unit(WorkUnit::Pull))
        } else {
            debug!("should await next block");
            Ok(WorkSchedule::Unit(WorkUnit::Await))
        }
    }

    async fn execute(&mut self, unit: &WorkUnit, stage: &mut Stage) -> Result<(), WorkerError> {
        let result = self.pull(unit, stage).await;

        let Err(WorkerError::Restart) = result else {
            return result;
        };

        stage.sessions.lost();
        stage.progress.note_session_retrying();

        let failure = self
            .lost
            .take()
            .unwrap_or_else(|| Failure::message("the session failed".into()));

        // A session that delivered something reconnects at once; one that
        // delivered nothing is a failed attempt.
        if self.delivered {
            warn!(cause = %failure, "the upstream session ended, reconnecting");
        } else {
            stage.attempts.failed(failure).await?;
        }

        Err(WorkerError::Restart)
    }
}

#[derive(Stage)]
#[stage(name = "pull", unit = "WorkUnit", worker = "Worker")]
pub struct Stage {
    peer_address: String,
    network_magic: u64,
    block_fetch_batch_size: usize,
    wal: WalAdapter,
    limit: SyncLimit,
    progress: Arc<SyncProgress>,

    /// Connections, intersections and sessions that failed in a row before
    /// their session delivered anything.
    attempts: Attempts,

    pub downstream: DownstreamPort,

    sessions: UpstreamSessions,

    /// Blocks sent downstream.
    #[metric]
    blocks: gasket::metrics::Counter,

    /// The slot of the tip the peer reported last.
    #[metric]
    upstream_tip_slot: gasket::metrics::Gauge,
}

impl Stage {
    pub fn new(
        config: &SyncConfig,
        peer_address: String,
        network_magic: u64,
        limit: SyncLimit,
        progress: Arc<SyncProgress>,
        wal: WalAdapter,
    ) -> Self {
        Self {
            attempts: Attempts::new(
                "pull",
                peer_address.clone(),
                config.retry.clone(),
                progress.clone(),
            ),
            peer_address,
            network_magic,
            limit,
            progress,
            block_fetch_batch_size: config.pull_batch_size,
            wal,
            downstream: Default::default(),
            sessions: Default::default(),
            blocks: Default::default(),
            upstream_tip_slot: Default::default(),
        }
    }

    /// Counts the sessions on `meter` instead of the `dolos` meter.
    #[cfg(test)]
    pub(crate) fn count_sessions_on(&mut self, meter: &opentelemetry::metrics::Meter) {
        self.sessions = UpstreamSessions::on(meter);
    }

    /// The points the WAL offers for an intersection, Origin when it holds
    /// none, and its point when it holds one alone.
    fn intersect_candidates(&self) -> Result<Candidates, WorkerError> {
        let offered = self.wal.intersect_candidates(5).or_panic()?;

        // One point offered that is also the WAL's start is all it holds.
        let lone = match offered.as_slice() {
            [point @ ChainPoint::Specific(..)] => {
                let start = self.wal.find_start().or_panic()?.map(|(start, _)| start);
                start.filter(|start| start == point)
            }
            _ => None,
        };

        let mut points = offered
            .into_iter()
            .map(TryFrom::try_from)
            .filter_map(|x| x.ok())
            .collect_vec();

        if points.is_empty() {
            points.push(Point::Origin);
        }

        Ok(Candidates { points, lone })
    }

    async fn flush_blocks(&mut self, blocks: Vec<BlockBody>) -> Result<(), WorkerError> {
        for cbor in blocks {
            self.downstream
                .send(PullEvent::RollForward(Arc::new(cbor)).into())
                .await
                .or_panic()?;

            self.blocks.inc(1);
        }

        Ok(())
    }

    async fn flush_rollback(&mut self, point: ChainPoint) -> Result<(), WorkerError> {
        debug!(slot = point.slot(), "rollback");

        self.downstream
            .send(PullEvent::Rollback(point).into())
            .await
            .or_panic()?;

        Ok(())
    }
}
