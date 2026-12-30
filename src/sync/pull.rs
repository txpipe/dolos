use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use dolos_cardano::consensus::{ChainFragment, ConsensusError, RollbackResult};
use dolos_core::config::SyncConfig;
use dolos_core::{BlockHash, ChainPoint};
use gasket::framework::*;
use itertools::Itertools;
use pallas::ledger::primitives::dijkstra::EbReferencesAnnouncement;
use pallas::ledger::traverse::{leios, MultiEraBlock, MultiEraHeader};
use pallas::network::facades::{
    self, KeepAliveLoop, LeiosPeerClient, PeerClient, DEFAULT_KEEP_ALIVE_INTERVAL_SEC,
};
use pallas::network::miniprotocols::chainsync::{HeaderContent, NextResponse, Tip};
use pallas::network::miniprotocols::handshake::{
    self,
    n2n::{VersionTable, PROTOCOL_V16},
    Confirmation, RefuseReason, VersionNumber,
};
use pallas::network::miniprotocols::{
    blockfetch, chainsync, keepalive, leiosfetch, peersharing, txsubmission, Point,
    PROTOCOL_N2N_BLOCK_FETCH, PROTOCOL_N2N_CHAIN_SYNC, PROTOCOL_N2N_HANDSHAKE,
    PROTOCOL_N2N_KEEP_ALIVE, PROTOCOL_N2N_LEIOS_FETCH, PROTOCOL_N2N_PEER_SHARING,
    PROTOCOL_N2N_TX_SUBMISSION,
};
use pallas::network::multiplexer::{self, Bearer};
use tracing::{debug, info, warn};

use super::metrics::UpstreamSessions;
use super::retry::{Attempts, Failure};
use super::{SyncLimit, SyncProgress};
use crate::adapters::{ArchiveStoreBackend, WalAdapter};
use crate::prelude::*;

/// Sent headers kept in memory so rollbacks within the mainnet security
/// parameter (`k = 2160`) restore the target point's announcement without
/// waiting for the apply stage to commit it to the WAL.
const RECENT_HEADERS_CAPACITY: usize = 2_161;

/// Maximum declared transaction bytes requested in one LeiosFetch
/// `MsgLeiosBlockTxsRequest`.
const MAX_LEIOS_TXS_REQUEST_BYTES: u64 = 500_000;

/// Maximum wait for a single LeiosFetch reply before losing the session.
const LEIOS_FETCH_TIMEOUT: Duration = Duration::from_secs(60);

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

/// What is known about a block header's Leios endorser-block announcement.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Announcement {
    /// Header decoded (live or from storage).
    Known(Option<EbReferencesAnnouncement>),
    /// Neither the WAL nor the archive held the block's bytes.
    MissingBlock,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TrackedPoint {
    point: ChainPoint,
    announcement: Announcement,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingBlock {
    point: ChainPoint,
    has_leios_cert: bool,
    announcement: Option<EbReferencesAnnouncement>,
}

struct PendingBatch {
    prev: TrackedPoint,
    blocks: Vec<PendingBlock>,
}

/// Wraps [`ChainFragment`] with bounded in-memory Leios header metadata for
/// pending headers and the last blocks sent downstream.
struct HeaderTracker {
    chain: ChainFragment,
    /// Oldest first, bounded to `capacity`; its back is always the predecessor
    /// of `pending[0]` (or the tip when `pending` is empty).
    sent: VecDeque<TrackedPoint>,
    /// Parallel to `chain`'s pending batch.
    pending: Vec<PendingBlock>,
    capacity: usize,
}

impl HeaderTracker {
    fn start(intersection: ChainPoint, announcement: Announcement) -> Self {
        Self::with_capacity(intersection, announcement, RECENT_HEADERS_CAPACITY)
    }

    fn with_capacity(
        intersection: ChainPoint,
        announcement: Announcement,
        capacity: usize,
    ) -> Self {
        let mut sent = VecDeque::with_capacity(capacity.min(64));
        sent.push_back(TrackedPoint {
            point: intersection.clone(),
            announcement,
        });

        Self {
            chain: ChainFragment::start(intersection),
            sent,
            pending: Vec::new(),
            capacity: capacity.max(1),
        }
    }

    fn roll_forward(
        &mut self,
        point: ChainPoint,
        prev_hash: Option<BlockHash>,
        has_leios_cert: bool,
        announcement: Option<EbReferencesAnnouncement>,
    ) -> Result<(), ConsensusError> {
        self.chain.roll_forward(point.clone(), prev_hash)?;
        self.pending.push(PendingBlock {
            point,
            has_leios_cert,
            announcement,
        });
        Ok(())
    }

    fn roll_back<E>(
        &mut self,
        point: &ChainPoint,
        lookup: impl FnOnce(&ChainPoint) -> Result<Announcement, E>,
    ) -> Result<RollbackResult, E> {
        match self.chain.roll_back(point) {
            RollbackResult::Handled => {
                let pos = self
                    .pending
                    .iter()
                    .position(|entry| &entry.point == point)
                    .expect("pending headers mirror ChainFragment");
                self.pending.truncate(pos + 1);
                Ok(RollbackResult::Handled)
            }
            RollbackResult::OutOfScope(target) => {
                self.pending.clear();

                if let Some(pos) = self.sent.iter().rposition(|entry| entry.point == target) {
                    self.sent.truncate(pos + 1);
                } else {
                    let announcement = lookup(&target)?;
                    self.sent.clear();
                    self.sent.push_back(TrackedPoint {
                        point: target.clone(),
                        announcement,
                    });
                }

                Ok(RollbackResult::OutOfScope(target))
            }
        }
    }

    fn take_pending(&mut self) -> Option<PendingBatch> {
        let points = self.chain.take_pending();
        let blocks = std::mem::take(&mut self.pending);
        debug_assert_eq!(points.len(), blocks.len());

        if blocks.is_empty() {
            return None;
        }

        let prev = self
            .sent
            .back()
            .cloned()
            .expect("tracked history always keeps at least one base point");

        for block in &blocks {
            self.sent.push_back(TrackedPoint {
                point: block.point.clone(),
                announcement: Announcement::Known(block.announcement.clone()),
            });
            if self.sent.len() > self.capacity {
                self.sent.pop_front();
            }
        }

        Some(PendingBatch { prev, blocks })
    }
}

/// Partition declared transaction byte sizes into contiguous index ranges
/// summing to at most `max_bytes`, rejecting any single oversized transaction.
fn partition_tx_batches(
    sizes: &[u32],
    max_bytes: u64,
) -> Result<Vec<Range<usize>>, PullProtocolError> {
    let mut batches = Vec::new();
    let mut start = 0;
    let mut sum = 0u64;

    for (idx, &size) in sizes.iter().enumerate() {
        let size = u64::from(size);
        if size > max_bytes {
            return Err(PullProtocolError::TransactionTooLarge {
                index: idx,
                declared_bytes: size,
                max_bytes,
            });
        }
        if start < idx && sum.saturating_add(size) > max_bytes {
            batches.push(start..idx);
            start = idx;
            sum = size;
        } else {
            sum = sum.saturating_add(size);
        }
    }

    if start < sizes.len() {
        batches.push(start..sizes.len());
    }

    Ok(batches)
}

#[derive(Debug, thiserror::Error)]
enum PullProtocolError {
    #[error(
        "transaction {index} declares {declared_bytes} bytes, exceeding the leios-fetch request limit of {max_bytes} bytes"
    )]
    TransactionTooLarge {
        index: usize,
        declared_bytes: u64,
        max_bytes: u64,
    },
    #[error(
        "previous header {previous} announced no endorser block for certified block {certified}"
    )]
    MissingAnnouncement {
        previous: ChainPoint,
        certified: ChainPoint,
    },
    #[error("block-fetch returned {actual} blocks for {expected} requested headers")]
    BlockCountMismatch { expected: usize, actual: usize },
    #[error("expected {expected} transactions in leios-fetch reply for {point}, got {actual}")]
    TxBatchCountMismatch {
        point: ChainPoint,
        expected: usize,
        actual: usize,
    },
    #[error(
        "certified block {point} requires node-to-node version 16 for leios-fetch, but this session negotiated version {version}"
    )]
    CertifiedBlockRequiresV16 {
        point: ChainPoint,
        version: VersionNumber,
    },
}

enum PeerClientKind {
    Leios(LeiosPeerClient),
    Standard(PeerClient),
}

struct PeerSession {
    client: PeerClientKind,
    version: VersionNumber,
}

enum HandshakeConnectError {
    Rejected(RefuseReason),
    Other(facades::Error),
}

async fn connect_with_versions(
    addr: &str,
    versions: VersionTable,
    with_leios: bool,
) -> Result<PeerSession, HandshakeConnectError> {
    let bearer = Bearer::connect_tcp(addr)
        .await
        .map_err(|err| HandshakeConnectError::Other(facades::Error::ConnectFailure(err)))?;

    let mut plexer = multiplexer::Plexer::new(bearer);

    let hs_channel = plexer.subscribe_client(PROTOCOL_N2N_HANDSHAKE);
    let cs_channel = plexer.subscribe_client(PROTOCOL_N2N_CHAIN_SYNC);
    let bf_channel = plexer.subscribe_client(PROTOCOL_N2N_BLOCK_FETCH);
    let txsub_channel = plexer.subscribe_client(PROTOCOL_N2N_TX_SUBMISSION);
    let ps_channel = plexer.subscribe_client(PROTOCOL_N2N_PEER_SHARING);
    let ka_channel = plexer.subscribe_client(PROTOCOL_N2N_KEEP_ALIVE);
    let leios_channel = with_leios.then(|| plexer.subscribe_client(PROTOCOL_N2N_LEIOS_FETCH));

    let plexer = plexer.spawn();

    let mut handshake = handshake::N2NClient::new(hs_channel);
    let version = match handshake.handshake(versions).await {
        Ok(Confirmation::Accepted(version, _)) => version,
        Ok(Confirmation::Rejected(reason)) => {
            plexer.abort().await;
            return Err(HandshakeConnectError::Rejected(reason));
        }
        Ok(Confirmation::QueryReply(_)) => {
            plexer.abort().await;
            return Err(HandshakeConnectError::Other(
                facades::Error::HandshakeProtocol(handshake::Error::InvalidInbound),
            ));
        }
        Err(err) => {
            plexer.abort().await;
            return Err(HandshakeConnectError::Other(
                facades::Error::HandshakeProtocol(err),
            ));
        }
    };

    let keepalive = KeepAliveLoop::client(
        keepalive::Client::new(ka_channel),
        Duration::from_secs(DEFAULT_KEEP_ALIVE_INTERVAL_SEC),
    )
    .spawn();

    let client = match leios_channel {
        Some(channel) if version >= PROTOCOL_V16 => PeerClientKind::Leios(LeiosPeerClient {
            plexer,
            keepalive,
            chainsync: chainsync::Client::new(cs_channel),
            blockfetch: blockfetch::Client::new(bf_channel),
            txsubmission: txsubmission::Client::new(txsub_channel),
            peersharing: peersharing::Client::new(ps_channel),
            leiosfetch: leiosfetch::Client::new(channel),
        }),
        _ => PeerClientKind::Standard(PeerClient {
            plexer,
            keepalive,
            chainsync: chainsync::Client::new(cs_channel),
            blockfetch: blockfetch::Client::new(bf_channel),
            txsubmission: txsubmission::Client::new(txsub_channel),
            peersharing: peersharing::Client::new(ps_channel),
        }),
    };

    Ok(PeerSession { client, version })
}

impl PeerSession {
    async fn connect(addr: &str, magic: u64) -> Result<Self, facades::Error> {
        match connect_with_versions(addr, VersionTable::only_v16(magic), true).await {
            Ok(session) => Ok(session),
            Err(HandshakeConnectError::Rejected(RefuseReason::VersionMismatch(offered))) => {
                debug!(
                    address = addr,
                    ?offered,
                    "peer refused N2N version 16 with version mismatch, retrying with earlier versions"
                );
                match connect_with_versions(addr, VersionTable::v7_and_above(magic), false).await {
                    Ok(session) => Ok(session),
                    Err(HandshakeConnectError::Rejected(reason)) => {
                        warn!(address = addr, ?reason, "handshake refused");
                        Err(facades::Error::IncompatibleVersion)
                    }
                    Err(HandshakeConnectError::Other(err)) => Err(err),
                }
            }
            Err(HandshakeConnectError::Rejected(reason)) => {
                warn!(address = addr, ?reason, "handshake refused");
                Err(facades::Error::IncompatibleVersion)
            }
            Err(HandshakeConnectError::Other(err)) => Err(err),
        }
    }

    fn version(&self) -> VersionNumber {
        self.version
    }

    fn chainsync(&mut self) -> &mut chainsync::N2NClient {
        match &mut self.client {
            PeerClientKind::Leios(client) => client.chainsync(),
            PeerClientKind::Standard(client) => client.chainsync(),
        }
    }

    fn blockfetch(&mut self) -> &mut blockfetch::Client {
        match &mut self.client {
            PeerClientKind::Leios(client) => client.blockfetch(),
            PeerClientKind::Standard(client) => client.blockfetch(),
        }
    }

    fn leiosfetch(&mut self) -> Option<&mut leiosfetch::Client> {
        match &mut self.client {
            PeerClientKind::Leios(client) => Some(client.leiosfetch()),
            PeerClientKind::Standard(_) => None,
        }
    }

    async fn abort(self) {
        match self.client {
            PeerClientKind::Leios(client) => client.abort().await,
            PeerClientKind::Standard(client) => client.abort().await,
        }
    }
}

enum OpenError {
    Upstream(Failure),
    Fatal(WorkerError),
}

// ============================================================================
// Pull stage
// ============================================================================

pub type DownstreamPort = gasket::messaging::OutputPort<PullEvent>;

enum PullResult {
    Blocks(PendingBatch),
    Rollback(ChainPoint),
    Empty,
}

pub enum WorkUnit {
    Pull,
    Await,
}

pub struct Worker {
    /// The session, until the worker's teardown aborts it.
    peer_session: Option<PeerSession>,
    headers: HeaderTracker,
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
    fn session(&mut self) -> &mut PeerSession {
        self.peer_session
            .as_mut()
            .expect("the session is open until teardown")
    }
    /// Note why the session failed, for the stage to reconnect or give up.
    fn lose(&mut self, what: &str, error: &(dyn std::error::Error + 'static)) -> WorkerError {
        self.lost = Some(Failure::new(what, error));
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
    async fn recv_next_header(
        &mut self,
        stage: &Stage,
    ) -> Result<NextResponse<HeaderContent>, WorkerError> {
        let client = self.session().chainsync();

        let next = if client.has_agency() {
            client.request_next().await
        } else {
            client.recv_while_must_reply().await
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
                    let has_leios_cert = header.block_body_contains_leios_cert().unwrap_or(false);
                    let announcement = header.eb_references_announcement().cloned();

                    if let Err(error) = self.headers.roll_forward(
                        point.clone(),
                        prev_hash,
                        has_leios_cert,
                        announcement,
                    ) {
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

                    match self
                        .headers
                        .roll_back(&chain_point, |p| stage.stored_announcement(p))?
                    {
                        RollbackResult::OutOfScope(point) => {
                            return Ok(PullResult::Rollback(point))
                        }
                        RollbackResult::Handled => (),
                    }
                }
                NextResponse::Await => break,
            }
        }

        match self.headers.take_pending() {
            Some(batch) => Ok(PullResult::Blocks(batch)),
            None => Ok(PullResult::Empty),
        }
    }

    fn finish_leios<T>(
        &mut self,
        reply: Result<Result<T, leiosfetch::ClientError>, tokio::time::error::Elapsed>,
        what: &str,
        stage: &Stage,
    ) -> Result<T, WorkerError> {
        match reply {
            Ok(Ok(value)) => {
                stage.progress.note_heard();
                Ok(value)
            }
            Ok(Err(error)) => Err(self.lose(&format!("{what} failed"), &error)),
            Err(elapsed) => Err(self.lose(
                &format!("{what} timed out after {:?}", stage.leios_fetch_timeout),
                &elapsed,
            )),
        }
    }

    /// Fetch, verify, and inline the certified endorser block's transactions
    /// into a certifying block body.
    async fn inline_certified_block(
        &mut self,
        prev: &TrackedPoint,
        block_point: &ChainPoint,
        body: BlockBody,
        stage: &Stage,
    ) -> Result<BlockBody, WorkerError> {
        let version = self.session().version();
        if self.session().leiosfetch().is_none() {
            return Err(self.lose(
                "leios-fetch unavailable",
                &PullProtocolError::CertifiedBlockRequiresV16 {
                    point: block_point.clone(),
                    version,
                },
            ));
        }

        let announcement = match &prev.announcement {
            Announcement::Known(Some(announcement)) => announcement,
            Announcement::Known(None) => {
                return Err(self.lose(
                    "leios-fetch failed",
                    &PullProtocolError::MissingAnnouncement {
                        previous: prev.point.clone(),
                        certified: block_point.clone(),
                    },
                ));
            }
            Announcement::MissingBlock => {
                self.lost = Some(Failure::stranded(format!(
                    "certified block {block_point} needs the endorser block announced in previous \
                     block {}, which is not stored in the WAL or archive; reset with \
                     `dolos data reset --yes` and restore with `dolos bootstrap`",
                    prev.point
                )));
                return Err(WorkerError::Restart);
            }
        };

        let eb_point = Point::Specific(prev.point.slot(), announcement.eb_hash.to_vec());
        let eb_chain_point = ChainPoint::Specific(prev.point.slot(), announcement.eb_hash);
        let timeout = stage.leios_fetch_timeout;

        let reply = tokio::time::timeout(
            timeout,
            self.session()
                .leiosfetch()
                .expect("checked leios-fetch availability")
                .fetch_block(eb_point.clone()),
        )
        .await;
        let eb_bytes = self.finish_leios(
            reply,
            &format!("leios-fetch endorser block {eb_chain_point}"),
            stage,
        )?;

        let references = leios::check_endorser_block(announcement, &eb_bytes).map_err(|error| {
            self.lose(
                &format!("checking endorser block {eb_chain_point} for {block_point} failed"),
                &error,
            )
        })?;

        let sizes: Vec<u32> = references.iter().map(|(_, size)| *size).collect();
        let batches = partition_tx_batches(&sizes, MAX_LEIOS_TXS_REQUEST_BYTES)
            .map_err(|error| self.lose("partitioning leios-fetch transactions failed", &error))?;
        let mut txs = Vec::with_capacity(references.len());

        for range in batches {
            let expected = range.len();
            let bitmaps = leiosfetch::Bitmaps::from_indices(range);

            let reply = tokio::time::timeout(
                timeout,
                self.session()
                    .leiosfetch()
                    .expect("checked leios-fetch availability")
                    .fetch_block_txs(eb_point.clone(), bitmaps),
            )
            .await;
            let batch_txs = self.finish_leios(
                reply,
                &format!("leios-fetch transactions for endorser block {eb_chain_point}"),
                stage,
            )?;

            if batch_txs.len() != expected {
                return Err(self.lose(
                    "leios-fetch transactions failed",
                    &PullProtocolError::TxBatchCountMismatch {
                        point: eb_chain_point,
                        expected,
                        actual: batch_txs.len(),
                    },
                ));
            }

            txs.extend(batch_txs);
        }

        leios::check_transactions(&references, &txs).map_err(|error| {
            self.lose(
                &format!(
                    "checking transactions of endorser block {eb_chain_point} for {block_point} \
                     failed"
                ),
                &error,
            )
        })?;

        leios::inline_transactions(&body, &txs).map_err(|error| {
            self.lose(
                &format!(
                    "inlining transactions of endorser block {eb_chain_point} into {block_point} \
                     failed"
                ),
                &error,
            )
        })
    }

    /// Fetch block bodies for the given batch, inline any certified endorser
    /// blocks, and flush them downstream.
    async fn fetch_and_flush(
        &mut self,
        batch: PendingBatch,
        stage: &mut Stage,
    ) -> Result<(), WorkerError> {
        if self.session().leiosfetch().is_none() {
            if let Some(certified) = batch.blocks.iter().find(|block| block.has_leios_cert) {
                let version = self.session().version();
                let point = certified.point.clone();
                return Err(self.lose(
                    "leios-fetch unavailable",
                    &PullProtocolError::CertifiedBlockRequiresV16 { point, version },
                ));
            }
        }

        let to_pallas = |cp: &ChainPoint| -> Point {
            Point::try_from(cp.clone()).expect("pending points are always Specific")
        };

        let fetched = match batch.blocks.as_slice() {
            [single] => self
                .session()
                .blockfetch()
                .fetch_single(to_pallas(&single.point))
                .await
                .map(|block| vec![block]),
            [first, .., last] => {
                self.session()
                    .blockfetch()
                    .fetch_range((to_pallas(&first.point), to_pallas(&last.point)))
                    .await
            }
            [] => return Ok(()),
        };

        let blocks = fetched.map_err(|error| self.lose("block-fetch failed", &error))?;

        if blocks.len() != batch.blocks.len() {
            return Err(self.lose(
                "block-fetch failed",
                &PullProtocolError::BlockCountMismatch {
                    expected: batch.blocks.len(),
                    actual: blocks.len(),
                },
            ));
        }

        debug!(len = blocks.len(), "block batch pulled from peer");

        let mut prev = batch.prev;
        let mut ready = Vec::with_capacity(blocks.len());

        for (header, body) in batch.blocks.into_iter().zip(blocks) {
            let body = if header.has_leios_cert {
                self.inline_certified_block(&prev, &header.point, body, stage)
                    .await?
            } else {
                body
            };

            ready.push(body);
            prev = TrackedPoint {
                point: header.point,
                announcement: Announcement::Known(header.announcement),
            };
        }

        stage.flush_blocks(ready).await?;
        self.deliver(stage);

        Ok(())
    }

    async fn pull(&mut self, unit: &WorkUnit, stage: &mut Stage) -> Result<(), WorkerError> {
        let max_headers = match unit {
            WorkUnit::Pull => stage.block_fetch_batch_size,
            WorkUnit::Await => 1,
        };

        match self.pull_headers(max_headers, stage).await? {
            PullResult::Blocks(batch) => self.fetch_and_flush(batch, stage).await?,
            PullResult::Rollback(point) => stage.flush_rollback(point).await?,
            PullResult::Empty => (),
        }

        if !self.session().chainsync().has_agency() {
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

    /// Connect to the peer — trying node-to-node version 16 first and falling
    /// back to earlier versions on a version mismatch — and find the
    /// intersection: one attempt.
    async fn open(stage: &Stage, candidates: Candidates) -> Result<Self, OpenError> {
        let Candidates { points, lone } = candidates;

        debug!("connecting to peer");

        let mut peer_session = PeerSession::connect(&stage.peer_address, stage.network_magic)
            .await
            .map_err(|error| OpenError::Upstream(Failure::connecting(&error)))?;

        info!(
            address = stage.peer_address,
            magic = stage.network_magic,
            version = peer_session.version(),
            "connected to peer"
        );

        debug!("finding intersect");

        let found = peer_session.chainsync().find_intersect(points).await;

        let (point, tip) = match found {
            Ok(found) => found,
            Err(error) => {
                peer_session.abort().await;
                return Err(OpenError::Upstream(Failure::new(
                    "finding the intersection",
                    &error,
                )));
            }
        };

        stage.progress.note_upstream_tip(tip.0.slot_or_default());
        let tip = ChainPoint::from(tip.0);

        let Some(intersection) = point else {
            peer_session.abort().await;

            return Err(OpenError::Upstream(no_intersection(lone.as_ref(), &tip)));
        };

        info!(?intersection, "found intersection");

        let intersection = ChainPoint::from(intersection);
        let announcement = match stage.stored_announcement(&intersection) {
            Ok(announcement) => announcement,
            Err(error) => {
                peer_session.abort().await;
                return Err(OpenError::Fatal(error));
            }
        };

        Ok(Self {
            peer_session: Some(peer_session),
            headers: HeaderTracker::start(intersection, announcement),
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
                Err(OpenError::Upstream(failure)) => {
                    stage.sessions.failed();
                    stage.progress.note_session_retrying();
                    stage.attempts.failed(failure).await?
                }
                Err(OpenError::Fatal(error)) => return Err(error),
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

        let client = self.session().chainsync();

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
        // delivered nothing is a failed attempt. A stranded store can never
        // recover by reconnecting, so it gives up at once either way.
        if self.delivered && !failure.is_stranded() {
            warn!(cause = %failure, "the upstream session ended, reconnecting");
        } else {
            stage.attempts.failed(failure).await?;
        }

        Err(WorkerError::Restart)
    }

    async fn teardown(&mut self) -> Result<(), WorkerError> {
        if let Some(session) = self.peer_session.take() {
            session.abort().await;
        }

        Ok(())
    }
}

#[derive(Stage)]
#[stage(name = "pull", unit = "WorkUnit", worker = "Worker")]
pub struct Stage {
    peer_address: String,
    network_magic: u64,
    block_fetch_batch_size: usize,
    leios_fetch_timeout: Duration,
    wal: WalAdapter,
    archive: ArchiveStoreBackend,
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
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: &SyncConfig,
        peer_address: String,
        network_magic: u64,
        limit: SyncLimit,
        progress: Arc<SyncProgress>,
        wal: WalAdapter,
        archive: ArchiveStoreBackend,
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
            leios_fetch_timeout: LEIOS_FETCH_TIMEOUT,
            wal,
            archive,
            downstream: Default::default(),
            sessions: Default::default(),
            blocks: Default::default(),
            upstream_tip_slot: Default::default(),
        }
    }

    /// Override the per-reply LeiosFetch timeout in tests.
    #[cfg(test)]
    pub(crate) fn with_leios_fetch_timeout(mut self, timeout: Duration) -> Self {
        self.leios_fetch_timeout = timeout;
        self
    }

    /// Counts the sessions on `meter` instead of the `dolos` meter.
    #[cfg(test)]
    pub(crate) fn count_sessions_on(&mut self, meter: &opentelemetry::metrics::Meter) {
        self.sessions = UpstreamSessions::on(meter);
    }

    /// Read the endorser-block announcement of `point` from the WAL, falling
    /// back to the archive when the WAL entry carries no block bytes.
    fn stored_announcement(&self, point: &ChainPoint) -> Result<Announcement, WorkerError> {
        let (slot, hash) = match point {
            ChainPoint::Origin => return Ok(Announcement::Known(None)),
            ChainPoint::Slot(_) => return Ok(Announcement::MissingBlock),
            ChainPoint::Specific(slot, hash) => (slot, hash),
        };

        if let Some(entry) = self.wal.read_entry(point).or_panic()? {
            if !entry.block.is_empty() {
                let block = MultiEraBlock::decode(&entry.block).or_panic()?;
                return Ok(Announcement::Known(
                    block.header().eb_references_announcement().cloned(),
                ));
            }
        }

        for body in self.archive.get_blocks_by_slot(slot).or_panic()? {
            let block = MultiEraBlock::decode(&body).or_panic()?;
            if block.hash() == *hash {
                return Ok(Announcement::Known(
                    block.header().eb_references_announcement().cloned(),
                ));
            }
        }

        Ok(Announcement::MissingBlock)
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

#[cfg(test)]
mod tests {
    use pallas::crypto::hash::Hash;

    use super::*;

    fn hash(byte: u8) -> BlockHash {
        Hash::new([byte; 32])
    }

    fn pt(slot: u64, byte: u8) -> ChainPoint {
        ChainPoint::Specific(slot, hash(byte))
    }

    fn ann(byte: u8, size: u32) -> EbReferencesAnnouncement {
        EbReferencesAnnouncement {
            eb_hash: hash(byte),
            eb_size: size,
        }
    }

    #[test]
    fn partition_tx_batches_respects_limit_and_handles_edges() {
        assert!(partition_tx_batches(&[], 500_000).unwrap().is_empty());
        assert_eq!(
            partition_tx_batches(&[300_000, 200_000, 1], 500_000).unwrap(),
            [0..2, 2..3]
        );
        assert_eq!(
            partition_tx_batches(&[300_000, 200_001], 500_000).unwrap(),
            [0..1, 1..2]
        );
        assert!(matches!(
            partition_tx_batches(&[100, 600_000, 100], 500_000),
            Err(PullProtocolError::TransactionTooLarge {
                index: 1,
                declared_bytes: 600_000,
                max_bytes: 500_000,
            })
        ));
    }

    #[test]
    fn header_tracker_restores_announcements_across_pending_and_sent_rollbacks() {
        let mut tracker =
            HeaderTracker::with_capacity(pt(10, 10), Announcement::Known(Some(ann(0xA0, 100))), 3);

        tracker
            .roll_forward(pt(11, 11), Some(hash(10)), false, Some(ann(0xA1, 110)))
            .unwrap();
        tracker
            .roll_forward(pt(12, 12), Some(hash(11)), true, None)
            .unwrap();

        // Rollback inside pending truncates the first certifier and preserves B1's
        // announcement.
        let rb = tracker
            .roll_back::<()>(&pt(11, 11), |_| {
                panic!("in-scope rollback does not hit storage")
            })
            .unwrap();
        assert!(matches!(rb, RollbackResult::Handled));

        tracker
            .roll_forward(pt(13, 13), Some(hash(11)), true, None)
            .unwrap();

        let batch = tracker.take_pending().unwrap();
        assert_eq!(batch.prev.point, pt(10, 10));
        assert_eq!(
            batch.prev.announcement,
            Announcement::Known(Some(ann(0xA0, 100)))
        );
        assert_eq!(batch.blocks.len(), 2);
        assert_eq!(batch.blocks[0].point, pt(11, 11));
        assert_eq!(batch.blocks[0].announcement, Some(ann(0xA1, 110)));
        assert_eq!(batch.blocks[1].point, pt(13, 13));
        assert!(batch.blocks[1].has_leios_cert);

        // Out-of-scope rollback to a recently sent block restores from memory without
        // hitting storage.
        let rb = tracker
            .roll_back::<()>(&pt(11, 11), |_| panic!("sent block should be in memory"))
            .unwrap();
        assert!(matches!(rb, RollbackResult::OutOfScope(p) if p == pt(11, 11)));

        tracker
            .roll_forward(pt(14, 14), Some(hash(11)), true, None)
            .unwrap();
        let batch = tracker.take_pending().unwrap();
        assert_eq!(batch.prev.point, pt(11, 11));
        assert_eq!(
            batch.prev.announcement,
            Announcement::Known(Some(ann(0xA1, 110)))
        );

        // Push past capacity (3) so pt(11, 11) is evicted, then roll back to it -> hits
        // lookup.
        tracker
            .roll_forward(pt(15, 15), Some(hash(14)), false, None)
            .unwrap();
        tracker
            .roll_forward(pt(16, 16), Some(hash(15)), false, None)
            .unwrap();
        let _ = tracker.take_pending().unwrap();

        let mut looked_up = None;
        let rb = tracker
            .roll_back::<()>(&pt(11, 11), |p| {
                looked_up = Some(p.clone());
                Ok(Announcement::Known(Some(ann(0xA1, 110))))
            })
            .unwrap();
        assert!(matches!(rb, RollbackResult::OutOfScope(p) if p == pt(11, 11)));
        assert_eq!(looked_up, Some(pt(11, 11)));
    }
}
