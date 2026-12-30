//! A node-to-node peer over a synthetic chain, for a node under test to sync
//! from: chain-sync and block-fetch over TCP, a tip that can keep advancing,
//! a stop that closes every connection, and faults that close one session.
//! A node of another network gets the handshake's refusal before the
//! connection closes.
//!
//! Block `n` sits at slot `n`, chained from block `n - 1`; block 1 has no
//! parent. The chain never forks.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use dolos_core::{ChainPoint, RawBlock};
use pallas::ledger::traverse::{Era, MultiEraBlock};
use pallas::network::facades::KeepAliveLoop;
use pallas::network::miniprotocols::{
    blockfetch,
    chainsync::{self, ClientRequest, HeaderContent, Tip},
    handshake::{self, n2n::VersionTable},
    keepalive, leiosfetch, peersharing, txsubmission, Point, PROTOCOL_N2N_BLOCK_FETCH,
    PROTOCOL_N2N_CHAIN_SYNC, PROTOCOL_N2N_HANDSHAKE, PROTOCOL_N2N_KEEP_ALIVE,
    PROTOCOL_N2N_LEIOS_FETCH, PROTOCOL_N2N_PEER_SHARING, PROTOCOL_N2N_TX_SUBMISSION,
};
use pallas::network::multiplexer::{self, Bearer, RunningPlexer};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::blocks::make_conway_block_with_prev;

/// The ids a request for transaction bodies asked for, and the bytes of the
/// bodies the node replied with.
pub type TxBodiesServed = (Vec<Vec<u8>>, Vec<Vec<u8>>);

/// An endorser block and its transactions served over LeiosFetch.
#[derive(Debug, Clone)]
pub struct ServedEndorserBlock {
    pub eb_bytes: Vec<u8>,
    pub txs: Vec<Vec<u8>>,
}

/// One scripted ChainSync update replayed after the opening rollback.
#[derive(Debug, Clone)]
pub enum ChainSyncStep {
    RollForward(RawBlock),
    RollBackward(ChainPoint),
}

/// How a [`PeerFixture`] serves its chain.
#[derive(Debug, Clone, Default)]
pub struct PeerOptions {
    /// The blocks the chain holds when the fixture starts.
    pub initial_blocks: u64,
    /// Add a block this often; never when `None`.
    pub produce_every: Option<Duration>,
    /// Stop, closing every connection, once this many headers were sent;
    /// none is sent past it.
    pub stop_after_headers: Option<usize>,
    /// Close the session instead of answering these intersection requests,
    /// numbered from 1 across sessions.
    pub close_at_intersects: Vec<usize>,
    /// Wait this long before answering each intersection request.
    pub intersect_delay: Option<Duration>,
    /// Close the first session that intersects once it sent this many
    /// headers.
    pub close_first_session_after_headers: Option<usize>,
    /// Close every session on its first request for the next update.
    pub close_at_first_request: bool,
    /// Close a session this long after it answered a request with an await,
    /// unless a block arrives first.
    pub close_after_await: Option<Duration>,
    /// Close the session on any block-fetch request.
    pub refuse_block_fetch: bool,
    /// Close every session that starts tx-submission this long after it
    /// does, asking for nothing.
    pub close_tx_submission: Option<Duration>,
    /// In these tx-submission sessions, numbered from 1, ask for transaction
    /// ids once, then close the session once the node replies.
    pub request_tx_ids_at: Vec<usize>,
    /// Make that request a blocking one, as a node's first request is.
    pub blocking_tx_ids_request: bool,
    /// Close that session instead if the node does not reply this soon.
    pub close_unanswered_after: Option<Duration>,
    /// In every other tx-submission session, keep asking for transaction ids
    /// and acknowledging them, and close the session at an offer of this id.
    pub close_at_offer_of: Option<Vec<u8>>,
    /// In every other tx-submission session, ask in a node's order and close
    /// the session when judging this id's body: see [`serve_as_a_node`].
    pub close_at_body_of: Option<Vec<u8>>,
    /// How many transaction ids to ask for at a time; one when zero.
    pub tx_ids_per_request: u16,
    /// Serve this block's body as bytes that decode as no block.
    pub corrupt_body: Option<u64>,
    /// Close each session with a FIN, as a node does, rather than a reset,
    /// and count the connections the node then closes too.
    pub close_with_fin: bool,
    /// Prebuilt blocks served instead of synthetic Conway blocks.
    pub custom_blocks: Vec<RawBlock>,
    /// Scripted ChainSync steps replayed in order after the opening rollback;
    /// the chain left after replaying them is served by BlockFetch.
    pub scripted_chainsync: Vec<ChainSyncStep>,
    /// Endorser blocks served over LeiosFetch, keyed by
    /// `(announcing_slot, eb_hash)`.
    pub endorser_blocks: BTreeMap<ChainPoint, ServedEndorserBlock>,
    /// Offer only N2N v7..v14 in the handshake, refusing v16 clients.
    pub refuse_v16: bool,
    /// Offer no N2N versions in the handshake, refusing every client.
    pub refuse_all_versions: bool,
    /// Hold LeiosFetch `Block` and `BlockTxs` requests open without replying.
    pub stall_leios_fetch: bool,
    /// Hold LeiosFetch `BlockTxs` requests open without replying while still
    /// answering `Block` requests.
    pub stall_leios_fetch_txs: bool,
}

struct Block {
    point: ChainPoint,
    header: HeaderContent,
    body: RawBlock,
}

impl Block {
    fn new(number: u64, parent: Option<&Block>) -> Self {
        let (point, body) =
            make_conway_block_with_prev(number, parent.and_then(|b| b.point.hash()), number);
        let block = Self::from_raw(body);
        debug_assert_eq!(block.point, point);
        block
    }

    fn from_raw(body: RawBlock) -> Self {
        let block = MultiEraBlock::decode(&body).expect("a synthetic block decodes");
        let point = ChainPoint::Specific(block.slot(), block.hash());

        let header = HeaderContent {
            variant: header_variant(block.era()),
            byron_prefix: None,
            cbor: block.header().cbor().to_vec(),
        };

        Self {
            point,
            header,
            body,
        }
    }

    fn wire_point(&self) -> Point {
        Point::try_from(self.point.clone()).expect("a block point is specific")
    }
}

/// The chain-sync header variant of a post-Byron era.
fn header_variant(era: Era) -> u8 {
    match era {
        Era::Shelley => 1,
        Era::Allegra => 2,
        Era::Mary => 3,
        Era::Alonzo => 4,
        Era::Babbage => 5,
        Era::Conway => 6,
        Era::Dijkstra => 7,
        era => panic!("the fixture has no header variant for {era}"),
    }
}

struct ChainState {
    blocks: Vec<Arc<Block>>,
    /// New chain length after each dynamic [`PeerFixture::roll_back_to`].
    rollbacks: Vec<usize>,
}

enum ChainUpdate {
    Forward {
        block: Arc<Block>,
        seen_rollbacks: usize,
        tip: Tip,
    },
    Rollback {
        point: Point,
        next: usize,
        seen_rollbacks: usize,
        tip: Tip,
    },
    AtTip {
        seen_rollbacks: usize,
    },
}

struct Chain {
    state: Mutex<ChainState>,
    updates: watch::Sender<u64>,
}

impl Chain {
    fn new(options: &PeerOptions) -> Self {
        let mut blocks: Vec<Arc<Block>> = Vec::new();

        if !options.scripted_chainsync.is_empty() {
            for step in &options.scripted_chainsync {
                match step {
                    ChainSyncStep::RollForward(raw) => {
                        blocks.push(Arc::new(Block::from_raw(raw.clone())));
                    }
                    ChainSyncStep::RollBackward(ChainPoint::Origin) => blocks.clear(),
                    ChainSyncStep::RollBackward(point) => {
                        let pos = blocks
                            .iter()
                            .position(|b| &b.point == point)
                            .expect("scripted rollback target is on the scripted chain");
                        blocks.truncate(pos + 1);
                    }
                }
            }
        } else if !options.custom_blocks.is_empty() {
            blocks.extend(
                options
                    .custom_blocks
                    .iter()
                    .cloned()
                    .map(|raw| Arc::new(Block::from_raw(raw))),
            );
        } else {
            for _ in 0..options.initial_blocks {
                let block = Block::new(blocks.len() as u64 + 1, blocks.last().map(Arc::as_ref));
                blocks.push(Arc::new(block));
            }
        }

        Self {
            state: Mutex::new(ChainState {
                blocks,
                rollbacks: Vec::new(),
            }),
            updates: watch::Sender::new(0),
        }
    }

    fn extend(&self) {
        let mut state = self.state.lock().unwrap();
        let block = Block::new(
            state.blocks.len() as u64 + 1,
            state.blocks.last().map(Arc::as_ref),
        );
        state.blocks.push(Arc::new(block));
        self.updates.send_modify(|rev| *rev += 1);
    }

    fn roll_back_to(&self, point: &ChainPoint) {
        let mut state = self.state.lock().unwrap();
        let new_len = match point {
            ChainPoint::Origin => 0,
            point => state
                .blocks
                .iter()
                .position(|b| &b.point == point)
                .map(|pos| pos + 1)
                .expect("rollback target is on the peer's chain"),
        };
        state.blocks.truncate(new_len);
        state.rollbacks.push(new_len);
        self.updates.send_modify(|rev| *rev += 1);
    }

    fn tip_point(&self) -> ChainPoint {
        self.state
            .lock()
            .unwrap()
            .blocks
            .last()
            .map_or(ChainPoint::Origin, |block| block.point.clone())
    }

    fn tip_of(blocks: &[Arc<Block>]) -> Tip {
        match blocks.last() {
            Some(block) => Tip(block.wire_point(), blocks.len() as u64),
            None => Tip(Point::Origin, 0),
        }
    }

    fn tip(&self) -> Tip {
        let state = self.state.lock().unwrap();
        Self::tip_of(&state.blocks)
    }

    fn rollback_count(&self) -> usize {
        self.state.lock().unwrap().rollbacks.len()
    }

    /// The first of `points` on the chain, the index of the block after it,
    /// and the rollback revision observed at that moment.
    fn intersect(&self, points: &[Point]) -> Option<(Point, usize, usize)> {
        let state = self.state.lock().unwrap();
        let seen = state.rollbacks.len();

        points.iter().find_map(|point| match point {
            Point::Origin => Some((Point::Origin, 0, seen)),
            Point::Specific(..) => state
                .blocks
                .iter()
                .position(|block| &block.wire_point() == point)
                .map(|index| (point.clone(), index + 1, seen)),
        })
    }

    fn next_update(&self, next: usize, seen_rollbacks: usize) -> ChainUpdate {
        let state = self.state.lock().unwrap();
        let latest = state.rollbacks.len();
        let tip = Self::tip_of(&state.blocks);

        if latest > seen_rollbacks {
            let min_len = *state.rollbacks[seen_rollbacks..]
                .iter()
                .min()
                .expect("non-empty rollback slice");
            if min_len < next {
                let point = if min_len == 0 {
                    Point::Origin
                } else {
                    state.blocks[min_len - 1].wire_point()
                };
                return ChainUpdate::Rollback {
                    point,
                    next: min_len,
                    seen_rollbacks: latest,
                    tip,
                };
            }
        }

        match state.blocks.get(next) {
            Some(block) => ChainUpdate::Forward {
                block: block.clone(),
                seen_rollbacks: latest,
                tip,
            },
            None => ChainUpdate::AtTip {
                seen_rollbacks: latest,
            },
        }
    }

    /// The bodies from `from` through `to`, when both are on the chain, with
    /// junk for block `corrupt`.
    fn range(&self, from: &Point, to: &Point, corrupt: Option<u64>) -> Vec<Vec<u8>> {
        let state = self.state.lock().unwrap();
        let blocks = &state.blocks;
        let index = |point: &Point| blocks.iter().position(|b| &b.wire_point() == point);

        match (index(from), index(to)) {
            (Some(from), Some(to)) if from <= to => blocks[from..=to]
                .iter()
                .map(|block| match corrupt {
                    Some(number) if block.point.slot() == number => vec![0xff; 8],
                    _ => block.body.to_vec(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    async fn wait_for_update(&self, next: usize, mut seen_rollbacks: usize) -> ChainUpdate {
        let mut updates = self.updates.subscribe();

        loop {
            match self.next_update(next, seen_rollbacks) {
                ChainUpdate::AtTip {
                    seen_rollbacks: latest,
                } => {
                    seen_rollbacks = latest;
                    updates
                        .changed()
                        .await
                        .expect("the chain outlives its sessions");
                }
                update => return update,
            }
        }
    }
}

struct Shared {
    chain: Chain,
    options: PeerOptions,
    refuse_v16: AtomicBool,
    handshakes: AtomicUsize,
    negotiated_versions: Mutex<Vec<u64>>,
    next_requests: AtomicUsize,
    headers_sent: AtomicUsize,
    intersects: AtomicUsize,
    intersected_at: Mutex<Vec<Instant>>,
    sessions: AtomicUsize,
    tx_submissions: AtomicUsize,
    tx_id_replies: Mutex<Vec<(usize, Vec<Vec<u8>>)>>,
    tx_bodies_served: Mutex<Vec<TxBodiesServed>>,
    leios_block_requests: Mutex<Vec<Point>>,
    leios_txs_requests: Mutex<Vec<(Point, leiosfetch::Bitmaps)>>,
    closed_by_node: AtomicUsize,
    stop: watch::Sender<bool>,
}

impl Shared {
    /// Count a header sent; true once the fixture stops on it.
    fn header_sent(&self) -> bool {
        let sent = self.headers_sent.fetch_add(1, Ordering::SeqCst) + 1;

        let stopped = self
            .options
            .stop_after_headers
            .is_some_and(|limit| sent >= limit);

        if stopped {
            self.stop.send_replace(true);
        }

        stopped
    }

    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    fn record_tx_id_reply(&self, session: usize, ids: Vec<Vec<u8>>) {
        self.tx_id_replies.lock().unwrap().push((session, ids));
    }
}

/// A peer serving a synthetic chain on a local port, on its own thread.
/// Dropping it stops it.
pub struct PeerFixture {
    shared: Arc<Shared>,
    address: SocketAddr,
    thread: Option<JoinHandle<()>>,
}

impl PeerFixture {
    /// Listen on `address` (port 0 picks a free one) for peers handshaking
    /// with `magic`. The port is bound when this returns.
    pub fn start(address: &str, magic: u64, options: PeerOptions) -> std::io::Result<Self> {
        let listener = std::net::TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;

        let shared = Arc::new(Shared {
            chain: Chain::new(&options),
            options: options.clone(),
            refuse_v16: AtomicBool::new(options.refuse_v16),
            handshakes: AtomicUsize::new(0),
            negotiated_versions: Mutex::new(Vec::new()),
            next_requests: AtomicUsize::new(0),
            headers_sent: AtomicUsize::new(0),
            intersects: AtomicUsize::new(0),
            intersected_at: Mutex::new(Vec::new()),
            sessions: AtomicUsize::new(0),
            tx_submissions: AtomicUsize::new(0),
            tx_id_replies: Mutex::new(Vec::new()),
            tx_bodies_served: Mutex::new(Vec::new()),
            leios_block_requests: Mutex::new(Vec::new()),
            leios_txs_requests: Mutex::new(Vec::new()),
            closed_by_node: AtomicUsize::new(0),
            stop: watch::Sender::new(false),
        });

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;

        let serving = shared.clone();
        let thread = std::thread::spawn(move || {
            runtime.block_on(serve(listener, magic, options.produce_every, serving));
            // Dropping the runtime drops every session, and their sockets.
            drop(runtime);
        });

        Ok(Self {
            shared,
            address,
            thread: Some(thread),
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The chain's last block, or Origin.
    pub fn tip(&self) -> ChainPoint {
        self.shared.chain.tip_point()
    }

    /// The chain-sync requests for the next update received so far, across
    /// connections. After an intersection, the first is answered with the
    /// rollback to it and each later one with a block, or with an await
    /// when there is none yet.
    pub fn next_requests(&self) -> usize {
        self.shared.next_requests.load(Ordering::SeqCst)
    }

    /// The chain-sync headers sent so far, across connections, including one
    /// sent after an await to a request made before it.
    pub fn headers_sent(&self) -> usize {
        self.shared.headers_sent.load(Ordering::SeqCst)
    }

    /// The intersection requests received so far, across connections,
    /// including those answered by closing the session.
    pub fn intersects(&self) -> usize {
        self.shared.intersects.load(Ordering::SeqCst)
    }

    /// When each intersection request arrived, in order.
    pub fn intersection_times(&self) -> Vec<Instant> {
        self.shared.intersected_at.lock().unwrap().clone()
    }

    /// The sessions that started tx-submission so far.
    pub fn tx_submissions(&self) -> usize {
        self.shared.tx_submissions.load(Ordering::SeqCst)
    }

    /// The transaction ids the node replied with, each with the number of its
    /// tx-submission session, counted from 1.
    pub fn tx_ids_offered(&self) -> Vec<(usize, Vec<u8>)> {
        self.tx_id_replies()
            .into_iter()
            .flat_map(|(session, ids)| ids.into_iter().map(move |id| (session, id)))
            .collect()
    }

    /// Each reply of transaction ids the node sent, empty ones too, in order,
    /// with the number of its tx-submission session.
    pub fn tx_id_replies(&self) -> Vec<(usize, Vec<Vec<u8>>)> {
        self.shared.tx_id_replies.lock().unwrap().clone()
    }

    /// Each request for transaction bodies, in order.
    /// [`PeerOptions::close_at_body_of`] is what asks for them.
    pub fn tx_bodies_served(&self) -> Vec<TxBodiesServed> {
        self.shared.tx_bodies_served.lock().unwrap().clone()
    }

    /// The connections closed with [`PeerOptions::close_with_fin`] that the
    /// node has closed on its side since.
    pub fn closed_by_node(&self) -> usize {
        self.shared.closed_by_node.load(Ordering::SeqCst)
    }

    /// Truncate the peer's chain back to `point` and notify active sessions.
    pub fn roll_back_to(&self, point: &ChainPoint) {
        self.shared.chain.roll_back_to(point);
    }

    /// Whether the peer refuses N2N version 16 on subsequent handshakes.
    pub fn set_refuse_v16(&self, refuse: bool) {
        self.shared.refuse_v16.store(refuse, Ordering::SeqCst);
    }

    /// Number of handshake attempts received so far, across connections.
    pub fn handshakes(&self) -> usize {
        self.shared.handshakes.load(Ordering::SeqCst)
    }

    /// Node-to-node protocol version negotiated on each accepted handshake, in
    /// order.
    pub fn negotiated_versions(&self) -> Vec<u64> {
        self.shared.negotiated_versions.lock().unwrap().clone()
    }

    /// Every LeiosFetch `BlockRequest` point received, in order.
    pub fn leios_block_requests(&self) -> Vec<Point> {
        self.shared.leios_block_requests.lock().unwrap().clone()
    }

    /// Every LeiosFetch `BlockTxsRequest` received, in order.
    pub fn leios_txs_requests(&self) -> Vec<(Point, leiosfetch::Bitmaps)> {
        self.shared.leios_txs_requests.lock().unwrap().clone()
    }

    /// Whether the fixture has stopped, by [`Self::stop`] or after
    /// [`PeerOptions::stop_after_headers`].
    pub fn is_stopped(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Close the listener and every connection, and wait until they are.
    pub fn stop(&mut self) {
        self.shared.stop.send_replace(true);

        if let Some(thread) = self.thread.take() {
            thread.join().expect("the peer fixture thread panicked");
        }
    }
}

impl Drop for PeerFixture {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn serve(
    listener: std::net::TcpListener,
    magic: u64,
    produce_every: Option<Duration>,
    shared: Arc<Shared>,
) {
    let listener = tokio::net::TcpListener::from_std(listener).expect("a nonblocking listener");
    let mut stop = shared.stop.subscribe();

    let produce = async {
        let Some(every) = produce_every else {
            return std::future::pending().await;
        };

        let mut interval = tokio::time::interval(every);
        interval.tick().await;

        loop {
            interval.tick().await;
            shared.chain.extend();
        }
    };

    let accept = async {
        loop {
            let Ok((bearer, _)) = Bearer::accept_tcp(&listener).await else {
                continue;
            };

            let connection = if shared.options.close_with_fin {
                match with_second_handle(bearer) {
                    Ok((bearer, socket)) => (bearer, Some(socket)),
                    Err(_) => continue,
                }
            } else {
                (bearer, None)
            };

            tokio::spawn(handshake(connection, magic, shared.clone()));
        }
    };

    tokio::select! {
        _ = stop.wait_for(|stopped| *stopped) => (),
        _ = produce => (),
        _ = accept => (),
    }
}

/// Server agents subscribed on one accepted TCP bearer, including LeiosFetch
/// so every mini-protocol can be driven concurrently in [`session`].
struct FixtureServer {
    plexer: RunningPlexer,
    handshake: handshake::N2NServer,
    chainsync: chainsync::N2NServer,
    blockfetch: blockfetch::Server,
    txsubmission: txsubmission::Server,
    keepalive: keepalive::Server,
    _peersharing: peersharing::Server,
    leiosfetch: leiosfetch::Server,
}

impl FixtureServer {
    fn new(bearer: Bearer) -> Self {
        let mut plexer = multiplexer::Plexer::new(bearer);

        let handshake = handshake::N2NServer::new(plexer.subscribe_server(PROTOCOL_N2N_HANDSHAKE));
        let chainsync = chainsync::N2NServer::new(plexer.subscribe_server(PROTOCOL_N2N_CHAIN_SYNC));
        let blockfetch = blockfetch::Server::new(plexer.subscribe_server(PROTOCOL_N2N_BLOCK_FETCH));
        let txsubmission =
            txsubmission::Server::new(plexer.subscribe_server(PROTOCOL_N2N_TX_SUBMISSION));
        let keepalive = keepalive::Server::new(plexer.subscribe_server(PROTOCOL_N2N_KEEP_ALIVE));
        let _peersharing =
            peersharing::Server::new(plexer.subscribe_server(PROTOCOL_N2N_PEER_SHARING));
        let leiosfetch = leiosfetch::Server::new(plexer.subscribe_server(PROTOCOL_N2N_LEIOS_FETCH));

        let plexer = plexer.spawn();

        Self {
            plexer,
            handshake,
            chainsync,
            blockfetch,
            txsubmission,
            keepalive,
            _peersharing,
            leiosfetch,
        }
    }
}

/// Answer the handshake, then serve the session. pallas's
/// `PeerServer::accept` aborts a refused connection right after queueing the
/// refusal, which the node then rarely reads; this holds it until the node
/// closes it, or for at most ten seconds.
async fn handshake((bearer, socket): (Bearer, Option<TcpStream>), magic: u64, shared: Arc<Shared>) {
    let mut peer = FixtureServer::new(bearer);

    shared.handshakes.fetch_add(1, Ordering::SeqCst);

    let versions = if shared.options.refuse_all_versions {
        VersionTable {
            values: Default::default(),
        }
    } else {
        let mut versions = VersionTable::v7_and_above(magic);
        if !shared.refuse_v16.load(Ordering::SeqCst) {
            versions.values.extend(VersionTable::only_v16(magic).values);
        }
        versions
    };

    match peer.handshake.handshake_negotiated(versions).await {
        Ok(Some((version, _))) => {
            shared.negotiated_versions.lock().unwrap().push(version);
            session(peer, &shared).await;

            if let Some(socket) = socket {
                close_with_fin(socket, &shared).await;
            }
        }
        Ok(None) => {
            let closed = peer.chainsync.recv_while_idle();
            let _ = tokio::time::timeout(Duration::from_secs(10), closed).await;
            peer.plexer.abort().await;
        }
        Err(_) => peer.plexer.abort().await,
    }
}

async fn session(peer: FixtureServer, shared: &Shared) {
    // Every agent stays alive for the session: the multiplexer fails the
    // connection on a message for a protocol whose agent was dropped, and the
    // node's submit stage speaks tx-submission.
    let FixtureServer {
        plexer,
        chainsync,
        blockfetch,
        keepalive,
        txsubmission,
        leiosfetch,
        _peersharing,
        handshake: _handshake,
    } = peer;

    let keepalive = KeepAliveLoop::server(keepalive).spawn();

    // Any protocol ending closes the connection.
    tokio::select! {
        _ = serve_chainsync(chainsync, shared) => (),
        _ = serve_blockfetch(blockfetch, shared) => (),
        _ = serve_txsubmission(txsubmission, shared) => (),
        _ = serve_leiosfetch(leiosfetch, shared) => (),
    }

    keepalive.abort();
    plexer.abort().await;
}

/// The connection, and a second handle on its socket that keeps it open once
/// the session's multiplexer is gone. The bearer resets the socket when
/// closed; the second handle closes it with a FIN instead.
fn with_second_handle(bearer: Bearer) -> std::io::Result<(Bearer, TcpStream)> {
    let Bearer::Tcp(stream) = bearer else {
        unreachable!("the fixture accepts TCP connections");
    };

    let stream = stream.into_std()?;
    let second = stream.try_clone()?;

    Ok((
        Bearer::Tcp(TcpStream::from_std(stream)?),
        TcpStream::from_std(second)?,
    ))
}

/// Send a FIN, then wait until the node closes its side too.
async fn close_with_fin(mut socket: TcpStream, shared: &Shared) {
    let _ = socket.shutdown().await;

    let mut buffer = [0; 1024];
    while let Ok(1..) = socket.read(&mut buffer).await {}

    shared.closed_by_node.fetch_add(1, Ordering::SeqCst);
}

async fn serve_chainsync(
    mut server: chainsync::N2NServer,
    shared: &Shared,
) -> Result<(), chainsync::ServerError> {
    let chain = &shared.chain;
    let options = &shared.options;

    // A client that asks for the next update without intersecting starts at
    // Origin, announced by a rollback as after any intersection.
    let mut next = 0;
    let mut seen_rollbacks = chain.rollback_count();
    let mut scripted_pos = 0;
    let mut rollback = Some(Point::Origin);
    let mut session = None;
    let mut requests = 0;
    let mut headers = 0;

    while let Some(request) = server.recv_while_idle().await? {
        if shared.stopped() {
            return Ok(());
        }

        match request {
            ClientRequest::Intersect(points) => {
                let number = shared.intersects.fetch_add(1, Ordering::SeqCst) + 1;
                shared.intersected_at.lock().unwrap().push(Instant::now());

                if options.close_at_intersects.contains(&number) {
                    return Ok(());
                }

                if let Some(delay) = options.intersect_delay {
                    tokio::time::sleep(delay).await;
                }

                match chain.intersect(&points) {
                    Some((point, after, rollbacks)) => {
                        next = after;
                        seen_rollbacks = rollbacks;
                        scripted_pos = 0;
                        rollback = Some(point.clone());
                        session.get_or_insert_with(|| {
                            shared.sessions.fetch_add(1, Ordering::SeqCst) + 1
                        });
                        server.send_intersect_found(point, chain.tip()).await?;
                    }
                    None => server.send_intersect_not_found(chain.tip()).await?,
                }
            }
            ClientRequest::RequestNext => {
                shared.next_requests.fetch_add(1, Ordering::SeqCst);
                requests += 1;

                if options.close_at_first_request && requests == 1 {
                    return Ok(());
                }

                if let Some(point) = rollback.take() {
                    server.send_roll_backward(point, chain.tip()).await?;
                    continue;
                }

                if !options.scripted_chainsync.is_empty() {
                    if let Some(step) = options.scripted_chainsync.get(scripted_pos) {
                        scripted_pos += 1;
                        match step {
                            ChainSyncStep::RollForward(raw) => {
                                let block = Block::from_raw(raw.clone());
                                server.send_roll_forward(block.header, chain.tip()).await?;
                                headers += 1;
                                if shared.header_sent() {
                                    return Ok(());
                                }
                            }
                            ChainSyncStep::RollBackward(point) => {
                                let wire = Point::try_from(point.clone())
                                    .expect("scripted rollback point is Origin or Specific");
                                server.send_roll_backward(wire, chain.tip()).await?;
                            }
                        }
                        continue;
                    }

                    server.send_await_reply().await?;
                    std::future::pending::<()>().await;
                }

                let update = match chain.next_update(next, seen_rollbacks) {
                    ChainUpdate::AtTip {
                        seen_rollbacks: latest,
                    } => {
                        seen_rollbacks = latest;
                        server.send_await_reply().await?;

                        let wait = chain.wait_for_update(next, seen_rollbacks);

                        match options.close_after_await {
                            Some(delay) => match tokio::time::timeout(delay, wait).await {
                                Ok(update) => update,
                                Err(_) => return Ok(()),
                            },
                            None => wait.await,
                        }
                    }
                    update => update,
                };

                match update {
                    ChainUpdate::Forward {
                        block,
                        seen_rollbacks: latest,
                        tip,
                    } => {
                        seen_rollbacks = latest;
                        server.send_roll_forward(block.header.clone(), tip).await?;
                        next += 1;
                        headers += 1;

                        if shared.header_sent() {
                            return Ok(());
                        }

                        if session == Some(1)
                            && options.close_first_session_after_headers == Some(headers)
                        {
                            return Ok(());
                        }
                    }
                    ChainUpdate::Rollback {
                        point,
                        next: new_next,
                        seen_rollbacks: latest,
                        tip,
                    } => {
                        next = new_next;
                        seen_rollbacks = latest;
                        server.send_roll_backward(point, tip).await?;
                    }
                    ChainUpdate::AtTip { .. } => unreachable!("wait_for_update returns an update"),
                }
            }
        }
    }

    Ok(())
}

async fn serve_blockfetch(
    mut server: blockfetch::Server,
    shared: &Shared,
) -> Result<(), blockfetch::ServerError> {
    while let Some(blockfetch::BlockRequest((from, to))) = server.recv_while_idle().await? {
        if shared.options.refuse_block_fetch {
            return Ok(());
        }

        let bodies = shared.chain.range(&from, &to, shared.options.corrupt_body);
        server.send_block_range(bodies).await?;
    }

    Ok(())
}

async fn serve_leiosfetch(
    mut server: leiosfetch::Server,
    shared: &Shared,
) -> Result<(), leiosfetch::ServerError> {
    while let Some(request) = server.recv_while_idle().await? {
        if shared.stopped() {
            return Ok(());
        }

        match request {
            leiosfetch::ClientRequest::Block(point) => {
                shared
                    .leios_block_requests
                    .lock()
                    .unwrap()
                    .push(point.clone());

                if shared.options.stall_leios_fetch {
                    std::future::pending::<()>().await;
                }

                let key = ChainPoint::from(point);
                let Some(served) = shared.options.endorser_blocks.get(&key) else {
                    return Ok(());
                };

                server.send_block(served.eb_bytes.clone()).await?;
            }
            leiosfetch::ClientRequest::BlockTxs(point, bitmaps) => {
                shared
                    .leios_txs_requests
                    .lock()
                    .unwrap()
                    .push((point.clone(), bitmaps.clone()));

                if shared.options.stall_leios_fetch || shared.options.stall_leios_fetch_txs {
                    std::future::pending::<()>().await;
                }

                let key = ChainPoint::from(point);
                let Some(served) = shared.options.endorser_blocks.get(&key) else {
                    return Ok(());
                };

                let mut selected = Vec::new();
                for (&window, &mask) in &bitmaps.0 {
                    for bit in 0..64 {
                        if (mask & (1u64 << (63 - bit))) != 0 {
                            let index = usize::from(window) * 64 + bit;
                            let Some(tx) = served.txs.get(index) else {
                                return Ok(());
                            };
                            selected.push(tx.clone());
                        }
                    }
                }

                if selected.is_empty() {
                    return Ok(());
                }

                server.send_block_txs(selected).await?;
            }
        }
    }

    Ok(())
}

/// Count each session that starts tx-submission, and close it there when told
/// to. Unless told to ask once, the fixture asks for no transactions.
async fn serve_txsubmission(mut server: txsubmission::Server, shared: &Shared) {
    if server.wait_for_init().await.is_err() {
        return std::future::pending().await;
    }

    let number = shared.tx_submissions.fetch_add(1, Ordering::SeqCst) + 1;
    let options = &shared.options;
    let per_request = options.tx_ids_per_request.max(1);

    if options.request_tx_ids_at.contains(&number) {
        if server
            .acknowledge_and_request_tx_ids(options.blocking_tx_ids_request, 0, per_request)
            .await
            .is_ok()
        {
            let reply = server.receive_next_reply();

            let reply = match options.close_unanswered_after {
                Some(delay) => match tokio::time::timeout(delay, reply).await {
                    Ok(reply) => reply,
                    Err(_) => return,
                },
                None => reply.await,
            };

            if let Ok(txsubmission::Reply::TxIds(ids)) = reply {
                shared.record_tx_id_reply(number, ids.into_iter().map(|id| id.0 .1).collect());
            }
        }

        return;
    }

    if let Some(poison) = &options.close_at_body_of {
        // Any error is the session ending, which is all this fixture does anyway.
        let _ = serve_as_a_node(&mut server, shared, number, poison, per_request).await;
        return;
    }

    if let Some(poison) = &options.close_at_offer_of {
        let mut acknowledge = 0;

        while server
            .acknowledge_and_request_tx_ids(false, acknowledge, per_request)
            .await
            .is_ok()
        {
            let Ok(txsubmission::Reply::TxIds(ids)) = server.receive_next_reply().await else {
                return;
            };

            let ids: Vec<Vec<u8>> = ids.into_iter().map(|id| id.0 .1).collect();
            let closes = ids.contains(poison);
            acknowledge = ids.len() as u16;

            shared.record_tx_id_reply(number, ids);

            if closes {
                return;
            }

            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        return;
    }

    match options.close_tx_submission {
        Some(delay) => tokio::time::sleep(delay).await,
        None => std::future::pending().await,
    }
}

/// Ask as a node's tx-submission inbound side does: a blocking first request,
/// then for each offer the bodies and a non-blocking request with what was
/// judged so far acknowledged, and a blocking one with everything acknowledged
/// once an offer is empty. A node pipelines the bodies and the non-blocking
/// request; the node under test sees and answers them in this same order.
/// An offer holding `poison` closes the session once both are answered.
async fn serve_as_a_node(
    server: &mut txsubmission::Server,
    shared: &Shared,
    number: usize,
    poison: &[u8],
    per_request: u16,
) -> Result<(), txsubmission::Error> {
    let mut judged = 0;

    loop {
        let mut offer = request_offer(server, shared, number, true, judged, per_request).await?;
        judged = 0;

        while !offer.is_empty() {
            let closes = offer.iter().any(|id| id.1 == poison);

            server.request_txs(offer.clone()).await?;

            if let txsubmission::Reply::Txs(bodies) = server.receive_next_reply().await? {
                shared.tx_bodies_served.lock().unwrap().push((
                    offer.iter().map(|id| id.1.clone()).collect(),
                    bodies.into_iter().map(|body| body.1).collect(),
                ));
            }

            let next = request_offer(server, shared, number, false, judged, per_request).await?;

            if closes {
                return Ok(());
            }

            judged = offer.len() as u16;
            offer = next;
        }
    }
}

async fn request_offer(
    server: &mut txsubmission::Server,
    shared: &Shared,
    number: usize,
    blocking: bool,
    acknowledge: u16,
    per_request: u16,
) -> Result<Vec<txsubmission::EraTxId>, txsubmission::Error> {
    server
        .acknowledge_and_request_tx_ids(blocking, acknowledge, per_request)
        .await?;

    let txsubmission::Reply::TxIds(ids) = server.receive_next_reply().await? else {
        return Ok(Vec::new());
    };

    let ids: Vec<_> = ids.into_iter().map(|id| id.0).collect();

    shared.record_tx_id_reply(number, ids.iter().map(|id| id.1.clone()).collect());

    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_variant_maps_post_byron_eras() {
        let expected = [
            (Era::Shelley, 1),
            (Era::Allegra, 2),
            (Era::Mary, 3),
            (Era::Alonzo, 4),
            (Era::Babbage, 5),
            (Era::Conway, 6),
            (Era::Dijkstra, 7),
        ];

        for (era, variant) in expected {
            assert_eq!(header_variant(era), variant, "{era}");
        }
    }
}
