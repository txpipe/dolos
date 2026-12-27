//! Chain-sync sessions as a relay peer sees them, over a real TCP connection.

use std::{collections::HashMap, future::Future, time::Duration};

use dolos_core::{ArchiveStore as _, ArchiveWriter as _, LogValue, TipEvent, WalStore as _};
use dolos_testing::{blocks::make_conway_block, toy_domain::ToyDomain};
use pallas::{
    ledger::traverse::MultiEraBlock,
    network::{
        facades::{PeerClient, PeerServer, DEFAULT_HANDSHAKE_TIMEOUT},
        miniprotocols::{
            chainsync::{HeaderContent, NextResponse, Tip},
            Point,
        },
    },
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};

use crate::prelude::*;

const MAGIC: u64 = 2;

type Blocks = Vec<(ChainPoint, RawBlock)>;

fn blocks(slots: &[u64]) -> Blocks {
    slots.iter().map(|slot| make_conway_block(*slot)).collect()
}

fn write_archive<D: Domain>(domain: &D, blocks: &[(ChainPoint, RawBlock)]) {
    let writer = domain.archive().start_writer().unwrap();
    for (point, block) in blocks {
        writer.apply(point, block).unwrap();
    }
    writer.commit().unwrap();
}

fn write_wal<D: Domain>(domain: &D, blocks: &[(ChainPoint, RawBlock)]) {
    let entries = blocks
        .iter()
        .map(|(point, block)| {
            let value = LogValue {
                block: block.to_vec(),
                delta: vec![],
                inputs: HashMap::new(),
            };
            (point.clone(), value)
        })
        .collect();

    domain.wal().append_entries(entries).unwrap();
}

/// Serve one peer the relay's full session and connect to it.
async fn connect<D: Domain>(domain: D) -> (PeerClient, JoinHandle<Result<(), ServeError>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let peer = PeerServer::accept_with_timeout(&listener, MAGIC, DEFAULT_HANDSHAKE_TIMEOUT)
            .await
            .unwrap();

        super::handle_session(domain, peer, CancelTokenImpl::default()).await
    });

    let client = PeerClient::connect(address, MAGIC).await.unwrap();

    (client, server)
}

async fn within<F: Future>(future: F) -> F::Output {
    timeout(Duration::from_secs(5), future)
        .await
        .expect("the peer got no reply and no EOF")
}

fn to_point(point: &ChainPoint) -> Point {
    Point::try_from(point.clone()).unwrap()
}

async fn intersect(client: &mut PeerClient, point: &ChainPoint) -> Point {
    let (found, Tip(tip, _)) = within(client.chainsync().find_intersect(vec![to_point(point)]))
        .await
        .unwrap();

    assert_eq!(found, Some(to_point(point)));

    tip
}

async fn expect_rollback(client: &mut PeerClient, point: &ChainPoint) {
    match within(client.chainsync().request_next()).await.unwrap() {
        NextResponse::RollBackward(got, _) => assert_eq!(got, to_point(point)),
        NextResponse::RollForward(..) => panic!("expected a rollback, got a roll forward"),
        NextResponse::Await => panic!("expected a rollback, got an await"),
    }
}

fn header_of(block: &RawBlock) -> Vec<u8> {
    MultiEraBlock::decode(block)
        .unwrap()
        .header()
        .cbor()
        .to_vec()
}

fn expect_header(response: NextResponse<HeaderContent>, block: &RawBlock) {
    match response {
        NextResponse::RollForward(got, _) => assert_eq!(got.cbor, header_of(block)),
        NextResponse::RollBackward(point, _) => {
            panic!("expected a roll forward, got a rollback to {point:?}")
        }
        NextResponse::Await => panic!("expected a roll forward, got an await"),
    }
}

async fn expect_forward(client: &mut PeerClient, block: &RawBlock) {
    expect_header(
        within(client.chainsync().request_next()).await.unwrap(),
        block,
    );
}

/// Ask for the next block with none available, then see `block` arrive at the
/// tip.
async fn expect_await_then_forward<D: Domain>(
    client: &mut PeerClient,
    domain: &D,
    point: &ChainPoint,
    block: &RawBlock,
) {
    within(client.chainsync().send_request_next())
        .await
        .unwrap();

    assert!(matches!(
        within(client.chainsync().recv_while_can_await())
            .await
            .unwrap(),
        NextResponse::Await
    ));

    domain.notify_tip(TipEvent::Apply(point.clone(), block.clone()));

    expect_header(
        within(client.chainsync().recv_while_must_reply())
            .await
            .unwrap(),
        block,
    );
}

#[tokio::test]
async fn a_first_intersect_is_answered_and_every_block_after_it_follows() {
    let domain = ToyDomain::new(None, None);
    let chain = blocks(&[100, 110, 120, 130]);
    write_archive(&domain, &chain[..3]);
    write_wal(&domain, &chain[2..]);

    let (mut client, _server) = connect(domain).await;

    let tip = intersect(&mut client, &chain[0].0).await;
    assert_eq!(tip, to_point(&chain[3].0));

    expect_rollback(&mut client, &chain[0].0).await;
    expect_forward(&mut client, &chain[1].1).await;
    expect_forward(&mut client, &chain[2].1).await;
    expect_forward(&mut client, &chain[3].1).await;
}

#[tokio::test]
async fn a_tip_intersection_waits_for_the_next_block() {
    let domain = ToyDomain::new(None, None);
    let chain = blocks(&[100, 110, 120]);
    write_wal(&domain, &chain[..2]);

    let (mut client, _server) = connect(domain.clone()).await;

    intersect(&mut client, &chain[1].0).await;
    expect_rollback(&mut client, &chain[1].0).await;

    expect_await_then_forward(&mut client, &domain, &chain[2].0, &chain[2].1).await;
}

#[tokio::test]
async fn a_first_intersect_on_no_known_point_is_answered_not_found() {
    let domain = ToyDomain::new(None, None);
    let chain = blocks(&[100, 110]);
    write_wal(&domain, &chain);

    let (mut client, _server) = connect(domain).await;

    let unknown = Point::Specific(999, vec![0; 32]);
    let (found, Tip(tip, _)) = within(client.chainsync().find_intersect(vec![unknown]))
        .await
        .unwrap();

    assert_eq!(found, None);
    assert_eq!(tip, to_point(&chain[1].0));
}

#[tokio::test]
async fn a_dijkstra_block_header_relays_and_decodes_to_the_same_hash() {
    use std::sync::Arc;

    use pallas::ledger::traverse::{Era, MultiEraHeader};

    let raw = Arc::new(
        hex::decode(include_str!("../../crates/cardano/test_data/dijkstra6.block").trim()).unwrap(),
    );
    let block = MultiEraBlock::decode(&raw).unwrap();
    assert_eq!(block.era(), Era::Dijkstra);
    let expected_hash = block.header().hash();
    let expected_slot = block.slot();
    let expected_number = block.number();
    let expected_cbor = block.header().cbor().to_vec();
    let dijkstra_point = ChainPoint::Specific(expected_slot, expected_hash);

    let domain = ToyDomain::new(None, None);
    let (conway_point, conway_block) = make_conway_block(100);
    let chain = vec![(conway_point.clone(), conway_block), (dijkstra_point, raw)];
    write_wal(&domain, &chain);

    let (mut client, _server) = connect(domain).await;

    intersect(&mut client, &conway_point).await;
    expect_rollback(&mut client, &conway_point).await;

    match within(client.chainsync().request_next()).await.unwrap() {
        NextResponse::RollForward(got, _) => {
            assert_eq!(got.variant, 7);
            assert_eq!(got.byron_prefix, None);
            assert_eq!(got.cbor, expected_cbor);

            let decoded =
                MultiEraHeader::decode(got.variant, got.byron_prefix.map(|(t, _)| t), &got.cbor)
                    .unwrap();
            assert_eq!(decoded.era(), Era::Dijkstra);
            assert_eq!(decoded.hash(), expected_hash);
            assert_eq!(decoded.slot(), expected_slot);
            assert_eq!(decoded.number(), expected_number);
        }
        NextResponse::RollBackward(point, _) => {
            panic!("expected a roll forward, got a rollback to {point:?}")
        }
        NextResponse::Await => panic!("expected a roll forward, got an await"),
    }
}

#[tokio::test]
async fn an_unknown_block_era_ends_the_session_without_panicking() {
    use std::sync::Arc;

    let domain = ToyDomain::new(None, None);
    let (conway_point, conway_block) = make_conway_block(100);
    let (unknown_point, unknown_raw) = make_conway_block(110);
    let mut bad_bytes = unknown_raw.to_vec();
    // `make_conway_block` wraps an empty Conway block with tag 6 (Babbage);
    // either way, tag 9 is not a valid block wrapper era.
    assert_eq!(bad_bytes[1], 6);
    bad_bytes[1] = 9;
    assert!(MultiEraBlock::decode(&bad_bytes).is_err());

    let chain = vec![
        (conway_point.clone(), conway_block),
        (unknown_point, Arc::new(bad_bytes)),
    ];
    write_wal(&domain, &chain);

    let (mut client, server) = connect(domain).await;

    intersect(&mut client, &conway_point).await;
    expect_rollback(&mut client, &conway_point).await;

    let next = within(client.chainsync().request_next()).await;
    assert!(next.is_err(), "expected session error, got {next:?}");

    let server_result = within(server).await.unwrap();
    assert!(server_result.is_ok(), "server returned {server_result:?}");
}
