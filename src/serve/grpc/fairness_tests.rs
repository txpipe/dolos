//! A chain stream replaying old blocks leaves the runtime free to answer
//! everything else. These go through the services alone.

use std::{
    future::Future,
    time::{Duration, Instant},
};

use dolos_cardano::indexes::CardanoIndexDeltaBuilder;
use dolos_core::{
    ArchiveStore as _, ArchiveWriter as _, ChainPoint, Domain as _, RawBlock, WalStore as _,
};
use dolos_testing::{
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::{ToyDomain, ToyStores},
};
use futures_core::Stream;
use futures_util::StreamExt as _;
use pallas::ledger::traverse::MultiEraBlock;

/// `blocks` blocks of `txs` transactions, each spending the output the
/// transaction at its place in the block before produced.
pub(super) fn spending_chain(blocks: usize, txs: usize) -> Vec<RawBlock> {
    build_synthetic_blocks(SyntheticBlockConfig {
        block_count: blocks,
        txs_per_block: txs,
        spend_previous_outputs: true,
        ..Default::default()
    })
    .0
}

pub(super) fn point_of(raw: &RawBlock) -> ChainPoint {
    let block = MultiEraBlock::decode(raw).unwrap();

    ChainPoint::Specific(block.slot(), block.hash())
}

/// Put `blocks` and their transaction lookups in the archive, and the WAL at
/// the last of them, as a node that synced past them holds them: a replay
/// reads them from the archive and then follows the tip.
pub(super) fn archive_chain<B: ToyStores>(domain: &ToyDomain<B>, blocks: &[RawBlock]) {
    let writer = domain.archive().start_writer().unwrap();

    for raw in blocks {
        let block = MultiEraBlock::decode(raw).unwrap();
        let hash = block.hash().to_vec();

        let mut index = CardanoIndexDeltaBuilder::new();
        index.start_block(block.slot(), hash, Some(block.number()));
        for tx in block.txs() {
            index.add_tx_hash(tx.hash().to_vec());
        }

        writer.apply(&point_of(raw), raw).unwrap();
        writer.apply_index(&index.build()).unwrap();
    }

    writer.commit().unwrap();
    domain
        .wal()
        .reset_to(&point_of(blocks.last().unwrap()))
        .unwrap();
}

const BLOCKS: usize = 3000;
const TXS: usize = 4;
const DUMP_BLOCKS: usize = 101;
const DUMP_TXS: usize = 30;

/// The longest a timer or a unary call may take while work runs.
const BOUND: Duration = Duration::from_millis(250);

/// Run `work` on the runtime's one worker while requiring a 10 ms timer and
/// `call` to keep answering meanwhile.
async fn answers_while<W, R, F, Fut>(work: W, min_samples: usize, call: F) -> R
where
    W: Future<Output = R> + Send + 'static,
    R: Send + 'static,
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let (started, probing) = tokio::sync::oneshot::channel();
    let (finished, mut done) = tokio::sync::oneshot::channel();

    let probe = tokio::spawn(async move {
        let mut started = Some(started);
        let (mut samples, mut worst) = (0, Duration::ZERO);

        while matches!(
            done.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ) {
            if let Some(started) = started.take() {
                started.send(()).unwrap();
            }

            let asked = Instant::now();
            tokio::time::sleep(Duration::from_millis(10)).await;
            worst = worst.max(asked.elapsed());

            let asked = Instant::now();
            call().await;
            worst = worst.max(asked.elapsed());

            samples += 1;
        }

        (samples, worst)
    });

    let run = tokio::spawn(async move {
        probing.await.unwrap();
        let output = work.await;
        finished.send(()).unwrap();
        output
    });

    let output = run.await.unwrap();

    let (samples, worst) = probe.await.unwrap();
    assert!(worst < BOUND, "an answer took {worst:?}");
    assert!(
        samples >= min_samples,
        "only {samples} samples while work ran (expected at least {min_samples})"
    );
    output
}

/// Drain `count` items of `stream` in a tight loop on the runtime's one worker,
/// and require a 10 ms timer and `call` to keep answering meanwhile.
async fn answers_while_draining<S, T, F, Fut>(stream: S, count: usize, call: F)
where
    S: Stream<Item = Result<T, tonic::Status>> + Send + Unpin + 'static,
    T: Send + 'static,
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let seen = answers_while(
        async move {
            let mut stream = stream.take(count);
            let mut seen = 0;
            while let Some(item) = stream.next().await {
                item.unwrap();
                seen += 1;
            }
            seen
        },
        11,
        call,
    )
    .await;

    assert_eq!(seen, count);
}

macro_rules! watch_tx_fairness_tests {
    ($module:ident, $schema:ident) => {
        mod $module {
            use pallas::interop::utxorpc::$schema::spec::{
                cardano,
                watch::{self, watch_service_server::WatchService as _, *},
            };
            use tonic::Request;

            use super::super::$schema::watch::WatchServiceImpl;
            use super::{
                $schema::{old_chain, read_tip},
                *,
            };
            use crate::serve::CancelTokenImpl;

            async fn watch_answers(predicate: Option<TxPredicate>, count: usize) {
                let (domain, from) = old_chain();
                let service = WatchServiceImpl::new(domain.clone(), CancelTokenImpl::default());

                let stream = service
                    .watch_tx(Request::new(WatchTxRequest {
                        predicate,
                        intersect: vec![watch::BlockRef {
                            slot: from.slot(),
                            hash: from.hash().unwrap().to_vec().into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }))
                    .await
                    .unwrap()
                    .into_inner();

                answers_while_draining(stream, count, read_tip(&domain)).await;
            }

            /// An address no transaction of the chain spends from or pays.
            #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
            async fn a_watch_that_matches_nothing() {
                let nobody = cardano::TxPattern {
                    has_address: Some(cardano::AddressPattern {
                        exact_address: vec![0x61; 29].into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                };

                let predicate = TxPredicate {
                    r#match: Some(AnyChainTxPattern {
                        chain: Some(any_chain_tx_pattern::Chain::Cardano(nobody)),
                    }),
                    ..Default::default()
                };

                watch_answers(Some(predicate), BLOCKS - 1).await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
            async fn a_watch_that_matches_everything() {
                watch_answers(None, (BLOCKS - 1) * TXS).await;
            }
        }
    };
}

macro_rules! fairness_tests {
    ($schema:ident) => {
        mod $schema {
            use std::sync::Arc;

            use pallas::interop::utxorpc::$schema::spec::sync::{
                sync_service_server::SyncService as _, *,
            };
            use tonic::Request;

            use super::super::$schema::sync::SyncServiceImpl;
            use super::*;
            use crate::serve::CancelTokenImpl;

            pub(super) fn old_chain() -> (ToyDomain, ChainPoint) {
                let domain = ToyDomain::new(None, None);
                let blocks = spending_chain(BLOCKS, TXS);
                archive_chain(&domain, &blocks);

                (domain, point_of(&blocks[0]))
            }

            /// Any unary call; this one reads the WAL.
            pub(super) fn read_tip(
                domain: &ToyDomain,
            ) -> impl Fn() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send + 'static
            {
                let service = Arc::new(SyncServiceImpl::new(
                    domain.clone(),
                    CancelTokenImpl::default(),
                ));

                move || {
                    let service = service.clone();
                    Box::pin(async move {
                        let request = Request::new(ReadTipRequest::default());
                        service.read_tip(request).await.unwrap();
                    })
                }
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
            async fn a_follow_tip() {
                let (domain, from) = old_chain();
                let service = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default());

                let stream = service
                    .follow_tip(Request::new(FollowTipRequest {
                        intersect: vec![sync_ref(&from)],
                        ..Default::default()
                    }))
                    .await
                    .unwrap()
                    .into_inner();

                // The intersection, then every block after it.
                answers_while_draining(stream, BLOCKS, read_tip(&domain)).await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
            async fn a_100_block_dump_history() {
                let domain = ToyDomain::new(None, None);
                let blocks = spending_chain(DUMP_BLOCKS, DUMP_TXS);
                archive_chain(&domain, &blocks);

                let service = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default());

                let response = answers_while(
                    async move {
                        service
                            .dump_history(Request::new(DumpHistoryRequest {
                                start_token: None,
                                max_items: 100,
                                field_mask: None,
                            }))
                            .await
                            .unwrap()
                            .into_inner()
                    },
                    5,
                    read_tip(&domain),
                )
                .await;

                assert_eq!(response.block.len(), 100);
                assert!(response.next_token.is_some());
            }

            fn sync_ref(
                point: &ChainPoint,
            ) -> pallas::interop::utxorpc::$schema::spec::sync::BlockRef {
                pallas::interop::utxorpc::$schema::spec::sync::BlockRef {
                    slot: point.slot(),
                    hash: point.hash().unwrap().to_vec().into(),
                    ..Default::default()
                }
            }
        }
    };
}

fairness_tests!(v1alpha);
fairness_tests!(v1beta);
fairness_tests!(v1);

watch_tx_fairness_tests!(v1alpha_watch_tx, v1alpha);
watch_tx_fairness_tests!(v1beta_watch_tx, v1beta);
