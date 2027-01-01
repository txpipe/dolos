//! Unary sync (`FetchBlock`, `DumpHistory`) and `EvalTx` handlers match the
//! base responses, map off the async worker, and share the domain's query
//! limiter.

use std::time::Duration;

use dolos_core::{ArchiveStore as _, Domain as _, QueryLimiter, RawBlock, SubmitExt as _};
use dolos_testing::toy_domain::ToyDomain;
use pallas::ledger::traverse::MultiEraBlock;
use tokio::time::timeout;

use super::{
    block_ledger::tests::MAPPED_TXS,
    chain_stream_tests::{Cost, CountingLedger},
    fairness_tests::{archive_chain, spending_chain},
    masking::BlockMask,
    stream::tests::hold_permit,
};

const TXS: usize = 3;

fn decoded_ref(raw: &RawBlock) -> (u64, Vec<u8>, u64) {
    let block = MultiEraBlock::decode(raw).unwrap();
    (block.slot(), block.hash().to_vec(), block.number())
}

/// The requests that fetch the blocks of `refs` in a schema.
macro_rules! fetch_requests {
    (v1, $refs:expr) => {
        $refs
            .into_iter()
            .map(|block_ref| sync::FetchBlockRequest {
                r#ref: Some(block_ref),
                field_mask: None,
            })
            .collect::<Vec<_>>()
    };
    ($schema:ident, $refs:expr) => {
        vec![sync::FetchBlockRequest {
            r#ref: $refs,
            field_mask: None,
        }]
    };
}

/// The message that holds a transaction's inputs in a schema.
macro_rules! tx_common {
    (v1, $tx:expr) => {
        $tx.common.as_ref().unwrap()
    };
    ($schema:ident, $tx:expr) => {
        $tx
    };
}

macro_rules! unary_sync_tests {
    ($schema:ident) => {
        mod $schema {
            use pallas::interop::utxorpc::$schema::{
                spec::sync::{self, sync_service_server::SyncService as _},
                Mapper,
            };
            use tonic::{Code, Request, Status};

            use super::super::$schema::sync::{raw_to_anychain, raw_to_blockref, SyncServiceImpl};
            use super::*;
            use crate::serve::CancelTokenImpl;

            fn mapper(domain: &ToyDomain) -> Mapper<ToyDomain> {
                Mapper::new(domain.clone()).omit_absent_datums()
            }

            fn expected_anychain(
                mapper: &Mapper<ToyDomain>,
                body: &[u8],
                mask: BlockMask,
            ) -> sync::AnyChainBlock {
                sync::AnyChainBlock {
                    native_bytes: if mask.native_bytes {
                        body.to_vec().into()
                    } else {
                        Default::default()
                    },
                    chain: if mask.chain {
                        Some(sync::any_chain_block::Chain::Cardano(
                            mapper.map_block_cbor(body),
                        ))
                    } else {
                        None
                    },
                }
            }

            fn expected_blockref(
                mapper: &Mapper<ToyDomain>,
                body: &[u8],
            ) -> Option<sync::BlockRef> {
                let block = mapper.map_block_cbor(body);
                let header = block.header?;

                Some(sync::BlockRef {
                    slot: header.slot,
                    hash: header.hash,
                    height: header.height,
                    timestamp: block.timestamp,
                })
            }

            fn expected_dump(
                domain: &ToyDomain,
                from: Option<u64>,
                max_items: u32,
                mask: BlockMask,
            ) -> sync::DumpHistoryResponse {
                let mapper = mapper(domain);
                let mut range = domain.archive().get_range(from, None).unwrap();

                let items = range
                    .by_ref()
                    .take(max_items as usize)
                    .map(|(_, body)| expected_anychain(&mapper, &body, mask))
                    .collect();

                let next_token = range
                    .next()
                    .and_then(|(_, body)| expected_blockref(&mapper, &body));

                sync::DumpHistoryResponse {
                    block: items,
                    next_token,
                }
            }

            fn block_mask(paths: Option<&[&str]>) -> BlockMask {
                let owned: Vec<String> = paths
                    .unwrap_or_default()
                    .iter()
                    .map(|s| s.to_string())
                    .collect();
                BlockMask::from_paths(&owned)
            }

            fn mask_cases() -> [Option<&'static [&'static str]>; 7] {
                [
                    None,
                    Some(&[]),
                    Some(&["block.native_bytes"]),
                    Some(&["native_bytes"]),
                    Some(&["chain"]),
                    Some(&["chain", "native_bytes"]),
                    Some(&["unrecognized"]),
                ]
            }

            fn chain() -> (ToyDomain, Vec<RawBlock>) {
                let domain = ToyDomain::new(None, None);
                let blocks = spending_chain(6, TXS);
                archive_chain(&domain, &blocks);
                (domain, blocks)
            }

            async fn fetch_blocks(
                service: &SyncServiceImpl<ToyDomain, CancelTokenImpl>,
                refs: Vec<sync::BlockRef>,
                paths: Option<&[&str]>,
            ) -> Result<Vec<sync::AnyChainBlock>, Status> {
                let mut blocks = vec![];

                for mut req in fetch_requests!($schema, refs) {
                    if let Some(p) = paths {
                        req.field_mask = Some(Default::default());
                        req.field_mask.as_mut().unwrap().paths =
                            p.iter().map(|s| s.to_string()).collect();
                    }

                    let sent = service.fetch_block(Request::new(req)).await?;
                    blocks.extend(sent.into_inner().block);
                }

                Ok(blocks)
            }

            #[tokio::test]
            async fn fetch_block_sends_what_the_reference_sends() {
                let (domain, blocks) = chain();
                let service = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default());
                let mapper = mapper(&domain);

                let (_, hash2, _) = decoded_ref(&blocks[2]);
                let (_, _, height3) = decoded_ref(&blocks[3]);
                let (slot4, _, _) = decoded_ref(&blocks[4]);

                let refs = vec![
                    sync::BlockRef {
                        hash: hash2.into(),
                        ..Default::default()
                    },
                    sync::BlockRef {
                        height: height3,
                        ..Default::default()
                    },
                    sync::BlockRef {
                        slot: slot4,
                        ..Default::default()
                    },
                ];

                for paths in mask_cases() {
                    let mask = block_mask(paths);
                    let expected: Vec<_> = [&blocks[2], &blocks[3], &blocks[4]]
                        .into_iter()
                        .map(|raw| expected_anychain(&mapper, raw, mask))
                        .collect();

                    let sent = fetch_blocks(&service, refs.clone(), paths).await.unwrap();

                    assert_eq!(sent, expected, "mask: {paths:?}");

                    if mask.chain {
                        for block in &sent {
                            let Some(sync::any_chain_block::Chain::Cardano(cardano)) = &block.chain
                            else {
                                panic!("expected Cardano block");
                            };
                            assert_ne!(cardano.timestamp, 0);
                            let txs = &cardano.body.as_ref().unwrap().tx;
                            assert_eq!(txs.len(), TXS);
                            for tx in txs {
                                let common = tx_common!($schema, tx);
                                assert!(common.inputs.iter().all(|i| i.as_output.is_some()));
                            }
                        }
                    }
                }

                // Missing and empty refs return NotFound.
                for missing in [
                    sync::BlockRef::default(),
                    sync::BlockRef {
                        hash: vec![0xaa; 32].into(),
                        ..Default::default()
                    },
                    sync::BlockRef {
                        height: 9999,
                        ..Default::default()
                    },
                    sync::BlockRef {
                        slot: 999999,
                        ..Default::default()
                    },
                ] {
                    let err = fetch_blocks(&service, vec![missing], None)
                        .await
                        .unwrap_err();
                    assert_eq!(err.code(), Code::NotFound);
                }
            }

            #[tokio::test]
            async fn fetch_block_picks_matching_hash_when_slot_has_two_blocks() {
                use dolos_cardano::indexes::CardanoIndexDeltaBuilder;
                use dolos_core::ArchiveWriter as _;
                use dolos_testing::blocks::{make_byron_ebb, make_conway_block};

                let domain = ToyDomain::new(None, None);
                let (ebb_point, ebb_raw) = make_byron_ebb(0, [0u8; 32].into());
                let (main_point, main_raw) = make_conway_block(0);
                let ebb_hash = ebb_point.hash().unwrap().to_vec();
                let main_hash = main_point.hash().unwrap().to_vec();
                assert_ne!(ebb_hash, main_hash);

                let writer = domain.archive().start_writer().unwrap();
                for (point, raw) in [(&ebb_point, &ebb_raw), (&main_point, &main_raw)] {
                    let block = MultiEraBlock::decode(raw).unwrap();
                    let mut index = CardanoIndexDeltaBuilder::new();
                    index.start_block(block.slot(), block.hash().to_vec(), Some(block.number()));
                    writer.apply(point, raw).unwrap();
                    writer.apply_index(&index.build()).unwrap();
                }
                writer.commit().unwrap();

                let service = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default());
                let mapper = mapper(&domain);

                for (hash, raw) in [(&ebb_hash, &ebb_raw), (&main_hash, &main_raw)] {
                    let block_ref = sync::BlockRef {
                        hash: hash.clone().into(),
                        ..Default::default()
                    };
                    let sent = fetch_blocks(&service, vec![block_ref], None).await.unwrap();

                    assert_eq!(
                        sent,
                        vec![expected_anychain(&mapper, raw, BlockMask::all())]
                    );
                }
            }

            #[tokio::test]
            async fn dump_history_sends_what_the_reference_sends() {
                let (domain, blocks) = chain();
                let service = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default());

                let (slot2, hash2, height2) = decoded_ref(&blocks[2]);

                let starts: Vec<(&str, Option<sync::BlockRef>, Option<u64>)> = vec![
                    ("none", None, None),
                    ("empty ref", Some(sync::BlockRef::default()), None),
                    (
                        "by hash",
                        Some(sync::BlockRef {
                            hash: hash2.into(),
                            ..Default::default()
                        }),
                        Some(slot2),
                    ),
                    (
                        "by height",
                        Some(sync::BlockRef {
                            height: height2,
                            ..Default::default()
                        }),
                        Some(slot2),
                    ),
                    (
                        "by slot",
                        Some(sync::BlockRef {
                            slot: slot2,
                            ..Default::default()
                        }),
                        Some(slot2),
                    ),
                ];

                for paths in mask_cases() {
                    let mask = block_mask(paths);
                    for (label, start_token, expected_from) in &starts {
                        for max_items in [0, 2, 4, 10] {
                            let expected = expected_dump(&domain, *expected_from, max_items, mask);
                            let mut req = sync::DumpHistoryRequest {
                                start_token: start_token.clone(),
                                max_items,
                                field_mask: None,
                            };
                            if let Some(p) = paths {
                                req.field_mask = Some(Default::default());
                                req.field_mask.as_mut().unwrap().paths =
                                    p.iter().map(|s| s.to_string()).collect();
                            }

                            let sent = service
                                .dump_history(Request::new(req))
                                .await
                                .unwrap()
                                .into_inner();

                            assert_eq!(sent, expected, "{label}, max={max_items}, mask={paths:?}");

                            if let Some(next) = &sent.next_token {
                                assert_ne!(next.timestamp, 0);
                            }
                        }
                    }
                }

                // Multi-page walk via next_token reproduces every block once.
                let mut token = None;
                let mut walked = Vec::new();
                loop {
                    let resp = service
                        .dump_history(Request::new(sync::DumpHistoryRequest {
                            start_token: token,
                            max_items: 2,
                            field_mask: None,
                        }))
                        .await
                        .unwrap()
                        .into_inner();
                    walked.extend(resp.block);
                    token = resp.next_token;
                    if token.is_none() {
                        break;
                    }
                }
                assert_eq!(walked.len(), blocks.len());
                assert_eq!(
                    walked,
                    expected_dump(&domain, None, 10, BlockMask::all()).block
                );

                // Unknown start_token returns NotFound (even when max_items > 100).
                for unknown in [
                    sync::BlockRef {
                        hash: vec![0xbb; 32].into(),
                        ..Default::default()
                    },
                    sync::BlockRef {
                        height: 9999,
                        ..Default::default()
                    },
                ] {
                    let err = service
                        .dump_history(Request::new(sync::DumpHistoryRequest {
                            start_token: Some(unknown),
                            max_items: 101,
                            field_mask: None,
                        }))
                        .await
                        .unwrap_err();
                    assert_eq!(err.code(), Code::NotFound);
                }

                // Valid start_token with max_items > 100 returns InvalidArgument.
                let err = service
                    .dump_history(Request::new(sync::DumpHistoryRequest {
                        start_token: Some(sync::BlockRef {
                            slot: slot2,
                            ..Default::default()
                        }),
                        max_items: 101,
                        field_mask: None,
                    }))
                    .await
                    .unwrap_err();
                assert_eq!(err.code(), Code::InvalidArgument);
            }

            #[tokio::test]
            async fn read_tip_sends_the_last_block_of_the_wal() {
                let (domain, blocks) = chain();
                let expected = expected_blockref(&mapper(&domain), &blocks[5]).unwrap();
                let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());

                let resp = service.read_tip(Request::new(Default::default())).await;
                let tip = resp.unwrap().into_inner().tip.unwrap();

                assert_ne!(tip.timestamp, 0);
                assert_eq!(
                    (tip.slot, tip.hash, tip.timestamp),
                    (expected.slot, expected.hash, expected.timestamp)
                );
            }

            #[test]
            fn unary_mapping_cost_is_one_lookup_and_next_token_maps_no_txs() {
                let blocks = spending_chain(4, TXS);
                let ledger = CountingLedger::over(&blocks);

                assert_eq!(
                    ledger.cost_of(|| {
                        raw_to_anychain(&ledger, blocks[3].to_vec(), BlockMask::all()).unwrap();
                    }),
                    Cost {
                        lookups: 1,
                        mapped_txs: TXS,
                        block_reads: 1,
                    }
                );

                assert_eq!(
                    ledger.cost_of(|| {
                        raw_to_anychain(
                            &ledger,
                            blocks[3].to_vec(),
                            BlockMask {
                                native_bytes: true,
                                chain: false,
                            },
                        )
                        .unwrap();
                    }),
                    Cost {
                        lookups: 0,
                        mapped_txs: 0,
                        block_reads: 0,
                    }
                );

                assert_eq!(
                    ledger.cost_of(|| {
                        raw_to_blockref(&ledger, &blocks[3]).unwrap();
                    }),
                    Cost {
                        lookups: 0,
                        mapped_txs: 0,
                        block_reads: 0,
                    }
                );
            }

            #[tokio::test(flavor = "current_thread")]
            async fn fetch_block_maps_off_the_async_worker() {
                let (domain, blocks) = chain();
                let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());
                let (_, hash, _) = decoded_ref(&blocks[3]);

                let block_ref = sync::BlockRef {
                    hash: hash.into(),
                    ..Default::default()
                };

                MAPPED_TXS.set(0);
                let sent = fetch_blocks(&service, vec![block_ref], None).await.unwrap();

                assert_eq!(sent.len(), 1);
                assert_eq!(
                    MAPPED_TXS.get(),
                    0,
                    "FetchBlock mapped transactions on the async worker"
                );
            }

            #[tokio::test(flavor = "current_thread")]
            async fn dump_history_maps_off_the_async_worker() {
                let (domain, _) = chain();
                let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());

                MAPPED_TXS.set(0);
                let resp = service
                    .dump_history(Request::new(sync::DumpHistoryRequest {
                        start_token: None,
                        max_items: 4,
                        field_mask: None,
                    }))
                    .await
                    .unwrap()
                    .into_inner();

                assert_eq!(resp.block.len(), 4);
                assert!(resp.next_token.is_some());
                assert_eq!(
                    MAPPED_TXS.get(),
                    0,
                    "DumpHistory mapped transactions on the async worker"
                );
            }

            #[tokio::test]
            async fn fetch_block_waits_for_the_domains_limiter() {
                let domain = ToyDomain::new(None, None).with_query_limiter(QueryLimiter::new(1));
                let blocks = spending_chain(4, TXS);
                archive_chain(&domain, &blocks);
                let limiter = domain.query_limiter().clone();
                let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());
                let (_, hash, _) = decoded_ref(&blocks[3]);

                let (release, holder) = hold_permit(&limiter).await;
                let block_ref = sync::BlockRef {
                    hash: hash.into(),
                    ..Default::default()
                };
                let mut call = Box::pin(fetch_blocks(&service, vec![block_ref], None));
                assert!(timeout(Duration::from_millis(50), &mut call).await.is_err());

                let _ = release.send(());
                holder.await.unwrap();

                let sent = timeout(Duration::from_secs(2), call)
                    .await
                    .expect("fetch_block did not finish after permit release")
                    .unwrap();
                assert_eq!(sent.len(), 1);
                assert_eq!(limiter.in_use(), 0);
            }

            #[tokio::test]
            async fn dump_history_waits_for_the_domains_limiter() {
                let domain = ToyDomain::new(None, None).with_query_limiter(QueryLimiter::new(1));
                let blocks = spending_chain(4, TXS);
                archive_chain(&domain, &blocks);
                let limiter = domain.query_limiter().clone();
                let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());

                let (release, holder) = hold_permit(&limiter).await;

                // Invalid max_items with no start_token rejects immediately without a permit.
                let err = timeout(
                    Duration::from_millis(200),
                    service.dump_history(Request::new(sync::DumpHistoryRequest {
                        start_token: None,
                        max_items: 101,
                        field_mask: None,
                    })),
                )
                .await
                .expect("invalid_argument should not wait on the limiter")
                .unwrap_err();
                assert_eq!(err.code(), Code::InvalidArgument);

                let mut call =
                    Box::pin(service.dump_history(Request::new(sync::DumpHistoryRequest {
                        start_token: None,
                        max_items: 3,
                        field_mask: None,
                    })));
                assert!(timeout(Duration::from_millis(50), &mut call).await.is_err());

                let _ = release.send(());
                holder.await.unwrap();

                let resp = timeout(Duration::from_secs(2), call)
                    .await
                    .expect("dump_history did not finish after permit release")
                    .unwrap()
                    .into_inner();
                assert_eq!(resp.block.len(), 3);
                assert!(resp.next_token.is_some());
                assert_eq!(limiter.in_use(), 0);
            }

            #[tokio::test]
            async fn dump_history_releases_its_limiter_permit_between_blocks() {
                use std::sync::{
                    atomic::{AtomicBool, Ordering},
                    Arc,
                };

                let domain = ToyDomain::new(None, None).with_query_limiter(QueryLimiter::new(1));
                let blocks = spending_chain(25, 8);
                archive_chain(&domain, &blocks);
                let limiter = domain.query_limiter().clone();
                let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());

                let done = Arc::new(AtomicBool::new(false));
                let dump_done = done.clone();

                let (release, holder) = hold_permit(&limiter).await;

                let dump = tokio::spawn(async move {
                    let resp = service
                        .dump_history(Request::new(sync::DumpHistoryRequest {
                            start_token: None,
                            max_items: 24,
                            field_mask: None,
                        }))
                        .await
                        .unwrap()
                        .into_inner();
                    dump_done.store(true, Ordering::Release);
                    resp
                });

                // Let dump queue behind the held permit, then start a second
                // waiter that keeps queuing on the same 1-permit limiter until
                // dump finishes.
                tokio::time::sleep(Duration::from_millis(20)).await;
                let probe_limiter = limiter.clone();
                let probe_done = done.clone();
                let probe = tokio::spawn(async move {
                    let mut ran = 0usize;
                    while !probe_done.load(Ordering::Acquire) {
                        probe_limiter.run_blocking(|| ()).await.unwrap();
                        if !probe_done.load(Ordering::Acquire) {
                            ran += 1;
                        }
                    }
                    ran
                });

                tokio::time::sleep(Duration::from_millis(20)).await;
                let _ = release.send(());
                holder.await.unwrap();

                let resp = timeout(Duration::from_secs(10), dump)
                    .await
                    .expect("dump_history timed out")
                    .unwrap();
                let interleaved = timeout(Duration::from_secs(10), probe)
                    .await
                    .expect("probe timed out")
                    .unwrap();

                assert_eq!(resp.block.len(), 24);
                assert!(resp.next_token.is_some());
                assert!(
                    interleaved >= 5,
                    "expected concurrent queries to interleave between blocks, got {interleaved}"
                );
                assert_eq!(limiter.in_use(), 0);
            }
        }
    };
}

macro_rules! eval_tx_tests {
    ($module:ident, $schema:ident) => {
        mod $module {
            use pallas::interop::utxorpc::$schema::spec::{
                submit::{
                    any_chain_eval, any_chain_tx, submit_service_server::SubmitService as _,
                    AnyChainTx, EvalTxRequest,
                },
                sync::{self, sync_service_server::SyncService as _},
            };
            use tonic::{Code, Request};

            use super::super::$schema::{submit::SubmitServiceImpl, sync::SyncServiceImpl};
            use super::*;
            use crate::serve::CancelTokenImpl;

            #[tokio::test]
            async fn eval_tx_runs_under_the_domains_limiter() {
                use dolos_core::SyncExt as _;
                use dolos_testing::blocks::make_conway_block;

                let domain = ToyDomain::new(None, None).with_query_limiter(QueryLimiter::new(1));
                domain.roll_forward(make_conway_block(10).1).unwrap();

                let blocks = spending_chain(2, 1);
                let tx_raw = MultiEraBlock::decode(&blocks[1]).unwrap().txs()[0].encode();
                let limiter = domain.query_limiter().clone();
                let service = SubmitServiceImpl::new(domain.clone());

                let (release, holder) = hold_permit(&limiter).await;

                // Missing tx rejects immediately without waiting on the limiter.
                let err = timeout(
                    Duration::from_millis(200),
                    service.eval_tx(Request::new(EvalTxRequest { tx: None })),
                )
                .await
                .expect("missing tx should not wait on the limiter")
                .unwrap_err();
                assert_eq!(err.code(), Code::InvalidArgument);

                let mut call = Box::pin(service.eval_tx(Request::new(EvalTxRequest {
                    tx: Some(AnyChainTx {
                        r#type: Some(any_chain_tx::Type::Raw(tx_raw.clone().into())),
                    }),
                })));
                assert!(timeout(Duration::from_millis(50), &mut call).await.is_err());

                let _ = release.send(());
                holder.await.unwrap();

                let resp = timeout(Duration::from_secs(2), call)
                    .await
                    .expect("eval_tx did not finish after permit release")
                    .unwrap()
                    .into_inner();
                assert_eq!(limiter.in_use(), 0);

                // Compare against direct validate_tx on the same domain.
                let direct_err = {
                    let chain = domain.read_chain();
                    domain.validate_tx(&chain, &tx_raw).unwrap_err()
                };
                let Some(any_chain_eval::Chain::Cardano(eval)) = resp.report.and_then(|r| r.chain)
                else {
                    panic!("expected Cardano eval report");
                };
                assert_eq!(eval.errors.len(), 1);
                assert_eq!(eval.errors[0].msg, format!("{direct_err:#?}"));

                // Malformed CBOR matches direct validate_tx too.
                let bad_cbor = vec![0xff, 0x00];
                let bad_resp = service
                    .eval_tx(Request::new(EvalTxRequest {
                        tx: Some(AnyChainTx {
                            r#type: Some(any_chain_tx::Type::Raw(bad_cbor.clone().into())),
                        }),
                    }))
                    .await
                    .unwrap()
                    .into_inner();
                let direct_bad = {
                    let chain = domain.read_chain();
                    domain.validate_tx(&chain, &bad_cbor).unwrap_err()
                };
                let Some(any_chain_eval::Chain::Cardano(bad_eval)) =
                    bad_resp.report.and_then(|r| r.chain)
                else {
                    panic!("expected Cardano eval report");
                };
                assert_eq!(bad_eval.errors.len(), 1);
                assert_eq!(bad_eval.errors[0].msg, format!("{direct_bad:#?}"));
            }

            #[tokio::test(flavor = "current_thread")]
            async fn eval_tx_validates_off_worker_while_holding_limiter_permit() {
                use std::sync::{mpsc, Arc, Mutex};
                use std::thread::ThreadId;

                use dolos_cardano::EpochState;
                use dolos_core::{FixedNamespace as _, SyncExt as _};
                use dolos_testing::{
                    blocks::make_conway_block,
                    faults::{FaultyToyDomain, TestFault},
                };

                let worker_thread = std::thread::current().id();
                let inner = ToyDomain::new(None, None).with_query_limiter(QueryLimiter::new(1));
                inner.roll_forward(make_conway_block(10).1).unwrap();

                let blocks = spending_chain(2, 1);
                let tx_raw = MultiEraBlock::decode(&blocks[1]).unwrap().txs()[0].encode();
                let domain = FaultyToyDomain::new(inner, TestFault::None);
                let limiter = domain.query_limiter().clone();
                let sync_service = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default());
                let submit_service = SubmitServiceImpl::new(domain.clone());

                let observations: Arc<Mutex<Vec<(ThreadId, usize)>>> = Arc::default();
                let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
                let (release_tx, release_rx) = mpsc::channel::<()>();

                let hook_obs = observations.clone();
                let hook_limiter = limiter.clone();
                let mut entered_tx = Some(entered_tx);
                domain.after_entity_read(EpochState::NS, move |_| {
                    hook_obs
                        .lock()
                        .unwrap()
                        .push((std::thread::current().id(), hook_limiter.in_use()));
                    if let Some(tx) = entered_tx.take() {
                        let _ = tx.send(());
                        let _ = release_rx.recv_timeout(Duration::from_secs(2));
                    }
                });

                let eval_tx_raw = tx_raw.clone();
                let eval_call = tokio::spawn(async move {
                    submit_service
                        .eval_tx(Request::new(EvalTxRequest {
                            tx: Some(AnyChainTx {
                                r#type: Some(any_chain_tx::Type::Raw(eval_tx_raw.into())),
                            }),
                        }))
                        .await
                });

                let entered = timeout(Duration::from_secs(1), entered_rx).await;

                let timer_ok = timeout(
                    Duration::from_millis(200),
                    tokio::time::sleep(Duration::from_millis(10)),
                )
                .await
                .is_ok();
                let tip_ok = timeout(
                    Duration::from_millis(200),
                    sync_service.read_tip(Request::new(sync::ReadTipRequest::default())),
                )
                .await
                .map(|r| r.is_ok())
                .unwrap_or(false);
                let in_use_during = limiter.in_use();
                let second_blocked =
                    timeout(Duration::from_millis(50), limiter.run_blocking(|| ()))
                        .await
                        .is_err();

                let _ = release_tx.send(());

                let resp = timeout(Duration::from_secs(2), eval_call)
                    .await
                    .expect("eval_tx did not finish after release")
                    .unwrap()
                    .unwrap()
                    .into_inner();

                assert!(
                    entered.is_ok() && entered.unwrap().is_ok(),
                    "validate_tx did not reach state read on a blocking thread"
                );
                assert!(timer_ok, "timer stalled while validate_tx was running");
                assert!(tip_ok, "ReadTip stalled while validate_tx was running");
                assert_eq!(
                    in_use_during, 1,
                    "domain limiter permit was not held while validate_tx ran"
                );
                assert!(
                    second_blocked,
                    "a concurrent limiter call was not blocked while validate_tx held the permit"
                );
                assert_eq!(limiter.in_use(), 0);

                let obs = observations.lock().unwrap().clone();
                assert!(!obs.is_empty(), "validate_tx hook never ran");
                for (tid, in_use) in obs {
                    assert_ne!(
                        tid, worker_thread,
                        "validate_tx ran on the async worker thread"
                    );
                    assert_eq!(
                        in_use, 1,
                        "validate_tx ran without holding the domain's limiter permit"
                    );
                }

                domain.after_entity_read(EpochState::NS, |_| {});
                let direct_err = {
                    let chain = domain.read_chain();
                    domain.validate_tx(&chain, &tx_raw).unwrap_err()
                };
                let Some(any_chain_eval::Chain::Cardano(eval)) = resp.report.and_then(|r| r.chain)
                else {
                    panic!("expected Cardano eval report");
                };
                assert_eq!(eval.errors.len(), 1);
                assert_eq!(eval.errors[0].msg, format!("{direct_err:#?}"));
            }
        }
    };
}

unary_sync_tests!(v1alpha);
unary_sync_tests!(v1beta);
unary_sync_tests!(v1);

eval_tx_tests!(v1alpha_eval_tx, v1alpha);
eval_tx_tests!(v1beta_eval_tx, v1beta);
