//! `WatchTx` and `FollowTip` send what mapping every transaction on its own
//! and the whole block for each match sends, at a cost linear in the block.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use dolos_cardano::CardanoLogicConfig;
use dolos_core::{Domain as _, RawBlock, TipEvent};
use dolos_testing::{
    measured::MeasuredStores,
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::{MemoryStores, ToyDomain},
};
use futures_util::StreamExt as _;
use pallas::{
    interop::utxorpc::{LedgerContext, TxoRef, UtxoMap},
    ledger::traverse::MultiEraBlock,
};

use super::{
    block_ledger::tests::MAPPED_TXS,
    fairness_tests::{archive_chain, point_of, spending_chain},
    masking::BlockMask,
};

const TXS: usize = 3;

type MeasuredDomain = ToyDomain<MeasuredStores<MemoryStores>>;

/// A domain that counts the ledger lookups made through it.
#[derive(Clone)]
pub(super) struct CountingLedger {
    domain: MeasuredDomain,
    lookups: Arc<AtomicUsize>,
}

/// What mapping one event asked for.
#[derive(Debug, PartialEq)]
pub(super) struct Cost {
    pub(super) lookups: usize,
    pub(super) mapped_txs: usize,
    pub(super) block_reads: u64,
}

impl CountingLedger {
    pub(super) fn over(blocks: &[RawBlock]) -> Self {
        let domain = MeasuredDomain::with_backend(
            Arc::new(dolos_cardano::include::devnet::load()),
            CardanoLogicConfig::default(),
            None,
            None,
        );
        archive_chain(&domain, blocks);

        Self {
            domain,
            lookups: Default::default(),
        }
    }

    pub(super) fn cost_of(&self, work: impl FnOnce()) -> Cost {
        self.lookups.store(0, Ordering::Relaxed);
        self.domain.archive().counters.reset();
        MAPPED_TXS.set(0);

        work();

        Cost {
            lookups: self.lookups.load(Ordering::Relaxed),
            mapped_txs: MAPPED_TXS.get(),
            block_reads: self.domain.archive().counters.snapshot().block_reads,
        }
    }
}

impl LedgerContext for CountingLedger {
    fn get_utxos(&self, refs: &[TxoRef]) -> Option<UtxoMap> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        self.domain.get_utxos(refs)
    }

    fn get_slot_timestamp(&self, slot: u64) -> Option<u64> {
        self.domain.get_slot_timestamp(slot)
    }
}

fn apply(raw: &RawBlock) -> TipEvent {
    TipEvent::Apply(point_of(raw), raw.clone())
}

fn undo(raw: &RawBlock) -> TipEvent {
    TipEvent::Undo(point_of(raw), raw.clone())
}

/// A replay of `blocks` from the first of them.
fn replay(blocks: &[RawBlock]) -> Vec<TipEvent> {
    std::iter::once(TipEvent::Mark(point_of(&blocks[0])))
        .chain(blocks[1..].iter().map(apply))
        .collect()
}

/// Blocks rolled forward, back and forward again at the tip `blocks` ends at.
fn rollback(blocks: &[RawBlock]) -> Vec<TipEvent> {
    let [.., a, b] = blocks else {
        panic!("the chain is too short");
    };

    let mut events = vec![TipEvent::Mark(point_of(b))];
    events.extend([apply(a), apply(b), undo(b), undo(a), apply(a), apply(b)]);
    events
}

macro_rules! watch_tx_tests {
    ($module:ident, $schema:ident) => {
        mod $module {
            use pallas::interop::utxorpc::$schema::spec::{
                cardano::{AddressPattern, AssetPattern, TxOutputPattern, TxPattern},
                watch::{self, watch_service_server::WatchService as _, TxPredicate},
            };
            use tonic::Request;

            use super::super::$schema::watch::{apply_predicate, event_actions, WatchServiceImpl};
            use super::{
                $schema::{chain, mapper, publish},
                *,
            };
            use crate::serve::CancelTokenImpl;

            /// The reference for `WatchTx`: each transaction mapped on its own,
            /// and the whole block again for each match.
            fn expected_watch(
                domain: &ToyDomain,
                events: &[TipEvent],
                predicate: Option<&TxPredicate>,
            ) -> Vec<watch::WatchTxResponse> {
                use watch::watch_tx_response::Action;

                let mapper = mapper(domain);

                let matches = |raw: &RawBlock| -> Vec<watch::AnyChainTx> {
                    let block = MultiEraBlock::decode(raw).unwrap();
                    block
                        .txs()
                        .iter()
                        .map(|tx| mapper.map_tx(tx))
                        .filter(|tx| predicate.is_none_or(|x| apply_predicate(x, tx)))
                        .map(|tx| watch::AnyChainTx {
                            chain: Some(watch::any_chain_tx::Chain::Cardano(tx)),
                            block: Some(watch::AnyChainBlock {
                                native_bytes: raw.to_vec().into(),
                                chain: Some(watch::any_chain_block::Chain::Cardano(
                                    mapper.map_block(&block),
                                )),
                            }),
                        })
                        .collect()
                };

                let actions = events.iter().flat_map(|event| match event {
                    TipEvent::Mark(_) => vec![],
                    TipEvent::Undo(_, raw) => matches(raw).into_iter().map(Action::Undo).collect(),
                    TipEvent::Apply(_, raw) => {
                        let txs = matches(raw);
                        if txs.is_empty() {
                            let header = mapper.map_block_cbor(raw).header.unwrap();
                            vec![Action::Idle(watch::BlockRef {
                                slot: header.slot,
                                hash: header.hash,
                                height: header.height,
                            })]
                        } else {
                            txs.into_iter().map(Action::Apply).collect()
                        }
                    }
                });

                actions
                    .map(|action| watch::WatchTxResponse {
                        action: Some(action),
                    })
                    .collect()
            }

            fn matching(pattern: TxPattern) -> TxPredicate {
                TxPredicate {
                    r#match: Some(watch::AnyChainTxPattern {
                        chain: Some(watch::any_chain_tx_pattern::Chain::Cardano(pattern)),
                    }),
                    ..Default::default()
                }
            }

            fn to(address: &[u8]) -> Option<TxOutputPattern> {
                Some(TxOutputPattern {
                    address: Some(AddressPattern {
                        exact_address: address.to_vec().into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }

            fn produces(address: &[u8]) -> TxPredicate {
                matching(TxPattern {
                    produces: to(address),
                    ..Default::default()
                })
            }

            fn consumes(address: &[u8]) -> TxPredicate {
                matching(TxPattern {
                    consumes: to(address),
                    ..Default::default()
                })
            }

            fn touches(address: &[u8]) -> TxPredicate {
                matching(TxPattern {
                    has_address: Some(AddressPattern {
                        exact_address: address.to_vec().into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }

            fn asset_pattern(policy_id: &[u8], asset_name: &[u8]) -> AssetPattern {
                AssetPattern {
                    policy_id: policy_id.to_vec().into(),
                    asset_name: asset_name.to_vec().into(),
                }
            }

            fn moves_asset(policy_id: &[u8], asset_name: &[u8]) -> TxPredicate {
                matching(TxPattern {
                    moves_asset: Some(asset_pattern(policy_id, asset_name)),
                    ..Default::default()
                })
            }

            fn produces_asset(policy_id: &[u8], asset_name: &[u8]) -> TxPredicate {
                matching(TxPattern {
                    produces: Some(TxOutputPattern {
                        asset: Some(asset_pattern(policy_id, asset_name)),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }

            /// Where the second transaction of `raw` pays. The third of the
            /// block before pays there too, and no other.
            fn paid_second(raw: &RawBlock) -> Vec<u8> {
                let block = MultiEraBlock::decode(raw).unwrap();
                let txs = block.txs();
                let outputs = txs[1].outputs();
                let address = outputs[0].address().unwrap();
                address.to_vec()
            }

            fn predicates(paid: &[u8]) -> Vec<(&'static str, Option<TxPredicate>)> {
                let anything = TxPredicate::default();
                let cfg = SyntheticBlockConfig::default();

                vec![
                    ("none", None),
                    ("an output", Some(produces(paid))),
                    ("an input", Some(consumes(paid))),
                    ("either side", Some(touches(paid))),
                    (
                        "moves an asset",
                        Some(moves_asset(&cfg.policy_id, cfg.asset_name.as_bytes())),
                    ),
                    (
                        "not an output",
                        Some(TxPredicate {
                            not: vec![produces(paid)],
                            ..anything.clone()
                        }),
                    ),
                    (
                        "not an input",
                        Some(TxPredicate {
                            not: vec![consumes(paid)],
                            ..anything.clone()
                        }),
                    ),
                    (
                        "an input in all_of",
                        Some(TxPredicate {
                            all_of: vec![anything.clone(), consumes(paid)],
                            ..anything.clone()
                        }),
                    ),
                    (
                        "an input in any_of",
                        Some(TxPredicate {
                            any_of: vec![produces(paid), consumes(paid)],
                            ..anything
                        }),
                    ),
                    ("nothing", Some(produces(&[0x61; 29]))),
                ]
            }

            async fn watched(
                domain: &ToyDomain,
                events: &[TipEvent],
                replayed: bool,
                predicate: Option<TxPredicate>,
                count: usize,
            ) -> Vec<watch::WatchTxResponse> {
                let TipEvent::Mark(from) = &events[0] else {
                    panic!("a stream starts with its intersection");
                };

                let intersect = watch::BlockRef {
                    slot: from.slot(),
                    hash: from.hash().unwrap().to_vec().into(),
                    ..Default::default()
                };

                let stream = WatchServiceImpl::new(domain.clone(), CancelTokenImpl::default())
                    .watch_tx(Request::new(watch::WatchTxRequest {
                        predicate,
                        intersect: vec![intersect],
                        ..Default::default()
                    }))
                    .await
                    .unwrap()
                    .into_inner();

                if !replayed {
                    publish(domain, events);
                }

                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    stream.take(count).map(Result::unwrap).collect(),
                )
                .await
                .expect("stream produced fewer WatchTx responses than expected")
            }

            #[tokio::test]
            async fn watch_tx_sends_what_the_reference_sends() {
                let (domain, blocks) = chain();
                let paid = paid_second(&blocks[2]);

                for (events, replayed) in [(replay(&blocks), true), (rollback(&blocks), false)] {
                    for (name, predicate) in predicates(&paid) {
                        let expected = expected_watch(&domain, &events, predicate.as_ref());
                        let sent =
                            watched(&domain, &events, replayed, predicate, expected.len()).await;

                        assert_eq!(sent, expected, "{name}, replayed: {replayed}");
                    }
                }
            }

            /// Guards the test above against a chain its predicates can't tell
            /// apart.
            #[test]
            fn the_predicates_pick_a_few_transactions_of_the_chain() {
                use watch::watch_tx_response::Action;

                let (domain, blocks) = chain();
                let paid = paid_second(&blocks[2]);

                // The responses that are matches, by position: each block sends
                // one here, idle or not.
                let hits = |predicate| -> Vec<usize> {
                    expected_watch(&domain, &replay(&blocks), Some(&predicate))
                        .into_iter()
                        .enumerate()
                        .filter_map(|(i, x)| match x.action.unwrap() {
                            Action::Apply(x) => match x.chain.unwrap() {
                                watch::any_chain_tx::Chain::Cardano(tx) => {
                                    assert!(tx.inputs.iter().all(|x| x.as_output.is_some()));
                                    Some(i)
                                }
                            },
                            _ => None,
                        })
                        .collect()
                };

                assert_eq!(hits(produces(&paid)), [0, 1]);
                assert_eq!(hits(consumes(&paid)), [1, 2]);

                // Block 4 carries the synthetic asset on its inputs only:
                // `moves_asset` must match it while `produces_asset` misses.
                let cfg = SyntheticBlockConfig::default();
                let asset_name = cfg.asset_name.as_bytes();
                let block4 = [apply(&blocks[4])];
                let produced_in_b4 = expected_watch(
                    &domain,
                    &block4,
                    Some(&produces_asset(&cfg.policy_id, asset_name)),
                );
                assert!(matches!(
                    produced_in_b4.as_slice(),
                    [watch::WatchTxResponse {
                        action: Some(Action::Idle(_))
                    }]
                ));

                let moved_in_b4 = expected_watch(
                    &domain,
                    &block4,
                    Some(&moves_asset(&cfg.policy_id, asset_name)),
                );
                assert_eq!(moved_in_b4.len(), TXS);
                for resp in moved_in_b4 {
                    let Some(Action::Apply(tx)) = resp.action else {
                        panic!("expected Apply for block 4");
                    };
                    let Some(watch::any_chain_tx::Chain::Cardano(tx)) = tx.chain else {
                        panic!("expected Cardano tx");
                    };
                    assert!(tx.inputs.iter().all(|x| x.as_output.is_some()));
                    assert!(tx.outputs.iter().all(|o| o.assets.is_empty()));
                }
            }

            #[tokio::test(flavor = "current_thread")]
            async fn watch_tx_maps_off_the_async_worker() {
                let (domain, blocks) = chain();

                for (events, replayed) in [(replay(&blocks), true), (rollback(&blocks), false)] {
                    let count = expected_watch(&domain, &events, None).len();
                    assert!(count > 0);

                    MAPPED_TXS.set(0);
                    let sent = watched(&domain, &events, replayed, None, count).await;
                    assert_eq!(sent.len(), count);
                    assert_eq!(
                        MAPPED_TXS.get(),
                        0,
                        "WatchTx mapped transactions on the async worker (replayed: {replayed})"
                    );
                }
            }

            #[test]
            fn a_block_costs_one_lookup_and_one_mapping() {
                let blocks = spending_chain(4, TXS);
                let ledger = CountingLedger::over(&blocks);
                let event = apply(&blocks[3]);
                let paid = paid_second(&blocks[3]);
                let spent = paid_second(&blocks[2]);

                let watch = |predicate: Option<TxPredicate>, matches: usize| {
                    ledger.cost_of(|| {
                        let (actions, block) =
                            event_actions(&ledger, &event, predicate.as_ref()).unwrap();
                        assert_eq!(
                            (actions.len(), block.is_some()),
                            (matches.max(1), matches > 0)
                        );
                    })
                };

                let resolved_once = |mapped_txs| Cost {
                    lookups: 1,
                    mapped_txs,
                    block_reads: 1,
                };

                // However many transactions match.
                assert_eq!(watch(None, TXS), resolved_once(TXS));
                assert_eq!(watch(Some(consumes(&spent)), 1), resolved_once(TXS));
                assert_eq!(watch(Some(consumes(&[0x61; 29])), 0), resolved_once(TXS));

                // A match on an output alone, at the block's second
                // transaction: its inputs are sent, so the block is mapped
                // again with them.
                assert_eq!(watch(Some(produces(&paid)), 1), resolved_once(2 + TXS));

                // Nothing to send, nothing to resolve.
                assert_eq!(
                    watch(Some(produces(&spent)), 0),
                    Cost {
                        lookups: 0,
                        mapped_txs: TXS,
                        block_reads: 0,
                    }
                );
            }
        }
    };
}

macro_rules! chain_stream_tests {
    ($schema:ident) => {
        mod $schema {
            use pallas::interop::utxorpc::$schema::{
                spec::sync::{self, sync_service_server::SyncService as _},
                Mapper,
            };
            use tonic::Request;

            use super::super::$schema::sync::{tip_event_to_response, SyncServiceImpl};
            use super::*;
            use crate::serve::CancelTokenImpl;

            pub(super) fn mapper<L: LedgerContext>(ledger: &L) -> Mapper<L> {
                Mapper::new(ledger.clone()).omit_absent_datums()
            }

            /// The reference for `FollowTip`: the block mapped for its tip, and
            /// again for its body.
            fn expected_follow(
                domain: &ToyDomain,
                events: &[TipEvent],
                mask: BlockMask,
            ) -> Vec<sync::FollowTipResponse> {
                use sync::follow_tip_response::Action;

                let mapper = mapper(domain);

                let body = |raw: &RawBlock| sync::AnyChainBlock {
                    native_bytes: if mask.native_bytes {
                        raw.to_vec().into()
                    } else {
                        Default::default()
                    },
                    chain: mask
                        .chain
                        .then(|| sync::any_chain_block::Chain::Cardano(mapper.map_block_cbor(raw))),
                };

                let response = |event: &TipEvent| match event {
                    TipEvent::Mark(point) => {
                        let at = sync::BlockRef {
                            slot: point.slot(),
                            hash: point.hash().unwrap().to_vec().into(),
                            ..Default::default()
                        };
                        (Action::Reset(at.clone()), Some(at))
                    }
                    TipEvent::Undo(_, raw) => (Action::Undo(body(raw)), None),
                    TipEvent::Apply(_, raw) => {
                        let block = mapper.map_block_cbor(raw);
                        let header = block.header.unwrap();
                        let tip = sync::BlockRef {
                            slot: header.slot,
                            hash: header.hash,
                            height: header.height,
                            timestamp: block.timestamp,
                        };
                        assert_ne!(tip.timestamp, 0);
                        (Action::Apply(body(raw)), Some(tip))
                    }
                };

                events
                    .iter()
                    .map(response)
                    .map(|(action, tip)| sync::FollowTipResponse {
                        action: Some(action),
                        tip,
                    })
                    .collect()
            }

            pub(super) fn chain() -> (ToyDomain, Vec<RawBlock>) {
                let domain = ToyDomain::new(None, None);
                let blocks = build_synthetic_blocks(SyntheticBlockConfig {
                    block_count: 6,
                    txs_per_block: TXS,
                    spend_previous_outputs: true,
                    // Block 4 spends block 3's asset outputs and outputs
                    // lovelace only; block 5 has no asset on either side.
                    ada_only_by_block: vec![false, false, false, false, true, true],
                    ..Default::default()
                })
                .0;
                archive_chain(&domain, &blocks);

                (domain, blocks)
            }

            /// Send the events after the first to the streams at the tip.
            pub(super) fn publish(domain: &ToyDomain, events: &[TipEvent]) {
                for event in &events[1..] {
                    domain.notify_tip(event.clone());
                }
            }

            async fn followed(
                domain: &ToyDomain,
                events: &[TipEvent],
                replayed: bool,
                paths: &[&str],
            ) -> Vec<sync::FollowTipResponse> {
                let TipEvent::Mark(from) = &events[0] else {
                    panic!("a stream starts with its intersection");
                };

                let intersect = sync::BlockRef {
                    slot: from.slot(),
                    hash: from.hash().unwrap().to_vec().into(),
                    ..Default::default()
                };

                let mut request = sync::FollowTipRequest {
                    intersect: vec![intersect],
                    field_mask: Some(Default::default()),
                };
                request.field_mask.as_mut().unwrap().paths =
                    paths.iter().map(|x| x.to_string()).collect();

                let stream = SyncServiceImpl::new(domain.clone(), CancelTokenImpl::default())
                    .follow_tip(Request::new(request))
                    .await
                    .unwrap()
                    .into_inner();

                if !replayed {
                    publish(domain, events);
                }

                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    stream.take(events.len()).map(Result::unwrap).collect(),
                )
                .await
                .expect("stream produced fewer FollowTip responses than expected")
            }

            #[tokio::test(flavor = "current_thread")]
            async fn follow_tip_maps_off_the_async_worker() {
                let (domain, blocks) = chain();

                for (events, replayed) in [(replay(&blocks), true), (rollback(&blocks), false)] {
                    MAPPED_TXS.set(0);
                    let sent = followed(&domain, &events, replayed, &["chain"]).await;
                    assert_eq!(sent.len(), events.len());
                    assert_eq!(
                        MAPPED_TXS.get(),
                        0,
                        "FollowTip mapped transactions on the async worker (replayed: {replayed})"
                    );
                }
            }

            #[tokio::test]
            async fn follow_tip_sends_what_the_reference_sends() {
                let (domain, blocks) = chain();

                for (events, replayed) in [(replay(&blocks), true), (rollback(&blocks), false)] {
                    for paths in [
                        &[][..],
                        &["chain"],
                        &["native_bytes"],
                        &["chain", "native_bytes"],
                    ] {
                        let mask: Vec<_> = paths.iter().map(|x| x.to_string()).collect();
                        let expected =
                            expected_follow(&domain, &events, BlockMask::from_paths(&mask));
                        let sent = followed(&domain, &events, replayed, paths).await;

                        assert_eq!(sent, expected, "{paths:?}, replayed: {replayed}");
                    }
                }
            }

            #[test]
            fn a_followed_block_costs_at_most_one_mapping() {
                let blocks = spending_chain(4, TXS);
                let ledger = CountingLedger::over(&blocks);

                let follow = |chain| {
                    let mask = BlockMask {
                        native_bytes: true,
                        chain,
                    };
                    ledger.cost_of(|| {
                        tip_event_to_response(&ledger, &apply(&blocks[3]), mask).unwrap();
                    })
                };

                assert_eq!(
                    follow(true),
                    Cost {
                        lookups: 1,
                        mapped_txs: TXS,
                        block_reads: 1,
                    }
                );
                assert_eq!(
                    follow(false),
                    Cost {
                        lookups: 0,
                        mapped_txs: 0,
                        block_reads: 0,
                    }
                );
            }
        }
    };
}

chain_stream_tests!(v1alpha);
chain_stream_tests!(v1beta);
chain_stream_tests!(v1);

watch_tx_tests!(v1alpha_watch_tx, v1alpha);
watch_tx_tests!(v1beta_watch_tx, v1beta);
