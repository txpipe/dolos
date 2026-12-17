//! Integration test for bootstrap catch-up logic.
//!
//! Exercises the full Cardano pipeline: feeds blocks through the sync
//! lifecycle with partial commits (WAL + state only), then verifies that
//! `bootstrap()` recovers the archive store from WAL replay.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::str::FromStr as _;
use std::sync::Arc;

use dolos_cardano::indexes::utxo_index_delta_from_utxo_delta;
use dolos_core::{
    bootstrap::{
        catch_up_state_only, catch_up_stores, recovery_plan, RecoveredStore, RecoveryPlan,
        RecoveryStep,
    },
    sync::SyncExt as _,
    ArchiveStore as _, BootstrapExt, ChainLogic, ChainPoint, Domain, StateStore, StateWriter,
    TagDimension, TxoRef, UtxoSetDelta, WalStore, WorkUnit,
};
use dolos_testing::{
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::ToyDomain,
};

/// Which commit phases to run when feeding blocks, simulating a crash at
/// each inter-store boundary of the work-unit lifecycle
/// (commit_wal → commit_state → commit_archive).
/// `commit_wal` always runs; finalize never does.
///
/// Out of scope here: crashes *inside* a phase (mid-shard) and crashes
/// during epoch-boundary work units (RUPD/EWRAP/ESTART), which don't write
/// the WAL — see #1018.
#[derive(Clone, Copy)]
enum CrashAfter {
    /// Run commit_wal only — models a crash between `commit_wal` and
    /// `commit_state`.
    Wal,
    /// Run commit_wal + commit_state — models a crash between the state
    /// commit and the archive commit.
    State,
    /// Run every commit phase — models a crash after the last store commit
    /// and before `finalize`.
    Archive,
}

/// The live-UTxO tags are a projection of the UTxO set: every live ref answers
/// under every tag its output carries, and no tag answers with a ref that is
/// not live. Both directions, so a stale tag (a ref the set no longer holds)
/// fails as surely as a missing one.
fn assert_tags_match_utxo_set(domain: &ToyDomain) {
    let live: Vec<_> = domain
        .state()
        .iter_utxos()
        .unwrap()
        .map(|entry| entry.unwrap())
        .map(|(txo, value)| (txo, Arc::new(value)))
        .collect();
    let live_refs: HashSet<TxoRef> = live.iter().map(|(txo, _)| txo.clone()).collect();

    let expected = utxo_index_delta_from_utxo_delta(&UtxoSetDelta {
        produced_utxo: live.into_iter().collect(),
        ..Default::default()
    });

    let mut asked = 0usize;

    for (txo, _, tags) in &expected.produced {
        for tag in tags {
            let found = domain
                .state()
                .utxos_by_tag(tag.dimension, &tag.key)
                .unwrap();

            assert!(
                found.contains(txo),
                "live ref {txo:?} is missing under {} tag",
                tag.dimension
            );

            let stale: Vec<_> = found.difference(&live_refs).collect();
            assert!(
                stale.is_empty(),
                "{} tag answers with {stale:?}, which the UTxO set no longer holds",
                tag.dimension
            );

            asked += 1;
        }
    }

    assert!(
        asked > 0,
        "the UTxO set carries no tags, so this proves nothing"
    );
}

/// Every `(dimension, key)` the live UTxO set carries right now.
fn live_tag_keys(domain: &ToyDomain) -> BTreeSet<(TagDimension, Vec<u8>)> {
    let live: Vec<_> = domain
        .state()
        .iter_utxos()
        .unwrap()
        .map(|entry| entry.unwrap())
        .map(|(txo, value)| (txo, Arc::new(value)))
        .collect();

    let delta = utxo_index_delta_from_utxo_delta(&UtxoSetDelta {
        produced_utxo: live.into_iter().collect(),
        ..Default::default()
    });

    delta
        .produced
        .into_iter()
        .flat_map(|(_, _, tags)| tags)
        .map(|tag| (tag.dimension, tag.key))
        .collect()
}

/// Keys the set carried at an earlier point answer with live refs only. This
/// is what `assert_tags_match_utxo_set` cannot see: a key that only undone
/// outputs carried is no longer among the live tags, so it is never asked
/// there, and a rollback that left it behind would pass.
fn assert_no_stale_tags(domain: &ToyDomain, keys: &BTreeSet<(TagDimension, Vec<u8>)>) {
    let live_refs: HashSet<TxoRef> = domain
        .state()
        .iter_utxos()
        .unwrap()
        .map(|entry| entry.unwrap().0)
        .collect();

    for (dimension, key) in keys {
        let found = domain.state().utxos_by_tag(dimension, key).unwrap();

        let stale: Vec<_> = found.difference(&live_refs).collect();
        assert!(
            stale.is_empty(),
            "{dimension} tag answers with {stale:?}, which the UTxO set no longer holds"
        );
    }
}

/// Helper: feed blocks into a domain with partial work-unit execution.
fn feed_blocks_partial(
    domain: &ToyDomain,
    blocks: &[dolos_core::RawBlock],
    crash_after: CrashAfter,
) {
    let mut chain = domain.write_chain();

    for block in blocks {
        if !chain.can_receive_block() {
            drain_partial(&mut chain, domain, crash_after);
        }
        chain.receive_block(block.clone()).unwrap();
    }

    drain_partial(&mut chain, domain, crash_after);
}

fn drain_partial(
    chain: &mut dolos_cardano::CardanoLogic,
    domain: &ToyDomain,
    crash_after: CrashAfter,
) {
    while let Some(mut work) =
        <dolos_cardano::CardanoLogic as ChainLogic>::pop_work::<ToyDomain>(chain, domain)
    {
        WorkUnit::<ToyDomain>::initialize(&mut work, domain).unwrap();
        let total_shards = WorkUnit::<ToyDomain>::total_shards(&work).get();
        let start_shard = WorkUnit::<ToyDomain>::start_shard(&work);
        for shard in start_shard..total_shards {
            WorkUnit::<ToyDomain>::load(&mut work, domain, shard).unwrap();
            WorkUnit::<ToyDomain>::compute(&mut work, shard).unwrap();
            WorkUnit::<ToyDomain>::commit_wal(&mut work, domain, shard).unwrap();
            if matches!(crash_after, CrashAfter::State | CrashAfter::Archive) {
                WorkUnit::<ToyDomain>::commit_state(&mut work, domain, shard).unwrap();
            }
            if matches!(crash_after, CrashAfter::Archive) {
                WorkUnit::<ToyDomain>::commit_archive(&mut work, domain, shard).unwrap();
            }
            // Intentionally skip finalize() to model a crash mid-lifecycle,
            // which is what the recovery tests below exercise.
        }
    }
}

#[test]
fn test_catchup_recovers_the_archive() {
    let cfg = SyntheticBlockConfig::default();
    let (blocks, vectors, cardano_config) = build_synthetic_blocks(cfg);

    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    // Record baseline cursors — all stores are in sync after initial bootstrap.
    let baseline_state = domain.state().read_cursor().unwrap();
    let baseline_archive = domain.archive().get_tip().unwrap().map(|(s, _)| s);

    // Feed synthetic blocks with partial execution (skip the archive commit).
    feed_blocks_partial(&domain, &blocks, CrashAfter::State);

    // State should have advanced.
    let state_cursor = domain.state().read_cursor().unwrap().unwrap();
    assert_ne!(
        Some(&state_cursor),
        baseline_state.as_ref(),
        "state should have advanced after feeding blocks"
    );

    // The archive should still be at the baseline.
    let archive_tip = domain.archive().get_tip().unwrap().map(|(s, _)| s);
    assert_eq!(
        archive_tip, baseline_archive,
        "archive should not have advanced"
    );

    // --- Run bootstrap (which calls catch_up_stores internally) ---
    domain.bootstrap().unwrap();

    // Archive tip should now match state cursor.
    let archive_tip_after = domain.archive().get_tip().unwrap().map(|(s, _)| s);
    assert_eq!(
        archive_tip_after,
        Some(state_cursor.slot()),
        "archive tip should match state cursor after catch-up"
    );

    // Verify index content: look up a synthetic tx hash to confirm
    // compute_catchup produced the correct index delta, and that it landed in
    // the archive beside the block.
    let tx_hash_hex = &vectors.blocks[0].tx_hashes[0];
    let tx_hash_bytes = hex::decode(tx_hash_hex).unwrap();
    let slot = domain.archive().slot_by_tx_hash(&tx_hash_bytes).unwrap();
    assert!(
        slot.is_some(),
        "tx hash {} should be found in the archive after catch-up",
        tx_hash_hex
    );

    // The live-UTxO tags rode the state commit, so they were never behind.
    assert_tags_match_utxo_set(&domain);
}

/// A crash between `commit_wal` and `commit_state` leaves the WAL ahead of
/// every other store. Bootstrap must replay the WAL entries into state (and
/// then the archive) instead of leaving state behind — otherwise the
/// upstream intersection resumes from the WAL tip and the skipped blocks'
/// effects are silently lost.
#[test]
fn test_catchup_recovers_state_from_wal() {
    let cfg = SyntheticBlockConfig::default();
    let (blocks, vectors, cardano_config) = build_synthetic_blocks(cfg);

    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    let baseline_state = domain.state().read_cursor().unwrap();

    // Feed blocks committing the WAL only.
    feed_blocks_partial(&domain, &blocks, CrashAfter::Wal);

    // WAL advanced; state stayed behind.
    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    let state_cursor = domain.state().read_cursor().unwrap();
    assert_eq!(
        state_cursor, baseline_state,
        "state should not have advanced"
    );
    assert_ne!(
        Some(&wal_tip),
        baseline_state.as_ref(),
        "WAL should have advanced"
    );

    // --- Run bootstrap (which calls catch_up_stores internally) ---
    domain.bootstrap().unwrap();

    // Every store must converge to the WAL tip.
    let state_cursor_after = domain.state().read_cursor().unwrap();
    assert_eq!(
        state_cursor_after.as_ref(),
        Some(&wal_tip),
        "state cursor should be at the WAL tip after catch-up"
    );

    let archive_tip_after = domain.archive().get_tip().unwrap().map(|(s, _)| s);
    assert_eq!(
        archive_tip_after,
        Some(wal_tip.slot()),
        "archive tip should be at the WAL tip after catch-up"
    );

    // The replayed blocks' UTxO effects must be visible in state. Use the
    // last tx of the last block — nothing after it can consume its output.
    let last_tx = vectors.blocks.last().unwrap().tx_hashes.last().unwrap();
    let txo = TxoRef::from_str(&format!("{last_tx}#0")).unwrap();
    let utxos = domain.state().get_utxos(vec![txo]).unwrap();
    assert_eq!(
        utxos.len(),
        1,
        "utxo produced by replayed block should be queryable from state"
    );

    // ... tags included: `catch_up_state` re-derives them from the same WAL
    // entries and commits them with the set.
    assert_tags_match_utxo_set(&domain);
}

/// Crash-recovery matrix: state and archive each at a different point behind
/// the WAL tip. Bootstrap must converge both of them to the WAL tip.
#[test]
fn test_catchup_converges_all_stores_to_wal_tip() {
    let cfg = SyntheticBlockConfig::default();
    let (blocks, _vectors, cardano_config) = build_synthetic_blocks(cfg);
    assert!(
        blocks.len() >= 2,
        "synthetic config must produce at least 2 blocks to stagger the stores"
    );

    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    // First batch: WAL + state commit (the archive stays at baseline).
    feed_blocks_partial(&domain, &blocks[..1], CrashAfter::State);

    // Second batch: WAL only (state stays at the first batch).
    feed_blocks_partial(&domain, &blocks[1..], CrashAfter::Wal);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    let state_mid = domain.state().read_cursor().unwrap();
    assert_ne!(
        state_mid.as_ref(),
        Some(&wal_tip),
        "state should be behind the WAL tip"
    );

    domain.bootstrap().unwrap();

    assert_eq!(
        domain.state().read_cursor().unwrap().as_ref(),
        Some(&wal_tip),
        "state cursor should be at the WAL tip after catch-up"
    );
    assert_eq!(
        domain.archive().get_tip().unwrap().map(|(s, _)| s),
        Some(wal_tip.slot()),
        "archive tip should be at the WAL tip after catch-up"
    );
}

/// A crash after the last store commit and before `finalize`: every store is
/// already at the WAL tip, so catch-up has nothing to replay and must leave
/// them exactly where they are — index entries included.
#[test]
fn test_catchup_leaves_a_fully_committed_batch_alone() {
    let cfg = SyntheticBlockConfig::default();
    let (blocks, vectors, cardano_config) = build_synthetic_blocks(cfg);

    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    // Feed blocks running every commit phase.
    feed_blocks_partial(&domain, &blocks, CrashAfter::Archive);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    assert_eq!(
        domain.state().read_cursor().unwrap().as_ref(),
        Some(&wal_tip),
        "state should be at the WAL tip"
    );
    assert_eq!(
        domain.archive().get_tip().unwrap().map(|(s, _)| s),
        Some(wal_tip.slot()),
        "archive should be at the WAL tip"
    );

    domain.bootstrap().unwrap();

    assert_eq!(
        domain.state().read_cursor().unwrap().as_ref(),
        Some(&wal_tip),
        "state should still be at the WAL tip"
    );
    assert_eq!(
        domain.archive().get_tip().unwrap().map(|(s, _)| s),
        Some(wal_tip.slot()),
        "archive should still be at the WAL tip"
    );

    // The index entries rode the archive commit, so they were never behind.
    let tx_hash_hex = &vectors.blocks[0].tx_hashes[0];
    let tx_hash_bytes = hex::decode(tx_hash_hex).unwrap();
    let slot = domain.archive().slot_by_tx_hash(&tx_hash_bytes).unwrap();
    assert!(
        slot.is_some(),
        "tx hash {} should be found in the archive",
        tx_hash_hex
    );
}

/// Regression: rolling back through WAL entries that came out of the full sync
/// lifecycle must not panic.
///
/// Before the lifecycle reshuffle, `RollWorkUnit::commit_wal` ran *before*
/// `apply_entities`, so each WAL row's deltas had `prev_*` undo state still set
/// to `None`. When the chainsync handshake (or any later peer rollback) hit
/// `domain.rollback(...)`, the loop in `core/sync.rs::rollback` deserialized
/// those deltas and called `undo()` on them, panicking with
/// `panicked at … "apply captured stake"` on the first non-trivial delta
/// (typically `ControlledAmountInc`).
///
/// This test feeds blocks through the *full* sync lifecycle (every phase,
/// including `commit_archive`) and then rolls back to a
/// prior point. With the lifecycle correctly ordered, the WAL rows carry their
/// `prev_*` data, undo executes cleanly, and the cursor lands on the rollback
/// target.
///
/// It also verifies entity *persistence*: the accounts namespace must be
/// byte-identical to its snapshot at the rollback target. Before the fix,
/// rollback undid entities in memory but never saved them, leaving entity
/// state reflecting the undone blocks.
///
/// And it verifies that the archive's index entries go with the blocks: a
/// rolled-back block's transaction hash no longer resolves, while the
/// target's still does.
#[test]
fn test_rollback_after_full_sync_lifecycle() {
    let cfg = SyntheticBlockConfig::default();
    let (blocks, vectors, cardano_config) = build_synthetic_blocks(cfg);
    assert!(
        blocks.len() >= 2,
        "synthetic config must produce at least 2 blocks for the rollback target to differ from the tip",
    );

    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    // Capture the point we'll roll back to before any blocks have been applied
    // past it. Must be a fully-defined ChainPoint (slot + hash), since
    // domain.rollback compares with `point == *to` and a Specific(slot, hash)
    // entry from the WAL won't match a Slot(slot)-only target.
    let rollback_target = {
        let block = pallas::ledger::traverse::MultiEraBlock::decode(&blocks[0]).unwrap();
        ChainPoint::Specific(block.slot(), block.hash())
    };

    // Feed blocks through the live sync lifecycle. `roll_forward` uses
    // `run_lifecycle` with `include_wal=true`, so this exercises the same path
    // as the live sync pipeline. Feed the first block alone so we can capture
    // the entity state that rollback is expected to restore.
    domain.roll_forward(blocks[0].clone()).unwrap();

    let accounts_at_target = snapshot_namespace(&domain, "accounts");

    for block in &blocks[1..] {
        domain.roll_forward(block.clone()).unwrap();
    }

    let tags_at_tip = live_tag_keys(&domain);

    let kept_tx = hex::decode(&vectors.blocks[0].tx_hashes[0]).unwrap();
    let undone_tx = hex::decode(&vectors.blocks[1].tx_hashes[0]).unwrap();
    assert!(
        domain
            .archive()
            .slot_by_tx_hash(&undone_tx)
            .unwrap()
            .is_some(),
        "the block about to be undone should resolve before the rollback"
    );

    let tip_before_rollback = domain.state().read_cursor().unwrap();
    assert_ne!(
        tip_before_rollback.as_ref(),
        Some(&rollback_target),
        "tip should be past the rollback target",
    );

    // Guard: the blocks past the target must actually touch account state,
    // otherwise the restoration assertion below is vacuous.
    assert_ne!(
        snapshot_namespace(&domain, "accounts"),
        accounts_at_target,
        "blocks past the rollback target should modify account entities",
    );

    // Roll back. Without the fix, this panics inside delta.undo() because the
    // WAL-deserialized deltas have prev_*=None.
    domain.rollback(&rollback_target).unwrap();

    let cursor_after = domain.state().read_cursor().unwrap();
    assert_eq!(
        cursor_after.as_ref(),
        Some(&rollback_target),
        "state cursor should be at the rollback target after rollback",
    );

    // Undone entities must be persisted, restoring the exact state at the
    // rollback target.
    assert_eq!(
        snapshot_namespace(&domain, "accounts"),
        accounts_at_target,
        "account entities should be restored to their state at the rollback target",
    );

    // The live-UTxO tags followed the set back: the inputs the undone blocks
    // spent answer again, and their outputs answer under no tag, keys that
    // only they carried included.
    assert_tags_match_utxo_set(&domain);

    let gone = tags_at_tip.difference(&live_tag_keys(&domain)).count();
    assert!(
        gone > 0,
        "no tag key was unique to the undone blocks, so the stale-key probe proves nothing"
    );
    assert_no_stale_tags(&domain, &tags_at_tip);

    // The archive's index entries followed the blocks back: the undone
    // block's transaction is gone, the target's is still there.
    assert_eq!(
        domain.archive().slot_by_tx_hash(&undone_tx).unwrap(),
        None,
        "a rolled-back block's tx hash should no longer resolve"
    );
    assert!(
        domain
            .archive()
            .slot_by_tx_hash(&kept_tx)
            .unwrap()
            .is_some(),
        "the rollback target's tx hash should still resolve"
    );
}

/// Collect all raw (key, value) pairs in a state namespace.
fn snapshot_namespace(
    domain: &ToyDomain,
    ns: dolos_core::Namespace,
) -> Vec<(dolos_core::EntityKey, dolos_core::EntityValue)> {
    domain
        .state()
        .iter_entities(ns, dolos_core::KeyRange::all())
        .unwrap()
        .map(|x| x.unwrap())
        .collect()
}

fn snapshot_state(
    domain: &ToyDomain,
) -> BTreeMap<(dolos_core::Namespace, dolos_core::EntityKey), dolos_core::EntityValue> {
    dolos_cardano::model::build_schema()
        .keys()
        .flat_map(|&ns| {
            snapshot_namespace(domain, ns)
                .into_iter()
                .map(move |(key, value)| ((ns, key), value))
        })
        .collect()
}

#[test]
fn test_catchup_restores_registered_pool_minting_context() {
    use dolos_cardano::{CardanoDelta, PoolKey, PoolState};
    use pallas::{crypto::hash::Hasher, ledger::traverse::MultiEraBlock};

    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let epoch_length = genesis.shelley.epoch_length.unwrap() as u64;
    let (probe, _, _) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let block = MultiEraBlock::decode(&probe[0]).unwrap();
    let operator = Hasher::<224>::hash(block.header().issuer_vkey().unwrap());
    let pool_id =
        bech32::encode::<bech32::Bech32>(bech32::Hrp::parse("pool").unwrap(), operator.as_ref())
            .unwrap();
    let registration = pallas::ledger::primitives::conway::Certificate::PoolRegistration {
        operator,
        vrf_keyhash: [1; 32].into(),
        pledge: 0,
        cost: 0,
        margin: pallas::ledger::primitives::RationalNumber {
            numerator: 0,
            denominator: 1,
        },
        reward_account: [&[0xe0][..], operator.as_ref()].concat().into(),
        pool_owners: vec![].into(),
        relays: vec![],
        pool_metadata: None,
    };
    let cfg = SyntheticBlockConfig {
        pool_id,
        slot: epoch_length - 1,
        txs_per_block: 1,
        seed_amount: dolos_testing::MIN_UTXO_AMOUNT + 500_000_007,
        plain_txs: true,
        extra_certs_by_block: vec![vec![vec![registration]], vec![], vec![]],
        ..Default::default()
    };
    let (blocks, _, config) = build_synthetic_blocks(cfg);
    let clean = ToyDomain::new_with_genesis_and_config(genesis.clone(), config.clone(), None, None);
    let recovered = ToyDomain::new_with_genesis_and_config(genesis, config, None, None);

    for domain in [&clean, &recovered] {
        for block in &blocks[..2] {
            domain.roll_forward(block.clone()).unwrap();
        }
    }

    let target = recovered.state().read_cursor().unwrap().unwrap();
    let before = snapshot_state(&recovered);
    let pool = recovered
        .state()
        .read_entity_typed::<PoolState>(&PoolKey(operator))
        .unwrap()
        .unwrap();
    assert_eq!(pool.snapshot.epoch(), Some(1));
    assert_eq!(pool.snapshot.unwrap_live().blocks_minted, 1);

    clean.roll_forward(blocks[2].clone()).unwrap();
    feed_blocks_partial(&recovered, &blocks[2..], CrashAfter::Wal);
    assert_eq!(snapshot_state(&recovered), before);

    let (point, mut log) = recovered.wal().find_tip().unwrap().unwrap();
    assert!(log
        .delta
        .iter()
        .any(|delta| matches!(delta, CardanoDelta::MintedBlocksInc(_))));
    let encoded_deltas = bincode::serialize(&log.delta).unwrap();
    dolos_cardano::CardanoLogic::prepare_replay(
        recovered.state(),
        recovered.genesis(),
        &log.block,
        &mut log.delta,
    )
    .unwrap();
    assert_eq!(bincode::serialize(&log.delta).unwrap(), encoded_deltas);

    let encoded_wal_delta = |domain: &ToyDomain| {
        bincode::serialize(&domain.wal().read_entry(&point).unwrap().unwrap().delta).unwrap()
    };
    let wal_delta = encoded_wal_delta(&recovered);
    recovered.bootstrap().unwrap();
    assert_eq!(
        recovered.state().read_cursor().unwrap(),
        Some(point.clone())
    );
    let expected = snapshot_state(&clean);
    assert_eq!(snapshot_state(&recovered), expected);
    let pool = recovered
        .state()
        .read_entity_typed::<PoolState>(&PoolKey(operator))
        .unwrap()
        .unwrap();
    assert_eq!(pool.snapshot.epoch(), Some(1));
    assert_eq!(pool.snapshot.unwrap_live().blocks_minted, 2);
    assert_eq!(encoded_wal_delta(&recovered), wal_delta);

    recovered.bootstrap().unwrap();
    assert_eq!(snapshot_state(&recovered), expected);
    assert_eq!(encoded_wal_delta(&recovered), wal_delta);

    clean.rollback(&target).unwrap();
    recovered.rollback(&target).unwrap();
    assert_eq!(snapshot_state(&recovered), before);
    assert_eq!(snapshot_state(&recovered), snapshot_state(&clean));
}

#[test]
fn test_bootstrap_origin_cursor_is_noop() {
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis(genesis, None, None);

    // Simulate relay bootstrap: state at Origin, WAL seeded at Origin
    let writer = domain.state().start_writer().unwrap();
    writer.set_cursor(ChainPoint::Origin).unwrap();
    writer.commit().unwrap();

    domain.wal().reset_to(&ChainPoint::Origin).unwrap();

    // bootstrap() should succeed without crashing on the empty Origin WAL entry.
    // Previously this would fail with UnknownCbor("") when catch_up_stores tried
    // to CBOR-decode the synthetic Origin entry's empty block bytes.
    domain.bootstrap().unwrap();

    // Archive should still be empty — no real blocks were processed.
    assert!(domain.archive().get_tip().unwrap().is_none());
}

fn plan_for(domain: &ToyDomain) -> RecoveryPlan {
    recovery_plan(domain.wal(), domain.state(), domain.archive()).unwrap()
}

fn step(plan: &RecoveryPlan, store: RecoveredStore) -> Option<&RecoveryStep> {
    plan.steps.iter().find(|step| step.store == store)
}

/// The WAL ahead of state and archive, holding every entry since: the plan
/// replays all of them into both, and computing it moves no store.
#[test]
fn test_recovery_plan_when_the_wal_covers_the_lag() {
    let (blocks, _, cardano_config) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    feed_blocks_partial(&domain, &blocks, CrashAfter::Wal);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    let state = domain.state().read_cursor().unwrap();

    let plan = plan_for(&domain);

    assert_eq!(plan.wal.as_ref(), Some(&wal_tip));
    assert_eq!(plan.state, state);
    assert!(plan.covers_lag, "{plan:?}");

    for store in [RecoveredStore::State, RecoveredStore::Archive] {
        let step = step(&plan, store).unwrap();
        assert_eq!(step.entries, blocks.len() as u64, "{store:?}");
        assert_eq!(step.to, wal_tip);
        assert!(step.covered);
    }

    assert_eq!(domain.state().read_cursor().unwrap(), state);

    catch_up_stores(&domain).unwrap();

    assert_eq!(domain.state().read_cursor().unwrap(), Some(wal_tip.clone()));
    assert!(plan_for(&domain).is_current());
}

/// A WAL reset to its tip, past the state, holds only the synthetic entry
/// there: the plan says the lag is not covered, and catch-up refuses it.
#[test]
fn test_recovery_plan_when_the_wal_is_short() {
    let (blocks, _, cardano_config) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    feed_blocks_partial(&domain, &blocks, CrashAfter::Wal);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    domain.wal().reset_to(&wal_tip).unwrap();

    let plan = plan_for(&domain);

    assert!(!plan.covers_lag, "{plan:?}");

    let state = step(&plan, RecoveredStore::State).unwrap();
    assert!(!state.covered);
    assert_eq!(state.entries, 0);

    assert!(matches!(
        catch_up_stores(&domain),
        Err(dolos_core::DomainError::WalGap { .. })
    ));
}

/// A WAL pruned past the state, with no synthetic entry left: it no longer
/// reaches back to the state, so the lag is not covered. Catch-up refuses it,
/// and the state does not change.
#[test]
fn test_recovery_plan_when_the_wal_is_pruned_past_the_state() {
    let (blocks, _, cardano_config) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    feed_blocks_partial(&domain, &blocks, CrashAfter::Wal);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    let (start, _) = domain.wal().find_start().unwrap().unwrap();

    domain.wal().prune_history(0, Some(2)).unwrap();

    let (pruned, _) = domain.wal().find_start().unwrap().unwrap();
    assert!(pruned.slot() > start.slot(), "nothing was pruned");

    let synthetic = domain
        .wal()
        .iter_blocks(None, None)
        .unwrap()
        .filter(|(_, block)| block.is_empty())
        .count();
    assert_eq!(synthetic, 0);

    let plan = plan_for(&domain);
    assert!(!plan.covers_lag, "{plan:?}");

    for store in [RecoveredStore::State, RecoveredStore::Archive] {
        assert!(!step(&plan, store).unwrap().covered, "{store:?}");
    }

    let cursor = domain.state().read_cursor().unwrap();
    let entities = snapshot_state(&domain);
    let error = catch_up_stores(&domain).unwrap_err();
    assert!(matches!(
        error,
        dolos_core::DomainError::WalGap { wal, state }
            if wal == wal_tip && state == cursor
    ));
    assert_eq!(domain.state().read_cursor().unwrap(), cursor);
    assert_eq!(snapshot_state(&domain), entities);
}

/// A WAL that still reaches back to the state, but holds a synthetic entry
/// past it where a block was: the blocks before that entry were discarded, so
/// the lag is not covered. Catch-up refuses it, and the state does not change.
#[test]
fn test_recovery_plan_when_a_synthetic_entry_is_past_the_state() {
    let (blocks, _, cardano_config) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    feed_blocks_partial(&domain, &blocks, CrashAfter::Wal);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();

    let discarded = domain
        .wal()
        .iter_blocks(None, None)
        .unwrap()
        .filter(|(_, block)| !block.is_empty())
        .map(|(point, _)| point)
        .nth(1)
        .unwrap();
    assert_ne!(discarded, wal_tip);

    WalStore::append_entries(
        domain.wal(),
        vec![(discarded, dolos_core::LogValue::origin())],
    )
    .unwrap();

    let plan = plan_for(&domain);
    assert!(!plan.covers_lag, "{plan:?}");

    for store in [RecoveredStore::State, RecoveredStore::Archive] {
        let step = step(&plan, store).unwrap();
        assert!(!step.covered, "{store:?}");
        assert_eq!(step.entries, blocks.len() as u64 - 1);
    }

    let cursor = domain.state().read_cursor().unwrap();
    let entities = snapshot_state(&domain);
    let error = catch_up_stores(&domain).unwrap_err();
    assert!(matches!(
        error,
        dolos_core::DomainError::WalGap { wal, state }
            if wal == wal_tip && state == cursor
    ));
    assert_eq!(domain.state().read_cursor().unwrap(), cursor);
    assert_eq!(snapshot_state(&domain), entities);
}

/// State at the WAL tip with the archive behind it: only the archive replays.
#[test]
fn test_recovery_plan_when_the_archive_is_behind_state() {
    let (blocks, _, cardano_config) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    let archive = domain.archive().get_tip().unwrap().map(|(slot, _)| slot);

    feed_blocks_partial(&domain, &blocks, CrashAfter::State);

    let (wal_tip, _) = domain.wal().find_tip().unwrap().unwrap();
    let plan = plan_for(&domain);

    assert!(plan.covers_lag, "{plan:?}");
    assert_eq!(plan.archive, archive);
    assert!(step(&plan, RecoveredStore::State).is_none(), "{plan:?}");

    let step = step(&plan, RecoveredStore::Archive).unwrap();
    assert_eq!(step.from, archive);
    assert_eq!(step.entries, blocks.len() as u64);

    catch_up_stores(&domain).unwrap();

    assert_eq!(
        domain.archive().get_tip().unwrap().map(|(slot, _)| slot),
        Some(wal_tip.slot())
    );
}

/// Every store committed: nothing to replay.
#[test]
fn test_recovery_plan_of_committed_stores_is_current() {
    let (blocks, _, cardano_config) = build_synthetic_blocks(SyntheticBlockConfig::default());
    let genesis = Arc::new(dolos_cardano::include::devnet::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, cardano_config, None, None);

    feed_blocks_partial(&domain, &blocks, CrashAfter::Archive);

    let plan = plan_for(&domain);
    assert!(plan.is_current(), "{plan:?}");
    assert!(plan.covers_lag);
}

/// The datum a same-slot block's WAL entry adds, keyed by `tag`, so the state
/// shows which of the pair it applied.
fn datum(tag: u8) -> pallas::crypto::hash::Hash<32> {
    pallas::crypto::hash::Hash::new([tag; 32])
}

const EBB_DATUM: u8 = 0xe0;
const MAIN_DATUM: u8 = 0x3a;

/// A WAL entry for `block` whose one delta adds [`datum`] `tag`, carrying the
/// undo data a roll's apply leaves in it before the WAL commit.
fn datum_entry(
    block: &dolos_core::RawBlock,
    tag: u8,
) -> dolos_core::LogValue<dolos_cardano::CardanoDelta> {
    use dolos_core::EntityDelta as _;

    let mut delta = dolos_cardano::DatumRefIncrement::new(datum(tag), vec![tag]);
    delta.apply(&mut None);

    dolos_core::LogValue {
        block: block.to_vec(),
        delta: vec![delta.into()],
        inputs: Default::default(),
    }
}

/// The refcount of [`datum`] `tag` in the state; none while it is absent.
fn datum_refs(domain: &ToyDomain, tag: u8) -> Option<u64> {
    domain
        .state()
        .read_entity_typed::<dolos_cardano::DatumState>(&dolos_cardano::DatumKey(datum(tag)))
        .unwrap()
        .map(|state| state.refcount)
}

/// The boundary block opening Byron epoch 1 and the main block numbered
/// `number` chained onto it at the same slot, as WAL entries adding the
/// [`EBB_DATUM`] and the [`MAIN_DATUM`].
fn same_slot_pair(number: u64) -> [dolos_core::LogEntry<dolos_cardano::CardanoDelta>; 2] {
    use dolos_testing::blocks::{byron_ebb_slot, make_byron_ebb, make_conway_block_with_prev};

    let (ebb, ebb_block) = make_byron_ebb(1, pallas::crypto::hash::Hash::new([7u8; 32]));
    let (main, main_block) = make_conway_block_with_prev(byron_ebb_slot(1), ebb.hash(), number);

    [
        (ebb, datum_entry(&ebb_block, EBB_DATUM)),
        (main, datum_entry(&main_block, MAIN_DATUM)),
    ]
}

/// Main block numbers giving a pair whose main block sorts after its
/// boundary block in the WAL, and one whose main block sorts first.
fn both_key_orders() -> [u64; 2] {
    let main_sorts_first = |number: &u64| {
        let [(ebb, _), (main, _)] = same_slot_pair(*number);
        main.into_bytes() < ebb.into_bytes()
    };

    [
        (0..).find(|n| !main_sorts_first(n)).unwrap(),
        (0..).find(main_sorts_first).unwrap(),
    ]
}

/// A crash after the main block's WAL commit, with the state at the boundary
/// block that shares its slot: catch-up replays the main block, whichever of
/// the two sorts first.
#[test]
fn test_catchup_replays_the_block_sharing_the_cursor_slot() {
    for number in both_key_orders() {
        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let main_point = main.0.clone();

        WalStore::append_entries(domain.wal(), vec![ebb]).unwrap();
        catch_up_stores(&domain).unwrap();
        assert_eq!(datum_refs(&domain, EBB_DATUM), Some(1));

        WalStore::append_entries(domain.wal(), vec![main]).unwrap();

        let plan = plan_for(&domain);
        assert_eq!(
            step(&plan, RecoveredStore::State).map(|step| step.entries),
            Some(1),
            "main block numbered {number}: {plan:?}"
        );

        catch_up_stores(&domain).unwrap();

        assert_eq!(
            datum_refs(&domain, MAIN_DATUM),
            Some(1),
            "main block numbered {number}"
        );
        assert_eq!(datum_refs(&domain, EBB_DATUM), Some(1));
        assert_eq!(domain.state().read_cursor().unwrap(), Some(main_point));

        // Nothing left to replay, and a second catch-up applies nothing twice.
        assert!(step(&plan_for(&domain), RecoveredStore::State).is_none());
        catch_up_stores(&domain).unwrap();
        assert_eq!(datum_refs(&domain, MAIN_DATUM), Some(1));
    }
}

/// The same crash after the WAL was reseeded at the boundary block, as a
/// restore or a discarded WAL leaves it: the WAL holds that block only as a
/// seed entry naming its hash, while the archive holds its body. Catch-up
/// still replays the main block, whichever of the two sorts first.
#[test]
fn test_catchup_replays_the_block_sharing_a_seeded_cursor_slot() {
    for number in both_key_orders() {
        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let (ebb_point, main_point) = (ebb.0.clone(), main.0.clone());

        WalStore::append_entries(domain.wal(), vec![ebb]).unwrap();
        catch_up_stores(&domain).unwrap();

        dolos_core::seed_wal_from_state(domain.state(), domain.wal()).unwrap();
        let seed = domain.wal().read_entry(&ebb_point).unwrap().unwrap();
        assert!(seed.block.is_empty(), "main block numbered {number}");
        let archived = domain
            .archive()
            .get_blocks_by_slot(&ebb_point.slot())
            .unwrap();
        assert_eq!(archived.len(), 1, "main block numbered {number}");

        WalStore::append_entries(domain.wal(), vec![main]).unwrap();

        let plan = plan_for(&domain);
        let state = step(&plan, RecoveredStore::State).unwrap();
        assert_eq!(state.entries, 1, "main block numbered {number}: {plan:?}");
        assert!(state.covered, "main block numbered {number}: {plan:?}");

        catch_up_stores(&domain).unwrap();

        assert_eq!(
            datum_refs(&domain, MAIN_DATUM),
            Some(1),
            "main block numbered {number}"
        );
        assert_eq!(datum_refs(&domain, EBB_DATUM), Some(1));
        assert_eq!(domain.state().read_cursor().unwrap(), Some(main_point));
    }
}

/// A seed entry vouches only for the block whose hash it names: with another
/// body archived at the boundary block's slot, catch-up refuses before it
/// replays anything.
#[test]
fn test_catchup_refuses_an_archived_block_a_seed_entry_does_not_name() {
    use dolos_core::ArchiveWriter as _;

    for number in both_key_orders() {
        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let ebb_point = ebb.0.clone();

        WalStore::append_entries(domain.wal(), vec![ebb]).unwrap();
        catch_up_stores(&domain).unwrap();
        dolos_core::seed_wal_from_state(domain.state(), domain.wal()).unwrap();

        let (foreign, body) = dolos_testing::blocks::make_conway_block(ebb_point.slot());
        let writer = domain.archive().start_writer().unwrap();
        writer.undo(&ebb_point).unwrap();
        writer.apply(&foreign, &body).unwrap();
        writer.commit().unwrap();

        WalStore::append_entries(domain.wal(), vec![main]).unwrap();

        let case = format!("main block numbered {number}");
        let error = catch_up_stores(&domain).unwrap_err();
        assert!(
            format!("{error:?}").contains("is not the same as the WAL block"),
            "{case}: {error:?}"
        );
        assert_eq!(datum_refs(&domain, MAIN_DATUM), None, "{case}");
        assert_eq!(
            domain.state().read_cursor().unwrap(),
            Some(ebb_point),
            "{case}"
        );
    }
}

/// A cursor holding only a slot, as ESTART leaves it at the epoch's first
/// block: catch-up replays every block at that slot, in chain order.
#[test]
fn test_catchup_from_a_slot_cursor_replays_its_slot() {
    for number in both_key_orders() {
        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let slot = ebb.0.slot();
        let main_point = main.0.clone();

        let writer = domain.state().start_writer().unwrap();
        writer.set_cursor(ChainPoint::Slot(slot)).unwrap();
        writer.commit().unwrap();

        WalStore::append_entries(domain.wal(), vec![ebb, main]).unwrap();

        let plan = plan_for(&domain);
        let state = step(&plan, RecoveredStore::State).unwrap();
        assert_eq!(state.entries, 2, "main block numbered {number}: {plan:?}");
        assert_eq!(state.from, Some(slot));

        catch_up_stores(&domain).unwrap();

        assert_eq!(datum_refs(&domain, EBB_DATUM), Some(1), "{number}");
        assert_eq!(datum_refs(&domain, MAIN_DATUM), Some(1), "{number}");
        assert_eq!(domain.state().read_cursor().unwrap(), Some(main_point));
    }
}

/// Both blocks of a same-slot pair applied: a rollback to the boundary block
/// undoes the main block and drops it from the WAL, and a rollback to the
/// main block undoes nothing, whichever of the two sorts first.
#[test]
fn test_rollback_keeps_the_chain_order_of_a_shared_slot() {
    for number in both_key_orders() {
        for to_ebb in [true, false] {
            let domain = ToyDomain::new(None, None);
            let [ebb, main] = same_slot_pair(number);
            let (ebb_point, main_point) = (ebb.0.clone(), main.0.clone());

            WalStore::append_entries(domain.wal(), vec![ebb, main]).unwrap();
            catch_up_stores(&domain).unwrap();
            assert_eq!(
                domain.state().read_cursor().unwrap(),
                Some(main_point.clone())
            );

            let to = if to_ebb { &ebb_point } else { &main_point };
            domain.rollback(to).unwrap();

            let case = format!("main block numbered {number}, rolled back to {to}");

            assert_eq!(
                domain.state().read_cursor().unwrap().as_ref(),
                Some(to),
                "{case}"
            );
            assert_eq!(datum_refs(&domain, EBB_DATUM), Some(1), "{case}");

            let main_refs = if to_ebb { None } else { Some(1) };
            assert_eq!(datum_refs(&domain, MAIN_DATUM), main_refs, "{case}");

            assert!(domain.wal().contains_point(&ebb_point).unwrap(), "{case}");
            assert_eq!(
                domain.wal().contains_point(&main_point).unwrap(),
                !to_ebb,
                "{case}"
            );

            // The WAL agrees with the state: nothing to replay.
            assert!(
                step(&plan_for(&domain), RecoveredStore::State).is_none(),
                "{case}"
            );
        }
    }
}

/// The archive's exact records, in key order.
fn exact_records(domain: &ToyDomain) -> Vec<dolos_core::ExactRecord> {
    domain
        .archive()
        .iter_exact_records(0..u64::MAX)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A rollback to the boundary block that stopped after it undid the main
/// block in the state and in the archive's indexes, before it cut the WAL and
/// the archived blocks: catch-up replays the main block and restores its index
/// entries, whichever of the pair sorts first.
#[test]
fn test_catchup_repairs_the_index_of_an_archived_block_sharing_the_cursor_slot() {
    use dolos_core::{ArchiveWriter as _, EntityMap};

    for number in both_key_orders() {
        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let (ebb_point, main_point) = (ebb.0.clone(), main.0.clone());

        WalStore::append_entries(domain.wal(), vec![ebb, main]).unwrap();
        catch_up_stores(&domain).unwrap();
        let expected = exact_records(&domain);

        let log = domain.wal().read_entry(&main_point).unwrap().unwrap();
        let undo =
            dolos_cardano::CardanoLogic::compute_undo(&log.block, &log.inputs, main_point.clone())
                .unwrap();
        let mut entities = EntityMap::default();
        dolos_core::state::undo_delta_chunk::<ToyDomain>(&mut entities, domain.state(), &log.delta)
            .unwrap();
        dolos_cardano::CardanoLogic::settle_undo(domain.state(), &mut entities).unwrap();

        let writer = domain.state().start_writer().unwrap();
        dolos_core::state::save_entities::<ToyDomain>(&writer, &entities).unwrap();
        writer.apply_utxoset(&undo.utxo_delta).unwrap();
        writer.undo_utxo_tags(&undo.utxo_index_delta).unwrap();
        writer.set_cursor(ebb_point.clone()).unwrap();
        writer.commit().unwrap();

        let archive = domain.archive().start_writer().unwrap();
        archive.undo_index(&undo.archive_index_deltas).unwrap();
        archive.commit().unwrap();

        let case = format!("main block numbered {number}");
        assert_eq!(datum_refs(&domain, MAIN_DATUM), None, "{case}");
        assert_ne!(exact_records(&domain), expected, "{case}: nothing undone");
        assert_eq!(
            domain
                .archive()
                .get_blocks_by_slot(&ebb_point.slot())
                .unwrap()
                .len(),
            2
        );

        catch_up_stores(&domain).unwrap();

        assert_eq!(
            domain.state().read_cursor().unwrap(),
            Some(main_point),
            "{case}"
        );
        assert_eq!(datum_refs(&domain, MAIN_DATUM), Some(1), "{case}");
        assert_eq!(datum_refs(&domain, EBB_DATUM), Some(1), "{case}");
        assert_eq!(exact_records(&domain), expected, "{case}");
    }
}

/// A crash after the main block's state commit and before its archive
/// commit, at the slot its boundary block shares: the archive holds the
/// boundary block alone, and catch-up archives the main block after it, with
/// its index entries, whichever of the two sorts first.
#[test]
fn test_catchup_archives_the_block_sharing_the_archive_tip_slot() {
    for number in both_key_orders() {
        let case = format!("main block numbered {number}");

        let synced = ToyDomain::new(None, None);
        WalStore::append_entries(synced.wal(), Vec::from(same_slot_pair(number))).unwrap();
        catch_up_stores(&synced).unwrap();
        let expected = exact_records(&synced);

        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let main_point = main.0.clone();
        let chain = vec![ebb.1.block.clone(), main.1.block.clone()];

        WalStore::append_entries(domain.wal(), vec![ebb]).unwrap();
        catch_up_stores(&domain).unwrap();

        WalStore::append_entries(domain.wal(), vec![main]).unwrap();
        catch_up_state_only(&domain).unwrap();
        assert_eq!(
            domain.state().read_cursor().unwrap(),
            Some(main_point.clone()),
            "{case}"
        );

        let plan = plan_for(&domain);
        let archive = step(&plan, RecoveredStore::Archive);
        assert_eq!(
            archive.map(|step| step.entries),
            Some(1),
            "{case}: {plan:?}"
        );

        catch_up_stores(&domain).unwrap();

        let archived = |domain: &ToyDomain| {
            domain
                .archive()
                .get_blocks_by_slot(&main_point.slot())
                .unwrap()
        };
        assert_eq!(archived(&domain), chain, "{case}");
        assert_eq!(exact_records(&domain), expected, "{case}");

        // Nothing left to replay, and a second catch-up archives nothing twice.
        let plan = plan_for(&domain);
        assert!(
            step(&plan, RecoveredStore::Archive).is_none(),
            "{case}: {plan:?}"
        );
        catch_up_stores(&domain).unwrap();
        assert_eq!(archived(&domain), chain, "{case}");
    }
}

/// An archive whose tip slot holds a block the WAL's block there does not
/// chain onto lacks nothing at that slot: the archive replay skips it, as it
/// skips every block at or before its tip slot.
#[test]
fn test_archive_replay_skips_a_block_not_chained_onto_its_tip() {
    use dolos_core::ArchiveWriter as _;

    for number in both_key_orders() {
        let domain = ToyDomain::new(None, None);
        let [ebb, main] = same_slot_pair(number);
        let ebb_point = ebb.0.clone();

        WalStore::append_entries(domain.wal(), vec![ebb]).unwrap();
        catch_up_stores(&domain).unwrap();

        let (foreign, body) = dolos_testing::blocks::make_conway_block(ebb_point.slot());
        let writer = domain.archive().start_writer().unwrap();
        writer.undo(&ebb_point).unwrap();
        writer.apply(&foreign, &body).unwrap();
        writer.commit().unwrap();

        WalStore::append_entries(domain.wal(), vec![main]).unwrap();

        let plan = plan_for(&domain);
        assert!(
            step(&plan, RecoveredStore::Archive).is_none(),
            "main block numbered {number}: {plan:?}"
        );
    }
}

/// Both blocks of a same-slot pair applied: a rollback to the boundary block
/// takes the main block's body out of the archive and keeps the boundary
/// block's, and a rollback to the main block keeps both, whichever of the two
/// sorts first.
fn rollback_cuts_the_archive_at_the_point<B: dolos_testing::toy_domain::ToyStores>() {
    for number in both_key_orders() {
        for to_ebb in [true, false] {
            let domain = ToyDomain::<B>::with_backend(
                Arc::new(dolos_cardano::include::devnet::load()),
                Default::default(),
                None,
                None,
            );
            let [ebb, main] = same_slot_pair(number);
            let (ebb_point, main_point) = (ebb.0.clone(), main.0.clone());
            let (ebb_block, main_block) = (ebb.1.block.clone(), main.1.block.clone());

            WalStore::append_entries(domain.wal(), vec![ebb, main]).unwrap();
            catch_up_stores(&domain).unwrap();

            let to = if to_ebb { &ebb_point } else { &main_point };
            domain.rollback(to).unwrap();

            let case = format!("main block numbered {number}, rolled back to {to}");

            let kept = match to_ebb {
                true => vec![ebb_block.clone()],
                false => vec![ebb_block.clone(), main_block.clone()],
            };
            assert_eq!(
                domain
                    .archive()
                    .get_blocks_by_slot(&ebb_point.slot())
                    .unwrap(),
                kept,
                "{case}"
            );

            let (tip_slot, tip) = domain.archive().get_tip().unwrap().unwrap();
            assert_eq!(tip_slot, ebb_point.slot(), "{case}");
            assert_eq!(&tip, kept.last().unwrap(), "{case}");

            // The main block archives again after the boundary block.
            if to_ebb {
                WalStore::append_entries(domain.wal(), vec![same_slot_pair(number)[1].clone()])
                    .unwrap();
                catch_up_stores(&domain).unwrap();

                assert_eq!(
                    domain
                        .archive()
                        .get_blocks_by_slot(&ebb_point.slot())
                        .unwrap(),
                    vec![ebb_block, main_block],
                    "{case}"
                );
            }
        }
    }
}

#[test]
fn test_rollback_cuts_the_memory_archive_at_the_point() {
    rollback_cuts_the_archive_at_the_point::<dolos_testing::toy_domain::MemoryStores>();
}

#[test]
fn test_rollback_cuts_the_fjall_archive_at_the_point() {
    rollback_cuts_the_archive_at_the_point::<dolos_testing::toy_domain::FjallStores>();
}
