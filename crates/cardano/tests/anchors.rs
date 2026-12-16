use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use dolos_cardano::{
    active_anchors, candidate_anchors,
    indexes::{drep_certs_in, CardanoIndexDeltaBuilder, DRepCert},
    model::{
        DRepExpiry, DRepKey, DRepObservationState, DRepState, EpochValue, PoolKey, PoolParams,
        PoolSnapshot, PoolState, ProposalAction, ProposalKey, ProposalState,
    },
    ActiveAnchors, AnchorsError,
};
use dolos_core::{
    builtin::{MemoryArchiveStore, MemoryStateStore},
    import::ImportExt as _,
    ArchiveStore as _, ArchiveWriter as _, ChainPoint, Domain as _, StateStore as _,
    StateWriter as _,
};
use dolos_testing::{
    measured::MeasuredStores,
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::{MemoryStores, ToyDomain, ToyStores as _},
};
use pallas::{
    crypto::hash::Hash,
    ledger::{
        primitives::{
            conway::{Anchor, Certificate, DRep, RationalNumber},
            PoolMetadata, StakeCredential,
        },
        traverse::MultiEraBlock,
    },
};

fn anchor(byte: u8, url: &str) -> Anchor {
    Anchor {
        url: url.to_string(),
        content_hash: [byte; 32].into(),
    }
}

fn pool_snapshot(is_retired: bool, metadata: Option<PoolMetadata>) -> PoolSnapshot {
    PoolSnapshot {
        is_retired,
        blocks_minted: 0,
        params: PoolParams {
            vrf_keyhash: [0u8; 32].into(),
            pledge: 0,
            cost: 0,
            margin: RationalNumber {
                numerator: 0,
                denominator: 1,
            },
            reward_account: vec![0xe0; 29],
            pool_owners: vec![],
            relays: vec![],
            pool_metadata: metadata,
        },
        is_new: false,
        stake: None,
        delegators: None,
        live_pledge: None,
    }
}

fn pool_meta(hash: Vec<u8>, url: &str) -> PoolMetadata {
    PoolMetadata {
        url: url.to_string(),
        hash: hash.into(),
    }
}

fn proposal_row(
    tx_byte: u8,
    idx: u32,
    action: ProposalAction,
    anchor: Option<Anchor>,
    ratified_epoch: Option<u64>,
    canceled_epoch: Option<u64>,
    max_epoch: Option<u64>,
) -> ProposalState {
    ProposalState {
        slot: 100,
        tx: [tx_byte; 32].into(),
        idx,
        action,
        max_epoch,
        ratified_epoch,
        canceled_epoch,
        deposit: Some(100_000),
        reward_account: None,
        proposed_in: 5,
        parent: None,
        purpose: None,
        anchor,
        cc_votes: Default::default(),
        drep_votes: Default::default(),
        spo_votes: Default::default(),
    }
}

fn assert_is_subset(exact: &ActiveAnchors, candidates: &ActiveAnchors) {
    for (kind, exact_map, cand_map) in [
        ("pools", &exact.pools, &candidates.pools),
        ("dreps", &exact.dreps, &candidates.dreps),
        ("proposals", &exact.proposals, &candidates.proposals),
    ] {
        for (hash, exact_urls) in exact_map {
            let cand_urls = cand_map.get(hash).unwrap_or_else(|| {
                panic!("{kind}: hash {} missing from candidates", hex::encode(hash))
            });
            assert!(
                exact_urls.is_subset(cand_urls),
                "{kind}: urls {exact_urls:?} not subset of {cand_urls:?} for {}",
                hex::encode(hash)
            );
        }
    }
}

#[test]
fn pools_follow_live_non_retired_32_byte_metadata_only() {
    let state = MemoryStateStore::new();
    let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());
    let writer = state.start_writer().unwrap();

    let epoch = 10;

    // 1. Active pool with 32-byte metadata hash
    let p_active = Hash::new([0x01; 28]);
    writer
        .write_entity_typed(
            &PoolKey(p_active),
            &PoolState {
                operator: p_active,
                snapshot: EpochValue::with_live(
                    epoch,
                    pool_snapshot(false, Some(pool_meta(vec![0xa1; 32], "https://p1.invalid"))),
                ),
                retiring_epoch: None,
                deposit: 500,
                calidus: None,
            },
        )
        .unwrap();

    // 2. Active pool without metadata
    let p_no_meta = Hash::new([0x02; 28]);
    writer
        .write_entity_typed(
            &PoolKey(p_no_meta),
            &PoolState {
                operator: p_no_meta,
                snapshot: EpochValue::with_live(epoch, pool_snapshot(false, None)),
                retiring_epoch: None,
                deposit: 500,
                calidus: None,
            },
        )
        .unwrap();

    // 3. Retiring pool (live is not retired yet) -> included
    let p_retiring = Hash::new([0x03; 28]);
    writer
        .write_entity_typed(
            &PoolKey(p_retiring),
            &PoolState {
                operator: p_retiring,
                snapshot: EpochValue::with_live(
                    epoch,
                    pool_snapshot(
                        false,
                        Some(pool_meta(vec![0xa3; 32], "https://retiring.invalid")),
                    ),
                ),
                retiring_epoch: Some(epoch + 1),
                deposit: 500,
                calidus: None,
            },
        )
        .unwrap();

    // 4. Retired pool whose row is still in state -> excluded
    let p_retired = Hash::new([0x04; 28]);
    writer
        .write_entity_typed(
            &PoolKey(p_retired),
            &PoolState {
                operator: p_retired,
                snapshot: EpochValue::with_live(
                    epoch,
                    pool_snapshot(
                        true,
                        Some(pool_meta(vec![0xa4; 32], "https://retired.invalid")),
                    ),
                ),
                retiring_epoch: None,
                deposit: 0,
                calidus: None,
            },
        )
        .unwrap();

    // 5. Pool with a scheduled re-registration in `next()` -> only `live()` is
    //    returned
    let p_scheduled = Hash::new([0x05; 28]);
    let mut sched_snap = EpochValue::with_live(
        epoch,
        pool_snapshot(
            false,
            Some(pool_meta(vec![0xa5; 32], "https://live.invalid")),
        ),
    );
    sched_snap.schedule(
        epoch,
        Some(pool_snapshot(
            false,
            Some(pool_meta(vec![0xb5; 32], "https://next.invalid")),
        )),
    );
    writer
        .write_entity_typed(
            &PoolKey(p_scheduled),
            &PoolState {
                operator: p_scheduled,
                snapshot: sched_snap,
                retiring_epoch: None,
                deposit: 500,
                calidus: None,
            },
        )
        .unwrap();

    // 6. Pools with non-32-byte metadata hashes (short and long) -> excluded
    for (op_byte, hash_len) in [(0x06u8, 31usize), (0x07u8, 33usize), (0x08u8, 0usize)] {
        let op = Hash::new([op_byte; 28]);
        writer
            .write_entity_typed(
                &PoolKey(op),
                &PoolState {
                    operator: op,
                    snapshot: EpochValue::with_live(
                        epoch,
                        pool_snapshot(
                            false,
                            Some(pool_meta(vec![0xcc; hash_len], "https://badlen.invalid")),
                        ),
                    ),
                    retiring_epoch: None,
                    deposit: 500,
                    calidus: None,
                },
            )
            .unwrap();
    }

    // 7. Second active pool sharing hash `[0xa1; 32]` with a different URL
    let p_shared = Hash::new([0x09; 28]);
    writer
        .write_entity_typed(
            &PoolKey(p_shared),
            &PoolState {
                operator: p_shared,
                snapshot: EpochValue::with_live(
                    epoch,
                    pool_snapshot(
                        false,
                        Some(pool_meta(vec![0xa1; 32], "https://p1-mirror.invalid")),
                    ),
                ),
                retiring_epoch: None,
                deposit: 500,
                calidus: None,
            },
        )
        .unwrap();

    writer.commit().unwrap();

    let exact = active_anchors(&state, &archive, epoch).unwrap();
    let cand = candidate_anchors(&state, epoch).unwrap();

    let expected = BTreeMap::from([
        (
            [0xa1; 32],
            BTreeSet::from([
                "https://p1.invalid".to_string(),
                "https://p1-mirror.invalid".to_string(),
            ]),
        ),
        (
            [0xa3; 32],
            BTreeSet::from(["https://retiring.invalid".to_string()]),
        ),
        (
            [0xa5; 32],
            BTreeSet::from(["https://live.invalid".to_string()]),
        ),
    ]);

    assert_eq!(exact.pools, expected);
    assert_eq!(cand.pools, expected);
    assert_is_subset(&exact, &cand);
}

#[test]
fn proposals_include_unresolved_procedure_anchors_only() {
    let state = MemoryStateStore::new();
    let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());
    let writer = state.start_writer().unwrap();

    let epoch = 10;

    let rows = [
        // Live info action with anchor
        proposal_row(
            0x01,
            0,
            ProposalAction::Info,
            Some(anchor(0x11, "https://prop-live.invalid")),
            None,
            None,
            Some(12),
        ),
        // Live action sharing hash 0x11 with a second URL
        proposal_row(
            0x02,
            0,
            ProposalAction::Info,
            Some(anchor(0x11, "https://prop-live-mirror.invalid")),
            None,
            None,
            Some(9), // max_epoch + 1 == epoch: still unresolved during epoch
        ),
        // Live action without procedure anchor -> excluded
        proposal_row(0x03, 0, ProposalAction::Info, None, None, None, Some(12)),
        // Enacted at boundary closing epoch 9 (ratified_epoch < epoch) -> excluded
        proposal_row(
            0x04,
            0,
            ProposalAction::Info,
            Some(anchor(0x14, "https://prop-enacted.invalid")),
            Some(9),
            None,
            Some(12),
        ),
        // Ratified in epoch 10 (enacts at end of 10, not before) -> included
        proposal_row(
            0x05,
            0,
            ProposalAction::Info,
            Some(anchor(0x15, "https://prop-ratified-now.invalid")),
            Some(10),
            None,
            Some(12),
        ),
        // Canceled at epoch 10 (canceled_epoch <= epoch) -> excluded
        proposal_row(
            0x06,
            0,
            ProposalAction::Info,
            Some(anchor(0x16, "https://prop-canceled.invalid")),
            None,
            Some(10),
            Some(12),
        ),
        // Expiry-dropped before epoch 10 (max_epoch + 1 < epoch) -> excluded
        proposal_row(
            0x07,
            0,
            ProposalAction::Info,
            Some(anchor(0x17, "https://prop-expired.invalid")),
            None,
            None,
            Some(8),
        ),
        // NewConstitution with BOTH a procedure anchor and a constitution anchor:
        // only the procedure anchor is included.
        proposal_row(
            0x08,
            0,
            ProposalAction::NewConstitution {
                anchor: anchor(0x99, "https://constitution-doc.invalid"),
                guardrail_script: None,
            },
            Some(anchor(0x18, "https://constitution-proposal.invalid")),
            None,
            None,
            Some(12),
        ),
    ];

    for row in &rows {
        writer
            .write_entity_typed(&ProposalKey::new(row.tx, row.idx), row)
            .unwrap();
    }
    writer.commit().unwrap();

    let exact = active_anchors(&state, &archive, epoch).unwrap();
    let cand = candidate_anchors(&state, epoch).unwrap();

    let expected = BTreeMap::from([
        (
            [0x11; 32],
            BTreeSet::from([
                "https://prop-live.invalid".to_string(),
                "https://prop-live-mirror.invalid".to_string(),
            ]),
        ),
        (
            [0x15; 32],
            BTreeSet::from(["https://prop-ratified-now.invalid".to_string()]),
        ),
        (
            [0x18; 32],
            BTreeSet::from(["https://constitution-proposal.invalid".to_string()]),
        ),
    ]);

    assert_eq!(exact.proposals, expected);
    assert_eq!(cand.proposals, expected);
    assert_is_subset(&exact, &cand);
}

#[test]
fn dreps_resolve_latest_valid_certificate_and_exact_is_subset_of_candidates() {
    let key_cred = |b: u8| StakeCredential::AddrKeyhash([b; 28].into());
    let script_cred = |b: u8| StakeCredential::ScriptHash([b; 28].into());

    // DRep scenarios across blocks:
    // - 0x01 (key): registered with anchor 0xA1
    // - 0x02 (key): registered with 0xA2, updated to 0xB2 -> 0xB2 in both
    // - 0x03 (key): registered with 0xA3, updated with None -> excluded by exact,
    //   kept by cand
    // - 0x04 (key): registered with 0xA4, deregistered in later block -> excluded
    //   by both
    // - 0x05 (key): registered with 0xA5, deregistered, then re-registered without
    //   anchor -> excluded by exact, kept by cand
    // - 0x06 (key): registered with 0xA6 AND deregistered in ONE transaction ->
    //   excluded by exact, kept by cand
    // - 0x07 (key): registered with 0xA7, then deregistered AND re-registered with
    //   0xB7 in ONE transaction -> 0xB7 in both
    // - 0x08 (key): registered with 0xA8, marked expired -> included in both
    // - 0x09 (key): delegation-only -> excluded by both
    // - 0x0a (key): registered with no anchor -> excluded by both
    // - 0x0b (key): registered with 0xAB, then phase-2-invalid tx in later block
    //   clears it -> 0xAB still included in both
    // - 0x0c (script, same 28-byte hash as 0x03 key!): registered with 0xA1 (shares
    //   hash with 0x01 key!) -> distinct from 0x03 key, merges URL under 0xA1
    // - 0x0d (key): registered with 0xAD in tx 0, updated to 0xBD in tx 1 of the
    //   SAME block -> tx 1 (0xBD) wins
    // - 0x0e (key): registered with 0xAE at slot 100, updated to 0xBE (tx 0 -> 0xCE
    //   in tx 1) at slot 120, then phase-2-invalid clears at slots 140 and 160 ->
    //   multi-slot fallback resolves to 0xCE at slot 120
    let c_reg_a1 = Certificate::RegDRepCert(
        key_cred(0x01),
        500,
        Some(anchor(0xa1, "https://drep-1.invalid")),
    );
    let c_reg_a2 = Certificate::RegDRepCert(
        key_cred(0x02),
        500,
        Some(anchor(0xa2, "https://drep-2-old.invalid")),
    );
    let c_upd_b2 = Certificate::UpdateDRepCert(
        key_cred(0x02),
        Some(anchor(0xb2, "https://drep-2-new.invalid")),
    );
    let c_reg_a3 = Certificate::RegDRepCert(
        key_cred(0x03),
        500,
        Some(anchor(0xa3, "https://drep-3-cleared.invalid")),
    );
    let c_upd_none_3 = Certificate::UpdateDRepCert(key_cred(0x03), None);
    let c_reg_a4 = Certificate::RegDRepCert(
        key_cred(0x04),
        500,
        Some(anchor(0xa4, "https://drep-4-dereg.invalid")),
    );
    let c_unreg_4 = Certificate::UnRegDRepCert(key_cred(0x04), 500);
    let c_reg_a5 = Certificate::RegDRepCert(
        key_cred(0x05),
        500,
        Some(anchor(0xa5, "https://drep-5-rereg-none.invalid")),
    );
    let c_unreg_5 = Certificate::UnRegDRepCert(key_cred(0x05), 500);
    let c_rereg_none_5 = Certificate::RegDRepCert(key_cred(0x05), 500, None);
    let c_reg_a6 = Certificate::RegDRepCert(
        key_cred(0x06),
        500,
        Some(anchor(0xa6, "https://drep-6-same-tx-unreg.invalid")),
    );
    let c_unreg_6 = Certificate::UnRegDRepCert(key_cred(0x06), 500);
    let c_reg_a7 = Certificate::RegDRepCert(
        key_cred(0x07),
        500,
        Some(anchor(0xa7, "https://drep-7-old.invalid")),
    );
    let c_unreg_7 = Certificate::UnRegDRepCert(key_cred(0x07), 500);
    let c_rereg_b7 = Certificate::RegDRepCert(
        key_cred(0x07),
        500,
        Some(anchor(0xb7, "https://drep-7-new.invalid")),
    );
    let c_reg_a8 = Certificate::RegDRepCert(
        key_cred(0x08),
        500,
        Some(anchor(0xa8, "https://drep-8-expired.invalid")),
    );
    let c_deleg_only_9 =
        Certificate::VoteRegDeleg(key_cred(0xee), DRep::Key([0x09; 28].into()), 2_000_000);
    let c_reg_none_a = Certificate::RegDRepCert(key_cred(0x0a), 500, None);
    let c_reg_ab = Certificate::RegDRepCert(
        key_cred(0x0b),
        500,
        Some(anchor(0xab, "https://drep-b-valid.invalid")),
    );
    let c_invalid_clear_b = Certificate::UpdateDRepCert(key_cred(0x0b), None);
    let c_script_shared = Certificate::RegDRepCert(
        script_cred(0x03),
        500,
        Some(anchor(0xa1, "https://drep-script-mirror.invalid")),
    );
    let c_reg_ad = Certificate::RegDRepCert(
        key_cred(0x0d),
        500,
        Some(anchor(0xad, "https://drep-d-tx0.invalid")),
    );
    let c_upd_bd = Certificate::UpdateDRepCert(
        key_cred(0x0d),
        Some(anchor(0xbd, "https://drep-d-tx1.invalid")),
    );
    let c_reg_ae = Certificate::RegDRepCert(
        key_cred(0x0e),
        500,
        Some(anchor(0xae, "https://drep-e-slot100.invalid")),
    );
    let c_upd_be = Certificate::UpdateDRepCert(
        key_cred(0x0e),
        Some(anchor(0xbe, "https://drep-e-slot120-tx0.invalid")),
    );
    let c_upd_ce = Certificate::UpdateDRepCert(
        key_cred(0x0e),
        Some(anchor(0xce, "https://drep-e-slot120-tx1.invalid")),
    );
    let c_invalid_clear_e1 = Certificate::UpdateDRepCert(key_cred(0x0e), None);
    let c_invalid_clear_e2 = Certificate::UpdateDRepCert(key_cred(0x0e), None);

    let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 4,
        txs_per_block: 2,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            // Block 0 (slot 100)
            vec![
                vec![
                    c_reg_a1,
                    c_reg_a2,
                    c_reg_a3,
                    c_reg_a4,
                    c_reg_a5,
                    c_reg_a7,
                    c_reg_a8,
                    c_deleg_only_9,
                    c_reg_none_a,
                    c_reg_ab,
                    c_script_shared,
                    c_reg_ad,
                    c_reg_ae,
                ],
                // Tx 1 in block 0: register then deregister 0x06 in the same tx,
                // and update 0x0d in the same block as its registration in tx 0
                vec![c_reg_a6, c_unreg_6, c_upd_bd],
            ],
            // Block 1 (slot 120)
            vec![
                vec![c_upd_b2, c_upd_none_3, c_unreg_4, c_unreg_5, c_upd_be],
                // Tx 1 in block 1: deregister then re-register 0x07 with new anchor in same tx,
                // and update 0x0e a second time in the same block
                vec![c_unreg_7, c_rereg_b7, c_upd_ce],
            ],
            // Block 2 (slot 140)
            vec![
                // Tx 0 (valid): re-register 0x05 without anchor
                vec![c_rereg_none_5],
                // Tx 1 (phase-2 invalid): attempts to clear 0x0b and 0x0e
                vec![c_invalid_clear_b, c_invalid_clear_e1],
            ],
            // Block 3 (slot 160)
            vec![
                vec![],
                // Tx 1 (phase-2 invalid): second consecutive invalid clear for 0x0e
                vec![c_invalid_clear_e2],
            ],
        ],
        invalid_txs_by_block: vec![vec![], vec![], vec![1], vec![1]],
        ..Default::default()
    });

    let domain = ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        chain_config,
        None,
        None,
    );
    domain.import_blocks(blocks).unwrap();

    // Mark DRep 0x08 as expired in state to verify expired DReps remain included.
    let expired_key = DRepKey(DRep::Key([0x08; 28].into()));
    let mut expired_state = domain
        .state()
        .read_entity_typed::<DRepState>(&expired_key)
        .unwrap()
        .expect("drep 0x08 registered");
    expired_state.expired = true;
    let writer = domain.state().start_writer().unwrap();
    writer
        .write_entity_typed(&expired_key, &expired_state)
        .unwrap();
    writer.commit().unwrap();

    let exact = active_anchors(domain.state(), domain.archive(), 0).unwrap();
    let cand = candidate_anchors(domain.state(), 0).unwrap();

    let expected_exact = BTreeMap::from([
        (
            [0xa1; 32],
            BTreeSet::from([
                "https://drep-1.invalid".to_string(),
                "https://drep-script-mirror.invalid".to_string(),
            ]),
        ),
        (
            [0xb2; 32],
            BTreeSet::from(["https://drep-2-new.invalid".to_string()]),
        ),
        (
            [0xb7; 32],
            BTreeSet::from(["https://drep-7-new.invalid".to_string()]),
        ),
        (
            [0xa8; 32],
            BTreeSet::from(["https://drep-8-expired.invalid".to_string()]),
        ),
        (
            [0xab; 32],
            BTreeSet::from(["https://drep-b-valid.invalid".to_string()]),
        ),
        (
            [0xbd; 32],
            BTreeSet::from(["https://drep-d-tx1.invalid".to_string()]),
        ),
        (
            [0xce; 32],
            BTreeSet::from(["https://drep-e-slot120-tx1.invalid".to_string()]),
        ),
    ]);

    let mut expected_cand = expected_exact.clone();
    expected_cand.insert(
        [0xa3; 32],
        BTreeSet::from(["https://drep-3-cleared.invalid".to_string()]),
    );
    expected_cand.insert(
        [0xa5; 32],
        BTreeSet::from(["https://drep-5-rereg-none.invalid".to_string()]),
    );
    expected_cand.insert(
        [0xa6; 32],
        BTreeSet::from(["https://drep-6-same-tx-unreg.invalid".to_string()]),
    );

    assert_eq!(exact.dreps, expected_exact);
    assert_eq!(cand.dreps, expected_cand);
    assert_is_subset(&exact, &cand);
}

#[test]
fn missing_drep_certificate_in_archive_is_an_error_naming_the_drep() {
    let state = MemoryStateStore::new();
    let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());

    let drep = DRep::Key([0x42; 28].into());
    let key = DRepKey(drep.clone());

    let writer = state.start_writer().unwrap();
    writer
        .write_entity_typed(
            &key,
            &DRepState {
                registered_at: Some((100, 0)),
                last_active_slot: Some(100),
                unregistered_at: None,
                expired: false,
                deposit: 500,
                identifier: drep,
                expiry: DRepExpiry::new(20, 1),
            },
        )
        .unwrap();
    writer
        .write_entity_typed(
            &key,
            &DRepObservationState {
                first_seen: (100, 0, 0),
                anchor: Some(anchor(0xdd, "https://missing-cert.invalid")),
            },
        )
        .unwrap();
    writer.commit().unwrap();

    let err = active_anchors(&state, &archive, 1).unwrap_err();
    assert!(
        matches!(&err, AnchorsError::MissingDRepCertificate { drep } if *drep == key),
        "unexpected error: {err:?}"
    );
    assert!(
        err.to_string().contains(&key.to_string()),
        "error should name the DRep: {err}"
    );
}

#[test]
fn missing_block_at_newest_tagged_slot_errors_instead_of_falling_back() {
    let cred = StakeCredential::AddrKeyhash([0x55; 28].into());
    let key = DRepKey(DRep::Key([0x55; 28].into()));

    let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 3,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            vec![vec![Certificate::RegDRepCert(
                cred.clone(),
                500,
                Some(anchor(0x51, "https://stale.invalid")),
            )]],
            vec![vec![Certificate::UpdateDRepCert(cred, None)]],
            vec![vec![]],
        ],
        ..Default::default()
    });

    // Archive holds the state cursor block (b2) and b0, plus all three blocks'
    // index tags, while omitting b1's body (the DRep's newest tagged slot).
    let b0 = MultiEraBlock::decode(&blocks[0]).unwrap();
    let b1 = MultiEraBlock::decode(&blocks[1]).unwrap();
    let b2 = MultiEraBlock::decode(&blocks[2]).unwrap();

    let state = MemoryStateStore::new();
    let sw = state.start_writer().unwrap();
    sw.write_entity_typed(
        &key,
        &DRepState {
            registered_at: Some((100, 0)),
            last_active_slot: Some(120),
            unregistered_at: None,
            expired: false,
            deposit: 500,
            identifier: key.0.clone(),
            expiry: DRepExpiry::new(20, 1),
        },
    )
    .unwrap();
    sw.write_entity_typed(
        &key,
        &DRepObservationState {
            first_seen: (100, 0, 0),
            anchor: Some(anchor(0x51, "https://stale.invalid")),
        },
    )
    .unwrap();
    sw.set_cursor(ChainPoint::Specific(b2.slot(), b2.hash()))
        .unwrap();
    sw.commit().unwrap();

    let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());
    let mut idx = CardanoIndexDeltaBuilder::new();
    idx.index_block(&b0, &Default::default());
    idx.index_block(&b1, &Default::default());
    idx.index_block(&b2, &Default::default());
    let (_, archive_deltas) = idx.into_parts();

    let aw = archive.start_writer().unwrap();
    aw.apply(&ChainPoint::Specific(b0.slot(), b0.hash()), &blocks[0])
        .unwrap();
    // Intentionally omit `blocks[1]` while keeping the cursor block `blocks[2]`.
    aw.apply(&ChainPoint::Specific(b2.slot(), b2.hash()), &blocks[2])
        .unwrap();
    aw.apply_index(&archive_deltas).unwrap();
    aw.commit().unwrap();

    let err = active_anchors(&state, &archive, 1).unwrap_err();
    assert!(
        matches!(&err, AnchorsError::MissingDRepCertificate { drep } if *drep == key),
        "expected missing certificate error, got {err:?}"
    );
}

#[test]
fn archive_blocks_past_state_cursor_are_ignored() {
    let cred = StakeCredential::AddrKeyhash([0x66; 28].into());

    let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 2,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            vec![vec![Certificate::RegDRepCert(
                cred.clone(),
                500,
                Some(anchor(0x61, "https://at-cursor.invalid")),
            )]],
            vec![vec![Certificate::UpdateDRepCert(cred, None)]],
        ],
        ..Default::default()
    });

    // Apply only block 0 to the domain, then append block 1 to the archive alone.
    let domain = ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        chain_config,
        None,
        None,
    );
    domain.import_blocks(vec![blocks[0].clone()]).unwrap();

    let b1 = MultiEraBlock::decode(&blocks[1]).unwrap();
    let mut idx = CardanoIndexDeltaBuilder::new();
    idx.index_block(&b1, &Default::default());
    let (_, deltas) = idx.into_parts();

    let aw = domain.archive().start_writer().unwrap();
    aw.apply(&ChainPoint::Specific(b1.slot(), b1.hash()), &blocks[1])
        .unwrap();
    aw.apply_index(&deltas).unwrap();
    aw.commit().unwrap();

    let exact = active_anchors(domain.state(), domain.archive(), 0).unwrap();
    assert_eq!(
        exact.dreps,
        BTreeMap::from([(
            [0x61; 32],
            BTreeSet::from(["https://at-cursor.invalid".to_string()]),
        )])
    );
}

#[test]
fn archive_lagging_behind_state_cursor_errors() {
    let cred = StakeCredential::AddrKeyhash([0x71; 28].into());
    let key = DRepKey(DRep::Key([0x71; 28].into()));

    let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 2,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            vec![vec![Certificate::RegDRepCert(
                cred.clone(),
                500,
                Some(anchor(0x71, "https://stale-before-lag.invalid")),
            )]],
            vec![vec![Certificate::UpdateDRepCert(cred, None)]],
        ],
        ..Default::default()
    });

    let b0 = MultiEraBlock::decode(&blocks[0]).unwrap();
    let b1 = MultiEraBlock::decode(&blocks[1]).unwrap();

    let state = MemoryStateStore::new();
    let sw = state.start_writer().unwrap();
    sw.write_entity_typed(
        &key,
        &DRepState {
            registered_at: Some((100, 0)),
            last_active_slot: Some(120),
            unregistered_at: None,
            expired: false,
            deposit: 500,
            identifier: key.0.clone(),
            expiry: DRepExpiry::new(20, 1),
        },
    )
    .unwrap();
    sw.write_entity_typed(
        &key,
        &DRepObservationState {
            first_seen: (100, 0, 0),
            anchor: Some(anchor(0x71, "https://stale-before-lag.invalid")),
        },
    )
    .unwrap();
    sw.set_cursor(ChainPoint::Specific(b1.slot(), b1.hash()))
        .unwrap();
    sw.commit().unwrap();

    // Archive stopped at b0 while state already advanced to b1.
    let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());
    let mut idx = CardanoIndexDeltaBuilder::new();
    idx.index_block(&b0, &Default::default());
    let (_, deltas) = idx.into_parts();

    let aw = archive.start_writer().unwrap();
    aw.apply(&ChainPoint::Specific(b0.slot(), b0.hash()), &blocks[0])
        .unwrap();
    aw.apply_index(&deltas).unwrap();
    aw.commit().unwrap();

    let err = active_anchors(&state, &archive, 1).unwrap_err();
    assert!(
        matches!(
            &err,
            AnchorsError::MissingCursorBlock { slot, hash }
                if *slot == b1.slot() && *hash == b1.hash()
        ),
        "expected MissingCursorBlock for lagging archive, got {err:?}"
    );
}

#[test]
fn mismatched_block_hash_at_state_cursor_slot_errors() {
    let cred = StakeCredential::AddrKeyhash([0x72; 28].into());

    let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 1,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![vec![vec![Certificate::RegDRepCert(
            cred,
            500,
            Some(anchor(0x72, "https://fork-a.invalid")),
        )]]],
        ..Default::default()
    });

    let domain = ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        chain_config,
        None,
        None,
    );
    domain.import_blocks(blocks.clone()).unwrap();

    let b0 = MultiEraBlock::decode(&blocks[0]).unwrap();
    let wrong_hash = Hash::new([0xff; 32]);
    assert_ne!(wrong_hash, b0.hash());

    let sw = domain.state().start_writer().unwrap();
    sw.set_cursor(ChainPoint::Specific(b0.slot(), wrong_hash))
        .unwrap();
    sw.commit().unwrap();

    let err = active_anchors(domain.state(), domain.archive(), 0).unwrap_err();
    assert!(
        matches!(
            &err,
            AnchorsError::MissingCursorBlock { slot, hash }
                if *slot == b0.slot() && *hash == wrong_hash
        ),
        "expected MissingCursorBlock for hash mismatch, got {err:?}"
    );
}

#[test]
fn unanchored_slot_cursor_errors_even_when_archive_holds_block_at_slot() {
    let cred = StakeCredential::AddrKeyhash([0x73; 28].into());

    let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 2,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            vec![vec![Certificate::RegDRepCert(
                cred.clone(),
                500,
                Some(anchor(0x73, "https://pre-estart.invalid")),
            )]],
            vec![vec![Certificate::UpdateDRepCert(cred, None)]],
        ],
        ..Default::default()
    });

    let domain = ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        chain_config,
        None,
        None,
    );
    domain.import_blocks(vec![blocks[0].clone()]).unwrap();

    // Archive also holds block 1 (slot 120), while state sits on an unanchored
    // ESTART cursor `ChainPoint::Slot(120)` before block 1 is applied.
    let b1 = MultiEraBlock::decode(&blocks[1]).unwrap();
    let mut idx = CardanoIndexDeltaBuilder::new();
    idx.index_block(&b1, &Default::default());
    let (_, deltas) = idx.into_parts();

    let aw = domain.archive().start_writer().unwrap();
    aw.apply(&ChainPoint::Specific(b1.slot(), b1.hash()), &blocks[1])
        .unwrap();
    aw.apply_index(&deltas).unwrap();
    aw.commit().unwrap();

    let sw = domain.state().start_writer().unwrap();
    sw.set_cursor(ChainPoint::Slot(b1.slot())).unwrap();
    sw.commit().unwrap();

    let err = active_anchors(domain.state(), domain.archive(), 0).unwrap_err();
    assert!(
        matches!(&err, AnchorsError::UnanchoredCursor { slot } if *slot == b1.slot()),
        "expected UnanchoredCursor for ESTART slot cursor, got {err:?}"
    );
}

#[test]
fn shared_invalid_fallback_reads_each_slot_at_most_once() {
    let drep_count = 6u8;
    let creds: Vec<_> = (1..=drep_count)
        .map(|i| StakeCredential::AddrKeyhash([0x80 + i; 28].into()))
        .collect();

    let reg_certs: Vec<_> = creds
        .iter()
        .enumerate()
        .map(|(idx, cred)| {
            let b = 0x81 + idx as u8;
            Certificate::RegDRepCert(
                cred.clone(),
                500,
                Some(anchor(b, &format!("https://drep-shared-{b}.invalid"))),
            )
        })
        .collect();

    let invalid_updates_for = |range: std::ops::Range<usize>| -> Vec<Certificate> {
        creds[range]
            .iter()
            .map(|cred| Certificate::UpdateDRepCert(cred.clone(), None))
            .collect()
    };

    // 1 registration block + 4 phase-2-invalid blocks with staggered newest
    // slots (so a non-descending worklist would revisit shared earlier slots).
    let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 5,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            vec![reg_certs],
            vec![invalid_updates_for(0..6)],
            vec![invalid_updates_for(1..6)],
            vec![invalid_updates_for(2..6)],
            vec![invalid_updates_for(3..6)],
        ],
        invalid_txs_by_block: vec![vec![], vec![0], vec![0], vec![0], vec![0]],
        ..Default::default()
    });

    let domain = ToyDomain::with_stores(
        Arc::new(dolos_cardano::include::preview::load()),
        chain_config,
        None,
        None,
        MeasuredStores::new(MemoryStores::open()),
    );
    domain.import_blocks(blocks).unwrap();

    domain.archive().counters.reset();
    let exact = active_anchors(domain.state(), domain.archive(), 0).unwrap();
    let reads = domain.archive().counters.snapshot().block_reads;

    assert_eq!(exact.dreps.len(), drep_count as usize);
    for i in 1..=drep_count {
        let b = 0x80 + i;
        assert_eq!(
            exact.dreps.get(&[b; 32]),
            Some(&BTreeSet::from([format!(
                "https://drep-shared-{b}.invalid"
            )]))
        );
    }

    // 5 distinct blocks total; descending worklist + cursor reuse reads each
    // block once (5 total), not O(N * M) = 25+.
    assert_eq!(reads, 5, "expected one read per distinct slot, got {reads}");
}

#[test]
fn drep_certs_in_extracts_valid_certs_with_exact_positions() {
    let target_key = StakeCredential::AddrKeyhash([0x91; 28].into());
    let target_script = StakeCredential::ScriptHash([0x91; 28].into());
    let other_key = StakeCredential::AddrKeyhash([0x92; 28].into());

    let a1 = anchor(0x91, "https://cert-1.invalid");
    let a2 = anchor(0x92, "https://cert-2.invalid");
    let a3 = anchor(0x93, "https://cert-script.invalid");

    let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 1,
        txs_per_block: 3,
        slot: 300,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![vec![
            // tx 0 (valid)
            vec![
                Certificate::VoteRegDeleg(other_key.clone(), DRep::Key([0x91; 28].into()), 100),
                Certificate::RegDRepCert(other_key.clone(), 500, None),
                Certificate::RegDRepCert(target_key.clone(), 500, Some(a1.clone())),
                Certificate::UpdateDRepCert(target_key.clone(), Some(a2.clone())),
                Certificate::RegDRepCert(target_script, 500, Some(a3.clone())),
            ],
            // tx 1 (phase-2 invalid): must be skipped
            vec![
                Certificate::UpdateDRepCert(target_key.clone(), None),
                Certificate::UnRegDRepCert(target_key.clone(), 500),
            ],
            // tx 2 (valid)
            vec![
                Certificate::UpdateDRepCert(other_key, None),
                Certificate::UnRegDRepCert(target_key, 500),
            ],
        ]],
        invalid_txs_by_block: vec![vec![1]],
        ..Default::default()
    });

    let block = MultiEraBlock::decode(&blocks[0]).unwrap();

    assert_eq!(
        drep_certs_in(&block, &DRep::Key([0x91; 28].into())),
        vec![
            ((300, 0, 2), DRepCert::Registration(Some(a1))),
            ((300, 0, 3), DRepCert::Update(Some(a2))),
            ((300, 2, 1), DRepCert::Deregistration),
        ]
    );

    assert_eq!(
        drep_certs_in(&block, &DRep::Script([0x91; 28].into())),
        vec![((300, 0, 4), DRepCert::Registration(Some(a3)))]
    );
}

#[test]
fn missing_block_at_earlier_fallback_slot_errors_instead_of_skipping() {
    let cred = StakeCredential::AddrKeyhash([0x95; 28].into());
    let key = DRepKey(DRep::Key([0x95; 28].into()));

    // Slot 100: valid reg; Slot 120: valid clear (body omitted); Slot 140:
    // phase-2-invalid clear (body present, state cursor).
    let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 3,
        txs_per_block: 1,
        slot: 100,
        slot_step: 20,
        plain_txs: true,
        extra_certs_by_block: vec![
            vec![vec![Certificate::RegDRepCert(
                cred.clone(),
                500,
                Some(anchor(0x95, "https://stale-fallback.invalid")),
            )]],
            vec![vec![Certificate::UpdateDRepCert(cred.clone(), None)]],
            vec![vec![Certificate::UpdateDRepCert(cred, None)]],
        ],
        invalid_txs_by_block: vec![vec![], vec![], vec![0]],
        ..Default::default()
    });

    let b0 = MultiEraBlock::decode(&blocks[0]).unwrap();
    let b1 = MultiEraBlock::decode(&blocks[1]).unwrap();
    let b2 = MultiEraBlock::decode(&blocks[2]).unwrap();

    let state = MemoryStateStore::new();
    let sw = state.start_writer().unwrap();
    sw.write_entity_typed(
        &key,
        &DRepState {
            registered_at: Some((100, 0)),
            last_active_slot: Some(120),
            unregistered_at: None,
            expired: false,
            deposit: 500,
            identifier: key.0.clone(),
            expiry: DRepExpiry::new(20, 1),
        },
    )
    .unwrap();
    sw.write_entity_typed(
        &key,
        &DRepObservationState {
            first_seen: (100, 0, 0),
            anchor: Some(anchor(0x95, "https://stale-fallback.invalid")),
        },
    )
    .unwrap();
    sw.set_cursor(ChainPoint::Specific(b2.slot(), b2.hash()))
        .unwrap();
    sw.commit().unwrap();

    let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());
    let mut idx = CardanoIndexDeltaBuilder::new();
    idx.index_block(&b0, &Default::default());
    idx.index_block(&b1, &Default::default());
    idx.index_block(&b2, &Default::default());
    let (_, deltas) = idx.into_parts();

    let aw = archive.start_writer().unwrap();
    aw.apply(&ChainPoint::Specific(b0.slot(), b0.hash()), &blocks[0])
        .unwrap();
    // Omit b1's body while retaining b0, b2, and all tags.
    aw.apply(&ChainPoint::Specific(b2.slot(), b2.hash()), &blocks[2])
        .unwrap();
    aw.apply_index(&deltas).unwrap();
    aw.commit().unwrap();

    let err = active_anchors(&state, &archive, 1).unwrap_err();
    assert!(
        matches!(&err, AnchorsError::MissingDRepCertificate { drep } if *drep == key),
        "expected MissingDRepCertificate when fallback slot body is missing, got {err:?}"
    );
}

#[test]
fn drep_with_only_phase2_invalid_tagged_slots_errors_including_slot_zero() {
    for start_slot in [0u64, 100u64] {
        let cred = StakeCredential::AddrKeyhash([0x96; 28].into());
        let key = DRepKey(DRep::Key([0x96; 28].into()));

        let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 1,
            txs_per_block: 1,
            slot: start_slot,
            slot_step: 20,
            plain_txs: true,
            extra_certs_by_block: vec![vec![vec![Certificate::UpdateDRepCert(cred, None)]]],
            invalid_txs_by_block: vec![vec![0]],
            ..Default::default()
        });

        let b0 = MultiEraBlock::decode(&blocks[0]).unwrap();
        assert_eq!(b0.slot(), start_slot);

        let state = MemoryStateStore::new();
        let sw = state.start_writer().unwrap();
        sw.write_entity_typed(
            &key,
            &DRepState {
                registered_at: Some((start_slot, 0)),
                last_active_slot: Some(start_slot),
                unregistered_at: None,
                expired: false,
                deposit: 500,
                identifier: key.0.clone(),
                expiry: DRepExpiry::new(20, 1),
            },
        )
        .unwrap();
        sw.write_entity_typed(
            &key,
            &DRepObservationState {
                first_seen: (start_slot, 0, 0),
                anchor: Some(anchor(0x96, "https://invalid-only.invalid")),
            },
        )
        .unwrap();
        sw.set_cursor(ChainPoint::Specific(b0.slot(), b0.hash()))
            .unwrap();
        sw.commit().unwrap();

        let archive = MemoryArchiveStore::new(dolos_cardano::model::build_log_schema());
        let mut idx = CardanoIndexDeltaBuilder::new();
        idx.index_block(&b0, &Default::default());
        let (_, deltas) = idx.into_parts();

        let aw = archive.start_writer().unwrap();
        aw.apply(&ChainPoint::Specific(b0.slot(), b0.hash()), &blocks[0])
            .unwrap();
        aw.apply_index(&deltas).unwrap();
        aw.commit().unwrap();

        let err = active_anchors(&state, &archive, 1).unwrap_err();
        assert!(
            matches!(&err, AnchorsError::MissingDRepCertificate { drep } if *drep == key),
            "slot {start_slot}: expected MissingDRepCertificate, got {err:?}"
        );
    }
}
