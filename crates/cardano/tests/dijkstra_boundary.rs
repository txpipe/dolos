//! Protocol 11 -> 12 (Dijkstra) epoch boundary, typed stops on unknown or
//! under-configured transitions, and boundary undo.

use std::{collections::BTreeMap, sync::Arc};

use dolos_core::{
    sync::execute_work_unit, ArchiveStore as _, ChainError, ChainLogic as _, DijkstraGenesis,
    Domain, DomainError, Entity as _, EntityDelta as _, Genesis, StateStore as _, StateWriter as _,
};
use dolos_testing::{blocks::make_conway_block, toy_domain::ToyDomain};
use pallas::{
    crypto::hash::Hasher,
    ledger::primitives::{
        conway::{DRep, RationalNumber, Vote},
        ExUnits, StakeCredential,
    },
};

#[allow(deprecated)]
use dolos_cardano::{
    estart::{EstartWorkUnit, WorkContext},
    ewrap::EwrapWorkUnit,
    AccountEpochLog, AccountKey, AccountState, CardanoLogic, CardanoLogicConfig, CardanoWorkUnit,
    Committee, CommitteeAuthorization, DRepDelegation, DRepEpochLog, DRepSnapshot,
    DRepSnapshotEntry, EpochState, EpochTransitionV2, EpochValue, EraKey, EraState, EraTransition,
    GovDistr, GovPurpose, GovState, PParamKind, PParamValue, PendingRewardState, PoolDelegation,
    PoolHash, PoolKey, PoolParams, PoolSnapshot, PoolState, ProposalAction, ProposalKey,
    ProposalState, Stake, VoteEntry,
};

const EXPECTED_PREVIEW_DIJKSTRA_HASH: &str =
    "f1d98b8cc0e1f7bbd628c5cb5f7accf8f3c6496027d4d71e5d85374cbdd15ee3";

const DIJKSTRA_KINDS: [PParamKind; 24] = [
    PParamKind::CostModelsPlutusV4,
    PParamKind::MaxRefScriptSizePerBlock,
    PParamKind::MaxRefScriptSizePerTx,
    PParamKind::RefScriptCostStride,
    PParamKind::RefScriptCostMultiplier,
    PParamKind::MaxPledgeLeverage,
    PParamKind::MinPoolMargin,
    PParamKind::LeiosAnnouncementPeriodLength,
    PParamKind::LeiosVotePeriodLength,
    PParamKind::LeiosDiffusionPeriodLength,
    PParamKind::LeiosCommitteeSize,
    PParamKind::LeiosQuorumStakeThreshold,
    PParamKind::MaxEndorserBlockReferencesSize,
    PParamKind::MaxEndorserBlockTxsSize,
    PParamKind::MaxEndorserBlockExUnits,
    PParamKind::MaxRefScriptSizePerEndorserBlock,
    PParamKind::PerasMinCandidateBlockAge,
    PParamKind::PerasHealingFactor,
    PParamKind::PerasCertBoost,
    PParamKind::PerasTargetCommitteeSize,
    PParamKind::PerasBootstrapRound,
    PParamKind::PerasQuorumThresholdSafetyMargin,
    PParamKind::RefInputsCostPerMultiAssetByte,
    PParamKind::RefInputsCostPerDatumByte,
];

fn preview_at(protocol: usize) -> Genesis {
    let mut genesis = dolos_cardano::include::preview::load();
    genesis.force_protocol = Some(protocol);
    genesis
}

fn seed_domain(genesis: Arc<Genesis>) -> ToyDomain {
    let domain = ToyDomain::new_with_genesis(genesis, None, None);

    let operator: PoolHash = [0xa1; 28].into();
    let owner_cred = StakeCredential::AddrKeyhash([0x10; 28].into());
    let mut reward_account = vec![0xe0];
    reward_account.extend([0xa1; 28]);

    let pool = PoolState {
        operator,
        snapshot: EpochValue::with_live(
            0,
            PoolSnapshot {
                is_retired: false,
                blocks_minted: 0,
                params: PoolParams {
                    vrf_keyhash: [0xa1; 32].into(),
                    pledge: 0,
                    cost: 0,
                    margin: RationalNumber {
                        numerator: 0,
                        denominator: 1,
                    },
                    reward_account,
                    pool_owners: vec![[0x10; 28].into()],
                    relays: vec![],
                    pool_metadata: None,
                },
                is_new: false,
                stake: None,
                delegators: None,
                live_pledge: None,
            },
        ),
        retiring_epoch: None,
        deposit: 0,
        calidus: None,
    };

    let account = AccountState {
        registered_at: Some(0),
        stake: EpochValue::with_live(
            0,
            Stake {
                utxo_sum: 1_000_000,
                rewards_sum: 0,
                withdrawals_sum: 0,
                utxo_sum_at_pointer_addresses: 0,
            },
        ),
        pool: EpochValue::with_live(0, PoolDelegation::Pool(operator)),
        drep: EpochValue::with_live(0, DRepDelegation::Delegated(DRep::Abstain)),
        vote_delegated_at: None,
        deregistered_at: None,
        credential: owner_cred.clone(),
        retired_pool: None,
    };

    let writer = domain.state().start_writer().unwrap();
    writer
        .write_entity_typed(&PoolKey(operator), &pool)
        .unwrap();
    writer
        .write_entity_typed(&AccountKey::from(&owner_cred), &account)
        .unwrap();
    writer.commit().unwrap();

    domain
}

fn schedule_hard_fork(domain: &ToyDomain, target_major: u64) {
    let mut epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let next = epoch
        .pparams
        .unwrap_live()
        .clone()
        .with(PParamValue::ProtocolVersion((target_major, 0)));
    epoch.pparams.schedule(epoch.number, Some(next));

    let writer = domain.state().start_writer().unwrap();
    writer.write_entity_typed(&(), &epoch).unwrap();
    writer.commit().unwrap();
}

fn run_estart(domain: &ToyDomain) -> Result<(), DomainError> {
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    let slot = summary.epoch_start(epoch.number + 1);

    let mut work = CardanoWorkUnit::Estart(Box::new(EstartWorkUnit::new(slot, domain.genesis())));
    execute_work_unit(domain, &mut work)
}

/// Drive an epoch boundary through the real `CardanoLogic` scheduler
/// (`receive_block` -> `pop_work` -> `execute_work_unit`), which emits EWRAP
/// before ESTART and stops on the first error.
fn run_boundary_via_scheduler(domain: &ToyDomain) -> Result<(), DomainError> {
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    let next_epoch_slot = summary.epoch_start(epoch.number + 1);
    let prev_slot = next_epoch_slot.saturating_sub(1);

    // Ensure the cursor sits inside the closing epoch so `receive_block` at
    // `next_epoch_slot` triggers `EwrapBoundary` -> `EstartBoundary`.
    if domain
        .state()
        .read_cursor()
        .unwrap()
        .is_none_or(|c| c.slot() < summary.epoch_start(epoch.number))
    {
        let writer = domain.state().start_writer().unwrap();
        writer
            .set_cursor(dolos_core::ChainPoint::Slot(prev_slot))
            .unwrap();
        writer.commit().unwrap();
    }

    let mut logic = CardanoLogic::initialize::<ToyDomain>(
        CardanoLogicConfig::default(),
        domain.state(),
        &domain.genesis(),
    )?;

    let (_, raw_block) = make_conway_block(next_epoch_slot);
    logic.receive_block(raw_block)?;

    while let Some(mut work) = logic.pop_work(domain) {
        if matches!(work, CardanoWorkUnit::Roll(_)) {
            break;
        }
        execute_work_unit(domain, &mut work)?;
    }

    Ok(())
}

/// Seed a governance-active Preview domain positioned at epoch 1 (after a
/// clean epoch 0 -> 1 boundary) with a Conway `HardFork((target_major, 0))`
/// proposal in `ProposalState` — nothing pre-scheduled on `EpochState.pparams`
/// — plus a pending reward so any EWRAP shard write visibly mutates storage.
fn seed_ratifying_hard_fork_domain(
    genesis: Arc<Genesis>,
    target_major: u64,
    vote: Vote,
) -> ToyDomain {
    let domain = seed_domain(genesis.clone());

    // Advance epoch 0 -> 1 cleanly so all entities sit at epoch 1 and
    // `gov_active_since = Some(0)` allows Conway ratification at epoch 1.
    let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    let slot1 = summary.epoch_start(1);
    let mut ewrap0 = CardanoWorkUnit::Ewrap(Box::new(EwrapWorkUnit::new(slot1, genesis.clone())));
    execute_work_unit(&domain, &mut ewrap0).unwrap();
    let mut estart0 = CardanoWorkUnit::Estart(Box::new(EstartWorkUnit::new(slot1, genesis)));
    execute_work_unit(&domain, &mut estart0).unwrap();

    let cold = StakeCredential::AddrKeyhash([0xc0; 28].into());
    let hot = StakeCredential::AddrKeyhash([0x40; 28].into());
    let drep_cred = StakeCredential::AddrKeyhash([0xd7; 28].into());
    let drep = DRep::Key([0xd7; 28].into());
    let operator: PoolHash = [0xa1; 28].into();
    let owner_cred = StakeCredential::AddrKeyhash([0x10; 28].into());

    let mut gov = dolos_cardano::load_gov::<ToyDomain>(domain.state()).unwrap();
    gov.active_since = Some(0);
    gov.committee = Some(Committee {
        members: BTreeMap::from([(cold.clone(), 50)]),
        threshold: RationalNumber {
            numerator: 1,
            denominator: 2,
        },
    });
    gov.committee_auths = BTreeMap::from([(
        cold,
        vec![(0u64, CommitteeAuthorization::HotCredential(hot.clone()))],
    )]);

    let mut distr = GovDistr::new(0, 1);
    distr.committed_shards = 1;
    distr.drep_distr = BTreeMap::from([(drep, 1_000_000)]);
    distr.pool_distr = BTreeMap::from([(operator, 1_000_000)]);
    distr.pool_total = 1_000_000;
    gov.prev_distr = Some(distr);
    gov.drep_snapshot = Some(DRepSnapshot {
        closing_epoch: 0,
        dreps: BTreeMap::from([(
            drep_cred.clone(),
            DRepSnapshotEntry {
                expiry: Some(50),
                unregistered_at: None,
            },
        )]),
    });

    let voted = VoteEntry {
        newest: (1, vote),
        standing: None,
        newest_order: 0,
        standing_order: 0,
    };
    let tx: pallas::crypto::hash::Hash<32> = [0x77; 32].into();
    let proposal = ProposalState {
        slot: 1,
        tx,
        idx: 0,
        action: ProposalAction::HardFork((target_major, 0)),
        max_epoch: Some(10),
        ratified_epoch: None,
        canceled_epoch: None,
        deposit: Some(0),
        reward_account: Some(owner_cred.clone()),
        proposed_in: 0,
        parent: None,
        purpose: Some(GovPurpose::HardFork),
        anchor: None,
        cc_votes: BTreeMap::from([(hot, voted.clone())]),
        drep_votes: BTreeMap::from([(drep_cred, voted.clone())]),
        spo_votes: BTreeMap::from([(operator, voted)]),
    };

    let pending = PendingRewardState {
        credential: owner_cred.clone(),
        is_spendable: true,
        as_leader: vec![(operator, 500)],
        as_delegator: vec![],
    };

    let mut epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    epoch.incentives = Some(dolos_cardano::pots::EpochIncentives {
        total: 500,
        treasury_tax: 0,
        available_rewards: 500,
        used_fees: 0,
    });
    epoch.initial_pots.reserves -= 500;

    let writer = domain.state().start_writer().unwrap();
    writer.write_entity_typed(&(), &epoch).unwrap();
    writer.write_entity_typed(&(), &gov).unwrap();
    writer
        .write_entity_typed(&ProposalKey::new(tx, 0), &proposal)
        .unwrap();
    writer
        .write_entity_typed(&AccountKey::from(&owner_cred), &pending)
        .unwrap();
    writer
        .set_cursor(dolos_core::ChainPoint::Slot(summary.epoch_start(2) - 1))
        .unwrap();
    writer.commit().unwrap();

    domain
}

#[derive(Debug, PartialEq, Eq)]
struct StoreSnapshot {
    cursor: Option<dolos_core::ChainPoint>,
    epoch: Vec<u8>,
    gov: Vec<u8>,
    eras: Vec<(EraKey, Vec<u8>)>,
    accounts: Vec<(AccountKey, Vec<u8>)>,
    pools: Vec<(PoolKey, Vec<u8>)>,
    proposals: Vec<(ProposalKey, Vec<u8>)>,
    pending_rewards: Vec<(AccountKey, Vec<u8>)>,
    account_epoch_logs: Vec<(u64, AccountKey, Vec<u8>)>,
    epoch_logs: Vec<(u64, Vec<u8>)>,
    drep_epoch_logs: Vec<(u64, dolos_cardano::DRepKey, Vec<u8>)>,
}

fn snapshot_store(domain: &ToyDomain) -> StoreSnapshot {
    let cursor = domain.state().read_cursor().unwrap();
    let epoch =
        EpochState::encode_entity(&dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap())
            .1;
    let gov =
        GovState::encode_entity(&dolos_cardano::load_gov::<ToyDomain>(domain.state()).unwrap()).1;

    let eras = domain
        .state()
        .iter_entities_typed::<EraState>(None)
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k, EraState::encode_entity(&v).1)
        })
        .collect();

    let accounts = domain
        .state()
        .iter_entities_typed::<AccountState>(None)
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k, AccountState::encode_entity(&v).1)
        })
        .collect();

    let pools = domain
        .state()
        .iter_entities_typed::<PoolState>(None)
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k, PoolState::encode_entity(&v).1)
        })
        .collect();

    let proposals = domain
        .state()
        .iter_entities_typed::<ProposalState>(None)
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k, ProposalState::encode_entity(&v).1)
        })
        .collect();

    let pending_rewards = domain
        .state()
        .iter_entities_typed::<PendingRewardState>(None)
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k, PendingRewardState::encode_entity(&v).1)
        })
        .collect();

    let account_epoch_logs = domain
        .archive()
        .iter_logs_typed::<AccountEpochLog>(None)
        .unwrap()
        .map(|r| {
            let (slot, k, v) = r.unwrap();
            (slot, k, AccountEpochLog::encode_entity(&v).1)
        })
        .collect();

    let epoch_logs = domain
        .archive()
        .iter_logs_typed::<EpochState>(None)
        .unwrap()
        .map(|r| {
            let (slot, (), v) = r.unwrap();
            (slot, EpochState::encode_entity(&v).1)
        })
        .collect();

    let drep_epoch_logs = domain
        .archive()
        .iter_logs_typed::<DRepEpochLog>(None)
        .unwrap()
        .map(|r| {
            let (slot, k, v) = r.unwrap();
            (slot, k, DRepEpochLog::encode_entity(&v).1)
        })
        .collect();

    StoreSnapshot {
        cursor,
        epoch,
        gov,
        eras,
        accounts,
        pools,
        proposals,
        pending_rewards,
        account_epoch_logs,
        epoch_logs,
        drep_epoch_logs,
    }
}

fn assert_matches_preview_dijkstra_json(
    pparams: &dolos_cardano::PParamsSet,
    json: &serde_json::Value,
) {
    assert_eq!(pparams.protocol_version(), Some((12, 0)));

    let expected_cost_model: Vec<i64> = json["plutusV4CostModel"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    assert_eq!(pparams.cost_models_plutus_v4(), Some(expected_cost_model));

    assert_eq!(
        pparams.max_ref_script_size_per_block(),
        json["maxRefScriptSizePerBlock"].as_u64()
    );
    assert_eq!(
        pparams.max_ref_script_size_per_tx(),
        json["maxRefScriptSizePerTx"].as_u64()
    );
    assert_eq!(
        pparams.ref_script_cost_stride(),
        json["refScriptCostStride"].as_u64()
    );
    assert_eq!(json["refScriptCostMultiplier"].as_f64(), Some(1.2));
    assert_eq!(
        pparams.ref_script_cost_multiplier(),
        Some(RationalNumber {
            numerator: 6,
            denominator: 5,
        })
    );

    // Preview sets both nullable fields to explicit null: present as `Some(None)`.
    assert!(json["maxPledgeLeverage"].is_null());
    assert_eq!(pparams.max_pledge_leverage(), Some(None));
    assert_eq!(json["minPoolMargin"].as_u64(), Some(0));
    assert_eq!(
        pparams.min_pool_margin(),
        Some(RationalNumber {
            numerator: 0,
            denominator: 1,
        })
    );

    assert_eq!(
        pparams.leios_announcement_period_length(),
        json["leiosAnnouncementPeriodLength"].as_u64()
    );
    assert_eq!(
        pparams.leios_vote_period_length(),
        json["leiosVotePeriodLength"].as_u64()
    );
    assert_eq!(
        pparams.leios_diffusion_period_length(),
        json["leiosDiffusionPeriodLength"].as_u64()
    );
    assert_eq!(
        pparams.leios_committee_size(),
        json["leiosCommitteeSize"].as_u64()
    );
    assert_eq!(json["leiosQuorumStakeThreshold"].as_f64(), Some(0.75));
    assert_eq!(
        pparams.leios_quorum_stake_threshold(),
        Some(RationalNumber {
            numerator: 3,
            denominator: 4,
        })
    );
    assert_eq!(
        pparams.max_endorser_block_references_size(),
        json["maxEndorserBlockReferencesSize"].as_u64()
    );
    assert_eq!(
        pparams.max_endorser_block_txs_size(),
        json["maxEndorserBlockTxsSize"].as_u64()
    );
    assert_eq!(
        pparams.max_endorser_block_ex_units(),
        Some(ExUnits {
            mem: json["maxEndorserBlockExecutionUnits"]["memory"]
                .as_u64()
                .unwrap(),
            steps: json["maxEndorserBlockExecutionUnits"]["steps"]
                .as_u64()
                .unwrap(),
        })
    );
    assert_eq!(
        pparams.max_ref_script_size_per_endorser_block(),
        json["maxRefScriptSizePerEndorserBlock"].as_u64()
    );
    assert_eq!(
        pparams.peras_min_candidate_block_age(),
        json["perasMinCandidateBlockAge"].as_u64()
    );
    assert_eq!(json["perasHealingFactor"].as_f64(), Some(0.5));
    assert_eq!(
        pparams.peras_healing_factor(),
        Some(RationalNumber {
            numerator: 1,
            denominator: 2,
        })
    );
    assert_eq!(pparams.peras_cert_boost(), json["perasCertBoost"].as_u64());
    assert_eq!(
        pparams.peras_target_committee_size(),
        json["perasTargetCommitteeSize"].as_u64()
    );
    assert!(json["perasBootstrapRound"].is_null());
    assert_eq!(pparams.peras_bootstrap_round(), Some(None));
    assert_eq!(
        json["perasQuorumThresholdSafetyMargin"].as_f64(),
        Some(0.05)
    );
    assert_eq!(
        pparams.peras_quorum_threshold_safety_margin(),
        Some(RationalNumber {
            numerator: 1,
            denominator: 20,
        })
    );
    assert_eq!(
        pparams.ref_inputs_cost_per_multi_asset_byte(),
        json["refInputsCostPerMultiAssetByte"].as_u64()
    );
    assert_eq!(
        pparams.ref_inputs_cost_per_datum_byte(),
        json["refInputsCostPerDatumByte"].as_u64()
    );
}

#[test]
fn preview_boundary_enacts_protocol_12_matching_dijkstra_genesis() {
    let raw = dolos_cardano::include::preview::DIJKSTRA;
    assert_eq!(
        Hasher::<256>::hash(raw).to_string(),
        EXPECTED_PREVIEW_DIJKSTRA_HASH
    );

    let raw_json: serde_json::Value = serde_json::from_slice(raw).unwrap();
    let domain = seed_domain(Arc::new(preview_at(11)));

    let before_pparams = dolos_cardano::load_epoch::<ToyDomain>(domain.state())
        .unwrap()
        .pparams
        .unwrap_live()
        .clone();
    assert_eq!(before_pparams.protocol_major(), Some(11));
    for kind in DIJKSTRA_KINDS {
        assert_eq!(before_pparams.get(kind), None, "{kind:?} absent before 12");
    }

    schedule_hard_fork(&domain, 12);
    run_estart(&domain).unwrap();

    let after = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert_eq!(after.number, 1);

    let live = after.pparams.unwrap_live();
    assert_matches_preview_dijkstra_json(live, &raw_json);

    // Aggregate script cost models expose PlutusV4 under language key 3 alongside
    // prior models.
    let before_aggregate = before_pparams.cost_models_for_script_languages();
    let aggregate = live.cost_models_for_script_languages();
    let expected_v4: Vec<i64> = raw_json["plutusV4CostModel"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    assert_eq!(aggregate.unknown.get(&3), Some(&expected_v4));
    assert_eq!(aggregate.plutus_v1, before_aggregate.plutus_v1);
    assert_eq!(aggregate.plutus_v2, before_aggregate.plutus_v2);
    assert_eq!(aggregate.plutus_v3, before_aggregate.plutus_v3);
    assert!(aggregate.plutus_v1.is_some());
    assert!(aggregate.plutus_v3.is_some());

    // Every pre-existing parameter carried forward unchanged, except
    // ProtocolVersion.
    for value in before_pparams.iter() {
        let kind = value.kind();
        if kind == PParamKind::ProtocolVersion {
            continue;
        }
        assert_eq!(live.get(kind), Some(value), "{kind:?} carried forward");
    }

    // Era table closes protocol 11 at epoch 1 and opens protocol 12 at epoch 1.
    let era11 = domain
        .state()
        .read_entity_typed::<EraState>(&EraKey::from(11))
        .unwrap()
        .expect("era 11 present");
    let era12 = domain
        .state()
        .read_entity_typed::<EraState>(&EraKey::from(12))
        .unwrap()
        .expect("era 12 present");
    assert_eq!(era11.end.as_ref().map(|b| b.epoch), Some(1));
    assert_eq!(era12.start.epoch, 1);
    assert!(era12.end.is_none());
    assert_eq!(era12.protocol, 12);
}

#[test]
fn custom_dijkstra_genesis_preserves_concrete_nullables_distinct_costs_and_exact_rationals() {
    let mut custom_raw =
        String::from_utf8(dolos_cardano::include::preview::DIJKSTRA.to_vec()).unwrap();
    for (needle, replacement) in [
        ("\"maxPledgeLeverage\": null", "\"maxPledgeLeverage\": 2.5"),
        (
            "\"perasBootstrapRound\": null",
            "\"perasBootstrapRound\": 42",
        ),
        (
            "\"refInputsCostPerMultiAssetByte\": 0",
            "\"refInputsCostPerMultiAssetByte\": 12",
        ),
        (
            "\"refInputsCostPerDatumByte\": 0",
            "\"refInputsCostPerDatumByte\": 13",
        ),
        (
            "\"minPoolMargin\": 0",
            "\"minPoolMargin\": 0.99999999999999999",
        ),
    ] {
        assert!(custom_raw.contains(needle), "missing {needle} in fixture");
        custom_raw = custom_raw.replacen(needle, replacement, 1);
    }

    let custom_dijkstra = DijkstraGenesis::from_slice(custom_raw.as_bytes()).unwrap();
    let mut genesis = preview_at(11);
    genesis.dijkstra = Some(custom_dijkstra);
    let genesis = Arc::new(genesis);

    let domain = seed_domain(genesis);
    schedule_hard_fork(&domain, 12);
    run_boundary_via_scheduler(&domain).unwrap();

    let after = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let live = after.pparams.unwrap_live();
    assert_eq!(live.protocol_version(), Some((12, 0)));
    assert_eq!(
        live.max_pledge_leverage(),
        Some(Some(RationalNumber {
            numerator: 5,
            denominator: 2,
        }))
    );
    assert_eq!(live.peras_bootstrap_round(), Some(Some(42)));
    assert_eq!(live.ref_inputs_cost_per_multi_asset_byte(), Some(12));
    assert_eq!(live.ref_inputs_cost_per_datum_byte(), Some(13));
    assert_eq!(
        live.min_pool_margin(),
        Some(RationalNumber {
            numerator: 99_999_999_999_999_999,
            denominator: 100_000_000_000_000_000,
        })
    );
}

fn direct_finalize_error(from: usize, to: u64, missing_dijkstra: bool) -> ChainError {
    let domain = seed_domain(Arc::new(preview_at(from)));
    schedule_hard_fork(&domain, to);
    let mut epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    epoch.estart_progress = Some(dolos_cardano::ShardProgress {
        committed: 1,
        total: 1,
    });
    let writer = domain.state().start_writer().unwrap();
    writer.write_entity_typed(&(), &epoch).unwrap();
    writer.commit().unwrap();

    let mut genesis = (*domain.genesis()).clone();
    if missing_dijkstra {
        genesis.dijkstra = None;
    }
    let before = snapshot_store(&domain);
    let mut context =
        WorkContext::new_empty::<ToyDomain>(domain.state(), Arc::new(genesis)).unwrap();
    let slot = context
        .chain_summary
        .epoch_start(context.starting_epoch_no());
    let error = context
        .commit_finalize::<ToyDomain>(domain.state(), domain.archive(), slot)
        .unwrap_err();
    assert_eq!(snapshot_store(&domain), before);
    error
}

#[test]
fn direct_finalize_rejects_unknown_protocol_without_writes() {
    assert!(matches!(
        direct_finalize_error(12, 13, false),
        ChainError::UnsupportedProtocolTransition { from: 12, to: 13 }
    ));
}

#[test]
fn direct_finalize_rejects_missing_dijkstra_genesis_without_writes() {
    assert!(matches!(
        direct_finalize_error(11, 12, true),
        ChainError::MissingDijkstraGenesis { from: 11, to: 12 }
    ));
}

#[test]
fn transition_12_to_13_stops_with_typed_error_and_leaves_store_unchanged() {
    let domain = seed_domain(Arc::new(preview_at(12)));
    schedule_hard_fork(&domain, 13);

    // Position the cursor in epoch 0 before snapshotting so the scheduler path
    // itself writes nothing when rejecting at EWRAP.
    let writer = domain.state().start_writer().unwrap();
    writer.set_cursor(dolos_core::ChainPoint::Slot(10)).unwrap();
    writer.commit().unwrap();

    let before = snapshot_store(&domain);

    // Full scheduler lifecycle (EWRAP -> ESTART) stops before any EWRAP write.
    let err = run_boundary_via_scheduler(&domain).unwrap_err();
    match &err {
        DomainError::ChainError(ChainError::UnsupportedProtocolTransition { from, to }) => {
            assert_eq!((*from, *to), (12, 13));
        }
        other => panic!("expected UnsupportedProtocolTransition(12, 13), got {other:?}"),
    }
    let msg = err.to_string();
    assert!(msg.contains("12") && msg.contains("13"), "{msg}");
    assert!(msg.contains("upgrade"), "{msg}");
    assert_eq!(snapshot_store(&domain), before);

    // Direct ESTART / `load_finalize` guards also reject without touching storage.
    let err = run_estart(&domain).unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::UnsupportedProtocolTransition { from: 12, to: 13 })
    ));
    assert_eq!(snapshot_store(&domain), before);

    let err = WorkContext::load_finalize::<ToyDomain>(domain.state(), domain.genesis())
        .err()
        .expect("load_finalize must reject 12 -> 13");
    assert!(matches!(
        err,
        ChainError::UnsupportedProtocolTransition { from: 12, to: 13 }
    ));
    assert_eq!(snapshot_store(&domain), before);
}

#[test]
fn transition_11_to_12_without_dijkstra_genesis_stops_with_typed_error_and_leaves_store_unchanged()
{
    let mut genesis = preview_at(11);
    genesis.dijkstra = None;

    let domain = seed_domain(Arc::new(genesis));
    schedule_hard_fork(&domain, 12);

    let writer = domain.state().start_writer().unwrap();
    writer.set_cursor(dolos_core::ChainPoint::Slot(10)).unwrap();
    writer.commit().unwrap();

    let before = snapshot_store(&domain);

    // Full scheduler lifecycle (EWRAP -> ESTART) stops before any EWRAP write.
    let err = run_boundary_via_scheduler(&domain).unwrap_err();
    match &err {
        DomainError::ChainError(ChainError::MissingDijkstraGenesis { from, to }) => {
            assert_eq!((*from, *to), (11, 12));
        }
        other => panic!("expected MissingDijkstraGenesis(11, 12), got {other:?}"),
    }
    let msg = err.to_string();
    assert!(msg.contains("11") && msg.contains("12"), "{msg}");
    assert!(msg.contains("dijkstra_path"), "{msg}");
    assert_eq!(snapshot_store(&domain), before);

    // Direct ESTART / `load_finalize` guards also reject without touching storage.
    let err = run_estart(&domain).unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::MissingDijkstraGenesis { from: 11, to: 12 })
    ));
    assert_eq!(snapshot_store(&domain), before);

    let err = WorkContext::load_finalize::<ToyDomain>(domain.state(), domain.genesis())
        .err()
        .expect("load_finalize must reject 11 -> 12 without Dijkstra genesis");
    assert!(matches!(
        err,
        ChainError::MissingDijkstraGenesis { from: 11, to: 12 }
    ));
    assert_eq!(snapshot_store(&domain), before);
}

#[test]
fn ratified_hard_fork_11_to_12_without_dijkstra_genesis_leaves_store_unchanged() {
    let mut missing = preview_at(11);
    missing.dijkstra = None;
    let domain = seed_ratifying_hard_fork_domain(Arc::new(missing), 12, Vote::Yes);

    // Nothing pre-scheduled: the fork is selected only by EWRAP ratification.
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert!(epoch.pparams.era_transition().is_none());

    let before = snapshot_store(&domain);

    let err = run_boundary_via_scheduler(&domain).unwrap_err();
    assert!(
        matches!(
            err,
            DomainError::ChainError(ChainError::MissingDijkstraGenesis { from: 11, to: 12 })
        ),
        "expected MissingDijkstraGenesis(11, 12), got {err:?}"
    );
    assert_eq!(snapshot_store(&domain), before);

    // Control: the exact same ratifying fixture succeeds and enacts protocol 12
    // when Preview's Dijkstra genesis is present (proving the proposal ratified).
    let ok_domain = seed_ratifying_hard_fork_domain(Arc::new(preview_at(11)), 12, Vote::Yes);
    run_boundary_via_scheduler(&ok_domain).unwrap();
    let after = dolos_cardano::load_epoch::<ToyDomain>(ok_domain.state()).unwrap();
    assert_eq!(after.number, 2);
    assert_eq!(after.pparams.unwrap_live().protocol_major(), Some(12));
    assert!(after
        .pparams
        .unwrap_live()
        .cost_models_plutus_v4()
        .is_some());
}

#[test]
fn ratified_hard_fork_12_to_13_stops_without_mutating_store_and_unratified_does_not_block() {
    let domain = seed_ratifying_hard_fork_domain(Arc::new(preview_at(12)), 13, Vote::Yes);
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert!(epoch.pparams.era_transition().is_none());

    let before = snapshot_store(&domain);

    let err = run_boundary_via_scheduler(&domain).unwrap_err();
    assert!(
        matches!(
            err,
            DomainError::ChainError(ChainError::UnsupportedProtocolTransition { from: 12, to: 13 })
        ),
        "expected UnsupportedProtocolTransition(12, 13), got {err:?}"
    );
    assert_eq!(snapshot_store(&domain), before);

    // Control: a pending but unratified HardFork(13, 0) proposal does not
    // falsely block the epoch boundary.
    let unratified = seed_ratifying_hard_fork_domain(Arc::new(preview_at(12)), 13, Vote::No);
    run_boundary_via_scheduler(&unratified).unwrap();
    let after = dolos_cardano::load_epoch::<ToyDomain>(unratified.state()).unwrap();
    assert_eq!(after.number, 2);
    assert_eq!(after.pparams.unwrap_live().protocol_major(), Some(12));
}

#[test]
fn undo_of_protocol_11_to_12_boundary_restores_previous_parameters() {
    let genesis = Arc::new(preview_at(11));
    let domain = seed_domain(genesis.clone());
    schedule_hard_fork(&domain, 12);

    let before = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let raw_json: serde_json::Value =
        serde_json::from_slice(dolos_cardano::include::preview::DIJKSTRA).unwrap();

    let transition = Some(EraTransition {
        prev_version: EraKey::from(11),
        new_version: EraKey::from(12),
    });

    // Legacy EpochTransitionV2 kept for WAL replay
    #[allow(deprecated)]
    {
        let mut entity = Some(before.clone());
        let mut delta = EpochTransitionV2::new(
            1,
            before.initial_pots.clone(),
            transition.clone(),
            None,
            Some(genesis.clone()),
        );
        delta.apply(&mut entity);

        let applied = entity.as_ref().unwrap();
        assert_eq!(applied.number, 1);
        assert_matches_preview_dijkstra_json(applied.pparams.unwrap_live(), &raw_json);

        delta.undo(&mut entity);
        let undone = entity.as_ref().unwrap();
        assert_eq!(
            EpochState::encode_entity(undone).1,
            EpochState::encode_entity(&before).1
        );
        assert_eq!(undone.pparams.unwrap_live().protocol_major(), Some(11));
        for kind in DIJKSTRA_KINDS {
            assert_eq!(
                undone.pparams.unwrap_live().get(kind),
                None,
                "{kind:?} removed by undo"
            );
        }
    }

    // Legacy EpochTransition kept for WAL replay
    #[allow(deprecated)]
    {
        let mut legacy_entity = Some(before.clone());
        let mut legacy = dolos_cardano::EpochTransition::new(
            1,
            before.initial_pots.clone(),
            transition,
            Some(genesis),
        );
        legacy.apply(&mut legacy_entity);
        assert_matches_preview_dijkstra_json(
            legacy_entity.as_ref().unwrap().pparams.unwrap_live(),
            &raw_json,
        );

        legacy.undo(&mut legacy_entity);
        assert_eq!(
            EpochState::encode_entity(legacy_entity.as_ref().unwrap()).1,
            EpochState::encode_entity(&before).1
        );
    }
}
