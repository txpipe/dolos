//! Protocol 11 -> 12 (Dijkstra) epoch boundary, typed stops on unknown or
//! under-configured transitions, and boundary undo.

use std::sync::Arc;

use dolos_core::{
    sync::execute_work_unit, ArchiveStore as _, ChainError, Domain, DomainError, Entity as _,
    EntityDelta as _, Genesis, StateStore as _, StateWriter as _,
};
use dolos_testing::toy_domain::ToyDomain;
use pallas::{
    crypto::hash::Hasher,
    ledger::primitives::{
        conway::{DRep, RationalNumber},
        ExUnits, StakeCredential,
    },
};

use dolos_cardano::{
    estart::{EstartWorkUnit, WorkContext},
    AccountEpochLog, AccountKey, AccountState, CardanoWorkUnit, DRepDelegation, EpochState,
    EpochTransitionV2, EpochValue, EraKey, EraState, EraTransition, PParamKind, PParamValue,
    PoolDelegation, PoolHash, PoolKey, PoolParams, PoolSnapshot, PoolState, Stake,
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

#[derive(Debug, PartialEq, Eq)]
struct StoreSnapshot {
    cursor: Option<dolos_core::ChainPoint>,
    epoch: Vec<u8>,
    eras: Vec<(EraKey, Vec<u8>)>,
    accounts: Vec<(AccountKey, Vec<u8>)>,
    pools: Vec<(PoolKey, Vec<u8>)>,
    account_epoch_logs: Vec<(u64, AccountKey, Vec<u8>)>,
}

fn snapshot_store(domain: &ToyDomain) -> StoreSnapshot {
    let cursor = domain.state().read_cursor().unwrap();
    let epoch =
        EpochState::encode_entity(&dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap())
            .1;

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

    let account_epoch_logs = domain
        .archive()
        .iter_logs_typed::<AccountEpochLog>(None)
        .unwrap()
        .map(|r| {
            let (slot, k, v) = r.unwrap();
            (slot, k, AccountEpochLog::encode_entity(&v).1)
        })
        .collect();

    StoreSnapshot {
        cursor,
        epoch,
        eras,
        accounts,
        pools,
        account_epoch_logs,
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
fn transition_12_to_13_stops_with_typed_error_and_leaves_store_unchanged() {
    let domain = seed_domain(Arc::new(preview_at(12)));
    schedule_hard_fork(&domain, 13);

    let before = snapshot_store(&domain);

    let err = run_estart(&domain).unwrap_err();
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

    // Also verify `load_finalize` fails in `collect_era_transition` before building
    // deltas.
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

    let before = snapshot_store(&domain);

    let err = run_estart(&domain).unwrap_err();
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

    // Also verify `load_finalize` fails in `collect_era_transition` before building
    // deltas.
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

    // Current EpochTransitionV2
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
