//! Dijkstra ledger processing: certificate parity with Conway, votes,
//! governance proposals (including Dijkstra protocol parameters), treasury
//! donations, guarding redeemers, apply/undo on Dijkstra fixtures, and
//! typed rejection of unknown eras before any store write.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use dolos_cardano::{
    check_supported_era,
    indexes::{
        archive_dimensions, drep_certs_in, pool_certs_in, CardanoArchiveIndexExt as _,
        CardanoIndexDeltaBuilder,
    },
    model::{build_log_schema, build_schema},
    owned::OwnedMultiEraBlock,
    pallas_extras,
    roll::{
        dreps::DormancyContext, pools::CalidusFloors, scripts::ScriptRegistryVisitor, DeltaBuilder,
        WorkBlock,
    },
    AccountState, CardanoDelta, CardanoLogic, CardanoLogicConfig, DRepKey, DRepState, EraState,
    GovPurpose, PoolKey, PoolState, ProposalAction, ProposalKey, ProposalState,
};
use dolos_core::{
    import::ImportExt as _, sync::SyncExt as _, ArchiveStore as _, BlockBody, BlockSlot,
    ChainError, ChainLogic as _, ChainPoint, Domain as _, DomainError, EntityKey, EntityValue,
    Genesis, KeyRange, LogKey, NsKey, RawBlock, StateStore as _, StateWriter as _, TagRecord,
    TxoRef, UtxoSetDelta, UtxoValue, WalStore as _,
};
use dolos_testing::{
    blocks::{make_conway_block_with_txs_at, make_dijkstra_block_with_raw_txs},
    toy_domain::ToyDomain,
};
use pallas::{
    codec::{
        minicbor,
        utils::{Bytes, Int, KeepRaw, MaybeIndefArray, NonEmptySet, Nullable, Set},
    },
    crypto::hash::Hash,
    ledger::{
        addresses::{
            Address, Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
            StakeAddress, StakePayload,
        },
        primitives::{
            alonzo,
            conway::{
                self, Anchor, Constitution, DRep, GovActionId, RationalNumber, Vote, Voter,
                VotingProcedure, VotingProcedures,
            },
            dijkstra, BigInt, ExUnits, PlutusData, PoolMetadata, PositiveCoin, StakeCredential,
            VrfCert,
        },
        traverse::{Era, MultiEraBlock, MultiEraOutput},
    },
};

const DIJKSTRA_BLOCK_WRAPPER: u16 = 8;

fn preview_at_protocol_12() -> Genesis {
    let mut genesis = dolos_cardano::include::preview::load();
    genesis.force_protocol = Some(12);
    // Keep epoch 0 wide enough to cover fixture slots 291_625 and 853_600
    // without crossing an epoch boundary.
    genesis.shelley.epoch_length = Some(1_000_000);
    genesis
}

fn reward_account_bytes(cred: &StakeCredential) -> Bytes {
    let payload = match cred {
        StakeCredential::AddrKeyhash(h) => StakePayload::Stake(*h),
        StakeCredential::ScriptHash(h) => StakePayload::Script(*h),
    };
    Bytes::from(StakeAddress::new(Network::Testnet, payload).to_vec())
}

fn empty_dijkstra_body() -> dijkstra::TransactionBody<'static> {
    dijkstra::TransactionBody {
        inputs: dijkstra::Set::from(vec![]),
        outputs: MaybeIndefArray::Def(vec![]),
        fee: 170_000,
        ttl: None,
        certificates: None,
        withdrawals: None,
        auxiliary_data_hash: None,
        validity_interval_start: None,
        mint: None,
        script_data_hash: None,
        collateral: None,
        guards: None,
        network_id: None,
        collateral_return: None,
        total_collateral: None,
        reference_inputs: None,
        voting_procedures: None,
        proposal_procedures: None,
        treasury_value: None,
        donation: None,
        sub_transactions: None,
        required_top_level_guards: None,
        direct_deposits: None,
        account_balance_intervals: None,
        starting_account_balance_intervals: None,
    }
}

fn empty_dijkstra_witness() -> dijkstra::WitnessSet<'static> {
    dijkstra::WitnessSet {
        vkeywitness: None,
        native_script: None,
        bootstrap_witness: None,
        plutus_v1_script: None,
        plutus_data: None,
        redeemer: None,
        plutus_v2_script: None,
        plutus_v3_script: None,
        plutus_v4_script: None,
    }
}

fn empty_conway_body() -> conway::TransactionBody<'static> {
    conway::TransactionBody {
        inputs: Set::from(vec![]),
        outputs: vec![],
        fee: 170_000,
        ttl: None,
        certificates: None,
        withdrawals: None,
        auxiliary_data_hash: None,
        validity_interval_start: None,
        mint: None,
        script_data_hash: None,
        collateral: None,
        required_signers: None,
        network_id: None,
        collateral_return: None,
        total_collateral: None,
        reference_inputs: None,
        voting_procedures: None,
        proposal_procedures: None,
        treasury_value: None,
        donation: None,
    }
}

fn make_dijkstra_block(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    txs: Vec<(
        dijkstra::TransactionBody<'static>,
        dijkstra::WitnessSet<'static>,
        bool,
    )>,
) -> (ChainPoint, RawBlock) {
    let transactions: Vec<dijkstra::BlockTransaction<'static>> = txs
        .into_iter()
        .map(|(body, witness, success)| dijkstra::BlockTransaction {
            transaction_body: KeepRaw::from(body),
            transaction_witness_set: KeepRaw::from(witness),
            auxiliary_data: Nullable::Null,
            success,
        })
        .collect();

    // Header fields intentionally mirror `make_conway_block_with_txs_at` so
    // nonces and minted-block deltas match when comparing Conway vs Dijkstra.
    let header = dijkstra::Header {
        header_body: KeepRaw::from(dijkstra::HeaderBody {
            block_number,
            slot,
            prev_hash,
            issuer_vkey: Bytes::from(vec![0x10, 0x11]),
            vrf_vkey: Bytes::from(vec![0x12, 0x13]),
            vrf_result: VrfCert(Bytes::from(vec![0x14]), Bytes::from(vec![0x15])),
            block_body_size: 0,
            block_body_hash: Hash::from([0u8; 32]),
            operational_cert: dijkstra::OperationalCert {
                operational_cert_hot_vkey: Bytes::from(vec![0x16]),
                operational_cert_sequence_number: 1,
                operational_cert_kes_period: 0,
                operational_cert_sigma: Bytes::from(vec![0x17]),
            },
            header_version_info: dijkstra::HeaderVersionInfo {
                highest_supported_major_version: 12,
                self_reported_software_tag: 0,
            },
            block_body_contains_leios_cert: false,
            eb_references_announcement: Nullable::Null,
        }),
        body_signature: Bytes::from(vec![0x18]),
    };

    let block = dijkstra::Block {
        header: KeepRaw::from(header),
        block_body: dijkstra::BlockBody {
            transactions: MaybeIndefArray::Def(transactions),
            leios_certificate: Nullable::Null,
            peras_certificate: Nullable::Null,
        },
    };

    let raw_bytes = minicbor::to_vec(&(DIJKSTRA_BLOCK_WRAPPER, block)).expect("encode block");
    let decoded = MultiEraBlock::decode(&raw_bytes).expect("decode dijkstra block");
    let point = ChainPoint::Specific(slot, decoded.hash());

    (point, Arc::new(raw_bytes))
}

fn crawl_deltas(
    raw: RawBlock,
    genesis: Arc<Genesis>,
    pparams: &dolos_cardano::PParamsSet,
) -> BTreeMap<NsKey, Vec<Vec<u8>>> {
    let block = OwnedMultiEraBlock::decode(raw).expect("decode block");
    let mut work = WorkBlock::new(block);
    let utxos = HashMap::new();

    let mut builder = DeltaBuilder::new(
        genesis,
        12,
        pparams,
        0,
        0,
        &mut work,
        &utxos,
        DormancyContext::default(),
        ScriptRegistryVisitor::default(),
        CalidusFloors::default(),
    );
    builder.crawl().expect("crawl succeeds");

    work.deltas
        .entities
        .into_iter()
        .map(|(key, deltas)| {
            let encoded: Vec<Vec<u8>> = deltas
                .into_iter()
                .map(|d: CardanoDelta| bincode::serialize(&d).expect("serialize delta"))
                .collect();
            (key, encoded)
        })
        .collect()
}

fn cert_tags(raw: &RawBlock) -> Vec<(&'static str, Vec<u8>)> {
    let block = MultiEraBlock::decode(raw).expect("decode block");
    let mut builder = CardanoIndexDeltaBuilder::new();
    builder.index_block(&block, &HashMap::new());
    let (_, archive_deltas) = builder.into_parts();

    let mut tags: Vec<(&'static str, Vec<u8>)> = archive_deltas
        .into_iter()
        .flat_map(|d| d.tags)
        .filter(|t| {
            matches!(
                t.dimension,
                archive_dimensions::ACCOUNT_CERTS
                    | archive_dimensions::POOL_CERTS
                    | archive_dimensions::DREP_CERTS
                    | archive_dimensions::COMMITTEE_CERTS
            )
        })
        .map(|t| (t.dimension, t.key))
        .collect();
    tags.sort();
    tags
}

fn empty_dijkstra_pparam_update() -> dijkstra::ProtocolParamUpdate {
    dijkstra::ProtocolParamUpdate {
        minfee_a: None,
        minfee_b: None,
        max_block_body_size: None,
        max_transaction_size: None,
        max_block_header_size: None,
        key_deposit: None,
        pool_deposit: None,
        maximum_epoch: None,
        desired_number_of_stake_pools: None,
        pool_pledge_influence: None,
        expansion_rate: None,
        treasury_growth_rate: None,
        min_pool_cost: None,
        ada_per_utxo_byte: None,
        cost_models_for_script_languages: None,
        execution_costs: None,
        max_tx_ex_units: None,
        max_block_ex_units: None,
        max_value_size: None,
        collateral_percentage: None,
        max_collateral_inputs: None,
        pool_voting_thresholds: None,
        drep_voting_thresholds: None,
        min_committee_size: None,
        committee_term_limit: None,
        governance_action_validity_period: None,
        governance_action_deposit: None,
        drep_deposit: None,
        drep_inactivity_period: None,
        minfee_refscript_cost_per_byte: None,
        max_ref_script_size_per_block: None,
        max_ref_script_size_per_tx: None,
        ref_script_cost_stride: None,
        ref_script_cost_multiplier: None,
        max_pledge_leverage: None,
        min_pool_margin: None,
        leios_announcement_period_length: None,
        leios_vote_period_length: None,
        leios_diffusion_period_length: None,
        leios_committee_size: None,
        leios_quorum_stake_threshold: None,
        max_endorser_block_references_size: None,
        max_endorser_block_txs_size: None,
        max_endorser_block_execution_units: None,
        max_ref_script_size_per_endorser_block: None,
        peras_min_candidate_block_age: None,
        peras_healing_factor: None,
        peras_cert_boost: None,
        peras_target_committee_size: None,
        peras_bootstrap_round: None,
        peras_quorum_threshold_safety_margin: None,
        ref_inputs_cost_per_multi_asset_byte: None,
        ref_inputs_cost_per_datum_byte: None,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FullStoreSnapshot {
    cursor: Option<ChainPoint>,
    entities: BTreeMap<String, Vec<(EntityKey, EntityValue)>>,
    utxos: BTreeMap<TxoRef, UtxoValue>,
    archive_blocks: Vec<(BlockSlot, BlockBody)>,
    archive_logs: BTreeMap<String, Vec<(LogKey, EntityValue)>>,
    archive_tags: Vec<TagRecord>,
    wal_tip: Option<ChainPoint>,
}

fn snapshot_domain(domain: &ToyDomain) -> FullStoreSnapshot {
    let cursor = domain.state().read_cursor().unwrap();

    let mut entities = BTreeMap::new();
    for ns in build_schema().keys() {
        let rows: Vec<(EntityKey, EntityValue)> = domain
            .state()
            .iter_entities(ns, KeyRange::all())
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        entities.insert((*ns).to_string(), rows);
    }

    let utxos: BTreeMap<TxoRef, UtxoValue> = domain
        .state()
        .iter_utxos()
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

    let archive_blocks: Vec<(BlockSlot, BlockBody)> =
        domain.archive().get_range(None, None).unwrap().collect();

    let mut archive_logs = BTreeMap::new();
    for ns in build_log_schema().keys() {
        let rows: Vec<(LogKey, EntityValue)> = domain
            .archive()
            .iter_logs(ns, KeyRange::all())
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        archive_logs.insert((*ns).to_string(), rows);
    }

    let archive_tags: Vec<TagRecord> = domain
        .archive()
        .iter_all_archive_tags(0..BlockSlot::MAX)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

    let wal_tip = domain.wal().find_tip().unwrap().map(|(point, _)| point);

    FullStoreSnapshot {
        cursor,
        entities,
        utxos,
        archive_blocks,
        archive_logs,
        archive_tags,
        wal_tip,
    }
}

fn seed_utxos_for_blocks(raw_blocks: &[&RawBlock]) -> UtxoSetDelta {
    let mut loaded = HashMap::new();
    let mut refs = Vec::new();
    for raw in raw_blocks {
        let block = MultiEraBlock::decode(raw).expect("decode fixture block");
        refs.extend(dolos_cardano::utxoset::compute_block_dependencies(
            &block,
            &mut loaded,
        ));
    }

    let mut delta = UtxoSetDelta::default();
    let addr = Address::Shelley(ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::Key(Hash::from([0x31; 28])),
        ShelleyDelegationPart::Key(Hash::from([0x32; 28])),
    ));
    let out = conway::TransactionOutput::Legacy(
        alonzo::TransactionOutput {
            address: Bytes::from(addr.to_vec()),
            amount: alonzo::Value::Coin(100_000_000_000),
            datum_hash: None,
        }
        .into(),
    );
    let era_cbor = dolos_core::EraCbor::from(MultiEraOutput::from_conway(&out).to_owned());

    for txo in refs {
        delta
            .produced_utxo
            .insert(txo, Arc::new(UtxoValue::new(era_cbor.clone(), None)));
    }
    delta
}

#[test]
fn every_dijkstra_certificate_kind_matches_conway_deltas_and_indexes() {
    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let pparams = epoch.pparams.unwrap_live().clone();

    let cred_script = StakeCredential::ScriptHash(Hash::from([0xA1; 28]));
    let cred_key = StakeCredential::AddrKeyhash(Hash::from([0xA2; 28]));
    let cold_cred = StakeCredential::ScriptHash(Hash::from([0xC0; 28]));
    let hot_cred = StakeCredential::AddrKeyhash(Hash::from([0x40; 28]));
    let drep_cred = StakeCredential::ScriptHash(Hash::from([0xD1; 28]));
    let pool = Hash::from([0x50; 28]);
    let vrf = Hash::from([0x51; 32]);
    let owner = Hash::from([0x52; 28]);
    let drep = DRep::Key(Hash::from([0xD2; 28]));
    let reward_acct = reward_account_bytes(&cred_key);
    let anchor = Some(Anchor {
        url: "https://example.invalid/anchor".to_string(),
        content_hash: Hash::from([0x77; 32]),
    });
    let margin = RationalNumber {
        numerator: 1,
        denominator: 50,
    };
    let pool_meta = Some(PoolMetadata {
        url: "https://pool.example.invalid".to_string(),
        hash: Bytes::from(vec![0x88; 32]),
    });

    let cases: Vec<(&str, conway::Certificate, dijkstra::Certificate)> = vec![
        (
            "StakeDelegation",
            conway::Certificate::StakeDelegation(cred_script.clone(), pool),
            dijkstra::Certificate::StakeDelegation(cred_script.clone(), pool),
        ),
        (
            "PoolRegistration (with bls_key)",
            conway::Certificate::PoolRegistration {
                operator: pool,
                vrf_keyhash: vrf,
                pledge: 500_000_000,
                cost: 340_000_000,
                margin: margin.clone(),
                reward_account: reward_acct.clone(),
                pool_owners: Set::from(vec![owner]),
                relays: vec![],
                pool_metadata: pool_meta.clone(),
            },
            dijkstra::Certificate::PoolRegistration {
                operator: pool,
                vrf_keyhash: vrf,
                bls_key: Some(Nullable::Some(dijkstra::BlsKey {
                    bls_pubkey: Bytes::from(vec![0x99; 192]),
                    bls_possession_proof: Bytes::from(vec![0x66; 96]),
                })),
                pledge: 500_000_000,
                cost: 340_000_000,
                margin: margin.clone(),
                reward_account: reward_acct.clone(),
                pool_owners: dijkstra::Set::from(vec![owner]),
                relays: vec![],
                pool_metadata: pool_meta.clone(),
            },
        ),
        (
            "PoolRegistration (null bls_key)",
            conway::Certificate::PoolRegistration {
                operator: pool,
                vrf_keyhash: vrf,
                pledge: 500_000_000,
                cost: 340_000_000,
                margin: margin.clone(),
                reward_account: reward_acct.clone(),
                pool_owners: Set::from(vec![owner]),
                relays: vec![],
                pool_metadata: pool_meta.clone(),
            },
            dijkstra::Certificate::PoolRegistration {
                operator: pool,
                vrf_keyhash: vrf,
                bls_key: Some(Nullable::Null),
                pledge: 500_000_000,
                cost: 340_000_000,
                margin: margin.clone(),
                reward_account: reward_acct.clone(),
                pool_owners: dijkstra::Set::from(vec![owner]),
                relays: vec![],
                pool_metadata: pool_meta.clone(),
            },
        ),
        (
            "PoolRegistration (absent bls_key)",
            conway::Certificate::PoolRegistration {
                operator: pool,
                vrf_keyhash: vrf,
                pledge: 500_000_000,
                cost: 340_000_000,
                margin: margin.clone(),
                reward_account: reward_acct.clone(),
                pool_owners: Set::from(vec![owner]),
                relays: vec![],
                pool_metadata: pool_meta.clone(),
            },
            dijkstra::Certificate::PoolRegistration {
                operator: pool,
                vrf_keyhash: vrf,
                bls_key: None,
                pledge: 500_000_000,
                cost: 340_000_000,
                margin,
                reward_account: reward_acct,
                pool_owners: dijkstra::Set::from(vec![owner]),
                relays: vec![],
                pool_metadata: pool_meta,
            },
        ),
        (
            "PoolRetirement",
            conway::Certificate::PoolRetirement(pool, 42),
            dijkstra::Certificate::PoolRetirement(pool, 42),
        ),
        (
            "Reg",
            conway::Certificate::Reg(cred_script.clone(), 2_000_000),
            dijkstra::Certificate::Reg(cred_script.clone(), 2_000_000),
        ),
        (
            "UnReg",
            conway::Certificate::UnReg(cred_script.clone(), 2_000_000),
            dijkstra::Certificate::UnReg(cred_script.clone(), 2_000_000),
        ),
        (
            "VoteDeleg",
            conway::Certificate::VoteDeleg(cred_script.clone(), drep.clone()),
            dijkstra::Certificate::VoteDeleg(cred_script.clone(), drep.clone()),
        ),
        (
            "StakeVoteDeleg",
            conway::Certificate::StakeVoteDeleg(cred_script.clone(), pool, drep.clone()),
            dijkstra::Certificate::StakeVoteDeleg(cred_script.clone(), pool, drep.clone()),
        ),
        (
            "StakeRegDeleg",
            conway::Certificate::StakeRegDeleg(cred_script.clone(), pool, 2_000_000),
            dijkstra::Certificate::StakeRegDeleg(cred_script.clone(), pool, 2_000_000),
        ),
        (
            "VoteRegDeleg",
            conway::Certificate::VoteRegDeleg(cred_script.clone(), drep.clone(), 2_000_000),
            dijkstra::Certificate::VoteRegDeleg(cred_script.clone(), drep.clone(), 2_000_000),
        ),
        (
            "StakeVoteRegDeleg",
            conway::Certificate::StakeVoteRegDeleg(
                cred_script.clone(),
                pool,
                drep.clone(),
                2_000_000,
            ),
            dijkstra::Certificate::StakeVoteRegDeleg(cred_script.clone(), pool, drep, 2_000_000),
        ),
        (
            "AuthCommitteeHot",
            conway::Certificate::AuthCommitteeHot(cold_cred.clone(), hot_cred.clone()),
            dijkstra::Certificate::AuthCommitteeHot(cold_cred.clone(), hot_cred),
        ),
        (
            "ResignCommitteeCold",
            conway::Certificate::ResignCommitteeCold(cold_cred.clone(), anchor.clone()),
            dijkstra::Certificate::ResignCommitteeCold(cold_cred, anchor.clone()),
        ),
        (
            "RegDRepCert",
            conway::Certificate::RegDRepCert(drep_cred.clone(), 500_000_000, anchor.clone()),
            dijkstra::Certificate::RegDRepCert(drep_cred.clone(), 500_000_000, anchor.clone()),
        ),
        (
            "UnRegDRepCert",
            conway::Certificate::UnRegDRepCert(drep_cred.clone(), 500_000_000),
            dijkstra::Certificate::UnRegDRepCert(drep_cred.clone(), 500_000_000),
        ),
        (
            "UpdateDRepCert",
            conway::Certificate::UpdateDRepCert(drep_cred.clone(), anchor.clone()),
            dijkstra::Certificate::UpdateDRepCert(drep_cred.clone(), anchor),
        ),
    ];

    // Confirm every Dijkstra certificate variant is covered.
    for (_, _, cert) in &cases {
        match cert {
            dijkstra::Certificate::StakeDelegation(..)
            | dijkstra::Certificate::PoolRegistration { .. }
            | dijkstra::Certificate::PoolRetirement(..)
            | dijkstra::Certificate::Reg(..)
            | dijkstra::Certificate::UnReg(..)
            | dijkstra::Certificate::VoteDeleg(..)
            | dijkstra::Certificate::StakeVoteDeleg(..)
            | dijkstra::Certificate::StakeRegDeleg(..)
            | dijkstra::Certificate::VoteRegDeleg(..)
            | dijkstra::Certificate::StakeVoteRegDeleg(..)
            | dijkstra::Certificate::AuthCommitteeHot(..)
            | dijkstra::Certificate::ResignCommitteeCold(..)
            | dijkstra::Certificate::RegDRepCert(..)
            | dijkstra::Certificate::UnRegDRepCert(..)
            | dijkstra::Certificate::UpdateDRepCert(..) => {}
        }
    }

    let prev = Some(Hash::from([9u8; 32]));
    let drep_subject = pallas_extras::stake_cred_to_drep(&drep_cred);

    for (name, conway_cert, dijkstra_cert) in cases {
        let mut conway_body = empty_conway_body();
        conway_body.certificates = Some(NonEmptySet::try_from(vec![conway_cert]).unwrap());
        let (_, conway_raw) =
            make_conway_block_with_txs_at(100, 1, prev, vec![(conway_body, true)], None);

        let mut dijkstra_body = empty_dijkstra_body();
        dijkstra_body.certificates =
            Some(dijkstra::NonEmptySet::try_from(vec![dijkstra_cert]).unwrap());
        let (_, dijkstra_raw) = make_dijkstra_block(
            100,
            1,
            prev,
            vec![(dijkstra_body, empty_dijkstra_witness(), true)],
        );

        let conway_deltas = crawl_deltas(conway_raw.clone(), genesis.clone(), &pparams);
        let dijkstra_deltas = crawl_deltas(dijkstra_raw.clone(), genesis.clone(), &pparams);
        assert_eq!(
            dijkstra_deltas, conway_deltas,
            "entity deltas diverged for certificate {name}"
        );

        assert_eq!(
            cert_tags(&dijkstra_raw),
            cert_tags(&conway_raw),
            "archive cert tags diverged for certificate {name}"
        );

        let conway_block = MultiEraBlock::decode(&conway_raw).unwrap();
        let dijkstra_block = MultiEraBlock::decode(&dijkstra_raw).unwrap();
        assert_eq!(
            pool_certs_in(&dijkstra_block, &pool),
            pool_certs_in(&conway_block, &pool),
            "pool_certs_in diverged for {name}"
        );
        assert_eq!(
            drep_certs_in(&dijkstra_block, &drep_subject),
            drep_certs_in(&conway_block, &drep_subject),
            "drep_certs_in diverged for {name}"
        );
        assert_eq!(
            pallas_extras::cert_script_hash(&dijkstra_block.txs()[0].certs()[0]),
            pallas_extras::cert_script_hash(&conway_block.txs()[0].certs()[0]),
            "cert_script_hash diverged for {name}"
        );
    }
}

#[test]
fn dijkstra_votes_proposals_new_pparams_guarding_and_donations() {
    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis, None, None);
    // Finish the initial epoch work before seeding the dormancy fixture.
    let (anchor_point, anchor_block) = make_dijkstra_block(90, 0, None, vec![]);
    domain.roll_forward(anchor_block).unwrap();

    // Seed a dormant governance state and a registered DRep so we also verify
    // dormancy release on a Dijkstra proposal and vote expiry refresh.
    let drep_key_hash = Hash::from([0xD1; 28]);
    let drep_script_hash = Hash::from([0xD2; 28]);
    let cc_key_hash = Hash::from([0xC1; 28]);
    let cc_script_hash = Hash::from([0xC2; 28]);
    let pool_hash = Hash::from([0x50; 28]);
    let guard_key = Hash::from([0x61; 28]);
    let guard_script = Hash::from([0x62; 28]);
    let reward_cred = StakeCredential::AddrKeyhash(Hash::from([0x71; 28]));
    let reward_account = reward_account_bytes(&reward_cred);
    let committee_cold_remove = StakeCredential::AddrKeyhash(Hash::from([0xC3; 28]));
    let committee_cold_add = StakeCredential::ScriptHash(Hash::from([0xC4; 28]));
    let guardrail_script = Hash::from([0x88; 28]);

    let drep_key = DRepKey(DRep::Key(drep_key_hash));
    {
        let mut gov = dolos_cardano::load_gov::<ToyDomain>(domain.state()).unwrap();
        gov.num_dormant_epochs = 3;
        let mut drep_state = DRepState::new(
            DRep::Key(drep_key_hash),
            dolos_cardano::DRepExpiry::new(10, 0),
        );
        drep_state.registered_at = Some((90, 0));
        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&(), &gov).unwrap();
        writer.write_entity_typed(&drep_key, &drep_state).unwrap();
        writer.commit().unwrap();
    }

    let anchor = Anchor {
        url: "https://gov.example.invalid/prop".to_string(),
        content_hash: Hash::from([0x99; 32]),
    };
    let ratio = |n: u64, d: u64| RationalNumber {
        numerator: n,
        denominator: d,
    };

    // Proposal 0: ParameterChange setting new Dijkstra params (with concrete
    // MaxPledgeLeverage, explicit-null PerasBootstrapRound, and PlutusV4).
    let param_update_concrete = dijkstra::ProtocolParamUpdate {
        cost_models_for_script_languages: Some(dijkstra::CostModels {
            plutus_v1: None,
            plutus_v2: None,
            plutus_v3: None,
            plutus_v4: Some(vec![11, 22, 33]),
            unknown: BTreeMap::new(),
        }),
        max_ref_script_size_per_block: Some(1_048_576),
        max_ref_script_size_per_tx: Some(204_800),
        ref_script_cost_stride: Some(25_600),
        ref_script_cost_multiplier: Some(ratio(6, 5)),
        max_pledge_leverage: Some(Nullable::Some(ratio(5, 2))),
        min_pool_margin: Some(ratio(1, 100)),
        leios_announcement_period_length: Some(10),
        leios_vote_period_length: Some(20),
        leios_diffusion_period_length: Some(30),
        leios_committee_size: Some(500),
        leios_quorum_stake_threshold: Some(ratio(3, 5)),
        max_endorser_block_references_size: Some(1_000),
        max_endorser_block_txs_size: Some(2_000_000),
        max_endorser_block_execution_units: Some(ExUnits {
            mem: 50_000,
            steps: 90_000,
        }),
        max_ref_script_size_per_endorser_block: Some(300_000),
        peras_min_candidate_block_age: Some(7),
        peras_healing_factor: Some(ratio(4, 3)),
        peras_cert_boost: Some(15),
        peras_target_committee_size: Some(100),
        peras_bootstrap_round: Some(Nullable::Null),
        peras_quorum_threshold_safety_margin: Some(ratio(1, 20)),
        ref_inputs_cost_per_multi_asset_byte: Some(12),
        ref_inputs_cost_per_datum_byte: Some(13),
        ..empty_dijkstra_pparam_update()
    };

    // Proposal 7: ParameterChange with the nullable states flipped
    // (explicit-null MaxPledgeLeverage and concrete PerasBootstrapRound).
    let param_update_flipped = dijkstra::ProtocolParamUpdate {
        max_pledge_leverage: Some(Nullable::Null),
        peras_bootstrap_round: Some(Nullable::Some(77)),
        ..empty_dijkstra_pparam_update()
    };

    let make_prop = |action: dijkstra::GovAction| dijkstra::ProposalProcedure {
        deposit: 100_000_000,
        reward_account: reward_account.clone(),
        gov_action: action,
        anchor: anchor.clone(),
    };

    let proposals = vec![
        make_prop(dijkstra::GovAction::ParameterChange(
            None,
            Box::new(param_update_concrete),
            Some(guardrail_script),
        )),
        make_prop(dijkstra::GovAction::HardForkInitiation(None, (13, 0))),
        make_prop(dijkstra::GovAction::TreasuryWithdrawals(
            BTreeMap::from([(reward_account.clone(), 50_000_000)]),
            Some(guardrail_script),
        )),
        make_prop(dijkstra::GovAction::NoConfidence(None)),
        make_prop(dijkstra::GovAction::UpdateCommittee(
            None,
            dijkstra::Set::from(vec![committee_cold_remove.clone()]),
            BTreeMap::from([(committee_cold_add.clone(), 99)]),
            ratio(2, 3),
        )),
        make_prop(dijkstra::GovAction::NewConstitution(
            None,
            Constitution {
                anchor: anchor.clone(),
                guardrail_script: Some(guardrail_script),
            },
        )),
        make_prop(dijkstra::GovAction::Information),
        make_prop(dijkstra::GovAction::ParameterChange(
            None,
            Box::new(param_update_flipped),
            None,
        )),
    ];

    let mut proposal_body = empty_dijkstra_body();
    proposal_body.proposal_procedures = Some(dijkstra::NonEmptySet::try_from(proposals).unwrap());
    proposal_body.donation = Some(PositiveCoin::try_from(5_000_000).unwrap());
    proposal_body.guards = Some(dijkstra::Guards::Credentials(
        dijkstra::NonEmptySet::try_from(vec![
            StakeCredential::AddrKeyhash(guard_key),
            StakeCredential::ScriptHash(guard_script),
        ])
        .unwrap(),
    ));

    let redeemer_val = dijkstra::RedeemersValue {
        data: PlutusData::BigInt(BigInt::Int(Int::from(0))),
        ex_units: ExUnits {
            mem: 100,
            steps: 200,
        },
    };
    let mut proposal_witness = empty_dijkstra_witness();
    proposal_witness.redeemer = Some(KeepRaw::from(dijkstra::Redeemers(BTreeMap::from([
        (
            dijkstra::RedeemersKey {
                tag: dijkstra::RedeemerTag::Guarding,
                index: 0,
            },
            redeemer_val.clone(),
        ),
        (
            dijkstra::RedeemersKey {
                tag: dijkstra::RedeemerTag::Guarding,
                index: 1,
            },
            redeemer_val,
        ),
    ]))));

    // Roll block 1 with all 8 proposals, donation, and guarding redeemers.
    let (point1, block1) = make_dijkstra_block(
        100,
        1,
        anchor_point.hash(),
        vec![(proposal_body, proposal_witness, true)],
    );
    let decoded1 = MultiEraBlock::decode(&block1).unwrap();
    let prop_tx_hash = decoded1.txs()[0].hash();
    domain.roll_forward(block1).unwrap();
    assert_eq!(
        domain
            .state()
            .read_entity_typed::<DRepState>(&drep_key)
            .unwrap()
            .unwrap()
            .expiry
            .current,
        13
    );
    let before_votes = snapshot_domain(&domain);

    // Roll block 2 with votes from DRep (key & script), CC (key & script), and
    // Pool in a valid tx, plus a vote in a phase-2-invalid tx.
    let action_id = GovActionId {
        transaction_id: prop_tx_hash,
        action_index: 0,
    };
    let invalid_action_id = GovActionId {
        transaction_id: prop_tx_hash,
        action_index: 6,
    };
    let yes = VotingProcedure {
        vote: Vote::Yes,
        anchor: None,
    };
    let no = VotingProcedure {
        vote: Vote::No,
        anchor: None,
    };

    let valid_votes: VotingProcedures = BTreeMap::from([
        (
            Voter::DRepKey(drep_key_hash),
            BTreeMap::from([(action_id.clone(), yes.clone())]),
        ),
        (
            Voter::DRepScript(drep_script_hash),
            BTreeMap::from([(action_id.clone(), no)]),
        ),
        (
            Voter::ConstitutionalCommitteeKey(cc_key_hash),
            BTreeMap::from([(action_id.clone(), yes.clone())]),
        ),
        (
            Voter::ConstitutionalCommitteeScript(cc_script_hash),
            BTreeMap::from([(action_id.clone(), yes.clone())]),
        ),
        (
            Voter::StakePoolKey(pool_hash),
            BTreeMap::from([(action_id, yes.clone())]),
        ),
    ]);
    let mut valid_vote_body = empty_dijkstra_body();
    valid_vote_body.voting_procedures = Some(valid_votes);
    valid_vote_body.donation = Some(PositiveCoin::try_from(2_500_000).unwrap());

    let invalid_votes: VotingProcedures = BTreeMap::from([(
        Voter::StakePoolKey(pool_hash),
        BTreeMap::from([(invalid_action_id, yes)]),
    )]);
    let mut invalid_vote_body = empty_dijkstra_body();
    invalid_vote_body.voting_procedures = Some(invalid_votes);

    let (_, block2) = make_dijkstra_block(
        110,
        2,
        point1.hash(),
        vec![
            (valid_vote_body, empty_dijkstra_witness(), true),
            (invalid_vote_body, empty_dijkstra_witness(), false),
        ],
    );
    domain.roll_forward(block2).unwrap();

    // 1. Verify all 7 governance action kinds + flipped nullable ParameterChange.
    let read_proposal = |idx: u32| {
        domain
            .state()
            .read_entity_typed::<ProposalState>(&ProposalKey::new(prop_tx_hash, idx))
            .unwrap()
            .unwrap_or_else(|| panic!("proposal {idx} missing"))
    };

    let p0 = read_proposal(0);
    assert_eq!(p0.purpose, Some(GovPurpose::PParamUpdate));
    assert_eq!(p0.deposit, Some(100_000_000));
    let ProposalAction::ParamChange(ref set0) = p0.action else {
        panic!("expected ParamChange, got {:?}", p0.action);
    };
    assert_eq!(set0.cost_models_plutus_v4(), Some(vec![11, 22, 33]));
    assert_eq!(set0.max_ref_script_size_per_block(), Some(1_048_576));
    assert_eq!(set0.max_pledge_leverage(), Some(Some(ratio(5, 2))));
    assert_eq!(set0.peras_bootstrap_round(), Some(None));
    assert_eq!(set0.min_pool_margin(), Some(ratio(1, 100)));
    assert_eq!(set0.leios_committee_size(), Some(500));
    assert_eq!(set0.peras_target_committee_size(), Some(100));
    assert_eq!(set0.ref_inputs_cost_per_multi_asset_byte(), Some(12));
    assert_eq!(set0.ref_inputs_cost_per_datum_byte(), Some(13));

    assert_eq!(read_proposal(1).action, ProposalAction::HardFork((13, 0)));
    assert_eq!(
        read_proposal(2).action,
        ProposalAction::TreasuryWithdrawal(vec![(reward_cred, 50_000_000)])
    );
    assert_eq!(read_proposal(3).action, ProposalAction::NoConfidence);
    assert_eq!(
        read_proposal(4).action,
        ProposalAction::UpdateCommittee {
            to_remove: vec![committee_cold_remove],
            to_add: vec![(committee_cold_add, 99)],
            threshold: ratio(2, 3),
        }
    );
    assert_eq!(
        read_proposal(5).action,
        ProposalAction::NewConstitution {
            anchor,
            guardrail_script: Some(guardrail_script),
        }
    );
    assert_eq!(read_proposal(6).action, ProposalAction::Info);

    let p7 = read_proposal(7);
    let ProposalAction::ParamChange(ref set7) = p7.action else {
        panic!("expected ParamChange, got {:?}", p7.action);
    };
    assert_eq!(set7.max_pledge_leverage(), Some(None));
    assert_eq!(set7.peras_bootstrap_round(), Some(Some(77)));

    // 2. Verify valid votes recorded on ProposalState, and invalid tx vote skipped.
    assert_eq!(p0.drep_votes.len(), 2);
    assert_eq!(
        p0.drep_votes[&StakeCredential::AddrKeyhash(drep_key_hash)]
            .newest
            .1,
        Vote::Yes
    );
    assert_eq!(
        p0.drep_votes[&StakeCredential::ScriptHash(drep_script_hash)]
            .newest
            .1,
        Vote::No
    );
    assert_eq!(p0.cc_votes.len(), 2);
    assert_eq!(p0.spo_votes.len(), 1);
    assert!(
        read_proposal(6).spo_votes.is_empty(),
        "phase-2-invalid tx vote must not mutate proposal state"
    );

    // 3. Verify dormancy release on Dijkstra proposal and DRep vote activity.
    let gov = dolos_cardano::load_gov::<ToyDomain>(domain.state()).unwrap();
    assert_eq!(gov.num_dormant_epochs, 0);
    let drep_after = domain
        .state()
        .read_entity_typed::<DRepState>(&drep_key)
        .unwrap()
        .expect("drep present");
    assert_eq!(drep_after.last_active_slot, Some(110));
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let activity = epoch
        .pparams
        .unwrap_live()
        .drep_inactivity_period()
        .unwrap();
    assert_eq!(drep_after.expiry.current, epoch.number + activity);

    // 4. Verify archive vote tags (including committee votes and invalid tx
    //    candidate).
    let drep_voter_slots: Vec<_> = domain
        .archive()
        .slots_by_voter_votes(
            &pallas_extras::voter_id_bytes(&Voter::DRepKey(drep_key_hash)),
            0,
            200,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(drep_voter_slots, vec![110]);

    let action_slots: Vec<_> = domain
        .archive()
        .slots_by_action_votes(&ProposalKey::new(prop_tx_hash, 0), 0, 200)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(action_slots, vec![110]);

    let cc_vote_slots: Vec<_> = domain
        .archive()
        .slots_by_committee_votes(0, 200)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(cc_vote_slots, vec![110]);

    // 5. Verify treasury donations accumulated across both blocks.
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert_eq!(epoch.rolling.unwrap_live().treasury_donations, 7_500_000);
    assert_eq!(epoch.rolling.unwrap_live().proposal_deposits, 800_000_000);

    // 6. Verify guarding redeemer indexed the script guard and skipped the key
    //    guard.
    let script_guard_slots: Vec<_> = domain
        .archive()
        .slots_by_tag(
            archive_dimensions::SCRIPT_REDEEMERS,
            guard_script.as_slice(),
            0,
            200,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(script_guard_slots, vec![100]);

    let key_guard_slots: Vec<_> = domain
        .archive()
        .slots_by_tag(
            archive_dimensions::SCRIPT_REDEEMERS,
            guard_key.as_slice(),
            0,
            200,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(key_guard_slots.is_empty());

    assert_eq!(domain.rollback(&point1).unwrap(), 1);
    assert_eq!(snapshot_domain(&domain), before_votes);
}

#[test]
fn apply_and_undo_dijkstra_fixtures_restores_state() {
    let fixture_block_raw: RawBlock = Arc::new(
        hex::decode(include_str!("../test_data/dijkstra6.block").trim())
            .expect("decode dijkstra6.block hex"),
    );
    let fixture_subtx_raw = hex::decode(include_str!("../test_data/dijkstra-subtx.tx").trim())
        .expect("decode dijkstra-subtx.tx hex");

    let decoded_fixture = MultiEraBlock::decode(&fixture_block_raw).unwrap();
    assert_eq!(decoded_fixture.era(), Era::Dijkstra);
    let fixture_slot = decoded_fixture.slot();
    let fixture_prev = decoded_fixture.header().previous_hash();

    let (subtx_point, wrapped_subtx_block) = make_dijkstra_block_with_raw_txs(
        853_600,
        decoded_fixture.number() + 1,
        Some(decoded_fixture.hash()),
        &[&fixture_subtx_raw],
        false,
        None,
    );

    // Rich synthetic Dijkstra block after the fixtures with a pool registration
    // (including bls_key), DRep registration, proposal with new params, vote,
    // and treasury donation so undo covers all new Dijkstra paths too.
    let extra_pool = Hash::from([0xE1; 28]);
    let extra_drep = StakeCredential::AddrKeyhash(Hash::from([0xE2; 28]));
    let extra_reward = reward_account_bytes(&extra_drep);
    let mut rich_body = empty_dijkstra_body();
    rich_body.certificates = Some(
        dijkstra::NonEmptySet::try_from(vec![
            dijkstra::Certificate::PoolRegistration {
                operator: extra_pool,
                vrf_keyhash: Hash::from([0xE3; 32]),
                bls_key: Some(Nullable::Some(dijkstra::BlsKey {
                    bls_pubkey: Bytes::from(vec![0xE4; 192]),
                    bls_possession_proof: Bytes::from(vec![0xE5; 96]),
                })),
                pledge: 1_000_000,
                cost: 340_000_000,
                margin: RationalNumber {
                    numerator: 1,
                    denominator: 100,
                },
                reward_account: extra_reward.clone(),
                pool_owners: dijkstra::Set::from(vec![Hash::from([0xE6; 28])]),
                relays: vec![],
                pool_metadata: None,
            },
            dijkstra::Certificate::RegDRepCert(extra_drep.clone(), 500_000_000, None),
        ])
        .unwrap(),
    );
    rich_body.proposal_procedures = Some(
        dijkstra::NonEmptySet::try_from(vec![dijkstra::ProposalProcedure {
            deposit: 100_000_000,
            reward_account: extra_reward,
            gov_action: dijkstra::GovAction::ParameterChange(
                None,
                Box::new(dijkstra::ProtocolParamUpdate {
                    max_ref_script_size_per_block: Some(1_048_576),
                    peras_bootstrap_round: Some(Nullable::Some(12)),
                    ..empty_dijkstra_pparam_update()
                }),
                None,
            ),
            anchor: Anchor {
                url: "https://example.invalid/undo".to_string(),
                content_hash: Hash::from([0xE7; 32]),
            },
        }])
        .unwrap(),
    );
    rich_body.donation = Some(PositiveCoin::try_from(3_000_000).unwrap());

    let (_, rich_block) = make_dijkstra_block(
        853_610,
        decoded_fixture.number() + 2,
        subtx_point.hash(),
        vec![(rich_body, empty_dijkstra_witness(), true)],
    );

    // Position the chain tip at `dijkstra6.block`'s predecessor (past preview's
    // RUPD window at 34_560) so chain continuity and rollback stay inside epoch 0.
    let anchor_point = ChainPoint::Specific(
        fixture_slot - 5,
        fixture_prev.expect("dijkstra6.block carries a previous hash"),
    );

    let initial_utxos = seed_utxos_for_blocks(&[&fixture_block_raw, &wrapped_subtx_block]);
    let seeded_coin: u64 = 100_000_000_000 * initial_utxos.produced_utxo.len() as u64;
    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis, Some(initial_utxos), None);

    {
        let writer = domain.state().start_writer().unwrap();

        let make_account = |cred: StakeCredential, utxo_sum: u64| AccountState {
            registered_at: Some(0),
            stake: dolos_cardano::EpochValue::with_live(
                0,
                dolos_cardano::Stake {
                    utxo_sum,
                    rewards_sum: 0,
                    withdrawals_sum: 0,
                    utxo_sum_at_pointer_addresses: 0,
                },
            ),
            pool: dolos_cardano::EpochValue::new(0),
            drep: dolos_cardano::EpochValue::new(0),
            vote_delegated_at: None,
            deregistered_at: None,
            credential: cred,
            retired_pool: None,
        };

        let input_cred = StakeCredential::AddrKeyhash(Hash::from([0x32; 28]));
        writer
            .write_entity_typed(
                &dolos_cardano::AccountKey::from(&input_cred),
                &make_account(input_cred, seeded_coin),
            )
            .unwrap();

        // Seed accounts that `dijkstra6.block` delegates without registering in
        // the same block (accounts already registered on chain before this slot).
        let mut seen_regs = std::collections::HashSet::new();
        for tx in decoded_fixture.txs() {
            for cert in tx.certs() {
                if let Some(cred) = pallas_extras::cert_as_stake_registration(&cert) {
                    seen_regs.insert(cred);
                }
                if let Some(deleg) = pallas_extras::cert_as_stake_delegation(&cert) {
                    if !seen_regs.contains(&deleg.delegator) {
                        let key = dolos_cardano::AccountKey::from(&deleg.delegator);
                        writer
                            .write_entity_typed(&key, &make_account(deleg.delegator, 0))
                            .unwrap();
                    }
                }
            }
        }

        writer.set_cursor(anchor_point.clone()).unwrap();
        writer.commit().unwrap();
    }
    domain.wal().reset_to(&anchor_point).unwrap();
    *domain.write_chain() = CardanoLogic::initialize::<ToyDomain>(
        CardanoLogicConfig::default(),
        domain.state(),
        &domain.genesis(),
    )
    .unwrap();

    let before = snapshot_domain(&domain);

    // Apply fixture block (`dijkstra6.block`), wrapped `dijkstra-subtx.tx`,
    // and the rich synthetic Dijkstra block.
    domain.roll_forward(fixture_block_raw.clone()).unwrap();
    domain.roll_forward(wrapped_subtx_block.clone()).unwrap();
    domain.roll_forward(rich_block.clone()).unwrap();

    // Confirm all three blocks mutated state and archive meaningfully.
    let pools: Vec<_> = domain
        .state()
        .iter_entities_typed::<PoolState>(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(
        pools.iter().any(|(k, _)| *k == PoolKey(extra_pool)),
        "rich block pool registered"
    );
    assert!(
        pools.len() >= 2,
        "dijkstra6.block and rich block registered pools"
    );

    let accounts: Vec<_> = domain
        .state()
        .iter_entities_typed::<AccountState>(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(!accounts.is_empty(), "dijkstra6.block mutated accounts");

    let epoch_after = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert_eq!(
        epoch_after.rolling.unwrap_live().treasury_donations,
        3_000_000
    );
    assert!(
        domain
            .archive()
            .get_block_by_slot(&fixture_slot)
            .unwrap()
            .is_some(),
        "dijkstra6.block archived"
    );
    assert!(
        domain
            .archive()
            .get_block_by_slot(&853_600)
            .unwrap()
            .is_some(),
        "wrapped dijkstra-subtx.tx archived"
    );

    // Undo all three Dijkstra blocks back to the anchor and assert complete
    // restoration across state, UTxOs, archive, and WAL.
    let undone = domain.rollback(&anchor_point).unwrap();
    assert_eq!(undone, 3);
    assert_eq!(snapshot_domain(&domain), before);
}

#[test]
fn unknown_era_block_returns_typed_error_without_mutating_store() {
    for era in [
        Era::Byron,
        Era::Shelley,
        Era::Allegra,
        Era::Mary,
        Era::Alonzo,
        Era::Babbage,
        Era::Conway,
        Era::Dijkstra,
    ] {
        assert!(check_supported_era(era).is_ok(), "{era} must be supported");
    }

    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis, None, None);

    // Seed one normal block first so the store has a live cursor, archive
    // block, and WAL entry before the unknown-era block arrives.
    let (_, anchor) = make_dijkstra_block(100, 1, None, vec![]);
    domain.roll_forward(anchor).unwrap();

    let before = snapshot_domain(&domain);

    let unknown_tag_9: RawBlock = Arc::new(minicbor::to_vec(&(9u16, vec![1u8, 2, 3])).unwrap());
    let unknown_tag_256: RawBlock = Arc::new(minicbor::to_vec((256u16, 0u8)).unwrap());

    for (label, raw, expected_era) in [
        ("tag 9 via roll_forward", unknown_tag_9.clone(), "tag 9"),
        (
            "tag 256 via roll_forward",
            unknown_tag_256.clone(),
            "tag 256",
        ),
    ] {
        let err = domain.roll_forward(raw).unwrap_err();
        match &err {
            DomainError::ChainError(ChainError::UnsupportedEra { era }) => {
                assert_eq!(era, expected_era, "{label}");
            }
            other => panic!("{label}: expected UnsupportedEra({expected_era}), got {other:?}"),
        }
        let msg = err.to_string();
        assert!(msg.contains(expected_era), "{label}: {msg}");
        assert!(msg.contains("upgrade"), "{label}: {msg}");
        assert_eq!(snapshot_domain(&domain), before, "{label} mutated store");
    }

    // Batch sync and bulk import also stop with UnsupportedEra and touch nothing.
    let err = domain
        .roll_forward_batch(vec![unknown_tag_9.clone()])
        .unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::UnsupportedEra { ref era }) if era == "tag 9"
    ));
    assert_eq!(snapshot_domain(&domain), before);

    let err = domain.import_blocks(vec![unknown_tag_9]).unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::UnsupportedEra { ref era }) if era == "tag 9"
    ));
    assert_eq!(snapshot_domain(&domain), before);

    // Malformed or truncated CBOR still reports DecodingError, not UnsupportedEra.
    let mut with_trailing = minicbor::to_vec((9u16, 0u8)).unwrap();
    with_trailing.push(0x00);
    let malformed_cases: [(&str, RawBlock); 3] = [
        ("garbage bytes", Arc::new(b"not-cbor".to_vec())),
        (
            "one-element array",
            Arc::new(minicbor::to_vec((9u16,)).unwrap()),
        ),
        ("trailing bytes", Arc::new(with_trailing)),
    ];

    for (label, raw) in malformed_cases {
        let err = domain.roll_forward(raw).unwrap_err();
        assert!(
            matches!(err, DomainError::ChainError(ChainError::DecodingError(_))),
            "{label}: expected DecodingError, got {err:?}"
        );
        assert_eq!(snapshot_domain(&domain), before, "{label} mutated store");
    }

    // Check era table is still intact.
    let eras: Vec<_> = domain
        .state()
        .iter_entities_typed::<EraState>(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(!eras.is_empty());
}

#[test]
fn phase_two_invalid_dijkstra_donation_is_not_counted() {
    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis, None, None);

    let mut valid_body = empty_dijkstra_body();
    valid_body.donation = Some(PositiveCoin::try_from(5_000_000).unwrap());
    let (valid_point, valid_block) = make_dijkstra_block(
        100,
        1,
        None,
        vec![(valid_body, empty_dijkstra_witness(), true)],
    );
    domain.roll_forward(valid_block).unwrap();
    let before_invalid = snapshot_domain(&domain);

    let mut invalid_body = empty_dijkstra_body();
    invalid_body.donation = Some(PositiveCoin::try_from(13_000_000).unwrap());
    invalid_body.total_collateral = Some(250_000);
    let (_, invalid_block) = make_dijkstra_block(
        110,
        2,
        valid_point.hash(),
        vec![(invalid_body, empty_dijkstra_witness(), false)],
    );
    domain.roll_forward(invalid_block).unwrap();

    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert_eq!(epoch.rolling.unwrap_live().treasury_donations, 5_000_000);
    assert_eq!(epoch.rolling.unwrap_live().gathered_fees, 420_000);

    assert_eq!(domain.rollback(&valid_point).unwrap(), 1);
    assert_eq!(snapshot_domain(&domain), before_invalid);
}

#[test]
fn empty_certified_block_refused_on_import_commits_predecessors() {
    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);
    let reference = ToyDomain::new_with_genesis(genesis.clone(), None, None);

    // Seed with b0 (triggers Genesis drain), then buffer b1 and b2 in the same
    // OpenBatch before empty_cert so import_blocks must drain buffered work.
    let (p0, b0) = make_dijkstra_block(100, 1, None, vec![]);

    let mut body1 = empty_dijkstra_body();
    body1.donation = Some(PositiveCoin::try_from(1_000_000).unwrap());
    let (p1, b1) = make_dijkstra_block(
        110,
        2,
        p0.hash(),
        vec![(body1, empty_dijkstra_witness(), true)],
    );

    let mut body2 = empty_dijkstra_body();
    body2.donation = Some(PositiveCoin::try_from(2_000_000).unwrap());
    let (p2, b2) = make_dijkstra_block(
        120,
        3,
        p1.hash(),
        vec![(body2, empty_dijkstra_witness(), true)],
    );

    let (empty_cert_point, empty_cert) =
        make_dijkstra_block_with_raw_txs(130, 4, p2.hash(), &[], true, None);
    let (_, b4) = make_dijkstra_block(140, 5, empty_cert_point.hash(), vec![]);

    reference
        .import_blocks(vec![b0.clone(), b1.clone(), b2.clone()])
        .unwrap();

    let initial_wal_tip = domain.wal().find_tip().unwrap().map(|(point, _)| point);
    let err = domain
        .import_blocks(vec![b0, b1, b2, empty_cert.clone(), b4])
        .unwrap_err();
    let expected_hash = empty_cert_point.hash().unwrap();
    assert!(
        matches!(
            err,
            DomainError::ChainError(ChainError::CertifiedBlockWithoutTransactions { slot: 130, hash })
                if hash == expected_hash
        ),
        "expected CertifiedBlockWithoutTransactions at slot 130, got {err:?}"
    );

    let msg = err.to_string();
    assert!(msg.contains(&expected_hash.to_string()), "{msg}");
    assert!(msg.contains("130"), "{msg}");
    assert!(msg.contains("Leios certificate"), "{msg}");
    assert!(msg.contains("no transactions"), "{msg}");
    assert!(msg.contains("import"), "{msg}");
    assert!(msg.contains("Dolos snapshot"), "{msg}");

    assert_eq!(domain.state().read_cursor().unwrap(), Some(p2.clone()));
    assert!(domain.archive().get_block_by_slot(&130).unwrap().is_none());
    assert!(domain.archive().get_block_by_slot(&140).unwrap().is_none());
    assert_eq!(
        domain.wal().find_tip().unwrap().map(|(point, _)| point),
        initial_wal_tip
    );
    assert_eq!(snapshot_domain(&domain), snapshot_domain(&reference));

    // Also confirm live sync refuses empty certified blocks cleanly.
    let live = ToyDomain::new_with_genesis(genesis, None, None);
    let (lp0, lb0) = make_dijkstra_block(100, 1, None, vec![]);
    live.roll_forward(lb0).unwrap();
    let before_live = snapshot_domain(&live);

    let err = live.roll_forward(empty_cert.clone()).unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::CertifiedBlockWithoutTransactions { slot: 130, hash })
            if hash == expected_hash
    ));
    assert_eq!(snapshot_domain(&live), before_live);

    let mut lbody1 = empty_dijkstra_body();
    lbody1.donation = Some(PositiveCoin::try_from(1_500_000).unwrap());
    let (lp1, lb1) = make_dijkstra_block(
        110,
        2,
        lp0.hash(),
        vec![(lbody1, empty_dijkstra_witness(), true)],
    );
    let err = live.roll_forward_batch(vec![lb1, empty_cert]).unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::CertifiedBlockWithoutTransactions { slot: 130, hash })
            if hash == expected_hash
    ));
    assert_eq!(live.state().read_cursor().unwrap(), Some(lp1.clone()));
    assert_eq!(
        live.wal().find_tip().unwrap().map(|(point, _)| point),
        Some(lp1)
    );
    assert!(live.archive().get_block_by_slot(&130).unwrap().is_none());
}

#[test]
fn inlined_certified_block_is_accepted() {
    let genesis = Arc::new(preview_at_protocol_12());

    let (p0, b0) = make_dijkstra_block(100, 1, None, vec![]);
    let (p1, b1) = make_dijkstra_block(110, 2, p0.hash(), vec![]);
    let (p2, b2) = make_dijkstra_block(120, 3, p1.hash(), vec![]);
    let (cert_point, empty_cert) =
        make_dijkstra_block_with_raw_txs(130, 4, p2.hash(), &[], true, None);

    let raw_tx = hex::decode(include_str!("../test_data/dijkstra-subtx.tx").trim())
        .expect("decode dijkstra-subtx.tx hex");
    let inlined_bytes: RawBlock = Arc::new(
        pallas::ledger::traverse::leios::inline_transactions(&empty_cert, &[raw_tx.as_slice()])
            .expect("inline transaction into certified block"),
    );
    let initial_utxos = seed_utxos_for_blocks(&[&inlined_bytes]);
    let seeded_coin: u64 = 100_000_000_000 * initial_utxos.produced_utxo.len() as u64;
    let seed_input_account = |d: &ToyDomain| {
        let cred = StakeCredential::AddrKeyhash(Hash::from([0x32; 28]));
        let writer = d.state().start_writer().unwrap();
        writer
            .write_entity_typed(
                &dolos_cardano::AccountKey::from(&cred),
                &AccountState {
                    registered_at: Some(0),
                    stake: dolos_cardano::EpochValue::with_live(
                        0,
                        dolos_cardano::Stake {
                            utxo_sum: seeded_coin,
                            rewards_sum: 0,
                            withdrawals_sum: 0,
                            utxo_sum_at_pointer_addresses: 0,
                        },
                    ),
                    pool: dolos_cardano::EpochValue::new(0),
                    drep: dolos_cardano::EpochValue::new(0),
                    vote_delegated_at: None,
                    deregistered_at: None,
                    credential: cred,
                    retired_pool: None,
                },
            )
            .unwrap();
        writer.commit().unwrap();
    };
    let domain = ToyDomain::new_with_genesis(genesis.clone(), Some(initial_utxos.clone()), None);
    seed_input_account(&domain);

    // First import fails on the empty certifying block and stops at p2.
    let err = domain
        .import_blocks(vec![b0.clone(), b1.clone(), b2.clone(), empty_cert])
        .unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::CertifiedBlockWithoutTransactions { slot: 130, hash })
            if hash == cert_point.hash().unwrap()
    ));
    assert_eq!(domain.state().read_cursor().unwrap(), Some(p2.clone()));

    // Importing the inlined block on the same domain succeeds cleanly.
    let last_slot = domain.import_blocks(vec![inlined_bytes.clone()]).unwrap();
    assert_eq!(last_slot, 130);
    assert_eq!(
        domain.state().read_cursor().unwrap(),
        Some(cert_point.clone())
    );
    let archived = domain
        .archive()
        .get_block_by_slot(&130)
        .unwrap()
        .expect("certified block archived");
    let decoded = MultiEraBlock::decode(&archived).unwrap();
    assert!(decoded.leios_certificate().is_some());
    assert_eq!(decoded.tx_count(), 1);

    // Live sync also accepts the inlined block and rolls it back cleanly.
    let live = ToyDomain::new_with_genesis(genesis, Some(initial_utxos), None);
    seed_input_account(&live);
    live.roll_forward(b0).unwrap();
    live.roll_forward(b1).unwrap();
    live.roll_forward(b2).unwrap();
    let before = snapshot_domain(&live);

    let slot = live.roll_forward(inlined_bytes).unwrap();
    assert_eq!(slot, 130);
    let live_archived = live
        .archive()
        .get_block_by_slot(&130)
        .unwrap()
        .expect("live certified block archived");
    let live_decoded = MultiEraBlock::decode(&live_archived).unwrap();
    assert!(live_decoded.leios_certificate().is_some());
    assert_eq!(live_decoded.tx_count(), 1);

    assert_eq!(live.rollback(&p2).unwrap(), 1);
    assert_eq!(snapshot_domain(&live), before);
}

#[test]
fn store_holding_empty_certified_block_rolls_back_past_it() {
    use dolos_core::{ArchiveWriter as _, LogValue};

    let genesis = Arc::new(preview_at_protocol_12());
    let domain = ToyDomain::new_with_genesis(genesis, None, None);

    let (p1, b1) = make_dijkstra_block_with_raw_txs(100, 1, None, &[], false, None);
    domain.roll_forward(b1).unwrap();
    let before = snapshot_domain(&domain);

    let (p2, b2) = make_dijkstra_block_with_raw_txs(110, 2, p1.hash(), &[], true, None);
    let (p3, b3) = make_dijkstra_block_with_raw_txs(120, 3, p2.hash(), &[], false, None);

    // Live receive refuses the empty certifying block.
    let err = domain.roll_forward(b2.clone()).unwrap_err();
    assert!(matches!(
        err,
        DomainError::ChainError(ChainError::CertifiedBlockWithoutTransactions { slot: 110, hash })
            if hash == p2.hash().unwrap()
    ));
    assert_eq!(snapshot_domain(&domain), before);

    // Seed the empty certifying block and a follower directly into WAL,
    // archive, and cursor to simulate a store written before refusal.
    let archive_writer = domain.archive().start_writer().unwrap();
    let mut wal_entries = Vec::new();
    for (point, raw) in [(&p2, &b2), (&p3, &b3)] {
        let block = MultiEraBlock::decode(raw).unwrap();
        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &HashMap::new());
        let (_, archive_index_deltas) = builder.into_parts();

        archive_writer.apply(point, raw).unwrap();
        archive_writer.apply_index(&archive_index_deltas).unwrap();
        wal_entries.push((
            point.clone(),
            LogValue {
                block: raw.as_ref().clone(),
                delta: vec![],
                inputs: HashMap::new(),
            },
        ));
    }
    archive_writer.commit().unwrap();
    domain.wal().append_entries(&wal_entries).unwrap();
    let state_writer = domain.state().start_writer().unwrap();
    state_writer.set_cursor(p3.clone()).unwrap();
    state_writer.commit().unwrap();

    assert_eq!(domain.state().read_cursor().unwrap(), Some(p3.clone()));
    assert!(domain.archive().get_block_by_slot(&110).unwrap().is_some());
    assert!(domain.archive().get_block_by_slot(&120).unwrap().is_some());
    assert_eq!(domain.wal().find_tip().unwrap().map(|(pt, _)| pt), Some(p3));

    // Catch-up keeps decoding empty certified blocks.
    CardanoLogic::compute_catchup(&b2, &HashMap::new(), p2).unwrap();

    // Rollback walks past both the follower and the empty certifying block.
    let undone = domain.rollback(&p1).unwrap();
    assert_eq!(undone, 2);
    assert_eq!(domain.state().read_cursor().unwrap(), Some(p1.clone()));
    assert!(domain.archive().get_block_by_slot(&110).unwrap().is_none());
    assert!(domain.archive().get_block_by_slot(&120).unwrap().is_none());
    assert_eq!(domain.wal().find_tip().unwrap().map(|(pt, _)| pt), Some(p1));
    assert_eq!(snapshot_domain(&domain), before);
}
