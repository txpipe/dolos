use std::{collections::BTreeMap, sync::Arc};

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
};
use blockfrost_openapi::models::{
    account_delegation_content_inner::AccountDelegationContentInner,
    account_registration_content_inner::{AccountRegistrationContentInner, Action},
    block_content::BlockContent,
    committee_votes_inner::CommitteeVotesInner,
    drep_votes_inner::DrepVotesInner,
    proposal::Proposal,
    proposal_votes_inner::ProposalVotesInner,
    tx_content::TxContent,
    tx_content_cbor::TxContentCbor,
    tx_content_delegations_inner::TxContentDelegationsInner,
    tx_content_pool_certs_inner::TxContentPoolCertsInner,
    tx_content_pool_retires_inner::TxContentPoolRetiresInner,
    tx_content_stake_addr_inner::TxContentStakeAddrInner,
    tx_content_utxo::TxContentUtxo,
};
use dolos_cardano::{
    indexes::archive_dimensions,
    load_epoch,
    model::{
        AccountKey, AccountState, EraState, GovPurpose, ProposalAction, ProposalKey, ProposalState,
    },
    pallas_extras, EraBoundary, PParamValue,
};
use dolos_core::{
    config::MinibfConfig,
    indexes::{ArchiveIndexDelta, Tag},
    ArchiveStore as _, ArchiveWriter as _, ChainPoint, Domain as _, RawBlock, StateStore as _,
    StateWriter as _,
};
use dolos_testing::{blocks::make_dijkstra_block_with_raw_txs, toy_domain::ToyDomain};
use pallas::{
    codec::{
        minicbor,
        utils::{KeepRaw, MaybeIndefArray, Nullable},
    },
    crypto::hash::Hash,
    ledger::{
        addresses::Network,
        primitives::{
            conway::{self, Anchor, GovActionId, Vote, Voter, VotingProcedure},
            dijkstra, StakeCredential, TransactionInput,
        },
        traverse::{MultiEraBlock, MultiEraCertKind, MultiEraTx},
    },
};

use crate::{
    inputs::InputDeps,
    mapping::stake_cred_to_address,
    test_support::{get_ok, not_found_body, TestApp},
};

fn build_dijkstra_tx_block(
    slot: u64,
    block_number: u64,
    body: dijkstra::TransactionBody<'_>,
) -> (ChainPoint, RawBlock) {
    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(body),
        transaction_witness_set: KeepRaw::from(dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: None,
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: None,
        }),
        auxiliary_data: Nullable::Null,
        success: true,
    };
    let raw_tx = minicbor::to_vec(&tx).expect("encode dijkstra block tx");
    make_dijkstra_block_with_raw_txs(slot, block_number, None, &[&raw_tx], false, None)
}

fn empty_dijkstra_body() -> dijkstra::TransactionBody<'static> {
    dijkstra::TransactionBody {
        inputs: dijkstra::Set::from(vec![TransactionInput {
            transaction_id: Hash::from([0x01; 32]),
            index: 0,
        }]),
        outputs: MaybeIndefArray::Def(vec![]),
        fee: 200_000,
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

fn seed_domain_with_blocks(
    blocks: &[(ChainPoint, RawBlock)],
    extra_tx_hashes: &[Vec<u8>],
    extra_tags: &[Tag],
) -> ToyDomain {
    let genesis = Arc::new(dolos_cardano::include::preview::load());
    let domain = ToyDomain::new_with_genesis_and_config(
        genesis,
        dolos_cardano::CardanoLogicConfig::default(),
        None,
        None,
    );

    let archive = domain.archive().start_writer().expect("archive writer");
    let mut deltas = Vec::new();
    let mut last_point = None;
    for (i, (point, raw)) in blocks.iter().enumerate() {
        let block = MultiEraBlock::decode(raw).expect("decode block");
        let mut tx_hashes: Vec<Vec<u8>> = block.txs().iter().map(|tx| tx.hash().to_vec()).collect();
        let mut tags = Vec::new();
        if i == 0 {
            tx_hashes.extend(extra_tx_hashes.iter().cloned());
            tags.extend(extra_tags.iter().cloned());
        }
        archive.apply(point, raw).expect("apply block");
        deltas.push(ArchiveIndexDelta {
            slot: block.slot(),
            block_hash: block.hash().to_vec(),
            block_number: Some(block.number()),
            tx_hashes,
            tags,
        });
        last_point = Some(point.clone());
    }
    archive.apply_index(&deltas).expect("apply index");
    archive.commit().expect("commit archive");

    if let Some(point) = last_point {
        let state = domain.state().start_writer().expect("state writer");
        state.set_cursor(point).expect("set cursor");
        state.commit().expect("commit state");
    }

    domain
}

fn make_app(domain: ToyDomain) -> TestApp {
    TestApp::from_domain(
        domain,
        None,
        None,
        MinibfConfig::new("[::]:0".parse().expect("listen address")),
    )
}

#[tokio::test]
async fn serves_dijkstra6_fixture_block_txs_and_account_certs() {
    let raw = hex::decode(include_str!("../../cardano/test_data/dijkstra6.block").trim()).unwrap();
    let block = MultiEraBlock::decode(&raw).unwrap();
    let point = ChainPoint::Specific(block.slot(), block.hash());

    let mut delegated_cred = None;
    let mut reg_cred = None;
    let mut account_tags = Vec::new();
    for tx in block.txs() {
        for cert in tx.certs() {
            match cert.kind() {
                Some(MultiEraCertKind::StakeDelegation(cred, _)) => {
                    let bytes = minicbor::to_vec(cred).unwrap();
                    account_tags.push(Tag::new(archive_dimensions::ACCOUNT_CERTS, bytes));
                    if delegated_cred.is_none() {
                        delegated_cred = Some(cred.clone());
                    }
                }
                Some(MultiEraCertKind::PoolRetirement(..)) => {}
                Some(MultiEraCertKind::PoolRegistration(_)) => {}
                _ => {}
            }
        }
        for cert in tx.certs() {
            if let Some(
                MultiEraCertKind::StakeRegistration(cred)
                | MultiEraCertKind::Reg(cred, _)
                | MultiEraCertKind::StakeRegDeleg(cred, _, _)
                | MultiEraCertKind::VoteRegDeleg(cred, _, _)
                | MultiEraCertKind::StakeVoteRegDeleg(cred, _, _, _),
            ) = cert.kind()
            {
                let bytes = minicbor::to_vec(cred).unwrap();
                account_tags.push(Tag::new(archive_dimensions::ACCOUNT_CERTS, bytes));
                if reg_cred.is_none() {
                    reg_cred = Some(cred.clone());
                }
            }
        }
    }

    let domain = seed_domain_with_blocks(&[(point, Arc::new(raw.clone()))], &[], &account_tags);
    {
        let writer = domain.state().start_writer().unwrap();
        for cred in delegated_cred.iter().chain(reg_cred.iter()) {
            let key = AccountKey::from(cred);
            let mut state = AccountState::new(0, cred.clone());
            state.registered_at = Some(block.slot());
            writer.write_entity_typed(&key, &state).unwrap();
        }
        writer.commit().unwrap();
    }
    let app = make_app(domain);

    let block_model: BlockContent = get_ok(&app, &format!("/blocks/{}", block.hash())).await;
    assert_eq!(block_model.tx_count, 4);
    assert!(block_model.op_cert.is_some());
    assert!(block_model.op_cert_counter.is_some());

    let txs = block.txs();
    let mut saw_delegation = false;
    let mut saw_pool_update = false;
    let mut saw_stake = false;

    for tx in &txs {
        let tx_hash = tx.hash();
        let content: TxContent = get_ok(&app, &format!("/txs/{tx_hash}")).await;
        assert_eq!(content.hash, tx_hash.to_string());

        let cbor: TxContentCbor = get_ok(&app, &format!("/txs/{tx_hash}/cbor")).await;
        assert!(!cbor.cbor.is_empty());

        let delegations: Vec<TxContentDelegationsInner> =
            get_ok(&app, &format!("/txs/{tx_hash}/delegations")).await;
        if !delegations.is_empty() {
            saw_delegation = true;
        }
        assert_eq!(content.delegation_count as usize, delegations.len());

        let pool_updates: Vec<TxContentPoolCertsInner> =
            get_ok(&app, &format!("/txs/{tx_hash}/pool_updates")).await;
        if !pool_updates.is_empty() {
            saw_pool_update = true;
        }
        assert_eq!(content.pool_update_count as usize, pool_updates.len());

        let stakes: Vec<TxContentStakeAddrInner> =
            get_ok(&app, &format!("/txs/{tx_hash}/stakes")).await;
        if !stakes.is_empty() {
            saw_stake = true;
        }
        assert_eq!(content.stake_cert_count as usize, stakes.len());
    }

    assert!(saw_delegation, "dijkstra6.block carries StakeDelegation");
    assert!(saw_pool_update, "dijkstra6.block carries PoolRegistration");
    assert!(saw_stake, "dijkstra6.block carries stake reg/dereg");

    if let Some(cred) = delegated_cred {
        let stake_addr = stake_cred_to_address(&cred, Network::Testnet)
            .to_bech32()
            .unwrap();
        let items: Vec<AccountDelegationContentInner> =
            get_ok(&app, &format!("/accounts/{stake_addr}/delegations")).await;
        assert!(!items.is_empty());
    }

    if let Some(cred) = reg_cred {
        let stake_addr = stake_cred_to_address(&cred, Network::Testnet)
            .to_bech32()
            .unwrap();
        let items: Vec<AccountRegistrationContentInner> =
            get_ok(&app, &format!("/accounts/{stake_addr}/registrations")).await;
        assert!(!items.is_empty());
        assert!(items.iter().any(|i| i.action == Action::Registered));
    }
}

#[tokio::test]
async fn serves_dijkstra_donation_pool_retire_proposal_and_votes() {
    let pool_hash = Hash::from([0x44; 28]);
    let drep_hash = Hash::from([0x55; 28]);
    let cc_hot_hash = Hash::from([0x66; 28]);
    let proposal_tx_hash = Hash::from([0x77; 32]);
    let proposal_action_id = GovActionId {
        transaction_id: proposal_tx_hash,
        action_index: 0,
    };

    let drep_voter = Voter::DRepKey(drep_hash);
    let cc_voter = Voter::ConstitutionalCommitteeKey(cc_hot_hash);

    let update = dijkstra::ProtocolParamUpdate {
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
        max_ref_script_size_per_block: Some(1_048_576),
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
    };

    let voting: dijkstra::VotingProcedures = BTreeMap::from([
        (
            drep_voter.clone(),
            BTreeMap::from([(
                proposal_action_id.clone(),
                VotingProcedure {
                    vote: Vote::Yes,
                    anchor: None,
                },
            )]),
        ),
        (
            cc_voter.clone(),
            BTreeMap::from([(
                proposal_action_id.clone(),
                VotingProcedure {
                    vote: Vote::No,
                    anchor: None,
                },
            )]),
        ),
    ]);

    let mut body = empty_dijkstra_body();
    body.donation = Some(1_234_567u64.try_into().unwrap());
    body.certificates =
        dijkstra::NonEmptySet::from_vec(vec![dijkstra::Certificate::PoolRetirement(pool_hash, 42)]);
    body.voting_procedures = Some(voting);
    body.proposal_procedures = dijkstra::NonEmptySet::from_vec(vec![dijkstra::ProposalProcedure {
        deposit: 100_000_000,
        reward_account: stake_cred_to_address(
            &StakeCredential::AddrKeyhash(Hash::from([0x11; 28])),
            Network::Testnet,
        )
        .to_vec()
        .into(),
        gov_action: dijkstra::GovAction::ParameterChange(None, Box::new(update), None),
        anchor: Anchor {
            url: "https://example.invalid/proposal".into(),
            content_hash: Hash::from([0xaa; 32]),
        },
    }]);

    let (point, raw_block) = build_dijkstra_tx_block(100, 1, body);
    let block = MultiEraBlock::decode(&raw_block).unwrap();
    let tx_hash = block.txs()[0].hash();
    let prop_key = ProposalKey::new(tx_hash, 0);
    let action_key = ProposalKey::new(proposal_tx_hash, 0);

    let tags = vec![
        Tag::new(
            archive_dimensions::VOTER_VOTES,
            pallas_extras::voter_id_bytes(&drep_voter),
        ),
        Tag::new(
            archive_dimensions::VOTER_VOTES,
            pallas_extras::voter_id_bytes(&cc_voter),
        ),
        Tag::new(archive_dimensions::COMMITTEE_VOTES, b"committee".to_vec()),
        Tag::new(
            archive_dimensions::ACTION_VOTES,
            dolos_core::keys::encode(&action_key).to_vec(),
        ),
    ];

    let domain = seed_domain_with_blocks(&[(point, raw_block.clone())], &[], &tags);
    {
        let writer = domain.state().start_writer().unwrap();
        for key in [prop_key, action_key] {
            let state = ProposalState {
                slot: block.slot(),
                tx: key.tx,
                idx: key.idx,
                action: ProposalAction::ParamChange(Default::default()),
                max_epoch: Some(100),
                ratified_epoch: None,
                canceled_epoch: None,
                deposit: Some(100_000_000),
                reward_account: Some(StakeCredential::AddrKeyhash(Hash::from([0x11; 28]))),
                proposed_in: 0,
                parent: None,
                purpose: Some(GovPurpose::PParamUpdate),
                anchor: None,
                cc_votes: BTreeMap::new(),
                drep_votes: BTreeMap::new(),
                spo_votes: BTreeMap::new(),
            };
            writer.write_entity_typed(&key, &state).unwrap();
        }
        writer.commit().unwrap();
    }

    let app = make_app(domain);

    let content: TxContent = get_ok(&app, &format!("/txs/{tx_hash}")).await;
    assert_eq!(content.treasury_donation, "1234567");
    assert_eq!(content.pool_retire_count, 1);

    let retires: Vec<TxContentPoolRetiresInner> =
        get_ok(&app, &format!("/txs/{tx_hash}/pool_retires")).await;
    assert_eq!(retires.len(), 1);
    assert_eq!(retires[0].retiring_epoch, 42);

    let proposal: Proposal = get_ok(&app, &format!("/governance/proposals/{tx_hash}/0")).await;
    let desc = proposal
        .governance_description
        .expect("dijkstra governance description");
    assert_eq!(desc["tag"], serde_json::json!("ParameterChange"));
    assert_eq!(
        desc["contents"][1]["maxRefScriptSizePerBlock"],
        serde_json::json!(1_048_576)
    );

    let drep_id = crate::mapping::bech32_drep(&conway::DRep::Key(drep_hash)).unwrap();
    let drep_votes: Vec<DrepVotesInner> =
        get_ok(&app, &format!("/governance/dreps/{drep_id}/votes")).await;
    assert_eq!(drep_votes.len(), 1);
    assert_eq!(drep_votes[0].tx_hash, tx_hash.to_string());

    let cc_votes: Vec<CommitteeVotesInner> = get_ok(&app, "/governance/committee/votes").await;
    assert_eq!(cc_votes.len(), 1);
    assert_eq!(cc_votes[0].tx_hash, tx_hash.to_string());

    let prop_votes: Vec<ProposalVotesInner> = get_ok(
        &app,
        &format!("/governance/proposals/{proposal_tx_hash}/0/votes"),
    )
    .await;
    assert_eq!(prop_votes.len(), 2);
}

#[tokio::test]
async fn resolves_input_spending_sub_tx_output_and_returns_404_for_sub_tx_hash() {
    let raw_parent =
        hex::decode(include_str!("../../cardano/test_data/dijkstra-subtx.tx").trim()).unwrap();
    let (point1, block1_raw) =
        make_dijkstra_block_with_raw_txs(853_600, 10, None, &[&raw_parent], false, None);
    let block1 = MultiEraBlock::decode(&block1_raw).unwrap();
    let block1_txs = block1.txs();
    let sub_tx = block1_txs[0].sub_transactions()[0].clone();
    let sub_hash = sub_tx.hash();
    let expected_output = sub_tx.outputs()[0].clone();
    let expected_addr = expected_output.address().unwrap().to_string();
    let expected_coin = expected_output.value().coin().to_string();

    let mut spending_body = empty_dijkstra_body();
    spending_body.inputs = dijkstra::Set::from(vec![TransactionInput {
        transaction_id: sub_hash,
        index: 0,
    }]);
    let (point2, block2_raw) = build_dijkstra_tx_block(853_601, 11, spending_body);
    let block2 = MultiEraBlock::decode(&block2_raw).unwrap();
    let spending_tx = block2.txs()[0].clone();
    let spending_hash = spending_tx.hash();

    let domain = seed_domain_with_blocks(
        &[(point1, block1_raw.clone()), (point2, block2_raw.clone())],
        &[sub_hash.to_vec()],
        &[],
    );
    let app = make_app(domain);

    // InputDeps + InputResolver resolve the sub-transaction's output.
    let mut deps = InputDeps::default();
    let mut resolver = deps
        .prepare(&app.facade(), [&spending_tx])
        .await
        .expect("prepare deps");
    let resolved = resolver
        .resolve(&spending_tx.consumes()[0])
        .expect("resolve")
        .expect("sub-tx output found");
    assert_eq!(resolved.value().coin(), expected_output.value().coin());

    // `/txs/{spending_hash}/utxos` resolves the input from the sub-transaction.
    let utxos: TxContentUtxo = get_ok(&app, &format!("/txs/{spending_hash}/utxos")).await;
    assert_eq!(utxos.inputs.len(), 1);
    assert_eq!(utxos.inputs[0].tx_hash, sub_hash.to_string());
    assert_eq!(utxos.inputs[0].address, expected_addr);
    assert_eq!(utxos.inputs[0].amount[0].quantity, expected_coin);

    // Sub-transaction hash itself answers 404 on transaction endpoints.
    for suffix in ["", "/utxos", "/cbor"] {
        let path = format!("/txs/{sub_hash}{suffix}");
        let body = app.get_error_body(&path, StatusCode::NOT_FOUND).await;
        assert_eq!(body, not_found_body(), "{path}");
    }
}

fn set_protocol_12(app: &TestApp) {
    let mut epoch = load_epoch::<dolos_testing::faults::FaultyToyDomain>(app.facade().state())
        .expect("load epoch");
    let updated = epoch
        .pparams
        .unwrap_live()
        .clone()
        .with(PParamValue::ProtocolVersion((12, 0)))
        .with(PParamValue::MaxRefScriptSizePerBlock(1_048_576));
    epoch.pparams.replace(updated, epoch.number);

    let writer = app.facade().state().start_writer().unwrap();
    writer.write_entity_typed(&(), &epoch).unwrap();
    writer
        .write_entity_typed(
            &12u16.into(),
            &EraState {
                start: EraBoundary {
                    epoch: epoch.number,
                    slot: 0,
                    timestamp: 0,
                },
                end: None,
                epoch_length: 86_400,
                slot_length: 1,
                protocol: 12,
            },
        )
        .unwrap();
    writer.commit().unwrap();
}

#[tokio::test]
async fn submit_accepts_conway_tx_and_rejects_dijkstra_tx_under_protocol_12() {
    let app = TestApp::new();
    set_protocol_12(&app);

    let conway_tx = app.vectors().tx_cbor.clone();
    let req = Request::post("/tx/submit")
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(Body::from(conway_tx))
        .unwrap();
    let (status, _, body) = app.respond(req).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "conway tx rejected under pv12: {}",
        String::from_utf8_lossy(&body)
    );

    let dijkstra_tx =
        hex::decode(include_str!("../../cardano/test_data/dijkstra-subtx.tx").trim()).unwrap();
    assert_eq!(
        MultiEraTx::decode(&dijkstra_tx).unwrap().era(),
        pallas::ledger::traverse::Era::Dijkstra
    );
    let req = Request::post("/tx/submit")
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(Body::from(dijkstra_tx))
        .unwrap();
    let (status, _, body) = app.respond(req).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let message = json["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("not supported yet"),
        "unexpected message: {message}"
    );
}

#[tokio::test]
async fn submit_accepts_conway_tx_spending_dijkstra_outputs_under_protocol_12() {
    use dolos_core::{EraCbor, TxoRef, UtxoValue};
    use pallas::ledger::traverse::{Era, MultiEraOutput};

    let app = TestApp::new();
    set_protocol_12(&app);

    let conway_tx = app.vectors().tx_cbor.clone();
    let decoded = MultiEraTx::decode(&conway_tx).unwrap();
    let refs: Vec<TxoRef> = decoded.requires().iter().map(TxoRef::from).collect();
    assert!(!refs.is_empty());

    let writer = app.facade().state().start_writer().unwrap();
    let existing = app.facade().state().get_utxos(refs).unwrap();
    assert!(!existing.is_empty());
    let mut delta = dolos_core::UtxoSetDelta::default();
    for (txoref, utxo) in existing {
        let dijkstra_out = EraCbor(u16::from(Era::Dijkstra), utxo.cbor().to_vec());
        assert!(matches!(
            MultiEraOutput::try_from(&dijkstra_out).expect("decodes as dijkstra output"),
            MultiEraOutput::Dijkstra(_)
        ));
        let mut updated = (*utxo).clone();
        updated.output = dijkstra_out;
        let encoded = updated.encode_cbor();
        delta
            .produced_utxo
            .insert(txoref, Arc::new(UtxoValue::decode_cbor(&encoded).unwrap()));
    }
    writer.apply_utxoset(&delta).unwrap();
    writer.commit().unwrap();

    let req = Request::post("/tx/submit")
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(Body::from(conway_tx))
        .unwrap();
    let (status, _, body) = app.respond(req).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "conway tx spending dijkstra outputs rejected: {}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn submit_rejects_conway_tx_with_script_locked_dijkstra_collateral() {
    use dolos_core::{EraCbor, TxoRef, UtxoValue};
    use pallas::ledger::traverse::{Era, MultiEraOutput};

    let app = TestApp::new();
    set_protocol_12(&app);

    let base_tx = app.vectors().tx_cbor.clone();
    let mut conway_tx: conway::Tx<'_> = minicbor::decode(&base_tx).unwrap();
    let collateral_ref = TxoRef(Hash::from([0x99; 32]), 0);
    let mut script_addr = vec![0x70];
    script_addr.extend_from_slice(&[0xbb; 28]);
    let script_out = dijkstra::TransactionOutput::PostAlonzo(KeepRaw::from(
        dijkstra::PostAlonzoTransactionOutput {
            address: script_addr.into(),
            value: dijkstra::Value::Coin(5_000_000),
            datum_option: None,
            script_ref: None,
        },
    ));
    let eracbor = EraCbor(
        u16::from(Era::Dijkstra),
        minicbor::to_vec(&script_out).unwrap(),
    );
    assert!(matches!(
        MultiEraOutput::try_from(&eracbor).unwrap(),
        MultiEraOutput::Dijkstra(_)
    ));

    let writer = app.facade().state().start_writer().unwrap();
    let mut delta = dolos_core::UtxoSetDelta::default();
    delta.produced_utxo.insert(
        collateral_ref.clone(),
        Arc::new(UtxoValue::new(eracbor, None)),
    );
    writer.apply_utxoset(&delta).unwrap();
    writer.commit().unwrap();

    let mut body = conway_tx.transaction_body.unwrap();
    body.collateral = conway::NonEmptySet::from_vec(vec![TransactionInput {
        transaction_id: collateral_ref.0,
        index: collateral_ref.1.into(),
    }]);
    body.fee = 2_000_000;
    conway_tx.transaction_body = KeepRaw::from(body);
    let mut wits = conway_tx.transaction_witness_set.unwrap();
    wits.plutus_v3_script =
        conway::NonEmptySet::from_vec(vec![pallas::ledger::primitives::PlutusScript::<3>(
            vec![0x01].into(),
        )]);
    conway_tx.transaction_witness_set = KeepRaw::from(wits);

    let encoded = minicbor::to_vec(&conway_tx).unwrap();
    let req = Request::post("/tx/submit")
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(Body::from(encoded))
        .unwrap();
    let (status, _, body) = app.respond(req).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let message = json["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("the collateral input is not VKey locked"),
        "unexpected message: {message}"
    );
}

#[tokio::test]
async fn submit_rejects_conway_tx_referencing_dijkstra_plutus_v4_script_ref() {
    use dolos_core::{EraCbor, TxoRef, UtxoValue};
    use pallas::{
        codec::utils::CborWrap,
        ledger::traverse::{Era, MultiEraOutput},
    };

    let app = TestApp::new();
    set_protocol_12(&app);

    let base_tx = app.vectors().tx_cbor.clone();
    let mut conway_tx: conway::Tx<'_> = minicbor::decode(&base_tx).unwrap();
    let ref_input = TxoRef(Hash::from([0x88; 32]), 0);
    let mut addr = vec![0x60];
    addr.extend_from_slice(&[0xcc; 28]);
    let v4_out = dijkstra::TransactionOutput::PostAlonzo(KeepRaw::from(
        dijkstra::PostAlonzoTransactionOutput {
            address: addr.into(),
            value: dijkstra::Value::Coin(3_000_000),
            datum_option: None,
            script_ref: Some(CborWrap(dijkstra::ScriptRef::PlutusV4Script(
                pallas::ledger::primitives::PlutusScript::<4>(vec![0x04, 0x05].into()),
            ))),
        },
    ));
    let eracbor = EraCbor(u16::from(Era::Dijkstra), minicbor::to_vec(&v4_out).unwrap());
    assert!(matches!(
        MultiEraOutput::try_from(&eracbor).unwrap(),
        MultiEraOutput::Dijkstra(_)
    ));

    let writer = app.facade().state().start_writer().unwrap();
    let mut delta = dolos_core::UtxoSetDelta::default();
    delta
        .produced_utxo
        .insert(ref_input.clone(), Arc::new(UtxoValue::new(eracbor, None)));
    writer.apply_utxoset(&delta).unwrap();
    writer.commit().unwrap();

    let mut body = conway_tx.transaction_body.unwrap();
    body.reference_inputs = conway::NonEmptySet::from_vec(vec![TransactionInput {
        transaction_id: ref_input.0,
        index: ref_input.1.into(),
    }]);
    conway_tx.transaction_body = KeepRaw::from(body);

    let encoded = minicbor::to_vec(&conway_tx).unwrap();
    let req = Request::post("/tx/submit")
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(Body::from(encoded))
        .unwrap();
    let (status, _, body) = app.respond(req).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let message = json["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("Dijkstra") && message.contains("not supported yet"),
        "unexpected message: {message}"
    );
}
