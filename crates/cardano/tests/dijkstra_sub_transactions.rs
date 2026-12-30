//! Dijkstra sub-transactions and direct deposits across UTxOs, state,
//! archive indexes, stats, and undo.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use dolos_cardano::{
    indexes::{
        archive_dimensions, entities, AsyncCardanoQueryExt as _, CardanoIndexDeltaBuilder,
        CardanoStateIndexExt as _, SlotOrder,
    },
    model::{
        AccountAddressEpochs, AccountAddressSet, AccountKey, AccountState, AddressKey,
        AddressStats, AssetKey, AssetMintChunk, AssetMintSet, DRepKey, DRepObservationState,
        DRepState, DatumKey, DatumState, EpochValue, FirstMintChunk, FirstMintSet,
        MetadataLabelState, PolicyFirstMintChunk, PolicyKey, Stake,
    },
    owned::OwnedMultiEraOutput,
    pallas_extras::{block_ledger_txs, is_sub_tx},
    periods::{
        self, account_addresses, asset_mints, assets, first_mints, stats::sum_block_txs,
        ChunkRow as _, GroupKey,
    },
    utxoset::resolve_utxos,
};
use dolos_core::{
    sync::SyncExt as _, ArchiveStore as _, ArchiveWriter as _, AsyncQueryFacade, ChainPoint,
    Domain as _, EraCbor, Genesis, RangeOf, RawBlock, StateStore as _, StateWriter as _, TagOrder,
    TagStart, TxoRef, UtxoPosition, UtxoSetDelta, UtxoValue,
};
use dolos_testing::{
    blocks::{make_conway_block_with_txs_at, make_dijkstra_block_with_raw_txs},
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::ToyDomain,
};
use pallas::{
    codec::{
        minicbor,
        utils::{Bytes, KeepRaw, MaybeIndefArray, NonZeroInt, Nullable, PositiveCoin},
    },
    crypto::hash::Hash,
    ledger::{
        addresses::{
            Address, Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
            StakeAddress, StakePayload,
        },
        primitives::{
            alonzo, babbage, conway, dijkstra, BigInt, PlutusData, StakeCredential,
            TransactionInput,
        },
        traverse::{Era, MultiEraBlock, MultiEraOutput, OriginalHash as _},
    },
};

fn preview_dijkstra_genesis() -> Arc<Genesis> {
    let mut genesis = dolos_cardano::include::preview::load();
    genesis.force_protocol = Some(12);
    Arc::new(genesis)
}

fn shelley_addr(pay: u8, stake: u8) -> Address {
    Address::Shelley(ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::Key([pay; 28].into()),
        ShelleyDelegationPart::Key([stake; 28].into()),
    ))
}

fn reward_account_bytes(stake: u8) -> Bytes {
    StakeAddress::new(Network::Testnet, StakePayload::Stake([stake; 28].into()))
        .to_vec()
        .into()
}

fn stake_cred(stake: u8) -> StakeCredential {
    StakeCredential::AddrKeyhash([stake; 28].into())
}

fn post_alonzo_output(
    addr: &Address,
    coin: u64,
    datum: Option<conway::DatumOption<'static>>,
) -> dijkstra::TransactionOutput<'static> {
    dijkstra::TransactionOutput::PostAlonzo(KeepRaw::from(
        babbage::GenPostAlonzoTransactionOutput {
            address: addr.to_vec().into(),
            value: conway::Value::Coin(coin),
            datum_option: datum.map(KeepRaw::from),
            script_ref: None,
        },
    ))
}

fn empty_witness_set() -> dijkstra::WitnessSet<'static> {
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

fn empty_tx_body(fee: u64) -> dijkstra::TransactionBody<'static> {
    dijkstra::TransactionBody {
        inputs: dijkstra::Set::from(vec![]),
        outputs: MaybeIndefArray::Def(vec![]),
        fee,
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

fn empty_sub_tx_body() -> dijkstra::SubTransactionBody<'static> {
    dijkstra::SubTransactionBody {
        inputs: dijkstra::Set::from(vec![]),
        outputs: MaybeIndefArray::Def(vec![]),
        ttl: None,
        certificates: None,
        withdrawals: None,
        auxiliary_data_hash: None,
        validity_interval_start: None,
        mint: None,
        script_data_hash: None,
        guards: None,
        network_id: None,
        reference_inputs: None,
        voting_procedures: None,
        proposal_procedures: None,
        treasury_value: None,
        donation: None,
        required_top_level_guards: None,
        direct_deposits: None,
        account_balance_intervals: None,
    }
}

fn tx_input(hash: Hash<32>, index: u64) -> TransactionInput {
    TransactionInput {
        transaction_id: hash,
        index,
    }
}

fn dijkstra_block(
    slot: u64,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    txs: Vec<dijkstra::BlockTransaction<'static>>,
) -> (ChainPoint, RawBlock) {
    let encoded: Vec<Vec<u8>> = txs
        .iter()
        .map(|tx| minicbor::to_vec(tx).expect("encode dijkstra tx"))
        .collect();
    let refs: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
    make_dijkstra_block_with_raw_txs(slot, block_number, prev_hash, &refs, false, None)
}

fn seed_utxo(domain: &ToyDomain, txo: TxoRef, addr: &Address, coin: u64) {
    let output = post_alonzo_output(addr, coin, None);
    let raw = minicbor::to_vec(&output).unwrap();
    let value = Arc::new(UtxoValue::new(EraCbor(Era::Dijkstra.into(), raw), None));

    let mut delta = UtxoSetDelta::default();
    delta.produced_utxo.insert(txo, value);

    let mut index = CardanoIndexDeltaBuilder::new();
    index.add_utxo_tags_from_delta(&delta);
    let (utxo_tags, _) = index.into_parts();

    let writer = domain.state().start_writer().unwrap();
    writer.apply_utxoset(&delta).unwrap();
    writer.apply_utxo_tags(&utxo_tags).unwrap();
    writer.commit().unwrap();
}

fn seed_account(domain: &ToyDomain, stake: u8, utxo_sum: u64, rewards_sum: u64) {
    let cred = stake_cred(stake);
    let account = AccountState {
        registered_at: Some(0),
        stake: EpochValue::with_live(
            0,
            Stake {
                utxo_sum,
                rewards_sum,
                withdrawals_sum: 0,
                utxo_sum_at_pointer_addresses: 0,
            },
        ),
        pool: EpochValue::new(0),
        drep: EpochValue::new(0),
        vote_delegated_at: None,
        deregistered_at: None,
        credential: cred.clone(),
        retired_pool: None,
    };

    let writer = domain.state().start_writer().unwrap();
    writer
        .write_entity_typed(&AccountKey::from(&cred), &account)
        .unwrap();
    writer.commit().unwrap();
}

fn read_account(domain: &ToyDomain, stake: u8) -> Option<AccountState> {
    domain
        .state()
        .read_entity_typed::<AccountState>(&AccountKey::from(&stake_cred(stake)))
        .unwrap()
}

fn read_epoch_rolling(domain: &ToyDomain) -> dolos_cardano::RollingStats {
    dolos_cardano::load_epoch::<ToyDomain>(domain.state())
        .unwrap()
        .rolling
        .unwrap_live()
        .clone()
}

fn utxo_snapshot(domain: &ToyDomain) -> Vec<(TxoRef, UtxoValue)> {
    domain
        .state()
        .iter_utxos()
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn hash_of(point: &ChainPoint) -> Option<Hash<32>> {
    match point {
        ChainPoint::Specific(_, hash) => Some(*hash),
        ChainPoint::Origin | ChainPoint::Slot(_) => None,
    }
}

/// Apply a block whose sub-transaction creates an output, spend that output in
/// a following block, then undo both blocks.
#[test]
fn sub_tx_output_created_spent_in_next_block_and_undone() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let addr_seed_sub = shelley_addr(0x01, 0x11);
    let addr_seed_parent = shelley_addr(0x02, 0x12);
    let addr_sub_out = shelley_addr(0x03, 0x13);
    let addr_parent_out = shelley_addr(0x04, 0x14);
    let addr_final = shelley_addr(0x05, 0x15);

    let seed_sub_ref = TxoRef([0xa1; 32].into(), 0);
    let seed_parent_ref = TxoRef([0xa2; 32].into(), 0);
    seed_utxo(&domain, seed_sub_ref.clone(), &addr_seed_sub, 5_000_000);
    seed_utxo(
        &domain,
        seed_parent_ref.clone(),
        &addr_seed_parent,
        4_000_000,
    );
    seed_account(&domain, 0x11, 5_000_000, 0);
    seed_account(&domain, 0x12, 4_000_000, 0);

    // Block 0: empty anchor so rollback can return cleanly to the pre-block-1
    // state.
    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();
    let utxos_after_0 = utxo_snapshot(&domain);
    let rolling_after_0 = read_epoch_rolling(&domain);

    // Block 1: sub-tx spends seed_sub_ref -> produces output at addr_sub_out;
    // parent spends seed_parent_ref -> produces output at addr_parent_out.
    let sub1 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(seed_sub_ref.0, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_sub_out, 5_000_000, None)]),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx1 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(seed_parent_ref.0, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(
                &addr_parent_out,
                3_800_000,
                None,
            )]),
            fee: 200_000,
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub1]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx1]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let ledger_txs_1: Vec<_> = block_ledger_txs(&block1).collect();
    assert_eq!(ledger_txs_1.len(), 2);
    assert_eq!(ledger_txs_1[0].0, 0);
    assert!(is_sub_tx(&ledger_txs_1[0].1));
    assert_eq!(ledger_txs_1[1].0, 0);
    assert!(!is_sub_tx(&ledger_txs_1[1].1));
    let sub1_hash = ledger_txs_1[0].1.hash();
    let parent1_hash = ledger_txs_1[1].1.hash();
    let sub1_out_ref = TxoRef(sub1_hash, 0);
    let parent1_out_ref = TxoRef(parent1_hash, 0);

    domain.roll_forward(raw1.clone()).unwrap();

    // After Block 1: sub-tx output exists with parent's tx_index (0), tags match,
    // sub-tx hash resolves to Block 1's slot, epoch tx_count stays top-level (1).
    let live_after_1 = domain
        .state()
        .get_utxos(vec![sub1_out_ref.clone(), parent1_out_ref.clone()])
        .unwrap();
    assert_eq!(
        live_after_1
            .get(&sub1_out_ref)
            .expect("sub-tx output live")
            .position(),
        Some(UtxoPosition::of_tx(10, 0))
    );
    assert_eq!(
        live_after_1
            .get(&parent1_out_ref)
            .expect("parent output live")
            .position(),
        Some(UtxoPosition::of_tx(10, 0))
    );
    assert!(domain
        .state()
        .utxos_by_address(&addr_sub_out.to_vec())
        .unwrap()
        .contains(&sub1_out_ref));
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub1_hash.as_slice())
            .unwrap(),
        Some(10)
    );
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(parent1_hash.as_slice())
            .unwrap(),
        Some(10)
    );
    assert_eq!(read_epoch_rolling(&domain).tx_count, 1);
    assert_eq!(
        read_account(&domain, 0x13)
            .unwrap()
            .stake
            .unwrap_live()
            .utxo_sum,
        5_000_000
    );

    let utxos_after_1 = utxo_snapshot(&domain);
    let rolling_after_1 = read_epoch_rolling(&domain);

    // Block 2: spends the sub-tx's output from Block 1.
    let tx2 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(sub1_hash, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_final, 4_800_000, None)]),
            fee: 200_000,
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (_point2, raw2) = dijkstra_block(20, 3, hash_of(&point1), vec![tx2]);
    let block2 = MultiEraBlock::decode(&raw2).unwrap();
    let tx2_hash = block2.txs()[0].hash();
    let tx2_out_ref = TxoRef(tx2_hash, 0);

    domain.roll_forward(raw2).unwrap();

    // After Block 2: sub-tx output is spent, new output is live, and resolving
    // the spent sub-tx output recovers it from Block 1 in the archive.
    assert!(domain
        .state()
        .get_utxos(vec![sub1_out_ref.clone()])
        .unwrap()
        .is_empty());
    assert!(domain
        .state()
        .utxos_by_address(&addr_sub_out.to_vec())
        .unwrap()
        .is_empty());
    assert!(domain
        .state()
        .get_utxos(vec![tx2_out_ref.clone()])
        .unwrap()
        .contains_key(&tx2_out_ref));

    let resolved = resolve_utxos(&domain, std::slice::from_ref(&sub1_out_ref)).unwrap();
    assert!(
        resolved.contains_key(&sub1_out_ref),
        "spent sub-tx output must resolve via slot_by_tx_hash and archive block"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let query = AsyncQueryFacade::new(domain.clone());
    let spent_by_sub1 = rt
        .block_on(query.tx_by_spent_txo(&Vec::<u8>::from(seed_sub_ref.clone())))
        .unwrap();
    assert_eq!(spent_by_sub1, Some(sub1_hash));
    let spent_by_tx2 = rt
        .block_on(query.tx_by_spent_txo(&Vec::<u8>::from(sub1_out_ref.clone())))
        .unwrap();
    assert_eq!(spent_by_tx2, Some(tx2_hash));

    // Undo Block 2 -> state and tags return to Block 1.
    domain.rollback(&point1).unwrap();
    assert_eq!(utxo_snapshot(&domain), utxos_after_1);
    assert_eq!(read_epoch_rolling(&domain), rolling_after_1);
    assert!(domain
        .state()
        .utxos_by_address(&addr_sub_out.to_vec())
        .unwrap()
        .contains(&sub1_out_ref));
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(tx2_hash.as_slice())
            .unwrap(),
        None
    );

    // Undo Block 1 -> state, tags, and archive tx-hash index return to Block 0.
    domain.rollback(&point0).unwrap();
    assert_eq!(utxo_snapshot(&domain), utxos_after_0);
    assert_eq!(read_epoch_rolling(&domain), rolling_after_0);
    assert!(domain
        .state()
        .utxos_by_address(&addr_sub_out.to_vec())
        .unwrap()
        .is_empty());
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub1_hash.as_slice())
            .unwrap(),
        None
    );
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(parent1_hash.as_slice())
            .unwrap(),
        None
    );
}

/// An output created by a sub-transaction and spent by its parent in the same
/// block leaves no live UTxO and no live-UTxO tag, both after apply and after
/// undo; stats count the top-level transaction once across sub-tx and parent.
#[test]
fn sub_tx_output_spent_by_parent_in_same_block_leaves_no_utxo() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let addr_seed = shelley_addr(0x21, 0x31);
    let addr_temp = shelley_addr(0x22, 0x32);
    let addr_final = shelley_addr(0x23, 0x33);

    let seed_ref = TxoRef([0xb1; 32].into(), 0);
    seed_utxo(&domain, seed_ref.clone(), &addr_seed, 6_000_000);
    seed_account(&domain, 0x31, 6_000_000, 0);

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();
    let utxos_after_0 = utxo_snapshot(&domain);

    let sub = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(seed_ref.0, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_temp, 6_000_000, None)]),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };

    // Determine the sub-tx hash by encoding a temporary wrapper block or hashing
    // the sub-tx body directly via Pallas's decode path.
    let sub_cbor = minicbor::to_vec(&sub).unwrap();
    let decoded_sub: dijkstra::SubTransaction<'_> = minicbor::decode(&sub_cbor).unwrap();
    let sub_hash = decoded_sub.sub_transaction_body.original_hash();

    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(sub_hash, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_final, 5_800_000, None)]),
            fee: 200_000,
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let parent_hash = block1.txs()[0].hash();
    let sub_out_ref = TxoRef(sub_hash, 0);
    let parent_out_ref = TxoRef(parent_hash, 0);

    domain.roll_forward(raw1.clone()).unwrap();

    // The ephemeral sub-tx output must not be live or tagged.
    assert!(domain
        .state()
        .get_utxos(vec![sub_out_ref.clone()])
        .unwrap()
        .is_empty());
    assert!(domain
        .state()
        .utxos_by_address(&addr_temp.to_vec())
        .unwrap()
        .is_empty());
    assert!(domain
        .state()
        .utxos_by_tag_page(
            dolos_cardano::indexes::utxo_dimensions::ADDRESS,
            &addr_temp.to_vec(),
            TagOrder::Asc,
            TagStart::Skip(0),
            10,
        )
        .unwrap()
        .is_empty());

    // Parent output is live and tagged; ephemeral account's utxo_sum nets to 0.
    assert!(domain
        .state()
        .get_utxos(vec![parent_out_ref.clone()])
        .unwrap()
        .contains_key(&parent_out_ref));
    assert_eq!(
        read_account(&domain, 0x32)
            .unwrap()
            .stake
            .unwrap_live()
            .utxo_sum,
        0
    );

    // The sub-tx hash is still indexed in the archive so the ephemeral output
    // can be resolved from history.
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub_hash.as_slice())
            .unwrap(),
        Some(10)
    );
    let resolved = resolve_utxos(&domain, std::slice::from_ref(&sub_out_ref)).unwrap();
    assert!(resolved.contains_key(&sub_out_ref));

    // StatsVisitor and sum_block_txs both count addr_temp as 1 transaction
    // (received in sub-tx, sent in parent) with both flows recorded.
    let staged_temp = domain
        .state()
        .read_entity_typed::<AddressStats>(&(0, AddressKey::of(&addr_temp)))
        .unwrap()
        .expect("staged stats for addr_temp");
    assert_eq!(staged_temp.tx_count, 1);

    let mut folded = AddressStats::default();
    let seed_value = Arc::new(UtxoValue::new(
        EraCbor(
            Era::Dijkstra.into(),
            minicbor::to_vec(post_alonzo_output(&addr_seed, 6_000_000, None)).unwrap(),
        ),
        None,
    ));
    let sub_value = Arc::new(UtxoValue::new(
        EraCbor(
            Era::Dijkstra.into(),
            minicbor::to_vec(post_alonzo_output(&addr_temp, 6_000_000, None)).unwrap(),
        ),
        None,
    ));
    let lookup: HashMap<TxoRef, OwnedMultiEraOutput> = HashMap::from([
        (seed_ref, OwnedMultiEraOutput::decode(seed_value).unwrap()),
        (sub_out_ref, OwnedMultiEraOutput::decode(sub_value).unwrap()),
    ]);
    sum_block_txs(
        &mut folded,
        &block1,
        |input: &pallas::ledger::traverse::MultiEraInput,
         visit: &mut dyn FnMut(&MultiEraOutput) -> Result<(), dolos_core::ChainError>| {
            let output = lookup.get(&TxoRef::from(input)).unwrap();
            output.with_dependent(|_, out| visit(out))
        },
        |address| address == &addr_temp,
    )
    .unwrap();
    assert_eq!(folded, staged_temp);

    // Undo Block 1 -> ephemeral output stays absent from state and tags.
    domain.rollback(&point0).unwrap();
    assert_eq!(utxo_snapshot(&domain), utxos_after_0);
    assert!(domain
        .state()
        .utxos_by_address(&addr_temp.to_vec())
        .unwrap()
        .is_empty());
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub_hash.as_slice())
            .unwrap(),
        None
    );
}

/// Valid sub-transaction carrying a withdrawal, certificate, mint, direct
/// deposit, treasury donation, metadata, and parent-witnessed datum, paired
/// with parent withdrawal and direct deposit, plus full undo.
#[test]
fn sub_tx_withdrawal_certificate_mint_direct_deposit_and_undo() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let addr_in = shelley_addr(0x41, 0x51);
    let addr_out = shelley_addr(0x42, 0x52);
    let seed_ref = TxoRef([0xc1; 32].into(), 0);
    seed_utxo(&domain, seed_ref.clone(), &addr_in, 10_000_000);
    seed_account(&domain, 0x51, 10_000_000, 1_000_000);
    seed_account(&domain, 0x52, 0, 0);

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();
    let rolling_after_0 = read_epoch_rolling(&domain);

    let policy: Hash<28> = [0x77; 28].into();
    let asset_name = b"SUB".to_vec();
    let asset_key = AssetKey::of_parts(policy.as_slice(), &asset_name);

    let datum = PlutusData::BigInt(BigInt::Int(42.into()));
    let datum_cbor = minicbor::to_vec(&datum).unwrap();
    let datum_decoded: KeepRaw<'_, PlutusData> = minicbor::decode(&datum_cbor).unwrap();
    let datum_hash = datum_decoded.original_hash();

    let sub_meta = dijkstra::AuxiliaryData::Shelley(BTreeMap::from([(
        674u64,
        alonzo::Metadatum::Text("sub".to_string()),
    )]));
    let parent_meta = dijkstra::AuxiliaryData::Shelley(BTreeMap::from([
        (674u64, alonzo::Metadatum::Text("parent".to_string())),
        (721u64, alonzo::Metadatum::Text("parent-nft".to_string())),
    ]));

    let sub = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(seed_ref.0, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(
                &addr_out,
                8_900_000,
                Some(conway::DatumOption::Hash(datum_hash)),
            )]),
            certificates: Some(
                dijkstra::NonEmptySet::try_from(vec![dijkstra::Certificate::Reg(
                    stake_cred(0x53),
                    2_000_000,
                )])
                .unwrap(),
            ),
            withdrawals: Some(BTreeMap::from([(reward_account_bytes(0x51), 400_000)])),
            mint: Some(BTreeMap::from([(
                policy,
                BTreeMap::from([(
                    Bytes::from(asset_name.clone()),
                    NonZeroInt::try_from(42).unwrap(),
                )]),
            )])),
            donation: Some(PositiveCoin::try_from(100_000).unwrap()),
            direct_deposits: Some(BTreeMap::from([
                (reward_account_bytes(0x51), 250_000),
                (reward_account_bytes(0x52), 750_000),
            ])),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Some(KeepRaw::from(sub_meta)),
    };

    let parent_witness = dijkstra::WitnessSet {
        plutus_data: Some(KeepRaw::from(
            dijkstra::NonEmptySet::try_from(vec![KeepRaw::from(datum)]).unwrap(),
        )),
        ..empty_witness_set()
    };

    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            fee: 200_000,
            withdrawals: Some(BTreeMap::from([(reward_account_bytes(0x52), 500_000)])),
            direct_deposits: Some(BTreeMap::from([(reward_account_bytes(0x52), 150_000)])),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(parent_witness),
        auxiliary_data: Nullable::Some(KeepRaw::from(parent_meta)),
        success: true,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let ledger_txs: Vec<_> = block_ledger_txs(&block1).collect();
    let sub_hash = ledger_txs[0].1.hash();
    assert_eq!(ledger_txs[0].1.certs().len(), 1);

    domain.roll_forward(raw1.clone()).unwrap();

    // Accounts: sub-tx withdrawal + direct deposit on 0x51; sub-tx direct deposit
    // + parent withdrawal + parent direct deposit on 0x52.
    let acct51 = read_account(&domain, 0x51).unwrap();
    assert_eq!(acct51.stake.unwrap_live().withdrawals_sum, 400_000);
    assert_eq!(acct51.stake.unwrap_live().rewards_sum, 1_250_000);
    assert_eq!(acct51.stake.unwrap_live().withdrawable(), 850_000);

    let acct52 = read_account(&domain, 0x52).unwrap();
    assert_eq!(acct52.stake.unwrap_live().rewards_sum, 900_000);
    assert_eq!(acct52.stake.unwrap_live().withdrawals_sum, 500_000);
    assert_eq!(acct52.stake.unwrap_live().withdrawable(), 400_000);

    // Sub-tx mint staged in first-mints and asset-mints.
    let first_mint = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_key,
        })
        .unwrap()
        .expect("first mint staged");
    assert_eq!(first_mint.slot, 10);
    assert_eq!(first_mint.tx_index, 0);

    let mint_rows: Vec<_> = domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(mint_rows.len(), 1);
    assert_eq!(mint_rows[0].1.tx_hash, sub_hash);
    assert_eq!(mint_rows[0].1.amount, 42);

    // Parent-witnessed datum resolved for sub-tx output.
    let datum_state = domain
        .state()
        .read_entity_typed::<DatumState>(&DatumKey(datum_hash))
        .unwrap()
        .expect("datum refcounted");
    assert_eq!(datum_state.refcount, 1);
    assert_eq!(datum_state.bytes, datum_cbor);

    // Metadata labels counted once per top-level tx even when shared with sub-tx.
    assert_eq!(
        domain
            .state()
            .read_entity_typed::<MetadataLabelState>(&674)
            .unwrap()
            .unwrap()
            .tx_count,
        1
    );
    assert_eq!(
        domain
            .state()
            .read_entity_typed::<MetadataLabelState>(&721)
            .unwrap()
            .unwrap()
            .tx_count,
        1
    );

    // Epoch rolling stats: top-level tx_count == 1, withdrawals + donations summed.
    let rolling = read_epoch_rolling(&domain);
    assert_eq!(rolling.tx_count, 1);
    assert_eq!(rolling.withdrawals, 900_000);
    assert_eq!(rolling.treasury_donations, 100_000);

    // Archive indexes carry sub-tx hash and withdrawal tags.
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub_hash.as_slice())
            .unwrap(),
        Some(10)
    );
    let withdrawal_slots: Vec<u64> = domain
        .archive()
        .slots_by_tag(
            archive_dimensions::ACCOUNT_WITHDRAWALS,
            reward_account_bytes(0x51).as_slice(),
            0,
            100,
        )
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(withdrawal_slots, vec![10]);

    // Rollback to Block 0 undoes direct deposits, withdrawals, mints, datums,
    // labels, stats.
    domain.rollback(&point0).unwrap();

    let acct51 = read_account(&domain, 0x51).unwrap();
    assert_eq!(acct51.stake.unwrap_live().rewards_sum, 1_000_000);
    assert_eq!(acct51.stake.unwrap_live().withdrawals_sum, 0);

    let acct52 = read_account(&domain, 0x52).unwrap();
    assert_eq!(acct52.stake.unwrap_live().rewards_sum, 0);
    assert_eq!(acct52.stake.unwrap_live().withdrawals_sum, 0);

    assert!(domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_key,
        })
        .unwrap()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .read_entity_typed::<DatumState>(&DatumKey(datum_hash))
        .unwrap()
        .is_none());
    assert!(domain
        .state()
        .read_entity_typed::<MetadataLabelState>(&674)
        .unwrap()
        .is_none());
    assert_eq!(read_epoch_rolling(&domain), rolling_after_0);
}

/// When a top-level Dijkstra transaction fails phase-2 validation (`success =
/// false`), its sub-transactions change nothing in UTxOs, accounts, assets,
/// metadata labels, or epoch stats; only the parent's collateral applies.
#[test]
fn invalid_parent_sub_transactions_change_nothing() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let addr_sub_in = shelley_addr(0x61, 0x71);
    let addr_sub_out = shelley_addr(0x62, 0x72);
    let addr_collat = shelley_addr(0x63, 0x73);

    let sub_in_ref = TxoRef([0xd1; 32].into(), 0);
    let collat_ref = TxoRef([0xd2; 32].into(), 0);
    seed_utxo(&domain, sub_in_ref.clone(), &addr_sub_in, 5_000_000);
    seed_utxo(&domain, collat_ref.clone(), &addr_collat, 3_000_000);
    seed_account(&domain, 0x71, 5_000_000, 1_000_000);
    seed_account(&domain, 0x72, 0, 0);
    seed_account(&domain, 0x73, 3_000_000, 0);

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();
    let utxos_after_0 = utxo_snapshot(&domain);
    let rolling_after_0 = read_epoch_rolling(&domain);

    let policy: Hash<28> = [0x88; 28].into();
    let bad_meta = dijkstra::AuxiliaryData::Shelley(BTreeMap::from([(
        999u64,
        alonzo::Metadatum::Text("ignored".to_string()),
    )]));

    let sub = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(sub_in_ref.0, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_sub_out, 5_000_000, None)]),
            certificates: Some(
                dijkstra::NonEmptySet::try_from(vec![dijkstra::Certificate::Reg(
                    stake_cred(0x74),
                    2_000_000,
                )])
                .unwrap(),
            ),
            withdrawals: Some(BTreeMap::from([(reward_account_bytes(0x71), 400_000)])),
            mint: Some(BTreeMap::from([(
                policy,
                BTreeMap::from([(
                    Bytes::from(b"BAD".to_vec()),
                    NonZeroInt::try_from(99).unwrap(),
                )]),
            )])),
            donation: Some(PositiveCoin::try_from(333_000).unwrap()),
            direct_deposits: Some(BTreeMap::from([(reward_account_bytes(0x72), 500_000)])),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Some(KeepRaw::from(bad_meta)),
    };

    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            fee: 200_000,
            collateral: Some(
                dijkstra::NonEmptySet::try_from(vec![tx_input(collat_ref.0, 0)]).unwrap(),
            ),
            collateral_return: Some(post_alonzo_output(&addr_collat, 2_500_000, None)),
            total_collateral: Some(500_000),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: false,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let sub_hash = block_ledger_txs(&block1).next().unwrap().1.hash();
    let sub_out_ref = TxoRef(sub_hash, 0);

    domain.roll_forward(raw1.clone()).unwrap();

    // Sub-tx input is untouched; sub-tx output was never created.
    assert!(domain
        .state()
        .get_utxos(vec![sub_in_ref.clone()])
        .unwrap()
        .contains_key(&sub_in_ref));
    assert!(domain
        .state()
        .get_utxos(vec![sub_out_ref])
        .unwrap()
        .is_empty());
    assert!(domain
        .state()
        .utxos_by_address(&addr_sub_out.to_vec())
        .unwrap()
        .is_empty());

    // Parent's collateral was spent and collateral return created.
    assert!(domain
        .state()
        .get_utxos(vec![collat_ref])
        .unwrap()
        .is_empty());
    assert_eq!(
        read_account(&domain, 0x73)
            .unwrap()
            .stake
            .unwrap_live()
            .utxo_sum,
        2_500_000
    );

    // Sub-tx withdrawal, direct deposit, mint, donation, and metadata did nothing.
    let acct71 = read_account(&domain, 0x71).unwrap();
    assert_eq!(acct71.stake.unwrap_live().utxo_sum, 5_000_000);
    assert_eq!(acct71.stake.unwrap_live().withdrawals_sum, 0);
    let acct72 = read_account(&domain, 0x72).unwrap();
    assert_eq!(acct72.stake.unwrap_live().rewards_sum, 0);
    assert!(domain
        .state()
        .iter_entities_typed::<FirstMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .read_entity_typed::<MetadataLabelState>(&999)
        .unwrap()
        .is_none());

    let rolling = read_epoch_rolling(&domain);
    assert_eq!(rolling.tx_count, 1);
    assert_eq!(rolling.withdrawals, 0);
    assert_eq!(rolling.treasury_donations, 0);
    assert_eq!(rolling.gathered_fees, 500_000);
    assert_eq!(rolling.direct_deposits, 0);

    // Rollback restores Block 0 exactly.
    domain.rollback(&point0).unwrap();
    assert_eq!(utxo_snapshot(&domain), utxos_after_0);
    assert_eq!(read_epoch_rolling(&domain), rolling_after_0);
}

/// Eras before Dijkstra yield the exact `block.txs()` sequence and identical
/// deltas and tags.
#[test]
fn pre_dijkstra_ledger_txs_match_block_txs() {
    let (blocks, _, config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 2,
        txs_per_block: 3,
        ..Default::default()
    });

    for raw in &blocks {
        let block = MultiEraBlock::decode(raw).unwrap();
        assert_ne!(block.era(), Era::Dijkstra);

        let expected: Vec<_> = block
            .txs()
            .iter()
            .enumerate()
            .map(|(i, tx)| (i, tx.hash()))
            .collect();
        let actual: Vec<_> = block_ledger_txs(&block)
            .map(|(i, tx)| {
                assert!(!is_sub_tx(&tx));
                (i, tx.hash())
            })
            .collect();
        assert_eq!(actual, expected);

        let actual_rev: Vec<_> = block_ledger_txs(&block)
            .rev()
            .map(|(i, tx)| (i, tx.hash()))
            .collect();
        let expected_rev: Vec<_> = expected.into_iter().rev().collect();
        assert_eq!(actual_rev, expected_rev);
    }

    let genesis = Arc::new(dolos_cardano::include::preview::load());
    let domain = ToyDomain::new_with_genesis_and_config(genesis, config, None, None);
    let block0 = MultiEraBlock::decode(&blocks[0]).unwrap();
    let point0 = ChainPoint::Specific(block0.slot(), block0.hash());

    domain.roll_forward(blocks[0].clone()).unwrap();
    let utxos_after_0 = utxo_snapshot(&domain);
    domain.roll_forward(blocks[1].clone()).unwrap();
    domain.rollback(&point0).unwrap();
    assert_eq!(utxo_snapshot(&domain), utxos_after_0);
}

/// Real Dijkstra sub-transaction fixture rolls forward and undoes cleanly.
#[test]
fn dijkstra_subtx_fixture_rolls_and_undoes() {
    let raw_tx = hex::decode(include_str!("../test_data/dijkstra-subtx.tx").trim()).unwrap();
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    let (_point1, raw1) =
        make_dijkstra_block_with_raw_txs(10, 2, hash_of(&point0), &[&raw_tx], false, None);

    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let ledger_txs: Vec<_> = block_ledger_txs(&block1).collect();
    assert_eq!(ledger_txs.len(), 2);
    assert_eq!(ledger_txs[0].0, 0);
    assert!(is_sub_tx(&ledger_txs[0].1));
    assert_eq!(ledger_txs[1].0, 0);
    assert!(!is_sub_tx(&ledger_txs[1].1));
    assert_eq!(
        ledger_txs[1].1.hash().to_string(),
        "74e2116ca6e0c809f156aa062a9d4ee8b156322618846f1bdea5d9ad7a206a12"
    );

    let sub_hash = ledger_txs[0].1.hash();
    let parent_hash = ledger_txs[1].1.hash();

    // Seed every external UTxO consumed by the fixture so roll_forward can resolve
    // it.
    let mut produced_in_block = std::collections::HashSet::new();
    for (_, tx) in &ledger_txs {
        for (idx, _) in tx.produces() {
            produced_in_block.insert(TxoRef(tx.hash(), idx as u32));
        }
    }
    let seed_addr = shelley_addr(0x91, 0x92);
    let mut seeded_coin = 0u64;
    for (_, tx) in &ledger_txs {
        for input in tx.consumes() {
            let txo = TxoRef::from(&input);
            if !produced_in_block.contains(&txo) {
                seed_utxo(&domain, txo, &seed_addr, 50_000_000);
                seeded_coin += 50_000_000;
            }
        }
    }
    seed_account(&domain, 0x92, seeded_coin, 0);

    domain.roll_forward(raw0).unwrap();
    let utxos_after_0 = utxo_snapshot(&domain);

    domain.roll_forward(raw1.clone()).unwrap();

    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub_hash.as_slice())
            .unwrap(),
        Some(10)
    );
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(parent_hash.as_slice())
            .unwrap(),
        Some(10)
    );
    assert_eq!(read_epoch_rolling(&domain).tx_count, 1);

    for (idx, _) in ledger_txs[0].1.produces() {
        let txo = TxoRef(sub_hash, idx as u32);
        let live = domain.state().get_utxos(vec![txo.clone()]).unwrap();
        assert_eq!(
            live.get(&txo)
                .expect("fixture sub-tx output live")
                .position(),
            Some(UtxoPosition::of_tx(10, 0))
        );
    }

    domain.rollback(&point0).unwrap();
    assert_eq!(utxo_snapshot(&domain), utxos_after_0);
    assert_eq!(
        domain
            .archive()
            .slot_by_tx_hash(sub_hash.as_slice())
            .unwrap(),
        None
    );
}

fn dijkstra_mint_map(
    policy: Hash<28>,
    entries: &[(&str, i64)],
) -> BTreeMap<Hash<28>, BTreeMap<Bytes, NonZeroInt>> {
    let mut assets = BTreeMap::new();
    for (name, amount) in entries {
        assets.insert(
            Bytes::from(name.as_bytes().to_vec()),
            NonZeroInt::try_from(*amount).unwrap(),
        );
    }
    BTreeMap::from([(policy, assets)])
}

fn conway_post_alonzo_output(addr: &Address, coin: u64) -> conway::TransactionOutput<'static> {
    conway::TransactionOutput::PostAlonzo(KeepRaw::from(babbage::GenPostAlonzoTransactionOutput {
        address: addr.to_vec().into(),
        value: conway::Value::Coin(coin),
        datum_option: None,
        script_ref: None,
    }))
}

fn conway_empty_tx_body(fee: u64) -> conway::TransactionBody<'static> {
    conway::TransactionBody {
        inputs: conway::Set::from(vec![]),
        outputs: vec![],
        fee,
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

fn sealable_boundary(chain: &dolos_cardano::ChainSummary, genesis: &Genesis, epoch: u64) -> u64 {
    let mutable = dolos_cardano::utils::mutable_slots(genesis);
    (epoch + 1..)
        .find(|&b| periods::is_sealable(chain, mutable, epoch, b))
        .expect("sealable boundary epoch")
}

/// Two sub-transactions and their parent mint and burn the same asset in one
/// batch, and the two sub-transactions first-mint distinct assets against byte
/// order. Every mint row is stored in execution order, supply sums all parts,
/// and undo and sealing preserve the exact results.
#[tokio::test]
async fn sub_tx_batch_same_asset_mints_and_burn_store_every_row_and_sum_supply() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let policy: Hash<28> = [0x44; 28].into();
    let asset_a = AssetKey::of_parts(policy.as_slice(), b"ASSET_A");
    let asset_z = AssetKey::of_parts(policy.as_slice(), b"Z_FIRST");
    let asset_b = AssetKey::of_parts(policy.as_slice(), b"A_SECOND");
    let subject_a = [policy.as_slice(), b"ASSET_A"].concat();
    let subject_z = [policy.as_slice(), b"Z_FIRST"].concat();
    let subject_b = [policy.as_slice(), b"A_SECOND"].concat();

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();

    let sub0 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            mint: Some(dijkstra_mint_map(
                policy,
                &[("ASSET_A", 10), ("Z_FIRST", 1)],
            )),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let sub1 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            mint: Some(dijkstra_mint_map(
                policy,
                &[("ASSET_A", 7), ("A_SECOND", 1)],
            )),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", -4)])),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub0, sub1]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let ledger_txs: Vec<_> = block_ledger_txs(&block1).collect();
    assert_eq!(ledger_txs.len(), 3);
    let sub0_hash = ledger_txs[0].1.hash();
    let sub1_hash = ledger_txs[1].1.hash();
    let parent_hash = ledger_txs[2].1.hash();

    let expected_history = vec![(sub0_hash, 10), (sub1_hash, 7), (parent_hash, -4)];
    let expected_history_desc: Vec<_> = expected_history.iter().rev().copied().collect();
    let expected_first_order = vec![subject_z.clone(), subject_b.clone()];

    let chain = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();

    // Unsealed checks.
    domain.roll_forward(raw1.clone()).unwrap();

    let mint_rows: Vec<_> = domain
        .state()
        .iter_entities_typed::<AssetMintSet>(Some(RangeOf::prefix(&asset_a)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        mint_rows
            .iter()
            .map(|(k, v)| (k.member, v.tx_hash, v.amount))
            .collect::<Vec<_>>(),
        vec![
            ((10, 0), sub0_hash, 10),
            ((10, 1), sub1_hash, 7),
            ((10, 2), parent_hash, -4),
        ]
    );

    assert_eq!(
        asset_mints::page(&domain, &chain, 0..=0, &asset_a, SlotOrder::Asc, 0, 10).unwrap(),
        expected_history
    );
    assert_eq!(
        asset_mints::page(&domain, &chain, 0..=0, &asset_a, SlotOrder::Desc, 0, 10).unwrap(),
        expected_history_desc
    );

    let summary = assets::asset_summary(
        &domain,
        &chain,
        0,
        subject_a.clone(),
        &assets::WalkBudget::new(100),
    )
    .await
    .unwrap()
    .expect("asset summary");
    assert_eq!(summary.initial_slot, 10);
    assert_eq!(summary.fold.quantity(), 13);
    assert_eq!(summary.fold.mint_tx_count, 3);
    assert_eq!(summary.fold.initial_tx, Some(sub0_hash));
    assert_eq!(
        assets::asset_quantity(&domain, &chain, 0, subject_a.clone())
            .await
            .unwrap(),
        Some(13)
    );

    let fm_a = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_a,
        })
        .unwrap()
        .expect("first mint A");
    let fm_z = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_z,
        })
        .unwrap()
        .expect("first mint Z_FIRST");
    let fm_b = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_b,
        })
        .unwrap()
        .expect("first mint A_SECOND");
    assert_eq!((fm_a.tx_index, fm_z.tx_index, fm_b.tx_index), (0, 0, 1));

    let policy_asc =
        first_mints::policy_page(&domain, &chain, 0..=0, &policy, SlotOrder::Asc, 0, 10)
            .unwrap()
            .unwrap();
    let policy_pair: Vec<_> = policy_asc.into_iter().filter(|s| s != &subject_a).collect();
    assert_eq!(policy_pair, expected_first_order);

    let all_asc = first_mints::all_page(&domain, &chain, 0..=0, SlotOrder::Asc, 0, 10).unwrap();
    let all_pair: Vec<_> = all_asc.into_iter().filter(|s| s != &subject_a).collect();
    assert_eq!(all_pair, expected_first_order);

    // Rollback removes all staged mint and first-mint rows.
    domain.rollback(&point0).unwrap();
    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<FirstMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert_eq!(
        assets::asset_quantity(&domain, &chain, 0, subject_a.clone())
            .await
            .unwrap(),
        None
    );

    // Re-roll, seal epoch 0, and verify sealed history, supply, and ordering.
    domain.roll_forward(raw1).unwrap();
    let boundary = sealable_boundary(&chain, &domain.genesis(), 0);
    periods::seal_staged::<ToyDomain>(
        domain.state(),
        domain.archive(),
        &chain,
        &domain.genesis(),
        boundary,
    )
    .unwrap();

    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<FirstMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .archive()
        .iter_logs_typed::<AssetMintChunk>(None)
        .unwrap()
        .next()
        .is_some());

    assert_eq!(
        asset_mints::page(&domain, &chain, 0..=0, &asset_a, SlotOrder::Asc, 0, 10).unwrap(),
        expected_history
    );
    assert_eq!(
        asset_mints::page(&domain, &chain, 0..=0, &asset_a, SlotOrder::Desc, 0, 10).unwrap(),
        expected_history_desc
    );

    let sealed_summary = assets::asset_summary(
        &domain,
        &chain,
        0,
        subject_a.clone(),
        &assets::WalkBudget::new(100),
    )
    .await
    .unwrap()
    .expect("sealed asset summary");
    assert_eq!(sealed_summary.fold.quantity(), 13);
    assert_eq!(sealed_summary.fold.mint_tx_count, 3);
    assert_eq!(sealed_summary.fold.initial_tx, Some(sub0_hash));
    assert_eq!(
        assets::asset_quantity(&domain, &chain, 0, subject_a.clone())
            .await
            .unwrap(),
        Some(13)
    );

    let sealed_policy_pair: Vec<_> =
        first_mints::policy_page(&domain, &chain, 0..=0, &policy, SlotOrder::Asc, 0, 10)
            .unwrap()
            .unwrap()
            .into_iter()
            .filter(|s| s != &subject_a)
            .collect();
    assert_eq!(sealed_policy_pair, expected_first_order);

    let sealed_all_pair: Vec<_> =
        first_mints::all_page(&domain, &chain, 0..=0, SlotOrder::Asc, 0, 10)
            .unwrap()
            .into_iter()
            .filter(|s| s != &subject_a)
            .collect();
    assert_eq!(sealed_all_pair, expected_first_order);
}

/// New addresses paid in different parts of one batch keep execution order
/// even when both payment hash bytes and output indices decrease, before and
/// after sealing, and rollback removes them.
#[test]
fn sub_tx_batch_account_addresses_keep_execution_order_before_and_after_sealing() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let acct = AccountKey(stake_cred(0x31));
    let filler = shelley_addr(0x01, 0x32);
    let addr_first = shelley_addr(0x90, 0x31);
    let addr_second = shelley_addr(0x50, 0x31);
    let addr_third = shelley_addr(0x10, 0x31);
    let expected = vec![
        addr_first.to_vec(),
        addr_second.to_vec(),
        addr_third.to_vec(),
    ];
    let expected_desc: Vec<_> = expected.iter().rev().cloned().collect();

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();

    let sub0 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_first, 1_000_000, None),
            ]),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let sub1 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_second, 1_000_000, None),
            ]),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_third, 1_000_000, None)]),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub0, sub1]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx]);
    let chain = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();

    domain.roll_forward(raw1.clone()).unwrap();

    let mut staged_positions: Vec<_> = domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .map(|row| {
            let (_, row) = row.unwrap();
            (row.tx_index, row.output_index)
        })
        .collect();
    staged_positions.sort();
    assert_eq!(staged_positions, vec![(0, 2), (1, 1), (2, 0)]);

    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Asc, 0, 10).unwrap(),
        expected
    );
    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Desc, 0, 10).unwrap(),
        expected_desc
    );

    // Rollback removes all staged address rows.
    domain.rollback(&point0).unwrap();
    assert!(domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .next()
        .is_none());
    assert!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Asc, 0, 10)
            .unwrap()
            .is_empty()
    );

    // Re-roll, seal epoch 0, and confirm sealed ordering matches.
    domain.roll_forward(raw1).unwrap();
    let boundary = sealable_boundary(&chain, &domain.genesis(), 0);
    periods::seal_staged::<ToyDomain>(
        domain.state(),
        domain.archive(),
        &chain,
        &domain.genesis(),
        boundary,
    )
    .unwrap();

    assert!(domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .archive()
        .iter_logs_typed::<AccountAddressEpochs>(None)
        .unwrap()
        .next()
        .is_some());

    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Asc, 0, 10).unwrap(),
        expected
    );
    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Desc, 0, 10).unwrap(),
        expected_desc
    );
}

/// A batch that is not the first transaction in its block assigns unique
/// execution positions to mint, first-mint, and address rows while preserving
/// the parent's block index for UTxOs, DRep certificates, and vote delegations.
#[tokio::test]
async fn non_first_batch_in_block_assigns_unique_positions_and_preserves_parent_indices() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let policy: Hash<28> = [0x55; 28].into();
    let asset_a = AssetKey::of_parts(policy.as_slice(), b"ASSET_A");
    let asset_b_late = AssetKey::of_parts(policy.as_slice(), b"B_LATE");
    let asset_a_later = AssetKey::of_parts(policy.as_slice(), b"A_LATER");
    let subject_a = [policy.as_slice(), b"ASSET_A"].concat();
    let subject_b_late = [policy.as_slice(), b"B_LATE"].concat();
    let subject_a_later = [policy.as_slice(), b"A_LATER"].concat();

    let acct = AccountKey(stake_cred(0x41));
    let filler = shelley_addr(0x01, 0x43);
    let addr_0 = shelley_addr(0x95, 0x41);
    let addr_1 = shelley_addr(0x85, 0x41);
    let addr_2 = shelley_addr(0x75, 0x41);
    let addr_3 = shelley_addr(0x65, 0x41);
    let addr_4 = shelley_addr(0x55, 0x41);

    let drep1_cred = stake_cred(0x44);
    let drep1 = conway::DRep::Key([0x44; 28].into());
    let drep1_key = DRepKey::from(&drep1);
    seed_account(&domain, 0x42, 0, 0);

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();

    // Top-level tx 0: 1 sub-tx (ledger_order 0) + parent (ledger_order 1).
    let tx0_sub0 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_0, 1_000_000, None),
            ]),
            mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", 1)])),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx0 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![tx0_sub0]).unwrap()),
            ..empty_tx_body(100_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    // Top-level tx 1 (not first in block): 2 sub-txs (ledger_order 2, 3) +
    // parent (ledger_order 4).
    let sub1_0 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_1, 1_000_000, None),
            ]),
            certificates: Some(
                dijkstra::NonEmptySet::try_from(vec![dijkstra::Certificate::RegDRepCert(
                    drep1_cred,
                    500_000_000,
                    None,
                )])
                .unwrap(),
            ),
            mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", 5), ("B_LATE", 1)])),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let sub1_1 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_2, 1_000_000, None),
            ]),
            mint: Some(dijkstra_mint_map(
                policy,
                &[("ASSET_A", -2), ("A_LATER", 1)],
            )),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx1 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_3, 1_000_000, None)]),
            certificates: Some(
                dijkstra::NonEmptySet::try_from(vec![dijkstra::Certificate::VoteDeleg(
                    stake_cred(0x42),
                    conway::DRep::Abstain,
                )])
                .unwrap(),
            ),
            mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", 3)])),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub1_0, sub1_1]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    // Top-level tx 2: plain tx (ledger_order 5).
    let tx2 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_4, 1_000_000, None)]),
            mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", 10)])),
            ..empty_tx_body(100_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx0, tx1, tx2]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let ledger_txs: Vec<_> = block_ledger_txs(&block1).collect();
    assert_eq!(ledger_txs.len(), 6);
    assert_eq!(
        ledger_txs.iter().map(|(o, _)| *o).collect::<Vec<_>>(),
        vec![0, 0, 1, 1, 1, 2]
    );
    let tx0_sub0_hash = ledger_txs[0].1.hash();
    let sub1_0_hash = ledger_txs[2].1.hash();
    let sub1_1_hash = ledger_txs[3].1.hash();
    let tx1_parent_hash = ledger_txs[4].1.hash();
    let tx2_hash = ledger_txs[5].1.hash();

    let chain = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    domain.roll_forward(raw1.clone()).unwrap();

    // Asset mint positions match execution order, not parent index.
    let mint_rows: Vec<_> = domain
        .state()
        .iter_entities_typed::<AssetMintSet>(Some(RangeOf::prefix(&asset_a)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        mint_rows
            .iter()
            .map(|(k, v)| (k.member, v.tx_hash, v.amount))
            .collect::<Vec<_>>(),
        vec![
            ((10, 0), tx0_sub0_hash, 1),
            ((10, 2), sub1_0_hash, 5),
            ((10, 3), sub1_1_hash, -2),
            ((10, 4), tx1_parent_hash, 3),
            ((10, 5), tx2_hash, 10),
        ]
    );
    assert_eq!(
        assets::asset_quantity(&domain, &chain, 0, subject_a.clone())
            .await
            .unwrap(),
        Some(17)
    );

    // First-mint rows use execution order.
    let fm_b_late = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_b_late,
        })
        .unwrap()
        .expect("first mint B_LATE");
    let fm_a_later = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_a_later,
        })
        .unwrap()
        .expect("first mint A_LATER");
    assert_eq!((fm_b_late.tx_index, fm_a_later.tx_index), (2, 3));
    assert_eq!(
        first_mints::policy_page(&domain, &chain, 0..=0, &policy, SlotOrder::Asc, 0, 10)
            .unwrap()
            .unwrap(),
        vec![subject_a, subject_b_late, subject_a_later]
    );

    // Account address rows use execution order.
    let mut addr_positions: Vec<_> = domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .map(|row| {
            let (_, row) = row.unwrap();
            (row.tx_index, row.output_index)
        })
        .collect();
    addr_positions.sort();
    assert_eq!(addr_positions, vec![(0, 1), (2, 2), (3, 1), (4, 0), (5, 0)]);
    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Asc, 0, 10).unwrap(),
        vec![
            addr_0.to_vec(),
            addr_1.to_vec(),
            addr_2.to_vec(),
            addr_3.to_vec(),
            addr_4.to_vec(),
        ]
    );

    // UTxOs, certificates, governance, and archive indexes keep the parent's
    // block index.
    let utxo_refs = [
        (TxoRef(sub1_0_hash, 2), UtxoPosition::of_tx(10, 1)),
        (TxoRef(sub1_1_hash, 1), UtxoPosition::of_tx(10, 1)),
        (TxoRef(tx1_parent_hash, 0), UtxoPosition::of_tx(10, 1)),
        (TxoRef(tx2_hash, 0), UtxoPosition::of_tx(10, 2)),
    ];
    for (txo, expected_pos) in &utxo_refs {
        let live = domain.state().get_utxos(vec![txo.clone()]).unwrap();
        assert_eq!(
            live.get(txo).expect("utxo live").position(),
            Some(*expected_pos)
        );
    }

    let drep_state = domain
        .state()
        .read_entity_typed::<DRepState>(&drep1_key)
        .unwrap()
        .expect("drep registered");
    assert_eq!(drep_state.registered_at, Some((10, 1)));
    let drep_obs = domain
        .state()
        .read_entity_typed::<DRepObservationState>(&drep1_key)
        .unwrap()
        .expect("drep observed");
    assert_eq!(drep_obs.first_seen.1, 1);

    let acct42 = read_account(&domain, 0x42).unwrap();
    assert_eq!(acct42.vote_delegated_at, Some((10, 1)));

    for tx_hash in [sub1_0_hash, sub1_1_hash, tx1_parent_hash, tx2_hash] {
        assert_eq!(
            domain
                .archive()
                .slot_by_tx_hash(tx_hash.as_slice())
                .unwrap(),
            Some(10)
        );
    }

    // Rollback undoes mints, first mints, addresses, UTxOs, DRep, and vote
    // delegation.
    domain.rollback(&point0).unwrap();
    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<FirstMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .next()
        .is_none());
    for (txo, _) in &utxo_refs {
        assert!(domain
            .state()
            .get_utxos(vec![txo.clone()])
            .unwrap()
            .is_empty());
    }
    assert!(domain
        .state()
        .read_entity_typed::<DRepState>(&drep1_key)
        .unwrap()
        .is_none());
    assert!(domain
        .state()
        .read_entity_typed::<DRepObservationState>(&drep1_key)
        .unwrap()
        .is_none());
    assert_eq!(read_account(&domain, 0x42).unwrap().vote_delegated_at, None);
}

/// Pre-Dijkstra (Conway) blocks keep their exact mint, first-mint, and
/// account address row positions and roll back cleanly.
#[test]
fn pre_dijkstra_block_writes_unchanged_mint_first_mint_and_address_rows() {
    let genesis = Arc::new(dolos_cardano::include::preview::load());
    let domain = ToyDomain::new_with_genesis(genesis, None, None);

    let policy: Hash<28> = [0x66; 28].into();
    let asset_a = AssetKey::of_parts(policy.as_slice(), b"ASSET_A");
    let asset_b = AssetKey::of_parts(policy.as_slice(), b"ASSET_B");
    let acct = AccountKey(stake_cred(0x51));
    let filler = shelley_addr(0x01, 0x52);
    let addr_0 = shelley_addr(0x90, 0x51);
    let addr_1 = shelley_addr(0x50, 0x51);
    let addr_2 = shelley_addr(0x10, 0x51);

    let (point0, raw0) = make_conway_block_with_txs_at(5, 1, None, vec![], None);
    domain.roll_forward(raw0).unwrap();

    let tx0 = conway::TransactionBody {
        outputs: vec![
            conway_post_alonzo_output(&filler, 1_000_000),
            conway_post_alonzo_output(&addr_0, 1_000_000),
        ],
        mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", 5)])),
        ..conway_empty_tx_body(100_000)
    };
    let tx1 = conway::TransactionBody {
        outputs: vec![conway_post_alonzo_output(&addr_1, 1_000_000)],
        mint: Some(dijkstra_mint_map(
            policy,
            &[("ASSET_A", -2), ("ASSET_B", 1)],
        )),
        ..conway_empty_tx_body(100_000)
    };
    let tx2 = conway::TransactionBody {
        outputs: vec![conway_post_alonzo_output(&addr_2, 1_000_000)],
        mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", 3)])),
        ..conway_empty_tx_body(100_000)
    };

    let (_point1, raw1) = make_conway_block_with_txs_at(
        10,
        2,
        hash_of(&point0),
        vec![(tx0, true), (tx1, true), (tx2, true)],
        None,
    );
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    assert_eq!(block1.era(), Era::Conway);
    let txs = block1.txs();

    let chain = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    domain.roll_forward(raw1.clone()).unwrap();

    let mint_rows: Vec<_> = domain
        .state()
        .iter_entities_typed::<AssetMintSet>(Some(RangeOf::prefix(&asset_a)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        mint_rows
            .iter()
            .map(|(k, v)| (k.member, v.tx_hash, v.amount))
            .collect::<Vec<_>>(),
        vec![
            ((10, 0), txs[0].hash(), 5),
            ((10, 1), txs[1].hash(), -2),
            ((10, 2), txs[2].hash(), 3),
        ]
    );

    let fm_a = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_a,
        })
        .unwrap()
        .expect("first mint A");
    let fm_b = domain
        .state()
        .read_entity_typed::<FirstMintSet>(&GroupKey {
            group: PolicyKey(policy),
            epoch: 0,
            member: asset_b,
        })
        .unwrap()
        .expect("first mint B");
    assert_eq!((fm_a.tx_index, fm_b.tx_index), (0, 1));

    let mut addr_positions: Vec<_> = domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .map(|row| {
            let (_, row) = row.unwrap();
            (row.tx_index, row.output_index)
        })
        .collect();
    addr_positions.sort();
    assert_eq!(addr_positions, vec![(0, 1), (1, 0), (2, 0)]);
    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Asc, 0, 10).unwrap(),
        vec![addr_0.to_vec(), addr_1.to_vec(), addr_2.to_vec()]
    );

    domain.rollback(&point0).unwrap();
    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<FirstMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(Some(RangeOf::prefix(&acct)))
        .unwrap()
        .next()
        .is_none());
}

/// Replaying a Dijkstra batch into fresh state over sealed archive rows written
/// by an older parent-index build rewrites the global and per-policy first-mint
/// lists, mint history, and account address order to execution order.
#[tokio::test]
async fn sealed_dijkstra_batch_rows_repair_on_rewrite_over_old_order() {
    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None);

    let policy: Hash<28> = [0x66; 28].into();
    let asset_a = AssetKey::of_parts(policy.as_slice(), b"ASSET_A");
    let asset_z = AssetKey::of_parts(policy.as_slice(), b"Z_FIRST");
    let asset_b = AssetKey::of_parts(policy.as_slice(), b"A_SECOND");
    let subject_a = [policy.as_slice(), b"ASSET_A"].concat();
    let subject_z = [policy.as_slice(), b"Z_FIRST"].concat();
    let subject_b = [policy.as_slice(), b"A_SECOND"].concat();

    let acct = AccountKey(stake_cred(0x51));
    let filler = shelley_addr(0x01, 0x52);
    let addr_first = shelley_addr(0x90, 0x51);
    let addr_second = shelley_addr(0x50, 0x51);
    let addr_third = shelley_addr(0x10, 0x51);

    let (point0, raw0) = dijkstra_block(5, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();

    let sub0 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_first, 1_000_000, None),
            ]),
            mint: Some(dijkstra_mint_map(
                policy,
                &[("ASSET_A", 10), ("Z_FIRST", 1)],
            )),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let sub1 = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            outputs: MaybeIndefArray::Def(vec![
                post_alonzo_output(&filler, 1_000_000, None),
                post_alonzo_output(&addr_second, 1_000_000, None),
            ]),
            mint: Some(dijkstra_mint_map(
                policy,
                &[("ASSET_A", 7), ("A_SECOND", 1)],
            )),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_third, 1_000_000, None)]),
            mint: Some(dijkstra_mint_map(policy, &[("ASSET_A", -4)])),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub0, sub1]).unwrap()),
            ..empty_tx_body(200_000)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (_point1, raw1) = dijkstra_block(10, 2, hash_of(&point0), vec![tx]);
    let block1 = MultiEraBlock::decode(&raw1).unwrap();
    let ledger_txs: Vec<_> = block_ledger_txs(&block1).collect();
    assert_eq!(ledger_txs.len(), 3);
    let sub0_hash = ledger_txs[0].1.hash();
    let sub1_hash = ledger_txs[1].1.hash();
    let parent_hash = ledger_txs[2].1.hash();

    let chain = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    domain.roll_forward(raw1).unwrap();

    // Seed archive rows produced by an older shared parent-index seal: same
    // first-mint membership sorted A_SECOND before Z_FIRST, collapsed mint
    // history, and output-index-ordered account addresses.
    let epoch_slot = chain.epoch_start(0);
    let writer = domain.archive().start_writer().unwrap();
    writer
        .write_log_typed(
            epoch_slot,
            &0u32,
            &FirstMintChunk::new(
                3,
                vec![subject_a.clone(), subject_b.clone(), subject_z.clone()],
            ),
        )
        .unwrap();
    writer
        .write_log_typed(
            epoch_slot,
            &(PolicyKey(policy), 0u32),
            &PolicyFirstMintChunk::new(
                3,
                vec![
                    b"ASSET_A".to_vec(),
                    b"A_SECOND".to_vec(),
                    b"Z_FIRST".to_vec(),
                ],
            ),
        )
        .unwrap();
    for asset in [asset_a, asset_b, asset_z] {
        writer
            .write_entity(entities::ASSET, asset.0.as_slice(), 10)
            .unwrap();
    }
    writer
        .write_log_typed(
            epoch_slot,
            &(asset_a, 0u32),
            &AssetMintChunk::new(
                1,
                vec![AssetMintSet {
                    tx_hash: sub0_hash,
                    amount: 10,
                    names_asset: false,
                }],
            ),
        )
        .unwrap();
    writer
        .write_log_typed(
            epoch_slot,
            &(acct.clone(), 0u32),
            &AccountAddressEpochs::new(
                3,
                vec![
                    addr_third.to_vec(),
                    addr_second.to_vec(),
                    addr_first.to_vec(),
                ],
            ),
        )
        .unwrap();
    writer.commit().unwrap();

    let boundary = sealable_boundary(&chain, &domain.genesis(), 0);
    periods::seal_staged::<ToyDomain>(
        domain.state(),
        domain.archive(),
        &chain,
        &domain.genesis(),
        boundary,
    )
    .unwrap();

    let expected_first = vec![subject_a.clone(), subject_z, subject_b];
    let expected_history = vec![(sub0_hash, 10), (sub1_hash, 7), (parent_hash, -4)];
    let expected_history_desc: Vec<_> = expected_history.iter().rev().copied().collect();
    let expected_addrs = vec![
        addr_first.to_vec(),
        addr_second.to_vec(),
        addr_third.to_vec(),
    ];
    let expected_addrs_desc: Vec<_> = expected_addrs.iter().rev().cloned().collect();

    assert_eq!(
        first_mints::all_page(&domain, &chain, 0..=0, SlotOrder::Asc, 0, 10).unwrap(),
        expected_first
    );
    assert_eq!(
        first_mints::policy_page(&domain, &chain, 0..=0, &policy, SlotOrder::Asc, 0, 10).unwrap(),
        Some(expected_first)
    );
    assert_eq!(
        asset_mints::page(&domain, &chain, 0..=0, &asset_a, SlotOrder::Asc, 0, 10).unwrap(),
        expected_history
    );
    assert_eq!(
        asset_mints::page(&domain, &chain, 0..=0, &asset_a, SlotOrder::Desc, 0, 10).unwrap(),
        expected_history_desc
    );

    let summary =
        assets::asset_summary(&domain, &chain, 0, subject_a, &assets::WalkBudget::new(100))
            .await
            .unwrap()
            .expect("repaired asset summary");
    assert_eq!(summary.fold.quantity(), 13);
    assert_eq!(summary.fold.mint_tx_count, 3);
    assert_eq!(summary.fold.initial_tx, Some(sub0_hash));

    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Asc, 0, 10).unwrap(),
        expected_addrs
    );
    assert_eq!(
        account_addresses::page(&domain, &chain, 0..=0, &acct, SlotOrder::Desc, 0, 10).unwrap(),
        expected_addrs_desc
    );

    assert!(domain
        .state()
        .iter_entities_typed::<FirstMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<AssetMintSet>(None)
        .unwrap()
        .next()
        .is_none());
    assert!(domain
        .state()
        .iter_entities_typed::<AccountAddressSet>(None)
        .unwrap()
        .next()
        .is_none());
}

fn sum_live_utxos(domain: &ToyDomain) -> u64 {
    domain
        .state()
        .iter_utxos()
        .unwrap()
        .map(|row| {
            let (_, val) = row.unwrap();
            let era = Era::try_from(val.output.0).unwrap();
            MultiEraOutput::decode(era, val.cbor())
                .unwrap()
                .value()
                .coin()
        })
        .sum()
}

/// Top-level and sub-transaction direct deposits accumulate in `RollingStats`,
/// undo cleanly on rollback before the boundary, and move from `pots.utxos` to
/// `pots.rewards` across EWRAP and ESTART with zero supply drift.
#[test]
fn dijkstra_direct_deposits_conserve_pots_across_epoch_boundary_and_rollback() {
    let mut genesis = dolos_cardano::include::preview::load();
    genesis.force_protocol = Some(12);
    genesis.shelley.epoch_length = Some(500);
    genesis.shelley.security_param = Some(5);
    genesis.byron.protocol_consts.k = 5;
    let max_supply = genesis.shelley.max_lovelace_supply.unwrap();

    let domain = ToyDomain::new_with_genesis(Arc::new(genesis), None, None);

    let initial_epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let initial_pots = initial_epoch.initial_pots.clone();
    let key_deposit = initial_epoch
        .pparams
        .unwrap_live()
        .key_deposit()
        .expect("key deposit");
    assert!(initial_pots.is_consistent(max_supply));
    assert_eq!(initial_pots.utxos, sum_live_utxos(&domain));

    let fee0 = 200_000u64;
    let fee1 = 200_000u64;
    let top_deposit = 300_000u64;
    let sub_deposit = 450_000u64;
    let needed = 2 * key_deposit + fee0 + fee1 + top_deposit + sub_deposit + 5_000_000;

    let (funding_ref, funding_coin) = domain
        .state()
        .iter_utxos()
        .unwrap()
        .map(|row| {
            let (txo, val) = row.unwrap();
            let era = Era::try_from(val.output.0).unwrap();
            let coin = MultiEraOutput::decode(era, val.cbor())
                .unwrap()
                .value()
                .coin();
            (txo, coin)
        })
        .find(|(_, coin)| *coin >= needed)
        .expect("genesis funding UTxO");

    let addr_change = shelley_addr(0xa0, 0xa0);

    // Block 0 (slot 10): register stake accounts 0xa1 and 0xa2.
    let change0 = funding_coin - fee0 - 2 * key_deposit;
    let tx0 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(funding_ref.0, funding_ref.1 as u64)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_change, change0, None)]),
            fee: fee0,
            certificates: Some(
                dijkstra::NonEmptySet::try_from(vec![
                    dijkstra::Certificate::Reg(stake_cred(0xa1), key_deposit),
                    dijkstra::Certificate::Reg(stake_cred(0xa2), key_deposit),
                ])
                .unwrap(),
            ),
            ..empty_tx_body(fee0)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (point0, raw0) = dijkstra_block(10, 1, None, vec![tx0]);
    let block0 = MultiEraBlock::decode(&raw0).unwrap();
    let tx0_hash = block_ledger_txs(&block0).next().unwrap().1.hash();

    domain.roll_forward(raw0).unwrap();
    let rolling_after_0 = read_epoch_rolling(&domain);
    assert_eq!(rolling_after_0.direct_deposits, 0);

    // Block 1 (slot 20): top-level direct deposit to 0xa1 + sub-tx direct deposit
    // to 0xa2.
    let change1 = change0 - fee1 - top_deposit - sub_deposit;
    let sub = dijkstra::SubTransaction {
        sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
            direct_deposits: Some(BTreeMap::from([(reward_account_bytes(0xa2), sub_deposit)])),
            ..empty_sub_tx_body()
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
    };
    let tx1 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(tx0_hash, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(&addr_change, change1, None)]),
            fee: fee1,
            direct_deposits: Some(BTreeMap::from([(reward_account_bytes(0xa1), top_deposit)])),
            sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub]).unwrap()),
            ..empty_tx_body(fee1)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };

    let (point1, raw1) = dijkstra_block(20, 2, hash_of(&point0), vec![tx1]);
    domain.roll_forward(raw1.clone()).unwrap();
    assert_eq!(
        read_epoch_rolling(&domain).direct_deposits,
        top_deposit + sub_deposit
    );

    // Rollback before the boundary undoes direct_deposits cleanly.
    domain.rollback(&point0).unwrap();
    assert_eq!(read_epoch_rolling(&domain).direct_deposits, 0);
    assert_eq!(read_epoch_rolling(&domain), rolling_after_0);

    // Re-roll Block 1, then cross epoch 0 -> 1 at slot 510 (EWRAP + ESTART).
    domain.roll_forward(raw1).unwrap();
    assert_eq!(
        read_epoch_rolling(&domain).direct_deposits,
        top_deposit + sub_deposit
    );

    let (_point2, raw2) = dijkstra_block(510, 3, hash_of(&point1), vec![]);
    domain.roll_forward(raw2).unwrap();

    let epoch_after = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    assert_eq!(epoch_after.number, 1);

    let archived_epoch_0 = domain
        .archive()
        .iter_logs_typed::<dolos_cardano::EpochState>(None)
        .unwrap()
        .map(|row| row.unwrap().2)
        .filter(|e| e.number == 0)
        .last()
        .expect("archived epoch 0");
    assert_eq!(
        archived_epoch_0.rolling.unwrap_live().direct_deposits,
        top_deposit + sub_deposit
    );

    assert_eq!(
        epoch_after.initial_pots.rewards,
        initial_pots.rewards + top_deposit + sub_deposit
    );
    assert_eq!(
        read_account(&domain, 0xa1)
            .unwrap()
            .stake
            .unwrap_live()
            .rewards_sum,
        top_deposit
    );
    assert_eq!(
        read_account(&domain, 0xa2)
            .unwrap()
            .stake
            .unwrap_live()
            .rewards_sum,
        sub_deposit
    );
    assert_eq!(epoch_after.initial_pots.utxos, sum_live_utxos(&domain));
    assert!(epoch_after.initial_pots.is_consistent(max_supply));
}

/// A WAL written before `EpochStatsUpdateV2` (variant index 10) opens at
/// `CURRENT_WAL_VERSION` without wiping, replays cleanly via `catch_up_stores`,
/// and rolls back cleanly across both V2 and legacy entries.
#[test]
fn pre_change_wal_epoch_stats_update_opens_and_replays() {
    use dolos_core::{
        builtin::{MemoryArchiveStore, MemoryStateStore},
        cache::TieredCache,
        config::{HistoryConfig, MempoolConfig, RedbWalConfig, StorageConfig},
        ChainLogic as _, Domain, DomainError, LogValue, QueryLimiter, TipEvent, WalStore as _,
    };
    use dolos_redb3::{
        cache::RedbCacheTier,
        wal::{Needed, RedbWalStore},
    };
    use dolos_testing::toy_domain::{Mempool, TipSubscription};
    use std::sync::RwLock;

    #[derive(Clone)]
    struct ReplayDomain {
        wal: RedbWalStore<dolos_cardano::CardanoDelta>,
        state: MemoryStateStore,
        archive: MemoryArchiveStore,
        chain: Arc<RwLock<dolos_cardano::CardanoLogic>>,
        mempool: Mempool,
        storage_config: StorageConfig,
        history_config: HistoryConfig,
        mempool_config: MempoolConfig,
        genesis: Arc<Genesis>,
        query_limiter: QueryLimiter,
        cache: TieredCache<RedbCacheTier>,
    }

    impl Domain for ReplayDomain {
        type Entity = dolos_cardano::CardanoEntity;
        type EntityDelta = dolos_cardano::CardanoDelta;
        type Wal = RedbWalStore<dolos_cardano::CardanoDelta>;
        type Archive = MemoryArchiveStore;
        type State = MemoryStateStore;
        type Chain = dolos_cardano::CardanoLogic;
        type WorkUnit = dolos_cardano::CardanoWorkUnit;
        type TipSubscription = TipSubscription;
        type Mempool = Mempool;
        type Cache = TieredCache<RedbCacheTier>;

        fn storage_config(&self) -> &StorageConfig {
            &self.storage_config
        }
        fn history_config(&self) -> &HistoryConfig {
            &self.history_config
        }
        fn mempool_config(&self) -> &MempoolConfig {
            &self.mempool_config
        }
        fn genesis(&self) -> Arc<Genesis> {
            self.genesis.clone()
        }
        fn query_limiter(&self) -> &QueryLimiter {
            &self.query_limiter
        }
        fn read_chain(&self) -> std::sync::RwLockReadGuard<'_, Self::Chain> {
            self.chain.read().expect("chain lock poisoned")
        }
        fn write_chain(&self) -> std::sync::RwLockWriteGuard<'_, Self::Chain> {
            self.chain.write().expect("chain lock poisoned")
        }
        fn wal(&self) -> &Self::Wal {
            &self.wal
        }
        fn state(&self) -> &Self::State {
            &self.state
        }
        fn archive(&self) -> &Self::Archive {
            &self.archive
        }
        fn mempool(&self) -> &Self::Mempool {
            &self.mempool
        }
        fn cache(&self) -> &Self::Cache {
            &self.cache
        }
        fn watch_tip(&self, _: Option<ChainPoint>) -> Result<Self::TipSubscription, DomainError> {
            unimplemented!("not needed for replay test")
        }
        fn notify_tip(&self, _: TipEvent) {}
    }

    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal.redb");

    let domain = ToyDomain::new_with_genesis(preview_dijkstra_genesis(), None, None)
        .with_persistent_wal(&wal_path)
        .unwrap();

    let addr = shelley_addr(0xb0, 0xb1);
    let seed_ref = TxoRef([0xe1; 32].into(), 0);
    seed_utxo(&domain, seed_ref.clone(), &addr, 10_000_000);
    seed_account(&domain, 0xb1, 10_000_000, 0);

    // Block 0 (slot 10): written normally with V2 delta.
    let (point0, raw0) = dijkstra_block(10, 1, None, vec![]);
    domain.roll_forward(raw0).unwrap();
    let rolling_after_0 = read_epoch_rolling(&domain);

    // Block 1 (slot 20): deserialize raw pre-change bincode bytes of legacy
    // EpochStatsUpdate (variant 10, exact field layout written by prior builds)
    // and append to the WAL without applying it to state/archive.
    let (point1, raw1) = dijkstra_block(20, 2, hash_of(&point0), vec![]);
    let mut encoded_delta = Vec::new();
    encoded_delta.extend_from_slice(&10u32.to_le_bytes()); // variant EpochStatsUpdate
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // epoch
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // block_fees
    encoded_delta.extend_from_slice(&0i64.to_le_bytes()); // utxo_delta
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // new_accounts
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // removed_accounts
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // withdrawals
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // drep_deposits
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // proposal_deposits
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // drep_refunds
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // treasury_donations
    encoded_delta.extend_from_slice(&1u32.to_le_bytes()); // non_overlay_blocks_minted
    encoded_delta.extend_from_slice(&0u64.to_le_bytes()); // tx_count
    encoded_delta.extend_from_slice(&0u128.to_le_bytes()); // output
    encoded_delta.extend_from_slice(&20u64.to_le_bytes()); // block_slot
    encoded_delta.push(0u8); // was_new = false
    encoded_delta.extend_from_slice(&10u64.to_le_bytes()); // prev_first_block_slot
    encoded_delta.extend_from_slice(&10u64.to_le_bytes()); // prev_last_block_slot

    let legacy_delta: dolos_cardano::CardanoDelta = bincode::deserialize(&encoded_delta).unwrap();
    #[allow(deprecated)]
    {
        assert!(matches!(
            legacy_delta,
            dolos_cardano::CardanoDelta::EpochStatsUpdate(_)
        ));
    }

    domain
        .wal()
        .append_entries(&[(
            point1.clone(),
            LogValue {
                block: raw1.to_vec(),
                delta: vec![legacy_delta],
                inputs: HashMap::new(),
            },
        )])
        .unwrap();

    let state = domain.state().clone();
    let archive = domain.archive().clone();
    let genesis = domain.genesis().clone();
    let storage_config = domain.storage_config().clone();
    let history_config = *domain.history_config();
    let mempool_config = domain.mempool_config().clone();
    let query_limiter = domain.query_limiter().clone();
    let cache = domain.cache().clone();
    drop(domain);

    // Verify `open_replaying` admits the WAL at CURRENT_WAL_VERSION without
    // wiping or returning `WalError::Kept`.
    let reopened = RedbWalStore::<dolos_cardano::CardanoDelta>::open_replaying(
        &wal_path,
        &RedbWalConfig::default(),
        &[Some(10)],
        &[Needed {
            from: 11,
            through: None,
            by: "state".into(),
        }],
    )
    .expect("pre-change WAL opens cleanly without wipe or Kept error");
    assert_eq!(reopened.find_tip().unwrap().unwrap().0, point1);

    let chain = dolos_cardano::CardanoLogic::initialize::<ReplayDomain>(
        dolos_cardano::CardanoLogicConfig::default(),
        &state,
        &genesis,
    )
    .unwrap();
    let replayed_domain = ReplayDomain {
        wal: reopened,
        state,
        archive,
        chain: Arc::new(RwLock::new(chain)),
        mempool: Mempool::default(),
        storage_config,
        history_config,
        mempool_config,
        genesis,
        query_limiter,
        cache,
    };

    dolos_core::bootstrap::catch_up_stores(&replayed_domain).unwrap();
    *replayed_domain.write_chain() = dolos_cardano::CardanoLogic::initialize::<ReplayDomain>(
        dolos_cardano::CardanoLogicConfig::default(),
        replayed_domain.state(),
        &replayed_domain.genesis(),
    )
    .unwrap();
    assert_eq!(
        replayed_domain.state().read_cursor().unwrap(),
        Some(point1.clone())
    );
    let rolling_after_1 = dolos_cardano::load_epoch::<ReplayDomain>(replayed_domain.state())
        .unwrap()
        .rolling
        .unwrap_live()
        .clone();
    assert_eq!(
        rolling_after_1.blocks_minted,
        rolling_after_0.blocks_minted + 1
    );
    assert_eq!(rolling_after_1.last_block_slot, 20);
    assert_eq!(rolling_after_1.direct_deposits, 0);

    // Roll a new Dijkstra Block 2 (slot 30) with a direct deposit
    // (EpochStatsUpdateV2), then roll back across both the V2 and legacy V1 WAL
    // entries to Block 0.
    let deposit = 123_456u64;
    let fee2 = 200_000u64;
    let tx2 = dijkstra::BlockTransaction {
        transaction_body: KeepRaw::from(dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![tx_input(seed_ref.0, 0)]),
            outputs: MaybeIndefArray::Def(vec![post_alonzo_output(
                &addr,
                10_000_000 - fee2 - deposit,
                None,
            )]),
            fee: fee2,
            direct_deposits: Some(BTreeMap::from([(reward_account_bytes(0xb1), deposit)])),
            ..empty_tx_body(fee2)
        }),
        transaction_witness_set: KeepRaw::from(empty_witness_set()),
        auxiliary_data: Nullable::Null,
        success: true,
    };
    let (_point2, raw2) = dijkstra_block(30, 3, hash_of(&point1), vec![tx2]);
    replayed_domain.roll_forward(raw2).unwrap();
    let rolling_after_2 = dolos_cardano::load_epoch::<ReplayDomain>(replayed_domain.state())
        .unwrap()
        .rolling
        .unwrap_live()
        .clone();
    assert_eq!(rolling_after_2.direct_deposits, deposit);

    replayed_domain.rollback(&point0).unwrap();
    let rolling_after_rollback = dolos_cardano::load_epoch::<ReplayDomain>(replayed_domain.state())
        .unwrap()
        .rolling
        .unwrap_live()
        .clone();
    assert_eq!(rolling_after_rollback, rolling_after_0);
}
