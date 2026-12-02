//! The `/txs/{hash}` routes over a phase-2-invalid tx. The ledger applies
//! none of its body: it spends its collateral and produces its collateral
//! return. db-sync records those as the tx's inputs and outputs and nothing
//! else, and the same tx with `is_valid` set is the control.

use std::collections::BTreeMap;

use blockfrost_openapi::models::{tx_content::TxContent, tx_content_utxo::TxContentUtxo};
use dolos_testing::{blocks::make_conway_block_with_witnessed_txs_at, TestAddress};
use pallas::{
    codec::utils::{Bytes, KeepRaw, Set},
    crypto::hash::Hash,
    ledger::{
        addresses::{Network, StakeAddress, StakePayload},
        primitives::{
            alonzo::{AuxiliaryData, Metadatum},
            conway::{
                Certificate, PostAlonzoTransactionOutput, Redeemer, RedeemerTag, Redeemers,
                TransactionBody, TransactionOutput, Value,
            },
            AddrKeyhash, BigInt, ExUnits, NonEmptySet, NonZeroInt, PlutusData, PositiveCoin,
            StakeCredential, TransactionInput,
        },
        traverse::{MultiEraBlock, MultiEraTx},
    },
};

use crate::routes::txs::testing::get_ok;
use crate::test_support::{byron_app, TestApp};

const POLICY: [u8; 28] = [0x31; 28];

fn output(address: TestAddress, value: Value) -> TransactionOutput<'static> {
    TransactionOutput::PostAlonzo(KeepRaw::from(PostAlonzoTransactionOutput {
        address: Bytes::from(address.to_bytes()),
        value,
        datum_option: None,
        script_ref: None,
    }))
}

fn body(
    inputs: Vec<TransactionInput>,
    outputs: Vec<TransactionOutput<'static>>,
) -> TransactionBody<'static> {
    TransactionBody {
        inputs: Set::from(inputs),
        outputs,
        fee: 0,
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

fn input(hash: Hash<32>, index: u64) -> TransactionInput {
    TransactionInput {
        transaction_id: hash,
        index,
    }
}

/// An app whose archive holds a funding tx and a tx that spends its output
/// #0, puts up #1 (which carries a native asset) as collateral, reads #2 as
/// a reference input, has two outputs and a collateral return, and carries a
/// withdrawal, a stake registration, a delegation, a pool retirement, a mint
/// and its redeemer, a required signer and metadata. `valid` is the tx's
/// `is_valid` flag. Returns the app, the tx hash and the funding tx hash.
fn app(valid: bool) -> (TestApp, String, String) {
    let asset = BTreeMap::from([(
        Hash::from(POLICY),
        BTreeMap::from([(
            Bytes::from(b"COIN".to_vec()),
            PositiveCoin::try_from(9).unwrap(),
        )]),
    )]);

    let funding = body(
        vec![],
        vec![
            output(TestAddress::Bob, Value::Coin(3_000_000)),
            output(TestAddress::Carol, Value::Multiasset(5_000_000, asset)),
            output(TestAddress::Dave, Value::Coin(7_000_000)),
        ],
    );
    let (_, funding_raw) = make_conway_block_with_witnessed_txs_at(
        100,
        100,
        None,
        vec![(funding, witness(None), true)],
        None,
    );
    let funding_hash = MultiEraBlock::decode(&funding_raw).unwrap().txs()[0].hash();

    let stake = StakeCredential::AddrKeyhash(AddrKeyhash::from([0x41; 28]));
    let reward_account =
        StakeAddress::new(Network::Testnet, StakePayload::Stake([0x41; 28].into()));
    let pool = Hash::from([0x51; 28]);

    let mut tx = body(
        vec![input(funding_hash, 0)],
        vec![
            output(TestAddress::Bob, Value::Coin(1_000_000)),
            output(TestAddress::Carol, Value::Coin(1_500_000)),
        ],
    );
    tx.collateral = Some(NonEmptySet::try_from(vec![input(funding_hash, 1)]).unwrap());
    tx.collateral_return = Some(output(TestAddress::Alice, Value::Coin(4_000_000)));
    tx.total_collateral = Some(1_000_000);
    tx.reference_inputs = Some(NonEmptySet::try_from(vec![input(funding_hash, 2)]).unwrap());
    tx.withdrawals = Some(BTreeMap::from([(
        Bytes::from(reward_account.to_vec()),
        2_000_000,
    )]));
    tx.certificates = Some(
        NonEmptySet::try_from(vec![
            Certificate::StakeRegistration(stake.clone()),
            Certificate::StakeDelegation(stake, pool),
            Certificate::PoolRetirement(pool, 5),
        ])
        .unwrap(),
    );
    tx.mint = Some(BTreeMap::from([(
        Hash::from(POLICY),
        BTreeMap::from([(
            Bytes::from(b"MINT".to_vec()),
            NonZeroInt::try_from(1).unwrap(),
        )]),
    )]));
    tx.required_signers = Some(NonEmptySet::try_from(vec![AddrKeyhash::from([0x61; 28])]).unwrap());

    let redeemer = Redeemer {
        tag: RedeemerTag::Mint,
        index: 0,
        data: PlutusData::BigInt(BigInt::Int(7.into())),
        ex_units: ExUnits {
            mem: 1_000,
            steps: 1_000_000,
        },
    };
    let metadata = AuxiliaryData::Shelley(
        vec![(674, Metadatum::Text("invalid".to_string()))]
            .into_iter()
            .collect(),
    );
    let (_, raw) = make_conway_block_with_witnessed_txs_at(
        101,
        101,
        None,
        vec![(tx, witness(Some(redeemer)), valid)],
        Some(metadata),
    );

    let block = MultiEraBlock::decode(&raw).unwrap();
    let tx: MultiEraTx = block.txs()[0].clone();
    assert_eq!(tx.is_valid(), valid);
    let tx_hash = tx.hash().to_string();

    let app = byron_app(vec![(*funding_raw).clone(), (*raw).clone()]);

    (app, tx_hash, funding_hash.to_string())
}

fn witness(redeemer: Option<Redeemer>) -> pallas::ledger::primitives::conway::WitnessSet<'static> {
    let mut witness = dolos_testing::blocks::empty_witness_set();
    witness.redeemer = redeemer.map(|r| KeepRaw::from(Redeemers::List(vec![r])));
    witness
}

#[tokio::test]
async fn invalid_tx_content_counts_only_its_collateral() {
    let (app, tx_hash, _) = app(false);
    let tx: TxContent = get_ok(&app, &format!("/txs/{tx_hash}")).await;

    assert!(!tx.valid_contract);
    // one collateral input and the collateral return
    assert_eq!(tx.utxo_count, 2);
    assert_eq!(tx.output_amount.len(), 1);
    assert_eq!(tx.output_amount[0].quantity, "4000000");
    assert_eq!(tx.fees, "1000000");
    assert_eq!(tx.deposit, "0");
    assert_eq!(tx.withdrawal_count, 0);
    assert_eq!(tx.mir_cert_count, 0);
    assert_eq!(tx.delegation_count, 0);
    assert_eq!(tx.stake_cert_count, 0);
    assert_eq!(tx.pool_update_count, 0);
    assert_eq!(tx.pool_retire_count, 0);
    assert_eq!(tx.asset_mint_or_burn_count, 0);
    assert_eq!(tx.redeemer_count, 0);
}

#[tokio::test]
async fn valid_tx_content_counts_its_body() {
    let (app, tx_hash, _) = app(true);
    let tx: TxContent = get_ok(&app, &format!("/txs/{tx_hash}")).await;

    assert!(tx.valid_contract);
    // one input and two outputs
    assert_eq!(tx.utxo_count, 3);
    assert_eq!(tx.output_amount[0].quantity, "2500000");
    assert_ne!(tx.deposit, "0");
    assert_eq!(tx.withdrawal_count, 1);
    assert_eq!(tx.delegation_count, 1);
    assert_eq!(tx.stake_cert_count, 1);
    assert_eq!(tx.pool_retire_count, 1);
    assert_eq!(tx.asset_mint_or_burn_count, 1);
    assert_eq!(tx.redeemer_count, 1);
}

#[tokio::test]
async fn invalid_tx_utxos_are_its_collateral_and_return() {
    let (app, tx_hash, funding) = app(false);
    let utxos: TxContentUtxo = get_ok(&app, &format!("/txs/{tx_hash}/utxos")).await;

    // db-sync lists the collateral input as a regular one, with its assets
    assert_eq!(utxos.inputs.len(), 1);
    let input = &utxos.inputs[0];
    assert_eq!(
        (input.tx_hash.as_str(), input.output_index),
        (funding.as_str(), 1)
    );
    assert!(!input.collateral);
    assert_eq!(input.reference, Some(false));
    assert_eq!(input.address, TestAddress::Carol.as_str());
    let units: Vec<_> = input.amount.iter().map(|x| x.unit.as_str()).collect();
    assert_eq!(
        units,
        ["lovelace", &format!("{}434f494e", hex::encode(POLICY))]
    );

    // and the collateral return as a regular output after the body's two
    assert_eq!(utxos.outputs.len(), 1);
    let output = &utxos.outputs[0];
    assert_eq!(output.output_index, 2);
    assert!(!output.collateral);
    assert_eq!(output.address, TestAddress::Alice.as_str());
    assert_eq!(output.amount[0].quantity, "4000000");
}

#[tokio::test]
async fn valid_tx_utxos_flag_collateral_and_reference() {
    let (app, tx_hash, funding) = app(true);
    let utxos: TxContentUtxo = get_ok(&app, &format!("/txs/{tx_hash}/utxos")).await;

    let inputs: Vec<_> = utxos
        .inputs
        .iter()
        .map(|x| (x.output_index, x.collateral, x.reference, x.amount.len()))
        .collect();
    assert_eq!(
        inputs,
        [
            (2, false, Some(true), 1),
            (0, false, Some(false), 1),
            (1, true, Some(false), 1)
        ]
    );
    assert!(utxos.inputs.iter().all(|x| x.tx_hash == funding));

    let outputs: Vec<_> = utxos
        .outputs
        .iter()
        .map(|x| (x.output_index, x.collateral))
        .collect();
    assert_eq!(outputs, [(0, false), (1, false), (2, true)]);
}

const BODY_ROUTES: [&str; 10] = [
    "withdrawals",
    "redeemers",
    "delegations",
    "stakes",
    "mirs",
    "pool_updates",
    "pool_retires",
    "metadata",
    "metadata/cbor",
    "required_signers",
];

#[tokio::test]
async fn invalid_tx_body_routes_are_empty() {
    let (app, tx_hash, _) = app(false);

    for route in BODY_ROUTES {
        let items: Vec<serde_json::Value> = get_ok(&app, &format!("/txs/{tx_hash}/{route}")).await;
        assert!(items.is_empty(), "{route}: {items:?}");
    }
}

#[tokio::test]
async fn valid_tx_body_routes_list_the_body() {
    let (app, tx_hash, _) = app(true);

    for route in BODY_ROUTES {
        let items: Vec<serde_json::Value> = get_ok(&app, &format!("/txs/{tx_hash}/{route}")).await;
        // a Conway tx carries no MIR, and it registers no pool
        let expected = usize::from(!matches!(route, "mirs" | "pool_updates"));
        assert_eq!(items.len(), expected, "{route}: {items:?}");
    }
}
