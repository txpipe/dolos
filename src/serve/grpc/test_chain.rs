//! A chain with datums for the gRPC query tests ([`datum_chain`]).

use std::sync::Arc;

use dolos_core::{config::CustomUtxo, sync::SyncExt as _, TxoRef};
use dolos_testing::{
    blocks::{empty_witness_set, make_conway_block_with_witnessed_txs_at},
    toy_domain::ToyDomain,
};
use pallas::{
    codec::{
        minicbor,
        utils::{Int, KeepRaw, NonEmptySet, Set},
    },
    crypto::hash::Hash,
    ledger::{
        addresses::{Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart},
        primitives::{
            conway::{
                DatumOption, PlutusData, PostAlonzoTransactionOutput, TransactionBody,
                TransactionInput, TransactionOutput, Value, WitnessSet,
            },
            BigInt, Constr, MaybeIndefArray,
        },
        traverse::{ComputeHash as _, Era},
    },
};

const ADA: u64 = 1_000_000;

const SEED: [u8; 32] = [0xee; 32];

pub struct DatumChain {
    pub domain: ToyDomain,
    /// A datum a live UTxO references, which the state holds.
    pub live: (Hash<32>, Vec<u8>),
    /// A datum whose only UTxO the chain spent, which only a block holds.
    pub spent: (Hash<32>, Vec<u8>),
    /// A hash no datum on the chain has.
    pub unknown: Hash<32>,
}

fn address() -> Vec<u8> {
    shelley_address(0x01, None)
}

fn shelley_address(payment: u8, stake: Option<u8>) -> Vec<u8> {
    ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::Key([payment; 28].into()),
        stake
            .map(|stake| ShelleyDelegationPart::Key([stake; 28].into()))
            .unwrap_or(ShelleyDelegationPart::Null),
    )
    .to_vec()
}

fn plain_output(address: Vec<u8>) -> Vec<u8> {
    minicbor::to_vec(TransactionOutput::PostAlonzo(KeepRaw::from(
        PostAlonzoTransactionOutput {
            address: address.into(),
            value: Value::Coin(10 * ADA),
            datum_option: None,
            script_ref: None,
        },
    )))
    .unwrap()
}

fn configured(utxos: impl IntoIterator<Item = Vec<u8>>) -> ToyDomain {
    let mut config = dolos_cardano::CardanoLogicConfig::default();

    for (index, address) in utxos.into_iter().enumerate() {
        config.custom_utxos.push(CustomUtxo {
            ref_: TxoRef(SEED.into(), index as u32),
            era: Some(Era::Conway.into()),
            cbor: plain_output(address),
        });
    }

    ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        config,
        None,
        None,
    )
}

fn int(value: i64) -> PlutusData {
    PlutusData::BigInt(BigInt::Int(Int::from(value)))
}

fn body(input: TxoRef, datum: Option<Hash<32>>) -> TransactionBody<'static> {
    TransactionBody {
        inputs: Set::from(vec![TransactionInput {
            transaction_id: input.0,
            index: input.1 as u64,
        }]),
        outputs: vec![TransactionOutput::PostAlonzo(KeepRaw::from(
            PostAlonzoTransactionOutput {
                address: address().into(),
                value: Value::Coin(2 * ADA),
                datum_option: datum.map(|hash| KeepRaw::from(DatumOption::Hash(hash))),
                script_ref: None,
            },
        ))],
        fee: 100_000,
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

/// A tx from `input` to an output locked by `datum`'s hash, witnessing it.
fn lock(
    input: TxoRef,
    datum: &PlutusData,
) -> (TransactionBody<'static>, WitnessSet<'static>, bool) {
    let witness_set = WitnessSet {
        plutus_data: Some(KeepRaw::from(
            NonEmptySet::try_from(vec![KeepRaw::from(datum.clone())]).unwrap(),
        )),
        ..empty_witness_set()
    };

    (body(input, Some(datum.compute_hash())), witness_set, true)
}

/// A chain with datums: one a live UTxO still references, one whose UTxO
/// the chain spent, so only the archive's blocks carry it, and one hash the
/// chain never saw.
pub fn datum_chain() -> DatumChain {
    let domain = configured([address(), address()]);

    let live = int(42);
    let spent = PlutusData::Constr(Constr {
        tag: 121,
        any_constructor: None,
        fields: MaybeIndefArray::Indef(vec![int(7), PlutusData::BoundedBytes(vec![1, 2].into())]),
    });

    let locking_live = lock(TxoRef(SEED.into(), 0), &live);
    let locking_spent = lock(TxoRef(SEED.into(), 1), &spent);
    let spending = (
        body(TxoRef(locking_spent.0.compute_hash(), 0), None),
        empty_witness_set(),
        true,
    );

    let (first, raw) = make_conway_block_with_witnessed_txs_at(
        10,
        0,
        None,
        vec![locking_live, locking_spent],
        None,
    );
    domain.roll_forward(raw).unwrap();

    let (_, raw) =
        make_conway_block_with_witnessed_txs_at(20, 1, first.hash(), vec![spending], None);
    domain.roll_forward(raw).unwrap();

    DatumChain {
        domain,
        live: (live.compute_hash(), minicbor::to_vec(&live).unwrap()),
        spent: (spent.compute_hash(), minicbor::to_vec(&spent).unwrap()),
        unknown: Hash::new([0xab; 32]),
    }
}
