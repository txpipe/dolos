//! UTxOs at a few addresses for the gRPC query tests ([`address_chain`]).

use std::sync::Arc;

use dolos_core::{config::CustomUtxo, TxoRef};
use dolos_testing::toy_domain::ToyDomain;
use pallas::{
    codec::{minicbor, utils::KeepRaw},
    ledger::{
        addresses::{Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart},
        primitives::conway::{PostAlonzoTransactionOutput, TransactionOutput, Value},
        traverse::Era,
    },
};

const ADA: u64 = 1_000_000;

const SEED: [u8; 32] = [0xee; 32];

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

/// Payment key hashes the [`address_chain`] UTxOs pay to.
pub const PAYMENT_A: [u8; 28] = [0x0a; 28];
pub const PAYMENT_B: [u8; 28] = [0x0b; 28];

pub struct AddressChain {
    pub domain: ToyDomain,
    /// Pays to [`PAYMENT_A`], with no delegation.
    pub a: TxoRef,
    /// Pays to [`PAYMENT_A`], delegated: at [`Self::a_delegated_address`].
    pub a_delegated: TxoRef,
    pub a_delegated_address: Vec<u8>,
    /// Pays to [`PAYMENT_B`].
    pub b: TxoRef,
}

/// A domain whose UTxO set is three configured UTxOs: two paying to
/// [`PAYMENT_A`], one of them delegated, and one paying to [`PAYMENT_B`].
pub fn address_chain() -> AddressChain {
    let a_delegated_address = shelley_address(0x0a, Some(0x5e));

    let domain = configured([
        shelley_address(0x0a, None),
        a_delegated_address.clone(),
        shelley_address(0x0b, None),
    ]);

    AddressChain {
        domain,
        a: TxoRef(SEED.into(), 0),
        a_delegated: TxoRef(SEED.into(), 1),
        a_delegated_address,
        b: TxoRef(SEED.into(), 2),
    }
}
