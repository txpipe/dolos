//! The `delegation_part` of a UTxO RPC address pattern, as the stake index
//! keys it.

use pallas::{
    crypto::hash::Hash,
    ledger::addresses::{Network, StakeAddress, StakePayload},
};

/// The stake index keys a `delegation_part` names.
///
/// The spec makes `delegation_part` the delegation part of an address: for a
/// base address, the 28-byte hash of its stake credential, which is what
/// `WatchTx` matches. The stake index keys a UTxO by its reward address
/// instead: a header byte holding the credential kind and the network, then
/// the hash. The hash alone says neither, so it names the reward address of
/// each kind on each network; the ones the UTxOs don't have miss the index.
///
/// Anything else, a reward address included, names the key it is, so a
/// client that sends the reward address keeps the answer it had.
pub(crate) fn stake_index_keys(delegation_part: &[u8]) -> Vec<Vec<u8>> {
    let Ok(hash) = <[u8; 28]>::try_from(delegation_part) else {
        return vec![delegation_part.to_vec()];
    };

    let hash = Hash::from(hash);

    [Network::Testnet, Network::Mainnet]
        .into_iter()
        .flat_map(|network| {
            [StakePayload::Stake(hash), StakePayload::Script(hash)]
                .map(|payload| StakeAddress::new(network, payload).to_vec())
        })
        .collect()
}

/// UTxOs at delegated and undelegated addresses, for the `search_utxos`
/// delegation tests of both API versions.
#[cfg(test)]
pub(crate) mod fixture {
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

    const SEED: [u8; 32] = [0xee; 32];

    /// The payment key hash every fixture UTxO pays to.
    pub const PAYMENT: [u8; 28] = [0x0a; 28];
    /// The stake key hash [`Fixture::by_key`] delegates to.
    pub const STAKE_KEY: [u8; 28] = [0x5e; 28];
    /// The stake script hash [`Fixture::by_script`] delegates to.
    pub const STAKE_SCRIPT: [u8; 28] = [0x5c; 28];

    pub struct Fixture {
        pub domain: ToyDomain,
        /// Delegated to the stake key [`STAKE_KEY`].
        pub by_key: TxoRef,
        /// Delegated to the stake script [`STAKE_SCRIPT`].
        pub by_script: TxoRef,
        /// Not delegated.
        pub undelegated: TxoRef,
    }

    fn address(delegation: ShelleyDelegationPart) -> Vec<u8> {
        ShelleyAddress::new(
            Network::Testnet,
            ShelleyPaymentPart::Key(PAYMENT.into()),
            delegation,
        )
        .to_vec()
    }

    fn output(address: Vec<u8>) -> Vec<u8> {
        minicbor::to_vec(TransactionOutput::PostAlonzo(KeepRaw::from(
            PostAlonzoTransactionOutput {
                address: address.into(),
                value: Value::Coin(10_000_000),
                datum_option: None,
                script_ref: None,
            },
        )))
        .unwrap()
    }

    pub fn fixture() -> Fixture {
        let addresses = [
            address(ShelleyDelegationPart::Key(STAKE_KEY.into())),
            address(ShelleyDelegationPart::Script(STAKE_SCRIPT.into())),
            address(ShelleyDelegationPart::Null),
        ];

        let mut config = dolos_cardano::CardanoLogicConfig::default();

        for (index, address) in addresses.into_iter().enumerate() {
            config.custom_utxos.push(CustomUtxo {
                ref_: TxoRef(SEED.into(), index as u32),
                era: Some(Era::Conway.into()),
                cbor: output(address),
            });
        }

        let domain = ToyDomain::new_with_genesis_and_config(
            Arc::new(dolos_cardano::include::preview::load()),
            config,
            None,
            None,
        );

        Fixture {
            domain,
            by_key: TxoRef(SEED.into(), 0),
            by_script: TxoRef(SEED.into(), 1),
            undelegated: TxoRef(SEED.into(), 2),
        }
    }

    /// The reward address the stake index keys a fixture UTxO delegated to
    /// `payload` by.
    pub fn reward_address(payload: pallas::ledger::addresses::StakePayload) -> Vec<u8> {
        pallas::ledger::addresses::StakeAddress::new(Network::Testnet, payload).to_vec()
    }
}

#[cfg(test)]
mod tests {
    use pallas::ledger::addresses::{
        Address, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
    };

    use super::*;

    /// One of the keys a delegation hash names is the one the stake index
    /// gives a base address delegated to it, whatever its kind and network.
    #[test]
    fn a_hash_names_the_reward_address_of_every_base_address_delegated_to_it() {
        let hash = Hash::from([0x5e; 28]);

        for network in [Network::Testnet, Network::Mainnet] {
            for delegation in [
                ShelleyDelegationPart::Key(hash),
                ShelleyDelegationPart::Script(hash),
            ] {
                let address = ShelleyAddress::new(
                    network,
                    ShelleyPaymentPart::Key([0x0a; 28].into()),
                    delegation,
                );

                let indexed =
                    dolos_cardano::pallas_extras::shelley_address_to_stake_address(&address)
                        .unwrap()
                        .to_vec();

                assert_eq!(address.delegation().to_vec(), hash.to_vec());
                assert!(stake_index_keys(hash.as_ref()).contains(&indexed));
            }
        }
    }

    #[test]
    fn a_reward_address_names_itself() {
        let reward = StakeAddress::new(Network::Testnet, StakePayload::Stake([0x5e; 28].into()));
        let bytes = reward.to_vec();

        assert!(matches!(Address::from_bytes(&bytes), Ok(Address::Stake(_))));
        assert_eq!(stake_index_keys(&bytes), vec![bytes]);
    }
}
