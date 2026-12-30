//! The `/scripts` routes: the script and datum hash parsing the endpoints
//! share.

use pallas::crypto::hash::Hash;
use reqwest::StatusCode;

use crate::mapping::has_uppercase_hex;

mod all;
mod by_datum_hash;
mod by_datum_hash_cbor;
mod by_hash;
mod by_hash_cbor;
mod by_hash_json;
mod by_hash_redeemers;
mod by_hash_utxos;

pub use all::all;
pub use by_datum_hash::by_datum_hash;
pub use by_datum_hash_cbor::by_datum_hash_cbor;
pub use by_hash::by_hash;
pub use by_hash_cbor::by_hash_cbor;
pub use by_hash_json::by_hash_json;
pub use by_hash_redeemers::by_hash_redeemers;
pub use by_hash_utxos::by_hash_utxos;

/// A script or datum hash that is not lowercase hex of its length names
/// nothing, so it is Blockfrost's `404`.
fn parse_script_hash(script_hash: &str) -> Result<Hash<28>, StatusCode> {
    if script_hash.len() != 56 || has_uppercase_hex(script_hash) {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Hash::<28>::from(
        hex::decode(script_hash)
            .map_err(|_| StatusCode::NOT_FOUND)?
            .as_slice(),
    ))
}

fn parse_datum_hash(datum_hash: &str) -> Result<Hash<32>, StatusCode> {
    if datum_hash.len() != 64 || has_uppercase_hex(datum_hash) {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Hash::<32>::from(
        hex::decode(datum_hash)
            .map_err(|_| StatusCode::NOT_FOUND)?
            .as_slice(),
    ))
}

#[cfg(test)]
pub(super) mod testing {
    pub use crate::test_support::assert_status;
    use crate::test_support::TestApp;

    pub fn fixture_app() -> TestApp {
        TestApp::new()
    }

    pub fn invalid_script_hash() -> &'static str {
        "not-a-script-hash"
    }

    pub fn missing_script_hash() -> &'static str {
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
    }

    pub fn invalid_datum_hash() -> &'static str {
        "not-a-datum-hash"
    }

    pub fn missing_datum_hash() -> &'static str {
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
    }

    /// A `TestApp` whose archive also indexes a Dijkstra block carrying a
    /// PlutusV4 witness script and a Dijkstra `ScriptRequireGuard` native
    /// witness script. Returns `(app, plutus_v4_hash, dijkstra_native_hash)`.
    pub fn dijkstra_scripts_app() -> (TestApp, String, String) {
        use dolos_cardano::indexes::entities;
        use dolos_core::{ArchiveStore as _, ArchiveWriter as _, Domain as _};
        use dolos_testing::synthetic::SyntheticBlockConfig;
        use pallas::{
            codec::{
                minicbor,
                utils::{Bytes, KeepRaw, MaybeIndefArray, Nullable},
            },
            crypto::hash::Hash,
            ledger::{
                primitives::{dijkstra, PlutusScript, StakeCredential},
                traverse::ComputeHash,
            },
        };

        let v4 = PlutusScript::<4>(Bytes::from(vec![0xd8, 0x79, 0x80, 0x42]));
        let native = dijkstra::NativeScript::ScriptRequireGuard(StakeCredential::AddrKeyhash(
            Hash::from([0x11; 28]),
        ));
        let v4_hash = v4.compute_hash();
        let native_hash = native.compute_hash();

        let body = dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![]),
            outputs: MaybeIndefArray::Def(vec![]),
            fee: 0,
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
        };

        let witness_set = dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: dijkstra::NonEmptySet::from_vec(vec![KeepRaw::from(native)]),
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: None,
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: dijkstra::NonEmptySet::from_vec(vec![v4]),
        };

        let body_cbor = minicbor::to_vec(&body).unwrap();
        let body = minicbor::decode::<KeepRaw<'_, dijkstra::TransactionBody<'_>>>(&body_cbor)
            .unwrap()
            .to_owned();
        let tx_cbor = minicbor::to_vec(dijkstra::BlockTransaction {
            transaction_body: body,
            transaction_witness_set: KeepRaw::from(witness_set),
            auxiliary_data: Nullable::Null,
            success: true,
        })
        .unwrap();

        let slot = 900_000;
        let (point, block_cbor) = dolos_testing::blocks::make_dijkstra_block_with_raw_txs(
            slot,
            100,
            None,
            &[&tx_cbor],
            false,
            None,
        );

        let app = TestApp::new_with_cfg_and_setup(SyntheticBlockConfig::default(), |domain, _| {
            let writer = domain.archive().start_writer().unwrap();
            writer.apply(&point, &block_cbor).unwrap();
            writer
                .write_entity(entities::SCRIPT, v4_hash.as_slice(), slot)
                .unwrap();
            writer
                .write_entity(entities::SCRIPT, native_hash.as_slice(), slot)
                .unwrap();
            writer.commit().unwrap();
        });

        (app, v4_hash.to_string(), native_hash.to_string())
    }
}
