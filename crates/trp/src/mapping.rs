use std::sync::Arc;

use tx3_resolver::{Expression, StructExpr};

use dolos_core::{EraCbor, TxoRef, UtxoValue};
use pallas::{
    codec::utils::KeyValuePairs,
    ledger::{
        primitives::{conway::DatumOption, BigInt, Constr, PlutusData},
        traverse::{
            Era, MultiEraAsset, MultiEraOutput, MultiEraPolicyAssets, MultiEraScriptRef,
            MultiEraValue,
        },
    },
};

fn map_custom_asset(asset: &MultiEraAsset) -> tx3_resolver::CanonicalAssets {
    let policy = asset.policy().as_slice();
    let asset_name = asset.name();
    let amount = asset.any_coin();

    tx3_resolver::CanonicalAssets::from_defined_asset(policy, asset_name, amount)
}

fn map_policy_assets(assets: &MultiEraPolicyAssets) -> tx3_resolver::CanonicalAssets {
    let all = tx3_resolver::CanonicalAssets::empty();

    let all = assets
        .assets()
        .iter()
        .map(map_custom_asset)
        .fold(all, |acc, x| acc + x);

    all
}

fn map_assets(value: &MultiEraValue<'_>) -> tx3_resolver::CanonicalAssets {
    let naked = tx3_resolver::CanonicalAssets::from_naked_amount(value.coin() as i128);

    let all = value
        .assets()
        .iter()
        .map(map_policy_assets)
        .fold(naked, |acc, x| acc + x);

    all
}

fn map_big_int(x: &BigInt) -> Expression {
    match x {
        BigInt::Int(x) => Expression::Number((*x).into()),
        BigInt::BigUInt(bounded_bytes) => {
            // Convert bytes to big-endian integer
            let mut result = 0i128;
            for &byte in bounded_bytes.iter() {
                result = (result << 8) | (byte as i128);
            }
            Expression::Number(result)
        }
        BigInt::BigNInt(bounded_bytes) => {
            // Convert bytes to big-endian integer and negate
            let mut result = 0i128;
            for &byte in bounded_bytes.iter() {
                result = (result << 8) | (byte as i128);
            }
            Expression::Number(-result)
        }
    }
}

fn map_constr(x: &Constr<PlutusData>) -> Expression {
    Expression::Struct(StructExpr {
        constructor: x.constructor_value().unwrap_or_default() as usize,
        fields: x.fields.iter().map(map_datum).collect(),
    })
}

fn map_array(x: &[PlutusData]) -> Expression {
    Expression::List(x.iter().map(map_datum).collect())
}

fn map_map(x: &KeyValuePairs<PlutusData, PlutusData>) -> Expression {
    Expression::Map(
        x.iter()
            .map(|(k, v)| (map_datum(k), map_datum(v)))
            .collect(),
    )
}

fn map_datum(datum: &PlutusData) -> Expression {
    match datum {
        PlutusData::Constr(x) => map_constr(x),
        PlutusData::Map(x) => map_map(x),
        PlutusData::BigInt(x) => map_big_int(x),
        PlutusData::BoundedBytes(x) => Expression::Bytes(x.to_vec()),
        PlutusData::Array(x) => map_array(x),
    }
}

pub fn from_tx3_utxoref(r#ref: tx3_resolver::UtxoRef) -> TxoRef {
    let txid = dolos_cardano::pallas::crypto::hash::Hash::from(r#ref.txid.as_slice());

    TxoRef(txid, r#ref.index)
}

pub fn into_tx3_utxoref(txoref: TxoRef) -> tx3_resolver::UtxoRef {
    tx3_resolver::UtxoRef {
        txid: txoref.0.to_vec(),
        index: txoref.1,
    }
}

pub fn into_tx3_utxo(
    txoref: TxoRef,
    utxo: Arc<UtxoValue>,
) -> Result<tx3_resolver::Utxo, Box<tx3_resolver::Error>> {
    let r#ref = into_tx3_utxoref(txoref);

    let EraCbor(era, cbor) = &utxo.output;

    let era = Era::try_from(*era).map_err(|e| tx3_resolver::Error::StoreError(e.to_string()))?;

    let parsed = MultiEraOutput::decode(era, cbor)
        .map_err(|e| tx3_resolver::Error::StoreError(e.to_string()))?;

    let address = parsed
        .address()
        .map_err(|e| tx3_resolver::Error::StoreError(e.to_string()))?
        .to_vec();

    let assets = map_assets(&parsed.value());

    let datum = match parsed.datum() {
        Some(DatumOption::Data(x)) => Some(map_datum(&x.0)),
        _ => None,
    };

    // Carry the full tagged `ScriptRef` CBOR (the `[tag, body]` array) so the
    // compiler can read the reference script's Plutus language directly from
    // its tag. We must NOT store only the inner script body, which would drop
    // the language tag.
    let script = parsed
        .multi_era_script_ref()
        .and_then(|script_ref| match script_ref {
            MultiEraScriptRef::Conway(_) | MultiEraScriptRef::Dijkstra(_) => {
                Some(Expression::Bytes(script_ref.encode()))
            }
            // `MultiEraScriptRef` is `#[non_exhaustive]`; skip unknown future eras.
            _ => None,
        });

    Ok(tx3_resolver::Utxo {
        r#ref,
        address,
        datum,
        assets,
        script,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use pallas::{
        codec::{
            minicbor,
            utils::{Bytes, CborWrap},
        },
        crypto::hash::Hash,
        ledger::primitives::{
            conway::{self, PostAlonzoTransactionOutput, Value},
            dijkstra, PlutusScript,
        },
    };

    #[test]
    fn into_tx3_utxo_preserves_conway_and_dijkstra_script_ref_cbor() {
        let v2_script = conway::ScriptRef::PlutusV2Script(PlutusScript::<2>(Bytes::from(vec![
            0x4d, 0x01, 0x00,
        ])));
        let v2_cbor = minicbor::to_vec(&v2_script).unwrap();
        let conway_out = minicbor::to_vec(PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(2_000_000),
            datum_option: None,
            script_ref: Some(CborWrap(v2_script)),
        })
        .unwrap();

        let v4_script = dijkstra::ScriptRef::PlutusV4Script(PlutusScript::<4>(Bytes::from(vec![
            0xd8, 0x79, 0x80,
        ])));
        let v4_cbor = minicbor::to_vec(&v4_script).unwrap();
        let dijkstra_out = minicbor::to_vec(dijkstra::PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: dijkstra::Value::Coin(2_000_000),
            datum_option: None,
            script_ref: Some(CborWrap(v4_script)),
        })
        .unwrap();

        for (era, out_cbor, expected_script_cbor) in [
            (u16::from(Era::Conway), conway_out, v2_cbor),
            (u16::from(Era::Dijkstra), dijkstra_out, v4_cbor),
        ] {
            let utxo = into_tx3_utxo(
                TxoRef(Hash::from([0xaa; 32]), 0),
                Arc::new(UtxoValue::new(EraCbor(era, out_cbor), None)),
            )
            .unwrap();
            assert_eq!(utxo.script, Some(Expression::Bytes(expected_script_cbor)));
        }
    }
}
