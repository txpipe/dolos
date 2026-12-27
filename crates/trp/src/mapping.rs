use std::sync::Arc;

use tx3_resolver::{Expression, StructExpr};

use dolos_core::{EraCbor, TxoRef, UtxoValue};
use pallas::{
    codec::{minicbor, utils::KeyValuePairs},
    ledger::{
        primitives::{
            conway::{self, DatumOption},
            dijkstra, BigInt, Constr, PlutusData,
        },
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
            MultiEraScriptRef::Conway(_) => Some(Expression::Bytes(script_ref.encode())),
            MultiEraScriptRef::Dijkstra(ref dijkstra_ref) => match dijkstra_ref.as_ref() {
                dijkstra::ScriptRef::PlutusV1Script(_)
                | dijkstra::ScriptRef::PlutusV2Script(_)
                | dijkstra::ScriptRef::PlutusV3Script(_) => {
                    Some(Expression::Bytes(script_ref.encode()))
                }
                // `tx3-cardano` 0.23.0 decodes reference scripts as `conway::ScriptRef`,
                // so omit Dijkstra-only native scripts (e.g. `ScriptRequireGuard`).
                dijkstra::ScriptRef::NativeScript(_) => {
                    let bytes = script_ref.encode();
                    let supported = minicbor::decode::<conway::ScriptRef>(&bytes).is_ok();
                    supported.then_some(Expression::Bytes(bytes))
                }
                // `tx3-cardano` 0.23.0 cannot decode Plutus V4 `ScriptRef` (tag 4).
                dijkstra::ScriptRef::PlutusV4Script(_) => None,
            },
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
            utils::{Bytes, CborWrap, KeepRaw},
        },
        crypto::hash::Hash,
        ledger::primitives::{
            conway::{self, PostAlonzoTransactionOutput, Value},
            dijkstra, PlutusScript, StakeCredential,
        },
    };
    use std::collections::{HashMap, HashSet};
    use tx3_resolver::{
        trp::{parse_resolve_request, ResolveParams},
        UtxoPattern, UtxoRef, UtxoSet, UtxoStore,
    };

    fn dijkstra_utxo_value(
        address: Vec<u8>,
        script_ref: dijkstra::ScriptRef<'static>,
    ) -> Arc<UtxoValue> {
        let out_cbor = minicbor::to_vec(dijkstra::PostAlonzoTransactionOutput {
            address: address.into(),
            value: dijkstra::Value::Coin(2_000_000),
            datum_option: None,
            script_ref: Some(CborWrap(script_ref)),
        })
        .unwrap();
        Arc::new(UtxoValue::new(
            EraCbor(u16::from(Era::Dijkstra), out_cbor),
            None,
        ))
    }

    fn v4_script_ref() -> dijkstra::ScriptRef<'static> {
        dijkstra::ScriptRef::PlutusV4Script(PlutusScript::<4>(Bytes::from(vec![0xd8, 0x79, 0x80])))
    }

    fn guard_native_script_ref() -> dijkstra::ScriptRef<'static> {
        dijkstra::ScriptRef::NativeScript(KeepRaw::from(
            dijkstra::NativeScript::ScriptRequireGuard(StakeCredential::AddrKeyhash(Hash::from(
                [0x11; 28],
            ))),
        ))
    }

    fn nested_guard_native_script_ref() -> dijkstra::ScriptRef<'static> {
        let inner = dijkstra::NativeScript::ScriptRequireGuard(StakeCredential::AddrKeyhash(
            Hash::from([0x22; 28]),
        ));
        dijkstra::ScriptRef::NativeScript(KeepRaw::from(dijkstra::NativeScript::ScriptAll(vec![
            inner,
        ])))
    }

    fn conway_compatible_native_script_ref() -> dijkstra::ScriptRef<'static> {
        dijkstra::ScriptRef::NativeScript(KeepRaw::from(dijkstra::NativeScript::InvalidBefore(9)))
    }

    #[test]
    fn into_tx3_utxo_preserves_supported_and_omits_unsupported_script_refs() {
        let addr = vec![0x60; 29];
        let v2_script = conway::ScriptRef::PlutusV2Script(PlutusScript::<2>(Bytes::from(vec![
            0x4d, 0x01, 0x00,
        ])));
        let v2_cbor = minicbor::to_vec(&v2_script).unwrap();
        let conway_out = minicbor::to_vec(PostAlonzoTransactionOutput {
            address: addr.clone().into(),
            value: Value::Coin(2_000_000),
            datum_option: None,
            script_ref: Some(CborWrap(v2_script)),
        })
        .unwrap();

        let dijkstra_v2 =
            dijkstra::ScriptRef::PlutusV2Script(PlutusScript::<2>(Bytes::from(vec![
                0x4d, 0x01, 0x00,
            ])));
        let dijkstra_v2_cbor = minicbor::to_vec(&dijkstra_v2).unwrap();

        let dijkstra_native = conway_compatible_native_script_ref();
        let dijkstra_native_cbor = minicbor::to_vec(&dijkstra_native).unwrap();

        for (utxo_val, expected_script_cbor) in [
            (
                Arc::new(UtxoValue::new(
                    EraCbor(u16::from(Era::Conway), conway_out),
                    None,
                )),
                v2_cbor,
            ),
            (
                dijkstra_utxo_value(addr.clone(), dijkstra_v2),
                dijkstra_v2_cbor,
            ),
            (
                dijkstra_utxo_value(addr.clone(), dijkstra_native),
                dijkstra_native_cbor,
            ),
        ] {
            let utxo = into_tx3_utxo(TxoRef(Hash::from([0xaa; 32]), 0), utxo_val).unwrap();
            let expr = utxo.script.expect("supported script_ref must be preserved");
            assert_eq!(expr, Expression::Bytes(expected_script_cbor));
            assert!(
                tx3_cardano::coercion::expr_into_script_ref(&expr).is_ok(),
                "preserved script_ref must decode in tx3-cardano"
            );
        }

        for unsupported in [
            v4_script_ref(),
            guard_native_script_ref(),
            nested_guard_native_script_ref(),
        ] {
            let raw_cbor = minicbor::to_vec(&unsupported).unwrap();
            assert!(
                tx3_cardano::coercion::expr_into_script_ref(&Expression::Bytes(raw_cbor)).is_err(),
                "confirm tx3-cardano rejects unsupported Dijkstra ScriptRef"
            );

            let utxo = into_tx3_utxo(
                TxoRef(Hash::from([0xbb; 32]), 0),
                dijkstra_utxo_value(addr.clone(), unsupported),
            )
            .unwrap();
            assert_eq!(utxo.script, None);
        }
    }

    struct InMemoryUtxoStore {
        utxos: HashMap<UtxoRef, tx3_resolver::Utxo>,
    }

    impl UtxoStore for InMemoryUtxoStore {
        async fn narrow_refs(
            &self,
            pattern: UtxoPattern<'_>,
        ) -> Result<HashSet<UtxoRef>, tx3_resolver::Error> {
            let refs = match pattern {
                UtxoPattern::ByAddress(target) => self
                    .utxos
                    .iter()
                    .filter(|(_, u)| u.address.as_slice() == target)
                    .map(|(r, _)| r.clone())
                    .collect(),
                _ => HashSet::new(),
            };
            Ok(refs)
        }

        async fn fetch_utxos(
            &self,
            refs: HashSet<UtxoRef>,
        ) -> Result<UtxoSet, tx3_resolver::Error> {
            let mut set = UtxoSet::new();
            for r in refs {
                if let Some(u) = self.utxos.get(&r) {
                    set.insert(u.clone());
                }
            }
            Ok(set)
        }
    }

    fn encode_cbor_u8_array(enc: &mut minicbor::Encoder<&mut Vec<u8>>, bytes: &[u8]) {
        enc.array(bytes.len() as u64).unwrap();
        for &b in bytes {
            enc.u8(b).unwrap();
        }
    }

    fn encode_address_query(enc: &mut minicbor::Encoder<&mut Vec<u8>>, name: &str, addr: &[u8]) {
        enc.map(1).unwrap().str("EvalParam").unwrap();
        enc.map(1).unwrap().str("ExpectInput").unwrap();
        enc.array(2).unwrap().str(name).unwrap();
        enc.map(5).unwrap();
        enc.str("address")
            .unwrap()
            .map(1)
            .unwrap()
            .str("Address")
            .unwrap();
        encode_cbor_u8_array(enc, addr);
        enc.str("min_amount").unwrap().str("None").unwrap();
        enc.str("ref").unwrap().str("None").unwrap();
        enc.str("many").unwrap().bool(false).unwrap();
        enc.str("collateral").unwrap().bool(false).unwrap();
    }

    fn no_redeemer_tir_hex(spend_addr: &[u8], ref_addr: &[u8]) -> String {
        let mut buf = Vec::new();
        let mut enc = minicbor::Encoder::new(&mut buf);
        enc.map(11).unwrap();
        // fees: 0 lovelace
        enc.str("fees")
            .unwrap()
            .map(1)
            .unwrap()
            .str("Assets")
            .unwrap();
        enc.array(1).unwrap().map(3).unwrap();
        enc.str("policy").unwrap().str("None").unwrap();
        enc.str("asset_name").unwrap().str("None").unwrap();
        enc.str("amount")
            .unwrap()
            .map(1)
            .unwrap()
            .str("Number")
            .unwrap()
            .i64(0)
            .unwrap();
        // references: one address query
        enc.str("references").unwrap().array(1).unwrap();
        encode_address_query(&mut enc, "ref_in", ref_addr);
        // inputs: one key-controlled spending input without redeemer
        enc.str("inputs").unwrap().array(1).unwrap().map(3).unwrap();
        enc.str("name").unwrap().str("spend_in").unwrap();
        enc.str("utxos").unwrap();
        encode_address_query(&mut enc, "spend_in", spend_addr);
        enc.str("redeemer").unwrap().str("None").unwrap();
        // empty remaining sections
        enc.str("outputs").unwrap().array(0).unwrap();
        enc.str("validity").unwrap().null().unwrap();
        enc.str("mints").unwrap().array(0).unwrap();
        enc.str("burns").unwrap().array(0).unwrap();
        enc.str("adhoc").unwrap().array(0).unwrap();
        enc.str("collateral").unwrap().array(0).unwrap();
        enc.str("signers").unwrap().null().unwrap();
        enc.str("metadata").unwrap().array(0).unwrap();
        hex::encode(buf)
    }

    fn test_compiler() -> tx3_cardano::Compiler {
        let pparams = tx3_cardano::PParams {
            network: tx3_cardano::Network::Testnet,
            min_fee_coefficient: 44,
            min_fee_constant: 155_381,
            coins_per_utxo_byte: 4_310,
            cost_models: HashMap::from([(0, vec![0; 166]), (1, vec![0; 175]), (2, vec![0; 251])]),
        };
        tx3_cardano::Compiler::new(
            pparams,
            tx3_cardano::Config { extra_fees: None },
            tx3_cardano::ChainPoint {
                slot: 100,
                hash: vec![0; 32],
                timestamp: 0,
            },
        )
    }

    #[tokio::test]
    async fn resolve_tx_handles_dijkstra_reference_scripts_without_redeemers() {
        let spend_addr = vec![0x60; 29];
        let mut ref_addr = vec![0x60; 29];
        ref_addr[1] = 0x01;

        let tir_hex = no_redeemer_tir_hex(&spend_addr, &ref_addr);
        let params: ResolveParams = serde_json::from_value(serde_json::json!({
            "tir": {
                "version": "v1beta0",
                "content": tir_hex,
                "encoding": "hex"
            },
            "args": {},
            "env": {}
        }))
        .unwrap();

        let dijkstra_v2 =
            dijkstra::ScriptRef::PlutusV2Script(PlutusScript::<2>(Bytes::from(vec![
                0x4d, 0x01, 0x00,
            ])));

        let cases = [
            (v4_script_ref(), guard_native_script_ref(), false),
            (guard_native_script_ref(), v4_script_ref(), false),
            (dijkstra_v2, conway_compatible_native_script_ref(), true),
        ];

        for (i, (spend_ref, ref_script, expect_preserved)) in cases.into_iter().enumerate() {
            let spend_utxo = into_tx3_utxo(
                TxoRef(Hash::from([0x10 + i as u8; 32]), 0),
                dijkstra_utxo_value(spend_addr.clone(), spend_ref),
            )
            .unwrap();
            let ref_utxo = into_tx3_utxo(
                TxoRef(Hash::from([0x20 + i as u8; 32]), 0),
                dijkstra_utxo_value(ref_addr.clone(), ref_script),
            )
            .unwrap();

            assert_eq!(spend_utxo.script.is_some(), expect_preserved);
            assert_eq!(ref_utxo.script.is_some(), expect_preserved);

            let store = InMemoryUtxoStore {
                utxos: HashMap::from([
                    (spend_utxo.r#ref.clone(), spend_utxo),
                    (ref_utxo.r#ref.clone(), ref_utxo),
                ]),
            };

            let (tir, args) = parse_resolve_request(params.clone()).unwrap();
            let mut compiler = test_compiler();
            let compiled = tx3_resolver::resolve_tx(tir, &args, &mut compiler, &store, 3)
                .await
                .unwrap_or_else(|e| panic!("case {i} failed to resolve: {e}"));

            let decoded = pallas::ledger::traverse::MultiEraTx::decode(&compiled.payload).unwrap();
            assert_eq!(decoded.inputs().len(), 1);
            assert_eq!(decoded.reference_inputs().len(), 1);
        }
    }
}
