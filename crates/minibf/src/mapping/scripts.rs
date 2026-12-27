//! The script models the transaction and script routes share: a redeemer's
//! purpose and fee, and a datum in Blockfrost's JSON.

use axum::http::StatusCode;
use blockfrost_openapi::models::script_redeemers_inner::Purpose as ScriptRedeemerPurpose;
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::ToPrimitive;
use pallas::ledger::{
    primitives::{ExUnitPrices, ExUnits, PlutusData},
    traverse::MultiEraRedeemerTag,
};
use std::collections::HashMap;

use super::IntoModel;

/// The redeemer-to-script matching lives in `dolos_cardano::pallas_extras`:
/// the archive indexer uses it at index time, and this crate uses it at
/// query time.
pub use dolos_cardano::pallas_extras::redeemer_script_hash;

/// The Blockfrost purpose of a script redeemer. Same mapping as
/// [`super::txs::tx_redeemer_purpose`], distinct generated enum.
pub fn script_redeemer_purpose(tag: MultiEraRedeemerTag) -> Option<ScriptRedeemerPurpose> {
    match tag {
        MultiEraRedeemerTag::Spend => Some(ScriptRedeemerPurpose::Spend),
        MultiEraRedeemerTag::Mint => Some(ScriptRedeemerPurpose::Mint),
        MultiEraRedeemerTag::Cert => Some(ScriptRedeemerPurpose::Cert),
        MultiEraRedeemerTag::Reward => Some(ScriptRedeemerPurpose::Reward),
        MultiEraRedeemerTag::Vote => Some(ScriptRedeemerPurpose::Vote),
        MultiEraRedeemerTag::Propose => Some(ScriptRedeemerPurpose::Propose),
        // Blockfrost has no purpose value for Dijkstra's Guarding tag; leave it out.
        MultiEraRedeemerTag::Guarding => None,
        // `MultiEraRedeemerTag` is `#[non_exhaustive]`; leave unknown future tags out.
        _ => None,
    }
}

/// The fee to run a redeemer. The inputs are the redeemer's execution units
/// and the era's execution prices.
pub fn redeemer_fee(units: &ExUnits, prices: &ExUnitPrices) -> Result<u64, StatusCode> {
    let ExUnitPrices {
        mem_price,
        step_price,
    } = prices;

    // BigRational::new panics on a zero denominator
    if mem_price.denominator == 0 || step_price.denominator == 0 {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    let unit_mem = BigRational::from_integer(BigInt::from(units.mem));
    let unit_steps = BigRational::from_integer(BigInt::from(units.steps));

    let mem_price = BigRational::new(
        BigInt::from(mem_price.numerator),
        BigInt::from(mem_price.denominator),
    );

    let step_price = BigRational::new(
        BigInt::from(step_price.numerator),
        BigInt::from(step_price.denominator),
    );

    let mem_fee = unit_mem * mem_price;
    let step_fee = unit_steps * step_price;

    let fee = mem_fee + step_fee;

    let fee: u64 = fee
        .ceil()
        .to_integer()
        .try_into()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(fee)
}

/// An integer as a JSON number: exact within the `i64` and `u64` ranges, and
/// the nearest `f64` past them, the widest number `serde_json` holds here.
fn json_integer(value: &BigInt) -> Result<serde_json::Number, StatusCode> {
    if let Some(x) = value.to_i64() {
        return Ok(x.into());
    }

    if let Some(x) = value.to_u64() {
        return Ok(x.into());
    }

    value
        .to_f64()
        .and_then(serde_json::Number::from_f64)
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)
}

pub struct PlutusDataWrapper(pub PlutusData);
impl PlutusDataWrapper {
    pub(super) fn as_value(&self) -> Result<serde_json::Value, StatusCode> {
        match &self.0 {
            PlutusData::Constr(x) => {
                let values = x
                    .fields
                    .iter()
                    .map(|d| PlutusDataWrapper(d.clone()).as_value())
                    .collect::<Result<Vec<serde_json::Value>, _>>()?;

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([
                    (
                        "constructor".to_string(),
                        serde_json::Value::Number(x.constr_index().into()),
                    ),
                    ("fields".to_string(), serde_json::Value::Array(values)),
                ])))
            }

            PlutusData::Map(x) => {
                let values = x
                    .iter()
                    .map(|(k, v)| -> Result<serde_json::Value, StatusCode> {
                        let key = PlutusDataWrapper(k.clone()).as_value()?;
                        let value = PlutusDataWrapper(v.clone()).as_value()?;
                        Ok(serde_json::Value::Object(serde_json::Map::from_iter([
                            ("k".to_string(), key),
                            ("v".to_string(), value),
                        ])))
                    })
                    .collect::<Result<Vec<serde_json::Value>, StatusCode>>()?;

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "map".to_string(),
                    serde_json::Value::Array(values),
                )])))
            }

            PlutusData::Array(x) => {
                let values = x
                    .iter()
                    .map(|d| PlutusDataWrapper(d.clone()).as_value())
                    .collect::<Result<Vec<serde_json::Value>, _>>()?;

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "list".to_string(),
                    serde_json::Value::Array(values),
                )])))
            }

            PlutusData::BigInt(x) => {
                let value = match x {
                    pallas::ledger::primitives::BigInt::Int(int) => {
                        BigInt::from(Into::<i128>::into(*int))
                    }
                    pallas::ledger::primitives::BigInt::BigUInt(bounded_bytes) => {
                        BigInt::from(num_bigint::BigUint::from_bytes_be(bounded_bytes.as_slice()))
                    }
                    // a CBOR negative bignum (tag 3) holds n for the value -1 - n
                    pallas::ledger::primitives::BigInt::BigNInt(bounded_bytes) => {
                        let n = num_bigint::BigUint::from_bytes_be(bounded_bytes.as_slice());
                        -BigInt::from(n) - 1
                    }
                };

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "int".to_string(),
                    serde_json::Value::Number(json_integer(&value)?),
                )])))
            }

            PlutusData::BoundedBytes(x) => {
                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "bytes".to_string(),
                    serde_json::Value::String(x.to_string()),
                )])))
            }
        }
    }
}
impl IntoModel<HashMap<String, serde_json::Value>> for PlutusDataWrapper {
    type SortKey = ();

    fn into_model(self) -> Result<HashMap<String, serde_json::Value>, StatusCode> {
        let value = self.as_value()?;
        serde_json::from_value(value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pallas::ledger::primitives::alonzo;

    #[test]
    fn redeemer_fee_charges_ceiled_price() {
        let units = ExUnits {
            mem: 10,
            steps: 100,
        };

        let prices = ExUnitPrices {
            mem_price: alonzo::RationalNumber {
                numerator: 577,
                denominator: 10_000,
            },
            step_price: alonzo::RationalNumber {
                numerator: 721,
                denominator: 10_000_000,
            },
        };

        // 10 * 577/10000 + 100 * 721/10000000 = 0.584... — the fee rounds up
        assert_eq!(redeemer_fee(&units, &prices).expect("fee"), 1);
    }

    /// Datum integers keep their value in JSON: exact across the `i64` and
    /// `u64` ranges, a negative bignum read as -1 minus its magnitude, and the
    /// nearest float only past `u64`.
    #[test]
    fn plutus_data_integers_keep_their_value_in_json() {
        use pallas::ledger::primitives::{BigInt as PlutusInt, BoundedBytes, Int};

        let json = |x: PlutusInt| {
            PlutusDataWrapper(PlutusData::BigInt(x))
                .as_value()
                .unwrap()
                .to_string()
        };
        let int = |x: i128| PlutusInt::Int(Int::try_from(x).unwrap());
        let bytes = |x: Vec<u8>| BoundedBytes::from(x);

        assert_eq!(json(int(42)), r#"{"int":42}"#);
        assert_eq!(json(int(-42)), r#"{"int":-42}"#);
        assert_eq!(
            json(int(9_223_372_036_854_775_808)),
            r#"{"int":9223372036854775808}"#
        );
        assert_eq!(
            json(int(u64::MAX as i128)),
            r#"{"int":18446744073709551615}"#
        );
        assert_eq!(
            json(int(i64::MIN as i128)),
            r#"{"int":-9223372036854775808}"#
        );

        // tag 2 and tag 3 bignums
        assert_eq!(
            json(PlutusInt::BigUInt(bytes(vec![0x80, 0, 0, 0, 0, 0, 0, 0]))),
            r#"{"int":9223372036854775808}"#
        );
        assert_eq!(
            json(PlutusInt::BigNInt(bytes(vec![0x80]))),
            r#"{"int":-129}"#
        );
        assert_eq!(
            json(PlutusInt::BigNInt(bytes(vec![
                0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
            ]))),
            r#"{"int":-9223372036854775808}"#
        );

        // past `u64` only a float holds it
        let past_u64 = json(PlutusInt::BigUInt(bytes(vec![1, 0, 0, 0, 0, 0, 0, 0, 0])));
        assert_eq!(past_u64, r#"{"int":1.8446744073709552e+19}"#);
    }

    #[test]
    fn script_redeemer_purpose_maps_conway_and_omits_guarding() {
        assert_eq!(
            script_redeemer_purpose(MultiEraRedeemerTag::Spend),
            Some(ScriptRedeemerPurpose::Spend)
        );
        assert_eq!(
            script_redeemer_purpose(MultiEraRedeemerTag::Mint),
            Some(ScriptRedeemerPurpose::Mint)
        );
        assert_eq!(
            script_redeemer_purpose(MultiEraRedeemerTag::Cert),
            Some(ScriptRedeemerPurpose::Cert)
        );
        assert_eq!(
            script_redeemer_purpose(MultiEraRedeemerTag::Reward),
            Some(ScriptRedeemerPurpose::Reward)
        );
        assert_eq!(
            script_redeemer_purpose(MultiEraRedeemerTag::Vote),
            Some(ScriptRedeemerPurpose::Vote)
        );
        assert_eq!(
            script_redeemer_purpose(MultiEraRedeemerTag::Propose),
            Some(ScriptRedeemerPurpose::Propose)
        );
        assert_eq!(script_redeemer_purpose(MultiEraRedeemerTag::Guarding), None);
    }
}
