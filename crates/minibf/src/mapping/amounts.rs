//! The `amount` lists Blockfrost answers with: lovelace first, then each asset
//! by its unit.

use axum::http::StatusCode;
use blockfrost_openapi::models::tx_content_output_amount_inner::TxContentOutputAmountInner;
use pallas::ledger::traverse::{MultiEraOutput, MultiEraValue};
use std::collections::HashMap;

use super::IntoModel;

/// The native tokens `value` holds, as `(unit, quantity)` in the order the
/// value lists them.
///
/// An output before Conway may name a token with a quantity of zero. It
/// holds none of it, and Blockfrost lists no such token, so these are left
/// out.
pub fn held_tokens(value: &MultiEraValue<'_>) -> Vec<(String, u64)> {
    let mut tokens = vec![];

    for ma in value.assets() {
        for asset in ma.assets() {
            let quantity = asset.output_coin().unwrap_or_default();

            if quantity != 0 {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                tokens.push((unit, quantity));
            }
        }
    }

    tokens
}

#[derive(Default)]
pub struct AssetTotals {
    lovelace: u128,
    by_asset: HashMap<String, u128>,
}

impl AssetTotals {
    pub fn add_output(&mut self, txout: &MultiEraOutput) {
        let value = txout.value();

        // Add lovelace amount
        self.lovelace += value.coin() as u128;

        // Add other assets
        for (unit, quantity) in held_tokens(&value) {
            *self.by_asset.entry(unit).or_insert(0) += quantity as u128;
        }
    }

    pub fn into_amounts(self) -> Vec<TxContentOutputAmountInner> {
        let lovelace = TxContentOutputAmountInner {
            unit: "lovelace".to_string(),
            quantity: self.lovelace.to_string(),
        };

        let mut assets: Vec<_> = self
            .by_asset
            .into_iter()
            .map(|(unit, quantity)| TxContentOutputAmountInner {
                unit,
                quantity: quantity.to_string(),
            })
            .collect();

        assets.sort_by_key(|a| a.unit.clone());

        std::iter::once(lovelace).chain(assets).collect()
    }
}

pub fn list_assets<'a>(
    txouts: impl Iterator<Item = &'a MultiEraOutput<'a>>,
) -> Vec<TxContentOutputAmountInner> {
    let mut lovelace = 0;
    let mut assets: Vec<TxContentOutputAmountInner> = vec![];

    for txout in txouts {
        let value = txout.value();

        // Add lovelace amount
        lovelace += value.coin();

        // Add other assets
        for (unit, quantity) in held_tokens(&value) {
            assets.push(TxContentOutputAmountInner {
                unit,
                quantity: quantity.to_string(),
            });
        }
    }

    let lovelace = TxContentOutputAmountInner {
        unit: "lovelace".to_string(),
        quantity: lovelace.to_string(),
    };

    assets.sort_by_key(|a| a.unit.clone());

    std::iter::once(lovelace).chain(assets).collect()
}

impl IntoModel<Vec<TxContentOutputAmountInner>> for MultiEraValue<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentOutputAmountInner>, StatusCode> {
        let mut out = vec![];

        out.push(TxContentOutputAmountInner {
            unit: "lovelace".to_string(),
            quantity: self.coin().to_string(),
        });

        for (unit, quantity) in held_tokens(&self) {
            out.push(TxContentOutputAmountInner {
                unit,
                quantity: quantity.to_string(),
            });
        }

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An Alonzo output that names `quantities` of the tokens `a`, `b`, ...
    /// of one policy, zeroes included.
    fn alonzo_output(quantities: &[u64]) -> Vec<u8> {
        use pallas::ledger::primitives::alonzo;

        let names = quantities
            .iter()
            .enumerate()
            .map(|(i, quantity)| (vec![b'a' + i as u8].into(), *quantity))
            .collect();
        let output = alonzo::TransactionOutput {
            address: vec![0x60; 29].into(),
            amount: alonzo::Value::Multiasset(
                2_000_000,
                std::collections::BTreeMap::from_iter([(
                    pallas::crypto::hash::Hash::from([0xab; 28]),
                    names,
                )]),
            ),
            datum_hash: None,
        };

        pallas::codec::minicbor::to_vec(&output).expect("encode output")
    }

    #[test]
    fn a_token_of_quantity_zero_is_in_no_amount_list() {
        use pallas::ledger::traverse::Era;

        let policy = "ab".repeat(28);
        let cbor = alonzo_output(&[0, 7, 0]);
        let output = MultiEraOutput::decode(Era::Alonzo, &cbor).expect("decode output");

        assert_eq!(held_tokens(&output.value()), [(format!("{policy}62"), 7)]);

        let expected = [
            ("lovelace".to_string(), "2000000".to_string()),
            (format!("{policy}62"), "7".to_string()),
        ];
        let pairs = |amounts: Vec<TxContentOutputAmountInner>| {
            amounts
                .into_iter()
                .map(|x| (x.unit, x.quantity))
                .collect::<Vec<_>>()
        };

        let of_value: Vec<TxContentOutputAmountInner> = output.value().into_model().unwrap();
        assert_eq!(pairs(of_value), expected);
        assert_eq!(pairs(list_assets(std::iter::once(&output))), expected);

        let mut totals = AssetTotals::default();
        totals.add_output(&output);
        assert_eq!(pairs(totals.into_amounts()), expected);

        let only_zero = alonzo_output(&[0]);
        let output = MultiEraOutput::decode(Era::Alonzo, &only_zero).expect("decode output");
        assert!(held_tokens(&output.value()).is_empty());
    }
}
