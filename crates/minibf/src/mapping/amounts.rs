//! The `amount` lists Blockfrost answers with: lovelace first, then each asset
//! by its unit.

use axum::http::StatusCode;
use blockfrost_openapi::models::tx_content_output_amount_inner::TxContentOutputAmountInner;
use pallas::ledger::traverse::{MultiEraOutput, MultiEraValue};
use std::collections::HashMap;

use super::IntoModel;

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
        for ma in value.assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let amount = asset.output_coin().unwrap_or_default() as u128;
                *self.by_asset.entry(unit).or_insert(0) += amount;
            }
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
        for ma in value.assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let amount = asset.output_coin().unwrap_or_default();
                assets.push(TxContentOutputAmountInner {
                    unit,
                    quantity: amount.to_string(),
                });
            }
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

        for ma in self.assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let amount = asset.output_coin().unwrap_or_default();

                out.push(TxContentOutputAmountInner {
                    unit,
                    quantity: amount.to_string(),
                });
            }
        }

        Ok(out)
    }
}
