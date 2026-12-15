use axum::http::StatusCode;
use blockfrost_openapi::models::account_content::AccountContent;
use dolos_cardano::{model::AccountState, ChainSummary};
use dolos_core::{TxoIdx, TxoRef, UtxoValue};
use pallas::ledger::{addresses::StakeAddress, traverse::MultiEraOutput};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use crate::mapping::{bech32_drep, bech32_pool, IntoModel};

pub struct AccountModelBuilder<'a> {
    pub account_state: AccountState,
    pub stake_address: Option<StakeAddress>,
    pub tip_slot: Option<u64>,
    pub chain: Option<&'a ChainSummary>,
}

impl<'a> IntoModel<AccountContent> for AccountModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<AccountContent, StatusCode> {
        let tip_slot = self.tip_slot.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        let chain = self.chain.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        let stake_address = self
            .stake_address
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?
            .to_bech32()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let (current_epoch, _) = chain.slot_epoch(tip_slot);

        let active_epoch = self
            .account_state
            .registered_at
            .or(self.account_state.deregistered_at)
            .map(|x| chain.slot_epoch(x))
            .map(|(x, _)| x);

        let pool_id = self
            .account_state
            .delegated_pool_at(current_epoch)
            .map(bech32_pool)
            .transpose()?;

        let drep_id = self
            .account_state
            .delegated_drep_at(current_epoch)
            .map(bech32_drep)
            .transpose()?;

        let active = pool_id.is_some();

        let stake = self.account_state.stake.live().cloned().unwrap_or_default();

        let out = AccountContent {
            stake_address,
            active,
            registered: self.account_state.is_registered(),
            active_epoch: active_epoch.map(|x| x as i32),
            controlled_amount: stake.total().to_string(),
            rewards_sum: stake.rewards_sum.to_string(),
            withdrawals_sum: stake.withdrawals_sum.to_string(),
            reserves_sum: "0".to_string(),
            treasury_sum: "0".to_string(),
            withdrawable_amount: stake.withdrawable().to_string(),
            pool_id,
            drep_id,
        };

        Ok(out)
    }
}

pub struct AssetAggregate {
    pub quantity: u128,
    pub oldest: Option<(u64, usize, TxoIdx)>,
    pub newest: Option<(u64, usize, TxoIdx)>,
}

/// Adds the asset quantities of `utxos` to `by_unit`, tracking the chain
/// position of the oldest and newest utxo holding each asset — Blockfrost
/// orders account assets by these. The BTreeMap keeps units sorted,
/// providing the tie-break order for assets sharing a position.
pub fn add_account_assets(
    by_unit: &mut BTreeMap<String, AssetAggregate>,
    utxos: &HashMap<TxoRef, Arc<UtxoValue>>,
) -> Result<(), StatusCode> {
    for (txo_ref, cbor) in utxos.iter() {
        let output = MultiEraOutput::try_from(cbor.as_ref())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        // the stored creation position, so no block is read to locate the tx;
        // a UTxO no block produced (genesis, AVVM, configured) has none
        let position = cbor
            .position()
            .map(|at| (at.slot, usize::from(at.tx_index), txo_ref.1));

        for ma in output.value().assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let quantity = asset.output_coin().unwrap_or_default() as u128;

                let agg = by_unit.entry(unit).or_insert(AssetAggregate {
                    quantity: 0,
                    oldest: None,
                    newest: None,
                });

                agg.quantity += quantity;

                if let Some(position) = position {
                    agg.oldest = Some(agg.oldest.map_or(position, |x| x.min(position)));
                    agg.newest = Some(agg.newest.map_or(position, |x| x.max(position)));
                }
            }
        }
    }

    Ok(())
}
