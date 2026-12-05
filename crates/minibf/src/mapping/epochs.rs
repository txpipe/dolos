use crate::mapping::{
    cost_models::{map_cost_models_named, map_cost_models_raw, LedgerOrder},
    integral_json,
    protocol_params::protocol_params_model,
    rational_to_f64, IntoModel, Rounded,
};
use axum::{http::StatusCode, Json};
use blockfrost_openapi::models::{
    epoch_content::EpochContent, epoch_param_content::EpochParamContent,
};
use dolos_cardano::{model::EpochState, PParamsSet};
use dolos_core::{cbor, Genesis};
use pallas::ledger::primitives::Epoch;
use serde::{ser::SerializeMap as _, Serialize, Serializer};

pub struct ParametersModelBuilder<'a> {
    pub epoch: Epoch,
    pub params: PParamsSet,
    pub genesis: &'a Genesis,
    pub nonce: Option<String>,
}

impl<'a> IntoModel<EpochParamContent> for ParametersModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<EpochParamContent, axum::http::StatusCode> {
        let Self {
            genesis,
            epoch,
            params,
            nonce,
        } = self;

        let out = protocol_params_model!(
            params,
            Rounded,
            EpochParamContent {
                epoch: epoch as i32,
                a0: rational_to_f64::<3>(&genesis.shelley.protocol_params.a0),
                e_max: genesis.shelley.protocol_params.e_max as i32,
                max_tx_size: params.max_transaction_size_or_default() as i32,
                max_block_size: params.max_block_body_size_or_default() as i32,
                max_block_header_size: params.max_block_header_size_or_default() as i32,
                min_fee_a: params.min_fee_a_or_default() as i32,
                min_fee_b: params.min_fee_b_or_default() as i32,
                min_utxo: params
                    .ada_per_utxo_byte()
                    .unwrap_or(genesis.shelley.protocol_params.min_utxo_value)
                    .to_string(),
                key_deposit: params.key_deposit_or_default().to_string(),
                pool_deposit: params.pool_deposit_or_default().to_string(),
                n_opt: params.desired_number_of_stake_pools_or_default() as i32,
                rho: params
                    .rho()
                    .map(|x| rational_to_f64::<3>(&x))
                    .unwrap_or_default(),
                tau: params
                    .tau()
                    .map(|x| rational_to_f64::<3>(&x))
                    .unwrap_or_default(),
                min_pool_cost: params.min_pool_cost_or_default().to_string(),
                protocol_major_ver: params.protocol_major().unwrap_or_default() as i32,
                protocol_minor_ver: params.protocol_version_or_default().1 as i32,
                cost_models_raw: map_cost_models_raw(&params.cost_models_for_script_languages()),
                cost_models: map_cost_models_named(&params.cost_models_for_script_languages()),
                nonce: nonce.unwrap_or_default(),
                decentralisation_param: rational_to_f64::<3>(
                    &params.decentralization_constant_or_default(),
                ),
            }
        );

        Ok(out)
    }
}

/// The top-level keys of an epoch parameters body, in the order hosted
/// Blockfrost writes them on every network: `EpochParamContent`'s field
/// order, but with `cost_models_raw` last.
const HOSTED_KEY_ORDER: [&str; 56] = [
    "epoch",
    "min_fee_a",
    "min_fee_b",
    "max_block_size",
    "max_tx_size",
    "max_block_header_size",
    "key_deposit",
    "pool_deposit",
    "e_max",
    "n_opt",
    "a0",
    "rho",
    "tau",
    "decentralisation_param",
    "extra_entropy",
    "protocol_major_ver",
    "protocol_minor_ver",
    "min_utxo",
    "min_pool_cost",
    "nonce",
    "cost_models",
    "price_mem",
    "price_step",
    "max_tx_ex_mem",
    "max_tx_ex_steps",
    "max_block_ex_mem",
    "max_block_ex_steps",
    "max_val_size",
    "collateral_percent",
    "max_collateral_inputs",
    "coins_per_utxo_size",
    "coins_per_utxo_word",
    "pvt_motion_no_confidence",
    "pvt_committee_normal",
    "pvt_committee_no_confidence",
    "pvt_hard_fork_initiation",
    "dvt_motion_no_confidence",
    "dvt_committee_normal",
    "dvt_committee_no_confidence",
    "dvt_update_to_constitution",
    "dvt_hard_fork_initiation",
    "dvt_p_p_network_group",
    "dvt_p_p_economic_group",
    "dvt_p_p_technical_group",
    "dvt_p_p_gov_group",
    "dvt_treasury_withdrawal",
    "committee_min_size",
    "committee_max_term_length",
    "gov_action_lifetime",
    "gov_action_deposit",
    "drep_deposit",
    "drep_activity",
    "pvtpp_security_group",
    "pvt_p_p_security_group",
    "min_fee_ref_script_cost_per_byte",
    "cost_models_raw",
];

/// The body of both epoch parameters routes: [`integral_json`]'s, with the
/// top-level keys in [`HOSTED_KEY_ORDER`] and the named cost models in ledger
/// order (see [`LedgerOrder`]). A key outside the table goes last.
pub struct ParametersJson(serde_json::Value);

impl ParametersJson {
    pub fn new(model: EpochParamContent) -> Result<Json<Self>, StatusCode> {
        let Json(value) = integral_json(model)?;
        Ok(Json(Self(value)))
    }
}

impl Serialize for ParametersJson {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(fields) = self.0.as_object() else {
            return self.0.serialize(serializer);
        };

        let known = HOSTED_KEY_ORDER
            .iter()
            .filter_map(|key| fields.get_key_value(*key));
        let unknown = fields
            .iter()
            .filter(|(key, _)| !HOSTED_KEY_ORDER.contains(&key.as_str()));

        let mut map = serializer.serialize_map(Some(fields.len()))?;
        for (key, value) in known.chain(unknown) {
            match key.as_str() {
                "cost_models" => map.serialize_entry(key, &LedgerOrder(value))?,
                _ => map.serialize_entry(key, value)?,
            }
        }
        map.end()
    }
}

pub struct EpochContentModelBuilder {
    pub state: EpochState,
    pub start_time: u64,
    pub end_time: u64,
    pub first_block_time: u64,
    pub last_block_time: u64,
    pub tx_count: u64,
    pub output: cbor::U128,
    pub active_stake: Option<u64>,
}

impl IntoModel<EpochContent> for EpochContentModelBuilder {
    type SortKey = Epoch;

    fn sort_key(&self) -> Option<Self::SortKey> {
        Some(self.state.number)
    }

    fn into_model(self) -> Result<EpochContent, axum::http::StatusCode> {
        let Self {
            state,
            start_time,
            end_time,
            first_block_time,
            last_block_time,
            tx_count,
            output,
            active_stake,
        } = self;

        let rolling = state.rolling.live().cloned().unwrap_or_default();

        let out = EpochContent {
            epoch: state.number as i32,
            start_time: start_time as i32,
            end_time: end_time as i32,
            first_block_time: first_block_time as i32,
            last_block_time: last_block_time as i32,
            block_count: rolling.blocks_minted as i32,
            tx_count: tx_count as i32,
            output: output.to_string(),
            fees: rolling.gathered_fees.to_string(),
            active_stake: active_stake.map(|x| x.to_string()),
        };

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A field Blockfrost adds to the model would go out last, after the
    /// table's keys, until the table names its place.
    #[test]
    fn hosted_key_order_names_every_field_of_the_model() {
        let hosted = include_str!("../../testdata/blockfrost-epoch-parameters/mainnet-671.json");
        let model: EpochParamContent = serde_json::from_str(hosted).unwrap();
        let Json(value) = integral_json(model).unwrap();

        let mut fields: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(|k| k.as_str())
            .collect();
        let mut table = HOSTED_KEY_ORDER.to_vec();
        fields.sort_unstable();
        table.sort_unstable();
        assert_eq!(fields, table);
    }

    #[test]
    fn parameters_json_writes_a_key_outside_the_table_last() {
        let value = serde_json::json!({"zz_new": 1, "a0": 0.3, "epoch": 5, "aa_new": 2});
        let body = serde_json::to_string(&ParametersJson(value)).unwrap();
        assert_eq!(body, r#"{"epoch":5,"a0":0.3,"aa_new":2,"zz_new":1}"#);
    }
}
