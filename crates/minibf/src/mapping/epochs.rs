use std::collections::BTreeMap;

use crate::mapping::{
    cost_models::{map_cost_models_named, map_cost_models_raw, LedgerOrder},
    protocol_params::protocol_params_model,
    rational_to_f64, IntegralJson, IntoModel, Rounded,
};
use blockfrost_openapi::models::epoch_content::EpochContent;
use dolos_cardano::{model::EpochState, PParamsSet};
use dolos_core::{cbor, Genesis};
use pallas::ledger::primitives::Epoch;
use serde::{Serialize, Serializer};
use serde_json::Value;

/// The body of both epoch parameters routes, with its fields in the order
/// hosted Blockfrost writes them on every network. That is
/// `EpochParamContent`'s order with `cost_models_raw` moved last, and the
/// named cost models go out in ledger order (see [`LedgerOrder`]).
#[derive(Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
pub struct EpochParametersBody {
    epoch: i32,
    min_fee_a: i32,
    min_fee_b: i32,
    max_block_size: i32,
    max_tx_size: i32,
    max_block_header_size: i32,
    key_deposit: String,
    pool_deposit: String,
    e_max: i32,
    n_opt: i32,
    a0: f64,
    rho: f64,
    tau: f64,
    decentralisation_param: f64,
    extra_entropy: Option<String>,
    protocol_major_ver: i32,
    protocol_minor_ver: i32,
    min_utxo: String,
    min_pool_cost: String,
    nonce: String,
    #[serde(serialize_with = "ledger_order")]
    cost_models: Option<BTreeMap<String, Value>>,
    price_mem: Option<f64>,
    price_step: Option<f64>,
    max_tx_ex_mem: Option<String>,
    max_tx_ex_steps: Option<String>,
    max_block_ex_mem: Option<String>,
    max_block_ex_steps: Option<String>,
    max_val_size: Option<String>,
    collateral_percent: Option<i32>,
    max_collateral_inputs: Option<i32>,
    coins_per_utxo_size: Option<String>,
    coins_per_utxo_word: Option<String>,
    pvt_motion_no_confidence: Option<f64>,
    pvt_committee_normal: Option<f64>,
    pvt_committee_no_confidence: Option<f64>,
    pvt_hard_fork_initiation: Option<f64>,
    dvt_motion_no_confidence: Option<f64>,
    dvt_committee_normal: Option<f64>,
    dvt_committee_no_confidence: Option<f64>,
    dvt_update_to_constitution: Option<f64>,
    dvt_hard_fork_initiation: Option<f64>,
    dvt_p_p_network_group: Option<f64>,
    dvt_p_p_economic_group: Option<f64>,
    dvt_p_p_technical_group: Option<f64>,
    dvt_p_p_gov_group: Option<f64>,
    dvt_treasury_withdrawal: Option<f64>,
    committee_min_size: Option<String>,
    committee_max_term_length: Option<String>,
    gov_action_lifetime: Option<String>,
    gov_action_deposit: Option<String>,
    drep_deposit: Option<String>,
    drep_activity: Option<String>,
    pvtpp_security_group: Option<f64>,
    pvt_p_p_security_group: Option<f64>,
    min_fee_ref_script_cost_per_byte: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_models_raw: Option<Option<BTreeMap<String, Value>>>,
}

/// Every float field of [`EpochParametersBody`]: Blockfrost writes each one
/// as an integer when its value is integral.
const INTEGRAL_FIELDS: &[&str] = &[
    "a0",
    "rho",
    "tau",
    "decentralisation_param",
    "price_mem",
    "price_step",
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
    "pvtpp_security_group",
    "pvt_p_p_security_group",
    "min_fee_ref_script_cost_per_byte",
];

impl EpochParametersBody {
    /// The body as served, its integral floats written as integers.
    pub fn into_json(self) -> IntegralJson<Self> {
        IntegralJson::new(self, INTEGRAL_FIELDS)
    }
}

fn ledger_order<S: Serializer>(
    models: &Option<BTreeMap<String, Value>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    models.as_ref().map(LedgerOrder).serialize(serializer)
}

pub struct ParametersModelBuilder<'a> {
    pub epoch: Epoch,
    pub params: PParamsSet,
    pub genesis: &'a Genesis,
    pub nonce: Option<String>,
}

impl<'a> IntoModel<EpochParametersBody> for ParametersModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<EpochParametersBody, axum::http::StatusCode> {
        let Self {
            genesis,
            epoch,
            params,
            nonce,
        } = self;

        let out = protocol_params_model!(
            params,
            Rounded,
            EpochParametersBody {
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
    use axum::response::IntoResponse as _;
    use http_body_util::BodyExt as _;

    use super::*;

    /// Hosted Blockfrost's whole `/epochs/{number}/parameters` body on each
    /// network, as it sent it.
    const HOSTED: [(&str, &str); 3] = [
        (
            "mainnet",
            include_str!("../../testdata/blockfrost-epoch-parameters/mainnet-671.json"),
        ),
        (
            "preprod",
            include_str!("../../testdata/blockfrost-epoch-parameters/preprod-329.json"),
        ),
        (
            "preview",
            include_str!("../../testdata/blockfrost-epoch-parameters/preview-1502.json"),
        ),
    ];

    async fn served(body: EpochParametersBody) -> String {
        let response = body.into_json().into_response();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// Each hosted body, read into the body type and served again, comes
    /// back byte for byte: key order, integral floats, nulls and the named
    /// cost models' order.
    #[tokio::test]
    async fn hosted_bodies_are_served_byte_for_byte() {
        for (network, hosted) in HOSTED {
            let body: EpochParametersBody = serde_json::from_str(hosted).unwrap();
            assert_eq!(served(body).await, hosted, "{network}");
        }
    }

    /// Every float field is written as an integer when integral, and
    /// [`INTEGRAL_FIELDS`] names nothing the body does not have.
    #[tokio::test]
    async fn integral_fields_are_every_float_field() {
        let (_, hosted) = HOSTED[0];
        let mut value: Value = serde_json::from_str(hosted).unwrap();
        for field in value.as_object_mut().unwrap().values_mut() {
            if field.is_number() {
                *field = 1.into();
            }
        }
        let body: EpochParametersBody = serde_json::from_value(value).unwrap();
        let served: Value = serde_json::from_str(&served(body).await).unwrap();
        let fields = served.as_object().unwrap();

        for (key, field) in fields {
            assert!(!field.is_f64(), "{key} is written as {field}");
        }
        for key in INTEGRAL_FIELDS {
            assert!(fields.contains_key(*key), "{key}");
        }
    }
}
