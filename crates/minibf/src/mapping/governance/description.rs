//! The `governance_description` JSON of a proposal.
//!
//! db-sync stores the cardano-ledger Aeson encoding of the submitted
//! `GovAction` and Blockfrost copies it verbatim, so every tag, field name
//! and number rendering here follows the ledger JSON instances.

use std::collections::HashMap;

use axum::http::StatusCode;
use pallas::{
    codec::utils::Nullable,
    ledger::{
        addresses::{Address, Network, StakePayload},
        primitives::{conway::GovActionId, RationalNumber, StakeCredential},
        traverse::{MultiEraGovAction, MultiEraGovActionKind, MultiEraParamUpdate},
    },
};
use serde_json::{json, Value};

fn rational_json(x: &RationalNumber) -> Value {
    json!({ "numerator": x.numerator, "denominator": x.denominator })
}

fn credential_json(cred: &StakeCredential) -> Value {
    match cred {
        StakeCredential::AddrKeyhash(x) => json!({ "keyHash": hex::encode(x) }),
        StakeCredential::ScriptHash(x) => json!({ "scriptHash": hex::encode(x) }),
    }
}

/// Credentials used as JSON map keys follow the ledger `ToJSONKey` text form.
fn credential_key(cred: &StakeCredential) -> String {
    match cred {
        StakeCredential::AddrKeyhash(x) => format!("keyHash-{}", hex::encode(x)),
        StakeCredential::ScriptHash(x) => format!("scriptHash-{}", hex::encode(x)),
    }
}

fn gov_action_id_json(id: &GovActionId) -> Value {
    json!({
        "txId": hex::encode(id.transaction_id),
        "govActionIx": id.action_index,
    })
}

/// Decimals with this many significant digits or fewer round-trip through
/// f64 exactly, so the number form reproduces the ledger's digits.
const MAX_FAITHFUL_DIGITS: u32 = 15;

/// Render a bounded ratio like the ledger JSON does: a plain number when
/// the fraction terminates, else a numerator/denominator object in reduced
/// form — the ledger's `Rational` normalizes on construction (cf. the
/// `BoundedRatio` `ToJSON` instance in cardano-ledger `BaseTypes`).
///
/// The ledger prints the exact decimal up to 19 digits. A JSON number here
/// goes through f64, so the number form stops at [`MAX_FAITHFUL_DIGITS`]
/// and anything longer renders as the fraction object — never as rounded
/// digits. No plausible on-chain ratio reaches that.
fn ledger_ratio_json(x: &RationalNumber) -> Value {
    if x.denominator == 0 {
        return rational_json(x);
    }

    let reduced = num_rational::Ratio::new(x.numerator, x.denominator);
    let (n, d) = (*reduced.numer(), *reduced.denom());

    // A whole ratio is an integer to the ledger, `15` rather than `15.0`.
    if d == 1 {
        return json!(n);
    }

    // The decimal terminates iff only 2s and 5s remain, in
    // max(twos, fives) places: each pair of one 2 and one 5 is a single
    // power of ten.
    let mut remainder = d;
    let mut twos = 0u32;
    while remainder.is_multiple_of(2) {
        remainder /= 2;
        twos += 1;
    }

    let mut fives = 0u32;
    while remainder.is_multiple_of(5) {
        remainder /= 5;
        fives += 1;
    }

    let decimals = twos.max(fives);

    if remainder != 1 || decimals > MAX_FAITHFUL_DIGITS {
        return json!({ "numerator": n, "denominator": d });
    }

    // `scaled` holds every significant digit of the terminating decimal:
    // n / d == scaled / scale. u128 holds the worst case (u64 times 10^15).
    let scale = 10u128.pow(decimals);
    let scaled = n as u128 * scale / d as u128;

    if scaled >= 10u128.pow(MAX_FAITHFUL_DIGITS) {
        return json!({ "numerator": n, "denominator": d });
    }

    serde_json::Number::from_f64(scaled as f64 / scale as f64)
        .map(Value::Number)
        .unwrap_or_else(|| json!({ "numerator": n, "denominator": d }))
}

fn reward_account_json(account: &[u8]) -> Result<Value, StatusCode> {
    let address = Address::from_bytes(account).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let Address::Stake(address) = address else {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    };

    let network = match address.network() {
        Network::Mainnet => "Mainnet",
        _ => "Testnet",
    };

    let credential = match address.payload() {
        StakePayload::Stake(x) => json!({ "keyHash": hex::encode(x) }),
        StakePayload::Script(x) => json!({ "scriptHash": hex::encode(x) }),
    };

    Ok(json!({ "network": network, "credential": credential }))
}

fn nullable_json<T: Clone>(value: Nullable<T>, render: impl FnOnce(T) -> Value) -> Value {
    match value {
        Nullable::Some(x) => render(x),
        Nullable::Null | Nullable::Undefined => Value::Null,
    }
}

/// Render the changed params with the ledger `PParamsUpdate` JSON names (cf.
/// the `pparams-update.json` golden files in cardano-ledger).
fn pparams_update_json(update: &MultiEraParamUpdate<'_>) -> Value {
    let mut out = serde_json::Map::new();

    if let Some(x) = update.minfee_a() {
        out.insert("txFeePerByte".into(), json!(x));
    }
    if let Some(x) = update.minfee_b() {
        out.insert("txFeeFixed".into(), json!(x));
    }
    if let Some(x) = update.max_block_body_size() {
        out.insert("maxBlockBodySize".into(), json!(x));
    }
    if let Some(x) = update.max_transaction_size() {
        out.insert("maxTxSize".into(), json!(x));
    }
    if let Some(x) = update.max_block_header_size() {
        out.insert("maxBlockHeaderSize".into(), json!(x));
    }
    if let Some(x) = update.key_deposit() {
        out.insert("stakeAddressDeposit".into(), json!(x));
    }
    if let Some(x) = update.pool_deposit() {
        out.insert("stakePoolDeposit".into(), json!(x));
    }
    if let Some(x) = update.maximum_epoch() {
        out.insert("poolRetireMaxEpoch".into(), json!(x));
    }
    if let Some(x) = update.desired_number_of_stake_pools() {
        out.insert("stakePoolTargetNum".into(), json!(x));
    }
    if let Some(x) = update.pool_pledge_influence() {
        out.insert("poolPledgeInfluence".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.expansion_rate() {
        out.insert("monetaryExpansion".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.treasury_growth_rate() {
        out.insert("treasuryCut".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.min_pool_cost() {
        out.insert("minPoolCost".into(), json!(x));
    }
    if let Some(x) = update.ada_per_utxo_byte() {
        out.insert("utxoCostPerByte".into(), json!(x));
    }

    let cost_models_json = match update {
        MultiEraParamUpdate::Conway(inner) => {
            inner.cost_models_for_script_languages.as_ref().map(|x| {
                let mut cost_models = serde_json::Map::new();
                if let Some(v1) = &x.plutus_v1 {
                    cost_models.insert("PlutusV1".into(), json!(v1));
                }
                if let Some(v2) = &x.plutus_v2 {
                    cost_models.insert("PlutusV2".into(), json!(v2));
                }
                if let Some(v3) = &x.plutus_v3 {
                    cost_models.insert("PlutusV3".into(), json!(v3));
                }
                // The ledger keeps cost models of languages it does not know under
                // an "Unknown" object keyed by the numeric language tag.
                if !x.unknown.is_empty() {
                    let unknown: serde_json::Map<String, Value> = x
                        .unknown
                        .iter()
                        .map(|(language, model)| (language.to_string(), json!(model)))
                        .collect();
                    cost_models.insert("Unknown".into(), Value::Object(unknown));
                }
                Value::Object(cost_models)
            })
        }
        MultiEraParamUpdate::Dijkstra(inner) => {
            inner.cost_models_for_script_languages.as_ref().map(|x| {
                let mut cost_models = serde_json::Map::new();
                if let Some(v1) = &x.plutus_v1 {
                    cost_models.insert("PlutusV1".into(), json!(v1));
                }
                if let Some(v2) = &x.plutus_v2 {
                    cost_models.insert("PlutusV2".into(), json!(v2));
                }
                if let Some(v3) = &x.plutus_v3 {
                    cost_models.insert("PlutusV3".into(), json!(v3));
                }
                if let Some(v4) = &x.plutus_v4 {
                    cost_models.insert("PlutusV4".into(), json!(v4));
                }
                if !x.unknown.is_empty() {
                    let unknown: serde_json::Map<String, Value> = x
                        .unknown
                        .iter()
                        .map(|(language, model)| (language.to_string(), json!(model)))
                        .collect();
                    cost_models.insert("Unknown".into(), Value::Object(unknown));
                }
                Value::Object(cost_models)
            })
        }
        _ => None,
    };
    if let Some(cost_models) = cost_models_json {
        out.insert("costModels".into(), cost_models);
    }

    if let Some(x) = update.execution_costs() {
        out.insert(
            "executionUnitPrices".into(),
            json!({
                "priceMemory": ledger_ratio_json(&x.mem_price),
                "priceSteps": ledger_ratio_json(&x.step_price),
            }),
        );
    }
    if let Some(x) = update.max_tx_ex_units() {
        out.insert(
            "maxTxExecutionUnits".into(),
            json!({ "memory": x.mem, "steps": x.steps }),
        );
    }
    if let Some(x) = update.max_block_ex_units() {
        out.insert(
            "maxBlockExecutionUnits".into(),
            json!({ "memory": x.mem, "steps": x.steps }),
        );
    }
    if let Some(x) = update.max_value_size() {
        out.insert("maxValueSize".into(), json!(x));
    }
    if let Some(x) = update.collateral_percentage() {
        out.insert("collateralPercentage".into(), json!(x));
    }
    if let Some(x) = update.max_collateral_inputs() {
        out.insert("maxCollateralInputs".into(), json!(x));
    }
    if let Some(x) = update.pool_voting_thresholds() {
        out.insert(
            "poolVotingThresholds".into(),
            json!({
                "motionNoConfidence": ledger_ratio_json(&x.motion_no_confidence),
                "committeeNormal": ledger_ratio_json(&x.committee_normal),
                "committeeNoConfidence": ledger_ratio_json(&x.committee_no_confidence),
                "hardForkInitiation": ledger_ratio_json(&x.hard_fork_initiation),
                "ppSecurityGroup": ledger_ratio_json(&x.security_voting_threshold),
            }),
        );
    }
    if let Some(x) = update.drep_voting_thresholds() {
        out.insert(
            "dRepVotingThresholds".into(),
            json!({
                "motionNoConfidence": ledger_ratio_json(&x.motion_no_confidence),
                "committeeNormal": ledger_ratio_json(&x.committee_normal),
                "committeeNoConfidence": ledger_ratio_json(&x.committee_no_confidence),
                "updateToConstitution": ledger_ratio_json(&x.update_constitution),
                "hardForkInitiation": ledger_ratio_json(&x.hard_fork_initiation),
                "ppNetworkGroup": ledger_ratio_json(&x.pp_network_group),
                "ppEconomicGroup": ledger_ratio_json(&x.pp_economic_group),
                "ppTechnicalGroup": ledger_ratio_json(&x.pp_technical_group),
                "ppGovGroup": ledger_ratio_json(&x.pp_governance_group),
                "treasuryWithdrawal": ledger_ratio_json(&x.treasury_withdrawal),
            }),
        );
    }
    if let Some(x) = update.min_committee_size() {
        out.insert("committeeMinSize".into(), json!(x));
    }
    if let Some(x) = update.committee_term_limit() {
        out.insert("committeeMaxTermLength".into(), json!(x));
    }
    if let Some(x) = update.governance_action_validity_period() {
        out.insert("govActionLifetime".into(), json!(x));
    }
    if let Some(x) = update.governance_action_deposit() {
        out.insert("govActionDeposit".into(), json!(x));
    }
    if let Some(x) = update.drep_deposit() {
        out.insert("dRepDeposit".into(), json!(x));
    }
    if let Some(x) = update.drep_inactivity_period() {
        out.insert("dRepActivity".into(), json!(x));
    }
    if let Some(x) = update.minfee_refscript_cost_per_byte() {
        out.insert("minFeeRefScriptCostPerByte".into(), ledger_ratio_json(&x));
    }

    // Dijkstra parameters (keys 34..=56).
    if let Some(x) = update.max_ref_script_size_per_block().proposed() {
        out.insert("maxRefScriptSizePerBlock".into(), json!(x));
    }
    if let Some(x) = update.max_ref_script_size_per_tx().proposed() {
        out.insert("maxRefScriptSizePerTx".into(), json!(x));
    }
    if let Some(x) = update.ref_script_cost_stride().proposed() {
        out.insert("refScriptCostStride".into(), json!(x));
    }
    if let Some(x) = update.ref_script_cost_multiplier().proposed() {
        out.insert("refScriptCostMultiplier".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.max_pledge_leverage().proposed() {
        out.insert(
            "maxPledgeLeverage".into(),
            nullable_json(x, |r| ledger_ratio_json(&r)),
        );
    }
    if let Some(x) = update.min_pool_margin().proposed() {
        out.insert("minPoolMargin".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.leios_announcement_period_length().proposed() {
        out.insert("leiosAnnouncementPeriodLength".into(), json!(x));
    }
    if let Some(x) = update.leios_vote_period_length().proposed() {
        out.insert("leiosVotePeriodLength".into(), json!(x));
    }
    if let Some(x) = update.leios_diffusion_period_length().proposed() {
        out.insert("leiosDiffusionPeriodLength".into(), json!(x));
    }
    if let Some(x) = update.leios_committee_size().proposed() {
        out.insert("leiosCommitteeSize".into(), json!(x));
    }
    if let Some(x) = update.leios_quorum_stake_threshold().proposed() {
        out.insert("leiosQuorumStakeThreshold".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.max_endorser_block_references_size().proposed() {
        out.insert("maxEndorserBlockReferencesSize".into(), json!(x));
    }
    if let Some(x) = update.max_endorser_block_txs_size().proposed() {
        out.insert("maxEndorserBlockTxsSize".into(), json!(x));
    }
    if let Some(x) = update.max_endorser_block_execution_units().proposed() {
        out.insert(
            "maxEndorserBlockExecutionUnits".into(),
            json!({ "memory": x.mem, "steps": x.steps }),
        );
    }
    if let Some(x) = update.max_ref_script_size_per_endorser_block().proposed() {
        out.insert("maxRefScriptSizePerEndorserBlock".into(), json!(x));
    }
    if let Some(x) = update.peras_min_candidate_block_age().proposed() {
        out.insert("perasMinCandidateBlockAge".into(), json!(x));
    }
    if let Some(x) = update.peras_healing_factor().proposed() {
        out.insert("perasHealingFactor".into(), ledger_ratio_json(&x));
    }
    if let Some(x) = update.peras_cert_boost().proposed() {
        out.insert("perasCertBoost".into(), json!(x));
    }
    if let Some(x) = update.peras_target_committee_size().proposed() {
        out.insert("perasTargetCommitteeSize".into(), json!(x));
    }
    if let Some(x) = update.peras_bootstrap_round().proposed() {
        out.insert("perasBootstrapRound".into(), nullable_json(x, |n| json!(n)));
    }
    if let Some(x) = update.peras_quorum_threshold_safety_margin().proposed() {
        out.insert(
            "perasQuorumThresholdSafetyMargin".into(),
            ledger_ratio_json(&x),
        );
    }
    if let Some(x) = update.ref_inputs_cost_per_multi_asset_byte().proposed() {
        out.insert("refInputsCostPerMultiAssetByte".into(), json!(x));
    }
    if let Some(x) = update.ref_inputs_cost_per_datum_byte().proposed() {
        out.insert("refInputsCostPerDatumByte".into(), json!(x));
    }

    Value::Object(out)
}

/// Build the `governance_description` object from the submitted action.
/// db-sync stores the cardano-ledger Aeson encoding of the `GovAction`, so
/// tags and field names follow the ledger JSON instances.
pub fn description_json(
    action: &MultiEraGovAction<'_>,
) -> Result<HashMap<String, Value>, StatusCode> {
    fn parent_json(parent: Option<&GovActionId>) -> Value {
        parent.map(gov_action_id_json).unwrap_or(Value::Null)
    }

    let (tag, contents) = match action.kind() {
        MultiEraGovActionKind::ParameterChange(parent, update, policy) => (
            "ParameterChange",
            Some(json!([
                parent_json(parent),
                pparams_update_json(&update),
                policy.map(hex::encode),
            ])),
        ),
        MultiEraGovActionKind::HardForkInitiation(parent, (major, minor)) => (
            "HardForkInitiation",
            Some(json!([parent_json(parent), { "major": major, "minor": minor }])),
        ),
        MultiEraGovActionKind::TreasuryWithdrawals(withdrawals, policy) => {
            let withdrawals = withdrawals
                .iter()
                .map(|(account, coin)| Ok(json!([reward_account_json(account)?, coin])))
                .collect::<Result<Vec<_>, StatusCode>>()?;

            (
                "TreasuryWithdrawals",
                Some(json!([withdrawals, policy.map(hex::encode)])),
            )
        }
        MultiEraGovActionKind::NoConfidence(parent) => ("NoConfidence", Some(parent_json(parent))),
        MultiEraGovActionKind::UpdateCommittee(parent, to_remove, to_add, threshold) => {
            let removed: Vec<Value> = to_remove.iter().map(credential_json).collect();

            let added: serde_json::Map<String, Value> = to_add
                .iter()
                .map(|(cred, epoch)| (credential_key(cred), json!(epoch)))
                .collect();

            (
                "UpdateCommittee",
                Some(json!([
                    parent_json(parent),
                    removed,
                    added,
                    ledger_ratio_json(threshold),
                ])),
            )
        }
        MultiEraGovActionKind::NewConstitution(parent, constitution) => {
            let mut body = serde_json::Map::new();

            body.insert(
                "anchor".into(),
                json!({
                    "url": constitution.anchor.url,
                    "dataHash": hex::encode(constitution.anchor.content_hash),
                }),
            );

            // The ledger omits the key entirely when there is no guardrail
            // script, never emitting a null.
            if let Some(script) = &constitution.guardrail_script {
                body.insert("script".into(), json!(hex::encode(script)));
            }

            ("NewConstitution", Some(json!([parent_json(parent), body])))
        }
        MultiEraGovActionKind::Information => ("InfoAction", None),
        _ => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    let mut out = HashMap::from([("tag".to_string(), json!(tag))]);

    if let Some(contents) = contents {
        out.insert("contents".to_string(), contents);
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::BTreeMap;

    use pallas::codec::utils::Set;
    use pallas::ledger::primitives::conway::{
        Anchor, Constitution, CostModels, GovAction, ProtocolParamUpdate,
    };

    use super::*;
    use crate::test_support::empty_update;

    /// A whole ratio is an integer, as the ledger writes it, zero included.
    #[test]
    fn ledger_ratio_renders_whole_ratios_as_integers() {
        for (numerator, denominator, expected) in [(15, 1, "15"), (30, 2, "15"), (0, 7, "0")] {
            let ratio = RationalNumber {
                numerator,
                denominator,
            };
            let json = serde_json::to_string(&ledger_ratio_json(&ratio)).unwrap();
            assert_eq!(json, expected);
        }
    }

    #[test]
    fn ledger_ratio_renders_terminating_fractions_as_numbers() {
        let half = RationalNumber {
            numerator: 1,
            denominator: 2,
        };
        assert_eq!(ledger_ratio_json(&half), serde_json::json!(0.5));

        // a power-of-ten denominator holds 2s and 5s in equal measure: the
        // decimal count is max(twos, fives), never their sum
        let power_of_ten = RationalNumber {
            numerator: 577,
            denominator: 100_000_000,
        };
        assert_eq!(
            ledger_ratio_json(&power_of_ten),
            serde_json::json!(0.00000577)
        );

        let repeating = RationalNumber {
            numerator: 7,
            denominator: 19,
        };
        assert_eq!(
            ledger_ratio_json(&repeating),
            serde_json::json!({ "numerator": 7, "denominator": 19 })
        );

        // terminating, but past the faithful-digit cut
        let past_cap = RationalNumber {
            numerator: 1,
            denominator: 2u64.pow(20),
        };
        assert_eq!(
            ledger_ratio_json(&past_cap),
            serde_json::json!({ "numerator": 1, "denominator": 2u64.pow(20) })
        );

        // past the faithful-digit cut the reduced fraction form beats
        // digits that could round through f64
        let past_faithful = RationalNumber {
            numerator: 9_007_199_254_740_993,
            denominator: 10_000_000_000_000_000,
        };
        assert_eq!(
            ledger_ratio_json(&past_faithful),
            serde_json::json!({
                "numerator": 9_007_199_254_740_993u64,
                "denominator": 10_000_000_000_000_000u64,
            })
        );

        // the fraction fallback reduces, like the ledger's Rational does
        let unreduced = RationalNumber {
            numerator: 2,
            denominator: 6,
        };
        assert_eq!(
            ledger_ratio_json(&unreduced),
            serde_json::json!({ "numerator": 1, "denominator": 3 })
        );
    }

    #[test]
    fn description_matches_ledger_optional_encodings() {
        // the committee threshold follows the bounded-ratio number form
        let committee = GovAction::UpdateCommittee(
            None,
            Set::from(vec![]),
            BTreeMap::from([(StakeCredential::AddrKeyhash([3u8; 28].into()), 700u64)]),
            RationalNumber {
                numerator: 3,
                denominator: 5,
            },
        );
        let description = description_json(&MultiEraGovAction::from_conway(&committee))
            .expect("failed to build description");

        let mut added = serde_json::Map::new();
        added.insert(format!("keyHash-{}", hex::encode([3u8; 28])), json!(700));

        assert_eq!(
            description["contents"],
            serde_json::json!([Value::Null, [], added, 0.6])
        );

        // a constitution without a guardrail omits the script key entirely
        let constitution = GovAction::NewConstitution(
            None,
            Constitution {
                anchor: Anchor {
                    url: "https://example.com".into(),
                    content_hash: [9u8; 32].into(),
                },
                guardrail_script: None,
            },
        );
        let description = description_json(&MultiEraGovAction::from_conway(&constitution))
            .expect("failed to build description");
        assert_eq!(
            description["contents"],
            serde_json::json!([
                Value::Null,
                {
                    "anchor": {
                        "url": "https://example.com",
                        "dataHash": hex::encode([9u8; 32]),
                    },
                },
            ])
        );
    }

    #[test]
    fn cost_models_keep_unknown_languages() {
        let cost_models = CostModels {
            plutus_v1: None,
            plutus_v2: None,
            plutus_v3: Some(vec![1, 2, 3]),
            unknown: BTreeMap::from([(10u64, vec![7, 7])]),
        };

        let update = ProtocolParamUpdate {
            cost_models_for_script_languages: Some(cost_models),
            ..empty_update()
        };

        let rendered = pparams_update_json(&MultiEraParamUpdate::Conway(Box::new(Cow::Borrowed(
            &update,
        ))));
        assert_eq!(
            rendered["costModels"],
            serde_json::json!({
                "PlutusV3": [1, 2, 3],
                "Unknown": { "10": [7, 7] },
            })
        );
    }

    #[test]
    fn description_uses_ledger_pparams_update_names() {
        let update = ProtocolParamUpdate {
            desired_number_of_stake_pools: Some(600),
            ..empty_update()
        };

        let action = GovAction::ParameterChange(
            Some(GovActionId {
                transaction_id: [0x1fu8; 32].into(),
                action_index: 0,
            }),
            Box::new(update),
            Some([0xfau8; 28].into()),
        );

        let description = description_json(&MultiEraGovAction::from_conway(&action))
            .expect("failed to build description");

        assert_eq!(description["tag"], serde_json::json!("ParameterChange"));
        assert_eq!(
            description["contents"],
            serde_json::json!([
                { "txId": hex::encode([0x1fu8; 32]), "govActionIx": 0 },
                { "stakePoolTargetNum": 600 },
                hex::encode([0xfau8; 28]),
            ])
        );
    }

    #[test]
    fn dijkstra_description_renders_new_parameters_and_plutus_v4() {
        use pallas::ledger::primitives::{dijkstra, ExUnits};

        let update = dijkstra::ProtocolParamUpdate {
            minfee_a: None,
            minfee_b: None,
            max_block_body_size: None,
            max_transaction_size: None,
            max_block_header_size: None,
            key_deposit: None,
            pool_deposit: None,
            maximum_epoch: None,
            desired_number_of_stake_pools: Some(500),
            pool_pledge_influence: None,
            expansion_rate: None,
            treasury_growth_rate: None,
            min_pool_cost: None,
            ada_per_utxo_byte: None,
            cost_models_for_script_languages: Some(dijkstra::CostModels {
                plutus_v1: None,
                plutus_v2: None,
                plutus_v3: Some(vec![1, 2]),
                plutus_v4: Some(vec![3, 4, 5]),
                unknown: BTreeMap::from([(9u64, vec![6])]),
            }),
            execution_costs: None,
            max_tx_ex_units: None,
            max_block_ex_units: None,
            max_value_size: None,
            collateral_percentage: None,
            max_collateral_inputs: None,
            pool_voting_thresholds: None,
            drep_voting_thresholds: None,
            min_committee_size: None,
            committee_term_limit: None,
            governance_action_validity_period: None,
            governance_action_deposit: None,
            drep_deposit: None,
            drep_inactivity_period: None,
            minfee_refscript_cost_per_byte: None,
            max_ref_script_size_per_block: Some(1_048_576),
            max_ref_script_size_per_tx: Some(204_800),
            ref_script_cost_stride: Some(25_600),
            ref_script_cost_multiplier: Some(RationalNumber {
                numerator: 6,
                denominator: 5,
            }),
            max_pledge_leverage: Some(Nullable::Some(RationalNumber {
                numerator: 10,
                denominator: 1,
            })),
            min_pool_margin: Some(RationalNumber {
                numerator: 3,
                denominator: 200,
            }),
            leios_announcement_period_length: Some(1_000),
            leios_vote_period_length: Some(4_000),
            leios_diffusion_period_length: Some(7_000),
            leios_committee_size: Some(900),
            leios_quorum_stake_threshold: Some(RationalNumber {
                numerator: 3,
                denominator: 4,
            }),
            max_endorser_block_references_size: Some(100_000),
            max_endorser_block_txs_size: Some(1_000_000),
            max_endorser_block_execution_units: Some(ExUnits {
                mem: 720_000_000,
                steps: 200_000_000_000,
            }),
            max_ref_script_size_per_endorser_block: Some(4_194_304),
            peras_min_candidate_block_age: Some(90),
            peras_healing_factor: Some(RationalNumber {
                numerator: 1,
                denominator: 2,
            }),
            peras_cert_boost: Some(15),
            peras_target_committee_size: Some(800),
            peras_bootstrap_round: Some(Nullable::Some(0)),
            peras_quorum_threshold_safety_margin: Some(RationalNumber {
                numerator: 1,
                denominator: 20,
            }),
            ref_inputs_cost_per_multi_asset_byte: Some(11),
            ref_inputs_cost_per_datum_byte: Some(12),
        };

        let action = dijkstra::GovAction::ParameterChange(None, Box::new(update.clone()), None);
        let description = description_json(&MultiEraGovAction::from_dijkstra(&action))
            .expect("dijkstra description");
        assert_eq!(description["tag"], json!("ParameterChange"));

        let params = &description["contents"][1];
        assert_eq!(params["stakePoolTargetNum"], json!(500));
        assert_eq!(
            params["costModels"],
            json!({
                "PlutusV3": [1, 2],
                "PlutusV4": [3, 4, 5],
                "Unknown": { "9": [6] },
            })
        );
        assert_eq!(params["maxRefScriptSizePerBlock"], json!(1_048_576));
        assert_eq!(params["maxRefScriptSizePerTx"], json!(204_800));
        assert_eq!(params["refScriptCostStride"], json!(25_600));
        assert_eq!(params["refScriptCostMultiplier"], json!(1.2));
        assert_eq!(params["maxPledgeLeverage"], json!(10));
        assert_eq!(params["minPoolMargin"], json!(0.015));
        assert_eq!(params["leiosAnnouncementPeriodLength"], json!(1_000));
        assert_eq!(params["leiosVotePeriodLength"], json!(4_000));
        assert_eq!(params["leiosDiffusionPeriodLength"], json!(7_000));
        assert_eq!(params["leiosCommitteeSize"], json!(900));
        assert_eq!(params["leiosQuorumStakeThreshold"], json!(0.75));
        assert_eq!(params["maxEndorserBlockReferencesSize"], json!(100_000));
        assert_eq!(params["maxEndorserBlockTxsSize"], json!(1_000_000));
        assert_eq!(
            params["maxEndorserBlockExecutionUnits"],
            json!({ "memory": 720_000_000, "steps": 200_000_000_000u64 })
        );
        assert_eq!(params["maxRefScriptSizePerEndorserBlock"], json!(4_194_304));
        assert_eq!(params["perasMinCandidateBlockAge"], json!(90));
        assert_eq!(params["perasHealingFactor"], json!(0.5));
        assert_eq!(params["perasCertBoost"], json!(15));
        assert_eq!(params["perasTargetCommitteeSize"], json!(800));
        assert_eq!(params["perasBootstrapRound"], json!(0));
        assert_eq!(params["perasQuorumThresholdSafetyMargin"], json!(0.05));
        assert_eq!(params["refInputsCostPerMultiAssetByte"], json!(11));
        assert_eq!(params["refInputsCostPerDatumByte"], json!(12));

        let nulled = dijkstra::ProtocolParamUpdate {
            max_pledge_leverage: Some(Nullable::Null),
            peras_bootstrap_round: Some(Nullable::Null),
            ..update.clone()
        };
        let rendered =
            pparams_update_json(&MultiEraParamUpdate::Dijkstra(Box::new(Cow::Owned(nulled))));
        let rendered_obj = rendered
            .as_object()
            .expect("parameter update renders as a JSON object");
        assert_eq!(rendered_obj.get("maxPledgeLeverage"), Some(&Value::Null));
        assert_eq!(rendered_obj.get("perasBootstrapRound"), Some(&Value::Null));

        let omitted = dijkstra::ProtocolParamUpdate {
            max_pledge_leverage: None,
            peras_bootstrap_round: None,
            ..update
        };
        let omitted_rendered = pparams_update_json(&MultiEraParamUpdate::Dijkstra(Box::new(
            Cow::Owned(omitted),
        )));
        let omitted_obj = omitted_rendered
            .as_object()
            .expect("parameter update renders as a JSON object");
        assert!(omitted_obj.get("maxPledgeLeverage").is_none());
        assert!(omitted_obj.get("perasBootstrapRound").is_none());
    }
}
