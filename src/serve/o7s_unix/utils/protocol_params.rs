use std::collections::BTreeMap;

use crate::prelude::*;
use dolos_cardano::load_effective_pparams;
use pallas::codec::minicbor;
use pallas::codec::utils::{AnyCbor, AnyUInt, KeyValuePairs};
use pallas::network::miniprotocols::localstate::queries_v16 as q16;

pub fn build_protocol_params<D: Domain>(domain: &D) -> Result<q16::ProtocolParam, Error> {
    let pparams = load_effective_pparams::<D>(domain.state())
        .map_err(|e| Error::server(format!("failed to load protocol params: {}", e)))?;

    Ok(q16::ProtocolParam {
        minfee_a: pparams.min_fee_a(),
        minfee_b: pparams.min_fee_b(),
        max_block_body_size: pparams.max_block_body_size(),
        max_transaction_size: pparams.max_transaction_size(),
        max_block_header_size: pparams.max_block_header_size(),
        key_deposit: pparams.key_deposit().map(AnyUInt::U64),
        pool_deposit: pparams.pool_deposit().map(AnyUInt::U64),
        maximum_epoch: pparams.maximum_epoch(),
        desired_number_of_stake_pools: pparams.desired_number_of_stake_pools().map(|n| n as u64),
        pool_pledge_influence: pparams.pool_pledge_influence().map(|r| to_q16_rational(&r)),
        expansion_rate: pparams.expansion_rate().map(|r| to_q16_rational(&r)),
        treasury_growth_rate: pparams.treasury_growth_rate().map(|r| to_q16_rational(&r)),
        protocol_version: pparams.protocol_version().map(|v| (v.0, v.1)),
        min_pool_cost: pparams.min_pool_cost().map(AnyUInt::U64),
        ada_per_utxo_byte: pparams.ada_per_utxo_byte().map(AnyUInt::U64),
        cost_models_for_script_languages: Some(to_q16_cost_models(
            &pparams.cost_models_for_script_languages(),
        )),
        execution_costs: pparams.execution_costs().map(|e| to_q16_ex_unit_prices(&e)),
        max_tx_ex_units: pparams.max_tx_ex_units().map(|e| to_q16_ex_units(&e)),
        max_block_ex_units: pparams.max_block_ex_units().map(|e| to_q16_ex_units(&e)),
        max_value_size: pparams.max_value_size().map(|n| n as u64),
        collateral_percentage: pparams.collateral_percentage().map(|n| n as u64),
        max_collateral_inputs: pparams.max_collateral_inputs().map(|n| n as u64),
        pool_voting_thresholds: pparams
            .pool_voting_thresholds()
            .map(|p| to_q16_pool_voting_thresholds(&p)),
        drep_voting_thresholds: pparams
            .drep_voting_thresholds()
            .map(|d| to_q16_drep_voting_thresholds(&d)),
        min_committee_size: pparams.min_committee_size(),
        committee_term_limit: pparams.committee_term_limit(),
        governance_action_validity_period: pparams.governance_action_validity_period(),
        governance_action_deposit: pparams.governance_action_deposit().map(AnyUInt::U64),
        drep_deposit: pparams.drep_deposit().map(AnyUInt::U64),
        drep_inactivity_period: pparams.drep_inactivity_period(),
        minfee_refscript_cost_per_byte: pparams
            .min_fee_ref_script_cost_per_byte()
            .map(|r| to_q16_rational(&r)),
    })
}

fn to_q16_rational(r: &pallas::ledger::primitives::RationalNumber) -> q16::RationalNumber {
    q16::RationalNumber {
        numerator: r.numerator,
        denominator: r.denominator,
    }
}

fn to_q16_ex_units(e: &pallas::ledger::primitives::ExUnits) -> q16::ExUnits {
    q16::ExUnits {
        mem: e.mem,
        steps: e.steps,
    }
}

fn to_q16_ex_unit_prices(e: &pallas::ledger::primitives::ExUnitPrices) -> q16::ExUnitPrices {
    q16::ExUnitPrices {
        mem_price: to_q16_rational(&e.mem_price),
        step_price: to_q16_rational(&e.step_price),
    }
}

fn to_q16_cost_models(c: &pallas::ledger::primitives::conway::CostModels) -> q16::CostModels {
    q16::CostModels {
        plutus_v1: c.plutus_v1.clone(),
        plutus_v2: c.plutus_v2.clone(),
        plutus_v3: c.plutus_v3.clone(),
        unknown: KeyValuePairs::from(c.unknown.clone().into_iter().collect::<Vec<_>>()),
    }
}

fn to_q16_pool_voting_thresholds(
    p: &pallas::ledger::primitives::conway::PoolVotingThresholds,
) -> q16::PoolVotingThresholds {
    q16::PoolVotingThresholds {
        motion_no_confidence: to_q16_rational(&p.motion_no_confidence),
        committee_normal: to_q16_rational(&p.committee_normal),
        committee_no_confidence: to_q16_rational(&p.committee_no_confidence),
        hard_fork_initiation: to_q16_rational(&p.hard_fork_initiation),
        pp_security_group: to_q16_rational(&p.security_voting_threshold),
    }
}

fn to_q16_drep_voting_thresholds(
    d: &pallas::ledger::primitives::conway::DRepVotingThresholds,
) -> q16::DRepVotingThresholds {
    q16::DRepVotingThresholds {
        motion_no_confidence: to_q16_rational(&d.motion_no_confidence),
        committee_normal: to_q16_rational(&d.committee_normal),
        committee_no_confidence: to_q16_rational(&d.committee_no_confidence),
        update_to_constitution: to_q16_rational(&d.update_constitution),
        hard_fork_initiation: to_q16_rational(&d.hard_fork_initiation),
        pp_network_group: to_q16_rational(&d.pp_network_group),
        pp_economic_group: to_q16_rational(&d.pp_economic_group),
        pp_technical_group: to_q16_rational(&d.pp_technical_group),
        pp_gov_group: to_q16_rational(&d.pp_governance_group),
        treasury_withdrawal: to_q16_rational(&d.treasury_withdrawal),
    }
}

/// Encodes a `GetCurrentPParams` response preserving unknown cost-model keys
/// (such as PlutusV4 at language key `3`), which `q16::CostModels`'s derived
/// `Encode` skips on the wire in the pinned Pallas version.
pub fn encode_protocol_params_response(params: &q16::ProtocolParam) -> AnyCbor {
    AnyCbor::from_encode((WireProtocolParam(params),))
}

struct WireCostModels<'a>(&'a q16::CostModels);

impl<C> minicbor::Encode<C> for WireCostModels<'_> {
    fn encode<W: minicbor::encode::Write>(
        &self,
        e: &mut minicbor::Encoder<W>,
        ctx: &mut C,
    ) -> Result<(), minicbor::encode::Error<W::Error>> {
        let mut entries: BTreeMap<u64, &q16::CostModel> =
            self.0.unknown.iter().map(|(k, v)| (*k, v)).collect();
        if let Some(m) = &self.0.plutus_v1 {
            entries.insert(0, m);
        }
        if let Some(m) = &self.0.plutus_v2 {
            entries.insert(1, m);
        }
        if let Some(m) = &self.0.plutus_v3 {
            entries.insert(2, m);
        }

        e.map(entries.len() as u64)?;
        for (lang, model) in entries {
            e.u64(lang)?;
            e.encode_with(model, ctx)?;
        }
        Ok(())
    }
}

struct WireProtocolParam<'a>(&'a q16::ProtocolParam);

impl<C> minicbor::Encode<C> for WireProtocolParam<'_> {
    fn encode<W: minicbor::encode::Write>(
        &self,
        e: &mut minicbor::Encoder<W>,
        ctx: &mut C,
    ) -> Result<(), minicbor::encode::Error<W::Error>> {
        let q16::ProtocolParam {
            minfee_a,
            minfee_b,
            max_block_body_size,
            max_transaction_size,
            max_block_header_size,
            key_deposit,
            pool_deposit,
            maximum_epoch,
            desired_number_of_stake_pools,
            pool_pledge_influence,
            expansion_rate,
            treasury_growth_rate,
            protocol_version,
            min_pool_cost,
            ada_per_utxo_byte,
            cost_models_for_script_languages,
            execution_costs,
            max_tx_ex_units,
            max_block_ex_units,
            max_value_size,
            collateral_percentage,
            max_collateral_inputs,
            pool_voting_thresholds,
            drep_voting_thresholds,
            min_committee_size,
            committee_term_limit,
            governance_action_validity_period,
            governance_action_deposit,
            drep_deposit,
            drep_inactivity_period,
            minfee_refscript_cost_per_byte,
        } = self.0;

        let present = [
            minfee_a.is_some(),
            minfee_b.is_some(),
            max_block_body_size.is_some(),
            max_transaction_size.is_some(),
            max_block_header_size.is_some(),
            key_deposit.is_some(),
            pool_deposit.is_some(),
            maximum_epoch.is_some(),
            desired_number_of_stake_pools.is_some(),
            pool_pledge_influence.is_some(),
            expansion_rate.is_some(),
            treasury_growth_rate.is_some(),
            protocol_version.is_some(),
            min_pool_cost.is_some(),
            ada_per_utxo_byte.is_some(),
            cost_models_for_script_languages.is_some(),
            execution_costs.is_some(),
            max_tx_ex_units.is_some(),
            max_block_ex_units.is_some(),
            max_value_size.is_some(),
            collateral_percentage.is_some(),
            max_collateral_inputs.is_some(),
            pool_voting_thresholds.is_some(),
            drep_voting_thresholds.is_some(),
            min_committee_size.is_some(),
            committee_term_limit.is_some(),
            governance_action_validity_period.is_some(),
            governance_action_deposit.is_some(),
            drep_deposit.is_some(),
            drep_inactivity_period.is_some(),
            minfee_refscript_cost_per_byte.is_some(),
        ];

        let len = present
            .iter()
            .rposition(|&is_some| is_some)
            .map_or(0, |last| last + 1);

        e.array(len as u64)?;
        for idx in 0..len {
            match idx {
                0 => e.encode_with(minfee_a, ctx)?,
                1 => e.encode_with(minfee_b, ctx)?,
                2 => e.encode_with(max_block_body_size, ctx)?,
                3 => e.encode_with(max_transaction_size, ctx)?,
                4 => e.encode_with(max_block_header_size, ctx)?,
                5 => e.encode_with(key_deposit, ctx)?,
                6 => e.encode_with(pool_deposit, ctx)?,
                7 => e.encode_with(maximum_epoch, ctx)?,
                8 => e.encode_with(desired_number_of_stake_pools, ctx)?,
                9 => e.encode_with(pool_pledge_influence, ctx)?,
                10 => e.encode_with(expansion_rate, ctx)?,
                11 => e.encode_with(treasury_growth_rate, ctx)?,
                12 => e.encode_with(protocol_version, ctx)?,
                13 => e.encode_with(min_pool_cost, ctx)?,
                14 => e.encode_with(ada_per_utxo_byte, ctx)?,
                15 => e.encode_with(
                    cost_models_for_script_languages
                        .as_ref()
                        .map(WireCostModels),
                    ctx,
                )?,
                16 => e.encode_with(execution_costs, ctx)?,
                17 => e.encode_with(max_tx_ex_units, ctx)?,
                18 => e.encode_with(max_block_ex_units, ctx)?,
                19 => e.encode_with(max_value_size, ctx)?,
                20 => e.encode_with(collateral_percentage, ctx)?,
                21 => e.encode_with(max_collateral_inputs, ctx)?,
                22 => e.encode_with(pool_voting_thresholds, ctx)?,
                23 => e.encode_with(drep_voting_thresholds, ctx)?,
                24 => e.encode_with(min_committee_size, ctx)?,
                25 => e.encode_with(committee_term_limit, ctx)?,
                26 => e.encode_with(governance_action_validity_period, ctx)?,
                27 => e.encode_with(governance_action_deposit, ctx)?,
                28 => e.encode_with(drep_deposit, ctx)?,
                29 => e.encode_with(drep_inactivity_period, ctx)?,
                30 => e.encode_with(minfee_refscript_cost_per_byte, ctx)?,
                _ => unreachable!(),
            };
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dolos_cardano::{load_epoch, PParamValue};
    use dolos_core::{StateStore as _, StateWriter as _};
    use dolos_testing::toy_domain::ToyDomain;
    use pallas::codec::{minicbor, utils::AnyCbor};

    use super::*;

    #[test]
    fn build_protocol_params_encodes_plutus_v4_under_language_3() {
        let domain = ToyDomain::new(None, None);

        // Baseline without unknown cost models matches Pallas's derived encoding
        // byte-for-byte.
        let baseline = build_protocol_params(&domain).unwrap();
        assert_eq!(
            encode_protocol_params_response(&baseline).as_slice(),
            AnyCbor::from_encode((baseline.clone(),)).as_slice()
        );
        let mut baseline_trailing_none = baseline;
        baseline_trailing_none.minfee_refscript_cost_per_byte = None;
        assert_eq!(
            encode_protocol_params_response(&baseline_trailing_none).as_slice(),
            AnyCbor::from_encode((baseline_trailing_none,)).as_slice()
        );

        let v4_model = vec![100_788, -900, 420];
        let other_unknown: BTreeMap<u64, Vec<i64>> = [(4, vec![42, 43])].into_iter().collect();

        let mut epoch = load_epoch::<ToyDomain>(domain.state()).unwrap();
        let updated = epoch
            .pparams
            .unwrap_live()
            .clone()
            .with(PParamValue::CostModelsUnknown(other_unknown))
            .with(PParamValue::CostModelsPlutusV4(v4_model.clone()));
        epoch.pparams.replace(updated, epoch.number);

        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&(), &epoch).unwrap();
        writer.commit().unwrap();

        let params = build_protocol_params(&domain).unwrap();
        let cost_models = params
            .cost_models_for_script_languages
            .as_ref()
            .expect("cost models present");
        let unknown_map: BTreeMap<u64, Vec<i64>> = cost_models.unknown.iter().cloned().collect();
        assert_eq!(unknown_map.get(&3), Some(&v4_model));
        assert_eq!(unknown_map.get(&4), Some(&vec![42, 43]));

        // Verify the wire encoding served by `GetCurrentPParams` preserves key 3 and
        // key 4.
        let encoded = encode_protocol_params_response(&params);
        let (decoded,): (q16::ProtocolParam,) = minicbor::decode(encoded.as_ref()).unwrap();
        assert_eq!(decoded, params);
        let decoded_models = decoded
            .cost_models_for_script_languages
            .expect("decoded cost models");
        let decoded_unknown: BTreeMap<u64, Vec<i64>> =
            decoded_models.unknown.iter().cloned().collect();
        assert_eq!(decoded_unknown.get(&3), Some(&v4_model));
        assert_eq!(decoded_unknown.get(&4), Some(&vec![42, 43]));
        assert!(decoded_models.plutus_v3.is_some());
    }
}
