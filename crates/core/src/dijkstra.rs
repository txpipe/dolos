//! Dijkstra era genesis configuration.
//!
//! Mirrors `UpgradeDijkstraPParams` in `cardano-ledger`'s
//! `Cardano.Ledger.Dijkstra.PParams`.

use std::{num::NonZeroU32, path::Path};

use pallas::ledger::primitives::{Coin, ExUnits, RationalNumber, UnitInterval};
use serde::{
    de::{self, MapAccess, Visitor},
    Deserialize, Deserializer,
};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DijkstraGenesis {
    pub max_ref_script_size_per_block: u32,
    pub max_ref_script_size_per_tx: u32,
    pub ref_script_cost_stride: NonZeroU32,
    #[serde(deserialize_with = "deserialize_positive_interval")]
    pub ref_script_cost_multiplier: RationalNumber,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_non_negative_interval"
    )]
    pub max_pledge_leverage: Option<RationalNumber>,
    #[serde(deserialize_with = "deserialize_unit_interval")]
    pub min_pool_margin: UnitInterval,
    pub plutus_v4_cost_model: Vec<i64>,
    pub leios_announcement_period_length: u32,
    pub leios_vote_period_length: u32,
    pub leios_diffusion_period_length: u32,
    pub leios_committee_size: u16,
    #[serde(deserialize_with = "deserialize_unit_interval")]
    pub leios_quorum_stake_threshold: UnitInterval,
    pub max_endorser_block_references_size: u32,
    pub max_endorser_block_txs_size: u32,
    #[serde(deserialize_with = "deserialize_ex_units")]
    pub max_endorser_block_execution_units: ExUnits,
    pub max_ref_script_size_per_endorser_block: u32,
    pub peras_min_candidate_block_age: u64,
    #[serde(deserialize_with = "deserialize_positive_interval")]
    pub peras_healing_factor: RationalNumber,
    pub peras_cert_boost: u16,
    pub peras_target_committee_size: u16,
    pub peras_bootstrap_round: Option<u32>,
    #[serde(deserialize_with = "deserialize_unit_interval")]
    pub peras_quorum_threshold_safety_margin: UnitInterval,
    pub ref_inputs_cost_per_multi_asset_byte: Coin,
    pub ref_inputs_cost_per_datum_byte: Coin,
}

impl DijkstraGenesis {
    pub fn from_file(path: &Path) -> Result<Self, std::io::Error> {
        let file = std::fs::File::open(path)?;
        let reader = std::io::BufReader::new(file);
        let parsed: Self = serde_json::from_reader(reader)?;
        Ok(parsed)
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

#[derive(Deserialize)]
struct RawExUnits {
    #[serde(alias = "exUnitsMem")]
    memory: u64,
    #[serde(alias = "exUnitsSteps")]
    steps: u64,
}

fn deserialize_ex_units<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ExUnits, D::Error> {
    let raw = RawExUnits::deserialize(deserializer)?;
    Ok(ExUnits {
        mem: raw.memory,
        steps: raw.steps,
    })
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

fn reduce_rational(numerator: u128, denominator: u128) -> Result<RationalNumber, String> {
    if denominator == 0 {
        return Err("rational denominator cannot be zero".to_string());
    }
    if numerator == 0 {
        return Ok(RationalNumber {
            numerator: 0,
            denominator: 1,
        });
    }
    let g = gcd_u128(numerator, denominator);
    let num = u64::try_from(numerator / g)
        .map_err(|_| format!("rational numerator overflows u64: {numerator}/{denominator}"))?;
    let den = u64::try_from(denominator / g)
        .map_err(|_| format!("rational denominator overflows u64: {numerator}/{denominator}"))?;
    Ok(RationalNumber {
        numerator: num,
        denominator: den,
    })
}

/// Parse a non-negative decimal or scientific string (e.g. `"1.2"`, `"0.05"`,
/// `"1e-3"`) into an exact reduced [`RationalNumber`].
fn parse_non_negative_decimal(s: &str) -> Result<RationalNumber, String> {
    if s.starts_with('-') {
        return Err(format!("negative rational value: {s}"));
    }

    let (mantissa, exp10): (&str, i32) = match s.find(['e', 'E']) {
        Some(pos) => {
            let exp: i32 = s[pos + 1..]
                .parse()
                .map_err(|_| format!("invalid exponent in rational: {s}"))?;
            (&s[..pos], exp)
        }
        None => (s, 0),
    };

    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };

    let digits = format!("{int_part}{frac_part}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid decimal rational: {s}"));
    }

    let coeff: u128 = digits
        .parse()
        .map_err(|_| format!("decimal rational mantissa out of range: {s}"))?;
    if coeff == 0 {
        return Ok(RationalNumber {
            numerator: 0,
            denominator: 1,
        });
    }

    let total_exp = exp10
        .checked_sub(
            i32::try_from(frac_part.len())
                .map_err(|_| format!("decimal rational has too many digits: {s}"))?,
        )
        .ok_or_else(|| format!("decimal rational exponent out of range: {s}"))?;

    if total_exp >= 0 {
        let scale = 10u128
            .checked_pow(total_exp as u32)
            .ok_or_else(|| format!("decimal rational too large: {s}"))?;
        let num = coeff
            .checked_mul(scale)
            .ok_or_else(|| format!("decimal rational too large: {s}"))?;
        reduce_rational(num, 1)
    } else {
        let neg_exp = total_exp.unsigned_abs();
        let den = 10u128
            .checked_pow(neg_exp)
            .ok_or_else(|| format!("decimal rational too precise: {s}"))?;
        reduce_rational(coeff, den)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFraction {
    numerator: u64,
    denominator: u64,
}

struct NonNegativeRational(RationalNumber);

impl<'de> Deserialize<'de> for NonNegativeRational {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RationalVisitor;

        impl<'de> Visitor<'de> for RationalVisitor {
            type Value = RationalNumber;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a non-negative JSON number or {numerator, denominator} object")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(RationalNumber {
                    numerator: v,
                    denominator: 1,
                })
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                if v < 0 {
                    return Err(E::custom(format!("negative rational value: {v}")));
                }
                Ok(RationalNumber {
                    numerator: v as u64,
                    denominator: 1,
                })
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                if !v.is_finite() || v < 0.0 {
                    return Err(E::custom(format!("invalid rational value: {v}")));
                }
                if v == 0.0 {
                    return Ok(RationalNumber {
                        numerator: 0,
                        denominator: 1,
                    });
                }
                parse_non_negative_decimal(&v.to_string()).map_err(E::custom)
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                let raw = RawFraction::deserialize(de::value::MapAccessDeserializer::new(map))?;
                reduce_rational(raw.numerator.into(), raw.denominator.into())
                    .map_err(de::Error::custom)
            }
        }

        deserializer
            .deserialize_any(RationalVisitor)
            .map(NonNegativeRational)
    }
}

fn deserialize_optional_non_negative_interval<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<RationalNumber>, D::Error> {
    Ok(Option::<NonNegativeRational>::deserialize(deserializer)?.map(|r| r.0))
}

fn deserialize_positive_interval<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<RationalNumber, D::Error> {
    let r = NonNegativeRational::deserialize(deserializer)?.0;
    if r.numerator == 0 {
        return Err(de::Error::custom("positive interval must be > 0"));
    }
    Ok(r)
}

fn deserialize_unit_interval<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<UnitInterval, D::Error> {
    let r = NonNegativeRational::deserialize(deserializer)?.0;
    if r.numerator > r.denominator {
        return Err(de::Error::custom(format!(
            "unit interval must be <= 1, got {}/{}",
            r.numerator, r.denominator
        )));
    }
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_json() -> serde_json::Value {
        serde_json::json!({
            "maxRefScriptSizePerBlock": 1048576,
            "maxRefScriptSizePerTx": 204800,
            "refScriptCostStride": 25600,
            "refScriptCostMultiplier": 1.2,
            "refInputsCostPerMultiAssetByte": 0,
            "refInputsCostPerDatumByte": 0,
            "maxPledgeLeverage": null,
            "minPoolMargin": 0,
            "plutusV4CostModel": [100788, -900, 420],
            "leiosAnnouncementPeriodLength": 1000,
            "leiosVotePeriodLength": 4000,
            "leiosDiffusionPeriodLength": 7000,
            "leiosCommitteeSize": 600,
            "leiosQuorumStakeThreshold": 0.75,
            "maxEndorserBlockReferencesSize": 40000,
            "maxEndorserBlockTxsSize": 260000,
            "maxEndorserBlockExecutionUnits": {
                "memory": 720000000,
                "steps": 200000000000u64
            },
            "maxRefScriptSizePerEndorserBlock": 4000000,
            "perasMinCandidateBlockAge": 90,
            "perasHealingFactor": 0.5,
            "perasCertBoost": 15,
            "perasTargetCommitteeSize": 800,
            "perasBootstrapRound": null,
            "perasQuorumThresholdSafetyMargin": 0.05
        })
    }

    #[test]
    fn parses_exact_rationals_and_nullables() {
        let g: DijkstraGenesis = serde_json::from_value(sample_json()).unwrap();

        assert_eq!(
            g.ref_script_cost_multiplier,
            RationalNumber {
                numerator: 6,
                denominator: 5
            }
        );
        assert_eq!(g.max_pledge_leverage, None);
        assert_eq!(
            g.min_pool_margin,
            RationalNumber {
                numerator: 0,
                denominator: 1
            }
        );
        assert_eq!(
            g.leios_quorum_stake_threshold,
            RationalNumber {
                numerator: 3,
                denominator: 4
            }
        );
        assert_eq!(
            g.peras_healing_factor,
            RationalNumber {
                numerator: 1,
                denominator: 2
            }
        );
        assert_eq!(
            g.peras_quorum_threshold_safety_margin,
            RationalNumber {
                numerator: 1,
                denominator: 20
            }
        );
        assert_eq!(g.peras_bootstrap_round, None);
        assert_eq!(
            g.max_endorser_block_execution_units,
            ExUnits {
                mem: 720_000_000,
                steps: 200_000_000_000
            }
        );
    }

    #[test]
    fn accepts_object_rationals_non_null_nullables_and_exunits_aliases() {
        let mut json = sample_json();
        json["refScriptCostMultiplier"] = serde_json::json!({"numerator": 12, "denominator": 10});
        json["maxPledgeLeverage"] = serde_json::json!(2.5);
        json["perasBootstrapRound"] = serde_json::json!(42);
        json["maxEndorserBlockExecutionUnits"] =
            serde_json::json!({"exUnitsMem": 100, "exUnitsSteps": 200});

        let g: DijkstraGenesis = serde_json::from_value(json).unwrap();
        assert_eq!(
            g.ref_script_cost_multiplier,
            RationalNumber {
                numerator: 6,
                denominator: 5
            }
        );
        assert_eq!(
            g.max_pledge_leverage,
            Some(RationalNumber {
                numerator: 5,
                denominator: 2
            })
        );
        assert_eq!(g.peras_bootstrap_round, Some(42));
        assert_eq!(
            g.max_endorser_block_execution_units,
            ExUnits {
                mem: 100,
                steps: 200
            }
        );
    }

    #[test]
    fn omitted_max_pledge_leverage_defaults_to_none() {
        let mut json = sample_json();
        json.as_object_mut().unwrap().remove("maxPledgeLeverage");
        let g: DijkstraGenesis = serde_json::from_value(json).unwrap();
        assert_eq!(g.max_pledge_leverage, None);
    }

    #[test]
    fn rejects_out_of_bounds_values() {
        let mut zero_stride = sample_json();
        zero_stride["refScriptCostStride"] = serde_json::json!(0);
        assert!(serde_json::from_value::<DijkstraGenesis>(zero_stride).is_err());

        let mut zero_positive = sample_json();
        zero_positive["refScriptCostMultiplier"] = serde_json::json!(0);
        assert!(serde_json::from_value::<DijkstraGenesis>(zero_positive).is_err());

        let mut over_unit = sample_json();
        over_unit["minPoolMargin"] = serde_json::json!(1.1);
        assert!(serde_json::from_value::<DijkstraGenesis>(over_unit).is_err());

        let mut neg_leverage = sample_json();
        neg_leverage["maxPledgeLeverage"] = serde_json::json!(-1);
        assert!(serde_json::from_value::<DijkstraGenesis>(neg_leverage).is_err());

        let mut zero_den = sample_json();
        zero_den["perasHealingFactor"] = serde_json::json!({"numerator": 1, "denominator": 0});
        assert!(serde_json::from_value::<DijkstraGenesis>(zero_den).is_err());
    }
}
