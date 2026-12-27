//! Dijkstra era genesis configuration.
//!
//! Mirrors `UpgradeDijkstraPParams` in `cardano-ledger`'s
//! `Cardano.Ledger.Dijkstra.PParams`.

use std::{num::NonZeroU32, path::Path};

use pallas::ledger::primitives::{Coin, ExUnits, RationalNumber, UnitInterval};
use serde::{de, Deserialize, Deserializer};
use serde_json::value::RawValue;

/// Initial parameter count for PlutusV4 in a Dijkstra genesis file
/// (`costModelInitParamCount PlutusV4` in `Cardano.Ledger.Plutus.CostModels`).
pub const PLUTUS_V4_COST_MODEL_LEN: usize = 369;

/// Maximum decimal exponent allowed by
/// `Cardano.Ledger.BaseTypes.maxDecimalsWord64`.
const MAX_DECIMALS_WORD64: i32 = 19;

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
    #[serde(deserialize_with = "deserialize_plutus_v4_cost_model")]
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

fn deserialize_plutus_v4_cost_model<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<i64>, D::Error> {
    let values = Vec::<i64>::deserialize(deserializer)?;
    if values.len() != PLUTUS_V4_COST_MODEL_LEN {
        return Err(de::Error::custom(format!(
            "plutusV4CostModel must have exactly {PLUTUS_V4_COST_MODEL_LEN} entries, got {}",
            values.len()
        )));
    }
    Ok(values)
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

/// Parse a non-negative decimal or scientific JSON number lexeme (e.g. `"1.2"`,
/// `"0.99999999999999999"`, `"1e-19"`) into an exact reduced
/// [`RationalNumber`].
///
/// Mirrors `fromScientificBoundedRatioWord64` in `Cardano.Ledger.BaseTypes`.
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
        Some((i, f)) => {
            if i.is_empty() || f.is_empty() {
                return Err(format!("invalid decimal rational: {s}"));
            }
            (i, f)
        }
        None => {
            if mantissa.is_empty() {
                return Err(format!("invalid decimal rational: {s}"));
            }
            (mantissa, "")
        }
    };

    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid decimal rational: {s}"));
    }

    let digits = format!("{int_part}{frac_part}");
    let trimmed_leading = digits.trim_start_matches('0');
    if trimmed_leading.is_empty() {
        return Ok(RationalNumber {
            numerator: 0,
            denominator: 1,
        });
    }

    // Normalize trailing zeros as `Data.Scientific.normalize` does before
    // checking `maxDecimalsWord64` and parsing the mantissa.
    let significant = trimmed_leading.trim_end_matches('0');
    let trailing_zeros = i32::try_from(trimmed_leading.len() - significant.len())
        .map_err(|_| format!("decimal rational has too many digits: {s}"))?;

    let frac_len = i32::try_from(frac_part.len())
        .map_err(|_| format!("decimal rational has too many digits: {s}"))?;
    let total_exp = exp10
        .checked_sub(frac_len)
        .and_then(|e| e.checked_add(trailing_zeros))
        .ok_or_else(|| format!("decimal rational exponent out of range: {s}"))?;

    if total_exp < -MAX_DECIMALS_WORD64 {
        return Err(format!("decimal rational too precise: {s}"));
    }
    if total_exp > MAX_DECIMALS_WORD64 {
        return Err(format!("decimal rational too large: {s}"));
    }

    let coeff: u128 = significant
        .parse()
        .map_err(|_| format!("decimal rational mantissa out of range: {s}"))?;

    if total_exp >= 0 {
        let scale = 10u128
            .checked_pow(total_exp as u32)
            .ok_or_else(|| format!("decimal rational too large: {s}"))?;
        let num = coeff
            .checked_mul(scale)
            .ok_or_else(|| format!("decimal rational too large: {s}"))?;
        reduce_rational(num, 1)
    } else {
        let den = 10u128
            .checked_pow(total_exp.unsigned_abs())
            .ok_or_else(|| format!("decimal rational too precise: {s}"))?;
        reduce_rational(coeff, den)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFraction {
    numerator: u128,
    denominator: u128,
}

struct NonNegativeRational(RationalNumber);

impl<'de> Deserialize<'de> for NonNegativeRational {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Capture the original JSON token verbatim so decimal numbers do not
        // pass through `f64` rounding.
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        let token = raw.get().trim();

        let value = if token.starts_with('{') {
            let frac: RawFraction = serde_json::from_str(token).map_err(de::Error::custom)?;
            reduce_rational(frac.numerator, frac.denominator).map_err(de::Error::custom)?
        } else if token.starts_with('-') || token.as_bytes().first().is_some_and(u8::is_ascii_digit)
        {
            parse_non_negative_decimal(token).map_err(de::Error::custom)?
        } else {
            return Err(de::Error::custom(
                "expected a non-negative JSON number or {numerator, denominator} object",
            ));
        };

        Ok(NonNegativeRational(value))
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

    fn sample_cost_model() -> Vec<i64> {
        (0..PLUTUS_V4_COST_MODEL_LEN as i64)
            .map(|i| if i % 7 == 0 { -i } else { i * 100 + 1 })
            .collect()
    }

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
            "plutusV4CostModel": sample_cost_model(),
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

    fn raw_json_with(replacements: &[(&str, &str)]) -> String {
        let mut s = serde_json::to_string(&sample_json()).unwrap();
        for (field, raw_value) in replacements {
            // Splice the raw numeric token directly into the serialized JSON so
            // it never passes through `serde_json::Value` / `f64`.
            let needle = format!("\"{field}\":");
            let start = s.find(&needle).unwrap() + needle.len();
            let rest = &s[start..];
            let end_offset = rest.find([',', '}']).unwrap();
            s.replace_range(start..start + end_offset, raw_value);
        }
        s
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

        let mut string_rat = sample_json();
        string_rat["minPoolMargin"] = serde_json::json!("0.5");
        assert!(serde_json::from_value::<DijkstraGenesis>(string_rat).is_err());
    }

    #[test]
    fn preserves_exact_decimal_and_scientific_rationals_beyond_f64_precision() {
        let raw = raw_json_with(&[
            ("minPoolMargin", "0.99999999999999999"),
            ("leiosQuorumStakeThreshold", "0.9999999999999999999"),
            ("perasQuorumThresholdSafetyMargin", "1e-19"),
            ("refScriptCostMultiplier", "1.234567890123456789e1"),
            ("perasHealingFactor", "0.500000000000000000000000"),
            ("maxPledgeLeverage", "18446744073709551615"),
        ]);

        let g = DijkstraGenesis::from_slice(raw.as_bytes()).unwrap();
        assert_eq!(
            g.min_pool_margin,
            RationalNumber {
                numerator: 99_999_999_999_999_999,
                denominator: 100_000_000_000_000_000,
            }
        );
        assert_eq!(
            g.leios_quorum_stake_threshold,
            RationalNumber {
                numerator: 9_999_999_999_999_999_999,
                denominator: 10_000_000_000_000_000_000,
            }
        );
        assert_eq!(
            g.peras_quorum_threshold_safety_margin,
            RationalNumber {
                numerator: 1,
                denominator: 10_000_000_000_000_000_000,
            }
        );
        assert_eq!(
            g.ref_script_cost_multiplier,
            RationalNumber {
                numerator: 1_234_567_890_123_456_789,
                denominator: 100_000_000_000_000_000,
            }
        );
        assert_eq!(
            g.peras_healing_factor,
            RationalNumber {
                numerator: 1,
                denominator: 2,
            }
        );
        assert_eq!(
            g.max_pledge_leverage,
            Some(RationalNumber {
                numerator: u64::MAX,
                denominator: 1,
            })
        );

        // Over-precision, overflow, and unit-interval violations beyond f64 precision
        // fail.
        for (field, bad) in [
            ("minPoolMargin", "1.00000000000000001"),
            ("perasQuorumThresholdSafetyMargin", "1e-20"),
            ("maxPledgeLeverage", "18446744073709551616"),
            ("refScriptCostMultiplier", "1e20"),
        ] {
            let bad_json = raw_json_with(&[(field, bad)]);
            assert!(
                DijkstraGenesis::from_slice(bad_json.as_bytes()).is_err(),
                "expected error for {field}={bad}"
            );
        }
    }

    #[test]
    fn rejects_wrong_plutus_v4_cost_model_length() {
        for bad_len in [
            0,
            3,
            PLUTUS_V4_COST_MODEL_LEN - 1,
            PLUTUS_V4_COST_MODEL_LEN + 1,
        ] {
            let mut json = sample_json();
            json["plutusV4CostModel"] = serde_json::json!(vec![1i64; bad_len]);
            let err = serde_json::from_value::<DijkstraGenesis>(json).unwrap_err();
            assert!(
                err.to_string().contains("369"),
                "unexpected error for len {bad_len}: {err}"
            );
        }
    }
}
