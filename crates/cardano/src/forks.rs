use crate::{utils::float_to_rational, PParamValue, PParamsSet, ShallowEpochValue};
use dolos_core::{ChainError, Genesis};
use pallas::{
    crypto::hash::Hash,
    interop::hardano::configs::{alonzo, byron, conway, dijkstra, shelley},
    ledger::primitives::{
        conway::{DRepVotingThresholds, PoolVotingThresholds},
        CostModel, ExUnits, Nonce, NonceVariant,
    },
};
use tracing::debug;

pub type Val = PParamValue;

fn from_config_nonce(config: &shelley::ExtraEntropy) -> Nonce {
    Nonce {
        variant: match config.tag {
            shelley::NonceVariant::NeutralNonce => NonceVariant::NeutralNonce,
            shelley::NonceVariant::Nonce => NonceVariant::Nonce,
        },
        hash: config.hash.as_ref().map(|x| {
            let bytes = hex::decode(x).unwrap();
            Hash::from(bytes.as_slice())
        }),
    }
}

fn from_config_exunits(config: &alonzo::ExUnits) -> ExUnits {
    ExUnits {
        mem: config.ex_units_mem,
        steps: config.ex_units_steps,
    }
}

fn from_alonzo_cost_models_map(
    config: &alonzo::CostModelPerLanguage,
    language: &alonzo::Language,
) -> Option<CostModel> {
    config
        .iter()
        .filter(|(k, _)| *k == language)
        .map(|(_, v)| CostModel::from(v.clone()))
        .next()
}

fn from_conway_pool_voting_thresholds(
    config: &conway::PoolVotingThresholds,
) -> PoolVotingThresholds {
    PoolVotingThresholds {
        motion_no_confidence: float_to_rational(config.motion_no_confidence),
        committee_normal: float_to_rational(config.committee_normal),
        committee_no_confidence: float_to_rational(config.committee_no_confidence),
        hard_fork_initiation: float_to_rational(config.hard_fork_initiation),
        security_voting_threshold: float_to_rational(config.pp_security_group),
    }
}

fn from_conway_drep_voting_thresholds(
    config: &conway::DRepVotingThresholds,
) -> DRepVotingThresholds {
    pallas::ledger::primitives::conway::DRepVotingThresholds {
        motion_no_confidence: float_to_rational(config.motion_no_confidence),
        committee_normal: float_to_rational(config.committee_normal),
        committee_no_confidence: float_to_rational(config.committee_no_confidence),
        update_constitution: float_to_rational(config.update_to_constitution),
        hard_fork_initiation: float_to_rational(config.hard_fork_initiation),
        pp_network_group: float_to_rational(config.pp_network_group),
        pp_economic_group: float_to_rational(config.pp_economic_group),
        pp_technical_group: float_to_rational(config.pp_technical_group),
        pp_governance_group: float_to_rational(config.pp_gov_group),
        treasury_withdrawal: float_to_rational(config.treasury_withdrawal),
    }
}

// Byron epochs last 10k slots (10 * k) per cardano-node, where k is protocol_consts.k from Byron genesis.
const BYRON_EPOCH_SLOTS_PER_K: u64 = 10;

pub fn from_byron_genesis(byron: &byron::GenesisFile) -> PParamsSet {
    let version = &byron.block_version_data;

    let slot_length_in_secs = version.slot_duration / 1000;
    let epoch_length = BYRON_EPOCH_SLOTS_PER_K * byron.protocol_consts.k as u64;

    PParamsSet::default()
        .with(Val::ProtocolVersion((0, 0)))
        .with(Val::SystemStart(byron.start_time))
        .with(Val::SlotLength(slot_length_in_secs))
        .with(Val::EpochLength(epoch_length))
        .with(Val::MinFeeA(version.tx_fee_policy.multiplier))
        .with(Val::MinFeeB(version.tx_fee_policy.summand))
        .with(Val::MaxBlockBodySize(version.max_block_size))
        .with(Val::MaxTransactionSize(version.max_tx_size))
        .with(Val::MaxBlockHeaderSize(version.max_header_size))
}

pub fn from_shelley_genesis(shelley: &shelley::GenesisFile) -> PParamsSet {
    let system_start = chrono::DateTime::parse_from_rfc3339(shelley.system_start.as_ref().unwrap())
        .expect("invalid system start value");

    let epoch_length = shelley.epoch_length.unwrap_or_default();
    let slot_length = shelley.slot_length.unwrap_or_default();
    let shelley = &shelley.protocol_params;
    let version = &shelley.protocol_version;

    PParamsSet::default()
        .with(Val::SystemStart(system_start.timestamp() as u64))
        .with(Val::ProtocolVersion(version.clone().into()))
        .with(Val::EpochLength(epoch_length as u64))
        .with(Val::SlotLength(slot_length as u64))
        .with(Val::MaxBlockBodySize(shelley.max_block_body_size as u64))
        .with(Val::MaxTransactionSize(shelley.max_tx_size as u64))
        .with(Val::MaxBlockHeaderSize(
            shelley.max_block_header_size as u64,
        ))
        .with(Val::KeyDeposit(shelley.key_deposit))
        .with(Val::MinUtxoValue(shelley.min_utxo_value))
        .with(Val::MinFeeA(shelley.min_fee_a as u64))
        .with(Val::MinFeeB(shelley.min_fee_b as u64))
        .with(Val::PoolDeposit(shelley.pool_deposit))
        .with(Val::DesiredNumberOfStakePools(shelley.n_opt))
        .with(Val::MinPoolCost(shelley.min_pool_cost))
        .with(Val::ExpansionRate(shelley.rho.clone()))
        .with(Val::TreasuryGrowthRate(shelley.tau.clone()))
        .with(Val::MaximumEpoch(shelley.e_max))
        .with(Val::PoolPledgeInfluence(shelley.a0.clone()))
        .with(Val::DecentralizationConstant(
            shelley.decentralisation_param.clone(),
        ))
        .with(Val::ExtraEntropy(from_config_nonce(&shelley.extra_entropy)))
}

pub fn into_alonzo(previous: &PParamsSet, genesis: &alonzo::GenesisFile) -> PParamsSet {
    let set = previous
        .clone()
        .with(Val::ProtocolVersion((5, 0)))
        .with(Val::AdaPerUtxoByte(genesis.lovelace_per_utxo_word))
        .with(Val::ExecutionCosts(genesis.execution_prices.clone().into()))
        .with(Val::MaxTxExUnits(from_config_exunits(
            &genesis.max_tx_ex_units,
        )))
        .with(Val::MaxBlockExUnits(from_config_exunits(
            &genesis.max_block_ex_units,
        )))
        .with(Val::MaxValueSize(genesis.max_value_size))
        .with(Val::CollateralPercentage(genesis.collateral_percentage))
        .with(Val::MaxCollateralInputs(genesis.max_collateral_inputs));

    if let Some(v1) = from_alonzo_cost_models_map(&genesis.cost_models, &alonzo::Language::PlutusV1)
    {
        set.with(Val::CostModelsPlutusV1(v1))
    } else {
        set
    }
}

pub fn into_babbage(previous: &PParamsSet, genesis: &alonzo::GenesisFile) -> PParamsSet {
    // In the hardfork, the value got translated from words to bytes
    // Since the transformation from words to bytes is hardcoded, the transformation
    // here is also hardcoded
    let ada_per_utxo_byte = previous.ada_per_utxo_byte().unwrap_or_default() / 8;

    let set = previous
        .clone()
        .with(Val::ProtocolVersion((7, 0)))
        .with(Val::AdaPerUtxoByte(ada_per_utxo_byte));

    if let Some(v2) = from_alonzo_cost_models_map(&genesis.cost_models, &alonzo::Language::PlutusV2)
    {
        set.with(Val::CostModelsPlutusV2(v2))
    } else {
        set
    }
}

pub fn into_conway(previous: &PParamsSet, genesis: &conway::GenesisFile) -> PParamsSet {
    previous
        .clone()
        .with(Val::ProtocolVersion((9, 0)))
        .with(Val::CostModelsPlutusV3(
            genesis.plutus_v3_cost_model.clone(),
        ))
        .with(Val::PoolVotingThresholds(
            from_conway_pool_voting_thresholds(&genesis.pool_voting_thresholds),
        ))
        .with(Val::DrepVotingThresholds(
            from_conway_drep_voting_thresholds(&genesis.d_rep_voting_thresholds),
        ))
        .with(Val::MinCommitteeSize(genesis.committee_min_size))
        .with(Val::CommitteeTermLimit(
            genesis.committee_max_term_length.into(),
        ))
        .with(Val::GovernanceActionValidityPeriod(
            genesis.gov_action_lifetime.into(),
        ))
        .with(Val::GovernanceActionDeposit(genesis.gov_action_deposit))
        .with(Val::DrepDeposit(genesis.d_rep_deposit))
        .with(Val::DrepInactivityPeriod(genesis.d_rep_activity.into()))
        .with(Val::MinFeeRefScriptCostPerByte(
            pallas::ledger::primitives::conway::RationalNumber {
                numerator: genesis.min_fee_ref_script_cost_per_byte,
                denominator: 1,
            },
        ))
}

pub fn into_dijkstra(previous: &PParamsSet, genesis: &dijkstra::GenesisFile) -> PParamsSet {
    previous
        .clone()
        .with(Val::ProtocolVersion((12, 0)))
        .with(Val::CostModelsPlutusV4(
            genesis.plutus_v4_cost_model.clone(),
        ))
        .with(Val::MaxRefScriptSizePerBlock(
            genesis.max_ref_script_size_per_block.into(),
        ))
        .with(Val::MaxRefScriptSizePerTx(
            genesis.max_ref_script_size_per_tx.into(),
        ))
        .with(Val::RefScriptCostStride(
            genesis.ref_script_cost_stride.get().into(),
        ))
        .with(Val::RefScriptCostMultiplier(
            genesis.ref_script_cost_multiplier.clone(),
        ))
        .with(Val::MaxPledgeLeverage(genesis.max_pledge_leverage.clone()))
        .with(Val::MinPoolMargin(genesis.min_pool_margin.clone()))
        .with(Val::LeiosAnnouncementPeriodLength(
            genesis.leios_announcement_period_length.into(),
        ))
        .with(Val::LeiosVotePeriodLength(
            genesis.leios_vote_period_length.into(),
        ))
        .with(Val::LeiosDiffusionPeriodLength(
            genesis.leios_diffusion_period_length.into(),
        ))
        .with(Val::LeiosCommitteeSize(genesis.leios_committee_size.into()))
        .with(Val::LeiosQuorumStakeThreshold(
            genesis.leios_quorum_stake_threshold.clone(),
        ))
        .with(Val::MaxEndorserBlockReferencesSize(
            genesis.max_endorser_block_references_size.into(),
        ))
        .with(Val::MaxEndorserBlockTxsSize(
            genesis.max_endorser_block_txs_size.into(),
        ))
        .with(Val::MaxEndorserBlockExUnits(
            genesis.max_endorser_block_execution_units,
        ))
        .with(Val::MaxRefScriptSizePerEndorserBlock(
            genesis.max_ref_script_size_per_endorser_block.into(),
        ))
        .with(Val::PerasMinCandidateBlockAge(
            genesis.peras_min_candidate_block_age,
        ))
        .with(Val::PerasHealingFactor(
            genesis.peras_healing_factor.clone(),
        ))
        .with(Val::PerasCertBoost(genesis.peras_cert_boost.into()))
        .with(Val::PerasTargetCommitteeSize(
            genesis.peras_target_committee_size.into(),
        ))
        .with(Val::PerasBootstrapRound(
            genesis.peras_bootstrap_round.map(u64::from),
        ))
        .with(Val::PerasQuorumThresholdSafetyMargin(
            genesis.peras_quorum_threshold_safety_margin.clone(),
        ))
        .with(Val::RefInputsCostPerMultiAssetByte(
            genesis.ref_inputs_cost_per_multi_asset_byte,
        ))
        .with(Val::RefInputsCostPerDatumByte(
            genesis.ref_inputs_cost_per_datum_byte,
        ))
}

/// Increments the protocol version by 1 without changing any other fields
pub fn intra_era_hardfork(current: &PParamsSet, target: u16) -> PParamsSet {
    current
        .clone()
        .with(PParamValue::ProtocolVersion((target as u64, 0)))
}

/// The highest protocol major `migrate_pparams_version` can reach.
pub const LATEST_PROTOCOL: u16 = 12;

/// Migrate the post-rotation live parameter set if `pparams` schedules an era
/// transition, returning `Ok(None)` when no protocol major bump is scheduled.
///
/// The migration takes the exact parameter set `default_transition` installs as
/// `live` (the scheduled `next` value), so build sites and pre-write checks
/// consult `migrate_pparams_version` directly rather than a duplicate table.
pub fn migrate_scheduled_pparams(
    pparams: &ShallowEpochValue<PParamsSet>,
    genesis: &Genesis,
) -> Result<Option<PParamsSet>, ChainError> {
    let (Some(transition), Some(post_rotation)) = (pparams.era_transition(), pparams.next()) else {
        return Ok(None);
    };

    migrate_pparams_version(
        transition.prev_version.into(),
        transition.new_version.into(),
        post_rotation,
        genesis,
    )
    .map(Some)
}

// Source: https://github.com/cardano-foundation/CIPs/blob/master/CIP-0059/feature-table.md
pub fn migrate_pparams_version(
    from: u16,
    to: u16,
    current: &PParamsSet,
    genesis: &Genesis,
) -> Result<PParamsSet, ChainError> {
    debug!(from, to, "migrating pparams version");

    match (from, to) {
        // Protocol starts at version 0;
        // There was one intra-era "hard fork" in byron (even though they weren't called that yet)
        (0, 1) => Ok(intra_era_hardfork(current, to)),
        // Protocol version 2 transitions from Byron to Shelley
        (1, 2) => Ok(from_shelley_genesis(&genesis.shelley)),
        // Two intra-era hard forks, named Allegra (3) and Mary (4); we don't have separate types
        // for these eras
        (2, 3) => Ok(intra_era_hardfork(current, to)),
        (3, 4) => Ok(intra_era_hardfork(current, to)),
        // Protocol version 5 transitions from Shelley (Mary, technically) to Alonzo
        (4, 5) => Ok(into_alonzo(current, &genesis.alonzo)),
        // One intra-era hard-fork in alonzo at protocol version 6
        (5, 6) => Ok(intra_era_hardfork(current, to)),
        // Protocol version 7 transitions from Alonzo to Babbage
        (6, 7) => Ok(into_babbage(current, &genesis.alonzo)),
        // One intra-era hard-fork in babbage at protocol version 8
        (7, 8) => Ok(intra_era_hardfork(current, to)),
        // Protocol version 9 transitions from Babbage to Conway
        (8, 9) => Ok(into_conway(current, &genesis.conway)),
        // One intra-era hard-fork in conway at protocol version 10
        (9, 10) => Ok(intra_era_hardfork(current, to)),
        // Van Rossem: intra-era hard-fork to protocol version 11
        (10, 11) => Ok(intra_era_hardfork(current, to)),
        // Protocol version 12 transitions from Conway to Dijkstra
        (11, 12) => {
            let dijkstra = genesis
                .dijkstra
                .as_ref()
                .ok_or(ChainError::MissingDijkstraGenesis { from, to })?;
            Ok(into_dijkstra(current, dijkstra))
        }
        (from, to) => Err(ChainError::UnsupportedProtocolTransition { from, to }),
    }
}

pub fn force_pparams_version(
    initial: &PParamsSet,
    genesis: &Genesis,
    from: u16,
    to: u16,
) -> Result<PParamsSet, ChainError> {
    let mut pparams = initial.clone();

    for from in from..to {
        pparams = migrate_pparams_version(from, from + 1, &pparams, genesis)?;
    }

    Ok(pparams)
}

pub struct ProtocolConstants {
    pub epoch_length: u64,
    pub slot_length: u64,
}

pub fn protocol_constants(version: u16, genesis: &Genesis) -> ProtocolConstants {
    match version {
        x if x < 2 => {
            let slot_length_in_secs = genesis.byron.block_version_data.slot_duration / 1000;
            let epoch_length = BYRON_EPOCH_SLOTS_PER_K * genesis.byron.protocol_consts.k as u64;

            ProtocolConstants {
                epoch_length,
                slot_length: slot_length_in_secs,
            }
        }
        _ => ProtocolConstants {
            epoch_length: genesis.shelley.epoch_length.unwrap_or_default() as u64,
            slot_length: genesis.shelley.slot_length.unwrap_or_default() as u64,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::load_genesis;

    #[test]
    fn force_pparams_to_van_rossem() {
        let path = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .join("test_data")
            .join("mainnet")
            .join("genesis");

        let genesis = load_genesis(&path);
        let initial = from_byron_genesis(&genesis.byron);
        let result = force_pparams_version(&initial, &genesis, 0, 11).unwrap();

        assert_eq!(result.protocol_major(), Some(11));

        let err = force_pparams_version(&initial, &genesis, 0, 12).unwrap_err();
        assert!(matches!(
            err,
            ChainError::MissingDijkstraGenesis { from: 11, to: 12 }
        ));
    }

    #[test]
    fn migrate_rejects_unknown_transition_without_panicking() {
        let path = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .join("test_data")
            .join("mainnet")
            .join("genesis");

        let genesis = load_genesis(&path);
        let initial = from_byron_genesis(&genesis.byron);
        let err = migrate_pparams_version(12, 13, &initial, &genesis).unwrap_err();
        assert!(matches!(
            err,
            ChainError::UnsupportedProtocolTransition { from: 12, to: 13 }
        ));
    }
}
