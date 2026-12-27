use std::collections::{BTreeMap, HashMap};

use dolos_core::{ChainError, Genesis, TxOrder, TxoRef};
use pallas::{
    codec::utils::{Bytes, Nullable},
    ledger::{
        primitives::{
            conway::{GovActionId, ProtocolParamUpdate},
            dijkstra, Epoch, ExUnitPrices, RationalNumber,
        },
        traverse::{
            Era, MultiEraBlock, MultiEraGovAction, MultiEraGovActionKind, MultiEraParamUpdate,
            MultiEraProposal, MultiEraTx, MultiEraUpdate,
        },
    },
};

use super::WorkDeltas;
use crate::{
    owned::OwnedMultiEraOutput, pallas_extras, roll::BlockVisitor, GovPurpose, NewProposalV2,
    PParamValue, PParamsSet, ProposalAction, VoteCast,
};

macro_rules! map_conway_pparam {
    ($update:expr, $getter:ident, $set:expr, $variant:ident) => {
        let value = $update.$getter.clone();
        if let Some(value) = value {
            let value = value.try_into().expect("pparam value doesn't fit");
            $set.set(PParamValue::$variant(value));
        }
    };
}

macro_rules! check_conway_pparams {
    ($update:expr, $set:expr, $($getter:ident => $variant:ident),*) => {
        $(
            map_conway_pparam!($update, $getter, $set, $variant);
        )*
    };
}

fn parse_treasury_withdrawals(withdrawals: &BTreeMap<Bytes, u64>) -> ProposalAction {
    let mut items = vec![];

    for (credential, amount) in withdrawals {
        let credential = pallas_extras::parse_reward_account(credential)
            .expect("reward account should be valid");
        let amount = *amount;
        items.push((credential, amount));
    }

    ProposalAction::TreasuryWithdrawal(items)
}

fn conway_to_pparamset(update: &ProtocolParamUpdate) -> PParamsSet {
    let mut set = PParamsSet::default();

    check_conway_pparams! {
        update,
        set,

        minfee_a => MinFeeA,
        minfee_b => MinFeeB,
        max_block_body_size => MaxBlockBodySize,
        max_transaction_size => MaxTransactionSize,
        max_block_header_size => MaxBlockHeaderSize,
        key_deposit => KeyDeposit,
        pool_deposit => PoolDeposit,
        desired_number_of_stake_pools => DesiredNumberOfStakePools,
        ada_per_utxo_byte => MinUtxoValue,
        min_pool_cost => MinPoolCost,
        expansion_rate => ExpansionRate,
        treasury_growth_rate => TreasuryGrowthRate,
        maximum_epoch => MaximumEpoch,
        pool_pledge_influence => PoolPledgeInfluence,
        ada_per_utxo_byte => AdaPerUtxoByte,
        max_value_size => MaxValueSize,
        collateral_percentage => CollateralPercentage,
        max_collateral_inputs => MaxCollateralInputs,
        pool_voting_thresholds => PoolVotingThresholds,
        drep_voting_thresholds => DrepVotingThresholds,
        min_committee_size => MinCommitteeSize,
        committee_term_limit => CommitteeTermLimit,
        governance_action_validity_period => GovernanceActionValidityPeriod,
        governance_action_deposit => GovernanceActionDeposit,
        drep_deposit => DrepDeposit,
        drep_inactivity_period => DrepInactivityPeriod
    };

    // TODO: these are special cases where we don't have automatic type mappings. We
    // should fix this at the Pallas level.

    if let Some(updated) = update.max_tx_ex_units {
        let value = PParamValue::MaxTxExUnits(pallas::ledger::primitives::ExUnits {
            mem: updated.mem,
            steps: updated.steps,
        });

        set.set(value);
    }

    if let Some(updated) = update.max_block_ex_units {
        let value = PParamValue::MaxBlockExUnits(pallas::ledger::primitives::ExUnits {
            mem: updated.mem,
            steps: updated.steps,
        });

        set.set(value);
    }

    if let Some(updated) = update.minfee_refscript_cost_per_byte.as_ref() {
        let value = PParamValue::MinFeeRefScriptCostPerByte(RationalNumber {
            numerator: updated.numerator,
            denominator: updated.denominator,
        });

        set.set(value);
    }

    if let Some(updated) = update.execution_costs.as_ref() {
        let value = PParamValue::ExecutionCosts(ExUnitPrices {
            mem_price: updated.mem_price.clone(),
            step_price: updated.step_price.clone(),
        });

        set.set(value);
    }

    if let Some(updated) = update.cost_models_for_script_languages.as_ref() {
        if let Some(v1) = updated.plutus_v1.as_ref() {
            let value = PParamValue::CostModelsPlutusV1(v1.clone());
            set.set(value);
        }

        if let Some(v2) = updated.plutus_v2.as_ref() {
            let value = PParamValue::CostModelsPlutusV2(v2.clone());
            set.set(value);
        }

        if let Some(v3) = updated.plutus_v3.as_ref() {
            let value = PParamValue::CostModelsPlutusV3(v3.clone());
            set.set(value);
        }

        if !updated.unknown.is_empty() {
            let value = PParamValue::CostModelsUnknown(updated.unknown.clone());
            set.set(value);
        }
    }

    set
}

fn dijkstra_to_pparamset(update: &dijkstra::ProtocolParamUpdate) -> PParamsSet {
    let mut set = PParamsSet::default();

    check_conway_pparams! {
        update,
        set,

        minfee_a => MinFeeA,
        minfee_b => MinFeeB,
        max_block_body_size => MaxBlockBodySize,
        max_transaction_size => MaxTransactionSize,
        max_block_header_size => MaxBlockHeaderSize,
        key_deposit => KeyDeposit,
        pool_deposit => PoolDeposit,
        desired_number_of_stake_pools => DesiredNumberOfStakePools,
        ada_per_utxo_byte => MinUtxoValue,
        min_pool_cost => MinPoolCost,
        expansion_rate => ExpansionRate,
        treasury_growth_rate => TreasuryGrowthRate,
        maximum_epoch => MaximumEpoch,
        pool_pledge_influence => PoolPledgeInfluence,
        ada_per_utxo_byte => AdaPerUtxoByte,
        max_value_size => MaxValueSize,
        collateral_percentage => CollateralPercentage,
        max_collateral_inputs => MaxCollateralInputs,
        pool_voting_thresholds => PoolVotingThresholds,
        drep_voting_thresholds => DrepVotingThresholds,
        min_committee_size => MinCommitteeSize,
        committee_term_limit => CommitteeTermLimit,
        governance_action_validity_period => GovernanceActionValidityPeriod,
        governance_action_deposit => GovernanceActionDeposit,
        drep_deposit => DrepDeposit,
        drep_inactivity_period => DrepInactivityPeriod,
        max_ref_script_size_per_block => MaxRefScriptSizePerBlock,
        max_ref_script_size_per_tx => MaxRefScriptSizePerTx,
        ref_script_cost_stride => RefScriptCostStride,
        ref_script_cost_multiplier => RefScriptCostMultiplier,
        min_pool_margin => MinPoolMargin,
        leios_announcement_period_length => LeiosAnnouncementPeriodLength,
        leios_vote_period_length => LeiosVotePeriodLength,
        leios_diffusion_period_length => LeiosDiffusionPeriodLength,
        leios_committee_size => LeiosCommitteeSize,
        leios_quorum_stake_threshold => LeiosQuorumStakeThreshold,
        max_endorser_block_references_size => MaxEndorserBlockReferencesSize,
        max_endorser_block_txs_size => MaxEndorserBlockTxsSize,
        max_endorser_block_execution_units => MaxEndorserBlockExUnits,
        max_ref_script_size_per_endorser_block => MaxRefScriptSizePerEndorserBlock,
        peras_min_candidate_block_age => PerasMinCandidateBlockAge,
        peras_healing_factor => PerasHealingFactor,
        peras_cert_boost => PerasCertBoost,
        peras_target_committee_size => PerasTargetCommitteeSize,
        peras_quorum_threshold_safety_margin => PerasQuorumThresholdSafetyMargin,
        ref_inputs_cost_per_multi_asset_byte => RefInputsCostPerMultiAssetByte,
        ref_inputs_cost_per_datum_byte => RefInputsCostPerDatumByte
    };

    if let Some(updated) = update.max_tx_ex_units {
        set.set(PParamValue::MaxTxExUnits(
            pallas::ledger::primitives::ExUnits {
                mem: updated.mem,
                steps: updated.steps,
            },
        ));
    }

    if let Some(updated) = update.max_block_ex_units {
        set.set(PParamValue::MaxBlockExUnits(
            pallas::ledger::primitives::ExUnits {
                mem: updated.mem,
                steps: updated.steps,
            },
        ));
    }

    if let Some(updated) = update.minfee_refscript_cost_per_byte.as_ref() {
        set.set(PParamValue::MinFeeRefScriptCostPerByte(RationalNumber {
            numerator: updated.numerator,
            denominator: updated.denominator,
        }));
    }

    if let Some(updated) = update.execution_costs.as_ref() {
        set.set(PParamValue::ExecutionCosts(ExUnitPrices {
            mem_price: updated.mem_price.clone(),
            step_price: updated.step_price.clone(),
        }));
    }

    if let Some(updated) = update.max_pledge_leverage.as_ref() {
        let value = match updated {
            Nullable::Some(v) => Some(v.clone()),
            Nullable::Null | Nullable::Undefined => None,
        };
        set.set(PParamValue::MaxPledgeLeverage(value));
    }

    if let Some(updated) = update.peras_bootstrap_round.as_ref() {
        let value = match updated {
            Nullable::Some(v) => Some(*v),
            Nullable::Null | Nullable::Undefined => None,
        };
        set.set(PParamValue::PerasBootstrapRound(value));
    }

    if let Some(updated) = update.cost_models_for_script_languages.as_ref() {
        if let Some(v1) = updated.plutus_v1.as_ref() {
            set.set(PParamValue::CostModelsPlutusV1(v1.clone()));
        }

        if let Some(v2) = updated.plutus_v2.as_ref() {
            set.set(PParamValue::CostModelsPlutusV2(v2.clone()));
        }

        if let Some(v3) = updated.plutus_v3.as_ref() {
            set.set(PParamValue::CostModelsPlutusV3(v3.clone()));
        }

        if let Some(v4) = updated.plutus_v4.as_ref() {
            set.set(PParamValue::CostModelsPlutusV4(v4.clone()));
        }

        if !updated.unknown.is_empty() {
            set.set(PParamValue::CostModelsUnknown(updated.unknown.clone()));
        }
    }

    set
}

fn param_update_to_pparamset(update: &MultiEraParamUpdate) -> Result<PParamsSet, ChainError> {
    match update {
        MultiEraParamUpdate::Conway(update) => Ok(conway_to_pparamset(update)),
        MultiEraParamUpdate::Dijkstra(update) => Ok(dijkstra_to_pparamset(update)),
        other => Err(ChainError::UnsupportedEra {
            era: other.era().to_string(),
        }),
    }
}

macro_rules! map_pre_conway_pparam {
    ($update:expr, $getter:ident, $set:expr, $variant:ident) => {
        let value = $update.$getter().clone();
        if let Some(value) = value.first().cloned() {
            let value = value.try_into().expect("pparam value doesn't fit");
            $set.set(PParamValue::$variant(value));
        }
    };
}

macro_rules! check_pre_conway_pparams {
    ($update:expr, $set:expr, $($getter:ident => $variant:ident),*) => {
        $(
            map_pre_conway_pparam!($update, $getter, $set, $variant);
        )*
    };
}

fn pre_conway_to_pparamset(update: &MultiEraUpdate) -> PParamsSet {
    let mut set = PParamsSet::default();

    check_pre_conway_pparams! {
        update,
        set,

        all_proposed_minfee_a => MinFeeA,
        all_proposed_minfee_b => MinFeeB,
        all_proposed_max_block_body_size => MaxBlockBodySize,
        all_proposed_max_transaction_size => MaxTransactionSize,
        all_proposed_max_block_header_size => MaxBlockHeaderSize,
        all_proposed_key_deposit => KeyDeposit,
        all_proposed_pool_deposit => PoolDeposit,
        all_proposed_desired_number_of_stake_pools => DesiredNumberOfStakePools,
        all_proposed_protocol_version => ProtocolVersion,
        all_proposed_ada_per_utxo_byte => MinUtxoValue,
        all_proposed_min_pool_cost => MinPoolCost,
        all_proposed_expansion_rate => ExpansionRate,
        all_proposed_treasury_growth_rate => TreasuryGrowthRate,
        all_proposed_maximum_epoch => MaximumEpoch,
        all_proposed_pool_pledge_influence => PoolPledgeInfluence,
        all_proposed_decentralization_constant => DecentralizationConstant,
        all_proposed_extra_entropy => ExtraEntropy,
        all_proposed_ada_per_utxo_byte => AdaPerUtxoByte,
        all_proposed_execution_costs => ExecutionCosts,
        all_proposed_max_tx_ex_units => MaxTxExUnits,
        all_proposed_max_block_ex_units => MaxBlockExUnits,
        all_proposed_max_value_size => MaxValueSize,
        all_proposed_collateral_percentage => CollateralPercentage,
        all_proposed_max_collateral_inputs => MaxCollateralInputs,
        all_proposed_pool_voting_thresholds => PoolVotingThresholds,
        all_proposed_drep_voting_thresholds => DrepVotingThresholds,
        all_proposed_min_committee_size => MinCommitteeSize,
        all_proposed_committee_term_limit => CommitteeTermLimit,
        all_proposed_governance_action_validity_period => GovernanceActionValidityPeriod,
        all_proposed_governance_action_deposit => GovernanceActionDeposit,
        all_proposed_drep_deposit => DrepDeposit,
        all_proposed_drep_inactivity_period => DrepInactivityPeriod,
        all_proposed_minfee_refscript_cost_per_byte => MinFeeRefScriptCostPerByte
    };

    if let Some((major, minor, _)) = update.byron_proposed_block_version() {
        set.set(PParamValue::ProtocolVersion((major.into(), minor.into())));
    }

    if let Some(cm) = update.alonzo_first_proposed_cost_models_for_script_languages() {
        if let Some(v1) = cm.get(&pallas::ledger::primitives::alonzo::Language::PlutusV1) {
            set.set(PParamValue::CostModelsPlutusV1(v1.clone()));
        }
    }

    if let Some(cm) = update.babbage_first_proposed_cost_models_for_script_languages() {
        if let Some(v1) = cm.plutus_v1 {
            set.set(PParamValue::CostModelsPlutusV1(v1));
        }
        if let Some(v2) = cm.plutus_v2 {
            set.set(PParamValue::CostModelsPlutusV2(v2));
        }
    }

    if let Some(cm) = update.conway_first_proposed_cost_models_for_script_languages() {
        if let Some(v1) = cm.plutus_v1 {
            set.set(PParamValue::CostModelsPlutusV1(v1));
        }

        if let Some(v2) = cm.plutus_v2 {
            set.set(PParamValue::CostModelsPlutusV2(v2));
        }

        if let Some(v3) = cm.plutus_v3 {
            set.set(PParamValue::CostModelsPlutusV3(v3));
        }

        if !cm.unknown.is_empty() {
            set.set(PParamValue::CostModelsUnknown(cm.unknown));
        }
    }

    set
}

/// Maps a governance action to its dolos representation plus the lineage data
/// the action declares: the parent (previous governance action id of the same
/// purpose) and the purpose tree it belongs to. TreasuryWithdrawals and Info
/// have no lineage.
fn parse_gov_action(
    action: &MultiEraGovAction,
    era: Era,
) -> Result<(ProposalAction, Option<GovActionId>, Option<GovPurpose>), ChainError> {
    let parsed = match action.kind() {
        MultiEraGovActionKind::ParameterChange(parent, update, _) => (
            ProposalAction::ParamChange(param_update_to_pparamset(&update)?),
            parent.cloned(),
            Some(GovPurpose::PParamUpdate),
        ),
        MultiEraGovActionKind::HardForkInitiation(parent, version) => (
            ProposalAction::HardFork(*version),
            parent.cloned(),
            Some(GovPurpose::HardFork),
        ),
        MultiEraGovActionKind::TreasuryWithdrawals(withdrawals, _) => {
            (parse_treasury_withdrawals(withdrawals), None, None)
        }
        MultiEraGovActionKind::NoConfidence(parent) => (
            ProposalAction::NoConfidence,
            parent.cloned(),
            Some(GovPurpose::Committee),
        ),
        MultiEraGovActionKind::UpdateCommittee(parent, to_remove, to_add, threshold) => (
            ProposalAction::UpdateCommittee {
                to_remove: to_remove.to_vec(),
                to_add: to_add
                    .iter()
                    .map(|(cred, epoch)| (cred.clone(), *epoch))
                    .collect(),
                threshold: threshold.clone(),
            },
            parent.cloned(),
            Some(GovPurpose::Committee),
        ),
        MultiEraGovActionKind::NewConstitution(parent, constitution) => (
            ProposalAction::NewConstitution {
                anchor: constitution.anchor.clone(),
                guardrail_script: constitution.guardrail_script,
            },
            parent.cloned(),
            Some(GovPurpose::Constitution),
        ),
        MultiEraGovActionKind::Information => (ProposalAction::Info, None, None),
        _ => {
            return Err(ChainError::UnsupportedEra {
                era: era.to_string(),
            });
        }
    };

    Ok(parsed)
}

#[derive(Clone, Default)]
pub struct ProposalVisitor {
    validity_period: Option<u64>,
    current_epoch: Option<Epoch>,
    epoch_start: Option<u64>,
    network_magic: Option<u32>,
    protocol: Option<u16>,
    pending_votes: Vec<VoteCast>,

    /// Transactions of the block visited so far, invalid ones included, so
    /// the current one's index matches the crawl's `order`.
    txs_seen: TxOrder,
}

impl BlockVisitor for ProposalVisitor {
    fn visit_root(
        &mut self,
        _: &mut WorkDeltas,
        _: &MultiEraBlock,
        genesis: &Genesis,
        pparams: &PParamsSet,
        epoch: Epoch,
        epoch_start: u64,
        protocol: u16,
    ) -> Result<(), ChainError> {
        self.validity_period = pparams.governance_action_validity_period();
        self.current_epoch = Some(epoch);
        self.epoch_start = Some(epoch_start);
        self.network_magic = Some(genesis.network_magic());
        self.protocol = Some(protocol);

        Ok(())
    }

    fn visit_tx(
        &mut self,
        _: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        _: &HashMap<TxoRef, OwnedMultiEraOutput>,
    ) -> Result<(), ChainError> {
        let order = self.txs_seen;
        if !pallas_extras::is_sub_tx(tx) {
            self.txs_seen += 1;
        }

        // Phase-2-invalid transactions contribute nothing to governance
        // state: CERTS / GOV only run for valid transactions.
        if !tx.is_valid() {
            return Ok(());
        }

        let Some(voting_procedures) = tx.voting_procedures() else {
            return Ok(());
        };

        for (voter, votes) in voting_procedures.iter() {
            for (gov_action_id, procedure) in votes.iter() {
                self.pending_votes.push(VoteCast::new(
                    gov_action_id.transaction_id,
                    gov_action_id.action_index,
                    voter.clone(),
                    procedure.vote.clone(),
                    block.slot(),
                    order,
                    self.epoch_start.expect("value set in root"),
                ));
            }
        }

        Ok(())
    }

    fn visit_update(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: Option<&MultiEraTx>,
        update: &MultiEraUpdate,
    ) -> Result<(), ChainError> {
        let action = pre_conway_to_pparamset(update);

        deltas.add_for_entity(NewProposalV2::new(
            block.slot(),
            tx.map(|tx| tx.hash()).unwrap_or_else(|| block.hash()),
            0,
            ProposalAction::ParamChange(action),
            None,
            None,
            self.validity_period,
            self.current_epoch.expect("value set in root"),
            self.network_magic.expect("value set in root"),
            self.protocol.expect("value set in root"),
            // pre-Conway updates carry no Conway lineage or anchor
            None,
            None,
            None,
        ));

        Ok(())
    }

    fn visit_proposal(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        proposal: &MultiEraProposal,
        idx: usize,
    ) -> Result<(), ChainError> {
        let (action, parent, purpose) = parse_gov_action(&proposal.gov_action(), tx.era())?;

        let reward_account = pallas_extras::parse_reward_account(proposal.reward_account())
            .ok_or(ChainError::InvalidProposalParams)?;

        deltas.add_for_entity(NewProposalV2::new(
            block.slot(),
            tx.hash(),
            idx as u32,
            action,
            Some(proposal.deposit()),
            Some(reward_account),
            self.validity_period,
            self.current_epoch.expect("value set in root"),
            self.network_magic.expect("value set in root"),
            self.protocol.expect("value set in root"),
            parent,
            purpose,
            Some(proposal.anchor().clone()),
        ));

        Ok(())
    }

    fn flush(&mut self, deltas: &mut WorkDeltas) -> Result<(), ChainError> {
        // Votes buffered during `visit_tx` are emitted at block flush so a
        // vote targeting a proposal submitted in the same block (legal in
        // Conway, even within the same tx) lands *after* that proposal's
        // `NewProposalV2` in the per-entity delta ordering.
        for vote in self.pending_votes.drain(..) {
            deltas.add_for_entity(vote);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use pallas::ledger::primitives::conway::{
        CostModels, DRepVotingThresholds, ExUnitPrices as ConwayExUnitPrices, ExUnits,
        PoolVotingThresholds,
    };

    use super::*;

    fn half() -> RationalNumber {
        RationalNumber {
            numerator: 1,
            denominator: 2,
        }
    }

    fn no_languages() -> CostModels {
        CostModels {
            plutus_v1: None,
            plutus_v2: None,
            plutus_v3: None,
            unknown: BTreeMap::new(),
        }
    }

    fn every_language() -> CostModels {
        CostModels {
            plutus_v1: Some(vec![1]),
            plutus_v2: Some(vec![2]),
            plutus_v3: Some(vec![3]),
            unknown: BTreeMap::from([(7, vec![7])]),
        }
    }

    fn no_fields() -> ProtocolParamUpdate {
        ProtocolParamUpdate {
            minfee_a: None,
            minfee_b: None,
            max_block_body_size: None,
            max_transaction_size: None,
            max_block_header_size: None,
            key_deposit: None,
            pool_deposit: None,
            maximum_epoch: None,
            desired_number_of_stake_pools: None,
            pool_pledge_influence: None,
            expansion_rate: None,
            treasury_growth_rate: None,
            min_pool_cost: None,
            ada_per_utxo_byte: None,
            cost_models_for_script_languages: None,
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
        }
    }

    fn every_field() -> ProtocolParamUpdate {
        ProtocolParamUpdate {
            minfee_a: Some(1),
            minfee_b: Some(1),
            max_block_body_size: Some(1),
            max_transaction_size: Some(1),
            max_block_header_size: Some(1),
            key_deposit: Some(1),
            pool_deposit: Some(1),
            maximum_epoch: Some(1),
            desired_number_of_stake_pools: Some(1),
            pool_pledge_influence: Some(half()),
            expansion_rate: Some(half()),
            treasury_growth_rate: Some(half()),
            min_pool_cost: Some(1),
            ada_per_utxo_byte: Some(1),
            cost_models_for_script_languages: Some(every_language()),
            execution_costs: Some(ConwayExUnitPrices {
                mem_price: half(),
                step_price: half(),
            }),
            max_tx_ex_units: Some(ExUnits { mem: 1, steps: 1 }),
            max_block_ex_units: Some(ExUnits { mem: 1, steps: 1 }),
            max_value_size: Some(1),
            collateral_percentage: Some(1),
            max_collateral_inputs: Some(1),
            pool_voting_thresholds: Some(PoolVotingThresholds {
                motion_no_confidence: half(),
                committee_normal: half(),
                committee_no_confidence: half(),
                hard_fork_initiation: half(),
                security_voting_threshold: half(),
            }),
            drep_voting_thresholds: Some(DRepVotingThresholds {
                motion_no_confidence: half(),
                committee_normal: half(),
                committee_no_confidence: half(),
                update_constitution: half(),
                hard_fork_initiation: half(),
                pp_network_group: half(),
                pp_economic_group: half(),
                pp_technical_group: half(),
                pp_governance_group: half(),
                treasury_withdrawal: half(),
            }),
            min_committee_size: Some(1),
            committee_term_limit: Some(1),
            governance_action_validity_period: Some(1),
            governance_action_deposit: Some(1),
            drep_deposit: Some(1),
            drep_inactivity_period: Some(1),
            minfee_refscript_cost_per_byte: Some(half()),
        }
    }

    /// Splits `$full` into one value per field, each with only that field
    /// set over `$none`. The destructure has no `..`, so a field added to
    /// the struct fails the build until it is listed here.
    macro_rules! each_field_alone {
        ($ty:ident, $full:expr, $none:expr, [$($field:ident),* $(,)?]) => {{
            let $ty { $($field),* } = $full;
            vec![$((stringify!($field), $ty { $field, ..$none })),*]
        }};
    }

    /// DATA-MODEL-WORKAROUND(dolos#1375): ratification reads an empty
    /// stored set as a named but empty cost-model map. That holds only
    /// while every other Conway update field leaves a value behind.
    #[test]
    fn every_conway_update_field_alone_leaves_a_value() {
        let singles = each_field_alone!(
            ProtocolParamUpdate,
            every_field(),
            no_fields(),
            [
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
            ]
        );

        for (field, update) in singles {
            assert!(
                !conway_to_pparamset(&update).is_empty(),
                "`{field}` alone maps to no value"
            );
        }
    }

    /// DATA-MODEL-WORKAROUND(dolos#1375): each cost-model language leaves
    /// a value, so a named cost-model map leaves none only when it is empty.
    #[test]
    fn only_an_empty_cost_model_map_leaves_no_value() {
        let languages = each_field_alone!(
            CostModels,
            every_language(),
            no_languages(),
            [plutus_v1, plutus_v2, plutus_v3, unknown]
        );

        for (language, cost_models) in languages {
            let update = ProtocolParamUpdate {
                cost_models_for_script_languages: Some(cost_models),
                ..no_fields()
            };

            assert!(
                !conway_to_pparamset(&update).is_empty(),
                "`{language}` alone maps to no value"
            );
        }

        let empty = ProtocolParamUpdate {
            cost_models_for_script_languages: Some(no_languages()),
            ..no_fields()
        };

        assert!(conway_to_pparamset(&empty).is_empty());
    }

    #[test]
    fn dijkstra_inherited_parameter_values_match_conway() {
        let singles = each_field_alone!(
            ProtocolParamUpdate,
            ProtocolParamUpdate {
                execution_costs: Some(ConwayExUnitPrices {
                    mem_price: RationalNumber {
                        numerator: 1,
                        denominator: 2,
                    },
                    step_price: RationalNumber {
                        numerator: 2,
                        denominator: 3,
                    },
                }),
                max_tx_ex_units: Some(ExUnits { mem: 3, steps: 5 }),
                max_block_ex_units: Some(ExUnits { mem: 7, steps: 11 }),
                ..every_field()
            },
            no_fields(),
            [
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
            ]
        );

        for (field, update) in singles {
            let encoded = pallas::codec::minicbor::to_vec(&update).unwrap();
            let dijkstra_update = pallas::codec::minicbor::decode(&encoded).unwrap();
            assert_eq!(
                dijkstra_to_pparamset(&dijkstra_update),
                conway_to_pparamset(&update),
                "`{field}` must preserve its kind and value"
            );
        }
    }

    fn no_dijkstra_languages() -> dijkstra::CostModels {
        dijkstra::CostModels {
            plutus_v1: None,
            plutus_v2: None,
            plutus_v3: None,
            plutus_v4: None,
            unknown: BTreeMap::new(),
        }
    }

    fn every_dijkstra_language() -> dijkstra::CostModels {
        dijkstra::CostModels {
            plutus_v1: Some(vec![1]),
            plutus_v2: Some(vec![2]),
            plutus_v3: Some(vec![3]),
            plutus_v4: Some(vec![4]),
            unknown: BTreeMap::from([(7, vec![7])]),
        }
    }

    fn no_dijkstra_fields() -> dijkstra::ProtocolParamUpdate {
        dijkstra::ProtocolParamUpdate {
            minfee_a: None,
            minfee_b: None,
            max_block_body_size: None,
            max_transaction_size: None,
            max_block_header_size: None,
            key_deposit: None,
            pool_deposit: None,
            maximum_epoch: None,
            desired_number_of_stake_pools: None,
            pool_pledge_influence: None,
            expansion_rate: None,
            treasury_growth_rate: None,
            min_pool_cost: None,
            ada_per_utxo_byte: None,
            cost_models_for_script_languages: None,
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
            max_ref_script_size_per_block: None,
            max_ref_script_size_per_tx: None,
            ref_script_cost_stride: None,
            ref_script_cost_multiplier: None,
            max_pledge_leverage: None,
            min_pool_margin: None,
            leios_announcement_period_length: None,
            leios_vote_period_length: None,
            leios_diffusion_period_length: None,
            leios_committee_size: None,
            leios_quorum_stake_threshold: None,
            max_endorser_block_references_size: None,
            max_endorser_block_txs_size: None,
            max_endorser_block_execution_units: None,
            max_ref_script_size_per_endorser_block: None,
            peras_min_candidate_block_age: None,
            peras_healing_factor: None,
            peras_cert_boost: None,
            peras_target_committee_size: None,
            peras_bootstrap_round: None,
            peras_quorum_threshold_safety_margin: None,
            ref_inputs_cost_per_multi_asset_byte: None,
            ref_inputs_cost_per_datum_byte: None,
        }
    }

    fn every_dijkstra_field() -> dijkstra::ProtocolParamUpdate {
        dijkstra::ProtocolParamUpdate {
            minfee_a: Some(1),
            minfee_b: Some(1),
            max_block_body_size: Some(1),
            max_transaction_size: Some(1),
            max_block_header_size: Some(1),
            key_deposit: Some(1),
            pool_deposit: Some(1),
            maximum_epoch: Some(1),
            desired_number_of_stake_pools: Some(1),
            pool_pledge_influence: Some(half()),
            expansion_rate: Some(half()),
            treasury_growth_rate: Some(half()),
            min_pool_cost: Some(1),
            ada_per_utxo_byte: Some(1),
            cost_models_for_script_languages: Some(every_dijkstra_language()),
            execution_costs: Some(ConwayExUnitPrices {
                mem_price: half(),
                step_price: half(),
            }),
            max_tx_ex_units: Some(ExUnits { mem: 1, steps: 1 }),
            max_block_ex_units: Some(ExUnits { mem: 1, steps: 1 }),
            max_value_size: Some(1),
            collateral_percentage: Some(1),
            max_collateral_inputs: Some(1),
            pool_voting_thresholds: Some(PoolVotingThresholds {
                motion_no_confidence: half(),
                committee_normal: half(),
                committee_no_confidence: half(),
                hard_fork_initiation: half(),
                security_voting_threshold: half(),
            }),
            drep_voting_thresholds: Some(DRepVotingThresholds {
                motion_no_confidence: half(),
                committee_normal: half(),
                committee_no_confidence: half(),
                update_constitution: half(),
                hard_fork_initiation: half(),
                pp_network_group: half(),
                pp_economic_group: half(),
                pp_technical_group: half(),
                pp_governance_group: half(),
                treasury_withdrawal: half(),
            }),
            min_committee_size: Some(1),
            committee_term_limit: Some(1),
            governance_action_validity_period: Some(1),
            governance_action_deposit: Some(1),
            drep_deposit: Some(1),
            drep_inactivity_period: Some(1),
            minfee_refscript_cost_per_byte: Some(half()),
            max_ref_script_size_per_block: Some(1),
            max_ref_script_size_per_tx: Some(1),
            ref_script_cost_stride: Some(1),
            ref_script_cost_multiplier: Some(half()),
            max_pledge_leverage: Some(Nullable::Some(half())),
            min_pool_margin: Some(half()),
            leios_announcement_period_length: Some(1),
            leios_vote_period_length: Some(1),
            leios_diffusion_period_length: Some(1),
            leios_committee_size: Some(1),
            leios_quorum_stake_threshold: Some(half()),
            max_endorser_block_references_size: Some(1),
            max_endorser_block_txs_size: Some(1),
            max_endorser_block_execution_units: Some(ExUnits { mem: 1, steps: 1 }),
            max_ref_script_size_per_endorser_block: Some(1),
            peras_min_candidate_block_age: Some(1),
            peras_healing_factor: Some(half()),
            peras_cert_boost: Some(1),
            peras_target_committee_size: Some(1),
            peras_bootstrap_round: Some(Nullable::Some(1)),
            peras_quorum_threshold_safety_margin: Some(half()),
            ref_inputs_cost_per_multi_asset_byte: Some(1),
            ref_inputs_cost_per_datum_byte: Some(1),
        }
    }

    #[test]
    fn every_dijkstra_update_field_alone_leaves_a_value() {
        type DijkstraUpdate = dijkstra::ProtocolParamUpdate;

        let singles = each_field_alone!(
            DijkstraUpdate,
            every_dijkstra_field(),
            no_dijkstra_fields(),
            [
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
                max_ref_script_size_per_block,
                max_ref_script_size_per_tx,
                ref_script_cost_stride,
                ref_script_cost_multiplier,
                max_pledge_leverage,
                min_pool_margin,
                leios_announcement_period_length,
                leios_vote_period_length,
                leios_diffusion_period_length,
                leios_committee_size,
                leios_quorum_stake_threshold,
                max_endorser_block_references_size,
                max_endorser_block_txs_size,
                max_endorser_block_execution_units,
                max_ref_script_size_per_endorser_block,
                peras_min_candidate_block_age,
                peras_healing_factor,
                peras_cert_boost,
                peras_target_committee_size,
                peras_bootstrap_round,
                peras_quorum_threshold_safety_margin,
                ref_inputs_cost_per_multi_asset_byte,
                ref_inputs_cost_per_datum_byte,
            ]
        );

        for (field, update) in singles {
            assert!(
                !dijkstra_to_pparamset(&update).is_empty(),
                "`{field}` alone maps to no value"
            );
        }
    }

    #[test]
    fn only_an_empty_dijkstra_cost_model_map_leaves_no_value() {
        type DijkstraCostModels = dijkstra::CostModels;

        let languages = each_field_alone!(
            DijkstraCostModels,
            every_dijkstra_language(),
            no_dijkstra_languages(),
            [plutus_v1, plutus_v2, plutus_v3, plutus_v4, unknown]
        );

        for (language, cost_models) in languages {
            let update = dijkstra::ProtocolParamUpdate {
                cost_models_for_script_languages: Some(cost_models),
                ..no_dijkstra_fields()
            };

            assert!(
                !dijkstra_to_pparamset(&update).is_empty(),
                "`{language}` alone maps to no value"
            );
        }

        let empty = dijkstra::ProtocolParamUpdate {
            cost_models_for_script_languages: Some(no_dijkstra_languages()),
            ..no_dijkstra_fields()
        };

        assert!(dijkstra_to_pparamset(&empty).is_empty());
    }

    #[test]
    fn dijkstra_nullable_params_distinguish_absent_null_and_value() {
        let absent = dijkstra_to_pparamset(&no_dijkstra_fields());
        assert_eq!(absent.max_pledge_leverage(), None);
        assert_eq!(absent.peras_bootstrap_round(), None);

        let explicit_null = dijkstra_to_pparamset(&dijkstra::ProtocolParamUpdate {
            max_pledge_leverage: Some(Nullable::Null),
            peras_bootstrap_round: Some(Nullable::Null),
            ..no_dijkstra_fields()
        });
        assert_eq!(explicit_null.max_pledge_leverage(), Some(None));
        assert_eq!(explicit_null.peras_bootstrap_round(), Some(None));

        let ratio = RationalNumber {
            numerator: 5,
            denominator: 2,
        };
        let populated = dijkstra_to_pparamset(&dijkstra::ProtocolParamUpdate {
            max_pledge_leverage: Some(Nullable::Some(ratio.clone())),
            peras_bootstrap_round: Some(Nullable::Some(42)),
            ..no_dijkstra_fields()
        });
        assert_eq!(populated.max_pledge_leverage(), Some(Some(ratio)));
        assert_eq!(populated.peras_bootstrap_round(), Some(Some(42)));
    }

    #[test]
    fn dijkstra_update_maps_every_new_parameter_value_and_plutus_v4() {
        let ratio = |n: u64, d: u64| RationalNumber {
            numerator: n,
            denominator: d,
        };

        let update = dijkstra::ProtocolParamUpdate {
            cost_models_for_script_languages: Some(dijkstra::CostModels {
                plutus_v4: Some(vec![10, -20, 30]),
                ..no_dijkstra_languages()
            }),
            max_ref_script_size_per_block: Some(1_048_576),
            max_ref_script_size_per_tx: Some(204_800),
            ref_script_cost_stride: Some(25_600),
            ref_script_cost_multiplier: Some(ratio(6, 5)),
            max_pledge_leverage: Some(Nullable::Some(ratio(5, 2))),
            min_pool_margin: Some(ratio(1, 100)),
            leios_announcement_period_length: Some(10),
            leios_vote_period_length: Some(20),
            leios_diffusion_period_length: Some(30),
            leios_committee_size: Some(500),
            leios_quorum_stake_threshold: Some(ratio(3, 5)),
            max_endorser_block_references_size: Some(1_000),
            max_endorser_block_txs_size: Some(2_000_000),
            max_endorser_block_execution_units: Some(ExUnits {
                mem: 50_000,
                steps: 90_000,
            }),
            max_ref_script_size_per_endorser_block: Some(300_000),
            peras_min_candidate_block_age: Some(7),
            peras_healing_factor: Some(ratio(4, 3)),
            peras_cert_boost: Some(15),
            peras_target_committee_size: Some(100),
            peras_bootstrap_round: Some(Nullable::Some(99)),
            peras_quorum_threshold_safety_margin: Some(ratio(1, 20)),
            ref_inputs_cost_per_multi_asset_byte: Some(12),
            ref_inputs_cost_per_datum_byte: Some(13),
            ..no_dijkstra_fields()
        };

        let set = dijkstra_to_pparamset(&update);
        assert_eq!(set.cost_models_plutus_v4(), Some(vec![10, -20, 30]));
        assert_eq!(set.max_ref_script_size_per_block(), Some(1_048_576));
        assert_eq!(set.max_ref_script_size_per_tx(), Some(204_800));
        assert_eq!(set.ref_script_cost_stride(), Some(25_600));
        assert_eq!(set.ref_script_cost_multiplier(), Some(ratio(6, 5)));
        assert_eq!(set.max_pledge_leverage(), Some(Some(ratio(5, 2))));
        assert_eq!(set.min_pool_margin(), Some(ratio(1, 100)));
        assert_eq!(set.leios_announcement_period_length(), Some(10));
        assert_eq!(set.leios_vote_period_length(), Some(20));
        assert_eq!(set.leios_diffusion_period_length(), Some(30));
        assert_eq!(set.leios_committee_size(), Some(500));
        assert_eq!(set.leios_quorum_stake_threshold(), Some(ratio(3, 5)));
        assert_eq!(set.max_endorser_block_references_size(), Some(1_000));
        assert_eq!(set.max_endorser_block_txs_size(), Some(2_000_000));
        assert_eq!(
            set.max_endorser_block_ex_units(),
            Some(ExUnits {
                mem: 50_000,
                steps: 90_000,
            })
        );
        assert_eq!(set.max_ref_script_size_per_endorser_block(), Some(300_000));
        assert_eq!(set.peras_min_candidate_block_age(), Some(7));
        assert_eq!(set.peras_healing_factor(), Some(ratio(4, 3)));
        assert_eq!(set.peras_cert_boost(), Some(15));
        assert_eq!(set.peras_target_committee_size(), Some(100));
        assert_eq!(set.peras_bootstrap_round(), Some(Some(99)));
        assert_eq!(
            set.peras_quorum_threshold_safety_margin(),
            Some(ratio(1, 20))
        );
        assert_eq!(set.ref_inputs_cost_per_multi_asset_byte(), Some(12));
        assert_eq!(set.ref_inputs_cost_per_datum_byte(), Some(13));
    }
}
