use pallas::codec::minicbor;
use pallas::codec::minicbor::{Decode, Encode};

use serde::{Deserialize, Serialize};

use crate::{add, floor_int, ratio, sub, Lovelace};

pub type Ratio = num_rational::BigRational;
pub type PallasRatio = pallas::ledger::primitives::RationalNumber;

pub type Eta = Ratio;

#[derive(Debug, Clone, Encode, Decode, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct Pots {
    #[n(0)]
    pub reserves: Lovelace,

    #[n(1)]
    pub treasury: Lovelace,

    #[n(2)]
    pub utxos: Lovelace,

    #[n(3)]
    pub rewards: Lovelace,

    #[n(4)]
    pub fees: Lovelace,

    #[n(5)]
    pub pool_count: u64,

    #[n(6)]
    pub account_count: u64,

    #[n(7)]
    pub deposit_per_pool: u64,

    #[n(8)]
    pub deposit_per_account: u64,

    #[n(9)]
    pub nominal_deposits: u64,

    #[n(10)]
    pub drep_deposits: Lovelace,

    #[n(11)]
    pub proposal_deposits: Lovelace,
}

impl Pots {
    pub fn stake_deposits(&self) -> Lovelace {
        let pool_deposits = self.deposit_per_pool * self.pool_count;
        let account_deposits = self.deposit_per_account * self.account_count;

        pool_deposits + account_deposits
    }

    pub fn obligations(&self) -> Lovelace {
        self.nominal_deposits + self.stake_deposits() + self.drep_deposits + self.proposal_deposits
    }

    pub fn max_supply(&self) -> Lovelace {
        self.reserves + self.treasury + self.utxos + self.rewards + self.fees + self.obligations()
    }

    pub fn circulating(&self) -> Lovelace {
        self.max_supply() - self.reserves
    }

    pub fn is_consistent(&self, expected_max_supply: Lovelace) -> bool {
        self.max_supply() == expected_max_supply
    }
}

#[derive(Debug, Clone, Encode, Decode, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct EpochIncentives {
    #[n(0)]
    pub total: u64,

    #[n(1)]
    pub treasury_tax: u64,

    #[n(2)]
    pub available_rewards: u64,

    #[n(3)]
    pub used_fees: u64,
}

#[derive(Debug, Clone, Encode, Decode, Serialize, Deserialize)]
pub struct PotDelta {
    #[n(0)]
    pub produced_utxos: Lovelace,

    #[n(1)]
    pub consumed_utxos: Lovelace,

    #[n(2)]
    pub gathered_fees: Lovelace,

    #[n(3)]
    pub new_accounts: u64,

    #[n(4)]
    pub removed_accounts: u64,

    #[n(5)]
    pub pool_deposit_count: u64,

    #[n(6)]
    pub pool_refund_count: u64,

    #[n(7)]
    pub pool_invalid_refund_count: u64,

    #[n(8)]
    pub withdrawals: Lovelace,

    #[n(9)]
    pub effective_rewards: Lovelace,

    /// Unspendable rewards that go to treasury (accounts deregistered late
    /// after RUPD).
    #[n(10)]
    pub unspendable_to_treasury: Lovelace,

    /// Unspendable rewards that return to reserves (accounts deregistered soon
    /// after RUPD).
    #[n(22)]
    #[cbor(default)]
    pub unspendable_to_reserves: Lovelace,

    #[n(11)]
    pub drep_deposits: Lovelace,

    #[n(12)]
    pub proposal_deposits: Lovelace,

    #[n(13)]
    pub drep_refunds: Lovelace,

    #[n(14)]
    pub proposal_refunds: Lovelace,

    #[n(15)]
    #[cbor(default)]
    pub treasury_donations: Lovelace,

    #[n(16)]
    #[cbor(default)]
    pub proposal_invalid_refunds: Lovelace,

    #[n(17)]
    pub deposit_per_account: Option<Lovelace>,

    #[n(18)]
    pub deposit_per_pool: Option<Lovelace>,

    #[n(19)]
    pub protocol_version: u16,

    #[n(20)]
    #[cbor(default)]
    pub reserve_mirs: Lovelace,

    /// Protocol version from the mark (E-1) pparams, used to determine
    /// whether unspendable rewards go to treasury (>= 7) or reserves (< 7).
    /// This differs from `protocol_version` (live) which determines the
    /// Byron vs Shelley delta path.
    #[n(21)]
    #[cbor(default)]
    pub mark_protocol_version: u16,

    /// Unredeemed AVVM UTxOs reclaimed at the Shelley→Allegra boundary.
    /// Value is moved from UTxO pot to reserves.
    #[n(23)]
    #[cbor(default)]
    pub avvm_reclamation: Lovelace,

    /// MIR sourced from treasury.
    #[n(24)]
    #[cbor(default)]
    pub treasury_mirs: Lovelace,

    /// Treasury withdrawals enacted by governance at this boundary,
    /// restricted to the amounts delivered to registered accounts.
    #[n(25)]
    #[cbor(default)]
    pub treasury_withdrawals: Lovelace,
}

impl PotDelta {
    pub fn neutral(protocol_version: u16, mark_protocol_version: u16) -> Self {
        Self {
            protocol_version,
            mark_protocol_version,
            produced_utxos: 0,
            consumed_utxos: 0,
            gathered_fees: 0,
            new_accounts: 0,
            removed_accounts: 0,
            pool_deposit_count: 0,
            pool_refund_count: 0,
            pool_invalid_refund_count: 0,
            withdrawals: 0,
            effective_rewards: 0,
            unspendable_to_treasury: 0,
            unspendable_to_reserves: 0,
            drep_deposits: 0,
            proposal_deposits: 0,
            drep_refunds: 0,
            proposal_refunds: 0,
            treasury_donations: 0,
            reserve_mirs: 0,
            proposal_invalid_refunds: 0,
            deposit_per_account: None,
            deposit_per_pool: None,
            avvm_reclamation: 0,
            treasury_mirs: 0,
            treasury_withdrawals: 0,
        }
    }

    /// Total rewards consumed from the available incentives pool.
    /// Includes effective (applied) and unspendable rewards that go to
    /// treasury. Unspendable rewards that return to reserves are NOT
    /// consumed (they stay in reserves).
    pub fn consumed_incentives(&self) -> Lovelace {
        self.effective_rewards + self.unspendable_to_treasury
    }

    /// Unspendable rewards that go to treasury.
    /// These are rewards for accounts that deregistered late after RUPD.
    pub fn incentives_back_to_treasury(&self) -> Lovelace {
        self.unspendable_to_treasury
    }

    /// Total unspendable rewards (both treasury and reserves).
    pub fn total_unspendable(&self) -> Lovelace {
        self.unspendable_to_treasury + self.unspendable_to_reserves
    }
}

/// Calculate eta using the decentralisation parameter and the formula:
///
/// ```text
/// η(blocks, d) = {
///   1,                                    if d ≥ 0.8
///   min(1, blocks / expected_blocks),     otherwise
/// }
///
/// where:
///   blocks = total_blocks_in_epoch_by_pools
///   d = decentralization_parameter
///   expected_blocks = (1 - d) × slots_per_epoch × active_slot_coefficient
/// ```
///
/// This implements the eta calculation from the Cardano Shelley delegation
/// specification. Eta represents the ratio between actual blocks produced by
/// pools and the expected number of blocks under ideal conditions.
///
/// The number of expected blocks will be the number of slots per epoch times
/// the active slots coefficient See: Non-Updatable Parameters: https://cips.cardano.org/cips/cip9/
///
/// decentralizationParameter is the proportion of blocks that are expected to
/// be produced by stake pools instead of the OBFT (Ouroboros Byzantine Fault
/// Tolerance) nodes. It was introduced close before the Shelley era: https://github.com/input-output-hk/cardano-ledger/commit/c4f10d286faadcec9e4437411bce9c6c3b6e51c2
///
/// # Arguments
///
/// * `minted_blocks` - Total number of blocks produced by stake pools in the
///   epoch
/// * `d` - Decentralization parameter (proportion of blocks expected to be
///   produced by stake pools)
/// * `f` - Active slot coefficient for the network
/// * `epoch_length` - Expected number of slots per epoch
///
/// # Returns
///
/// The calculated eta value, capped at 1.0
///
/// # References
///
/// - [Cardano Ledger Implementation](https://github.com/input-output-hk/cardano-ledger/commit/c4f10d286faadcec9e4437411bce9c6c3b6e51c2)
/// - [Shelley Delegation Specification](https://hydra.iohk.io/build/2166577/download/1/delegation_design_spec.pdf)
///   section 5.4.3
/// - [CF Java Rewards Calculation](https://github.com/cardano-foundation/cf-java-rewards-calculation/blob/b05eddf495af6dc12d96c49718f27c34fa2042b1/calculation/src/main/java/org/cardanofoundation/rewards/calculation/TreasuryCalculation.java#L117)
pub fn calculate_eta(minted_blocks: u64, d: Ratio, f: f32, epoch_length: u64) -> Eta {
    let one = ratio!(1);

    let d_threshold = ratio!(8, 10); // 0.8

    if d >= d_threshold {
        return one;
    }

    let f =
        num_rational::Rational64::approximate_float(f).expect("invalid active slot coefficient");
    let f = ratio!(*f.numer(), *f.denom());

    let epoch_length = ratio!(epoch_length);
    let expected_blocks = f * epoch_length;

    let expected_non_obft_blocks = expected_blocks * (&one - d);

    // eta is the ratio between the number of blocks that have been produced during
    // the epoch, and the expectation value of blocks that should have been
    // produced during the epoch under ideal conditions.

    let minted_blocks = ratio!(minted_blocks);

    let eta = minted_blocks / expected_non_obft_blocks;

    // spec: η = min(1, minted/expected)
    std::cmp::min(one, eta)
}

pub fn epoch_incentives(
    reserves: u64, // current reserves at snapshot
    fee_ss: u64,   // fee snapshot ("feeSS") for the epoch being rewarded
    rho: Ratio,    // monetaryExpansion (ρ)
    tau: Ratio,    // treasuryCut (τ)
    eta: Ratio,    // from calculate_eta (already capped to ≤ 1)
) -> EpochIncentives {
    let reserves = ratio!(reserves);

    // Δr1 = floor( min(1,η) * ρ * reserves )
    let incentives_q = eta * rho * reserves;
    let delta_r1 = floor_int!(incentives_q, u64);

    // rewardPot = feeSS + Δr1
    let reward_pot = fee_ss + delta_r1;

    // Δt1 = floor( τ * rewardPot )
    let treasury_tax = floor_int!(tau.clone() * ratio!(reward_pot), u64);

    // R = rewardPot - Δt1
    let available_rewards = reward_pot - treasury_tax;

    EpochIncentives {
        total: delta_r1,   // this is Δr1 (minted from reserves)
        treasury_tax,      // Δt1 (to treasury)
        available_rewards, // R (to be distributed)
        used_fees: fee_ss,
    }
}

pub fn apply_byron_delta(mut pots: Pots, _: &EpochIncentives, delta: &PotDelta) -> Pots {
    // force neutral values for concepts that doesn't apply to byron
    pots.deposit_per_pool = 0;
    pots.deposit_per_account = 0;
    pots.treasury = 0;
    pots.fees = 0;
    pots.rewards = 0;
    pots.pool_count = 0;
    pots.account_count = 0;
    pots.drep_deposits = 0;
    pots.proposal_deposits = 0;

    // utxos pot
    pots.utxos = add!(pots.utxos, delta.produced_utxos);
    pots.utxos = sub!(pots.utxos, delta.consumed_utxos);

    // we infer the reserves by looking at how the utxo pot changed. What was
    // consumed is added before what was produced is taken, so an epoch that
    // moves more value than the reserves hold doesn't underflow on the way.
    pots.reserves = add!(pots.reserves, delta.consumed_utxos);
    pots.reserves = sub!(pots.reserves, delta.produced_utxos);

    pots
}

pub fn apply_shelley_delta(mut pots: Pots, incentives: &EpochIncentives, delta: &PotDelta) -> Pots {
    let used_rewards = delta.consumed_incentives();

    let returned_rewards = sub!(incentives.available_rewards, used_rewards);

    // update params
    if let Some(new) = delta.deposit_per_pool {
        pots.deposit_per_pool = new;
    }

    if let Some(new) = delta.deposit_per_account {
        pots.deposit_per_account = new;
    }

    // reserves pot
    pots.reserves = sub!(pots.reserves, incentives.total);
    pots.reserves = sub!(pots.reserves, delta.reserve_mirs);
    pots.reserves = add!(pots.reserves, returned_rewards);

    // treasury pot
    pots.treasury = add!(pots.treasury, incentives.treasury_tax);
    pots.treasury = add!(pots.treasury, delta.incentives_back_to_treasury());
    pots.treasury = add!(
        pots.treasury,
        delta.pool_invalid_refund_count * pots.deposit_per_pool
    );
    pots.treasury = add!(pots.treasury, delta.proposal_invalid_refunds);
    pots.treasury = add!(pots.treasury, delta.treasury_donations);
    pots.treasury = sub!(pots.treasury, delta.treasury_mirs);
    pots.treasury = sub!(pots.treasury, delta.treasury_withdrawals);

    // fees pot
    pots.fees = sub!(pots.fees, incentives.used_fees);
    pots.fees = add!(pots.fees, delta.gathered_fees);

    // rewards pot
    pots.rewards = add!(pots.rewards, delta.effective_rewards);
    pots.rewards = sub!(pots.rewards, delta.withdrawals);
    pots.rewards = add!(
        pots.rewards,
        delta.pool_refund_count * pots.deposit_per_pool
    );
    pots.rewards = add!(pots.rewards, delta.proposal_refunds);
    pots.rewards = add!(pots.rewards, delta.reserve_mirs);
    pots.rewards = add!(pots.rewards, delta.treasury_mirs);
    pots.rewards = add!(pots.rewards, delta.treasury_withdrawals);

    // we don't need to return account deposit refunds to the rewards pot because
    // these refunds are returned directly as utxos in the deregistration
    // transaction.

    // utxos pot
    pots.utxos = add!(pots.utxos, delta.produced_utxos);
    pots.utxos = sub!(pots.utxos, delta.consumed_utxos);

    // AVVM reclamation at Shelley→Allegra boundary: unredeemed AVVM UTxOs
    // are removed from the UTxO set and their value returned to reserves.
    pots.utxos = sub!(pots.utxos, delta.avvm_reclamation);
    pots.reserves = add!(pots.reserves, delta.avvm_reclamation);

    // pool count
    pots.pool_count = add!(pots.pool_count, delta.pool_deposit_count);
    pots.pool_count = sub!(pots.pool_count, delta.pool_refund_count);
    pots.pool_count = sub!(pots.pool_count, delta.pool_invalid_refund_count);

    // account count
    pots.account_count = add!(pots.account_count, delta.new_accounts);
    pots.account_count = sub!(pots.account_count, delta.removed_accounts);

    // for governance, since each cert contains the specific deposit amount, we deal
    // directly with lovelace values.

    pots.drep_deposits = add!(pots.drep_deposits, delta.drep_deposits);
    pots.drep_deposits = sub!(pots.drep_deposits, delta.drep_refunds);

    pots.proposal_deposits = add!(pots.proposal_deposits, delta.proposal_deposits);
    pots.proposal_deposits = sub!(pots.proposal_deposits, delta.proposal_refunds);
    pots.proposal_deposits = sub!(pots.proposal_deposits, delta.proposal_invalid_refunds);

    pots
}

pub fn apply_delta(pots: Pots, incentives: &EpochIncentives, delta: &PotDelta) -> Pots {
    match delta.protocol_version {
        0 | 1 => apply_byron_delta(pots, incentives, delta),
        2.. => apply_shelley_delta(pots, incentives, delta),
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use crate::model::testing as root;
    use proptest::prelude::*;

    prop_compose! {
        pub fn any_pots()(
            reserves in root::any_lovelace(),
            treasury in root::any_lovelace(),
            utxos in root::any_lovelace(),
            rewards in root::any_lovelace(),
            fees in root::any_lovelace(),
            pool_count in 0u64..1000u64,
            account_count in 0u64..100_000u64,
        ) -> Pots {
            Pots {
                reserves, treasury, utxos, rewards, fees,
                pool_count, account_count,
                deposit_per_pool: 500_000_000,
                deposit_per_account: 2_000_000,
                nominal_deposits: 0,
                drep_deposits: 0,
                proposal_deposits: 0,
            }
        }
    }

    prop_compose! {
        pub fn any_epoch_incentives()(
            total in root::any_lovelace(),
            treasury_tax in root::any_lovelace(),
            available_rewards in root::any_lovelace(),
            used_fees in root::any_lovelace(),
        ) -> EpochIncentives {
            EpochIncentives { total, treasury_tax, available_rewards, used_fees }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX_SUPPLY: u64 = 45000000000000000;

    #[test]
    fn sub_performant_eta() {
        let result = calculate_eta(4298, ratio!(0), 0.05, 86400);
        let expected = ratio!(2149, 2160);
        assert_eq!(result, expected);
    }

    #[test]
    fn test_mainnet_byron_delta() {
        let pots = Pots {
            reserves: 13887515255000000,
            treasury: 0,
            fees: 0,
            utxos: 31112484745000000,
            rewards: 0,
            pool_count: 0,
            account_count: 0,
            deposit_per_pool: 0,
            deposit_per_account: 0,
            nominal_deposits: 0,
            drep_deposits: 0,
            proposal_deposits: 0,
        };

        assert!(pots.is_consistent(MAX_SUPPLY));

        let delta = PotDelta {
            consumed_utxos: 3458053,
            gathered_fees: 5612092,
            ..PotDelta::neutral(0, 0)
        };

        let incentives = EpochIncentives {
            total: delta.gathered_fees,
            treasury_tax: 0,
            available_rewards: 0,
            used_fees: 0,
        };

        let pots = apply_delta(pots, &incentives, &delta);

        dbg!(&pots);

        assert!(pots.is_consistent(MAX_SUPPLY));

        assert_eq!(pots.reserves, 13887515258458053);
        assert_eq!(pots.treasury, 0);
        assert_eq!(pots.fees, 0);
        assert_eq!(pots.utxos, 31112484741541947);
        assert_eq!(pots.rewards, 0);
    }

    #[test]
    fn test_known_transition_preview_epoch_1() {
        let pots = Pots {
            reserves: 14991000000000000,
            treasury: 9000000000000,
            fees: 437793,
            utxos: 29999998493562207,
            rewards: 0,
            pool_count: 3,
            account_count: 3,
            deposit_per_pool: 500_000_000,
            deposit_per_account: 2_000_000,
            nominal_deposits: 0,
            drep_deposits: 0,
            proposal_deposits: 0,
        };

        assert!(pots.is_consistent(MAX_SUPPLY));

        let fee_ss = 437793;
        let rho = ratio!(3, 1000);
        let tau = ratio!(20, 100);
        let eta = ratio!(1);

        let incentives = epoch_incentives(pots.reserves, fee_ss, rho, tau, eta);

        let delta = PotDelta {
            deposit_per_pool: Some(500_000_000),
            deposit_per_account: Some(2_000_000),
            ..PotDelta::neutral(6, 6)
        };

        let pots = apply_delta(pots, &incentives, &delta);

        assert!(pots.is_consistent(MAX_SUPPLY));

        assert_eq!(pots.reserves, 14982005400350235);
        assert_eq!(pots.treasury, 17994600087558);
        assert_eq!(pots.fees, 0);
        assert_eq!(pots.obligations(), 1506000000);
        assert_eq!(pots.utxos, 29999998493562207);
        assert_eq!(pots.rewards, 0);
    }

    #[test]
    fn test_expected_transition_preview_epoch_4_to_5() {
        let pots = Pots {
            reserves: 14964032387721723,
            treasury: 35967613128648,
            fees: 304233,
            pool_count: 3,
            account_count: 3,
            deposit_per_pool: 500_000_000,
            deposit_per_account: 2_000_000,
            utxos: 29999998492845396,
            rewards: 0,
            nominal_deposits: 0,
            drep_deposits: 0,
            proposal_deposits: 0,
        };

        assert!(pots.is_consistent(MAX_SUPPLY));

        let fee_ss = 304233;
        let rho = ratio!(3, 1000);
        let tau = ratio!(20, 100);

        let eta = calculate_eta(4298, ratio!(0), 0.05, 86400);

        let incentives = epoch_incentives(pots.reserves, fee_ss, rho, tau, eta);

        let delta = PotDelta {
            unspendable_to_treasury: 295063003292,
            deposit_per_pool: Some(500_000_000),
            deposit_per_account: Some(2_000_000),
            ..PotDelta::neutral(7, 7)
        };

        let pots = apply_delta(pots, &incentives, &delta);

        assert!(pots.is_consistent(MAX_SUPPLY));

        assert_eq!(pots.reserves, 14954804628961481);
        assert_eq!(pots.treasury, 45195372193123);
        assert_eq!(pots.fees, 0);
        assert_eq!(pots.obligations(), 1506000000);
        assert_eq!(pots.utxos, 29999998492845396);
        assert_eq!(pots.rewards, 0);
    }

    /// An enacted treasury withdrawal moves value from the treasury pot to
    /// the rewards pot — the same pair the treasury MIR moves — and total
    /// supply is conserved.
    #[test]
    fn treasury_withdrawal_moves_treasury_to_rewards() {
        let pots = Pots {
            reserves: 8_000_000_000_000_000,
            treasury: 1_000_000_000_000_000,
            fees: 0,
            utxos: 35_999_000_000_000_000,
            rewards: 1_000_000_000_000,
            pool_count: 0,
            account_count: 0,
            deposit_per_pool: 0,
            deposit_per_account: 0,
            nominal_deposits: 0,
            drep_deposits: 0,
            proposal_deposits: 0,
        };

        assert!(pots.is_consistent(MAX_SUPPLY));

        let withdrawal = 649_764_674_000_000;

        let delta = PotDelta {
            treasury_withdrawals: withdrawal,
            ..PotDelta::neutral(10, 10)
        };

        let incentives = EpochIncentives::default();

        let after = apply_delta(pots.clone(), &incentives, &delta);

        assert!(after.is_consistent(MAX_SUPPLY));

        assert_eq!(after.treasury, pots.treasury - withdrawal);
        assert_eq!(after.rewards, pots.rewards + withdrawal);
        assert_eq!(after.reserves, pots.reserves);
        assert_eq!(after.utxos, pots.utxos);
        assert_eq!(after.fees, pots.fees);
    }

    /// The invariant the property tests check: whatever moves between pots,
    /// their sum stays at the max supply, epoch after epoch.
    mod invariant {
        use super::*;
        use proptest::prelude::*;

        const DEPOSIT_PER_POOL: Lovelace = 500_000_000;
        const DEPOSIT_PER_ACCOUNT: Lovelace = 2_000_000;

        /// The part `share / u16::MAX` of `value`, rounded down, so a share
        /// never takes more than the value it is a share of.
        fn portion(value: u64, share: u16) -> u64 {
            (value as u128 * share as u128 / u16::MAX as u128) as u64
        }

        /// The shares one epoch is built from. Each share is applied to what
        /// the pots hold at that epoch, so every amount moved fits in the pot
        /// it leaves.
        #[derive(Debug, Clone)]
        struct EpochShares {
            fee_ss: u16,
            rho: u16,
            tau: u16,
            eta: u16,
            effective_rewards: u16,
            unspendable_to_treasury: u16,
            reserve_mirs: u16,
            treasury_mirs: u16,
            treasury_withdrawals: u16,
            consumed_utxos: u16,
            withdrawals: u16,
            removed_accounts: u16,
            drep_refunds: u16,
            pool_refunds: u16,
            pool_invalid_refunds: u16,
            proposal_refunds: u16,
            proposal_invalid_refunds: u16,
            avvm_reclamation: u16,
            gathered_fees: u16,
            treasury_donations: u16,
            pool_deposits: u16,
            new_accounts: u16,
            drep_deposits: u16,
            proposal_deposits: u16,
        }

        prop_compose! {
            fn any_epoch()(
                a in any::<[u16; 12]>(),
                b in any::<[u16; 12]>(),
            ) -> EpochShares {
                EpochShares {
                    fee_ss: a[0],
                    rho: a[1],
                    tau: a[2],
                    eta: a[3],
                    effective_rewards: a[4],
                    unspendable_to_treasury: a[5],
                    reserve_mirs: a[6],
                    treasury_mirs: a[7],
                    treasury_withdrawals: a[8],
                    consumed_utxos: a[9],
                    withdrawals: a[10],
                    removed_accounts: a[11],
                    drep_refunds: b[0],
                    pool_refunds: b[1],
                    pool_invalid_refunds: b[2],
                    proposal_refunds: b[3],
                    proposal_invalid_refunds: b[4],
                    avvm_reclamation: b[5],
                    gathered_fees: b[6],
                    treasury_donations: b[7],
                    pool_deposits: b[8],
                    new_accounts: b[9],
                    drep_deposits: b[10],
                    proposal_deposits: b[11],
                }
            }
        }

        /// Pots holding exactly the max supply, with deposits outstanding so
        /// the refunds have something to return.
        fn any_shelley_pots() -> impl Strategy<Value = Pots> {
            (
                0u64..1_000,
                0u64..100_000,
                0u64..1_000_000_000_000,
                0u64..1_000_000_000_000,
                any::<[u16; 4]>(),
            )
                .prop_map(|(pool_count, account_count, drep, proposal, shares)| {
                    let mut pots = Pots {
                        pool_count,
                        account_count,
                        deposit_per_pool: DEPOSIT_PER_POOL,
                        deposit_per_account: DEPOSIT_PER_ACCOUNT,
                        drep_deposits: drep,
                        proposal_deposits: proposal,
                        ..Pots::default()
                    };

                    let mut free = MAX_SUPPLY - pots.obligations();

                    pots.treasury = portion(free, shares[0] / 4);
                    free -= pots.treasury;
                    pots.rewards = portion(free, shares[1] / 4);
                    free -= pots.rewards;
                    pots.fees = portion(free, shares[2] / 64);
                    free -= pots.fees;
                    pots.utxos = portion(free, shares[3]);
                    pots.reserves = free - pots.utxos;

                    pots
                })
        }

        /// The incentives and the delta of one Shelley-era epoch, every flow
        /// bounded by the pot it leaves.
        ///
        /// The value the transactions spend (inputs, withdrawals, refunds of
        /// account and DRep deposits) is the value they produce (outputs,
        /// fees, donations, new deposits): the ledger's preservation of value.
        fn shelley_epoch(
            pots: &Pots,
            e: &EpochShares,
            protocol: u16,
        ) -> (EpochIncentives, PotDelta) {
            let rho = ratio!(e.rho as u64, 10 * u16::MAX as u64);
            let tau = ratio!(e.tau as u64, u16::MAX as u64);
            let eta = ratio!(e.eta as u64, u16::MAX as u64);
            let fee_ss = portion(pots.fees, e.fee_ss);

            let incentives = epoch_incentives(pots.reserves, fee_ss, rho, tau, eta);

            let effective_rewards = portion(incentives.available_rewards, e.effective_rewards);
            let unspendable_to_treasury = portion(
                incentives.available_rewards - effective_rewards,
                e.unspendable_to_treasury,
            );

            let reserve_mirs = portion(pots.reserves - incentives.total, e.reserve_mirs);
            let treasury_mirs = portion(pots.treasury, e.treasury_mirs);
            let treasury_withdrawals =
                portion(pots.treasury - treasury_mirs, e.treasury_withdrawals);

            let pool_refund_count = portion(pots.pool_count, e.pool_refunds);
            let pool_invalid_refund_count =
                portion(pots.pool_count - pool_refund_count, e.pool_invalid_refunds);
            let proposal_refunds = portion(pots.proposal_deposits, e.proposal_refunds);
            let proposal_invalid_refunds = portion(
                pots.proposal_deposits - proposal_refunds,
                e.proposal_invalid_refunds,
            );

            // What the transactions spend.
            let consumed_utxos = portion(pots.utxos, e.consumed_utxos);
            let withdrawals = portion(pots.rewards, e.withdrawals);
            let removed_accounts = portion(pots.account_count, e.removed_accounts);
            let drep_refunds = portion(pots.drep_deposits, e.drep_refunds);

            let mut spent = consumed_utxos
                + withdrawals
                + removed_accounts * DEPOSIT_PER_ACCOUNT
                + drep_refunds;

            // What they produce besides outputs, out of what they spend.
            let gathered_fees = portion(spent, e.gathered_fees / 16);
            spent -= gathered_fees;
            let treasury_donations = portion(spent, e.treasury_donations / 16);
            spent -= treasury_donations;
            let pool_deposit_count = portion(spent / DEPOSIT_PER_POOL, e.pool_deposits);
            spent -= pool_deposit_count * DEPOSIT_PER_POOL;
            let new_accounts = portion(spent / DEPOSIT_PER_ACCOUNT, e.new_accounts);
            spent -= new_accounts * DEPOSIT_PER_ACCOUNT;
            let drep_deposits = portion(spent, e.drep_deposits / 16);
            spent -= drep_deposits;
            let proposal_deposits = portion(spent, e.proposal_deposits / 16);
            spent -= proposal_deposits;
            let produced_utxos = spent;

            let avvm_reclamation = portion(
                pots.utxos - consumed_utxos + produced_utxos,
                e.avvm_reclamation / 64,
            );

            let delta = PotDelta {
                produced_utxos,
                consumed_utxos,
                gathered_fees,
                new_accounts,
                removed_accounts,
                pool_deposit_count,
                pool_refund_count,
                pool_invalid_refund_count,
                withdrawals,
                effective_rewards,
                unspendable_to_treasury,
                drep_deposits,
                proposal_deposits,
                drep_refunds,
                proposal_refunds,
                treasury_donations,
                proposal_invalid_refunds,
                deposit_per_account: Some(DEPOSIT_PER_ACCOUNT),
                deposit_per_pool: Some(DEPOSIT_PER_POOL),
                reserve_mirs,
                avvm_reclamation,
                treasury_mirs,
                treasury_withdrawals,
                ..PotDelta::neutral(protocol, protocol)
            };

            (incentives, delta)
        }

        proptest! {
            /// Shelley onwards: rewards, MIRs, treasury withdrawals, deposits
            /// and their refunds, fees and AVVM reclamation only move value
            /// between pots.
            #[test]
            fn shelley_epochs_preserve_max_supply(
                pots in any_shelley_pots(),
                epochs in prop::collection::vec((any_epoch(), 2u16..=10), 1..8),
            ) {
                prop_assert!(pots.is_consistent(MAX_SUPPLY));

                let mut pots = pots;

                for (i, (epoch, protocol)) in epochs.iter().enumerate() {
                    let (incentives, delta) = shelley_epoch(&pots, epoch, *protocol);

                    pots = apply_delta(pots, &incentives, &delta);

                    prop_assert!(
                        pots.is_consistent(MAX_SUPPLY),
                        "epoch {i} moves the supply to {} with {delta:?}",
                        pots.max_supply(),
                    );
                }
            }

            /// Byron: the UTxO pot is the only one besides the reserves, and
            /// what it gains the reserves lose.
            #[test]
            fn byron_epochs_preserve_max_supply(
                utxos in 0u64..=MAX_SUPPLY,
                epochs in prop::collection::vec((any::<u16>(), any::<u16>(), 0u16..=1), 1..8),
            ) {
                let mut pots = Pots {
                    utxos,
                    reserves: MAX_SUPPLY - utxos,
                    ..Pots::default()
                };

                for (consumed, produced, protocol) in epochs {
                    let consumed_utxos = portion(pots.utxos, consumed);
                    // Byron tracks no fees: what the transactions spend and
                    // do not produce returns to the reserves.
                    let produced_utxos = portion(consumed_utxos, produced);

                    let delta = PotDelta {
                        consumed_utxos,
                        produced_utxos,
                        ..PotDelta::neutral(protocol, protocol)
                    };

                    pots = apply_delta(pots, &EpochIncentives::default(), &delta);

                    prop_assert!(pots.is_consistent(MAX_SUPPLY));
                }
            }
        }
    }
}
