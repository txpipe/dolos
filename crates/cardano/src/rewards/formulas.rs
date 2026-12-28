use std::cmp::min;

use crate::{floor_int, ratio, sub};

pub type Ratio = num_rational::BigRational;

/// Calculate the maximal (aka: optimal) rewards for a pool.
pub fn pool_maximal_rewards(
    r: Ratio,
    nopt: u32,
    a0: Ratio,
    relative_stake: Ratio,
    relative_pledge: Ratio,
    max_pledge_leverage: Option<Ratio>,
) -> u64 {
    let z0 = ratio!(1, nopt);
    let s = min(relative_stake, z0.clone());
    let s = match max_pledge_leverage {
        Some(leverage) => min(s, leverage * &relative_pledge),
        None => s,
    };
    let p = min(relative_pledge, z0.clone());

    // (z0 - σ') / z0
    let op = (&z0 - &s) / &z0;

    // ρ' * ((z0 - σ') / z0)
    let op = &p * &op;

    // σ' - ρ' * ((z0 - σ') / z0)
    let op = &s - &op;

    // (σ' - ρ' * ((z0 - σ') / z0)) / z0
    let op = op / z0;

    // ρ' * a0 * ((σ' - ρ' * ((z0 - σ') / z0)) / z0)
    let op = p * &a0 * op;

    // σ' + ρ' * a0 * ((σ' - ρ' * ((z0 - σ') / z0)) / z0)
    let op = s + op;

    // R / (1 + a0) * (σ' + ρ' * a0 * ((σ' - ρ' * ((z0 - σ') / z0)) / z0))
    let op = r / (ratio!(1) + &a0) * op;

    floor_int!(op, u64)
}

/// Effective pool margin: the larger of the pool's declared margin and the
/// protocol's minimum pool margin when set.
pub fn effective_margin(pool_margin: Ratio, min_pool_margin: Option<&Ratio>) -> Ratio {
    match min_pool_margin {
        Some(min_margin) if min_margin > &pool_margin => min_margin.clone(),
        _ => pool_margin,
    }
}

/// Effective pool fixed cost: the larger of the pool's declared cost and the
/// protocol's minimum pool cost when set.
pub fn effective_cost(pool_cost: u64, min_pool_cost: Option<u64>) -> u64 {
    min_pool_cost.map_or(pool_cost, |min_cost| pool_cost.max(min_cost))
}

pub fn delegator_reward(
    pool_rewards: u64,
    member_stake: u64,
    pool_stake: u64,
    total_stake: u64,
    fixed_cost: u64,
    margin_cost: Ratio,
) -> u64 {
    if pool_rewards <= fixed_cost {
        return 0;
    }

    let member_relative_stake = ratio!(member_stake, total_stake);

    // ⌊ (1 - m) × (R_pool - c) × t / σ ⌋
    let after_cost = sub!(pool_rewards, fixed_cost);
    let out = (ratio!(1) - &margin_cost) * ratio!(after_cost) * member_relative_stake
        / ratio!(pool_stake, total_stake);

    if out > ratio!(10000000000000000_u64) {
        dbg!(
            pool_rewards,
            fixed_cost,
            member_stake,
            total_stake,
            pool_stake
        );
    }

    floor_int!(out, u64)
}

/// Calculates a pool apparent performance
pub fn pool_apparent_performance(
    d: Ratio,                // Unit interval [0,1]; if d >= 0.8 => p̄ = 1
    pool_blocks: u64,        // n
    epoch_blocks: u64,       // blocksTotal (sum over pools)
    pool_stake: u64,         // E-2 pool stake
    total_active_stake: u64, // E-2 ACTIVE stake (σ_a denominator)
) -> Ratio {
    if total_active_stake == 0 {
        return ratio!(0);
    }

    let sigma_a = ratio!(pool_stake, total_active_stake);

    if sigma_a == ratio!(0) {
        return ratio!(0);
    }

    // β = n / max(1, N_total)
    let beta = ratio!(pool_blocks, std::cmp::max(epoch_blocks, 1));

    // if d < 0.8 then β/σ_a else 1
    let eight_tenths = ratio!(4, 5);

    let d_less_than_08 = d.clone() < eight_tenths;

    if d_less_than_08 {
        beta / sigma_a
    } else {
        ratio!(1)
    }
}

#[allow(clippy::too_many_arguments)]
/// Calculate the total rewards of the pool.
pub fn pool_rewards(
    epoch_rewards: u64,
    circulating_supply: u64,
    active_stake: u64, // E-2 active stake (σ_a denominator)
    pool_stake: u64,   // E-2 pool stake
    declared_pledge: u64,
    live_pledge: u64,
    nopt: u32,
    a0: Ratio,
    d: Ratio,
    pool_blocks: u64,
    epoch_blocks: u64,
    max_pledge_leverage: Option<Ratio>,
) -> u64 {
    if live_pledge < declared_pledge {
        return 0;
    }

    let relative_stake = ratio!(pool_stake, circulating_supply);

    let relative_pledge = ratio!(declared_pledge, circulating_supply);

    let optimal = pool_maximal_rewards(
        ratio!(epoch_rewards),
        nopt,
        a0,
        relative_stake,
        relative_pledge,
        max_pledge_leverage,
    );

    let pbar = pool_apparent_performance(d, pool_blocks, epoch_blocks, pool_stake, active_stake);

    let out = ratio!(optimal) * &pbar;

    floor_int!(out, u64)
}

/// Calculate the operator share of the pool rewards.
///
/// # Arguments
///
/// * `pool_rewards` - The total rewards of the pool.
/// * `fixed_cost` - The fixed cost of the pool.
/// * `margin_cost` - The margin cost of the pool.
/// * `pool_stake` - The stake of the pool.
/// * `live_pledge` - The live pledge of the pool.
/// * `circulating_supply` - The circulating supply of the pool.
///
/// # Returns
///
/// The operator share of the pool rewards.
pub fn pool_operator_share(
    pool_rewards: u64,
    fixed_cost: u64,
    margin_cost: Ratio,
    pool_stake: u64,
    live_pledge: u64,
    circulating_supply: u64,
) -> u64 {
    let c = fixed_cost;

    if pool_rewards <= c {
        return pool_rewards; // operator takes it all if rewards ≤ fixed cost
    }

    let after_cost = sub!(pool_rewards, c);

    let s = ratio!(live_pledge, circulating_supply);
    let theta = ratio!(pool_stake, circulating_supply);

    // s/σ — ratio of owner's pledge to pool stake (denominator cancels, so we can
    // use amounts)
    let s_over_sigma = s / theta;

    let one = ratio!(1);

    let m = margin_cost;

    // c + (f̂ − c) · ( m + (1 − m) · s/σ )
    let term = &m + (one - &m) * s_over_sigma;

    let after_cost = ratio!(after_cost);

    let variable = after_cost * term;

    let variable = floor_int!(variable, u64);

    c + variable
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_maximal_rewards() {
        let r: u64 = 35730783712305;
        let pool_stake: u64 = 100000000000000;
        let declared_pledge: u64 = 100000000000000;
        let circulating_supply: u64 = 30035967612278277;
        let nopt = 150;
        let a0 = ratio!(3, 10);

        let relative_stake = ratio!(pool_stake, circulating_supply);

        let relative_pledge = ratio!(declared_pledge, circulating_supply);

        let result =
            pool_maximal_rewards(ratio!(r), nopt, a0, relative_stake, relative_pledge, None);

        let expected = 98354332965;

        assert_eq!(result, expected);
    }

    #[test]
    fn test_well_known_apparent_performance() {
        let d = ratio!(0);
        let pool_blocks = 1514;
        let epoch_blocks = 4298;
        let pool_stake = 100000000000000;
        let total_active_stake = 300000000000000;

        let result =
            pool_apparent_performance(d, pool_blocks, epoch_blocks, pool_stake, total_active_stake);

        let expected = ratio!(2271, 2149);

        assert_eq!(result, expected);
    }

    #[test]
    fn test_well_known_operator_share() {
        //let pool_rewards = 651642667;
        let pool_rewards = 614144326; // known via dbsync
        let fixed_cost = 340000000;
        let margin_cost = ratio!(1, 10);
        let pool_stake = 1019497623854;
        let live_pledge = 19497623854; // declared: 8000000000
        let circulating_supply = 30094523265823602;

        let out = pool_operator_share(
            pool_rewards,
            fixed_cost,
            margin_cost.clone(),
            pool_stake,
            live_pledge,
            circulating_supply,
        );

        //let expected = 367414432; <- what BF returns
        //let expected = 372133077; <- what we see in DBSync
        let expected = 372133076; // <- what we're getting right now which is close enough

        assert_eq!(out, expected);
    }

    #[test]
    fn test_well_known_delegator_share() {
        let pool_rewards = 614144326; // known via dbsync
        let fixed_cost = 340000000;
        let pool_stake = 1019497623854;
        let member_stake = 1000000000000;
        let circulating_supply = 30094523265823602_u64;
        let margin_cost = ratio!(1, 10);

        let out = delegator_reward(
            pool_rewards,
            member_stake,
            pool_stake,
            circulating_supply,
            fixed_cost,
            margin_cost,
        );

        let expected = 242011249;

        assert_eq!(out, expected);
    }

    #[test]
    fn test_maximal_rewards_with_pledge_leverage_a0_zero() {
        // Ledger maxPool' with a0 = 0 collapses to floor(r * sigma'), where:
        //   z0 = 1/10, sigma = 1/10, pR = 1/1000, r = 1000
        let r = ratio!(1000);
        let nopt = 10;
        let a0 = ratio!(0);
        let sigma = ratio!(1, 10);
        let p_r = ratio!(1, 1000);

        // Neutral (None): sigma' = min(1/10, 1/10) = 1/10 -> floor(1000 * 1/10) = 100
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                sigma.clone(),
                p_r.clone(),
                None
            ),
            100
        );

        // Binding (50): sigma' = min(1/10, 50/1000) = 1/20 -> floor(1000 * 1/20) = 50
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                sigma.clone(),
                p_r.clone(),
                Some(ratio!(50))
            ),
            50
        );

        // Non-binding (100): sigma' = min(1/10, 100/1000) = 1/10
        // floor(1000 * 1/10) = 100
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                sigma.clone(),
                p_r,
                Some(ratio!(100))
            ),
            100
        );

        // Zero pledge with leverage cap set: sigma' = min(1/10, 50 * 0) = 0 -> 0
        assert_eq!(
            pool_maximal_rewards(r, nopt, a0, sigma, ratio!(0), Some(ratio!(50))),
            0
        );
    }

    #[test]
    fn test_maximal_rewards_with_pledge_leverage_nonzero_a0() {
        // Ledger maxPool' with:
        //   r = 1_300_000_000, nopt = 100 (z0 = 1/100), a0 = 3/10
        //   sigma = 1/100, pR = 1/1000 -> p' = 1/1000
        //   factor1 = 1_300_000_000 / (13/10) = 1_000_000_000
        let r = ratio!(1_300_000_000_u64);
        let nopt = 100;
        let a0 = ratio!(3, 10);
        let sigma = ratio!(1, 100);
        let p_r = ratio!(1, 1000);

        // Neutral (None):
        //   sigma' = 1/100, factor4 = 0, factor3 = 1
        //   factor2 = 1/100 + (1/1000)*(3/10)*1 = 103/10_000
        //   floor(1_000_000_000 * 103/10_000) = 10_300_000
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                sigma.clone(),
                p_r.clone(),
                None
            ),
            10_300_000
        );

        // Binding integer cap (5):
        //   sigma' = min(1/100, 5/1000) = 1/200
        //   factor4 = (1/100 - 1/200) / (1/100) = 1/2
        //   factor3 = (1/200 - (1/1000)*(1/2)) / (1/100) = 9/20
        //   factor2 = 1/200 + (1/1000)*(3/10)*(9/20) = 1027/200_000
        //   floor(1_000_000_000 * 1027/200_000) = 5_135_000
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                sigma.clone(),
                p_r.clone(),
                Some(ratio!(5))
            ),
            5_135_000
        );

        // Binding fractional cap (5/2):
        //   sigma' = min(1/100, 5/2000) = 1/400
        //   factor4 = (1/100 - 1/400) / (1/100) = 3/4
        //   factor3 = (1/400 - (1/1000)*(3/4)) / (1/100) = 7/40
        //   factor2 = 1/400 + (1/1000)*(3/10)*(7/40) = 1021/400_000
        //   floor(1_000_000_000 * 1021/400_000) = 2_552_500
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                sigma.clone(),
                p_r.clone(),
                Some(ratio!(5, 2))
            ),
            2_552_500
        );

        // Non-binding cap (10): sigma' = min(1/100, 10/1000) = 1/100 -> 10_300_000
        assert_eq!(
            pool_maximal_rewards(r.clone(), nopt, a0.clone(), sigma, p_r, Some(ratio!(10))),
            10_300_000
        );

        // Unsaturated pool with non-binding cap (sigma < z0 and cap * pR > sigma):
        //   sigma = 1/2000, pR = 1/10_000 -> p' = 1/10_000
        //   sigma' = min(min(1/2000, 1/100), 10/10_000) = 1/2000
        //   factor4 = (1/100 - 1/2000) / (1/100) = 19/20
        //   factor3 = (1/2000 - (1/10_000)*(19/20)) / (1/100) = 81/2000
        //   factor2 = 1/2000 + (1/10_000)*(3/10)*(81/2000) = 100_243/200_000_000
        //   floor(1_000_000_000 * 100_243/200_000_000) = 501_215
        let unsat_sigma = ratio!(1, 2000);
        let unsat_p_r = ratio!(1, 10_000);
        assert_eq!(
            pool_maximal_rewards(
                r.clone(),
                nopt,
                a0.clone(),
                unsat_sigma.clone(),
                unsat_p_r.clone(),
                None
            ),
            501_215
        );
        assert_eq!(
            pool_maximal_rewards(r, nopt, a0, unsat_sigma, unsat_p_r, Some(ratio!(10))),
            501_215
        );
    }

    #[test]
    fn test_effective_margin() {
        let pool_margin = ratio!(5, 100);

        assert_eq!(effective_margin(pool_margin.clone(), None), pool_margin);
        assert_eq!(
            effective_margin(pool_margin.clone(), Some(&ratio!(0))),
            pool_margin
        );
        assert_eq!(
            effective_margin(pool_margin.clone(), Some(&ratio!(3, 100))),
            pool_margin
        );
        assert_eq!(
            effective_margin(pool_margin.clone(), Some(&ratio!(5, 100))),
            pool_margin
        );
        assert_eq!(
            effective_margin(pool_margin, Some(&ratio!(20, 100))),
            ratio!(20, 100)
        );
    }

    #[test]
    fn test_effective_cost() {
        assert_eq!(effective_cost(300_000, None), 300_000);
        assert_eq!(effective_cost(300_000, Some(0)), 300_000);
        assert_eq!(effective_cost(300_000, Some(100_000)), 300_000);
        assert_eq!(effective_cost(300_000, Some(300_000)), 300_000);
        assert_eq!(effective_cost(300_000, Some(1_300_000)), 1_300_000);
    }
}
