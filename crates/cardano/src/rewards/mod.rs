use std::{
    collections::{BTreeMap, HashMap},
    marker::PhantomData,
};

use dolos_core::ChainError;
use pallas::ledger::primitives::StakeCredential;
use rayon::prelude::*;
use tracing::debug;

use crate::{
    add, pallas_extras, pallas_ratio,
    pots::{EpochIncentives, Pots},
    sub, Lovelace, PParamsSet, PoolHash, PoolParams,
};

mod formulas;

#[cfg(test)]
mod mocking;

pub type TotalPoolRewards = u64;
pub type OperatorShare = u64;

#[derive(Debug, Clone)]
pub struct MultiPoolReward {
    is_spendable: bool,
    // Ordered by pool, so every listing of the pairs (and the pending row
    // built from them) comes out the same whatever the merge order.
    as_leader: BTreeMap<PoolHash, u64>,
    as_delegator: BTreeMap<PoolHash, u64>,
}

impl MultiPoolReward {
    pub fn merge(mut self, other: Self) -> Self {
        #[cfg(feature = "strict")]
        assert_eq!(self.is_spendable, other.is_spendable);

        self.as_leader.extend(other.as_leader);
        self.as_delegator.extend(other.as_delegator);

        self
    }

    pub fn total_value(&self) -> u64 {
        self.as_leader.values().sum::<u64>() + self.as_delegator.values().sum::<u64>()
    }

    pub fn into_vec(&self) -> Vec<(PoolHash, u64, bool)> {
        let leader = self
            .as_leader
            .iter()
            .map(|(pool, value)| (*pool, *value, true));

        let delegator = self
            .as_delegator
            .iter()
            .map(|(pool, value)| (*pool, *value, false));

        leader.chain(delegator).collect()
    }

    /// Get pools and values for leader rewards.
    pub fn leader_rewards(&self) -> impl Iterator<Item = (PoolHash, u64)> + '_ {
        self.as_leader.iter().map(|(p, v)| (*p, *v))
    }

    /// Get pools and values for delegator rewards.
    pub fn delegator_rewards(&self) -> impl Iterator<Item = (PoolHash, u64)> + '_ {
        self.as_delegator.iter().map(|(p, v)| (*p, *v))
    }
}

#[derive(Debug, Clone)]
pub struct PreAllegraReward {
    is_spendable: bool,
    as_leader: bool,
    pool: PoolHash,
    value: u64,
}

impl PreAllegraReward {
    /// Merge two pre-Allegra rewards, keeping the minimum per Haskell Ord
    /// instance.
    ///
    /// The Haskell Ord for Reward is:
    ///   1. LeaderReward < MemberReward (leader takes priority)
    ///   2. Same type → smaller pool ID wins
    ///
    /// We keep the minimum because Set.deleteFindMin keeps the min element.
    pub fn merge(self, other: Self) -> Self {
        // Leader rewards take priority over member rewards
        match (self.as_leader, other.as_leader) {
            (true, false) => self,  // self is leader, wins
            (false, true) => other, // other is leader, wins
            _ => {
                // Same type (both leader or both member): keep smaller pool ID
                if self.pool <= other.pool {
                    self
                } else {
                    other
                }
            }
        }
    }

    /// Get the pool and value for this pre-allegra reward.
    pub fn pool_and_value(&self) -> (PoolHash, u64) {
        (self.pool, self.value)
    }

    /// Whether this reward was earned as a pool leader.
    pub fn is_leader(&self) -> bool {
        self.as_leader
    }
}

#[derive(Debug, Clone)]
pub enum Reward {
    MultiPool(MultiPoolReward),

    // during pre-allegra, if multiple rewards were assigned to the same account,
    // only the last one would be considered. The order in which the override took
    // place is based on the pool hash. This behavior is considered a "bug"
    // which was later removed.
    PreAllegra(PreAllegraReward),
}

impl Reward {
    pub fn new<C: RewardsContext>(
        ctx: &C,
        account: &StakeCredential,
        reward_value: u64,
        from_pool: PoolHash,
        as_leader: bool,
    ) -> Self {
        if ctx.pre_allegra() {
            Self::PreAllegra(PreAllegraReward {
                is_spendable: ctx.is_account_registered(account),
                as_leader,
                pool: from_pool,
                value: reward_value,
            })
        } else if as_leader {
            Self::MultiPool(MultiPoolReward {
                is_spendable: ctx.is_account_registered(account),
                as_leader: BTreeMap::from([(from_pool, reward_value)]),
                as_delegator: BTreeMap::new(),
            })
        } else {
            Self::MultiPool(MultiPoolReward {
                is_spendable: ctx.is_account_registered(account),
                as_leader: BTreeMap::new(),
                as_delegator: BTreeMap::from([(from_pool, reward_value)]),
            })
        }
    }

    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::MultiPool(a), Self::MultiPool(b)) => Self::MultiPool(a.merge(b)),
            (Self::PreAllegra(a), Self::PreAllegra(b)) => Self::PreAllegra(a.merge(b)),
            _ => unreachable!("trying to merge rewards of different eras"),
        }
    }

    pub fn is_spendable(&self) -> bool {
        match self {
            Self::MultiPool(r) => r.is_spendable,
            Self::PreAllegra(r) => r.is_spendable,
        }
    }

    pub fn total_value(&self) -> u64 {
        match self {
            Self::MultiPool(r) => r.total_value(),
            Self::PreAllegra(r) => r.value,
        }
    }

    pub fn into_vec(&self) -> Vec<(PoolHash, u64, bool)> {
        match self {
            Self::MultiPool(r) => r.into_vec(),
            Self::PreAllegra(r) => vec![(r.pool, r.value, r.as_leader)],
        }
    }

    /// Create a Reward from a PendingRewardState.
    /// Since we only persist MultiPool rewards (PreAllegra is historical),
    /// this always creates a MultiPool variant.
    pub fn from_pending_state(state: &crate::PendingRewardState) -> Self {
        Self::MultiPool(MultiPoolReward {
            is_spendable: state.is_spendable,
            as_leader: state.as_leader.iter().cloned().collect(),
            as_delegator: state.as_delegator.iter().cloned().collect(),
        })
    }

    /// The pending row RUPD persists for `credential`, its pairs ordered by
    /// pool.
    pub fn to_pending_state(&self, credential: &StakeCredential) -> crate::PendingRewardState {
        let (as_leader, as_delegator) = match self {
            Self::MultiPool(r) => (
                r.leader_rewards().collect(),
                r.delegator_rewards().collect(),
            ),
            Self::PreAllegra(r) => {
                let (pool, value) = r.pool_and_value();
                if r.is_leader() {
                    (vec![(pool, value)], vec![])
                } else {
                    (vec![], vec![(pool, value)])
                }
            }
        };

        crate::PendingRewardState {
            credential: credential.clone(),
            is_spendable: self.is_spendable(),
            as_leader,
            as_delegator,
        }
    }
}

#[derive(Debug)]
pub struct RewardMap<C: RewardsContext> {
    incentives: EpochIncentives,
    pending: HashMap<StakeCredential, Reward>,
    applied_effective: u64,
    /// Unspendable rewards that go to treasury (accounts that deregistered late
    /// after RUPD).
    applied_unspendable_to_treasury: u64,
    /// Unspendable rewards that return to reserves (accounts that deregistered
    /// soon after RUPD).
    applied_unspendable_to_reserves: u64,
    _phantom: PhantomData<C>,
}

impl<C: RewardsContext> std::fmt::Display for RewardMap<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (account, reward) in self.pending.iter() {
            if reward.total_value() > 0 {
                let address = pallas_extras::stake_credential_to_address(
                    pallas::ledger::addresses::Network::Testnet,
                    account,
                )
                .to_bech32()
                .unwrap();

                writeln!(
                    f,
                    "{},{},{}",
                    address,
                    reward.is_spendable(),
                    reward.total_value()
                )?;
            }
        }
        Ok(())
    }
}

impl<C: RewardsContext> Default for RewardMap<C> {
    fn default() -> Self {
        Self {
            incentives: EpochIncentives::default(),
            pending: HashMap::new(),
            applied_effective: 0,
            applied_unspendable_to_treasury: 0,
            applied_unspendable_to_reserves: 0,
            _phantom: PhantomData,
        }
    }
}

impl<C: RewardsContext> Clone for RewardMap<C> {
    fn clone(&self) -> Self {
        Self {
            incentives: self.incentives.clone(),
            pending: self.pending.clone(),
            applied_effective: self.applied_effective,
            applied_unspendable_to_treasury: self.applied_unspendable_to_treasury,
            applied_unspendable_to_reserves: self.applied_unspendable_to_reserves,
            _phantom: PhantomData,
        }
    }
}

impl<C: RewardsContext> RewardMap<C> {
    fn new(incentives: EpochIncentives) -> Self {
        Self {
            incentives,
            pending: HashMap::new(),
            applied_effective: 0,
            applied_unspendable_to_treasury: 0,
            applied_unspendable_to_reserves: 0,
            _phantom: PhantomData,
        }
    }

    // TODO: this is very inefficient. We should should probably revisit the data
    // structure.
    pub fn aggregate_pool_rewards(&self) -> HashMap<PoolHash, (TotalPoolRewards, OperatorShare)> {
        let mut rewards = HashMap::new();

        for reward in self.pending.values() {
            for (pool, value, as_leader) in reward.into_vec() {
                let (total_rewards, operator_share) = rewards.entry(pool).or_insert((0u64, 0u64));

                *total_rewards = add!(*total_rewards, value);

                if as_leader {
                    *operator_share = add!(*operator_share, value);
                }
            }
        }

        rewards
    }

    fn include(
        &mut self,
        ctx: &C,
        account: &StakeCredential,
        reward_value: u64,
        from_pool: PoolHash,
        as_leader: bool,
    ) {
        let new = Reward::new(ctx, account, reward_value, from_pool, as_leader);

        let prev = self.pending.remove(account);

        let merged = match prev {
            Some(prev) => prev.merge(new),
            None => new,
        };

        self.pending.insert(account.clone(), merged);
    }

    /// Remove a reward from the pending map and add it to the applied totals.
    pub fn take_for_apply(&mut self, account: &StakeCredential) -> Option<Reward> {
        let reward = self.pending.remove(account)?;

        self.applied_effective += reward.total_value();

        Some(reward)
    }

    /// Return an unspendable reward to treasury (for accounts that deregistered
    /// late after RUPD).
    pub fn return_reward_to_treasury(&mut self, amount: Lovelace) {
        self.applied_effective = sub!(self.applied_effective, amount);
        self.applied_unspendable_to_treasury = add!(self.applied_unspendable_to_treasury, amount);
    }

    /// Return an unspendable reward to reserves (for accounts that deregistered
    /// soon after RUPD).
    pub fn return_reward_to_reserves(&mut self, amount: Lovelace) {
        self.applied_effective = sub!(self.applied_effective, amount);
        self.applied_unspendable_to_reserves = add!(self.applied_unspendable_to_reserves, amount);
    }

    /// Drain rewards marked as unspendable at RUPD time (is_spendable: false).
    /// Pre-Babbage: all unspendable returns to reserves.
    /// Post-Babbage: all unspendable goes to treasury.
    pub fn drain_unspendable(&mut self, to_reserves: bool) -> Vec<StakeCredential> {
        let unspendable: Vec<_> = self
            .pending
            .extract_if(|_, reward| !reward.is_spendable())
            .collect();

        let mut credentials = Vec::with_capacity(unspendable.len());

        for (credential, reward) in unspendable {
            if to_reserves {
                self.applied_unspendable_to_reserves += reward.total_value();
            } else {
                self.applied_unspendable_to_treasury += reward.total_value();
            }
            credentials.push(credential);
        }

        credentials
    }

    pub fn drain_all(&mut self) {
        let all = self.pending.drain();

        for (_, reward) in all {
            if reward.is_spendable() {
                self.applied_effective += reward.total_value();
            } else {
                // RUPD-time unspendable goes to treasury
                self.applied_unspendable_to_treasury += reward.total_value();
            }
        }
    }

    pub fn incentives(&self) -> &EpochIncentives {
        &self.incentives
    }

    pub fn applied_effective(&self) -> u64 {
        #[cfg(feature = "strict")]
        assert!(self.pending.is_empty());
        self.applied_effective
    }

    /// Get unspendable rewards that go to treasury.
    pub fn applied_unspendable_to_treasury(&self) -> u64 {
        #[cfg(feature = "strict")]
        assert!(self.pending.is_empty());
        self.applied_unspendable_to_treasury
    }

    /// Get unspendable rewards that return to reserves.
    pub fn applied_unspendable_to_reserves(&self) -> u64 {
        #[cfg(feature = "strict")]
        assert!(self.pending.is_empty());
        self.applied_unspendable_to_reserves
    }

    /// Get total unspendable rewards (both treasury and reserves).
    pub fn applied_unspendable(&self) -> u64 {
        #[cfg(feature = "strict")]
        assert!(self.pending.is_empty());
        self.applied_unspendable_to_treasury + self.applied_unspendable_to_reserves
    }

    /// Iterate over all pending rewards (for persistence).
    pub fn iter_pending(&self) -> impl Iterator<Item = (&StakeCredential, &Reward)> {
        self.pending.iter()
    }

    /// Check if there are any pending rewards.
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Get the count of pending rewards.
    pub fn len(&self) -> usize {
        self.pending.len()
    }
}

impl<C: RewardsContext> RewardMap<C> {
    /// Create a RewardMap from pre-loaded pending rewards and incentives.
    /// Used by EWRAP to reconstruct the reward map from state store.
    pub fn from_pending(
        pending: HashMap<StakeCredential, Reward>,
        incentives: EpochIncentives,
    ) -> Self {
        Self {
            incentives,
            pending,
            applied_effective: 0,
            applied_unspendable_to_treasury: 0,
            applied_unspendable_to_reserves: 0,
            _phantom: PhantomData,
        }
    }
}

pub trait RewardsContext: Sync {
    fn incentives(&self) -> &EpochIncentives;
    fn pots(&self) -> &Pots;

    fn pre_allegra(&self) -> bool;
    fn active_stake(&self) -> u64;
    fn epoch_blocks(&self) -> u64;
    fn pool_blocks(&self, pool: PoolHash) -> u64;
    fn pool_stake(&self, pool: PoolHash) -> u64;
    fn account_stake(&self, pool: &PoolHash, account: &StakeCredential) -> u64;
    fn is_account_registered(&self, account: &StakeCredential) -> bool;
    fn iter_all_pools(&self) -> impl Iterator<Item = PoolHash>;
    fn pool_params(&self, pool: PoolHash) -> &PoolParams;
    fn pool_delegators(&self, pool_id: PoolHash) -> impl Iterator<Item = StakeCredential>;
    fn pparams(&self) -> &PParamsSet;

    fn live_pledge(&self, pool: PoolHash, owners: &[StakeCredential]) -> u64 {
        let mut live_pledge = 0;

        for owner in owners.iter() {
            let owner_stake = self.account_stake(&pool, owner);

            live_pledge += owner_stake;
        }

        live_pledge
    }

    /// Whether a credential should be emitted into this context's
    /// `RewardMap`. The unsharded path returns `true` for every
    /// credential. A sharded RUPD context returns `true` only for
    /// credentials whose `EntityKey` falls in the shard's range, so the
    /// pool-outer reward loop can run on every shard while keeping
    /// emissions scoped to the credentials this shard owns. Both leader
    /// and delegator emission sites are gated on this so a pool whose
    /// operator credential lives in another shard does not produce a
    /// duplicate `PendingRewardState` write here.
    fn should_include(&self, _account: &StakeCredential) -> bool {
        true
    }
}

/// Chunk size for parallel delegator processing.
const DELEGATOR_CHUNK_SIZE: usize = 25;

/// Compute delegator rewards for a chunk of delegators.
/// This is a pure function that can be executed in parallel.
#[allow(clippy::too_many_arguments)]
fn compute_delegator_chunk<C: RewardsContext>(
    ctx: &C,
    pool: PoolHash,
    total_pool_reward: u64,
    pool_stake: u64,
    circulating_supply: u64,
    pool_cost: u64,
    pool_margin: formulas::Ratio,
    owners: &[StakeCredential],
    babbage_or_later: bool,
    chunk: &[StakeCredential],
) -> Vec<(StakeCredential, u64)> {
    chunk
        .iter()
        .filter_map(|delegator| {
            // Skip owners - they already get paid via operator share
            if owners.contains(delegator) {
                return None;
            }

            // Member rewards are only computed if:
            // 1. Protocol >= 7 (Babbage hardfork removes prefilter), OR
            // 2. The delegator account is registered
            let delegator_registered = ctx.is_account_registered(delegator);
            if !babbage_or_later && !delegator_registered {
                return None;
            }

            let delegator_stake = ctx.account_stake(&pool, delegator);

            let delegator_reward = formulas::delegator_reward(
                total_pool_reward,
                delegator_stake,
                pool_stake,
                circulating_supply,
                pool_cost,
                pool_margin.clone(),
            );

            Some((delegator.clone(), delegator_reward))
        })
        .collect()
}

pub fn define_rewards<C: RewardsContext>(ctx: &C) -> Result<RewardMap<C>, ChainError> {
    let mut map = RewardMap::<C>::new(ctx.incentives().clone());

    // Sequential pool iteration with parallel delegator processing
    for pool in ctx.iter_all_pools() {
        let pool_params = ctx.pool_params(pool);

        let operator_account = pallas_extras::parse_reward_account(&pool_params.reward_account)
            .expect("invalid pool reward account");

        let owners: Vec<_> = pool_params
            .pool_owners
            .iter()
            .map(|owner| pallas_extras::keyhash_to_stake_cred(*owner))
            .collect();

        let live_pledge = ctx.live_pledge(pool, &owners);
        let circulating_supply = ctx.pots().circulating();
        let pool_stake = ctx.pool_stake(pool);
        let epoch_rewards = ctx.incentives().available_rewards;
        let total_active_stake = ctx.active_stake();
        let epoch_blocks = ctx.epoch_blocks();
        let pool_blocks = ctx.pool_blocks(pool);

        // Pools that made no blocks this epoch get no rewards.
        if pool_blocks == 0 {
            continue;
        }

        let k = ctx.pparams().ensure_k()?;
        let a0 = ctx.pparams().ensure_a0()?;
        let d = ctx.pparams().ensure_d()?;

        let protocol_major = ctx.pparams().protocol_major().unwrap_or(0);
        let babbage_or_later = protocol_major >= 7;
        let dijkstra_or_later = protocol_major >= 12;

        let max_pledge_leverage = dijkstra_or_later
            .then(|| ctx.pparams().max_pledge_leverage().flatten())
            .flatten()
            .map(|l| pallas_ratio!(l));

        let min_pool_margin = dijkstra_or_later
            .then(|| ctx.pparams().min_pool_margin())
            .flatten()
            .map(|m| pallas_ratio!(m));

        let effective_margin =
            formulas::effective_margin(pallas_ratio!(pool_params.margin), min_pool_margin.as_ref());

        let min_pool_cost = dijkstra_or_later
            .then(|| ctx.pparams().min_pool_cost())
            .flatten();

        let effective_cost = formulas::effective_cost(pool_params.cost, min_pool_cost);

        let total_pool_reward = formulas::pool_rewards(
            epoch_rewards,
            circulating_supply,
            total_active_stake,
            pool_stake,
            pool_params.pledge,
            live_pledge,
            k,
            pallas_ratio!(a0),
            pallas_ratio!(d),
            pool_blocks,
            epoch_blocks,
            max_pledge_leverage,
        );

        let operator_share = formulas::pool_operator_share(
            total_pool_reward,
            effective_cost,
            effective_margin.clone(),
            pool_stake,
            live_pledge,
            circulating_supply,
        );

        debug!(
            %pool_blocks,
            %epoch_blocks,
            %total_active_stake,
            %pool_stake,
            %circulating_supply,
            %k,
            %epoch_rewards,
            %total_pool_reward,
            %operator_share,
            %live_pledge,
            "computed pool rewards"
        );

        // Leader rewards are only computed if:
        // 1. Protocol >= 7 (Babbage hardfork removes prefilter), OR
        // 2. The operator's reward account is registered
        let is_operator_registered = ctx.is_account_registered(&operator_account);

        if (babbage_or_later || is_operator_registered) && ctx.should_include(&operator_account) {
            map.include(ctx, &operator_account, operator_share, pool, true);
        }

        // Collect delegators and process in parallel chunks
        let delegators: Vec<_> = ctx.pool_delegators(pool).collect();

        // Parallel processing of delegator chunks
        let delegator_rewards: Vec<_> = delegators
            .par_chunks(DELEGATOR_CHUNK_SIZE)
            .map(|chunk| {
                compute_delegator_chunk(
                    ctx,
                    pool,
                    total_pool_reward,
                    pool_stake,
                    circulating_supply,
                    effective_cost,
                    effective_margin.clone(),
                    &owners,
                    babbage_or_later,
                    chunk,
                )
            })
            .flatten()
            .collect();

        // Sequential merge of results — `pool_delegators` already filtered
        // to in-range credentials in the sharded path, but defensively gate
        // each emission on `should_include` so the inner loop stays
        // correct if a future context returns out-of-range delegators.
        for (delegator, reward) in delegator_rewards {
            if ctx.should_include(&delegator) {
                map.include(ctx, &delegator, reward, pool, false);
            }
        }
    }

    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::mocking::MockContext;
    use super::*;

    const MAX_SUPPLY: u64 = 45000000000000000;

    #[test]
    fn test_preview_epoch_3() {
        use std::path::PathBuf;

        let test_data = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("test_data")
            .join("preview")
            .join("rewards")
            .join("epoch3.json");

        let ctx = MockContext::from_json_file(test_data.to_str().unwrap())
            .expect("Failed to load mock context");

        assert!(ctx.pots().is_consistent(MAX_SUPPLY));

        let mut reward_map = define_rewards(&ctx).unwrap();

        reward_map.drain_all();

        let unspendable = reward_map.applied_unspendable();

        assert_eq!(unspendable, 295063003292);
    }

    fn single(pool: u8, value: u64, as_leader: bool) -> Reward {
        let entry = BTreeMap::from([(PoolHash::from([pool; 28]), value)]);
        let (leader, delegator) = if as_leader {
            (entry, BTreeMap::new())
        } else {
            (BTreeMap::new(), entry)
        };

        Reward::MultiPool(MultiPoolReward {
            is_spendable: true,
            as_leader: leader,
            as_delegator: delegator,
        })
    }

    #[test]
    fn pending_row_encoding_ignores_merge_order() {
        let credential = StakeCredential::AddrKeyhash([7; 28].into());

        let parts: Vec<_> = (0u8..16)
            .map(|i| single(i.wrapping_mul(37), 1_000 + u64::from(i), i % 4 != 0))
            .collect();

        let forward = parts.iter().cloned().reduce(Reward::merge).unwrap();
        let backward = parts.iter().rev().cloned().reduce(Reward::merge).unwrap();

        let a = forward.to_pending_state(&credential);
        let b = backward.to_pending_state(&credential);

        assert!(a.as_leader.windows(2).all(|w| w[0].0 < w[1].0));
        assert!(a.as_delegator.windows(2).all(|w| w[0].0 < w[1].0));
        assert_eq!(
            pallas::codec::minicbor::to_vec(&a).unwrap(),
            pallas::codec::minicbor::to_vec(&b).unwrap()
        );
    }

    #[test]
    fn pre_allegra_pending_row_keeps_role() {
        let credential = StakeCredential::AddrKeyhash([7; 28].into());
        let pool = PoolHash::from([3; 28]);

        for (as_leader, is_spendable) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let reward = Reward::PreAllegra(PreAllegraReward {
                is_spendable,
                as_leader,
                pool,
                value: 500,
            });

            let row = reward.to_pending_state(&credential);
            let (role, other) = if as_leader {
                (&row.as_leader, &row.as_delegator)
            } else {
                (&row.as_delegator, &row.as_leader)
            };

            assert_eq!(role, &vec![(pool, 500)]);
            assert!(other.is_empty());
            assert_eq!(row.is_spendable, is_spendable);
            assert_eq!(row.credential, credential);
        }
    }

    struct TestContext {
        incentives: EpochIncentives,
        pots: Pots,
        pparams: PParamsSet,
        pool: PoolHash,
        pool_params: PoolParams,
        owner: StakeCredential,
        owner_stake: u64,
        delegator: StakeCredential,
        delegator_stake: u64,
    }

    impl TestContext {
        fn new(pparams: PParamsSet) -> Self {
            use pallas::crypto::hash::Hash;
            use pallas::ledger::primitives::RationalNumber;

            let pool = PoolHash::from([0x01; 28]);
            let owner_hash = Hash::<28>::from([0x02; 28]);
            let delegator_hash = Hash::<28>::from([0x03; 28]);
            let mut reward_account = vec![0xe1];
            reward_account.extend_from_slice(owner_hash.as_ref());

            let pool_params = PoolParams {
                vrf_keyhash: Hash::from([0u8; 32]),
                pledge: 1_000_000_000,
                cost: 300_000,
                margin: RationalNumber {
                    numerator: 5,
                    denominator: 100,
                },
                reward_account,
                pool_owners: vec![owner_hash],
                relays: vec![],
                pool_metadata: None,
            };

            // circulating() = max_supply() - reserves = 1_000_000_000_000
            let pots = Pots {
                utxos: 1_000_000_000_000,
                ..Default::default()
            };

            let incentives = EpochIncentives {
                available_rewards: 1_300_000_000,
                ..Default::default()
            };

            Self {
                incentives,
                pots,
                pparams,
                pool,
                pool_params,
                owner: StakeCredential::AddrKeyhash(owner_hash),
                owner_stake: 1_000_000_000,
                delegator: StakeCredential::AddrKeyhash(delegator_hash),
                delegator_stake: 9_000_000_000,
            }
        }
    }

    impl RewardsContext for TestContext {
        fn incentives(&self) -> &EpochIncentives {
            &self.incentives
        }

        fn pots(&self) -> &Pots {
            &self.pots
        }

        fn pre_allegra(&self) -> bool {
            false
        }

        fn active_stake(&self) -> u64 {
            self.owner_stake + self.delegator_stake
        }

        fn epoch_blocks(&self) -> u64 {
            100
        }

        fn pool_blocks(&self, _pool: PoolHash) -> u64 {
            100
        }

        fn pool_stake(&self, _pool: PoolHash) -> u64 {
            self.owner_stake + self.delegator_stake
        }

        fn account_stake(&self, _pool: &PoolHash, account: &StakeCredential) -> u64 {
            if account == &self.owner {
                self.owner_stake
            } else if account == &self.delegator {
                self.delegator_stake
            } else {
                0
            }
        }

        fn is_account_registered(&self, _account: &StakeCredential) -> bool {
            true
        }

        fn iter_all_pools(&self) -> impl Iterator<Item = PoolHash> {
            std::iter::once(self.pool)
        }

        fn pool_params(&self, _pool: PoolHash) -> &PoolParams {
            &self.pool_params
        }

        fn pool_delegators(&self, _pool_id: PoolHash) -> impl Iterator<Item = StakeCredential> {
            [self.owner.clone(), self.delegator.clone()].into_iter()
        }

        fn pparams(&self) -> &PParamsSet {
            &self.pparams
        }
    }

    fn base_pparams(protocol_major: u64) -> PParamsSet {
        use crate::PParamValue as V;
        use pallas::ledger::primitives::RationalNumber;

        PParamsSet::default()
            .with(V::ProtocolVersion((protocol_major, 0)))
            .with(V::DesiredNumberOfStakePools(100))
            .with(V::PoolPledgeInfluence(RationalNumber {
                numerator: 3,
                denominator: 10,
            }))
            .with(V::DecentralizationConstant(RationalNumber {
                numerator: 0,
                denominator: 1,
            }))
    }

    fn run_rewards(pparams: PParamsSet) -> (u64, u64) {
        let ctx = TestContext::new(pparams);
        let owner = ctx.owner.clone();
        let delegator = ctx.delegator.clone();
        let reward_map = define_rewards(&ctx).unwrap();

        let owner_reward = reward_map
            .pending
            .get(&owner)
            .map(Reward::total_value)
            .unwrap_or(0);
        let delegator_reward = reward_map
            .pending
            .get(&delegator)
            .map(Reward::total_value)
            .unwrap_or(0);

        (owner_reward, delegator_reward)
    }

    #[test]
    fn dijkstra_reward_params_apply_from_epoch_snapshot() {
        use crate::PParamValue as V;
        use pallas::ledger::primitives::RationalNumber;

        // Shared ledger inputs:
        //   r = 1_300_000_000, k = 100 (z0 = 1/100), a0 = 3/10, d = 0
        //   circulating = 1_000_000_000_000, pool_stake = 10_000_000_000
        //     -> sigma = 1/100
        //   pledge = owner_stake = 1_000_000_000
        //     -> pR = 1/1000, s/sigma = 1/10
        //   delegator_stake = 9_000_000_000 (t/sigma = 9/10)
        //   cost = 300_000, pool margin = 5/100, appPerf = 1
        //
        // Uncapped pool pot:
        //   factor1 = 1_300_000_000 / (13/10) = 1_000_000_000
        //   factor2 = 1/100 + (1/1000)*(3/10)*1 = 103/10_000 -> poolR = 10_300_000
        //   after_cost = 10_000_000
        //   m = 5/100:
        //     operator = 300_000 + floor(10_000_000 * 0.145) = 1_750_000
        //     delegator = floor(10_000_000 * 0.95 * 0.9) = 8_550_000
        assert_eq!(run_rewards(base_pparams(12)), (1_750_000, 8_550_000));

        // Neutral values (maxPledgeLeverage = null, minPoolMargin = 0):
        assert_eq!(
            run_rewards(
                base_pparams(12)
                    .with(V::MaxPledgeLeverage(None))
                    .with(V::MinPoolMargin(RationalNumber {
                        numerator: 0,
                        denominator: 1,
                    }))
            ),
            (1_750_000, 8_550_000)
        );

        // Binding maxPledgeLeverage = 5/1:
        //   sigma' = min(1/100, 5/1000) = 1/200
        //   factor4 = 1/2, factor3 = 9/20, factor2 = 1027/200_000 -> poolR = 5_135_000
        //   after_cost = 4_835_000
        //   m = 5/100: operator = 300_000 + floor(4_835_000 * 0.145) = 1_001_075
        //              delegator = floor(4_835_000 * 0.855) = 4_133_925
        assert_eq!(
            run_rewards(
                base_pparams(12).with(V::MaxPledgeLeverage(Some(RationalNumber {
                    numerator: 5,
                    denominator: 1,
                })))
            ),
            (1_001_075, 4_133_925)
        );

        // Non-binding maxPledgeLeverage = 10/1 (10 * 1/1000 = 1/100 = z0):
        assert_eq!(
            run_rewards(
                base_pparams(12).with(V::MaxPledgeLeverage(Some(RationalNumber {
                    numerator: 10,
                    denominator: 1,
                })))
            ),
            (1_750_000, 8_550_000)
        );

        // minPoolMargin = 20/100 (> pool margin 5/100):
        //   m = 20/100:
        //     operator = 300_000 + floor(10_000_000 * 0.28) = 3_100_000
        //     delegator = floor(10_000_000 * 0.80 * 0.9) = 7_200_000
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolMargin(RationalNumber {
                numerator: 20,
                denominator: 100,
            }))),
            (3_100_000, 7_200_000)
        );

        // minPoolMargin = 3/100 (< pool margin 5/100): pool margin wins
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolMargin(RationalNumber {
                numerator: 3,
                denominator: 100,
            }))),
            (1_750_000, 8_550_000)
        );

        // minPoolMargin = 1/1 (100%): operator takes all, delegator gets 0
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolMargin(RationalNumber {
                numerator: 1,
                denominator: 1,
            }))),
            (10_300_000, 0)
        );

        // Both maxPledgeLeverage = 5/1 and minPoolMargin = 20/100:
        //   poolR = 5_135_000, after_cost = 4_835_000, m = 20/100
        //   operator = 300_000 + floor(4_835_000 * 0.28) = 1_653_800
        //   delegator = floor(4_835_000 * 0.72) = 3_481_200
        assert_eq!(
            run_rewards(
                base_pparams(12)
                    .with(V::MaxPledgeLeverage(Some(RationalNumber {
                        numerator: 5,
                        denominator: 1,
                    })))
                    .with(V::MinPoolMargin(RationalNumber {
                        numerator: 20,
                        denominator: 100,
                    }))
            ),
            (1_653_800, 3_481_200)
        );

        // Pre-Dijkstra (protocol major 11): neither parameter applies even if present
        assert_eq!(
            run_rewards(
                base_pparams(11)
                    .with(V::MaxPledgeLeverage(Some(RationalNumber {
                        numerator: 5,
                        denominator: 1,
                    })))
                    .with(V::MinPoolMargin(RationalNumber {
                        numerator: 20,
                        denominator: 100,
                    }))
            ),
            (1_750_000, 8_550_000)
        );
    }

    fn run_rupd_rewards(marked_pparams: PParamsSet, live_pparams: PParamsSet) -> (u64, u64) {
        use crate::{
            AccountKey, AccountState, DRepDelegation, EpochValue, PParamValue as V, PoolDelegation,
            PoolKey, PoolSnapshot, PoolState, RollingStats, ShallowEpochValue,
        };
        use dolos_core::{Domain as _, StateStore as _, StateWriter as _};
        use dolos_testing::toy_domain::ToyDomain;
        use pallas::crypto::hash::Hash;
        use pallas::ledger::primitives::RationalNumber;

        const CURRENT_EPOCH: u64 = 4;

        let domain = ToyDomain::new(None, None);

        let pool = PoolHash::from([0x01; 28]);
        let owner_hash = Hash::<28>::from([0x02; 28]);
        let delegator_hash = Hash::<28>::from([0x03; 28]);
        let owner = StakeCredential::AddrKeyhash(owner_hash);
        let delegator = StakeCredential::AddrKeyhash(delegator_hash);

        let mut reward_account = vec![0xe1];
        reward_account.extend_from_slice(owner_hash.as_ref());

        let pool_params = PoolParams {
            vrf_keyhash: Hash::from([0u8; 32]),
            pledge: 1_000_000_000,
            cost: 300_000,
            margin: RationalNumber {
                numerator: 5,
                denominator: 100,
            },
            reward_account,
            pool_owners: vec![owner_hash],
            relays: vec![],
            pool_metadata: None,
        };

        let owner_stake = 1_000_000_000;
        let delegator_stake = 9_000_000_000;
        let total_pool_stake = owner_stake + delegator_stake;

        let marked_pparams = marked_pparams.with(V::EpochLength(1000));
        let live_pparams = live_pparams
            .with(V::EpochLength(1000))
            .with(V::ExpansionRate(RationalNumber {
                numerator: 1,
                denominator: 1000,
            }))
            .with(V::TreasuryGrowthRate(RationalNumber {
                numerator: 0,
                denominator: 1,
            }));

        let mut epoch = crate::load_epoch::<ToyDomain>(domain.state()).unwrap();
        epoch.number = CURRENT_EPOCH;
        // circulating() = 1_000_000_000_000, reserves = 1_300_000_000_000.
        // With rho = 1/1000, tau = 0, eta = min(1, 100 / (0.05 * 1000)) = 1:
        //   available_rewards = 1_300_000_000.
        epoch.initial_pots = Pots {
            utxos: 1_000_000_000_000,
            reserves: 1_300_000_000_000,
            ..Default::default()
        };
        epoch.pparams = ShallowEpochValue::from_parts(
            CURRENT_EPOCH,
            Some(live_pparams),
            None,
            Some(marked_pparams),
            None,
            None,
        );
        epoch.rolling = ShallowEpochValue::from_parts(
            CURRENT_EPOCH,
            Some(RollingStats::default()),
            None,
            Some(RollingStats {
                non_overlay_blocks_minted: 100,
                ..Default::default()
            }),
            None,
            None,
        );

        let mark_snapshot = PoolSnapshot {
            is_retired: false,
            blocks_minted: 100,
            params: pool_params.clone(),
            is_new: false,
            stake: None,
            delegators: None,
            live_pledge: None,
        };
        let go_snapshot = PoolSnapshot {
            is_retired: false,
            blocks_minted: 0,
            params: pool_params,
            is_new: false,
            stake: Some(total_pool_stake),
            delegators: Some(2),
            live_pledge: Some(owner_stake),
        };
        let pool_state = PoolState {
            operator: pool,
            snapshot: EpochValue::from_parts(
                CURRENT_EPOCH,
                None,
                None,
                Some(mark_snapshot),
                None,
                Some(go_snapshot),
            ),
            retiring_epoch: None,
            deposit: 0,
            calidus: None,
        };

        let make_account = |credential: StakeCredential, utxo_sum: u64| AccountState {
            registered_at: Some(0),
            stake: EpochValue::from_parts(
                CURRENT_EPOCH,
                None,
                None,
                None,
                None,
                Some(crate::Stake {
                    utxo_sum,
                    rewards_sum: 0,
                    withdrawals_sum: 0,
                    utxo_sum_at_pointer_addresses: 0,
                }),
            ),
            pool: EpochValue::from_parts(
                CURRENT_EPOCH,
                None,
                None,
                None,
                None,
                Some(PoolDelegation::Pool(pool)),
            ),
            drep: EpochValue::with_live(CURRENT_EPOCH, DRepDelegation::NotDelegated),
            vote_delegated_at: None,
            deregistered_at: None,
            credential,
            retired_pool: None,
        };

        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&(), &epoch).unwrap();
        writer
            .write_entity_typed(&PoolKey(pool), &pool_state)
            .unwrap();
        writer
            .write_entity_typed(
                &AccountKey::from(&owner),
                &make_account(owner.clone(), owner_stake),
            )
            .unwrap();
        writer
            .write_entity_typed(
                &AccountKey::from(&delegator),
                &make_account(delegator.clone(), delegator_stake),
            )
            .unwrap();
        writer.commit().unwrap();

        let work = crate::rupd::RupdWork::load::<ToyDomain>(domain.state(), &domain.genesis())
            .expect("RupdWork::load");
        assert_eq!(work.reward_epochs(), Some((1, 3)));
        assert_eq!(work.incentives.available_rewards, 1_300_000_000);
        assert_eq!(work.pots.circulating(), 1_000_000_000_000);

        let reward_map = define_rewards(&work).unwrap();
        let owner_reward = reward_map
            .pending
            .get(&owner)
            .map(Reward::total_value)
            .unwrap_or(0);
        let delegator_reward = reward_map
            .pending
            .get(&delegator)
            .map(Reward::total_value)
            .unwrap_or(0);

        (owner_reward, delegator_reward)
    }

    #[test]
    fn rupd_load_uses_marked_dijkstra_reward_params() {
        use crate::PParamValue as V;
        use pallas::ledger::primitives::RationalNumber;

        let active = |base: PParamsSet| {
            base.with(V::MaxPledgeLeverage(Some(RationalNumber {
                numerator: 5,
                denominator: 1,
            })))
            .with(V::MinPoolMargin(RationalNumber {
                numerator: 20,
                denominator: 100,
            }))
        };
        let neutral = |base: PParamsSet| {
            base.with(V::MaxPledgeLeverage(None))
                .with(V::MinPoolMargin(RationalNumber {
                    numerator: 0,
                    denominator: 1,
                }))
        };

        // Marked active, live neutral -> pays marked result (1_653_800, 3_481_200),
        // not live neutral (1_750_000, 8_550_000).
        assert_eq!(
            run_rupd_rewards(active(base_pparams(12)), neutral(base_pparams(12))),
            (1_653_800, 3_481_200)
        );

        // Marked neutral, live active -> pays marked neutral result (1_750_000,
        // 8_550_000), ignoring live values.
        assert_eq!(
            run_rupd_rewards(neutral(base_pparams(12)), active(base_pparams(12))),
            (1_750_000, 8_550_000)
        );
    }

    #[test]
    fn dijkstra_min_pool_cost_clamps_effective_cost() {
        use crate::PParamValue as V;
        use pallas::ledger::primitives::RationalNumber;

        // Shared ledger inputs from TestContext:
        //   poolR = 10_300_000, declared cost = 300_000, margin = 5/100
        //   s/sigma = 1/10, t/sigma = 9/10
        //   m = 5/100 -> operator = c + floor((poolR - c) * 0.145)
        //                delegator = floor((poolR - c) * 0.95 * 0.9)
        //
        // Absent MinPoolCost: effective_cost = 300_000, after_cost = 10_000_000
        assert_eq!(run_rewards(base_pparams(12)), (1_750_000, 8_550_000));

        // MinPoolCost(0): effective_cost = 300_000
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolCost(0))),
            (1_750_000, 8_550_000)
        );

        // MinPoolCost(100_000) < declared cost (300_000): declared cost wins
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolCost(100_000))),
            (1_750_000, 8_550_000)
        );

        // MinPoolCost(300_000) == declared cost (300_000)
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolCost(300_000))),
            (1_750_000, 8_550_000)
        );

        // MinPoolCost(1_300_000) > declared cost (300_000):
        //   after_cost = 10_300_000 - 1_300_000 = 9_000_000
        //   operator = 1_300_000 + floor(9_000_000 * 0.145) = 2_605_000
        //   delegator = floor(9_000_000 * 0.855) = 7_695_000
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolCost(1_300_000))),
            (2_605_000, 7_695_000)
        );

        // MinPoolCost(10_300_000) == poolR and MinPoolCost(20_000_000) > poolR:
        //   operator takes all, delegator gets 0
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolCost(10_300_000))),
            (10_300_000, 0)
        );
        assert_eq!(
            run_rewards(base_pparams(12).with(V::MinPoolCost(20_000_000))),
            (10_300_000, 0)
        );

        // Combined with maxPledgeLeverage = 5/1 and minPoolMargin = 20/100:
        //   poolR = 5_135_000, effective_cost = 1_135_000 -> after_cost = 4_000_000
        //   m = 20/100:
        //     operator = 1_135_000 + floor(4_000_000 * 0.28) = 2_255_000
        //     delegator = floor(4_000_000 * 0.72) = 2_880_000
        assert_eq!(
            run_rewards(
                base_pparams(12)
                    .with(V::MaxPledgeLeverage(Some(RationalNumber {
                        numerator: 5,
                        denominator: 1,
                    })))
                    .with(V::MinPoolMargin(RationalNumber {
                        numerator: 20,
                        denominator: 100,
                    }))
                    .with(V::MinPoolCost(1_135_000))
            ),
            (2_255_000, 2_880_000)
        );

        // Pre-Dijkstra (protocol major 11): minPoolCost does not clamp declared cost
        assert_eq!(
            run_rewards(base_pparams(11).with(V::MinPoolCost(1_300_000))),
            (1_750_000, 8_550_000)
        );
        assert_eq!(
            run_rewards(base_pparams(11).with(V::MinPoolCost(20_000_000))),
            (1_750_000, 8_550_000)
        );
    }

    #[test]
    fn rupd_load_uses_marked_min_pool_cost() {
        use crate::PParamValue as V;

        let high = base_pparams(12).with(V::MinPoolCost(1_300_000));
        let low = base_pparams(12).with(V::MinPoolCost(300_000));

        // Marked high, live low -> pays clamped result (2_605_000, 7_695_000).
        assert_eq!(
            run_rupd_rewards(high.clone(), low.clone()),
            (2_605_000, 7_695_000)
        );

        // Marked low, live high -> pays declared-cost result (1_750_000, 8_550_000).
        assert_eq!(run_rupd_rewards(low, high), (1_750_000, 8_550_000));
    }
}
