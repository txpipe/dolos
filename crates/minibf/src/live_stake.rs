//! The live stake of every pool and of the pools that are not retired, from
//! one scan of every account and pool, cached per epoch for `/network`,
//! `/pools/{pool_id}` and `/pools/extended`.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Mutex, PoisonError},
    time::Duration,
};

use axum::{body::Bytes, http::StatusCode};
use dolos_cardano::{
    model::{AccountState, EpochState, PoolState},
    PoolHash,
};
use dolos_core::{
    cache::Cost, CacheEntry, CacheError, CacheNamespace, CacheStore, Domain, FillError, StateStore,
};

use crate::Facade;

/// The aggregate, rebuilt at most every 30 s.
pub const CACHE: CacheNamespace =
    CacheNamespace::tip_scoped("live-stake", 2, Duration::from_secs(30));

/// What the aggregate's entry costs: more per byte than any other entry, so a
/// full memory tier never makes room from it. It is one entry, every read of
/// these routes needs it, it is in no other tier, and its rebuild scans every
/// account, while the many small entries of other namespaces, such as the
/// token registry's answers, would otherwise outrank it per byte.
const COST: Cost = Cost::MAX;

/// Accounts a fill reads between two checks that its epoch is still active.
const ACCOUNTS_PER_EPOCH_CHECK: u64 = 4096;

/// Held by a fill while it scans, so a boundary, where the previous epoch's
/// refill can still be running, never runs two scans at once. A process
/// serves one store.
static SCAN: Mutex<()> = Mutex::new(());

/// The aggregate of `epoch` is kept under the epoch's number, so the first
/// request of an epoch misses and waits for the fill instead of being given
/// the previous epoch's pots or active pools.
pub(crate) fn cache_key(epoch: u64) -> [u8; 8] {
    epoch.to_be_bytes()
}

pub fn register_cache(cache: &impl CacheStore) -> Result<(), CacheError> {
    cache.register(CACHE)
}

/// One pool's live stake and the registered accounts delegating it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PoolLiveStake {
    pub stake: u64,
    pub delegators: u64,
}

/// What a fill builds.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Aggregate {
    /// The live stake delegated to the pools that are not retired: the
    /// denominator of a pool's `live_size` and `/network`'s `stake.live`.
    active_pools_stake: u64,
    /// The live stake of each pool registered accounts delegate to.
    pools: BTreeMap<PoolHash, PoolLiveStake>,
}

const HEADER_LEN: usize = 8;
const RECORD_LEN: usize = 28 + 8 + 8;

impl Aggregate {
    fn add_account(&mut self, account: &AccountState) {
        if let Some(pool) = live_pool(account) {
            let entry = self.pools.entry(pool).or_default();
            entry.stake += account.live_stake();
            entry.delegators += 1;
        }
    }

    /// Sums the live stake of `active_pools`, once every account is added.
    fn close_over(&mut self, active_pools: &HashSet<PoolHash>) {
        self.active_pools_stake = self
            .pools
            .iter()
            .filter(|(pool, _)| active_pools.contains(*pool))
            .map(|(_, stake)| stake.stake)
            .sum();
    }

    /// The total, then one fixed-width record per pool in hash order,
    /// so a reader finds one pool by bisection without decoding the rest.
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LEN + RECORD_LEN * self.pools.len());

        out.extend_from_slice(&self.active_pools_stake.to_be_bytes());

        for (pool, stake) in &self.pools {
            out.extend_from_slice(pool.as_slice());
            out.extend_from_slice(&stake.stake.to_be_bytes());
            out.extend_from_slice(&stake.delegators.to_be_bytes());
        }

        out
    }
}

fn read_u64(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 8];
    word.copy_from_slice(&bytes[at..at + 8]);
    u64::from_be_bytes(word)
}

/// A cached aggregate, read in place.
#[derive(Debug, Clone)]
pub struct LiveStake {
    bytes: Bytes,
}

impl LiveStake {
    fn decode(bytes: Bytes) -> Result<Self, StatusCode> {
        let records = bytes.len().checked_sub(HEADER_LEN);

        if records.is_none_or(|len| len % RECORD_LEN != 0) {
            tracing::error!(len = bytes.len(), "malformed live-stake entry");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }

        Ok(Self { bytes })
    }

    /// The live stake delegated to pools that are not retired.
    pub fn active_pools_stake(&self) -> u64 {
        read_u64(&self.bytes, 0)
    }

    fn record(&self, index: usize) -> &[u8] {
        let at = HEADER_LEN + index * RECORD_LEN;
        &self.bytes[at..at + RECORD_LEN]
    }

    /// The live stake of `pool`, zero when no registered account delegates
    /// to it.
    pub fn pool(&self, pool: &PoolHash) -> PoolLiveStake {
        let count = (self.bytes.len() - HEADER_LEN) / RECORD_LEN;
        let (mut low, mut high) = (0, count);

        while low < high {
            let mid = low + (high - low) / 2;
            let record = self.record(mid);

            match record[..28].cmp(pool.as_slice()) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => {
                    return PoolLiveStake {
                        stake: read_u64(record, 28),
                        delegators: read_u64(record, 36),
                    }
                }
            }
        }

        PoolLiveStake::default()
    }
}

/// A fill that stopped because a later epoch became active: its aggregate
/// would carry the previous epoch's pots. Its requests start over in the new
/// epoch.
#[derive(Debug)]
struct Superseded {
    epoch: u64,
    active: u64,
}

impl std::fmt::Display for Superseded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { epoch, active } = self;
        write!(
            f,
            "epoch {active} is active, so the live-stake fill of epoch {epoch} stopped"
        )
    }
}

impl std::error::Error for Superseded {}

fn load_active<D: Domain>(domain: &Facade<D>) -> Result<EpochState, StatusCode>
where
    Option<EpochState>: From<D::Entity>,
{
    dolos_cardano::load_epoch::<D>(domain.state()).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// Fails with [`Superseded`] once an epoch after `epoch` is active.
fn ensure_active<D: Domain>(domain: &Facade<D>, epoch: u64) -> Result<(), FillError>
where
    Option<EpochState>: From<D::Entity>,
{
    let active = load_active(domain)
        .map_err(|status| format!("the active epoch read answered {status}"))?
        .number;

    if active > epoch {
        return Err(Superseded { epoch, active }.into());
    }

    Ok(())
}

/// The pool a registered account's live stake counts for.
fn live_pool(account: &AccountState) -> Option<PoolHash> {
    if !account.is_registered() {
        return None;
    }

    account.delegated_pool_live().copied()
}

/// The aggregate as one scan of every account and every pool finds it, and
/// the accounts read. Stops once `epoch` is no longer the active one.
fn scan<D: Domain>(domain: &Facade<D>, epoch: u64) -> Result<(Aggregate, u64), FillError>
where
    Option<EpochState>: From<D::Entity>,
{
    let mut aggregate = Aggregate::default();
    let mut scanned = 0;

    let accounts = domain
        .state()
        .iter_entities_typed::<AccountState>(None)
        .map_err(|error| error.to_string())?;

    for account in accounts {
        if scanned % ACCOUNTS_PER_EPOCH_CHECK == 0 {
            ensure_active(domain, epoch)?;
        }

        let (_, account) = account.map_err(|error| error.to_string())?;
        aggregate.add_account(&account);
        scanned += 1;
    }

    let mut active_pools = HashSet::new();

    for pool in domain
        .state()
        .iter_entities_typed::<PoolState>(None)
        .map_err(|error| error.to_string())?
    {
        let (_, pool) = pool.map_err(|error| error.to_string())?;

        let active = pool
            .snapshot
            .live()
            .is_some_and(|snapshot| !snapshot.is_retired);

        if active {
            active_pools.insert(pool.operator);
        }
    }

    aggregate.close_over(&active_pools);

    ensure_active(domain, epoch)?;

    Ok((aggregate, scanned))
}

/// The aggregate of `epoch` and the accounts its scan read, one scan at a
/// time.
fn compute<D: Domain>(domain: &Facade<D>, epoch: u64) -> Result<(Aggregate, u64), FillError>
where
    Option<EpochState>: From<D::Entity>,
{
    let _scan = SCAN.lock().unwrap_or_else(PoisonError::into_inner);
    ensure_active(domain, epoch)?;
    scan(domain, epoch)
}

/// The encoded aggregate of `epoch`, at [`COST`]. Drops the previous epoch's,
/// which nothing reads once this epoch is active.
fn fill<D: Domain>(domain: &Facade<D>, epoch: u64) -> Result<CacheEntry, FillError>
where
    Option<EpochState>: From<D::Entity>,
{
    let (aggregate, _) = compute(domain, epoch)?;

    if let Some(previous) = epoch.checked_sub(1) {
        if let Err(error) = domain.cache().remove(CACHE.name, &cache_key(previous)) {
            tracing::warn!(%error, "cannot drop the previous epoch's live stake");
        }
    }

    Ok(costed(aggregate.encode()))
}

pub(crate) fn costed(value: Vec<u8>) -> CacheEntry {
    CacheEntry::new(value, COST)
}

/// The active epoch and its live stake. A request whose fill a boundary
/// stopped starts over once, in the new epoch.
pub async fn load<D>(domain: &Facade<D>) -> Result<(EpochState, LiveStake), StatusCode>
where
    Option<EpochState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    let mut started_over = false;

    loop {
        let active = load_active(domain)?;
        let epoch = active.number;

        let fill = {
            let domain = domain.clone();
            move || fill(&domain, epoch)
        };

        match domain
            .cache()
            .get_or_fill(CACHE.name, &cache_key(epoch), fill)
            .await
        {
            Err(error) if !started_over && error.downcast_fill::<Superseded>().is_some() => {
                started_over = true;
            }
            body => {
                let bytes = body.map_err(crate::log_and_500("failed to fill the live stake"))?;
                return Ok((active, LiveStake::decode(bytes)?));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use blockfrost_openapi::models::{pool::Pool, pool_list_extended_inner::PoolListExtendedInner};
    use dolos_cardano::{
        model::{DRepDelegation, EpochValue, PoolDelegation, Stake},
        AccountKey, PoolKey,
    };
    use dolos_core::{FixedNamespace as _, StateWriter as _};
    use dolos_testing::faults::TestFault;
    use pallas::{crypto::hash::Hash, ledger::primitives::StakeCredential};

    use super::*;
    use crate::test_support::{active_epoch, cross_into_next_epoch, write_epoch, TestApp};

    fn account(
        key: u8,
        stake: u64,
        pool: PoolDelegation,
        registered: Option<u64>,
        deregistered: Option<u64>,
    ) -> AccountState {
        AccountState {
            registered_at: registered,
            stake: EpochValue::with_live(
                3,
                Stake {
                    utxo_sum: stake,
                    ..Default::default()
                },
            ),
            pool: EpochValue::with_live(3, pool),
            drep: EpochValue::with_live(3, DRepDelegation::NotDelegated),
            vote_delegated_at: None,
            deregistered_at: deregistered,
            credential: StakeCredential::AddrKeyhash(Hash::from([key; 28])),
            retired_pool: None,
        }
    }

    #[test]
    fn only_registered_accounts_count_for_a_pool() {
        let pool = Hash::from([1u8; 28]);

        let registered = account(1, 10, PoolDelegation::Pool(pool), Some(1), None);
        let never = account(2, 20, PoolDelegation::Pool(pool), None, None);
        let deregistered = account(3, 30, PoolDelegation::Pool(pool), Some(1), Some(2));
        let undelegated = account(4, 40, PoolDelegation::NotDelegated, Some(1), None);

        assert_eq!(live_pool(&registered), Some(pool));
        assert_eq!(live_pool(&never), None);
        assert_eq!(live_pool(&deregistered), None);
        assert_eq!(live_pool(&undelegated), None);
    }

    fn aggregate(accounts: &[AccountState], active_pools: &[PoolHash]) -> Aggregate {
        let mut aggregate = Aggregate::default();
        accounts.iter().for_each(|a| aggregate.add_account(a));
        aggregate.close_over(&active_pools.iter().copied().collect());
        aggregate
    }

    #[test]
    fn a_pool_counts_only_registered_accounts_delegating_to_it() {
        let target = Hash::from([1u8; 28]);
        let other = Hash::from([2u8; 28]);
        let retired = Hash::from([3u8; 28]);

        let mut retired_delegator = account(4, 30, PoolDelegation::Pool(retired), Some(1), None);
        retired_delegator.retired_pool = Some(retired);

        let accounts = [
            account(2, 10, PoolDelegation::Pool(target), Some(1), None),
            account(3, 20, PoolDelegation::Pool(other), Some(1), None),
            retired_delegator,
            account(5, 40, PoolDelegation::NotDelegated, Some(1), None),
            account(6, 50, PoolDelegation::Pool(target), Some(1), Some(2)),
        ];

        let aggregate = aggregate(&accounts, &[target, other]);

        let pool = aggregate.pools[&target];
        assert_eq!(pool.stake, 10);
        assert_eq!(pool.delegators, 1);
        assert_eq!(aggregate.active_pools_stake, 30);
    }

    /// The total `/network` reports as `stake.live` leaves out an account
    /// delegating to no pool and one delegating to a retired pool.
    #[test]
    fn the_delegated_total_counts_only_active_pools() {
        let active = Hash::from([1u8; 28]);
        let retired = Hash::from([2u8; 28]);

        let mut to_retired = account(3, 20, PoolDelegation::Pool(retired), Some(1), None);
        to_retired.retired_pool = Some(retired);

        let accounts = [
            account(2, 10, PoolDelegation::Pool(active), Some(1), None),
            to_retired,
            account(4, 40, PoolDelegation::NotDelegated, Some(1), None),
            account(5, 80, PoolDelegation::NotDelegated, None, None),
        ];

        let aggregate = aggregate(&accounts, &[active]);
        assert_eq!(aggregate.active_pools_stake, 10);

        let read = LiveStake::decode(Bytes::from(aggregate.encode())).unwrap();
        assert_eq!(read.active_pools_stake(), 10);
    }

    #[test]
    fn an_undelegated_account_counts_for_no_pool() {
        let target = Hash::from([1u8; 28]);

        for registered in [None, Some(1)] {
            let mut undelegated = account(2, 42, PoolDelegation::NotDelegated, registered, None);
            undelegated.retired_pool = Some(target);

            let aggregate = aggregate(&[undelegated], &[]);

            assert!(aggregate.pools.is_empty());
            assert_eq!(aggregate.active_pools_stake, 0);
        }
    }

    #[test]
    fn an_encoded_aggregate_reads_back_every_pool() {
        let pools: BTreeMap<_, _> = (0u8..50)
            .map(|n| {
                let stake = PoolLiveStake {
                    stake: u64::from(n) * 1_000 + 7,
                    delegators: u64::from(n) + 1,
                };
                (Hash::from([n.wrapping_mul(37); 28]), stake)
            })
            .collect();

        let aggregate = Aggregate {
            active_pools_stake: u64::MAX - 1,
            pools: pools.clone(),
        };

        let read = LiveStake::decode(Bytes::from(aggregate.encode())).unwrap();

        assert_eq!(read.active_pools_stake(), u64::MAX - 1);

        for (pool, stake) in &pools {
            assert_eq!(read.pool(pool), *stake);
        }

        assert_eq!(read.pool(&Hash::from([0xfe; 28])), PoolLiveStake::default());
    }

    #[test]
    fn an_empty_aggregate_has_no_pool() {
        let read = LiveStake::decode(Bytes::from(Aggregate::default().encode())).unwrap();
        assert_eq!(read.pool(&Hash::from([1; 28])), PoolLiveStake::default());
    }

    #[test]
    fn a_malformed_entry_is_refused() {
        for len in [
            0,
            HEADER_LEN - 1,
            HEADER_LEN + 1,
            HEADER_LEN + RECORD_LEN - 1,
        ] {
            assert!(LiveStake::decode(Bytes::from(vec![0; len])).is_err());
        }
    }

    /// The aggregate a fill builds equals the one each account and pool,
    /// read one by one, adds up to.
    #[test]
    fn the_fill_adds_up_every_account_and_pool() {
        let app = mixed_app();
        let facade = app.facade();
        let epoch = active_epoch(&app).number;

        let (aggregate, scanned) = compute(&facade, epoch).unwrap();

        let accounts: Vec<_> = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .collect();
        let active: HashSet<_> = facade
            .state()
            .iter_entities_typed::<PoolState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .filter(|pool| pool.snapshot.live().is_some_and(|s| !s.is_retired))
            .map(|pool| pool.operator)
            .collect();

        assert_eq!(scanned, accounts.len() as u64);
        assert!(aggregate.pools.len() > 1, "too few delegated pools");

        for (pool, stake) in &aggregate.pools {
            let delegating: Vec<_> = accounts
                .iter()
                .filter(|account| live_pool(account) == Some(*pool))
                .collect();
            assert_eq!(stake.delegators, delegating.len() as u64);
            assert_eq!(
                stake.stake,
                delegating.iter().map(|a| a.live_stake()).sum::<u64>()
            );
        }

        let denominator: u64 = accounts
            .iter()
            .filter(|account| live_pool(account).is_some_and(|pool| active.contains(&pool)))
            .map(AccountState::live_stake)
            .sum();
        assert_eq!(aggregate.active_pools_stake, denominator);
    }

    #[tokio::test]
    async fn a_fill_for_an_epoch_no_longer_active_reads_no_account() {
        let app = TestApp::new();
        let facade = app.facade();

        let previous = active_epoch(&app);
        let next = cross_into_next_epoch(&app);
        let scans = account_scans(&app);

        let error = fill(&facade, previous.number).unwrap_err();
        let superseded = error.downcast_ref::<Superseded>().expect("superseded");
        assert_eq!(superseded.epoch, previous.number);
        assert_eq!(superseded.active, next.number);
        assert_eq!(account_scans(&app), scans);
    }

    fn account_scans(app: &TestApp) -> usize {
        app.facade().inner.entity_scans_of(AccountState::NS)
    }

    /// Delegates `account` to `pool` from the live snapshot on.
    fn delegate(account: &mut AccountState, pool: PoolHash) {
        let epoch = account.pool.epoch().expect("delegation epoch");
        account.pool = EpochValue::with_live(epoch, PoolDelegation::Pool(pool));
    }

    /// Pools 0x01 and 0x02 retire, with a delegator each; 0x03 keeps its
    /// own; and one of the vector pool's delegators deregisters.
    fn mixed_app() -> TestApp {
        let app = crate::test_support::replicated_app();
        let facade = app.facade();
        let vector = crate::routes::pools::testing::vector_pool(&app);
        let (retired, other_retired, active) = (
            Hash::from([1u8; 28]),
            Hash::from([2u8; 28]),
            Hash::from([3u8; 28]),
        );

        let mut delegators = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap())
            .filter(|(_, account)| live_pool(account) == Some(vector));

        let mut take = || delegators.next().expect("too few delegators");
        let mut to_retired = take();
        let mut to_other_retired = take();
        let mut to_active = take();
        let mut deregistered = take();

        delegate(&mut to_retired.1, retired);
        delegate(&mut to_other_retired.1, other_retired);
        delegate(&mut to_active.1, active);
        deregistered.1.deregistered_at = deregistered.1.registered_at.map(|slot| slot + 1);
        assert!(!deregistered.1.is_registered());

        let mut pools: Vec<_> = [retired, other_retired]
            .iter()
            .map(|operator| {
                let mut pool = facade
                    .read_cardano_entity::<PoolState>(&PoolKey(*operator))
                    .unwrap()
                    .expect("pool state");
                let epoch = pool.snapshot.epoch().expect("pool epoch");
                let mut live = pool.snapshot.live().expect("live snapshot").clone();
                live.is_retired = true;
                pool.snapshot = EpochValue::with_live(epoch, live);
                pool
            })
            .collect();

        let writer = facade.state().start_writer().expect("state writer");
        for (key, account) in [to_retired, to_other_retired, to_active, deregistered] {
            writer.write_entity_typed(&key, &account).unwrap();
        }
        for pool in pools.drain(..) {
            writer
                .write_entity_typed(&PoolKey(pool.operator), &pool)
                .unwrap();
        }
        writer.commit().unwrap();

        app
    }

    /// Each pool's live stake and delegators, and the stake of the pools that
    /// are not retired, as the routes computed them on every request before.
    fn scanned(app: &TestApp) -> (BTreeMap<PoolHash, PoolLiveStake>, u64, Vec<PoolState>) {
        let facade = app.facade();
        let accounts: Vec<_> = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .collect();
        let pools: Vec<_> = facade
            .state()
            .iter_entities_typed::<PoolState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .collect();

        let mut live = BTreeMap::new();
        let mut denominator = 0;

        for pool in &pools {
            let delegating: Vec<_> = accounts
                .iter()
                .filter(|a| a.is_registered() && a.delegated_pool_live() == Some(&pool.operator))
                .collect();
            let stake = PoolLiveStake {
                stake: delegating.iter().map(|a| a.live_stake()).sum(),
                delegators: delegating.len() as u64,
            };

            if pool.snapshot.live().is_some_and(|s| !s.is_retired) {
                denominator += stake.stake;
            }

            live.insert(pool.operator, stake);
        }

        (live, denominator, pools)
    }

    /// `value` as a client reads it back from JSON, which may round it
    /// differently from the computation.
    fn via_json(value: f64) -> f64 {
        serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap()
    }

    fn saturation(app: &TestApp, stake: u64) -> f64 {
        let facade = app.facade();
        let k = facade
            .get_current_effective_pparams()
            .unwrap()
            .ensure_k()
            .unwrap();
        let circulating = active_epoch(app).initial_pots.circulating();
        via_json(stake as f64 * k as f64 / circulating as f64)
    }

    async fn get<T: serde::de::DeserializeOwned>(app: &TestApp, path: &str) -> T {
        let (status, bytes) = app.get_bytes(path).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{path}: {}",
            String::from_utf8_lossy(&bytes)
        );
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn the_pool_routes_answer_as_a_scan_of_every_account() {
        let app = mixed_app();
        let (live, denominator, pools) = scanned(&app);

        let retired = live[&Hash::from([1u8; 28])];
        assert_eq!(retired.delegators, 1, "the retired pool keeps a delegator");
        assert!(pools.len() > 4 && denominator > 0);

        for pool in &pools {
            let expected = live[&pool.operator];
            let id = crate::mapping::bech32_pool(pool.operator).unwrap();
            let served: Pool = get(&app, &format!("/pools/{id}")).await;

            assert_eq!(served.live_stake, expected.stake.to_string(), "{id}");
            assert_eq!(served.live_delegators, expected.delegators as f64, "{id}");
            assert_eq!(
                served.live_size,
                via_json(expected.stake as f64 / denominator as f64),
                "{id}"
            );
            assert_eq!(served.live_saturation, saturation(&app, expected.stake));
        }

        let listed: Vec<PoolListExtendedInner> = get(&app, "/pools/extended?count=100").await;
        assert_eq!(
            listed.len(),
            pools.len() - 2,
            "the retired pools are left out"
        );

        for row in listed {
            let operator = crate::routes::pools::parse_pool_id_bounded(&row.pool_id)
                .unwrap()
                .unwrap();
            let expected = live[&operator];

            assert_eq!(row.live_stake, expected.stake.to_string());
            assert_eq!(row.live_saturation, saturation(&app, expected.stake));
        }
    }

    /// At a supply past 2^53 the saturation is what PostgreSQL answers for
    /// Blockfrost's expression at this stake, supply and pool count, on both
    /// routes. A division in `f64` gives `0.00792411748206413`.
    #[tokio::test]
    async fn the_saturation_at_a_real_supply_is_the_one_blockfrost_answers() {
        const SUPPLY: u64 = 37_732_711_702_378_086;
        const STAKE: u64 = 1_993_322_936_310;
        const SATURATION: f64 = 0.007924117482064131;

        let app = TestApp::new();
        let facade = app.facade();
        let operator = crate::routes::pools::testing::vector_pool(&app);

        let k = facade
            .get_current_effective_pparams()
            .unwrap()
            .ensure_k()
            .unwrap();
        assert_eq!(k, 150);
        assert_ne!(STAKE as f64 * k as f64 / SUPPLY as f64, SATURATION);

        let mut epoch = active_epoch(&app);
        let moved = SUPPLY - epoch.initial_pots.circulating();
        epoch.initial_pots.reserves -= moved;
        epoch.initial_pots.utxos += moved;
        assert_eq!(epoch.initial_pots.circulating(), SUPPLY);
        write_epoch(&app, &epoch);

        let (live, _, _) = scanned(&app);
        let added = account(
            0xee,
            STAKE - live[&operator].stake,
            PoolDelegation::Pool(operator),
            Some(1),
            None,
        );

        let writer = facade.state().start_writer().expect("state writer");
        writer
            .write_entity_typed(&AccountKey::from(&added.credential), &added)
            .unwrap();
        writer.commit().unwrap();

        let id = crate::mapping::bech32_pool(operator).unwrap();
        let served: Pool = get(&app, &format!("/pools/{id}")).await;
        assert_eq!(served.live_stake, STAKE.to_string());
        assert_eq!(served.live_saturation, SATURATION);

        let listed: Vec<PoolListExtendedInner> = get(&app, "/pools/extended?count=100").await;
        let row = listed
            .into_iter()
            .find(|row| row.pool_id == id)
            .expect("the vector pool is listed");
        assert_eq!(row.live_stake, STAKE.to_string());
        assert_eq!(row.live_saturation, SATURATION);
    }

    /// `live_pledge` is still read from the owners' accounts, beside the
    /// cached live stake: an owner delegating to its own pool counts in both.
    #[tokio::test]
    async fn a_pool_body_reports_its_owners_live_pledge() {
        let app = TestApp::new();
        let facade = app.facade();
        let operator = crate::routes::pools::testing::vector_pool(&app);

        let pool = facade
            .read_cardano_entity::<PoolState>(&PoolKey(operator))
            .unwrap()
            .expect("pool state");
        let owner = *pool
            .snapshot
            .live()
            .expect("live snapshot")
            .params
            .pool_owners
            .first()
            .expect("a pool owner");

        let mut owned = account(0, 7_000_000, PoolDelegation::Pool(operator), Some(1), None);
        owned.credential = StakeCredential::AddrKeyhash(owner);

        let writer = facade.state().start_writer().expect("state writer");
        writer
            .write_entity_typed(&AccountKey::from(&owned.credential), &owned)
            .unwrap();
        writer.commit().unwrap();

        let (live, _, _) = scanned(&app);
        let id = crate::mapping::bech32_pool(operator).unwrap();
        let served: Pool = get(&app, &format!("/pools/{id}")).await;

        assert_eq!(served.live_pledge, owned.live_stake().to_string());
        assert!(owned.live_stake() > 0);
        assert_eq!(served.live_stake, live[&operator].stake.to_string());
        assert!(live[&operator].stake >= owned.live_stake());
    }

    #[tokio::test]
    async fn a_pool_body_never_mixes_two_epochs() {
        let app = TestApp::new();
        let id = app.vectors().pool_id.clone();
        let path = format!("/pools/{id}");

        let before: Pool = get(&app, &path).await;
        let stake: u64 = before.live_stake.parse().unwrap();
        assert!(stake > 0);
        assert_eq!(before.live_saturation, saturation(&app, stake));

        // the aggregate is fresh; the new epoch's circulating supply is
        // larger, and the copied accounts double the pool's stake
        let earlier = active_epoch(&app);
        let next = cross_into_next_epoch(&app);
        crate::test_support::replicate_accounts_and_pools(&app.facade().inner, 1);
        let after: Pool = get(&app, &path).await;
        assert_eq!(after.live_stake, (2 * stake).to_string());
        assert_eq!(after.live_saturation, saturation(&app, 2 * stake));
        assert!(app
            .facade()
            .cache()
            .get(CACHE.name, &cache_key(next.number))
            .is_some());

        write_epoch(&app, &earlier);
        let rolled_back: Pool = get(&app, &path).await;
        assert_eq!(rolled_back.live_stake, (2 * stake).to_string());
        assert_eq!(rolled_back.live_saturation, saturation(&app, 2 * stake));
    }

    #[tokio::test]
    async fn concurrent_cold_requests_to_the_three_routes_run_one_account_scan() {
        let slow = TestFault::SlowStateScans(Duration::from_millis(200));
        let app = Arc::new(TestApp::new_with_fault(Some(slow)));
        let id = app.vectors().pool_id.clone();
        let paths = [
            "/network".to_string(),
            format!("/pools/{id}"),
            "/pools/extended?count=100".to_string(),
        ];

        let run = |app: Arc<TestApp>| {
            let requests: Vec<_> = paths
                .iter()
                .cycle()
                .take(paths.len() * 6)
                .map(|path| {
                    let (app, path) = (app.clone(), path.clone());
                    tokio::spawn(async move { (app.get_bytes(&path).await.0, path) })
                })
                .collect();

            async move {
                for request in requests {
                    let (status, path) = request.await.unwrap();
                    assert_eq!(status, StatusCode::OK, "{path}");
                }
            }
        };

        let scans = account_scans(&app);

        run(app.clone()).await;
        assert_eq!(account_scans(&app) - scans, 1, "cold");

        run(app.clone()).await;
        assert_eq!(account_scans(&app) - scans, 1, "warm");
    }

    #[tokio::test]
    async fn the_aggregate_is_kept_under_the_active_epoch() {
        let app = TestApp::new();
        let facade = app.facade();

        let (active, read) = load(&facade).await.unwrap();
        let kept = facade
            .cache()
            .get(CACHE.name, &cache_key(active.number))
            .expect("the aggregate is cached");

        assert_eq!(kept.as_ref(), read.bytes.as_ref());
    }

    /// A memory tier full of token registry answers keeps the aggregate: it
    /// makes room from the answers instead.
    #[test]
    fn registry_answers_do_not_evict_the_aggregate() {
        use dolos_core::{config::CacheConfig, QueryLimiter, TieredCache};

        use crate::token_registry::{self, TOKEN_REGISTRY};

        let config = CacheConfig {
            memory_mb: 1,
            ..Default::default()
        };
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register_cache(&cache).unwrap();
        token_registry::register(&cache).unwrap();

        // about mainnet's size: 3,000 pools
        let key = cache_key(500);
        let aggregate = vec![0; HEADER_LEN + 3_000 * RECORD_LEN];
        cache.replace(CACHE.name, &key, costed(aggregate)).unwrap();

        // unregistered units, twice the budget
        let unit = |i: usize| format!("{i:056x}");
        let answers = 2 * config.memory_bytes() as usize / (unit(0).len() + 4);

        for i in 0..answers {
            let answer = token_registry::costed(&unit(i), b"null".to_vec());
            cache
                .replace(TOKEN_REGISTRY.name, unit(i).as_bytes(), answer)
                .unwrap();
        }

        assert!(
            cache.get(TOKEN_REGISTRY.name, unit(0).as_bytes()).is_none(),
            "the tier made room from the answers"
        );
        assert!(cache
            .get(TOKEN_REGISTRY.name, unit(answers - 1).as_bytes())
            .is_some());
        assert!(cache.get(CACHE.name, &key).is_some());
    }
}
