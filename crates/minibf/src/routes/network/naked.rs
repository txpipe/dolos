use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use blockfrost_openapi::models::network::Network;
use dolos_cardano::model::EpochState;
use dolos_core::Domain;

use crate::error::Error;
use crate::{
    live_stake,
    mapping::{network::NetworkModelBuilder, IntoModel},
    Facade,
};

/// The body for the active epoch: `stake.live` from the cached live stake,
/// `stake.active` the epoch's own active stake, and `supply.circulating` from
/// the epoch state read after the stake, at the tip.
async fn network<D>(domain: &Facade<D>) -> Result<Network, StatusCode>
where
    Option<EpochState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    let (active, stake) = live_stake::load(domain).await?;
    let current = dolos_cardano::load_epoch::<D>(domain.state())
        .map_err(crate::log_and_500("failed to read the active epoch"))?;
    let genesis = domain.genesis();

    NetworkModelBuilder {
        genesis: &genesis,
        active,
        current,
        live_stake: stake.active_pools_stake(),
    }
    .into_model()
}

pub async fn naked<D>(State(domain): State<Facade<D>>) -> Result<Response, Error>
where
    Option<EpochState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    let body = serde_json::to_vec(&network(&domain).await?)
        .map_err(crate::log_and_500("failed to encode the /network body"))?;

    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use std::collections::HashSet;

    use blockfrost_openapi::models::epoch_content::EpochContent;
    use dolos_cardano::{
        model::{AccountState, EpochValue, PoolDelegation, PoolState},
        AccountKey, PoolKey,
    };
    use dolos_core::{
        CacheNamespace, CacheStore as _, FixedNamespace as _, StateStore as _, StateWriter as _,
    };
    use pallas::{crypto::hash::Hash, ledger::primitives::StakeCredential};

    use super::*;
    use crate::live_stake::{cache_key, CACHE};
    use crate::routes::network::testing::*;
    use crate::test_support::{
        active_epoch, cross_into_next_epoch, internal_error_body, replicate_accounts_and_pools,
        write_epoch, TestApp, TestFault,
    };

    /// The live stake of the registered accounts delegating to a pool that
    /// is not retired, as a scan of every account and pool finds it.
    fn delegated_live_stake(app: &TestApp) -> u64 {
        let facade = app.facade();
        let active: HashSet<_> = facade
            .state()
            .iter_entities_typed::<PoolState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .filter(|pool| pool.snapshot.live().is_some_and(|s| !s.is_retired))
            .map(|pool| pool.operator)
            .collect();

        facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .filter(|account| account.is_registered())
            .filter(|account| {
                account
                    .delegated_pool_live()
                    .is_some_and(|p| active.contains(p))
            })
            .map(|account| account.live_stake())
            .sum()
    }

    /// The body as a scan of every account and pool at this moment finds it,
    /// with the active epoch's stored active stake.
    fn scanned_body(app: &TestApp) -> Vec<u8> {
        let facade = app.facade();

        let network = NetworkModelBuilder {
            genesis: &facade.genesis(),
            active: active_epoch(app),
            current: active_epoch(app),
            live_stake: delegated_live_stake(app),
        }
        .into_model()
        .unwrap();

        serde_json::to_vec(&network).unwrap()
    }

    fn account_scans(app: &TestApp) -> usize {
        app.facade().inner.entity_scans_of(AccountState::NS)
    }

    #[tokio::test]
    async fn network_happy_path() {
        let app = TestApp::new();
        let _: Network = get_ok(&app, "/network").await;
    }

    #[tokio::test]
    async fn network_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        let body = app
            .get_error_body("/network", StatusCode::INTERNAL_SERVER_ERROR)
            .await;

        assert_eq!(body, internal_error_body());
    }

    async fn network_body(app: &TestApp) -> Vec<u8> {
        let (status, bytes) = app.get_bytes("/network").await;
        assert_eq!(status, StatusCode::OK);
        bytes
    }

    #[tokio::test]
    async fn network_body_is_the_scanned_body_as_json() {
        let app = crate::test_support::replicated_app();

        let (status, headers, body) = app.get_with_headers("/network").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "application/json; charset=utf-8"
        );
        assert_eq!(body, scanned_body(&app));
    }

    fn stake(body: &[u8]) -> (String, String) {
        let network: Network = serde_json::from_slice(body).unwrap();
        (network.stake.live, network.stake.active)
    }

    #[tokio::test]
    async fn stake_active_is_what_epochs_latest_reports() {
        let app = TestApp::new();
        let mut epoch = active_epoch(&app);
        epoch.active_stake = Some(1_828_951_198_474_548);
        write_epoch(&app, &epoch);

        let latest: EpochContent = get_ok(&app, "/epochs/latest").await;
        let (_, active) = stake(&network_body(&app).await);

        assert_eq!(Some(active), latest.active_stake);
    }

    /// An account delegating to no pool, and one delegating to a retired
    /// pool, count toward neither total.
    #[tokio::test]
    async fn undelegated_and_retired_pool_stake_count_toward_neither_total() {
        let app = crate::test_support::replicated_app();
        let facade = app.facade();
        let live = delegated_live_stake(&app);
        assert!(live > 0, "the fixture delegates some stake");

        let template = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .find(|account| account.is_registered() && account.live_stake() > 0)
            .expect("a registered account with stake");
        let pool = facade
            .state()
            .iter_entities_typed::<PoolState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .next()
            .expect("a pool");

        let mut retired = pool.clone();
        retired.operator = Hash::from([0xee; 28]);
        let epoch = retired.snapshot.epoch().expect("pool epoch");
        let mut snapshot = retired.snapshot.live().expect("live snapshot").clone();
        snapshot.is_retired = true;
        retired.snapshot = EpochValue::with_live(epoch, snapshot);

        let with = |key: u8, delegation: PoolDelegation| {
            let mut account = template.clone();
            account.credential = StakeCredential::AddrKeyhash(Hash::from([key; 28]));
            let epoch = account.pool.epoch().expect("delegation epoch");
            account.pool = EpochValue::with_live(epoch, delegation);
            account
        };
        let undelegated = with(0xe0, PoolDelegation::NotDelegated);
        let to_retired = with(0xe1, PoolDelegation::Pool(retired.operator));

        let writer = facade.state().start_writer().unwrap();
        writer
            .write_entity_typed(&PoolKey(retired.operator), &retired)
            .unwrap();
        for account in [&undelegated, &to_retired] {
            writer
                .write_entity_typed(&AccountKey::from(&account.credential), account)
                .unwrap();
        }
        writer.commit().unwrap();

        assert_eq!(delegated_live_stake(&app), live);

        let body = network_body(&app).await;
        let (served_live, served_active) = stake(&body);
        assert_eq!(served_live, live.to_string());
        assert_eq!(
            served_active,
            active_epoch(&app)
                .active_stake
                .unwrap_or_default()
                .to_string()
        );
        assert_eq!(body, scanned_body(&app));
    }

    #[tokio::test]
    async fn network_is_served_fresh_then_stale_while_it_refills() {
        let app = TestApp::new();
        let facade = app.facade();

        let first = network_body(&app).await;
        replicate_accounts_and_pools(&facade.inner, 1);
        let changed = scanned_body(&app);
        assert_ne!(
            first, changed,
            "the replicated accounts must change the body"
        );

        assert_eq!(network_body(&app).await, first);

        // same format version, so the entry is kept and is now stale
        let stale = CacheNamespace::tip_scoped(CACHE.name, CACHE.version, Duration::ZERO);
        facade.cache().register(stale).unwrap();

        assert_eq!(network_body(&app).await, first);

        tokio::time::timeout(Duration::from_secs(5), async {
            while network_body(&app).await != changed {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refill never replaced the stale body");
    }

    fn treasury(body: &[u8]) -> String {
        let network: Network = serde_json::from_slice(body).unwrap();
        network.supply.treasury
    }

    fn live_stake_entries(app: &TestApp) -> u64 {
        let stats = app.facade().cache().stats().unwrap();
        let ns = stats.namespaces.iter().find(|ns| ns.name == CACHE.name);
        ns.expect("the namespace is registered").memory.entries
    }

    #[tokio::test]
    async fn the_first_request_of_an_epoch_gets_its_pots_whatever_the_entry_age() {
        let app = TestApp::new();
        let facade = app.facade();

        let before = network_body(&app).await;

        // the entry is fresh, well within its ttl, and the stake moves with
        // the boundary
        let next = cross_into_next_epoch(&app);
        replicate_accounts_and_pools(&facade.inner, 1);
        assert_ne!(treasury(&before), next.initial_pots.treasury.to_string());

        let after = network_body(&app).await;
        assert_eq!(treasury(&after), next.initial_pots.treasury.to_string());
        assert_eq!(after, scanned_body(&app));

        // the entry is stale at once; no request reads it, so nothing refills it
        let stale = CacheNamespace::tip_scoped(CACHE.name, CACHE.version, Duration::ZERO);
        facade.cache().register(stale).unwrap();
        assert_eq!(live_stake_entries(&app), 1, "the stale entry is kept");
        assert_eq!(
            facade.cache().get(CACHE.name, &cache_key(next.number)),
            None
        );

        let next = cross_into_next_epoch(&app);
        let after = network_body(&app).await;
        assert_eq!(treasury(&after), next.initial_pots.treasury.to_string());
        assert_eq!(after, scanned_body(&app));
        assert_eq!(
            live_stake_entries(&app),
            1,
            "the previous epoch's entry is dropped"
        );
    }

    #[tokio::test]
    async fn a_rollback_across_a_boundary_serves_the_earlier_epoch() {
        let app = TestApp::new();

        let before = active_epoch(&app);
        let earlier = network_body(&app).await;

        let next = cross_into_next_epoch(&app);
        assert_eq!(
            treasury(&network_body(&app).await),
            next.initial_pots.treasury.to_string()
        );

        // the rollback restores the earlier epoch's state, as undo writes it
        write_epoch(&app, &before);

        let after = network_body(&app).await;
        assert_eq!(after, earlier);
        assert_eq!(after, scanned_body(&app));
    }

    #[tokio::test]
    async fn a_boundary_during_a_fill_runs_one_scan_at_a_time_and_serves_the_new_epoch() {
        const SLOW_SCAN: Duration = Duration::from_millis(1000);

        let app = Arc::new(TestApp::new_with_fault(Some(TestFault::SlowStateScans(
            SLOW_SCAN,
        ))));
        let scans = account_scans(&app);

        // a cold request of epoch E starts its scan
        let first = {
            let app = app.clone();
            tokio::spawn(async move { network_body(&app).await })
        };

        tokio::time::timeout(Duration::from_secs(10), async {
            while account_scans(&app) == scans {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the first fill never started its scan");

        let next = cross_into_next_epoch(&app);

        let requests: Vec<_> = (0..16)
            .map(|_| {
                let app = app.clone();
                tokio::spawn(async move { network_body(&app).await })
            })
            .collect();

        // the fill of E+1 waits for the scan of E instead of running beside it
        tokio::time::sleep(SLOW_SCAN / 10).await;
        assert_eq!(account_scans(&app) - scans, 1);

        let expected = next.initial_pots.treasury.to_string();
        assert_eq!(treasury(&first.await.unwrap()), expected);

        for request in requests {
            assert_eq!(treasury(&request.await.unwrap()), expected);
        }

        // the scan of E, stopped at the boundary, and the one of E+1
        assert_eq!(account_scans(&app) - scans, 2);
        assert_eq!(live_stake_entries(&app), 1);
    }

    #[tokio::test]
    async fn requests_after_a_boundary_share_one_fill() {
        let slow = TestFault::SlowStateScans(Duration::from_millis(200));
        let app = Arc::new(TestApp::new_with_fault(Some(slow)));

        let before = network_body(&app).await;
        let next = cross_into_next_epoch(&app);
        let scans = account_scans(&app);

        let requests: Vec<_> = (0..16)
            .map(|_| {
                let app = app.clone();
                tokio::spawn(async move { network_body(&app).await })
            })
            .collect();

        for request in requests {
            let body = request.await.unwrap();
            assert_ne!(body, before);
            assert_eq!(treasury(&body), next.initial_pots.treasury.to_string());
        }

        assert_eq!(account_scans(&app) - scans, 1);
    }

    /// The lovelace in the UTxO set, by a scan of it.
    fn scanned_utxos(app: &TestApp) -> u64 {
        use pallas::ledger::traverse::{Era, MultiEraOutput};

        app.facade()
            .state()
            .iter_utxos()
            .unwrap()
            .map(|entry| {
                let (_, value) = entry.unwrap();
                let era = Era::try_from(value.era()).unwrap();
                MultiEraOutput::decode(era, value.cbor())
                    .unwrap()
                    .value()
                    .coin()
            })
            .sum()
    }

    /// Every account's withdrawable reward balance, by a scan of them.
    fn scanned_rewards(app: &TestApp) -> u64 {
        app.facade()
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .filter_map(|account| account.stake.live().map(|stake| stake.withdrawable()))
            .sum()
    }

    fn scanned_supply(app: &TestApp) -> u64 {
        scanned_utxos(app) + scanned_rewards(app)
    }

    fn supply(network: &Network) -> (u64, u64) {
        (
            network.supply.circulating.parse().unwrap(),
            network.supply.total.parse().unwrap(),
        )
    }

    /// Credits `amount` to every registered account's reward balance, and
    /// rebases the epoch's pots so that they hold what the UTxO set and the
    /// reward balances hold. The synthetic genesis pots leave out the seed
    /// UTxOs, and its withdrawals would otherwise draw on empty balances.
    fn fund_rewards_and_rebase_pots(app: &TestApp, amount: u64) {
        let facade = app.facade();
        let writer = facade.state().start_writer().unwrap();

        let accounts: Vec<_> = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .filter(|account| account.is_registered())
            .collect();
        assert!(!accounts.is_empty(), "the first block registers accounts");

        for mut account in accounts {
            account.stake.unwrap_live_mut().rewards_sum += amount;
            writer
                .write_entity_typed(&AccountKey::from(&account.credential), &account)
                .unwrap();
        }
        writer.commit().unwrap();

        let mut epoch = active_epoch(app);
        let rolling = epoch.rolling.live().cloned().unwrap_or_default();
        epoch.initial_pots.utxos =
            scanned_utxos(app) + rolling.consumed_utxos - rolling.produced_utxos;
        epoch.initial_pots.rewards = scanned_rewards(app) + rolling.withdrawals;
        write_epoch(app, &epoch);
    }

    /// Over blocks that pay fees, take stake and DRep deposits and withdraw
    /// rewards, each tx spending a seed of `seed_amount` into an output of
    /// `lovelace`, `circulating` follows the UTxO set and the reward balances
    /// block by block and back through a rollback, and `total` holds still.
    async fn circulating_follows_the_tip(seed_amount: u64, lovelace: u64) {
        use dolos_core::{config::MinibfConfig, sync::SyncExt as _, ChainPoint};
        use dolos_testing::{
            synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
            toy_domain::ToyDomain,
        };
        use pallas::ledger::traverse::MultiEraBlock;

        let genesis = Arc::new(dolos_cardano::include::preview::load());
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            slot: PREVIEW_EPOCH_2_START,
            seed_amount,
            lovelace,
            ..Default::default()
        };
        let (blocks, vectors, chain_config) = build_synthetic_blocks(cfg);
        let domain = ToyDomain::new_with_genesis_and_config(genesis, chain_config, None, None);
        let minibf = MinibfConfig::new("[::]:0".parse().unwrap());
        let app = TestApp::from_domain(domain, Some(vectors), None, minibf);
        let facade = app.facade();

        let points: Vec<_> = blocks
            .iter()
            .map(|raw| {
                let block = MultiEraBlock::decode(raw).unwrap();
                ChainPoint::Specific(block.slot(), block.hash())
            })
            .collect();

        facade.inner.roll_forward(blocks[0].clone()).unwrap();
        fund_rewards_and_rebase_pots(&app, 100_000_000);

        let (circulating, total) = supply(&get_ok(&app, "/network").await);
        assert_eq!(circulating, scanned_supply(&app));

        let mut seen = vec![circulating];
        for raw in &blocks[1..] {
            facade.inner.roll_forward(raw.clone()).unwrap();

            let network: Network = get_ok(&app, "/network").await;
            assert_eq!(supply(&network), (scanned_supply(&app), total));
            seen.push(scanned_supply(&app));
        }

        let rolling = active_epoch(&app).rolling.live().cloned().unwrap();
        assert!(rolling.gathered_fees > 0, "the blocks pay fees");
        assert!(rolling.withdrawals > 0, "the blocks withdraw rewards");
        assert!(rolling.new_accounts > 0, "the blocks take stake deposits");
        assert!(rolling.drep_deposits > 0, "the blocks take DRep deposits");
        assert_ne!(
            rolling.produced_utxos, rolling.consumed_utxos,
            "the blocks move the UTxO set"
        );
        assert_ne!(seen.first(), seen.last(), "the blocks move the supply");

        facade.inner.rollback(&points[2]).unwrap();

        let network: Network = get_ok(&app, "/network").await;
        assert_eq!(supply(&network), (scanned_supply(&app), total));
        assert_eq!(scanned_supply(&app), seen[2]);
    }

    /// Each tx's output is less than its input, as when it pays a fee and
    /// deposits: the blocks take lovelace out of the UTxO set.
    #[tokio::test]
    async fn circulating_follows_blocks_that_take_from_the_utxo_set() {
        let min = dolos_testing::MIN_UTXO_AMOUNT;
        circulating_follows_the_tip(min + 2_001_007, min).await;
    }

    /// Each tx's output is more than its input, as when it pays a withdrawal
    /// out: the blocks add lovelace to the UTxO set.
    #[tokio::test]
    async fn circulating_follows_blocks_that_add_to_the_utxo_set() {
        let min = dolos_testing::MIN_UTXO_AMOUNT;
        circulating_follows_the_tip(min, min + 1_000_000).await;
    }

    /// The first slot of preview's epoch 2, where the synthetic chain starts.
    const PREVIEW_EPOCH_2_START: u64 = 172_800;

    #[test]
    fn total_and_reserves_add_up_to_the_maximum_supply() {
        let app = TestApp::new();
        let network: Network = serde_json::from_slice(&scanned_body(&app)).unwrap();

        let max: u64 = network.supply.max.parse().unwrap();
        let total: u64 = network.supply.total.parse().unwrap();
        let reserves: u64 = network.supply.reserves.parse().unwrap();

        assert_eq!(total + reserves, max);
    }
}
