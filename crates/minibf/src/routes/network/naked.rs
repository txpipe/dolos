use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use blockfrost_openapi::models::network::Network;
use dolos_cardano::model::EpochState;
use dolos_core::Domain;

use crate::{
    live_stake,
    mapping::{network::NetworkModelBuilder, IntoModel},
    Facade,
};

/// The body for the active epoch, its stake totals from the cached live
/// stake.
async fn network<D>(domain: &Facade<D>) -> Result<Network, StatusCode>
where
    Option<EpochState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    let (active, stake) = live_stake::load(domain).await?;
    let genesis = domain.genesis();

    NetworkModelBuilder {
        genesis: &genesis,
        active,
        live_stake: stake.live_stake(),
        active_stake: stake.active_stake(),
    }
    .into_model()
}

pub async fn naked<D>(State(domain): State<Facade<D>>) -> Result<Response, StatusCode>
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

    use dolos_cardano::model::AccountState;
    use dolos_core::{CacheNamespace, CacheStore as _, FixedNamespace as _, StateStore as _};

    use super::*;
    use crate::live_stake::{cache_key, CACHE};
    use crate::routes::network::testing::*;
    use crate::test_support::{
        active_epoch, cross_into_next_epoch, replicate_accounts_and_pools, write_epoch, TestApp,
        TestFault,
    };

    /// The body as a scan of every account at this moment finds it, as each
    /// request computed it before the live stake was cached.
    fn scanned_body(app: &TestApp) -> Vec<u8> {
        let facade = app.facade();
        let active = active_epoch(app);
        let accounts: Vec<_> = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap().1)
            .collect();

        let network = NetworkModelBuilder {
            genesis: &facade.genesis(),
            active,
            live_stake: accounts.iter().map(AccountState::live_stake).sum(),
            active_stake: accounts.iter().map(AccountState::active_stake).sum(),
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
        assert_status(&app, "/network", StatusCode::INTERNAL_SERVER_ERROR).await;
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
}
