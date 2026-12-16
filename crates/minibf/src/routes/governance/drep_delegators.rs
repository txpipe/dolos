use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use blockfrost_openapi::models::drep_delegators_inner::DrepDelegatorsInner;
use dolos_cardano::model::{AccountState, DRepState};
use dolos_core::Domain;

use crate::{
    drep_delegators,
    error::Error,
    mapping::{
        governance::dreps::{drep_is_retired, parse_drep_id, DrepDelegatorModelBuilder},
        IntoModel,
    },
    pagination::{Pagination, PaginationParameters},
    Facade,
};

use super::drep_key;

pub async fn drep_delegators<D>(
    Path(drep_id): Path<String>,
    Query(params): Query<PaginationParameters>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<DrepDelegatorsInner>>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
    Option<AccountState>: From<D::Entity>,
    Option<DRepState>: From<D::Entity>,
{
    let parsed = parse_drep_id(&drep_id)?;
    let pagination = Pagination::try_from(params)?;

    let drep_key = drep_key(&parsed.encoded)?;
    let drep = drep_key.0.clone();

    let registered_at = if parsed.is_special {
        None
    } else {
        match domain.read_cardano_entity::<DRepState>(&drep_key)? {
            Some(state) if !drep_is_retired(&state) => state.registered_at,
            // Blockfrost returns an empty list for an unknown or retired DRep.
            // A DRep moved to the final-row log is retired, so the state row
            // alone decides.
            _ => return Ok(Json(vec![])),
        }
    };

    let network = domain.get_network_id()?;

    let index = drep_delegators::load(&domain).await?;
    let keys = index.page(&drep, registered_at, &pagination)?;

    let page = domain
        .blocking(move |domain| {
            keys.iter()
                // an account a rollback removed since the index was built has
                // no row, and is left out
                .filter_map(|key| domain.read_cardano_entity::<AccountState>(key).transpose())
                .map(|account| {
                    let account = account?;

                    DrepDelegatorModelBuilder {
                        live_stake: account.live_stake(),
                        delegator: account.credential,
                        network,
                    }
                    .into_model()
                })
                .collect::<Result<Vec<_>, StatusCode>>()
        })
        .await?;

    Ok(Json(page))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drep_delegators::{aged, CACHE, KEY};
    use crate::test_support::tip_epoch_of;
    use crate::{
        mapping::{bech32_drep, stake_cred_to_address},
        routes::governance::testing::*,
        test_support::{TestApp, TestFault},
    };
    use dolos_cardano::{
        model::{DRepDelegation, DRepExpiry, DRepKey, EpochValue, Stake},
        AccountKey,
    };
    use dolos_core::{
        BlockSlot, CacheNamespace, CacheStore as _, EntityKey, FixedNamespace as _,
        StateStore as _, StateWriter as _, TxOrder,
    };
    use dolos_testing::{synthetic::SyntheticBlockConfig, toy_domain::ToyDomain};
    use pallas::ledger::{
        addresses::Network,
        primitives::{conway::DRep, StakeCredential},
    };
    use std::{sync::Arc, time::Duration};

    fn drep_delegators_path(drep: &str) -> String {
        format!("/governance/dreps/{drep}/delegators")
    }

    async fn get_drep_delegators(app: &TestApp, path: &str) -> Vec<DrepDelegatorsInner> {
        let (status, body) = app.get_bytes(path).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&body)
        );
        serde_json::from_slice(&body).expect("failed to parse drep delegators")
    }

    /// Overwrites the synthetic DRep state with the given registration bounds.
    fn seed_drep(
        domain: &ToyDomain,
        registered_at: Option<(BlockSlot, TxOrder)>,
        unregistered_at: Option<(BlockSlot, TxOrder)>,
    ) {
        let drep = synthetic_drep();
        let mut state = DRepState::new(drep.clone(), DRepExpiry::new(0, 0));
        state.registered_at = registered_at;
        state.unregistered_at = unregistered_at;

        let writer = domain
            .state()
            .start_writer()
            .expect("failed to start writer");
        writer
            .write_entity_typed(&DRepKey::from(&drep), &state)
            .expect("failed to write drep");
        writer.commit().expect("failed to commit drep");
    }

    /// Slot and tx order of the synthetic account's latest vote delegation.
    /// Every synthetic tx carries the delegation, so it is the last tx of the
    /// last block.
    fn last_vote_delegation(
        vectors: &dolos_testing::synthetic::SyntheticVectors,
    ) -> (BlockSlot, TxOrder) {
        let last = vectors.blocks.last().expect("synthetic chain has blocks");
        (last.slot, last.tx_hashes.len() - 1)
    }

    fn seeded_credential(seed: u8) -> StakeCredential {
        StakeCredential::AddrKeyhash([seed; 28].into())
    }

    fn seeded_stake_address(seed: u8) -> String {
        stake_cred_to_address(&seeded_credential(seed), Network::Testnet)
            .to_bech32()
            .expect("failed to encode stake address")
    }

    /// Writes an account that holds `utxo_sum` lovelace and delegates its
    /// vote to `drep` at `delegated_at`.
    fn seed_delegator(
        domain: &ToyDomain,
        seed: u8,
        drep: DRep,
        delegated_at: (BlockSlot, TxOrder),
        utxo_sum: u64,
    ) {
        let epoch = tip_epoch_of(domain);
        let credential = seeded_credential(seed);

        let mut account = AccountState::new(epoch, credential.clone());
        account.registered_at = Some(delegated_at.0);
        account.stake = EpochValue::with_live(
            epoch,
            Stake {
                utxo_sum,
                ..Default::default()
            },
        );
        account.drep = EpochValue::with_live(epoch, DRepDelegation::Delegated(drep));
        account.vote_delegated_at = Some(delegated_at);

        let key = dolos_cardano::AccountKey::from(&credential);
        let writer = domain
            .state()
            .start_writer()
            .expect("failed to start writer");
        writer
            .write_entity_typed(&key, &account)
            .expect("failed to write account");
        writer.commit().expect("failed to commit account");
    }

    fn delegator(seed: u8, amount: u64) -> DrepDelegatorsInner {
        DrepDelegatorsInner {
            address: seeded_stake_address(seed),
            amount: amount.to_string(),
        }
    }

    #[tokio::test]
    async fn governance_drep_delegators_happy_path() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();

        let (status, body) = app.get_bytes(&format!("/accounts/{stake_address}")).await;
        assert_eq!(status, StatusCode::OK);
        let account: blockfrost_openapi::models::account_content::AccountContent =
            serde_json::from_slice(&body).expect("failed to parse account");

        let legacy = get_drep_delegators(&app, &drep_delegators_path(&app.vectors().drep_id)).await;
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].address, stake_address);
        assert_eq!(legacy[0].amount, account.controlled_amount);

        let cip129_id = bech32_drep(&synthetic_drep()).expect("failed to encode drep id");
        let cip129 = get_drep_delegators(&app, &drep_delegators_path(&cip129_id)).await;
        assert_eq!(cip129, legacy);
    }

    /// Three seeded delegators join the synthetic one, each at a later
    /// position. A fourth one delegated before the DRep registration and
    /// must not appear.
    #[tokio::test]
    async fn governance_drep_delegators_paginated() {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let (slot, _) = last_vote_delegation(vectors);
            let drep = synthetic_drep();
            seed_delegator(domain, 0x41, drep.clone(), (slot - 1, 0), 1_000);
            seed_delegator(domain, 0x42, drep.clone(), (slot + 1, 0), 2_000);
            seed_delegator(domain, 0x43, drep.clone(), (slot + 1, 1), 3_000);
            seed_delegator(domain, 0x44, drep, (slot + 2, 0), 4_000);
        });
        let base = drep_delegators_path(&app.vectors().drep_id);

        let asc = get_drep_delegators(&app, &base).await;
        assert_eq!(asc.len(), 4);
        assert_eq!(asc[0].address, app.vectors().stake_address);
        assert_eq!(
            asc[1..],
            [
                delegator(0x42, 2_000),
                delegator(0x43, 3_000),
                delegator(0x44, 4_000)
            ]
        );

        let page_1 = get_drep_delegators(&app, &format!("{base}?count=3&page=1")).await;
        let page_2 = get_drep_delegators(&app, &format!("{base}?count=3&page=2")).await;
        let page_3 = get_drep_delegators(&app, &format!("{base}?count=3&page=3")).await;
        assert_eq!(page_1, asc[..3]);
        assert_eq!(page_2, asc[3..]);
        assert!(page_3.is_empty());

        let desc = get_drep_delegators(&app, &format!("{base}?order=desc")).await;
        let reversed: Vec<_> = asc.iter().rev().cloned().collect();
        assert_eq!(desc, reversed);

        let desc_page_2 =
            get_drep_delegators(&app, &format!("{base}?order=desc&count=3&page=2")).await;
        assert_eq!(desc_page_2, reversed[3..]);
    }

    #[tokio::test]
    async fn governance_drep_delegators_bad_request() {
        let app = TestApp::new();
        let path = drep_delegators_path(invalid_drep());
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;

        let path = format!("{}?count=0", drep_delegators_path(&app.vectors().drep_id));
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    /// Blockfrost answers `200 []` for a well-formed DRep id it has never seen.
    #[tokio::test]
    async fn governance_drep_delegators_unknown_drep_is_empty() {
        let app = TestApp::new();
        let rows = get_drep_delegators(&app, &drep_delegators_path(&missing_drep())).await;
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn governance_drep_delegators_special_dreps() {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let (slot, _) = last_vote_delegation(vectors);
            seed_delegator(domain, 0x51, DRep::Abstain, (slot, 0), 5_000);
            seed_delegator(domain, 0x52, DRep::NoConfidence, (slot, 1), 6_000);
        });

        let abstain = get_drep_delegators(&app, &drep_delegators_path("drep_always_abstain")).await;
        assert_eq!(abstain, [delegator(0x51, 5_000)]);

        let no_confidence =
            get_drep_delegators(&app, &drep_delegators_path("drep_always_no_confidence")).await;
        assert_eq!(no_confidence, [delegator(0x52, 6_000)]);

        // The seeded accounts do not leak into a regular DRep's list.
        let regular =
            get_drep_delegators(&app, &drep_delegators_path(&app.vectors().drep_id)).await;
        assert_eq!(regular.len(), 1);
        assert_eq!(regular[0].address, app.vectors().stake_address);
    }

    #[tokio::test]
    async fn governance_drep_delegators_retired_drep_is_empty() {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, _| {
            seed_drep(domain, Some((1, 0)), Some((2, 0)))
        });

        let rows = get_drep_delegators(&app, &drep_delegators_path(&app.vectors().drep_id)).await;
        assert!(rows.is_empty());
    }

    /// A delegation in the same tx as the DRep registration counts. One made
    /// before the DRep's latest registration does not.
    #[tokio::test]
    async fn governance_drep_delegators_honor_registration_cutoff() {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };

        let same_tx = TestApp::new_with_cfg_and_setup(cfg.clone(), |domain, vectors| {
            seed_drep(domain, Some(last_vote_delegation(vectors)), None)
        });
        let rows =
            get_drep_delegators(&same_tx, &drep_delegators_path(&same_tx.vectors().drep_id)).await;
        assert_eq!(rows.len(), 1);

        let reregistered = TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let (slot, order) = last_vote_delegation(vectors);
            seed_drep(domain, Some((slot, order + 1)), None)
        });
        let rows = get_drep_delegators(
            &reregistered,
            &drep_delegators_path(&reregistered.vectors().drep_id),
        )
        .await;
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn governance_drep_delegators_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        let path = drep_delegators_path(&app.vectors().drep_id);
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    /// The body a scan of every account gives for `drep`, as the route
    /// computed it on every request before the index.
    fn scanned_body(app: &TestApp, drep: &DRep, desc: bool, count: usize, page: usize) -> Vec<u8> {
        let facade = app.facade();

        let registered_at = match drep {
            DRep::Abstain | DRep::NoConfidence => None,
            _ => match facade
                .read_cardano_entity::<DRepState>(&DRepKey::from(drep))
                .unwrap()
            {
                Some(state) if !drep_is_retired(&state) => state.registered_at,
                _ => return b"[]".to_vec(),
            },
        };

        let mut rows: Vec<_> = facade
            .state()
            .iter_entities_typed::<AccountState>(None)
            .unwrap()
            .map(|row| row.unwrap())
            .filter(|(_, account)| account.delegated_drep_live() == Some(drep))
            .filter(|(_, account)| match registered_at {
                Some(cutoff) => account.vote_delegated_at.is_some_and(|at| at >= cutoff),
                None => true,
            })
            .map(|(key, account)| (account.vote_delegated_at, EntityKey::of(&key), account))
            .collect();

        rows.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        if desc {
            rows.reverse();
        }

        let body: Vec<_> = rows
            .into_iter()
            .skip((page - 1) * count)
            .take(count)
            .map(|(_, _, account)| DrepDelegatorsInner {
                address: stake_cred_to_address(&account.credential, Network::Testnet)
                    .to_bech32()
                    .unwrap(),
                amount: account.live_stake().to_string(),
            })
            .collect();

        serde_json::to_vec(&body).unwrap()
    }

    fn seeded_drep(seed: u8) -> DRep {
        DRep::Key([seed; 28].into())
    }

    fn seed_drep_state(
        domain: &ToyDomain,
        drep: &DRep,
        registered_at: Option<(BlockSlot, TxOrder)>,
        unregistered_at: Option<(BlockSlot, TxOrder)>,
    ) {
        let mut state = DRepState::new(drep.clone(), DRepExpiry::new(0, 0));
        state.registered_at = registered_at;
        state.unregistered_at = unregistered_at;

        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(&DRepKey::from(drep), &state)
            .unwrap();
        writer.commit().unwrap();
    }

    const REREGISTERED: u8 = 0xa1;
    const RETIRED: u8 = 0xa2;
    const UNKNOWN: u8 = 0xa3;

    fn mixed_dreps() -> [DRep; 6] {
        [
            synthetic_drep(),
            DRep::Abstain,
            DRep::NoConfidence,
            seeded_drep(REREGISTERED),
            seeded_drep(RETIRED),
            seeded_drep(UNKNOWN),
        ]
    }

    /// Seven delegators for each of [`mixed_dreps`], two of them in one tx,
    /// with the keys in another order than the delegations.
    fn seed_mixed(domain: &ToyDomain, slot: BlockSlot) {
        for (i, drep) in mixed_dreps().into_iter().enumerate() {
            for n in 0..7u8 {
                let seed = 0x10 * (i as u8 + 1) + (n * 3) % 7;
                let at = (slot + u64::from(n / 2), usize::from(n % 2) * 300);
                let at = if n == 6 { (slot + 2, 0) } else { at };
                seed_delegator(domain, seed, drep.clone(), at, 1_000 + u64::from(seed));
            }
        }

        let reregistered = Some((slot + 1, 300));
        seed_drep_state(domain, &seeded_drep(REREGISTERED), reregistered, None);

        let (registered, retired) = (Some((slot, 0)), Some((slot + 3, 0)));
        seed_drep_state(domain, &seeded_drep(RETIRED), registered, retired);
    }

    fn mixed_app(fault: Option<TestFault>) -> TestApp {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };

        let builder = TestApp::builder()
            .with_cfg(cfg)
            .with_setup(|domain, vectors| {
                let (slot, _) = last_vote_delegation(vectors);
                seed_mixed(domain, slot);
            });

        match fault {
            Some(fault) => builder.with_fault(fault).build(),
            None => builder.build(),
        }
    }

    fn path_of(drep: &DRep) -> String {
        let id = match drep {
            DRep::Abstain => "drep_always_abstain".to_string(),
            DRep::NoConfidence => "drep_always_no_confidence".to_string(),
            drep => bech32_drep(drep).expect("failed to encode drep id"),
        };
        drep_delegators_path(&id)
    }

    async fn ok_body(app: &TestApp, path: &str) -> Vec<u8> {
        let (status, body) = app.get_bytes(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        body
    }

    fn account_scans(app: &TestApp) -> usize {
        app.facade().inner.entity_scans_of(AccountState::NS)
    }

    #[tokio::test]
    async fn the_bodies_equal_a_scan_in_both_orders_and_across_pages() {
        let app = mixed_app(None);
        let rows = |drep: &DRep| -> Vec<DrepDelegatorsInner> {
            serde_json::from_slice(&scanned_body(&app, drep, false, 100, 1)).unwrap()
        };

        // the cases the DReps stand for are all there; the synthetic DRep
        // registers again in the last block, after one of its seeded delegators
        let counts: Vec<_> = mixed_dreps().iter().map(|drep| rows(drep).len()).collect();
        assert_eq!(counts, [7, 7, 7, 4, 0, 0]);

        for drep in mixed_dreps() {
            for (order, desc) in [("asc", false), ("desc", true)] {
                for count in [1, 3, 100] {
                    for page in 1..=9 {
                        let path = path_of(&drep);
                        let path = format!("{path}?order={order}&count={count}&page={page}");
                        let expected = scanned_body(&app, &drep, desc, count, page);
                        assert_eq!(ok_body(&app, &path).await, expected, "{path}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn an_unknown_or_retired_drep_reads_no_index() {
        let app = mixed_app(None);
        let scans = account_scans(&app);

        for drep in [RETIRED, UNKNOWN] {
            assert_eq!(ok_body(&app, &path_of(&seeded_drep(drep))).await, b"[]");
        }

        assert_eq!(account_scans(&app), scans);
    }

    /// Requests every DRep's list at once, several times over, and returns
    /// each answer with the DRep it is for.
    async fn at_once(app: &Arc<TestApp>) -> Vec<(DRep, Vec<u8>)> {
        let requests: Vec<_> = mixed_dreps()
            .into_iter()
            .cycle()
            .take(24)
            .map(|drep| {
                let app = app.clone();
                tokio::spawn(async move {
                    let body = ok_body(&app, &path_of(&drep)).await;
                    (drep, body)
                })
            })
            .collect();

        let mut answers = Vec::new();
        for request in requests {
            answers.push(request.await.unwrap());
        }
        answers
    }

    const SLOW_SCAN: Duration = Duration::from_millis(500);

    #[tokio::test]
    async fn concurrent_requests_for_different_dreps_run_one_account_scan() {
        let app = Arc::new(mixed_app(Some(TestFault::SlowStateScans(SLOW_SCAN))));
        let scans = account_scans(&app);

        let cold = at_once(&app).await;
        assert_eq!(account_scans(&app) - scans, 1, "cold");

        let warm = at_once(&app).await;
        assert_eq!(account_scans(&app) - scans, 1, "warm");
        assert_eq!(cold, warm);

        for (drep, body) in cold {
            assert_eq!(body, scanned_body(&app, &drep, false, 100, 1));
        }
    }

    /// An app holding an index built `age` ago, past the namespace's lifetime,
    /// with one abstaining account more in state than in the index.
    async fn app_with_aged_index(age: Duration) -> Arc<TestApp> {
        let app = Arc::new(mixed_app(Some(TestFault::SlowStateScans(SLOW_SCAN))));
        let facade = app.facade();
        let cache = facade.cache();

        ok_body(&app, &path_of(&DRep::Abstain)).await;

        let mut account = facade
            .read_cardano_entity::<AccountState>(&AccountKey(seeded_credential(0x20)))
            .unwrap()
            .expect("a seeded account");
        account.credential = seeded_credential(0xee);
        let writer = facade.state().start_writer().unwrap();
        writer
            .write_entity_typed(&AccountKey(seeded_credential(0xee)), &account)
            .unwrap();
        writer.commit().unwrap();

        // the same format version, so the entry is kept, and is stale at once
        let stale = CacheNamespace::tip_scoped(CACHE.name, CACHE.version, Duration::ZERO);
        cache.register(stale).unwrap();

        let built = cache.peek(CACHE.name, KEY).expect("the index is cached");
        cache
            .replace(CACHE.name, KEY, aged(&built, age))
            .expect("the index is aged");

        app
    }

    fn abstaining(answers: Vec<(DRep, Vec<u8>)>) -> Vec<Vec<u8>> {
        answers
            .into_iter()
            .filter(|(drep, _)| *drep == DRep::Abstain)
            .map(|(_, body)| body)
            .collect()
    }

    #[tokio::test]
    async fn a_stale_index_is_served_while_one_build_replaces_it() {
        let app = app_with_aged_index(Duration::from_secs(110)).await;
        let cache = app.facade().cache().clone();
        let old = cache.peek(CACHE.name, KEY).unwrap();
        let new_body = scanned_body(&app, &DRep::Abstain, false, 100, 1);
        let scans = account_scans(&app);

        for body in abstaining(at_once(&app).await) {
            let rows: Vec<DrepDelegatorsInner> = serde_json::from_slice(&body).unwrap();
            assert_eq!(rows.len(), 7, "the index before the new account");
        }

        tokio::time::timeout(Duration::from_secs(10), async {
            while cache.peek(CACHE.name, KEY).unwrap() == old {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the build never replaced the stale index");

        assert_eq!(account_scans(&app) - scans, 1);

        cache.register(CACHE).unwrap();
        assert_eq!(ok_body(&app, &path_of(&DRep::Abstain)).await, new_body);
        assert_eq!(account_scans(&app) - scans, 1);
    }

    #[tokio::test]
    async fn requests_wait_for_one_build_past_the_age_bound() {
        let app = app_with_aged_index(Duration::from_secs(121)).await;
        let new_body = scanned_body(&app, &DRep::Abstain, false, 100, 1);
        let scans = account_scans(&app);

        let bodies = abstaining(at_once(&app).await);
        assert!(bodies.len() > 1);

        for body in bodies {
            assert_eq!(body, new_body);
        }

        assert_eq!(account_scans(&app) - scans, 1);
    }

    #[tokio::test]
    async fn an_account_gone_from_state_is_left_out() {
        let app = mixed_app(None);
        let path = path_of(&DRep::Abstain);
        let before = get_drep_delegators(&app, &path).await;
        let gone = seeded_stake_address(0x23);
        assert!(before.iter().any(|row| row.address == gone));

        let facade = app.facade();
        let writer = facade.state().start_writer().unwrap();
        let key = EntityKey::of(&AccountKey(seeded_credential(0x23)));
        writer.delete_entity(AccountState::NS, &key).unwrap();
        writer.commit().unwrap();

        let expected: Vec<_> = before
            .into_iter()
            .filter(|row| row.address != gone)
            .collect();
        assert_eq!(get_drep_delegators(&app, &path).await, expected);
    }

    #[tokio::test]
    async fn a_failed_build_answers_500_and_caches_nothing() {
        let app = mixed_app(Some(TestFault::StateNamespaceError(AccountState::NS)));
        let cache = app.facade().cache().clone();

        for _ in 0..2 {
            let path = path_of(&synthetic_drep());
            assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
            assert!(cache.peek(CACHE.name, KEY).is_none());
        }
    }

    #[tokio::test]
    async fn an_unreadable_account_fails_the_build() {
        let app = mixed_app(None);
        let facade = app.facade();

        let key = EntityKey::of(&AccountKey(seeded_credential(0x23)));
        let writer = facade.state().start_writer().unwrap();
        writer
            .write_entity(AccountState::NS, &key, &vec![0xff])
            .unwrap();
        writer.commit().unwrap();

        let path = path_of(&DRep::NoConfidence);
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
        assert!(facade.cache().peek(CACHE.name, KEY).is_none());
    }

    /// An app whose account reads and scans all fail, holding an index that a
    /// healthy one built `age` ago, past the namespace's lifetime.
    async fn failing_app_with_index(age: Duration) -> TestApp {
        let healthy = mixed_app(None);
        ok_body(&healthy, &path_of(&DRep::Abstain)).await;
        let built = healthy.facade().cache().peek(CACHE.name, KEY).unwrap();

        let app = mixed_app(Some(TestFault::StateNamespaceError(AccountState::NS)));
        let facade = app.facade();
        let stale = CacheNamespace::tip_scoped(CACHE.name, CACHE.version, Duration::ZERO);
        facade.cache().register(stale).unwrap();
        facade
            .cache()
            .replace(CACHE.name, KEY, aged(&built, age))
            .unwrap();

        app
    }

    /// A page past the end reads no account, so it answers from the index
    /// alone.
    #[tokio::test]
    async fn an_index_past_the_age_bound_is_not_served_when_its_rebuild_fails() {
        let past_the_end = format!("{}?page=9", path_of(&DRep::Abstain));

        let app = failing_app_with_index(Duration::from_secs(60)).await;
        assert_eq!(ok_body(&app, &past_the_end).await, b"[]");

        let app = failing_app_with_index(Duration::from_secs(121)).await;
        assert_status(&app, &past_the_end, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    #[tokio::test]
    async fn a_failed_read_of_a_listed_account_answers_500() {
        let app = failing_app_with_index(Duration::from_secs(60)).await;
        let path = path_of(&DRep::Abstain);
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
