use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use blockfrost_openapi::models::account_reward_content_inner::AccountRewardContentInner;
use dolos_cardano::{
    model::{AccountState, ProposalState},
    AccountEpochLog, AccountKey, ChainSummary, PendingRewardState, PoolHash,
};
use dolos_core::{ArchiveStore as _, Domain};
use pallas::ledger::primitives::Epoch;

use crate::{
    error::Error,
    mapping,
    pagination::{Order, Pagination, PaginationParameters},
    Facade,
};

use super::{account_exists, parse_account_key_param};

/// Build the reward entries for one reward epoch.
///
/// `stake` contains the leader and member rewards for this epoch. `refund`
/// contains the deposit refunds from the row two epochs before this epoch.
///
/// Each `leader_rewards` item becomes a separate entry. This preserves all
/// leader rewards when one account operates more than one pool. A zero leader
/// reward is listed, as the ledger keeps one for every block-producing pool; a
/// zero member reward is not.
fn reward_entries(
    epoch: Epoch,
    stake: Option<&AccountEpochLog>,
    refund: Option<&AccountEpochLog>,
) -> Result<Vec<AccountRewardContentInner>, StatusCode> {
    use blockfrost_openapi::models::account_reward_content_inner::Type;

    fn entry(
        epoch: Epoch,
        pool: &PoolHash,
        amount: u64,
        r#type: Type,
    ) -> Result<AccountRewardContentInner, StatusCode> {
        Ok(AccountRewardContentInner {
            epoch: epoch as i32,
            amount: amount.to_string(),
            pool_id: mapping::bech32_pool(pool)?,
            r#type,
        })
    }

    let mut out = Vec::new();

    if let Some(stake) = stake {
        for (pool, amount) in &stake.leader_rewards {
            out.push(entry(epoch, pool, *amount, Type::Leader)?);
        }

        if let (Some(pool), Some(amount)) = (stake.pool_id.as_ref(), stake.member_reward) {
            if amount > 0 {
                out.push(entry(epoch, pool, amount, Type::Member)?);
            }
        }
    }

    if let Some(refund) = refund {
        for (pool, amount) in &refund.deposit_refunds {
            if *amount > 0 {
                out.push(entry(epoch, pool, *amount, Type::PoolDepositRefund)?);
            }
        }
    }

    Ok(out)
}

/// Rewards the reward update has calculated and the next boundary has not yet
/// applied, with the epoch they were earned in.
struct PendingRewards {
    earned_epoch: Epoch,
    reward: PendingRewardState,
}

/// Read the account's pending rewards, if the active epoch has a complete
/// reward update and no boundary pass is under way.
///
/// The rewards were earned in the epoch before the active one. While any of
/// the sync cursors is set the pending set is partial, so nothing is read.
fn pending_rewards<D>(
    domain: &Facade<D>,
    account: &AccountKey,
) -> Result<Option<PendingRewards>, StatusCode>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let epoch = dolos_cardano::load_epoch::<D>(domain.state())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if epoch.rupd_progress.is_some() || epoch.ewrap_progress.is_some() || epoch.ewrap_finalized {
        return Ok(None);
    }

    let Some(earned_epoch) = epoch.number.checked_sub(1) else {
        return Ok(None);
    };

    let reward = domain.read_cardano_entity::<PendingRewardState>(account)?;

    Ok(reward.map(|reward| PendingRewards {
        earned_epoch,
        reward,
    }))
}

/// The stake row of `pending`'s epoch with the pending reward legs, unless the
/// row already carries legs of its own. At most one member reward is taken,
/// as the boundary does.
fn merge_pending(stake: Option<AccountEpochLog>, pending: &PendingRewards) -> AccountEpochLog {
    let mut row = stake.unwrap_or_default();

    if !row.leader_rewards.is_empty() || row.member_reward.is_some() {
        return row;
    }

    row.leader_rewards = pending.reward.as_leader.clone();

    if let Some((pool, amount)) = pending.reward.as_delegator.first() {
        row.pool_id = Some(*pool);
        row.member_reward = Some(*amount);
    }

    row.sort();
    row
}

/// Read the two archive rows behind one reward epoch and build its entries.
///
/// Blockfrost reports the reward epoch as `earned_epoch`, as db-sync does.
/// Row `e` holds the leader and member rewards for epoch `e`; row `e - 2`
/// holds the refunds that become spendable in epoch `e`. Row `e` gets its
/// reward legs only at the boundary after they are calculated, so for the
/// epoch of `pending` they come from state until then.
fn epoch_reward_entries<D>(
    domain: &Facade<D>,
    summary: &ChainSummary,
    account: &AccountKey,
    reward_epoch: Epoch,
    pending: Option<&PendingRewards>,
) -> Result<Vec<AccountRewardContentInner>, StatusCode>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let stake_slot = summary.epoch_start(reward_epoch);

    // One call reads both rows; `read_logs_typed` returns one result per key,
    // in key order. Before epoch 2 there is no refund row.
    let (stake, refund) = if reward_epoch >= 2 {
        let refund_slot = summary.epoch_start(reward_epoch - 2);

        let mut rows = domain
            .archive()
            .read_logs_typed::<AccountEpochLog>(&[
                (stake_slot, account.clone()),
                (refund_slot, account.clone()),
            ])
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let refund = rows.pop().flatten();
        let stake = rows.pop().flatten();
        (stake, refund)
    } else {
        let stake = domain
            .archive()
            .read_log_typed::<AccountEpochLog>(stake_slot, account)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        (stake, None)
    };

    let stake = match pending {
        Some(pending) if pending.earned_epoch == reward_epoch => {
            Some(merge_pending(stake, pending))
        }
        _ => stake,
    };

    reward_entries(reward_epoch, stake.as_ref(), refund.as_ref())
}

/// `GET /accounts/{stake_address}/rewards`, paged in Blockfrost's order.
///
/// Blockfrost sorts by reward epoch in the requested direction, then by reward
/// type ascending in both directions (leader, member, refund), so `order=desc`
/// reverses the epochs but not the entries inside one epoch.
pub async fn by_stake_rewards<D>(
    Path(stake_address): Path<String>,
    Query(params): Query<PaginationParameters>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<AccountRewardContentInner>>, Error>
where
    Option<AccountState>: From<D::Entity>,
    Option<ProposalState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    let pagination = Pagination::try_from(params)?;
    let network = domain.get_network_id()?;
    let account_key = parse_account_key_param(&stake_address, network)?;
    if !account_exists(&domain, &account_key.account)? {
        return Err(StatusCode::NOT_FOUND.into());
    }
    let tip = domain.get_tip_slot()?;
    let summary = domain.get_chain_summary()?;
    let (epoch, _) = summary.slot_epoch(tip);

    let account = &account_key.account;
    let pending = pending_rewards(&domain, account)?;
    let mut items = Vec::new();
    let mut skipped = 0;
    let skip = pagination.skip();

    for i in 0..=epoch {
        let reward_epoch = match pagination.order {
            Order::Asc => i,
            Order::Desc => epoch - i,
        };

        for item in
            epoch_reward_entries(&domain, &summary, account, reward_epoch, pending.as_ref())?
        {
            if skipped < skip {
                skipped += 1;
                continue;
            }

            items.push(item);

            if items.len() >= pagination.count {
                return Ok(Json(items));
            }
        }
    }

    Ok(Json(items))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        routes::accounts::testing::*,
        test_support::{TestApp, TestFault},
    };
    use blockfrost_openapi::models::account_reward_content_inner::AccountRewardContentInner;
    use dolos_core::{ArchiveWriter as _, StateStore as _};
    use dolos_testing::{synthetic::SyntheticBlockConfig, toy_domain::ToyDomain};
    use pallas::ledger::addresses::Network;

    #[tokio::test]
    async fn accounts_by_stake_rewards_happy_path() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/rewards?page=1");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: Vec<AccountRewardContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse account rewards");
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_reports_refund_at_spendable_epoch() {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state())
                .expect("era summary");
            let tip = domain
                .state()
                .read_cursor()
                .expect("cursor read failed")
                .expect("missing tip")
                .slot();
            let (tip_epoch, _) = summary.slot_epoch(tip);
            let source_epoch = tip_epoch.checked_sub(2).expect("tip before epoch 2");
            let account = parse_account_key_param(&vectors.stake_address, Network::Testnet)
                .expect("invalid fixture stake address");
            let slot = summary.epoch_start(source_epoch);
            let mut log = domain
                .archive()
                .read_log_typed::<AccountEpochLog>(slot, &account.account)
                .expect("reward log read failed")
                .expect("missing reward log");
            let pool = log.pool_id.expect("missing reward pool");
            log.deposit_refunds.push((pool, 500));
            log.sort();

            let writer = domain.archive().start_writer().expect("archive writer");
            writer
                .write_log_typed(slot, &account.account, &log)
                .expect("refund log write failed");
            writer.commit().expect("refund log commit failed");
        });

        let tip_epoch = app.tip_epoch();
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/rewards");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(status, StatusCode::OK);
        let items: Vec<AccountRewardContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse account rewards");
        let refunds: Vec<_> = items
            .iter()
            .filter(|item| {
                matches!(
                    &item.r#type,
                    blockfrost_openapi::models::account_reward_content_inner::Type::PoolDepositRefund
                )
            })
            .collect();

        assert_eq!(refunds.len(), 1);
        assert_eq!(refunds[0].epoch, tip_epoch as i32);
        assert_eq!(refunds[0].amount, "500");
    }

    /// Rewards in every epoch, with two reward types in two of them: leader and
    /// member at epoch 1, member and refund at the tip epoch.
    fn ordering_app() -> TestApp {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };

        TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state())
                .expect("era summary");
            let tip = domain
                .state()
                .read_cursor()
                .expect("cursor read failed")
                .expect("missing tip")
                .slot();
            let (tip_epoch, _) = summary.slot_epoch(tip);
            assert!(tip_epoch >= 2, "fixture tip before epoch 2");

            let account = parse_account_key_param(&vectors.stake_address, Network::Testnet)
                .expect("invalid fixture stake address");
            let member_pool = PoolHash::from([1u8; 28]);
            let leader_pool = PoolHash::from([2u8; 28]);

            let writer = domain.archive().start_writer().expect("archive writer");
            for epoch in 0..=tip_epoch {
                let mut log = AccountEpochLog {
                    pool_id: Some(member_pool),
                    member_reward: Some(1_000 + epoch),
                    ..Default::default()
                };
                if epoch == 1 {
                    log.leader_rewards.push((leader_pool, 2_000));
                }
                if epoch == tip_epoch - 2 {
                    log.deposit_refunds.push((member_pool, 500));
                }
                writer
                    .write_log_typed(summary.epoch_start(epoch), &account.account, &log)
                    .expect("reward log write failed");
            }
            writer.commit().expect("reward log commit failed");
        })
    }

    async fn fetch_rewards(app: &TestApp, query: &str) -> Vec<serde_json::Value> {
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/rewards?{query}");
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        serde_json::from_slice(&bytes).expect("failed to parse account rewards")
    }

    async fn fetch_paged(app: &TestApp, order: &str, count: usize) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        for page in 1.. {
            let items =
                fetch_rewards(app, &format!("order={order}&count={count}&page={page}")).await;
            assert!(items.len() <= count);
            let done = items.len() < count;
            out.extend(items);
            if done {
                return out;
            }
        }
        unreachable!()
    }

    fn summarize(items: &[serde_json::Value]) -> Vec<(u64, String)> {
        items
            .iter()
            .map(|item| {
                (
                    item["epoch"].as_u64().expect("epoch"),
                    item["type"].as_str().expect("type").to_string(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_order_desc() {
        let app = ordering_app();
        let tip_epoch = app.tip_epoch();

        let mut expected_asc = Vec::new();
        for epoch in 0..=tip_epoch {
            if epoch == 1 {
                expected_asc.push((epoch, "leader".to_string()));
            }
            expected_asc.push((epoch, "member".to_string()));
            if epoch == tip_epoch {
                expected_asc.push((epoch, "pool_deposit_refund".to_string()));
            }
        }

        // Epochs newest first, reward types still leader, member, refund.
        let mut expected_desc = Vec::new();
        for epoch in (0..=tip_epoch).rev() {
            expected_desc.extend(expected_asc.iter().filter(|(e, _)| *e == epoch).cloned());
        }

        let asc = fetch_rewards(&app, "count=100").await;
        assert_eq!(summarize(&asc), expected_asc);
        assert_eq!(fetch_rewards(&app, "order=asc&count=100").await, asc);

        let desc = fetch_rewards(&app, "order=desc&count=100").await;
        assert_eq!(summarize(&desc), expected_desc);

        // The same entries in both orders, only the sequence differs.
        let mut asc_sorted: Vec<_> = asc.iter().map(|v| v.to_string()).collect();
        let mut desc_sorted: Vec<_> = desc.iter().map(|v| v.to_string()).collect();
        asc_sorted.sort();
        desc_sorted.sort();
        assert_eq!(asc_sorted, desc_sorted);

        // Count 1 and asc count 2 split both two-entry epochs; desc count 3
        // splits epoch 1.
        for count in 1..=3 {
            assert_eq!(
                fetch_paged(&app, "asc", count).await,
                asc,
                "asc count={count}"
            );
            assert_eq!(
                fetch_paged(&app, "desc", count).await,
                desc,
                "desc count={count}"
            );
        }
    }

    const MEMBER_POOL: [u8; 28] = [1u8; 28];
    const LEADER_POOL: [u8; 28] = [2u8; 28];

    fn fixture_account(app: &TestApp) -> AccountKey {
        parse_account_key_param(&app.vectors().stake_address, Network::Testnet)
            .expect("invalid fixture stake address")
            .account
    }

    fn write_row(app: &TestApp, epoch: Epoch, log: &AccountEpochLog) {
        let facade = app.facade();
        let summary =
            dolos_cardano::eras::load_era_summary::<dolos_testing::faults::FaultyToyDomain>(
                facade.state(),
            )
            .expect("era summary");
        let writer = facade.archive().start_writer().expect("archive writer");
        writer
            .write_log_typed(summary.epoch_start(epoch), &fixture_account(app), log)
            .expect("reward log write failed");
        writer.commit().expect("reward log commit failed");
    }

    /// Removes the account's row of `epoch`, as for an account with no stake
    /// leg in that epoch.
    fn delete_row(app: &TestApp, epoch: Epoch) {
        let facade = app.facade();
        let summary =
            dolos_cardano::eras::load_era_summary::<dolos_testing::faults::FaultyToyDomain>(
                facade.state(),
            )
            .expect("era summary");
        let writer = facade.archive().start_writer().expect("archive writer");
        writer
            .delete_log_typed::<AccountEpochLog>(summary.epoch_start(epoch), &fixture_account(app))
            .expect("reward log delete failed");
        writer.commit().expect("reward log commit failed");

        let row = facade
            .archive()
            .read_log_typed::<AccountEpochLog>(summary.epoch_start(epoch), &fixture_account(app))
            .expect("reward log read failed");
        assert_eq!(row, None, "row {epoch} still there");
    }

    /// Writes the account's pending reward, as the reward update does.
    fn write_pending(
        app: &TestApp,
        as_leader: Vec<(PoolHash, u64)>,
        as_delegator: Vec<(PoolHash, u64)>,
    ) {
        write_pending_with(app, true, as_leader, as_delegator);
    }

    fn write_pending_with(
        app: &TestApp,
        is_spendable: bool,
        as_leader: Vec<(PoolHash, u64)>,
        as_delegator: Vec<(PoolHash, u64)>,
    ) {
        use dolos_core::StateWriter as _;

        let facade = app.facade();
        let account = fixture_account(app);
        let credential = facade
            .read_cardano_entity::<AccountState>(&account)
            .expect("account read failed")
            .expect("missing fixture account")
            .credential;
        let pending = PendingRewardState {
            credential,
            is_spendable,
            as_leader,
            as_delegator,
        };

        let writer = facade.state().start_writer().expect("state writer");
        writer
            .write_entity_typed(&account, &pending)
            .expect("pending reward write failed");
        writer.commit().expect("state commit");
    }

    fn pending_legs(app: &TestApp, leader: u64, member: u64) {
        write_pending(
            app,
            vec![(PoolHash::from(LEADER_POOL), leader)],
            vec![(PoolHash::from(MEMBER_POOL), member)],
        );
    }

    /// A member reward in every epoch before `tip - 1`; rows `tip - 1` and
    /// `tip` hold the stake leg alone, as they do before their boundaries.
    fn pending_app() -> TestApp {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let app = TestApp::new_with_cfg_and_setup(cfg, |_, _| {});

        let tip_epoch = app.tip_epoch();
        assert!(tip_epoch >= 2, "fixture tip before epoch 2");

        // The synthetic chain runs no boundary: open the tip's epoch as ESTART
        // would, with every sync cursor clear.
        let mut state = crate::test_support::active_epoch(&app).without_sync_cursors();
        state.number = tip_epoch;
        crate::test_support::write_epoch(&app, &state);

        for epoch in 0..=tip_epoch {
            let log = AccountEpochLog {
                active_stake: Some(10_000),
                pool_id: Some(PoolHash::from(MEMBER_POOL)),
                member_reward: (epoch + 1 < tip_epoch).then_some(1_000 + epoch),
                ..Default::default()
            };
            write_row(&app, epoch, &log);
        }

        app
    }

    fn entries(items: &[serde_json::Value]) -> Vec<(u64, String, String)> {
        items
            .iter()
            .map(|item| {
                (
                    item["epoch"].as_u64().expect("epoch"),
                    item["type"].as_str().expect("type").to_string(),
                    item["amount"].as_str().expect("amount").to_string(),
                )
            })
            .collect()
    }

    fn of_epoch(items: &[serde_json::Value], epoch: u64) -> Vec<(u64, String, String)> {
        entries(items)
            .into_iter()
            .filter(|(e, _, _)| *e == epoch)
            .collect()
    }

    fn entry_of(epoch: u64, r#type: &str, amount: &str) -> (u64, String, String) {
        (epoch, r#type.to_string(), amount.to_string())
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_lists_pending_rewards_as_the_previous_epoch() {
        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        pending_legs(&app, 3_000, 4_000);

        let mut expected_asc: Vec<_> = (0..earned)
            .map(|e| entry_of(e, "member", &(1_000 + e).to_string()))
            .collect();
        expected_asc.push(entry_of(earned, "leader", "3000"));
        expected_asc.push(entry_of(earned, "member", "4000"));

        let mut expected_desc = Vec::new();
        for epoch in (0..=earned).rev() {
            expected_desc.extend(expected_asc.iter().filter(|(e, _, _)| *e == epoch).cloned());
        }

        let asc = fetch_rewards(&app, "count=100").await;
        assert_eq!(entries(&asc), expected_asc);

        let desc = fetch_rewards(&app, "order=desc&count=100").await;
        assert_eq!(entries(&desc), expected_desc);

        let first = fetch_rewards(&app, "order=desc&count=3").await;
        assert_eq!(entries(&first), expected_desc[..3]);

        // Count 1 in both orders and asc count 2 split the pending epoch
        // across a page boundary.
        for count in 1..=3 {
            assert_eq!(
                fetch_paged(&app, "asc", count).await,
                asc,
                "asc count={count}"
            );
            assert_eq!(
                fetch_paged(&app, "desc", count).await,
                desc,
                "desc count={count}"
            );
        }
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_lists_the_row_legs_once_after_the_boundary() {
        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        pending_legs(&app, 3_000, 4_000);
        write_row(
            &app,
            earned,
            &AccountEpochLog {
                active_stake: Some(10_000),
                pool_id: Some(PoolHash::from(MEMBER_POOL)),
                member_reward: Some(6_000),
                leader_rewards: vec![(PoolHash::from(LEADER_POOL), 5_000)],
                ..Default::default()
            },
        );

        let items = fetch_rewards(&app, "count=100").await;
        assert_eq!(
            of_epoch(&items, earned),
            vec![
                entry_of(earned, "leader", "5000"),
                entry_of(earned, "member", "6000"),
            ]
        );
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_merges_nothing_while_a_boundary_pass_runs() {
        use dolos_cardano::model::ShardProgress;

        let progress = ShardProgress {
            committed: 1,
            total: 16,
        };

        for name in ["rupd_progress", "ewrap_progress", "ewrap_finalized"] {
            let app = pending_app();
            let earned = app.tip_epoch() - 1;
            pending_legs(&app, 3_000, 4_000);
            let mut state = crate::test_support::active_epoch(&app);
            match name {
                "rupd_progress" => state.rupd_progress = Some(progress.clone()),
                "ewrap_progress" => state.ewrap_progress = Some(progress.clone()),
                _ => state.ewrap_finalized = true,
            }
            crate::test_support::write_epoch(&app, &state);

            let items = fetch_rewards(&app, "count=100").await;
            assert_eq!(of_epoch(&items, earned), vec![], "{name}");
            assert_eq!(items.len() as u64, earned, "{name}");
        }
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_lists_zero_leader_rewards_only() {
        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        write_row(
            &app,
            1,
            &AccountEpochLog {
                active_stake: Some(10_000),
                pool_id: Some(PoolHash::from(MEMBER_POOL)),
                member_reward: Some(0),
                leader_rewards: vec![(PoolHash::from(LEADER_POOL), 0)],
                ..Default::default()
            },
        );
        pending_legs(&app, 0, 0);

        let items = fetch_rewards(&app, "count=100").await;
        assert_eq!(of_epoch(&items, 1), vec![entry_of(1, "leader", "0")]);
        assert_eq!(
            of_epoch(&items, earned),
            vec![entry_of(earned, "leader", "0")]
        );
    }

    fn pooled_entries(items: &[serde_json::Value], epoch: u64) -> Vec<(String, String, String)> {
        items
            .iter()
            .filter(|item| item["epoch"].as_u64() == Some(epoch))
            .map(|item| {
                (
                    item["type"].as_str().expect("type").to_string(),
                    item["amount"].as_str().expect("amount").to_string(),
                    item["pool_id"].as_str().expect("pool_id").to_string(),
                )
            })
            .collect()
    }

    fn pooled(r#type: &str, amount: &str, pool: [u8; 28]) -> (String, String, String) {
        (
            r#type.to_string(),
            amount.to_string(),
            mapping::bech32_pool(PoolHash::from(pool)).expect("pool bech32"),
        )
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_merges_zero_pending_amounts_like_the_row() {
        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        pending_legs(&app, 0, 0);

        let items = fetch_rewards(&app, "count=100").await;
        assert_eq!(
            of_epoch(&items, earned),
            vec![entry_of(earned, "leader", "0")]
        );
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_merges_pending_rewards_without_a_stake_row() {
        const SECOND_LEADER_POOL: [u8; 28] = [3u8; 28];

        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        delete_row(&app, earned);
        write_pending(
            &app,
            vec![
                (PoolHash::from(SECOND_LEADER_POOL), 2_500),
                (PoolHash::from(LEADER_POOL), 3_000),
            ],
            vec![(PoolHash::from(MEMBER_POOL), 4_000)],
        );

        let items = fetch_rewards(&app, "count=100").await;
        assert_eq!(
            pooled_entries(&items, earned),
            vec![
                pooled("leader", "3000", LEADER_POOL),
                pooled("leader", "2500", SECOND_LEADER_POOL),
                pooled("member", "4000", MEMBER_POOL),
            ]
        );
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_lists_unspendable_pending_rewards() {
        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        write_pending_with(
            &app,
            false,
            vec![(PoolHash::from(LEADER_POOL), 3_000)],
            vec![(PoolHash::from(MEMBER_POOL), 4_000)],
        );

        let items = fetch_rewards(&app, "count=100").await;
        assert_eq!(
            of_epoch(&items, earned),
            vec![
                entry_of(earned, "leader", "3000"),
                entry_of(earned, "member", "4000"),
            ]
        );
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_lists_pending_rewards_of_a_deregistered_account() {
        use dolos_core::StateWriter as _;

        let app = pending_app();
        let earned = app.tip_epoch() - 1;
        pending_legs(&app, 3_000, 4_000);

        // Deregistered after the reward update, before the boundary.
        let facade = app.facade();
        let account = fixture_account(&app);
        let mut state = facade
            .read_cardano_entity::<AccountState>(&account)
            .expect("account read failed")
            .expect("missing fixture account");
        state.deregistered_at = Some(state.registered_at.unwrap_or_default() + 1);
        state.registered_at = None;
        assert!(!state.is_registered());
        let writer = facade.state().start_writer().expect("state writer");
        writer
            .write_entity_typed(&account, &state)
            .expect("account write failed");
        writer.commit().expect("state commit");

        let items = fetch_rewards(&app, "count=100").await;
        assert_eq!(
            of_epoch(&items, earned),
            vec![
                entry_of(earned, "leader", "3000"),
                entry_of(earned, "member", "4000"),
            ]
        );
    }

    async fn fetch_account(app: &TestApp) -> serde_json::Value {
        let path = format!("/accounts/{}", app.vectors().stake_address);
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        serde_json::from_slice(&bytes).expect("failed to parse account")
    }

    #[tokio::test]
    async fn accounts_by_stake_does_not_count_pending_rewards() {
        let plain = pending_app();
        let pending = pending_app();
        pending_legs(&pending, 3_000, 4_000);

        let before = fetch_account(&plain).await;
        let after = fetch_account(&pending).await;
        assert_eq!(after["rewards_sum"], before["rewards_sum"]);
        assert_eq!(after["withdrawable_amount"], before["withdrawable_amount"]);
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_paginated() {
        let app = TestApp::new();
        let stake_address = app.vectors().stake_address.as_str();
        let path_page_1 = format!("/accounts/{stake_address}/rewards?page=1&count=1");
        let path_page_2 = format!("/accounts/{stake_address}/rewards?page=2&count=1");

        let (status_1, bytes_1) = app.get_bytes(&path_page_1).await;
        let (status_2, bytes_2) = app.get_bytes(&path_page_2).await;

        assert_eq!(status_1, StatusCode::OK);
        assert_eq!(status_2, StatusCode::OK);

        let page_1: Vec<AccountRewardContentInner> =
            serde_json::from_slice(&bytes_1).expect("failed to parse account rewards page 1");
        let page_2: Vec<AccountRewardContentInner> =
            serde_json::from_slice(&bytes_2).expect("failed to parse account rewards page 2");

        assert_eq!(page_1.len(), 1);
        assert_eq!(page_2.len(), 1);
        assert_ne!(page_1[0].epoch, page_2[0].epoch);
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_bad_request() {
        let app = TestApp::new();
        let path = format!("/accounts/{}/rewards", invalid_stake_address());
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_not_found() {
        let app = TestApp::new();
        let path = format!("/accounts/{}/rewards", missing_stake_address());
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn accounts_by_stake_rewards_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        let stake_address = app.vectors().stake_address.as_str();
        let path = format!("/accounts/{stake_address}/rewards");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
