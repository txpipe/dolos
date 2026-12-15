use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use blockfrost_openapi::models::address_transactions_content_inner::AddressTransactionsContentInner;
use dolos_cardano::indexes::{archive_dimensions, SlotOrder};
use dolos_core::Domain;
use futures_util::StreamExt;
use itertools::Either;

use crate::{
    error::Error,
    inputs::InputDeps,
    pagination::{Pagination, PaginationParameters},
    Facade,
};

use super::{blocks_for_address_stream, find_txs, is_address_in_chain, VKeyOrAddress};

/// Dependency reads for a scan matching `address`'s outputs: only the txs in
/// blocks the archive tags with it, under the dimension its walk reads.
fn address_deps(address: &VKeyOrAddress) -> InputDeps {
    let (dimension, key) = match address {
        Either::Left(payment) => (archive_dimensions::PAYMENT, payment),
        Either::Right(full) => (archive_dimensions::ADDRESS, full),
    };

    InputDeps::default().with_tag_filter(dimension, key.clone())
}

pub async fn transactions<D>(
    Path(address): Path<String>,
    Query(params): Query<PaginationParameters>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<AddressTransactionsContentInner>>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let pagination = Pagination::try_from(params.checked_from_to()?)?;
    pagination.enforce_max_scan_limit(domain.config.max_scan_items())?;

    let (start_slot, end_slot) = pagination.start_and_end_slots(&domain).await?;
    let address_str = address.clone();
    let (stream, address) = blocks_for_address_stream(
        &domain,
        &address,
        start_slot,
        end_slot,
        SlotOrder::from(pagination.order),
    )?;
    let chain = domain
        .get_chain_summary()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut matches = Vec::new();
    let mut deps = address_deps(&address);

    let mut stream = Box::pin(stream);
    while let Some(res) = stream.next().await {
        let (_slot, block) = res.map_err(|err| {
            tracing::error!(?err);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

        let Some(block) = block else {
            continue;
        };

        let mut txs = find_txs(&domain, &mut deps, &address, &chain, &pagination, block)
            .await
            .map_err(Error::Code)?;
        matches.append(&mut txs);

        if matches.len() >= pagination.from() + pagination.count {
            break;
        }
    }

    let transactions: Vec<AddressTransactionsContentInner> = matches
        .into_iter()
        .skip(pagination.from())
        .take(pagination.count)
        .collect();

    if transactions.is_empty() {
        let exists = is_address_in_chain(&domain, &address_str).await?;

        if !exists {
            return Err(StatusCode::NOT_FOUND.into());
        }
    }

    Ok(Json(transactions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        routes::addresses::testing::*,
        test_support::{TestApp, TestFault},
    };
    use blockfrost_openapi::models::address_transactions_content_inner::AddressTransactionsContentInner;

    use crate::{pagination::Order, test_support::spending_chain::SpendingChain};

    /// The rows of `address` over `pagination`, scanned as the route scans
    /// them but reading every dependency tx.
    async fn unfiltered_rows(
        chain: &SpendingChain,
        address: &str,
        pagination: &Pagination,
    ) -> Vec<AddressTransactionsContentInner> {
        let domain = chain.app.facade();
        let summary = domain.get_chain_summary().unwrap();
        let (start, end) = pagination.start_and_end_slots(&domain).await.unwrap();
        let (stream, key) = blocks_for_address_stream(
            &domain,
            address,
            start,
            end,
            SlotOrder::from(pagination.order),
        )
        .unwrap();

        let mut deps = InputDeps::default();
        let mut rows = vec![];
        let mut stream = Box::pin(stream);
        while let Some(res) = stream.next().await {
            if let (_, Some(block)) = res.unwrap() {
                rows.extend(
                    find_txs(&domain, &mut deps, &key, &summary, pagination, block)
                        .await
                        .unwrap(),
                );
            }
        }
        assert_eq!(deps.skips(), 0);

        rows
    }

    /// Reading only the dependency txs in blocks tagged with the address, or
    /// with the payment credential, answers what reading them all answers, in
    /// both orders and over ranges cutting a block between its txs.
    #[tokio::test]
    async fn addresses_transactions_tagged_and_unfiltered_reads_agree() {
        let chain = SpendingChain::new().await;
        let cases = [
            (
                chain.address_bech32(),
                vec![
                    "paid",
                    "same_block",
                    "spend",
                    "fail",
                    "later",
                    "drain",
                    "bounced",
                    "forfeit",
                ],
            ),
            (
                chain.payment_bech32(),
                vec![
                    "paid",
                    "refunded",
                    "unowned",
                    "same_block",
                    "spend",
                    "fail",
                    "later",
                    "drain",
                    "enterprise_only",
                    "bounced",
                    "forfeit",
                ],
            ),
        ];

        for (address, expected) in cases {
            let path = format!("/addresses/{address}/transactions");
            for order in [Order::Asc, Order::Desc] {
                for (from, to) in chain.bounds() {
                    let (pagination, query) = SpendingChain::pagination(order, from, to);
                    let routed: Vec<AddressTransactionsContentInner> =
                        chain.rows(&path, &query).await;
                    assert!(!routed.is_empty(), "{address}?{query}");
                    assert_eq!(
                        routed,
                        unfiltered_rows(&chain, &address, &pagination).await,
                        "{address}?{query}"
                    );
                }
            }

            let [.., last] = chain.heights;
            let (_, query) = SpendingChain::pagination(Order::Asc, None, (last, None));
            let rows: Vec<AddressTransactionsContentInner> = chain.rows(&path, &query).await;
            assert_eq!(
                chain.names(rows.iter().map(|row| &row.tx_hash)),
                expected,
                "{address}"
            );
        }
    }

    /// A dependency tx in a block not tagged with the route's key produced no
    /// output of it: it is recorded as a miss and never read. The enterprise
    /// address tags its block with the payment credential, not the address.
    #[tokio::test]
    async fn addresses_transactions_never_read_a_dependency_in_an_untagged_block() {
        let chain = SpendingChain::new().await;
        let domain = chain.app.facade();
        let summary = domain.get_chain_summary().unwrap();
        let pagination = Pagination {
            order: Order::Desc,
            ..Default::default()
        };

        // the same block, the first one and the unknown hash are located; the
        // unknown hash, and the second block's tx where untagged, are skipped
        for (key, fetches, skips) in [
            (Either::Right(chain.address.clone()), 3, 2),
            (Either::Left(chain.payment.clone()), 4, 1),
        ] {
            let mut tagged = address_deps(&key);
            let rows = find_txs(
                &domain,
                &mut tagged,
                &key,
                &summary,
                &pagination,
                chain.spending.to_vec(),
            )
            .await
            .unwrap();
            assert_eq!((tagged.fetches(), tagged.skips()), (fetches, skips));
            let unowned = &tagged.held(&[chain.unowned])[&chain.unowned];
            assert_eq!(unowned.is_none(), key.is_right());

            let mut unfiltered = InputDeps::default();
            let expected = find_txs(
                &domain,
                &mut unfiltered,
                &key,
                &summary,
                &pagination,
                chain.spending.to_vec(),
            )
            .await
            .unwrap();
            assert_eq!(unfiltered.fetches(), 5);
            assert_eq!(rows, expected);
            assert_eq!(
                chain.names(rows.iter().map(|row| &row.tx_hash)),
                ["fail", "spend", "same_block"]
            );
        }
    }

    #[tokio::test]
    async fn addresses_transactions_happy_path() {
        let app = TestApp::new();
        let address = app.vectors().address.as_str();
        let path = format!("/addresses/{address}/transactions?page=1");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: Vec<AddressTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse address transactions");
    }

    /// A height past the tip: `from` there is an empty page, `to` there reads
    /// to the tip; `from` and `to` at the tip still hold the tip's block.
    #[tokio::test]
    async fn addresses_transactions_bounds_past_tip() {
        let app = TestApp::new();
        let address = app.vectors().address.as_str();
        let tip = app.tip_height().await;
        let get = |query: String| {
            let app = &app;
            async move {
                let path = format!("/addresses/{address}/transactions?{query}");
                let (status, bytes) = app.get_bytes(&path).await;
                assert_eq!(status, StatusCode::OK, "{query}");
                serde_json::from_slice::<Vec<AddressTransactionsContentInner>>(&bytes)
                    .expect("failed to parse address transactions")
            }
        };

        for order in ["asc", "desc"] {
            assert!(get(format!("from=99999999&order={order}")).await.is_empty());
            assert!(get(format!("from={}&order={order}", tip + 1))
                .await
                .is_empty());
            assert_eq!(
                get(format!("to=99999999&count=2&order={order}")).await,
                get(format!("count=2&order={order}")).await
            );
        }

        let at_tip = get(format!("from={tip}&to={tip}")).await;
        assert!(!at_tip.is_empty(), "the address has txs in the tip block");
        assert!(at_tip.iter().all(|x| x.block_height as u64 == tip));
        assert_eq!(get(format!("from={tip}")).await, at_tip);

        // synthetic heights start at 1, as Byron main blocks do: `from=0` is
        // all history
        let from_zero = get("from=0&count=2".to_string()).await;
        assert!(!from_zero.is_empty());
        assert_eq!(from_zero, get("count=2".to_string()).await);
    }

    #[tokio::test]
    async fn addresses_transactions_slot_constrained() {
        let app = TestApp::new();
        let address = app.vectors().address.as_str();
        let block = app.vectors().blocks.first().expect("missing block vectors");
        let path = format!(
            "/addresses/{address}/transactions?from={}&to={}",
            block.block_number, block.block_number
        );
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let items: Vec<AddressTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse address transactions");
        assert!(!items.is_empty());
        for item in items {
            assert!(block.tx_hashes.contains(&item.tx_hash));
        }
    }

    #[tokio::test]
    async fn addresses_transactions_paginated() {
        let app = TestApp::new();
        let address = app.vectors().address.as_str();
        let path_page_1 = format!("/addresses/{address}/transactions?page=1&count=2");
        let path_page_2 = format!("/addresses/{address}/transactions?page=2&count=2");

        let (status_1, bytes_1) = app.get_bytes(&path_page_1).await;
        let (status_2, bytes_2) = app.get_bytes(&path_page_2).await;

        assert_eq!(status_1, StatusCode::OK);
        assert_eq!(status_2, StatusCode::OK);

        let page_1: Vec<AddressTransactionsContentInner> =
            serde_json::from_slice(&bytes_1).expect("failed to parse transactions page 1");
        let page_2: Vec<AddressTransactionsContentInner> =
            serde_json::from_slice(&bytes_2).expect("failed to parse transactions page 2");

        assert_eq!(page_1.len(), 2);
        assert_eq!(page_2.len(), 2);

        let page_1_hashes: std::collections::HashSet<_> =
            page_1.into_iter().map(|x| x.tx_hash).collect();
        let page_2_hashes: std::collections::HashSet<_> =
            page_2.into_iter().map(|x| x.tx_hash).collect();
        assert!(page_1_hashes.is_disjoint(&page_2_hashes));
    }

    #[tokio::test]
    async fn addresses_transactions_order_asc() {
        let app = TestApp::new();
        let address = app.vectors().address.as_str();
        let path = format!("/addresses/{address}/transactions?order=asc&count=5");
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let asc: Vec<AddressTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse transactions asc");
        if asc.is_empty() {
            return;
        }
        let asc_pos: Vec<_> = asc.iter().map(|x| (x.block_height, x.tx_index)).collect();
        assert!(asc_pos.windows(2).all(|w| w[0] <= w[1]));
    }

    #[tokio::test]
    async fn addresses_transactions_order_desc() {
        let app = TestApp::new();
        let address = app.vectors().address.as_str();
        let path = format!("/addresses/{address}/transactions?order=desc&count=5");
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let desc: Vec<AddressTransactionsContentInner> =
            serde_json::from_slice(&bytes).expect("failed to parse transactions desc");
        if desc.is_empty() {
            return;
        }
        let desc_pos: Vec<_> = desc.iter().map(|x| (x.block_height, x.tx_index)).collect();
        assert!(desc_pos.windows(2).all(|w| w[0] >= w[1]));
    }

    #[tokio::test]
    async fn addresses_transactions_bad_request() {
        let app = TestApp::new();
        let path = format!("/addresses/{}/transactions", invalid_address());
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn addresses_transactions_not_found() {
        let app = TestApp::new();
        let path = format!("/addresses/{}/transactions", missing_address());
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn addresses_transactions_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let address = app.vectors().address.as_str();
        let path = format!("/addresses/{address}/transactions");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
