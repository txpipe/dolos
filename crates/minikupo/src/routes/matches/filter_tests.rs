//! A heavy match whose pattern's tags are over `max_match_items` is bounded
//! by its `transaction_id` or `policy_id` (and `asset_name`) filter instead,
//! and answers what the uncapped match answers. It is refused only when every
//! side it can be read from is over the limit.

use axum::http::StatusCode;
use dolos_testing::{metrics::MetricsRecorder, synthetic::SyntheticVectors, toy_domain::ToyStores};
use pallas::{
    crypto::hash::Hash,
    ledger::addresses::{Address, ShelleyAddress, ShelleyPaymentPart},
};

use super::limit_tests::{assert_unread, capped, hint, measured, Measured, REFUSED};
use super::window_tests::{chain, config, credentials, get, patterns, query, rows, Chain};

/// The address patterns of the vector address: full, stake, payment,
/// delegation and the pair.
fn address_patterns(vectors: &SyntheticVectors) -> Vec<String> {
    patterns(vectors)
        .into_iter()
        .filter(|pattern| !pattern.starts_with(&vectors.policy_id))
        .collect()
}

fn asset_filters(vectors: &SyntheticVectors) -> [String; 2] {
    let policy = &vectors.policy_id;
    [
        format!("policy_id={policy}"),
        format!("policy_id={policy}&asset_name={}", vectors.asset_name_hex),
    ]
}

/// The soak's request: a script address holding more than the default limit
/// of live outputs, a handful of them carrying one asset. Filtered by that
/// asset or its policy it answers the uncapped rows; unfiltered it is still
/// refused, reading no UTxO and no block.
#[tokio::test]
async fn a_filtered_match_over_the_default_limit_answers_the_uncapped_rows() {
    let blocks = 12;
    let mut cfg = config(blocks, vec![]);
    let Address::Shelley(key_address) = Address::from_bech32(&cfg.address).unwrap() else {
        panic!("the vector address is a Shelley address");
    };
    let script = ShelleyAddress::new(
        key_address.network(),
        ShelleyPaymentPart::Script(Hash::new([0xe1; 28])),
        key_address.delegation().clone(),
    );
    cfg.address = Address::Shelley(script.clone()).to_bech32().unwrap();
    // Each tx pays the script 280 outputs with no asset: over 10,000 in all.
    cfg.extra_outputs_by_block = vec![vec![vec![script.to_vec(); 280]; 3]; blocks];
    // Only three blocks carry the asset, once per tx.
    cfg.ada_only_by_block = (0..blocks)
        .map(|block| ![2, 5, 9].contains(&block))
        .collect();

    let chain = chain(Measured::open(), cfg, false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let (payment, _) = credentials(&chain.vectors);
    let script_pattern = format!("{payment}/*");

    let whole = rows(&uncapped, &format!("/matches/{script_pattern}")).await;
    assert!(whole.len() > 10_000, "{} outputs", whole.len());

    for pattern in address_patterns(&chain.vectors) {
        for filter in asset_filters(&chain.vectors) {
            let path = format!("/matches/{pattern}?{filter}");
            let expected = rows(&uncapped, &path).await;
            assert!(!expected.is_empty(), "{path}: no rows");
            assert!(expected.len() <= 9, "{path}: {} rows", expected.len());

            let (status, body, work) = measured(&chain, &chain.router, &path).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert_eq!(body, serde_json::Value::Array(expected), "{path}");
            assert!(
                work.utxo_reads <= 9,
                "{path}: {} UTxOs read",
                work.utxo_reads
            );
        }

        let path = format!("/matches/{pattern}");
        let (status, body, work) = measured(&chain, &chain.router, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body, hint(10_000), "{path}");
        assert_unread(&work, &path);
    }

    assert_eq!(
        get(&chain.router, &format!("/matches/{script_pattern}"))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
}

/// With the pattern over the limit, the asset filter's tag bounds the match
/// while it is within the limit; with both over, the match is refused unread.
#[tokio::test]
async fn an_asset_filter_bounds_a_match_until_its_tag_is_over_too() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);

    let policy = &chain.vectors.policy_id;
    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;
    let within = capped(&chain, policy_size, &recorder);
    let over = capped(&chain, policy_size - 1, &recorder);

    for pattern in address_patterns(&chain.vectors) {
        let size = rows(&uncapped, &format!("/matches/{pattern}")).await.len() as u64;
        assert!(size > policy_size, "{pattern}: not over the asset's tag");
        assert_eq!(
            get(&within, &format!("/matches/{pattern}")).await.0,
            StatusCode::BAD_REQUEST,
            "{pattern}"
        );

        for filter in asset_filters(&chain.vectors) {
            let path = format!("/matches/{pattern}?{filter}");
            let expected = rows(&uncapped, &path).await;
            assert!(!expected.is_empty(), "{path}: no rows");

            let (status, _, work) = measured(&chain, &within, &path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert_eq!(work.utxo_reads, policy_size, "{path}: UTxOs read");
            assert_eq!(rows(&within, &path).await, expected, "{path}");

            let (status, body, work) = measured(&chain, &over, &path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(body, hint(policy_size - 1), "{path}");
            assert_unread(&work, &path);
        }
    }
}

/// A window narrows the filter's tag as it narrows the pattern's: the asset's
/// tag over the limit as a whole bounds the match inside a window.
#[tokio::test]
async fn a_window_narrows_the_filter_tag() {
    let chain = chain(Measured::open(), config(10, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let slot = |block: usize| chain.vectors.blocks[block].slot;
    let window = query(Some(slot(3)), Some(slot(4)));

    let policy = &chain.vectors.policy_id;
    let in_window = rows(&uncapped, &format!("/matches/{policy}.*?{window}")).await;
    let limit = in_window.len() as u64;
    let router = capped(&chain, limit, &recorder);
    assert_eq!(
        get(&router, &format!("/matches/{policy}.*")).await.0,
        StatusCode::BAD_REQUEST
    );

    for pattern in address_patterns(&chain.vectors) {
        for filter in asset_filters(&chain.vectors) {
            let path = format!("/matches/{pattern}?{filter}");
            assert_eq!(
                get(&router, &path).await.0,
                StatusCode::BAD_REQUEST,
                "{path}"
            );

            let path = format!("{path}&{window}");
            let expected = rows(&uncapped, &path).await;
            assert!(!expected.is_empty(), "{path}: no rows");
            assert_eq!(rows(&router, &path).await, expected, "{path}");
        }
    }
}

/// A `transaction_id` filter bounds the match by that transaction's outputs,
/// with or without `output_index`, inside or outside a window.
#[tokio::test]
async fn a_transaction_filter_bounds_a_match_over_the_limit() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let router = capped(&chain, 1, &recorder);
    let block = &chain.vectors.blocks[2];
    let tx = &block.tx_hashes[0];

    for pattern in address_patterns(&chain.vectors) {
        assert_eq!(
            get(&router, &format!("/matches/{pattern}")).await.0,
            StatusCode::BAD_REQUEST,
            "{pattern}"
        );

        let mut answered = 0;
        for filter in [
            format!("transaction_id={tx}"),
            format!("transaction_id={tx}&output_index=0"),
            format!("transaction_id={tx}&output_index=1"),
            format!("transaction_id={tx}&output_index=9"),
            format!("transaction_id={tx}&{}", query(Some(block.slot), None)),
            format!("transaction_id={tx}&{}", query(Some(block.slot + 1), None)),
            format!("transaction_id={tx}&policy_id={}", chain.vectors.policy_id),
        ] {
            let path = format!("/matches/{pattern}?{filter}");
            let expected = rows(&uncapped, &path).await;
            answered += expected.len();
            assert_eq!(rows(&router, &path).await, expected, "{path}");
        }
        assert!(answered > 3, "{pattern}: too few rows");

        // An output reference the archive does not hold is still looked up.
        let unknown = "ab".repeat(32);
        let path = format!("/matches/{pattern}?transaction_id={unknown}&output_index=0");
        assert!(rows(&router, &path).await.is_empty(), "{path}");
    }
}

/// A transaction the archive does not hold cannot list its outputs, so it
/// bounds nothing: the match falls back to its other filters.
#[tokio::test]
async fn an_unknown_transaction_falls_back_to_the_other_filters() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let policy = &chain.vectors.policy_id;
    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;
    let router = capped(&chain, policy_size, &recorder);
    let unknown = "ab".repeat(32);
    let pattern = &chain.vectors.address;

    let path = format!("/matches/{pattern}?transaction_id={unknown}");
    assert_eq!(
        get(&router, &path).await.0,
        StatusCode::BAD_REQUEST,
        "{path}"
    );

    let path = format!("{path}&policy_id={policy}");
    let (status, body, _) = measured(&chain, &router, &path).await;
    assert_eq!(status, StatusCode::OK, "{path}");
    assert_eq!(body, serde_json::json!([]), "{path}");
}

/// Answered matches count no refusal; refused ones count one each, as before.
#[tokio::test]
async fn a_bounded_match_is_not_counted_as_refused() {
    let chain = chain(Measured::open(), config(4, vec![]), false);
    let recorder = MetricsRecorder::default();
    let router = capped(&chain, 1, &recorder);
    let pattern = &chain.vectors.address;
    let tx = &chain.vectors.blocks[1].tx_hashes[0];

    let path = format!("/matches/{pattern}?transaction_id={tx}");
    assert_eq!(get(&router, &path).await.0, StatusCode::OK);
    assert!(recorder.points_of(REFUSED).is_empty());

    let path = format!("/matches/{pattern}?policy_id={}", chain.vectors.policy_id);
    assert_eq!(get(&router, &path).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        recorder.points_of(REFUSED),
        [format!("{REFUSED}{{surface=minikupo}} 1")]
    );
}

/// A transaction that failed its scripts created only its collateral return,
/// numbered after its regular outputs: its `transaction_id` bounds the match
/// by that output.
#[tokio::test]
async fn a_transaction_filter_reaches_a_failed_transaction_collateral_return() {
    let mut cfg = config(6, vec![]);
    cfg.invalid_txs_by_block = vec![vec![], vec![], vec![1]];
    cfg.collateral_return_address = Some(Address::from_bech32(&cfg.address).unwrap().to_vec());
    let chain = chain(Measured::open(), cfg, false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let router = capped(&chain, 1, &recorder);
    let tx = &chain.vectors.blocks[2].tx_hashes[1];

    for pattern in address_patterns(&chain.vectors) {
        assert_eq!(
            get(&router, &format!("/matches/{pattern}")).await.0,
            StatusCode::BAD_REQUEST,
            "{pattern}"
        );

        let path = format!("/matches/{pattern}?transaction_id={tx}");
        let expected = rows(&uncapped, &path).await;
        let indexes: Vec<_> = expected.iter().map(|row| &row["output_index"]).collect();
        assert_eq!(indexes, [&serde_json::json!(2)], "{path}");
        assert_eq!(rows(&router, &path).await, expected, "{path}");
    }
}

/// A chain whose blocks each mint their own asset name under one policy, so
/// the asset's tag is narrower than the policy's.
fn named_assets_chain(blocks: usize) -> (Chain<Measured>, Vec<String>) {
    let names: Vec<String> = (0..blocks).map(|block| format!("ASSET{block}")).collect();
    let chain = chain(Measured::open(), config(blocks, names.clone()), false);
    let names = names.iter().map(hex::encode).collect();
    (chain, names)
}

/// An `asset_name` filter walks the asset's tag, not its policy's: with the
/// policy over the limit and the asset within it, the match answers.
#[tokio::test]
async fn an_asset_name_filter_walks_the_asset_tag_not_the_policy_tag() {
    let (chain, names) = named_assets_chain(6);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let policy = &chain.vectors.policy_id;
    let name = &names[2];

    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;
    let asset_size = rows(&uncapped, &format!("/matches/{policy}.{name}"))
        .await
        .len() as u64;
    assert!(
        0 < asset_size && asset_size < policy_size,
        "asset {asset_size}, policy {policy_size}"
    );
    let router = capped(&chain, asset_size, &recorder);

    let mut patterns = address_patterns(&chain.vectors);
    patterns.push(format!("{policy}.*"));

    for pattern in patterns {
        let path = format!("/matches/{pattern}?policy_id={policy}");
        assert_eq!(
            get(&router, &path).await.0,
            StatusCode::BAD_REQUEST,
            "{path}"
        );

        let path = format!("{path}&asset_name={name}");
        let expected = rows(&uncapped, &path).await;
        assert!(!expected.is_empty(), "{path}: no rows");

        let (status, body, work) = measured(&chain, &router, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body, serde_json::Value::Array(expected), "{path}");
        assert_eq!(work.utxo_reads, asset_size, "{path}: UTxOs read");
    }
}

/// An asset pattern over the limit is bounded by its `transaction_id`
/// filter, and keeps only the outputs that hold its policy or asset.
#[tokio::test]
async fn a_transaction_filter_bounds_an_asset_pattern_over_the_limit() {
    let (chain, names) = named_assets_chain(6);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let router = capped(&chain, 1, &recorder);
    let policy = &chain.vectors.policy_id;
    let tx = &chain.vectors.blocks[2].tx_hashes[0];

    for (pattern, answers) in [
        (format!("{policy}.*"), true),
        (format!("{policy}.{}", names[2]), true),
        (format!("{policy}.{}", names[3]), false),
    ] {
        assert_eq!(
            get(&router, &format!("/matches/{pattern}")).await.0,
            StatusCode::BAD_REQUEST,
            "{pattern}"
        );

        for filter in [
            format!("transaction_id={tx}"),
            format!("transaction_id={tx}&output_index=0"),
        ] {
            let path = format!("/matches/{pattern}?{filter}");
            let expected = rows(&uncapped, &path).await;
            assert_eq!(!expected.is_empty(), answers, "{path}: {expected:?}");
            assert_eq!(rows(&router, &path).await, expected, "{path}");
        }
    }
}
