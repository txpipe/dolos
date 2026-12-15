//! Every heavy match takes one walk over the sides its pattern and its
//! `policy_id` (and `asset_name`) filter name, reads its UTxOs from the
//! narrowest, and answers what the uncapped match answers. It is refused only
//! when every side is over the limit; `transaction_id` and `output_index` never
//! bound the walk.

use axum::http::StatusCode;
use dolos_testing::{metrics::MetricsRecorder, synthetic::SyntheticVectors, toy_domain::ToyStores};
use pallas::{
    crypto::hash::Hash,
    ledger::addresses::{Address, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart},
};
use serde_json::Value as Json;

use super::limit_tests::{assert_unread, capped, hint, measured, Measured, REFUSED};
use super::window_tests::{chain, config, credentials, get, patterns, query, rows, Chain};
use super::FIRST_PROBE;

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

/// A pattern under the limit whose filter names a narrower side reads only
/// that side's UTxOs, with the cap on or off, and answers the uncapped rows.
#[tokio::test]
async fn a_match_under_the_limit_reads_only_its_narrowest_side() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let roomy = capped(&chain, 1_000_000, &recorder);
    let policy = &chain.vectors.policy_id;
    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;

    for pattern in address_patterns(&chain.vectors) {
        let whole = rows(&uncapped, &format!("/matches/{pattern}")).await;
        assert!(whole.len() as u64 > policy_size, "{pattern}: not wider");
        let expected: Vec<_> = whole
            .into_iter()
            .filter(|row| {
                row["value"]["assets"]
                    .as_object()
                    .is_some_and(|assets| assets.keys().any(|key| key.starts_with(policy.as_str())))
            })
            .collect();
        assert!(!expected.is_empty(), "{pattern}: no rows");

        let path = format!("/matches/{pattern}?policy_id={policy}");
        for router in [&uncapped, &roomy] {
            let (status, body, work) = measured(&chain, router, &path).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert_eq!(body, serde_json::Value::Array(expected.clone()), "{path}");
            assert_eq!(work.utxo_reads, policy_size, "{path}: UTxOs read");
        }
    }
}

/// `transaction_id` and `output_index` are checked on the outputs read and
/// never bound the walk: over the limit with no narrower side the match is
/// refused unread, within it it answers the uncapped rows.
#[tokio::test]
async fn a_transaction_filter_does_not_bound_the_walk() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let over = capped(&chain, 1, &recorder);
    let tx = &chain.vectors.blocks[2].tx_hashes[0];

    for pattern in address_patterns(&chain.vectors) {
        let size = rows(&uncapped, &format!("/matches/{pattern}")).await.len() as u64;
        let within = capped(&chain, size, &recorder);

        let mut answered = 0;
        for filter in [
            format!("transaction_id={tx}"),
            format!("transaction_id={tx}&output_index=0"),
            format!("transaction_id={tx}&output_index=9"),
        ] {
            let path = format!("/matches/{pattern}?{filter}");
            let (status, body, work) = measured(&chain, &over, &path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(body, hint(1), "{path}");
            assert_unread(&work, &path);

            let expected = rows(&uncapped, &path).await;
            answered += expected.len();
            assert_eq!(rows(&within, &path).await, expected, "{path}");
        }
        assert!(answered > 0, "{pattern}: no rows");
    }
}

/// Answered matches count no refusal; refused ones count one each, as before.
#[tokio::test]
async fn a_match_its_filter_narrows_is_not_counted_as_refused() {
    let chain = chain(Measured::open(), config(4, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let policy = &chain.vectors.policy_id;
    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;
    let router = capped(&chain, policy_size, &recorder);
    let pattern = &chain.vectors.address;
    let tx = &chain.vectors.blocks[1].tx_hashes[0];

    let path = format!("/matches/{pattern}?policy_id={policy}");
    assert_eq!(get(&router, &path).await.0, StatusCode::OK);
    assert!(recorder.points_of(REFUSED).is_empty());

    let path = format!("/matches/{pattern}?transaction_id={tx}");
    assert_eq!(get(&router, &path).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        recorder.points_of(REFUSED),
        [format!("{REFUSED}{{surface=minikupo}} 1")]
    );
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

/// The rows of `rows` holding an asset of `policy`.
fn holding(rows: Vec<Json>, policy: &str) -> Vec<Json> {
    rows.into_iter()
        .filter(|row| {
            row["value"]["assets"]
                .as_object()
                .is_some_and(|assets| assets.keys().any(|key| key.starts_with(policy)))
        })
        .collect()
}

/// With the cap off, a narrow pattern's broad filter side is walked only as
/// far as the race needs, not read whole.
#[tokio::test]
async fn a_match_with_the_cap_off_reads_its_broad_side_only_as_far_as_the_narrowest() {
    let chain = chain(Measured::open(), config(40, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let roomy = capped(&chain, 1_000_000, &recorder);
    let policy = &chain.vectors.policy_id;
    let pattern = &chain.vectors.account_addresses[1];

    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;
    assert!(policy_size > 4 * FIRST_PROBE, "policy {policy_size}");
    let expected = holding(
        rows(&uncapped, &format!("/matches/{pattern}")).await,
        policy,
    );
    assert_eq!(expected.len(), 1, "{pattern}");

    let path = format!("/matches/{pattern}?policy_id={policy}");
    for router in [&uncapped, &roomy] {
        let (status, body, work) = measured(&chain, router, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body, Json::Array(expected.clone()), "{path}");
        assert_eq!(work.utxo_reads, 1, "{path}: UTxOs read");
        assert!(
            work.utxo_refs <= 2 * FIRST_PROBE,
            "{path}: {} tag entries read",
            work.utxo_refs
        );
    }
}

/// A narrow side past the first probe finishes in a later round of the race,
/// and the broad side is still walked only about as far as the narrow one.
#[tokio::test]
async fn a_narrow_side_past_the_first_probe_still_bounds_the_broad_side() {
    let mut cfg = config(100, vec![]);
    let Address::Shelley(vector) = Address::from_bech32(&cfg.address).unwrap() else {
        panic!("the vector address is a Shelley address");
    };
    let wallet = ShelleyAddress::new(
        vector.network(),
        ShelleyPaymentPart::Key(Hash::new([0x96; 28])),
        ShelleyDelegationPart::Key(Hash::new([0x95; 28])),
    );
    // Each tx of the first three blocks pays the wallet three outputs with no
    // asset.
    for txs in cfg.extra_outputs_by_block.iter_mut().take(3) {
        for outputs in txs {
            outputs.extend(vec![wallet.to_vec(); 3]);
        }
    }

    let chain = chain(Measured::open(), cfg, false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let roomy = capped(&chain, 1_000_000, &recorder);
    let policy = &chain.vectors.policy_id;
    let pattern = Address::Shelley(wallet).to_bech32().unwrap();

    let narrow = rows(&uncapped, &format!("/matches/{pattern}")).await.len() as u64;
    let broad = rows(&uncapped, &format!("/matches/{policy}.*")).await.len() as u64;
    assert!(narrow > FIRST_PROBE, "wallet {narrow}");
    assert!(broad > 8 * narrow, "policy {broad}, wallet {narrow}");

    // The wallet holds none of the policy: every UTxO read from its side is
    // dropped by the filter.
    let expected = holding(
        rows(&uncapped, &format!("/matches/{pattern}")).await,
        policy,
    );
    assert!(expected.is_empty(), "{pattern}");

    let path = format!("/matches/{pattern}?policy_id={policy}");
    for router in [&uncapped, &roomy] {
        let (status, body, work) = measured(&chain, router, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body, Json::Array(expected.clone()), "{path}");
        assert_eq!(work.utxo_reads, narrow, "{path}: UTxOs read");
        assert!(
            work.utxo_refs <= 2 * 4 * narrow,
            "{path}: {} tag entries read",
            work.utxo_refs
        );
    }
}

/// With the filter's side over the limit, a pattern side within it bounds the
/// match.
#[tokio::test]
async fn a_narrow_pattern_answers_though_its_filter_side_is_over_the_limit() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let router = capped(&chain, 1, &recorder);
    let policy = &chain.vectors.policy_id;
    let pattern = &chain.vectors.account_addresses[1];

    assert_eq!(
        get(&router, &format!("/matches/{policy}.*")).await.0,
        StatusCode::BAD_REQUEST
    );
    let path = format!("/matches/{pattern}?policy_id={policy}");
    let expected = rows(&uncapped, &path).await;
    assert_eq!(expected.len(), 1, "{path}");

    let (status, body, work) = measured(&chain, &router, &path).await;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
    assert_eq!(body, Json::Array(expected), "{path}");
    assert_eq!(work.utxo_reads, 1, "{path}: UTxOs read");
}

/// Outputs read from the filter's side are checked against the pattern. A
/// stranger address wider than the policy, holding none of it, answers no
/// row; nor does the policy's pattern filtered by a policy only another
/// output holds.
#[tokio::test]
async fn outputs_read_from_the_filter_side_are_checked_against_the_pattern() {
    let mut cfg = config(6, vec![]);
    let Address::Shelley(vector) = Address::from_bech32(&cfg.address).unwrap() else {
        panic!("the vector address is a Shelley address");
    };
    let stranger = ShelleyAddress::new(
        vector.network(),
        ShelleyPaymentPart::Key(Hash::new([0x99; 28])),
        ShelleyDelegationPart::Key(Hash::new([0x98; 28])),
    );
    // Each tx pays the stranger three outputs with no asset.
    for txs in &mut cfg.extra_outputs_by_block {
        for outputs in txs {
            outputs.extend(vec![stranger.to_vec(); 3]);
        }
    }
    // The last tx of the first block mints only another policy.
    let other_policy = [0x97; 28];
    let mint = |policy: [u8; 28], name: &str| vec![(policy, name.to_string(), 1)];
    cfg.mints_by_block = vec![vec![
        mint(cfg.policy_id, &cfg.asset_name),
        mint(cfg.policy_id, &cfg.asset_name),
        mint(other_policy, "OTHER"),
    ]];

    let chain = chain(Measured::open(), cfg, false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let roomy = capped(&chain, 1_000_000, &recorder);
    let policy = &chain.vectors.policy_id;
    let other = hex::encode(other_policy);

    let policy_size = rows(&uncapped, &format!("/matches/{policy}.*")).await.len();
    assert!(policy_size > 0);
    assert_eq!(
        rows(&uncapped, &format!("/matches/{other}.*")).await.len(),
        1
    );

    let payment = hex::encode(stranger.payment().as_hash());
    let stake = hex::encode(stranger.delegation().as_hash().unwrap());
    let stake_address = Address::Stake(stranger.clone().try_into().unwrap())
        .to_bech32()
        .unwrap();
    for pattern in [
        Address::Shelley(stranger).to_bech32().unwrap(),
        stake_address,
        format!("{payment}/*"),
        format!("*/{stake}"),
        format!("{payment}/{stake}"),
    ] {
        let whole = rows(&uncapped, &format!("/matches/{pattern}")).await;
        assert!(whole.len() > policy_size, "{pattern}: not wider");
        assert!(holding(whole, policy).is_empty(), "{pattern}");

        let path = format!("/matches/{pattern}?policy_id={policy}");
        for router in [&uncapped, &roomy] {
            assert_eq!(rows(router, &path).await, Vec::<Json>::new(), "{path}");
        }
    }

    for pattern in [
        format!("{policy}.*"),
        format!("{policy}.{}", chain.vectors.asset_name_hex),
    ] {
        let path = format!("/matches/{pattern}?policy_id={other}");
        for router in [&uncapped, &roomy] {
            assert_eq!(rows(router, &path).await, Vec::<Json>::new(), "{path}");
        }
    }
}
