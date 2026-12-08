//! A windowed match walks only its window's entries, and answers what the
//! whole tag filtered to the window answers.

use std::sync::Arc;

use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use dolos_cardano::indexes::utxo_dimensions;
use dolos_core::{
    config::{CustomUtxo, MinikupoConfig},
    import::ImportExt as _,
    Domain, TxoRef,
};
use dolos_testing::{
    measured::MeasuredStores,
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig, SyntheticVectors},
    toy_domain::{FjallStores, MemoryStores, ToyDomain, ToyStores},
    utxo_with_value,
};
use http_body_util::BodyExt;
use pallas::{
    crypto::hash::Hash,
    ledger::{addresses::Address, primitives::conway::Value},
};
use serde_json::Value as Json;
use tower::util::ServiceExt;

use super::window::{refs_in_window, Budget, SlotWindow};

pub(super) struct Chain<B: ToyStores> {
    pub domain: ToyDomain<B>,
    pub router: Router,
    pub vectors: SyntheticVectors,
    /// The ref of the UTxO with no creation position, when the chain has one.
    pub positionless: Option<TxoRef>,
}

/// The first slot the preview genesis lets a synthetic chain start at.
fn min_slot() -> u64 {
    let domain = ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        dolos_cardano::CardanoLogicConfig::default(),
        None,
        None,
    );
    dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state())
        .expect("era summary")
        .epoch_start(2)
}

/// Blocks ten slots apart, three txs each. Every tx also pays the vector
/// address a second output, so one slot holds several outputs of each
/// pattern, at one tx index and at several.
pub(super) fn config(block_count: usize, asset_names: Vec<String>) -> SyntheticBlockConfig {
    let mut cfg = SyntheticBlockConfig {
        block_count,
        txs_per_block: 3,
        slot: min_slot(),
        slot_step: 10,
        asset_names_by_block: asset_names,
        ..Default::default()
    };
    let address = Address::from_bech32(&cfg.address)
        .expect("synthetic address")
        .to_vec();
    cfg.extra_outputs_by_block = vec![vec![vec![address]; 3]; block_count];
    cfg
}

pub(super) fn chain<B: ToyStores>(
    stores: B,
    cfg: SyntheticBlockConfig,
    positionless: bool,
) -> Chain<B> {
    let (blocks, vectors, mut chain_config) = build_synthetic_blocks(cfg);

    let positionless = positionless.then(|| {
        let txo = TxoRef(Hash::new([0xab; 32]), 0);
        let dolos_core::EraCbor(era, cbor) =
            utxo_with_value(vectors.address.clone(), Value::Coin(2_000_000));
        chain_config.custom_utxos.push(CustomUtxo {
            ref_: txo.clone(),
            era: Some(era),
            cbor,
        });
        txo
    });

    let domain = ToyDomain::with_stores(
        Arc::new(dolos_cardano::include::preview::load()),
        chain_config,
        None,
        None,
        stores,
    );
    domain
        .import_blocks(blocks)
        .expect("import synthetic blocks");

    let router = crate::build_router(
        MinikupoConfig::new("[::]:0".parse().expect("listen address")),
        domain.clone(),
    );

    Chain {
        domain,
        router,
        vectors,
        positionless,
    }
}

pub(super) async fn get(router: &Router, path: &str) -> (StatusCode, Vec<u8>) {
    let res = router
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, bytes.to_vec())
}

pub(super) async fn rows(router: &Router, path: &str) -> Vec<Json> {
    let (status, bytes) = get(router, path).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{path}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).expect("match rows")
}

fn slot_of(row: &Json) -> u64 {
    row["created_at"]["slot_no"].as_u64().expect("created slot")
}

/// The payment and stake key hashes of the vector address, hex.
pub(super) fn credentials(vectors: &SyntheticVectors) -> (String, String) {
    let Address::Shelley(address) = Address::from_bech32(&vectors.address).unwrap() else {
        panic!("the vector address is a Shelley address");
    };
    let payment = hex::encode(address.payment().as_hash());
    let stake = hex::encode(address.delegation().as_hash().expect("a stake part"));
    (payment, stake)
}

/// One pattern of each tag-backed kind.
pub(super) fn patterns(vectors: &SyntheticVectors) -> Vec<String> {
    let (payment, stake) = credentials(vectors);

    vec![
        vectors.address.clone(),
        vectors.stake_address.clone(),
        format!("{payment}/*"),
        format!("*/{stake}"),
        format!("{payment}/{stake}"),
        format!("{}.*", vectors.policy_id),
        format!("{}.{}", vectors.policy_id, vectors.asset_name_hex),
    ]
}

/// `created_after` and `created_before` around the vector blocks: on slots
/// holding several outputs, between blocks, empty, inverted and past either
/// end of the chain.
fn windows(vectors: &SyntheticVectors) -> Vec<(Option<u64>, Option<u64>)> {
    let slot = |block: usize| vectors.blocks[block].slot;
    let last = vectors.blocks.len() - 1;

    vec![
        (Some(slot(3)), Some(slot(6))),
        (Some(slot(3) + 1), Some(slot(6) - 1)),
        (Some(slot(4)), Some(slot(4))),
        (Some(slot(4) + 1), Some(slot(4) + 5)),
        (Some(slot(6)), Some(slot(3))),
        (Some(slot(last - 1)), None),
        (None, Some(slot(2))),
        (Some(slot(last) + 1), None),
        (None, Some(slot(0) - 1)),
        (Some(1), None),
    ]
}

pub(super) fn query(after: Option<u64>, before: Option<u64>) -> String {
    let mut parts = vec![];
    if let Some(after) = after {
        parts.push(format!("created_after={after}"));
    }
    if let Some(before) = before {
        parts.push(format!("created_before={before}"));
    }
    parts.join("&")
}

/// Every windowed request of `chain` answers the unwindowed answer filtered to
/// its window, row for row and in the same order.
async fn assert_windows_filter_the_whole_tag<B: ToyStores>(chain: &Chain<B>, patterns: &[String]) {
    for pattern in patterns {
        for order in ["most_recent_first", "oldest_first"] {
            let whole = rows(&chain.router, &format!("/matches/{pattern}?order={order}")).await;
            assert!(whole.len() > 3, "{pattern}: too few rows to window");

            for (after, before) in windows(&chain.vectors) {
                let path = format!("/matches/{pattern}?order={order}&{}", query(after, before));
                let expected: Vec<_> = whole
                    .iter()
                    .filter(|row| after.is_none_or(|after| slot_of(row) >= after))
                    .filter(|row| before.is_none_or(|before| slot_of(row) <= before))
                    .cloned()
                    .collect();

                assert_eq!(rows(&chain.router, &path).await, expected, "{path}");
            }
        }
    }
}

#[tokio::test]
async fn a_windowed_match_answers_the_whole_tag_filtered_to_the_window() {
    let chain = chain(MemoryStores::open(), config(10, vec![]), false);
    let patterns = patterns(&chain.vectors);

    let several = rows(
        &chain.router,
        &format!(
            "/matches/{}?{}",
            chain.vectors.address,
            query(
                Some(chain.vectors.blocks[4].slot),
                Some(chain.vectors.blocks[4].slot)
            )
        ),
    )
    .await;
    assert!(several.len() > 3, "a bound slot holds one output");

    assert_windows_filter_the_whole_tag(&chain, &patterns).await;
}

/// The window's edges may be given as points.
#[tokio::test]
async fn a_window_of_points_matches_a_window_of_slots() {
    let chain = chain(MemoryStores::open(), config(8, vec![]), false);
    let [first, last] = [&chain.vectors.blocks[2], &chain.vectors.blocks[5]];

    let by_slot = format!(
        "/matches/{}?{}",
        chain.vectors.stake_address,
        query(Some(first.slot), Some(last.slot))
    );
    let by_point = format!(
        "/matches/{}?created_after={}.{}&created_before={}.{}",
        chain.vectors.stake_address, first.slot, first.block_hash, last.slot, last.block_hash
    );

    let expected = rows(&chain.router, &by_slot).await;
    assert!(!expected.is_empty());
    assert_eq!(rows(&chain.router, &by_point).await, expected);
}

/// The fjall tags of one policy hold the keys of every asset name, and an
/// asset's tag holds the keys of every name that extends it, here sorted among
/// its own entries' slot bytes. The walk steps over them as a whole read does.
#[tokio::test]
async fn a_window_over_extended_asset_names_on_fjall() {
    // The extension's first bytes equal the high bytes of a synthetic slot.
    let short = "SYNTH".to_string();
    let long = format!("{short}\0\0\0\0\0\u{2}");
    let names = (0..10)
        .map(|block| {
            if block % 2 == 0 {
                short.clone()
            } else {
                long.clone()
            }
        })
        .collect();

    let chain = chain(FjallStores::open(), config(10, names), false);
    let policy = &chain.vectors.policy_id;
    let patterns = [
        format!("{policy}.*"),
        format!("{policy}.{}", hex::encode(&short)),
        format!("{policy}.{}", hex::encode(&long)),
    ];

    assert_windows_filter_the_whole_tag(&chain, &patterns).await;
}

/// A UTxO no block produced has no position: its entry sorts first in the tag
/// and the walk keeps it whatever the window, so a windowed request answers as
/// the unwindowed one does about it.
#[tokio::test]
async fn a_window_keeps_the_entries_with_no_position() {
    let chain = chain(MemoryStores::open(), config(6, vec![]), true);
    let positionless = chain.positionless.clone().unwrap();
    let address = Address::from_bech32(&chain.vectors.address)
        .unwrap()
        .to_vec();
    let slot = |block: usize| chain.vectors.blocks[block].slot;

    for (after, before) in [
        (Some(slot(2)), Some(slot(3))),
        (Some(slot(2)), None),
        (None, Some(slot(3))),
        (Some(slot(5) + 1), None),
    ] {
        let window = SlotWindow::new(after, before).unwrap();
        let refs = refs_in_window(
            chain.domain.state(),
            utxo_dimensions::ADDRESS,
            &address,
            window,
            &mut Budget::new(None),
        )
        .expect("windowed refs");
        assert!(refs.contains(&positionless), "{window:?}");

        let whole = get(
            &chain.router,
            &format!("/matches/{}", chain.vectors.address),
        )
        .await;
        let path = format!(
            "/matches/{}?{}",
            chain.vectors.address,
            query(after, before)
        );
        assert_eq!(get(&chain.router, &path).await, whole, "{path}");
    }
}

/// The tag entries and UTxOs a windowed match reads, over chains that differ
/// only in how many entries sit outside the window.
#[tokio::test]
async fn a_windowed_match_reads_only_its_window() {
    async fn work(block_count: usize) -> (usize, u64, u64) {
        let chain = chain(
            MeasuredStores::new(MemoryStores::open()),
            config(block_count, vec![]),
            false,
        );
        let middle = block_count / 2;
        let window = query(
            Some(chain.vectors.blocks[middle - 1].slot),
            Some(chain.vectors.blocks[middle + 1].slot),
        );
        let path = format!("/matches/{}?{window}", chain.vectors.stake_address);

        let counters = &chain.domain.state().counters;
        counters.reset();
        let rows = rows(&chain.router, &path).await;
        let work = counters.snapshot();

        (rows.len(), work.utxo_refs, work.utxo_reads)
    }

    let small = work(20).await;
    let large = work(200).await;

    // three blocks of three txs, each paying the stake address twice
    assert_eq!(small.0, 18);
    assert_eq!(small.2, 18, "UTxOs read outside the window");
    assert_eq!(small, large);
}
