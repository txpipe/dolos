//! A heavy match whose index walk finds more than `max_match_items` entries is
//! refused before any UTxO or block is read; at or under the limit it answers
//! as an uncapped match does.

use std::sync::{Arc, Mutex};

use axum::{http::StatusCode, Router};
use dolos_core::{config::MinikupoConfig, Domain};
use dolos_testing::{
    measured::{MeasuredStores, WorkSnapshot},
    metrics::MetricsRecorder,
    toy_domain::{MemoryStores, ToyStores},
};
use pallas::{
    crypto::hash::Hash,
    ledger::addresses::{Address, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart},
};
use serde_json::Value as Json;

use dolos_cardano::indexes::utxo_dimensions;

use super::window::{refs_in_window, Budget, SlotWindow};
use super::window_tests::{chain, config, credentials, get, patterns, query, rows, Chain};

pub(super) type Measured = MeasuredStores<MemoryStores>;

pub(super) const REFUSED: &str = "dolos.minikupo.match.refused";

/// A router over `chain` whose matches stop at `limit` (`0` disables), with
/// its metrics on `recorder`.
pub(super) fn capped<B: ToyStores>(
    chain: &Chain<B>,
    limit: u64,
    recorder: &MetricsRecorder,
) -> Router {
    let config =
        MinikupoConfig::new("[::]:0".parse().expect("listen address")).with_max_match_items(limit);
    crate::test_support::router(chain.domain.clone(), config, recorder)
}

pub(super) fn hint(limit: u64) -> Json {
    serde_json::json!({
        "hint": format!(
            "This pattern matches more than {limit} outputs, this node's limit. Narrow it with \
             created_after and created_before (slot windows), or use a more specific pattern."
        )
    })
}

/// What `path` answers on `router`, and the store work it took.
pub(super) async fn measured(
    chain: &Chain<Measured>,
    router: &Router,
    path: &str,
) -> (StatusCode, Json, WorkSnapshot) {
    let counters = &chain.domain.state().counters;
    counters.reset();
    let (status, bytes) = get(router, path).await;
    let work = counters.snapshot();
    let body = serde_json::from_slice(&bytes).expect("a JSON body");
    (status, body, work)
}

pub(super) fn assert_unread(work: &WorkSnapshot, path: &str) {
    assert_eq!(work.utxo_reads, 0, "{path}: UTxOs read");
    assert_eq!(work.block_reads, 0, "{path}: blocks read");
    assert_eq!(work.exact_lookups, 0, "{path}: tx or block lookups");
}

/// Every tag-backed pattern: at its own size it answers as with no cap, and
/// one under it is refused having read the limit plus one tag entry.
#[tokio::test]
async fn a_match_at_the_limit_answers_and_one_entry_over_is_refused_unread() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);

    for pattern in patterns(&chain.vectors) {
        let path = format!("/matches/{pattern}");
        let whole = rows(&uncapped, &path).await;
        let size = whole.len() as u64;
        assert!(size > 3, "{pattern}: too few rows");

        let at_limit = capped(&chain, size, &recorder);
        assert_eq!(rows(&at_limit, &path).await, whole, "{path} at its size");

        let limit = size - 1;
        let over = capped(&chain, limit, &recorder);
        let (status, body, work) = measured(&chain, &over, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body, hint(limit), "{path}");
        assert_unread(&work, &path);

        // A single tag is read only up to one entry past the limit.
        if !pattern.contains('/') {
            assert_eq!(work.utxo_refs, size, "{path}: tag entries read");

            let small = capped(&chain, 5, &recorder);
            let (status, _, work) = measured(&chain, &small, &path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(work.utxo_refs, 6, "{path}: tag entries read");
        }
    }
}

/// The cap counts entries in the requested window, so narrowing the window
/// answers what the uncapped match answers for it.
#[tokio::test]
async fn a_window_under_the_limit_answers() {
    let chain = chain(Measured::open(), config(10, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let slot = |block: usize| chain.vectors.blocks[block].slot;

    for pattern in patterns(&chain.vectors) {
        let window = query(Some(slot(3)), Some(slot(4)));
        let windowed = rows(&uncapped, &format!("/matches/{pattern}?{window}")).await;
        let whole = rows(&uncapped, &format!("/matches/{pattern}")).await;
        assert!(
            windowed.len() < whole.len(),
            "{pattern}: the window is the whole tag"
        );

        let router = capped(&chain, windowed.len() as u64, &recorder);
        let (status, _, work) = measured(&chain, &router, &format!("/matches/{pattern}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{pattern}");
        assert_unread(&work, &pattern);

        for window in [
            window,
            query(Some(slot(8)), None),
            query(None, Some(slot(1))),
        ] {
            let path = format!("/matches/{pattern}?{window}");
            let expected = rows(&uncapped, &path).await;
            assert_eq!(rows(&router, &path).await, expected, "{path}");
        }
    }
}

/// A window is no way around the cap: one entry over the limit inside the
/// window is refused before any UTxO or block is read.
#[tokio::test]
async fn a_window_over_the_limit_is_refused_unread() {
    let chain = chain(Measured::open(), config(10, vec![]), false);
    let recorder = MetricsRecorder::default();
    let uncapped = capped(&chain, 0, &recorder);
    let slot = |block: usize| chain.vectors.blocks[block].slot;

    for pattern in patterns(&chain.vectors) {
        for window in [
            query(Some(slot(3)), Some(slot(4))),
            query(Some(slot(8)), None),
            query(None, Some(slot(1))),
        ] {
            let path = format!("/matches/{pattern}?{window}");
            let size = rows(&uncapped, &path).await.len() as u64;
            assert!(size > 1, "{path}: too few rows");

            let at_limit = capped(&chain, size, &recorder);
            assert_eq!(
                rows(&at_limit, &path).await,
                rows(&uncapped, &path).await,
                "{path} at its size"
            );

            let limit = size - 1;
            let over = capped(&chain, limit, &recorder);
            let (status, body, work) = measured(&chain, &over, &path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(body, hint(limit), "{path}");
            assert_unread(&work, &path);
        }
    }
}

/// `0` serves every match, as the default does on a chain under it.
#[tokio::test]
async fn zero_disables_the_cap() {
    let chain = chain(Measured::open(), config(6, vec![]), false);
    let recorder = MetricsRecorder::default();
    let disabled = capped(&chain, 0, &recorder);
    let tiny = capped(&chain, 1, &recorder);

    let patterns = patterns(&chain.vectors);
    for pattern in &patterns {
        let path = format!("/matches/{pattern}");
        assert_eq!(get(&tiny, &path).await.0, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(
            rows(&disabled, &path).await,
            rows(&chain.router, &path).await,
            "{path}"
        );
    }

    assert_eq!(
        recorder.points_of(REFUSED),
        [format!("{REFUSED}{{surface=minikupo}} {}", patterns.len())]
    );
}

/// A ref the walk meets twice takes one from the budget: a window from slot 0
/// (a point at a slot-0 block) meets the UTxOs with no creation position in
/// its first read and again in its walk.
#[test]
fn a_ref_met_twice_is_counted_once() {
    let chain = chain(Measured::open(), config(4, vec![]), true);
    let address = Address::from_bech32(&chain.vectors.address)
        .unwrap()
        .to_vec();
    let window = SlotWindow {
        after: Some(0),
        before: None,
    };
    let walk = |budget: &mut Budget| {
        refs_in_window(
            chain.domain.state(),
            utxo_dimensions::ADDRESS,
            &address,
            window,
            budget,
        )
        .expect("windowed refs")
    };

    let all = walk(&mut Budget::new(None));
    assert!(all.contains(chain.positionless.as_ref().unwrap()));

    let mut budget = Budget::new(Some(all.len() as u64));
    assert_eq!(walk(&mut budget), all);
    assert!(!budget.over(), "a ref counted twice");
}

/// Output-reference patterns are point lookups and never refused.
#[tokio::test]
async fn output_reference_patterns_are_never_capped() {
    let chain = chain(Measured::open(), config(3, vec![]), false);
    let recorder = MetricsRecorder::default();
    let router = capped(&chain, 1, &recorder);
    let tx = &chain.vectors.blocks[1].tx_hashes[0];

    let every = rows(&router, &format!("/matches/*@{tx}")).await;
    assert!(every.len() > 1, "the tx has one output");
    assert_eq!(rows(&router, &format!("/matches/0@{tx}")).await.len(), 1);
    assert!(recorder.points_of(REFUSED).is_empty());
}

/// An address with the vector address's credentials but one of them swapped
/// for another key's.
fn sibling(vectors_address: &str, swap_payment: bool) -> Vec<u8> {
    let Address::Shelley(address) = Address::from_bech32(vectors_address).unwrap() else {
        panic!("the vector address is a Shelley address");
    };
    let other = Hash::new([0x5a; 28]);
    let (payment, delegation) = if swap_payment {
        (ShelleyPaymentPart::Key(other), address.delegation().clone())
    } else {
        (address.payment().clone(), ShelleyDelegationPart::Key(other))
    };
    ShelleyAddress::new(address.network(), payment, delegation).to_vec()
}

/// A payment and delegation pair where one credential's tag is over the limit
/// and the other's is not answers as uncapped: the smaller tag bounds the
/// match. Both over is refused.
#[tokio::test]
async fn a_credential_pair_is_bounded_by_its_smaller_tag() {
    for swap_payment in [false, true] {
        let mut cfg = config(6, vec![]);
        let vector = Address::from_bech32(&cfg.address).unwrap().to_vec();
        let extra = sibling(&cfg.address, swap_payment);
        // Each tx pays the vector address once more and the sibling three times.
        cfg.extra_outputs_by_block =
            vec![vec![vec![vector, extra.clone(), extra.clone(), extra]; 3]; 6];
        let chain = chain(Measured::open(), cfg, false);
        let recorder = MetricsRecorder::default();
        let uncapped = capped(&chain, 0, &recorder);

        let (payment, stake) = credentials(&chain.vectors);
        let pair = format!("/matches/{payment}/{stake}");
        let (larger, smaller) = if swap_payment {
            (
                format!("/matches/*/{stake}"),
                format!("/matches/{payment}/*"),
            )
        } else {
            (
                format!("/matches/{payment}/*"),
                format!("/matches/*/{stake}"),
            )
        };

        let expected = rows(&uncapped, &pair).await;
        let smaller_size = rows(&uncapped, &smaller).await.len() as u64;
        assert!(rows(&uncapped, &larger).await.len() as u64 > smaller_size);
        assert!(expected.len() > 3, "{pair}: too few rows");

        let router = capped(&chain, smaller_size, &recorder);
        assert_eq!(
            get(&router, &larger).await.0,
            StatusCode::BAD_REQUEST,
            "{larger}"
        );
        let (status, _, work) = measured(&chain, &router, &pair).await;
        assert_eq!(status, StatusCode::OK, "{pair}");
        assert_eq!(work.utxo_reads, smaller_size, "{pair}: UTxOs read");
        assert_eq!(rows(&router, &pair).await, expected, "{pair}");

        let both_over = capped(&chain, smaller_size - 1, &recorder);
        let (status, body, work) = measured(&chain, &both_over, &pair).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{pair}");
        assert_eq!(body, hint(smaller_size - 1));
        assert_unread(&work, &pair);
    }
}

/// The INFO and more severe events logged on this thread while the guard lives.
#[derive(Clone, Default)]
struct Logged(Arc<Mutex<Vec<String>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?} ", field.name()));
    }
}

impl tracing::Subscriber for Logged {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() <= tracing::Level::INFO {
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Each refusal logs one line and adds one to the counter; an answered
/// match does neither.
#[tokio::test(flavor = "current_thread")]
async fn a_refusal_is_logged_and_counted_once() {
    let chain = chain(Measured::open(), config(4, vec![]), false);
    let recorder = MetricsRecorder::default();
    let router = capped(&chain, 2, &recorder);
    let answered = format!("/matches/*@{}", chain.vectors.blocks[0].tx_hashes[0]);
    let refused = format!("/matches/{}", chain.vectors.address);

    // A callsite caches its interest per process: with a second dispatcher
    // alive, every one asks the thread's subscriber instead.
    let _second = tracing::Dispatch::new(Logged::default());
    let logged = Logged::default();
    let guard = tracing::subscriber::set_default(logged.clone());

    assert_eq!(get(&router, &answered).await.0, StatusCode::OK);
    assert!(recorder.points_of(REFUSED).is_empty());

    assert_eq!(get(&router, &refused).await.0, StatusCode::BAD_REQUEST);
    drop(guard);

    let events = logged.0.lock().unwrap().clone();
    let refusals: Vec<_> = events
        .iter()
        .filter(|event| event.contains("match refused"))
        .collect();
    assert_eq!(refusals.len(), 1, "{events:?}");
    assert!(refusals[0].contains("limit=2"), "{refusals:?}");
    assert_eq!(
        recorder.points_of(REFUSED),
        [format!("{REFUSED}{{surface=minikupo}} 1")]
    );
}
