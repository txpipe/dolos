use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use dolos_core::{ArchiveStore as _, BlockSlot, ChainError, Domain, DomainError};
use pallas::ledger::traverse::MultiEraBlock;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{error::Error, Facade};

#[derive(Debug, Serialize)]
pub enum PaginationError {
    CountLessThan1,
    CountTooLarge,
    CountNotAnInteger,
    PageTooLarge,
    PageLessThan1,
    PageNotAnInteger,
    OrderNotAllowed,
    InvalidFromTo,
    ScanLimitExceeded,
}

impl IntoResponse for PaginationError {
    fn into_response(self) -> Response {
        let message = match &self {
            PaginationError::CountLessThan1 => "querystring/count must be >= 1",
            PaginationError::CountTooLarge => "querystring/count must be <= 100",
            PaginationError::CountNotAnInteger => "querystring/count must be integer",
            PaginationError::PageLessThan1 => "querystring/page must be >= 1",
            PaginationError::PageTooLarge => "querystring/page must be <= 21474836",
            PaginationError::PageNotAnInteger => "querystring/page must be integer",
            PaginationError::OrderNotAllowed => {
                "querystring/order must be equal to one of the allowed values"
            }
            PaginationError::InvalidFromTo => {
                "Invalid (malformed or out of range) from/to parameter(s)."
            }
            PaginationError::ScanLimitExceeded => {
                "pagination scan limit exceeded, reduce page number or count"
            }
        };
        let body = Json(json!({
            "error": "Bad Request",
            "status_code": 400,
            "message": message,
        }));

        (StatusCode::BAD_REQUEST, body).into_response()
    }
}

#[derive(Default, Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Order {
    #[default]
    Asc,
    Desc,
}

#[derive(Debug, Clone)]
pub struct PaginationNumberAndIndex {
    pub number: u64,
    pub index: Option<usize>,
}

impl TryFrom<String> for PaginationNumberAndIndex {
    type Error = PaginationError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let mut parts = value.split(':');
        let Some(number) = parts.next() else {
            return Err(PaginationError::InvalidFromTo);
        };
        let Ok(number) = number.parse() else {
            return Err(PaginationError::InvalidFromTo);
        };

        let index = if let Some(index) = parts.next() {
            Some(
                index
                    .parse::<usize>()
                    .map_err(|_| PaginationError::InvalidFromTo)?,
            )
        } else {
            None
        };

        Ok(Self { number, index })
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PaginationParameters {
    pub count: Option<String>,
    pub page: Option<String>,
    pub order: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// The highest block height and the highest index Blockfrost takes in a
/// `from` or `to`: it keeps both as 32-bit signed integers.
const MAX_FROM_TO_PART: u64 = i32::MAX as u64;

impl PaginationParameters {
    /// Refuses a `from` or `to` hosted Blockfrost answers 400 for: anything
    /// but `height` or `height:index`, each in decimal digits after an
    /// optional `+` and no more than [`MAX_FROM_TO_PART`]. A `count`, `page`
    /// or `order` it refuses is answered first, as there.
    ///
    /// Blockfrost checks the two on more routes than read a bound from them,
    /// `/pools` among them, and takes no notice of them on the rest, so only
    /// the routes it checks them on call this.
    ///
    /// Its public code reads otherwise, so these are the answers of
    /// `cardano-preview.blockfrost.io` on 2026-12-11:
    ///
    /// ```text
    /// /addresses/{address}/transactions?from=1:2:3       400 Invalid (malformed or out of range) from/to parameter(s).
    /// /addresses/{address}/transactions?from=2147483648  400 (the same message)
    /// /addresses/{address}/transactions?from=%2B1        200
    /// /addresses/{address}/transactions?from=1:%2B2      200
    /// /addresses/{address}/utxos?from=2147483648         400 (the same message)
    /// /pools?to=1:2:3                                    400 (the same message)
    /// /pools?count=0&from=abc                            400 querystring/count must be >= 1
    /// /pools/{pool_id}/delegators?from=1:2:3             200
    /// ```
    pub fn checked_from_to(self) -> Result<Self, PaginationError> {
        Pagination::try_from(Self {
            from: None,
            to: None,
            ..self.clone()
        })?;

        let in_range = |part: &str| {
            let digits = part.strip_prefix('+').unwrap_or(part);

            !digits.is_empty()
                && digits.bytes().all(|byte| byte.is_ascii_digit())
                && digits
                    .parse::<u64>()
                    .is_ok_and(|part| part <= MAX_FROM_TO_PART)
        };

        for bound in [&self.from, &self.to].into_iter().flatten() {
            let mut parts = bound.split(':');
            let well_formed = parts.next().is_some_and(in_range)
                && parts.next().is_none_or(in_range)
                && parts.next().is_none();

            if !well_formed {
                return Err(PaginationError::InvalidFromTo);
            }
        }

        Ok(self)
    }
}

#[derive(Debug, Clone)]
pub struct Pagination {
    pub count: usize,
    pub page: u64,
    pub order: Order,
    pub from: Option<PaginationNumberAndIndex>,
    pub to: Option<PaginationNumberAndIndex>,
}

impl Default for Pagination {
    fn default() -> Self {
        Pagination {
            count: 100,
            page: 1,
            order: Order::Asc,
            from: None,
            to: None,
        }
    }
}

impl TryFrom<PaginationParameters> for Pagination {
    type Error = PaginationError;
    fn try_from(value: PaginationParameters) -> Result<Self, PaginationError> {
        let count = match value.count {
            Some(count) => match count.parse() {
                Ok(parsed) => {
                    if parsed < 1 {
                        return Err(PaginationError::CountLessThan1);
                    } else if parsed > 100 {
                        return Err(PaginationError::CountTooLarge);
                    } else {
                        parsed
                    }
                }
                Err(_) => return Err(PaginationError::CountNotAnInteger),
            },
            None => 100,
        };

        let page = match value.page {
            Some(page) => match page.parse() {
                Ok(parsed) => {
                    if parsed < 1 {
                        return Err(PaginationError::PageLessThan1);
                    } else if parsed > 21474836 {
                        return Err(PaginationError::PageTooLarge);
                    } else {
                        parsed
                    }
                }
                Err(_) => return Err(PaginationError::PageNotAnInteger),
            },
            None => 1,
        };

        let order = match value.order {
            Some(order) => match order.as_str() {
                "asc" => Order::Asc,
                "desc" => Order::Desc,
                _ => return Err(PaginationError::OrderNotAllowed),
            },
            None => Default::default(),
        };

        let from: Option<PaginationNumberAndIndex> = match value.from {
            Some(x) => Some(x.try_into()?),
            None => None,
        };

        let to: Option<PaginationNumberAndIndex> = match value.to {
            Some(x) => Some(x.try_into()?),
            None => None,
        };

        if let (Some(from), Some(to)) = (from.as_ref(), to.as_ref()) {
            if from.number > to.number {
                return Err(PaginationError::InvalidFromTo);
            }
            if from.number == to.number {
                if let (Some(from_idx), Some(to_idx)) = (from.index, to.index) {
                    if from_idx > to_idx {
                        return Err(PaginationError::InvalidFromTo);
                    }
                }
            }
        }

        Ok(Self {
            count,
            page,
            order,
            from,
            to,
        })
    }
}

impl Pagination {
    /// Reject requests that would require scanning too many items. Call this
    /// on endpoints where each result requires decoding block data (sub-block
    /// element iteration) and efficient skipping is not yet supported.
    pub fn enforce_max_scan_limit(&self, max_scan_items: u64) -> Result<(), PaginationError> {
        let limit = max_scan_items;
        if self.page * self.count as u64 > limit {
            return Err(PaginationError::ScanLimitExceeded);
        }
        Ok(())
    }

    pub fn from(&self) -> usize {
        ((self.page - 1) * self.count as u64) as usize
    }

    pub fn to(&self) -> usize {
        (self.count as u64 * self.page) as usize
    }

    pub fn skip(&self) -> usize {
        self.from()
    }

    pub fn should_skip(&self, number: u64, index: usize) -> bool {
        if let Some(from) = self.from.as_ref() {
            if number < from.number {
                return true;
            }
            if number == from.number {
                if let Some(idx) = from.index {
                    if index < idx {
                        return true;
                    }
                }
            }
        };

        if let Some(to) = self.to.as_ref() {
            if number > to.number {
                return true;
            }
            if number == to.number {
                if let Some(idx) = to.index {
                    if index > idx {
                        return true;
                    }
                }
            }
        };

        false
    }

    /// The inclusive slot range the `from` / `to` heights bound. A height with
    /// no block is past the tip or below the retained history (the Byron
    /// boundary block or a pruned window). Past the tip, `from` gives an empty
    /// range and `to` reads to the tip, as on Blockfrost; below it, `from`
    /// reads from the earliest block and `to` gives an empty range.
    pub async fn start_and_end_slots<D: Domain>(
        &self,
        domain: &Facade<D>,
    ) -> Result<(BlockSlot, BlockSlot), Error> {
        let from = self.from.as_ref().map(|x| x.number);
        let to = self.to.as_ref().map(|x| x.number);

        let (from, to) = if from.is_some() || to.is_some() {
            domain
                .query()
                .run_blocking(move |domain| {
                    let from = from.map(|x| resolve_height(&domain, x)).transpose()?;
                    let to = to.map(|x| resolve_height(&domain, x)).transpose()?;
                    Ok((from, to))
                })
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        } else {
            (None, None)
        };

        let start_slot = match from {
            Some(Height::Slot(slot)) => slot,
            Some(Height::PastTip) => return Ok(EMPTY_SLOTS),
            Some(Height::BelowHistory) | None => 0,
        };
        let end_slot = match to {
            Some(Height::Slot(slot)) => slot,
            Some(Height::PastTip) | None => domain.get_tip_slot()?,
            Some(Height::BelowHistory) => return Ok(EMPTY_SLOTS),
        };

        Ok((start_slot, end_slot))
    }
}

/// A reversed slot range, which holds no block.
const EMPTY_SLOTS: (BlockSlot, BlockSlot) = (1, 0);

/// Where a requested block height falls in the archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Height {
    Slot(BlockSlot),
    PastTip,
    BelowHistory,
}

/// Resolves a height to its block's slot or, on a miss, classifies it against
/// the lowest height the archive indexes. An empty archive has every height
/// past its tip.
fn resolve_height<D: Domain>(domain: &D, number: u64) -> Result<Height, DomainError> {
    let archive = domain.archive();

    classify_height(
        number,
        |n| Ok(archive.slot_by_block_number(n)?),
        || {
            let Some((_, body)) = archive.get_range(None, None)?.next() else {
                return Ok(None);
            };
            let block = MultiEraBlock::decode(&body)
                .map_err(|e| DomainError::ChainError(ChainError::DecodingError(e)))?;
            Ok(Some(first_indexed_height(&block)))
        },
    )
}

/// The lowest height the oldest retained block makes indexable. An
/// epoch-boundary block reports the previous main block's number and is not
/// indexed under it, so the first indexed height is the next one.
fn first_indexed_height(block: &MultiEraBlock) -> u64 {
    match block {
        MultiEraBlock::EpochBoundary(_) => block.number() + 1,
        _ => block.number(),
    }
}

/// A miss below the lowest indexed height is below the retained history (the
/// Byron boundary block or a pruned window); any other miss is past the tip.
/// Heights are contiguous from the lowest indexed one, so a miss above it is
/// either past the tip or a height a rollback is undoing: a rollback drops the
/// undone heights from the index before it drops their blocks, and never
/// moves the oldest block. On a miss the lowest height is read before the
/// height is looked up again, so a block committed after the first miss is
/// found rather than answered as past the tip.
fn classify_height(
    number: u64,
    lookup: impl Fn(u64) -> Result<Option<BlockSlot>, DomainError>,
    lowest_height: impl FnOnce() -> Result<Option<u64>, DomainError>,
) -> Result<Height, DomainError> {
    if let Some(slot) = lookup(number)? {
        return Ok(Height::Slot(slot));
    }

    let Some(lowest) = lowest_height()? else {
        return Ok(Height::PastTip);
    };

    if let Some(slot) = lookup(number)? {
        return Ok(Height::Slot(slot));
    }

    if number < lowest {
        return Ok(Height::BelowHistory);
    }

    Ok(Height::PastTip)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    fn bounded(from: Option<u64>, to: Option<u64>) -> Pagination {
        Pagination::try_from(PaginationParameters {
            from: from.map(|x| x.to_string()),
            to: to.map(|x| x.to_string()),
            count: None,
            page: None,
            order: None,
        })
        .unwrap()
    }

    /// A height with no block resolves by which side of the history it lies
    /// on: past the tip, or below the first retained block.
    #[tokio::test]
    async fn start_and_end_slots_bounds_without_a_block() {
        let app = crate::test_support::TestApp::new();
        let facade = app.facade();
        let tip = app.tip_height().await;
        let tip_slot = facade.get_tip_slot().unwrap();
        let range = |from, to| {
            let facade = facade.clone();
            async move { bounded(from, to).start_and_end_slots(&facade).await.ok() }
        };

        let (start, end) = range(Some(tip + 1), None).await.unwrap();
        assert!(start > end, "from past the tip is an empty range");
        assert_eq!(range(None, Some(tip + 1)).await, Some((0, tip_slot)));

        // synthetic heights start at 1, as Byron main blocks do
        assert_eq!(range(Some(0), None).await, Some((0, tip_slot)));
        let (start, end) = range(None, Some(0)).await.unwrap();
        assert!(start > end, "to below the history is an empty range");

        let pruned = crate::test_support::TestApp::new_pruned();
        let facade = pruned.facade();
        let gone = pruned.vectors().blocks[0].block_number;
        let tip_slot = facade.get_tip_slot().unwrap();

        let from_gone = bounded(Some(gone), None).start_and_end_slots(&facade).await;
        assert_eq!(from_gone.ok(), Some((0, tip_slot)));
        let (start, end) = bounded(None, Some(gone))
            .start_and_end_slots(&facade)
            .await
            .ok()
            .unwrap();
        assert!(start > end, "to below a pruned window is an empty range");
    }

    #[test]
    fn classify_height_finds_a_block_committed_after_the_first_miss() {
        use std::cell::Cell;

        let lookups = Cell::new(0);
        let committed = Cell::new(false);
        let height = classify_height(
            10,
            |_| {
                lookups.set(lookups.get() + 1);
                Ok(committed.get().then_some(500))
            },
            || {
                committed.set(true);
                Ok(Some(1))
            },
        )
        .unwrap();

        assert_eq!(height, Height::Slot(500));
        assert_eq!(lookups.get(), 2);
    }

    #[test]
    fn classify_height_misses_against_the_lowest_height() {
        let miss = |_| Ok(None);
        // heights 5..=10 indexed, a window pruned below 5
        let window = |n| Ok((5..=10).contains(&n).then_some(n * 100));

        for number in [11, 99_999_999] {
            assert_eq!(
                classify_height(number, window, || Ok(Some(5))).unwrap(),
                Height::PastTip,
                "height {number}"
            );
        }
        for number in [0, 4] {
            assert_eq!(
                classify_height(number, window, || Ok(Some(5))).unwrap(),
                Height::BelowHistory,
                "height {number}"
            );
        }
        assert_eq!(
            classify_height(5, window, || Ok(Some(5))).unwrap(),
            Height::Slot(500)
        );
        // an archive holding only the genesis boundary block indexes from 1
        assert_eq!(
            classify_height(0, miss, || Ok(Some(1))).unwrap(),
            Height::BelowHistory
        );
        // an empty archive has every height past its tip
        assert_eq!(
            classify_height(0, miss, || Ok(None)).unwrap(),
            Height::PastTip
        );
    }

    /// Mid-rollback the undone heights are gone from the index while the old
    /// tip block is still the archive tip: they read as past the tip, and the
    /// heights below the retained history still read as below it.
    #[test]
    fn classify_height_during_a_rollback_is_past_the_tip() {
        // heights 5..=7 indexed; 8..=10 undone from the index, their blocks
        // not yet removed
        let rolled_back = |n| Ok((5..8).contains(&n).then_some(n * 100));

        for number in 8..=10 {
            assert_eq!(
                classify_height(number, rolled_back, || Ok(Some(5))).unwrap(),
                Height::PastTip,
                "height {number}"
            );
        }
        for number in [0, 4] {
            assert_eq!(
                classify_height(number, rolled_back, || Ok(Some(5))).unwrap(),
                Height::BelowHistory,
                "height {number}"
            );
        }
        assert_eq!(
            classify_height(7, rolled_back, || Ok(Some(5))).unwrap(),
            Height::Slot(700)
        );
    }

    /// A boundary block reports the previous main block's number and is not
    /// indexed under it; a main block is indexed under its own.
    #[test]
    fn first_indexed_height_skips_a_boundary_block() {
        use pallas::crypto::hash::Hash;

        let (_, raw) =
            dolos_testing::blocks::make_byron_ebb_with_difficulty(0, Hash::new([0; 32]), 0);
        let ebb = MultiEraBlock::decode(&raw).unwrap();
        assert_eq!(first_indexed_height(&ebb), 1);

        let (_, raw) = dolos_testing::blocks::make_byron_block(0, 21_599, 6, Hash::new([0; 32]));
        let byron = MultiEraBlock::decode(&raw).unwrap();
        assert_eq!(first_indexed_height(&byron), 6);
    }

    #[test]
    fn test_should_skip() {
        let parameters = PaginationParameters {
            from: Some("123:1".to_string()),
            to: Some("124:3".to_string()),
            count: None,
            page: None,
            order: None,
        };
        let pagination = Pagination::try_from(parameters).unwrap();

        assert!(pagination.should_skip(10, 0));
        assert!(pagination.should_skip(123, 0));
        assert!(!pagination.should_skip(123, 1));
        assert!(!pagination.should_skip(123, 4));
        assert!(!pagination.should_skip(124, 1));
        assert!(!pagination.should_skip(124, 3));
        assert!(pagination.should_skip(124, 4));
    }

    /// The spellings of `from` and `to` hosted Blockfrost answers 400 for
    /// on `/addresses/{address}/transactions`, and the ones next to them it
    /// takes.
    #[test]
    fn checked_from_to_takes_a_height_and_an_index_within_blockfrost_range() {
        let check = |from: Option<&str>, to: Option<&str>| {
            PaginationParameters {
                count: None,
                page: None,
                order: None,
                from: from.map(str::to_string),
                to: to.map(str::to_string),
            }
            .checked_from_to()
        };

        for refused in [
            "1:2:3",
            "4000000:1:",
            "1::",
            "2147483648",
            "1:2147483648",
            "4294967296",
            "99999999999999999999",
            "1:",
            ":1",
            "",
            "-1",
            "1:-1",
            "+",
            "++1",
            " 1",
            "+2147483648",
            "1.0",
            "abc",
        ] {
            for (from, to) in [(Some(refused), None), (None, Some(refused))] {
                assert!(
                    matches!(check(from, to), Err(PaginationError::InvalidFromTo)),
                    "{refused}"
                );
            }
        }

        for taken in [
            "0",
            "2147483647",
            "1:2147483647",
            "0:0",
            "01:02",
            "+1",
            "1:+2",
            "+2147483647",
        ] {
            assert!(check(Some(taken), Some(taken)).is_ok(), "{taken}");
        }

        assert!(check(None, None).is_ok());
    }

    /// Without the check a bound parses as it did, for the routes where
    /// Blockfrost takes no notice of `from` and `to`.
    #[test]
    fn an_unchecked_from_reads_past_blockfrost_range() {
        for value in ["2147483648", "1:2147483648", "1:2:3"] {
            assert!(
                PaginationNumberAndIndex::try_from(value.to_string()).is_ok(),
                "{value}"
            );
        }
    }

    /// Hosted Blockfrost answers 400 for a malformed or out-of-range `from`
    /// or `to` on these routes, whether or not they read a bound from it.
    #[tokio::test]
    async fn the_routes_blockfrost_checks_from_and_to_on_refuse_a_malformed_one() {
        let app = crate::test_support::TestApp::new();
        let v = app.vectors();
        let (address, stake, asset, pool) =
            (&v.address, &v.stake_address, &v.asset_unit, &v.pool_id);

        for route in [
            "/epochs/1/next".to_string(),
            "/epochs/1/previous".to_string(),
            "/pools".to_string(),
            "/pools/extended".to_string(),
            format!("/pools/{pool}/history"),
            "/assets".to_string(),
            format!("/assets/{asset}/transactions"),
            format!("/assets/{asset}/addresses"),
            format!("/assets/{asset}/utxos"),
            format!("/assets/policy/{}", v.policy_id),
            format!("/accounts/{stake}/addresses/assets"),
            format!("/accounts/{stake}/transactions"),
            format!("/addresses/{address}/utxos"),
            format!("/addresses/{address}/utxos/{asset}"),
            format!("/addresses/{address}/txs"),
            format!("/addresses/{address}/transactions"),
            "/metadata/txs/labels".to_string(),
        ] {
            for bound in [
                "from=1:2:3",
                "to=1:2:3",
                "from=2147483648",
                "to=1:2147483648",
            ] {
                let path = format!("{route}?{bound}");
                let body = app.get_error_body(&path, StatusCode::BAD_REQUEST).await;
                assert_eq!(
                    body["message"], "Invalid (malformed or out of range) from/to parameter(s).",
                    "{path}"
                );
            }

            for bounds in ["from=1:2&to=2147483647", "from=%2B1&to=1:%2B2"] {
                let (status, _) = app.get_bytes(&format!("{route}?{bounds}")).await;
                assert_ne!(status, StatusCode::BAD_REQUEST, "{route}?{bounds}");
            }

            // a count, page or order Blockfrost refuses is answered first
            for (query, message) in [
                ("count=0&from=abc", "querystring/count must be >= 1"),
                ("page=0&from=abc", "querystring/page must be >= 1"),
                (
                    "order=x&to=abc",
                    "querystring/order must be equal to one of the allowed values",
                ),
            ] {
                let path = format!("{route}?{query}");
                let body = app.get_error_body(&path, StatusCode::BAD_REQUEST).await;
                assert_eq!(body["message"], message, "{path}");
            }
        }
    }

    /// On the other routes Blockfrost takes no notice of `from` and `to`, so
    /// a value past its range or with a third part changes no answer.
    #[tokio::test]
    async fn the_other_routes_answer_the_same_for_a_from_past_blockfrost_range() {
        let app = crate::test_support::TestApp::new();
        let v = app.vectors();
        let (stake, pool) = (&v.stake_address, &v.pool_id);

        for route in [
            "/blocks/latest/txs".to_string(),
            "/epochs/1/stakes".to_string(),
            "/pools/retired".to_string(),
            format!("/pools/{pool}/delegators"),
            format!("/pools/{pool}/blocks"),
            format!("/accounts/{stake}/rewards"),
            format!("/accounts/{stake}/utxos"),
            format!("/accounts/{stake}/addresses"),
            "/scripts".to_string(),
            "/governance/dreps".to_string(),
        ] {
            let (status, plain) = app.get_bytes(&route).await;
            assert_eq!(status, StatusCode::OK, "{route}");

            for bound in ["from=2147483648", "to=1:2147483648"] {
                let path = format!("{route}?{bound}");
                assert_eq!(
                    app.get_bytes(&path).await,
                    (status, plain.clone()),
                    "{path}"
                );
            }

            let (status, _) = app.get_bytes(&format!("{route}?from=1:2:3")).await;
            assert_eq!(status, StatusCode::OK, "{route}");
        }
    }

    #[tokio::test]
    async fn test_invalid_from_to_message() {
        let err = PaginationError::InvalidFromTo;
        let response = err.into_response();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("failed to read response body")
            .to_bytes();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("failed to parse json");
        assert_eq!(
            parsed["message"],
            "Invalid (malformed or out of range) from/to parameter(s)."
        );
    }
}
