//! `/metadata/txs/labels`: the metadata labels on chain and the transactions
//! carrying each of them, as JSON or CBOR.

use axum::http::StatusCode;
use dolos_cardano::indexes::{AsyncCardanoQueryExt, SlotOrder};
use dolos_core::Domain;
use futures_util::StreamExt;

use crate::{
    error::Error,
    mapping::metadata::MetadataHistoryModelBuilder,
    pagination::{Pagination, PaginationParameters},
    Facade,
};

mod by_label_cbor;
mod by_label_json;
mod labels;

pub use by_label_cbor::by_label_cbor;
pub use by_label_json::by_label_json;
pub use labels::labels;

/// Reads a label as Blockfrost does: as JavaScript's `BigInt` reads text, from
/// 0 through the signed 64-bit maximum. Any other text (a fraction, an
/// exponent, a negative number, a bare prefix, or one past the maximum) is
/// malformed or out of range: a 400. Blockfrost then looks the label up by its
/// text, which finds it only when spelt in decimal digits, leading zeros
/// included. A label in another spelling (a sign, or a hex, octal or binary
/// prefix) matches nothing: a 404.
fn parse_label(text: &str) -> Result<u64, Error> {
    // JavaScript's white space and line terminators; Rust's set adds U+0085
    let trimmed =
        text.trim_matches(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'));

    let (negative, digits, radix) = match trimmed.get(..2) {
        Some("0x" | "0X") => (false, &trimmed[2..], 16),
        Some("0o" | "0O") => (false, &trimmed[2..], 8),
        Some("0b" | "0B") => (false, &trimmed[2..], 2),
        _ => match trimmed.strip_prefix('-') {
            Some(rest) => (true, rest, 10),
            None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed), 10),
        },
    };

    // `BigInt` reads empty or blank text as 0, but a sign or prefix needs digits
    let value = if trimmed.is_empty() {
        0
    } else {
        if digits.is_empty() {
            return Err(Error::InvalidLabel);
        }

        digits.chars().try_fold(0u64, |value, c| {
            let digit = c.to_digit(radix).ok_or(Error::InvalidLabel)?;
            value
                .checked_mul(radix as u64)
                .and_then(|value| value.checked_add(digit as u64))
                .filter(|value| *value <= i64::MAX as u64)
                .ok_or(Error::InvalidLabel)
        })?
    };

    if negative && value != 0 {
        return Err(Error::InvalidLabel);
    }

    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StatusCode::NOT_FOUND.into());
    }

    Ok(value)
}

/// The page of transactions carrying `label`, scanned off the blocks the
/// metadata index names within the pagination's bounds. Both label routes
/// page the same way and differ in the model they render.
pub(super) async fn label_history<D>(
    label: &str,
    pagination: PaginationParameters,
    domain: &Facade<D>,
) -> Result<MetadataHistoryModelBuilder, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let label = parse_label(label)?;
    let pagination = Pagination::try_from(pagination)?;
    pagination.enforce_max_scan_limit(domain.config.max_scan_items())?;

    let (start_slot, end_slot) = pagination.start_and_end_slots(domain).await?;
    let stream = domain.query().blocks_by_metadata_stream(
        label,
        start_slot,
        end_slot,
        SlotOrder::from(pagination.order),
    );

    let mut builder = MetadataHistoryModelBuilder::new(
        label,
        pagination.count,
        pagination.page as usize,
        pagination.order,
    );

    let mut stream = Box::pin(stream);

    while let Some(res) = stream.next().await {
        if !builder.needs_more() {
            break;
        }

        let (_slot, maybe) = res.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if let Some(cbor) = maybe {
            builder.scan_block(&cbor)?;
        }
    }

    Ok(builder)
}

#[cfg(test)]
pub(super) mod testing {
    use axum::http::StatusCode;
    use dolos_core::import::ImportExt as _;
    use dolos_testing::synthetic::SyntheticBlockConfig;
    use pallas::ledger::{primitives::alonzo, traverse::MultiEraBlock};

    use crate::test_support::TestApp;

    /// An app whose chain ends in a block with two transactions carrying the
    /// synthetic label, with the texts "first" and "second", and their hashes
    /// in block order.
    pub fn app_with_metadata_txs() -> (TestApp, [String; 2]) {
        let mut hashes = Vec::new();
        let app = TestApp::new_with_cfg_and_setup(
            SyntheticBlockConfig {
                block_count: 5,
                txs_per_block: 3,
                ..Default::default()
            },
            |domain, vectors| {
                let tip = vectors.blocks.last().expect("synthetic blocks");
                let label = vectors.metadata_label.parse().expect("metadata label");
                let metadata = ["first", "second"]
                    .into_iter()
                    .map(|text| vec![(label, alonzo::Metadatum::Text(text.into()))])
                    .collect();
                let (_, raw) = dolos_testing::blocks::make_conway_block_with_metadata_txs_at(
                    tip.slot + 1,
                    tip.block_number + 1,
                    Some(tip.block_hash.parse().expect("block hash")),
                    metadata,
                );
                hashes = MultiEraBlock::decode(&raw)
                    .expect("metadata block")
                    .txs()
                    .iter()
                    .map(|tx| tx.hash().to_string())
                    .collect();
                domain
                    .import_blocks(vec![raw])
                    .expect("import metadata txs");
            },
        );
        (app, hashes.try_into().expect("two metadata txs"))
    }

    pub fn invalid_label() -> &'static str {
        "not-a-number"
    }

    pub fn missing_label() -> &'static str {
        "9999999999"
    }

    pub async fn assert_status(app: &TestApp, path: &str, expected: StatusCode) {
        let (status, bytes) = app.get_bytes(path).await;
        assert_eq!(
            status,
            expected,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
    }

    /// Where the synthetic chain holds a transaction: its block number and
    /// its index in the block.
    pub fn tx_position(app: &TestApp, hash: &str) -> (u64, usize) {
        app.vectors()
            .blocks
            .iter()
            .find_map(|block| {
                block
                    .tx_hashes
                    .iter()
                    .position(|x| x == hash)
                    .map(|idx| (block.block_number, idx))
            })
            .expect("missing tx hash in vectors")
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::parse_label;
    use crate::{error::Error, test_support::TestApp};

    #[test]
    fn a_label_in_decimal_digits_reads_as_its_number() {
        assert_eq!(parse_label("0").ok(), Some(0));
        assert_eq!(parse_label("721").ok(), Some(721));
        assert_eq!(parse_label("000721").ok(), Some(721));
        assert_eq!(
            parse_label("9223372036854775807").ok(),
            Some(i64::MAX as u64)
        );
    }

    #[test]
    fn a_malformed_or_out_of_range_label_is_invalid() {
        for text in [
            "abc",
            "1.5",
            "1e3",
            "-1",
            "0x",
            "-",
            "+",
            "-0x10",
            "0x1g",
            "1_000",
            "9223372036854775808",
            "0x8000000000000000",
            "18446744073709551615",
            "99999999999999999999999999",
        ] {
            assert!(
                matches!(parse_label(text), Err(Error::InvalidLabel)),
                "{text}"
            );
        }
    }

    #[test]
    fn a_label_spelt_otherwise_is_not_found() {
        for text in ["+5", "-0", "0x10", "0X10", "0o20", "0b10000", " 5", ""] {
            assert!(
                matches!(parse_label(text), Err(Error::Code(StatusCode::NOT_FOUND))),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn both_label_routes_answer_blockfrost_errors() {
        let app = TestApp::new();
        let label = app.vectors().metadata_label.clone();

        for suffix in ["", "/cbor"] {
            for text in ["abc", "-1", "9223372036854775808", "18446744073709551615"] {
                let path = format!("/metadata/txs/labels/{text}{suffix}");
                let body = app.get_error_body(&path, StatusCode::BAD_REQUEST).await;
                assert_eq!(
                    body["message"], "Missing, out of range or malformed label.",
                    "{path}"
                );
            }

            for text in [format!("+{label}"), "0x10".to_string(), "-0".to_string()] {
                let path = format!("/metadata/txs/labels/{text}{suffix}");
                let body = app.get_error_body(&path, StatusCode::NOT_FOUND).await;
                assert_eq!(
                    body["message"], "The requested component has not been found.",
                    "{path}"
                );
            }

            let path = format!("/metadata/txs/labels/0{label}{suffix}");
            let (status, _) = app.get_bytes(&path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
        }
    }
}
