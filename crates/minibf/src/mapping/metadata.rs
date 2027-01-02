//! The Blockfrost models of the metadata routes: the CIP-10 label registry
//! behind `/metadata/txs/labels` and the per-label history pages in JSON and
//! CBOR.

use axum::http::StatusCode;
use blockfrost_openapi::models::{
    tx_metadata_label_cbor_inner::TxMetadataLabelCborInner,
    tx_metadata_label_json_inner::TxMetadataLabelJsonInner,
};
use pallas::{
    codec::{minicbor, tree::fold_tree},
    crypto::hash::Hash,
    ledger::{
        primitives::{alonzo, Metadatum},
        traverse::MultiEraBlock,
    },
};

use super::{
    direct_json::{self, drop_value, write_str, write_value, WriteJson},
    IntoModel,
};
use crate::pagination::Order;

/// The labels in the CIP-10 registry. Each label has the description that
/// Blockfrost shows for it.
const CIP10_LABELS: [(u64, &str); 17] = [
    (
        87,
        "milkomeda.com - The protocol magic for the milkomeda protocol",
    ),
    (
        88,
        "milkomeda.com - the destination address in the sidechain",
    ),
    (309, "Proof of Existence record"),
    (674, "CIP-0020 - Transaction message/comment metadata"),
    (721, "CIP-0025 - NFT Metadata Standard"),
    (777, "CIP-0027 - Royalties Standard"),
    (1188, "paradiso.app marketplace metadata"),
    (1189, "paradiso.app services metadata"),
    (1870, "Open Badges v2.0 compliant metadata"),
    (1967, "nut.link metadata oracles registry"),
    (1968, "nut.link metadata oracles data points"),
    (1988, "cardahub.io marketplace metadata"),
    (1989, "cardahub.io services metadata"),
    (6770, "fortunes.coconutpool.com fortune teller"),
    (61284, "CIP-0015 - Catalyst registration"),
    (61285, "CIP-0015 - Catalyst registration"),
    (61286, "CIP-0015 - Catalyst registration"),
];

pub fn cip10_description(label: u64) -> Option<String> {
    CIP10_LABELS
        .iter()
        .find(|(known, _)| *known == label)
        .map(|(_, description)| description.to_string())
}

/// The transactions carrying one metadata label over the blocks a scan
/// visits, with the page they fall on: `scan_block` keeps the matches of the
/// requested page and counts the ones before it. The blocks come in `order`,
/// and `scan_block` takes each block's transactions in the same order.
pub struct MetadataHistoryModelBuilder {
    label: u64,
    page_size: usize,
    page_number: usize,
    order: Order,
    skipped: usize,
    items: Vec<(Hash<32>, Metadatum)>,
}

impl MetadataHistoryModelBuilder {
    pub fn new(label: u64, page_size: usize, page_number: usize, order: Order) -> Self {
        Self {
            label,
            page_size,
            page_number,
            order,
            skipped: 0,
            items: vec![],
        }
    }

    fn should_skip(&self) -> bool {
        self.skipped < (self.page_number - 1) * self.page_size
    }

    fn add(&mut self, item: (Hash<32>, Metadatum)) {
        if self.should_skip() {
            self.skipped += 1;
        } else {
            self.items.push(item);
        }
    }

    pub fn needs_more(&self) -> bool {
        self.items.len() < self.page_size
    }

    pub fn scan_block(&mut self, cbor: &[u8]) -> Result<(), StatusCode> {
        let block = MultiEraBlock::decode(cbor).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let mut txs = block.txs();
        if matches!(self.order, Order::Desc) {
            txs.reverse();
        }

        // db-sync records no metadata for a phase-2-invalid tx, and the
        // label counts leave it out too
        for tx in txs.iter().filter(|tx| tx.is_valid()) {
            let meta = tx.metadata();

            if let Some(label_content) = meta.find(self.label) {
                self.add((tx.hash(), label_content.clone()));
            }
        }

        Ok(())
    }
}

impl IntoModel<Vec<TxMetadataLabelJsonInner>> for MetadataHistoryModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxMetadataLabelJsonInner>, StatusCode> {
        let mapped = self
            .items
            .into_iter()
            .take(self.page_size)
            .map(|(hash, datum)| TxMetadataLabelJsonInner {
                tx_hash: hash.to_string(),
                json_metadata: Some(metadatum_to_json(&datum)),
            })
            .collect();

        Ok(mapped)
    }
}

/// The body of `/metadata/txs/labels/{label}`, byte for byte what
/// `serde_json` encodes for its entries. It writes and frees the metadata with
/// a heap stack.
pub struct MetadataLabelJsonBody(pub Vec<TxMetadataLabelJsonInner>);

impl WriteJson for MetadataLabelJsonBody {
    fn write_json(&self, out: &mut Vec<u8>) {
        out.push(b'[');

        for (i, item) in self.0.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }

            out.extend_from_slice(b"{\"tx_hash\":");
            write_str(out, &item.tx_hash);
            out.extend_from_slice(b",\"json_metadata\":");
            match &item.json_metadata {
                Some(value) => write_value(out, value),
                None => out.extend_from_slice(b"null"),
            }
            out.push(b'}');
        }

        out.push(b']');
    }
}

impl Drop for MetadataLabelJsonBody {
    fn drop(&mut self) {
        for item in self.0.drain(..) {
            if let Some(value) = item.json_metadata {
                drop_value(value);
            }
        }
    }
}

impl IntoModel<Vec<TxMetadataLabelCborInner>> for MetadataHistoryModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxMetadataLabelCborInner>, StatusCode> {
        let mapped: Vec<_> = self
            .items
            .into_iter()
            .take(self.page_size)
            .map(|(hash, datum)| {
                let meta: alonzo::Metadata =
                    vec![(self.label, datum.clone())].into_iter().collect();
                let encoded = hex::encode(minicbor::to_vec(meta).unwrap());
                Result::<_, StatusCode>::Ok(TxMetadataLabelCborInner {
                    tx_hash: hash.to_string(),
                    metadata: Some(encoded.clone()),
                    cbor_metadata: Some(format!("\\x{encoded}")),
                })
            })
            .collect::<Result<_, _>>()?;

        Ok(mapped)
    }
}

/// Converts a metadatum to JSON.
pub fn metadatum_to_json(metadatum: &alonzo::Metadatum) -> serde_json::Value {
    fold_tree(
        metadatum,
        |node, children: Vec<serde_json::Value>| match node {
            alonzo::Metadatum::Int(x) => serde_json::Number::from_i128(i128::from(*x))
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| serde_json::Value::String(x.to_string())),
            alonzo::Metadatum::Text(x) => serde_json::Value::String(x.clone()),
            alonzo::Metadatum::Bytes(x) => {
                serde_json::Value::String(format!("0x{}", hex::encode(x.as_slice())))
            }
            alonzo::Metadatum::Array(_) => serde_json::Value::Array(children),
            alonzo::Metadatum::Map(_) => {
                let mut fields = serde_json::Map::new();
                let mut children = children.into_iter();

                // children alternate key and value
                while let (Some(key), Some(value)) = (children.next(), children.next()) {
                    let key = match key {
                        serde_json::Value::String(key) => key,
                        serde_json::Value::Number(key) => key.to_string(),
                        // a structured key becomes the word `array` or `map`
                        other => {
                            let word = if other.is_array() { "array" } else { "map" };
                            direct_json::drop_value(other);
                            word.to_string()
                        }
                    };

                    // a repeated key keeps its last value
                    if let Some(replaced) = fields.insert(key, value) {
                        direct_json::drop_value(replaced);
                    }
                }

                serde_json::Value::Object(fields)
            }
        },
    )
}

impl IntoModel<serde_json::Value> for alonzo::Metadatum {
    type SortKey = ();

    fn into_model(self) -> Result<serde_json::Value, StatusCode> {
        Ok(metadatum_to_json(&self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{mixed_metadatum, nested_metadatum};

    /// The JSON of a metadatum with every variant, structured and duplicate
    /// keys, and an integer outside the `i64` range.
    #[test]
    fn metadatum_json_keeps_its_output() {
        let json: serde_json::Value = mixed_metadatum().into_model().unwrap();

        assert_eq!(
            serde_json::to_string(&json).unwrap(),
            r#"{"-18446744073709551616":"huge key","0x6e616d65":"-18446744073709551616","0xff00":"0xff00","7":{"y":[],"z":-3},"a":[1,"x","0x6f6b"],"array":"array key","b":"second","map":"map key"}"#
        );
    }

    /// The converter frees what it does not keep: the JSON of a structured key
    /// and the value that a repeated key replaces. Both hold many nesting
    /// levels here.
    #[test]
    fn metadatum_json_frees_the_parts_it_drops() {
        use pallas::codec::utils::KeyValuePairs;

        let text = |x: &str| alonzo::Metadatum::Text(x.to_string());
        let int = |x: i64| alonzo::Metadatum::Int(x.into());
        let metadatum = alonzo::Metadatum::Map(KeyValuePairs::Def(vec![
            (nested_metadatum(100_000), int(1)),
            (text("a"), nested_metadatum(100_000)),
            (text("a"), int(2)),
        ]));

        let json = metadatum_to_json(&metadatum);
        assert_eq!(json, serde_json::json!({"array": 1, "a": 2}));

        // pallas frees the metadatum itself, which is outside this test
        std::mem::forget(metadatum);
    }
}
