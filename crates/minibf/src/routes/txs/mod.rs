use axum::http::StatusCode;

use crate::mapping::has_uppercase_hex;

mod by_hash;
mod cbor;
mod delegations;
mod metadata;
mod metadata_cbor;
mod mirs;
mod pool_retires;
mod pool_updates;
mod redeemers;
mod required_signers;
mod stakes;
mod utxos;
mod withdrawals;

pub use by_hash::by_hash;
pub use cbor::by_hash_cbor;
pub use delegations::by_hash_delegations;
pub use metadata::by_hash_metadata;
pub use metadata_cbor::by_hash_metadata_cbor;
pub use mirs::by_hash_mirs;
pub use pool_retires::by_hash_pool_retires;
pub use pool_updates::by_hash_pool_updates;
pub use redeemers::by_hash_redeemers;
pub use required_signers::by_hash_required_signers;
pub use stakes::by_hash_stakes;
pub use utxos::by_hash_utxos;
pub use withdrawals::by_hash_withdrawals;

/// The tx hash of a `/txs/{hash}` path. A hash that is not 32 bytes of
/// lowercase hex names no transaction, so it is Blockfrost's `404`, as an
/// unknown one is.
fn parse_tx_hash(tx_hash: &str) -> Result<Vec<u8>, StatusCode> {
    match hex::decode(tx_hash) {
        Ok(hash) if hash.len() == 32 && !has_uppercase_hex(tx_hash) => Ok(hash),
        _ => Err(StatusCode::NOT_FOUND),
    }
}

#[cfg(test)]
mod testing {
    use axum::http::StatusCode;
    use pallas::interop::hardano::configs::byron;

    use crate::test_support::TestApp;

    pub const MISSING_HASH: &str =
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    pub const INVALID_HASH: &str = "not-a-hash";

    /// The first Byron genesis UTxO of the preview genesis the test domain
    /// runs on: the tx hash Blockfrost serves it under and its lovelace.
    pub fn genesis_utxo() -> (String, u64) {
        let genesis = dolos_cardano::include::preview::load();
        let (hash, _, amount) = byron::genesis_utxos(&genesis.byron)
            .into_iter()
            .next()
            .expect("the preview genesis has byron utxos");

        (hash.to_string(), amount)
    }

    /// The body of a `200` response to `path`.
    pub async fn get_ok<T: serde::de::DeserializeOwned>(app: &TestApp, path: &str) -> T {
        let (status, bytes) = app.get_bytes(path).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );

        serde_json::from_slice(&bytes).expect("failed to parse response")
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
}

#[cfg(test)]
mod tests {
    use axum::http::{header, StatusCode};

    use super::testing::MISSING_HASH;

    /// Valid hex one byte short of a tx hash.
    const MALFORMED_LENGTH_HASH: &str =
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    use crate::test_support::{not_found_body, TestApp, TestFault};

    /// Every route under `/txs/{hash}`.
    const ROUTES: [&str; 13] = [
        "",
        "/utxos",
        "/cbor",
        "/stakes",
        "/delegations",
        "/withdrawals",
        "/mirs",
        "/pool_updates",
        "/pool_retires",
        "/metadata",
        "/metadata/cbor",
        "/redeemers",
        "/required_signers",
    ];

    /// A hash that is not 64 hex characters is Blockfrost's 404, body and
    /// content type included, on every route.
    #[tokio::test]
    async fn a_malformed_hash_answers_a_blockfrost_404() {
        let app = TestApp::new();

        for hash in ["ab2g", "ab", MALFORMED_LENGTH_HASH] {
            for route in ROUTES {
                let path = format!("/txs/{hash}{route}");
                let (status, headers, _) = app.get_with_headers(&path).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
                assert_eq!(
                    headers.get(header::CONTENT_TYPE).unwrap(),
                    "application/json; charset=utf-8",
                    "{path}"
                );

                let body = app.get_error_body(&path, StatusCode::NOT_FOUND).await;
                assert_eq!(body, not_found_body(), "{path}");
            }
        }
    }

    /// A transaction the node does not hold is Blockfrost's 404, body
    /// included, on every route.
    #[tokio::test]
    async fn a_missing_transaction_answers_a_blockfrost_404() {
        let app = TestApp::new();

        for route in ROUTES {
            let path = format!("/txs/{MISSING_HASH}{route}");
            let body = app.get_error_body(&path, StatusCode::NOT_FOUND).await;

            assert_eq!(body, not_found_body(), "{path}");
        }
    }

    /// A client waiting for a transaction reads the 404 for an unknown hash
    /// as Blockfrost's JSON error, content type included.
    #[tokio::test]
    async fn a_missing_transaction_answers_json() {
        let app = TestApp::new();
        let path = format!("/txs/{MISSING_HASH}");

        let (status, headers, _) = app.get_with_headers(&path).await;

        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            headers.get(header::CONTENT_TYPE).unwrap(),
            "application/json; charset=utf-8"
        );
    }

    /// A store that fails is Blockfrost's 500, body included, on every route.
    #[tokio::test]
    async fn a_failing_store_answers_a_blockfrost_500() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let hash = app.vectors().tx_hash.clone();

        for route in ROUTES {
            let path = format!("/txs/{hash}{route}");
            let body = app
                .get_error_body(&path, StatusCode::INTERNAL_SERVER_ERROR)
                .await;

            assert_eq!(body["status_code"], 500, "{path}");
            assert_eq!(body["error"], "Internal Server Error", "{path}");
        }
    }
}
