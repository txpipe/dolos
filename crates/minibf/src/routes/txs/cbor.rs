use axum::{
    extract::{Path, State},
    Json,
};
use blockfrost_openapi::models::tx_content_cbor::TxContentCbor;
use dolos_core::Domain;

use crate::{
    mapping::{txs::TxModelBuilder, IntoModel as _},
    Facade,
};

use super::parse_tx_hash;
use crate::error::Error;

pub async fn by_hash_cbor<D>(
    Path(tx_hash): Path<String>,
    State(domain): State<Facade<D>>,
) -> Result<Json<TxContentCbor>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let hash = parse_tx_hash(&tx_hash)?;

    let (raw, order) = domain.get_block_by_tx_hash(&hash).await?;

    let tx = TxModelBuilder::new(&raw, order)?;

    Ok(tx.into_response()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::txs::testing::*;
    use crate::test_support::{TestApp, TestFault};
    use axum::http::StatusCode;

    #[tokio::test]
    async fn txs_by_hash_cbor_happy_path() {
        let app = TestApp::new();
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/cbor");
        let body: TxContentCbor = get_ok(&app, &path).await;
        let cbor = hex::decode(&body.cbor).unwrap();
        assert_eq!(cbor[0], 0x84);
        let tx = pallas::ledger::traverse::MultiEraTx::decode(&cbor).unwrap();
        assert_eq!(tx.hash().to_string(), tx_hash);
    }

    /// Byron, Shelley, Allegra and Mary txs answer their bytes as on chain.
    #[tokio::test]
    async fn txs_by_hash_cbor_pre_alonzo_answers_on_chain_bytes() {
        use crate::mapping::txs::tx_cbor_tests::{on_chain_txs, pre_alonzo_blocks};
        use pallas::ledger::traverse::MultiEraBlock;

        let blocks = pre_alonzo_blocks();
        let raws: Vec<_> = blocks
            .iter()
            .map(|(_, raw)| std::sync::Arc::new(raw.clone()))
            .collect();
        let app = TestApp::new_with_archived_blocks(dolos_cardano::include::mainnet::load(), &raws);

        for (era, raw) in &blocks {
            let block = MultiEraBlock::decode(raw).unwrap();

            for (tx, expected) in block.txs().iter().zip(on_chain_txs(raw)) {
                let path = format!("/txs/{}/cbor", tx.hash());
                let body: TxContentCbor = get_ok(&app, &path).await;
                assert_eq!(body.cbor, hex::encode(expected), "{era} {path}");
            }
        }
    }

    #[tokio::test]
    async fn txs_by_hash_cbor_malformed_hash_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{INVALID_HASH}/cbor");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_cbor_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{MISSING_HASH}/cbor");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_cbor_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/cbor");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
