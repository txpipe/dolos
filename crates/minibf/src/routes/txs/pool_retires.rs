use axum::{
    extract::{Path, State},
    Json,
};
use blockfrost_openapi::models::tx_content_pool_retires_inner::TxContentPoolRetiresInner;
use dolos_core::Domain;

use crate::{
    mapping::{txs::TxModelBuilder, IntoModel as _},
    Facade,
};

use super::parse_tx_hash;
use crate::error::Error;

pub async fn by_hash_pool_retires<D>(
    Path(tx_hash): Path<String>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<TxContentPoolRetiresInner>>, Error>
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
    async fn txs_by_hash_pool_retires_happy_path() {
        let app = TestApp::new();
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/pool_retires");
        let _: Vec<TxContentPoolRetiresInner> = get_ok(&app, &path).await;
    }

    #[tokio::test]
    async fn txs_by_hash_pool_retires_malformed_hash_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{INVALID_HASH}/pool_retires");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_pool_retires_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{MISSING_HASH}/pool_retires");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_pool_retires_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/pool_retires");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
