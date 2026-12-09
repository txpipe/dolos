use axum::{
    extract::{Path, State},
    Json,
};
use blockfrost_openapi::models::tx_content_redeemers_inner::TxContentRedeemersInner;
use dolos_core::Domain;

use crate::{
    mapping::{txs::TxModelBuilder, IntoModel as _},
    Facade,
};

use super::parse_tx_hash;
use crate::error::Error;

pub async fn by_hash_redeemers<D>(
    Path(tx_hash): Path<String>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<TxContentRedeemersInner>>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let hash = parse_tx_hash(&tx_hash)?;

    let (raw, order) = domain.get_block_by_tx_hash(&hash).await?;

    let chain = domain.get_chain_summary()?;

    let mut builder = TxModelBuilder::new(&raw, order)?
        .with_chain(chain)
        .with_historical_pparams::<D>(&domain)?;

    let deps = builder.required_deps()?;
    let deps = domain.get_tx_batch(deps).await?;

    for (key, cbor) in deps.iter() {
        if let Some(cbor) = cbor {
            builder.load_dep(*key, cbor)?;
        }
    }

    Ok(builder.into_response()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::txs::testing::*;
    use crate::test_support::{TestApp, TestFault};
    use axum::http::StatusCode;

    #[tokio::test]
    async fn txs_by_hash_redeemers_happy_path() {
        let app = TestApp::new();
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/redeemers");
        let _: Vec<TxContentRedeemersInner> = get_ok(&app, &path).await;
    }

    #[tokio::test]
    async fn txs_by_hash_redeemers_byron_tx_is_empty() {
        use crate::test_support::{byron_app, byron_block, byron_tx};
        use dolos_core::TxoRef;
        use pallas::ledger::traverse::MultiEraBlock;

        let raw = byron_block(
            11,
            vec![byron_tx(&[TxoRef([0x77; 32].into(), 0)], &[1_000_000])],
        );
        let tx_hash = MultiEraBlock::decode(&raw).unwrap().txs()[0].hash();
        let app = byron_app(vec![raw]);

        let parsed: Vec<TxContentRedeemersInner> =
            get_ok(&app, &format!("/txs/{tx_hash}/redeemers")).await;
        assert!(parsed.is_empty());
    }

    #[tokio::test]
    async fn txs_by_hash_redeemers_malformed_hash_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{INVALID_HASH}/redeemers");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_redeemers_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{MISSING_HASH}/redeemers");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_redeemers_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/redeemers");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
