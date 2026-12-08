use axum::{extract::State, Json};
use blockfrost_openapi::models::genesis_content::GenesisContent;
use dolos_core::Domain;

use crate::error::Error;
use crate::{
    mapping::{genesis::GenesisModelBuilder, IntoModel as _},
    Facade,
};

pub async fn naked<D: Domain>(
    State(domain): State<Facade<D>>,
) -> Result<Json<GenesisContent>, Error> {
    let model = GenesisModelBuilder {
        genesis: &domain.genesis(),
    };

    Ok(model.into_response()?)
}

#[cfg(test)]
mod tests {
    use crate::test_support::{internal_error_body, TestApp, TestFault};
    use axum::http::StatusCode;
    use blockfrost_openapi::models::genesis_content::GenesisContent;

    #[tokio::test]
    async fn genesis_happy_path() {
        let app = TestApp::new();
        let (status, bytes) = app.get_bytes("/genesis").await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: GenesisContent =
            serde_json::from_slice(&bytes).expect("failed to parse genesis content");
    }

    #[tokio::test]
    async fn genesis_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::GenesisError));
        let body = app
            .get_error_body("/genesis", StatusCode::INTERNAL_SERVER_ERROR)
            .await;

        assert_eq!(body, internal_error_body());
    }
}
