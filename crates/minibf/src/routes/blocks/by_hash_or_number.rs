use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use blockfrost_openapi::models::block_content::BlockContent;
use dolos_core::Domain;
use itertools::Either;

use crate::{error::Error, Facade};

use super::{
    build_block_model, genesis, load_block_by_hash_or_number, parse_hash_or_number, tip_block,
};

pub async fn by_hash_or_number<D>(
    Path(hash_or_number): Path<String>,
    State(domain): State<Facade<D>>,
) -> Result<Json<BlockContent>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let hash_or_number = parse_hash_or_number(&hash_or_number)?;

    let block = match load_block_by_hash_or_number(&domain, &hash_or_number).await {
        Ok(block) => block,
        Err(Error::Code(StatusCode::NOT_FOUND)) => {
            if let Either::Left(hash) = &hash_or_number {
                if genesis::is_genesis_hash(&domain, hash).map_err(Error::Code)? {
                    if let Some(block) = genesis::genesis_block(&domain).map_err(Error::Code)? {
                        return Ok(Json(block));
                    }
                }
            }

            return Err(Error::Code(StatusCode::NOT_FOUND));
        }
        Err(e) => return Err(e),
    };

    let chain = domain.get_chain_summary()?;

    let tip = tip_block(&domain)?;
    let model = build_block_model(&domain, &block, &tip, &chain).await?;

    Ok(Json(model))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::blocks::testing::*;
    use crate::test_support::{TestApp, TestFault};

    #[tokio::test]
    async fn blocks_by_hash_or_number_happy_path() {
        let app = TestApp::new();
        let block_hash = app.vectors().block_hash.as_str();
        let path = format!("/blocks/{block_hash}");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: BlockContent =
            serde_json::from_slice(&bytes).expect("failed to parse block content");
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_bad_request() {
        let app = TestApp::new();
        let path = format!("/blocks/{}", invalid_block());
        assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_wrong_hash_length_bad_request() {
        let app = TestApp::new();
        let short = &missing_block()[2..];
        let long = format!("{}00", missing_block());

        for hash in [short, long.as_str()] {
            for route in ["", "/next", "/previous", "/txs", "/txs/cbor", "/addresses"] {
                let path = format!("/blocks/{hash}{route}");
                assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
            }
        }
    }

    /// Blockfrost finds a block from its lowercase hex alone: a hash with an
    /// uppercase digit is a 404 on every block route, whatever it names.
    #[tokio::test]
    async fn blocks_by_hash_or_number_uppercase_hex_not_found() {
        use crate::routes::assets::testing::uppercase_spellings;

        let app = TestApp::new();
        let block_hash = app.vectors().block_hash.clone();

        for hash in uppercase_spellings(&block_hash) {
            for route in ["", "/next", "/previous", "/txs", "/txs/cbor", "/addresses"] {
                let path = format!("/blocks/{hash}{route}");
                assert_status(&app, &path, StatusCode::NOT_FOUND).await;
            }
        }
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_not_found() {
        let app = TestApp::new();
        let path = format!("/blocks/{}", missing_block());
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    /// Hosted Blockfrost, on preprod on 2026-12-15: `/blocks/999999999`,
    /// its sub-routes and `/blocks/2147483647` answer 404, and
    /// `/blocks/2147483648`, `/blocks/99999999999999999999` and `/blocks/-1`
    /// answer 400 "Missing, out of range or malformed block number.".
    #[tokio::test]
    async fn a_block_number_past_the_tip_is_a_block_not_found() {
        let app = TestApp::new();

        for number in ["999999999", "2147483647"] {
            for suffix in ["", "/txs", "/txs/cbor", "/next", "/previous", "/addresses"] {
                let path = format!("/blocks/{number}{suffix}");
                let body = app.get_error_body(&path, StatusCode::NOT_FOUND).await;
                assert_eq!(body, crate::test_support::not_found_body(), "{path}");
            }
        }

        for number in ["2147483648", "99999999999999999999", "-1"] {
            for suffix in ["", "/txs", "/next"] {
                let path = format!("/blocks/{number}{suffix}");
                let body = app.get_error_body(&path, StatusCode::BAD_REQUEST).await;
                assert_eq!(
                    body["message"], "Missing, out of range or malformed block number.",
                    "{path}"
                );
            }
        }
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let path = "/blocks/1".to_string();
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_genesis() {
        let app = TestApp::new();
        let first = app.vectors().blocks.first().expect("missing block vectors");

        let (status, bytes) = app.get_bytes(&format!("/blocks/{GENESIS_HASH}")).await;
        assert_eq!(status, StatusCode::OK);

        let genesis: BlockContent =
            serde_json::from_slice(&bytes).expect("failed to parse genesis block");
        assert_eq!(genesis.hash, GENESIS_HASH);
        assert_eq!(genesis.height, None);
        assert_eq!(genesis.previous_block, None);

        // the genesis block has no number, so block 0 is only ever a real block
        assert_status(&app, "/blocks/0", StatusCode::NOT_FOUND).await;

        // the first real block links back to genesis
        let block = get_blocks(&app, &format!("/blocks/{}/next", GENESIS_HASH)).await;
        assert_eq!(block[0].hash, first.block_hash);
        assert_eq!(block[0].previous_block.as_deref(), Some(GENESIS_HASH));
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_byron_slots_and_heights() {
        let chain = mainnet_byron_chain(true);

        // a main block keeps a zero slot and epoch slot
        let block = get_block(&chain.app, &format!("/blocks/{}", chain.main[&0].hash)).await;
        assert_eq!(block.slot, Some(0));
        assert_eq!(block.epoch_slot, Some(0));
        assert_eq!(block.height, Some(1));

        // a boundary block has none, wherever it sits
        for ebb in [&chain.ebb_0, &chain.ebb_1] {
            let block = get_block(&chain.app, &format!("/blocks/{}", ebb.hash)).await;
            assert_eq!(block.slot, None);
            assert_eq!(block.epoch_slot, None);
            assert_eq!(block.height, None);
            assert_eq!(block.slot_leader, "Epoch boundary slot leader");
        }
    }

    #[tokio::test]
    async fn blocks_by_hash_or_number_boundary_block_with_pruned_parent() {
        let chain = pruned_mainnet_byron_chain(21600);

        // a boundary block has no height to tell it from the first block, so
        // its header decides: this one follows a pruned block, not genesis
        let block = get_block(&chain.app, &format!("/blocks/{}", chain.ebb_1.hash)).await;
        assert_eq!(block.height, None);
        assert_eq!(block.previous_block, None);
    }

    #[tokio::test]
    async fn blocks_by_number_skips_boundary_blocks() {
        let chain = mainnet_byron_chain(true);

        // boundary block 0 holds number 0, which db-sync gives no block
        assert_status(&chain.app, "/blocks/0", StatusCode::NOT_FOUND).await;

        let block = get_block(&chain.app, "/blocks/1").await;
        assert_eq!(block.hash, chain.main[&0].hash);

        // boundary block 1 repeats the number of the block before it
        let last = &chain.main[&21599];
        assert_eq!(chain.ebb_1.number, last.number);

        let block = get_block(&chain.app, &format!("/blocks/{}", last.number)).await;
        assert_eq!(block.hash, last.hash);

        let block = get_block(&chain.app, &format!("/blocks/{}", last.number + 1)).await;
        assert_eq!(block.hash, chain.main[&21600].hash);
    }

    /// The next block is looked for a window of slots at a time. These two
    /// sit 86,436 slots apart, far past the first window, and nothing follows
    /// the second.
    #[tokio::test]
    async fn blocks_by_hash_or_number_finds_the_next_block_across_a_gap() {
        let blocks: Vec<dolos_core::RawBlock> =
            include_str!("../../../testdata/preview-shelley-blocks.txt")
                .lines()
                .filter(|line| !line.starts_with('#'))
                .map(|line| {
                    let (_, cbor) = line.split_once(' ').unwrap();
                    std::sync::Arc::new(hex::decode(cbor).unwrap())
                })
                .collect();

        let app =
            TestApp::new_with_archived_blocks(dolos_cardano::include::preview::load(), &blocks);

        let first = get_block(&app, "/blocks/slot/86400").await;
        let second = get_block(&app, "/blocks/slot/172836").await;

        let by_hash = get_block(&app, &format!("/blocks/{}", first.hash)).await;
        assert_eq!(by_hash.next_block.as_deref(), Some(second.hash.as_str()));

        let by_hash = get_block(&app, &format!("/blocks/{}", second.hash)).await;
        assert_eq!(by_hash.next_block, None);
    }
}
