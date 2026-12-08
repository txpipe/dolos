use axum::{
    extract::{Path, State},
    Json,
};
use blockfrost_openapi::models::tx_content_stake_addr_inner::TxContentStakeAddrInner;
use dolos_core::Domain;

use crate::{
    mapping::{txs::TxModelBuilder, IntoModel as _},
    Facade,
};

use super::parse_tx_hash;
use crate::error::Error;

pub async fn by_hash_stakes<D>(
    Path(tx_hash): Path<String>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<TxContentStakeAddrInner>>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let hash = parse_tx_hash(&tx_hash)?;

    let network = domain.get_network_id()?;

    let (raw, order) = domain.get_block_by_tx_hash(&hash).await?;

    let tx = TxModelBuilder::new(&raw, order)?.with_network(network);

    Ok(tx.into_response()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::txs::testing::*;
    use crate::test_support::{TestApp, TestFault};
    use axum::http::StatusCode;

    #[tokio::test]
    async fn txs_by_hash_stakes_happy_path() {
        let app = TestApp::new();
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/stakes");
        let _: Vec<TxContentStakeAddrInner> = get_ok(&app, &path).await;
    }

    /// `stake_cert_count` counts every certificate `/stakes` lists,
    /// deregistrations included, in a Conway block: the legacy
    /// registration and deregistration tags and the `Reg` / `UnReg` pair.
    #[tokio::test]
    async fn txs_stake_cert_count_matches_stakes_rows() {
        use blockfrost_openapi::models::tx_content::TxContent;
        use dolos_testing::synthetic::SyntheticBlockConfig;
        use pallas::ledger::primitives::{conway::Certificate, StakeCredential};

        let key = StakeCredential::AddrKeyhash([0x6a; 28].into());
        let conway = StakeCredential::AddrKeyhash([0x6b; 28].into());

        let app = TestApp::new_with_cfg(SyntheticBlockConfig {
            block_count: 2,
            plain_txs: true,
            extra_certs_by_block: vec![
                vec![vec![
                    Certificate::StakeRegistration(key.clone()),
                    Certificate::StakeDeregistration(key),
                ]],
                vec![vec![
                    Certificate::Reg(conway.clone(), 2_000_000),
                    Certificate::UnReg(conway, 2_000_000),
                ]],
            ],
            ..Default::default()
        });

        for block in 0..2 {
            let tx = app.vectors().blocks[block].tx_hashes[0].clone();

            let content: TxContent = get_ok(&app, &format!("/txs/{tx}")).await;
            let stakes: Vec<TxContentStakeAddrInner> =
                get_ok(&app, &format!("/txs/{tx}/stakes")).await;

            let registrations: Vec<bool> = stakes.iter().map(|x| x.registration).collect();
            assert_eq!(registrations, [true, false], "block {block}");
            assert_eq!(content.stake_cert_count, 2, "block {block}");
        }
    }

    /// The same in a pre-Conway (Alonzo) block, whose certificates take the
    /// `AlonzoCompatible` shape.
    #[tokio::test]
    async fn txs_stake_cert_count_matches_stakes_rows_pre_conway() {
        use blockfrost_openapi::models::tx_content::TxContent;
        use dolos_core::import::ImportExt as _;
        use dolos_testing::synthetic::{sample_alonzo_block, SyntheticBlockConfig};
        use pallas::{
            crypto::hash::Hash,
            ledger::primitives::{alonzo::Certificate, StakeCredential, TransactionInput},
        };

        let key = StakeCredential::AddrKeyhash([0x6c; 28].into());
        let mut tx_hash = None;

        let app = TestApp::new_with_cfg_and_setup(
            SyntheticBlockConfig {
                block_count: 1,
                txs_per_block: 1,
                ..Default::default()
            },
            |domain, vectors| {
                let last = vectors.blocks.last().expect("chain has no blocks");
                let prev: Hash<32> = last.block_hash.parse().expect("bad block hash");

                // spend a live output of the synthetic chain: the roll
                // pipeline resolves every input it applies
                let input = TransactionInput {
                    transaction_id: last.tx_hashes[0].parse().expect("bad tx hash"),
                    index: 0,
                };

                let (raw, _, tx) = sample_alonzo_block(
                    last.block_number + 1,
                    last.slot + 1,
                    Some(prev),
                    input,
                    vec![
                        Certificate::StakeRegistration(key.clone()),
                        Certificate::StakeDeregistration(key),
                    ],
                    None,
                );

                domain
                    .import_blocks(vec![raw])
                    .expect("failed to import alonzo block");
                tx_hash = Some(tx);
            },
        );

        let tx = tx_hash.expect("setup ran");

        let content: TxContent = get_ok(&app, &format!("/txs/{tx}")).await;
        let stakes: Vec<TxContentStakeAddrInner> = get_ok(&app, &format!("/txs/{tx}/stakes")).await;

        let registrations: Vec<bool> = stakes.iter().map(|x| x.registration).collect();
        assert_eq!(registrations, [true, false]);
        assert_eq!(content.stake_cert_count, 2);
    }

    #[tokio::test]
    async fn txs_by_hash_stakes_malformed_hash_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{INVALID_HASH}/stakes");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_stakes_not_found() {
        let app = TestApp::new();
        let path = format!("/txs/{MISSING_HASH}/stakes");
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn txs_by_hash_stakes_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let tx_hash = app.vectors().tx_hash.as_str();
        let path = format!("/txs/{tx_hash}/stakes");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
}
