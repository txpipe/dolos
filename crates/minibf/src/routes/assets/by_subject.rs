use axum::extract::{Path, State};
use dolos_cardano::periods::assets::WalkBudget;
use dolos_core::Domain;

use crate::{
    error::Error,
    mapping::{
        assets::{asset_json, load_asset_builder, odd_subject_not_found},
        direct_json::DirectJson,
    },
    Facade,
};

pub async fn by_subject<D>(
    Path(unit): Path<String>,
    State(domain): State<Facade<D>>,
) -> Result<DirectJson, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    odd_subject_not_found(&unit)?;

    let budget = WalkBudget::new(domain.config.max_scan_items());
    let model = load_asset_builder(&domain, unit, &budget).await?;

    // `onchain_metadata` is a `HashMap`: its key order changes per instance
    Ok(DirectJson::encode(&asset_json(
        model.into_model(&domain).await?,
    )?))
}

#[cfg(test)]
mod tests {

    use crate::{
        routes::assets::testing::*,
        test_support::{TestApp, TestFault},
    };
    use axum::http::StatusCode;
    use blockfrost_openapi::models::asset::Asset;

    #[tokio::test]
    async fn assets_by_subject_happy_path() {
        let app = TestApp::new();
        let asset = app.vectors().asset_unit.as_str();
        let path = format!("/assets/{asset}");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: Asset = serde_json::from_slice(&bytes).expect("failed to parse asset");
    }

    /// The facts the read folds land in their Blockfrost fields: the default
    /// chain mints its asset in every tx, so its first tx is the first mint.
    #[tokio::test]
    async fn assets_by_subject_reports_the_first_mint_tx() {
        let app = TestApp::new();
        let asset = app.vectors().asset_unit.as_str();
        let (status, bytes) = app.get_bytes(&format!("/assets/{asset}")).await;
        assert_eq!(status, StatusCode::OK);

        let asset: Asset = serde_json::from_slice(&bytes).expect("failed to parse asset");

        assert_eq!(asset.initial_mint_tx_hash, app.vectors().tx_hash);
        assert_ne!(asset.quantity, "0");
        assert!(asset.mint_or_burn_count > 0);
    }

    /// A Conway block at `slot` whose one tx mints a CIP-68 pair under
    /// `policy`: the reference token (label 100), held with an inline datum
    /// that names it, and the user NFT (label 222).
    fn cip68_pair_block(slot: u64, policy: [u8; 28]) -> dolos_core::RawBlock {
        use pallas::{
            codec::utils::{Bytes, CborWrap, KeepRaw, KeyValuePairs, MaybeIndefArray, NonZeroInt},
            codec::utils::{PositiveCoin, Set},
            ledger::{
                addresses::Address,
                primitives::{
                    conway::{
                        DatumOption, PostAlonzoTransactionOutput, TransactionBody,
                        TransactionOutput, Value,
                    },
                    BigInt, Constr, PlutusData,
                },
            },
        };

        let reference = Bytes::from([[0x00, 0x06, 0x43, 0xb0].as_slice(), b"PAIR"].concat());
        let user = Bytes::from([[0x00, 0x0d, 0xe1, 0x40].as_slice(), b"PAIR"].concat());

        let text = |x: &str| PlutusData::BoundedBytes(x.as_bytes().to_vec().into());

        let datum = PlutusData::Constr(Constr {
            tag: 121,
            any_constructor: None,
            fields: MaybeIndefArray::Def(vec![
                PlutusData::Map(KeyValuePairs::Def(vec![
                    (text("name"), text("Pair")),
                    (text("description"), text("A pair")),
                    (text("website"), text("https://pair")),
                    (text("image"), text("ipfs://pair")),
                    (text("mediaType"), text("image/png")),
                    (text("author"), text("Dolos")),
                ])),
                PlutusData::BigInt(BigInt::Int(1.into())),
                PlutusData::Constr(Constr {
                    tag: 121,
                    any_constructor: None,
                    fields: MaybeIndefArray::Def(vec![]),
                }),
            ]),
        });

        let address = Address::from_bech32(
            &dolos_testing::synthetic::SyntheticBlockConfig::default().address,
        )
        .unwrap();

        let holding = |name: &Bytes| {
            Value::Multiasset(
                0,
                std::collections::BTreeMap::from([(
                    policy.into(),
                    std::collections::BTreeMap::from([(
                        name.clone(),
                        PositiveCoin::try_from(1).unwrap(),
                    )]),
                )]),
            )
        };

        let output = |value, datum_option| {
            TransactionOutput::PostAlonzo(KeepRaw::from(PostAlonzoTransactionOutput {
                address: Bytes::from(address.to_vec()),
                value,
                datum_option,
                script_ref: None,
            }))
        };

        let mint = std::collections::BTreeMap::from([(
            policy.into(),
            std::collections::BTreeMap::from([
                (reference.clone(), NonZeroInt::try_from(1).unwrap()),
                (user.clone(), NonZeroInt::try_from(1).unwrap()),
            ]),
        )]);

        let body = TransactionBody {
            inputs: Set::from(vec![]),
            outputs: vec![
                output(
                    holding(&reference),
                    Some(KeepRaw::from(DatumOption::Data(CborWrap(KeepRaw::from(
                        datum,
                    ))))),
                ),
                output(holding(&user), None),
            ],
            fee: 0,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: Some(mint),
            script_data_hash: None,
            collateral: None,
            required_signers: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: None,
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
        };

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_txs_at(
            slot,
            slot,
            None,
            vec![(body, true)],
            None,
        );

        raw
    }

    /// A CIP-68 user token reports the on-chain metadata its reference
    /// token's datum carries: the lookup reads the reference token's metadata
    /// tx, not the user token's.
    #[tokio::test]
    async fn assets_by_subject_reads_a_user_token_from_its_reference() {
        use dolos_core::{import::ImportExt as _, Domain as _, StateStore as _};

        let policy = [0x5a; 28];

        let app = TestApp::new_with_cfg_and_setup(Default::default(), |domain, _| {
            let tip = domain.state().read_cursor().unwrap().unwrap().slot();
            domain
                .import_blocks(vec![cip68_pair_block(tip + 1, policy)])
                .unwrap();
        });

        let unit = format!("{}000de14050414952", hex::encode(policy));
        let (status, bytes) = app.get_bytes(&format!("/assets/{unit}")).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );

        let asset: serde_json::Value = serde_json::from_slice(&bytes).unwrap();

        assert_eq!(asset["onchain_metadata_standard"], "CIP68v1");
        assert_eq!(asset["onchain_metadata"]["name"], "Pair");
        assert_eq!(asset["onchain_metadata"]["image"], "ipfs://pair");
    }

    /// The datum lists its properties unsorted, and the metadata lands in a
    /// `HashMap`: every request gets the same bytes, with sorted keys. The
    /// standard does not define `author` or `website`, so they stay CBOR hex.
    #[tokio::test]
    async fn assets_by_subject_onchain_metadata_has_stable_bytes() {
        use dolos_core::{import::ImportExt as _, Domain as _, StateStore as _};

        let policy = [0x5a; 28];

        let app = TestApp::new_with_cfg_and_setup(Default::default(), |domain, _| {
            let tip = domain.state().read_cursor().unwrap().unwrap().slot();
            domain
                .import_blocks(vec![cip68_pair_block(tip + 1, policy)])
                .unwrap();
        });

        let path = format!("/assets/{}000de14050414952", hex::encode(policy));
        let (status, expected) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        for _ in 0..16 {
            let (status, actual) = app.get_bytes(&path).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(actual, expected, "response changed for {path}");
        }

        let body = std::str::from_utf8(&expected).unwrap();
        let metadata = &body[body.find("\"onchain_metadata\":").unwrap()..];
        let expected_metadata = concat!(
            r#""onchain_metadata":{"author":"45446f6c6f73","description":"A pair","#,
            r#""image":"ipfs://pair","mediaType":"image/png","name":"Pair","#,
            r#""website":"4c68747470733a2f2f70616972"}"#,
        );
        assert!(metadata.starts_with(expected_metadata), "{body}");
    }

    /// The route renders a nested CIP-25 property in full.
    #[tokio::test]
    async fn assets_by_subject_renders_nested_cip25_metadata() {
        use crate::test_support::{block_with_metadata, nested_metadatum, NESTING};
        use dolos_core::{import::ImportExt as _, Domain as _, StateStore as _};
        use pallas::{
            codec::utils::{Bytes, KeyValuePairs, NonZeroInt},
            ledger::primitives::Metadatum,
        };
        use std::collections::BTreeMap;

        let policy = [0x5b; 28];
        let text = |x: &str| Metadatum::Text(x.to_string());
        let map = |kvs: Vec<(Metadatum, Metadatum)>| Metadatum::Map(KeyValuePairs::Def(kvs));

        let properties = map(vec![
            (text("name"), text("Nest")),
            (text("nested"), nested_metadatum(NESTING)),
        ]);
        let metadata = map(vec![(
            text(&hex::encode(policy)),
            map(vec![(text("nest"), properties)]),
        )]);
        let mint = BTreeMap::from([(
            policy.into(),
            BTreeMap::from([(
                Bytes::from(b"nest".to_vec()),
                NonZeroInt::try_from(1).unwrap(),
            )]),
        )]);

        let app = TestApp::new_with_cfg_and_setup(Default::default(), |domain, _| {
            let tip = domain.state().read_cursor().unwrap().unwrap().slot();
            domain
                .import_blocks(vec![block_with_metadata(
                    tip + 1,
                    Some(mint),
                    vec![(721, metadata)],
                )])
                .unwrap();
        });

        let path = format!("/assets/{}{}", hex::encode(policy), hex::encode("nest"));
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK);

        let arrays = NESTING - 1;
        let nested = format!(r#""nested":{}0{}"#, "[".repeat(arrays), "]".repeat(arrays));
        let body = String::from_utf8(bytes).unwrap();
        assert!(body.contains(r#""onchain_metadata":{"name":"Nest","#));
        assert!(body.contains(&nested));
    }

    #[tokio::test]
    async fn assets_by_subject_bad_request() {
        let app = TestApp::new();
        for asset in invalid_assets() {
            let path = format!("/assets/{asset}");
            assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
        }
    }

    #[tokio::test]
    async fn assets_by_subject_not_found() {
        let app = TestApp::new();
        let path = format!("/assets/{}", missing_asset());
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    /// Blockfrost takes a subject with an odd count of hex digits for a valid
    /// shape here. No asset has such a subject, so it is a 404, not a 400.
    #[tokio::test]
    async fn assets_by_subject_odd_subject_not_found() {
        let app = TestApp::new();
        let asset = app.vectors().asset_unit.as_str();

        // the asset of the chain with one digit more and one digit less
        let near = [format!("{asset}0"), asset[..asset.len() - 1].to_string()];

        for subject in odd_assets().into_iter().chain(near) {
            let path = format!("/assets/{subject}");
            assert_status(&app, &path, StatusCode::NOT_FOUND).await;
        }
    }

    #[tokio::test]
    async fn assets_by_subject_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        let asset = app.vectors().asset_unit.as_str();
        let path = format!("/assets/{asset}");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    /// The token registry the asset route reads, and how often it was asked
    /// for its metadata.
    mod registry {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        use axum::{extract::Path, http::StatusCode, routing::get, Router};
        use dolos_core::{config::MinibfConfig, CacheStore as _, Domain as _};
        use dolos_testing::synthetic::SyntheticBlockConfig;

        use crate::test_support::{TestApp, TestDomainBuilder};

        /// The default chain, served with a token registry at
        /// `/metadata/{unit}` that answers `entry` for the chain's asset, or
        /// 404 without one, as the testnet registry does; and the count of
        /// the requests the registry gets.
        async fn served(
            entry: Option<serde_json::Value>,
        ) -> (TestApp, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
            let cfg = SyntheticBlockConfig {
                block_count: 5,
                txs_per_block: 3,
                ..Default::default()
            };

            let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();

            // the registry spells a subject in lowercase
            let unit = vectors.asset_unit.to_lowercase();
            let asked = Arc::new(AtomicUsize::new(0));

            let router = Router::new().route(
                "/metadata/{unit}",
                get({
                    let asked = asked.clone();

                    move |Path(asked_for): Path<String>| {
                        asked.fetch_add(1, Ordering::SeqCst);

                        let answer = match &entry {
                            Some(entry) if asked_for == unit => (StatusCode::OK, entry.to_string()),
                            _ => (StatusCode::NOT_FOUND, String::new()),
                        };

                        async move { answer }
                    }
                }),
            );

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

            let mut minibf = MinibfConfig::new("[::]:0".parse().unwrap());
            minibf.token_registry_url = Some(url);

            let app = TestApp::from_domain(domain, vectors, None, minibf);

            (app, asked, server)
        }

        /// Asserts the registry cache still holds a fresh answer for the
        /// chain's asset. A repeat that found it stale would answer from it
        /// and ask again in the background, which the registry's count
        /// cannot show yet.
        fn assert_kept_fresh(app: &TestApp) {
            let unit = app.vectors().asset_unit.to_lowercase();
            let kept = app
                .facade()
                .cache()
                .get(crate::token_registry::TOKEN_REGISTRY.name, unit.as_bytes());

            assert!(kept.is_some(), "no fresh registry answer for {unit}");
        }

        /// The `metadata` of `/assets/{asset}` for the chain's asset.
        async fn metadata_of(app: &TestApp) -> serde_json::Value {
            let path = format!("/assets/{}", app.vectors().asset_unit);
            let (status, bytes) = app.get_bytes(&path).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "{}",
                String::from_utf8_lossy(&bytes)
            );

            let asset: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            asset["metadata"].clone()
        }

        /// A registered asset asked for twice within the registry cache's
        /// lifetime carries the registry's metadata both times, and the
        /// registry is asked once.
        #[tokio::test]
        async fn a_registered_asset_asked_again_asks_the_registry_once() {
            let entry = serde_json::json!({
                "name": { "value": "registered" },
                "description": { "value": "a registered token" },
                "ticker": { "value": "REG" },
                "decimals": { "value": 2 },
            });

            let (app, asked, server) = served(Some(entry)).await;

            for _ in 0..2 {
                let metadata = metadata_of(&app).await;
                assert_eq!(metadata["name"], "registered", "{metadata}");
                assert_eq!(metadata["ticker"], "REG", "{metadata}");
                assert_eq!(metadata["decimals"], 2, "{metadata}");
            }

            assert_kept_fresh(&app);
            server.abort();
            assert_eq!(asked.load(Ordering::SeqCst), 1);
        }

        /// An asset the registry holds no entry for, asked for twice within
        /// the registry cache's lifetime, carries no metadata both times, and
        /// the registry is asked once: "not registered" is kept too.
        #[tokio::test]
        async fn an_unregistered_asset_asked_again_asks_the_registry_once() {
            let (app, asked, server) = served(None).await;

            for _ in 0..2 {
                let metadata = metadata_of(&app).await;
                assert!(metadata.is_null(), "{metadata}");
            }

            assert_kept_fresh(&app);
            server.abort();
            assert_eq!(asked.load(Ordering::SeqCst), 1);
        }
    }
}
