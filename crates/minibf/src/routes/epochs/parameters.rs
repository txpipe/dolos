use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use dolos_cardano::{model::EpochState, ChainSummary, SHELLEY_PROTOCOL};
use dolos_core::Domain;
use pallas::ledger::primitives::Epoch;

use crate::{
    error::Error,
    mapping::{
        epochs::{EpochParametersBody, ParametersModelBuilder},
        IntoModel as _,
    },
    Facade,
};

use super::{current_epoch, load_epoch_state, parse_epoch};

/// Whether `epoch` falls in an era before Shelley. Blockfrost keeps no
/// protocol parameters for those epochs.
fn is_byron_epoch(chain: &ChainSummary, epoch: Epoch) -> bool {
    !chain.is_empty() && *chain.protocol_and_era_for_epoch(epoch).0 < SHELLEY_PROTOCOL
}

pub async fn by_number_parameters<D: Domain>(
    State(domain): State<Facade<D>>,
    Path(number): Path<String>,
) -> Result<Json<EpochParametersBody>, Error>
where
    Option<EpochState>: From<D::Entity>,
{
    let epoch = parse_epoch(&number)?;

    let (chain, current) = current_epoch(&domain)?;

    if is_byron_epoch(&chain, epoch) {
        return Err(StatusCode::NOT_FOUND.into());
    }

    let state = load_epoch_state(&domain, &chain, current, epoch)?;

    // Like `build_epoch_content`: the live state of the current epoch can
    // carry another number than the one requested.
    let model = ParametersModelBuilder {
        epoch,
        params: state.pparams.live().cloned().unwrap_or_default(),
        genesis: &domain.genesis(),
        nonce: state.nonces.map(|x| x.active.to_string()),
    };

    Ok(Json(model.into_model()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::epochs::testing::*;
    use crate::test_support::{TestApp, TestFault};
    use blockfrost_openapi::models::epoch_param_content::EpochParamContent;

    #[tokio::test]
    async fn epochs_by_number_parameters_happy_path() {
        let app = TestApp::new();
        let path = "/epochs/0/parameters";
        let _: EpochParamContent = get_ok(&app, path).await;
    }

    #[test]
    fn an_epoch_before_shelley_is_byron() {
        use dolos_cardano::{EraBoundary, EraState};

        let era = |protocol, epoch| EraState {
            start: EraBoundary {
                epoch,
                slot: epoch * 100,
                timestamp: epoch * 100,
            },
            end: None,
            epoch_length: 100,
            slot_length: 1,
            protocol,
        };
        let close = |mut era: EraState, epoch| {
            era.end = Some(EraBoundary {
                epoch,
                slot: epoch * 100,
                timestamp: epoch * 100,
            });
            era
        };

        let mut chain = ChainSummary::default();
        assert!(!is_byron_epoch(&chain, 0));

        chain.append_era(0, close(era(0, 0), 1));
        chain.append_era(1, close(era(1, 1), 208));
        chain.append_era(2, era(2, 208));

        for epoch in [0, 1, 207] {
            assert!(is_byron_epoch(&chain, epoch), "{epoch}");
        }
        for epoch in [208, 209, 999_999] {
            assert!(!is_byron_epoch(&chain, epoch), "{epoch}");
        }
    }

    /// On a chain still in Byron, the current epoch has no parameters.
    #[tokio::test]
    async fn epochs_by_number_parameters_of_a_byron_epoch_are_not_found() {
        let app = TestApp::new_with_archived_blocks(dolos_cardano::include::mainnet::load(), &[]);
        let body = app
            .get_error_body("/epochs/0/parameters", StatusCode::NOT_FOUND)
            .await;
        assert_eq!(
            body["message"],
            "The requested component has not been found."
        );
    }

    #[tokio::test]
    async fn epochs_by_number_parameters_bad_request() {
        let app = TestApp::new();
        let path = "/epochs/not-a-number/parameters";
        assert_status(&app, path, StatusCode::BAD_REQUEST).await;
    }

    #[tokio::test]
    async fn epochs_by_number_parameters_not_found() {
        let app = TestApp::new();
        let path = "/epochs/999999/parameters";
        assert_status(&app, path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn epochs_by_number_parameters_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        let path = "/epochs/0/parameters";
        assert_status(&app, path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    #[tokio::test]
    async fn epochs_by_number_parameters_out_of_range() {
        // Past the `i32` range Blockfrost serves, the epoch is malformed, not
        // missing.
        let app = TestApp::new();
        assert_status(
            &app,
            "/epochs/2147483648/parameters",
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_status(
            &app,
            "/epochs/18446744073709551615/parameters",
            StatusCode::BAD_REQUEST,
        )
        .await;
    }

    #[tokio::test]
    async fn epochs_by_number_parameters_of_the_current_epoch() {
        let app = TestApp::new();
        let epoch = app.tip_epoch();
        let params: EpochParamContent = get_ok(&app, &format!("/epochs/{epoch}/parameters")).await;
        assert_eq!(params.epoch as u64, epoch);
    }

    /// Integral ratios are written as db-sync writes them, `15` and `0`,
    /// while a fractional one keeps its decimals.
    #[tokio::test]
    async fn epochs_parameters_write_integral_ratios_as_integers() {
        use dolos_cardano::{EpochValue, PParamValue};
        use dolos_core::{StateStore as _, StateWriter as _};
        use dolos_testing::{synthetic::SyntheticBlockConfig, toy_domain::ToyDomain};
        use pallas::ledger::primitives::{ExUnitPrices, RationalNumber};

        let ratio = |numerator, denominator| RationalNumber {
            numerator,
            denominator,
        };

        let app = TestApp::new_with_cfg_and_setup(SyntheticBlockConfig::default(), |domain, _| {
            let mut state = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
            let params = state
                .pparams
                .live()
                .cloned()
                .unwrap_or_default()
                .with(PParamValue::MinFeeRefScriptCostPerByte(ratio(15, 1)))
                .with(PParamValue::DecentralizationConstant(ratio(0, 1)))
                .with(PParamValue::ExecutionCosts(ExUnitPrices {
                    mem_price: ratio(577, 10_000),
                    step_price: ratio(721, 10_000_000),
                }));
            state.pparams = EpochValue::with_live(state.number, params);
            let writer = domain.state().start_writer().unwrap();
            writer.write_entity_typed(&(), &state).unwrap();
            writer.commit().unwrap();
        });
        let epoch = app.tip_epoch();

        for path in [
            "/epochs/latest/parameters".to_string(),
            format!("/epochs/{epoch}/parameters"),
        ] {
            let (status, bytes) = app.get_bytes(&path).await;
            assert_eq!(status, StatusCode::OK);
            let body = std::str::from_utf8(&bytes).unwrap();

            for token in [
                r#""min_fee_ref_script_cost_per_byte":15,"#,
                r#""decentralisation_param":0,"#,
                r#""price_mem":0.0577,"#,
                r#""price_step":0.0000721,"#,
            ] {
                assert!(body.contains(token), "{path} lacks {token} in {body}");
            }

            // Still the same model to a client that decodes it as `f64`.
            let model: EpochParamContent = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(model.min_fee_ref_script_cost_per_byte, Some(15.0));
            assert_eq!(model.decentralisation_param, 0.0);
            assert_eq!(model.price_mem, Some(0.0577));
        }
    }

    #[tokio::test]
    async fn epochs_parameters_have_stable_bytes() {
        use dolos_cardano::{EpochValue, PParamValue};
        use dolos_core::{StateStore as _, StateWriter as _};
        use dolos_testing::{synthetic::SyntheticBlockConfig, toy_domain::ToyDomain};

        let app = TestApp::new_with_cfg_and_setup(SyntheticBlockConfig::default(), |domain, _| {
            let mut state = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
            let params = state
                .pparams
                .live()
                .cloned()
                .unwrap_or_default()
                .with(PParamValue::CostModelsPlutusV1(vec![1, -2, 3]))
                .with(PParamValue::CostModelsPlutusV2(vec![4, 5, -6]))
                .with(PParamValue::CostModelsPlutusV3(vec![7, -8, 9]));
            state.pparams = EpochValue::with_live(state.number, params);
            let writer = domain.state().start_writer().unwrap();
            writer.write_entity_typed(&(), &state).unwrap();
            writer.commit().unwrap();
        });
        let epoch = app.tip_epoch();

        for path in [
            "/epochs/latest/parameters".to_string(),
            format!("/epochs/{epoch}/parameters"),
        ] {
            let (status, expected) = app.get_bytes(&path).await;
            assert_eq!(status, StatusCode::OK);

            let model: EpochParamContent = serde_json::from_slice(&expected).unwrap();
            assert_eq!(model.cost_models.unwrap().len(), 3);
            assert_eq!(model.cost_models_raw.flatten().unwrap().len(), 3);

            let body = std::str::from_utf8(&expected).unwrap();
            for field in ["cost_models", "cost_models_raw"] {
                let models = &body[body.find(&format!("\"{field}\":")).unwrap()..];
                assert!(
                    models.find("\"PlutusV1\"").unwrap() < models.find("\"PlutusV2\"").unwrap()
                );
                assert!(
                    models.find("\"PlutusV2\"").unwrap() < models.find("\"PlutusV3\"").unwrap()
                );
            }

            for _ in 0..16 {
                let (status, actual) = app.get_bytes(&path).await;
                assert_eq!(status, StatusCode::OK);
                assert_eq!(actual, expected, "response changed for {path}");
            }
        }
    }

    /// A JSON object's entries in the order the body writes them.
    #[derive(Debug, PartialEq)]
    struct Entries<T>(Vec<(String, T)>);

    impl<T> Entries<T> {
        fn keys(&self) -> Vec<&str> {
            self.0.iter().map(|(key, _)| key.as_str()).collect()
        }
    }

    impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Entries<T> {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct InOrder<T>(std::marker::PhantomData<T>);

            impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for InOrder<T> {
                type Value = Entries<T>;

                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a JSON object")
                }

                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Self::Value, A::Error> {
                    let mut entries = Vec::new();
                    while let Some(entry) = map.next_entry()? {
                        entries.push(entry);
                    }
                    Ok(Entries(entries))
                }
            }

            deserializer.deserialize_map(InOrder(std::marker::PhantomData))
        }
    }

    #[derive(serde::Deserialize)]
    struct CostModelsBody {
        cost_models: Entries<Entries<i64>>,
        cost_models_raw: Entries<Vec<i64>>,
    }

    /// The cost models of hosted Blockfrost's `/epochs/latest/parameters` on
    /// each network, in the order it writes them.
    fn hosted_cost_models() -> [(&'static str, CostModelsBody); 3] {
        let parse = |body: &str| serde_json::from_str(body).unwrap();

        [
            (
                "mainnet",
                parse(include_str!(
                    "../../../testdata/blockfrost-epoch-parameters/mainnet-latest.json"
                )),
            ),
            (
                "preprod",
                parse(include_str!(
                    "../../../testdata/blockfrost-epoch-parameters/preprod-latest.json"
                )),
            ),
            (
                "preview",
                parse(include_str!(
                    "../../../testdata/blockfrost-epoch-parameters/preview-latest.json"
                )),
            ),
        ]
    }

    /// Both parameters bodies of an app whose live cost models are `raw`.
    async fn served_cost_models(raw: &Entries<Vec<i64>>) -> Vec<(String, CostModelsBody)> {
        served_bodies(raw)
            .await
            .into_iter()
            .map(|(path, bytes)| (path, serde_json::from_slice(&bytes).unwrap()))
            .collect()
    }

    /// The bytes of both parameters bodies of an app whose live cost models
    /// are `raw`.
    async fn served_bodies(raw: &Entries<Vec<i64>>) -> Vec<(String, Vec<u8>)> {
        use dolos_cardano::{EpochValue, PParamValue};
        use dolos_core::{StateStore as _, StateWriter as _};
        use dolos_testing::{synthetic::SyntheticBlockConfig, toy_domain::ToyDomain};

        let models: Vec<_> = raw
            .0
            .iter()
            .map(|(language, values)| match language.as_str() {
                "PlutusV1" => PParamValue::CostModelsPlutusV1(values.clone()),
                "PlutusV2" => PParamValue::CostModelsPlutusV2(values.clone()),
                "PlutusV3" => PParamValue::CostModelsPlutusV3(values.clone()),
                other => panic!("unexpected language {other}"),
            })
            .collect();

        let app = TestApp::new_with_cfg_and_setup(SyntheticBlockConfig::default(), |domain, _| {
            let mut state = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
            let params = models.iter().cloned().fold(
                state.pparams.live().cloned().unwrap_or_default(),
                |params, model| params.with(model),
            );
            state.pparams = EpochValue::with_live(state.number, params);
            let writer = domain.state().start_writer().unwrap();
            writer.write_entity_typed(&(), &state).unwrap();
            writer.commit().unwrap();
        });
        let epoch = app.tip_epoch();

        let mut bodies = Vec::new();
        for path in [
            "/epochs/latest/parameters".to_string(),
            format!("/epochs/{epoch}/parameters"),
        ] {
            let (status, bytes) = app.get_bytes(&path).await;
            assert_eq!(status, StatusCode::OK);
            bodies.push((path, bytes));
        }
        bodies
    }

    /// Named cost models come in hosted Blockfrost's key order, not sorted.
    #[tokio::test]
    async fn epochs_parameters_write_cost_models_in_hosted_key_order() {
        for (network, hosted) in hosted_cost_models() {
            for (path, served) in served_cost_models(&hosted.cost_models_raw).await {
                assert_eq!(
                    served.cost_models.keys(),
                    hosted.cost_models.keys(),
                    "{network} {path}"
                );

                for ((language, served), (_, hosted)) in
                    served.cost_models.0.iter().zip(&hosted.cost_models.0)
                {
                    assert_eq!(served.keys(), hosted.keys(), "{network} {path} {language}");
                }
            }
        }
    }

    /// Reading each named model's values in the order they arrive gives back
    /// its raw vector.
    #[tokio::test]
    async fn epochs_parameters_named_cost_models_rebuild_the_raw_vectors() {
        for (network, hosted) in hosted_cost_models() {
            for (path, served) in served_cost_models(&hosted.cost_models_raw).await {
                let rebuilt: Vec<(String, Vec<i64>)> = served
                    .cost_models
                    .0
                    .into_iter()
                    .map(|(language, model)| {
                        (language, model.0.into_iter().map(|(_, v)| v).collect())
                    })
                    .collect();

                assert_eq!(Entries(rebuilt), served.cost_models_raw, "{network} {path}");
            }
        }
    }

    /// A parameters body's keys in the order its bytes write them: the top
    /// level, then each named cost model's.
    #[derive(Debug, PartialEq)]
    struct KeySequence {
        top: Vec<String>,
        cost_models: Vec<(String, Vec<String>)>,
    }

    fn key_sequence(bytes: &[u8]) -> KeySequence {
        #[derive(serde::Deserialize)]
        struct Named {
            cost_models: Entries<Entries<serde::de::IgnoredAny>>,
        }

        let top: Entries<serde::de::IgnoredAny> = serde_json::from_slice(bytes).unwrap();
        let named: Named = serde_json::from_slice(bytes).unwrap();
        let owned = |keys: Vec<&str>| keys.into_iter().map(String::from).collect();

        KeySequence {
            top: owned(top.keys()),
            cost_models: named
                .cost_models
                .0
                .iter()
                .map(|(language, model)| (language.clone(), owned(model.keys())))
                .collect(),
        }
    }

    /// Hosted Blockfrost's whole `/epochs/{number}/parameters` body on each
    /// network, as it sent it.
    fn hosted_bodies() -> [(&'static str, &'static [u8]); 3] {
        [
            (
                "mainnet",
                include_bytes!("../../../testdata/blockfrost-epoch-parameters/mainnet-671.json"),
            ),
            (
                "preprod",
                include_bytes!("../../../testdata/blockfrost-epoch-parameters/preprod-329.json"),
            ),
            (
                "preview",
                include_bytes!("../../../testdata/blockfrost-epoch-parameters/preview-1502.json"),
            ),
        ]
    }

    /// Both routes write the top-level keys, and each named cost model's,
    /// in the order hosted Blockfrost's bytes carry them.
    #[tokio::test]
    async fn epochs_parameters_write_top_level_keys_in_hosted_order() {
        for (network, hosted) in hosted_bodies() {
            let raw: CostModelsBody = serde_json::from_slice(hosted).unwrap();
            let expected = key_sequence(hosted);
            assert_eq!(expected.top.len(), 56, "{network}");

            for (path, served) in served_bodies(&raw.cost_models_raw).await {
                assert_eq!(key_sequence(&served), expected, "{network} {path}");
            }
        }
    }
}
