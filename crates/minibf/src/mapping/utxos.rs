//! The Blockfrost model of one UTxO, in the shapes the transaction, address,
//! script and asset routes answer with.

use axum::http::StatusCode;
use blockfrost_openapi::models::{
    address_utxo_content_inner::AddressUtxoContentInner,
    asset_utxo_content_inner::AssetUtxoContentInner, script_utxos_inner::ScriptUtxosInner,
    tx_content_utxo_outputs_inner::TxContentUtxoOutputsInner,
};
use dolos_core::{async_query::BlockRefMeta, TxHash, TxoIdx, TxoRef};
use pallas::{
    codec::minicbor,
    ledger::{
        addresses::Address,
        primitives::conway::DatumOption,
        traverse::{MultiEraOutput, MultiEraScriptRef, OriginalHash},
    },
};
use std::ops::Deref;

use super::{try_into_or_500, IntoModel, PlutusDataWrapper};

impl IntoModel<String> for Result<Address, pallas::ledger::addresses::Error> {
    type SortKey = ();

    fn into_model(self) -> Result<String, StatusCode> {
        self.map(|a| a.to_string())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }
}

impl<'a> IntoModel<String> for MultiEraScriptRef<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<String, StatusCode> {
        match self {
            MultiEraScriptRef::Conway(_) | MultiEraScriptRef::Dijkstra(_) => {
                Ok(self.hash().to_string())
            }
            // `MultiEraScriptRef` is `#[non_exhaustive]`; no later era is defined yet.
            _ => Ok(self.hash().to_string()),
        }
    }
}

pub struct UtxoOutputModelBuilder<'a> {
    txo_ref: TxoRef,
    output: MultiEraOutput<'a>,
    is_collateral: bool,
    block_data: Option<BlockRefMeta>,
    /// The time of the creating block, for the models that report it.
    block_time: Option<u64>,
    consumed_by_tx: Option<TxHash>,
}

impl<'a> UtxoOutputModelBuilder<'a> {
    pub fn txo_ref(&self) -> TxoRef {
        self.txo_ref.clone()
    }

    pub fn from_output(tx_hash: TxHash, tx_index: TxoIdx, output: MultiEraOutput<'a>) -> Self {
        Self {
            txo_ref: TxoRef(tx_hash, tx_index),
            output,
            is_collateral: false,
            block_data: None,
            block_time: None,
            consumed_by_tx: None,
        }
    }

    pub fn from_collateral(
        tx_hash: TxHash,
        output_count: usize,
        collateral_idx: TxoIdx,
        output: MultiEraOutput<'a>,
    ) -> Self {
        Self {
            txo_ref: TxoRef(tx_hash, (output_count + collateral_idx as usize) as u32),
            output,
            is_collateral: true,
            block_data: None,
            block_time: None,
            consumed_by_tx: None,
        }
    }

    pub fn with_block_data(self, block_data: BlockRefMeta) -> Self {
        Self {
            block_data: Some(block_data),
            ..self
        }
    }

    pub fn with_block_time(self, block_time: u64) -> Self {
        Self {
            block_time: Some(block_time),
            ..self
        }
    }

    pub fn with_consumed_by(self, tx: TxHash) -> Self {
        Self {
            consumed_by_tx: Some(tx),
            ..self
        }
    }
}

impl<'a> IntoModel<TxContentUtxoOutputsInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = u64;

    fn into_model(self) -> Result<TxContentUtxoOutputsInner, StatusCode> {
        let script_ref = self.output.multi_era_script_ref();

        let out = TxContentUtxoOutputsInner {
            address: self.output.address().into_model()?,
            amount: self
                .output
                .value()
                .into_model()?
                .into_iter()
                .filter(|x| x.unit == "lovelace" || !self.is_collateral)
                .collect(),
            output_index: try_into_or_500!(self.txo_ref.1),
            consumed_by_tx: Some(self.consumed_by_tx.map(|x| x.to_string())),
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            inline_datum: self
                .output
                .datum()
                .and_then(|x| match x {
                    DatumOption::Hash(_) => None,
                    DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                })
                .map(hex::encode),
            collateral: self.is_collateral,
            reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,
        };

        Ok(out)
    }
}

impl<'a> IntoModel<AddressUtxoContentInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = (u64, usize, u32);

    fn sort_key(&self) -> Option<Self::SortKey> {
        self.block_data
            .as_ref()
            .map(|data| (data.slot, data.tx_index, self.txo_ref.1))
    }

    fn into_model(self) -> Result<AddressUtxoContentInner, StatusCode> {
        let script_ref = self.output.multi_era_script_ref();

        let out = AddressUtxoContentInner {
            address: self.output.address().into_model()?,
            // source the tx_hash from the UTxO's own TxoRef (always present),
            // not the archive block_data lookup which is None for blocks older
            // than `max_history` and would yield an empty hash.
            tx_hash: self.txo_ref.0.to_string(),
            block: self
                .block_data
                .as_ref()
                .map(|b| b.hash.to_string())
                .unwrap_or_default(),
            output_index: try_into_or_500!(self.txo_ref.1),
            amount: self.output.value().into_model()?,
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            inline_datum: self
                .output
                .datum()
                .and_then(|x| match x {
                    DatumOption::Hash(_) => None,
                    DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                })
                .map(hex::encode),
            reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,

            // DEPRECATED
            tx_index: try_into_or_500!(self.txo_ref.1),
        };

        Ok(out)
    }
}

impl<'a> IntoModel<ScriptUtxosInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = (u64, usize, u32);

    fn sort_key(&self) -> Option<Self::SortKey> {
        self.block_data
            .as_ref()
            .map(|data| (data.slot, data.tx_index, self.txo_ref.1))
    }

    fn into_model(self) -> Result<ScriptUtxosInner, StatusCode> {
        let script_ref = self.output.multi_era_script_ref();

        let out = ScriptUtxosInner {
            address: self.output.address().into_model()?,
            // source the tx_hash from the UTxO's own TxoRef (always present),
            // not the archive block_data lookup which is None for blocks older
            // than `max_history` and would yield an empty hash.
            tx_hash: self.txo_ref.0.to_string(),
            block: self
                .block_data
                .as_ref()
                .map(|b| b.hash.to_string())
                .unwrap_or_default(),
            output_index: try_into_or_500!(self.txo_ref.1),
            amount: self.output.value().into_model()?,
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            inline_datum: self
                .output
                .datum()
                .and_then(|x| match x {
                    DatumOption::Hash(_) => None,
                    DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                })
                .map(hex::encode),
            // the model requires the hash; callers only build this model for
            // outputs that carry a reference script.
            reference_script_hash: script_ref
                .map(|h| h.into_model())
                .transpose()?
                .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
        };

        Ok(out)
    }
}

impl<'a> IntoModel<AssetUtxoContentInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = (u64, usize, u32);

    fn sort_key(&self) -> Option<Self::SortKey> {
        self.block_data
            .as_ref()
            .map(|data| (data.slot, data.tx_index, self.txo_ref.1))
    }

    fn into_model(self) -> Result<AssetUtxoContentInner, StatusCode> {
        let inline_datum = self.output.datum().and_then(|x| match x {
            DatumOption::Hash(_) => None,
            DatumOption::Data(x) => Some(x),
        });

        let inline_datum_json = inline_datum
            .as_ref()
            .map(|x| PlutusDataWrapper(x.0.deref().clone()).as_value())
            .transpose()?;

        // As on the address listing, a live UTxO whose creating block the
        // archive no longer holds (pruned history) is still listed, its block
        // fields left empty.
        let block_hash = self
            .block_data
            .as_ref()
            .map(|b| b.hash.to_string())
            .unwrap_or_default();
        let block_height = self.block_data.as_ref().map_or(0, |b| b.height);
        let block_time = self.block_time.unwrap_or_default();

        let script_ref = self.output.multi_era_script_ref();

        let out = AssetUtxoContentInner {
            address: self.output.address().into_model()?,
            tx_hash: self.txo_ref.0.to_string(),
            output_index: try_into_or_500!(self.txo_ref.1),
            amount: self.output.value().into_model()?,
            block: block_hash,
            block_height: try_into_or_500!(block_height),
            block_time: try_into_or_500!(block_time),
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            // re-encode the raw datum so the hex matches the on-chain bytes
            inline_datum: inline_datum
                .map(|x| minicbor::to_vec(&x.0))
                .transpose()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                .map(hex::encode),
            inline_datum_json,
            reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,
        };

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pallas::{crypto::hash::Hash, ledger::primitives::PlutusData};

    fn asset_utxo_output(datum: Option<PlutusData>) -> Vec<u8> {
        use pallas::{
            codec::utils::{CborWrap, KeepRaw},
            ledger::primitives::conway::{PostAlonzoTransactionOutput, Value},
        };

        let output = PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(1_000_000),
            datum_option: datum
                .map(|datum| KeepRaw::from(DatumOption::Data(CborWrap(KeepRaw::from(datum))))),
            script_ref: None,
        };

        minicbor::to_vec(&output).unwrap()
    }

    /// The asset UTxO model carries the block height and time and decodes the
    /// inline datum into JSON next to its CBOR.
    #[test]
    fn asset_utxo_model_exposes_block_position_and_datum_json() {
        use pallas::ledger::traverse::Era;

        let datum = PlutusData::BigInt(pallas::ledger::primitives::BigInt::Int(42.into()));
        let bytes = asset_utxo_output(Some(datum));
        let output = MultiEraOutput::decode(Era::Conway, &bytes).unwrap();

        let builder = UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 3, output)
            .with_block_data(BlockRefMeta {
                slot: 100,
                hash: Hash::from([0x11; 32]),
                height: 7,
                tx_hash: Hash::from([0xaa; 32]),
                tx_index: 2,
            })
            .with_block_time(1_700_000_000);

        let model: AssetUtxoContentInner = builder.into_model().unwrap();

        assert_eq!(model.tx_hash, Hash::from([0xaa; 32]).to_string());
        assert_eq!(model.output_index, 3);
        assert_eq!(model.block, Hash::from([0x11; 32]).to_string());
        assert_eq!(model.block_height, 7);
        assert_eq!(model.block_time, 1_700_000_000);
        assert_eq!(model.inline_datum.as_deref(), Some("182a"));
        assert_eq!(
            model.inline_datum_json,
            Some(serde_json::json!({ "int": 42 }))
        );
        assert!(model.data_hash.is_some());
        assert_eq!(model.reference_script_hash, None);
    }

    /// An output whose creating block the archive no longer holds is still a
    /// row, its block fields left empty, as on the address listing.
    #[test]
    fn asset_utxo_model_without_block_data_leaves_block_fields_empty() {
        use pallas::ledger::traverse::Era;

        let bytes = asset_utxo_output(None);
        let output = MultiEraOutput::decode(Era::Conway, &bytes).unwrap();
        let builder = UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 0, output);

        let model: AssetUtxoContentInner = builder.into_model().unwrap();
        assert_eq!(model.tx_hash, Hash::from([0xaa; 32]).to_string());
        assert_eq!(model.block, "");
        assert_eq!(model.block_height, 0);
        assert_eq!(model.block_time, 0);
    }

    #[test]
    fn utxo_models_expose_conway_and_dijkstra_reference_script_hashes() {
        use pallas::{
            codec::utils::{Bytes, CborWrap},
            ledger::{
                primitives::{
                    conway::{self, PostAlonzoTransactionOutput, Value},
                    dijkstra, PlutusScript,
                },
                traverse::{ComputeHash, Era},
            },
        };

        let v2 = PlutusScript::<2>(Bytes::from(vec![0x4d, 0x01, 0x00]));
        let conway_bytes = minicbor::to_vec(PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(1_500_000),
            datum_option: None,
            script_ref: Some(CborWrap(conway::ScriptRef::PlutusV2Script(v2.clone()))),
        })
        .unwrap();
        let conway_hash = v2.compute_hash().to_string();

        let v4 = PlutusScript::<4>(Bytes::from(vec![0xd8, 0x79, 0x80]));
        let dijkstra_bytes = minicbor::to_vec(dijkstra::PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: dijkstra::Value::Coin(1_500_000),
            datum_option: None,
            script_ref: Some(CborWrap(dijkstra::ScriptRef::PlutusV4Script(v4.clone()))),
        })
        .unwrap();
        let dijkstra_hash = v4.compute_hash().to_string();

        for (era, bytes, expected_hash) in [
            (Era::Conway, conway_bytes, conway_hash),
            (Era::Dijkstra, dijkstra_bytes, dijkstra_hash),
        ] {
            let decode = || MultiEraOutput::decode(era, &bytes).unwrap();
            let tx_out: TxContentUtxoOutputsInner =
                UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 0, decode())
                    .into_model()
                    .unwrap();
            assert_eq!(
                tx_out.reference_script_hash.as_deref(),
                Some(expected_hash.as_str())
            );

            let addr_out: AddressUtxoContentInner =
                UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 0, decode())
                    .into_model()
                    .unwrap();
            assert_eq!(
                addr_out.reference_script_hash.as_deref(),
                Some(expected_hash.as_str())
            );

            let script_out: ScriptUtxosInner =
                UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 0, decode())
                    .into_model()
                    .unwrap();
            assert_eq!(script_out.reference_script_hash, expected_hash);

            let asset_out: AssetUtxoContentInner =
                UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 0, decode())
                    .into_model()
                    .unwrap();
            assert_eq!(
                asset_out.reference_script_hash.as_deref(),
                Some(expected_hash.as_str())
            );
        }
    }
}
