use std::borrow::Cow;

use dolos_core::{
    ChainError, ChainPoint, Domain, EraCbor, Genesis, MempoolAwareUtxoStore, MempoolTx,
};

use pallas::ledger::{
    primitives::{NetworkId, TransactionInput},
    traverse::{Era, MultiEraInput, MultiEraOutput, MultiEraTx},
};
use tracing::debug;

fn decode_output_for_conway_validation<'a>(
    eracbor: &'a EraCbor,
) -> Result<MultiEraOutput<'a>, ChainError> {
    let output = MultiEraOutput::try_from(eracbor)?;
    if output.era() != Era::Dijkstra {
        return Ok(output);
    }

    // Pallas 1.6.0's Conway validator only accepts pre-Dijkstra output
    // variants. `dijkstra::TransactionOutput` shares Conway's CBOR wire
    // layout except for Dijkstra-only reference scripts (Plutus V4 and
    // `ScriptRequireGuard` native scripts), which fail Conway decoding
    // rather than being dropped. Refuse those explicitly instead of
    // downcasting.
    MultiEraOutput::decode(Era::Conway, eracbor.cbor())
        .map_err(|_| ChainError::UnsupportedTxSubmission("Dijkstra-only reference script"))
}

pub fn validate_tx<D: Domain>(
    cbor: &[u8],
    utxos: &MempoolAwareUtxoStore<D>,
    tip: Option<ChainPoint>,
    genesis: &Genesis,
) -> Result<MempoolTx, ChainError> {
    let tx = MultiEraTx::decode(cbor)?;
    if tx.era() == Era::Dijkstra {
        return Err(ChainError::UnsupportedTxSubmission("Dijkstra"));
    }
    let hash = tx.hash();

    let pparams = crate::load_effective_pparams::<D>(utxos.state())?;
    let pparams = crate::utils::pparams_to_pallas(&pparams);

    let network_id = match genesis.shelley.network_id.as_ref() {
        Some(network) => match network.as_str() {
            "Mainnet" => Some(NetworkId::Mainnet.into()),
            "Testnet" => Some(NetworkId::Testnet.into()),
            _ => None,
        },
        None => None,
    }
    .unwrap();

    let env = pallas::ledger::validate::utils::Environment {
        prot_params: pparams,
        prot_magic: genesis.shelley.network_magic.unwrap(),
        block_slot: tip.clone().unwrap().slot(),
        network_id,
        acnt: Some(pallas::ledger::validate::utils::AccountState::default()),
    };

    let input_refs = tx.requires().iter().map(From::from).collect();

    let utxos_matches = utxos.get_utxos(input_refs)?;

    let mut pallas_utxos = pallas::ledger::validate::utils::UTxOs::new();

    for (txoref, utxo) in utxos_matches.iter() {
        let tx_in = TransactionInput {
            transaction_id: txoref.0,
            index: txoref.1.into(),
        };

        let input = MultiEraInput::AlonzoCompatible(<Box<Cow<'_, TransactionInput>>>::from(
            Cow::Owned(tx_in),
        ));

        let output = decode_output_for_conway_validation(&utxo.output)?;

        pallas_utxos.insert(input, output);
    }

    pallas::ledger::validate::phase1::validate_tx(
        &tx,
        0,
        &env,
        &pallas_utxos,
        &mut pallas::ledger::validate::utils::CertState::default(),
    )?;

    let report = evaluate_tx::<D>(cbor, utxos)?;

    for eval in report.iter() {
        if !eval.success {
            return Err(ChainError::Phase2ValidationRejected(eval.logs.clone()));
        }
    }

    debug!(
        phase1 = true,
        phase2 = true,
        redeemer_count = report.len(),
        "tx validated"
    );

    let era = u16::from(tx.era());
    let payload = EraCbor(era, cbor.into());

    let tx = MempoolTx::new(hash, payload, report);

    Ok(tx)
}

pub fn evaluate_tx<D: Domain>(
    cbor: &[u8],
    utxos: &MempoolAwareUtxoStore<D>,
) -> Result<pallas::ledger::validate::phase2::EvalReport, ChainError> {
    let tx = MultiEraTx::decode(cbor)?;
    if tx.era() == Era::Dijkstra {
        return Err(ChainError::UnsupportedTxSubmission("Dijkstra"));
    }

    use dolos_core::TxoRef;

    let eras = crate::eras::load_era_summary::<D>(utxos.state())?;

    let pparams = crate::load_effective_pparams::<D>(utxos.state())?;

    let pparams = crate::utils::pparams_to_pallas(&pparams);

    // `eras` keeps slot_length/timestamp in seconds; the Plutus ScriptContext
    // needs POSIXTime in milliseconds. The conversion lives in the helper.
    let slot_config = eras.to_pallas_slot_config();

    let input_refs = tx.requires().iter().map(From::from).collect();

    let utxos: pallas::ledger::validate::utils::UtxoMap = utxos
        .get_utxos(input_refs)?
        .into_iter()
        .map(|(TxoRef(a, b), utxo)| {
            let output = decode_output_for_conway_validation(&utxo.output)?;
            Ok((
                pallas::ledger::validate::utils::TxoRef::from((a, b)),
                pallas::ledger::validate::utils::EraCbor::from((output.era(), utxo.cbor().into())),
            ))
        })
        .collect::<Result<_, ChainError>>()?;

    let report = pallas::ledger::validate::phase2::evaluate_tx(&tx, &pparams, &utxos, &slot_config)
        .map_err(|e| ChainError::Phase2EvaluationError(e.to_string()))?;

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pallas::codec::{
        minicbor,
        utils::{CborWrap, KeepRaw},
    };
    use pallas::crypto::hash::Hash;
    use pallas::ledger::primitives::{dijkstra, PlutusScript, StakeCredential};

    fn dijkstra_post_alonzo_output(script_ref: Option<dijkstra::ScriptRef<'static>>) -> EraCbor {
        let mut address = vec![0x61];
        address.extend_from_slice(&[0xaa; 28]);
        let output = dijkstra::TransactionOutput::PostAlonzo(KeepRaw::from(
            dijkstra::PostAlonzoTransactionOutput {
                address: address.into(),
                value: dijkstra::Value::Coin(2_500_000),
                datum_option: None,
                script_ref: script_ref.map(CborWrap),
            },
        ));
        EraCbor(
            u16::from(Era::Dijkstra),
            minicbor::to_vec(&output).expect("encode dijkstra output"),
        )
    }

    #[test]
    fn dijkstra_rejection_error_mentions_not_supported_yet() {
        let err = ChainError::UnsupportedTxSubmission("Dijkstra");
        assert!(err.to_string().contains("Dijkstra"));
        assert!(err.to_string().contains("not supported yet"));
    }

    #[test]
    fn conway_validation_decodes_compatible_dijkstra_output_without_script_ref() {
        let eracbor = dijkstra_post_alonzo_output(None);
        assert!(matches!(
            MultiEraOutput::try_from(&eracbor).expect("raw dijkstra output"),
            MultiEraOutput::Dijkstra(_)
        ));

        let decoded = decode_output_for_conway_validation(&eracbor).expect("compatible output");
        assert!(matches!(decoded, MultiEraOutput::Conway(_)));
        assert_eq!(decoded.value().coin(), 2_500_000);
        assert_eq!(decoded.address().unwrap().to_vec()[0], 0x61);
    }

    #[test]
    fn conway_validation_decodes_dijkstra_output_with_plutus_v3_script_ref() {
        let script = PlutusScript::<3>(vec![0x01, 0x02, 0x03].into());
        let eracbor =
            dijkstra_post_alonzo_output(Some(dijkstra::ScriptRef::PlutusV3Script(script)));

        let decoded = decode_output_for_conway_validation(&eracbor).expect("plutus v3 output");
        assert!(matches!(decoded, MultiEraOutput::Conway(_)));
        assert!(decoded.multi_era_script_ref().is_some());
    }

    #[test]
    fn conway_validation_rejects_dijkstra_only_script_refs() {
        let v4 = dijkstra_post_alonzo_output(Some(dijkstra::ScriptRef::PlutusV4Script(
            PlutusScript::<4>(vec![0x04, 0x05].into()),
        )));
        let err = decode_output_for_conway_validation(&v4).expect_err("plutus v4 refused");
        assert!(
            matches!(err, ChainError::UnsupportedTxSubmission(_)),
            "unexpected error: {err:?}"
        );
        assert!(err.to_string().contains("not supported yet"));

        let guard = dijkstra_post_alonzo_output(Some(dijkstra::ScriptRef::NativeScript(
            KeepRaw::from(dijkstra::NativeScript::ScriptRequireGuard(
                StakeCredential::AddrKeyhash(Hash::from([0x11; 28])),
            )),
        )));
        let err = decode_output_for_conway_validation(&guard).expect_err("require guard refused");
        assert!(
            matches!(err, ChainError::UnsupportedTxSubmission(_)),
            "unexpected error: {err:?}"
        );
        assert!(err.to_string().contains("not supported yet"));
    }

    #[test]
    fn conway_validation_preserves_cbor_decode_error_for_corrupt_dijkstra_output() {
        let corrupt = EraCbor(u16::from(Era::Dijkstra), vec![0xff, 0xff]);
        let err = decode_output_for_conway_validation(&corrupt).expect_err("corrupt output");
        assert!(
            matches!(err, ChainError::CborDecodingError(_)),
            "unexpected error: {err:?}"
        );
    }
}
