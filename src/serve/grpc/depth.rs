//! Keeping gRPC responses within the nesting depth a client can decode.
//!
//! Plutus data, transaction metadata and native scripts are trees, and the
//! UTxO RPC messages model them as recursive messages, one or more levels per
//! level of the tree. The chain bounds their size, not their depth: Preview
//! carries a spend redeemer whose data nests 500 levels deep. A protobuf
//! decoder refuses a message nested deeper than its recursion limit — prost,
//! behind tonic, at [`MAX_LEVEL`] levels below the top-level message, with no
//! setting to raise it — so a response carrying such a tree fails on every
//! client, and a stream that reaches the block carrying it fails on it every
//! time it resumes.
//!
//! Before a response goes out, each tree whose deepest message would land
//! below [`MAX_LEVEL`] is left out of it, and only that tree: a redeemer or
//! datum keeps its `original_cbor`, the bytes the chain carried, and loses its
//! decoded `payload`; a witness datum keeps its slot in the list with no data;
//! a metadata entry keeps its label with no value; a script keeps its message
//! with no script. Every response these trees appear in also carries the raw
//! CBOR they came from, so a client that wants the tree decodes it from there.
//!
//! The functions take the level of the message they are given, counted from
//! the response's top-level message at level 0, so each call site states
//! where the message sits in its response.

/// The deepest level a client decodes a message at, the top-level message
/// being at level 0.
///
/// prost checks its recursion budget, which starts at 100, before decoding
/// each nested message and takes one from it for the message's fields, so a
/// message at level 100 decodes and one at level 101 does not. Pinned by
/// `tests::prost_decodes_down_to_max_level_and_no_further`.
pub const MAX_LEVEL: usize = 100;

/// How many levels a tree rooted at `level` may span, itself included.
fn budget(level: usize) -> usize {
    (MAX_LEVEL + 1).saturating_sub(level)
}

macro_rules! depth_bounds {
    ($version:ident) => {
        use pallas::interop::utxorpc::$version::spec::cardano as u5c;

        /// Whether the Plutus data tree under `root`, `root` included, spans
        /// at most `budget` message levels.
        fn plutus_fits(root: &u5c::PlutusData, budget: usize) -> bool {
            use u5c::plutus_data::PlutusData as P;

            let mut stack = vec![(root, 1usize)];

            while let Some((node, depth)) = stack.pop() {
                if depth > budget {
                    return false;
                }

                match node.plutus_data.as_ref() {
                    // Constr / PlutusDataArray, then the children.
                    Some(P::Constr(constr)) => {
                        if constr.fields.is_empty() && depth + 1 > budget {
                            return false;
                        }
                        stack.extend(constr.fields.iter().map(|x| (x, depth + 2)));
                    }
                    Some(P::Array(array)) => {
                        if array.items.is_empty() && depth + 1 > budget {
                            return false;
                        }
                        stack.extend(array.items.iter().map(|x| (x, depth + 2)));
                    }
                    // PlutusDataMap, PlutusDataPair, then the keys and values.
                    Some(P::Map(map)) => {
                        let pairs_depth = if map.pairs.is_empty() { 1 } else { 2 };
                        if depth + pairs_depth > budget {
                            return false;
                        }
                        for pair in &map.pairs {
                            stack.extend(pair.key.iter().map(|x| (x, depth + 3)));
                            stack.extend(pair.value.iter().map(|x| (x, depth + 3)));
                        }
                    }
                    Some(P::BigInt(_)) => {
                        if depth + 1 > budget {
                            return false;
                        }
                    }
                    Some(P::BoundedBytes(_)) | None => {}
                }
            }

            true
        }

        /// Whether the metadatum tree under `root`, `root` included, spans at
        /// most `budget` message levels.
        fn metadatum_fits(root: &u5c::Metadatum, budget: usize) -> bool {
            use u5c::metadatum::Metadatum as M;

            let mut stack = vec![(root, 1usize)];

            while let Some((node, depth)) = stack.pop() {
                if depth > budget {
                    return false;
                }

                match node.metadatum.as_ref() {
                    // MetadatumArray, then the items.
                    Some(M::Array(array)) => {
                        if array.items.is_empty() && depth + 1 > budget {
                            return false;
                        }
                        stack.extend(array.items.iter().map(|x| (x, depth + 2)));
                    }
                    // MetadatumMap, MetadatumPair, then the keys and values.
                    Some(M::Map(map)) => {
                        let pairs_depth = if map.pairs.is_empty() { 1 } else { 2 };
                        if depth + pairs_depth > budget {
                            return false;
                        }
                        for pair in &map.pairs {
                            stack.extend(pair.key.iter().map(|x| (x, depth + 3)));
                            stack.extend(pair.value.iter().map(|x| (x, depth + 3)));
                        }
                    }
                    Some(M::Int(_)) | Some(M::Bytes(_)) | Some(M::Text(_)) | None => {}
                }
            }

            true
        }

        /// Whether the native script tree under `root`, `root` included,
        /// spans at most `budget` message levels.
        fn native_script_fits(root: &u5c::NativeScript, budget: usize) -> bool {
            use u5c::native_script::NativeScript as N;

            let mut stack = vec![(root, 1usize)];

            while let Some((node, depth)) = stack.pop() {
                if depth > budget {
                    return false;
                }

                // NativeScriptList / ScriptNOfK, then the scripts.
                let children = match node.native_script.as_ref() {
                    Some(N::ScriptAll(list)) | Some(N::ScriptAny(list)) => &list.items,
                    Some(N::ScriptNOfK(n_of_k)) => &n_of_k.scripts,
                    _ => continue,
                };

                if children.is_empty() && depth + 1 > budget {
                    return false;
                }
                stack.extend(children.iter().map(|x| (x, depth + 2)));
            }

            true
        }

        /// Bound a datum as `read_data` answers it, at `level`; a datum too
        /// deep for the response loses its data, its bytes staying in the
        /// response beside it.
        pub fn bound_plutus_data(data: &mut u5c::PlutusData, level: usize) {
            if !plutus_fits(data, super::budget(level)) {
                data.plutus_data = None;
            }
        }

        fn bound_redeemer(redeemer: &mut u5c::Redeemer, level: usize) {
            let fits = redeemer
                .payload
                .as_ref()
                .is_none_or(|payload| plutus_fits(payload, super::budget(level + 1)));

            if !fits {
                redeemer.payload = None;
            }
        }

        fn bound_script(script: &mut u5c::Script, level: usize) {
            let fits = match script.script.as_ref() {
                Some(u5c::script::Script::Native(native)) => {
                    native_script_fits(native, super::budget(level + 1))
                }
                _ => true,
            };

            if !fits {
                script.script = None;
            }
        }

        /// Bound a UTxO's output, at `level`.
        pub fn bound_output(output: &mut u5c::TxOutput, level: usize) {
            if let Some(datum) = output.datum.as_mut() {
                let fits = datum
                    .payload
                    .as_ref()
                    .is_none_or(|payload| plutus_fits(payload, super::budget(level + 2)));

                if !fits {
                    datum.payload = None;
                }
            }

            if let Some(script) = output.script.as_mut() {
                bound_script(script, level + 1);
            }

            for multiasset in output.assets.iter_mut() {
                bound_multiasset(multiasset, level + 1);
            }
        }

        fn bound_input(input: &mut u5c::TxInput, level: usize) {
            if let Some(output) = input.as_output.as_mut() {
                bound_output(output, level + 1);
            }

            if let Some(redeemer) = input.redeemer.as_mut() {
                bound_redeemer(redeemer, level + 1);
            }
        }

        fn bound_witnesses(witnesses: &mut u5c::WitnessSet, level: usize) {
            for script in witnesses.script.iter_mut() {
                bound_script(script, level + 1);
            }

            for datum in witnesses.plutus_datums.iter_mut() {
                bound_plutus_data(datum, level + 1);
            }

            bound_witness_redeemers(witnesses, level);
        }

        fn bound_auxiliary(auxiliary: &mut u5c::AuxData, level: usize) {
            for metadata in auxiliary.metadata.iter_mut() {
                let fits = metadata
                    .value
                    .as_ref()
                    .is_none_or(|value| metadatum_fits(value, super::budget(level + 2)));

                if !fits {
                    metadata.value = None;
                }
            }

            for script in auxiliary.scripts.iter_mut() {
                bound_script(script, level + 1);
            }
        }

        /// Bound a transaction, at `level`.
        pub fn bound_tx(tx: &mut u5c::Tx, level: usize) {
            let field = level + 1;

            for input in tx.inputs.iter_mut().chain(tx.reference_inputs.iter_mut()) {
                bound_input(input, field);
            }

            for output in tx.outputs.iter_mut() {
                bound_output(output, field);
            }

            for certificate in tx.certificates.iter_mut() {
                if let Some(redeemer) = certificate.redeemer.as_mut() {
                    bound_redeemer(redeemer, field + 1);
                }
            }

            for withdrawal in tx.withdrawals.iter_mut() {
                if let Some(redeemer) = withdrawal.redeemer.as_mut() {
                    bound_redeemer(redeemer, field + 1);
                }
            }

            for multiasset in tx.mint.iter_mut() {
                bound_multiasset(multiasset, field);
            }

            if let Some(witnesses) = tx.witnesses.as_mut() {
                bound_witnesses(witnesses, field);
            }

            if let Some(collateral) = tx.collateral.as_mut() {
                for input in collateral.collateral.iter_mut() {
                    bound_input(input, field + 1);
                }

                if let Some(output) = collateral.collateral_return.as_mut() {
                    bound_output(output, field + 1);
                }
            }

            if let Some(auxiliary) = tx.auxiliary.as_mut() {
                bound_auxiliary(auxiliary, field);
            }
        }

        /// Bound every transaction of a block, at `level`.
        pub fn bound_block(block: &mut u5c::Block, level: usize) {
            if let Some(body) = block.body.as_mut() {
                for tx in body.tx.iter_mut() {
                    bound_tx(tx, level + 2);
                }
            }
        }
    };
}

pub mod v1alpha {
    depth_bounds!(v1alpha);

    /// A v1alpha multiasset carries the redeemer of its minting policy.
    fn bound_multiasset(multiasset: &mut u5c::Multiasset, level: usize) {
        if let Some(redeemer) = multiasset.redeemer.as_mut() {
            bound_redeemer(redeemer, level + 1);
        }
    }

    /// A v1alpha witness set carries no redeemers; its inputs, mints,
    /// certificates and withdrawals do.
    fn bound_witness_redeemers(_: &mut u5c::WitnessSet, _: usize) {}
}

pub mod v1beta {
    depth_bounds!(v1beta);

    /// A v1beta multiasset carries no redeemer; the witness set does.
    fn bound_multiasset(_: &mut u5c::Multiasset, _: usize) {}

    fn bound_witness_redeemers(witnesses: &mut u5c::WitnessSet, level: usize) {
        for redeemer in witnesses.redeemers.iter_mut() {
            bound_redeemer(redeemer, level + 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use pallas::interop::utxorpc::{v1alpha as alpha, v1beta as beta};
    use pallas::ledger::traverse::MultiEraTx;
    use prost::Message;

    use super::*;

    use beta::spec::cardano as u5c;

    /// A Plutus data tree spanning exactly `span` message levels, as nested
    /// lists.
    fn nested(span: usize) -> u5c::PlutusData {
        use u5c::plutus_data::PlutusData as P;

        let mut data = match span % 2 {
            1 => u5c::PlutusData {
                plutus_data: Some(P::BoundedBytes(vec![1].into())),
            },
            _ => u5c::PlutusData {
                plutus_data: Some(P::Array(Default::default())),
            },
        };

        for _ in 0..(span - 1) / 2 {
            data = u5c::PlutusData {
                plutus_data: Some(P::Array(u5c::PlutusDataArray { items: vec![data] })),
            };
        }

        data
    }

    /// A `ReadDataResponse` carrying `data`, whose top-level message puts it
    /// at level 2.
    fn read_data_response(data: u5c::PlutusData) -> beta::spec::query::ReadDataResponse {
        beta::spec::query::ReadDataResponse {
            values: vec![beta::spec::query::AnyChainDatum {
                parsed_state: Some(beta::spec::query::any_chain_datum::ParsedState::Cardano(
                    data,
                )),
                ..Default::default()
            }],
            ledger_tip: None,
        }
    }

    fn decodes<M: Message + Default>(message: &M) -> bool {
        M::decode(message.encode_to_vec().as_slice()).is_ok()
    }

    #[test]
    fn prost_decodes_down_to_max_level_and_no_further() {
        // Rooted at level 2, a tree spanning `span` levels ends at level
        // `span + 1`.
        let deepest_decodable = MAX_LEVEL - 1;

        assert!(decodes(&read_data_response(nested(deepest_decodable))));
        assert!(!decodes(&read_data_response(nested(deepest_decodable + 1))));
    }

    #[test]
    fn plutus_data_is_kept_exactly_while_it_decodes() {
        for span in [
            1,
            2,
            3,
            50,
            MAX_LEVEL - 2,
            MAX_LEVEL - 1,
            MAX_LEVEL,
            MAX_LEVEL + 1,
            600,
        ] {
            let mut data = nested(span);
            let decodable = decodes(&read_data_response(data.clone()));

            v1beta::bound_plutus_data(&mut data, 2);

            assert_eq!(data.plutus_data.is_some(), decodable, "span {span}");
            assert!(decodes(&read_data_response(data)), "span {span}");
        }
    }

    #[test]
    fn maps_count_three_levels_per_nesting() {
        use u5c::plutus_data::PlutusData as P;

        // PlutusData > PlutusDataMap > PlutusDataPair > PlutusData
        let map = |key: u5c::PlutusData| u5c::PlutusData {
            plutus_data: Some(P::Map(u5c::PlutusDataMap {
                pairs: vec![u5c::PlutusDataPair {
                    key: Some(key),
                    value: None,
                }],
            })),
        };

        for nesting in 30..36 {
            let mut data = nested(1);
            for _ in 0..nesting {
                data = map(data);
            }

            let decodable = decodes(&read_data_response(data.clone()));
            v1beta::bound_plutus_data(&mut data, 2);

            assert_eq!(data.plutus_data.is_some(), decodable, "nesting {nesting}");
        }
    }

    fn preview_tx(hex: &str) -> Vec<u8> {
        hex::decode(hex.trim()).unwrap()
    }

    /// Preview tx 8a1caea0…, whose spend redeemer's data nests 500 levels
    /// deep (#1340).
    const DEEP_REDEEMER_TX: &str = include_str!("testdata/preview-tx-8a1caea0.hex");

    /// Preview tx e6d2d75a…, in the same block, with nothing deep.
    const SHALLOW_TX: &str = include_str!("testdata/preview-tx-e6d2d75a.hex");

    fn domain() -> dolos_testing::toy_domain::ToyDomain {
        dolos_testing::toy_domain::ToyDomain::new(None, None)
    }

    /// The deep Preview tx streamed by FollowTip and returned by ReadTx and
    /// WatchTx decodes once bounded, keeping the redeemer's bytes.
    #[test]
    fn the_deep_preview_redeemer_no_longer_breaks_v1beta_responses() {
        use beta::spec::{query, sync, watch};

        let cbor = preview_tx(DEEP_REDEEMER_TX);
        let tx = MultiEraTx::decode(&cbor).unwrap();
        let mapped = beta::Mapper::new(domain()).map_tx(&tx);

        let block = |tx: u5c::Tx| u5c::Block {
            body: Some(u5c::BlockBody { tx: vec![tx] }),
            ..Default::default()
        };
        let follow_tip = |block: u5c::Block| sync::FollowTipResponse {
            action: Some(sync::follow_tip_response::Action::Apply(
                sync::AnyChainBlock {
                    chain: Some(sync::any_chain_block::Chain::Cardano(block)),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let read_tx = |tx: u5c::Tx| query::ReadTxResponse {
            tx: Some(query::AnyChainTx {
                chain: Some(query::any_chain_tx::Chain::Cardano(tx)),
                ..Default::default()
            }),
            ledger_tip: None,
        };
        let watch_tx = |tx: u5c::Tx, block: u5c::Block| watch::WatchTxResponse {
            action: Some(watch::watch_tx_response::Action::Apply(watch::AnyChainTx {
                chain: Some(watch::any_chain_tx::Chain::Cardano(tx)),
                block: Some(watch::AnyChainBlock {
                    chain: Some(watch::any_chain_block::Chain::Cardano(block)),
                    ..Default::default()
                }),
            })),
        };

        // Unbounded, as the issue reports, no client decodes any of them.
        assert!(!decodes(&follow_tip(block(mapped.clone()))));
        assert!(!decodes(&read_tx(mapped.clone())));
        assert!(!decodes(&watch_tx(mapped.clone(), block(mapped.clone()))));

        let mut bounded_block = block(mapped.clone());
        v1beta::bound_block(&mut bounded_block, 2);
        assert!(decodes(&follow_tip(bounded_block)));

        let mut bounded_tx = mapped.clone();
        v1beta::bound_tx(&mut bounded_tx, 2);
        assert!(decodes(&read_tx(bounded_tx.clone())));

        let mut watched_block = block(mapped.clone());
        v1beta::bound_block(&mut watched_block, 3);
        assert!(decodes(&watch_tx(bounded_tx.clone(), watched_block)));

        // Only the deep payload went: the redeemer keeps its bytes, purpose
        // and budget, in the input and in the witness set.
        let input_redeemer = bounded_tx
            .inputs
            .iter()
            .find_map(|input| input.redeemer.as_ref())
            .expect("spend redeemer");
        assert!(input_redeemer.payload.is_none());
        assert!(!input_redeemer.original_cbor.is_empty());
        assert!(input_redeemer.ex_units.is_some());

        let witness_redeemer = &bounded_tx.witnesses.as_ref().unwrap().redeemers[0];
        assert!(witness_redeemer.payload.is_none());
        assert_eq!(witness_redeemer.original_cbor, input_redeemer.original_cbor);

        // Beyond the redeemers, the tx is as mapped.
        let without_redeemers = |tx: &mut u5c::Tx| {
            for input in tx.inputs.iter_mut() {
                input.redeemer = None;
            }
            tx.witnesses.as_mut().unwrap().redeemers.clear();
        };
        let mut expected = mapped;
        without_redeemers(&mut expected);
        without_redeemers(&mut bounded_tx);
        assert_eq!(bounded_tx, expected);
    }

    #[test]
    fn the_deep_preview_redeemer_no_longer_breaks_v1alpha_responses() {
        use alpha::spec::{cardano, sync};

        let cbor = preview_tx(DEEP_REDEEMER_TX);
        let tx = MultiEraTx::decode(&cbor).unwrap();
        let mapped = alpha::Mapper::new(domain()).map_tx(&tx);

        let follow_tip = |tx: cardano::Tx| sync::FollowTipResponse {
            action: Some(sync::follow_tip_response::Action::Apply(
                sync::AnyChainBlock {
                    chain: Some(sync::any_chain_block::Chain::Cardano(cardano::Block {
                        body: Some(cardano::BlockBody { tx: vec![tx] }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };

        assert!(!decodes(&follow_tip(mapped.clone())));

        let mut bounded = follow_tip(mapped);
        let Some(sync::follow_tip_response::Action::Apply(any)) = bounded.action.as_mut() else {
            unreachable!()
        };
        let Some(sync::any_chain_block::Chain::Cardano(block)) = any.chain.as_mut() else {
            unreachable!()
        };
        v1alpha::bound_block(block, 2);

        assert!(decodes(&bounded));
    }

    #[test]
    fn a_shallow_preview_tx_is_left_as_mapped() {
        let cbor = preview_tx(SHALLOW_TX);
        let tx = MultiEraTx::decode(&cbor).unwrap();

        let mapped = beta::Mapper::new(domain()).map_tx(&tx);
        let mut bounded = mapped.clone();
        v1beta::bound_tx(&mut bounded, 2);
        assert_eq!(bounded, mapped);

        let mapped = alpha::Mapper::new(domain()).map_tx(&tx);
        let mut bounded = mapped.clone();
        v1alpha::bound_tx(&mut bounded, 2);
        assert_eq!(bounded, mapped);
    }

    #[test]
    fn deep_metadata_and_native_scripts_are_left_out() {
        use u5c::metadatum::Metadatum as M;
        use u5c::native_script::NativeScript as N;

        let mut metadatum = u5c::Metadatum {
            metadatum: Some(M::Int(1)),
        };
        let mut native = u5c::NativeScript {
            native_script: Some(N::InvalidBefore(1)),
        };
        for _ in 0..200 {
            metadatum = u5c::Metadatum {
                metadatum: Some(M::Array(u5c::MetadatumArray {
                    items: vec![metadatum],
                })),
            };
            native = u5c::NativeScript {
                native_script: Some(N::ScriptAll(u5c::NativeScriptList {
                    items: vec![native],
                })),
            };
        }

        let script = u5c::Script {
            script: Some(u5c::script::Script::Native(native)),
        };
        let mut tx = u5c::Tx {
            outputs: vec![u5c::TxOutput {
                script: Some(script.clone()),
                ..Default::default()
            }],
            witnesses: Some(u5c::WitnessSet {
                script: vec![script.clone()],
                ..Default::default()
            }),
            auxiliary: Some(u5c::AuxData {
                metadata: vec![u5c::Metadata {
                    label: 674,
                    value: Some(metadatum),
                }],
                scripts: vec![script],
            }),
            ..Default::default()
        };

        v1beta::bound_tx(&mut tx, 2);

        assert!(tx.outputs[0].script.as_ref().unwrap().script.is_none());
        assert!(tx.witnesses.as_ref().unwrap().script[0].script.is_none());
        let auxiliary = tx.auxiliary.as_ref().unwrap();
        assert_eq!(auxiliary.metadata[0].label, 674);
        assert!(auxiliary.metadata[0].value.is_none());
        assert!(auxiliary.scripts[0].script.is_none());

        assert!(decodes(&beta::spec::query::ReadTxResponse {
            tx: Some(beta::spec::query::AnyChainTx {
                chain: Some(beta::spec::query::any_chain_tx::Chain::Cardano(tx)),
                ..Default::default()
            }),
            ledger_tip: None,
        }));
    }
}
