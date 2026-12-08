//! An output's datum option `[tag, hash-or-data]` may be written as a
//! definite or an indefinite-length array: the ledger takes both. The two
//! transactions built here are signed Conway transactions that differ only
//! in that encoding (and so in their signature). A
//! block carrying either must roll forward, keep the output's bytes as
//! written, and serve its inline datum from the archive.

#![cfg(feature = "include-genesis")]

use std::sync::Arc;

use dolos_cardano::indexes::AsyncCardanoQueryExt as _;
use dolos_core::{
    config::CustomUtxo, sync::SyncExt as _, AsyncQueryFacade, Domain as _, RawBlock,
    StateStore as _, TxoRef,
};
use dolos_testing::{blocks::make_conway_block_with_witnessed_txs_at, toy_domain::ToyDomain};
use pallas::{
    codec::minicbor::{self, Decoder},
    crypto::{
        hash::{Hash, Hasher},
        key::ed25519::SecretKey,
    },
    ledger::{
        primitives::conway::DatumOption,
        traverse::{Era, MultiEraOutput},
    },
};

/// The inline datum both transactions carry: `Constr 0 [1]`.
const DATUM: [u8; 5] = [0xd8, 0x79, 0x9f, 0x01, 0xff];

/// A signed transaction spending one input to an output holding `DATUM`
/// inline, with the datum option written as a definite or an indefinite
/// array, and a second, legacy output.
fn transaction(indefinite: bool) -> Vec<u8> {
    let address = format!("581d61{}", "11".repeat(28));
    let datum_option = if indefinite {
        "9f01d81845d8799f01ffff"
    } else {
        "8201d81845d8799f01ff"
    };
    let body = format!(
        "a3 00d9010281825820{input}00 0182a3 00{address} 011a001e8480 02{datum_option} 82{address}1a000f4240 021a0002a2ac",
        input = "01".repeat(32),
    )
    .replace(' ', "");
    let body = hex::decode(body).unwrap();

    let key = SecretKey::from([7; 32]);
    let signature = key.sign(Hasher::<256>::hash(&body));
    let mut e = minicbor::Encoder::new(Vec::new());
    e.array(4).unwrap();
    e.writer_mut().extend_from_slice(&body);
    e.map(1)
        .unwrap()
        .u8(0)
        .unwrap()
        .array(1)
        .unwrap()
        .array(2)
        .unwrap();
    e.bytes(key.public_key().as_ref()).unwrap();
    e.bytes(signature.as_ref()).unwrap();
    e.bool(true).unwrap().null().unwrap();
    e.into_writer()
}

/// The raw body and witness set of a `[body, witnesses, valid, aux]` tx.
fn parts(tx: &[u8]) -> (&[u8], &[u8]) {
    let mut d = Decoder::new(tx);
    assert_eq!(d.array().unwrap(), Some(4));
    let start = d.position();
    d.skip().unwrap();
    let body = &tx[start..d.position()];
    let start = d.position();
    d.skip().unwrap();
    (body, &tx[start..d.position()])
}

/// Each input the body spends, and its first output as written.
fn inputs_and_output(body: &[u8]) -> (Vec<TxoRef>, Vec<u8>) {
    let mut d = Decoder::new(body);
    let entries = d.map().unwrap().unwrap();
    let mut inputs = vec![];
    let mut output = vec![];
    for _ in 0..entries {
        match d.u8().unwrap() {
            0 => {
                if d.datatype().unwrap() == minicbor::data::Type::Tag {
                    d.tag().unwrap();
                }
                for _ in 0..d.array().unwrap().unwrap() {
                    d.array().unwrap();
                    let hash: [u8; 32] = d.bytes().unwrap().try_into().unwrap();
                    inputs.push(TxoRef(hash.into(), d.u32().unwrap()));
                }
            }
            1 => {
                let count = d.array().unwrap().unwrap();
                let start = d.position();
                d.skip().unwrap();
                output = body[start..d.position()].to_vec();
                for _ in 1..count {
                    d.skip().unwrap();
                }
            }
            _ => d.skip().unwrap(),
        }
    }
    (inputs, output)
}

/// A Conway block at slot 10 holding only `tx`, its body and witness set
/// copied byte for byte.
fn block_with(tx: &[u8]) -> RawBlock {
    let (_, empty) = make_conway_block_with_witnessed_txs_at(10, 1, None, vec![], None);
    let mut d = Decoder::new(&empty);
    d.array().unwrap();
    let era = d.u16().unwrap();
    d.array().unwrap();
    let start = d.position();
    d.skip().unwrap();
    let header = &empty[start..d.position()];

    let (body, witnesses) = parts(tx);
    let mut e = minicbor::Encoder::new(Vec::new());
    e.array(2).unwrap().u16(era).unwrap().array(5).unwrap();
    e.writer_mut().extend_from_slice(header);
    e.array(1).unwrap();
    e.writer_mut().extend_from_slice(body);
    e.array(1).unwrap();
    e.writer_mut().extend_from_slice(witnesses);
    e.map(0).unwrap().array(0).unwrap();
    Arc::new(e.into_writer())
}

/// A preview domain whose UTxO set holds the inputs the tx spends, each a
/// plain 10 ada output.
fn domain(inputs: &[TxoRef]) -> ToyDomain {
    let mut plain = minicbor::Encoder::new(Vec::new());
    let mut address = vec![0x60];
    address.extend_from_slice(&[0x0f; 28]);
    plain
        .array(2)
        .unwrap()
        .bytes(&address)
        .unwrap()
        .u64(10_000_000)
        .unwrap();
    let plain = plain.into_writer();

    let mut config = dolos_cardano::CardanoLogicConfig::default();
    for input in inputs {
        config.custom_utxos.push(CustomUtxo {
            ref_: input.clone(),
            era: Some(Era::Conway.into()),
            cbor: plain.clone(),
        });
    }

    ToyDomain::new_with_genesis_and_config(
        Arc::new(dolos_cardano::include::preview::load()),
        config,
        None,
        None,
    )
}

async fn rolls_forward(indefinite: bool) {
    let tx = transaction(indefinite);
    let (body, _) = parts(&tx);
    let (inputs, written) = inputs_and_output(body);
    let domain = domain(&inputs);

    domain
        .roll_forward(block_with(&tx))
        .expect("the block rolls forward");

    let produced = TxoRef(Hasher::<256>::hash(body), 0);
    let utxos = domain.state().get_utxos(vec![produced.clone()]).unwrap();
    let stored = utxos.get(&produced).expect("the output is in the UTxO set");
    assert_eq!(stored.output.1, written, "the output keeps its bytes");

    let output = MultiEraOutput::decode(Era::Conway, &stored.output.1).unwrap();
    let datum_hash: Hash<32> = match output.datum() {
        Some(DatumOption::Data(data)) => {
            assert_eq!(data.0.raw_cbor(), DATUM);
            Hasher::<256>::hash(&DATUM)
        }
        other => panic!("expected an inline datum, got {other:?}"),
    };

    let served = AsyncQueryFacade::new(domain.clone())
        .plutus_data(&datum_hash)
        .await
        .unwrap();
    assert!(served.is_some(), "the archive serves the inline datum");
}

#[tokio::test]
async fn a_definite_length_datum_option_rolls_forward() {
    rolls_forward(false).await;
}

#[tokio::test]
async fn an_indefinite_length_datum_option_rolls_forward() {
    rolls_forward(true).await;
}
