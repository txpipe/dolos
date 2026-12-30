use std::sync::Arc;

use dolos_core::{BlockHash, BlockSlot, ChainPoint, RawBlock};
use pallas::{
    codec::utils::{Bytes, KeepRaw},
    crypto::hash::Hash,
    ledger::{
        primitives::{
            alonzo,
            conway::{Block, Header, HeaderBody, OperationalCert, WitnessSet},
            VrfCert,
        },
        traverse::{ComputeHash, Era},
    },
};
use std::collections::BTreeMap;

/// Write one deterministic immutable chunk and an excluded volatile tail.
pub fn write_immutable_fixture(dir: &std::path::Path, blocks: &[RawBlock]) {
    write_immutable_chunks(dir, &[blocks]);
}

/// [`write_immutable_fixture`] over several chunks, numbered from `00000` in
/// order, each holding its blocks. Each secondary entry records its block's
/// offset and checksum, as cardano-node writes them.
pub fn write_immutable_chunks(dir: &std::path::Path, chunks: &[&[RawBlock]]) {
    for (number, blocks) in chunks.iter().enumerate() {
        let mut primary = vec![1u8];
        let mut secondary = Vec::new();
        let mut chunk = Vec::new();
        for (index, body) in blocks.iter().enumerate() {
            primary.extend_from_slice(&((index * 56) as u32).to_be_bytes());
            secondary.extend_from_slice(&(chunk.len() as u64).to_be_bytes());
            secondary.extend_from_slice(&[0u8; 4]);
            secondary.extend_from_slice(&crc32fast::hash(body).to_be_bytes());
            secondary.extend_from_slice(&[0u8; 40]);
            chunk.extend_from_slice(body);
        }
        primary.extend_from_slice(&((blocks.len() * 56) as u32).to_be_bytes());
        std::fs::write(dir.join(format!("{number:05}.primary")), primary).unwrap();
        std::fs::write(dir.join(format!("{number:05}.secondary")), secondary).unwrap();
        std::fs::write(dir.join(format!("{number:05}.chunk")), chunk).unwrap();
    }
    std::fs::write(dir.join(format!("{:05}.chunk", chunks.len())), []).unwrap();
}

pub fn slot_to_hash(slot: u64) -> BlockHash {
    let mut hasher = pallas::crypto::hash::Hasher::<256>::new();
    hasher.input(&(slot as i32).to_le_bytes());
    hasher.finalize()
}

pub fn make_conway_block(slot: BlockSlot) -> (ChainPoint, RawBlock) {
    make_conway_block_with_prev(slot, None, 0)
}

pub fn make_conway_block_with_prev(
    slot: BlockSlot,
    prev_hash: Option<Hash<32>>,
    block_number: u64,
) -> (ChainPoint, RawBlock) {
    let block_body_hash = slot_to_hash(slot);

    let header = KeepRaw::from(Header {
        header_body: pallas::ledger::primitives::conway::HeaderBody {
            slot,
            block_body_hash,
            block_number,
            prev_hash,
            issuer_vkey: vec![].into(),
            vrf_vkey: vec![].into(),
            vrf_result: VrfCert(vec![].into(), vec![].into()),
            block_body_size: 0,
            protocol_version: (1, 0),
            operational_cert: OperationalCert {
                operational_cert_hot_vkey: vec![].into(),
                operational_cert_sequence_number: 0,
                operational_cert_kes_period: 0,
                operational_cert_sigma: vec![].into(),
            },
        },
        body_signature: Bytes::from(vec![]),
    });

    let block = pallas::ledger::primitives::conway::Block {
        header,
        transaction_bodies: Default::default(),
        transaction_witness_sets: Default::default(),
        auxiliary_data_set: Default::default(),
        invalid_transactions: Default::default(),
    };

    let hash = block.header.compute_hash();

    let wrapper = (Era::Conway as u16, block);

    let raw_bytes = pallas::codec::minicbor::to_vec(&wrapper).unwrap();
    let chain_point = ChainPoint::Specific(slot, hash);

    (chain_point, Arc::new(raw_bytes))
}

/// Hard-fork-combinator variant index for a Conway block. `pallas`'s
/// `probe::block_era` reads this to pick the decoder, and its numbering is
/// offset by one from `Era` (`Era::Byron` is 0, but the Byron variant is 1),
/// so `Era::Conway as u16` would tag the block as Babbage — which decodes an
/// empty body fine and only fails once the body carries a Conway-only field.
const CONWAY_BLOCK_WRAPPER: u16 = 7;

pub fn make_conway_block_with_tx(
    slot: BlockSlot,
    tx_body: pallas::ledger::primitives::conway::TransactionBody<'static>,
    auxiliary_data: Option<alonzo::AuxiliaryData>,
    valid: bool,
) -> (ChainPoint, RawBlock) {
    make_conway_block_with_txs(slot, vec![(tx_body, valid)], auxiliary_data)
}

/// A Conway block carrying `txs` in order, each flagged valid or
/// phase-2-invalid. `auxiliary_data`, if any, belongs to the first one.
pub fn make_conway_block_with_txs(
    slot: BlockSlot,
    txs: Vec<(
        pallas::ledger::primitives::conway::TransactionBody<'static>,
        bool,
    )>,
    auxiliary_data: Option<alonzo::AuxiliaryData>,
) -> (ChainPoint, RawBlock) {
    make_conway_block_with_txs_at(slot, 1, Some(Hash::from([9u8; 32])), txs, auxiliary_data)
}

/// [`make_conway_block_with_txs`] at a given height, after `prev_hash`.
pub fn make_conway_block_with_txs_at(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    txs: Vec<(
        pallas::ledger::primitives::conway::TransactionBody<'static>,
        bool,
    )>,
    auxiliary_data: Option<alonzo::AuxiliaryData>,
) -> (ChainPoint, RawBlock) {
    let txs = txs
        .into_iter()
        .map(|(body, valid)| (body, empty_witness_set(), valid))
        .collect();

    make_conway_block_with_witnessed_txs_at(slot, block_number, prev_hash, txs, auxiliary_data)
}

/// A witness set with nothing in it.
pub fn empty_witness_set() -> WitnessSet<'static> {
    WitnessSet {
        vkeywitness: None,
        native_script: None,
        bootstrap_witness: None,
        plutus_v1_script: None,
        plutus_data: None,
        redeemer: None,
        plutus_v2_script: None,
        plutus_v3_script: None,
    }
}

/// [`make_conway_block_with_txs_at`] with each tx's witness set given.
pub fn make_conway_block_with_witnessed_txs_at(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    txs: Vec<(
        pallas::ledger::primitives::conway::TransactionBody<'static>,
        WitnessSet<'static>,
        bool,
    )>,
    auxiliary_data: Option<alonzo::AuxiliaryData>,
) -> (ChainPoint, RawBlock) {
    let auxiliary_data_set = auxiliary_data
        .map(|aux| (0u32, KeepRaw::from(aux)))
        .into_iter()
        .collect();

    assemble_conway_block(slot, block_number, prev_hash, txs, auxiliary_data_set)
}

/// [`make_conway_block_with_witnessed_txs_at`] with the auxiliary data of each
/// tx keyed by the tx's index in the block.
fn assemble_conway_block(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    txs: Vec<(
        pallas::ledger::primitives::conway::TransactionBody<'static>,
        WitnessSet<'static>,
        bool,
    )>,
    auxiliary_data_set: BTreeMap<u32, KeepRaw<'static, alonzo::AuxiliaryData>>,
) -> (ChainPoint, RawBlock) {
    let header_body = HeaderBody {
        block_number,
        slot,
        prev_hash,
        issuer_vkey: Bytes::from(vec![0x10, 0x11]),
        vrf_vkey: Bytes::from(vec![0x12, 0x13]),
        vrf_result: VrfCert(Bytes::from(vec![0x14]), Bytes::from(vec![0x15])),
        block_body_size: 0,
        block_body_hash: Hash::from([0u8; 32]),
        operational_cert: OperationalCert {
            operational_cert_hot_vkey: Bytes::from(vec![0x16]),
            operational_cert_sequence_number: 1,
            operational_cert_kes_period: 0,
            operational_cert_sigma: Bytes::from(vec![0x17]),
        },
        protocol_version: (1, 0),
    };

    let header = Header {
        header_body,
        body_signature: Bytes::from(vec![0x18]),
    };

    let invalid: Vec<u32> = txs
        .iter()
        .enumerate()
        .filter(|(_, (_, _, valid))| !valid)
        .map(|(index, _)| index as u32)
        .collect();

    let (transaction_bodies, transaction_witness_sets) = txs
        .into_iter()
        .map(|(body, witness_set, _)| (KeepRaw::from(body), KeepRaw::from(witness_set)))
        .unzip();

    let block = Block {
        header: KeepRaw::from(header),
        transaction_witness_sets,
        transaction_bodies,
        auxiliary_data_set,
        invalid_transactions: (!invalid.is_empty()).then_some(invalid),
    };

    let hash = block.header.compute_hash();

    let wrapper = (CONWAY_BLOCK_WRAPPER, block);

    let raw_bytes = pallas::codec::minicbor::to_vec(&wrapper).unwrap();
    let chain_point = ChainPoint::Specific(slot, hash);

    (chain_point, Arc::new(raw_bytes))
}

/// Makes a Conway block at `slot` with one transaction. The transaction has
/// no inputs and no outputs, and it contains `metadata`.
///
/// If `valid` is `true`, the transaction passes phase 2. If `valid` is
/// `false`, the transaction fails phase 2.
pub fn make_conway_block_with_metadata(
    slot: BlockSlot,
    metadata: Vec<(u64, alonzo::Metadatum)>,
    valid: bool,
) -> (ChainPoint, RawBlock) {
    make_conway_block_with_metadata_at(slot, 1, Some(Hash::from([9u8; 32])), metadata, valid)
}

/// [`make_conway_block_with_metadata`] at a given height, after `prev_hash`.
pub fn make_conway_block_with_metadata_at(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    metadata: Vec<(u64, alonzo::Metadatum)>,
    valid: bool,
) -> (ChainPoint, RawBlock) {
    let body = metadata_tx_body(None);
    let aux = alonzo::AuxiliaryData::ShelleyMa(alonzo::ShelleyMaAuxiliaryData {
        transaction_metadata: metadata.into_iter().collect(),
        auxiliary_scripts: None,
    });

    make_conway_block_with_txs_at(
        slot,
        block_number,
        prev_hash,
        vec![(body, valid)],
        Some(aux),
    )
}

/// Makes a Conway block at a given height, after `prev_hash`, with one valid
/// transaction for each entry of `metadata`, in order. Each transaction has
/// no inputs and no outputs, and it contains its own metadata. Its body
/// carries the metadata's hash, so different metadata gives different
/// transaction hashes.
pub fn make_conway_block_with_metadata_txs_at(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    metadata: Vec<Vec<(u64, alonzo::Metadatum)>>,
) -> (ChainPoint, RawBlock) {
    let mut auxiliary_data_set = BTreeMap::new();
    let txs = metadata
        .into_iter()
        .enumerate()
        .map(|(index, entries)| {
            let aux = alonzo::AuxiliaryData::ShelleyMa(alonzo::ShelleyMaAuxiliaryData {
                transaction_metadata: entries.into_iter().collect(),
                auxiliary_scripts: None,
            });
            let body = metadata_tx_body(Some(aux.compute_hash()));
            auxiliary_data_set.insert(index as u32, KeepRaw::from(aux));
            (body, empty_witness_set(), true)
        })
        .collect();

    assemble_conway_block(slot, block_number, prev_hash, txs, auxiliary_data_set)
}

/// A transaction body with no inputs and no outputs.
fn metadata_tx_body(
    auxiliary_data_hash: Option<Hash<32>>,
) -> pallas::ledger::primitives::conway::TransactionBody<'static> {
    pallas::ledger::primitives::conway::TransactionBody {
        inputs: pallas::codec::utils::Set::from(vec![]),
        outputs: vec![],
        fee: 170_000,
        ttl: None,
        certificates: None,
        withdrawals: None,
        auxiliary_data_hash,
        validity_interval_start: None,
        mint: None,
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
    }
}

/// Number of slots in a Byron epoch on the default genesis values pallas uses
/// to resolve an epoch-boundary block's absolute slot.
pub const BYRON_EPOCH_LENGTH: u64 = 21_600;

/// The absolute slot a Byron epoch-boundary block for `epoch` lands on — the
/// same slot the epoch's first main block carries, which is the collision the
/// archive has to keep both sides of.
pub fn byron_ebb_slot(epoch: u64) -> BlockSlot {
    epoch * BYRON_EPOCH_LENGTH
}

/// Build a Byron epoch-boundary block opening `epoch`, chained onto
/// `prev_hash`.
///
/// The body is empty: nothing downstream of the archive reads an EBB's
/// stakeholder list, and what the tests need from it is the shape the era
/// probe and the header hash see.
pub fn make_byron_ebb(epoch: u64, prev_hash: Hash<32>) -> (ChainPoint, RawBlock) {
    make_byron_ebb_with_difficulty(epoch, prev_hash, epoch)
}

/// [`make_byron_ebb`] carrying `difficulty` as its chain difficulty. A real
/// boundary block repeats the difficulty of the main block before it, so it
/// reports that block's number as its own.
pub fn make_byron_ebb_with_difficulty(
    epoch: u64,
    prev_hash: Hash<32>,
    difficulty: u64,
) -> (ChainPoint, RawBlock) {
    use pallas::codec::utils::{EmptyMap, MaybeIndefArray};
    use pallas::ledger::primitives::byron::{EbBlock, EbbCons, EbbHead};

    let header = KeepRaw::from(EbbHead {
        protocol_magic: 764_824_073,
        prev_block: prev_hash,
        body_proof: Hash::new([0u8; 32]),
        consensus_data: EbbCons {
            epoch_id: epoch,
            difficulty: MaybeIndefArray::Def(vec![difficulty]),
        },
        extra_data: (EmptyMap,),
    });

    let block = EbBlock {
        header,
        body: MaybeIndefArray::Def(vec![]),
        extra: MaybeIndefArray::Def(vec![]),
    };

    let wrapper = (0u16, block);
    let raw_bytes = pallas::codec::minicbor::to_vec(&wrapper).unwrap();

    // The header hash is taken off the encoded bytes rather than computed from
    // the value, so it is the hash every reader of the archived block will
    // arrive at.
    let decoded = pallas::ledger::traverse::MultiEraBlock::decode(&raw_bytes).unwrap();
    let point = ChainPoint::Specific(decoded.slot(), decoded.hash());

    debug_assert_eq!(decoded.slot(), byron_ebb_slot(epoch));

    (point, Arc::new(raw_bytes))
}

/// Build a Byron main block numbered `number` at `slot` within `epoch`,
/// chained onto `prev_hash`.
///
/// The body is empty and the signature a placeholder: what the tests need is
/// the era probe, the header hash and the number Byron headers carry in their
/// difficulty field.
pub fn make_byron_block(
    epoch: u64,
    slot: u64,
    number: u64,
    prev_hash: Hash<32>,
) -> (ChainPoint, RawBlock) {
    use pallas::codec::utils::{MaybeIndefArray, TagWrap};
    use pallas::ledger::primitives::byron::{
        Block, BlockBody, BlockCons, BlockHead, BlockHeadEx, BlockProof, BlockSig, Ssc, SscProof,
        Up,
    };

    let header = KeepRaw::from(BlockHead {
        protocol_magic: 764_824_073,
        prev_block: prev_hash,
        body_proof: BlockProof {
            tx_proof: (0, Hash::new([0u8; 32]), Hash::new([0u8; 32])),
            ssc_proof: SscProof::Variant3(Hash::new([0u8; 32])),
            dlg_proof: Hash::new([0u8; 32]),
            upd_proof: Hash::new([0u8; 32]),
        },
        consensus_data: BlockCons(
            pallas::ledger::primitives::byron::SlotId { epoch, slot },
            vec![0u8; 64].into(),
            MaybeIndefArray::Def(vec![number]),
            BlockSig::Signature(vec![0u8; 64].into()),
        ),
        extra_data: BlockHeadEx {
            block_version: (1, 0, 0),
            software_version: ("cardano-sl".into(), 1),
            attributes: None,
            extra_proof: Hash::new([0u8; 32]),
        },
    });

    // `Up`'s proposal slot has no public constructor; an update payload with
    // no proposal and no votes is `[[], []]`.
    let upd_payload: Up = pallas::codec::minicbor::decode(&[0x82, 0x80, 0x80]).unwrap();

    let block = Block {
        header,
        body: BlockBody {
            tx_payload: MaybeIndefArray::Def(vec![]),
            ssc_payload: Ssc::Variant3(TagWrap::new(MaybeIndefArray::Def(vec![]))),
            dlg_payload: MaybeIndefArray::Def(vec![]),
            upd_payload,
        },
        extra: MaybeIndefArray::Def(vec![]),
    };

    let wrapper = (1u16, block);
    let raw_bytes = pallas::codec::minicbor::to_vec(&wrapper).unwrap();

    let decoded = pallas::ledger::traverse::MultiEraBlock::decode(&raw_bytes).unwrap();
    let point = ChainPoint::Specific(decoded.slot(), decoded.hash());

    debug_assert_eq!(decoded.slot(), epoch * BYRON_EPOCH_LENGTH + slot);
    debug_assert_eq!(decoded.number(), number);

    (point, Arc::new(raw_bytes))
}

/// Hard-fork-combinator variant index for a Dijkstra block.
const DIJKSTRA_BLOCK_WRAPPER: u16 = 8;

/// Build a Dijkstra block carrying raw four-element `block_transaction`
/// entries, an optional Leios certificate, and an optional endorser-block
/// announcement in its header.
pub fn make_dijkstra_block_with_raw_txs(
    slot: BlockSlot,
    block_number: u64,
    prev_hash: Option<Hash<32>>,
    raw_txs: &[&[u8]],
    with_leios_cert: bool,
    eb_announcement: Option<pallas::ledger::primitives::dijkstra::EbReferencesAnnouncement>,
) -> (ChainPoint, RawBlock) {
    use pallas::codec::utils::{MaybeIndefArray, Nullable};
    use pallas::ledger::primitives::dijkstra;
    use pallas::ledger::traverse::MultiEraBlock;

    let transactions: Vec<dijkstra::BlockTransaction<'_>> = raw_txs
        .iter()
        .map(|bytes| pallas::codec::minicbor::decode(bytes).expect("valid dijkstra block tx"))
        .collect();

    let header = dijkstra::Header {
        header_body: KeepRaw::from(dijkstra::HeaderBody {
            block_number,
            slot,
            prev_hash,
            issuer_vkey: Bytes::from(vec![0x10, 0x11]),
            vrf_vkey: Bytes::from(vec![0x12, 0x13]),
            vrf_result: VrfCert(Bytes::from(vec![0x14]), Bytes::from(vec![0x15])),
            block_body_size: 0,
            block_body_hash: Hash::from([0u8; 32]),
            operational_cert: dijkstra::OperationalCert {
                operational_cert_hot_vkey: Bytes::from(vec![0x16]),
                operational_cert_sequence_number: 1,
                operational_cert_kes_period: 0,
                operational_cert_sigma: Bytes::from(vec![0x17]),
            },
            header_version_info: dijkstra::HeaderVersionInfo {
                highest_supported_major_version: 12,
                self_reported_software_tag: 0,
            },
            block_body_contains_leios_cert: with_leios_cert,
            eb_references_announcement: match eb_announcement {
                Some(announcement) => Nullable::Some(announcement),
                None => Nullable::Null,
            },
        }),
        body_signature: Bytes::from(vec![0x18]),
    };

    let block = dijkstra::Block {
        header: KeepRaw::from(header),
        block_body: dijkstra::BlockBody {
            transactions: MaybeIndefArray::Def(transactions),
            leios_certificate: if with_leios_cert {
                Nullable::Some(dijkstra::LeiosCertificate {
                    signers: Bytes::from(vec![0x01]),
                    signature: Bytes::from(vec![0x00; 48]),
                })
            } else {
                Nullable::Null
            },
            peras_certificate: Nullable::Null,
        },
    };

    let wrapper = (DIJKSTRA_BLOCK_WRAPPER, block);
    let raw_bytes = pallas::codec::minicbor::to_vec(&wrapper).unwrap();
    let decoded = MultiEraBlock::decode(&raw_bytes).unwrap();
    let hash = decoded.header().hash();

    (ChainPoint::Specific(slot, hash), Arc::new(raw_bytes))
}

/// Encode a Leios endorser block reference map and its matching header
/// announcement for `raw_txs` (each a four-element Dijkstra
/// `block_transaction` CBOR).
pub fn make_endorser_block(
    raw_txs: &[&[u8]],
) -> (
    Vec<u8>,
    pallas::ledger::primitives::dijkstra::EbReferencesAnnouncement,
) {
    use pallas::codec::utils::KeyValuePairs;
    use pallas::crypto::hash::Hasher;
    use pallas::ledger::primitives::dijkstra;

    let pairs: Vec<(Hash<32>, u32)> = raw_txs
        .iter()
        .map(|tx| {
            (
                Hasher::<256>::hash(tx),
                u32::try_from(tx.len()).expect("tx fits in u32"),
            )
        })
        .collect();
    let eb = dijkstra::EndorserBlock(KeyValuePairs::Def(pairs));
    let eb_bytes = pallas::codec::minicbor::to_vec(&eb).unwrap();
    let announcement = dijkstra::EbReferencesAnnouncement {
        eb_hash: Hasher::<256>::hash(&eb_bytes),
        eb_size: u32::try_from(eb_bytes.len()).expect("endorser block fits in u32"),
    };

    (eb_bytes, announcement)
}

#[cfg(test)]
mod tests {
    use pallas::ledger::traverse::{Era, MultiEraBlock};

    use super::*;

    #[test]
    fn test_fake_block_can_be_decoded() {
        let (_, body) = make_conway_block(1);
        let _ = MultiEraBlock::decode(&body).unwrap();
    }

    #[test]
    fn test_dijkstra_fixtures_decode() {
        let raw_block =
            hex::decode(include_str!("../../cardano/test_data/dijkstra6.block").trim()).unwrap();
        let block = MultiEraBlock::decode(&raw_block).unwrap();
        assert_eq!(block.era(), Era::Dijkstra);
        assert_eq!(block.txs().len(), 4);
        let cert_count: usize = block.txs().iter().map(|tx| tx.certs().len()).sum();
        assert_eq!(cert_count, 5);

        let raw_tx =
            hex::decode(include_str!("../../cardano/test_data/dijkstra-subtx.tx").trim()).unwrap();
        let (_, wrapped) =
            make_dijkstra_block_with_raw_txs(853_600, 1, None, &[&raw_tx], false, None);
        let wrapped_block = MultiEraBlock::decode(&wrapped).unwrap();
        assert_eq!(wrapped_block.era(), Era::Dijkstra);
        assert!(wrapped_block.leios_certificate().is_none());
        assert_eq!(
            wrapped_block.header().block_body_contains_leios_cert(),
            Some(false)
        );
        let txs = wrapped_block.txs();
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].sub_transactions().len(), 1);

        let (_, announcement) = make_endorser_block(&[&raw_tx]);
        let (_, certified) = make_dijkstra_block_with_raw_txs(
            853_601,
            2,
            None,
            &[&raw_tx],
            true,
            Some(announcement.clone()),
        );
        let certified_block = MultiEraBlock::decode(&certified).unwrap();
        assert!(certified_block.leios_certificate().is_some());
        assert_eq!(
            certified_block.header().block_body_contains_leios_cert(),
            Some(true)
        );
        assert_eq!(
            certified_block.header().eb_references_announcement(),
            Some(&announcement)
        );
    }
}
