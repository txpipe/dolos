//! `SnapshotSource::active_anchors` at a real epoch boundary cut.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use dolos_core::{import::ImportExt as _, Domain as _, StateStore as _};
use dolos_snapshot::facade::{SnapshotSource, StoreSnapshot};
use dolos_testing::{
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::ToyDomain,
    MIN_UTXO_AMOUNT,
};
use pallas::ledger::primitives::{
    conway::{Anchor, Certificate},
    StakeCredential,
};

fn anchor(byte: u8, url: &str) -> Anchor {
    Anchor {
        url: url.to_string(),
        content_hash: [byte; 32].into(),
    }
}

/// At the cut that opens epoch 1, `SnapshotSource::active_anchors` includes
/// certificates carried by epoch 1's first block (both an update and a new
/// registration) and reflects an anchor cleared in that same first block.
#[test]
fn snapshot_source_active_anchors_includes_cut_first_block_certificates() {
    let mut genesis = dolos_cardano::include::devnet::load();
    genesis.force_protocol = Some(9);
    genesis.shelley.epoch_length = Some(500);
    genesis.shelley.security_param = Some(5);
    genesis.byron.protocol_consts.k = 5;

    let drep_updated = StakeCredential::AddrKeyhash([0x11; 28].into());
    let drep_cleared = StakeCredential::AddrKeyhash([0x22; 28].into());
    let drep_cut_new = StakeCredential::AddrKeyhash([0x33; 28].into());

    // Block 0 (slot 250, epoch 0): register two DReps with anchors.
    // Block 1 (slot 500, epoch 1 — the cut's first block): update the first
    // DRep to a new anchor, clear the second's anchor, and register a third.
    let (blocks, _, chain_config) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 2,
        txs_per_block: 1,
        slot: 250,
        slot_step: 250,
        plain_txs: true,
        seed_amount: MIN_UTXO_AMOUNT + 7,
        extra_certs_by_block: vec![
            vec![vec![
                Certificate::RegDRepCert(
                    drep_updated.clone(),
                    0,
                    Some(anchor(0xa1, "https://drep-1-epoch0.invalid")),
                ),
                Certificate::RegDRepCert(
                    drep_cleared.clone(),
                    0,
                    Some(anchor(0xa2, "https://drep-2-epoch0.invalid")),
                ),
            ]],
            vec![vec![
                Certificate::UpdateDRepCert(
                    drep_updated,
                    Some(anchor(0xb1, "https://drep-1-cut.invalid")),
                ),
                Certificate::UpdateDRepCert(drep_cleared, None),
                Certificate::RegDRepCert(
                    drep_cut_new,
                    0,
                    Some(anchor(0xb3, "https://drep-3-cut.invalid")),
                ),
            ]],
        ],
        ..Default::default()
    });

    let genesis = Arc::new(genesis);
    let domain = ToyDomain::new_with_genesis_and_config(genesis.clone(), chain_config, None, None);
    domain.import_blocks(blocks).unwrap();

    let source_concrete = StoreSnapshot::new(
        domain.archive(),
        domain.state(),
        dolos_cardano::mutable_slots(&genesis),
    );
    let source: &dyn SnapshotSource = &source_concrete;

    let plan = source.plan(u64::from(genesis.network_magic())).unwrap();
    assert_eq!(plan.sequence, 1);
    assert_eq!(source.epoch().unwrap(), Some(1));
    source.boundary(&plan).unwrap();

    let anchors = source.active_anchors(plan.sequence).unwrap();
    assert_eq!(
        anchors.dreps,
        BTreeMap::from([
            (
                [0xb1; 32],
                BTreeSet::from(["https://drep-1-cut.invalid".to_string()]),
            ),
            (
                [0xb3; 32],
                BTreeSet::from(["https://drep-3-cut.invalid".to_string()]),
            ),
        ])
    );

    // State cursor stands on the first block of epoch 1.
    assert_eq!(domain.state().read_cursor().unwrap().unwrap().slot(), 500);
}
