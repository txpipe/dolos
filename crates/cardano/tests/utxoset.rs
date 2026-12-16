//! Resolving outputs through the stores, live and spent.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use dolos_cardano::{
    indexes::CardanoIndexDeltaBuilder, utxoset::resolve_utxos, CardanoLogicConfig,
};
use dolos_core::{
    ArchiveStore as _, ArchiveWriter as _, ChainPoint, Domain as _, EraCbor, StateStore as _,
    StateWriter as _, TxoRef, UtxoSetDelta, UtxoValue,
};
use dolos_testing::{
    measured::MeasuredStores,
    synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
    toy_domain::{MemoryStores, ToyDomain},
};
use pallas::ledger::traverse::MultiEraBlock;

#[test]
fn spent_outputs_come_from_one_read_of_each_source_block() {
    let domain = ToyDomain::<MeasuredStores<MemoryStores>>::with_backend(
        Arc::new(dolos_cardano::include::devnet::load()),
        CardanoLogicConfig::default(),
        None,
        None,
    );

    let (blocks, ..) = build_synthetic_blocks(SyntheticBlockConfig {
        block_count: 3,
        txs_per_block: 4,
        ..Default::default()
    });

    let blocks: Vec<_> = blocks
        .iter()
        .map(|raw| (raw, MultiEraBlock::decode(raw).unwrap()))
        .collect();

    // The first two blocks are archived and their outputs spent. The third is
    // only in the state, its outputs live.
    let writer = domain.archive().start_writer().unwrap();
    for (raw, block) in &blocks[..2] {
        let hash = block.hash();
        let mut index = CardanoIndexDeltaBuilder::new();
        index.start_block(block.slot(), hash.to_vec(), Some(block.number()));
        for tx in block.txs() {
            index.add_tx_hash(tx.hash().to_vec());
        }

        let point = ChainPoint::Specific(block.slot(), hash);
        writer.apply(&point, raw).unwrap();
        writer.apply_index(&index.build()).unwrap();
    }
    writer.commit().unwrap();

    let outputs: Vec<(TxoRef, EraCbor)> = blocks
        .iter()
        .flat_map(|(_, block)| {
            block.txs().into_iter().flat_map(|tx| {
                let outputs = tx.outputs();
                let encoded: Vec<_> = outputs
                    .iter()
                    .enumerate()
                    .map(|(i, x)| {
                        (
                            TxoRef(tx.hash(), i as u32),
                            EraCbor(block.era().into(), x.encode()),
                        )
                    })
                    .collect();
                encoded
            })
        })
        .collect();

    let last: BTreeSet<_> = blocks[2].1.txs().iter().map(|tx| tx.hash()).collect();
    let live = outputs
        .iter()
        .filter(|(txo, _)| last.contains(&txo.0))
        .map(|(txo, output)| (txo.clone(), Arc::new(UtxoValue::new(output.clone(), None))))
        .collect();

    let writer = domain.state().start_writer().unwrap();
    writer
        .apply_utxoset(&UtxoSetDelta {
            produced_utxo: live,
            ..Default::default()
        })
        .unwrap();
    writer.commit().unwrap();

    let no_such_output = TxoRef(outputs[0].0 .0, 999);
    let no_such_tx = TxoRef([0xff; 32].into(), 0);

    let refs: Vec<TxoRef> = outputs
        .iter()
        .map(|(txo, _)| txo.clone())
        .chain([no_such_output, no_such_tx])
        .collect();

    domain.archive().counters.reset();
    let resolved = resolve_utxos(&domain, &refs).unwrap();

    assert_eq!(
        resolved,
        outputs.into_iter().collect::<HashMap<TxoRef, EraCbor>>()
    );
    assert_eq!(domain.archive().counters.snapshot().block_reads, 2);
}
