//! Answers for the UTxO RPC mapper's `LedgerContext`, over any domain's stores.

use std::collections::{BTreeMap, HashMap};

use dolos_core::{ArchiveStore as _, BlockSlot, Domain, StateStore as _, TxHash};
use pallas::{
    interop::utxorpc::{TxoIndex, TxoRef, UtxoMap},
    ledger::traverse::MultiEraBlock,
};

/// Resolve `refs` from the state store, and the ones it no longer holds from
/// the archived blocks that produced them.
///
/// Each source block is read and decoded once per call, however many of the
/// refs it produced. A ref neither store knows is left out; `None` means the
/// state store failed.
pub fn resolve_utxos<D: Domain>(domain: &D, refs: &[TxoRef]) -> Option<UtxoMap> {
    let live = domain
        .state()
        .get_utxos(refs.iter().map(|x| (*x).into()).collect())
        .ok()?;

    let mut resolved: UtxoMap = live
        .into_iter()
        .map(|(k, v)| {
            let era = v.era().try_into().expect("era out of range");
            (k.into(), (era, v.cbor().to_vec()))
        })
        .collect();

    let mut spent: HashMap<TxHash, Vec<TxoIndex>> = HashMap::new();
    for txo in refs.iter().filter(|x| !resolved.contains_key(x)) {
        spent.entry(txo.0).or_default().push(txo.1);
    }

    let mut by_slot: BTreeMap<BlockSlot, HashMap<TxHash, Vec<TxoIndex>>> = BTreeMap::new();
    for (tx_hash, indexes) in spent {
        if let Ok(Some(slot)) = domain.archive().slot_by_tx_hash(tx_hash.as_ref()) {
            by_slot.entry(slot).or_default().insert(tx_hash, indexes);
        }
    }

    for (slot, wanted) in by_slot {
        let Ok(Some(body)) = domain.archive().get_block_by_slot(&slot) else {
            continue;
        };
        let Ok(block) = MultiEraBlock::decode(&body) else {
            continue;
        };

        collect_outputs(&block, wanted, &mut resolved);
    }

    Some(resolved)
}

/// Add the `wanted` outputs of `block`'s transactions to `resolved`.
fn collect_outputs(
    block: &MultiEraBlock,
    mut wanted: HashMap<TxHash, Vec<TxoIndex>>,
    resolved: &mut UtxoMap,
) {
    for tx in block.txs() {
        if wanted.is_empty() {
            return;
        }

        let tx_hash = tx.hash();
        let Some(indexes) = wanted.remove(&tx_hash) else {
            continue;
        };

        let outputs = tx.outputs();
        for index in indexes {
            if let Some(output) = outputs.get(index as usize) {
                resolved.insert((tx_hash, index), (block.era(), output.encode()));
            }
        }
    }
}

/// The wall-clock time of `slot`, in UNIX seconds.
pub fn slot_timestamp<D: Domain>(domain: &D, slot: BlockSlot) -> Option<u64> {
    let eras = crate::eras::load_era_summary::<D>(domain.state()).ok()?;

    Some(eras.slot_time(slot))
}
