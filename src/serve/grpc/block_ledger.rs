//! A ledger context scoped to the mapping of one block.

use std::{collections::HashSet, sync::Arc};

use pallas::{
    interop::utxorpc::{LedgerContext, TxoRef, UtxoMap},
    ledger::traverse::MultiEraBlock,
};

/// What the mapper asks the ledger for while it maps one block, resolved up
/// front so that a block costs one lookup whatever its transaction count.
///
/// The default holds nothing: a block mapped with it has no resolved inputs
/// and no timestamp.
#[derive(Clone, Default)]
pub struct BlockLedger {
    utxos: Option<Arc<UtxoMap>>,
    timestamp: Option<u64>,
}

impl BlockLedger {
    /// Resolve every input, collateral and reference input of `block`, and
    /// its slot's time.
    pub fn resolve<L: LedgerContext>(ledger: &L, block: &MultiEraBlock) -> Self {
        let mut refs: HashSet<TxoRef> = HashSet::new();

        for tx in block.txs() {
            for inputs in [tx.inputs(), tx.collateral(), tx.reference_inputs()] {
                refs.extend(inputs.iter().map(|x| (*x.hash(), x.index() as u32)));
            }
        }

        let refs: Vec<_> = refs.into_iter().collect();

        Self {
            utxos: (!refs.is_empty())
                .then(|| ledger.get_utxos(&refs))
                .flatten()
                .map(Arc::new),
            timestamp: ledger.get_slot_timestamp(block.slot()),
        }
    }
}

impl LedgerContext for BlockLedger {
    fn get_utxos(&self, refs: &[TxoRef]) -> Option<UtxoMap> {
        #[cfg(test)]
        tests::MAPPED_TXS.with(|count| count.set(count.get() + 1));

        let utxos = self.utxos.as_ref()?;

        Some(
            refs.iter()
                .filter_map(|x| Some((*x, utxos.get(x)?.clone())))
                .collect(),
        )
    }

    fn get_slot_timestamp(&self, _slot: u64) -> Option<u64> {
        self.timestamp
    }
}

/// The time of `slot` as the mapper stamps a block with it: UNIX milliseconds,
/// 0 when the ledger can't tell.
pub fn slot_timestamp_ms<L: LedgerContext>(ledger: &L, slot: u64) -> u64 {
    ledger.get_slot_timestamp(slot).map_or(0, |s| s * 1000)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::{Cell, RefCell};

    use dolos_testing::blocks::make_conway_block_with_txs;
    use pallas::ledger::primitives::{conway::TransactionBody, NonEmptySet, TransactionInput};

    use super::*;

    thread_local! {
        /// Transactions mapped on this thread: the mapper asks its ledger for
        /// UTxOs once per transaction.
        pub(crate) static MAPPED_TXS: Cell<usize> = const { Cell::new(0) };
    }

    thread_local! {
        static ASKED: RefCell<Vec<Vec<TxoRef>>> = const { RefCell::new(vec![]) };
    }

    /// Records what it is asked for, and knows nothing.
    #[derive(Clone)]
    struct RecordingLedger;

    impl LedgerContext for RecordingLedger {
        fn get_utxos(&self, refs: &[TxoRef]) -> Option<UtxoMap> {
            ASKED.with_borrow_mut(|asked| asked.push(refs.to_vec()));
            None
        }

        fn get_slot_timestamp(&self, _slot: u64) -> Option<u64> {
            None
        }
    }

    fn input(tx: u8, index: u64) -> TransactionInput {
        TransactionInput {
            transaction_id: [tx; 32].into(),
            index,
        }
    }

    fn body(
        spent: (u8, u64),
        collateral: (u8, u64),
        referenced: (u8, u64),
    ) -> TransactionBody<'static> {
        TransactionBody {
            inputs: vec![input(spent.0, spent.1)].into(),
            outputs: vec![],
            fee: 0,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: None,
            script_data_hash: None,
            collateral: NonEmptySet::from_vec(vec![input(collateral.0, collateral.1)]),
            required_signers: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: NonEmptySet::from_vec(vec![input(referenced.0, referenced.1)]),
            voting_procedures: None,
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
        }
    }

    #[test]
    fn a_block_resolves_each_ref_the_mapper_reads_once() {
        // Two outputs of tx 1 (neither at index 0), and a reference input
        // shared by both transactions.
        let txs = vec![
            (body((1, 1), (2, 2), (9, 3)), true),
            (body((1, 2), (4, 5), (9, 3)), true),
        ];
        let (_, raw) = make_conway_block_with_txs(10, txs, None);
        let block = MultiEraBlock::decode(&raw).unwrap();

        BlockLedger::resolve(&RecordingLedger, &block);

        let mut asked = ASKED.take();
        assert_eq!(asked.len(), 1);

        asked[0].sort();
        assert_eq!(
            asked[0],
            [
                ([1; 32].into(), 1),
                ([1; 32].into(), 2),
                ([2; 32].into(), 2),
                ([4; 32].into(), 5),
                ([9; 32].into(), 3),
            ]
        );
    }
}
