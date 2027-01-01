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
    /// Resolve every input, collateral and reference input of `block`, those of
    /// its sub transactions included, and its slot's time.
    pub fn resolve<L: LedgerContext>(ledger: &L, block: &MultiEraBlock) -> Self {
        let mut refs: HashSet<TxoRef> = HashSet::new();

        for tx in block.txs() {
            refs.extend(tx.requires().iter().map(|x| (*x.hash(), x.index() as u32)));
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

    use dolos_core::{ChainPoint, RawBlock, UtxoSetDelta, UtxoValue};
    use dolos_testing::{
        blocks::{make_conway_block_with_txs, make_dijkstra_block_with_raw_txs},
        toy_domain::ToyDomain,
        utxo_with_value, TestAddress,
    };
    use pallas::{
        codec::minicbor,
        ledger::{
            primitives::{
                conway::{TransactionBody, Value},
                dijkstra::BlockTransaction,
                NonEmptySet, TransactionInput,
            },
            traverse::OriginalHash as _,
        },
    };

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

    /// A block whose second transaction holds a sub transaction that spends
    /// `[5; 32]#1` and the first's output 0 and references `[6; 32]#2`, none of
    /// them listed by its parent.
    pub(crate) fn sub_transaction_block(slot: u64) -> (ChainPoint, RawBlock) {
        let first =
            hex::decode(include_str!("../../../crates/cardano/test_data/dijkstra-subtx.tx").trim())
                .unwrap();
        let mut tx: BlockTransaction = minicbor::decode(&first).unwrap();
        let own_block = TransactionInput {
            transaction_id: tx.transaction_body.original_hash(),
            index: 0,
        };

        let mut subs = tx
            .transaction_body
            .sub_transactions
            .take()
            .unwrap()
            .to_vec();
        let sub = &mut subs[0].sub_transaction_body;
        sub.inputs = vec![input(5, 1), own_block].into();
        sub.reference_inputs = Some(vec![input(6, 2)].try_into().unwrap());
        tx.transaction_body.sub_transactions = Some(subs.try_into().unwrap());

        let second = minicbor::to_vec(&tx).unwrap();

        make_dijkstra_block_with_raw_txs(slot, 1, None, &[&first, &second], false, None)
    }

    /// A domain where `[5; 32]#1` pays Carol and `[6; 32]#2` pays Bob.
    pub(crate) fn sub_transaction_domain() -> ToyDomain {
        let output = |tx: u8, index, address| {
            let output = utxo_with_value(address, Value::Coin(1));
            let txo = dolos_core::TxoRef([tx; 32].into(), index);
            (txo, Arc::new(UtxoValue::new(output, None)))
        };
        let delta = UtxoSetDelta {
            produced_utxo: [
                output(5, 1, TestAddress::Carol),
                output(6, 2, TestAddress::Bob),
            ]
            .into(),
            ..Default::default()
        };

        ToyDomain::new(Some(delta), None)
    }

    #[test]
    fn a_block_resolves_what_its_sub_transactions_spend_and_reference() {
        let (_, raw) = sub_transaction_block(10);
        let block = MultiEraBlock::decode(&raw).unwrap();

        BlockLedger::resolve(&RecordingLedger, &block);

        let asked = ASKED.take().concat();
        assert!(asked.contains(&([5; 32].into(), 1)));
        assert!(asked.contains(&(block.txs()[0].hash(), 0)));
        assert!(asked.contains(&([6; 32].into(), 2)));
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
