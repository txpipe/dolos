use std::{collections::HashMap, sync::Arc};

use dolos_core::{
    ChainError, Domain, Genesis, InvariantViolation, RangeOf, StateError, StateStore as _, TxOrder,
    TxoRef,
};
use pallas::{
    codec::utils::KeepRaw,
    ledger::{
        primitives::{Epoch, PlutusData},
        traverse::{
            MultiEraBlock, MultiEraCert, MultiEraInput, MultiEraOutput, MultiEraPolicyAssets,
            MultiEraProposal, MultiEraRedeemer, MultiEraTx, MultiEraUpdate,
        },
    },
};
use tracing::{debug, instrument};

use crate::{
    load_gov, owned::OwnedMultiEraOutput, roll::proposals::ProposalVisitor, utxoset, Cache,
    DRepKey, DRepState, FixedNamespace as _, PParamsSet,
};

// Sub-modules
pub mod accounts;
pub mod assets;
pub mod batch;
pub mod datums;
pub mod dreps;
pub mod epochs;
pub mod metadata_labels;
pub mod pools;
pub mod proposals;
pub mod scripts;
pub mod stats;
pub mod txs;
pub mod work_unit;

// Re-exports
pub use batch::{WorkBatch, WorkBlock, WorkDeltas};
pub use work_unit::RollWorkUnit;

use accounts::AccountVisitor;
use assets::{block_minted_assets, AssetMintVisitor, MintWitnessContext};
use datums::DatumVisitor;
use dreps::{DRepStateVisitor, DormancyContext};
use epochs::EpochStateVisitor;
use metadata_labels::MetadataLabelVisitor;
use pools::{block_pool_registrations, CalidusFloors, PoolStateVisitor};
use scripts::{block_script_sightings, ScriptRegistryContext, ScriptRegistryVisitor};
use stats::StatsVisitor;
use txs::TxLogVisitor;

pub trait BlockVisitor {
    #[allow(unused_variables)]
    #[allow(clippy::too_many_arguments)]
    fn visit_root(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        genesis: &Genesis,
        pparams: &PParamsSet,
        epoch: Epoch,
        epoch_start: u64,
        protocol: u16,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a transaction. IMPORTANT: the crawl calls this for *every*
    /// transaction in the block, phase-2-invalid ones included, so that fees
    /// and collateral can still be priced. An implementation that consumes
    /// transaction-body content (certificates, mints, withdrawals, proposals,
    /// votes) owes its own `tx.is_valid()` check.
    #[allow(unused_variables)]
    fn visit_tx(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        utxos: &HashMap<TxoRef, OwnedMultiEraOutput>,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a consumed input. IMPORTANT: for a phase-2-invalid transaction
    /// pallas resolves `consumes()` to the collateral inputs, which is exactly
    /// what the ledger spends — this must not be gated on validity.
    #[allow(unused_variables)]
    fn visit_input(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        input: &MultiEraInput,
        resolved: &MultiEraOutput,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a produced output. IMPORTANT: for a phase-2-invalid transaction
    /// pallas resolves `produces()` to the collateral-return output, which is
    /// exactly what the ledger creates — this must not be gated on validity.
    /// `order` is the transaction's execution position in `block_ledger_txs`,
    /// which equals the top-level transaction index when no earlier transaction
    /// carries Dijkstra sub-transactions.
    #[allow(unused_variables)]
    fn visit_output(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        order: &TxOrder,
        index: u32,
        output: &MultiEraOutput,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a mint. The crawl calls this only for valid transactions: the
    /// Conway LEDGER rule applies no body effects for a phase-2 failure.
    /// `order` is the transaction's execution position in `block_ledger_txs`,
    /// which equals the top-level transaction index when no earlier transaction
    /// carries Dijkstra sub-transactions.
    #[allow(unused_variables)]
    fn visit_mint(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        order: &TxOrder,
        mint: &MultiEraPolicyAssets,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a certificate. The crawl calls this only for valid transactions:
    /// CERTS runs only under `IsValid True`.
    #[allow(unused_variables)]
    fn visit_cert(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        order: &TxOrder,
        cert: &MultiEraCert,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a withdrawal. The crawl calls this only for valid transactions:
    /// the withdrawal drain runs only under `IsValid True`.
    #[allow(unused_variables)]
    fn visit_withdrawal(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        account: &[u8],
        amount: u64,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a direct deposit into a reward account. The crawl calls this only
    /// for valid transactions, after withdrawals and certificates.
    #[allow(unused_variables)]
    fn visit_direct_deposit(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        account: &[u8],
        amount: u64,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a protocol-parameter update. The crawl calls the transaction-
    /// carried form (`tx: Some(_)`) only for valid transactions — UTXOS's
    /// invalid branch returns the PPUP state untouched. The block-level form
    /// (`tx: None`) is the Byron/Shelley header update, which has no
    /// transaction and no validity.
    #[allow(unused_variables)]
    fn visit_update(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: Option<&MultiEraTx>,
        update: &MultiEraUpdate,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit plutus data available in the tx witness set. IMPORTANT: this does
    /// not include inline-plutus data (visit the outputs for that).
    #[allow(unused_variables)]
    fn visit_datums(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        data: &KeepRaw<'_, PlutusData>,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Visit a governance proposal. The crawl calls this only for valid
    /// transactions: GOV runs only under `IsValid True`.
    #[allow(unused_variables)]
    fn visit_proposal(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        proposal: &MultiEraProposal,
        idx: usize,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    #[allow(unused_variables)]
    fn visit_redeemers(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        proposal: &MultiEraRedeemer,
    ) -> Result<(), ChainError> {
        Ok(())
    }

    #[allow(unused_variables)]
    fn flush(&mut self, deltas: &mut WorkDeltas) -> Result<(), ChainError> {
        Ok(())
    }
}

pub struct DeltaBuilder<'a> {
    genesis: Arc<Genesis>,
    work: &'a mut WorkBlock,
    active_params: &'a PParamsSet,
    epoch: Epoch,
    epoch_start: u64,
    protocol: u16,
    utxos: &'a HashMap<TxoRef, OwnedMultiEraOutput>,

    account_state: AccountVisitor,
    asset_mints: AssetMintVisitor,
    datum_state: DatumVisitor,
    drep_state: DRepStateVisitor,
    epoch_state: EpochStateVisitor,
    metadata_labels: MetadataLabelVisitor,
    pool_state: PoolStateVisitor,
    tx_logs: TxLogVisitor,
    proposal_logs: ProposalVisitor,
    stats: StatsVisitor,
    script_registry: ScriptRegistryVisitor,
}

impl<'a> DeltaBuilder<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        genesis: Arc<Genesis>,
        protocol: u16,
        active_params: &'a PParamsSet,
        epoch: Epoch,
        epoch_start: u64,
        work: &'a mut WorkBlock,
        utxos: &'a HashMap<TxoRef, OwnedMultiEraOutput>,
        dormancy: DormancyContext,
        script_registry: ScriptRegistryVisitor,
        calidus_floors: CalidusFloors,
    ) -> Self {
        Self {
            genesis,
            work,
            active_params,
            epoch,
            epoch_start,
            protocol,
            utxos,
            account_state: Default::default(),
            asset_mints: Default::default(),
            datum_state: Default::default(),
            drep_state: DRepStateVisitor::new(dormancy),
            epoch_state: Default::default(),
            metadata_labels: Default::default(),
            pool_state: PoolStateVisitor::new(calidus_floors),
            tx_logs: Default::default(),
            proposal_logs: Default::default(),
            stats: Default::default(),
            script_registry,
        }
    }

    /// The dormancy context after this block's deltas — a release inside
    /// the block zeroes the counter; registrations seen while the counter
    /// was non-zero extend the fan-out key set. `compute_delta` threads
    /// the context into the next block's builder.
    pub fn take_dormancy(&mut self) -> DormancyContext {
        self.drep_state.take_dormancy()
    }

    /// The script context after this block's deltas: the scripts it saw
    /// first.
    pub fn take_script_registry(&mut self) -> ScriptRegistryContext {
        self.script_registry.take_context()
    }

    /// Hand the first-mint witness to this block's mint visitor.
    pub fn with_mint_witness(mut self, witness: MintWitnessContext) -> Self {
        self.asset_mints = AssetMintVisitor::new(witness);
        self
    }

    /// The first-mint witness after this block's deltas: the assets it
    /// minted first.
    pub fn take_mint_witness(&mut self) -> MintWitnessContext {
        self.asset_mints.take_witness()
    }

    /// The calidus floors this block's registrations left unspent.
    pub fn take_calidus_floors(&mut self) -> CalidusFloors {
        self.pool_state.take_floors()
    }

    pub fn crawl(&mut self) -> Result<(), ChainError> {
        let block = self.work.decoded();
        let block = block.view();
        let mut deltas = WorkDeltas::default();

        self.account_state.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.asset_mints.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.datum_state.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.drep_state.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.epoch_state.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.metadata_labels.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.pool_state.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.tx_logs.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.proposal_logs.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.stats.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;
        self.script_registry.visit_root(
            &mut deltas,
            block,
            &self.genesis,
            self.active_params,
            self.epoch,
            self.epoch_start,
            self.protocol,
        )?;

        for (ledger_order, (order, tx)) in crate::pallas_extras::block_ledger_txs(block).enumerate()
        {
            let tx = &tx;
            self.account_state
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.asset_mints
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.datum_state
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.drep_state
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.epoch_state
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.metadata_labels
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.pool_state
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.tx_logs.visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.proposal_logs
                .visit_tx(&mut deltas, block, tx, self.utxos)?;
            self.stats.visit_tx(&mut deltas, block, tx, self.utxos)?;

            for input in tx.consumes() {
                let txoref = TxoRef::from(&input);

                let resolved = self.utxos.get(&txoref).ok_or_else(|| {
                    StateError::InvariantViolation(InvariantViolation::InputNotFound(txoref))
                })?;

                resolved.with_dependent(|_, resolved| {
                    self.account_state
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.asset_mints
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.datum_state
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.drep_state
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.epoch_state
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.metadata_labels
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.pool_state
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.tx_logs
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.proposal_logs
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    self.stats
                        .visit_input(&mut deltas, block, tx, &input, resolved)?;
                    Result::<_, ChainError>::Ok(())
                })?;
            }

            for (index, output) in tx.produces() {
                self.account_state.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.asset_mints.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.datum_state.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.drep_state.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.epoch_state.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.metadata_labels.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.pool_state.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.tx_logs.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.proposal_logs.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
                self.stats.visit_output(
                    &mut deltas,
                    block,
                    tx,
                    &ledger_order,
                    index as u32,
                    &output,
                )?;
            }

            // The Conway LEDGER rule runs CERTS, GOV, the withdrawal drain and
            // the PPUP/update registration only under `IsValid True`; a
            // phase-2-invalid tx moves collateral and nothing else. Two
            // carve-outs stay outside this guard: the input/output fan-outs,
            // where pallas already resolves `consumes()`/`produces()` to the
            // collateral pair, and `visit_tx`, which every visitor still sees
            // so fees and collateral can be priced.
            if tx.is_valid() {
                for mint in tx.mints() {
                    self.account_state
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.asset_mints
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.datum_state
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.drep_state
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.epoch_state
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.metadata_labels.visit_mint(
                        &mut deltas,
                        block,
                        tx,
                        &ledger_order,
                        &mint,
                    )?;
                    self.pool_state
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.tx_logs
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.proposal_logs
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                    self.stats
                        .visit_mint(&mut deltas, block, tx, &ledger_order, &mint)?;
                }

                // Ledger order (Dijkstra ENTITIES / SUBENTITIES): withdrawals
                // drain before certificates run, and direct deposits credit
                // after certificates so an account registered in this tx can
                // receive a deposit in the same tx.
                for (account, amount) in tx.withdrawals().collect::<Vec<_>>() {
                    self.account_state
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.asset_mints
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.datum_state
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.drep_state
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.epoch_state
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.metadata_labels.visit_withdrawal(
                        &mut deltas,
                        block,
                        tx,
                        account,
                        amount,
                    )?;
                    self.pool_state
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.tx_logs
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.proposal_logs
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                    self.stats
                        .visit_withdrawal(&mut deltas, block, tx, account, amount)?;
                }

                for cert in tx.certs() {
                    self.account_state
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.asset_mints
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.datum_state
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.drep_state
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.epoch_state
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.metadata_labels
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.pool_state
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.tx_logs
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.proposal_logs
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                    self.stats
                        .visit_cert(&mut deltas, block, tx, &order, &cert)?;
                }

                if let Some(direct_deposits) = tx.direct_deposits() {
                    for (account, amount) in direct_deposits {
                        let account = account.as_slice();
                        let amount = *amount;
                        self.account_state.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.asset_mints.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.datum_state.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.drep_state.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.epoch_state.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.metadata_labels.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.pool_state.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.tx_logs.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.proposal_logs.visit_direct_deposit(
                            &mut deltas,
                            block,
                            tx,
                            account,
                            amount,
                        )?;
                        self.stats
                            .visit_direct_deposit(&mut deltas, block, tx, account, amount)?;
                    }
                }

                if let Some(update) = tx.update() {
                    self.account_state
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.asset_mints
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.datum_state
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.drep_state
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.epoch_state
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.metadata_labels
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.pool_state
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.tx_logs
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.proposal_logs
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                    self.stats
                        .visit_update(&mut deltas, block, Some(tx), &update)?;
                }
            }

            for datum in tx.plutus_data() {
                self.account_state
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.asset_mints
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.datum_state
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.drep_state
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.epoch_state
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.metadata_labels
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.pool_state
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.tx_logs.visit_datums(&mut deltas, block, tx, datum)?;
                self.proposal_logs
                    .visit_datums(&mut deltas, block, tx, datum)?;
                self.stats.visit_datums(&mut deltas, block, tx, datum)?;
            }

            // Same LEDGER gate as above: GOV never registers a proposal
            // carried by a phase-2-invalid transaction.
            if tx.is_valid() {
                for (idx, proposal) in tx.gov_proposals().iter().enumerate() {
                    self.account_state
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.asset_mints
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.datum_state
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.drep_state
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.epoch_state
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.metadata_labels
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.pool_state
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.tx_logs
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.proposal_logs
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                    self.stats
                        .visit_proposal(&mut deltas, block, tx, proposal, idx)?;
                }
            }

            for redeemer in tx.redeemers() {
                self.account_state
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.asset_mints
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.datum_state
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.drep_state
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.epoch_state
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.metadata_labels
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.pool_state
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.tx_logs
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.proposal_logs
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
                self.stats
                    .visit_redeemers(&mut deltas, block, tx, &redeemer)?;
            }
        }

        if let Some(update) = block.update() {
            self.account_state
                .visit_update(&mut deltas, block, None, &update)?;
            self.asset_mints
                .visit_update(&mut deltas, block, None, &update)?;
            self.datum_state
                .visit_update(&mut deltas, block, None, &update)?;
            self.drep_state
                .visit_update(&mut deltas, block, None, &update)?;
            self.epoch_state
                .visit_update(&mut deltas, block, None, &update)?;
            self.metadata_labels
                .visit_update(&mut deltas, block, None, &update)?;
            self.pool_state
                .visit_update(&mut deltas, block, None, &update)?;
            self.tx_logs
                .visit_update(&mut deltas, block, None, &update)?;
            self.proposal_logs
                .visit_update(&mut deltas, block, None, &update)?;
            self.stats.visit_update(&mut deltas, block, None, &update)?;
        }

        self.account_state.flush(&mut deltas)?;
        self.asset_mints.flush(&mut deltas)?;
        self.datum_state.flush(&mut deltas)?;
        self.drep_state.flush(&mut deltas)?;
        self.epoch_state.flush(&mut deltas)?;
        self.metadata_labels.flush(&mut deltas)?;
        self.pool_state.flush(&mut deltas)?;
        self.tx_logs.flush(&mut deltas)?;
        self.proposal_logs.flush(&mut deltas)?;
        self.stats.flush(&mut deltas)?;

        self.work.deltas = deltas;

        Ok(())
    }
}

#[instrument(name = "roll", skip_all)]
pub(crate) fn compute_delta<D: Domain>(
    genesis: Arc<Genesis>,
    cache: &Cache,
    state: &D::State,
    archive: &D::Archive,
    batch: &mut WorkBatch,
) -> Result<(), ChainError> {
    let (epoch, _) = cache.eras.slot_epoch(batch.first_slot());

    let (protocol, _) = cache.eras.protocol_and_era_for_epoch(epoch);
    let epoch_start = cache.eras.epoch_start(epoch);

    debug!(
        from = batch.first_slot(),
        to = batch.last_slot(),
        epoch,
        "computing delta"
    );

    let ledger = crate::load_epoch::<D>(state)?;
    if ledger.rolling.next().is_some() {
        return Err(dolos_core::BrokenInvariant::InvalidEpochState.into());
    }
    let active_params = ledger.pparams.unwrap_live().clone();

    // Governance dormancy context for the DRep visitor: the dormant-epoch
    // counter and — only when it's non-zero, which is rare — the dreps key
    // set for the release fan-out. The context evolves across blocks of
    // the batch (a release zeroes the counter, registrations extend the
    // key set), so it's taken back after each crawl.
    let mut dormancy = DormancyContext {
        dormant_epochs: load_gov::<D>(state)?.num_dormant_epochs,
        drep_keys: Default::default(),
        batch_registrations: Default::default(),
    };

    if dormancy.dormant_epochs > 0 {
        let mut keys = Vec::new();

        // raw iteration: only the keys matter, skip the CBOR decode
        let all = RangeOf::<DRepKey>::all().into_raw();

        for record in state.iter_entities(DRepState::NS, all)? {
            let (key, _) = record?;
            keys.push(key.decode::<DRepKey>().map_err(StateError::from)?);
        }

        dormancy.drep_keys = Arc::new(keys);
    }

    // Script context: which of the scripts the batch carries an earlier block
    // carried, by the archive's entity index below the batch and the staged
    // rows of the unsealed epochs. Like dormancy it evolves across the blocks
    // of the batch, so it's taken back after each crawl.
    let carried: Vec<_> = batch
        .blocks
        .iter()
        .map(|block| block_script_sightings(block.decoded().view()))
        .collect();

    let unsealed = crate::periods::staged_epochs(
        &cache.eras,
        crate::utils::mutable_slots(&genesis),
        ledger.number,
        epoch,
    );

    let mut script_registry = ScriptRegistryContext::load(
        state,
        archive,
        &carried,
        batch.first_slot(),
        unsealed.clone(),
    )?;

    // First-mint witness: the same rule, for the assets the batch mints.
    let minted = batch
        .blocks
        .iter()
        .flat_map(|block| block_minted_assets(block.decoded().view()));

    let mut mint_witness =
        MintWitnessContext::load(state, archive, minted, batch.first_slot(), unsealed)?;

    // Calidus floors: the nonces of the pools the batch registers that only
    // the final-row log holds. Each registration spends its pool's floor, so
    // the floors are taken back after each crawl too.
    let registered: Vec<_> = batch
        .blocks
        .iter()
        .map(|block| block_pool_registrations(block.decoded().view()))
        .collect();

    let mut calidus_floors = CalidusFloors::load(state, archive, &registered, batch.first_slot())?;

    for (block, carried) in batch.blocks.iter_mut().zip(carried) {
        let mut builder = DeltaBuilder::new(
            genesis.clone(),
            *protocol,
            &active_params,
            epoch,
            epoch_start,
            block,
            &batch.utxos_decoded,
            std::mem::take(&mut dormancy),
            ScriptRegistryVisitor::new(std::mem::take(&mut script_registry), carried),
            std::mem::take(&mut calidus_floors),
        )
        .with_mint_witness(std::mem::take(&mut mint_witness));

        builder.crawl()?;

        dormancy = builder.take_dormancy();
        script_registry = builder.take_script_registry();
        mint_witness = builder.take_mint_witness();
        calidus_floors = builder.take_calidus_floors();

        // TODO: we treat the UTxO set differently due to tech-debt. We should migrate
        // this into the entity system. (#1042)
        let blockd = block.decoded();
        let blockd = blockd.view();
        let utxos = utxoset::compute_apply_delta(blockd, &batch.utxos_decoded)?;
        block.utxo_delta = Some(utxos);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dolos_core::EntityKey;
    use pallas::codec::utils::{NonEmptySet, NonZeroInt, Set};
    use pallas::crypto::hash::Hash;
    use pallas::ledger::primitives::conway::{
        Anchor, Certificate, GovAction, GovActionId, ProposalProcedure, TransactionBody, Vote,
        Voter, VotingProcedure,
    };
    use pallas::ledger::primitives::{StakeCredential, UnitInterval};

    use crate::model::{EpochStatsUpdateV2, PParamValue as Val, PoolKey};
    use crate::{CardanoDelta, OwnedMultiEraBlock};

    use super::*;

    const SLOT: u64 = 1_000;
    const EPOCH: Epoch = 42;
    const EPOCH_START: u64 = 900;

    /// A transaction body with no inputs and no outputs — `consumes()` and
    /// `produces()` are empty under either validity, so the crawl needs no
    /// resolved UTxOs — carrying one of every body element the LEDGER rule
    /// gates: a stake registration, a DRep registration, a pool registration,
    /// a withdrawal, a mint, a proposal and a vote.
    fn loaded_tx_body() -> TransactionBody<'static> {
        let mut mint = BTreeMap::new();
        let mut assets = BTreeMap::new();
        assets.insert(
            pallas::ledger::primitives::Bytes::from(vec![0xaa, 0xbb]),
            NonZeroInt::try_from(7i64).unwrap(),
        );
        mint.insert(Hash::<28>::from([0x33u8; 28]), assets);

        let mut withdrawals = BTreeMap::new();
        withdrawals.insert(
            pallas::codec::utils::Bytes::from(vec![0xe0; 29]),
            1_000_000u64,
        );

        let anchor = Anchor {
            url: "https://example.com".to_string(),
            content_hash: Hash::<32>::from([0x44u8; 32]),
        };

        let proposal = ProposalProcedure {
            deposit: 100_000_000,
            reward_account: pallas::codec::utils::Bytes::from(vec![0xe0; 29]),
            gov_action: GovAction::Information,
            anchor: anchor.clone(),
        };

        let mut votes = BTreeMap::new();
        votes.insert(
            GovActionId {
                transaction_id: Hash::<32>::from([0x55u8; 32]),
                action_index: 0,
            },
            VotingProcedure {
                vote: Vote::Yes,
                anchor: None,
            },
        );
        let mut voting_procedures = BTreeMap::new();
        voting_procedures.insert(Voter::DRepKey(Hash::<28>::from([0x66u8; 28])), votes);

        let certs = vec![
            Certificate::StakeRegistration(StakeCredential::AddrKeyhash(Hash::<28>::from(
                [0x11u8; 28],
            ))),
            Certificate::RegDRepCert(
                StakeCredential::AddrKeyhash(Hash::<28>::from([0x66u8; 28])),
                500_000_000,
                Some(anchor.clone()),
            ),
            // Operator differs from the block issuer, so a `pools` row for it
            // is unambiguously the certificate's doing and not `visit_root`'s.
            Certificate::PoolRegistration {
                operator: Hash::<28>::from([0x77u8; 28]),
                vrf_keyhash: Hash::<32>::from([0x88u8; 32]),
                pledge: 1,
                cost: 2,
                margin: UnitInterval {
                    numerator: 1,
                    denominator: 2,
                },
                reward_account: pallas::codec::utils::Bytes::from(vec![0xe0; 29]),
                pool_owners: Set::from(vec![]),
                relays: vec![],
                pool_metadata: None,
            },
        ];

        TransactionBody {
            inputs: Set::from(vec![]),
            outputs: vec![],
            fee: 170_000,
            ttl: None,
            certificates: Some(NonEmptySet::try_from(certs).unwrap()),
            withdrawals: Some(withdrawals),
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: Some(mint),
            script_data_hash: None,
            collateral: None,
            required_signers: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: Some(voting_procedures),
            proposal_procedures: Some(NonEmptySet::try_from(vec![proposal]).unwrap()),
            treasury_value: None,
            donation: None,
        }
    }

    fn test_pparams() -> PParamsSet {
        PParamsSet::default()
            .with(Val::ProtocolVersion((10, 0)))
            .with(Val::KeyDeposit(2_000_000))
            .with(Val::PoolDeposit(500_000_000))
            .with(Val::DrepDeposit(500_000_000))
            .with(Val::DrepInactivityPeriod(20))
            .with(Val::GovernanceActionValidityPeriod(6))
    }

    /// Crawl a one-transaction Conway block whose transaction is valid or
    /// phase-2-invalid, and hand back the deltas it produced. The transaction
    /// also has metadata with the label 674.
    fn crawl_single_tx_block(valid: bool) -> WorkDeltas {
        let aux = pallas::ledger::primitives::alonzo::AuxiliaryData::ShelleyMa(
            pallas::ledger::primitives::alonzo::ShelleyMaAuxiliaryData {
                transaction_metadata: BTreeMap::from([(
                    674,
                    pallas::ledger::primitives::alonzo::Metadatum::Text("hello".to_string()),
                )]),
                auxiliary_scripts: None,
            },
        );

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_tx(
            SLOT,
            loaded_tx_body(),
            Some(aux),
            valid,
        );

        let block = OwnedMultiEraBlock::decode(raw).unwrap();
        let mut work = WorkBlock::new(block);

        let genesis = Arc::new(crate::load_test_genesis("preview"));
        let pparams = test_pparams();
        let utxos = HashMap::new();

        let mut builder = DeltaBuilder::new(
            genesis,
            10,
            &pparams,
            EPOCH,
            EPOCH_START,
            &mut work,
            &utxos,
            DormancyContext::default(),
            ScriptRegistryVisitor::default(),
            CalidusFloors::default(),
        );

        builder.crawl().unwrap();

        work.deltas
    }

    fn keys_in(deltas: &WorkDeltas, ns: &str) -> Vec<EntityKey> {
        deltas
            .entities
            .keys()
            .filter(|key| key.ns() == ns)
            .map(|key| key.key().clone())
            .collect()
    }

    fn epoch_stats(deltas: &WorkDeltas) -> EpochStatsUpdateV2 {
        deltas
            .entities
            .iter()
            .filter(|(key, _)| key.ns() == "epochs")
            .flat_map(|(_, group)| group.iter())
            .find_map(|delta| match delta {
                CardanoDelta::EpochStatsUpdateV2(stats) => Some((**stats).clone()),
                _ => None,
            })
            .expect("epoch stats delta")
    }

    /// The operator hash of the fixture's `PoolRegistration` certificate,
    /// which `PoolRegistration::key` uses as the `pools` entity key.
    fn cert_pool_key() -> EntityKey {
        EntityKey::of(&PoolKey([0x77u8; 28].into()))
    }

    /// The block issuer's operator hash, which `PoolStateVisitor::visit_root`
    /// emits a `MintedBlocksInc` for on every block regardless of validity.
    fn block_issuer_key() -> EntityKey {
        let issuer =
            dolos_testing::blocks::make_conway_block_with_tx(SLOT, loaded_tx_body(), None, true);
        let block = OwnedMultiEraBlock::decode(issuer.1).unwrap();
        let key = block.view().header().issuer_vkey().unwrap().to_vec();
        let operator = pallas::crypto::hash::Hasher::<224>::hash(&key);
        EntityKey::of(&PoolKey(operator))
    }

    #[test]
    fn invalid_tx_contributes_no_entity_state() {
        let deltas = crawl_single_tx_block(false);

        for ns in [
            "accounts",
            "dreps",
            "proposals",
            "asset-mints",
            "first-mints",
            "metadata-labels",
        ] {
            assert!(
                keys_in(&deltas, ns).is_empty(),
                "phase-2-invalid tx wrote to the `{ns}` namespace"
            );
        }

        assert_eq!(
            keys_in(&deltas, "pools"),
            vec![block_issuer_key()],
            "the only pools row must be the block issuer's minted-blocks counter"
        );

        let stats = epoch_stats(&deltas);
        assert_eq!(stats.new_accounts, 0);
        assert_eq!(stats.removed_accounts, 0);
        assert_eq!(stats.drep_deposits, 0);
        assert_eq!(stats.drep_refunds, 0);
        assert_eq!(stats.proposal_deposits, 0);
        assert_eq!(stats.withdrawals, 0);

        // The transaction is still counted and its collateral still priced.
        assert_eq!(stats.tx_count, 1);
    }

    /// A body with nothing in it but a fee, which keeps tx hashes apart.
    fn bare_tx_body(fee: u64) -> TransactionBody<'static> {
        TransactionBody {
            inputs: Set::from(vec![]),
            outputs: vec![],
            fee,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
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

    #[test]
    fn missing_withdrawal_account_is_rejected_before_commits() {
        use dolos_core::{ArchiveStore as _, DomainError, KeyRange, SyncExt as _, WalStore as _};
        use dolos_testing::toy_domain::ToyDomain;

        let domain = ToyDomain::new(None, None);
        let credential = StakeCredential::AddrKeyhash([0xe0; 28].into());
        let key = crate::AccountKey::from(&credential);
        assert!(domain
            .state()
            .read_entity_typed::<crate::AccountState>(&key)
            .unwrap()
            .is_none());

        let snapshot = || {
            let entities = crate::model::build_schema()
                .keys()
                .map(|ns| {
                    let rows = domain
                        .state()
                        .iter_entities(ns, KeyRange::all())
                        .unwrap()
                        .map(Result::unwrap)
                        .collect::<BTreeMap<_, _>>();
                    (*ns, rows)
                })
                .collect::<BTreeMap<_, _>>();
            let logs = crate::model::build_log_schema()
                .keys()
                .map(|ns| {
                    let rows = domain
                        .archive()
                        .iter_logs(ns, KeyRange::all())
                        .unwrap()
                        .map(Result::unwrap)
                        .collect::<BTreeMap<_, _>>();
                    (*ns, rows)
                })
                .collect::<BTreeMap<_, _>>();
            (
                entities,
                domain.state().read_cursor().unwrap(),
                domain
                    .state()
                    .iter_utxos()
                    .unwrap()
                    .map(Result::unwrap)
                    .collect::<BTreeMap<_, _>>(),
                domain
                    .wal()
                    .iter_blocks(None, None)
                    .unwrap()
                    .collect::<Vec<_>>(),
                domain.archive().get_tip().unwrap(),
                logs,
            )
        };
        let before = snapshot();
        let mut transaction = bare_tx_body(0);
        transaction.withdrawals = Some(BTreeMap::from([(vec![0xe0; 29].into(), 1)]));
        let (_, block) = dolos_testing::blocks::make_conway_block_with_txs_at(
            1,
            0,
            None,
            vec![(transaction, true)],
            None,
        );

        let error = domain.roll_forward(block).unwrap_err();
        assert!(matches!(
            error,
            DomainError::ChainError(ChainError::StateError(StateError::InvariantViolation(
                InvariantViolation::EntityNotFound(ref missing)
            ))) if missing == &dolos_core::NsKey::of::<crate::AccountState>(&key)
        ));
        assert_eq!(snapshot(), before);
    }

    /// The ledger's cleanup compares a vote's position with its DRep's
    /// deregistration, so both carry the transaction's index in the block,
    /// phase-2-invalid transactions counted.
    #[test]
    fn votes_and_drep_certificates_carry_the_block_tx_index() {
        let drep = StakeCredential::AddrKeyhash(Hash::<28>::from([0x66u8; 28]));

        let unreg = TransactionBody {
            certificates: Some(
                NonEmptySet::try_from(vec![Certificate::UnRegDRepCert(drep.clone(), 500_000_000)])
                    .unwrap(),
            ),
            ..bare_tx_body(2)
        };

        let reg = TransactionBody {
            certificates: Some(
                NonEmptySet::try_from(vec![Certificate::RegDRepCert(drep, 500_000_000, None)])
                    .unwrap(),
            ),
            ..bare_tx_body(3)
        };

        let vote = TransactionBody {
            voting_procedures: loaded_tx_body().voting_procedures,
            ..bare_tx_body(4)
        };

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_txs(
            SLOT,
            vec![
                (bare_tx_body(1), false),
                (unreg, true),
                (reg, true),
                (vote, true),
            ],
            None,
        );

        let mut work = WorkBlock::new(OwnedMultiEraBlock::decode(raw).unwrap());
        let genesis = Arc::new(crate::load_test_genesis("preview"));
        let pparams = test_pparams();
        let utxos = HashMap::new();

        DeltaBuilder::new(
            genesis,
            10,
            &pparams,
            EPOCH,
            EPOCH_START,
            &mut work,
            &utxos,
            DormancyContext::default(),
            ScriptRegistryVisitor::default(),
            CalidusFloors::default(),
        )
        .crawl()
        .unwrap();

        let deltas: Vec<_> = work.deltas.entities.values().flatten().collect();

        let votes: Vec<_> = deltas
            .iter()
            .filter_map(|delta| match delta {
                CardanoDelta::VoteCast(vote) => Some((vote.slot, vote.order)),
                _ => None,
            })
            .collect();
        assert_eq!(votes, vec![(SLOT, 3)]);

        let unregistrations: Vec<_> = deltas
            .iter()
            .filter_map(|delta| match delta {
                CardanoDelta::DRepUnRegistration(cert) => Some((cert.slot, cert.txorder)),
                _ => None,
            })
            .collect();
        assert_eq!(unregistrations, vec![(SLOT, 1)]);

        let registrations: Vec<_> = deltas
            .iter()
            .filter_map(|delta| match delta {
                CardanoDelta::DRepRegistration(cert) => Some((cert.slot, cert.txorder)),
                _ => None,
            })
            .collect();
        assert_eq!(registrations, vec![(SLOT, 2)]);
    }

    #[test]
    fn valid_tx_contributes_entity_state() {
        let deltas = crawl_single_tx_block(true);

        for ns in [
            "accounts",
            "dreps",
            "proposals",
            "asset-mints",
            "first-mints",
            "pools",
            "metadata-labels",
        ] {
            assert!(
                !keys_in(&deltas, ns).is_empty(),
                "valid tx wrote nothing to the `{ns}` namespace — the fixture is wrong"
            );
        }

        // `visit_root` alone fills `pools` with the block issuer, so only the
        // certificate's own operator key proves the cert path ran.
        assert!(
            keys_in(&deltas, "pools").contains(&cert_pool_key()),
            "valid tx did not register the certificate's pool — the fixture is wrong"
        );

        let stats = epoch_stats(&deltas);
        assert!(stats.new_accounts > 0);
        assert!(stats.drep_deposits > 0);
        assert!(stats.proposal_deposits > 0);
        assert!(stats.withdrawals > 0);
        assert_eq!(stats.tx_count, 1);
    }

    #[test]
    fn withdrawals_precede_certificates_in_crawl() {
        use pallas::codec::utils::Bytes;

        let cred = StakeCredential::AddrKeyhash(Hash::<28>::from([0x33u8; 28]));
        let mut reward_account = vec![0xe0u8];
        reward_account.extend_from_slice(&[0x33u8; 28]);

        let body = TransactionBody {
            certificates: Some(
                NonEmptySet::try_from(vec![Certificate::UnReg(cred.clone(), 2_000_000)]).unwrap(),
            ),
            withdrawals: Some(BTreeMap::from([(Bytes::from(reward_account), 500_000)])),
            ..bare_tx_body(200_000)
        };

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_tx(SLOT, body, None, true);
        let mut work = WorkBlock::new(OwnedMultiEraBlock::decode(raw).unwrap());
        let genesis = Arc::new(crate::load_test_genesis("preview"));
        let pparams = test_pparams();
        let utxos = HashMap::new();

        DeltaBuilder::new(
            genesis,
            10,
            &pparams,
            EPOCH,
            EPOCH_START,
            &mut work,
            &utxos,
            DormancyContext::default(),
            ScriptRegistryVisitor::default(),
            CalidusFloors::default(),
        )
        .crawl()
        .unwrap();

        let key = dolos_core::NsKey::of::<crate::AccountState>(&crate::AccountKey::from(&cred));
        let account_deltas = work.deltas.entities.get(&key).expect("account deltas");
        assert!(
            matches!(
                account_deltas.as_slice(),
                [
                    CardanoDelta::WithdrawalInc(_),
                    CardanoDelta::StakeDeregistration(_)
                ]
            ),
            "expected withdrawal before certificate, got {account_deltas:?}"
        );
    }

    #[test]
    fn dijkstra_sub_tx_dispatches_certs_and_orders_withdrawal_before_direct_deposit() {
        use pallas::codec::minicbor;
        use pallas::codec::utils::{Bytes, MaybeIndefArray, Nullable};
        use pallas::ledger::primitives::dijkstra;

        let cred = StakeCredential::AddrKeyhash(Hash::<28>::from([0x44u8; 28]));
        let mut reward_account = vec![0xe0u8];
        reward_account.extend_from_slice(&[0x44u8; 28]);

        let empty_witness = || dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: None,
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: None,
        };

        let build_block = |success: bool| {
            let sub = dijkstra::SubTransaction {
                sub_transaction_body: KeepRaw::from(dijkstra::SubTransactionBody {
                    inputs: dijkstra::Set::from(vec![]),
                    outputs: MaybeIndefArray::Def(vec![]),
                    ttl: None,
                    certificates: Some(
                        dijkstra::NonEmptySet::try_from(vec![dijkstra::Certificate::Reg(
                            cred.clone(),
                            2_000_000,
                        )])
                        .unwrap(),
                    ),
                    withdrawals: Some(BTreeMap::from([(
                        Bytes::from(reward_account.clone()),
                        100_000,
                    )])),
                    auxiliary_data_hash: None,
                    validity_interval_start: None,
                    mint: None,
                    script_data_hash: None,
                    guards: None,
                    network_id: None,
                    reference_inputs: None,
                    voting_procedures: None,
                    proposal_procedures: None,
                    treasury_value: None,
                    donation: None,
                    required_top_level_guards: None,
                    direct_deposits: Some(BTreeMap::from([(
                        Bytes::from(reward_account.clone()),
                        250_000,
                    )])),
                    account_balance_intervals: None,
                }),
                transaction_witness_set: KeepRaw::from(empty_witness()),
                auxiliary_data: Nullable::Null,
            };

            let tx = dijkstra::BlockTransaction {
                transaction_body: KeepRaw::from(dijkstra::TransactionBody {
                    inputs: dijkstra::Set::from(vec![]),
                    outputs: MaybeIndefArray::Def(vec![]),
                    fee: 200_000,
                    ttl: None,
                    certificates: None,
                    withdrawals: None,
                    auxiliary_data_hash: None,
                    validity_interval_start: None,
                    mint: None,
                    script_data_hash: None,
                    collateral: None,
                    guards: None,
                    network_id: None,
                    collateral_return: None,
                    total_collateral: None,
                    reference_inputs: None,
                    voting_procedures: None,
                    proposal_procedures: None,
                    treasury_value: None,
                    donation: None,
                    sub_transactions: Some(dijkstra::NonEmptySet::try_from(vec![sub]).unwrap()),
                    required_top_level_guards: None,
                    direct_deposits: None,
                    account_balance_intervals: None,
                    starting_account_balance_intervals: None,
                }),
                transaction_witness_set: KeepRaw::from(empty_witness()),
                auxiliary_data: Nullable::Null,
                success,
            };

            let raw_tx = minicbor::to_vec(&tx).unwrap();
            dolos_testing::blocks::make_dijkstra_block_with_raw_txs(
                SLOT,
                1,
                None,
                &[&raw_tx],
                false,
                None,
            )
            .1
        };

        let genesis = Arc::new(crate::load_test_genesis("preview"));
        let pparams = test_pparams();
        let utxos = HashMap::new();
        let key = dolos_core::NsKey::of::<crate::AccountState>(&crate::AccountKey::from(&cred));

        let mut valid_work = WorkBlock::new(OwnedMultiEraBlock::decode(build_block(true)).unwrap());
        let mut valid_builder = DeltaBuilder::new(
            genesis.clone(),
            12,
            &pparams,
            EPOCH,
            EPOCH_START,
            &mut valid_work,
            &utxos,
            DormancyContext::default(),
            ScriptRegistryVisitor::default(),
            CalidusFloors::default(),
        );
        valid_builder.crawl().unwrap();
        assert_eq!(valid_builder.drep_state.cert_index_for_test(), 1);
        let account_deltas = valid_work
            .deltas
            .entities
            .get(&key)
            .expect("account deltas");
        assert!(
            matches!(
                account_deltas.as_slice(),
                [
                    CardanoDelta::WithdrawalInc(w),
                    CardanoDelta::StakeRegistration(_),
                    CardanoDelta::DirectDeposit(d),
                ] if w.amount == 100_000 && d.amount == 250_000
            ),
            "expected withdrawal, registration, then direct deposit, got {account_deltas:?}"
        );

        let mut invalid_work =
            WorkBlock::new(OwnedMultiEraBlock::decode(build_block(false)).unwrap());
        let mut invalid_builder = DeltaBuilder::new(
            genesis,
            12,
            &pparams,
            EPOCH,
            EPOCH_START,
            &mut invalid_work,
            &utxos,
            DormancyContext::default(),
            ScriptRegistryVisitor::default(),
            CalidusFloors::default(),
        );
        invalid_builder.crawl().unwrap();
        assert_eq!(invalid_builder.drep_state.cert_index_for_test(), 0);
        assert!(
            !invalid_work.deltas.entities.contains_key(&key),
            "invalid parent's sub-tx must not emit account deltas"
        );
    }
}
