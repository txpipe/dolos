//! Live block synchronization with full lifecycle.
//!
//! This module provides functionality for processing blocks received from
//! the network during live synchronization. Unlike bulk import, sync uses
//! the full work unit lifecycle:
//!
//! - WAL commits for crash recovery and rollback support
//! - Tip notifications for live subscribers
//!
//! Use this for processing blocks from network peers during live operation.

use std::sync::Arc;
use tracing::{debug, info, instrument, warn};

use crate::{
    telemetry::{storage::time_commit, sync as metrics},
    wal::ChainOrdered,
    ArchiveStore as _, ArchiveWriter as _, BlockSlot, ChainLogic, ChainPoint, Domain, DomainError,
    EntityMap, MempoolStore, RawBlock, StateStore, StateWriter as _, TipEvent, WalStore, WorkUnit,
};

const MEMPOOL_DROP_THRESHOLD: u32 = 2;

/// Extension trait for live block synchronization.
///
/// This trait extends any `Domain` implementation with methods for
/// processing blocks received from the network during live sync.
pub trait SyncExt: Domain {
    /// Process a single block during live synchronization.
    ///
    /// This function handles a single block received during live sync,
    /// executing any resulting work units with the full lifecycle including
    /// WAL commits and tip notifications.
    ///
    /// # Arguments
    ///
    /// * `block` - The raw block to process
    ///
    /// # Returns
    ///
    /// The slot of the processed block.
    fn roll_forward(&self, block: RawBlock) -> Result<BlockSlot, DomainError>;

    /// Process several live blocks as bounded work units.
    ///
    /// Unlike repeated [`Self::roll_forward`] calls, this keeps ordinary
    /// blocks in the chain logic's open batch until the input is exhausted or
    /// a chain boundary requires pending work to drain. Every resulting work
    /// unit still runs the complete WAL/state/archive/notification lifecycle.
    /// Empty input performs no work and returns `None`.
    fn roll_forward_batch(&self, blocks: Vec<RawBlock>) -> Result<Option<BlockSlot>, DomainError>;

    /// Roll back the chain to a previous point.
    ///
    /// Iterates WAL entries after the target point in reverse chain order,
    /// undoing each block's effects on state, UTxOs (tags included), and the
    /// archive's index entries; the archive's blocks and logs are then cut
    /// with `truncate_front`, and the WAL drops the entries undone.
    ///
    /// Returns the number of blocks undone, which is zero when `to` is
    /// already the tip, as it is at the start of every upstream session.
    fn rollback(&self, to: &ChainPoint) -> Result<usize, DomainError>;
}

impl<D: Domain> SyncExt for D {
    #[instrument(skip_all)]
    fn roll_forward(&self, block: RawBlock) -> Result<BlockSlot, DomainError> {
        let mut chain = self.write_chain();

        // Drain first in case there's previous work that needs to be applied (eg:
        // initialization)
        drain_pending_work::<D>(&mut *chain, self)?;

        let last = chain.receive_block(block)?;

        drain_pending_work::<D>(&mut *chain, self)?;

        Ok(last)
    }

    #[instrument(skip_all, fields(blocks = blocks.len()))]
    fn roll_forward_batch(&self, blocks: Vec<RawBlock>) -> Result<Option<BlockSlot>, DomainError> {
        if blocks.is_empty() {
            return Ok(None);
        }

        let mut chain = self.write_chain();
        drain_pending_work::<D>(&mut *chain, self)?;

        let mut last = None;
        for block in blocks {
            if !chain.can_receive_block() {
                drain_pending_work::<D>(&mut *chain, self)?;
            }
            match chain.receive_block(block) {
                Ok(slot) => last = Some(slot),
                Err(error) => {
                    // Do not strand successfully received predecessors in the
                    // chain buffer when a later body is invalid.
                    drain_pending_work::<D>(&mut *chain, self)?;
                    return Err(error.into());
                }
            }
        }

        drain_pending_work::<D>(&mut *chain, self)?;
        Ok(last)
    }

    #[instrument(skip_all, fields(rollback_to = %to))]
    fn rollback(&self, to: &ChainPoint) -> Result<usize, DomainError> {
        // Keys sort the entries of one slot by hash, so a block the chain
        // puts after `to` at its slot can sort below it: read from the slot's
        // first key.
        let logs = self
            .wal()
            .iter_logs(Some(ChainPoint::Slot(to.slot())), None)?;

        let writer = self.state().start_writer()?;
        let archive_writer = self.archive().start_writer()?;

        // Entities accumulate across all undone entries so consecutive blocks
        // touching the same entity unwind from the in-memory value instead of
        // re-reading the not-yet-committed store.
        let mut entities: EntityMap<Self::Entity> = EntityMap::default();

        let mut undone = Vec::new();

        for (point, log) in ChainOrdered::backward(logs.rev()) {
            if point == *to {
                // Final cursor update
                writer.set_cursor(point.clone())?;
                break;
            }

            undone.push(point.clone());

            crate::state::undo_delta_chunk::<Self>(&mut entities, self.state(), &log.delta)?;

            let block = Arc::new(log.block);

            let undo_data = D::Chain::compute_undo(&block, &log.inputs, point.clone())?;

            writer.apply_utxoset(&undo_data.utxo_delta)?;
            writer.undo_utxo_tags(&undo_data.utxo_index_delta)?;

            // The block's index entries go with the block: `truncate_front`
            // below takes the block bodies and the logs, this takes the tags
            // and the exact lookups that pointed at them.
            archive_writer.undo_index(&undo_data.archive_index_deltas)?;

            // TODO: we should differ notifications until we commit the writers
            self.notify_tip(TipEvent::Undo(point.clone(), block));

            // Move rolled-back transactions back to pending in mempool
            if let Err(e) = self.mempool().confirm(
                &point,
                &[],
                &undo_data.tx_hashes,
                self.mempool_config().retain_confirmed_blocks,
                MEMPOOL_DROP_THRESHOLD,
            ) {
                warn!(?e, %point, "mempool rollback confirm failed");
            }

            info!(%point, "block undone");
        }

        D::Chain::settle_undo(self.state(), &mut entities)?;

        // Persist the undone entities (`Some` upserts, `None` deletes).
        crate::state::save_entities::<Self>(&writer, &entities)?;

        writer.commit()?;
        archive_writer.commit()?;

        D::Chain::rolling_back(self, to);

        self.archive().truncate_front(to)?;

        // Exactly what was undone: a cut after `to`'s key could keep a block
        // undone at its slot, or drop one the chain puts before it.
        self.wal().remove_points(&undone)?;

        if !undone.is_empty() {
            metrics::record_rollback(undone.len());
        }

        Ok(undone.len())
    }
}

/// Drain all pending work from the chain logic using sync lifecycle.
pub(crate) fn drain_pending_work<D: Domain>(
    chain: &mut D::Chain,
    domain: &D,
) -> Result<(), DomainError> {
    while let Some(mut work) = <D::Chain as ChainLogic>::pop_work::<D>(chain, domain) {
        execute_work_unit(domain, &mut work)?;
    }

    Ok(())
}

/// Execute a work unit through the full sync lifecycle.
///
/// Sync lifecycle includes all phases:
/// 1. `initialize()` - Shard-agnostic setup
/// 2. For each shard `0..total_shards()`: a. `load()` - Load required data from
///    storage b. `compute()` - Execute computation over loaded data c.
///    `commit_wal()` - Persist to write-ahead log d. `commit_state()` - Apply
///    changes to state store e. `commit_archive()` - Apply changes to archive
///    store
/// 3. `finalize()` - Shard-agnostic teardown
/// 4. `notify_tip()` - Notify tip subscribers
///
/// Its duration is recorded under the unit's name, whether it succeeds or
/// not.
///
/// This function is public primarily for testing scenarios where direct
/// work unit execution is needed (e.g., manual genesis initialization).
#[instrument(skip_all, name = "work_unit", fields(name = %work.name()))]
pub fn execute_work_unit<D: Domain>(domain: &D, work: &mut D::WorkUnit) -> Result<(), DomainError> {
    metrics::time_work_unit(work.name(), || {
        debug!("executing work unit");

        run_lifecycle(domain, work, true)?;

        update_mempool(domain, work);

        // Notify tip events to subscribers
        for event in work.tip_events() {
            domain.notify_tip(event);
        }

        debug!("work unit completed");
        Ok(())
    })
}

/// Run the work-unit phase lifecycle: initialize, the per-shard loop, then
/// finalize. Shared between sync and import; `include_wal` toggles the WAL
/// commit (disabled in import mode).
pub(crate) fn run_lifecycle<D: Domain>(
    domain: &D,
    work: &mut D::WorkUnit,
    include_wal: bool,
) -> Result<(), DomainError> {
    debug!(phase = "initialize", "running phase");
    work.initialize(domain)?;

    let total_shards = work.total_shards().get();
    let start_shard = work.start_shard();
    debug_assert!(
        start_shard <= total_shards,
        "WorkUnit::start_shard ({}) exceeds total_shards ({})",
        start_shard,
        total_shards,
    );
    for shard in start_shard..total_shards {
        let _span = tracing::info_span!(
            "shard",
            index = shard,
            total = total_shards,
            resumed = start_shard > 0,
        )
        .entered();
        debug!(phase = "load", "running phase");
        work.load(domain, shard)?;
        debug!(phase = "compute", "running phase");
        work.compute(shard)?;
        if include_wal {
            debug!(phase = "commit_wal", "running phase");
            time_commit("wal", || work.commit_wal(domain, shard))?;
        }
        debug!(phase = "commit_state", "running phase");
        time_commit("state", || work.commit_state(domain, shard))?;
        debug!(phase = "commit_archive", "running phase");
        time_commit("archive", || work.commit_archive(domain, shard))?;
    }

    debug!(phase = "finalize", "running phase");
    work.finalize(domain)?;

    Ok(())
}

fn update_mempool<D: Domain>(domain: &D, work: &D::WorkUnit) {
    for update in work.mempool_updates() {
        if let Err(e) = domain.mempool().confirm(
            &update.point,
            &update.seen_txs,
            &[],
            domain.mempool_config().retain_confirmed_blocks,
            MEMPOOL_DROP_THRESHOLD,
        ) {
            warn!(?e, point = %update.point, "mempool confirm failed");
        }
    }
}

#[cfg(test)]
mod tests {
    // Tests will be added once we have the full integration in place
}
