//! Ewrap work unit — the close half of the epoch boundary.
//!
//! Sharded: `total_shards()` reports the boundary's shard count and the
//! executor invokes `load` / `commit_state` once per shard. Each shard
//! covers a first-byte prefix range of the account key space, range-loads
//! pending rewards, iterates accounts in range, applies rewards + drops
//! visitors, and emits `EWrapProgress` to populate the reward
//! accumulators on `EpochState.end` (the slot is opened by
//! `EpochTransition` during the previous epoch's Estart finalize).
//!
//! After the per-shard loop, `finalize()` runs the global "Ewrap" pass:
//! pool / drep / proposal classification, MIR processing, deposit refunds,
//! enactment, then assembles the final `EndStats` and emits a single
//! `EpochWrapUp` delta that closes the boundary.

use std::{num::NonZeroU32, sync::Arc};

use dolos_core::{BlockSlot, Domain, DomainError, Genesis, WorkUnit};
use tracing::{debug, info};

use crate::{ewrap::BoundaryWork, load_epoch, CardanoLogic};

use crate::shard::boundary_shards;

pub struct EwrapWorkUnit {
    slot: BlockSlot,
    genesis: Arc<Genesis>,

    /// Number of shards this boundary's pipeline runs.
    ///
    /// Populated in `initialize()` from `EpochState.ewrap_progress.total`
    /// when a boundary is in flight (so a value change across versions
    /// can't disrupt the in-progress pipeline) or from
    /// `crate::shard::ACCOUNT_SHARDS` for a fresh boundary.
    total_shards: NonZeroU32,

    /// First shard to run on this invocation. Populated in `initialize()`
    /// from `EpochState.ewrap_progress.committed` so a restart after a
    /// mid-boundary crash skips already-committed shards (the per-shard
    /// account-mutation deltas are non-idempotent on replay).
    ///
    /// When every shard committed in a prior run
    /// (`ewrap_progress.committed == total`), this lands at `total_shards`
    /// so the runtime's shard loop runs zero iterations; `finalize()` still
    /// runs unless it committed too — see `is_complete()`.
    start_shard: u32,

    /// Whether finalize committed in a prior run, read from
    /// `EpochState.ewrap_finalized` in `initialize()`.
    finalized: bool,

    /// During the per-shard loop, holds the in-flight shard's
    /// `BoundaryWork` (build-and-discard between shards). After
    /// `finalize()`, holds the global Ewrap pass's `BoundaryWork` so
    /// post-finalize introspection (e.g. tests) can read it.
    boundary: Option<BoundaryWork>,
}

impl EwrapWorkUnit {
    pub fn new(slot: BlockSlot, genesis: Arc<Genesis>) -> Self {
        Self {
            slot,
            genesis,
            total_shards: NonZeroU32::MIN,
            start_shard: 0,
            finalized: false,
            boundary: None,
        }
    }

    pub fn boundary(&self) -> Option<&BoundaryWork> {
        self.boundary.as_ref()
    }

    /// True when EWRAP for this boundary closed in a prior run: the
    /// persisted `ewrap_progress` shows `committed == total` and
    /// `ewrap_finalized` is set, so every shard and finalize committed. The
    /// boundary is being re-triggered because the cursor only advances
    /// at ESTART finalize (`estart::commit::commit_finalize`), so a
    /// crash between EWRAP and ESTART finalize leaves the cursor behind
    /// the boundary block and the next live block re-emits both work
    /// units. Both `initialize()` (to log) and `finalize()` (to skip
    /// re-emitting `EpochWrapUpV3` over already-committed state) consult
    /// this predicate; the work buffer then flips to ESTART, which resumes
    /// from `estart_progress.committed` via the existing per-shard path.
    ///
    /// The shards alone are not enough: a crash after the last shard's
    /// commit and before finalize's leaves `committed == total` with
    /// nothing of finalize committed, and the restart runs finalize.
    ///
    /// Precondition: `initialize()` has been called. None of the fields
    /// change after it returns.
    fn is_complete(&self) -> bool {
        self.start_shard >= self.total_shards.get() && self.finalized
    }
}

impl<D> WorkUnit<D> for EwrapWorkUnit
where
    D: Domain<Chain = CardanoLogic>,
{
    fn name(&self) -> &'static str {
        "ewrap"
    }

    fn total_shards(&self) -> NonZeroU32 {
        self.total_shards
    }

    fn start_shard(&self) -> u32 {
        self.start_shard
    }

    fn initialize(&mut self, domain: &D) -> Result<(), DomainError> {
        // Resolve the effective shard count + resume cursor for this
        // boundary. While a boundary is in flight, the persisted
        // `ewrap_progress` is authoritative — `total` guards against a
        // config change mid-boundary, and `committed` lets a restart
        // skip shards whose state already landed (the per-shard account
        // deltas are non-idempotent on replay).
        //
        // Errors propagate: state-read failure must not silently fall
        // back to a fresh boundary's defaults.
        let epoch = load_epoch::<D>(domain.state())?;

        // Validate any protocol transition already scheduled or about to be
        // enacted by ratification before EWRAP commits any shard or archive
        // change.
        BoundaryWork::validate_protocol_transition::<D>(domain.state(), self.genesis.clone())?;

        let progress = epoch.ewrap_progress.as_ref();
        self.total_shards = boundary_shards("ewrap", progress.map(|p| p.total))?;
        self.start_shard = progress.map(|p| p.committed).unwrap_or(0);
        self.finalized = epoch.ewrap_finalized;

        // When `is_complete()` holds, a prior run closed EWRAP but didn't
        // reach ESTART finalize (per `EpochWrapUpV3` semantics — both
        // fields stay set after EWRAP finalize and are cleared only by
        // `EpochTransitionV3`). The runtime's shard loop will run zero
        // iterations and `finalize()` will short-circuit on the same
        // predicate.
        if self.is_complete() {
            tracing::info!(
                slot = self.slot,
                committed = self.start_shard,
                total = self.total_shards.get(),
                "ewrap already completed in prior run; short-circuiting on replay"
            );
            return Ok(());
        }

        if self.start_shard >= self.total_shards.get() {
            tracing::info!(
                slot = self.slot,
                total = self.total_shards.get(),
                "ewrap shards completed in prior run; resuming at finalize"
            );
            return Ok(());
        }

        debug!(
            slot = self.slot,
            total = self.total_shards.get(),
            start = self.start_shard,
            "ewrap initialize"
        );
        Ok(())
    }

    fn load(&mut self, domain: &D, shard_index: u32) -> Result<(), DomainError> {
        let ranges = crate::AccountKey::shard_ranges(shard_index, self.total_shards.get());

        debug!(
            slot = self.slot,
            shard = shard_index,
            total = self.total_shards.get(),
            "loading ewrap context"
        );

        let boundary = BoundaryWork::load_shard::<D>(
            domain.state(),
            self.genesis.clone(),
            shard_index,
            self.total_shards.get(),
            ranges,
        )?;

        info!(
            epoch = boundary.ending_state().number,
            shard = shard_index,
            "ewrap"
        );

        self.boundary = Some(boundary);

        debug!("ewrap shard context loaded");
        Ok(())
    }

    fn compute(&mut self, _shard_index: u32) -> Result<(), DomainError> {
        debug!("ewrap compute (deltas computed during load)");
        Ok(())
    }

    fn commit_state(&mut self, domain: &D, shard_index: u32) -> Result<(), DomainError> {
        let ranges = crate::AccountKey::shard_ranges(shard_index, self.total_shards.get());

        let boundary = self
            .boundary
            .as_mut()
            .ok_or_else(|| DomainError::Internal("ewrap boundary not loaded".into()))?;

        boundary.commit_shard::<D>(domain.state(), domain.archive(), ranges)?;
        Ok(())
    }

    fn commit_archive(&mut self, _domain: &D, _shard_index: u32) -> Result<(), DomainError> {
        Ok(())
    }

    fn finalize(&mut self, domain: &D) -> Result<(), DomainError> {
        if self.is_complete() {
            debug!(
                slot = self.slot,
                "ewrap finalize skipped (boundary already closed in prior run)"
            );
            return Ok(());
        }

        debug!(slot = self.slot, "loading ewrap context");

        let mut boundary = BoundaryWork::load_finalize::<D>(domain.state(), self.genesis.clone())?;

        info!(epoch = boundary.ending_state().number, "ewrap");

        boundary.commit_finalize::<D>(domain.state(), domain.archive())?;

        // Replace the per-shard boundary state with the finalize-phase
        // BoundaryWork so post-finalize introspection (e.g. tests reading
        // `ending_state()`) sees the global pass's data, not the last
        // shard's leftover slice.
        self.boundary = Some(boundary);

        debug!("ewrap finalize complete");
        Ok(())
    }
}
