use std::{collections::BTreeMap, sync::Arc};

use dolos_core::{cbor, BlockSlot, Genesis, NsKey};
use pallas::{
    codec::minicbor::{self, Decode, Encode},
    crypto::{
        hash::{Hash, Hasher},
        nonce::{generate_epoch_nonce, generate_rolling_nonce},
    },
    ledger::primitives::Epoch,
};
use serde::{Deserialize, Serialize};

use super::{
    epoch_value::{ShallowEpochValue, TransitionDefault},
    eras::EraTransition,
    pools::{PoolHash, PoolTally},
    pparams::PParamsSet,
    SingletonEntity,
};
use crate::pots::{EpochIncentives, Pots};

pub type Lovelace = u64;

#[derive(Debug, Encode, Decode, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Nonces {
    #[n(0)]
    pub active: Hash<32>,

    #[n(1)]
    pub evolving: Hash<32>,

    #[n(2)]
    pub candidate: Hash<32>,

    #[n(3)]
    pub tail: Option<Hash<32>>,
}

impl Nonces {
    pub fn bootstrap(shelley_hash: Hash<32>) -> Self {
        Self {
            active: shelley_hash,
            evolving: shelley_hash,
            candidate: shelley_hash,
            tail: None,
        }
    }

    pub fn roll(
        &self,
        update_candidate: bool,
        nonce_vrf_output: &[u8],
        tail: Option<Hash<32>>,
    ) -> Nonces {
        let evolving = generate_rolling_nonce(self.evolving, nonce_vrf_output);

        Self {
            active: self.active,
            evolving,
            candidate: if update_candidate {
                evolving
            } else {
                self.candidate
            },
            tail,
        }
    }

    /// Compute active nonce for next epoch. Without a previous tail the
    /// ledger's neutral nonce leaves the candidate, still mixed with any
    /// extra entropy.
    pub fn sweep(&self, previous_tail: Option<Hash<32>>, extra_entropy: Option<&[u8]>) -> Self {
        Self {
            active: match (previous_tail, extra_entropy) {
                (Some(tail), _) => generate_epoch_nonce(self.candidate, tail, extra_entropy),
                (None, Some(entropy)) => {
                    let mut hasher = Hasher::<256>::new();
                    hasher.input(self.candidate.as_ref());
                    hasher.input(entropy);
                    hasher.finalize()
                }
                (None, None) => self.candidate,
            },
            candidate: self.evolving,
            evolving: self.evolving,
            tail: self.tail,
        }
    }
}

/// Epoch data that is gathered as part of the block rolling process
#[derive(Debug, Encode, Decode, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct RollingStats {
    #[n(0)]
    pub produced_utxos: Lovelace,

    #[n(1)]
    pub consumed_utxos: Lovelace,

    #[n(2)]
    pub gathered_fees: Lovelace,

    #[n(3)]
    pub new_accounts: u64,

    #[n(4)]
    pub removed_accounts: u64,

    #[n(5)]
    pub withdrawals: Lovelace,

    #[n(6)]
    pub blocks_minted: u32,

    #[n(7)]
    pub drep_deposits: Lovelace,

    #[n(8)]
    pub proposal_deposits: Lovelace,

    #[n(9)]
    pub drep_refunds: Lovelace,

    #[n(10)]
    #[cbor(default)]
    pub treasury_donations: Lovelace,

    /// Blocks minted in non-overlay slots (includes pools + genesis delegates).
    #[n(11)]
    #[cbor(default)]
    pub non_overlay_blocks_minted: u32,

    /// Number of transactions across all blocks minted this epoch.
    #[n(12)]
    #[cbor(default)]
    pub tx_count: u64,

    /// Gross sum of all lovelace in transaction outputs this epoch (matches
    /// db-sync's `epoch.out_sum`). The type is [`cbor::U128`] because the sum
    /// for one epoch can be more than u64 allows, although the outputs of one
    /// transaction always fit in u64.
    #[n(13)]
    #[cbor(default)]
    pub output: cbor::U128,

    /// Slot of the first block minted this epoch (0 if the epoch has no block).
    /// The reader converts this slot to a wall-clock time with `ChainSummary`.
    #[n(14)]
    #[cbor(default)]
    pub first_block_slot: u64,

    /// Slot of the last block minted this epoch (0 if the epoch has no block).
    /// The reader converts this slot to a wall-clock time with `ChainSummary`.
    #[n(15)]
    #[cbor(default)]
    pub last_block_slot: u64,

    /// Total lovelace deposited directly into reward accounts this epoch
    /// (Dijkstra+).
    #[n(16)]
    #[cbor(default)]
    pub direct_deposits: Lovelace,
}

impl TransitionDefault for RollingStats {
    fn next_value(_: Option<&Self>) -> Option<Self> {
        Some(Self::default())
    }
}

/// Stats that are gathered at the end of the epoch
#[derive(Debug, Encode, Decode, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndStats {
    #[n(0)]
    pub pool_deposit_count: u64,

    #[n(1)]
    pub pool_refund_count: u64,

    #[n(2)]
    pub pool_invalid_refund_count: u64,

    #[n(3)]
    pub epoch_incentives: EpochIncentives,

    #[n(4)]
    pub effective_rewards: u64,

    /// Unspendable rewards that go to treasury.
    #[n(5)]
    pub unspendable_to_treasury: u64,

    /// Unspendable rewards that return to reserves.
    #[n(8)]
    #[cbor(default)]
    pub unspendable_to_reserves: u64,

    /// Effective MIR sourced from treasury (only to registered accounts).
    #[n(9)]
    #[cbor(default)]
    pub treasury_mirs: Lovelace,

    /// Effective MIR sourced from reserves (only to registered accounts).
    #[n(10)]
    #[cbor(default)]
    pub reserve_mirs: Lovelace,

    /// Treasury withdrawals enacted by governance at the boundary and
    /// delivered to registered accounts (moved treasury → rewards).
    #[n(11)]
    #[cbor(default)]
    pub treasury_withdrawals: Lovelace,

    #[n(6)]
    pub proposal_invalid_refunds: Lovelace,

    #[n(7)]
    pub proposal_refunds: Lovelace,
}

/// Snapshot of a sharded phase's progress + total within a single epoch
/// boundary. Persisted on `EpochState` (one field per phase, e.g.
/// `ewrap_progress` and `estart_progress`) so a config change
/// mid-boundary (or across a crash and restart) can't break the in-flight
/// work — the stored `total` is authoritative until the boundary completes.
#[derive(Debug, Clone, Encode, Decode, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardProgress {
    /// Number of shards that have committed; shards `0..committed` are done
    /// and `committed` is the next to run.
    #[n(0)]
    pub committed: u32,
    /// Total shard count for this boundary, captured at the first shard's
    /// commit (snapshots the value of `crate::shard::ACCOUNT_SHARDS`
    /// effective at that moment).
    #[n(1)]
    pub total: u32,
}

/// One epoch's ledger-wide state.
///
/// `ewrap_progress`, `estart_progress`, `rupd_progress`, `estart_tally` and
/// `ewrap_finalized` are the sync cursors: crash-recovery state a boundary
/// pass keeps while it runs ([`Self::set_sync_cursors`]). They are clear at an
/// epoch-boundary cut, and the `epochs` log row is written without them.
#[derive(Debug, Encode, Decode, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct EpochState {
    #[n(0)]
    pub number: Epoch,

    #[n(1)]
    pub initial_pots: Pots,

    /// Read at `next`, `live` and `mark` only, so shallow, like `pparams`.
    #[n(2)]
    pub rolling: ShallowEpochValue<RollingStats>,

    #[n(3)]
    pub pparams: ShallowEpochValue<PParamsSet>,

    #[n(4)]
    pub largest_stable_slot: BlockSlot,

    #[n(5)]
    pub previous_nonce_tail: Option<Hash<32>>,

    #[n(6)]
    pub nonces: Option<Nonces>,

    #[n(7)]
    pub end: Option<EndStats>,

    /// Epoch incentives computed during RUPD, used for pot calculations at
    /// epoch boundary.
    #[n(8)]
    #[cbor(default)]
    pub incentives: Option<EpochIncentives>,

    /// Cursor + total snapshot for the Ewrap pipeline within this epoch
    /// boundary. `None` means no Ewrap has run yet (the natural starting
    /// state, set by `EpochTransition` during ESTART). `Some(p)` means
    /// shards `0..p.committed` have committed; `p.total` is the boundary's
    /// shard count, captured at the first shard's commit. Each
    /// `EWrapProgress` (Ewrap) advances `committed`; `EpochTransitionV3`
    /// (ESTART finalize) clears the field back to `None`. The persisted
    /// `total` guards against a config change mid-boundary breaking the
    /// in-flight pipeline.
    #[n(9)]
    #[cbor(default)]
    pub ewrap_progress: Option<ShardProgress>,

    /// Cursor + total snapshot for the EStart-shard pipeline within this
    /// epoch boundary. Mirrors `ewrap_progress` for the EStart side: each
    /// `EStartProgress` advances `committed`; the finalize-phase
    /// `EpochTransition` clears the field back to `None` for the new epoch.
    /// The two fields are never both populated — Ewrap clears
    /// `ewrap_progress` before any EStart-shard runs.
    #[n(10)]
    #[cbor(default)]
    pub estart_progress: Option<ShardProgress>,

    /// Cursor + total snapshot for the RUPD-shard pipeline within this
    /// epoch. Mirrors `ewrap_progress` / `estart_progress` for the
    /// reward-update phase: each `RupdProgress` advances `committed`;
    /// `RupdWorkUnit::finalize` clears the field back to `None` after
    /// writing the global `incentives` for this epoch. The persisted
    /// `total` guards against a config change mid-RUPD breaking the
    /// in-flight pipeline.
    #[n(11)]
    #[cbor(default)]
    pub rupd_progress: Option<ShardProgress>,

    /// The active stake of this epoch: the stake distribution frozen when
    /// epoch `number - 2` closed, summed when this epoch opens. `None` until
    /// a frozen distribution exists.
    #[n(12)]
    #[cbor(default)]
    pub active_stake: Option<u64>,

    /// The per-pool tally of the ESTART shards committed so far in this
    /// boundary. Each `EStartProgress` adds its shard's part; ESTART finalize
    /// freezes it onto the pools and `EpochTransition` clears it.
    #[n(13)]
    #[cbor(default)]
    pub estart_tally: Option<BTreeMap<PoolHash, PoolTally>>,

    /// Whether Ewrap's finalize pass has committed in this boundary.
    /// `EpochWrapUpV3` sets it in finalize's own state commit and
    /// `EpochTransitionV3` clears it. `ewrap_progress` at `committed ==
    /// total` only says the shards are done: until this is set, finalize is
    /// still owed.
    #[n(14)]
    #[cbor(default)]
    pub ewrap_finalized: bool,
}

impl Default for EpochState {
    fn default() -> Self {
        Self {
            number: 0,
            initial_pots: Pots::default(),
            rolling: ShallowEpochValue::new(0),
            pparams: ShallowEpochValue::new(0),
            largest_stable_slot: 0,
            previous_nonce_tail: None,
            nonces: None,
            end: None,
            incentives: None,
            ewrap_progress: None,
            estart_progress: None,
            rupd_progress: None,
            active_stake: None,
            estart_tally: None,
            ewrap_finalized: false,
        }
    }
}

entity_boilerplate!(EpochState, "epochs", state = (), log = ());

impl SingletonEntity for EpochState {}

impl EpochState {
    /// The names of the sync cursors that are set.
    pub fn set_sync_cursors(&self) -> Vec<&'static str> {
        [
            ("ewrap_progress", self.ewrap_progress.is_some()),
            ("estart_progress", self.estart_progress.is_some()),
            ("rupd_progress", self.rupd_progress.is_some()),
            ("estart_tally", self.estart_tally.is_some()),
            ("ewrap_finalized", self.ewrap_finalized),
        ]
        .into_iter()
        .filter_map(|(name, set)| set.then_some(name))
        .collect()
    }

    /// This state with every sync cursor cleared: the `epochs` log row.
    pub fn without_sync_cursors(&self) -> Self {
        Self {
            ewrap_progress: None,
            estart_progress: None,
            rupd_progress: None,
            estart_tally: None,
            ewrap_finalized: false,
            ..self.clone()
        }
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use crate::model::epoch_value::testing::any_shallow_epoch_value;
    use crate::model::pparams::testing::any_pparams_set;
    use crate::model::testing as root;
    use crate::pots::testing::{any_epoch_incentives, any_pots};
    use proptest::prelude::*;

    prop_compose! {
        pub fn any_nonces()(
            active in root::any_hash_32(),
            evolving in root::any_hash_32(),
            candidate in root::any_hash_32(),
            tail in prop::option::of(root::any_hash_32()),
        ) -> Nonces {
            Nonces { active, evolving, candidate, tail }
        }
    }

    prop_compose! {
        pub fn any_rolling_stats()(
            produced_utxos in root::any_lovelace(),
            consumed_utxos in root::any_lovelace(),
            gathered_fees in root::any_lovelace(),
            blocks_minted in 0u32..1000u32,
            tx_count in 0u64..100_000u64,
            output in 0u128..u128::from(u64::MAX),
            first_block_slot in root::any_slot(),
            last_block_slot in root::any_slot(),
            direct_deposits in root::any_lovelace(),
        ) -> RollingStats {
            RollingStats {
                produced_utxos,
                consumed_utxos,
                gathered_fees,
                blocks_minted,
                tx_count,
                output: cbor::U128(output),
                first_block_slot,
                last_block_slot,
                direct_deposits,
                ..Default::default()
            }
        }
    }

    prop_compose! {
        pub fn any_end_stats()(
            pool_deposit_count in 0u64..100u64,
            pool_refund_count in 0u64..100u64,
            pool_invalid_refund_count in 0u64..100u64,
            epoch_incentives in any_epoch_incentives(),
            effective_rewards in root::any_lovelace(),
        ) -> EndStats {
            EndStats {
                pool_deposit_count,
                pool_refund_count,
                pool_invalid_refund_count,
                epoch_incentives,
                effective_rewards,
                unspendable_to_treasury: 0,
                unspendable_to_reserves: 0,
                treasury_mirs: 0,
                reserve_mirs: 0,
                treasury_withdrawals: 0,
                proposal_invalid_refunds: 0,
                proposal_refunds: 0,
            }
        }
    }

    prop_compose! {
        pub fn any_epoch_state()(
            number in root::any_epoch(),
            initial_pots in any_pots(),
            rolling in any_shallow_epoch_value(any_rolling_stats().boxed()),
            pparams in any_shallow_epoch_value(any_pparams_set().boxed()),
            largest_stable_slot in root::any_slot(),
            previous_nonce_tail in prop::option::of(root::any_hash_32()),
            nonces in prop::option::of(any_nonces()),
            end in prop::option::of(any_end_stats()),
            incentives in prop::option::of(any_epoch_incentives()),
            ewrap_progress in prop::option::of(
                (0u32..32u32, 1u32..=32u32).prop_map(|(committed, total)| ShardProgress { committed, total })
            ),
            estart_progress in prop::option::of(
                (0u32..32u32, 1u32..=32u32).prop_map(|(committed, total)| ShardProgress { committed, total })
            ),
            rupd_progress in prop::option::of(
                (0u32..32u32, 1u32..=32u32).prop_map(|(committed, total)| ShardProgress { committed, total })
            ),
            (active_stake, estart_tally, ewrap_finalized) in (
                prop::option::of(root::any_lovelace()),
                prop::option::of(any_estart_tally()),
                any::<bool>(),
            ),
        ) -> EpochState {
            // ESTART rotates rolling/pparams in lockstep with the epoch
            // number, so a healthy entity has all three aligned. The `strict`
            // feature asserts this; rebase the independently drawn values.
            EpochState {
                number,
                initial_pots,
                rolling: crate::model::epoch_value::testing::rebase(rolling, number),
                pparams: crate::model::epoch_value::testing::rebase(pparams, number),
                largest_stable_slot,
                previous_nonce_tail,
                nonces,
                end,
                incentives,
                ewrap_progress,
                estart_progress,
                rupd_progress,
                active_stake,
                estart_tally,
                ewrap_finalized,
            }
        }
    }

    pub fn any_estart_tally() -> impl Strategy<Value = BTreeMap<PoolHash, PoolTally>> {
        prop::collection::btree_map(
            root::any_pool_hash(),
            crate::model::pools::testing::any_pool_tally(),
            0..4,
        )
    }
}

// --- Deltas ---

/// Legacy variant of `EpochStatsUpdate`. Kept verbatim so pre-upgrade WAL
/// rows (variant index 10 in `CardanoDelta`) still decode. New commit paths
/// must construct `EpochStatsUpdateV2` instead.
#[deprecated(note = "kept for WAL replay; emit `EpochStatsUpdateV2` instead")]
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EpochStatsUpdate {
    pub(crate) epoch: Epoch,
    pub(crate) block_fees: u64,
    pub(crate) utxo_delta: i64,
    pub(crate) new_accounts: u64,
    pub(crate) removed_accounts: u64,
    pub(crate) withdrawals: u64,
    pub(crate) drep_deposits: Lovelace,
    pub(crate) proposal_deposits: Lovelace,
    pub(crate) drep_refunds: Lovelace,
    pub(crate) treasury_donations: Lovelace,
    pub(crate) non_overlay_blocks_minted: u32,
    pub(crate) tx_count: u64,
    pub(crate) output: cbor::U128,
    pub(crate) block_slot: u64,

    // undo: did apply create rolling.live from default?
    pub(crate) was_new: bool,

    // Undo data for the first and last block slots. A min or max operation is
    // not reversible by arithmetic. So `apply` keeps the earlier values here,
    // and `undo` restores them.
    pub(crate) prev_first_block_slot: u64,
    pub(crate) prev_last_block_slot: u64,
}

#[allow(deprecated)]
impl dolos_core::EntityDelta for EpochStatsUpdate {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<EpochState>) {
        let entity = entity.as_mut().expect("existing epoch");

        let live_slot = entity.rolling.live_mut(self.epoch);
        self.was_new = live_slot.is_none();
        let stats = live_slot.get_or_insert_default();

        stats.blocks_minted += 1;

        if self.utxo_delta > 0 {
            stats.produced_utxos += self.utxo_delta.unsigned_abs();
        } else {
            stats.consumed_utxos += self.utxo_delta.unsigned_abs();
        }

        stats.gathered_fees += self.block_fees;
        stats.new_accounts += self.new_accounts;
        stats.removed_accounts += self.removed_accounts;
        stats.withdrawals += self.withdrawals;
        stats.proposal_deposits += self.proposal_deposits;
        stats.drep_deposits += self.drep_deposits;
        stats.drep_refunds += self.drep_refunds;
        stats.treasury_donations += self.treasury_donations;
        stats.non_overlay_blocks_minted += self.non_overlay_blocks_minted;
        stats.tx_count += self.tx_count;
        stats.output += self.output;

        // Keep the earlier slots so `undo` can restore them. The first and last
        // slots are a min and a max, which arithmetic cannot reverse.
        self.prev_first_block_slot = stats.first_block_slot;
        self.prev_last_block_slot = stats.last_block_slot;

        // `first_block_slot` gets a value only once, at the earliest block of
        // the epoch. `last_block_slot` moves forward to the most recent block.
        // Blocks roll in slot order, so these values are the correct min and
        // max.
        if stats.blocks_minted == 1 {
            stats.first_block_slot = self.block_slot;
        }
        stats.last_block_slot = self.block_slot;
    }

    fn undo(&self, entity: &mut Option<EpochState>) {
        let entity = entity.as_mut().expect("existing epoch");

        if self.was_new {
            *entity.rolling.live_mut(self.epoch) = None;
            return;
        }

        let live_slot = entity.rolling.live_mut(self.epoch);
        let stats = live_slot.as_mut().expect("rolling.live populated");

        stats.blocks_minted -= 1;

        if self.utxo_delta > 0 {
            stats.produced_utxos -= self.utxo_delta.unsigned_abs();
        } else {
            stats.consumed_utxos -= self.utxo_delta.unsigned_abs();
        }

        stats.gathered_fees -= self.block_fees;
        stats.new_accounts -= self.new_accounts;
        stats.removed_accounts -= self.removed_accounts;
        stats.withdrawals -= self.withdrawals;
        stats.proposal_deposits -= self.proposal_deposits;
        stats.drep_deposits -= self.drep_deposits;
        stats.drep_refunds -= self.drep_refunds;
        stats.treasury_donations -= self.treasury_donations;
        stats.non_overlay_blocks_minted -= self.non_overlay_blocks_minted;
        stats.tx_count -= self.tx_count;
        stats.output -= self.output;

        stats.first_block_slot = self.prev_first_block_slot;
        stats.last_block_slot = self.prev_last_block_slot;
    }
}

/// Epoch rolling stats delta including Dijkstra direct deposits.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EpochStatsUpdateV2 {
    pub(crate) epoch: Epoch,
    pub(crate) block_fees: u64,
    pub(crate) utxo_delta: i64,
    pub(crate) new_accounts: u64,
    pub(crate) removed_accounts: u64,
    pub(crate) withdrawals: u64,
    pub(crate) drep_deposits: Lovelace,
    pub(crate) proposal_deposits: Lovelace,
    pub(crate) drep_refunds: Lovelace,
    pub(crate) treasury_donations: Lovelace,
    pub(crate) non_overlay_blocks_minted: u32,
    pub(crate) tx_count: u64,
    pub(crate) output: cbor::U128,
    pub(crate) block_slot: u64,

    // undo: did apply create rolling.live from default?
    pub(crate) was_new: bool,

    // Undo data for the first and last block slots. A min or max operation is
    // not reversible by arithmetic. So `apply` keeps the earlier values here,
    // and `undo` restores them.
    pub(crate) prev_first_block_slot: u64,
    pub(crate) prev_last_block_slot: u64,

    pub(crate) direct_deposits: Lovelace,
}

impl dolos_core::EntityDelta for EpochStatsUpdateV2 {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<EpochState>) {
        let entity = entity.as_mut().expect("existing epoch");

        let live_slot = entity.rolling.live_mut(self.epoch);
        self.was_new = live_slot.is_none();
        let stats = live_slot.get_or_insert_default();

        stats.blocks_minted += 1;

        if self.utxo_delta > 0 {
            stats.produced_utxos += self.utxo_delta.unsigned_abs();
        } else {
            stats.consumed_utxos += self.utxo_delta.unsigned_abs();
        }

        stats.gathered_fees += self.block_fees;
        stats.new_accounts += self.new_accounts;
        stats.removed_accounts += self.removed_accounts;
        stats.withdrawals += self.withdrawals;
        stats.proposal_deposits += self.proposal_deposits;
        stats.drep_deposits += self.drep_deposits;
        stats.drep_refunds += self.drep_refunds;
        stats.treasury_donations += self.treasury_donations;
        stats.non_overlay_blocks_minted += self.non_overlay_blocks_minted;
        stats.tx_count += self.tx_count;
        stats.output += self.output;
        stats.direct_deposits += self.direct_deposits;

        // Keep the earlier slots so `undo` can restore them. The first and last
        // slots are a min and a max, which arithmetic cannot reverse.
        self.prev_first_block_slot = stats.first_block_slot;
        self.prev_last_block_slot = stats.last_block_slot;

        // `first_block_slot` gets a value only once, at the earliest block of
        // the epoch. `last_block_slot` moves forward to the most recent block.
        // Blocks roll in slot order, so these values are the correct min and
        // max.
        if stats.blocks_minted == 1 {
            stats.first_block_slot = self.block_slot;
        }
        stats.last_block_slot = self.block_slot;
    }

    fn undo(&self, entity: &mut Option<EpochState>) {
        let entity = entity.as_mut().expect("existing epoch");

        if self.was_new {
            *entity.rolling.live_mut(self.epoch) = None;
            return;
        }

        let live_slot = entity.rolling.live_mut(self.epoch);
        let stats = live_slot.as_mut().expect("rolling.live populated");

        stats.blocks_minted -= 1;

        if self.utxo_delta > 0 {
            stats.produced_utxos -= self.utxo_delta.unsigned_abs();
        } else {
            stats.consumed_utxos -= self.utxo_delta.unsigned_abs();
        }

        stats.gathered_fees -= self.block_fees;
        stats.new_accounts -= self.new_accounts;
        stats.removed_accounts -= self.removed_accounts;
        stats.withdrawals -= self.withdrawals;
        stats.proposal_deposits -= self.proposal_deposits;
        stats.drep_deposits -= self.drep_deposits;
        stats.drep_refunds -= self.drep_refunds;
        stats.treasury_donations -= self.treasury_donations;
        stats.non_overlay_blocks_minted -= self.non_overlay_blocks_minted;
        stats.tx_count -= self.tx_count;
        stats.output -= self.output;
        stats.direct_deposits -= self.direct_deposits;

        stats.first_block_slot = self.prev_first_block_slot;
        stats.last_block_slot = self.prev_last_block_slot;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoncesUpdate {
    pub(crate) slot: u64,
    pub(crate) tail: Option<Hash<32>>,
    pub(crate) nonce_vrf_output: Vec<u8>,

    pub(crate) previous: Option<Nonces>,
}

impl NoncesUpdate {
    pub fn new(slot: u64, tail: Option<Hash<32>>, nonce_vrf_output: Vec<u8>) -> Self {
        Self {
            slot,
            tail,
            nonce_vrf_output,
            previous: None,
        }
    }
}

impl dolos_core::EntityDelta for NoncesUpdate {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<EpochState>) {
        let Some(entity) = entity else { return };
        if let Some(nonces) = entity.nonces.as_ref() {
            self.previous = Some(nonces.clone());
            entity.nonces = Some(nonces.roll(
                self.slot < entity.largest_stable_slot,
                &self.nonce_vrf_output,
                self.tail,
            ));
        }
    }

    fn undo(&self, entity: &mut Option<EpochState>) {
        // apply is a no-op when entity was None or when nonces were None, so in those
        // cases undo is also a no-op.
        let Some(entity) = entity else { return };
        if self.previous.is_some() {
            entity.nonces = self.previous.clone();
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PParamsUpdate {
    pub(crate) to_update: PParamsSet,

    // undo
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
}

impl PParamsUpdate {
    pub fn new(to_update: PParamsSet) -> Self {
        Self {
            to_update,
            prev_pparams: None,
        }
    }
}

impl dolos_core::EntityDelta for PParamsUpdate {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<EpochState>) {
        let entity = entity.as_mut().expect("epoch state missing");

        tracing::debug!(value = ?self.to_update, "applying pparam update");

        self.prev_pparams = Some(entity.pparams.clone());

        let next = entity.pparams.scheduled_or_default();

        next.merge(self.to_update.clone());
    }

    fn undo(&self, entity: &mut Option<EpochState>) {
        let entity = entity.as_mut().expect("epoch state missing");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
    }
}

// TODO(wal-compat): legacy variant kept for backward-compatible WAL decoding.
// Remove this struct, its `EntityDelta` impl, and the `EpochWrapUp` variant
// of `CardanoDelta` (along with its `delta_from!` and match arms in
// `key`/`apply`/`undo`) once the WAL backfill window has rolled past the
// `feat/shard-ewrap-work-units` upgrade — at that point no on-disk WAL row
// will reference variant index 26 carrying this 4-field shape. A reasonable
// trigger is "no production node has WAL rows older than the V2 cutover".
/// Legacy variant of `EpochWrapUp`. Kept verbatim from pre-PR `main` so
/// pre-upgrade WAL rows (variant index 26 in `CardanoDelta`) still decode.
/// New commit paths must construct `EpochWrapUpV2` instead.
#[deprecated(note = "kept for WAL replay; emit `EpochWrapUpV2` instead")]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochWrapUp {
    pub(crate) stats: EndStats,

    // undo
    pub(crate) prev_rolling: Option<ShallowEpochValue<RollingStats>>,
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
    pub(crate) prev_end: Option<EndStats>,
}

#[allow(deprecated)]
impl EpochWrapUp {
    pub fn new(stats: EndStats) -> Self {
        Self {
            stats,
            prev_rolling: None,
            prev_pparams: None,
            prev_end: None,
        }
    }
}

#[allow(deprecated)]
impl dolos_core::EntityDelta for EpochWrapUp {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        self.prev_rolling = Some(entity.rolling.clone());
        self.prev_pparams = Some(entity.pparams.clone());
        self.prev_end = entity.end.clone();

        entity.rolling.scheduled_or_default();
        entity.pparams.scheduled_or_default();
        entity.end = Some(self.stats.clone());
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");
        entity.rolling = self.prev_rolling.clone().expect("apply captured rolling");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
        entity.end = self.prev_end.clone();
    }
}

// TODO(wal-compat): legacy variant kept for backward-compatible WAL decoding.
// Remove this struct, its `EntityDelta` impl, the `EpochWrapUpV2` variant of
// `CardanoDelta` (along with its `delta_from!` in `legacy_delta_from` and the
// match arms in `key`/`apply`/`undo`), and the `epoch_wrap_up_v2_roundtrip`
// proptest once the WAL backfill window has rolled past the V3 cutover — at
// that point no on-disk WAL row will reference variant index 42 carrying
// `prev_ewrap_progress`. A reasonable trigger is "no production node has WAL
// rows older than the V3 cutover".
/// Superseded by `EpochWrapUpV3`. Kept for WAL replay of rows emitted
/// by the V2-era binary (variant index 42 in `CardanoDelta`). New
/// commit paths must construct `EpochWrapUpV3` instead.
///
/// V2's `apply` cleared `EpochState.ewrap_progress` to `None` at EWRAP
/// finalize. V3 leaves the field at `Some(total, total)` so that the
/// "EWRAP done, ESTART pending finalize" window is unambiguously
/// distinguishable from "no boundary in flight" — required by the
/// EwrapWorkUnit replay short-circuit. V2 is preserved verbatim so
/// historical rows replay/undo identically to how the original
/// binary applied them.
#[deprecated(note = "kept for WAL replay; emit `EpochWrapUpV3` instead")]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochWrapUpV2 {
    pub(crate) stats: EndStats,

    // undo
    pub(crate) prev_rolling: Option<ShallowEpochValue<RollingStats>>,
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
    pub(crate) prev_end: Option<EndStats>,
    pub(crate) prev_ewrap_progress: Option<ShardProgress>,
}

#[allow(deprecated)]
impl EpochWrapUpV2 {
    pub fn new(stats: EndStats) -> Self {
        Self {
            stats,
            prev_rolling: None,
            prev_pparams: None,
            prev_end: None,
            prev_ewrap_progress: None,
        }
    }
}

#[allow(deprecated)]
impl dolos_core::EntityDelta for EpochWrapUpV2 {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        self.prev_rolling = Some(entity.rolling.clone());
        self.prev_pparams = Some(entity.pparams.clone());
        self.prev_end = entity.end.clone();
        self.prev_ewrap_progress = entity.ewrap_progress.clone();

        entity.rolling.scheduled_or_default();
        entity.pparams.scheduled_or_default();
        entity.end = Some(self.stats.clone());
        entity.ewrap_progress = None;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");
        entity.rolling = self.prev_rolling.clone().expect("apply captured rolling");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
        entity.end = self.prev_end.clone();
        entity.ewrap_progress = self.prev_ewrap_progress.clone();
    }
}

/// V3 of `EpochWrapUp` — drops the `prev_ewrap_progress` undo field
/// because `apply` no longer mutates `EpochState.ewrap_progress`. After
/// V3 commits, `ewrap_progress` is left at `Some(total, total)` from the
/// last `EWrapProgress` shard delta, and `ewrap_finalized` is set: the
/// two together are the "EWRAP done, ESTART pending finalize" marker.
/// `EpochTransitionV3` (run at ESTART finalize) is the only writer that
/// clears them; that single-writer invariant is what lets a crash
/// between EWRAP finalize and ESTART finalize be recovered cleanly:
/// the next boundary trigger sees both and short-circuits the
/// EwrapWorkUnit instead of replaying it over partially-rotated state.
/// A crash before V3 commits leaves `ewrap_finalized` unset, so the
/// trigger runs finalize again.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochWrapUpV3 {
    pub(crate) stats: EndStats,

    // undo
    pub(crate) prev_rolling: Option<ShallowEpochValue<RollingStats>>,
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
    pub(crate) prev_end: Option<EndStats>,
    pub(crate) prev_ewrap_finalized: bool,
    // No prev_ewrap_progress — apply does not mutate ewrap_progress.
}

impl EpochWrapUpV3 {
    pub fn new(stats: EndStats) -> Self {
        Self {
            stats,
            prev_rolling: None,
            prev_pparams: None,
            prev_end: None,
            prev_ewrap_finalized: false,
        }
    }
}

impl dolos_core::EntityDelta for EpochWrapUpV3 {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        self.prev_rolling = Some(entity.rolling.clone());
        self.prev_pparams = Some(entity.pparams.clone());
        self.prev_end = entity.end.clone();
        self.prev_ewrap_finalized = entity.ewrap_finalized;

        entity.rolling.scheduled_or_default();
        entity.pparams.scheduled_or_default();
        entity.end = Some(self.stats.clone());
        entity.ewrap_finalized = true;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");
        entity.rolling = self.prev_rolling.clone().expect("apply captured rolling");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
        entity.end = self.prev_end.clone();
        entity.ewrap_finalized = self.prev_ewrap_finalized;
    }
}

/// Delta emitted once per `Ewrap` to accumulate the shard's reward-
/// distribution contribution into `EpochState.end` and advance
/// `ewrap_progress` to the next shard index. Carries `total_shards` so the
/// boundary's shard count is captured in state at the first commit, which
/// makes the in-flight pipeline robust against a config change between
/// shards (e.g. across a crash and restart).
///
/// Idempotent on repeat-apply by guarding on the committed shard count —
/// a shard that was already committed will have
/// `ewrap_progress.committed > completed_shard_index` and should skip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EWrapProgress {
    pub(crate) effective_delta: u64,
    pub(crate) unspendable_to_treasury_delta: u64,
    pub(crate) unspendable_to_reserves_delta: u64,
    pub(crate) completed_shard_index: u32,
    pub(crate) total_shards: u32,

    // undo — captured by `apply` only when state was actually mutated
    // (i.e. the idempotency / ordering / consistency guards all passed).
    // When `applied = false`, `undo` is a no-op so a rolled-back skip
    // can't underflow `end.*` u64s or clobber `ewrap_progress`.
    pub(crate) applied: bool,
    pub(crate) prev_ewrap_progress: Option<ShardProgress>,
}

impl EWrapProgress {
    pub fn new(
        effective_delta: u64,
        unspendable_to_treasury_delta: u64,
        unspendable_to_reserves_delta: u64,
        completed_shard_index: u32,
        total_shards: u32,
    ) -> Self {
        Self {
            effective_delta,
            unspendable_to_treasury_delta,
            unspendable_to_reserves_delta,
            completed_shard_index,
            total_shards,
            applied: false,
            prev_ewrap_progress: None,
        }
    }
}

impl dolos_core::EntityDelta for EWrapProgress {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        // Idempotency + ordering guard. `ewrap_progress` is the authoritative
        // cursor for which shards have landed: `None` means no shards have
        // run yet (shard 0 is the next expected); `Some(p)` means shards
        // `0..p.committed` have committed and `p.committed` is next. Ewrap
        // is the first phase of the epoch boundary, so `None` is the
        // natural starting state (set by ESTART's `EpochTransition`).
        let stored = entity.ewrap_progress.as_ref();
        let expected = stored.map(|p| p.committed).unwrap_or(0);
        if expected > self.completed_shard_index {
            // Already applied (crash-recovery scenario where the shard's
            // state commit landed but the work buffer hadn't advanced past
            // it). Skip to preserve idempotency.
            tracing::debug!(
                completed_shard = self.completed_shard_index,
                committed = expected,
                "EWrapProgress already applied — skipping (idempotent)"
            );
            return;
        }
        if expected < self.completed_shard_index {
            // Out-of-order apply (shard N emitted before shard N-1 ran).
            // Treated as a broken invariant because it would leave the
            // `ewrap_progress` cursor misaligned.
            tracing::error!(
                completed_shard = self.completed_shard_index,
                committed = expected,
                "EWrapProgress applied out of order — skipping to avoid corruption"
            );
            return;
        }

        // Consistency: if a previous shard already wrote `total`, this
        // delta's `total_shards` must match. A mismatch means the work unit
        // was constructed with a different shard count than the in-flight
        // boundary — surfaces as an error so it can't silently corrupt
        // state.
        if let Some(p) = stored {
            if p.total != self.total_shards {
                tracing::error!(
                    completed_shard = self.completed_shard_index,
                    stored_total = p.total,
                    delta_total = self.total_shards,
                    "EWrapProgress total_shards disagrees with in-flight \
                     boundary — skipping to avoid corruption (config changed \
                     mid-boundary?)"
                );
                return;
            }
        }

        let end = entity
            .end
            .as_mut()
            .expect("ESTART seeded EpochState.end before shards run");

        // Capture undo state before mutating.
        self.prev_ewrap_progress = entity.ewrap_progress.clone();

        end.effective_rewards += self.effective_delta;
        end.unspendable_to_treasury += self.unspendable_to_treasury_delta;
        end.unspendable_to_reserves += self.unspendable_to_reserves_delta;

        entity.ewrap_progress = Some(ShardProgress {
            committed: self.completed_shard_index + 1,
            total: self.total_shards,
        });

        self.applied = true;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        // If `apply` hit a skip branch (idempotent / out-of-order /
        // total mismatch) it left state untouched, so `undo` must too —
        // otherwise we'd underflow `end.*` u64s and clobber the cursor.
        if !self.applied {
            return;
        }

        let entity = entity.as_mut().expect("existing epoch");
        let end = entity
            .end
            .as_mut()
            .expect("end present if accumulate was applied");

        end.effective_rewards -= self.effective_delta;
        end.unspendable_to_treasury -= self.unspendable_to_treasury_delta;
        end.unspendable_to_reserves -= self.unspendable_to_reserves_delta;

        entity.ewrap_progress = self.prev_ewrap_progress.clone();
    }
}

/// Delta emitted once per `Estart` to advance `estart_progress`
/// to the next shard index. Carries `total_shards` so the boundary's shard
/// count is captured in state at the first commit, which makes the
/// in-flight pipeline robust against a config change between shards (e.g.
/// across a crash and restart).
///
/// The shard's per-account work lands directly on each `AccountState`, in
/// the pass that reads it. Its one accumulator is `tally`, the shard's
/// part of the stake distribution being frozen, which `apply` adds to
/// `EpochState.estart_tally` in the same commit as the shard's rotations.
///
/// Idempotent on repeat-apply by guarding on the committed shard count —
/// a shard that was already committed will have
/// `estart_progress.committed > completed_shard_index` and should
/// skip. The guard covers the tally too, so a skipped shard adds nothing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EStartProgress {
    pub(crate) completed_shard_index: u32,
    pub(crate) total_shards: u32,
    pub(crate) tally: BTreeMap<PoolHash, PoolTally>,

    // undo — captured by `apply` only when state was actually mutated
    // (i.e. the idempotency / ordering / consistency guards all passed).
    pub(crate) applied: bool,
    pub(crate) prev_estart_progress: Option<ShardProgress>,
    pub(crate) prev_estart_tally: Option<BTreeMap<PoolHash, PoolTally>>,
}

impl EStartProgress {
    pub fn new(
        completed_shard_index: u32,
        total_shards: u32,
        tally: BTreeMap<PoolHash, PoolTally>,
    ) -> Self {
        Self {
            completed_shard_index,
            total_shards,
            tally,
            applied: false,
            prev_estart_progress: None,
            prev_estart_tally: None,
        }
    }
}

impl dolos_core::EntityDelta for EStartProgress {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        // Idempotency + ordering guard. `estart_progress` is the
        // authoritative cursor for which EStart shards have landed: `None`
        // means no shard has run yet (shard 0 is next), `Some(p)` means
        // shards `0..p.committed` have committed. EStart-shards run after
        // Ewrap, so the natural starting state for the EStart phase is
        // `None` (Ewrap's `EpochWrapUp` doesn't touch this field; the
        // previous epoch's `EpochTransition` cleared it).
        let stored = entity.estart_progress.as_ref();
        let expected = stored.map(|p| p.committed).unwrap_or(0);
        if expected > self.completed_shard_index {
            tracing::debug!(
                completed_shard = self.completed_shard_index,
                committed = expected,
                "EStartProgress already applied — skipping (idempotent)"
            );
            return;
        }
        if expected < self.completed_shard_index {
            tracing::error!(
                completed_shard = self.completed_shard_index,
                committed = expected,
                "EStartProgress applied out of order — skipping to avoid corruption"
            );
            return;
        }

        if let Some(p) = stored {
            if p.total != self.total_shards {
                tracing::error!(
                    completed_shard = self.completed_shard_index,
                    stored_total = p.total,
                    delta_total = self.total_shards,
                    "EStartProgress total_shards disagrees with in-flight \
                     boundary — skipping to avoid corruption (config changed \
                     mid-boundary?)"
                );
                return;
            }
        }

        self.prev_estart_progress = entity.estart_progress.clone();
        self.prev_estart_tally = entity.estart_tally.clone();

        entity.estart_progress = Some(ShardProgress {
            committed: self.completed_shard_index + 1,
            total: self.total_shards,
        });

        let carried = entity.estart_tally.get_or_insert_with(Default::default);

        for (pool, tally) in &self.tally {
            carried.entry(*pool).or_default().add(tally);
        }

        self.applied = true;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        if !self.applied {
            return;
        }

        let entity = entity.as_mut().expect("existing epoch");
        entity.estart_progress = self.prev_estart_progress.clone();
        entity.estart_tally = self.prev_estart_tally.clone();
    }
}

/// Delta emitted once per `Rupd` shard to advance `rupd_progress` to the
/// next shard index. Carries `total_shards` so the boundary's shard count
/// is captured in state at the first commit, which makes the in-flight
/// pipeline robust against a config change between shards (e.g. across a
/// crash and restart).
///
/// Like `EStartProgress` this delta carries no per-shard accumulator
/// payload: the per-shard reward emissions land directly as
/// `PendingRewardState` entity writes (overwrite-by-key, so re-applying
/// is idempotent), not into a global pot. The delta exists purely to
/// track shard progress so the executor can resume mid-RUPD after a
/// crash.
///
/// Idempotent on repeat-apply by guarding on the committed shard count —
/// a shard that was already committed will have
/// `rupd_progress.committed > completed_shard_index` and should skip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RupdProgress {
    pub(crate) completed_shard_index: u32,
    pub(crate) total_shards: u32,

    // undo — captured by `apply` only when state was actually mutated
    // (i.e. the idempotency / ordering / consistency guards all passed).
    pub(crate) applied: bool,
    pub(crate) prev_rupd_progress: Option<ShardProgress>,
}

impl RupdProgress {
    pub fn new(completed_shard_index: u32, total_shards: u32) -> Self {
        Self {
            completed_shard_index,
            total_shards,
            applied: false,
            prev_rupd_progress: None,
        }
    }
}

impl dolos_core::EntityDelta for RupdProgress {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        // Idempotency + ordering guard. `rupd_progress` is the
        // authoritative cursor for which RUPD shards have landed: `None`
        // means no shard has run yet (shard 0 is next), `Some(p)` means
        // shards `0..p.committed` have committed. RUPD fires mid-epoch
        // and `EpochTransition` clears the field on the previous epoch
        // boundary, so the natural starting state is `None`.
        let stored = entity.rupd_progress.as_ref();
        let expected = stored.map(|p| p.committed).unwrap_or(0);
        if expected > self.completed_shard_index {
            tracing::debug!(
                completed_shard = self.completed_shard_index,
                committed = expected,
                "RupdProgress already applied — skipping (idempotent)"
            );
            return;
        }
        if expected < self.completed_shard_index {
            tracing::error!(
                completed_shard = self.completed_shard_index,
                committed = expected,
                "RupdProgress applied out of order — skipping to avoid corruption"
            );
            return;
        }

        if let Some(p) = stored {
            if p.total != self.total_shards {
                tracing::error!(
                    completed_shard = self.completed_shard_index,
                    stored_total = p.total,
                    delta_total = self.total_shards,
                    "RupdProgress total_shards disagrees with in-flight \
                     boundary — skipping to avoid corruption (config changed \
                     mid-boundary?)"
                );
                return;
            }
        }

        self.prev_rupd_progress = entity.rupd_progress.clone();

        entity.rupd_progress = Some(ShardProgress {
            committed: self.completed_shard_index + 1,
            total: self.total_shards,
        });

        self.applied = true;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        if !self.applied {
            return;
        }

        let entity = entity.as_mut().expect("existing epoch");
        entity.rupd_progress = self.prev_rupd_progress.clone();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NonceTransition {
    pub(crate) next_nonce: Option<Nonces>,
    pub(crate) next_slot: BlockSlot,

    // undo
    pub(crate) prev_previous_nonce_tail: Option<Hash<32>>,
    pub(crate) prev_nonces: Option<Nonces>,
    pub(crate) prev_largest_stable_slot: BlockSlot,
}

impl NonceTransition {
    pub fn new(next_nonce: Option<Nonces>, next_slot: BlockSlot) -> Self {
        Self {
            next_nonce,
            next_slot,
            prev_previous_nonce_tail: None,
            prev_nonces: None,
            prev_largest_stable_slot: 0,
        }
    }
}

impl dolos_core::EntityDelta for NonceTransition {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        self.prev_previous_nonce_tail = entity.previous_nonce_tail;
        self.prev_nonces = entity.nonces.clone();
        self.prev_largest_stable_slot = entity.largest_stable_slot;

        entity.previous_nonce_tail = entity.nonces.as_ref().and_then(|n| n.tail);
        entity.nonces = self.next_nonce.clone();
        entity.largest_stable_slot = self.next_slot;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");
        entity.previous_nonce_tail = self.prev_previous_nonce_tail;
        entity.nonces = self.prev_nonces.clone();
        entity.largest_stable_slot = self.prev_largest_stable_slot;
    }
}

// TODO(wal-compat): legacy variant kept for backward-compatible WAL decoding.
// Remove this struct, its `EntityDelta` impl, and the `EpochTransition`
// variant of `CardanoDelta` (along with its `delta_from!` and match arms
// in `key`/`apply`/`undo`) once the WAL backfill window has rolled past
// the `feat/shard-ewrap-work-units` upgrade — at that point no on-disk
// WAL row will reference variant index 25 carrying this 8-field shape.
/// Legacy variant of `EpochTransition`. Kept verbatim from pre-PR `main`
/// so pre-upgrade WAL rows (variant index 25 in `CardanoDelta`) still
/// decode. New commit paths must construct `EpochTransitionV3` instead.
#[deprecated(note = "kept for WAL replay; emit `EpochTransitionV3` instead")]
#[derive(Clone, Serialize, Deserialize)]
pub struct EpochTransition {
    pub(crate) new_epoch: Epoch,
    pub(crate) new_pots: Pots,
    pub(crate) era_transition: Option<EraTransition>,

    #[serde(skip)]
    pub(crate) genesis: Option<Arc<Genesis>>,

    // undo
    pub(crate) prev_number: Epoch,
    pub(crate) prev_initial_pots: Option<Pots>,
    pub(crate) prev_rolling: Option<ShallowEpochValue<RollingStats>>,
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
}

#[allow(deprecated)]
impl EpochTransition {
    pub fn new(
        new_epoch: Epoch,
        new_pots: Pots,
        era_transition: Option<EraTransition>,
        genesis: Option<Arc<Genesis>>,
    ) -> Self {
        Self {
            new_epoch,
            new_pots,
            era_transition,
            genesis,
            prev_number: 0,
            prev_initial_pots: None,
            prev_rolling: None,
            prev_pparams: None,
        }
    }
}

#[allow(deprecated)]
impl std::fmt::Debug for EpochTransition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "EpochTransition")?;
        Ok(())
    }
}

#[allow(deprecated)]
impl dolos_core::EntityDelta for EpochTransition {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        debug_assert!(self
            .new_pots
            .is_consistent(entity.initial_pots.max_supply()));

        // save undo info (snapshot whole EpochValues so rotation + any era migration
        // are both covered)
        self.prev_number = entity.number;
        self.prev_initial_pots = Some(entity.initial_pots.clone());
        self.prev_rolling = Some(entity.rolling.clone());
        self.prev_pparams = Some(entity.pparams.clone());

        entity.number = self.new_epoch;
        entity.initial_pots = self.new_pots.clone();
        entity.rolling.default_transition(self.new_epoch);
        entity.pparams.default_transition(self.new_epoch);

        // if we have an era transition, we need to migrate the pparams
        if let Some(transition) = &self.era_transition {
            let current = entity.pparams.unwrap_live_mut();

            *current = crate::forks::migrate_pparams_version(
                transition.prev_version.into(),
                transition.new_version.into(),
                current,
                self.genesis.as_ref().expect("genesis not set"),
            )
            .expect("era transition validated before apply");
        }
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        entity.rolling = self.prev_rolling.clone().expect("apply captured rolling");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
        entity.number = self.prev_number;
        entity.initial_pots = self
            .prev_initial_pots
            .clone()
            .expect("apply captured initial_pots");
    }
}

/// Legacy V2 of `EpochTransition` — kept verbatim so WAL rows carrying variant
/// index 43 still decode and replay. New commit paths must construct
/// `EpochTransitionV3` instead.
#[deprecated(note = "kept for WAL replay; emit `EpochTransitionV3` instead")]
#[derive(Clone, Serialize, Deserialize)]
pub struct EpochTransitionV2 {
    pub(crate) new_epoch: Epoch,
    pub(crate) new_pots: Pots,
    pub(crate) era_transition: Option<EraTransition>,
    pub(crate) active_stake: Option<u64>,

    #[serde(skip)]
    pub(crate) genesis: Option<Arc<Genesis>>,

    // undo
    pub(crate) prev_number: Epoch,
    pub(crate) prev_initial_pots: Option<Pots>,
    pub(crate) prev_rolling: Option<ShallowEpochValue<RollingStats>>,
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
    pub(crate) prev_end: Option<EndStats>,
    pub(crate) prev_ewrap_progress: Option<ShardProgress>,
    pub(crate) prev_estart_progress: Option<ShardProgress>,
    pub(crate) prev_rupd_progress: Option<ShardProgress>,
    pub(crate) prev_active_stake: Option<u64>,
    pub(crate) prev_estart_tally: Option<BTreeMap<PoolHash, PoolTally>>,
    pub(crate) prev_ewrap_finalized: bool,
}

#[allow(deprecated)]
impl EpochTransitionV2 {
    pub fn new(
        new_epoch: Epoch,
        new_pots: Pots,
        era_transition: Option<EraTransition>,
        active_stake: Option<u64>,
        genesis: Option<Arc<Genesis>>,
    ) -> Self {
        Self {
            new_epoch,
            new_pots,
            era_transition,
            active_stake,
            genesis,
            prev_number: 0,
            prev_initial_pots: None,
            prev_rolling: None,
            prev_pparams: None,
            prev_end: None,
            prev_ewrap_progress: None,
            prev_estart_progress: None,
            prev_rupd_progress: None,
            prev_active_stake: None,
            prev_estart_tally: None,
            prev_ewrap_finalized: false,
        }
    }
}

#[allow(deprecated)]
impl std::fmt::Debug for EpochTransitionV2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "EpochTransitionV2")?;
        Ok(())
    }
}

#[allow(deprecated)]
impl dolos_core::EntityDelta for EpochTransitionV2 {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        debug_assert!(self
            .new_pots
            .is_consistent(entity.initial_pots.max_supply()));

        // save undo info (snapshot whole EpochValues so rotation + any era migration
        // are both covered)
        self.prev_number = entity.number;
        self.prev_initial_pots = Some(entity.initial_pots.clone());
        self.prev_rolling = Some(entity.rolling.clone());
        self.prev_pparams = Some(entity.pparams.clone());
        self.prev_end = entity.end.clone();
        self.prev_ewrap_progress = entity.ewrap_progress.clone();
        self.prev_estart_progress = entity.estart_progress.clone();
        self.prev_rupd_progress = entity.rupd_progress.clone();
        self.prev_active_stake = entity.active_stake;
        self.prev_estart_tally = entity.estart_tally.clone();
        self.prev_ewrap_finalized = entity.ewrap_finalized;

        entity.number = self.new_epoch;
        entity.initial_pots = self.new_pots.clone();
        entity.rolling.default_transition(self.new_epoch);
        entity.pparams.default_transition(self.new_epoch);

        // if we have an era transition, we need to migrate the pparams
        if let Some(transition) = &self.era_transition {
            let current = entity.pparams.unwrap_live_mut();

            *current = crate::forks::migrate_pparams_version(
                transition.prev_version.into(),
                transition.new_version.into(),
                current,
                self.genesis.as_ref().expect("genesis not set"),
            )
            .expect("era transition validated before apply");
        }

        // Open the EndStats slot for the new epoch with zeroed defaults.
        // Ewrap will overwrite this with the fully-populated EndStats at the
        // end of this epoch; until then, downstream readers see a consistent
        // empty container instead of the previous epoch's stale data.
        entity.end = Some(EndStats::default());
        entity.ewrap_progress = None;
        entity.estart_progress = None;
        entity.rupd_progress = None;
        entity.active_stake = self.active_stake;
        entity.estart_tally = None;
        entity.ewrap_finalized = false;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        entity.rolling = self.prev_rolling.clone().expect("apply captured rolling");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
        entity.number = self.prev_number;
        entity.initial_pots = self
            .prev_initial_pots
            .clone()
            .expect("apply captured initial_pots");
        entity.end = self.prev_end.clone();
        entity.ewrap_progress = self.prev_ewrap_progress.clone();
        entity.estart_progress = self.prev_estart_progress.clone();
        entity.rupd_progress = self.prev_rupd_progress.clone();
        entity.active_stake = self.prev_active_stake;
        entity.estart_tally = self.prev_estart_tally.clone();
        entity.ewrap_finalized = self.prev_ewrap_finalized;
    }
}

/// V3 of `EpochTransition` — carries the already-migrated parameter set when an
/// era transition occurs and holds no genesis reference. Era migration is
/// computed once at the build site (`estart::reset::emit_epoch_transition`), so
/// `apply` only rotates and writes the decided result on first run and WAL
/// replay alike. Legacy `EpochTransition` and `EpochTransitionV2` remain solely
/// for replay of older WAL rows.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochTransitionV3 {
    pub(crate) new_epoch: Epoch,
    pub(crate) new_pots: Pots,
    pub(crate) migrated_pparams: Option<PParamsSet>,
    pub(crate) active_stake: Option<u64>,

    // undo
    pub(crate) prev_number: Epoch,
    pub(crate) prev_initial_pots: Option<Pots>,
    pub(crate) prev_rolling: Option<ShallowEpochValue<RollingStats>>,
    pub(crate) prev_pparams: Option<ShallowEpochValue<PParamsSet>>,
    pub(crate) prev_end: Option<EndStats>,
    pub(crate) prev_ewrap_progress: Option<ShardProgress>,
    pub(crate) prev_estart_progress: Option<ShardProgress>,
    pub(crate) prev_rupd_progress: Option<ShardProgress>,
    pub(crate) prev_active_stake: Option<u64>,
    pub(crate) prev_estart_tally: Option<BTreeMap<PoolHash, PoolTally>>,
    pub(crate) prev_ewrap_finalized: bool,
}

impl EpochTransitionV3 {
    pub fn new(
        new_epoch: Epoch,
        new_pots: Pots,
        migrated_pparams: Option<PParamsSet>,
        active_stake: Option<u64>,
    ) -> Self {
        Self {
            new_epoch,
            new_pots,
            migrated_pparams,
            active_stake,
            prev_number: 0,
            prev_initial_pots: None,
            prev_rolling: None,
            prev_pparams: None,
            prev_end: None,
            prev_ewrap_progress: None,
            prev_estart_progress: None,
            prev_rupd_progress: None,
            prev_active_stake: None,
            prev_estart_tally: None,
            prev_ewrap_finalized: false,
        }
    }
}

impl dolos_core::EntityDelta for EpochTransitionV3 {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        debug_assert!(self
            .new_pots
            .is_consistent(entity.initial_pots.max_supply()));

        // save undo info (snapshot whole EpochValues so rotation + any carried
        // migrated pparams are both covered)
        self.prev_number = entity.number;
        self.prev_initial_pots = Some(entity.initial_pots.clone());
        self.prev_rolling = Some(entity.rolling.clone());
        self.prev_pparams = Some(entity.pparams.clone());
        self.prev_end = entity.end.clone();
        self.prev_ewrap_progress = entity.ewrap_progress.clone();
        self.prev_estart_progress = entity.estart_progress.clone();
        self.prev_rupd_progress = entity.rupd_progress.clone();
        self.prev_active_stake = entity.active_stake;
        self.prev_estart_tally = entity.estart_tally.clone();
        self.prev_ewrap_finalized = entity.ewrap_finalized;

        entity.number = self.new_epoch;
        entity.initial_pots = self.new_pots.clone();
        entity.rolling.default_transition(self.new_epoch);
        entity.pparams.default_transition(self.new_epoch);

        if let Some(migrated) = &self.migrated_pparams {
            entity.pparams.replace(migrated.clone(), self.new_epoch);
        }

        // Open the EndStats slot for the new epoch with zeroed defaults.
        // Ewrap will overwrite this with the fully-populated EndStats at the
        // end of this epoch; until then, downstream readers see a consistent
        // empty container instead of the previous epoch's stale data.
        entity.end = Some(EndStats::default());
        entity.ewrap_progress = None;
        entity.estart_progress = None;
        entity.rupd_progress = None;
        entity.active_stake = self.active_stake;
        entity.estart_tally = None;
        entity.ewrap_finalized = false;
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("existing epoch");

        entity.rolling = self.prev_rolling.clone().expect("apply captured rolling");
        entity.pparams = self.prev_pparams.clone().expect("apply captured pparams");
        entity.number = self.prev_number;
        entity.initial_pots = self
            .prev_initial_pots
            .clone()
            .expect("apply captured initial_pots");
        entity.end = self.prev_end.clone();
        entity.ewrap_progress = self.prev_ewrap_progress.clone();
        entity.estart_progress = self.prev_estart_progress.clone();
        entity.rupd_progress = self.prev_rupd_progress.clone();
        entity.active_stake = self.prev_active_stake;
        entity.estart_tally = self.prev_estart_tally.clone();
        entity.ewrap_finalized = self.prev_ewrap_finalized;
    }
}

/// Delta to set epoch incentives on the current epoch state.
/// Applied by RUPD after computing rewards to store incentives metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetEpochIncentives {
    pub incentives: EpochIncentives,
    pub(crate) prev_incentives: Option<EpochIncentives>,
}

impl SetEpochIncentives {
    pub fn new(incentives: EpochIncentives) -> Self {
        Self {
            incentives,
            prev_incentives: None,
        }
    }
}

impl dolos_core::EntityDelta for SetEpochIncentives {
    type Entity = EpochState;

    fn key(&self) -> NsKey {
        EpochState::ns_key()
    }

    fn apply(&mut self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("EpochState must exist");
        self.prev_incentives = entity.incentives.take();
        entity.incentives = Some(self.incentives.clone());
    }

    fn undo(&self, entity: &mut Option<Self::Entity>) {
        let entity = entity.as_mut().expect("EpochState must exist");
        entity.incentives = self.prev_incentives.clone();
    }
}

#[cfg(test)]
mod tests {
    use dolos_core::EntityDelta;

    use super::*;

    #[test]
    fn epoch_stats_preserve_first_slot_across_apply_undo_and_reapply() {
        for rolling in [
            ShallowEpochValue::new(0),
            ShallowEpochValue::with_live(0, RollingStats::default()),
        ] {
            for slots in [[0, 0, 2, 4], [0, 20, 40, 60], [2, 4, 6, 8]] {
                let mut entity = Some(EpochState {
                    rolling: rolling.clone(),
                    ..Default::default()
                });
                let mut states = vec![entity.clone()];
                let mut deltas = slots.map(|block_slot| EpochStatsUpdateV2 {
                    block_slot,
                    ..Default::default()
                });

                for (index, delta) in deltas.iter_mut().enumerate() {
                    delta.apply(&mut entity);
                    assert_eq!(
                        entity.as_ref().unwrap().rolling.unwrap_live(),
                        &RollingStats {
                            blocks_minted: (index + 1) as u32,
                            first_block_slot: slots[0],
                            last_block_slot: slots[index],
                            ..Default::default()
                        }
                    );
                    states.push(entity.clone());
                }

                for (delta, expected) in deltas.iter().zip(&states).rev() {
                    delta.undo(&mut entity);
                    assert_eq!(&entity, expected);
                }

                for (delta, expected) in deltas.iter_mut().zip(states.iter().skip(1)) {
                    delta.apply(&mut entity);
                    assert_eq!(&entity, expected);
                }
            }
        }
    }

    #[test]
    fn epoch_stats_reset_first_slot_on_transition() {
        let mut entity = Some(EpochState {
            pparams: ShallowEpochValue::with_live(0, PParamsSet::default()),
            ..Default::default()
        });
        let mut first_block = EpochStatsUpdateV2::default();
        first_block.apply(&mut entity);
        let completed_epoch = entity.clone();

        let mut wrap = EpochWrapUpV3::new(EndStats::default());
        wrap.apply(&mut entity);
        let mut transition = EpochTransitionV3::new(1, Pots::default(), None, None);
        transition.apply(&mut entity);

        let rolling = &entity.as_ref().unwrap().rolling;
        assert_eq!(
            rolling.mark(),
            completed_epoch.as_ref().unwrap().rolling.live()
        );
        assert_eq!(rolling.unwrap_live(), &RollingStats::default());

        let mut next_block = EpochStatsUpdateV2 {
            epoch: 1,
            block_slot: 100,
            ..Default::default()
        };
        next_block.apply(&mut entity);
        assert_eq!(
            entity.as_ref().unwrap().rolling.unwrap_live(),
            &RollingStats {
                blocks_minted: 1,
                first_block_slot: 100,
                last_block_slot: 100,
                ..Default::default()
            }
        );

        next_block.undo(&mut entity);
        transition.undo(&mut entity);
        wrap.undo(&mut entity);
        assert_eq!(entity, completed_epoch);
    }

    /// For every supported arm of `forks::migrate_pparams_version` (0 -> 1
    /// through 11 -> 12) and for a boundary with no protocol bump,
    /// `EpochTransitionV3` leaves the exact same `EpochState` as
    /// `EpochTransitionV2` does and `undo` restores the previous state.
    #[test]
    #[allow(deprecated)]
    fn epoch_transition_v3_matches_v2_for_every_migration_arm_and_undoes() {
        use dolos_core::Entity as _;

        // Preview embeds a real Dijkstra genesis so 11 -> 12 runs end-to-end;
        // set Shelley's starting major to 2 (as mainnet does) so 1 -> 2 lands
        // at protocol 2 and the loop walks every arm 0 -> 1 .. 11 -> 12 in order.
        let mut preview = crate::include::preview::load();
        preview.shelley.protocol_params.protocol_version.major = 2;
        let genesis = Arc::new(preview);
        let mut current = crate::forks::from_byron_genesis(&genesis.byron);

        for from in 0u16..crate::forks::LATEST_PROTOCOL {
            let to = from + 1;
            let epoch = u64::from(from);
            let next_epoch = epoch + 1;

            // Include a scheduled parameter change alongside the version bump
            // so the test proves V3 migrates the post-rotation live parameters.
            let scheduled = current
                .clone()
                .with(crate::PParamValue::ProtocolVersion((u64::from(to), 0)))
                .with(crate::PParamValue::MinFeeA(44 + u64::from(to)));

            let mut pparams = ShallowEpochValue::with_live(epoch, current.clone());
            pparams.schedule(epoch, Some(scheduled));

            let before = EpochState {
                number: epoch,
                initial_pots: Pots {
                    reserves: 1_000_000,
                    utxos: 500_000,
                    ..Default::default()
                },
                rolling: ShallowEpochValue::with_live(
                    epoch,
                    RollingStats {
                        blocks_minted: 10 + u32::from(from),
                        gathered_fees: 1_000,
                        ..Default::default()
                    },
                ),
                pparams,
                end: Some(EndStats {
                    effective_rewards: 42,
                    ..Default::default()
                }),
                ewrap_progress: Some(ShardProgress {
                    committed: 4,
                    total: 4,
                }),
                estart_progress: Some(ShardProgress {
                    committed: 4,
                    total: 4,
                }),
                rupd_progress: Some(ShardProgress {
                    committed: 4,
                    total: 4,
                }),
                active_stake: Some(777),
                estart_tally: Some(BTreeMap::from([(
                    PoolHash::from([from as u8; 28]),
                    PoolTally {
                        stake: 100,
                        delegators: 2,
                        live_pledge: 50,
                    },
                )])),
                ewrap_finalized: true,
                ..Default::default()
            };

            let new_pots = before.initial_pots.clone();
            let transition = before
                .pparams
                .era_transition()
                .expect("version bump produces an era transition");
            assert_eq!(u16::from(transition.prev_version), from);
            assert_eq!(u16::from(transition.new_version), to);

            let mut v2_entity = Some(before.clone());
            let mut v2_delta = EpochTransitionV2::new(
                next_epoch,
                new_pots.clone(),
                Some(transition),
                Some(9_999),
                Some(genesis.clone()),
            );
            v2_delta.apply(&mut v2_entity);

            let migrated = crate::forks::migrate_scheduled_pparams(&before.pparams, &genesis)
                .unwrap_or_else(|e| panic!("migration {from} -> {to} failed: {e}"));
            assert!(migrated.is_some());

            let mut v3_entity = Some(before.clone());
            let mut v3_delta = EpochTransitionV3::new(next_epoch, new_pots, migrated, Some(9_999));
            v3_delta.apply(&mut v3_entity);

            let v2_applied = v2_entity.as_ref().unwrap();
            let v3_applied = v3_entity.as_ref().unwrap();
            assert_eq!(
                EpochState::encode_entity(v3_applied).1,
                EpochState::encode_entity(v2_applied).1,
                "transition {from} -> {to} produced different EpochState bytes"
            );
            assert_eq!(v3_applied, v2_applied, "transition {from} -> {to}");
            assert_eq!(
                v3_applied.pparams.unwrap_live().protocol_major(),
                Some(to),
                "transition {from} -> {to} major version"
            );

            current = v3_applied.pparams.unwrap_live().clone();

            v3_delta.undo(&mut v3_entity);
            let undone = v3_entity.as_ref().unwrap();
            assert_eq!(
                EpochState::encode_entity(undone).1,
                EpochState::encode_entity(&before).1,
                "undo of {from} -> {to} must restore previous EpochState bytes"
            );
            assert_eq!(undone, &before, "undo of {from} -> {to}");
        }

        // Also check a boundary with no protocol transition (`migrated_pparams =
        // None`).
        let before = EpochState {
            number: 12,
            initial_pots: Pots {
                reserves: 1_000_000,
                utxos: 500_000,
                ..Default::default()
            },
            rolling: ShallowEpochValue::with_live(12, RollingStats::default()),
            pparams: ShallowEpochValue::with_live(12, current),
            ewrap_finalized: true,
            ..Default::default()
        };
        assert!(
            crate::forks::migrate_scheduled_pparams(&before.pparams, &genesis)
                .unwrap()
                .is_none()
        );

        let mut v2_entity = Some(before.clone());
        let mut v2_delta =
            EpochTransitionV2::new(13, before.initial_pots.clone(), None, Some(100), None);
        v2_delta.apply(&mut v2_entity);

        let mut v3_entity = Some(before.clone());
        let mut v3_delta = EpochTransitionV3::new(13, before.initial_pots.clone(), None, Some(100));
        v3_delta.apply(&mut v3_entity);

        assert_eq!(
            EpochState::encode_entity(v3_entity.as_ref().unwrap()).1,
            EpochState::encode_entity(v2_entity.as_ref().unwrap()).1,
        );
        v3_delta.undo(&mut v3_entity);
        assert_eq!(
            EpochState::encode_entity(v3_entity.as_ref().unwrap()).1,
            EpochState::encode_entity(&before).1,
        );
    }

    #[test]
    fn rolling_stats_decodes_pre_direct_deposits_cbor() {
        let mut enc = minicbor::Encoder::new(Vec::new());
        enc.array(16).unwrap();
        enc.u64(1).unwrap(); // produced_utxos
        enc.u64(2).unwrap(); // consumed_utxos
        enc.u64(3).unwrap(); // gathered_fees
        enc.u64(4).unwrap(); // new_accounts
        enc.u64(5).unwrap(); // removed_accounts
        enc.u64(6).unwrap(); // withdrawals
        enc.u32(7).unwrap(); // blocks_minted
        enc.u64(8).unwrap(); // drep_deposits
        enc.u64(9).unwrap(); // proposal_deposits
        enc.u64(10).unwrap(); // drep_refunds
        enc.u64(11).unwrap(); // treasury_donations
        enc.u32(12).unwrap(); // non_overlay_blocks_minted
        enc.u64(13).unwrap(); // tx_count
        enc.encode(cbor::U128::new(14)).unwrap(); // output
        enc.u64(15).unwrap(); // first_block_slot
        enc.u64(16).unwrap(); // last_block_slot

        let decoded: RollingStats = minicbor::decode(enc.writer()).unwrap();
        assert_eq!(
            decoded,
            RollingStats {
                produced_utxos: 1,
                consumed_utxos: 2,
                gathered_fees: 3,
                new_accounts: 4,
                removed_accounts: 5,
                withdrawals: 6,
                blocks_minted: 7,
                drep_deposits: 8,
                proposal_deposits: 9,
                drep_refunds: 10,
                treasury_donations: 11,
                non_overlay_blocks_minted: 12,
                tx_count: 13,
                output: cbor::U128::new(14),
                first_block_slot: 15,
                last_block_slot: 16,
                direct_deposits: 0,
            }
        );
    }

    #[test]
    fn epoch_stats_v2_tracks_direct_deposits_across_apply_and_undo() {
        let mut entity = Some(EpochState {
            rolling: ShallowEpochValue::new(0),
            ..Default::default()
        });
        let initial = entity.clone();

        let mut first = EpochStatsUpdateV2 {
            epoch: 0,
            block_slot: 10,
            direct_deposits: 250_000,
            ..Default::default()
        };
        first.apply(&mut entity);
        assert!(first.was_new);
        assert_eq!(
            entity
                .as_ref()
                .unwrap()
                .rolling
                .unwrap_live()
                .direct_deposits,
            250_000
        );
        let after_first = entity.clone();

        let mut second = EpochStatsUpdateV2 {
            epoch: 0,
            block_slot: 20,
            direct_deposits: 750_000,
            ..Default::default()
        };
        second.apply(&mut entity);
        assert!(!second.was_new);
        assert_eq!(
            entity
                .as_ref()
                .unwrap()
                .rolling
                .unwrap_live()
                .direct_deposits,
            1_000_000
        );

        second.undo(&mut entity);
        assert_eq!(entity, after_first);
        first.undo(&mut entity);
        assert_eq!(entity, initial);
    }
}

#[cfg(test)]
#[allow(deprecated)] // prop_compose! macro expansions reference legacy
                     // EpochWrapUp/EpochTransition for back-compat tests
pub(super) mod prop_tests {
    use super::testing::{any_end_stats, any_epoch_state, any_nonces};
    use super::*;
    use crate::model::epoch_value::testing::{
        any_shallow_epoch_value, any_shallow_epoch_value_no_next,
    };
    use crate::model::pparams::testing::any_pparams_set;
    use crate::model::testing::{self as root, assert_delta_roundtrip};
    use crate::model::testing::{replay_case, ReplayCase};
    use crate::pots::testing::{any_epoch_incentives, any_pots};
    use proptest::prelude::*;

    /// One case per delta this module owns, with the fixups of the round
    /// trips below, for `model::replay_tests`. A transition crosses into
    /// Shelley half the time, so its `apply` reads the genesis.
    #[allow(deprecated)]
    pub(crate) fn replay_cases(genesis: Arc<Genesis>) -> Vec<ReplayCase> {
        let into_shelley = || {
            prop::option::of(Just(EraTransition {
                prev_version: crate::model::EraKey::from(1),
                new_version: crate::model::EraKey::from(2),
            }))
        };
        let v1_genesis = genesis.clone();

        vec![
            replay_case(
                (any_epoch_state_no_rolling_next(), any_epoch_stats_update()).prop_map(
                    |(entity, mut delta)| {
                        delta.epoch = entity.rolling.epoch().expect("generated at epoch position");
                        (Some(entity), delta)
                    },
                ),
            ),
            replay_case(
                (
                    any_epoch_state_no_rolling_next(),
                    any_epoch_stats_update_v2(),
                )
                    .prop_map(|(entity, mut delta)| {
                        delta.epoch = entity.rolling.epoch().expect("generated at epoch position");
                        (Some(entity), delta)
                    }),
            ),
            replay_case((prop::option::of(any_epoch_state()), any_nonces_update())),
            replay_case((any_epoch_state().prop_map(Some), any_pparams_update())),
            replay_case((any_epoch_state().prop_map(Some), any_epoch_wrap_up())),
            replay_case((any_epoch_state().prop_map(Some), any_epoch_wrap_up_v2())),
            replay_case((any_epoch_state().prop_map(Some), any_epoch_wrap_up_v3())),
            replay_case((any_epoch_state().prop_map(Some), any_nonce_transition())),
            replay_case(
                (any_epoch_state(), any_epoch_transition(), into_shelley()).prop_map(
                    move |(entity, mut delta, era_transition)| {
                        delta.new_pots = entity.initial_pots.clone();
                        delta.new_epoch =
                            entity.rolling.epoch().expect("generated at epoch position") + 1;
                        delta.era_transition = era_transition;
                        delta.genesis = Some(v1_genesis.clone());
                        (Some(entity), delta)
                    },
                ),
            ),
            replay_case(
                (any_epoch_state(), any_epoch_transition_v2(), into_shelley()).prop_map(
                    move |(entity, mut delta, era_transition)| {
                        delta.new_pots = entity.initial_pots.clone();
                        delta.new_epoch =
                            entity.rolling.epoch().expect("generated at epoch position") + 1;
                        delta.era_transition = era_transition;
                        delta.genesis = Some(genesis.clone());
                        (Some(entity), delta)
                    },
                ),
            ),
            replay_case((any_epoch_state(), any_epoch_transition_v3()).prop_map(
                |(entity, mut delta)| {
                    delta.new_pots = entity.initial_pots.clone();
                    delta.new_epoch =
                        entity.rolling.epoch().expect("generated at epoch position") + 1;
                    (Some(entity), delta)
                },
            )),
            replay_case((any_epoch_state().prop_map(Some), any_set_epoch_incentives())),
            replay_case((
                any_epoch_state_for_accumulate().prop_map(Some),
                any_epoch_end_accumulate(),
            )),
            replay_case((
                any_epoch_state_for_estart_accumulate().prop_map(Some),
                any_estart_accumulate(),
            )),
            replay_case((
                any_epoch_state_for_rupd_accumulate().prop_map(Some),
                any_rupd_accumulate(),
            )),
        ]
    }

    // `EpochStatsUpdate::apply` calls `rolling.live_mut` which asserts `next`
    // is None, so we need a specialized generator that keeps `rolling.next`
    // empty.
    prop_compose! {
        fn any_epoch_state_no_rolling_next()(
            number in root::any_epoch(),
            initial_pots in any_pots(),
            rolling in any_shallow_epoch_value_no_next(super::testing::any_rolling_stats().boxed()),
            pparams in any_shallow_epoch_value(any_pparams_set().boxed()),
            largest_stable_slot in root::any_slot(),
            previous_nonce_tail in prop::option::of(root::any_hash_32()),
            nonces in prop::option::of(any_nonces()),
            end in prop::option::of(any_end_stats()),
            incentives in prop::option::of(any_epoch_incentives()),
        ) -> EpochState {
            // Same lockstep rebase as `any_epoch_state`: `strict` asserts the
            // epoch values sit at the entity's current epoch.
            EpochState {
                number,
                initial_pots,
                rolling: crate::model::epoch_value::testing::rebase(rolling, number),
                pparams: crate::model::epoch_value::testing::rebase(pparams, number),
                largest_stable_slot,
                previous_nonce_tail,
                nonces,
                end,
                incentives,
                ewrap_progress: None,
                estart_progress: None,
                rupd_progress: None,
                active_stake: None,
                estart_tally: None,
                ewrap_finalized: false,
            }
        }
    }

    prop_compose! {
        fn any_epoch_stats_update()(
            epoch in root::any_epoch(),
            block_fees in root::any_lovelace(),
            utxo_delta in -1_000_000i64..1_000_000i64,
            new_accounts in 0u64..100u64,
            removed_accounts in 0u64..100u64,
            withdrawals in root::any_lovelace(),
            tx_count in 0u64..1000u64,
            output in 0u128..u128::from(u64::MAX),
            block_slot in root::any_slot(),
        ) -> EpochStatsUpdate {
            EpochStatsUpdate {
                epoch, block_fees, utxo_delta,
                new_accounts, removed_accounts, withdrawals,
                tx_count, output: cbor::U128(output), block_slot,
                ..EpochStatsUpdate::default()
            }
        }
    }

    prop_compose! {
        fn any_epoch_stats_update_v2()(
            epoch in root::any_epoch(),
            block_fees in root::any_lovelace(),
            utxo_delta in -1_000_000i64..1_000_000i64,
            new_accounts in 0u64..100u64,
            removed_accounts in 0u64..100u64,
            withdrawals in root::any_lovelace(),
            tx_count in 0u64..1000u64,
            output in 0u128..u128::from(u64::MAX),
            block_slot in root::any_slot(),
            direct_deposits in root::any_lovelace(),
        ) -> EpochStatsUpdateV2 {
            EpochStatsUpdateV2 {
                epoch, block_fees, utxo_delta,
                new_accounts, removed_accounts, withdrawals,
                tx_count, output: cbor::U128(output), block_slot,
                direct_deposits,
                ..EpochStatsUpdateV2::default()
            }
        }
    }

    prop_compose! {
        fn any_nonces_update()(
            slot in root::any_slot(),
            tail in prop::option::of(root::any_hash_32()),
            nonce_vrf_output in prop::collection::vec(any::<u8>(), 32..=32),
        ) -> NoncesUpdate {
            NoncesUpdate::new(slot, tail, nonce_vrf_output)
        }
    }

    fn any_pparams_update() -> impl Strategy<Value = PParamsUpdate> {
        Just(PParamsUpdate::new(
            crate::model::pparams::PParamsSet::default(),
        ))
    }

    prop_compose! {
        fn any_epoch_wrap_up()(
            stats in any_end_stats(),
        ) -> EpochWrapUp {
            EpochWrapUp::new(stats)
        }
    }

    #[allow(deprecated)]
    fn make_epoch_wrap_up_v2(stats: EndStats) -> EpochWrapUpV2 {
        EpochWrapUpV2::new(stats)
    }

    prop_compose! {
        #[allow(deprecated)]
        fn any_epoch_wrap_up_v2()(
            stats in any_end_stats(),
        ) -> EpochWrapUpV2 {
            make_epoch_wrap_up_v2(stats)
        }
    }

    prop_compose! {
        fn any_epoch_wrap_up_v3()(
            stats in any_end_stats(),
        ) -> EpochWrapUpV3 {
            EpochWrapUpV3::new(stats)
        }
    }

    prop_compose! {
        /// Generates an `EWrapProgress` with bounded deltas so the
        /// `end.*` fields can underflow only via a buggy `undo` (not via
        /// generator-level u64 wraparound).
        fn any_epoch_end_accumulate()(
            effective_delta in 0u64..1_000_000u64,
            unspendable_to_treasury_delta in 0u64..1_000_000u64,
            unspendable_to_reserves_delta in 0u64..1_000_000u64,
            completed_shard_index in 0u32..16u32,
            total_shards in 1u32..=16u32,
        ) -> EWrapProgress {
            EWrapProgress::new(
                effective_delta,
                unspendable_to_treasury_delta,
                unspendable_to_reserves_delta,
                completed_shard_index,
                total_shards,
            )
        }
    }

    // Entity generator that always seeds `end = Some(...)` (Ewrap's
    // invariant) and lets `ewrap_progress` vary across `None`,
    // matching, ahead, behind, and `total` mismatch — so the proptest
    // exercises both the apply-mutates and apply-skips branches.
    prop_compose! {
        fn any_epoch_state_for_accumulate()(
            mut entity in any_epoch_state(),
            progress in prop::option::of((0u32..32u32, 1u32..=32u32).prop_map(
                |(committed, total)| ShardProgress { committed, total }
            )),
            end in any_end_stats(),
        ) -> EpochState {
            entity.end = Some(end);
            entity.ewrap_progress = progress;
            entity
        }
    }

    prop_compose! {
        fn any_estart_accumulate()(
            completed_shard_index in 0u32..16u32,
            total_shards in 1u32..=16u32,
            tally in testing::any_estart_tally(),
        ) -> EStartProgress {
            EStartProgress::new(completed_shard_index, total_shards, tally)
        }
    }

    // Entity generator parallel to `any_epoch_state_for_accumulate` but for
    // the EStart-shard accumulator. Lets `estart_progress` vary across
    // `None`, matching, ahead, behind, and `total` mismatch.
    prop_compose! {
        fn any_epoch_state_for_estart_accumulate()(
            mut entity in any_epoch_state(),
            progress in prop::option::of((0u32..32u32, 1u32..=32u32).prop_map(
                |(committed, total)| ShardProgress { committed, total }
            )),
        ) -> EpochState {
            entity.estart_progress = progress;
            entity
        }
    }

    prop_compose! {
        fn any_rupd_accumulate()(
            completed_shard_index in 0u32..16u32,
            total_shards in 1u32..=16u32,
        ) -> RupdProgress {
            RupdProgress::new(completed_shard_index, total_shards)
        }
    }

    // Entity generator parallel to `any_epoch_state_for_estart_accumulate`
    // but for the RUPD-shard progress cursor. Lets `rupd_progress` vary
    // across `None`, matching, ahead, behind, and `total` mismatch.
    prop_compose! {
        fn any_epoch_state_for_rupd_accumulate()(
            mut entity in any_epoch_state(),
            progress in prop::option::of((0u32..32u32, 1u32..=32u32).prop_map(
                |(committed, total)| ShardProgress { committed, total }
            )),
        ) -> EpochState {
            entity.rupd_progress = progress;
            entity
        }
    }

    prop_compose! {
        fn any_nonce_transition()(
            next_nonce in prop::option::of(any_nonces()),
            next_slot in root::any_slot(),
        ) -> NonceTransition {
            NonceTransition::new(next_nonce, next_slot)
        }
    }

    prop_compose! {
        fn any_epoch_transition()(
            new_epoch in root::any_epoch(),
        ) -> EpochTransition {
            // new_pots is filled in by the test harness from the entity's initial_pots
            // so that `new_pots.max_supply() == entity.initial_pots.max_supply()` holds
            // (which `apply`'s debug_assert requires).
            EpochTransition::new(new_epoch, crate::pots::Pots::default(), None, None)
        }
    }

    prop_compose! {
        fn any_epoch_transition_v2()(
            new_epoch in root::any_epoch(),
            active_stake in prop::option::of(root::any_lovelace()),
        ) -> EpochTransitionV2 {
            // new_pots is filled in by the test harness from the entity's initial_pots
            // so that `new_pots.max_supply() == entity.initial_pots.max_supply()` holds
            // (which `apply`'s debug_assert requires).
            EpochTransitionV2::new(new_epoch, crate::pots::Pots::default(), None, active_stake, None)
        }
    }

    prop_compose! {
        fn any_epoch_transition_v3()(
            new_epoch in root::any_epoch(),
            migrated_pparams in prop::option::of(any_pparams_set()),
            active_stake in prop::option::of(root::any_lovelace()),
        ) -> EpochTransitionV3 {
            // new_pots is filled in by the test harness from the entity's initial_pots
            // so that `new_pots.max_supply() == entity.initial_pots.max_supply()` holds
            // (which `apply`'s debug_assert requires).
            EpochTransitionV3::new(
                new_epoch,
                crate::pots::Pots::default(),
                migrated_pparams,
                active_stake,
            )
        }
    }

    prop_compose! {
        fn any_set_epoch_incentives()(
            incentives in any_epoch_incentives(),
        ) -> SetEpochIncentives {
            SetEpochIncentives::new(incentives)
        }
    }

    proptest! {
        #[test]
        fn epoch_stats_update_roundtrip(
            entity in any_epoch_state_no_rolling_next(),
            mut delta in any_epoch_stats_update(),
        ) {
            // `apply` mutates `rolling` through `live_mut`, which asserts
            // alignment under `strict`, so the delta carries the entity's
            // epoch.
            delta.epoch = entity.rolling.epoch().expect("generated at epoch position");
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn epoch_stats_update_v2_roundtrip(
            entity in any_epoch_state_no_rolling_next(),
            mut delta in any_epoch_stats_update_v2(),
        ) {
            delta.epoch = entity.rolling.epoch().expect("generated at epoch position");
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn nonces_update_roundtrip(
            entity in prop::option::of(any_epoch_state()),
            delta in any_nonces_update(),
        ) {
            assert_delta_roundtrip(entity, delta);
        }

        #[test]
        fn pparams_update_roundtrip(
            entity in any_epoch_state(),
            delta in any_pparams_update(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn epoch_wrap_up_roundtrip(
            entity in any_epoch_state(),
            delta in any_epoch_wrap_up(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        #[allow(deprecated)]
        fn epoch_wrap_up_v2_roundtrip(
            entity in any_epoch_state(),
            delta in any_epoch_wrap_up_v2(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn epoch_wrap_up_v3_roundtrip(
            entity in any_epoch_state(),
            delta in any_epoch_wrap_up_v3(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn nonce_transition_roundtrip(
            entity in any_epoch_state(),
            delta in any_nonce_transition(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn epoch_transition_roundtrip(
            entity in any_epoch_state(),
            mut delta in any_epoch_transition(),
        ) {
            // align new_pots with the entity's initial_pots so apply's max_supply
            // consistency debug_assert holds.
            delta.new_pots = entity.initial_pots.clone();
            // `transition` asserts `new_epoch` is exactly one past the
            // entity's epoch under `strict`.
            delta.new_epoch = entity.rolling.epoch().expect("generated at epoch position") + 1;
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn epoch_transition_v2_roundtrip(
            entity in any_epoch_state(),
            mut delta in any_epoch_transition_v2(),
        ) {
            // align new_pots with the entity's initial_pots so apply's max_supply
            // consistency debug_assert holds.
            delta.new_pots = entity.initial_pots.clone();
            delta.new_epoch = entity.rolling.epoch().expect("generated at epoch position") + 1;
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn epoch_transition_v3_roundtrip(
            entity in any_epoch_state(),
            mut delta in any_epoch_transition_v3(),
        ) {
            // align new_pots with the entity's initial_pots so apply's max_supply
            // consistency debug_assert holds.
            delta.new_pots = entity.initial_pots.clone();
            delta.new_epoch = entity.rolling.epoch().expect("generated at epoch position") + 1;
            assert_delta_roundtrip(Some(entity), delta);
        }

        #[test]
        fn set_epoch_incentives_roundtrip(
            entity in any_epoch_state(),
            delta in any_set_epoch_incentives(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        /// Roundtrip across all branches of `EWrapProgress::apply` —
        /// includes entity states whose `ewrap_progress` is ahead of,
        /// behind, equal to, or `None` relative to the delta's
        /// `completed_shard_index`, plus `total_shards` mismatches. The
        /// idempotent / out-of-order / total-mismatch branches must
        /// roundtrip via the no-op `undo` path; the mutating branch must
        /// roundtrip via the captured `prev_ewrap_progress`.
        #[test]
        fn epoch_end_accumulate_roundtrip(
            entity in any_epoch_state_for_accumulate(),
            delta in any_epoch_end_accumulate(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        /// Roundtrip across all branches of `EStartProgress::apply` —
        /// includes entity states whose `estart_progress` is ahead of,
        /// behind, equal to, or `None` relative to the delta's
        /// `completed_shard_index`, plus `total_shards` mismatches.
        #[test]
        fn estart_accumulate_roundtrip(
            entity in any_epoch_state_for_estart_accumulate(),
            delta in any_estart_accumulate(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }

        /// Roundtrip across all branches of `RupdProgress::apply` —
        /// includes entity states whose `rupd_progress` is ahead of,
        /// behind, equal to, or `None` relative to the delta's
        /// `completed_shard_index`, plus `total_shards` mismatches.
        #[test]
        fn rupd_accumulate_roundtrip(
            entity in any_epoch_state_for_rupd_accumulate(),
            delta in any_rupd_accumulate(),
        ) {
            assert_delta_roundtrip(Some(entity), delta);
        }
    }

    fn tally(stake: u64, delegators: u64, live_pledge: u64) -> PoolTally {
        PoolTally {
            stake,
            delegators,
            live_pledge,
        }
    }

    /// Each shard's tally lands in the carried one exactly once: a shard
    /// applied again after it committed, or out of order, adds nothing.
    #[test]
    fn estart_progress_carries_each_shard_tally_once() {
        use dolos_core::EntityDelta as _;

        let first = PoolHash::from([1; 28]);
        let second = PoolHash::from([2; 28]);

        let shard = |index, tally| EStartProgress::new(index, 3, tally);

        let mut entity = Some(EpochState::default());

        shard(0, BTreeMap::from([(first, tally(10, 1, 10))])).apply(&mut entity);
        shard(
            1,
            BTreeMap::from([(first, tally(5, 2, 0)), (second, tally(7, 1, 0))]),
        )
        .apply(&mut entity);

        let carried = BTreeMap::from([(first, tally(15, 3, 10)), (second, tally(7, 1, 0))]);
        assert_eq!(entity.as_ref().unwrap().estart_tally, Some(carried.clone()));

        // shard 1 again, as a resumed boundary would if it replayed it
        let mut replayed = shard(1, BTreeMap::from([(first, tally(5, 2, 0))]));
        replayed.apply(&mut entity);
        assert!(!replayed.applied);

        // shard 3 cannot land before shard 2
        shard(3, BTreeMap::from([(first, tally(1, 1, 1))])).apply(&mut entity);

        let epoch = entity.unwrap();
        assert_eq!(epoch.estart_tally, Some(carried));
        assert_eq!(epoch.estart_progress.map(|x| x.committed), Some(2));
    }

    /// `EpochTransition` sets the new epoch's active stake and drops the
    /// boundary's carried tally.
    #[test]
    fn epoch_transition_sets_active_stake_and_clears_the_carry() {
        use dolos_core::EntityDelta as _;

        let mut epoch = EpochState {
            estart_tally: Some(BTreeMap::from([(PoolHash::from([1; 28]), tally(1, 1, 1))])),
            active_stake: Some(3),
            ..Default::default()
        };
        epoch.rolling.reset(Some(RollingStats::default()));
        epoch.pparams.reset(Some(PParamsSet::default()));

        let mut entity = Some(epoch);
        let new_pots = entity.as_ref().unwrap().initial_pots.clone();

        EpochTransitionV3::new(1, new_pots, None, Some(42)).apply(&mut entity);

        let epoch = entity.unwrap();
        assert_eq!(epoch.active_stake, Some(42));
        assert_eq!(epoch.estart_tally, None);
    }

    /// EWRAP finalize marks itself done and `EpochTransition` clears the mark
    /// for the next boundary; each undo puts back what it found.
    #[test]
    fn ewrap_finalize_marks_itself_done_until_the_transition() {
        use dolos_core::EntityDelta as _;

        let mut epoch = EpochState::default();
        epoch.rolling.reset(Some(RollingStats::default()));
        epoch.pparams.reset(Some(PParamsSet::default()));

        let mut entity = Some(epoch);
        let finalized = |entity: &Option<EpochState>| entity.as_ref().unwrap().ewrap_finalized;

        let mut wrapup = EpochWrapUpV3::new(EndStats::default());
        wrapup.apply(&mut entity);
        assert!(finalized(&entity));

        let new_pots = entity.as_ref().unwrap().initial_pots.clone();
        let mut transition = EpochTransitionV3::new(1, new_pots, None, None);
        transition.apply(&mut entity);
        assert!(!finalized(&entity));

        transition.undo(&mut entity);
        assert!(finalized(&entity));

        wrapup.undo(&mut entity);
        assert!(!finalized(&entity));
    }
}
