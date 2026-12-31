//! Batch processing types for block roll work units.
//!
//! This module contains the types used to batch and process blocks during
//! the "roll" phase of chain synchronization.

use std::{
    collections::{HashMap, HashSet},
    ops::RangeInclusive,
};

use itertools::Itertools as _;
use rayon::prelude::*;

use crate::consensus::ConsensusError;
use crate::indexes::CardanoIndexDeltaBuilder;
use crate::{
    CardanoDelta, CardanoEntity, CardanoLogic, OwnedMultiEraBlock, OwnedMultiEraOutput,
    SingletonEntity,
};
use dolos_core::{
    save_entity_at, ArchiveIndexDelta, ArchiveStore, ArchiveWriter as _, Block as _, BlockSlot,
    BrokenInvariant, ChainError, ChainPoint, Domain, DomainError, EntityDelta, EntityMap,
    InvariantViolation, LogValue, NsKey, RawBlock, RawUtxoMap, StateError, StateStore,
    StateWriter as _, TxoRef, UtxoIndexDelta, UtxoSetDelta, WalStore as _,
};

/// Container for entity deltas computed during block processing.
#[derive(Debug, Default)]
pub struct WorkDeltas {
    pub entities: HashMap<NsKey, Vec<CardanoDelta>>,
}

impl WorkDeltas {
    pub fn add_for_entity(&mut self, delta: impl Into<CardanoDelta>) {
        let delta = delta.into();
        let key = delta.key();
        let group = self.entities.entry(key).or_default();
        group.push(delta);
    }

    /// Apply queued deltas for a singleton entity and write the result.
    ///
    /// Namespace streams only visit rows that already exist, so a delta
    /// that must *create* its entity (e.g. `GovGenesisInit` at the Conway
    /// boundary) would be dropped silently. This path reads the fixed key
    /// directly and applies against `None` when the row is absent.
    ///
    /// Returns the post-apply entity so callers can refresh cached
    /// copies; `None` when no deltas were queued.
    pub fn apply_singleton<E, S>(
        &mut self,
        state: &S,
        writer: &S::Writer,
    ) -> Result<Option<E>, ChainError>
    where
        E: SingletonEntity + Into<CardanoEntity>,
        CardanoEntity: Into<Option<E>>,
        S: StateStore,
    {
        let key = E::ns_key();

        let Some(to_apply) = self.entities.remove(&key) else {
            return Ok(None);
        };

        let mut entity: Option<CardanoEntity> = state.read_entity_typed::<E>(&())?.map(Into::into);

        for mut delta in to_apply {
            delta.apply(&mut entity);
        }

        save_entity_at(writer, &key, entity.as_ref())?;

        Ok(entity.and_then(Into::into))
    }
}

/// A single block with its computed deltas.
pub struct WorkBlock {
    pub block: OwnedMultiEraBlock,

    // computed afterwards
    pub deltas: WorkDeltas,
    pub utxo_delta: Option<UtxoSetDelta>,
}

impl WorkBlock {
    pub fn new(block: OwnedMultiEraBlock) -> Self {
        Self {
            block,
            deltas: WorkDeltas::default(),
            utxo_delta: None,
        }
    }

    pub fn slot(&self) -> BlockSlot {
        self.block.slot()
    }

    pub fn decoded(&self) -> &OwnedMultiEraBlock {
        &self.block
    }

    pub fn raw(&self) -> RawBlock {
        self.block.raw()
    }

    pub fn depends_on(&self, loaded: &mut RawUtxoMap) -> Vec<TxoRef> {
        self.block.depends_on(loaded)
    }

    pub fn point(&self) -> ChainPoint {
        let decoded = self.decoded();
        let slot = decoded.slot();
        let hash = decoded.hash();
        ChainPoint::Specific(slot, hash)
    }
}

/// A batch of blocks to be processed together.
#[derive(Default)]
pub struct WorkBatch {
    pub blocks: Vec<WorkBlock>,
    pub utxos: RawUtxoMap,
    pub utxos_decoded: HashMap<TxoRef, OwnedMultiEraOutput>,

    entities: EntityMap<CardanoEntity>,

    // index halves, built once by `build_index_deltas` and committed by
    // `commit_state` (live-UTxO tags) and `commit_archive` (archive tags and
    // exact lookups)
    utxo_index_delta: Option<UtxoIndexDelta>,
    archive_index_deltas: Option<Vec<ArchiveIndexDelta>>,

    // internal checks
    is_sorted: bool,
    applied: bool,
}

impl WorkBatch {
    pub fn for_single_block(block: WorkBlock) -> Self {
        let mut batch = Self::default();
        batch.add_work(block);
        batch.is_sorted = true;
        batch
    }

    pub fn sort_by_slot(&mut self) {
        self.blocks.sort_by_key(|x| x.block.slot());
        self.is_sorted = true;
    }

    pub fn add_work(&mut self, work: WorkBlock) {
        self.blocks.push(work);
        self.is_sorted = false;
    }

    pub fn iter_blocks(&self) -> impl Iterator<Item = &OwnedMultiEraBlock> {
        self.blocks.iter().map(|x| &x.block)
    }

    fn compile_all_entity_keys(&self) -> impl Iterator<Item = &NsKey> {
        self.blocks
            .iter()
            .flat_map(|x| x.deltas.entities.keys())
            .unique()
    }

    pub fn first_point(&self) -> ChainPoint {
        self.blocks.first().unwrap().point()
    }

    pub fn first_slot(&self) -> BlockSlot {
        let point = self.first_point();
        point.slot()
    }

    pub fn last_slot(&self) -> BlockSlot {
        self.blocks.last().unwrap().slot()
    }

    pub fn last_point(&self) -> ChainPoint {
        self.blocks.last().unwrap().point()
    }

    /// Verify that the batch forms a contiguous chain extending from the
    /// persisted state cursor — the apply-side integrity guard. Folds
    /// [`consensus::check_extension`](crate::consensus) over the blocks
    /// starting from `cursor` (or `Origin` when unset) and advancing the
    /// tip after each block, so intra-batch links are validated too.
    ///
    /// Must be called after [`sort_by_slot`](Self::sort_by_slot).
    pub fn check_continuity(&self, cursor: Option<&ChainPoint>) -> Result<(), ConsensusError> {
        debug_assert!(
            self.is_sorted,
            "check_continuity must run after sort_by_slot"
        );

        let mut tip = cursor.cloned().unwrap_or(ChainPoint::Origin);

        for block in &self.blocks {
            let view = block.block.view();
            crate::consensus::check_extension(&tip, view.slot(), view.header().previous_hash())?;
            tip = ChainPoint::Specific(view.slot(), view.hash());
        }

        Ok(())
    }

    #[allow(dead_code)]
    fn range(&self) -> RangeInclusive<BlockSlot> {
        debug_assert!(!self.blocks.is_empty());

        let start = self.first_slot();
        let end = self.last_slot();

        start..=end
    }

    pub fn load_utxos<D>(&mut self, domain: &D) -> Result<(), DomainError>
    where
        D: Domain<Chain = CardanoLogic>,
    {
        // TODO: paralelize in chunks (#1040)

        let all_refs: Vec<_> = self
            .blocks
            .iter()
            .flat_map(|x| x.depends_on(&mut self.utxos))
            .unique()
            .collect();

        let inputs: HashMap<_, _> = domain.state().get_utxos(all_refs)?.into_iter().collect();

        self.utxos.extend(inputs);

        Ok(())
    }

    pub fn decode_utxos(&mut self) -> Result<(), DomainError> {
        let pairs: Vec<_> = self
            .utxos
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        let decoded: HashMap<_, _> = pairs
            .par_chunks(100)
            .flatten_iter()
            .map(|(k, v)| {
                OwnedMultiEraOutput::decode(v.clone())
                    .map(|x| (k.clone(), x))
                    .map_err(ChainError::from)
            })
            .collect::<Result<_, ChainError>>()?;

        self.utxos_decoded = decoded;

        Ok(())
    }

    pub fn commit_wal<D>(&self, domain: &D) -> Result<(), DomainError>
    where
        D: Domain<Chain = CardanoLogic, EntityDelta = CardanoDelta>,
    {
        debug_assert!(self.is_sorted);
        debug_assert!(
            self.applied,
            "commit_wal must run after apply_entities so deltas carry prev_* undo state"
        );

        let mut entries = Vec::new();

        for block in self.blocks.iter() {
            let point = block.point();
            let raw = block.raw();
            let delta = block.deltas.entities.values().flatten().cloned().collect();

            let value = LogValue {
                block: (*raw).clone(),
                delta,
                inputs: self.utxos.clone(),
            };

            entries.push((point.clone(), value));
        }

        domain.wal().append_entries(entries)?;

        Ok(())
    }

    const LOAD_CHUNK_SIZE: usize = 100;

    /// Loads the entities involved in a batch of deltas
    ///
    /// This methods is a fancy way of loading required entities for a batch of
    /// deltas. It optimizes the process by organizing read operations in chunks
    /// that execute in parallel using Rayon. The assumption is that the storage
    /// backend supports concurrent reads (eg: Redb).
    ///
    /// Chunks are defined by sorting the entity keys grouping by namespace. The
    /// assumption is that the storage backend will benefit from loading keys
    /// that are close to each other (eg: disk block reads)
    pub fn load_entities<D>(&mut self, domain: &D) -> Result<(), StateError>
    where
        D: Domain<Chain = CardanoLogic, Entity = CardanoEntity>,
    {
        // TODO: semantics for starting a read transaction

        let mut keys: Vec<_> = self.compile_all_entity_keys().cloned().collect();

        keys.sort();

        let result = keys
            .par_chunks(Self::LOAD_CHUNK_SIZE)
            .map(|chunk| dolos_core::state::load_entity_chunk::<D>(chunk, domain.state()))
            .try_reduce(EntityMap::new, |mut acc, x| {
                acc.extend(x);
                Ok(acc)
            })?;

        self.entities.extend(result);

        Ok(())
    }

    /// Check entity preconditions for every queued roll delta before `apply`
    /// runs, returning a typed error instead of panicking inside `apply`.
    ///
    /// Must be called after [`sort_by_slot`](Self::sort_by_slot) and
    /// [`load_entities`](Self::load_entities).
    pub fn validate_entities(&self) -> Result<(), ChainError> {
        debug_assert!(
            self.is_sorted,
            "validate_entities must run after sort_by_slot"
        );

        let mut created: HashSet<&NsKey> = HashSet::new();

        for block in &self.blocks {
            for (key, deltas) in &block.deltas.entities {
                let mut exists: Option<bool> = None;

                for delta in deltas {
                    match delta {
                        CardanoDelta::ControlledAmountInc(_)
                        | CardanoDelta::StakeRegistration(_)
                        | CardanoDelta::DRepRegistration(_) => {
                            if exists != Some(true) {
                                exists = Some(true);
                                if !self.entities.get(key).is_some_and(Option::is_some) {
                                    created.insert(key);
                                }
                            }
                        }
                        CardanoDelta::ControlledAmountDec(_)
                        | CardanoDelta::StakeDelegation(_)
                        | CardanoDelta::VoteDelegation(_)
                        | CardanoDelta::StakeDeregistration(_)
                        | CardanoDelta::WithdrawalInc(_)
                        | CardanoDelta::DirectDeposit(_)
                        | CardanoDelta::DRepUnRegistration(_)
                        | CardanoDelta::CommitteeAuth(_)
                        | CardanoDelta::CommitteeResign(_)
                        | CardanoDelta::GovDormancyReset(_) => {
                            let is_present = *exists.get_or_insert_with(|| {
                                self.entities.get(key).is_some_and(Option::is_some)
                                    || created.contains(key)
                            });
                            if !is_present {
                                return Err(StateError::InvariantViolation(
                                    InvariantViolation::EntityNotFound(key.clone()),
                                )
                                .into());
                            }
                        }
                        CardanoDelta::MintedBlocksInc(d) => {
                            if let Some(Some(CardanoEntity::PoolState(pool))) =
                                self.entities.get(key)
                            {
                                if !pool.snapshot.is_at_epoch(d.epoch) {
                                    return Err(ChainError::PoolSnapshotLagging {
                                        pool: hex::encode(d.operator),
                                        pool_epoch: pool.snapshot.epoch(),
                                        current_epoch: d.epoch,
                                    });
                                }
                            }
                        }
                        CardanoDelta::EpochStatsUpdate(_) | CardanoDelta::EpochStatsUpdateV2(_) => {
                            match self.entities.get(key).and_then(Option::as_ref) {
                                Some(CardanoEntity::EpochState(epoch)) => {
                                    if epoch.rolling.next().is_some() {
                                        return Err(BrokenInvariant::InvalidEpochState.into());
                                    }
                                }
                                None => return Err(ChainError::NoActiveEpoch),
                                _ => {}
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        Ok(())
    }

    pub fn apply_entities(&mut self) -> Result<(), StateError> {
        for block in self.blocks.iter_mut() {
            for (key, entity) in self.entities.iter_mut() {
                let to_apply = block.deltas.entities.get_mut(key);

                if let Some(to_apply) = to_apply {
                    // Deltas are applied in their natural order from block traversal.
                    // This matches the Haskell ledger which processes certificates
                    // sequentially in the order they appear (no priority logic).
                    for delta in to_apply {
                        delta.apply(entity);
                    }
                }
            }
        }

        self.applied = true;

        Ok(())
    }

    pub fn commit_state<D>(&mut self, domain: &D) -> Result<(), DomainError>
    where
        D: Domain<Chain = CardanoLogic>,
    {
        let writer = domain.state().start_writer()?;

        for (key, entity) in self.entities.iter() {
            save_entity_at(&writer, key, entity.as_ref())?;
        }

        // TODO: we treat the UTxO set differently due to tech-debt. We should migrate
        // this into the entity system. (#1042)
        for block in self.blocks.iter() {
            if let Some(utxo_delta) = &block.utxo_delta {
                writer.apply_utxoset(utxo_delta)?;
            }
        }

        self.build_index_deltas();
        let utxo_index_delta = self
            .utxo_index_delta
            .as_ref()
            .expect("build_index_deltas fills the utxo half");
        writer.apply_utxo_tags(utxo_index_delta)?;

        writer.set_cursor(self.last_point())?;

        writer.commit()?;

        Ok(())
    }

    /// Write the batch's blocks and, in the same commit, the index entries
    /// they project: the archive tags and the exact lookups.
    pub fn commit_archive<D>(&mut self, domain: &D) -> Result<(), DomainError>
    where
        D: Domain<Chain = CardanoLogic>,
    {
        let writer = domain.archive().start_writer()?;

        for block in self.blocks.iter() {
            let point = block.point();
            let raw = block.raw();

            writer.apply(&point, &raw)?;
        }

        self.build_index_deltas();
        let archive_index_deltas = self
            .archive_index_deltas
            .as_deref()
            .expect("build_index_deltas fills the archive half");
        writer.apply_index(archive_index_deltas)?;

        writer.commit()?;

        Ok(())
    }

    /// The archive index entries the batch commits, once they are built.
    pub fn archive_index_deltas(&self) -> &[ArchiveIndexDelta] {
        self.archive_index_deltas.as_deref().unwrap_or_default()
    }

    /// Build both index halves for this batch, once.
    ///
    /// The live-UTxO tags follow each block's `utxo_delta`; the archive
    /// entries come from the already decoded block. Idempotent: the halves are
    /// cached on the batch for `commit_state` and `commit_archive`, whichever
    /// runs first.
    fn build_index_deltas(&mut self) {
        if self.utxo_index_delta.is_some() {
            return;
        }

        let mut builder = CardanoIndexDeltaBuilder::new();

        for work_block in self.blocks.iter() {
            if let Some(utxo_delta) = &work_block.utxo_delta {
                builder.add_utxo_tags_from_delta(utxo_delta);
            }

            // Archive indexes (shared logic)
            builder.index_block(work_block.block.view(), &self.utxos_decoded);
        }

        let (utxo, archive) = builder.into_parts();

        self.utxo_index_delta = Some(utxo);
        self.archive_index_deltas = Some(archive);
    }
}

#[cfg(test)]
mod tests {
    use dolos_testing::blocks::make_conway_block;
    use pallas::ledger::primitives::{
        conway::{DRep, RationalNumber},
        StakeCredential,
    };

    use super::*;
    #[allow(deprecated)]
    use crate::EpochStatsUpdate;
    use crate::{
        ControlledAmountDec, ControlledAmountInc, DRepExpiry, DRepRegistration, DRepUnRegistration,
        DirectDeposit, EpochState, EpochStatsUpdateV2, EpochValue, MintedBlocksInc, PoolHash,
        PoolParams, PoolSnapshot, PoolState, RollingStats, ShallowEpochValue, StakeDelegation,
        StakeDeregistration, StakeRegistration, VoteDelegation, WithdrawalInc,
    };

    fn empty_batch_with_deltas(slot: u64, deltas: Vec<CardanoDelta>) -> WorkBatch {
        let (_, raw) = make_conway_block(slot);
        let mut block = WorkBlock::new(OwnedMultiEraBlock::decode(raw).unwrap());
        for delta in deltas {
            block.deltas.add_for_entity(delta);
        }
        WorkBatch::for_single_block(block)
    }

    #[test]
    fn validate_entities_rejects_missing_account_and_drep_and_allows_intra_batch_creation() {
        let cred = StakeCredential::AddrKeyhash([0x11; 28].into());
        let drep = DRep::Key([0x22; 28].into());
        let pool: PoolHash = [0x33; 28].into();

        let missing_cases: Vec<CardanoDelta> = vec![
            ControlledAmountDec::new(cred.clone(), false, 100).into(),
            StakeDelegation::new(cred.clone(), pool, 1).into(),
            VoteDelegation::new(cred.clone(), drep.clone(), 10, 0, 1).into(),
            StakeDeregistration::new(cred.clone(), 10, 1).into(),
            WithdrawalInc::new(cred.clone(), 50).into(),
            DirectDeposit::new(cred.clone(), 25).into(),
            DRepUnRegistration::new(drep.clone(), 10, 0).into(),
        ];

        for delta in missing_cases {
            let key = delta.key();
            let mut batch = empty_batch_with_deltas(10, vec![delta]);
            batch.entities.insert(key.clone(), None);

            let err = batch.validate_entities().unwrap_err();
            assert!(
                matches!(
                    err,
                    ChainError::StateError(StateError::InvariantViolation(
                        InvariantViolation::EntityNotFound(ref k)
                    )) if k == &key
                ),
                "expected EntityNotFound({key}), got {err:?}"
            );
        }

        // Intra-batch registration before delegation/unregistration succeeds.
        let mut batch = empty_batch_with_deltas(
            10,
            vec![
                StakeRegistration::new(cred.clone(), 10, 1, 2_000_000).into(),
                StakeDelegation::new(cred.clone(), pool, 1).into(),
                DirectDeposit::new(cred.clone(), 25).into(),
                ControlledAmountInc::new(cred.clone(), false, 100, 1).into(),
                ControlledAmountDec::new(cred.clone(), false, 50).into(),
                DRepRegistration::new(drep.clone(), 10, 0, 500_000_000, DRepExpiry::new(20, 1))
                    .into(),
                DRepUnRegistration::new(drep.clone(), 10, 1).into(),
            ],
        );
        for key in batch.compile_all_entity_keys().cloned().collect::<Vec<_>>() {
            batch.entities.insert(key, None);
        }
        batch.validate_entities().unwrap();
    }

    #[test]
    fn validate_entities_rejects_lagging_pool_and_mid_boundary_epoch_state() {
        let operator: PoolHash = [0x44; 28].into();
        let mint = CardanoDelta::from(MintedBlocksInc {
            operator,
            count: 1,
            epoch: 3,
        });
        let key = mint.key();
        let mut batch = empty_batch_with_deltas(30, vec![mint]);
        batch.entities.insert(
            key,
            Some(
                PoolState {
                    operator,
                    snapshot: EpochValue::with_live(
                        2,
                        PoolSnapshot {
                            is_retired: false,
                            is_new: false,
                            blocks_minted: 0,
                            params: PoolParams {
                                vrf_keyhash: [0u8; 32].into(),
                                pledge: 0,
                                cost: 0,
                                margin: RationalNumber {
                                    numerator: 0,
                                    denominator: 1,
                                },
                                reward_account: vec![],
                                pool_owners: vec![],
                                relays: vec![],
                                pool_metadata: None,
                            },
                            stake: None,
                            delegators: None,
                            live_pledge: None,
                        },
                    ),
                    retiring_epoch: None,
                    deposit: 0,
                    calidus: None,
                }
                .into(),
            ),
        );
        let err = batch.validate_entities().unwrap_err();
        assert!(matches!(
            err,
            ChainError::PoolSnapshotLagging {
                pool_epoch: Some(2),
                current_epoch: 3,
                ..
            }
        ));

        let mut rolling = ShallowEpochValue::with_live(3, RollingStats::default());
        rolling.schedule(3, Some(RollingStats::default()));
        #[allow(deprecated)]
        let stats_cases = [
            CardanoDelta::from(EpochStatsUpdateV2 {
                epoch: 3,
                ..Default::default()
            }),
            CardanoDelta::from(EpochStatsUpdate {
                epoch: 3,
                ..Default::default()
            }),
        ];
        for stats in stats_cases {
            let key = stats.key();
            let mut batch = empty_batch_with_deltas(30, vec![stats.clone()]);
            batch.entities.insert(
                key.clone(),
                Some(
                    EpochState {
                        number: 3,
                        rolling: rolling.clone(),
                        ..Default::default()
                    }
                    .into(),
                ),
            );
            let err = batch.validate_entities().unwrap_err();
            assert!(matches!(
                err,
                ChainError::BrokenInvariant(BrokenInvariant::InvalidEpochState)
            ));

            let mut batch = empty_batch_with_deltas(30, vec![stats]);
            batch.entities.insert(key, None);
            let err = batch.validate_entities().unwrap_err();
            assert!(matches!(err, ChainError::NoActiveEpoch));
        }
    }

    #[test]
    fn validate_entities_tracks_creation_across_blocks_in_slot_order() {
        fn block_with(slot: u64, deltas: Vec<CardanoDelta>) -> WorkBlock {
            let (_, raw) = make_conway_block(slot);
            let mut block = WorkBlock::new(OwnedMultiEraBlock::decode(raw).unwrap());
            for delta in deltas {
                block.deltas.add_for_entity(delta);
            }
            block
        }

        let reg_cred = StakeCredential::AddrKeyhash([0x11; 28].into());
        let inc_cred = StakeCredential::AddrKeyhash([0x22; 28].into());
        let drep = DRep::Key([0x33; 28].into());
        let pool: PoolHash = [0x44; 28].into();

        // Created in slot 10 and used in slot 30 (with an intervening block at slot
        // 20). Add blocks out of slot order to confirm sorting establishes
        // creation order.
        let mut batch = WorkBatch::default();
        batch.add_work(block_with(
            30,
            vec![
                StakeDelegation::new(reg_cred.clone(), pool, 1).into(),
                ControlledAmountDec::new(inc_cred.clone(), false, 50).into(),
                DRepUnRegistration::new(drep.clone(), 30, 1).into(),
            ],
        ));
        batch.add_work(block_with(20, vec![]));
        batch.add_work(block_with(
            10,
            vec![
                StakeRegistration::new(reg_cred.clone(), 10, 1, 2_000_000).into(),
                ControlledAmountInc::new(inc_cred.clone(), false, 100, 1).into(),
                DRepRegistration::new(drep.clone(), 10, 1, 500_000_000, DRepExpiry::new(20, 1))
                    .into(),
            ],
        ));
        batch.sort_by_slot();
        for key in batch.compile_all_entity_keys().cloned().collect::<Vec<_>>() {
            batch.entities.insert(key, None);
        }
        batch.validate_entities().unwrap();

        // Used in slot 10 before slot 20 creates it fails with EntityNotFound.
        let late_cases: Vec<(CardanoDelta, CardanoDelta)> = vec![
            (
                StakeDelegation::new(reg_cred.clone(), pool, 1).into(),
                StakeRegistration::new(reg_cred, 20, 1, 2_000_000).into(),
            ),
            (
                DRepUnRegistration::new(drep.clone(), 10, 1).into(),
                DRepRegistration::new(drep, 20, 1, 500_000_000, DRepExpiry::new(20, 1)).into(),
            ),
        ];

        for (use_first, create_later) in late_cases {
            let key = use_first.key();
            let mut batch = WorkBatch::default();
            batch.add_work(block_with(20, vec![create_later]));
            batch.add_work(block_with(10, vec![use_first]));
            batch.sort_by_slot();
            batch.entities.insert(key.clone(), None);

            let err = batch.validate_entities().unwrap_err();
            assert!(
                matches!(
                    err,
                    ChainError::StateError(StateError::InvariantViolation(
                        InvariantViolation::EntityNotFound(ref k)
                    )) if k == &key
                ),
                "expected EntityNotFound({key}), got {err:?}"
            );
        }
    }
}
