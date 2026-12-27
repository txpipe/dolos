//! Active metadata anchors at a ledger cut or state snapshot.
//!
//! [`active_anchors`] returns the exact active set defined by the
//! `cardano.anchors` profile at the cut that opens an epoch, consulting the
//! archive for DRep certificates because `DRepObservationState` retains
//! cleared anchors. [`candidate_anchors`] reads state alone for nodes whose
//! archive may be pruned and returns a superset that must not be used to
//! publish.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use dolos_core::{
    keys, ArchiveError, ArchiveStore, BlockBody, BlockHash, BlockSlot, ChainPoint, StateError,
    StateStore,
};
use pallas::ledger::{
    primitives::{conway::Anchor, Epoch},
    traverse::MultiEraBlock,
};

use crate::{
    indexes::{drep_cert_of, CardanoArchiveIndexExt as _, DRepCert},
    DRepKey, DRepObservationState, DRepState, PoolState, ProposalState,
};

/// Active metadata anchors grouped by entity kind.
///
/// Each map keys an anchor's 32-byte blake2b-256 hash to the URLs registered
/// for it on chain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActiveAnchors {
    pub pools: BTreeMap<[u8; 32], BTreeSet<String>>,
    pub dreps: BTreeMap<[u8; 32], BTreeSet<String>>,
    pub proposals: BTreeMap<[u8; 32], BTreeSet<String>>,
}

/// Failure while reading active metadata anchors from state and archive.
#[derive(Debug, thiserror::Error)]
pub enum AnchorsError {
    #[error(transparent)]
    State(#[from] StateError),

    #[error(transparent)]
    Archive(#[from] ArchiveError),

    #[error("the block at slot {slot} does not decode: {source}")]
    BlockDecode {
        slot: BlockSlot,
        #[source]
        source: pallas::ledger::traverse::Error,
    },

    #[error("state cursor at slot {slot} has no block hash")]
    UnanchoredCursor { slot: BlockSlot },

    #[error("archive does not hold the state cursor block at slot {slot} ({hash})")]
    MissingCursorBlock { slot: BlockSlot, hash: BlockHash },

    #[error("archive holds no certificate for DRep {drep}")]
    MissingDRepCertificate { drep: DRepKey },
}

/// Exact active metadata anchors at the cut that opens `epoch`.
///
/// - **Pools**: metadata anchor of `live()`'s parameters for every pool whose
///   `live()` is not retired (retiring pools are included; scheduled
///   re-registrations in `next()` are ignored; hashes not 32 bytes long add
///   nothing).
/// - **DReps**: latest valid lifecycle certificate (registration, update, or
///   deregistration) from the archive for each registered DRep whose
///   observation carries an anchor, ordered by slot, transaction, and
///   certificate index. Expired DReps are included. Missing archive
///   certificates are an error, never guessed from observations.
/// - **Proposals**: procedure anchor of every proposal with
///   `is_unresolved_at_close(epoch)` (the constitution anchor inside a
///   new-constitution action is not read).
///
/// When `state` carries a cursor, it must be `Origin` or a specific block
/// present in `archive` with the same hash; an unanchored `ChainPoint::Slot`
/// or a lagging/mismatched archive is an error.
pub fn active_anchors<S: StateStore, A: ArchiveStore>(
    state: &S,
    archive: &A,
    epoch: Epoch,
) -> Result<ActiveAnchors, AnchorsError> {
    let bound = verify_archive_cursor(state, archive)?;
    let pools = collect_pool_anchors(state)?;
    let dreps = resolve_drep_anchors(state, archive, bound)?;
    let proposals = collect_proposal_anchors(state, epoch)?;

    Ok(ActiveAnchors {
        pools,
        dreps,
        proposals,
    })
}

/// Candidate metadata anchors derived from state alone, for nodes whose
/// archive may be pruned.
///
/// Pools and proposals match [`active_anchors`]. DReps are those not
/// `is_unregistered()` with the anchor stored in `DRepObservationState`.
///
/// This is a **superset** of [`active_anchors`]: it additionally includes
/// DReps whose latest update cleared their anchor, DReps re-registered
/// without an anchor after an earlier registration carried one, and DReps
/// registered and deregistered in the same transaction. It is intended for
/// cache lookups and **must not be used to publish** an anchors snapshot.
pub fn candidate_anchors<S: StateStore>(
    state: &S,
    epoch: Epoch,
) -> Result<ActiveAnchors, StateError> {
    let pools = collect_pool_anchors(state)?;
    let proposals = collect_proposal_anchors(state, epoch)?;

    let mut dreps: BTreeMap<[u8; 32], BTreeSet<String>> = BTreeMap::new();

    for (_, anchor) in collect_drep_candidates(state)? {
        dreps
            .entry(*anchor.content_hash)
            .or_default()
            .insert(anchor.url);
    }

    Ok(ActiveAnchors {
        pools,
        dreps,
        proposals,
    })
}

fn collect_pool_anchors<S: StateStore>(
    state: &S,
) -> Result<BTreeMap<[u8; 32], BTreeSet<String>>, StateError> {
    let mut pools: BTreeMap<[u8; 32], BTreeSet<String>> = BTreeMap::new();

    for row in state.iter_entities_typed::<PoolState>(None)? {
        let (_, pool) = row?;

        let Some(live) = pool.snapshot.live() else {
            continue;
        };

        if live.is_retired {
            continue;
        }

        let Some(metadata) = &live.params.pool_metadata else {
            continue;
        };

        let Ok(hash): Result<[u8; 32], _> = metadata.hash.as_slice().try_into() else {
            continue;
        };

        pools.entry(hash).or_default().insert(metadata.url.clone());
    }

    Ok(pools)
}

fn collect_proposal_anchors<S: StateStore>(
    state: &S,
    epoch: Epoch,
) -> Result<BTreeMap<[u8; 32], BTreeSet<String>>, StateError> {
    let mut proposals: BTreeMap<[u8; 32], BTreeSet<String>> = BTreeMap::new();

    for row in state.iter_entities_typed::<ProposalState>(None)? {
        let (_, proposal) = row?;

        if !proposal.is_unresolved_at_close(epoch) {
            continue;
        }

        let Some(anchor) = &proposal.anchor else {
            continue;
        };

        proposals
            .entry(*anchor.content_hash)
            .or_default()
            .insert(anchor.url.clone());
    }

    Ok(proposals)
}

fn collect_drep_candidates<S: StateStore>(state: &S) -> Result<Vec<(DRepKey, Anchor)>, StateError> {
    let mut keys = Vec::new();

    for row in state.iter_entities_typed::<DRepState>(None)? {
        let (key, drep) = row?;

        if drep.is_unregistered() {
            continue;
        }

        keys.push(key);
    }

    if keys.is_empty() {
        return Ok(Vec::new());
    }

    let key_refs: Vec<&DRepKey> = keys.iter().collect();
    let observations = state.read_entities_typed::<DRepObservationState>(&key_refs)?;

    let mut out = Vec::new();

    for (key, obs) in keys.into_iter().zip(observations) {
        if let Some(anchor) = obs.and_then(|o| o.anchor) {
            out.push((key, anchor));
        }
    }

    Ok(out)
}

enum ArchiveBound {
    Unbounded,
    AtCursor {
        slot: BlockSlot,
        bodies: Vec<BlockBody>,
    },
}

fn verify_archive_cursor<S: StateStore, A: ArchiveStore>(
    state: &S,
    archive: &A,
) -> Result<ArchiveBound, AnchorsError> {
    match state.read_cursor()? {
        None | Some(ChainPoint::Origin) => Ok(ArchiveBound::Unbounded),
        Some(ChainPoint::Slot(slot)) => Err(AnchorsError::UnanchoredCursor { slot }),
        Some(ChainPoint::Specific(slot, hash)) => {
            let mut bodies = archive.get_blocks_by_slot(&slot)?;

            let mut matched = None;
            for (idx, body) in bodies.iter().enumerate() {
                let block = MultiEraBlock::decode(body)
                    .map_err(|source| AnchorsError::BlockDecode { slot, source })?;
                if block.hash() == hash {
                    matched = Some(idx);
                    break;
                }
            }

            let Some(idx) = matched else {
                return Err(AnchorsError::MissingCursorBlock { slot, hash });
            };

            bodies.truncate(idx + 1);
            Ok(ArchiveBound::AtCursor { slot, bodies })
        }
    }
}

fn resolve_drep_anchors<S: StateStore, A: ArchiveStore>(
    state: &S,
    archive: &A,
    bound: ArchiveBound,
) -> Result<BTreeMap<[u8; 32], BTreeSet<String>>, AnchorsError> {
    let candidates = collect_drep_candidates(state)?;

    if candidates.is_empty() {
        return Ok(BTreeMap::new());
    }

    let (end, mut cursor_bodies) = match bound {
        ArchiveBound::Unbounded => (BlockSlot::MAX, None),
        ArchiveBound::AtCursor { slot, bodies } => (slot, Some((slot, bodies))),
    };

    // Drain a descending slot worklist so each slot is read and decoded at
    // most once, even when multiple DReps fall back past shared invalid txs.
    let mut worklist: BTreeMap<BlockSlot, Vec<DRepKey>> = BTreeMap::new();

    for (drep, _) in candidates {
        let key_bytes = keys::encode(&drep);
        let latest_slot = archive
            .slots_by_drep_certs(&key_bytes, 0, end)?
            .next_back()
            .transpose()?;

        let Some(slot) = latest_slot else {
            return Err(AnchorsError::MissingDRepCertificate { drep });
        };

        worklist.entry(slot).or_default().push(drep);
    }

    let mut anchors: BTreeMap<[u8; 32], BTreeSet<String>> = BTreeMap::new();

    while let Some((slot, dreps)) = worklist.pop_last() {
        let bodies = match cursor_bodies.take_if(|(cursor_slot, _)| *cursor_slot == slot) {
            Some((_, bodies)) => bodies,
            None => archive.get_blocks_by_slot(&slot)?,
        };

        if bodies.is_empty() {
            let drep = dreps.into_iter().next().expect("slot bucket is non-empty");
            return Err(AnchorsError::MissingDRepCertificate { drep });
        }

        let targets: HashSet<DRepKey> = dreps.iter().cloned().collect();
        let mut found = latest_certs_in_slot(slot, &bodies, &targets)?;

        for drep in dreps {
            match found.remove(&drep) {
                Some(DRepCert::Registration(Some(anchor)) | DRepCert::Update(Some(anchor))) => {
                    anchors
                        .entry(*anchor.content_hash)
                        .or_default()
                        .insert(anchor.url);
                }
                Some(
                    DRepCert::Registration(None)
                    | DRepCert::Update(None)
                    | DRepCert::Deregistration,
                ) => {}
                None => {
                    let Some(prev_end) = slot.checked_sub(1) else {
                        return Err(AnchorsError::MissingDRepCertificate { drep });
                    };

                    let key_bytes = keys::encode(&drep);
                    let prev_slot = archive
                        .slots_by_drep_certs(&key_bytes, 0, prev_end)?
                        .next_back()
                        .transpose()?;

                    let Some(prev_slot) = prev_slot else {
                        return Err(AnchorsError::MissingDRepCertificate { drep });
                    };

                    worklist.entry(prev_slot).or_default().push(drep);
                }
            }
        }
    }

    Ok(anchors)
}

fn latest_certs_in_slot(
    slot: BlockSlot,
    bodies: &[BlockBody],
    targets: &HashSet<DRepKey>,
) -> Result<HashMap<DRepKey, DRepCert>, AnchorsError> {
    let mut latest = HashMap::new();

    for body in bodies {
        let block = MultiEraBlock::decode(body)
            .map_err(|source| AnchorsError::BlockDecode { slot, source })?;

        for (_, tx) in crate::pallas_extras::block_ledger_txs(&block) {
            if !tx.is_valid() {
                continue;
            }

            for cert in tx.certs() {
                let Some((subject, kind)) = drep_cert_of(&cert) else {
                    continue;
                };

                let key = DRepKey(subject);
                if targets.contains(&key) {
                    latest.insert(key, kind);
                }
            }
        }
    }

    Ok(latest)
}
