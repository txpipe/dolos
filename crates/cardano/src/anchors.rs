//! Active metadata anchors at a ledger cut or state snapshot.
//!
//! [`active_anchors`] returns the exact active set defined by the
//! `cardano.anchors` profile at the cut that opens an epoch, consulting the
//! archive for DRep certificates because `DRepObservationState` retains
//! cleared anchors. [`candidate_anchors`] reads state alone for nodes whose
//! archive may be pruned and returns a superset that must not be used to
//! publish.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use dolos_core::{keys, ArchiveError, ArchiveStore, BlockSlot, ChainPoint, StateError, StateStore};
use pallas::ledger::{
    primitives::{conway::Anchor, Epoch},
    traverse::MultiEraBlock,
};

use crate::{
    indexes::{drep_cert_of, drep_certs_in, CardanoArchiveIndexExt as _, DRepCert},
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
pub fn active_anchors<S: StateStore, A: ArchiveStore>(
    state: &S,
    archive: &A,
    epoch: Epoch,
) -> Result<ActiveAnchors, AnchorsError> {
    let pools = collect_pool_anchors(state)?;
    let dreps = resolve_drep_anchors(state, archive)?;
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

fn resolve_drep_anchors<S: StateStore, A: ArchiveStore>(
    state: &S,
    archive: &A,
) -> Result<BTreeMap<[u8; 32], BTreeSet<String>>, AnchorsError> {
    let candidates = collect_drep_candidates(state)?;

    if candidates.is_empty() {
        return Ok(BTreeMap::new());
    }

    let end = match state.read_cursor()? {
        Some(ChainPoint::Specific(slot, _) | ChainPoint::Slot(slot)) => slot,
        _ => BlockSlot::MAX,
    };

    // Group DReps by their newest tagged slot so blocks shared by multiple
    // DReps are read and decoded once, in ascending slot order.
    let mut by_slot: BTreeMap<BlockSlot, Vec<DRepKey>> = BTreeMap::new();

    for (drep, _) in candidates {
        let key_bytes = keys::encode(&drep);
        let latest_slot = archive
            .slots_by_drep_certs(&key_bytes, 0, end)?
            .next_back()
            .transpose()?;

        let Some(slot) = latest_slot else {
            return Err(AnchorsError::MissingDRepCertificate { drep });
        };

        by_slot.entry(slot).or_default().push(drep);
    }

    let mut anchors: BTreeMap<[u8; 32], BTreeSet<String>> = BTreeMap::new();

    for (slot, dreps) in by_slot {
        let bodies = archive.get_blocks_by_slot(&slot)?;

        if bodies.is_empty() {
            let drep = dreps.into_iter().next().expect("slot bucket is non-empty");
            return Err(AnchorsError::MissingDRepCertificate { drep });
        }

        let targets: HashSet<DRepKey> = dreps.iter().cloned().collect();
        let mut found = latest_certs_in_slot(slot, &bodies, &targets)?;

        for drep in dreps {
            let cert = match found.remove(&drep) {
                Some(cert) => cert,
                None => latest_drep_cert_before(archive, &drep, slot)?,
            };

            if let DRepCert::Registration(Some(anchor)) | DRepCert::Update(Some(anchor)) = cert {
                anchors
                    .entry(*anchor.content_hash)
                    .or_default()
                    .insert(anchor.url);
            }
        }
    }

    Ok(anchors)
}

fn latest_certs_in_slot(
    slot: BlockSlot,
    bodies: &[dolos_core::BlockBody],
    targets: &HashSet<DRepKey>,
) -> Result<HashMap<DRepKey, DRepCert>, AnchorsError> {
    let mut latest = HashMap::new();

    for body in bodies {
        let block = MultiEraBlock::decode(body)
            .map_err(|source| AnchorsError::BlockDecode { slot, source })?;

        for tx in block.txs() {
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

fn latest_drep_cert_before<A: ArchiveStore>(
    archive: &A,
    drep: &DRepKey,
    before_slot: BlockSlot,
) -> Result<DRepCert, AnchorsError> {
    let Some(end) = before_slot.checked_sub(1) else {
        return Err(AnchorsError::MissingDRepCertificate { drep: drep.clone() });
    };

    let key_bytes = keys::encode(drep);

    for slot in archive.slots_by_drep_certs(&key_bytes, 0, end)?.rev() {
        let slot = slot?;
        let bodies = archive.get_blocks_by_slot(&slot)?;

        if bodies.is_empty() {
            return Err(AnchorsError::MissingDRepCertificate { drep: drep.clone() });
        }

        for body in bodies.iter().rev() {
            let block = MultiEraBlock::decode(body)
                .map_err(|source| AnchorsError::BlockDecode { slot, source })?;

            if let Some((_, cert)) = drep_certs_in(&block, &drep.0).pop() {
                return Ok(cert);
            }
        }
    }

    Err(AnchorsError::MissingDRepCertificate { drep: drep.clone() })
}
