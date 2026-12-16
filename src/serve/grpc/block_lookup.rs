//! Archive lookups shared by the unary sync handlers.

use pallas::ledger::traverse::MultiEraBlock;

use crate::prelude::*;

/// Pick the block a hash names when a slot holds more than one (e.g., a Byron
/// epoch-boundary block and the first main block of that epoch).
fn pick_by_hash(candidates: Vec<BlockBody>, hash: &[u8]) -> Option<BlockBody> {
    if candidates.len() <= 1 {
        return candidates.into_iter().next();
    }

    candidates.into_iter().find(|body| {
        MultiEraBlock::decode(body).is_ok_and(|decoded| decoded.hash().as_ref() == hash)
    })
}

/// Resolve a `BlockRef` (hash, height, or slot in that order) to an archive
/// slot without reading block bodies.
pub(crate) fn find_block_slot<D: Domain>(
    domain: &D,
    hash: &[u8],
    height: u64,
    slot_hint: u64,
) -> Result<Option<BlockSlot>, DomainError> {
    let mut slot = None;

    if !hash.is_empty() {
        slot = domain.archive().slot_by_block_hash(hash)?;
    }

    if slot.is_none() && height != 0 {
        slot = domain.archive().slot_by_block_number(height)?;
    }

    if slot.is_none() && slot_hint != 0 {
        slot = Some(slot_hint);
    }

    Ok(slot)
}

/// Resolve a `BlockRef` (hash, height, or slot in that order) to its archived
/// block body.
pub(crate) fn find_block_body<D: Domain>(
    domain: &D,
    hash: &[u8],
    height: u64,
    slot: u64,
) -> Result<Option<BlockBody>, DomainError> {
    let mut body = None;

    if !hash.is_empty() {
        if let Some(found) = domain.archive().slot_by_block_hash(hash)? {
            let candidates = domain.archive().get_blocks_by_slot(&found)?;
            body = pick_by_hash(candidates, hash);
        }
    }

    if body.is_none() && height != 0 {
        if let Some(found) = domain.archive().slot_by_block_number(height)? {
            body = domain.archive().get_block_by_slot(&found)?;
        }
    }

    if body.is_none() && slot != 0 {
        body = domain.archive().get_block_by_slot(&slot)?;
    }

    Ok(body)
}
