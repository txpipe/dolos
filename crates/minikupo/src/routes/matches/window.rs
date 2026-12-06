//! The live refs of one tag inside a creation-slot window, read by walking the
//! tag in creation order instead of reading it whole.

use std::ops::ControlFlow;

use dolos_core::{
    StateError, StateStore, TagDimension, TagEntry, TagOrder, TagStart, TxoRef, UtxoSet,
    TAG_ORDER_LEN,
};
use pallas::crypto::hash::Hash;

/// Entries the first read of the window's walk asks for. Each further read
/// doubles, up to [`MAX_PAGE`], so the entries a walk reads past its window's
/// end stay within the number it kept.
const FIRST_PAGE: usize = 16;
const MAX_PAGE: usize = 1024;

/// A creation-slot window, both ends inclusive, as `created_after` and
/// `created_before` give it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct SlotWindow {
    pub after: Option<u64>,
    pub before: Option<u64>,
}

impl SlotWindow {
    /// `None` when neither end is set: the caller reads the tag whole.
    pub fn new(after: Option<u64>, before: Option<u64>) -> Option<Self> {
        (after.is_some() || before.is_some()).then_some(Self { after, before })
    }
}

/// The refs of the tag `(dimension, key)` created inside `window`, and every
/// ref the tag holds with no creation position.
///
/// A UTxO no block produced (genesis, AVVM, configured) has no position and
/// sorts first in its tag ([`dolos_core::UtxoPosition::tag_order`]). It has no
/// creation slot to test, so it is kept whatever the window: the caller
/// resolves and filters it exactly as it does on a read of the whole tag.
pub(super) fn refs_in_window<S: StateStore>(
    state: &S,
    dimension: TagDimension,
    key: &[u8],
    window: SlotWindow,
) -> Result<UtxoSet, StateError> {
    let mut refs = UtxoSet::new();

    let start = match window.after {
        None => TagStart::Skip(0),
        Some(after) => {
            // Most tags hold no entry without a position: one read tells.
            walk(state, dimension, key, TagStart::Skip(0), 1, |entry| {
                if entry.order != NO_POSITION {
                    return ControlFlow::Break(());
                }
                refs.insert(entry.txo.clone());
                ControlFlow::Continue(())
            })?;

            TagStart::After(before_slot(after))
        }
    };

    walk(state, dimension, key, start, FIRST_PAGE, |entry| {
        if window.before.is_some_and(|before| slot_of(entry) > before) {
            return ControlFlow::Break(());
        }
        refs.insert(entry.txo.clone());
        ControlFlow::Continue(())
    })?;

    Ok(refs)
}

const NO_POSITION: [u8; TAG_ORDER_LEN] = [0; TAG_ORDER_LEN];

/// An entry that sorts after every entry created before `slot` and before
/// every entry created at it: block positions write their index plus one.
fn before_slot(slot: u64) -> TagEntry {
    let mut order = [0; TAG_ORDER_LEN];
    order[..8].copy_from_slice(&slot.to_be_bytes());

    TagEntry {
        order,
        txo: TxoRef(Hash::new([0; 32]), 0),
    }
}

/// The creation slot an entry sorts by; zero for one with no position.
fn slot_of(entry: &TagEntry) -> u64 {
    let mut slot = [0; 8];
    slot.copy_from_slice(&entry.order[..8]);
    u64::from_be_bytes(slot)
}

/// Hands the entries of the tag from `start`, oldest first, to `visit` until
/// it breaks or the tag ends, reading `count` entries first.
fn walk<S: StateStore>(
    state: &S,
    dimension: TagDimension,
    key: &[u8],
    mut start: TagStart,
    mut count: usize,
    mut visit: impl FnMut(&TagEntry) -> ControlFlow<()>,
) -> Result<(), StateError> {
    loop {
        let page = state.utxos_by_tag_page(dimension, key, TagOrder::Asc, start, count)?;

        for entry in &page {
            if visit(entry).is_break() {
                return Ok(());
            }
        }

        match page.last() {
            Some(last) if page.len() == count => start = TagStart::After(last.clone()),
            _ => return Ok(()),
        }

        count = (count * 2).min(MAX_PAGE);
    }
}

#[cfg(test)]
mod tests {
    use dolos_core::UtxoPosition;

    use super::*;

    #[test]
    fn before_slot_sorts_between_the_slot_and_the_one_before() {
        let entry = |slot, tx_index, index| {
            TagEntry::new(
                Some(UtxoPosition::new(slot, tx_index)),
                TxoRef(Hash::new([0xff; 32]), index),
            )
        };
        let bound = before_slot(100);

        assert!(entry(99, UtxoPosition::MAX_TX_INDEX, u32::MAX) < bound);
        assert!(
            bound
                < TagEntry::new(
                    Some(UtxoPosition::new(100, 0)),
                    TxoRef(Hash::new([0; 32]), 0)
                )
        );
        assert!(bound < entry(100, 0, 0));
        assert_eq!(slot_of(&entry(100, 7, 0)), 100);
        assert_eq!(
            slot_of(&TagEntry::new(None, TxoRef(Hash::new([1; 32]), 0))),
            0
        );
    }

    #[test]
    fn a_window_needs_a_bound() {
        assert_eq!(SlotWindow::new(None, None), None);
        assert!(SlotWindow::new(Some(1), None).is_some());
        assert!(SlotWindow::new(None, Some(1)).is_some());
    }
}
