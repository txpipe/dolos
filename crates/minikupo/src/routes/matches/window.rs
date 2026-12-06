//! The live refs of one tag inside a creation-slot window, read by walking the
//! tag in creation order instead of reading it whole, and stopped once they
//! pass a match's [`Budget`].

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

/// The refs a match may still collect, counted across every tag it walks. A
/// walk that would collect one more stops and marks the budget [`over`].
///
/// [`over`]: Budget::over
#[derive(Clone, Copy, Debug)]
pub(super) struct Budget {
    limit: Option<u64>,
    /// `None` when the match has no limit.
    left: Option<usize>,
    over: bool,
}

impl Budget {
    pub fn new(limit: Option<u64>) -> Self {
        Self {
            limit,
            left: limit.map(|limit| usize::try_from(limit).unwrap_or(usize::MAX)),
            over: false,
        }
    }

    /// The limit the budget started from; `0` when it has none.
    pub fn limit(&self) -> u64 {
        self.limit.unwrap_or_default()
    }

    pub fn unlimited(&self) -> bool {
        self.left.is_none()
    }

    /// A walk found more refs than the budget allows.
    pub fn over(&self) -> bool {
        self.over
    }

    /// Takes one ref; false, and over, when none is left.
    fn take(&mut self) -> bool {
        match &mut self.left {
            None => true,
            Some(0) => {
                self.over = true;
                false
            }
            Some(left) => {
                *left -= 1;
                true
            }
        }
    }

    /// `count`, cut so a read asks for at most one entry past the budget.
    fn page(&self, count: usize) -> usize {
        self.left
            .map_or(count, |left| count.min(left.saturating_add(1)))
    }
}

/// The refs of the tag `(dimension, key)` created inside `window`, and every
/// ref the tag holds with no creation position. Each ref takes one from
/// `budget`; the walk stops at the first ref past it, with the budget over.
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
    budget: &mut Budget,
) -> Result<UtxoSet, StateError> {
    let mut refs = UtxoSet::new();

    let start = match window.after {
        None => TagStart::Skip(0),
        Some(after) => {
            // Most tags hold no entry without a position: one read tells.
            let positioned = |entry: &TagEntry| entry.order != NO_POSITION;
            walk(
                state,
                dimension,
                key,
                TagStart::Skip(0),
                1,
                &mut refs,
                budget,
                positioned,
            )?;

            if budget.over() {
                return Ok(refs);
            }

            TagStart::After(before_slot(after))
        }
    };

    let past_window =
        |entry: &TagEntry| window.before.is_some_and(|before| slot_of(entry) > before);
    walk(
        state,
        dimension,
        key,
        start,
        FIRST_PAGE,
        &mut refs,
        budget,
        past_window,
    )?;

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

/// Adds the entries of the tag from `start`, oldest first, to `refs` until
/// `stop` holds for one, the budget runs out or the tag ends, reading `count`
/// entries first.
#[allow(clippy::too_many_arguments)]
fn walk<S: StateStore>(
    state: &S,
    dimension: TagDimension,
    key: &[u8],
    mut start: TagStart,
    mut count: usize,
    refs: &mut UtxoSet,
    budget: &mut Budget,
    stop: impl Fn(&TagEntry) -> bool,
) -> Result<(), StateError> {
    loop {
        let asked = budget.page(count);
        let page = state.utxos_by_tag_page(dimension, key, TagOrder::Asc, start, asked)?;

        for entry in &page {
            if stop(entry) {
                return Ok(());
            }
            // A window from slot 0 visits the entries with no position again.
            if refs.contains(&entry.txo) {
                continue;
            }
            if !budget.take() {
                return Ok(());
            }
            refs.insert(entry.txo.clone());
        }

        match page.last() {
            Some(last) if page.len() == asked => start = TagStart::After(last.clone()),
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
