//! The set algebra `search_utxos` evaluates a `UtxoPredicate` tree over.
//!
//! A pattern names a bounded set of UTxOs (an index lookup), but `not` names
//! everything outside one, so a node of the tree evaluates to either form: a
//! [`Selection::Only`] set, or a [`Selection::Except`] set of the UTxOs left
//! out of an otherwise unbounded selection. `all_of`, `any_of` and `not` are
//! intersection, union and complement over the two forms, and only a tree
//! that evaluates to an `Only` set can be answered: an `Except` one would
//! enumerate the whole UTxO set.

use std::collections::HashSet;

use dolos_core::TxoRef;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
    /// Exactly these UTxOs.
    Only(HashSet<TxoRef>),
    /// Every UTxO but these.
    Except(HashSet<TxoRef>),
}

impl Selection {
    /// Every UTxO: the selection of a predicate that constrains nothing.
    pub fn all() -> Self {
        Self::Except(HashSet::new())
    }

    pub fn intersect(self, other: Self) -> Self {
        use Selection::*;

        match (self, other) {
            (Only(a), Only(b)) => Only(a.intersection(&b).cloned().collect()),
            (Only(a), Except(b)) | (Except(b), Only(a)) => {
                Only(a.difference(&b).cloned().collect())
            }
            (Except(a), Except(b)) => Except(a.union(&b).cloned().collect()),
        }
    }

    pub fn union(self, other: Self) -> Self {
        use Selection::*;

        match (self, other) {
            (Only(a), Only(b)) => Only(a.union(&b).cloned().collect()),
            (Only(a), Except(b)) | (Except(b), Only(a)) => {
                Except(b.difference(&a).cloned().collect())
            }
            (Except(a), Except(b)) => Except(a.intersection(&b).cloned().collect()),
        }
    }

    pub fn complement(self) -> Self {
        match self {
            Self::Only(set) => Self::Except(set),
            Self::Except(set) => Self::Only(set),
        }
    }

    /// The selection a predicate node names, given what its parts evaluate
    /// to: the UTxOs its `pattern` matches (`None` when it has none), that
    /// satisfy every one of `all_of`, at least one of `any_of` (when it has
    /// any) and none of `not`.
    pub fn of_predicate(
        pattern: Option<HashSet<TxoRef>>,
        all_of: Vec<Self>,
        any_of: Vec<Self>,
        not: Vec<Self>,
    ) -> Self {
        let mut selection = pattern.map(Self::Only).unwrap_or_else(Self::all);

        for child in all_of {
            selection = selection.intersect(child);
        }

        if let Some(any) = any_of.into_iter().reduce(Self::union) {
            selection = selection.intersect(any);
        }

        for child in not {
            selection = selection.intersect(child.complement());
        }

        selection
    }

    /// The UTxOs to answer with, or `None` when the selection is unbounded.
    pub fn into_bounded(self) -> Option<HashSet<TxoRef>> {
        match self {
            Self::Only(set) => Some(set),
            Self::Except(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs(indexes: &[u32]) -> HashSet<TxoRef> {
        indexes
            .iter()
            .map(|index| TxoRef([0x11; 32].into(), *index))
            .collect()
    }

    fn only(indexes: &[u32]) -> Selection {
        Selection::Only(refs(indexes))
    }

    fn except(indexes: &[u32]) -> Selection {
        Selection::Except(refs(indexes))
    }

    /// Each operation checked against a small universe, where an `Except`
    /// set is the universe minus it.
    #[test]
    fn operations_agree_with_plain_sets_over_a_universe() {
        let universe = refs(&[0, 1, 2, 3, 4, 5]);
        let resolve = |selection: Selection| match selection {
            Selection::Only(set) => set,
            Selection::Except(set) => universe.difference(&set).cloned().collect(),
        };

        let operands = [
            only(&[0, 1, 2]),
            only(&[2, 3]),
            except(&[1, 4]),
            except(&[2]),
        ];

        for a in &operands {
            for b in &operands {
                let (sa, sb) = (resolve(a.clone()), resolve(b.clone()));

                assert_eq!(
                    resolve(a.clone().intersect(b.clone())),
                    sa.intersection(&sb).cloned().collect(),
                    "{a:?} ∩ {b:?}"
                );
                assert_eq!(
                    resolve(a.clone().union(b.clone())),
                    sa.union(&sb).cloned().collect(),
                    "{a:?} ∪ {b:?}"
                );
            }

            assert_eq!(
                resolve(a.clone().complement()),
                universe.difference(&resolve(a.clone())).cloned().collect(),
                "¬{a:?}"
            );
        }
    }

    #[test]
    fn a_predicate_without_constraints_is_unbounded() {
        let selection = Selection::of_predicate(None, vec![], vec![], vec![]);

        assert_eq!(selection.into_bounded(), None);
    }

    #[test]
    fn a_pattern_less_any_excluded_ones_is_bounded() {
        let selection =
            Selection::of_predicate(Some(refs(&[0, 1, 2])), vec![], vec![], vec![only(&[1])]);

        assert_eq!(selection.into_bounded(), Some(refs(&[0, 2])));
    }

    #[test]
    fn all_of_intersects_and_any_of_unites_its_children() {
        let all = Selection::of_predicate(
            None,
            vec![only(&[0, 1, 2]), only(&[1, 2, 3])],
            vec![],
            vec![],
        );
        assert_eq!(all.into_bounded(), Some(refs(&[1, 2])));

        let any = Selection::of_predicate(None, vec![], vec![only(&[0]), only(&[3])], vec![]);
        assert_eq!(any.into_bounded(), Some(refs(&[0, 3])));
    }

    #[test]
    fn a_negation_alone_is_unbounded() {
        let selection = Selection::of_predicate(None, vec![], vec![], vec![only(&[1])]);

        assert_eq!(selection.into_bounded(), None);
    }

    #[test]
    fn a_double_negation_is_bounded() {
        let not_one = Selection::of_predicate(None, vec![], vec![], vec![only(&[1])]);
        let selection = Selection::of_predicate(None, vec![], vec![], vec![not_one]);

        assert_eq!(selection.into_bounded(), Some(refs(&[1])));
    }

    #[test]
    fn any_of_with_an_unbounded_child_is_unbounded() {
        let not_one = Selection::of_predicate(None, vec![], vec![], vec![only(&[1])]);
        let selection = Selection::of_predicate(None, vec![], vec![only(&[0]), not_one], vec![]);

        assert_eq!(selection.into_bounded(), None);
    }
}
