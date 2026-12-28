//! First mints: the assets each epoch minted for the first time, overall and
//! per policy, serving `/assets` and `/assets/policy/{policy}`.
//!
//! A sealed epoch holds two lists, in mint order: every subject it first
//! minted, at `epoch_start(e) ‖ chunk`, and each policy's names, at
//! `epoch_start(e) ‖ policy ‖ chunk`. The roll's witness decides which mint
//! is an asset's first, so every staged row is listed, and the seal records
//! each one in the archive's entity index, where the witness finds it once
//! the staged row is gone.

use std::{
    collections::{BTreeMap, HashSet},
    ops::RangeInclusive,
};

use dolos_core::{
    ArchiveStore, ArchiveWriter as _, ChainError, Domain, EntityValue, RangeOf, StateStore,
};
use pallas::{crypto::hash::Hash, ledger::primitives::Epoch};

use super::{ChunkRow as _, Period, Segment, CHUNK_LEN};
use crate::{
    indexes::{entities, SlotOrder},
    AssetKey, ChainSummary, FirstMintChunk, FirstMintSet, PolicyFirstMintChunk, PolicyKey,
};

fn policy_key(policy: &Hash<28>, chunk: u32) -> (PolicyKey, u32) {
    (PolicyKey(*policy), chunk)
}

/// The all-subjects list sealed for `epoch`, `None` where there is none.
fn sealed_list<A: ArchiveStore>(
    archive: &A,
    chain: &ChainSummary,
    epoch: Epoch,
) -> Result<Option<Vec<Vec<u8>>>, ChainError> {
    let Some(head) = archive.read_log_typed::<FirstMintChunk>(chain.epoch_start(epoch), &0)? else {
        return Ok(None);
    };

    let chunks = head.count.div_ceil(CHUNK_LEN as u64) as u32;
    let mut out = head.into_items();

    for chunk in super::load_chunks::<_, FirstMintChunk>(archive, chain, epoch, 1..chunks, |i| i)? {
        out.extend(chunk.into_items());
    }

    Ok(Some(out))
}

/// Whether `listed`, the all-subjects list sealed for `epoch`, is the one this
/// seal writes from `staged`, the subjects staged for it now in mint order,
/// before or after a crash: `listed` has no duplicate subjects, names every
/// staged subject in the same relative order, and every subject it names that
/// is no longer staged has its entity index entry in `epoch`, which the commit
/// that deleted its row wrote.
///
/// A list an earlier run wrote from other rows or in another order fails this:
/// a rebuild with `--rewrite-logs` replays the archive into a fresh state over
/// lists that an earlier build sealed.
fn sealed_from<A: ArchiveStore>(
    archive: &A,
    chain: &ChainSummary,
    epoch: Epoch,
    listed: &[Vec<u8>],
    staged: &[Vec<u8>],
) -> Result<bool, ChainError> {
    let staged_set: HashSet<&[u8]> = staged.iter().map(Vec::as_slice).collect();
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(listed.len());
    let mut next = staged.iter().map(Vec::as_slice);
    let mut gone: Vec<AssetKey> = Vec::new();

    for subject in listed {
        let subject = subject.as_slice();

        if !seen.insert(subject) {
            return Ok(false);
        }

        if staged_set.contains(subject) {
            if next.next() != Some(subject) {
                return Ok(false);
            }
        } else {
            gone.push(AssetKey::of(subject));
        }
    }

    if next.next().is_some() {
        return Ok(false);
    }

    for batch in gone.chunks(1_000) {
        let keys: Vec<&[u8]> = batch.iter().map(|key| key.0.as_slice()).collect();

        for slot in archive.entity_slots(entities::ASSET, &keys)? {
            if slot.map(|slot| chain.slot_epoch(slot).0) != Some(epoch) {
                return Ok(false);
            }
        }
    }

    Ok(true)
}

/// Writes `epoch`'s lists again from `mints`, its staged rows in mint order,
/// over `stale`, an all-subjects list an earlier run sealed from other rows:
/// the all-subjects list and each policy list that either names, in one
/// commit that also deletes each list's chunks past its new count. The group
/// commits that follow write the same policy rows again.
fn rewrite<A: ArchiveStore>(
    archive: &A,
    chain: &ChainSummary,
    epoch: Epoch,
    stale: &[Vec<u8>],
    mints: &[&FirstMintSet],
) -> Result<(), ChainError> {
    let slot = chain.epoch_start(epoch);
    let writer = archive.start_writer()?;

    let subjects: Vec<Vec<u8>> = mints.iter().map(|row| row.subject()).collect();
    let chunks = super::chunk::<FirstMintChunk>(subjects);

    for (i, chunk) in chunks.iter().enumerate() {
        writer.write_log_typed(slot, &(i as u32), chunk)?;
    }

    for i in chunks.len() as u32..super::chunks_of(stale.len() as u64) {
        writer.delete_log_typed::<FirstMintChunk>(slot, &i)?;
    }

    let mut names: BTreeMap<Hash<28>, Vec<Vec<u8>>> = stale
        .iter()
        .filter_map(|subject| Some((Hash::<28>::from(subject.get(..28)?), vec![])))
        .collect();

    for row in mints {
        names.entry(row.policy).or_default().push(row.name.clone());
    }

    for (policy, names) in names {
        let sealed = archive
            .read_log_typed::<PolicyFirstMintChunk>(slot, &policy_key(&policy, 0))?
            .map_or(0, |head| super::chunks_of(head.count));

        let chunks = super::chunk::<PolicyFirstMintChunk>(names);

        for (i, chunk) in chunks.iter().enumerate() {
            writer.write_log_typed(slot, &policy_key(&policy, i as u32), chunk)?;
        }

        for i in chunks.len() as u32..sealed {
            writer.delete_log_typed::<PolicyFirstMintChunk>(slot, &policy_key(&policy, i))?;
        }
    }

    writer.commit()?;

    Ok(())
}

/// Seal the staged first mints of every epoch `sealable` accepts.
///
/// The all-subjects list of an epoch depends on every staged row of it, so it
/// is written first, whole and in one archive commit, before any of those rows
/// is deleted; a re-run that finds it sealed from the same rows leaves it
/// alone. The per-policy lists depend on their group only, and seal chunk by
/// chunk.
///
/// A list sealed from other rows is written again from the staged ones, with
/// its policy lists ([`rewrite`]). `newly`, the epochs no earlier boundary
/// could seal, are checked even where nothing is staged: a list there that a
/// crash did not leave behind was sealed from other rows, and is deleted with
/// its policy lists.
///
/// Each chunk's archive commit also writes its rows' entity index entries,
/// before the state commit deletes the rows, so the roll's witness finds every
/// sealed first mint in one of the two.
pub(crate) fn seal<D: Domain>(
    state: &D::State,
    archive: &D::Archive,
    chain: &ChainSummary,
    sealable: &dyn Fn(Epoch) -> bool,
    newly: &[Epoch],
    batch: usize,
) -> Result<(), ChainError> {
    let mut rows = Vec::new();

    for row in state.iter_entities_typed::<FirstMintSet>(None)? {
        let (key, row) = row?;

        if sealable(row.epoch) {
            rows.push((key, row));
        }
    }

    let mut epochs: BTreeMap<Epoch, Vec<&FirstMintSet>> =
        newly.iter().map(|epoch| (*epoch, Vec::new())).collect();

    for (_, row) in &rows {
        epochs.entry(row.epoch).or_default().push(row);
    }

    for (epoch, mut mints) in epochs {
        mints.sort_by_key(|row| row.mint_order());
        let subjects: Vec<Vec<u8>> = mints.iter().map(|row| row.subject()).collect();

        match sealed_list(archive, chain, epoch)? {
            None if subjects.is_empty() => {}
            None => {
                let slot = chain.epoch_start(epoch);
                let writer = archive.start_writer()?;

                for (i, chunk) in super::chunk::<FirstMintChunk>(subjects)
                    .into_iter()
                    .enumerate()
                {
                    writer.write_log_typed(slot, &(i as u32), &chunk)?;
                }

                writer.commit()?;
            }
            Some(listed) if sealed_from(archive, chain, epoch, &listed, &subjects)? => {}
            Some(listed) => rewrite(archive, chain, epoch, &listed, &mints)?,
        }
    }

    let rows = rows.into_iter().map(Ok);

    super::seal_groups::<D, FirstMintSet, _, _, _>(state, archive, rows, batch, |chunk, writer| {
        let mut groups: BTreeMap<(Epoch, Hash<28>), Vec<&FirstMintSet>> = BTreeMap::new();

        for (key, row) in chunk {
            writer.write_entity(entities::ASSET, key.member.0.as_slice(), row.slot)?;
            groups.entry((row.epoch, row.policy)).or_default().push(row);
        }

        for ((epoch, policy), mut mints) in groups {
            mints.sort_by_key(|row| row.mint_order());
            let names = mints.into_iter().map(|row| row.name.clone()).collect();

            for (i, chunk) in super::chunk::<PolicyFirstMintChunk>(names)
                .into_iter()
                .enumerate()
            {
                let slot = chain.epoch_start(epoch);
                writer.write_log_typed(slot, &policy_key(&policy, i as u32), &chunk)?;
            }
        }

        Ok(())
    })
}

/// Per-epoch segments of one list: staged epochs keep their first mints in
/// mint order, sealed ones their count.
fn segments(
    periods: BTreeMap<Epoch, Period<FirstMintSet, EntityValue>>,
    item: impl Fn(FirstMintSet) -> Vec<u8>,
) -> Result<Vec<Segment<Vec<u8>>>, ChainError> {
    let mut out = Vec::with_capacity(periods.len());

    for (epoch, period) in periods {
        let segment = match period {
            Period::Staged(mut mints) => {
                mints.sort_by_key(|row| row.mint_order());

                Segment::Staged(mints.into_iter().map(&item).collect())
            }
            Period::Sealed(first) => Segment::Sealed {
                epoch,
                count: super::chunk_count(&first)?,
                first,
            },
        };

        out.push(segment);
    }

    Ok(out)
}

/// One page of the subjects first minted over `epochs`, in mint order.
pub fn all_page<D: Domain>(
    domain: &D,
    chain: &ChainSummary,
    epochs: RangeInclusive<Epoch>,
    order: SlotOrder,
    skip: usize,
    count: usize,
) -> Result<Vec<Vec<u8>>, ChainError> {
    let (state, archive) = (domain.state(), domain.archive());

    let mut staged = super::read_staged::<_, FirstMintSet>(state, RangeOf::all())?;
    staged.retain(|epoch, _| epochs.contains(epoch));

    let sealed = super::read_sealed::<_, FirstMintChunk>(archive, chain, epochs, |_| 0)?;

    let segments = segments(super::join(staged, sealed), |row| row.subject())?;

    super::page::<FirstMintChunk>(segments, order, skip, count, |epoch, chunks| {
        super::load_chunks(archive, chain, epoch, chunks, |i| i)
    })
}

/// One page of the subjects `policy` first minted over `epochs`, in mint
/// order, or `None` where it never minted.
pub fn policy_page<D: Domain>(
    domain: &D,
    chain: &ChainSummary,
    epochs: RangeInclusive<Epoch>,
    policy: &Hash<28>,
    order: SlotOrder,
    skip: usize,
    count: usize,
) -> Result<Option<Vec<Vec<u8>>>, ChainError> {
    let (state, archive) = (domain.state(), domain.archive());

    let mut staged =
        super::read_staged::<_, FirstMintSet>(state, RangeOf::prefix(&PolicyKey(*policy)))?;

    staged.retain(|epoch, _| epochs.contains(epoch));

    let sealed = super::read_sealed::<_, PolicyFirstMintChunk>(archive, chain, epochs, |_| {
        policy_key(policy, 0)
    })?;

    let segments = segments(super::join(staged, sealed), |row| row.name)?;

    if segments.iter().all(Segment::is_empty) {
        return Ok(None);
    }

    let names =
        super::page::<PolicyFirstMintChunk>(segments, order, skip, count, |epoch, chunks| {
            super::load_chunks(archive, chain, epoch, chunks, |i| policy_key(policy, i))
        })?;

    Ok(Some(
        names
            .into_iter()
            .map(|name| [policy.as_slice(), &name].concat())
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use dolos_core::{
        ArchiveStore as _, BlockSlot, Domain as _, StateStore as _, StateWriter as _,
    };
    use dolos_testing::{
        faults::{FaultyToyDomain, TestFault},
        toy_domain::ToyDomain,
    };

    use super::*;
    use crate::periods::{is_sealable, GroupKey, GroupRow as _};
    use crate::AssetKey;

    /// The epoch the sealing boundary opens: 5 and 6 are immutable at it, 7 is
    /// not.
    const BOUNDARY: Epoch = 8;

    const P: [u8; 28] = [0x11; 28];
    const Q: [u8; 28] = [0x22; 28];

    /// The policy of the re-mints a build staging them as first mints listed.
    const R: [u8; 28] = [0x33; 28];

    /// Shares all of `P` but its last byte, so its staged keys sort right
    /// after `P`'s.
    fn sibling() -> [u8; 28] {
        let mut policy = P;
        policy[27] = 0x99;
        policy
    }

    fn chain(domain: &ToyDomain) -> ChainSummary {
        crate::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap()
    }

    /// Staged first mints in epochs 5 to 7, one row per asset as the roll's
    /// witness stages them. `Q` mints more names in epoch 6 than a sealed
    /// chunk holds.
    fn seeded() -> ToyDomain {
        let domain = ToyDomain::new(None, None);
        let chain = chain(&domain);

        let mut rows = Vec::new();
        let mut row = |policy: [u8; 28], name: String, epoch: Epoch, offset: u64, tx: u32| {
            rows.push(FirstMintSet {
                policy: policy.into(),
                name: name.into_bytes(),
                epoch,
                slot: chain.epoch_start(epoch) + offset,
                tx_index: tx,
            });
        };

        for (i, name) in ["E", "B", "A", "D", "C"].into_iter().enumerate() {
            row(P, name.into(), 5, 10 + i as u64 / 2, i as u32 % 2);
        }
        row(sibling(), "A".into(), 5, 10, 1);
        row(Q, "X".into(), 5, 30, 0);
        row(P, "F".into(), 6, 5, 0);
        row(sibling(), "B".into(), 6, 5, 0);
        for i in 0..300 {
            row(Q, format!("N{i:03}"), 6, 7 + i / 100, (i % 100) as u32);
        }
        row(P, "G".into(), 7, 1, 0);
        row(Q, "Y".into(), 7, 1, 1);

        let writer = domain.state().start_writer().unwrap();

        for row in &rows {
            writer.write_entity_typed(&row.key(), row).unwrap();
        }

        writer.commit().unwrap();

        domain
    }

    fn seal_as<D: Domain>(domain: &D, at: &ToyDomain) -> Result<(), ChainError> {
        seal_at(domain, at, BOUNDARY)
    }

    /// The seal of the boundary opening `boundary`.
    fn seal_at<D: Domain>(domain: &D, at: &ToyDomain, boundary: Epoch) -> Result<(), ChainError> {
        let chain = chain(at);
        let mutable = crate::utils::mutable_slots(&at.genesis());

        seal::<D>(
            domain.state(),
            domain.archive(),
            &chain,
            &|epoch| is_sealable(&chain, mutable, epoch, boundary),
            &crate::periods::newly_sealable(&chain, mutable, boundary),
            2,
        )
    }

    type Logs = (
        Vec<(BlockSlot, u32, FirstMintChunk)>,
        Vec<(BlockSlot, (PolicyKey, u32), PolicyFirstMintChunk)>,
    );

    fn logs(domain: &ToyDomain) -> Logs {
        let archive = domain.archive();

        let all = archive
            .iter_logs_typed::<FirstMintChunk>(None)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let policies = archive
            .iter_logs_typed::<PolicyFirstMintChunk>(None)
            .unwrap()
            .map(Result::unwrap)
            .collect();

        (all, policies)
    }

    fn staged(domain: &ToyDomain) -> Vec<(GroupKey<PolicyKey, AssetKey>, FirstMintSet)> {
        domain
            .state()
            .iter_entities_typed::<FirstMintSet>(None)
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    /// Every page the two lists can answer, in both orders.
    fn pages(domain: &ToyDomain) -> Vec<Option<Vec<Vec<u8>>>> {
        let chain = chain(domain);
        let mut out = Vec::new();

        for order in [SlotOrder::Asc, SlotOrder::Desc] {
            for count in [5, 300] {
                for skip in (0..330).step_by(count) {
                    out.push(Some(
                        all_page(domain, &chain, 0..=BOUNDARY, order, skip, count).unwrap(),
                    ));

                    for policy in [P, Q, sibling()] {
                        out.push(
                            policy_page(
                                domain,
                                &chain,
                                0..=BOUNDARY,
                                &policy.into(),
                                order,
                                skip,
                                count,
                            )
                            .unwrap(),
                        );
                    }
                }
            }
        }

        out
    }

    #[test]
    fn a_seal_moves_immutable_epochs_to_the_archive() {
        let domain = seeded();
        let before = pages(&domain);

        seal_as(&domain, &domain).unwrap();

        // only epoch 7 stays staged
        assert!(staged(&domain).iter().all(|(_, row)| row.epoch == 7));
        assert_eq!(staged(&domain).len(), 2);

        let (all, policies) = logs(&domain);
        assert_eq!(all.len(), 1 + 2, "epoch 5 in one chunk, epoch 6 in two");
        assert!(policies.len() > 4);

        assert_eq!(pages(&domain), before);

        // epoch 5 in mint order: slot, tx index, subject, where the sibling's
        // "A" follows P's "B" in the same tx
        let page = all_page(&domain, &chain(&domain), 5..=5, SlotOrder::Asc, 0, 10).unwrap();
        let names: Vec<_> = page.iter().map(|s| (s[0], s[28..].to_vec())).collect();
        assert_eq!(page[2][..28], sibling());
        assert_eq!(
            names,
            vec![
                (0x11, b"E".to_vec()),
                (0x11, b"B".to_vec()),
                (0x11, b"A".to_vec()),
                (0x11, b"A".to_vec()),
                (0x11, b"D".to_vec()),
                (0x11, b"C".to_vec()),
                (0x22, b"X".to_vec()),
            ]
        );

        // every staged row is listed: the roll's witness stages first mints
        // only, so the seal applies none
        let p = policy_page(
            &domain,
            &chain(&domain),
            0..=BOUNDARY,
            &P.into(),
            SlotOrder::Asc,
            0,
            100,
        )
        .unwrap()
        .unwrap();
        let names: Vec<_> = p.iter().map(|s| s[28..].to_vec()).collect();
        assert_eq!(names, [b"E", b"B", b"A", b"D", b"C", b"F", b"G"]);
    }

    /// A rebuild's seal over lists that a build staging re-mints as first
    /// mints sealed: `X` of policy `R` was first minted in epoch 5, which the
    /// replay sealed and indexed, and its re-mint was listed again in epoch 6.
    /// The seal writes epoch 6's lists again from the staged rows and deletes
    /// `R`'s, leaving the rows of a clean seal.
    #[test]
    fn a_seal_writes_again_a_list_sealed_from_other_rows() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        let chain = chain(&domain);
        let x = [R.as_slice(), b"X"].concat();

        let mut epoch_6: Vec<FirstMintSet> = staged(&domain)
            .into_iter()
            .map(|(_, row)| row)
            .filter(|row| row.epoch == 6)
            .collect();
        epoch_6.sort_by_key(FirstMintSet::mint_order);

        let mut listed: Vec<Vec<u8>> = epoch_6.iter().map(FirstMintSet::subject).collect();
        listed.push(x.clone());

        let slot = chain.epoch_start(6);
        let writer = domain.archive().start_writer().unwrap();

        for (i, chunk) in crate::periods::chunk::<FirstMintChunk>(listed)
            .into_iter()
            .enumerate()
        {
            writer.write_log_typed(slot, &(i as u32), &chunk).unwrap();
        }

        let names = PolicyFirstMintChunk::new(1, vec![b"X".to_vec()]);
        writer
            .write_log_typed(slot, &policy_key(&R.into(), 0), &names)
            .unwrap();

        let first = chain.epoch_start(5) + 40;
        writer
            .write_entity(entities::ASSET, AssetKey::of(&x).0.as_slice(), first)
            .unwrap();

        writer.commit().unwrap();

        seal_as(&domain, &domain).unwrap();

        // R's list, which only X was in, is deleted
        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));

        let r = policy_page(
            &domain,
            &chain,
            0..=BOUNDARY,
            &R.into(),
            SlotOrder::Asc,
            0,
            10,
        )
        .unwrap();
        assert_eq!(r, None);
    }

    /// Each staged row's first-mint slot in the entity index, `None` where
    /// the index holds none.
    fn indexed(domain: &ToyDomain, rows: &[FirstMintSet]) -> Vec<Option<BlockSlot>> {
        let keys: Vec<AssetKey> = rows.iter().map(FirstMintSet::asset_key).collect();
        let keys: Vec<&[u8]> = keys.iter().map(|k| k.0.as_slice()).collect();

        domain
            .archive()
            .entity_slots(entities::ASSET, &keys)
            .unwrap()
    }

    /// The seal records every sealed first mint's slot in the entity index, in
    /// the archive commit that seals its group, and a crash at any commit
    /// leaves the same entries after the re-run. Between the commits an asset
    /// is in the index or staged, never in neither.
    #[test]
    fn the_seal_indexes_each_sealed_asset_once_whatever_commit_it_dies_at() {
        let clean = seeded();
        let rows: Vec<FirstMintSet> = staged(&clean).into_iter().map(|(_, r)| r).collect();
        seal_as(&clean, &clean).unwrap();

        let expected: Vec<_> = rows
            .iter()
            .map(|r| (r.epoch < 7).then_some(r.slot))
            .collect();
        assert_eq!(indexed(&clean, &rows), expected);

        let mut crash_after = 0;

        loop {
            let domain = seeded();
            let crashing =
                FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(crash_after));

            if seal_as(&crashing, &domain).is_ok() {
                break;
            }

            let still: std::collections::HashSet<_> =
                staged(&domain).into_iter().map(|(k, _)| k.member).collect();

            for (row, slot) in rows.iter().zip(indexed(&domain, &rows)) {
                assert!(
                    slot.is_some() || still.contains(&row.asset_key()),
                    "lost {} after commit {crash_after}",
                    hex::encode(row.subject())
                );
            }

            seal_as(&domain, &domain).expect("re-run");
            assert_eq!(
                indexed(&domain, &rows),
                expected,
                "crash after commit {crash_after}"
            );

            crash_after += 1;
        }

        // the epoch-wide commit plus a pair per group chunk
        assert!(crash_after > 4, "only {crash_after} commits");
    }

    /// Done criterion 1, seal idempotence: whichever commit the seal dies
    /// after, a re-run leaves exactly the rows of a seal that never crashed and
    /// nothing staged for the sealed epochs.
    #[test]
    fn a_crash_at_any_commit_seals_the_same_rows() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let expected = (logs(&clean), staged(&clean));

        let mut crash_after = 0;

        loop {
            let domain = seeded();
            let crashing =
                FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(crash_after));

            if seal_as(&crashing, &domain).is_ok() {
                break;
            }

            seal_as(&domain, &domain).expect("re-run");

            assert_eq!(
                (logs(&domain), staged(&domain)),
                expected,
                "after a crash following commit {crash_after}"
            );

            crash_after += 1;
        }

        // the epoch-wide commit plus a pair per group chunk
        assert!(crash_after > 4, "only {crash_after} commits");
    }

    /// Done criterion 1, concurrent seal: a read holding staged rows from
    /// before a seal and sealed rows from after it, or one landing between any
    /// two of its commits, answers every page as a read before or after it.
    #[test]
    fn a_read_beside_a_seal_answers_the_same_pages() {
        let before = pages(&seeded());

        let mut crash_after = 0;

        loop {
            let domain = seeded();
            let crashing =
                FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(crash_after));
            let done = seal_as(&crashing, &domain).is_ok();

            assert_eq!(
                pages(&domain),
                before,
                "between commits {crash_after} and next"
            );

            if done {
                break;
            }

            crash_after += 1;
        }

        // the staged half read before the seal, the sealed half after it
        let fresh = seeded();
        let domain = seeded();
        let chain = chain(&domain);
        let (state, archive) = (domain.state(), domain.archive());

        let staged_all =
            crate::periods::read_staged::<_, FirstMintSet>(state, RangeOf::all()).unwrap();
        let staged_q = crate::periods::read_staged::<_, FirstMintSet>(
            state,
            RangeOf::prefix(&PolicyKey(Q.into())),
        )
        .unwrap();

        seal_as(&domain, &domain).unwrap();

        let sealed_all =
            crate::periods::read_sealed::<_, FirstMintChunk>(archive, &chain, 0..=BOUNDARY, |_| 0)
                .unwrap();
        let sealed_q = crate::periods::read_sealed::<_, PolicyFirstMintChunk>(
            archive,
            &chain,
            0..=BOUNDARY,
            |_| policy_key(&Q.into(), 0),
        )
        .unwrap();

        let all = segments(crate::periods::join(staged_all, sealed_all), |row| {
            row.subject()
        })
        .unwrap();
        let all = crate::periods::page::<FirstMintChunk>(all, SlotOrder::Asc, 0, 400, |e, c| {
            crate::periods::load_chunks(archive, &chain, e, c, |i| i)
        })
        .unwrap();
        let expected = all_page(&fresh, &chain, 0..=BOUNDARY, SlotOrder::Asc, 0, 400).unwrap();
        assert_eq!(all, expected);

        let q = segments(crate::periods::join(staged_q, sealed_q), |row| row.name).unwrap();
        let q = crate::periods::page::<PolicyFirstMintChunk>(q, SlotOrder::Desc, 3, 290, |e, c| {
            crate::periods::load_chunks(archive, &chain, e, c, |i| policy_key(&Q.into(), i))
        })
        .unwrap();
        let q: Vec<Vec<u8>> = q
            .into_iter()
            .map(|name| [Q.as_slice(), &name].concat())
            .collect();
        let expected = policy_page(
            &fresh,
            &chain,
            0..=BOUNDARY,
            &Q.into(),
            SlotOrder::Desc,
            3,
            290,
        )
        .unwrap()
        .unwrap();
        assert_eq!(q, expected);
    }

    fn r_subject(name: &[u8]) -> Vec<u8> {
        [R.as_slice(), name].concat()
    }

    /// Epoch 6's staged rows, in mint order.
    fn epoch_6(domain: &ToyDomain) -> Vec<FirstMintSet> {
        let mut rows: Vec<FirstMintSet> = staged(domain)
            .into_iter()
            .map(|(_, row)| row)
            .filter(|row| row.epoch == 6)
            .collect();

        rows.sort_by_key(FirstMintSet::mint_order);
        rows
    }

    /// Seals `listed` as `epoch`'s all-subjects list, and `names` as `R`'s, as
    /// an earlier run did, indexing each subject at `indexed` where given.
    fn seal_earlier(
        domain: &ToyDomain,
        epoch: Epoch,
        listed: Vec<Vec<u8>>,
        names: Vec<Vec<u8>>,
        indexed: &[(Vec<u8>, BlockSlot)],
    ) {
        let slot = chain(domain).epoch_start(epoch);
        let writer = domain.archive().start_writer().unwrap();

        for (i, chunk) in crate::periods::chunk::<FirstMintChunk>(listed)
            .into_iter()
            .enumerate()
        {
            writer.write_log_typed(slot, &(i as u32), &chunk).unwrap();
        }

        for (i, chunk) in crate::periods::chunk::<PolicyFirstMintChunk>(names)
            .into_iter()
            .enumerate()
        {
            writer
                .write_log_typed(slot, &policy_key(&R.into(), i as u32), &chunk)
                .unwrap();
        }

        for (subject, slot) in indexed {
            writer
                .write_entity(entities::ASSET, AssetKey::of(subject).0.as_slice(), *slot)
                .unwrap();
        }

        writer.commit().unwrap();
    }

    fn r_page(domain: &ToyDomain) -> Option<Vec<Vec<u8>>> {
        policy_page(
            domain,
            &chain(domain),
            0..=BOUNDARY,
            &R.into(),
            SlotOrder::Asc,
            0,
            1_000,
        )
        .unwrap()
    }

    /// The seals of every boundary up to [`BOUNDARY`], as a replay runs them.
    fn seal_through(domain: &ToyDomain) {
        for boundary in 1..=BOUNDARY {
            seal_at(domain, domain, boundary).unwrap();
        }
    }

    /// A rebuild's seal of an epoch where it stages nothing, over the lists a
    /// build staging re-mints as first mints sealed there: `X`, first minted
    /// in epoch 3 and re-minted in epoch 4. The seal of the boundary that
    /// first seals epoch 4 deletes its lists, and keeps epoch 3's, which name
    /// `X` where the index has it.
    #[test]
    fn a_seal_deletes_a_list_sealed_from_other_rows_where_nothing_is_staged() {
        let x = r_subject(b"X");
        let first = chain(&seeded()).epoch_start(3) + 40;

        let clean = seeded();
        seal_earlier(
            &clean,
            3,
            vec![x.clone()],
            vec![b"X".to_vec()],
            &[(x.clone(), first)],
        );
        seal_through(&clean);

        let domain = seeded();
        seal_earlier(
            &domain,
            3,
            vec![x.clone()],
            vec![b"X".to_vec()],
            &[(x.clone(), first)],
        );
        seal_earlier(&domain, 4, vec![x.clone()], vec![b"X".to_vec()], &[]);
        seal_through(&domain);

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
        assert_eq!(r_page(&domain), Some(vec![x]));
    }

    /// A rewritten list shorter than the one an earlier run sealed: epoch 6's
    /// 302 subjects and 300 re-mints of `R` (three chunks) become 302 (two),
    /// and `R`'s 300 names (two chunks) none. No chunk past a new count
    /// survives, so the archive holds a clean seal's rows.
    #[test]
    fn a_rewritten_list_drops_the_chunks_past_its_new_count() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        let first = chain(&domain).epoch_start(5) + 40;

        let names: Vec<Vec<u8>> = (0..300).map(|i| format!("X{i:03}").into_bytes()).collect();
        let remints: Vec<Vec<u8>> = names.iter().map(|name| r_subject(name)).collect();

        let mut listed: Vec<Vec<u8>> = epoch_6(&domain).iter().map(FirstMintSet::subject).collect();
        listed.extend(remints.iter().cloned());
        assert_eq!(listed.len(), 602);

        let indexed: Vec<_> = remints.iter().map(|x| (x.clone(), first)).collect();
        seal_earlier(&domain, 6, listed, names, &indexed);

        seal_as(&domain, &domain).unwrap();

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
        assert_eq!(r_page(&domain), None);

        let sealed = crate::periods::assets::sealed_subjects(&domain).unwrap();
        let clean_sealed = crate::periods::assets::sealed_subjects(&clean).unwrap();
        assert_eq!(sealed, clean_sealed);
    }

    /// Whichever commit a rewriting seal dies after, a re-run leaves a clean
    /// seal's rows.
    #[test]
    fn a_crash_at_any_commit_of_a_rewrite_seals_the_same_rows() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let expected = (logs(&clean), staged(&clean));

        let earlier = |domain: &ToyDomain| {
            let x = r_subject(b"X");
            let first = chain(domain).epoch_start(5) + 40;

            let mut listed: Vec<Vec<u8>> =
                epoch_6(domain).iter().map(FirstMintSet::subject).collect();
            listed.push(x.clone());

            seal_earlier(domain, 6, listed, vec![b"X".to_vec()], &[(x, first)]);
        };

        let mut crash_after = 0;

        loop {
            let domain = seeded();
            earlier(&domain);

            let crashing =
                FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(crash_after));

            if seal_as(&crashing, &domain).is_ok() {
                break;
            }

            seal_as(&domain, &domain).expect("re-run");

            assert_eq!(
                (logs(&domain), staged(&domain)),
                expected,
                "after a crash following commit {crash_after}"
            );

            crash_after += 1;
        }

        assert!(crash_after > 4, "only {crash_after} commits");
    }

    /// A list that leaves out a subject staged for its epoch was sealed from
    /// other rows, and is written again.
    #[test]
    fn a_list_missing_a_staged_subject_is_written_again() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        let f = [P.as_slice(), b"F"].concat();

        let listed: Vec<Vec<u8>> = epoch_6(&domain)
            .iter()
            .map(FirstMintSet::subject)
            .filter(|subject| *subject != f)
            .collect();
        assert_eq!(listed.len(), 301);

        seal_earlier(&domain, 6, listed, vec![], &[]);
        seal_as(&domain, &domain).unwrap();

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
    }

    /// A list naming a subject that is neither staged nor in the index was
    /// sealed from other rows, and is written again.
    #[test]
    fn a_list_naming_an_unindexed_subject_is_written_again() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        let x = r_subject(b"X");

        let mut listed: Vec<Vec<u8>> = epoch_6(&domain).iter().map(FirstMintSet::subject).collect();
        listed.push(x);

        seal_earlier(&domain, 6, listed, vec![b"X".to_vec()], &[]);
        seal_as(&domain, &domain).unwrap();

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
        assert_eq!(r_page(&domain), None);
    }

    /// A seal that dies between an epoch's list commit and its group commits
    /// leaves listed subjects unindexed but still staged, which a restart
    /// seals: they are not counted as unindexed.
    #[test]
    fn a_crash_mid_seal_leaves_no_listed_subject_unindexed_and_unstaged() {
        for crash_after in [1, 2, 3] {
            let domain = seeded();
            let crashing =
                FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(crash_after));
            assert!(seal_as(&crashing, &domain).is_err());

            let subjects = crate::periods::assets::sealed_subjects(&domain).unwrap();
            assert!(!subjects.is_empty());

            let unindexed = crate::periods::assets::count_unindexed(&domain, &subjects).unwrap();
            assert_eq!(unindexed, 0, "after commit {crash_after}");
        }
    }

    /// Seeds epoch 6 with its exact clean subjects in a wrong order (swapping
    /// across policies and across `Q`'s chunk boundary), indexes every
    /// subject at its actual epoch-6 slot, and writes `Q`'s swapped policy
    /// chunks — matching a `--rewrite-logs` replay over an earlier build's
    /// sealed archive.
    fn seed_reordered_epoch_6(domain: &ToyDomain) {
        let rows = epoch_6(domain);
        let mut listed: Vec<Vec<u8>> = rows.iter().map(FirstMintSet::subject).collect();
        listed.swap(0, 1);
        listed.swap(255, 256);

        let slot = chain(domain).epoch_start(6);
        let writer = domain.archive().start_writer().unwrap();

        for (i, chunk) in crate::periods::chunk::<FirstMintChunk>(listed)
            .into_iter()
            .enumerate()
        {
            writer.write_log_typed(slot, &(i as u32), &chunk).unwrap();
        }

        let mut q_names: Vec<Vec<u8>> = rows
            .iter()
            .filter(|row| row.policy == Hash::from(Q))
            .map(|row| row.name.clone())
            .collect();
        q_names.swap(253, 254);

        for (i, chunk) in crate::periods::chunk::<PolicyFirstMintChunk>(q_names)
            .into_iter()
            .enumerate()
        {
            writer
                .write_log_typed(slot, &policy_key(&Q.into(), i as u32), &chunk)
                .unwrap();
        }

        for row in &rows {
            writer
                .write_entity(entities::ASSET, row.asset_key().0.as_slice(), row.slot)
                .unwrap();
        }

        writer.commit().unwrap();
    }

    /// A list carrying the exact same subjects in another order (even when
    /// every subject is indexed in the epoch) is written again with its policy
    /// lists, matching a clean seal.
    #[test]
    fn a_seal_writes_again_a_list_sealed_with_the_same_subjects_in_another_order() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        seed_reordered_epoch_6(&domain);
        seal_as(&domain, &domain).unwrap();

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
    }

    /// Whichever commit a rewrite triggered by reordered subjects dies after,
    /// a re-run leaves a clean seal's rows.
    #[test]
    fn a_crash_at_any_commit_of_an_order_rewrite_seals_the_same_rows() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let expected = (logs(&clean), staged(&clean));
        let mut crash_after = 0;

        loop {
            let domain = seeded();
            seed_reordered_epoch_6(&domain);

            let crashing =
                FaultyToyDomain::new(domain.clone(), TestFault::CrashAfterCommits(crash_after));

            if seal_as(&crashing, &domain).is_ok() {
                break;
            }

            seal_as(&domain, &domain).expect("re-run");

            assert_eq!(
                (logs(&domain), staged(&domain)),
                expected,
                "after a crash following commit {crash_after}"
            );

            crash_after += 1;
        }

        assert!(crash_after > 4, "only {crash_after} commits");
    }

    /// A restart after a partial seal keeps the sealed all-subjects list when
    /// the remaining staged rows are an ordered subsequence of it and the
    /// removed rows are indexed in the epoch, preserving already-sealed policy
    /// lists.
    #[test]
    fn a_partial_seal_restart_keeps_a_list_whose_staged_subset_matches_order() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        let rows = epoch_6(&domain);
        let listed: Vec<Vec<u8>> = rows.iter().map(FirstMintSet::subject).collect();
        let slot = chain(&domain).epoch_start(6);

        let archive_writer = domain.archive().start_writer().unwrap();

        for (i, chunk) in crate::periods::chunk::<FirstMintChunk>(listed)
            .into_iter()
            .enumerate()
        {
            archive_writer
                .write_log_typed(slot, &(i as u32), &chunk)
                .unwrap();
        }

        let mut deleted = Vec::new();
        let mut policies: BTreeMap<Hash<28>, Vec<Vec<u8>>> = BTreeMap::new();

        for row in &rows {
            if row.policy == Hash::from(P) || row.policy == Hash::from(sibling()) {
                archive_writer
                    .write_entity(entities::ASSET, row.asset_key().0.as_slice(), row.slot)
                    .unwrap();
                policies
                    .entry(row.policy)
                    .or_default()
                    .push(row.name.clone());
                deleted.push(row.key());
            }
        }

        for (policy, names) in policies {
            for (i, chunk) in crate::periods::chunk::<PolicyFirstMintChunk>(names)
                .into_iter()
                .enumerate()
            {
                archive_writer
                    .write_log_typed(slot, &policy_key(&policy, i as u32), &chunk)
                    .unwrap();
            }
        }

        archive_writer.commit().unwrap();

        let state_writer = domain.state().start_writer().unwrap();

        for key in &deleted {
            state_writer
                .save_entity_typed::<FirstMintSet>(key, None)
                .unwrap();
        }

        state_writer.commit().unwrap();

        // Only Q's 300 rows remain staged for epoch 6.
        assert_eq!(epoch_6(&domain).len(), 300);

        seal_as(&domain, &domain).unwrap();

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
    }

    /// A list carrying a duplicate subject is written again even when every
    /// subject is indexed in the epoch.
    #[test]
    fn a_list_with_duplicate_subjects_is_written_again() {
        let clean = seeded();
        seal_as(&clean, &clean).unwrap();

        let domain = seeded();
        let rows = epoch_6(&domain);
        let mut listed: Vec<Vec<u8>> = rows.iter().map(FirstMintSet::subject).collect();
        listed.push(listed[0].clone());

        let indexed: Vec<_> = rows.iter().map(|row| (row.subject(), row.slot)).collect();
        seal_earlier(&domain, 6, listed, vec![], &indexed);

        seal_as(&domain, &domain).unwrap();

        assert_eq!(logs(&domain), logs(&clean));
        assert_eq!(pages(&domain), pages(&clean));
    }
}
