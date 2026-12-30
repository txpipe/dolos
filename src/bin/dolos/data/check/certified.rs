//! Certified-block completeness — Dijkstra blocks that carry a Leios
//! certificate must carry their endorser block's transactions.
//!
//! An endorser block is never empty under the ledger rules, so a stored block
//! whose `leios_certificate()` is present and whose transaction count is zero
//! lost its transactions on the way in. Because no block before protocol 12
//! can carry a certificate, stores that have not entered protocol 12 pass
//! without reading the archive.

use dolos_cardano::eras::load_chain_summary_from_state;
use dolos_core::{ArchiveStore, BlockBody, BlockSlot, ChainPoint, StateStore};
use indicatif::ProgressBar;
use miette::{Context as _, IntoDiagnostic as _};
use pallas::ledger::traverse::MultiEraBlock;

use super::{CheckKind, Issue};

const CHECK: CheckKind = CheckKind::CertifiedBlocks;
const DIJKSTRA_PROTOCOL: u16 = 12;

/// How many affected blocks to list individually before reporting only the
/// remaining count alongside the total.
const MAX_REPORTED_BLOCKS: usize = 20;

/// Walk archive blocks in chain order and report every block that carries a
/// Leios certificate with zero transactions, along with the previous block's
/// point where a rollback must go.
pub fn check_certified_blocks(
    blocks: impl Iterator<Item = (BlockSlot, BlockBody)>,
    initial_prev: Option<ChainPoint>,
    mut on_progress: impl FnMut(BlockSlot),
) -> Vec<Issue> {
    let mut issues = Vec::new();
    let mut prev = initial_prev;
    let mut affected = 0usize;

    for (slot, body) in blocks {
        on_progress(slot);

        let decoded = match MultiEraBlock::decode(&body) {
            Ok(block) => block,
            Err(err) => {
                issues.push(Issue::new(
                    CHECK,
                    format!("block at slot {slot} does not decode ({err})"),
                ));
                prev = None;
                continue;
            }
        };

        let hash = decoded.hash();

        if decoded.leios_certificate().is_some() && decoded.tx_count() == 0 {
            affected += 1;

            if affected <= MAX_REPORTED_BLOCKS {
                let rollback = match &prev {
                    Some(ChainPoint::Specific(prev_slot, prev_hash)) => {
                        format!(
                            "rollback target is previous block at slot {prev_slot} ({prev_hash})"
                        )
                    }
                    Some(point) => format!("rollback target is previous block {point}"),
                    None => match decoded.header().previous_hash() {
                        Some(prev_hash) => {
                            format!("previous block ({prev_hash}) is not in the archive")
                        }
                        None => "no previous block in the archive".to_string(),
                    },
                };

                issues.push(Issue::new(
                    CHECK,
                    format!(
                        "certified block {hash} at slot {slot} carries a Leios certificate with \
                         no transactions; {rollback}"
                    ),
                ));
            }
        }

        prev = Some(ChainPoint::Specific(slot, hash));
    }

    if affected > MAX_REPORTED_BLOCKS {
        issues.push(Issue::new(
            CHECK,
            format!(
                "{affected} certified block(s) without transactions found in total; {} further \
                 block(s) not listed individually",
                affected - MAX_REPORTED_BLOCKS,
            ),
        ));
    }

    issues
}

/// Check the archive starting at the first era with protocol 12 or later.
/// Returns immediately without reading the archive when no such era exists.
pub fn check_stores(
    state: &impl StateStore,
    archive: &impl ArchiveStore,
    on_progress: impl FnMut(BlockSlot),
) -> miette::Result<Vec<Issue>> {
    let summary = load_chain_summary_from_state(state)
        .into_diagnostic()
        .context("reading the era summary")?;

    let Some(start_slot) = summary.first_slot_with_protocol(DIJKSTRA_PROTOCOL) else {
        return Ok(Vec::new());
    };

    let initial_prev = if start_slot > 0 {
        archive
            .get_range(None, Some(start_slot))
            .into_diagnostic()
            .context("reading block before protocol 12")?
            .next_back()
            .and_then(|(slot, body)| {
                MultiEraBlock::decode(&body)
                    .ok()
                    .map(|block| ChainPoint::Specific(slot, block.hash()))
            })
    } else {
        None
    };

    let blocks = archive
        .get_range(Some(start_slot), None)
        .into_diagnostic()
        .context("iterating archive blocks from protocol 12")?;

    Ok(check_certified_blocks(blocks, initial_prev, on_progress))
}

pub fn run(stores: &crate::common::Stores, progress: &ProgressBar) -> miette::Result<Vec<Issue>> {
    let mut seen = 0u64;

    check_stores(&stores.state, &stores.archive, |slot| {
        seen += 1;

        if seen.is_multiple_of(10_000) {
            progress.set_message(format!("certified-blocks: slot {slot}"));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolos_cardano::model::{EraBoundary, EraKey, EraState};
    use dolos_core::{ArchiveWriter as _, StateWriter as _};
    use dolos_testing::{
        blocks::{make_conway_block_with_prev, make_dijkstra_block_with_raw_txs},
        faults::{FaultyArchiveStore, TestFault},
        measured::MeasuredStores,
        toy_domain::{MemoryStores, ToyStores as _},
    };

    fn sample_dijkstra_tx() -> Vec<u8> {
        hex::decode(
            include_str!("../../../../../crates/cardano/test_data/dijkstra-subtx.tx").trim(),
        )
        .unwrap()
    }

    fn era_state(
        protocol: u16,
        start_epoch: u64,
        start_slot: u64,
        end: Option<(u64, u64)>,
    ) -> EraState {
        EraState {
            start: EraBoundary {
                epoch: start_epoch,
                slot: start_slot,
                timestamp: 0,
            },
            end: end.map(|(epoch, slot)| EraBoundary {
                epoch,
                slot,
                timestamp: 0,
            }),
            epoch_length: 100,
            slot_length: 1,
            protocol,
        }
    }

    #[test]
    fn empty_certified_block_is_reported_with_previous_point() {
        let tx = sample_dijkstra_tx();
        let (p1, b1) = make_dijkstra_block_with_raw_txs(100, 1, None, &[], false, None);
        let (p2, b2) = make_dijkstra_block_with_raw_txs(101, 2, p1.hash(), &[&tx], true, None);
        let (p3, b3) = make_dijkstra_block_with_raw_txs(102, 3, p2.hash(), &[], true, None);

        let blocks = vec![
            (p1.slot(), b1.as_ref().clone()),
            (p2.slot(), b2.as_ref().clone()),
            (p3.slot(), b3.as_ref().clone()),
        ];

        let issues = check_certified_blocks(blocks.into_iter(), None, |_| {});

        assert_eq!(issues.len(), 1, "{issues:?}");
        assert_eq!(issues[0].check, CheckKind::CertifiedBlocks);
        let detail = &issues[0].detail;
        assert!(detail.contains("slot 102"), "{detail}");
        assert!(detail.contains(&p3.hash().unwrap().to_string()), "{detail}");
        assert!(detail.contains("slot 101"), "{detail}");
        assert!(detail.contains(&p2.hash().unwrap().to_string()), "{detail}");
    }

    #[test]
    fn ordinary_and_inlined_certified_blocks_pass() {
        let tx = sample_dijkstra_tx();
        let (p0, b0) = make_conway_block_with_prev(99, None, 0);
        let (p1, b1) = make_dijkstra_block_with_raw_txs(100, 1, p0.hash(), &[], false, None);
        let (p2, b2) = make_dijkstra_block_with_raw_txs(101, 2, p1.hash(), &[&tx], true, None);

        let blocks = vec![
            (p0.slot(), b0.as_ref().clone()),
            (p1.slot(), b1.as_ref().clone()),
            (p2.slot(), b2.as_ref().clone()),
        ];

        let issues = check_certified_blocks(blocks.into_iter(), None, |_| {});
        assert!(issues.is_empty(), "{issues:?}");
    }

    #[test]
    fn consecutive_empty_certified_blocks_report_each_immediate_predecessor() {
        let (p1, b1) = make_dijkstra_block_with_raw_txs(100, 1, None, &[], false, None);
        let (p2, b2) = make_dijkstra_block_with_raw_txs(101, 2, p1.hash(), &[], true, None);
        let (p3, b3) = make_dijkstra_block_with_raw_txs(102, 3, p2.hash(), &[], true, None);
        let issues = check_certified_blocks(
            vec![
                (p1.slot(), b1.as_ref().clone()),
                (p2.slot(), b2.as_ref().clone()),
                (p3.slot(), b3.as_ref().clone()),
            ]
            .into_iter(),
            None,
            |_| {},
        );

        assert_eq!(issues.len(), 2, "{issues:?}");
        for (issue, prev) in issues.iter().zip([p1, p2]) {
            let rollback = format!(
                "rollback target is previous block at slot {} ({})",
                prev.slot(),
                prev.hash().unwrap(),
            );
            assert!(issue.detail.contains(&rollback), "{}", issue.detail);
        }
    }

    #[test]
    fn stops_listing_after_twenty_and_reports_total() {
        let (first, first_body) = make_dijkstra_block_with_raw_txs(100, 1, None, &[], false, None);
        let mut prev = first.hash();
        let mut blocks = vec![(first.slot(), first_body.as_ref().clone())];

        for i in 1..=25u64 {
            let (point, body) =
                make_dijkstra_block_with_raw_txs(100 + i, 1 + i, prev, &[], true, None);
            prev = point.hash();
            blocks.push((point.slot(), body.as_ref().clone()));
        }

        let issues = check_certified_blocks(blocks.into_iter(), None, |_| {});

        assert_eq!(issues.len(), MAX_REPORTED_BLOCKS + 1, "{issues:?}");
        for i in 1..=MAX_REPORTED_BLOCKS {
            let expected_slot = 100 + i as u64;
            assert!(
                issues[i - 1]
                    .detail
                    .contains(&format!("slot {expected_slot}")),
                "{}",
                issues[i - 1].detail
            );
        }
        let summary = &issues[MAX_REPORTED_BLOCKS].detail;
        assert!(summary.contains("25 certified block(s)"), "{summary}");
        assert!(summary.contains("5 further block(s)"), "{summary}");
    }

    #[test]
    fn first_block_empty_certified_uses_initial_prev_and_handles_none() {
        let (prev_point, _) = make_conway_block_with_prev(99, None, 0);
        let (point, body) =
            make_dijkstra_block_with_raw_txs(100, 1, prev_point.hash(), &[], true, None);

        let with_prev = check_certified_blocks(
            std::iter::once((point.slot(), body.as_ref().clone())),
            Some(prev_point.clone()),
            |_| {},
        );
        assert_eq!(with_prev.len(), 1, "{with_prev:?}");
        assert!(
            with_prev[0].detail.contains("slot 99"),
            "{}",
            with_prev[0].detail
        );
        assert!(
            with_prev[0]
                .detail
                .contains(&prev_point.hash().unwrap().to_string()),
            "{}",
            with_prev[0].detail
        );

        let without_prev = check_certified_blocks(
            std::iter::once((point.slot(), body.as_ref().clone())),
            None,
            |_| {},
        );
        assert_eq!(without_prev.len(), 1, "{without_prev:?}");
        assert!(
            without_prev[0].detail.contains("is not in the archive"),
            "{}",
            without_prev[0].detail
        );
        assert!(
            without_prev[0]
                .detail
                .contains(&prev_point.hash().unwrap().to_string()),
            "{}",
            without_prev[0].detail
        );
    }

    #[test]
    fn undecodable_block_is_reported_and_scan_continues() {
        let (point, body) = make_dijkstra_block_with_raw_txs(101, 2, None, &[], true, None);
        let blocks = vec![
            (100, vec![0xFF, 0xFF, 0xFF]),
            (point.slot(), body.as_ref().clone()),
        ];

        let issues = check_certified_blocks(blocks.into_iter(), None, |_| {});

        assert_eq!(issues.len(), 2, "{issues:?}");
        assert!(
            issues[0].detail.contains("does not decode"),
            "{}",
            issues[0].detail
        );
        assert!(
            issues[1].detail.contains("slot 101"),
            "{}",
            issues[1].detail
        );
        assert!(
            issues[1]
                .detail
                .contains("no previous block in the archive"),
            "{}",
            issues[1].detail
        );
    }

    #[test]
    fn store_without_protocol_12_passes_without_reading_archive() {
        let stores = MeasuredStores::<MemoryStores>::open();

        let state_writer = stores.state().start_writer().unwrap();
        state_writer
            .write_entity_typed(&EraKey::from(9u16), &era_state(9, 0, 0, Some((10, 1_000))))
            .unwrap();
        state_writer
            .write_entity_typed(&EraKey::from(11u16), &era_state(11, 10, 1_000, None))
            .unwrap();
        state_writer.commit().unwrap();

        let (point, body) = make_dijkstra_block_with_raw_txs(1_001, 1, None, &[], true, None);
        let archive_writer = stores.archive().start_writer().unwrap();
        archive_writer.apply(&point, &body).unwrap();
        archive_writer.commit().unwrap();

        stores.archive().counters.reset();

        let issues = check_stores(stores.state(), stores.archive(), |_| {}).unwrap();

        assert!(issues.is_empty(), "{issues:?}");
        assert_eq!(stores.archive().counters.snapshot().block_reads, 0);
    }

    #[test]
    fn store_with_protocol_12_scans_from_protocol_12_start() {
        let stores = MeasuredStores::<MemoryStores>::open();

        let state_writer = stores.state().start_writer().unwrap();
        state_writer
            .write_entity_typed(&EraKey::from(9u16), &era_state(9, 0, 0, Some((10, 1_000))))
            .unwrap();
        state_writer
            .write_entity_typed(&EraKey::from(12u16), &era_state(12, 10, 1_000, None))
            .unwrap();
        state_writer.commit().unwrap();

        let tx = sample_dijkstra_tx();
        let archive_writer = stores.archive().start_writer().unwrap();

        let mut prev = None;
        for (i, slot) in [10, 20, 30, 999].into_iter().enumerate() {
            let (point, body) = make_conway_block_with_prev(slot, prev, i as u64);
            prev = point.hash();
            archive_writer.apply(&point, &body).unwrap();
        }

        let (p_ord, b_ord) = make_dijkstra_block_with_raw_txs(1_000, 4, prev, &[], false, None);
        let (p_inlined, b_inlined) =
            make_dijkstra_block_with_raw_txs(1_001, 5, p_ord.hash(), &[&tx], true, None);
        let (p_empty, b_empty) =
            make_dijkstra_block_with_raw_txs(1_002, 6, p_inlined.hash(), &[], true, None);

        archive_writer.apply(&p_ord, &b_ord).unwrap();
        archive_writer.apply(&p_inlined, &b_inlined).unwrap();
        archive_writer.apply(&p_empty, &b_empty).unwrap();
        archive_writer.commit().unwrap();

        stores.archive().counters.reset();

        let issues = check_stores(stores.state(), stores.archive(), |_| {}).unwrap();

        assert_eq!(issues.len(), 1, "{issues:?}");
        assert!(
            issues[0].detail.contains("slot 1002"),
            "{}",
            issues[0].detail
        );
        assert!(
            issues[0].detail.contains("slot 1001"),
            "{}",
            issues[0].detail
        );
        assert!(
            issues[0]
                .detail
                .contains(&p_inlined.hash().unwrap().to_string()),
            "{}",
            issues[0].detail
        );
        // Reads only the block right before protocol 12 (slot 999) plus the 3
        // protocol-12 blocks.
        assert_eq!(stores.archive().counters.snapshot().block_reads, 4);
    }

    #[test]
    fn store_without_protocol_12_passes_when_archive_reads_fail() {
        let stores = MemoryStores::open();
        let writer = stores.state().start_writer().unwrap();
        writer
            .write_entity_typed(&EraKey::from(11u16), &era_state(11, 0, 0, None))
            .unwrap();
        writer.commit().unwrap();

        let archive =
            FaultyArchiveStore::new(stores.archive().clone(), TestFault::ArchiveStoreError);
        assert!(archive.get_oldest_slot().is_err());
        assert!(archive.get_range(None, None).is_err());
        let issues = check_stores(stores.state(), &archive, |_| {}).unwrap();
        assert!(issues.is_empty(), "{issues:?}");
    }

    #[test]
    fn first_protocol_12_finding_uses_nearest_pre_era_block() {
        let stores = MemoryStores::open();
        let state = stores.state().start_writer().unwrap();
        state
            .write_entity_typed(&EraKey::from(9u16), &era_state(9, 0, 0, Some((10, 1_000))))
            .unwrap();
        state
            .write_entity_typed(&EraKey::from(12u16), &era_state(12, 10, 1_000, None))
            .unwrap();
        state.commit().unwrap();

        let archive = stores.archive().start_writer().unwrap();
        let (oldest, old_body) = make_conway_block_with_prev(10, None, 0);
        let (prev, prev_body) = make_conway_block_with_prev(999, oldest.hash(), 1);
        let (affected, body) =
            make_dijkstra_block_with_raw_txs(1_000, 2, prev.hash(), &[], true, None);
        archive.apply(&oldest, &old_body).unwrap();
        archive.apply(&prev, &prev_body).unwrap();
        archive.apply(&affected, &body).unwrap();
        archive.commit().unwrap();

        let issues = check_stores(stores.state(), stores.archive(), |_| {}).unwrap();
        assert_eq!(issues.len(), 1, "{issues:?}");
        let detail = &issues[0].detail;
        assert!(
            detail.contains(&affected.hash().unwrap().to_string()),
            "{detail}"
        );
        let rollback = format!(
            "rollback target is previous block at slot 999 ({})",
            prev.hash().unwrap(),
        );
        assert!(detail.contains(&rollback), "{detail}");
    }
}
