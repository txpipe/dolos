//! A boundary resumed over a stored shard count that no sharded work can run
//! with stops before its work runs, through the executor the node runs.
//!
//! An in-flight RUPD, EWRAP or ESTART keeps the shard count it started with
//! in `EpochState`, and a restart resumes with it. Zero shards would make the
//! executor skip every per-shard phase and still run `finalize()`, closing
//! the phase without processing a single account, so the unit refuses the
//! count in `initialize()` instead (`CARDANO-008`).

use dolos_core::{
    sync::execute_work_unit, BrokenInvariant, ChainError, Domain as _, DomainError,
    StateStore as _, StateWriter as _,
};
use dolos_testing::toy_domain::ToyDomain;

use dolos_cardano::{
    estart::EstartWorkUnit, ewrap::EwrapWorkUnit, load_epoch, rupd::RupdWorkUnit, CardanoWorkUnit,
    EpochState, ShardProgress,
};

/// The boundary phases, each with its unit and the progress field it
/// resumes from.
const PHASES: [&str; 3] = ["rupd", "ewrap", "estart"];

fn unit(phase: &str, domain: &ToyDomain) -> CardanoWorkUnit {
    let genesis = domain.genesis();

    match phase {
        "rupd" => CardanoWorkUnit::Rupd(Box::new(RupdWorkUnit::new(0, genesis))),
        "ewrap" => CardanoWorkUnit::Ewrap(Box::new(EwrapWorkUnit::new(0, genesis))),
        "estart" => CardanoWorkUnit::Estart(Box::new(EstartWorkUnit::new(0, genesis))),
        _ => unreachable!(),
    }
}

fn store_progress(domain: &ToyDomain, phase: &str, progress: ShardProgress) -> EpochState {
    let mut epoch = load_epoch::<ToyDomain>(domain.state()).unwrap();

    match phase {
        "rupd" => epoch.rupd_progress = Some(progress),
        "ewrap" => epoch.ewrap_progress = Some(progress),
        "estart" => epoch.estart_progress = Some(progress),
        _ => unreachable!(),
    }

    let writer = domain.state().start_writer().unwrap();
    writer.write_entity_typed(&(), &epoch).unwrap();
    writer.commit().unwrap();

    epoch
}

fn assert_refused(phase: &str, error: DomainError, total: u32) {
    assert!(
        matches!(
            &error,
            DomainError::ChainError(ChainError::BrokenInvariant(
                BrokenInvariant::InvalidShardCount { phase: refused, total: stored }
            )) if *refused == phase && *stored == total
        ),
        "{phase}: {error}"
    );
}

#[test]
fn a_boundary_with_zero_stored_shards_stops_before_its_work() {
    for phase in PHASES {
        let domain = ToyDomain::new(None, None);
        let stored = store_progress(
            &domain,
            phase,
            ShardProgress {
                committed: 0,
                total: 0,
            },
        );

        let error = execute_work_unit(&domain, &mut unit(phase, &domain)).unwrap_err();

        assert_refused(phase, error, 0);

        // Nothing ran: no shard, and no finalize closing the phase.
        let epoch = load_epoch::<ToyDomain>(domain.state()).unwrap();
        assert_eq!(epoch, stored, "{phase}: the epoch state changed");
    }
}

#[test]
fn a_boundary_with_a_stored_shard_count_that_does_not_divide_the_key_space_stops() {
    for phase in PHASES {
        let domain = ToyDomain::new(None, None);
        store_progress(
            &domain,
            phase,
            ShardProgress {
                committed: 1,
                total: 3,
            },
        );

        let error = execute_work_unit(&domain, &mut unit(phase, &domain)).unwrap_err();

        assert_refused(phase, error, 3);
    }
}

#[test]
fn units_report_a_nonzero_shard_count_before_initialize() {
    let domain = ToyDomain::new(None, None);

    for phase in PHASES {
        let work = unit(phase, &domain);
        let total = dolos_core::WorkUnit::<ToyDomain>::total_shards(&work);

        assert!(total.get() >= 1, "{phase}");
    }
}
