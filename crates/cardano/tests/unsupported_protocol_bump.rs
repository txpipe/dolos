//! A protocol bump past what this release knows, driven through the real
//! ESTART work unit.
//!
//! Migrating the pparams across a hard fork needs a rule per bump. A bump
//! with no rule used to reach an `unimplemented!()` inside the epoch
//! transition's `apply`, panicking the node mid-boundary (#1033). The
//! boundary now stops with an error before it writes anything.

use std::sync::Arc;

use dolos_core::{
    sync::execute_work_unit, Domain as _, Genesis, StateStore as _, StateWriter as _,
};
use dolos_testing::toy_domain::ToyDomain;

use dolos_cardano::{estart::EstartWorkUnit, forks::LATEST_PROTOCOL, EpochState, PParamValue};

/// The devnet genesis, started at the latest protocol this release knows.
fn genesis_at_latest_protocol() -> Arc<Genesis> {
    let mut genesis = dolos_cardano::include::devnet::load();
    genesis.force_protocol = Some(LATEST_PROTOCOL.into());

    Arc::new(genesis)
}

/// Schedule the next epoch's pparams at `major`, the way an enacted hard
/// fork does.
fn schedule_protocol(domain: &ToyDomain, major: u16) {
    let mut epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();

    let next = epoch
        .pparams
        .unwrap_live()
        .clone()
        .with(PParamValue::ProtocolVersion((major as u64, 0)));

    epoch.pparams.schedule(epoch.number, Some(next));

    let writer = domain.state().start_writer().unwrap();
    writer.write_entity_typed(&(), &epoch).unwrap();
    writer.commit().unwrap();
}

fn estart(domain: &ToyDomain) -> dolos_cardano::CardanoWorkUnit {
    let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).unwrap();
    let epoch = dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap();
    let slot = summary.epoch_start(epoch.number + 1);

    dolos_cardano::CardanoWorkUnit::Estart(Box::new(EstartWorkUnit::new(slot, domain.genesis())))
}

fn epoch(domain: &ToyDomain) -> EpochState {
    dolos_cardano::load_epoch::<ToyDomain>(domain.state()).unwrap()
}

#[test]
fn a_bump_past_the_latest_protocol_stops_the_boundary_with_an_error() {
    let domain = ToyDomain::new_with_genesis(genesis_at_latest_protocol(), None, None);

    schedule_protocol(&domain, LATEST_PROTOCOL + 1);

    let before = epoch(&domain);

    let err = execute_work_unit(&domain, &mut estart(&domain)).unwrap_err();

    let message = err.to_string();
    let expected = format!(
        "from protocol version {LATEST_PROTOCOL} to {}",
        LATEST_PROTOCOL + 1
    );
    assert!(message.contains(&expected), "{message}");

    // Nothing of the boundary landed: the epoch didn't advance and no shard
    // recorded progress, so a release that knows the bump resumes it whole.
    let after = epoch(&domain);
    assert_eq!(after.number, before.number);
    assert!(after.estart_progress.is_none());
    assert_eq!(
        after.pparams.unwrap_live().protocol_major(),
        Some(LATEST_PROTOCOL)
    );
}

/// The guard stays out of the way of a boundary without a bump.
#[test]
fn a_boundary_without_a_bump_crosses() {
    let domain = ToyDomain::new_with_genesis(genesis_at_latest_protocol(), None, None);

    let before = epoch(&domain);

    execute_work_unit(&domain, &mut estart(&domain)).unwrap();

    assert_eq!(epoch(&domain).number, before.number + 1);
}
