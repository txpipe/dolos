//! `dolos data check` — store consistency an operator can run.
//!
//! A Dolos data directory holds mutually redundant, derived data: the archive
//! holds the chain and where to find it, the state holds what replaying it
//! produces. This command audits what is already on disk, read-only, and
//! reports every disagreement it finds rather than stopping at the first.
//!
//! It is the at-rest complement of the sync-time guards, not a replacement:
//! `dolos data status` still owns the WAL, and nothing here runs during sync
//! or repairs anything it finds. It opens the stores without writing to them,
//! prints what it found on stdout, and exits 3 when that is anything.
//!
//! Each check lives in its own module and exposes a pure function over the
//! data it inspects plus a `run` that reads that data from the open stores.
//! The rules themselves come from the ledger code wherever the ledger has
//! one — `consensus::check_extension` for block continuity, `Pots` for the
//! pot arithmetic, `ProposalState::is_active` for the live proposal set — so
//! that a check cannot be wrong on its own about a rule the node already
//! implements.

use clap::ValueEnum;
use dolos_core::config::RootConfig;
use serde::Serialize;
use std::time::{Duration, Instant};

use crate::output::{FormatArgs, Unhealthy};

mod accounts;
mod archive;
mod certified;
mod cursors;
mod epoch_log;
mod totals;

/// The checks, cheapest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CheckKind {
    /// WAL, archive and state tips tell one story
    Cursors,
    /// the archive's blocks form a chain
    ArchiveContinuity,
    /// Leios-certified blocks carry their transactions
    CertifiedBlocks,
    /// account epoch positions agree with the live epoch
    AccountEpochs,
    /// the archive's epoch log is contiguous and complete
    EpochLog,
    /// pot totals and delegation referents (scans the whole UTxO set)
    Totals,
}

impl CheckKind {
    const ALL: [CheckKind; 6] = [
        CheckKind::Cursors,
        CheckKind::ArchiveContinuity,
        CheckKind::CertifiedBlocks,
        CheckKind::AccountEpochs,
        CheckKind::EpochLog,
        CheckKind::Totals,
    ];

    fn name(&self) -> &'static str {
        match self {
            CheckKind::Cursors => "cursors",
            CheckKind::ArchiveContinuity => "archive-continuity",
            CheckKind::CertifiedBlocks => "certified-blocks",
            CheckKind::AccountEpochs => "account-epochs",
            CheckKind::EpochLog => "epoch-log",
            CheckKind::Totals => "totals",
        }
    }
}

impl std::fmt::Display for CheckKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// One inconsistency, with enough context to act on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issue {
    pub check: CheckKind,
    pub detail: String,
}

impl Issue {
    pub fn new(check: CheckKind, detail: impl Into<String>) -> Self {
        Self {
            check,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for Issue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.check, self.detail)
    }
}

/// One invariant that cannot be asserted at this particular store position.
///
/// This is deliberately not an [`Issue`]: a known structural limit must stay
/// visible to the operator without making a consistent store fail the check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotAssertable {
    pub check: CheckKind,
    pub detail: String,
}

impl NotAssertable {
    pub fn new(check: CheckKind, detail: impl Into<String>) -> Self {
        Self {
            check,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for NotAssertable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.check, self.detail)
    }
}

/// Findings from one check, separating inconsistencies from structural skips.
#[derive(Debug, Default)]
pub struct CheckResult {
    pub issues: Vec<Issue>,
    pub not_assertable: Vec<NotAssertable>,
}

impl From<Vec<Issue>> for CheckResult {
    fn from(issues: Vec<Issue>) -> Self {
        Self {
            issues,
            not_assertable: Vec::new(),
        }
    }
}

#[derive(Debug, clap::Args)]
pub struct Args {
    /// check to run; repeatable, runs all of them when omitted
    #[arg(long = "check", value_enum)]
    checks: Vec<CheckKind>,

    #[command(flatten)]
    format: FormatArgs,
}

impl Args {
    /// The checks to run, in cheapest-first order and without duplicates,
    /// however the operator listed them.
    fn selected(&self) -> Vec<CheckKind> {
        if self.checks.is_empty() {
            return CheckKind::ALL.to_vec();
        }

        CheckKind::ALL
            .into_iter()
            .filter(|kind| self.checks.contains(kind))
            .collect()
    }
}

/// What one check found, and what it cost, reported whether or not it found
/// anything.
///
/// The full-scan checks are minutes on mainnet, and an operator deciding
/// whether to run this after every restore needs the number rather than a
/// warning about it.
#[derive(Debug, Serialize)]
struct Ran {
    check: CheckKind,
    #[serde(skip)]
    elapsed: Duration,
    elapsed_ms: u128,
    issues: Vec<String>,
    not_assertable: Vec<String>,
}

#[derive(Debug, Serialize)]
struct Report {
    checks: Vec<Ran>,
}

impl Report {
    fn issues(&self) -> usize {
        self.checks.iter().map(|ran| ran.issues.len()).sum()
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for ran in &self.checks {
            for detail in &ran.issues {
                writeln!(f, "[{}] {detail}", ran.check)?;
            }

            for detail in &ran.not_assertable {
                writeln!(f, "[{}] not assertable: {detail}", ran.check)?;
            }
        }

        writeln!(f)?;

        for ran in &self.checks {
            let skipped = match ran.not_assertable.len() {
                0 => String::new(),
                count => format!(", {count} not assertable at this tip"),
            };

            writeln!(
                f,
                "{:<20} {:>10.2?}  {} issue(s){}",
                ran.check.name(),
                ran.elapsed,
                ran.issues.len(),
                skipped,
            )?;
        }

        if self.issues() == 0 {
            write!(f, "\nno consistency issues found")?;
        }

        Ok(())
    }
}

pub fn run(
    config: &RootConfig,
    args: &Args,
    feedback: &crate::feedback::Feedback,
) -> miette::Result<()> {
    // on stderr, so a store read as empty is said apart from the report
    crate::common::setup_tracing_warnings()?;

    let stores = crate::common::open_existing_stores(config, dolos::storage::Access::Observe)?;
    let genesis = crate::common::open_genesis(config)?;

    let mut report = Report { checks: Vec::new() };

    for check in args.selected() {
        let progress = feedback.indeterminate_progress_bar();
        progress.set_message(format!("running check {check}"));

        let started = Instant::now();

        let found = match check {
            CheckKind::Cursors => cursors::run(&stores).map(CheckResult::from),
            CheckKind::ArchiveContinuity => archive::run(&stores, &progress).map(CheckResult::from),
            CheckKind::CertifiedBlocks => certified::run(&stores, &progress).map(CheckResult::from),
            CheckKind::AccountEpochs => accounts::run(&stores, &progress).map(CheckResult::from),
            CheckKind::EpochLog => epoch_log::run(&stores).map(CheckResult::from),
            CheckKind::Totals => totals::run(&stores, &genesis, &progress),
        };

        let elapsed = started.elapsed();

        // Before `?`, so a check that fails outright does not leave its
        // spinner running underneath the error report.
        progress.finish_and_clear();

        let found = found?;

        report.checks.push(Ran {
            check,
            elapsed,
            elapsed_ms: elapsed.as_millis(),
            issues: found.issues.into_iter().map(|x| x.detail).collect(),
            not_assertable: found.not_assertable.into_iter().map(|x| x.detail).collect(),
        });
    }

    crate::output::emit(&report, &args.format)?;

    match report.issues() {
        0 => Ok(()),
        issues => Err(Unhealthy(format!(
            "found {issues} consistency issue(s) across {} check(s)",
            report
                .checks
                .iter()
                .filter(|ran| !ran.issues.is_empty())
                .count(),
        ))
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolos_cardano::model::{
        AccountKey, AccountState, DRepKey, EpochState, PoolKey, PoolParams, PoolSnapshot, PoolState,
    };
    use dolos_core::{ArchiveStore as _, Domain as _, StateStore as _, WalStore as _};
    use dolos_core::{ArchiveWriter as _, ChainPoint, StateWriter as _};
    use dolos_testing::blocks::make_conway_block_with_prev;
    use dolos_testing::toy_domain::ToyDomain;
    use pallas::ledger::primitives::conway::{DRep, RationalNumber};
    use pallas::ledger::primitives::StakeCredential;

    fn live_epoch(domain: &ToyDomain) -> EpochState {
        domain
            .state()
            .read_entity_typed::<EpochState>(&())
            .unwrap()
            .expect("the harness bootstraps an epoch state")
    }

    /// Every check, driven off a harness-built store exactly as `run` drives
    /// it off an open data directory.
    ///
    /// This is the one place the suite reads real stores rather than
    /// fabricated inputs, so it is what proves the namespaces, the log keys
    /// and the iterator adapters are the ones the node actually writes.
    fn check_everything(domain: &ToyDomain) -> Vec<Issue> {
        let epoch = live_epoch(domain);

        let mut issues: Vec<Issue> = Vec::new();

        let tips = cursors::Tips {
            wal_start: domain.wal().find_start().unwrap().map(|(x, _)| x),
            wal_tip: domain.wal().find_tip().unwrap().map(|(x, _)| x),
            archive_start: domain
                .archive()
                .get_range(None, None)
                .unwrap()
                .next()
                .map(|(slot, _)| slot),
            archive_tip: domain.archive().get_tip().unwrap().map(|(slot, _)| slot),
            state: domain.state().read_cursor().unwrap(),
        };

        issues.extend(cursors::check_cursors(&tips));

        issues.extend(archive::check_continuity(
            domain.archive().get_range(None, None).unwrap(),
            |_| {},
        ));

        issues.extend(certified::check_stores(domain.state(), domain.archive(), |_| {}).unwrap());

        issues.extend(accounts::check_shard_cursors(&epoch));

        issues.extend(accounts::check_account_epochs(
            domain
                .state()
                .iter_entities_typed::<AccountState>(None)
                .unwrap(),
            epoch.number,
            |_| {},
        ));

        issues.extend(epoch_log::check_epoch_log(
            domain
                .archive()
                .iter_logs_typed::<EpochState>(None)
                .unwrap(),
            epoch.number,
        ));

        let boundaries = totals::check_boundaries(
            domain
                .archive()
                .iter_logs_typed::<EpochState>(None)
                .unwrap()
                .map(|record| record.map(|(_, _, snapshot)| snapshot)),
            Some(&epoch),
        );

        issues.extend(boundaries.issues);

        let anchors = totals::load_anchors(domain.state(), &epoch, boundaries.pv10_epoch).unwrap();

        let (found, referent_issues) =
            totals::recompute(domain.state(), domain.archive(), anchors, |_, _| {}).unwrap();
        issues.extend(referent_issues);
        issues.extend(
            totals::check_pots(
                &totals::live_pots(&epoch).expect("harness epoch can be placed at the tip"),
                &found,
                totals::SupplyCheck::Exact {
                    max_supply: domain
                        .genesis()
                        .shelley
                        .max_lovelace_supply
                        .expect("the test genesis fixes a maximum supply"),
                },
            )
            .issues,
        );

        issues
    }

    /// The other half of every corruption fixture below: a store the node
    /// itself produced, which none of the checks may complain about. Without
    /// it a check that reported everything would look just as green.
    #[test]
    fn an_intact_harness_store_reports_nothing() {
        let issues = check_everything(&ToyDomain::new(None, None));

        assert!(issues.is_empty(), "{issues:#?}");
    }

    /// Which checks fired, so a fixture can assert that its corruption — and
    /// only its corruption — was reported.
    fn fired(issues: &[Issue]) -> Vec<CheckKind> {
        let mut kinds: Vec<CheckKind> = issues.iter().map(|x| x.check).collect();
        kinds.sort();
        kinds.dedup();
        kinds
    }

    /// A state cursor pushed past everything else — the shape `dolos sync
    /// recover --discard-wal` exists to repair.
    #[test]
    fn a_state_cursor_ahead_of_the_stores_is_reported() {
        let domain = ToyDomain::new(None, None);

        let writer = domain.state().start_writer().unwrap();
        writer.set_cursor(ChainPoint::Slot(9_000)).unwrap();
        writer.commit().unwrap();

        let issues = check_everything(&domain);

        assert_eq!(fired(&issues), vec![CheckKind::Cursors], "{issues:#?}");
    }

    /// A block in the archive whose declared parent is not the block before
    /// it.
    #[test]
    fn a_broken_archive_chain_is_reported() {
        let domain = ToyDomain::new(None, None);

        let (first, first_body) = make_conway_block_with_prev(100, None, 0);
        let orphan = pallas::crypto::hash::Hash::from([0xEE; 32]);
        let (_, second_body) = make_conway_block_with_prev(101, Some(orphan), 1);

        let writer = domain.archive().start_writer().unwrap();
        writer.apply(&first, &first_body).unwrap();
        writer.apply(&ChainPoint::Slot(101), &second_body).unwrap();
        writer.commit().unwrap();

        let issues = check_everything(&domain);

        assert!(
            issues
                .iter()
                .any(|x| x.check == CheckKind::ArchiveContinuity
                    && x.detail.contains(&hex::encode(orphan))),
            "{issues:#?}"
        );
    }

    /// An account ESTART never rotated.
    #[test]
    fn a_stale_account_is_reported() {
        let domain = ToyDomain::new(None, None);
        let epoch = live_epoch(&domain);

        let credential = StakeCredential::AddrKeyhash([0x42; 28].into());
        let key = AccountKey::from(&credential);
        let account = AccountState::new(epoch.number + 3, credential);

        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&key, &account).unwrap();
        writer.commit().unwrap();

        let issues = check_everything(&domain);

        assert_eq!(
            fired(&issues),
            vec![CheckKind::AccountEpochs],
            "{issues:#?}"
        );
    }

    /// A snapshot in the `epochs` log that no boundary can have written.
    #[test]
    fn a_broken_epoch_log_is_reported() {
        let domain = ToyDomain::new(None, None);
        let epoch = live_epoch(&domain);

        let future = EpochState {
            number: epoch.number + 5,
            ..epoch.clone()
        };

        let writer = domain.archive().start_writer().unwrap();
        writer.write_log_typed(1_000_000, &(), &future).unwrap();
        writer.commit().unwrap();

        let issues = check_everything(&domain);

        assert_eq!(fired(&issues), vec![CheckKind::EpochLog], "{issues:#?}");
    }

    /// A doctored pot figure: the UTxO set is intact, the pot is not.
    #[test]
    fn a_doctored_pot_is_reported() {
        let domain = ToyDomain::new(None, None);

        let mut epoch = live_epoch(&domain);
        epoch.initial_pots.utxos += 1_000_000;

        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&(), &epoch).unwrap();
        writer.commit().unwrap();

        let issues = check_everything(&domain);

        assert!(
            issues
                .iter()
                .any(|x| x.check == CheckKind::Totals && x.detail.contains("the utxo pot claims")),
            "{issues:#?}"
        );
    }

    /// A delegation that resolves must be read as resolving — through the
    /// store, not through a hand-built referent set. The fixture writes the
    /// pool the way the node writes it and reads it back the way the check
    /// reads it, which is how a key-shape mismatch between the two shows.
    #[test]
    fn a_delegation_to_a_stored_pool_is_not_dangling() {
        let domain = ToyDomain::new(None, None);
        let epoch = live_epoch(&domain);

        let operator = pallas::crypto::hash::Hash::<28>::from([0x77; 28]);

        let snapshot = |is_retired| PoolSnapshot {
            is_retired,
            blocks_minted: 0,
            params: PoolParams {
                vrf_keyhash: pallas::crypto::hash::Hash::from([0; 32]),
                pledge: 0,
                cost: 0,
                margin: RationalNumber {
                    numerator: 0,
                    denominator: 1,
                },
                reward_account: vec![0; 29],
                pool_owners: Vec::new(),
                relays: Vec::new(),
                pool_metadata: None,
            },
            is_new: false,
            stake: None,
            delegators: None,
            live_pledge: None,
        };

        let pool = PoolState {
            operator,
            snapshot: dolos_cardano::model::EpochValue::with_live(epoch.number, snapshot(false)),
            retiring_epoch: None,
            deposit: 500_000_000,
            calidus: None,
        };

        let retired_operator = pallas::crypto::hash::Hash::<28>::from([0x78; 28]);
        let retired_pool = PoolState {
            operator: retired_operator,
            snapshot: dolos_cardano::model::EpochValue::with_live(epoch.number, snapshot(true)),
            ..pool.clone()
        };

        let credential = StakeCredential::AddrKeyhash([0x43; 28].into());
        let key = AccountKey::from(&credential);

        let mut account = AccountState::new(epoch.number, credential);
        account.pool = dolos_cardano::model::EpochValue::with_live(
            epoch.number,
            dolos_cardano::model::PoolDelegation::Pool(operator),
        );

        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(&PoolKey(operator), &pool)
            .unwrap();
        writer
            .write_entity_typed(&PoolKey(retired_operator), &retired_pool)
            .unwrap();
        writer.write_entity_typed(&key, &account).unwrap();
        writer.commit().unwrap();

        let (found, issues) = totals::recompute(
            domain.state(),
            domain.archive(),
            Default::default(),
            |_, _| {},
        )
        .unwrap();

        assert!(issues.is_empty(), "{issues:#?}");
        assert_eq!(found.registered_pools, 1);
    }

    /// The corruption fixture for the other side of the same check: the same
    /// account, with no pool written at all.
    #[test]
    fn a_delegation_to_no_pool_is_dangling() {
        let domain = ToyDomain::new(None, None);
        let epoch = live_epoch(&domain);

        let operator = pallas::crypto::hash::Hash::<28>::from([0x77; 28]);
        let credential = StakeCredential::AddrKeyhash([0x43; 28].into());
        let key = AccountKey::from(&credential);

        let mut account = AccountState::new(epoch.number, credential);
        account.pool = dolos_cardano::model::EpochValue::with_live(
            epoch.number,
            dolos_cardano::model::PoolDelegation::Pool(operator),
        );

        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&key, &account).unwrap();
        writer.commit().unwrap();

        let (_, issues) = totals::recompute(
            domain.state(),
            domain.archive(),
            Default::default(),
            |_, _| {},
        )
        .unwrap();

        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert!(
            issues[0].detail.contains(&hex::encode(operator)),
            "{}",
            issues[0].detail
        );
    }

    /// The `epochs` log entry for one epoch, keyed the way EWRAP keys it.
    fn write_snapshot(domain: &ToyDomain, slot: u64, snapshot: &EpochState) {
        let writer = domain.archive().start_writer().unwrap();
        writer.write_log_typed(slot, &(), snapshot).unwrap();
        writer.commit().unwrap();
    }

    /// A pair of logged snapshots that form one hand-off: an epoch closed
    /// with end stats, and the epoch after it claiming the pots it was
    /// handed.
    ///
    /// The arithmetic itself is unit-tested in `totals`; what this pair is
    /// for is the plumbing — the log key EWRAP writes, the typed iterator the
    /// check reads it back through, and the live epoch on the far end.
    fn log_a_hand_off(domain: &ToyDomain, doctor: impl Fn(&mut EpochState)) -> Vec<Issue> {
        let live = live_epoch(domain);

        let mut closing = live.clone();
        closing.end = Some(dolos_cardano::model::EndStats::default());
        write_snapshot(domain, 1_000_000, &closing);

        let mut opening = closing.clone();
        opening.number = closing.number + 1;
        doctor(&mut opening);
        write_snapshot(domain, 2_000_000, &opening);

        check_everything(domain)
    }

    /// An epoch that moved nothing hands on exactly what it started with, and
    /// replaying it through the store must say so.
    #[test]
    fn an_intact_hand_off_in_the_epoch_log_is_not_reported() {
        let issues = log_a_hand_off(&ToyDomain::new(None, None), |_| {});

        assert!(
            !issues.iter().any(|x| x.check == CheckKind::Totals),
            "{issues:#?}"
        );
    }

    /// The corruption fixture: an epoch claiming pots the previous epoch's
    /// own recorded inputs do not produce. This is the treasury — one of the
    /// three pots the tip comparison has nothing to say about.
    #[test]
    fn a_doctored_hand_off_in_the_epoch_log_is_reported() {
        let issues = log_a_hand_off(&ToyDomain::new(None, None), |opening| {
            opening.initial_pots.treasury += 1_000_000;
        });

        assert!(
            issues
                .iter()
                .any(|x| x.check == CheckKind::Totals && x.detail.contains("a treasury of")),
            "{issues:#?}"
        );
    }

    /// Write an account whose live vote delegation names `drep`, the way the
    /// node writes one.
    fn write_voter(domain: &ToyDomain, seed: u8, drep: DRep, slot: u64) {
        let epoch = live_epoch(domain).number;

        let credential = StakeCredential::AddrKeyhash([seed; 28].into());
        let key = AccountKey::from(&credential);

        let mut account = AccountState::new(epoch, credential);
        account.drep = dolos_cardano::model::EpochValue::with_live(
            epoch,
            dolos_cardano::model::DRepDelegation::Delegated(drep),
        );
        account.vote_delegated_at = Some((slot, 0));

        let writer = domain.state().start_writer().unwrap();
        writer.write_entity_typed(&key, &account).unwrap();
        writer.commit().unwrap();
    }

    /// Write a DRep row under the key `identifier` maps to — which is how
    /// the node keys one, and what rule 1 checks the row against.
    fn write_drep(
        domain: &ToyDomain,
        key_of: &DRep,
        identifier: DRep,
        unregistered_at: Option<(u64, usize)>,
    ) {
        let mut drep = dolos_cardano::model::DRepState::new(
            identifier,
            dolos_cardano::model::DRepExpiry::new(0, 0),
        );
        drep.registered_at = Some((1, 0));
        drep.unregistered_at = unregistered_at;

        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(&DRepKey::from(key_of), &drep)
            .unwrap();
        writer.commit().unwrap();
    }

    /// Write `drep`'s own row, registered at `registered` and unregistered at
    /// `unregistered`.
    fn write_drep_span(
        domain: &ToyDomain,
        drep: &DRep,
        registered: u64,
        unregistered: Option<u64>,
    ) {
        let mut row = dolos_cardano::model::DRepState::new(
            drep.clone(),
            dolos_cardano::model::DRepExpiry::new(0, 0),
        );
        row.registered_at = Some((registered, 0));
        row.unregistered_at = unregistered.map(|slot| (slot, 0));

        let writer = domain.state().start_writer().unwrap();
        writer
            .write_entity_typed(&DRepKey::from(drep), &row)
            .unwrap();
        writer.commit().unwrap();
    }

    fn read_drep(domain: &ToyDomain, key: &DRepKey) -> dolos_cardano::model::DRepState {
        domain
            .state()
            .read_entity_typed::<dolos_cardano::model::DRepState>(key)
            .unwrap()
            .expect("the drep row")
    }

    /// Move `drep`'s state row to the final-row log keyed at `slot`, by the
    /// write ESTART makes: the archive commits first, then the state deletes
    /// the row.
    fn move_drep_to_log(domain: &ToyDomain, drep: &DRep, slot: u64) {
        let key = DRepKey::from(drep);
        let row = read_drep(domain, &key);

        let mut finals = dolos_cardano::final_rows::FinalRows::default();
        finals.push(slot, &key, &row);

        let archive = domain.archive().start_writer().unwrap();
        let state = domain.state().start_writer().unwrap();
        finals.write(&state, &archive).unwrap();
        archive.commit().unwrap();
        state.commit().unwrap();
    }

    /// A DRep row reached through a `DRep::Key` that identifies itself as a
    /// `DRep::Script`. The key is derived from the identifier, so no node
    /// wrote this — and it takes the real store to prove the check reaches
    /// the row through the same derivation the writers use.
    #[test]
    fn a_drep_row_that_disagrees_with_its_own_key_is_reported() {
        let domain = ToyDomain::new(None, None);
        let hash = pallas::crypto::hash::Hash::<28>::from([0x51; 28]);

        write_drep(&domain, &DRep::Key(hash), DRep::Script(hash), None);
        write_voter(&domain, 0x52, DRep::Key(hash), 100);

        let (_, issues) = totals::recompute(
            domain.state(),
            domain.archive(),
            Default::default(),
            |_, _| {},
        )
        .unwrap();

        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert!(
            issues[0].detail.contains("identifies itself as script"),
            "{}",
            issues[0].detail
        );
    }

    /// A live delegation older than the retirement of the DRep it names: the
    /// drop `clears_drep_delegation` owed at the boundary after that
    /// retirement never landed.
    ///
    /// The [`totals::Anchors`] are passed rather than read off the store: the
    /// harness chain is parked on epoch 0, where every chain position it
    /// could place collapses to slot 0 and no dated rule can be stated at
    /// all. The store side — the rows, their keys, the iterators — is real.
    #[test]
    fn a_vote_delegation_a_retirement_owed_a_drop_is_reported() {
        let domain = ToyDomain::new(None, None);
        let drep = DRep::Key(pallas::crypto::hash::Hash::<28>::from([0x53; 28]));

        write_drep(&domain, &drep, drep.clone(), Some((200, 0)));
        write_voter(&domain, 0x54, drep, 100);

        let anchors = totals::Anchors {
            live_epoch_start: Some(500),
            pv10_boundary: None,
        };

        let (_, issues) =
            totals::recompute(domain.state(), domain.archive(), anchors, |_, _| {}).unwrap();

        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert!(issues[0].detail.contains("owed a drop"), "{}", issues[0]);
    }

    /// The same missing drop once ESTART has moved the retired DRep to the
    /// final-row log: the check reads the final row as it read the state row.
    #[test]
    fn a_drop_a_moved_drep_was_owed_is_reported() {
        let domain = ToyDomain::new(None, None);
        let drep = DRep::Key(pallas::crypto::hash::Hash::<28>::from([0x57; 28]));

        write_drep(&domain, &drep, drep.clone(), Some((200, 0)));
        write_voter(&domain, 0x58, drep.clone(), 100);
        move_drep_to_log(&domain, &drep, 300);

        let anchors = totals::Anchors {
            live_epoch_start: Some(500),
            pv10_boundary: Some(50),
        };

        let (_, issues) =
            totals::recompute(domain.state(), domain.archive(), anchors, |_, _| {}).unwrap();

        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert!(issues[0].detail.contains("owed a drop"), "{}", issues[0]);
    }

    /// A moved DRep that registered again: its fresh state row, never
    /// unregistered, replaces the final row, so a delegation older than the
    /// logged retirement owes no drop.
    #[test]
    fn a_fresh_state_row_replaces_the_final_row() {
        let domain = ToyDomain::new(None, None);
        let drep = DRep::Key(pallas::crypto::hash::Hash::<28>::from([0x59; 28]));

        write_drep_span(&domain, &drep, 1, Some(200));
        move_drep_to_log(&domain, &drep, 300);
        write_drep_span(&domain, &drep, 600, None);
        write_voter(&domain, 0x5a, drep, 100);

        let anchors = totals::Anchors {
            live_epoch_start: Some(500),
            pv10_boundary: Some(50),
        };

        let (_, issues) =
            totals::recompute(domain.state(), domain.archive(), anchors, |_, _| {}).unwrap();

        assert!(issues.is_empty(), "{issues:#?}");
    }

    /// A DRep moved twice: the newer final row replaces the older one, so a
    /// delegation between the two retirements owes the second retirement's
    /// drop.
    #[test]
    fn a_newer_final_row_replaces_an_older_one() {
        let domain = ToyDomain::new(None, None);
        let drep = DRep::Key(pallas::crypto::hash::Hash::<28>::from([0x5b; 28]));

        write_drep_span(&domain, &drep, 1, Some(200));
        move_drep_to_log(&domain, &drep, 300);
        write_drep_span(&domain, &drep, 600, Some(900));
        move_drep_to_log(&domain, &drep, 950);
        write_voter(&domain, 0x5c, drep, 700);

        let anchors = totals::Anchors {
            live_epoch_start: Some(1000),
            pv10_boundary: None,
        };

        let (_, issues) =
            totals::recompute(domain.state(), domain.archive(), anchors, |_, _| {}).unwrap();

        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert!(issues[0].detail.contains("owed a drop"), "{}", issues[0]);
    }

    /// A live delegation to a credential with no row at all, made before the
    /// protocol-10 boundary whose migration drops exactly those. A DRep that
    /// leaves state keeps its final row in the log until pruning drops it, so
    /// the absence is the migration missing, the row, or a pruned retirement
    /// whose drop is missing.
    ///
    /// The companion case — the same delegation made *after* that boundary,
    /// which is the shape the two legitimate preprod accounts have — is the
    /// `totals` unit fixture; see [`totals::Anchors`] for why the anchors are
    /// passed in here.
    #[test]
    fn a_vote_delegation_the_migration_should_have_dropped_is_reported() {
        let domain = ToyDomain::new(None, None);
        let drep = DRep::Key(pallas::crypto::hash::Hash::<28>::from([0x55; 28]));

        write_voter(&domain, 0x56, drep, 100);

        let anchors = totals::Anchors {
            live_epoch_start: Some(900),
            pv10_boundary: Some(500),
        };

        let (_, issues) =
            totals::recompute(domain.state(), domain.archive(), anchors, |_, _| {}).unwrap();

        assert_eq!(issues.len(), 1, "{issues:#?}");
        assert!(
            issues[0].detail.contains("protocol-10 migration"),
            "{}",
            issues[0]
        );
    }

    /// No `--check` means every check, and an explicit selection keeps the
    /// cheapest-first order regardless of how it was typed.
    #[test]
    fn selection_normalizes_to_cheapest_first() {
        let all = Args {
            checks: vec![],
            format: Default::default(),
        };
        assert_eq!(all.selected(), CheckKind::ALL.to_vec());

        let picked = Args {
            checks: vec![
                CheckKind::Totals,
                CheckKind::Cursors,
                CheckKind::Totals,
                CheckKind::EpochLog,
            ],
            format: Default::default(),
        };

        assert_eq!(
            picked.selected(),
            vec![CheckKind::Cursors, CheckKind::EpochLog, CheckKind::Totals]
        );
    }
}
