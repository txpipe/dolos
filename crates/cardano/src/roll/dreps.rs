use std::{collections::HashMap, ops::Deref as _, sync::Arc};

use dolos_core::{ChainError, Genesis, TxOrder, TxoRef};
use pallas::ledger::{
    primitives::{
        conway::{self, DRep, Voter},
        Epoch,
    },
    traverse::{MultiEraBlock, MultiEraCert, MultiEraTx},
};

use super::WorkDeltas;
use crate::{
    owned::OwnedMultiEraOutput,
    pallas_extras::{self, stake_cred_to_drep},
    roll::BlockVisitor,
    DRepActivity, DRepDormancyRelease, DRepExpiry, DRepExpiryUpdate, DRepKey, DRepObservation,
    DRepRegistration, DRepUnRegistration, GovDormancyReset, PParamsSet,
};

fn cert_drep(cert: &MultiEraCert) -> Option<DRep> {
    match &cert {
        MultiEraCert::Conway(conway) => match conway.deref().deref() {
            conway::Certificate::RegDRepCert(cert, _, _) => Some(stake_cred_to_drep(cert)),
            conway::Certificate::UnRegDRepCert(cert, _) => Some(stake_cred_to_drep(cert)),
            conway::Certificate::UpdateDRepCert(cert, _) => Some(stake_cred_to_drep(cert)),
            _ => None,
        },
        _ => None,
    }
}

/// The DRep a certificate puts on chain, as db-sync's `drep_hash` records it:
/// the target of a vote delegation or the subject of a DRep certificate.
fn cert_observation(cert: &MultiEraCert) -> Option<DRep> {
    pallas_extras::cert_as_vote_delegation(cert)
        .map(|delegation| delegation.drep)
        .or_else(|| cert_drep(cert))
}

/// The anchor a DRep registration or update carries; db-sync serves the
/// latest one as the DRep's metadata.
fn cert_anchor(cert: &MultiEraCert) -> Option<conway::Anchor> {
    match &cert {
        MultiEraCert::Conway(conway) => match conway.deref().deref() {
            conway::Certificate::RegDRepCert(_, _, anchor) => anchor.clone(),
            conway::Certificate::UpdateDRepCert(_, anchor) => anchor.clone(),
            _ => None,
        },
        _ => None,
    }
}

/// Governance-bookkeeping context the roll visitors need from state:
/// the dormant-epoch counter (`GovState::num_dormant_epochs`) and — only
/// when the counter is non-zero, so the lookup stays free in the common
/// case — the key set of the dreps namespace for the dormancy-release
/// fan-out.
///
/// Built once per batch by `compute_delta`; the whole context is threaded
/// through the batch's builders so a release (or a registration seen) in
/// block `n` is visible to block `n + 1` of the same batch.
#[derive(Clone, Default)]
pub struct DormancyContext {
    pub dormant_epochs: u64,
    pub drep_keys: Arc<Vec<DRepKey>>,

    /// Keys of DReps registered (in valid txs) after the batch-start
    /// snapshot was taken, while the counter was still non-zero. The
    /// Haskell `updateDormantDRepExpiry` maps over the live DRep map,
    /// which includes these; the snapshot alone would miss them.
    pub batch_registrations: Vec<DRepKey>,
}

impl DormancyContext {
    /// Keys targeted by a dormancy-release fan-out: the batch-start
    /// snapshot plus the registrations seen since, deduplicated (a DRep
    /// re-registering within the batch appears in both).
    fn release_targets(&self) -> Vec<DRepKey> {
        let mut targets: Vec<DRepKey> = self
            .drep_keys
            .iter()
            .chain(self.batch_registrations.iter())
            .cloned()
            .collect();

        targets.sort();
        targets.dedup();

        targets
    }
}

/// Visitor for the GOVCERT-scoped state effects: DRep registration
/// lifecycle, activity + epoch-based expiry bookkeeping, dormancy release,
/// and the two committee certificates.
#[derive(Default, Clone)]
pub struct DRepStateVisitor {
    current_epoch: Epoch,
    protocol: u16,
    drep_activity: Option<u64>,
    dormancy: DormancyContext,
    // position of the next certificate within the current top-level tx
    // (sub-transactions first, then the parent); reset once the parent finishes
    cert_index: usize,
    reset_cert_index: bool,
}

impl DRepStateVisitor {
    pub fn new(dormancy: DormancyContext) -> Self {
        Self {
            dormancy,
            ..Default::default()
        }
    }

    /// The dormancy context as evolved by the blocks visited so far —
    /// `compute_delta` threads it into the next block's builder.
    pub fn take_dormancy(&mut self) -> DormancyContext {
        std::mem::take(&mut self.dormancy)
    }

    #[cfg(test)]
    pub(crate) fn cert_index_for_test(&self) -> usize {
        self.cert_index
    }

    /// `currentEpoch + drepActivity − numDormantEpochs` — the refresh value
    /// for `UpdateDRepCert` and for DRep votes (research §3.3.2), and for
    /// post-bootstrap registrations.
    fn refresh_expiry(&self) -> Option<Epoch> {
        let activity = self.drep_activity?;

        Some((self.current_epoch + activity).saturating_sub(self.dormancy.dormant_epochs))
    }

    /// Expiry stamped by `RegDRepCert`. During the PV9 bootstrap phase the
    /// dormancy credit is (incorrectly, but consensus-relevantly) ignored —
    /// `computeDRepExpiryVersioned` in the Haskell ledger. Every registration
    /// stamps one: `drepActivity` arrives with Conway, as DRep certificates
    /// do, and a chain carrying the certificate without it (a synthetic one)
    /// counts it as 0.
    fn registration_expiry(&self) -> Epoch {
        let activity = self.drep_activity.unwrap_or_default();

        if self.protocol == 9 {
            self.current_epoch + activity
        } else {
            (self.current_epoch + activity).saturating_sub(self.dormancy.dormant_epochs)
        }
    }
}

impl BlockVisitor for DRepStateVisitor {
    fn visit_root(
        &mut self,
        _: &mut WorkDeltas,
        _: &MultiEraBlock,
        _: &Genesis,
        pparams: &PParamsSet,
        epoch: Epoch,
        _: u64,
        protocol: u16,
    ) -> Result<(), ChainError> {
        self.current_epoch = epoch;
        self.protocol = protocol;
        self.drep_activity = pparams.drep_inactivity_period();

        Ok(())
    }

    fn visit_tx(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        tx: &MultiEraTx,
        _: &HashMap<TxoRef, OwnedMultiEraOutput>,
    ) -> Result<(), ChainError> {
        if self.reset_cert_index {
            self.cert_index = 0;
        }
        self.reset_cert_index = !pallas_extras::is_sub_tx(tx);

        let MultiEraTx::Conway(conway_tx) = tx else {
            return Ok(());
        };

        // The crawl still calls `visit_tx` for phase-2-invalid transactions
        // (fees and collateral are priced there), but nothing below is a fee:
        // votes, the dormancy release and the expiry refreshes are all CERTS
        // and GOV effects, which run only under `IsValid True`.
        if !tx.is_valid() {
            return Ok(());
        }

        // Dormancy release (research §3.3.1): the first proposal after a
        // dormant stretch folds the counter into every non-long-expired
        // DRep's stored expiry and resets it. In the Haskell CERTS rule this
        // runs in the terminal case *before* the certificates, so certs and
        // votes of the same tx already see the reset counter.
        if self.dormancy.dormant_epochs > 0 && !tx.gov_proposals().is_empty() {
            for key in self.dormancy.release_targets() {
                deltas.add_for_entity(DRepDormancyRelease::new(
                    key,
                    self.dormancy.dormant_epochs,
                    self.current_epoch,
                ));
            }

            deltas.add_for_entity(GovDormancyReset::new());

            self.dormancy.dormant_epochs = 0;
            self.dormancy.batch_registrations = Vec::new();
        }

        let Some(voting_procedures) = &conway_tx.transaction_body.voting_procedures else {
            return Ok(());
        };

        for (voter, _) in voting_procedures.iter() {
            let drep = match voter {
                Voter::DRepKey(hash) => DRep::Key(*hash),
                Voter::DRepScript(hash) => DRep::Script(*hash),
                _ => continue,
            };

            deltas.add_for_entity(DRepActivity::new(drep.clone(), block.slot()));

            // Voting refresh (research §3.3.2): a registered DRep that votes
            // gets its expiry pushed out, exactly like an `UpdateDRepCert`
            // heartbeat.
            if let Some(expiry) = self.refresh_expiry() {
                deltas.add_for_entity(DRepExpiryUpdate::new(
                    drep,
                    expiry,
                    self.current_epoch,
                    true,
                ));
            }
        }

        Ok(())
    }

    fn visit_cert(
        &mut self,
        deltas: &mut WorkDeltas,
        block: &MultiEraBlock,
        _: &MultiEraTx,
        order: &TxOrder,
        cert: &MultiEraCert,
    ) -> Result<(), ChainError> {
        // Committee certificates target the governance singleton. The crawl
        // gates the whole certificate fan-out on `tx.is_valid()`, so CERT
        // state effects never apply for a phase-2-invalid transaction.
        if let Some(auth) = pallas_extras::cert_as_committee_auth(cert) {
            deltas.add_for_entity(crate::CommitteeAuth::new(auth.cold, auth.hot, block.slot()));
        }

        if let Some(resign) = pallas_extras::cert_as_committee_resign(cert) {
            deltas.add_for_entity(crate::CommitteeResign::new(
                resign.cold,
                resign.anchor,
                block.slot(),
            ));
        }

        let cert_index = self.cert_index;
        self.cert_index += 1;

        // Observations mirror db-sync's `drep_hash` rows, which db-sync only
        // writes for certs of valid txs, the only certs the crawl visits.
        if let Some(drep) = cert_observation(cert) {
            let at = (block.slot(), *order, cert_index);
            deltas.add_for_entity(DRepObservation::new(drep, at, cert_anchor(cert)));
        }

        let Some(drep) = cert_drep(cert) else {
            return Ok(());
        };

        if let MultiEraCert::Conway(conway) = &cert {
            match conway.deref().deref() {
                conway::Certificate::RegDRepCert(_, deposit, _) => {
                    let expiry = self.registration_expiry();

                    deltas.add_for_entity(DRepRegistration::new(
                        drep.clone(),
                        block.slot(),
                        *order,
                        *deposit,
                        DRepExpiry::new(expiry, self.current_epoch),
                    ));

                    deltas.add_for_entity(DRepExpiryUpdate::new(
                        drep.clone(),
                        expiry,
                        self.current_epoch,
                        false,
                    ));

                    // While a dormant stretch is open, a registration creates
                    // a row the batch-start snapshot doesn't have — remember
                    // it so a release later in the batch still reaches it
                    // (Haskell folds over the live DRep map, which includes
                    // it).
                    if self.dormancy.dormant_epochs > 0 {
                        self.dormancy
                            .batch_registrations
                            .push(DRepKey(drep.clone()));
                    }
                }
                conway::Certificate::UnRegDRepCert(_, _) => {
                    deltas.add_for_entity(DRepUnRegistration::new(
                        drep.clone(),
                        block.slot(),
                        *order,
                    ));
                }
                conway::Certificate::UpdateDRepCert(_, _) => {
                    if let Some(expiry) = self.refresh_expiry() {
                        deltas.add_for_entity(DRepExpiryUpdate::new(
                            drep.clone(),
                            expiry,
                            self.current_epoch,
                            false,
                        ));
                    }
                }
                _ => (),
            }
        };

        deltas.add_for_entity(DRepActivity::new(drep.clone(), block.slot()));

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_targets_union_snapshot_and_batch_registrations() {
        let key = |b: u8| DRepKey(DRep::Key([b; 28].into()));

        let dormancy = DormancyContext {
            dormant_epochs: 3,
            drep_keys: Arc::new(vec![key(1), key(2)]),
            // key(2) re-registered within the batch: must not be released twice
            batch_registrations: vec![key(2), key(3), key(3)],
        };

        let targets = dormancy.release_targets();

        assert_eq!(targets, vec![key(1), key(2), key(3)]);
    }

    mod observations {
        use dolos_testing::synthetic::{build_synthetic_blocks, SyntheticBlockConfig};
        use pallas::ledger::primitives::{conway::Certificate, StakeCredential};

        use super::*;
        use crate::DRepObservationState;

        const REGISTERED: [u8; 28] = [0xd1; 28];
        // named by one tx, the larger key first: certificate order and key
        // order disagree
        const NAMED_FIRST: [u8; 28] = [0xd5; 28];
        const NAMED_SECOND: [u8; 28] = [0xd4; 28];

        fn delegation(target: [u8; 28]) -> Certificate {
            Certificate::VoteDeleg(
                StakeCredential::AddrKeyhash([0xee; 28].into()),
                DRep::Key(target.into()),
            )
        }

        /// One block of two txs. Every synthetic tx registers `REGISTERED` in
        /// its certificate 3 and delegates to it in its certificate 4; extra
        /// certificates follow from 5 on. Tx 0 also delegates to
        /// `NAMED_FIRST` and then `NAMED_SECOND`.
        fn block() -> Vec<u8> {
            let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
                block_count: 1,
                txs_per_block: 2,
                drep_keyhash: REGISTERED,
                extra_certs_by_block: vec![vec![vec![
                    delegation(NAMED_FIRST),
                    delegation(NAMED_SECOND),
                ]]],
                ..Default::default()
            });

            blocks[0].to_vec()
        }

        fn key(hash: [u8; 28]) -> DRepKey {
            DRepKey::from(DRep::Key(hash.into()))
        }

        /// Each observation the roll records carries its certificate's place in
        /// its transaction.
        #[test]
        fn roll_observations_carry_the_certificate_position() {
            let raw = block();
            let block = MultiEraBlock::decode(&raw).unwrap();

            let mut visitor = DRepStateVisitor::default();
            let mut deltas = WorkDeltas::default();

            for (order, tx) in block.txs().iter().enumerate() {
                visitor
                    .visit_tx(&mut deltas, &block, tx, &HashMap::new())
                    .unwrap();

                for cert in tx.certs() {
                    visitor
                        .visit_cert(&mut deltas, &block, tx, &order, &cert)
                        .unwrap();
                }
            }

            let first_seen = |hash: [u8; 28]| {
                let ns_key = dolos_core::NsKey::of::<DRepObservationState>(&key(hash));

                deltas.entities[&ns_key]
                    .iter()
                    .filter_map(|delta| match delta {
                        crate::CardanoDelta::DRepObservation(observation) => Some(observation.at),
                        _ => None,
                    })
                    .min()
            };

            let slot = block.slot();

            assert_eq!(first_seen(REGISTERED), Some((slot, 0, 3)));
            assert_eq!(first_seen(NAMED_FIRST), Some((slot, 0, 5)));
            assert_eq!(first_seen(NAMED_SECOND), Some((slot, 0, 6)));
        }
    }
}
