//! Headless access to the Dolos snapshot profile.
//!
//! A host owns storage lifecycle and application policy. This module gives it
//! one read-only view for planning, directory publication, digest reproduction
//! and verification without exposing the underlying store handles.

use std::{num::NonZeroUsize, path::Path};

pub use dolos_cardano::ActiveAnchors;
use dolos_core::{ArchiveStore, ChainPoint, StateStore};
use stelae::progress::Observer;

use crate::{
    boundary::{self, Boundary},
    export::{self, Document, Plan, Predecessor},
    inscription::Inscription,
    planning,
    prepare::{self, Bundle, Finalizing},
    registry::{self, Preview, Published, Publishing},
    staging::{Budget, Staged},
    Error,
};

/// The selection shared by publication, digest and reproduction.
///
/// All fields are optional so [`Selection::default`] preserves the profile's
/// measured defaults.
#[derive(Debug, Clone, Copy, Default)]
pub struct Selection {
    pub producers: Option<NonZeroUsize>,
}

impl Selection {
    /// Apply every selection knob through the profile's canonical planning
    /// functions, the same for all hosts and commands.
    pub fn apply(self, plan: Plan) -> Plan {
        planning::produced(plan, self.producers)
    }
}

/// Profile operations available without exposing mutable storage handles.
pub trait SnapshotSource {
    fn committed_position(&self) -> Result<Option<ChainPoint>, Error>;
    fn epoch(&self) -> Result<Option<u64>, Error>;
    fn plan(&self, network_magic: u64) -> Result<Plan, Error>;

    /// Build and select a plan in the same way for every snapshot operation.
    fn selected_plan(&self, network_magic: u64, selection: Selection) -> Result<Plan, Error> {
        Ok(selection.apply(self.plan(network_magic)?))
    }

    /// Establish that `plan` stands on the first block of its sequence epoch.
    ///
    /// Publication, digest, reproduction and `prepare_boundary` each ask this
    /// themselves, and a host asks it first to refuse before doing anything
    /// slow. `stage_batch` and the `finalize_*` operations run on stores past
    /// the boundary and do not.
    fn boundary(&self, plan: &Plan) -> Result<Boundary, Error>;

    /// Exact active metadata anchors at the cut that opens `epoch`.
    fn active_anchors(&self, epoch: u64) -> Result<ActiveAnchors, Error>;

    /// Export into the network root at `destination`: the closed epochs'
    /// blocks into its `blocks` layout, then the snapshot naming them into its
    /// `dolos` layout, each chained onto the latest snapshot it holds, through
    /// the same profile encoder registry publication uses.
    fn publish_directory(
        &self,
        destination: &Path,
        plan: &Plan,
        observer: &Observer,
    ) -> Result<Inscription, Error>;

    /// Reproduce a canonical inscription without writing it.
    fn digest_document(&self, plan: &Plan, previous: &dyn Predecessor) -> Result<Document, Error>;

    /// Rebuild every layer and compare it with a published inscription.
    fn verify_reproduction(
        &self,
        published: &Inscription,
        plan: &Plan,
    ) -> Result<Inscription, Error>;

    /// Preview a repository publication through explicit host policy.
    fn preview_repository(&self, publishing: Publishing<'_>, plan: &Plan)
        -> Result<Preview, Error>;

    /// Publish into a repository through explicit host policy.
    fn publish_repository(
        &self,
        publishing: Publishing<'_>,
        plan: &Plan,
        observer: &Observer,
    ) -> Result<Published, Error>;

    /// Durably capture what this boundary alone holds, before replay advances.
    fn prepare_boundary(
        &self,
        store: &prepare::Store,
        plan: &Plan,
        request: &prepare::Request<'_>,
        observer: &Observer,
    ) -> Result<Bundle, Error>;

    /// Stage the closed windows `bundles` list from this frozen view, once.
    /// `previous` is what the first of them follows.
    fn stage_batch(
        &self,
        root: &Path,
        bundles: &[Bundle],
        previous: &dyn Predecessor,
        budget: Budget,
        observer: &Observer,
    ) -> Result<Staged, Error>;

    /// Reproduce a prepared boundary's canonical inscription without writing
    /// it.
    fn finalize_document(
        &self,
        finalizing: &Finalizing<'_>,
        previous: &dyn Predecessor,
    ) -> Result<Document, Error>;

    /// Publish a prepared boundary into a repository, chained to what is there.
    fn finalize_repository(
        &self,
        publishing: Publishing<'_>,
        finalizing: &Finalizing<'_>,
        observer: &Observer,
    ) -> Result<Published, Error>;
}

/// A borrowed profile view. The stores remain private and cannot escape it.
pub struct StoreSnapshot<'a, A, S> {
    archive: &'a A,
    state: &'a S,
    mutable_slots: u64,
}

impl<'a, A: ArchiveStore, S: StateStore> StoreSnapshot<'a, A, S> {
    /// A view of `archive` and `state`, on a chain whose genesis has
    /// `mutable_slots` as its `3k/f` (`dolos_cardano::mutable_slots`).
    pub fn new(archive: &'a A, state: &'a S, mutable_slots: u64) -> Self {
        Self {
            archive,
            state,
            mutable_slots,
        }
    }
}

impl<A: ArchiveStore, S: StateStore> SnapshotSource for StoreSnapshot<'_, A, S> {
    fn committed_position(&self) -> Result<Option<ChainPoint>, Error> {
        Ok(self.state.read_cursor()?)
    }

    fn epoch(&self) -> Result<Option<u64>, Error> {
        let Some(position) = self.committed_position()? else {
            return Ok(None);
        };
        if !position.is_fully_defined() {
            return Err(Error::UnanchoredPoint(format!(
                "cursor at slot {} has no block hash",
                position.slot()
            )));
        }
        let summary = dolos_cardano::eras::load_chain_summary_from_state(self.state)?;
        Ok(Some(summary.slot_epoch(position.slot()).0))
    }

    fn plan(&self, network_magic: u64) -> Result<Plan, Error> {
        export::plan(self.state, network_magic, self.mutable_slots)
    }

    fn boundary(&self, plan: &Plan) -> Result<Boundary, Error> {
        boundary::check(plan, self.archive, self.state)
    }

    fn active_anchors(&self, epoch: u64) -> Result<ActiveAnchors, Error> {
        Ok(dolos_cardano::active_anchors(
            self.state,
            self.archive,
            epoch,
        )?)
    }

    fn publish_directory(
        &self,
        destination: &Path,
        plan: &Plan,
        observer: &Observer,
    ) -> Result<Inscription, Error> {
        export::publish(destination, plan, self.archive, self.state, observer)
    }

    fn digest_document(&self, plan: &Plan, previous: &dyn Predecessor) -> Result<Document, Error> {
        export::digest_document(plan, self.archive, self.state, previous)
    }

    fn verify_reproduction(
        &self,
        published: &Inscription,
        plan: &Plan,
    ) -> Result<Inscription, Error> {
        export::verify_reproduction(published, plan, self.archive, self.state)
    }

    fn preview_repository(
        &self,
        publishing: Publishing<'_>,
        plan: &Plan,
    ) -> Result<Preview, Error> {
        registry::preview(publishing, plan, self.archive, self.state)
    }

    fn publish_repository(
        &self,
        publishing: Publishing<'_>,
        plan: &Plan,
        observer: &Observer,
    ) -> Result<Published, Error> {
        registry::publish(publishing, plan, self.archive, self.state, observer)
    }

    fn prepare_boundary(
        &self,
        store: &prepare::Store,
        plan: &Plan,
        request: &prepare::Request<'_>,
        observer: &Observer,
    ) -> Result<Bundle, Error> {
        prepare::prepare(store, plan, self.archive, self.state, request, observer)
    }

    fn stage_batch(
        &self,
        root: &Path,
        bundles: &[Bundle],
        previous: &dyn Predecessor,
        budget: Budget,
        observer: &Observer,
    ) -> Result<Staged, Error> {
        prepare::stage_batch(
            root,
            self.archive,
            self.state,
            bundles,
            previous,
            budget,
            observer,
        )
    }

    fn finalize_document(
        &self,
        finalizing: &Finalizing<'_>,
        previous: &dyn Predecessor,
    ) -> Result<Document, Error> {
        let inscription = prepare::finalize(
            &stelae::Discarding,
            finalizing,
            self.archive,
            previous,
            &Observer::silent(),
        )?;

        Document::of(inscription)
    }

    fn finalize_repository(
        &self,
        publishing: Publishing<'_>,
        finalizing: &Finalizing<'_>,
        observer: &Observer,
    ) -> Result<Published, Error> {
        registry::publish_prepared(publishing, finalizing, self.archive, observer)
    }
}
