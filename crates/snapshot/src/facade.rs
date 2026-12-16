//! Supported headless snapshot assembly surface.
//!
//! This module gathers the profile's host-facing lifecycle without hiding the
//! narrower modules that implement it. A host can plan, encode, inspect,
//! verify, restore and perform repository publication without importing a
//! Dolos binary module or constructing terminal feedback.

pub use crate::{
    prepare::{Bundle, Finalizing, IndexTail, Request as PrepareRequest, Store as BundleStore},
    registry::{Auth, Checked, Point, Preview, Published, Repository, SnapshotRepository, Tuning},
    restore::{execute as restore, Input as RestoreInput, RestoreOutcome, Restoring, Target},
    source::{ActiveAnchors, Selection, SnapshotSource, StoreSnapshot},
    staging::{Budget as StagingBudget, Staged},
};
