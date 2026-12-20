//! Snapshot restore driven by `dolos bootstrap` from `[bootstrap.stelae]`.
//!
//! Everything below this module is `dolos_snapshot::restore`, which is generic
//! over the store traits. What only this module knows is the node: its network
//! magic, which comes from genesis and never from a file an operator can edit,
//! and its `history.window`, which bounds how much chain history a restore
//! bothers to read.
//!
//! ## A source names a network root
//!
//! The snapshot is in the root's `dolos` repository and the blocks of its
//! closed epochs in its `blocks` repository: `oci://HOST/PATH` reads
//! `PATH/dolos` and `PATH/blocks`, and `file://DIR` reads `DIR/dolos` and
//! `DIR/blocks`, each an OCI image layout. `file://DIR` and `oci://HOST/PATH`
//! differ in where the bytes come from and in nothing else: the same plan, the
//! same refusals, the same store writes, the same checkpoints. Only two things
//! are the registry's alone — `point`, which names which snapshot in a
//! repository to read, and `insecure`, which is for a registry on a loopback
//! address.
//!
//! ## Resuming an interrupted restore
//!
//! A restore records, beside its progress file, the source it reads and the
//! snapshot's sequence and digest. On the next `dolos bootstrap` run,
//! [`unfinished`] detects those records and resumes that snapshot — by its
//! epoch tag in a registry and never `latest` — skipping the layers the
//! progress file names and refusing when the configuration disagrees, the
//! snapshot is gone, or the records can't be trusted. Starting over is always
//! `dolos data reset --yes`.

use std::path::{Path, PathBuf};

use dolos::storage::{ArchiveStoreBackend, StateStoreBackend, StorageState, WalState};
use dolos_cardano::networks::KnownNetwork;
use dolos_core::config::{RootConfig, StelaeBootstrapConfig};
use miette::{Context as _, IntoDiagnostic as _};

use dolos_snapshot::{
    facade::{self as snapshot, RestoreInput, SnapshotRepository},
    node,
    registry::{self, Auth, Point, Repository},
    restore::{
        blocks_dir, blocks_wanted, profile_repository, ResumeRefusal, Source, SourceRecord,
        BLOCKS_REPOSITORY, DOLOS_REPOSITORY,
    },
};

use crate::{
    feedback::{Feedback, RestoreProgress},
    registry::CredentialArgs,
};

/// What a completed snapshot restore left in storage.
pub(super) struct Restored {
    pub sequence: u64,
    pub cursor: dolos_core::ChainPoint,
}

/// The snapshot to restore: what `[bootstrap.stelae].source` names, else the
/// known network's official repository.
pub(super) fn source(
    stelae: &StelaeBootstrapConfig,
    network: Option<&KnownNetwork>,
) -> miette::Result<Source> {
    let official = network.map(|network| network.stelae.registry);

    match node::stelae_source(stelae, official)
        .map_err(|reason| miette::miette!("invalid `bootstrap.stelae.source`: {reason}"))?
    {
        Some(source) => Ok(source),
        None => miette::bail!(
            "a custom network has no default snapshot repository; set `bootstrap.stelae.source`"
        ),
    }
}

/// The configured snapshot point (`latest` or `epoch-N`).
fn point(stelae: &StelaeBootstrapConfig) -> miette::Result<Point> {
    stelae
        .point
        .parse()
        .map_err(|reason: String| miette::miette!("invalid `bootstrap.stelae.point`: {reason}"))
}

/// Where a restore reads the snapshot and its blocks from, with the credentials
/// both repositories are read with.
enum Reader {
    Dir {
        dolos: PathBuf,
        blocks: PathBuf,
    },
    Repo {
        repositories: Repositories,
        auth: Auth,
    },
}

/// A registry root's two repositories: the snapshot's and the blocks
/// repository beside it.
struct Repositories {
    dolos: Repository,
    blocks: Repository,
}

impl Repositories {
    /// Both repositories, opened by `open`: the snapshot's first, then the
    /// blocks repository.
    fn open<T>(&self, open: impl Fn(&Repository) -> miette::Result<T>) -> miette::Result<(T, T)> {
        Ok((open(&self.dolos)?, open(&self.blocks)?))
    }
}

/// A restore's resolved inputs.
pub(super) struct Inputs {
    reader: Reader,
    /// The network root as read, a directory by its resolved path, for the
    /// record.
    source: Source,
    /// The snapshot to read in a repository.
    point: Point,
    resuming: Option<Resuming>,
}

/// What a converged resume continues.
pub(super) struct Resuming {
    record: SourceRecord,
    /// The record's source, parsed.
    source: Source,
    /// The layers the progress file records.
    layers: usize,
}

/// Resolves the source and, for a repository, the credentials, before the
/// restore opens the stores. When `resuming` is `Some`, reads the recorded
/// source and snapshot epoch rather than `latest`.
pub(super) fn resolve(
    config: &RootConfig,
    stelae: &StelaeBootstrapConfig,
    credentials: &CredentialArgs,
    network: Option<&KnownNetwork>,
    resuming: Option<Resuming>,
) -> miette::Result<Inputs> {
    let (source, point) = match &resuming {
        Some(resuming) => (
            resuming.source.clone(),
            Point::Epoch(resuming.record.sequence),
        ),
        None => (source(stelae, network)?, point(stelae)?),
    };

    let (reader, source) = match source {
        Source::Dir(root) => {
            let root = match &resuming {
                Some(resuming) => reopen_dir(&root, &resuming.record)?,
                None => check_dir(config, &root)?,
            };

            let reader = Reader::Dir {
                dolos: root.join(DOLOS_REPOSITORY),
                blocks: root.join(BLOCKS_REPOSITORY),
            };

            (reader, Source::Dir(root))
        }
        Source::Repo(root) => {
            let auth = credentials.auth(&root, network)?;
            let repository = |name| {
                profile_repository(&root, name)
                    .into_diagnostic()
                    .with_context(|| format!("naming the {name} repository under {root}"))
            };

            let repositories = Repositories {
                dolos: repository(DOLOS_REPOSITORY)?,
                blocks: repository(BLOCKS_REPOSITORY)?,
            };

            let reader = Reader::Repo { repositories, auth };

            (reader, Source::Repo(root))
        }
    };

    Ok(Inputs {
        reader,
        source,
        point,
        resuming,
    })
}

/// What an interrupted restore left to resume: the source record with the
/// layers its progress file records, once `[bootstrap.stelae]` agrees with it
/// and the stores still hold what was recorded. Returns `Ok(None)` when no
/// restore records exist.
pub(super) fn unfinished(
    config: &RootConfig,
    stelae: &StelaeBootstrapConfig,
    network: Option<&KnownNetwork>,
    storage: &StorageState,
) -> miette::Result<Option<Resuming>> {
    let root = &config.storage.path;

    let unfinished = match dolos_snapshot::restore::unfinished(root) {
        Ok(unfinished) => unfinished,
        Err(dolos_snapshot::Error::Resume(refusal)) => return Err(refused(refusal)),
        Err(other) => {
            return Err(other)
                .into_diagnostic()
                .context("reading the records of an interrupted restore")
        }
    };

    match (unfinished.record, unfinished.progress) {
        (Some(record), progress) => {
            let source = record.source.parse().map_err(|reason: String| {
                refused(ResumeRefusal::Unreadable {
                    path: dolos_snapshot::restore::source_path_in(root),
                    reason,
                })
            })?;

            agrees(stelae, network, &record)?;

            let layers = progress.map_or(0, |progress| progress.completed.len());
            still_holds(config, storage, layers)?;

            Ok(Some(Resuming {
                record,
                source,
                layers,
            }))
        }
        (None, Some(_)) => Err(refused(ResumeRefusal::Unrecorded {
            storage: root.clone(),
        })),
        (None, None) => Ok(None),
    }
}

/// Refuse a resume over stores something else wrote since the restore was
/// interrupted, as a WAL with entries shows, or, when the progress file
/// records `layers`, over an archive kept on disk that no longer holds them:
/// an index holding no data, whatever block segments survive it, or a
/// segment file missing or cut short before the newest block the index
/// locates. Recorded layers wrote index rows, save empty leading epochs, so a
/// stop after only those is refused too. Older segments lost beside the
/// newest aren't caught. The library refuses a state cursor other than the
/// snapshot's.
fn still_holds(config: &RootConfig, storage: &StorageState, layers: usize) -> miette::Result<()> {
    if matches!(storage.wal, WalState::Populated) {
        miette::bail!(
            "the WAL at {} has entries, which a snapshot restore never writes, so something else \
             wrote this node after the restore was interrupted. Run `dolos data reset --yes` to \
             start over",
            config.wal_path().unwrap_or_default().display(),
        );
    }

    let on_disk = config.keeps_archive() && config.storage.archive_path().is_some();

    if layers == 0 || !on_disk {
        return Ok(());
    }

    if !storage.index.holds_data {
        miette::bail!(
            "the restore progress in {} records {layers} layers, and the archive index they were \
             written to holds no data. Run `dolos data reset --yes` to start over",
            config.storage.path.display(),
        );
    }

    if let Some(segment) = &storage.index.missing_segment {
        miette::bail!(
            "the restore progress in {} records {layers} layers, and {}, where the archive index \
             locates their newest block, is missing or ends before that block. Run `dolos data \
             reset --yes` to start over",
            config.storage.path.display(),
            segment.display(),
        );
    }

    Ok(())
}

/// Refuse a `[bootstrap.stelae]` configuration whose source or explicit
/// `epoch-N` point disagrees with the interrupted restore's record. `point =
/// "latest"` always agrees: the record pins the snapshot, and the moving tag
/// isn't read.
fn agrees(
    stelae: &StelaeBootstrapConfig,
    network: Option<&KnownNetwork>,
    record: &SourceRecord,
) -> miette::Result<()> {
    let configured = match source(stelae, network)? {
        Source::Dir(dir) => Source::Dir(
            dolos::storage::resolve_parent_dirs(&dir)
                .into_diagnostic()
                .context("resolving `bootstrap.stelae.source`")?,
        ),
        repo => repo,
    };

    if configured.to_string() != record.source {
        miette::bail!(
            help = "restore `bootstrap.stelae.source` to match the interrupted restore, or run \
                    `dolos data reset --yes` to start over from this one",
            "`bootstrap.stelae.source` ({configured}) is not the source of the interrupted \
             restore ({})",
            record.source
        );
    }

    if let Point::Epoch(epoch) = point(stelae)? {
        if epoch != record.sequence {
            let help = format!(
                "set `bootstrap.stelae.point` to `latest` or `epoch-{}`, or run `dolos data \
                 reset --yes` to start over from this one",
                record.sequence
            );
            miette::bail!(
                help = help,
                "`bootstrap.stelae.point` (epoch-{epoch}) is not the snapshot of the interrupted \
                 restore (epoch-{})",
                record.sequence
            );
        }
    }

    Ok(())
}

/// The recorded network root, refused as gone when its `dolos` directory
/// holds no snapshot.
fn reopen_dir(root: &Path, record: &SourceRecord) -> miette::Result<PathBuf> {
    match dolos_snapshot::dir::SnapshotDir::open(root.join(DOLOS_REPOSITORY)) {
        Ok(_) => Ok(root.to_path_buf()),
        Err(_) => Err(refused(ResumeRefusal::Gone(record.clone()))),
    }
}

/// A resume refused, pointing at `dolos data reset --yes` to start over.
fn refused(refusal: ResumeRefusal) -> miette::Report {
    miette::miette!("{refusal}. Run `dolos data reset --yes` to start over")
}

/// The network root `root`, once it holds a `dolos` and a `blocks` image
/// layout, the first's latest snapshot resolves, chain and all, and the second
/// holds the blocks snapshot that Dolos snapshot reads, when it reads one. An
/// image layout alone is not a snapshot: a refused publish leaves one with no
/// tags. The restore reads the root by the path checked, with any `..` in it
/// resolved.
fn check_dir(config: &RootConfig, root: &Path) -> miette::Result<PathBuf> {
    use dolos_snapshot::dir::SnapshotDir;

    let root = dolos::storage::resolve_parent_dirs(root)
        .into_diagnostic()
        .context("resolving `bootstrap.stelae.source`")?;

    let [dolos, blocks] = [DOLOS_REPOSITORY, BLOCKS_REPOSITORY].map(|name| root.join(name));

    for (dir, name) in [(&dolos, DOLOS_REPOSITORY), (&blocks, BLOCKS_REPOSITORY)] {
        check_root_dir(&root, dir, name)?;
    }

    let snapshot = SnapshotDir::open(&dolos)
        .and_then(|layout| layout.resolve_latest(&dolos_snapshot::DolosProfile))
        .map_err(dolos_snapshot::Error::from)
        .into_diagnostic()
        .with_context(|| format!("{} holds no snapshot", dolos.display()))?;

    let wanted = match snapshot.chain() {
        Some(chain) => blocks_wanted(chain, config.history.max_slots())
            .into_diagnostic()
            .with_context(|| format!("reading the snapshot in {}", dolos.display()))?
            .map(|reference| (reference, chain.head().sequence)),
        None => None,
    };

    match wanted {
        Some((reference, sequence)) => blocks_dir(&blocks, reference, sequence)
            .map(drop)
            .into_diagnostic(),
        None => SnapshotDir::open(&blocks)
            .map(drop)
            .map_err(dolos_snapshot::Error::from)
            .into_diagnostic()
            .with_context(|| format!("{} is not a blocks repository", blocks.display())),
    }?;

    Ok(root)
}

/// Refuse a network root whose `name` directory, `dir`, is absent or is not
/// a directory. Any other fault reading it, such as a permission or a
/// symlink loop, is refused with its own cause rather than read as absent.
fn check_root_dir(root: &Path, dir: &Path, name: &str) -> miette::Result<()> {
    use std::io::ErrorKind;

    let help = format!(
        "a file:// source names a network root holding `{DOLOS_REPOSITORY}/` and \
         `{BLOCKS_REPOSITORY}/`, each an OCI image layout"
    );

    match std::fs::metadata(dir) {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => miette::bail!(help = help, "{} is not a directory", dir.display()),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            miette::bail!(
                help = help,
                "{} holds no `{name}` directory",
                root.display()
            )
        }
        Err(error) => Err(error)
            .into_diagnostic()
            .with_context(|| format!("reading {}", dir.display())),
    }
}

/// What every restore needs before it can read a layer, whatever the source is.
///
/// Opens only the state and archive stores — never the WAL, which is seeded
/// only after the restore finishes cleanly.
struct Node {
    root: PathBuf,
    state: StateStoreBackend,
    archive: ArchiveStoreBackend,
    magic: u64,
    max_history: Option<u64>,
}

#[derive(Clone, Copy)]
struct RestoreOptions<'a> {
    feedback: &'a Feedback,
    skip_space_check: bool,
    read_ahead: Option<usize>,
}

impl Node {
    fn open(config: &RootConfig) -> miette::Result<Self> {
        let root = crate::common::ensure_storage_path(config)
            .into_diagnostic()
            .context("creating the storage directory")?;

        let genesis = crate::common::open_genesis(config)?;

        let state = crate::common::open_state_store(config)
            .into_diagnostic()
            .context("opening the state store")?;

        let archive = dolos::storage::open_archive_store(config)
            .into_diagnostic()
            .context("opening the archive store")?;

        Ok(Self {
            root,
            state,
            archive,
            magic: u64::from(genesis.network_magic()),
            max_history: config.history.max_slots(),
        })
    }

    fn shutdown(self) -> miette::Result<()> {
        self.state
            .shutdown()
            .into_diagnostic()
            .context("closing the state store")?;
        self.archive
            .shutdown()
            .into_diagnostic()
            .context("closing the archive store")?;
        Ok(())
    }

    /// What this node knows about itself, as the restore driver takes it.
    fn restoring<'a>(
        &'a self,
        inputs: &'a Inputs,
        options: RestoreOptions<'_>,
    ) -> dolos_snapshot::restore::Restoring<'a> {
        dolos_snapshot::restore::Restoring {
            network_magic: self.magic,
            max_history: self.max_history,
            storage_path: &self.root,
            resume: inputs.resuming.is_some(),
            skip_space_check: options.skip_space_check,
            journals: self.journals(),
            read_ahead: options.read_ahead,
            source: Some(&inputs.source),
        }
    }

    /// What the stores' journals may hold between them: each fjall store's
    /// `journal_mb`, and nothing for a backend that keeps no such journal.
    fn journals(&self) -> u64 {
        const MIB: u64 = 1024 * 1024;

        let state = match &self.state {
            StateStoreBackend::Fjall(state) => state.tuning().journal_mb,
            _ => 0,
        };

        let archive = match &self.archive {
            ArchiveStoreBackend::Fjall(archive) => archive.tuning().journal_mb,
            _ => 0,
        };

        (state + archive) * MIB
    }

    /// Where the restore writes.
    fn target(
        &self,
    ) -> dolos_snapshot::restore::Target<
        '_,
        impl dolos_core::ArchiveStore,
        impl dolos_core::StateStore,
    > {
        dolos_snapshot::restore::Target::new(&self.archive, &self.state)
    }
}

fn restore(
    config: &RootConfig,
    stelae: &StelaeBootstrapConfig,
    inputs: Inputs,
    options: RestoreOptions<'_>,
) -> miette::Result<Restored> {
    let progress = RestoreProgress::for_stderr(options.feedback);
    let observer = progress.observer();

    let mut opened = None;
    let mut checked = None;

    let (input, reading) = match &inputs.reader {
        Reader::Dir { dolos, blocks } => (
            RestoreInput::Directory {
                path: dolos,
                blocks: Some(blocks),
            },
            dolos.display().to_string(),
        ),
        Reader::Repo { repositories, auth } => {
            // Staging resolution remains node policy. The profile facade
            // receives the resolved inputs and never reads configuration or
            // environment on its own. Both repositories stage in the same
            // directory, which the preflight sizes for the two.
            let scratch = node::scratch_dir(&config.storage, stelae.scratch_dir.as_deref());
            let open = |repo: &Repository| {
                SnapshotRepository::open(
                    repo,
                    stelae.insecure,
                    auth.clone(),
                    scratch.clone(),
                    registry::Tuning::default(),
                )
                .into_diagnostic()
                .with_context(|| format!("opening the repository {repo}"))
            };

            let pair = opened.insert(repositories.open(open)?);
            report_source(repositories, inputs.point);

            // For a fresh restore, resolve and check the snapshot before
            // opening stores so an absent repository or tag fails with its
            // diagnostic and creates no storage directories.
            let input = if inputs.resuming.is_none() {
                let resolved = pair
                    .0
                    .check(
                        inputs.point,
                        Some(&pair.1),
                        config.history.max_slots(),
                        &observer,
                    )
                    .into_diagnostic()
                    .with_context(|| {
                        format!(
                            "checking the snapshot at {} in {}",
                            inputs.point, repositories.dolos
                        )
                    })?;
                RestoreInput::Checked(checked.insert(resolved))
            } else {
                repository_input(pair, inputs.point)
            };

            (input, repositories.dolos.to_string())
        }
    };

    let node = Node::open(config)?;
    let restoring = node.restoring(&inputs, options);

    report_resume(&inputs);

    let outcome = snapshot::restore(input, restoring, node.target(), Some(&observer));

    let outcome = match outcome {
        Err(dolos_snapshot::Error::Resume(refusal)) => return Err(refused(refusal)),
        outcome => outcome
            .into_diagnostic()
            .with_context(|| format!("restoring the snapshot from {reading}"))?,
    };

    progress.finish();

    report(&outcome.plan, &outcome.outlook, &outcome.summary);

    let restored = Restored {
        sequence: outcome.plan.sequence,
        cursor: outcome.plan.position.point.clone(),
    };

    node.shutdown()?;

    Ok(restored)
}

/// A registry restore's input: the snapshot at `point` in the first repository
/// of `opened`, its closed epochs' blocks in the second.
fn repository_input(
    (repository, blocks): &(SnapshotRepository, SnapshotRepository),
    point: Point,
) -> RestoreInput<'_> {
    RestoreInput::Repository {
        repository,
        point,
        blocks: Some(blocks),
    }
}

/// The lines a registry restore starts with: what it reads, at `point`.
fn report_source(repositories: &Repositories, point: Point) {
    println!("source:   {} ({point})", repositories.dolos);
    println!("blocks:   {}", repositories.blocks);
}

/// The line a resumed restore starts with, before its first layer.
fn report_resume(inputs: &Inputs) {
    if let Some(Resuming { record, layers, .. }) = &inputs.resuming {
        println!(
            "resuming: {} epoch-{} ({}), {layers} layers recorded",
            record.source, record.sequence, record.inscription_digest,
        );
    }
}

/// What the run did, in the numbers an operator checks.
///
/// Still printed after the restore, and now that is a choice rather than a gap:
/// the run itself is drawn while it happens through the profile observer seam,
/// so what is left for the end is the arithmetic a bar cannot carry.
fn report(
    plan: &dolos_snapshot::restore::Plan,
    outlook: &dolos_snapshot::restore::Outlook,
    summary: &dolos_snapshot::restore::Summary,
) {
    println!(
        "network:  {} ({})",
        plan.position.network.name(),
        plan.position.network.magic()
    );
    println!("cursor:   {}", plan.position.point);
    println!("sequence: {}", plan.sequence);

    if plan.skipped_epochs > 0 {
        println!(
            "epochs:   {} restored, {} skipped by history.window",
            plan.epochs.len(),
            plan.skipped_epochs,
        );
    } else {
        println!("epochs:   {}", plan.epochs.len());
    }

    // Printed only when it happened, and never folded into the epoch line: an
    // epoch dropped by the history window is this node's own configuration, and
    // a layer dropped for a kind this build does not implement is a snapshot from
    // a publisher ahead of it. An operator acts on the second by upgrading.
    if !plan.skipped_unknown.is_empty() {
        println!(
            "skipped:  {} layer(s) this build has no kind for ({}); upgrade to restore them",
            plan.skipped_unknown.len(),
            plan.skipped_kinds().join(", "),
        );
    }

    println!(
        "fetched:  {} layers ({} skipped), {} compressed bytes planned",
        summary.layers_fetched, summary.layers_skipped, outlook.remaining.compressed_bytes,
    );

    println!(
        "restored: {} blocks, {} logs, {} index records, {} first-seen entries, {} entities, {} utxos",
        summary.blocks,
        summary.logs,
        summary.index_records,
        summary.entity_index,
        summary.entities,
        summary.utxos,
    );
}

pub(super) fn run(
    config: &RootConfig,
    stelae: &StelaeBootstrapConfig,
    inputs: Inputs,
    feedback: &Feedback,
) -> miette::Result<Restored> {
    let options = RestoreOptions {
        feedback,
        skip_space_check: stelae.skip_space_check,
        read_ahead: None,
    };

    restore(config, stelae, inputs, options)
}

#[cfg(test)]
mod progress_tests {
    use dolos_snapshot::progress::{Event, Outcome, Progress as _};

    use crate::feedback::{Feedback, SnapshotProgress};

    const PER_RESTORE: usize = 3 + 16;

    /// The wiring `restore_dir` and `restore_repo` use, driven over a
    /// fixture-scale restore that resumes.
    ///
    /// The resume is the case worth rendering and the one worth testing: a
    /// skipped layer moves no blob and no bytes, so a bar that advanced only on
    /// bytes would stall on exactly the layers a resumed run gets for free.
    #[test]
    fn the_restore_renderer_tracks_a_resumed_fixture_scale_run() {
        let progress = SnapshotProgress::restoring(&Feedback::hidden());

        let epoch = serde_json::json!({"networkMagic": 2, "epoch": 0});
        let shard = serde_json::json!({"networkMagic": 2, "epoch": 0, "shard": 0});

        // The layer an earlier attempt had already committed: announced, closed,
        // nothing pulled for it.
        progress.on(Event::LayerStarted {
            index: 0,
            total: PER_RESTORE,
            kind: "blocks",
            scope: &epoch,
        });

        progress.on(Event::LayerFinished {
            index: 0,
            total: PER_RESTORE,
            kind: "blocks",
            outcome: Outcome::Skipped,
        });

        assert_eq!(
            progress.layers_position(),
            1,
            "a skip still advances the run"
        );
        assert_eq!(progress.blob_position(), 0);

        for index in 1..PER_RESTORE {
            let kind = if index < 3 { "logs" } else { "state" };
            let scope = if index < 3 { &epoch } else { &shard };

            progress.on(Event::LayerStarted {
                index,
                total: PER_RESTORE,
                kind,
                scope,
            });

            // A registry reader pulls the whole blob before a record comes back
            // out of it, which is the stretch this bar exists for.
            progress.on(Event::Blob {
                moved: true,
                bytes: 8_192,
            });

            for _ in 0..8 {
                progress.on(Event::Bytes(1_024));
            }

            progress.on(Event::Records(2_000));

            progress.on(Event::LayerFinished {
                index,
                total: PER_RESTORE,
                kind,
                outcome: Outcome::Transferred,
            });
        }

        assert_eq!(progress.layers_position(), PER_RESTORE as u64);
        assert_eq!(progress.layers_length(), Some(PER_RESTORE as u64));

        // A running total over every blob the restore pulled, rather than the
        // last one's size — see `SnapshotProgress`.
        let pulled = (PER_RESTORE as u64 - 1) * 8_192;

        assert_eq!(progress.blob_position(), pulled);
        assert_eq!(progress.blob_length(), Some(pulled));

        assert_eq!(
            progress.records_position(),
            2_000 * (PER_RESTORE as u64 - 1),
            "the skipped layer contributed no records"
        );

        progress.finish();
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use dolos_cardano::networks;

    use super::*;

    fn stelae(source: Option<&str>) -> StelaeBootstrapConfig {
        StelaeBootstrapConfig {
            source: source.map(str::to_owned),
            ..Default::default()
        }
    }

    fn repository(source: Source) -> String {
        match source {
            Source::Repo(repo) => format!("{}/{}", repo.registry(), repo.repository()),
            Source::Dir(dir) => panic!("expected a repository, got {}", dir.display()),
        }
    }

    #[test]
    fn a_known_network_restores_from_its_official_repository() {
        let resolved = source(&stelae(None), Some(&networks::PREVIEW)).unwrap();

        assert_eq!(
            format!("oci://{}", repository(resolved)),
            networks::PREVIEW.stelae.registry
        );
    }

    #[test]
    fn an_explicit_source_wins() {
        let resolved = source(&stelae(Some("file://snapshot")), Some(&networks::PREVIEW)).unwrap();
        assert!(matches!(resolved, Source::Dir(dir) if dir == Path::new("snapshot")));

        let resolved = source(
            &stelae(Some("oci://ghcr.io/txpipe/dolos-snapshots/preview")),
            Some(&networks::PREVIEW),
        )
        .unwrap();
        assert_eq!(
            repository(resolved),
            "ghcr.io/txpipe/dolos-snapshots/preview"
        );
    }

    /// A registry root resolves to its `dolos` and `blocks` repositories, and
    /// the root is what the restore records.
    #[test]
    fn a_registry_root_reads_its_dolos_and_blocks_repositories() {
        let storage = tempfile::tempdir().unwrap();

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = storage.path().to_path_buf();

        for (given, root) in [
            (None, networks::PREVIEW.stelae.registry),
            (
                Some("oci://127.0.0.1:5000/mirror/preview"),
                "oci://127.0.0.1:5000/mirror/preview",
            ),
        ] {
            let inputs = resolve(
                &config,
                &stelae(given),
                &CredentialArgs::default(),
                Some(&networks::PREVIEW),
                None,
            )
            .unwrap();

            let Reader::Repo { repositories, .. } = &inputs.reader else {
                panic!("{root} did not resolve to repositories");
            };

            assert_eq!(repositories.dolos.to_string(), format!("{root}/dolos"));
            assert_eq!(repositories.blocks.to_string(), format!("{root}/blocks"));
            assert_eq!(inputs.source.to_string(), root);
        }
    }

    /// The network root a `file://` source names, with whichever of its two
    /// directories it lacks.
    fn root_without(missing: Option<&str>) -> (tempfile::TempDir, RootConfig) {
        let dir = tempfile::tempdir().unwrap();

        for name in [DOLOS_REPOSITORY, BLOCKS_REPOSITORY] {
            if Some(name) != missing {
                dolos_snapshot::dir::SnapshotDir::create(dir.path().join(name)).unwrap();
            }
        }

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = dir.path().join("data");

        (dir, config)
    }

    /// A root missing either directory is refused, naming the one it lacks.
    #[test]
    fn a_root_missing_a_directory_is_refused_naming_it() {
        for name in [DOLOS_REPOSITORY, BLOCKS_REPOSITORY] {
            let (root, config) = root_without(Some(name));

            let message = check_dir(&config, root.path()).unwrap_err().to_string();

            assert!(
                message.contains(&format!("holds no `{name}` directory")),
                "{message}"
            );
        }
    }

    /// A root whose `dolos` is a file is refused as not a directory, not as
    /// lacking one.
    #[test]
    fn a_root_whose_directory_is_a_file_is_refused_as_not_a_directory() {
        let (root, config) = root_without(Some(DOLOS_REPOSITORY));
        let dolos = root.path().join(DOLOS_REPOSITORY);
        std::fs::write(&dolos, b"").unwrap();

        let message = check_dir(&config, root.path()).unwrap_err().to_string();

        assert_eq!(message, format!("{} is not a directory", dolos.display()));
    }

    /// A root that is a file holds neither directory: reading under it is
    /// refused as the missing `dolos`, not as a fault.
    #[test]
    fn a_root_that_is_a_file_is_refused_as_holding_no_directory() {
        let (dir, config) = root_without(None);
        let root = dir.path().join("root");
        std::fs::write(&root, b"").unwrap();

        let message = check_dir(&config, &root).unwrap_err().to_string();

        assert_eq!(
            message,
            format!("{} holds no `{DOLOS_REPOSITORY}` directory", root.display())
        );
    }

    /// A fault reading a root's directory other than its absence, here a
    /// symlink loop, is refused with the OS cause, not as a missing directory.
    #[cfg(unix)]
    #[test]
    fn a_root_that_cannot_be_read_is_refused_with_its_cause() {
        let (root, config) = root_without(Some(DOLOS_REPOSITORY));
        let dolos = root.path().join(DOLOS_REPOSITORY);
        std::os::unix::fs::symlink(&dolos, &dolos).unwrap();

        let report = check_dir(&config, root.path()).unwrap_err();
        let message = report.to_string();
        let causes: Vec<String> = report.chain().skip(1).map(ToString::to_string).collect();

        assert!(!message.contains("holds no"), "{message}");
        assert_eq!(message, format!("reading {}", dolos.display()));

        let looped = std::io::Error::from_raw_os_error(nix::libc::ELOOP).to_string();
        assert!(
            causes.iter().any(|cause| cause.contains(&looped)),
            "{causes:?}"
        );
    }

    /// A registry restore opens the root's `dolos` repository for the snapshot
    /// and its `blocks` repository for the blocks, in that order.
    #[test]
    fn a_registry_restore_opens_the_dolos_then_the_blocks_repository() {
        let storage = tempfile::tempdir().unwrap();

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = storage.path().to_path_buf();

        let root = "oci://127.0.0.1:5000/mirror/preview";
        let inputs = resolve(
            &config,
            &stelae(Some(root)),
            &CredentialArgs::default(),
            None,
            None,
        )
        .unwrap();
        let Reader::Repo { repositories, .. } = &inputs.reader else {
            panic!("{root} did not resolve to repositories");
        };

        let opened = repositories.open(|repo| Ok(repo.to_string())).unwrap();

        assert_eq!(opened, (format!("{root}/dolos"), format!("{root}/blocks")));
    }

    /// The registry input reads the snapshot from the first opened repository
    /// and hands the second over as the blocks repository.
    #[test]
    fn a_registry_input_hands_over_the_blocks_repository() {
        // What `main` installs before any client is built.
        #[allow(clippy::let_underscore_must_use)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        let scratch = tempfile::tempdir().unwrap();
        let open = |path: &str| {
            let repository: Repository = format!("oci://127.0.0.1:1/mirror/preview/{path}")
                .parse()
                .unwrap();

            SnapshotRepository::open(
                &repository,
                true,
                Auth::Anonymous,
                scratch.path().to_path_buf(),
                registry::Tuning::default(),
            )
            .unwrap()
        };

        let opened = (open(DOLOS_REPOSITORY), open(BLOCKS_REPOSITORY));

        let RestoreInput::Repository {
            repository,
            point,
            blocks: Some(blocks),
        } = repository_input(&opened, Point::Epoch(7))
        else {
            panic!("the registry input hands over no blocks repository");
        };

        assert!(std::ptr::eq(repository, &opened.0));
        assert!(std::ptr::eq(blocks, &opened.1));
        assert_eq!(point, Point::Epoch(7));
    }

    /// A root with both directories is read for its snapshot: an empty `dolos`
    /// layout is refused as holding none.
    #[test]
    fn a_root_with_both_directories_is_read_for_its_snapshot() {
        let (root, config) = root_without(None);

        let message = check_dir(&config, root.path()).unwrap_err().to_string();

        assert!(message.contains("holds no snapshot"), "{message}");
        assert!(
            message.contains(&root.path().join(DOLOS_REPOSITORY).display().to_string()),
            "{message}"
        );
    }

    #[test]
    fn a_custom_network_without_a_source_names_the_config_key() {
        let message = source(&stelae(None), None).unwrap_err().to_string();

        assert!(message.contains("bootstrap.stelae.source"), "{message}");
    }

    /// Resuming over a registry record reads the recorded repository at the
    /// recorded epoch's tag, never `latest`, which `point` defaults to.
    #[test]
    fn a_registry_resume_reads_the_recorded_epoch_tag() {
        let storage = tempfile::tempdir().unwrap();

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = storage.path().to_path_buf();

        let root = "oci://127.0.0.1:5000/cardano/preview";
        let record = SourceRecord::new(
            &root.parse().unwrap(),
            42,
            format!("sha256:{}", "ab".repeat(32)).parse().unwrap(),
        )
        .unwrap();

        record
            .save(&dolos_snapshot::restore::source_path_in(storage.path()))
            .unwrap();

        let cfg = stelae(Some(root));
        assert_eq!(point(&cfg).unwrap(), Point::Latest);

        let state = dolos::storage::inspect_storage(&config).unwrap();
        let resuming = unfinished(&config, &cfg, None, &state).unwrap().unwrap();
        let inputs = resolve(
            &config,
            &cfg,
            &CredentialArgs::default(),
            None,
            Some(resuming),
        )
        .unwrap();

        assert_eq!(inputs.point, Point::Epoch(42));
        assert!(matches!(inputs.reader, Reader::Repo { .. }));
        assert_eq!(inputs.source.to_string(), record.source);

        let resuming = inputs.resuming.expect("nothing to resume");
        assert_eq!(resuming.record, record);
        assert_eq!(resuming.layers, 0);
    }

    #[test]
    fn agrees_refuses_source_or_point_mismatch_naming_data_reset() {
        let root = "oci://127.0.0.1:5000/cardano/preview";
        let record = SourceRecord::new(
            &root.parse().unwrap(),
            42,
            format!("sha256:{}", "ab".repeat(32)).parse().unwrap(),
        )
        .unwrap();

        // Matching source + latest agrees.
        agrees(&stelae(Some(root)), None, &record).unwrap();

        // Matching source + same epoch agrees.
        let mut same_epoch = stelae(Some(root));
        same_epoch.point = "epoch-42".into();
        agrees(&same_epoch, None, &record).unwrap();

        // Different source is refused naming `dolos data reset`.
        let other_source = stelae(Some("oci://127.0.0.1:5000/cardano/other"));
        let report = agrees(&other_source, None, &record).unwrap_err();
        let rendered = format!("{report:?}")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(rendered.contains("bootstrap.stelae.source"), "{rendered}");
        assert!(rendered.contains(root), "{rendered}");
        assert!(rendered.contains("dolos data reset --yes"), "{rendered}");

        // Different explicit epoch is refused naming `dolos data reset`.
        let mut other_epoch = stelae(Some(root));
        other_epoch.point = "epoch-99".into();
        let report = agrees(&other_epoch, None, &record).unwrap_err();
        let rendered = format!("{report:?}")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(rendered.contains("bootstrap.stelae.point"), "{rendered}");
        assert!(rendered.contains("epoch-42"), "{rendered}");
        assert!(rendered.contains("dolos data reset --yes"), "{rendered}");
    }

    /// Recorded layers are checked against an archive index only where one
    /// is kept on disk. With no archive, the restore itself refuses at its
    /// first index records, which this check must not pre-empt; an archive in
    /// memory is empty after any run.
    #[test]
    fn recorded_layers_are_checked_only_against_an_archive_on_disk() {
        use dolos_core::config::{HistoryMode, StoreType};

        let storage = tempfile::tempdir().unwrap();

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = storage.path().to_path_buf();

        let state = dolos::storage::inspect_storage(&config).unwrap();
        still_holds(&config, &state, 0).unwrap();

        let message = still_holds(&config, &state, 3).unwrap_err().to_string();
        assert!(message.contains("archive index"), "{message}");
        assert!(message.contains("dolos data reset --yes"), "{message}");

        let mut none = config.clone();
        none.history.mode = HistoryMode::None;
        still_holds(&none, &state, 3).unwrap();

        let mut in_memory = config.clone();
        in_memory.storage.archive.kind = StoreType::Ephemeral;
        still_holds(&in_memory, &state, 3).unwrap();
    }

    /// Over fjall stores, the journals the restore is handed are both stores'
    /// `journal_mb`, as their own tuning states it.
    #[test]
    fn the_restore_is_handed_both_fjall_journals() {
        let storage = tempfile::tempdir().unwrap();

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = storage.path().to_path_buf();

        let node = Node::open(&config).unwrap();

        let (StateStoreBackend::Fjall(state), ArchiveStoreBackend::Fjall(archive)) =
            (&node.state, &node.archive)
        else {
            panic!("the default configuration opens fjall stores");
        };

        let expected = (state.tuning().journal_mb + archive.tuning().journal_mb) << 20;
        assert!(expected > 0);
        assert_eq!(node.journals(), expected);

        let inputs = Inputs {
            reader: Reader::Dir {
                dolos: storage.path().join("root/dolos"),
                blocks: storage.path().join("root/blocks"),
            },
            source: Source::Dir(storage.path().join("root")),
            point: Point::Latest,
            resuming: None,
        };
        let feedback = Feedback::hidden();
        let options = RestoreOptions {
            feedback: &feedback,
            skip_space_check: false,
            read_ahead: None,
        };

        assert_eq!(node.restoring(&inputs, options).journals, expected);
    }

    /// A node that keeps no archive is handed its state store's journal
    /// alone.
    #[test]
    fn a_node_without_an_archive_is_handed_only_its_state_journal() {
        use dolos_core::config::HistoryMode;

        let storage = tempfile::tempdir().unwrap();

        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.storage.path = storage.path().to_path_buf();
        config.history.mode = HistoryMode::None;

        let node = Node::open(&config).unwrap();

        let StateStoreBackend::Fjall(state) = &node.state else {
            panic!("the default configuration opens a fjall state store");
        };

        let expected = state.tuning().journal_mb << 20;
        assert!(expected > 0);
        assert_eq!(node.journals(), expected);
    }
}
