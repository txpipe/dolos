//! What the cache commands know of each namespace's entries.
//!
//! A [`CacheUse`] carries the chain knowledge `warm` and `verify` need, which
//! stays out of `dolos-core`: how an operator names a key, how to build an
//! entry without the cache, and how far an entry reaches.

use std::{path::PathBuf, sync::Arc};

use dolos_cardano::{
    eras::load_era_summary,
    networks::KnownNetwork,
    periods::{
        assets::{
            assets_watermark, build_asset_entry, count_unindexed, first_mint_slot, sealed_subjects,
            AssetEntry, ASSETS,
        },
        stats::{
            build_totals_entry, totals_candidates, totals_watermark, TotalsEntry, TotalsKey, TOTALS,
        },
    },
    ChainSummary,
};
use dolos_core::{
    cache::{Cost, FillError},
    CacheEntry, Domain, StateStore as _,
};
use dolos_snapshot::registry::{Repository, SCHEME};
use pallas::crypto::hash::Hasher;

use crate::registry::CredentialArgs;

#[cfg(feature = "minibf")]
mod offchain;

#[cfg(feature = "minibf")]
pub use offchain::{DRepOffchain, PoolOffchain, ProposalOffchain};

/// How far an entry reaches, in its use's unit (an epoch for `totals`).
pub type Watermark = u64;

/// Where an outside-source namespace reads its archive from when `--source`
/// overrides the network's default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnchorsOrigin {
    /// An OCI image layout directory on disk.
    Dir(PathBuf),
    /// An OCI repository reference (`oci://HOST/PATH`).
    Repo(Repository),
}

impl std::fmt::Display for AnchorsOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dir(path) => write!(f, "{}", path.display()),
            Self::Repo(repo) => write!(f, "{repo}"),
        }
    }
}

impl std::str::FromStr for AnchorsOrigin {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        if raw.starts_with(SCHEME) {
            return raw
                .parse::<Repository>()
                .map(Self::Repo)
                .map_err(|e| e.to_string());
        }

        if let Some(path) = raw.strip_prefix("file://") {
            if path.is_empty() {
                return Err(format!("{raw:?} names no directory"));
            }
            return Ok(Self::Dir(PathBuf::from(path)));
        }

        if raw.contains("://") {
            return Err(format!(
                "{raw:?} is not a valid archive source; expected a directory path, `file://DIR`, or `{SCHEME}HOST/PATH`"
            ));
        }

        if raw.is_empty() {
            return Err("empty --source".to_owned());
        }

        Ok(Self::Dir(PathBuf::from(raw)))
    }
}

/// Outside archive options forwarded from `dolos cache warm` or `dolos
/// bootstrap`.
#[derive(Debug, Clone, Default)]
pub struct OutsideSource {
    pub origin: Option<AnchorsOrigin>,
    pub insecure: bool,
    #[cfg_attr(not(feature = "minibf"), allow(dead_code))]
    pub credentials: CredentialArgs,
    /// When true, `origin` was already resolved from `[bootstrap]` and
    /// `[chain]`, so `None` means no anchors repository exists rather than
    /// guessing from genesis magic, and `network` is the configured known
    /// network.
    #[cfg_attr(not(feature = "minibf"), allow(dead_code))]
    pub pre_resolved: bool,
    /// When true on an `oci://` repository, an absent anchors snapshot is a
    /// benign skip (the network's official default) rather than a failure.
    #[cfg_attr(not(feature = "minibf"), allow(dead_code))]
    pub allow_absent: bool,
    #[cfg_attr(not(feature = "minibf"), allow(dead_code))]
    pub scratch_dir: Option<PathBuf>,
    #[cfg_attr(not(feature = "minibf"), allow(dead_code))]
    pub network: Option<&'static KnownNetwork>,
    #[cfg(all(test, feature = "minibf"))]
    pub(crate) test_opts: offchain::TestSourceOpts,
}

impl OutsideSource {
    pub fn new(origin: Option<AnchorsOrigin>, insecure: bool, credentials: CredentialArgs) -> Self {
        Self {
            origin,
            insecure,
            credentials,
            ..Self::default()
        }
    }

    pub fn for_bootstrap(
        origin: Option<AnchorsOrigin>,
        insecure: bool,
        credentials: CredentialArgs,
        allow_absent: bool,
        scratch_dir: Option<PathBuf>,
        network: Option<&'static KnownNetwork>,
    ) -> Self {
        Self {
            origin,
            insecure,
            credentials,
            pre_resolved: true,
            allow_absent,
            scratch_dir,
            network,
            #[cfg(all(test, feature = "minibf"))]
            test_opts: offchain::TestSourceOpts::default(),
        }
    }

    #[cfg(test)]
    pub fn dir(path: impl Into<PathBuf>) -> Self {
        Self {
            origin: Some(AnchorsOrigin::Dir(path.into())),
            ..Self::default()
        }
    }
}

/// What [`CacheUse::build`] produced for one key.
#[cfg_attr(not(feature = "minibf"), allow(dead_code))]
pub enum Built {
    Entry(CacheEntry),
    /// The key is absent from the outside archive: store nothing and write no
    /// failure record.
    NotInArchive,
    /// The archive body exceeded this kind's size limit: store nothing.
    OverLimit,
    /// No anchors repository or snapshot is available for this network.
    NoRepository(String),
}

/// One namespace's entries, as the commands build and check them.
pub trait CacheUse<D: Domain>: Send + Sync + 'static {
    fn namespace(&self) -> &'static str;

    /// The namespace's own admission threshold, which the config may override.
    fn admission(&self) -> Cost;

    /// Whether this namespace fills from an outside source (`--source`).
    fn outside_source(&self) -> bool {
        false
    }

    /// Prepares a fresh use instance for one `warm` run, binding `outside` for
    /// namespaces that read from an outside source. Returns `None` to reuse
    /// this instance unchanged.
    fn for_run(
        &self,
        _domain: &D,
        _outside: &OutsideSource,
    ) -> miette::Result<Option<Arc<dyn CacheUse<D>>>> {
        Ok(None)
    }

    /// A key from its text form, one line of a `warm --keys` file.
    fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError>;

    /// The watermark a build reaches now, none while nothing can be cached.
    fn current_watermark(&self, domain: &D) -> Result<Option<Watermark>, FillError>;

    /// The entry of `key` up to `watermark`, built without the cache.
    fn build(&self, domain: &D, key: &[u8], watermark: Watermark) -> Result<Built, FillError>;

    /// The watermark of a stored entry.
    fn watermark(&self, value: &[u8]) -> Option<Watermark>;

    /// Whether `value`, the stored entry of `key`, is the one a build up to
    /// `watermark` makes: one at that watermark.
    fn is_current(
        &self,
        _domain: &D,
        _key: &[u8],
        value: &[u8],
        watermark: Watermark,
    ) -> Result<bool, FillError> {
        Ok(self.watermark(value) == Some(watermark))
    }

    /// The part of a stored entry `verify` compares: what it answers.
    fn compared<'a>(&self, value: &'a [u8]) -> &'a [u8] {
        value
    }

    /// Checks one stored entry, returning a mismatch reason if it fails.
    ///
    /// By default, rebuilds the entry up to its stored watermark and compares
    /// the [`compared`](Self::compared) digest against what is stored.
    fn verify_entry(&self, domain: &D, key: &[u8], value: &[u8]) -> Option<String> {
        let Some(watermark) = self.watermark(value) else {
            return Some("the stored entry names no watermark".to_string());
        };

        match self.build(domain, key, watermark) {
            Err(error) => Some(format!("rebuilding failed: {error}")),
            Ok(Built::Entry(rebuilt)) => {
                let stored = Hasher::<256>::hash(self.compared(value)).to_string();
                let rebuilt = Hasher::<256>::hash(self.compared(&rebuilt.value)).to_string();

                (stored != rebuilt).then(|| {
                    format!("stored digest {stored}, rebuilt {rebuilt} at watermark {watermark}")
                })
            }
            Ok(_) => Some("rebuilding produced no entry".to_string()),
        }
    }

    /// The keys worth warming.
    fn candidates(&self, domain: &D) -> Result<Vec<Vec<u8>>, FillError>;
}

/// The lifetime totals of a credential, keyed by its text form: an address, a
/// payment credential or a stake address.
pub struct Totals {
    chain: ChainSummary,
}

impl Totals {
    pub fn new<D: Domain>(domain: &D) -> Result<Self, FillError> {
        let chain = load_era_summary::<D>(domain.state())?;
        Ok(Self { chain })
    }
}

impl<D: Domain> CacheUse<D> for Totals {
    fn namespace(&self) -> &'static str {
        TOTALS.name
    }

    fn admission(&self) -> Cost {
        TOTALS.admission
    }

    fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
        Ok(TotalsKey::parse(text, &self.chain)?.to_bytes())
    }

    fn current_watermark(&self, domain: &D) -> Result<Option<Watermark>, FillError> {
        let Some(tip) = domain.state().read_cursor()? else {
            return Ok(None);
        };

        let (tip, _) = self.chain.slot_epoch(tip.slot());

        Ok(totals_watermark(domain, &self.chain, tip)?)
    }

    fn build(&self, domain: &D, key: &[u8], watermark: Watermark) -> Result<Built, FillError> {
        let key = TotalsKey::from_bytes(key)?;
        Ok(Built::Entry(build_totals_entry(
            domain,
            &self.chain,
            &key,
            watermark,
        )?))
    }

    fn watermark(&self, value: &[u8]) -> Option<Watermark> {
        TotalsEntry::watermark_of(value)
    }

    fn candidates(&self, domain: &D) -> Result<Vec<Vec<u8>>, FillError> {
        let keys = totals_candidates(domain, &self.chain)?;
        Ok(keys.iter().map(TotalsKey::to_bytes).collect())
    }
}

/// The fold of an asset's mints and burns, keyed by its subject in hex: its
/// policy id followed by its name, as `/assets/{subject}` takes it.
pub struct Assets {
    chain: ChainSummary,
}

impl Assets {
    pub fn new<D: Domain>(domain: &D) -> Result<Self, FillError> {
        let chain = load_era_summary::<D>(domain.state())?;
        Ok(Self { chain })
    }

    /// The epoch of the node's tip, none before its first block.
    fn tip<D: Domain>(&self, domain: &D) -> Result<Option<u64>, FillError> {
        let Some(tip) = domain.state().read_cursor()? else {
            return Ok(None);
        };

        Ok(Some(self.chain.slot_epoch(tip.slot()).0))
    }

    /// The epoch of `subject`'s first mint, none for an asset never minted.
    fn start<D: Domain>(&self, domain: &D, subject: &[u8]) -> Result<Option<u64>, FillError> {
        let tip = self.tip(domain)?.ok_or("the node holds no block")?;
        let first = first_mint_slot(domain, &self.chain, tip, subject)?;

        Ok(first.map(|slot| self.chain.slot_epoch(slot).0))
    }
}

impl<D: Domain> CacheUse<D> for Assets {
    fn namespace(&self) -> &'static str {
        ASSETS.name
    }

    fn admission(&self) -> Cost {
        ASSETS.admission
    }

    fn parse_key(&self, text: &str) -> Result<Vec<u8>, FillError> {
        let subject = hex::decode(text)?;

        if !(28..=60).contains(&subject.len()) {
            return Err(format!("not an asset subject, a policy id and a name: {text}").into());
        }

        Ok(subject)
    }

    fn current_watermark(&self, domain: &D) -> Result<Option<Watermark>, FillError> {
        let Some(tip) = self.tip(domain)? else {
            return Ok(None);
        };

        Ok(assets_watermark(domain, &self.chain, tip))
    }

    fn build(&self, domain: &D, key: &[u8], watermark: Watermark) -> Result<Built, FillError> {
        let start = self.start(domain, key)?.ok_or_else(|| {
            format!(
                "asset {} has no first mint: it was never minted, or the archive's seals \
                 predate its asset index (run `dolos data rebuild --rewrite-logs`)",
                hex::encode(key)
            )
        })?;

        Ok(Built::Entry(build_asset_entry(
            domain,
            &self.chain,
            key,
            start,
            watermark,
        )?))
    }

    fn watermark(&self, value: &[u8]) -> Option<Watermark> {
        AssetEntry::watermark_of(value)
    }

    /// One at `watermark` that also started at the epoch of the asset's first
    /// mint, which `dolos data rebuild --rewrite-logs` may have moved
    /// since it was built.
    fn is_current(
        &self,
        domain: &D,
        key: &[u8],
        value: &[u8],
        watermark: Watermark,
    ) -> Result<bool, FillError> {
        if AssetEntry::watermark_of(value) != Some(watermark) {
            return Ok(false);
        }

        Ok(AssetEntry::start_of(value) == self.start(domain, key)?)
    }

    /// Without the cost: an entry extended across a label-100 update records
    /// more blocks than one built afresh.
    fn compared<'a>(&self, value: &'a [u8]) -> &'a [u8] {
        AssetEntry::without_cost(value).unwrap_or(value)
    }

    /// Every asset a sealed epoch first minted. An archive whose seals
    /// predate the asset index lists assets it holds no first mint for, and
    /// every build of those would fail: refuse it once, naming the rebuild
    /// that indexes them. A seal cut short leaves its assets staged, where
    /// the builds find them.
    fn candidates(&self, domain: &D) -> Result<Vec<Vec<u8>>, FillError> {
        let subjects = sealed_subjects(domain)?;
        let unindexed = count_unindexed(domain, &subjects)?;

        if unindexed > 0 {
            return Err(format!(
                "{unindexed} of the {} assets the sealed epochs list have no first mint in the \
                 archive's entity index, which seals before this version did not write; run \
                 `dolos data rebuild --rewrite-logs` first",
                subjects.len()
            )
            .into());
        }

        Ok(subjects)
    }
}
