//! Traits and machinery that are common to all dolos crates.
//!
//! Glossary:
//!  - `chunk`: when the grouping is about cutting a continuous sequence into
//!    pieces for parallel processing (e.g. sequence of blocks to decode).
//!  - `batch`: when the grouping is about workload semantics for pipelining
//!    where the order of execution matters (e.g. batch of blocks that need to
//!    be processed together). A batch is usually split into chunks for parallel
//!    processing.

use pallas::{
    codec::minicbor::{self, Decode, Encode},
    crypto::hash::{Hash, Hasher},
    ledger::{
        primitives::Epoch,
        traverse::{MultiEraInput, MultiEraOutput, MultiEraTx, MultiEraUpdate},
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
    path::Path,
    str::FromStr,
    sync::Arc,
};
use thiserror::Error;
use tracing::info;

pub mod archive;
pub mod async_query;
pub mod bootstrap;
pub mod builtin;
pub mod cache;
pub mod cbor;
pub mod compat;
pub mod config;
pub mod crawl;
pub mod import;
pub mod indexes;
pub mod keys;
pub mod mempool;
pub mod point;
pub mod state;
pub mod submit;
pub mod sync;
pub mod telemetry;
pub mod wal;
pub mod work_unit;

pub use bootstrap::BootstrapExt;
pub use import::{seed_wal_from_state, ImportExt, ReplayProgress, WalSeed, WalSeedError};
pub use submit::SubmitExt;
pub use sync::SyncExt;
pub use work_unit::{MempoolUpdate, WorkUnit};

pub type Era = u16;

/// The index of an output in a tx
pub type TxoIdx = u32;

/// The order of a tx in a block
pub type TxOrder = usize;

/// The slot of a block (a.k.a. block index)
pub type BlockSlot = u64;

/// The height of a block (a.k.a. block number)
pub type BlockHeight = u64;

pub type Cbor = Vec<u8>;
pub type BlockBody = Cbor;
pub type RawBlock = Arc<BlockBody>;
pub type RawBlockBatch = Vec<RawBlock>;
pub type RawUtxoMap = HashMap<TxoRef, Arc<UtxoValue>>;
pub type BlockEra = pallas::ledger::traverse::Era;
pub type BlockHash = Hash<32>;
pub type BlockHeader = Cbor;
pub type TxHash = Hash<32>;

/// Data needed to undo a block during rollback.
///
/// Chain-specific implementations compute this from the raw block CBOR
/// and the resolved inputs stored in the WAL.
pub struct UndoBlockData {
    pub utxo_delta: UtxoSetDelta,
    /// The tags the block's outputs and inputs carried, for
    /// `StateWriter::undo_utxo_tags` to take back out beside `utxo_delta`.
    pub utxo_index_delta: UtxoIndexDelta,
    /// The archive tags and exact entries the block wrote, for
    /// `ArchiveWriter::undo_index` to take back out beside the block.
    pub archive_index_deltas: Vec<ArchiveIndexDelta>,
    pub tx_hashes: Vec<TxHash>,
}

/// Data needed to catch up stores from a WAL entry during recovery.
///
/// Chain-specific implementations compute this from the raw block CBOR
/// and the resolved inputs stored in the WAL. Used during bootstrap to
/// replay blocks that are in the WAL but not yet applied to indexes.
pub struct CatchUpBlockData {
    pub utxo_delta: UtxoSetDelta,
    /// The tag changes `utxo_delta` implies, applied beside it through the
    /// state writer.
    pub utxo_index_delta: UtxoIndexDelta,
    /// The archive tags and exact entries the block projects, applied beside
    /// it through the archive writer.
    pub archive_index_deltas: Vec<ArchiveIndexDelta>,
    pub tx_hashes: Vec<TxHash>,
}

pub type OutputIdx = u64;
pub type UtxoBody = (u16, Cbor);
pub type ChainTip = pallas::network::miniprotocols::chainsync::Tip;
pub type LogSeq = u64;

pub use archive::*;
pub use async_query::*;
pub use cache::{
    CacheDiskTier, CacheEntry, CacheError, CacheNamespace, CacheStore, FillError, TieredCache,
    WarmedRecord,
};
pub use indexes::*;
pub use keys::{
    EntityKey, FixedKey, KeyBytes, KeyCodec, KeyError, KeyPrefix, KeyRange, LogKey, LogRangeOf,
    RangeOf,
};
pub use mempool::*;
pub use point::*;
pub use state::*;
pub use wal::*;

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize, Encode, Decode)]
pub struct EraCbor(
    #[n(0)] pub Era,
    #[cbor(n(1), with = "minicbor::bytes")] pub Cbor,
);

impl EraCbor {
    pub fn era(&self) -> Era {
        self.0
    }

    pub fn cbor(&self) -> &[u8] {
        &self.1
    }
}

impl AsRef<[u8]> for EraCbor {
    fn as_ref(&self) -> &[u8] {
        &self.1
    }
}

impl From<(Era, Cbor)> for EraCbor {
    fn from(value: (Era, Cbor)) -> Self {
        Self(value.0, value.1)
    }
}

impl From<EraCbor> for (Era, Cbor) {
    fn from(value: EraCbor) -> Self {
        (value.0, value.1)
    }
}

impl From<MultiEraOutput<'_>> for EraCbor {
    fn from(value: MultiEraOutput<'_>) -> Self {
        EraCbor(value.era().into(), value.encode())
    }
}

impl<'a> TryFrom<&'a EraCbor> for MultiEraOutput<'a> {
    type Error = pallas::codec::minicbor::decode::Error;

    fn try_from(value: &'a EraCbor) -> Result<Self, Self::Error> {
        let era = value.0.try_into().expect("era out of range");
        MultiEraOutput::decode(era, &value.1)
    }
}

impl<'a> TryFrom<&'a EraCbor> for MultiEraTx<'a> {
    type Error = pallas::codec::minicbor::decode::Error;

    fn try_from(value: &'a EraCbor) -> Result<Self, Self::Error> {
        let era = value.0.try_into().expect("era out of range");
        MultiEraTx::decode_for_era(era, &value.1)
    }
}

impl TryFrom<EraCbor> for MultiEraUpdate<'_> {
    type Error = pallas::codec::minicbor::decode::Error;

    fn try_from(value: EraCbor) -> Result<Self, Self::Error> {
        let era = value.0.try_into().expect("era out of range");
        MultiEraUpdate::decode_for_era(era, &value.1)
    }
}

/// Where a UTxO was created: the slot of the block that holds the producing
/// transaction, and that transaction's index in the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UtxoPosition {
    pub slot: BlockSlot,
    pub tx_index: u16,
}

/// Width of [`UtxoPosition::tag_order`].
pub const TAG_ORDER_LEN: usize = 10;

impl UtxoPosition {
    /// The largest tx index a position holds. [`Self::tag_order`] writes the
    /// index plus one, so `u16::MAX` has no tag order.
    pub const MAX_TX_INDEX: u16 = u16::MAX - 1;

    pub fn new(slot: BlockSlot, tx_index: u16) -> Self {
        Self { slot, tx_index }
    }

    /// The position at `slot` and `tx_index`, or `None` when the index is past
    /// [`Self::MAX_TX_INDEX`]. Decoders use it to refuse a stored index no
    /// block can hold.
    pub fn checked(slot: BlockSlot, tx_index: u16) -> Option<Self> {
        (tx_index <= Self::MAX_TX_INDEX).then(|| Self::new(slot, tx_index))
    }

    /// The position of the transaction at `index` in the block at `slot`.
    ///
    /// Panics at 65535 transactions, which no block can hold.
    pub fn of_tx(slot: BlockSlot, index: usize) -> Self {
        u16::try_from(index)
            .ok()
            .and_then(|index| Self::checked(slot, index))
            .expect("a block holds fewer than 65535 transactions")
    }

    /// The bytes that order a UTxO in its live-UTxO tags: the slot, big-endian,
    /// then the tx index plus one, big-endian.
    ///
    /// A UTxO without a position (genesis, AVVM, configured) takes all zeros,
    /// which the offset index keeps below every block position, slot 0's first
    /// transaction included. Every backend orders tags by these bytes, then by
    /// the ref.
    pub fn tag_order(position: Option<Self>) -> [u8; TAG_ORDER_LEN] {
        let mut bytes = [0; TAG_ORDER_LEN];

        if let Some(Self { slot, tx_index }) = position {
            let index = tx_index
                .checked_add(1)
                .expect("a block holds fewer than 65535 transactions");

            bytes[..8].copy_from_slice(&slot.to_be_bytes());
            bytes[8..].copy_from_slice(&index.to_be_bytes());
        }

        bytes
    }
}

/// A live UTxO as the state store keeps it: the output, and the position of
/// the transaction that produced it.
///
/// Stored as CBOR `[era, body, slot, tx_index]`. A UTxO no block produced
/// (genesis, AVVM, configured) has no position and stores `[era, body]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UtxoValue {
    pub output: EraCbor,
    pub position: Option<UtxoPosition>,
}

impl UtxoValue {
    pub fn new(output: EraCbor, position: Option<UtxoPosition>) -> Self {
        Self { output, position }
    }

    pub fn era(&self) -> Era {
        self.output.era()
    }

    pub fn cbor(&self) -> &[u8] {
        self.output.cbor()
    }

    pub fn position(&self) -> Option<UtxoPosition> {
        self.position
    }

    /// The CBOR the state stores keep.
    pub fn encode_cbor(&self) -> Cbor {
        minicbor::to_vec(self).expect("encoding into a vec is infallible")
    }

    /// Decodes [`Self::encode_cbor`]'s bytes, exactly: trailing bytes are
    /// refused.
    pub fn decode_cbor(bytes: &[u8]) -> Result<Self, minicbor::decode::Error> {
        let mut decoder = minicbor::Decoder::new(bytes);
        let value = decoder.decode()?;

        if decoder.position() != bytes.len() {
            return Err(minicbor::decode::Error::message(
                "utxo value: trailing bytes",
            ));
        }

        Ok(value)
    }
}

impl<C> Encode<C> for UtxoValue {
    fn encode<W: minicbor::encode::Write>(
        &self,
        e: &mut minicbor::Encoder<W>,
        _ctx: &mut C,
    ) -> Result<(), minicbor::encode::Error<W::Error>> {
        let EraCbor(era, body) = &self.output;

        match self.position {
            Some(UtxoPosition { slot, tx_index }) => {
                e.array(4)?
                    .u16(*era)?
                    .bytes(body)?
                    .u64(slot)?
                    .u16(tx_index)?;
            }
            None => {
                e.array(2)?.u16(*era)?.bytes(body)?;
            }
        }

        Ok(())
    }
}

impl<'b, C> Decode<'b, C> for UtxoValue {
    fn decode(
        d: &mut minicbor::Decoder<'b>,
        _ctx: &mut C,
    ) -> Result<Self, minicbor::decode::Error> {
        let len = d.array()?;
        let era = d.u16()?;
        let body = d.bytes()?.to_vec();

        let position = match len {
            Some(2) => None,
            Some(4) => {
                let position = UtxoPosition::checked(d.u64()?, d.u16()?).ok_or_else(|| {
                    minicbor::decode::Error::message("utxo value: tx_index out of range")
                })?;

                Some(position)
            }
            _ => {
                return Err(minicbor::decode::Error::message(
                    "utxo value: expected [era, body] or [era, body, slot, tx_index]",
                ))
            }
        };

        Ok(Self::new(EraCbor(era, body), position))
    }
}

impl AsRef<[u8]> for UtxoValue {
    fn as_ref(&self) -> &[u8] {
        self.cbor()
    }
}

impl<'a> TryFrom<&'a UtxoValue> for MultiEraOutput<'a> {
    type Error = pallas::codec::minicbor::decode::Error;

    fn try_from(value: &'a UtxoValue) -> Result<Self, Self::Error> {
        MultiEraOutput::try_from(&value.output)
    }
}

impl From<&MultiEraInput<'_>> for TxoRef {
    fn from(value: &MultiEraInput<'_>) -> Self {
        TxoRef(*value.hash(), value.index() as u32)
    }
}

impl From<TxoRef> for Vec<u8> {
    fn from(value: TxoRef) -> Self {
        let mut bytes = value.0.to_vec();
        bytes.extend_from_slice(value.1.to_be_bytes().as_slice());
        bytes
    }
}

/// Ordered by `(tx_hash, index)`, which is what every backend's UTxO key
/// encodes: fjall's `[tx_hash:32][index:4]` big-endian bytes sort this way, so
/// a store keyed on the ref directly iterates in the same order as one keyed on
/// the encoded form.
#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Clone, Serialize, Deserialize)]
pub struct TxoRef(pub TxHash, pub TxoIdx);

impl From<(TxHash, TxoIdx)> for TxoRef {
    fn from(value: (TxHash, TxoIdx)) -> Self {
        Self(value.0, value.1)
    }
}

impl From<TxoRef> for (TxHash, TxoIdx) {
    fn from(value: TxoRef) -> Self {
        (value.0, value.1)
    }
}

impl Display for TxoRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}#{}", self.0, self.1)
    }
}

impl FromStr for TxoRef {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts = s.split('#').collect::<Vec<_>>();

        if parts.len() != 2 {
            return Err(format!("invalid txo ref: {}", s));
        }

        let tx_hash = TxHash::from_str(parts[0]).map_err(|_| format!("invalid txo ref: {}", s))?;

        let txo_idx = parts[1]
            .parse()
            .map_err(|_| format!("invalid txo ref: {}", s))?;

        Ok(Self(tx_hash, txo_idx))
    }
}

// TODO: remove legacy
// #[derive(Debug, Eq, PartialEq, Hash)]
// pub struct ChainPoint(pub BlockSlot, pub BlockHash);

#[derive(Debug, Error)]
pub enum BrokenInvariant {
    #[error("missing utxo {0:?}")]
    MissingUtxo(TxoRef),

    #[error("tx {0} produces more lovelace than it consumes")]
    UnbalancedTx(TxHash),

    #[error("invalid genesis config")]
    InvalidGenesisConfig,

    #[error("bad bootstrap")]
    BadBootstrap,

    #[error("invalid epoch state")]
    InvalidEpochState,

    #[error("missing pool {}", hex::encode(.0))]
    MissingPool(Vec<u8>),

    #[error("pool {pool} has no frozen stake for epoch {epoch}")]
    UnfrozenPoolStake { pool: String, epoch: Epoch },

    #[error(
        "CARDANO-002: epoch boundary {epoch} incomplete (estart shards {committed:?}/{total:?})"
    )]
    EpochBoundaryIncomplete {
        epoch: Epoch,
        committed: Option<u32>,
        total: Option<u32>,
    },

    #[error("CARDANO-008: in-flight {phase} boundary records {total} shards, which is not a valid shard count")]
    InvalidShardCount { phase: &'static str, total: u32 },
}

pub type UtxoMap = HashMap<TxoRef, Arc<UtxoValue>>;

pub type UtxoSet = HashSet<TxoRef>;

#[derive(Default, Debug, Clone)]
pub struct UtxoSetDelta {
    pub produced_utxo: HashMap<TxoRef, Arc<UtxoValue>>,
    pub consumed_utxo: HashMap<TxoRef, Arc<UtxoValue>>,
    pub recovered_stxi: HashMap<TxoRef, Arc<UtxoValue>>,
    pub undone_utxo: HashMap<TxoRef, Arc<UtxoValue>>,
}

#[derive(Debug, Clone)]
pub enum PullEvent {
    RollForward(RawBlock),
    Rollback(ChainPoint),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogValue<D>
where
    D: EntityDelta,
{
    pub block: Cbor,
    pub delta: Vec<D>,
    pub inputs: HashMap<TxoRef, Arc<UtxoValue>>,
}

impl<D> LogValue<D>
where
    D: EntityDelta,
{
    pub fn origin() -> Self {
        Self {
            block: vec![],
            delta: vec![],
            inputs: HashMap::new(),
        }
    }
}

pub type LogEntry<D> = (ChainPoint, LogValue<D>);

#[derive(Debug, Error)]
pub enum WalError {
    #[error("wal is not empty")]
    NotEmpty,

    #[error("point not found in chain {0:?}")]
    PointNotFound(ChainPoint),

    #[error("slot not found in chain {0}")]
    SlotNotFound(BlockSlot),

    /// A WAL this release can't read, which a writable open keeps instead of
    /// resetting, because a store still needs a block it holds.
    #[error(
        "the WAL at {} is kept as it is: this release can't read it ({unreadable}), and {needed}. {}",
        .path.display(),
        KEPT_WAL_REMEDY
    )]
    Kept {
        path: std::path::PathBuf,
        /// Why this release can't read it.
        unreadable: String,
        /// Which store needs what it holds.
        needed: String,
    },

    #[error("IO error: {0}")]
    Internal(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// What to do about a [`WalError::Kept`] WAL.
const KEPT_WAL_REMEDY: &str = "If another release wrote it, start that release once, so it brings \
     the stores together and shuts down cleanly, then start this one again; otherwise rebuild the \
     state from the archive with `dolos data rebuild`, or clear the stores with `dolos data reset \
     --yes` and re-bootstrap with `dolos bootstrap`";

impl WalError {
    pub fn internal<T>(value: T) -> Self
    where
        T: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        WalError::Internal(value.into())
    }
}

#[derive(Debug, Error)]
pub enum ServeError {
    #[error("failed to bind listener: {0}")]
    BindError(#[source] std::io::Error),

    #[error("failed to shutdown: {0}")]
    ShutdownError(#[source] std::io::Error),

    #[error(transparent)]
    Internal(#[from] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Clone)]
pub struct Genesis {
    pub byron: pallas::interop::hardano::configs::byron::GenesisFile,
    pub shelley: pallas::interop::hardano::configs::shelley::GenesisFile,
    pub alonzo: pallas::interop::hardano::configs::alonzo::GenesisFile,
    pub conway: pallas::interop::hardano::configs::conway::GenesisFile,
    pub dijkstra: Option<pallas::interop::hardano::configs::dijkstra::GenesisFile>,
    pub shelley_hash: Hash<32>,
    pub force_protocol: Option<usize>,
}

impl Genesis {
    pub fn network_magic(&self) -> u32 {
        self.shelley.network_magic.unwrap_or_default()
    }

    /// The protocol major the chain opens at, when it opens past Byron.
    ///
    /// An explicit `force_protocol` wins. Otherwise a Shelley genesis major
    /// above 2 means a fast-forwarded start, since Shelley's own band is
    /// `[2, 2]`. `None` is a Byron start that climbs the hard-fork ladder.
    pub fn starting_protocol(&self) -> Result<Option<u16>, ChainError> {
        let forced = self.force_protocol.map(|forced| forced as u64);

        let Some(major) = forced.or_else(|| self.derived_starting_major()) else {
            return Ok(None);
        };

        u16::try_from(major)
            .map(Some)
            .map_err(|_| ChainError::UnsupportedStartingProtocol(major))
    }

    /// The start the Shelley genesis alone gives, ignoring `force_protocol`.
    /// `None` is a Byron start.
    pub fn derived_starting_major(&self) -> Option<u64> {
        let major = self.shelley.protocol_params.protocol_version.major;

        (major > 2).then_some(major)
    }

    pub fn from_file_paths(paths: &config::GenesisConfig) -> Result<Self, std::io::Error> {
        use config::GenesisEra;
        use pallas::interop::hardano::configs;

        // An error names its file: the paths are resolved, so the operator
        // cannot tell which one was meant otherwise.
        let named = |path: &Path| {
            let path = path.display().to_string();
            move |error: std::io::Error| {
                std::io::Error::new(error.kind(), format!("{path}: {error}"))
            }
        };

        let shelley_bytes =
            std::fs::read(&paths.shelley_path).map_err(named(&paths.shelley_path))?;
        let mut hasher = Hasher::<256>::new();
        hasher.input(&shelley_bytes);
        let shelley_hash = hasher.finalize();

        let mut byron = None;
        let mut shelley = None;
        let mut alonzo = None;
        let mut conway = None;
        let mut dijkstra = None;

        for (era, path) in paths.entries() {
            match era {
                GenesisEra::Byron => {
                    byron = Some(configs::byron::from_file(path).map_err(named(path))?);
                }
                GenesisEra::Shelley => {
                    shelley = Some(configs::shelley::from_file(path).map_err(named(path))?);
                }
                GenesisEra::Alonzo => {
                    alonzo = Some(configs::alonzo::from_file(path).map_err(named(path))?);
                }
                GenesisEra::Conway => {
                    conway = Some(configs::conway::from_file(path).map_err(named(path))?);
                }
                GenesisEra::Dijkstra => {
                    dijkstra = Some(configs::dijkstra::from_file(path).map_err(named(path))?);
                }
            }
        }

        Ok(Self {
            byron: byron.expect("byron genesis path is required"),
            shelley: shelley.expect("shelley genesis path is required"),
            alonzo: alonzo.expect("alonzo genesis path is required"),
            conway: conway.expect("conway genesis path is required"),
            dijkstra,
            force_protocol: paths.force_protocol,
            shelley_hash,
        })
    }
}

pub trait Block: Sized + Send + Sync {
    fn depends_on(&self, loaded: &mut RawUtxoMap) -> Vec<TxoRef>;
    fn slot(&self) -> BlockSlot;
    fn hash(&self) -> BlockHash;
    fn raw(&self) -> RawBlock;

    fn point(&self) -> ChainPoint {
        let slot = self.slot();
        let hash = self.hash();
        ChainPoint::Specific(slot, hash)
    }
}

pub type Phase2Log = Vec<String>;

#[derive(Debug, Error)]
pub enum ChainError {
    #[error("can't receive block until previous work is completed")]
    CantReceiveBlock(RawBlock),

    #[error(transparent)]
    BrokenInvariant(#[from] BrokenInvariant),

    #[error("decoding error")]
    DecodingError(#[from] pallas::ledger::traverse::Error),

    #[error("cbor error")]
    CborDecodingError(#[from] pallas::codec::minicbor::decode::Error),

    #[error("invalid namespace: {0}")]
    InvalidNamespace(Namespace),

    #[error("address decoding error")]
    AddressDecoding(#[from] pallas::ledger::addresses::Error),

    #[error(transparent)]
    StateError(#[from] StateError),

    #[error(transparent)]
    ArchiveError(#[from] ArchiveError),

    #[error("genesis field missing: {0}")]
    GenesisFieldMissing(String),

    #[error("invalid chain config: {0}")]
    InvalidConfig(String),

    #[error("unknown network `{name}`; known networks are {known} and `custom`")]
    UnknownNetwork { name: String, known: String },

    #[error("loading genesis files: {0}")]
    GenesisFiles(#[source] std::io::Error),

    #[error("network magic {magic} does not match the Shelley genesis networkMagic {genesis}")]
    NetworkMagicMismatch { magic: u32, genesis: u32 },

    #[error("protocol params not found: {0}")]
    PParamsNotFound(String),

    #[error("protocol parameter `{0}` is not set at this point of the chain; the genesis probably starts past Byron: set `chain.cardano.genesis.force_protocol` to its starting protocol version, then wipe the store and bootstrap it again, since the setting is read only when the genesis is first applied")]
    StartingPParamMissing(&'static str),

    #[error("the genesis starts at protocol version {0}, which this dolos can't fast-forward to")]
    UnsupportedStartingProtocol(u64),

    #[error("cannot migrate protocol parameters from version {from} to {to}: this release of dolos does not support this transition; upgrade dolos and restart")]
    UnsupportedProtocolTransition { from: u16, to: u16 },

    #[error("cannot migrate protocol parameters from version {from} to {to}: no Dijkstra genesis is configured; set `chain.cardano.genesis.dijkstra_path` (for a custom network) or upgrade dolos to a release that embeds this network's Dijkstra genesis, then restart")]
    MissingDijkstraGenesis { from: u16, to: u16 },

    #[error(
        "block era {era} is not supported by this release of dolos; upgrade dolos and restart"
    )]
    UnsupportedEra { era: String },

    #[error(
        "block {hash} at slot {slot} carries a Leios certificate and no transactions; an import \
         cannot supply them, so restore from a Dolos snapshot"
    )]
    CertifiedBlockWithoutTransactions { slot: BlockSlot, hash: BlockHash },

    #[error("no active epoch")]
    NoActiveEpoch,

    #[error("CARDANO-007: governance state missing from store; storage is corrupt or the startup migration did not run")]
    MissingGovState,

    #[error("era not found")]
    EraNotFound,

    #[error("epoch value version not found for epoch {0}")]
    EpochValueVersionNotFound(Epoch),

    #[error("CARDANO-001: pool {pool} snapshot at epoch {pool_epoch:?}, expected {current_epoch}")]
    PoolSnapshotLagging {
        pool: String,
        pool_epoch: Option<Epoch>,
        current_epoch: Epoch,
    },

    #[error("missing rewards")]
    MissingRewards,

    #[error("invalid pool params")]
    InvalidPoolParams,

    #[error("invalid proposal params")]
    InvalidProposalParams,

    #[error("submitting {0} transactions is not supported yet")]
    UnsupportedTxSubmission(&'static str),

    #[error("phase-1 script rejected the transaction: {0}")]
    Phase1ValidationRejected(#[from] pallas::ledger::validate::utils::ValidationError),

    #[error("couldn't evaluate phase-2 script: {0}")]
    Phase2EvaluationError(String),

    #[error("phase-2 script rejected the transaction")]
    Phase2ValidationRejected(Phase2Log),

    #[error("consensus error: {0}")]
    Consensus(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl ChainError {
    pub fn consensus<T>(value: T) -> Self
    where
        T: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        ChainError::Consensus(value.into())
    }
}

// Note: The WorkUnit trait is now defined in work_unit.rs
// Chain-specific work unit implementations live in their respective crates
// (e.g., dolos-cardano for Cardano work units)

/// Trait for blockchain-specific logic.
///
/// This trait defines the interface between the generic node infrastructure
/// and chain-specific implementations. It handles block reception, work unit
/// production, and transaction validation.
///
/// Work units are produced by the chain logic and executed by the generic
/// executor. This separation allows the core crate to remain chain-agnostic.
pub trait ChainLogic: Sized + Send + Sync {
    type Config: Clone;
    type Block: Block + Send + Sync;
    type Entity: Entity;
    type Utxo: Sized + Send + Sync;
    type Delta: EntityDelta<Entity = Self::Entity>;

    /// The concrete work unit type produced by this chain logic.
    type WorkUnit<D: Domain<Chain = Self, Entity = Self::Entity, EntityDelta = Self::Delta>>: WorkUnit<D>;

    /// Initialize the chain logic with configuration and state.
    fn initialize<D: Domain>(
        config: Self::Config,
        state: &D::State,
        genesis: &Genesis,
    ) -> Result<Self, ChainError>;

    /// Check if the chain logic can receive a new block.
    ///
    /// Returns false if there is pending work that must be processed
    /// before new blocks can be received.
    fn can_receive_block(&self) -> bool;

    /// Receive a raw block for processing.
    ///
    /// The block is queued for processing. Call `pop_work()` to get
    /// work units that should be executed.
    fn receive_block(&mut self, raw: RawBlock) -> Result<BlockSlot, ChainError>;

    /// Pop the next work unit to execute.
    ///
    /// Returns the next work unit to execute, or `None` if no work is
    /// currently ready.
    ///
    /// The returned work unit should be executed using
    /// `executor::execute_work_unit()`.
    fn pop_work<D>(&mut self, domain: &D) -> Option<Self::WorkUnit<D>>
    where
        D: Domain<Chain = Self, Entity = Self::Entity, EntityDelta = Self::Delta>;

    /// Compute undo data for a block during rollback.
    ///
    /// Given the raw block CBOR and the resolved inputs from the WAL,
    /// returns the UTxO delta, index delta, and transaction hashes needed
    /// to reverse the block's effects.
    fn compute_undo(
        block: &Cbor,
        inputs: &HashMap<TxoRef, Arc<UtxoValue>>,
        point: ChainPoint,
    ) -> Result<UndoBlockData, ChainError>;

    /// Compute catch-up data from a WAL entry for recovery.
    ///
    /// Given the raw block CBOR and the resolved inputs stored in the WAL,
    /// computes the UTxO delta, index delta, and transaction hashes needed
    /// to replay the block's effects. Used during bootstrap to catch up
    /// stores that are behind the state store.
    fn compute_catchup(
        block: &Cbor,
        inputs: &HashMap<TxoRef, Arc<UtxoValue>>,
        point: ChainPoint,
    ) -> Result<CatchUpBlockData, ChainError>;

    /// Restore the data that the deltas of a WAL entry lose in the WAL
    /// encoding, before catch-up applies them again.
    ///
    /// A delta can hold data that its `apply` reads but that the WAL does not
    /// store, because the WAL usually only undoes deltas. Catch-up calls this
    /// function for each entry that it replays. `state` is the state before
    /// `block`. The chain uses the block and the state to calculate the data
    /// again. The default restores nothing.
    fn prepare_replay<S: StateStore>(
        _state: &S,
        _genesis: Arc<Genesis>,
        _block: &Cbor,
        _deltas: &mut [Self::Delta],
    ) -> Result<(), ChainError> {
        Ok(())
    }

    /// Called by a rollback to `to` before the archive drops every log row
    /// keyed at or after `to`'s slot. No block undo restores rows that
    /// boundary work wrote there, so this is where the chain says so. The
    /// default does nothing.
    fn rolling_back<D: Domain>(_domain: &D, _to: &ChainPoint) {}

    /// The entity a rollback undoes a delta keyed `key` on when it finds the
    /// entity absent: the delta's own apply removed it, or boundary work
    /// deleted it after the delta applied, and the undo of a later delta may
    /// have removed the one that came after it. The default restores nothing,
    /// and the delta undoes on the absent entity.
    fn restore_for_undo<S: StateStore>(
        _state: &S,
        _key: &NsKey,
    ) -> Result<Option<Self::Entity>, StateError> {
        Ok(None)
    }

    /// Settle `entities` once a rollback has undone every delta, before it
    /// saves them. `state` still holds what the rollback started from, which
    /// can be nothing: a fresh node's first rollback, to the origin, comes
    /// before genesis and undoes nothing. The default does nothing.
    fn settle_undo<S: StateStore>(
        _state: &S,
        _entities: &mut EntityMap<Self::Entity>,
    ) -> Result<(), StateError> {
        Ok(())
    }

    // TODO: remove from the interface - this is Cardano-specific
    fn decode_utxo(&self, utxo: Arc<UtxoValue>) -> Result<Self::Utxo, ChainError>;

    // TODO: remove from the interface - this is Cardano-specific
    fn mutable_slots(domain: &impl Domain) -> BlockSlot;

    // TODO: remove from the interface - this is Cardano-specific
    fn last_immutable_slot(domain: &impl Domain, tip: BlockSlot) -> BlockSlot {
        tip.saturating_sub(Self::mutable_slots(domain))
    }

    /// Validate a transaction against the current ledger state.
    fn validate_tx<D: Domain>(
        &self,
        cbor: &[u8],
        utxos: &MempoolAwareUtxoStore<D>,
        tip: Option<ChainPoint>,
        genesis: &Genesis,
    ) -> Result<mempool::MempoolTx, ChainError>;
}

#[derive(Debug, Error)]
pub enum DomainError {
    #[error("wal error: {0}")]
    WalError(#[from] WalError),

    #[error("chain error: {0}")]
    ChainError(#[from] ChainError),

    #[error("state error: {0}")]
    StateError(#[from] StateError),

    #[error("archive error: {0}")]
    ArchiveError(#[from] ArchiveError),

    #[error("mempool error: {0}")]
    MempoolError(#[from] MempoolError),

    #[error("inconsistent state")]
    InconsistentState {
        wal: Option<ChainPoint>,
        state: Option<ChainPoint>,
    },

    /// The WAL is ahead of the state, but it does not hold all the blocks
    /// between them. A replay of the WAL thus cannot bring the state to the
    /// WAL tip.
    #[error(
        "the WAL at slot {} does not hold all the blocks after the state at {}",
        wal.slot(),
        state.as_ref().map_or("origin".to_string(), |state| format!("slot {}", state.slot()))
    )]
    WalGap {
        wal: ChainPoint,
        state: Option<ChainPoint>,
    },

    /// The archive holds blocks but the state has no cursor, as a snapshot
    /// restore, a state rebuild or a store reset stopped before the state
    /// was written leaves the stores.
    #[error("the archive holds blocks up to slot {archive}, but the state has no cursor")]
    ArchiveWithoutState { archive: BlockSlot },

    #[error("{0}")]
    Internal(String),

    #[error("wal is empty")]
    WalIsEmpty,

    #[error("no chain overlap at slot {0}")]
    NoOverlap(BlockSlot),

    #[error("forced stop epoch reached")]
    StopEpochReached,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TipEvent {
    Mark(ChainPoint),
    Apply(ChainPoint, RawBlock),
    Undo(ChainPoint, RawBlock),
}

#[trait_variant::make(Send)]
pub trait TipSubscription: Send + Sync + 'static {
    async fn next_tip(&mut self) -> TipEvent;
}

#[trait_variant::make(Send)]
pub trait Domain: Send + Sync + Clone + 'static {
    type Entity: Entity;
    type EntityDelta: EntityDelta<Entity = Self::Entity> + std::fmt::Debug;

    type Chain: ChainLogic<
        Delta = Self::EntityDelta,
        Entity = Self::Entity,
        WorkUnit<Self> = Self::WorkUnit,
    >;

    /// The concrete work unit type for this domain.
    /// This should be an enum containing all possible work unit variants.
    type WorkUnit: WorkUnit<Self>;

    type Wal: WalStore<Delta = Self::EntityDelta>;
    type State: StateStore;
    type Archive: ArchiveStore;
    type Mempool: MempoolStore;
    type Cache: CacheStore;
    type TipSubscription: TipSubscription;

    fn storage_config(&self) -> &config::StorageConfig;
    fn history_config(&self) -> &config::HistoryConfig;
    fn mempool_config(&self) -> &config::MempoolConfig;
    fn genesis(&self) -> Arc<Genesis>;

    /// The one limiter every query facade built from this domain runs its
    /// blocking work under.
    fn query_limiter(&self) -> &QueryLimiter;

    fn read_chain(&self) -> std::sync::RwLockReadGuard<'_, Self::Chain>;
    fn write_chain(&self) -> std::sync::RwLockWriteGuard<'_, Self::Chain>;

    fn wal(&self) -> &Self::Wal;
    fn state(&self) -> &Self::State;
    fn archive(&self) -> &Self::Archive;
    fn mempool(&self) -> &Self::Mempool;

    /// The disposable cache for derived reads.
    fn cache(&self) -> &Self::Cache;

    fn watch_tip(&self, from: Option<ChainPoint>) -> Result<Self::TipSubscription, DomainError>;
    fn notify_tip(&self, tip: TipEvent);

    const MAX_PRUNE_SLOTS_PER_HOUSEKEEPING: u64 = 10_000;
    const MAX_PRUNE_INDEX_ROWS_PER_HOUSEKEEPING: u64 = 100_000;

    /// One bounded round of pruning the archive and the WAL to their
    /// windows; whether both are done.
    fn housekeeping(&self) -> Result<bool, DomainError> {
        telemetry::storage::time_housekeeping(|| {
            let mut archive_pruned = true;

            if let Some(max_slots) = self.history_config().max_slots() {
                info!(max_slots, "pruning archive for excess history");

                archive_pruned = self.archive().prune_history(
                    max_slots,
                    Some(Self::MAX_PRUNE_SLOTS_PER_HOUSEKEEPING),
                    Some(Self::MAX_PRUNE_INDEX_ROWS_PER_HOUSEKEEPING),
                )?;
            }

            let max_slots = Self::Chain::mutable_slots(self);
            info!(max_slots, "pruning wal for excess history");

            let wal_pruned = self
                .wal()
                .prune_history(max_slots, Some(Self::MAX_PRUNE_SLOTS_PER_HOUSEKEEPING))?;

            Ok(archive_pruned && wal_pruned)
        })
    }

    /// Run bounded housekeeping rounds until no active or currently due work
    /// remains.
    ///
    /// `max_rounds` limits the number of rounds. `None` removes only that
    /// limit; each round keeps the normal per-call pruning limits.
    /// Completion does not force index cleanup that the backend has
    /// deferred. Returns the number of rounds executed.
    fn drain_housekeeping(&self, max_rounds: Option<u64>) -> Result<u64, DomainError> {
        let mut rounds = 0;

        loop {
            // Check the budget before running so `Some(0)` is a genuine no-op.
            if let Some(max) = max_rounds {
                if rounds >= max {
                    break;
                }
            }

            let done = self.housekeeping()?;
            rounds += 1;

            if done {
                break;
            }
        }

        Ok(rounds)
    }
}

#[trait_variant::make(Send)]
pub trait CancelToken: Send + Sync + 'static + Clone {
    async fn cancelled(&self);
}

#[trait_variant::make(Send)]
pub trait Driver<D: Domain, C: CancelToken>: Send + Sync + 'static {
    type Config: Clone;

    async fn run(config: Self::Config, domain: D, cancel: C) -> Result<(), ServeError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    pub fn slot_to_hash(slot: u64) -> BlockHash {
        let mut hasher = pallas::crypto::hash::Hasher::<256>::new();
        hasher.input(&(slot as i32).to_le_bytes());
        hasher.finalize()
    }

    #[test]
    fn chainpoint_partial_eq() {
        assert_eq!(ChainPoint::Origin, ChainPoint::Origin);

        assert_eq!(
            ChainPoint::Specific(20, slot_to_hash(20)),
            ChainPoint::Specific(20, slot_to_hash(20))
        );

        assert_ne!(
            ChainPoint::Origin,
            ChainPoint::Specific(20, slot_to_hash(20))
        );

        assert_ne!(
            ChainPoint::Specific(20, slot_to_hash(20)),
            ChainPoint::Specific(50, slot_to_hash(50)),
        );

        assert_ne!(
            ChainPoint::Specific(50, slot_to_hash(20)),
            ChainPoint::Specific(50, slot_to_hash(50)),
        );
    }

    #[test]
    fn utxo_values_round_trip_with_and_without_a_position() {
        for position in [
            None,
            Some(UtxoPosition::new(0, 0)),
            Some(UtxoPosition::new(u64::MAX, 7)),
        ] {
            let value = UtxoValue::new(EraCbor(6, vec![0x82, 0x00, 0x01]), position);
            let bytes = value.encode_cbor();

            assert_eq!(bytes[0], if position.is_some() { 0x84 } else { 0x82 });
            assert_eq!(UtxoValue::decode_cbor(&bytes).unwrap(), value);
        }
    }

    #[test]
    fn a_malformed_utxo_value_is_refused() {
        let value = UtxoValue::new(EraCbor(6, vec![0xa0]), Some(UtxoPosition::new(9, 1)));

        let mut trailing = value.encode_cbor();
        trailing.push(0x00);
        assert!(UtxoValue::decode_cbor(&trailing).is_err());

        // a position is both fields or neither
        let three = [0x83, 0x06, 0x41, 0xa0, 0x09];
        assert!(UtxoValue::decode_cbor(&three).is_err());

        // an index with no tag order
        let past_max = UtxoValue::new(EraCbor(6, vec![0xa0]), Some(UtxoPosition::new(9, u16::MAX)));
        assert!(UtxoValue::decode_cbor(&past_max.encode_cbor()).is_err());

        let at_max = UtxoValue::new(
            EraCbor(6, vec![0xa0]),
            UtxoPosition::checked(9, UtxoPosition::MAX_TX_INDEX),
        );
        assert_eq!(
            UtxoValue::decode_cbor(&at_max.encode_cbor()).unwrap(),
            at_max
        );
    }

    #[test]
    fn tag_order_puts_no_position_first_then_slot_then_index() {
        let order = |position: Option<(u64, u16)>| {
            UtxoPosition::tag_order(position.map(|(slot, tx)| UtxoPosition::new(slot, tx)))
        };

        let ordered = [
            order(None),
            order(Some((0, 0))),
            order(Some((0, 1))),
            order(Some((0, u16::MAX - 1))),
            order(Some((1, 0))),
            order(Some((256, 0))),
            order(Some((u64::MAX, 0))),
        ];

        for pair in ordered.windows(2) {
            assert!(pair[0] < pair[1], "{:?} !< {:?}", pair[0], pair[1]);
        }

        assert_eq!(order(None), [0; TAG_ORDER_LEN]);
    }

    #[test]
    fn chainpoint_partial_ord() {
        assert!(ChainPoint::Origin <= ChainPoint::Origin);
        assert!(ChainPoint::Origin >= ChainPoint::Origin);
        assert!(ChainPoint::Origin < ChainPoint::Specific(20, slot_to_hash(20)));
        assert!(
            ChainPoint::Specific(19, slot_to_hash(19)) < ChainPoint::Specific(20, slot_to_hash(20))
        );
        assert!(
            ChainPoint::Specific(20, slot_to_hash(20))
                .cmp(&ChainPoint::Specific(20, slot_to_hash(200)))
                != std::cmp::Ordering::Equal
        );
    }
}
