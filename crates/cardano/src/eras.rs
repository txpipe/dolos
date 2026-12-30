use dolos_core::{BlockSlot, ChainError, Domain, Genesis, StateStore};
use pallas::ledger::primitives::Epoch;

use crate::{model::EraState, networks::KnownNetwork, EraBoundary, EraKey};

pub type EpochSlot = u32;

impl EraState {
    /// Resolve epoch and sub-epoch slot from a slot number and a chain summary.
    pub fn slot_epoch(&self, slot: u64) -> (Epoch, EpochSlot) {
        if slot < self.start.slot {
            panic!("can't compute epoch for slot {slot} since it's prior to this era")
        }

        let era_slot = slot - self.start.slot;
        let era_epoch = era_slot / self.epoch_length;
        let epoch = self.start.epoch + era_epoch;
        let epoch_slot = era_slot - era_epoch * self.epoch_length;

        (epoch as Epoch, epoch_slot as EpochSlot)
    }

    pub fn slot_time(&self, slot: u64) -> Timestamp {
        let time = self.start.timestamp + (slot - self.start.slot) * self.slot_length;

        time as Timestamp
    }

    pub fn epoch_start(&self, epoch: u64) -> BlockSlot {
        self.start.slot + (epoch - self.start.epoch) * self.epoch_length
    }

    /// The end the node's era history gives this era while it is open: the
    /// first epoch boundary at or after `safe_zone` slots past the slot that
    /// follows the ledger `tip`, or past the era's start when the tip is
    /// still behind it. No hard fork can close the era before then, so a
    /// client may convert any slot or time before it.
    ///
    /// The end is exclusive, as in `summarize` of ouroboros-consensus
    /// (`Ouroboros.Consensus.HardFork.History.Summary`), which the node
    /// answers `GetInterpreter` with and Blockfrost's `/network/eras` agrees
    /// with.
    pub fn horizon(&self, tip: BlockSlot, safe_zone: u64) -> EraBoundary {
        let from = tip.saturating_add(1).max(self.start.slot);
        let reach = from + safe_zone - self.start.slot;
        let epochs = reach.div_ceil(self.epoch_length);
        let slot = self.start.slot + epochs * self.epoch_length;

        EraBoundary {
            epoch: self.start.epoch + epochs,
            slot,
            timestamp: self.slot_time(slot),
        }
    }

    pub fn define_end(&mut self, at_epoch: u64) {
        let epoch_delta = at_epoch - self.start.epoch;

        let slot_delta = epoch_delta * self.epoch_length;
        let end_slot = self.start.slot + slot_delta;
        let second_delta = slot_delta * self.slot_length;
        let end_timestamp = self.start.timestamp + second_delta;

        let boundary = EraBoundary {
            epoch: at_epoch,
            slot: end_slot,
            timestamp: end_timestamp,
        };

        self.end = Some(boundary.clone());
    }
}

pub type Timestamp = u64;

/// Milliseconds per second.
///
/// [`ChainSummary`] stores time in seconds; Plutus `POSIXTime` is in
/// milliseconds. Used when crossing that boundary.
const MS_PER_SECOND: u64 = 1000;

#[derive(Debug, Default, Clone)]
pub struct ChainSummary {
    past: Vec<EraState>,
    protocols: Vec<u16>,
    edge: Option<EraState>,
}

impl ChainSummary {
    pub fn slot_epoch(&self, slot: u64) -> (Epoch, EpochSlot) {
        let era = self.era_for_slot(slot);
        era.slot_epoch(slot)
    }

    pub fn epoch_start(&self, epoch: u64) -> BlockSlot {
        let era = self.era_for_epoch(epoch);
        era.epoch_start(epoch)
    }

    /// Resolve wall-clock time from a slot number and a chain summary.
    pub fn slot_time(&self, slot: u64) -> Timestamp {
        let era = self.era_for_slot(slot);
        era.slot_time(slot)
    }

    /// Build a Plutus [`SlotConfig`] from the edge era.
    ///
    /// [`ChainSummary`] keeps `slot_length` and `timestamp` in **seconds**
    /// (the Ouroboros era-summary convention), but a Plutus `ScriptContext`
    /// expects `POSIXTime` in **milliseconds**. Pallas' `SlotConfig` does no
    /// scaling of its own (`zero_time + (slot - zero_slot) * slot_length`), so
    /// both fields must already be in milliseconds. Convert here, at the seam
    /// between dolos' seconds-world and pallas' ms-world, so no call site has
    /// to remember the unit mismatch.
    pub fn to_pallas_slot_config(
        &self,
    ) -> pallas::ledger::validate::phase2::script_context::SlotConfig {
        let edge = self.edge();

        pallas::ledger::validate::phase2::script_context::SlotConfig {
            slot_length: edge.slot_length * MS_PER_SECOND,
            zero_slot: edge.start.slot,
            zero_time: edge.start.timestamp * MS_PER_SECOND,
        }
    }

    pub fn append_era(&mut self, protocol: u16, era: EraState) {
        if let Some(edge) = self.edge.take() {
            self.past.push(edge);
        }

        self.protocols.push(protocol);
        self.edge = Some(era);
    }

    /// Whether the summary holds no era, as one loaded from a state with no
    /// era rows does. [`Self::edge`] panics on it.
    pub fn is_empty(&self) -> bool {
        self.edge.is_none()
    }

    pub fn first(&self) -> &EraState {
        if let Some(era) = self.past.first() {
            era
        } else {
            self.edge()
        }
    }

    /// Return the edge era
    ///
    /// The edge era represent the last era in chronological order that we know
    /// about. This generally represents the current era except when the
    /// chain has already received a hardfork update that is going to be applied
    /// in the next epoch.
    pub fn edge(&self) -> &EraState {
        // safe to unwrap since it's a business invariant
        self.edge.as_ref().unwrap()
    }

    /// Return the era for a given epoch
    ///
    /// This method will scan the different eras looking for one that includes
    /// the given epoch.
    pub fn era_for_epoch(&self, epoch: u64) -> &EraState {
        self.protocol_and_era_for_epoch(epoch).1
    }

    /// Return the protocol and era for a given epoch
    ///
    /// This method will scan the different eras looking for one that includes
    /// the given epoch.
    pub fn protocol_and_era_for_epoch(&self, epoch: u64) -> (&u16, &EraState) {
        if epoch >= self.edge().start.epoch {
            return (self.protocols.last().unwrap(), self.edge());
        }

        self.protocols
            .iter()
            .zip(self.past.iter())
            .find(|(_, e)| epoch >= e.start.epoch && e.end.as_ref().unwrap().epoch > epoch)
            .unwrap()
    }

    /// Return the era for a given slot
    ///
    /// This method will scan the different eras looking for one that includes
    /// the given slot.
    pub fn era_for_slot(&self, slot: u64) -> &EraState {
        if slot >= self.edge().start.slot {
            return self.edge();
        }

        self.past
            .iter()
            .find(|e| slot >= e.start.slot && e.end.as_ref().unwrap().slot > slot)
            .unwrap()
    }

    #[allow(unused)]
    pub(crate) fn apply_hacks<F>(&mut self, epoch: u64, change: F)
    where
        F: Fn(&mut EraState),
    {
        if epoch >= self.edge().start.epoch {
            change(self.edge.as_mut().unwrap());
        }

        let era = self
            .past
            .iter_mut()
            .find(|e| epoch >= e.start.epoch && e.end.as_ref().unwrap().epoch > epoch);

        if let Some(era) = era {
            change(era);
        }
    }

    pub fn iter_all(&self) -> impl Iterator<Item = &EraState> {
        self.past.iter().chain(std::iter::once(self.edge()))
    }

    pub fn iter_past(&self) -> impl Iterator<Item = &EraState> {
        self.past.iter()
    }

    pub fn iter_past_with_protocol(&self) -> impl Iterator<Item = (&u16, &EraState)> {
        self.protocols.iter().zip(self.past.iter())
    }

    pub fn first_shelley_epoch(&self) -> u64 {
        for (protocol, era) in self.iter_past_with_protocol() {
            if *protocol == 2 {
                return era.start.epoch;
            }
        }
        if let Some(last) = self.protocols.last() {
            if *last == 2 {
                return self.edge().start.epoch;
            }
        }
        0
    }

    /// Epoch at which the chain entered Conway — the first era with
    /// protocol >= 9 (a hard fork can jump over 9, mirroring
    /// `EraTransition::entering_conway`). `None` when no known era has
    /// reached Conway.
    pub fn first_conway_epoch(&self) -> Option<u64> {
        self.first_epoch_with_protocol(9)
    }

    /// Epoch at which the chain entered Mary — the first era with
    /// protocol >= 4, which is where native assets appear. Nothing before
    /// it can mint, so listings of assets can start their scan here. `None`
    /// when no known era has reached Mary.
    pub fn first_mary_epoch(&self) -> Option<u64> {
        self.first_epoch_with_protocol(4)
    }

    /// Start epoch of the first era whose protocol is at least `protocol`.
    /// A hard fork can jump over a version, so this is a threshold rather
    /// than an equality check.
    fn first_epoch_with_protocol(&self, protocol: u16) -> Option<u64> {
        self.first_era_with_protocol(protocol)
            .map(|era| era.start.epoch)
    }

    /// Start slot of the first era whose protocol is at least `protocol`.
    /// A hard fork can jump over a version, so this is a threshold rather
    /// than an equality check.
    pub fn first_slot_with_protocol(&self, protocol: u16) -> Option<BlockSlot> {
        self.first_era_with_protocol(protocol)
            .map(|era| era.start.slot)
    }

    fn first_era_with_protocol(&self, protocol: u16) -> Option<&EraState> {
        for (era_protocol, era) in self.iter_past_with_protocol() {
            if *era_protocol >= protocol {
                return Some(era);
            }
        }
        match self.protocols.last() {
            Some(last) if *last >= protocol => Some(self.edge()),
            _ => None,
        }
    }
}

pub fn load_era_summary<D: Domain>(state: &D::State) -> Result<ChainSummary, ChainError> {
    let eras = state.iter_entities_typed::<EraState>(None)?;

    let mut chain = ChainSummary::default();

    for result in eras {
        let (protocol, era) = result?;
        chain.append_era(protocol.into(), era);
    }

    Ok(chain)
}

pub fn load_chain_summary_from_state(state: &impl StateStore) -> Result<ChainSummary, ChainError> {
    let eras = state.iter_entities_typed::<EraState>(None)?;

    let mut chain = ChainSummary::default();

    for result in eras {
        let (protocol, era) = result?;
        chain.append_era(protocol.into(), era);
    }

    Ok(chain)
}

/// The safe zone of an era opened by `protocol`: 2k in Byron, and the
/// stability window 3k/f from Shelley on, as the node's era parameters set it.
pub fn era_safe_zone(protocol: u16, genesis: &Genesis) -> u64 {
    if protocol < 2 {
        genesis.byron.protocol_consts.k as u64 * 2
    } else {
        crate::mutable_slots(genesis)
    }
}

/// The protocol versions that open an era. A bump inside an era keeps its row.
const ERA_OPENING_PROTOCOLS: [u16; 7] = [2, 3, 4, 5, 7, 9, 12];

/// The eras of a public network from Byron to the edge, one row per era.
///
/// Stores don't hold Byron's bounds, and preview opens in Alonzo, so those
/// rows come from the network's known history. Each row ends where the next
/// one starts. The last row is open when it comes from `recorded`, and keeps
/// its known bound when `recorded` holds nothing past the padding.
///
/// The magic alone picks the history, so a caller that can see a custom chain
/// checks the genesis first, as [`load_era_table`] does. `None` on any other
/// magic, or when the genesis lacks a field the history needs.
pub fn era_table(recorded: &[(u16, EraState)], genesis: &Genesis) -> Option<Vec<EraState>> {
    let system_start = genesis.shelley.system_start.as_ref()?;
    let system_start = chrono::DateTime::parse_from_rfc3339(system_start)
        .ok()?
        .timestamp() as u64;

    let padded = |protocol, epoch_length: u64, slot_length: u64, end_epoch: u64| {
        let end_slot = end_epoch * epoch_length;

        EraState {
            start: EraBoundary {
                epoch: 0,
                slot: 0,
                timestamp: system_start,
            },
            end: Some(EraBoundary {
                epoch: end_epoch,
                slot: end_slot,
                timestamp: system_start + end_slot * slot_length,
            }),
            epoch_length,
            slot_length,
            protocol,
        }
    };

    let mut table = match genesis.shelley.network_magic? {
        764824073 => vec![padded(0, 21600, 20, 208)],
        1 => vec![padded(0, 21600, 20, 4)],
        2 => {
            let epoch_length = u64::from(genesis.shelley.epoch_length?);
            let slot_length = u64::from(genesis.shelley.slot_length?);

            let mut table = vec![padded(0, 4320, 20, 0)];
            for protocol in [2, 3, 4, 5] {
                table.push(padded(protocol, epoch_length, slot_length, 0));
            }
            table
        }
        _ => return None,
    };

    let opening = recorded
        .iter()
        .filter(|(protocol, _)| ERA_OPENING_PROTOCOLS.contains(protocol));

    for (protocol, era) in opening {
        if let Some(previous) = table.last_mut() {
            previous.end = Some(era.start.clone());
        }

        table.push(EraState {
            end: None,
            protocol: *protocol,
            ..era.clone()
        });
    }

    Some(table)
}

/// The era table to serve to clients: [`era_table`] on a public network, and
/// the rows state holds anywhere else, including a custom chain on a public
/// magic with another Shelley file, or one whose store started at another
/// protocol than those files give. The start is read from the store, not the
/// config. The last row is always open, since the tip doesn't bound what a
/// client may ask to convert. Empty on an empty store.
pub fn load_era_table(
    state: &impl StateStore,
    genesis: &Genesis,
) -> Result<Vec<EraState>, ChainError> {
    let mut recorded = Vec::new();

    for result in state.iter_entities_typed::<EraState>(None)? {
        let (protocol, era) = result?;
        recorded.push((u16::from(protocol), era));
    }

    if recorded.is_empty() {
        return Ok(Vec::new());
    }

    // The first row is the one genesis wrote, keyed by the protocol the store
    // really started at, whatever the config says today.
    let files_start = genesis.derived_starting_major().unwrap_or(0);
    let starts_as_its_files_say = recorded
        .first()
        .is_some_and(|(protocol, _)| u64::from(*protocol) == files_start);

    let is_public = starts_as_its_files_say
        && genesis
            .shelley
            .network_magic
            .and_then(|magic| KnownNetwork::by_magic(magic.into()))
            .is_some_and(|network| network.is_genesis_of(genesis));

    let padded = is_public.then(|| era_table(&recorded, genesis)).flatten();

    let mut table = padded.unwrap_or_else(|| {
        recorded
            .into_iter()
            .map(|(protocol, era)| EraState { protocol, ..era })
            .collect()
    });

    if let Some(last) = table.last_mut() {
        last.end = None;
    }

    Ok(table)
}

/// The row of `table` a chain at protocol `active_protocol` is in. A row stands
/// for its opening protocol, so it covers the bumps up to the next row's.
pub fn active_era_index(table: &[EraState], active_protocol: u16) -> Option<usize> {
    table
        .iter()
        .rposition(|era| era.protocol <= active_protocol)
}

/// The slots that start `start_epoch` and `end_epoch`, and, when both are
/// given, the half-open slot range between them that bounds a log scan.
pub fn log_epoch_range_to_key_range(
    summary: &ChainSummary,
    start_epoch: Option<u64>,
    end_epoch: Option<u64>,
) -> (Option<u64>, Option<u64>, Option<std::ops::Range<BlockSlot>>) {
    let start_slot = start_epoch.map(|epoch| summary.epoch_start(epoch));
    let end_slot = end_epoch.map(|epoch| summary.epoch_start(epoch));
    let range = start_slot.zip(end_slot).map(|(start, end)| start..end);

    (start_slot, end_slot, range)
}

pub fn load_active_era<D: Domain>(state: &D::State) -> Result<(EraKey, EraState), ChainError> {
    let eras = state.iter_entities_typed::<EraState>(None)?;

    match eras.last() {
        Some(x) => match x {
            Ok((protocol, summary)) => Ok((protocol, summary)),
            Err(_) => Err(ChainError::EraNotFound),
        },
        None => Err(ChainError::EraNotFound),
    }
}

/// The wall-clock time of `slot`, in UNIX seconds.
pub fn slot_timestamp<D: Domain>(domain: &D, slot: BlockSlot) -> Option<u64> {
    let eras = load_era_summary::<D>(domain.state()).ok()?;

    Some(eras.slot_time(slot))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_config_is_in_milliseconds() {
        // Mainnet Shelley edge era: time in seconds, slot length of 1 second.
        let mut summary = ChainSummary::default();
        summary.append_era(
            2,
            EraState {
                start: EraBoundary {
                    epoch: 208,
                    slot: 4_492_800,
                    timestamp: 1_596_059_091,
                },
                end: None,
                epoch_length: 432_000,
                slot_length: 1,
                protocol: 2,
            },
        );

        let sc = summary.to_pallas_slot_config();

        // POSIXTime must be milliseconds; this matches pallas' mainnet default.
        assert_eq!(sc.slot_length, 1_000);
        assert_eq!(sc.zero_slot, 4_492_800);
        assert_eq!(sc.zero_time, 1_596_059_091_000);
    }

    fn era(protocol: u16, start_epoch: u64) -> EraState {
        EraState {
            start: EraBoundary {
                epoch: start_epoch,
                slot: start_epoch * 100,
                timestamp: 0,
            },
            end: None,
            epoch_length: 100,
            slot_length: 1,
            protocol,
        }
    }

    /// Mainnet's Conway era: 432000-slot epochs, 1 s slots.
    fn conway() -> EraState {
        EraState {
            start: EraBoundary {
                epoch: 507,
                slot: 133_660_800,
                timestamp: 1_506_203_091 + 219_024_000,
            },
            end: None,
            epoch_length: 432_000,
            slot_length: 1,
            protocol: 9,
        }
    }

    /// Mainnet's stability window, 3k/f.
    const SAFE_ZONE: u64 = 129_600;

    fn horizon_epoch(slot_in_epoch_671: u64) -> u64 {
        let era = conway();
        era.horizon(era.epoch_start(671) + slot_in_epoch_671, SAFE_ZONE)
            .epoch
    }

    #[test]
    fn the_horizon_is_the_next_boundary_while_the_safe_zone_fits_in_the_epoch() {
        assert_eq!(horizon_epoch(0), 672);
        assert_eq!(horizon_epoch(200_000), 672);
        // the slot after the tip plus the safe zone lands on the boundary itself
        assert_eq!(horizon_epoch(432_000 - SAFE_ZONE - 1), 672);
    }

    #[test]
    fn the_horizon_skips_a_boundary_inside_the_safe_zone() {
        assert_eq!(horizon_epoch(432_000 - SAFE_ZONE), 673);
        assert_eq!(horizon_epoch(431_999), 673);
    }

    #[test]
    fn the_horizon_carries_the_boundary_slot_and_time() {
        // hosted Blockfrost, mainnet, 2026-12-04T14:38:08Z: tip 204828773
        let end = conway().horizon(204_828_773, SAFE_ZONE);

        assert_eq!(end.epoch, 673);
        assert_eq!(end.slot, 205_372_800);
        assert_eq!(end.timestamp, 1_506_203_091 + 290_736_000);
    }

    #[test]
    fn a_tip_behind_the_era_counts_the_safe_zone_from_its_start() {
        // the era row exists before the tip enters it, or a rollback took the
        // tip back across the boundary
        let era = conway();
        let end = era.horizon(era.start.slot - 10, SAFE_ZONE);

        assert_eq!((end.epoch, end.slot), (508, 133_660_800 + 432_000));
    }

    #[test]
    fn a_safe_zone_longer_than_an_epoch_reaches_past_several() {
        let era = EraState {
            epoch_length: 100,
            ..conway()
        };

        // 1 + 250 slots past the start of the era
        assert_eq!(era.horizon(era.start.slot, 250).epoch, 510);
    }

    #[test]
    fn first_conway_epoch_finds_conway_entry() {
        // empty summary
        assert_eq!(ChainSummary::default().first_conway_epoch(), None);

        // no era reached Conway
        let mut summary = ChainSummary::default();
        summary.append_era(2, era(2, 0));
        summary.append_era(8, era(8, 300));
        assert_eq!(summary.first_conway_epoch(), None);

        // Conway at the edge
        summary.append_era(9, era(9, 507));
        assert_eq!(summary.first_conway_epoch(), Some(507));

        // Conway in the past with a later intra-Conway edge
        summary.append_era(10, era(10, 600));
        assert_eq!(summary.first_conway_epoch(), Some(507));

        // a fork that jumps over protocol 9 still enters Conway
        let mut jumped = ChainSummary::default();
        jumped.append_era(8, era(8, 300));
        jumped.append_era(10, era(10, 480));
        assert_eq!(jumped.first_conway_epoch(), Some(480));
    }

    #[test]
    fn first_mary_epoch_finds_first_multi_asset_era() {
        // empty summary
        assert_eq!(ChainSummary::default().first_mary_epoch(), None);

        // Byron, Shelley and Allegra have no native assets
        let mut summary = ChainSummary::default();
        summary.append_era(1, era(1, 0));
        summary.append_era(2, era(2, 208));
        summary.append_era(3, era(3, 236));
        assert_eq!(summary.first_mary_epoch(), None);

        // Mary at the edge
        summary.append_era(4, era(4, 251));
        assert_eq!(summary.first_mary_epoch(), Some(251));

        // later eras keep the original Mary entry
        summary.append_era(6, era(6, 290));
        summary.append_era(9, era(9, 507));
        assert_eq!(summary.first_mary_epoch(), Some(251));

        // a chain that starts past Mary (testnets) has assets from epoch 0
        let mut recent = ChainSummary::default();
        recent.append_era(6, era(6, 0));
        recent.append_era(9, era(9, 100));
        assert_eq!(recent.first_mary_epoch(), Some(0));
    }

    #[test]
    fn first_slot_with_protocol_finds_era_entry_slot() {
        // empty summary
        assert_eq!(ChainSummary::default().first_slot_with_protocol(12), None);

        // eras below threshold
        let mut summary = ChainSummary::default();
        summary.append_era(2, era(2, 0));
        summary.append_era(9, era(9, 300));
        summary.append_era(11, era(11, 400));
        assert_eq!(summary.first_slot_with_protocol(12), None);

        // matching era at the edge
        summary.append_era(12, era(12, 500));
        assert_eq!(summary.first_slot_with_protocol(12), Some(500 * 100));

        // matching era in the past with a later era
        summary.append_era(13, era(13, 600));
        assert_eq!(summary.first_slot_with_protocol(12), Some(500 * 100));

        // hard fork that jumps over protocol 12
        let mut jumped = ChainSummary::default();
        jumped.append_era(11, era(11, 400));
        jumped.append_era(13, era(13, 480));
        assert_eq!(jumped.first_slot_with_protocol(12), Some(480 * 100));
    }
}
