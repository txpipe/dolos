//! The canaries: one fully-populated value per namespace.
//!
//! A canary is a value in which **every field is present and distinctive** —
//! every `Option` is `Some`, every collection is non-empty, every nested type
//! is itself a canary. That is what makes the pinned encoding a *field table*
//! rather than a sample: a field that is renumbered, removed, widened or
//! silently re-encoded moves bytes that a partly-defaulted value would have
//! left as nulls.
//!
//! Writing these constructors is also the entity-encoding audit ADR-004's
//! Limitations section asks for: every field of every model type reachable
//! from a snapshot is named here, so a type that cannot be built
//! deterministically cannot be pinned and shows up as a failing determinism
//! assertion instead of as a golden.
//!
//! Values are built through the model's **public** API only. `EpochValue`'s
//! slots in particular are filled by driving `schedule`/`transition` the way
//! the ledger does, not by a test-only raw constructor — the encoding a
//! snapshot carries is the encoding the ledger writes.

use std::collections::BTreeMap;

use dolos_cardano::{
    model::{
        AccountAddressEpochs, AccountAddressItem, AccountAddressSet, AccountEpochLog,
        AccountHistoryState, AccountState, AuthHistory, CalidusRegistration, Committee,
        CommitteeAuthorization, Constitution, DRepDelegation, DRepEpochLog, DRepExpiry,
        DRepObservationState, DRepState, DatumState, EndStats, EpochState, EpochValue, EraBoundary,
        EraState, FirstMintChunk, FirstMintItem, FirstMintSet, FirstScriptChunk, FirstScriptItem,
        FirstScriptSet, GovDistr, GovRoots, GovState, MetadataLabelState, Nonces, PParamValue,
        PParamsSet, PendingMirState, PendingRewardState, PolicyFirstMintChunk, PolicyFirstMintItem,
        PoolDelegation, PoolEpochLog, PoolParams, PoolSnapshot, PoolState, ProposalAction,
        ProposalState, RollingStats, Stake, VoteEntry,
    },
    model::{
        AccountStats, AddressStats, AssetMintChunk, AssetMintSet, PaymentAddressEpochs,
        PaymentAddressItem, PaymentAddressSet, PaymentStats, Sum, UnitSums,
    },
    pallas::{
        codec::utils::Bytes,
        crypto::hash::Hash,
        ledger::primitives::{
            conway::{Anchor, DRep, GovActionId, RationalNumber, Vote},
            Epoch, ExUnitPrices, ExUnits, Nonce, NonceVariant, PoolMetadata, Relay,
            StakeCredential,
        },
    },
    pots::{EpochIncentives, Pots},
};
use dolos_core::{cbor, EraCbor, UtxoPosition, UtxoValue};

// Every byte differs from its neighbours, so a field that shifts by one
// position, or a hash that is truncated rather than carried whole, changes the
// pinned bytes instead of landing on a repeated value that hides the move.

pub fn bytes_of<const N: usize>(seed: u8) -> [u8; N] {
    let mut out = [0u8; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = seed.wrapping_add(i as u8);
    }
    out
}

pub fn hash28(seed: u8) -> Hash<28> {
    Hash::new(bytes_of::<28>(seed))
}

pub fn hash32(seed: u8) -> Hash<32> {
    Hash::new(bytes_of::<32>(seed))
}

fn rational(numerator: u64, denominator: u64) -> RationalNumber {
    RationalNumber {
        numerator,
        denominator,
    }
}

fn anchor(seed: u8) -> Anchor {
    Anchor {
        url: format!("https://canary.invalid/{seed}"),
        content_hash: hash32(seed),
    }
}

fn gov_action_id(seed: u8, index: u32) -> GovActionId {
    GovActionId {
        transaction_id: hash32(seed),
        action_index: index,
    }
}

/// An `EpochValue` with all six of its fields populated, filled the way the
/// ledger fills one: three `schedule`/`transition` rounds and a final
/// `schedule`, leaving `go`, `set`, `mark`, `live` and `next` distinct and the
/// position three epochs past `start`. A shallow value ends with `go` and
/// `set` empty, as the ledger leaves them.
///
/// Driving the public API rather than the `cfg(test)` raw constructor is the
/// point — a canary built by a back door would pin an arrangement the ledger
/// cannot actually produce.
fn filled_epoch_value<T: Clone + std::fmt::Debug, const DEEP: bool>(
    start: Epoch,
    slots: [T; 5],
) -> EpochValue<T, DEEP> {
    let [go, set, mark, live, next] = slots;

    let mut value = EpochValue::with_live(start, go);

    for (offset, scheduled) in [set, mark, live].into_iter().enumerate() {
        let epoch = start + offset as Epoch;
        value.schedule(epoch, Some(scheduled));
        value.transition(epoch + 1);
    }

    value.schedule(start + 3, Some(next));

    value
}

/// Every field populated, both lists at two entries: the arity the merge
/// exists to make expressible, and the one the four namespaces it replaces
/// could not carry.
pub fn account_epoch_log() -> AccountEpochLog {
    AccountEpochLog {
        active_stake: Some(9_876_543_210),
        pool_id: Some(hash28(0x11)),
        member_reward: Some(2_345_678_901),
        leader_rewards: vec![(hash28(0x21), 1_234_567_890), (hash28(0x22), 987_654_321)],
        deposit_refunds: vec![(hash28(0x41), 500_000_000), (hash28(0x42), 500_000_000)],
    }
}

/// A power past `u32`, so the golden pins the full-width integer encoding.
pub fn drep_epoch_log() -> DRepEpochLog {
    DRepEpochLog {
        voting_power: 12_345_678_901_234,
        registered: true,
    }
}

pub fn pool_epoch_log() -> PoolEpochLog {
    PoolEpochLog {
        blocks_minted: 42,
        total_stake: 123_456_789_000,
        delegators_count: 317,
        live_pledge: 30_000_000_000,
        total_rewards: 4_400_000_000,
        fixed_cost: 170_000_000,
        margin_cost: Some(rational(3, 100)),
    }
}

fn stake(seed: u64) -> Stake {
    Stake {
        utxo_sum: 1_000_000 + seed,
        rewards_sum: 2_000_000 + seed,
        withdrawals_sum: 3_000 + seed,
        utxo_sum_at_pointer_addresses: 40_000 + seed,
    }
}

pub fn account_state() -> AccountState {
    AccountState {
        registered_at: Some(11_111),
        stake: filled_epoch_value(300, [stake(1), stake(2), stake(3), stake(4), stake(5)]),
        pool: filled_epoch_value(
            300,
            [
                PoolDelegation::Pool(hash28(0x50)),
                PoolDelegation::NotDelegated,
                PoolDelegation::Pool(hash28(0x51)),
                PoolDelegation::Pool(hash28(0x52)),
                PoolDelegation::Pool(hash28(0x53)),
            ],
        ),
        drep: filled_epoch_value(
            300,
            [
                DRepDelegation::Delegated(DRep::Key(hash28(0x60))),
                DRepDelegation::NotDelegated,
                DRepDelegation::Delegated(DRep::Script(hash28(0x61))),
                DRepDelegation::Delegated(DRep::Abstain),
                DRepDelegation::Delegated(DRep::NoConfidence),
            ],
        ),
        vote_delegated_at: Some((22_222, 7)),
        deregistered_at: Some(33_333),
        credential: StakeCredential::AddrKeyhash(hash28(0x70)),
        retired_pool: Some(hash28(0x71)),
    }
}

pub fn first_mint_chunk() -> FirstMintChunk {
    FirstMintChunk {
        count: 258,
        subjects: vec![
            FirstMintItem {
                subject: [hash28(0xb0).as_slice(), b"first"].concat().into(),
            },
            FirstMintItem {
                subject: [hash28(0xb1).as_slice(), b"second"].concat().into(),
            },
        ],
    }
}

pub fn policy_first_mint_chunk() -> PolicyFirstMintChunk {
    PolicyFirstMintChunk {
        count: 257,
        names: vec![
            PolicyFirstMintItem {
                name: b"first".to_vec().into(),
            },
            PolicyFirstMintItem {
                name: b"second".to_vec().into(),
            },
        ],
    }
}

pub fn first_mint_set() -> FirstMintSet {
    FirstMintSet {
        policy: hash28(0xb2),
        name: b"staged".to_vec(),
        epoch: 611,
        slot: 163_000_123,
        tx_index: 17,
    }
}

/// Lovelace and one asset, the asset's received sum past u64 so the bignum
/// arm is pinned too.
pub fn address_stats() -> AddressStats {
    AddressStats {
        units: [
            (
                Bytes::from(vec![]),
                UnitSums {
                    received: Sum(1_234_567),
                    sent: Sum(0),
                },
            ),
            (
                Bytes::from([hash28(0xc0).as_slice(), b"TOKEN"].concat()),
                UnitSums {
                    received: Sum(u128::from(u64::MAX) + 7),
                    sent: Sum(42),
                },
            ),
        ]
        .into_iter()
        .collect(),
        tx_count: 17,
    }
}

pub fn payment_address_epochs() -> PaymentAddressEpochs {
    PaymentAddressEpochs {
        count: 260,
        tails: vec![
            PaymentAddressItem {
                tail: [[0x01].as_slice(), &[0xc2; 28]].concat().into(),
            },
            PaymentAddressItem {
                tail: vec![0x61].into(),
            },
        ],
        tx_count: Some(9),
    }
}

pub fn payment_address_set() -> PaymentAddressSet {
    PaymentAddressSet {
        payment: hash28(0xc1),
        epoch: 612,
        tail: [[0x01].as_slice(), &[0xc2; 28]].concat(),
    }
}

pub fn payment_stats() -> PaymentStats {
    PaymentStats { tx_count: 23 }
}

/// A flagged mint, a plain mint and a burn, so the flag and both signs of
/// the amount are pinned.
pub fn asset_mint_chunk() -> AssetMintChunk {
    AssetMintChunk {
        count: 259,
        mints: vec![
            AssetMintSet {
                tx_hash: hash32(0xd0),
                amount: 1_000_000,
                names_asset: true,
            },
            AssetMintSet {
                tx_hash: hash32(0xd3),
                amount: 1,
                names_asset: false,
            },
            AssetMintSet {
                tx_hash: hash32(0xd1),
                amount: -42,
                names_asset: false,
            },
        ],
    }
}

pub fn asset_mint_set() -> AssetMintSet {
    AssetMintSet {
        tx_hash: hash32(0xd2),
        amount: 7,
        names_asset: true,
    }
}

pub fn account_stats() -> AccountStats {
    AccountStats { tx_count: 5 }
}

pub fn account_address_set() -> AccountAddressSet {
    AccountAddressSet {
        account: StakeCredential::ScriptHash(hash28(0xb3)),
        address: [[0x11].as_slice(), &[0xb4; 28], &[0xb3; 28]].concat(),
        epoch: 612,
        slot: 163_400_321,
        tx_index: 19,
        output_index: 4,
    }
}

pub fn account_address_epochs() -> AccountAddressEpochs {
    AccountAddressEpochs {
        count: 261,
        addresses: vec![
            AccountAddressItem {
                address: [[0x01].as_slice(), &[0xb5; 28], &[0xb6; 28]]
                    .concat()
                    .into(),
            },
            AccountAddressItem {
                address: [[0x31].as_slice(), &[0xb7; 28], &[0xb6; 28]]
                    .concat()
                    .into(),
            },
        ],
    }
}

pub fn first_script_set() -> FirstScriptSet {
    FirstScriptSet {
        slot: 88_888_888,
        tx_index: 123,
        order: 5,
    }
}

pub fn first_script_chunk() -> FirstScriptChunk {
    FirstScriptChunk {
        count: 259,
        hashes: vec![
            FirstScriptItem { hash: hash28(0xa0) },
            FirstScriptItem { hash: hash28(0xa1) },
        ],
    }
}

pub fn datum_state() -> DatumState {
    DatumState {
        refcount: 23,
        bytes: bytes_of::<24>(0x90).to_vec(),
    }
}

pub fn drep_observation_state() -> DRepObservationState {
    DRepObservationState {
        first_seen: (44_444, 2, 1),
        anchor: Some(anchor(0xa2)),
    }
}

pub fn drep_state() -> DRepState {
    DRepState {
        registered_at: Some((55_555, 3)),
        last_active_slot: Some(66_666),
        unregistered_at: Some((77_777, 11)),
        expired: true,
        deposit: 500_000_000,
        identifier: DRep::Key(hash28(0xa0)),
        expiry: DRepExpiry {
            current: 412,
            updated_in: 409,
            prev: Some(400),
        },
    }
}

fn pots() -> Pots {
    Pots {
        reserves: 8_000_000_000_000,
        treasury: 1_500_000_000_000,
        utxos: 30_000_000_000_000,
        rewards: 400_000_000_000,
        fees: 900_000_000,
        pool_count: 3_100,
        account_count: 1_300_000,
        deposit_per_pool: 500_000_000,
        deposit_per_account: 2_000_000,
        nominal_deposits: 123_000_000,
        drep_deposits: 45_000_000,
        proposal_deposits: 67_000_000,
    }
}

fn epoch_incentives(seed: u64) -> EpochIncentives {
    EpochIncentives {
        total: 30_000_000_000 + seed,
        treasury_tax: 6_000_000_000 + seed,
        available_rewards: 24_000_000_000 + seed,
        used_fees: 800_000_000 + seed,
    }
}

fn rolling_stats(seed: u64) -> RollingStats {
    RollingStats {
        produced_utxos: 10_000_000 + seed,
        consumed_utxos: 9_000_000 + seed,
        gathered_fees: 800_000 + seed,
        new_accounts: 700 + seed,
        removed_accounts: 60 + seed,
        withdrawals: 50_000 + seed,
        blocks_minted: 21_600 + seed as u32,
        drep_deposits: 4_000 + seed,
        proposal_deposits: 300 + seed,
        drep_refunds: 20 + seed,
        treasury_donations: 11_000 + seed,
        non_overlay_blocks_minted: 21_000 + seed as u32,
        tx_count: 140_000 + seed,
        output: cbor::U128::new(340_282_366_920_938_463_463u128 + seed as u128),
        first_block_slot: 86_400_000 + seed,
        last_block_slot: 86_831_999 + seed,
        direct_deposits: 12_345 + seed,
    }
}

fn pparams_set(seed: u64) -> PParamsSet {
    let mut set = PParamsSet::default();

    set.set(PParamValue::MinFeeA(44 + seed));
    set.set(PParamValue::ProtocolVersion((10, 1)));
    set.set(PParamValue::ExecutionCosts(ExUnitPrices {
        mem_price: rational(577, 10_000),
        step_price: rational(721, 10_000_000),
    }));
    set.set(PParamValue::MaxTxExUnits(ExUnits {
        mem: 14_000_000,
        steps: 10_000_000_000,
    }));

    set
}

fn end_stats() -> EndStats {
    EndStats {
        pool_deposit_count: 12,
        pool_refund_count: 5,
        pool_invalid_refund_count: 1,
        epoch_incentives: epoch_incentives(7),
        effective_rewards: 23_000_000_000,
        unspendable_to_treasury: 900_000,
        unspendable_to_reserves: 800_000,
        treasury_mirs: 700_000,
        reserve_mirs: 600_000,
        treasury_withdrawals: 300_000,
        proposal_invalid_refunds: 100_000,
        proposal_refunds: 90_000,
    }
}

/// The sync cursors are the exception to every `Option` being `Some`: a
/// published row carries them null and false, and the boundary check refuses
/// a state that has any set.
pub fn epoch_state() -> EpochState {
    EpochState {
        number: 402,
        initial_pots: pots(),
        rolling: filled_epoch_value(
            399,
            [
                rolling_stats(1),
                rolling_stats(2),
                rolling_stats(3),
                rolling_stats(4),
                rolling_stats(5),
            ],
        ),
        pparams: filled_epoch_value(
            399,
            [
                pparams_set(1),
                pparams_set(2),
                pparams_set(3),
                pparams_set(4),
                pparams_set(5),
            ],
        ),
        largest_stable_slot: 88_888_888,
        previous_nonce_tail: Some(hash32(0xc0)),
        nonces: Some(Nonces {
            active: hash32(0xc1),
            evolving: hash32(0xc2),
            candidate: hash32(0xc3),
            tail: Some(hash32(0xc4)),
        }),
        end: Some(end_stats()),
        incentives: Some(epoch_incentives(9)),
        ewrap_progress: None,
        estart_progress: None,
        rupd_progress: None,
        active_stake: Some(21_000_000_000_000_000),
        estart_tally: None,
        ewrap_finalized: false,
    }
}

pub fn era_summary() -> EraState {
    EraState {
        start: EraBoundary {
            epoch: 208,
            slot: 4_492_800,
            timestamp: 1_596_059_091,
        },
        end: Some(EraBoundary {
            epoch: 236,
            slot: 16_588_800,
            timestamp: 1_608_155_091,
        }),
        epoch_length: 432_000,
        slot_length: 1,
        protocol: 4,
    }
}

pub fn gov_state() -> GovState {
    let cold_a = StakeCredential::AddrKeyhash(hash28(0xd0));
    let cold_b = StakeCredential::ScriptHash(hash28(0xd1));

    let auths: BTreeMap<StakeCredential, AuthHistory> = BTreeMap::from([
        (
            cold_a.clone(),
            vec![
                (
                    100_000u64,
                    CommitteeAuthorization::HotCredential(StakeCredential::AddrKeyhash(hash28(
                        0xd2,
                    ))),
                ),
                (
                    200_000u64,
                    CommitteeAuthorization::Resigned(Some(anchor(0xd3))),
                ),
            ],
        ),
        (
            cold_b.clone(),
            vec![(300_000u64, CommitteeAuthorization::Resigned(None))],
        ),
    ]);

    GovState {
        constitution: Some(Constitution {
            anchor: anchor(0xd4),
            guardrail_script: Some(hash28(0xd5)),
        }),
        committee: Some(Committee {
            members: BTreeMap::from([(cold_a, 430u64), (cold_b, 440u64)]),
            threshold: rational(2, 3),
        }),
        committee_auths: auths,
        prev_gov_action_ids: GovRoots {
            pparam_update: Some(gov_action_id(0xd6, 0)),
            hard_fork: Some(gov_action_id(0xd7, 1)),
            committee: Some(gov_action_id(0xd8, 2)),
            constitution: Some(gov_action_id(0xd9, 3)),
        },
        num_dormant_epochs: 6,
        active_since: Some(507),
        distr: Some(gov_distr(0xda, 4)),
        prev_distr: Some(gov_distr(0xdb, 8)),
        drep_snapshot: Some(dolos_cardano::DRepSnapshot {
            closing_epoch: 508,
            dreps: BTreeMap::from([(
                StakeCredential::AddrKeyhash(hash28(0xdc)),
                dolos_cardano::DRepSnapshotEntry {
                    expiry: Some(530),
                    unregistered_at: Some((55_444_333, 7)),
                },
            )]),
        }),
        dissolved_committee: Some(dolos_cardano::DissolvedCommittee {
            committee: Committee {
                members: BTreeMap::from([(StakeCredential::AddrKeyhash(hash28(0xdd)), 420u64)]),
                threshold: rational(1, 2),
            },
            auths: BTreeMap::from([(
                StakeCredential::AddrKeyhash(hash28(0xdd)),
                vec![(
                    50_000u64,
                    CommitteeAuthorization::HotCredential(StakeCredential::ScriptHash(hash28(
                        0xde,
                    ))),
                )],
            )]),
            action: gov_action_id(0xdf, 4),
            epoch: 505,
            seated_by: Some(gov_action_id(0xe0, 5)),
        }),
    }
}

/// A complete distribution, every shard merged, as a published row has it.
fn gov_distr(seed: u8, epoch_offset: Epoch) -> GovDistr {
    GovDistr {
        closing_epoch: 500 + epoch_offset,
        committed_shards: 8,
        total_shards: 8,
        drep_distr: BTreeMap::from([
            (DRep::Key(hash28(seed)), 111_000_000u64),
            (DRep::Script(hash28(seed.wrapping_add(1))), 222_000_000),
            (DRep::Abstain, 333_000_000),
            (DRep::NoConfidence, 444_000_000),
        ]),
        pool_distr: BTreeMap::from([
            (hash28(seed.wrapping_add(2)), 555_000_000u64),
            (hash28(seed.wrapping_add(3)), 666_000_000),
        ]),
        pool_total: 1_221_000_000,
    }
}

pub fn metadata_label_state() -> MetadataLabelState {
    MetadataLabelState {
        tx_count: 20_912_422,
    }
}

pub fn pending_mir_state() -> PendingMirState {
    PendingMirState {
        credential: StakeCredential::ScriptHash(hash28(0xe0)),
        from_reserves: 7_000_000,
        from_treasury: 8_000_000,
    }
}

pub fn account_history_state() -> AccountHistoryState {
    AccountHistoryState {
        lifetime_rewards: 4_981_449,
        deregistered_at: Some(171_234_567),
    }
}

pub fn pending_reward_state() -> PendingRewardState {
    PendingRewardState {
        credential: StakeCredential::AddrKeyhash(hash28(0xe1)),
        is_spendable: true,
        as_leader: vec![(hash28(0xe2), 900_000u64), (hash28(0xe3), 800_000)],
        as_delegator: vec![(hash28(0xe4), 700_000u64), (hash28(0xe5), 600_000)],
    }
}

fn pool_params(seed: u8) -> PoolParams {
    PoolParams {
        vrf_keyhash: hash32(seed),
        pledge: 100_000_000_000,
        cost: 170_000_000,
        margin: rational(3, 100),
        reward_account: bytes_of::<29>(seed.wrapping_add(1)).to_vec(),
        pool_owners: vec![hash28(seed.wrapping_add(2)), hash28(seed.wrapping_add(3))],
        // All three `Relay` shapes in one canary: the pinned bytes then carry
        // the whole variant table of a type this profile does not own.
        relays: vec![
            Relay::SingleHostAddr(
                Some(3001),
                Some(Bytes::from(bytes_of::<4>(0x01).to_vec())),
                Some(Bytes::from(bytes_of::<16>(0x02).to_vec())),
            ),
            Relay::SingleHostName(Some(3002), "relay.canary.invalid".to_string()),
            Relay::MultiHostName("_cardano._tcp.canary.invalid".to_string()),
        ],
        pool_metadata: Some(PoolMetadata {
            url: "https://canary.invalid/pool.json".to_string(),
            hash: Bytes::from(bytes_of::<32>(seed.wrapping_add(4)).to_vec()),
        }),
    }
}

fn pool_snapshot(seed: u8) -> PoolSnapshot {
    PoolSnapshot {
        is_retired: seed.is_multiple_of(2),
        blocks_minted: 128 + seed as u32,
        params: pool_params(seed),
        is_new: seed.is_multiple_of(3),
        stake: Some(2_000_000_000_000 + seed as u64),
        delegators: Some(400 + seed as u64),
        live_pledge: Some(60_000_000_000 + seed as u64),
    }
}

pub fn pool_state() -> PoolState {
    PoolState {
        operator: hash28(0xf0),
        snapshot: filled_epoch_value(
            401,
            [
                pool_snapshot(0x01),
                pool_snapshot(0x02),
                pool_snapshot(0x03),
                pool_snapshot(0x04),
                pool_snapshot(0x05),
            ],
        ),
        retiring_epoch: Some(777),
        deposit: 500_000_000,
        calidus: Some(CalidusRegistration {
            pub_key: Some([0xf1; 32]),
            nonce: 151,
            tx_hash: hash32(0xf2),
            slot: 66_666_666,
        }),
    }
}

fn vote_entry(seed: u8) -> VoteEntry {
    VoteEntry {
        newest: (600_000u64 + seed as u64, Vote::Abstain),
        standing: Some((400_000u64 + seed as u64, Vote::Yes)),
        newest_order: 10 + seed as usize,
        standing_order: 20 + seed as usize,
    }
}

pub fn proposal_state() -> ProposalState {
    ProposalState {
        slot: 99_999_999,
        tx: hash32(0x12),
        idx: 3,
        action: ProposalAction::UpdateCommittee {
            to_remove: vec![
                StakeCredential::AddrKeyhash(hash28(0x13)),
                StakeCredential::ScriptHash(hash28(0x14)),
            ],
            to_add: vec![
                (StakeCredential::AddrKeyhash(hash28(0x15)), 520u64),
                (StakeCredential::ScriptHash(hash28(0x16)), 530u64),
            ],
            threshold: rational(2, 3),
        },
        max_epoch: Some(515),
        ratified_epoch: Some(512),
        canceled_epoch: Some(513),
        deposit: Some(100_000_000_000),
        reward_account: Some(StakeCredential::AddrKeyhash(hash28(0x17))),
        proposed_in: 508,
        parent: Some(gov_action_id(0x18, 4)),
        purpose: Some(dolos_cardano::model::GovPurpose::Committee),
        anchor: Some(anchor(0x19)),
        cc_votes: BTreeMap::from([
            (StakeCredential::AddrKeyhash(hash28(0x1a)), vote_entry(1)),
            (StakeCredential::ScriptHash(hash28(0x1b)), vote_entry(2)),
        ]),
        drep_votes: BTreeMap::from([
            (StakeCredential::AddrKeyhash(hash28(0x1c)), vote_entry(3)),
            (StakeCredential::ScriptHash(hash28(0x1d)), vote_entry(4)),
        ]),
        spo_votes: BTreeMap::from([(hash28(0x1e), vote_entry(5)), (hash28(0x1f), vote_entry(6))]),
    }
}

/// The one namespace whose value the profile *builds* rather than carries: the
/// `[era, body, slot, tx_index]` wrapper of `crate::layers::state`. The
/// position takes multi-byte uints, so a narrowed field moves the pinned bytes.
pub fn utxo_value() -> UtxoValue {
    UtxoValue::new(
        EraCbor(6, bytes_of::<48>(0x33).to_vec()),
        Some(UtxoPosition::new(134_217_728, 300)),
    )
}

// The values the enum tables pin; nothing else builds them.

pub fn every_pparam_value() -> Vec<(&'static str, PParamValue)> {
    vec![
        ("SystemStart", PParamValue::SystemStart(1_506_203_091)),
        ("EpochLength", PParamValue::EpochLength(432_000)),
        ("SlotLength", PParamValue::SlotLength(1)),
        ("MinFeeA", PParamValue::MinFeeA(44)),
        ("MinFeeB", PParamValue::MinFeeB(155_381)),
        ("MaxBlockBodySize", PParamValue::MaxBlockBodySize(90_112)),
        (
            "MaxTransactionSize",
            PParamValue::MaxTransactionSize(16_384),
        ),
        ("MaxBlockHeaderSize", PParamValue::MaxBlockHeaderSize(1_100)),
        ("KeyDeposit", PParamValue::KeyDeposit(2_000_000)),
        ("PoolDeposit", PParamValue::PoolDeposit(500_000_000)),
        (
            "DesiredNumberOfStakePools",
            PParamValue::DesiredNumberOfStakePools(500),
        ),
        ("ProtocolVersion", PParamValue::ProtocolVersion((10, 1))),
        ("MinUtxoValue", PParamValue::MinUtxoValue(1_000_000)),
        ("MinPoolCost", PParamValue::MinPoolCost(170_000_000)),
        (
            "ExpansionRate",
            PParamValue::ExpansionRate(rational(3, 1_000)),
        ),
        (
            "TreasuryGrowthRate",
            PParamValue::TreasuryGrowthRate(rational(2, 10)),
        ),
        ("MaximumEpoch", PParamValue::MaximumEpoch(18)),
        (
            "PoolPledgeInfluence",
            PParamValue::PoolPledgeInfluence(rational(3, 10)),
        ),
        (
            "DecentralizationConstant",
            PParamValue::DecentralizationConstant(rational(0, 1)),
        ),
        (
            "ExtraEntropy",
            PParamValue::ExtraEntropy(Nonce {
                variant: NonceVariant::Nonce,
                hash: Some(hash32(0x44)),
            }),
        ),
        ("AdaPerUtxoByte", PParamValue::AdaPerUtxoByte(4_310)),
        (
            "ExecutionCosts",
            PParamValue::ExecutionCosts(ExUnitPrices {
                mem_price: rational(577, 10_000),
                step_price: rational(721, 10_000_000),
            }),
        ),
        (
            "MaxTxExUnits",
            PParamValue::MaxTxExUnits(ExUnits {
                mem: 14_000_000,
                steps: 10_000_000_000,
            }),
        ),
        (
            "MaxBlockExUnits",
            PParamValue::MaxBlockExUnits(ExUnits {
                mem: 62_000_000,
                steps: 20_000_000_000,
            }),
        ),
        ("MaxValueSize", PParamValue::MaxValueSize(5_000)),
        (
            "CollateralPercentage",
            PParamValue::CollateralPercentage(150),
        ),
        ("MaxCollateralInputs", PParamValue::MaxCollateralInputs(3)),
        (
            "PoolVotingThresholds",
            PParamValue::PoolVotingThresholds(
                dolos_cardano::pallas::ledger::primitives::conway::PoolVotingThresholds {
                    motion_no_confidence: rational(51, 100),
                    committee_normal: rational(52, 100),
                    committee_no_confidence: rational(53, 100),
                    hard_fork_initiation: rational(54, 100),
                    security_voting_threshold: rational(55, 100),
                },
            ),
        ),
        (
            "DrepVotingThresholds",
            PParamValue::DrepVotingThresholds(
                dolos_cardano::pallas::ledger::primitives::conway::DRepVotingThresholds {
                    motion_no_confidence: rational(61, 100),
                    committee_normal: rational(62, 100),
                    committee_no_confidence: rational(63, 100),
                    update_constitution: rational(64, 100),
                    hard_fork_initiation: rational(65, 100),
                    pp_network_group: rational(66, 100),
                    pp_economic_group: rational(67, 100),
                    pp_technical_group: rational(68, 100),
                    pp_governance_group: rational(69, 100),
                    treasury_withdrawal: rational(70, 100),
                },
            ),
        ),
        ("MinCommitteeSize", PParamValue::MinCommitteeSize(7)),
        ("CommitteeTermLimit", PParamValue::CommitteeTermLimit(146)),
        (
            "GovernanceActionValidityPeriod",
            PParamValue::GovernanceActionValidityPeriod(6),
        ),
        (
            "GovernanceActionDeposit",
            PParamValue::GovernanceActionDeposit(100_000_000_000),
        ),
        ("DrepDeposit", PParamValue::DrepDeposit(500_000_000)),
        (
            "DrepInactivityPeriod",
            PParamValue::DrepInactivityPeriod(20),
        ),
        (
            "MinFeeRefScriptCostPerByte",
            PParamValue::MinFeeRefScriptCostPerByte(rational(15, 1)),
        ),
        (
            "CostModelsPlutusV1",
            PParamValue::CostModelsPlutusV1(vec![100_788, -1, 420]),
        ),
        (
            "CostModelsPlutusV2",
            PParamValue::CostModelsPlutusV2(vec![100_789, -2, 421]),
        ),
        (
            "CostModelsPlutusV3",
            PParamValue::CostModelsPlutusV3(vec![100_790, -3, 422]),
        ),
        (
            "CostModelsUnknown",
            PParamValue::CostModelsUnknown(BTreeMap::from([
                (4u64, vec![1i64, 2, 3]),
                (5u64, vec![4i64, 5, 6]),
            ])),
        ),
        (
            "CostModelsPlutusV4",
            PParamValue::CostModelsPlutusV4(vec![100_791, -4, 423]),
        ),
        (
            "MaxRefScriptSizePerBlock",
            PParamValue::MaxRefScriptSizePerBlock(1_048_576),
        ),
        (
            "MaxRefScriptSizePerTx",
            PParamValue::MaxRefScriptSizePerTx(204_800),
        ),
        (
            "RefScriptCostStride",
            PParamValue::RefScriptCostStride(25_600),
        ),
        (
            "RefScriptCostMultiplier",
            PParamValue::RefScriptCostMultiplier(rational(6, 5)),
        ),
        (
            "MaxPledgeLeverage",
            PParamValue::MaxPledgeLeverage(Some(rational(5, 2))),
        ),
        ("MinPoolMargin", PParamValue::MinPoolMargin(rational(1, 20))),
        (
            "LeiosAnnouncementPeriodLength",
            PParamValue::LeiosAnnouncementPeriodLength(1_000),
        ),
        (
            "LeiosVotePeriodLength",
            PParamValue::LeiosVotePeriodLength(4_000),
        ),
        (
            "LeiosDiffusionPeriodLength",
            PParamValue::LeiosDiffusionPeriodLength(7_000),
        ),
        ("LeiosCommitteeSize", PParamValue::LeiosCommitteeSize(600)),
        (
            "LeiosQuorumStakeThreshold",
            PParamValue::LeiosQuorumStakeThreshold(rational(3, 4)),
        ),
        (
            "MaxEndorserBlockReferencesSize",
            PParamValue::MaxEndorserBlockReferencesSize(40_000),
        ),
        (
            "MaxEndorserBlockTxsSize",
            PParamValue::MaxEndorserBlockTxsSize(260_000),
        ),
        (
            "MaxEndorserBlockExUnits",
            PParamValue::MaxEndorserBlockExUnits(ExUnits {
                mem: 720_000_000,
                steps: 200_000_000_000,
            }),
        ),
        (
            "MaxRefScriptSizePerEndorserBlock",
            PParamValue::MaxRefScriptSizePerEndorserBlock(4_000_000),
        ),
        (
            "PerasMinCandidateBlockAge",
            PParamValue::PerasMinCandidateBlockAge(90),
        ),
        (
            "PerasHealingFactor",
            PParamValue::PerasHealingFactor(rational(1, 2)),
        ),
        ("PerasCertBoost", PParamValue::PerasCertBoost(15)),
        (
            "PerasTargetCommitteeSize",
            PParamValue::PerasTargetCommitteeSize(800),
        ),
        (
            "PerasBootstrapRound",
            PParamValue::PerasBootstrapRound(Some(42)),
        ),
        (
            "PerasQuorumThresholdSafetyMargin",
            PParamValue::PerasQuorumThresholdSafetyMargin(rational(1, 20)),
        ),
        (
            "RefInputsCostPerMultiAssetByte",
            PParamValue::RefInputsCostPerMultiAssetByte(12),
        ),
        (
            "RefInputsCostPerDatumByte",
            PParamValue::RefInputsCostPerDatumByte(13),
        ),
    ]
}

pub fn every_proposal_action() -> Vec<(&'static str, ProposalAction)> {
    vec![
        ("ParamChange", ProposalAction::ParamChange(pparams_set(1))),
        ("HardFork", ProposalAction::HardFork((10, 2))),
        (
            "TreasuryWithdrawal",
            ProposalAction::TreasuryWithdrawal(vec![
                (StakeCredential::AddrKeyhash(hash28(0x22)), 1_000_000u64),
                (StakeCredential::ScriptHash(hash28(0x23)), 2_000_000),
            ]),
        ),
        ("NoConfidence", ProposalAction::NoConfidence),
        (
            "UpdateCommittee",
            ProposalAction::UpdateCommittee {
                to_remove: vec![StakeCredential::AddrKeyhash(hash28(0x24))],
                to_add: vec![(StakeCredential::ScriptHash(hash28(0x25)), 540u64)],
                threshold: rational(2, 3),
            },
        ),
        (
            "NewConstitution",
            ProposalAction::NewConstitution {
                anchor: anchor(0x26),
                guardrail_script: Some(hash28(0x27)),
            },
        ),
        ("Info", ProposalAction::Info),
    ]
}

pub fn every_gov_purpose() -> Vec<(&'static str, dolos_cardano::model::GovPurpose)> {
    use dolos_cardano::model::GovPurpose::*;

    vec![
        ("PParamUpdate", PParamUpdate),
        ("HardFork", HardFork),
        ("Committee", Committee),
        ("Constitution", Constitution),
    ]
}

pub fn every_pool_delegation() -> Vec<(&'static str, PoolDelegation)> {
    vec![
        ("Pool", PoolDelegation::Pool(hash28(0x28))),
        ("NotDelegated", PoolDelegation::NotDelegated),
    ]
}

pub fn every_drep_delegation() -> Vec<(&'static str, DRepDelegation)> {
    vec![
        (
            "Delegated",
            DRepDelegation::Delegated(DRep::Key(hash28(0x29))),
        ),
        ("NotDelegated", DRepDelegation::NotDelegated),
    ]
}

pub fn every_committee_authorization() -> Vec<(&'static str, CommitteeAuthorization)> {
    vec![
        (
            "HotCredential",
            CommitteeAuthorization::HotCredential(StakeCredential::AddrKeyhash(hash28(0x2a))),
        ),
        (
            "Resigned",
            CommitteeAuthorization::Resigned(Some(anchor(0x2b))),
        ),
    ]
}

pub fn every_drep() -> Vec<(&'static str, DRep)> {
    vec![
        ("Key", DRep::Key(hash28(0x2c))),
        ("Script", DRep::Script(hash28(0x2d))),
        ("Abstain", DRep::Abstain),
        ("NoConfidence", DRep::NoConfidence),
    ]
}

pub fn every_stake_credential() -> Vec<(&'static str, StakeCredential)> {
    vec![
        ("AddrKeyhash", StakeCredential::AddrKeyhash(hash28(0x2e))),
        ("ScriptHash", StakeCredential::ScriptHash(hash28(0x2f))),
    ]
}

pub fn every_vote() -> Vec<(&'static str, Vote)> {
    vec![
        ("No", Vote::No),
        ("Yes", Vote::Yes),
        ("Abstain", Vote::Abstain),
    ]
}

pub fn every_relay() -> Vec<(&'static str, Relay)> {
    vec![
        (
            "SingleHostAddr",
            Relay::SingleHostAddr(
                Some(3001),
                Some(Bytes::from(bytes_of::<4>(0x01).to_vec())),
                Some(Bytes::from(bytes_of::<16>(0x02).to_vec())),
            ),
        ),
        (
            "SingleHostName",
            Relay::SingleHostName(Some(3002), "relay.canary.invalid".to_string()),
        ),
        (
            "MultiHostName",
            Relay::MultiHostName("_cardano._tcp.canary.invalid".to_string()),
        ),
    ]
}

pub fn every_nonce_variant() -> Vec<(&'static str, Nonce)> {
    vec![
        (
            "NeutralNonce",
            Nonce {
                variant: NonceVariant::NeutralNonce,
                hash: None,
            },
        ),
        (
            "Nonce",
            Nonce {
                variant: NonceVariant::Nonce,
                hash: Some(hash32(0x39)),
            },
        ),
    ]
}
