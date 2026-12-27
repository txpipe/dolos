use std::borrow::Cow;

use dolos_core::{BlockSlot, TxOrder};
use pallas::codec::{minicbor, utils::Nullable};
use pallas::crypto::hash::{Hash, Hasher};
use pallas::ledger::addresses::{
    Address, Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart, StakeAddress,
    StakePayload,
};
use pallas::ledger::primitives::alonzo::MoveInstantaneousReward;
use pallas::ledger::primitives::conway::{
    CostModels, DRep, DRepVotingThresholds, PoolVotingThresholds, ScriptRef, Voter,
};
use pallas::ledger::primitives::dijkstra;
use pallas::ledger::primitives::{Epoch, ExUnitPrices, ExUnits, Nonce, NonceVariant};
use pallas::ledger::primitives::{PoolMetadata, RationalNumber, Relay, StakeCredential};
use pallas::ledger::traverse::{
    ComputeHash, MultiEraBlock, MultiEraCert, MultiEraCertKind, MultiEraGovActionKind,
    MultiEraInput, MultiEraRedeemer, MultiEraRedeemerTag, MultiEraTx, OriginalHash,
};
use serde::{Deserialize, Serialize};

use crate::eras::ChainSummary;
use crate::{hacks, Lovelace};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MultiEraPoolRegistration {
    pub operator: Hash<28>,
    pub vrf_keyhash: Hash<32>,
    pub pledge: u64,
    pub cost: u64,
    pub margin: RationalNumber,
    pub reward_account: Vec<u8>,
    pub pool_owners: Vec<Hash<28>>,
    pub relays: Vec<Relay>,
    pub pool_metadata: Option<PoolMetadata>,
}

/// Extract pool registration parameters across eras.
///
/// Dijkstra pool registrations may carry a `bls_key`, which is not stored in
/// Dolos's pool state and is omitted here.
pub fn cert_as_pool_registration(cert: &MultiEraCert) -> Option<MultiEraPoolRegistration> {
    match cert.kind()? {
        MultiEraCertKind::PoolRegistration(reg) => Some(MultiEraPoolRegistration {
            operator: *reg.operator,
            vrf_keyhash: *reg.vrf_keyhash,
            pledge: reg.pledge,
            cost: reg.cost,
            margin: reg.margin.clone(),
            reward_account: reg.reward_account.to_vec(),
            pool_owners: reg.pool_owners.to_vec(),
            relays: reg.relays.to_vec(),
            pool_metadata: reg.pool_metadata.cloned(),
        }),
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MultiEraPoolRetirement {
    pub operator: Hash<28>,
    pub epoch: Epoch,
}

pub fn cert_as_pool_retirement(cert: &MultiEraCert) -> Option<MultiEraPoolRetirement> {
    match cert.kind()? {
        MultiEraCertKind::PoolRetirement(operator, epoch) => Some(MultiEraPoolRetirement {
            operator: *operator,
            epoch,
        }),
        _ => None,
    }
}

pub struct MultiEraVoteDelegation {
    pub delegator: StakeCredential,
    pub drep: DRep,
}

pub fn cert_as_vote_delegation(cert: &MultiEraCert) -> Option<MultiEraVoteDelegation> {
    match cert.kind()? {
        MultiEraCertKind::VoteDeleg(delegator, drep)
        | MultiEraCertKind::VoteRegDeleg(delegator, drep, _)
        | MultiEraCertKind::StakeVoteRegDeleg(delegator, _, drep, _)
        | MultiEraCertKind::StakeVoteDeleg(delegator, _, drep) => Some(MultiEraVoteDelegation {
            delegator: delegator.clone(),
            drep: drep.clone(),
        }),
        _ => None,
    }
}

pub struct MultiEraDRepRegistration {
    pub cred: StakeCredential,
    pub deposit: Lovelace,
}

pub fn cert_as_drep_registration(cert: &MultiEraCert) -> Option<MultiEraDRepRegistration> {
    match cert.kind()? {
        MultiEraCertKind::RegDRep(cred, deposit, _) => Some(MultiEraDRepRegistration {
            cred: cred.clone(),
            deposit,
        }),
        _ => None,
    }
}

pub type MultiEraDRepUnRegistration = MultiEraDRepRegistration;

pub fn cert_as_drep_unregistration(cert: &MultiEraCert) -> Option<MultiEraDRepUnRegistration> {
    match cert.kind()? {
        MultiEraCertKind::UnRegDRep(cred, deposit) => Some(MultiEraDRepRegistration {
            cred: cred.clone(),
            deposit,
        }),
        _ => None,
    }
}

/// Returns the credential of a DRep update certificate.
pub fn cert_as_drep_update(cert: &MultiEraCert) -> Option<StakeCredential> {
    match cert.kind()? {
        MultiEraCertKind::UpdateDRep(cred, _) => Some(cred.clone()),
        _ => None,
    }
}

pub struct MultiEraCommitteeAuth {
    pub cold: StakeCredential,
    pub hot: StakeCredential,
}

pub fn cert_as_committee_auth(cert: &MultiEraCert) -> Option<MultiEraCommitteeAuth> {
    match cert.kind()? {
        MultiEraCertKind::AuthCommitteeHot(cold, hot) => Some(MultiEraCommitteeAuth {
            cold: cold.clone(),
            hot: hot.clone(),
        }),
        _ => None,
    }
}

pub struct MultiEraCommitteeResign {
    pub cold: StakeCredential,
    pub anchor: Option<pallas::ledger::primitives::conway::Anchor>,
}

pub fn cert_as_committee_resign(cert: &MultiEraCert) -> Option<MultiEraCommitteeResign> {
    match cert.kind()? {
        MultiEraCertKind::ResignCommitteeCold(cold, anchor) => Some(MultiEraCommitteeResign {
            cold: cold.clone(),
            anchor: anchor.cloned(),
        }),
        _ => None,
    }
}

#[derive(Debug)]
pub struct MultiEraStakeDelegation {
    pub delegator: StakeCredential,
    pub pool: Hash<28>,
}

pub fn cert_as_stake_delegation(cert: &MultiEraCert) -> Option<MultiEraStakeDelegation> {
    match cert.kind()? {
        MultiEraCertKind::StakeDelegation(delegator, pool)
        | MultiEraCertKind::StakeRegDeleg(delegator, pool, _)
        | MultiEraCertKind::StakeVoteRegDeleg(delegator, pool, _, _)
        | MultiEraCertKind::StakeVoteDeleg(delegator, pool, _) => Some(MultiEraStakeDelegation {
            delegator: delegator.clone(),
            pool: *pool,
        }),
        _ => None,
    }
}

pub fn cert_as_stake_registration(cert: &MultiEraCert) -> Option<StakeCredential> {
    match cert.kind()? {
        MultiEraCertKind::StakeRegistration(cred)
        | MultiEraCertKind::Reg(cred, _)
        | MultiEraCertKind::StakeRegDeleg(cred, _, _)
        | MultiEraCertKind::VoteRegDeleg(cred, _, _)
        | MultiEraCertKind::StakeVoteRegDeleg(cred, _, _, _) => Some(cred.clone()),
        _ => None,
    }
}

pub fn cert_as_stake_deregistration(cert: &MultiEraCert) -> Option<StakeCredential> {
    match cert.kind()? {
        MultiEraCertKind::StakeDeregistration(cred) | MultiEraCertKind::UnReg(cred, _) => {
            Some(cred.clone())
        }
        _ => None,
    }
}

pub fn cert_as_mir_certificate(cert: &MultiEraCert) -> Option<MoveInstantaneousReward> {
    match cert.kind()? {
        MultiEraCertKind::MoveInstantaneousRewards(mir) => Some(mir.clone()),
        _ => None,
    }
}

pub fn stake_credential_to_address(network: Network, credential: &StakeCredential) -> StakeAddress {
    match credential {
        StakeCredential::ScriptHash(x) => StakeAddress::new(network, StakePayload::Script(*x)),
        StakeCredential::AddrKeyhash(x) => StakeAddress::new(network, StakePayload::Stake(*x)),
    }
}

pub fn stake_address_to_cred(address: &StakeAddress) -> StakeCredential {
    match address.payload() {
        StakePayload::Stake(x) => StakeCredential::AddrKeyhash(*x),
        StakePayload::Script(x) => StakeCredential::ScriptHash(*x),
    }
}

pub fn shelley_address_to_stake_cred(
    address: &ShelleyAddress,
) -> Option<(StakeCredential, IsPointer)> {
    match address.delegation() {
        ShelleyDelegationPart::Key(x) => Some((StakeCredential::AddrKeyhash(*x), false)),
        ShelleyDelegationPart::Script(x) => Some((StakeCredential::ScriptHash(*x), false)),
        ShelleyDelegationPart::Pointer(x) => hacks::pointers::pointer_to_cred(x).map(|x| (x, true)),
        ShelleyDelegationPart::Null => None,
    }
}

pub fn shelley_address_to_stake_address(address: &ShelleyAddress) -> Option<StakeAddress> {
    match address.delegation() {
        ShelleyDelegationPart::Key(x) => Some(StakeAddress::new(
            address.network(),
            StakePayload::Stake(*x),
        )),
        ShelleyDelegationPart::Script(x) => Some(StakeAddress::new(
            address.network(),
            StakePayload::Script(*x),
        )),
        _ => None,
    }
}

/// The account an address belongs to in the period logs: a base address's
/// key or script stake part, or a stake address. Pointer and Byron addresses
/// belong to none.
pub fn address_account(address: &Address) -> Option<StakeCredential> {
    match address {
        Address::Shelley(shelley) => {
            shelley_address_to_stake_address(shelley).map(|stake| stake_address_to_cred(&stake))
        }
        Address::Stake(stake) => Some(stake_address_to_cred(stake)),
        Address::Byron(_) => None,
    }
}

pub type IsPointer = bool;

pub fn address_as_stake_cred(address: &Address) -> Option<(StakeCredential, IsPointer)> {
    match &address {
        Address::Shelley(x) => shelley_address_to_stake_cred(x),
        Address::Stake(x) => Some((stake_address_to_cred(x), false)),
        _ => None,
    }
}

/// The script credential that witnesses a certificate, if any.
///
/// A certificate can name a script credential. The script must then validate
/// the certificate. A cert-purpose redeemer points at that script. Pool
/// certificates carry only key hashes.
pub fn cert_script_hash(cert: &MultiEraCert) -> Option<Hash<28>> {
    let credential = match cert.kind()? {
        MultiEraCertKind::StakeRegistration(cred)
        | MultiEraCertKind::StakeDeregistration(cred)
        | MultiEraCertKind::StakeDelegation(cred, _)
        | MultiEraCertKind::Reg(cred, _)
        | MultiEraCertKind::UnReg(cred, _)
        | MultiEraCertKind::VoteDeleg(cred, _)
        | MultiEraCertKind::StakeVoteDeleg(cred, _, _)
        | MultiEraCertKind::StakeRegDeleg(cred, _, _)
        | MultiEraCertKind::VoteRegDeleg(cred, _, _)
        | MultiEraCertKind::StakeVoteRegDeleg(cred, _, _, _)
        | MultiEraCertKind::AuthCommitteeHot(cred, _)
        | MultiEraCertKind::ResignCommitteeCold(cred, _)
        | MultiEraCertKind::RegDRep(cred, _, _)
        | MultiEraCertKind::UnRegDRep(cred, _)
        | MultiEraCertKind::UpdateDRep(cred, _) => Some(cred),
        MultiEraCertKind::PoolRegistration(_)
        | MultiEraCertKind::PoolRetirement(_, _)
        | MultiEraCertKind::GenesisKeyDelegation(_, _, _)
        | MultiEraCertKind::MoveInstantaneousRewards(_) => None,
        _ => None,
    }?;

    match credential {
        StakeCredential::ScriptHash(hash) => Some(*hash),
        StakeCredential::AddrKeyhash(_) => None,
    }
}

/// The script that votes at the given redeemer index, if the voter is a
/// script.
///
/// The ledger indexes voters by its `Map Voter` order: committee before
/// dreps before pools, script credentials before key credentials inside
/// each group. Pallas declares the `Voter` variants in that order, so the
/// decoded `BTreeMap` already iterates like the ledger. Do not sort by the
/// cbor encoding: its tag order puts key credentials first.
fn vote_script_hash(tx: &MultiEraTx<'_>, index: usize) -> Option<Hash<28>> {
    let procedures = tx.voting_procedures()?;

    match procedures.keys().nth(index)? {
        Voter::ConstitutionalCommitteeScript(hash) | Voter::DRepScript(hash) => Some(*hash),
        _ => None,
    }
}

/// The guardrails script of the proposal at the given redeemer index, if the
/// proposed action names one.
fn propose_script_hash(tx: &MultiEraTx<'_>, index: usize) -> Option<Hash<28>> {
    let proposals = tx.gov_proposals();
    let proposal = proposals.get(index)?;

    match proposal.gov_action().kind() {
        MultiEraGovActionKind::ParameterChange(_, _, policy) => policy.copied(),
        MultiEraGovActionKind::TreasuryWithdrawals(_, policy) => policy.copied(),
        _ => None,
    }
}

/// The script guard at the given redeemer index, if the transaction's Dijkstra
/// guards list a script credential at that position.
///
/// The ledger stores guards as an `OSet` in body order and indexes guarding
/// redeemers into that sequence, returning nothing for key credentials.
fn guarding_script_hash(tx: &MultiEraTx<'_>, index: usize) -> Option<Hash<28>> {
    match tx.required_signers().as_dijkstra()? {
        dijkstra::Guards::Credentials(creds) => match creds.get(index)? {
            StakeCredential::ScriptHash(hash) => Some(*hash),
            StakeCredential::AddrKeyhash(_) => None,
        },
        dijkstra::Guards::AddrKeyhashes(_) => None,
    }
}

/// The hash of the script that a redeemer points at.
///
/// The redeemer's tag and index select an entity in the tx. A spend redeemer
/// indexes the sorted input set. Its script hash is the payment credential of
/// the consumed output's address. That output lives in another tx, so the
/// injected `resolve_input_address` supplies its address. All other purposes
/// resolve inside the tx itself.
pub fn redeemer_script_hash<E, F>(
    tx: &MultiEraTx<'_>,
    redeemer: &MultiEraRedeemer<'_>,
    resolve_input_address: &mut F,
) -> Result<Option<Hash<28>>, E>
where
    F: FnMut(&MultiEraInput<'_>) -> Result<Option<Address>, E>,
{
    let index = redeemer.index() as usize;

    match redeemer.multi_era_tag() {
        MultiEraRedeemerTag::Spend => {
            let inputs = tx.inputs_sorted_set();
            let Some(input) = inputs.get(index) else {
                return Ok(None);
            };

            let Some(address) = resolve_input_address(input)? else {
                return Ok(None);
            };

            match address {
                Address::Shelley(x) => match x.payment() {
                    ShelleyPaymentPart::Script(hash) => Ok(Some(*hash)),
                    _ => Ok(None),
                },
                _ => Ok(None),
            }
        }
        MultiEraRedeemerTag::Mint => {
            let mints = tx.mints_sorted_set();
            Ok(mints.get(index).map(|x| x.policy()).cloned())
        }
        MultiEraRedeemerTag::Cert => Ok(tx.certs().get(index).and_then(cert_script_hash)),
        MultiEraRedeemerTag::Reward => {
            let withdrawals = tx.withdrawals_sorted_set();
            let Some((account, _)) = withdrawals.get(index) else {
                return Ok(None);
            };

            match Address::from_bytes(account) {
                Ok(Address::Stake(stake)) => match stake.payload() {
                    StakePayload::Script(hash) => Ok(Some(*hash)),
                    StakePayload::Stake(_) => Ok(None),
                },
                _ => Ok(None),
            }
        }
        MultiEraRedeemerTag::Vote => Ok(vote_script_hash(tx, index)),
        MultiEraRedeemerTag::Propose => Ok(propose_script_hash(tx, index)),
        MultiEraRedeemerTag::Guarding => Ok(guarding_script_hash(tx, index)),
        // Future redeemer tags from a newer Pallas release are gated at block entry.
        _ => Ok(None),
    }
}

pub fn epoch_boundary(
    chain_summary: &ChainSummary,
    prev_slot: BlockSlot,
    next_slot: BlockSlot,
) -> Option<(Epoch, BlockSlot, Epoch)> {
    let (prev_epoch, _) = chain_summary.slot_epoch(prev_slot);
    let (next_epoch, _) = chain_summary.slot_epoch(next_slot);

    if prev_epoch != next_epoch {
        let boundary = chain_summary.epoch_start(next_epoch);
        Some((prev_epoch, boundary, next_epoch))
    } else {
        None
    }
}

pub fn rupd_boundary(
    stability_window: u64,
    chain_summary: &ChainSummary,
    prev_slot: BlockSlot,
    next_slot: BlockSlot,
) -> Option<BlockSlot> {
    let (prev_epoch, _) = chain_summary.slot_epoch(prev_slot);

    let epoch_start = chain_summary.epoch_start(prev_epoch);

    let boundary = epoch_start + stability_window;

    if prev_slot <= boundary && boundary < next_slot {
        Some(boundary)
    } else {
        None
    }
}

pub fn default_rational_number() -> RationalNumber {
    RationalNumber {
        numerator: 0,
        denominator: 1,
    }
}

pub fn default_pool_voting_thresholds() -> PoolVotingThresholds {
    PoolVotingThresholds {
        motion_no_confidence: default_rational_number(),
        committee_normal: default_rational_number(),
        committee_no_confidence: default_rational_number(),
        hard_fork_initiation: default_rational_number(),
        security_voting_threshold: default_rational_number(),
    }
}

pub fn default_drep_voting_thresholds() -> DRepVotingThresholds {
    DRepVotingThresholds {
        motion_no_confidence: default_rational_number(),
        committee_normal: default_rational_number(),
        committee_no_confidence: default_rational_number(),
        hard_fork_initiation: default_rational_number(),
        pp_network_group: default_rational_number(),
        pp_economic_group: default_rational_number(),
        pp_technical_group: default_rational_number(),
        treasury_withdrawal: default_rational_number(),
        update_constitution: default_rational_number(),
        pp_governance_group: default_rational_number(),
    }
}

pub fn default_nonce() -> Nonce {
    Nonce {
        variant: NonceVariant::NeutralNonce,
        hash: None,
    }
}

pub fn default_ex_units() -> ExUnits {
    ExUnits { mem: 0, steps: 0 }
}

pub fn default_ex_unit_prices() -> ExUnitPrices {
    ExUnitPrices {
        mem_price: default_rational_number(),
        step_price: default_rational_number(),
    }
}

pub fn default_cost_models() -> CostModels {
    CostModels {
        plutus_v1: None,
        plutus_v2: None,
        plutus_v3: None,
        unknown: Default::default(),
    }
}

/// Compute the on-chain script hash of a reference script.
///
/// Each language hashes its own tagged serialization, so the match must stay
/// per-variant instead of hashing the raw bytes once.
pub fn script_ref_hash(script_ref: &ScriptRef) -> Hash<28> {
    match script_ref {
        ScriptRef::NativeScript(x) => x.original_hash(),
        ScriptRef::PlutusV1Script(x) => x.compute_hash(),
        ScriptRef::PlutusV2Script(x) => x.compute_hash(),
        ScriptRef::PlutusV3Script(x) => x.compute_hash(),
    }
}

/// The auxiliary data of `tx` as written, if it carries any.
fn aux_data_cbor<'a>(tx: &'a MultiEraTx<'_>) -> Option<&'a [u8]> {
    match tx {
        MultiEraTx::Byron(_) => None,
        MultiEraTx::AlonzoCompatible(x, _) => match &x.auxiliary_data {
            Nullable::Some(x) => Some(x.raw_cbor()),
            _ => None,
        },
        MultiEraTx::Babbage(x) => match &x.auxiliary_data {
            Nullable::Some(x) => Some(x.raw_cbor()),
            _ => None,
        },
        MultiEraTx::Conway(x) => match &x.auxiliary_data {
            Nullable::Some(x) => Some(x.raw_cbor()),
            _ => None,
        },
        MultiEraTx::Dijkstra(x) => match &x.auxiliary_data {
            Nullable::Some(x) => Some(x.raw_cbor()),
            _ => None,
        },
        MultiEraTx::DijkstraSub(x, _) => match &x.auxiliary_data {
            Nullable::Some(x) => Some(x.raw_cbor()),
            _ => None,
        },
        // Unreachable for blocks accepted by `decode_supported_block`.
        _ => None,
    }
}

/// Each item of the CBOR array `decoder` stands at, as written in `raw`.
fn array_items<'a>(
    decoder: &mut minicbor::Decoder<'a>,
    raw: &'a [u8],
) -> Result<Vec<&'a [u8]>, minicbor::decode::Error> {
    let len = decoder.array()?;
    let mut items = Vec::new();

    let mut next = |decoder: &mut minicbor::Decoder<'a>| {
        let start = decoder.position();
        decoder.skip()?;
        items.push(&raw[start..decoder.position()]);
        Ok::<_, minicbor::decode::Error>(())
    };

    match len {
        Some(len) => {
            for _ in 0..len {
                next(decoder)?;
            }
        }
        None => {
            while decoder.datatype()? != minicbor::data::Type::Break {
                next(decoder)?;
            }

            decoder.set_position(decoder.position() + 1);
        }
    }

    Ok(items)
}

/// The native scripts of a raw auxiliary data, each as written: none in the
/// Shelley map, the second item of the Allegra array, and key 1 of the
/// tagged Alonzo map.
fn native_scripts_as_written(raw: &[u8]) -> Result<Vec<&[u8]>, minicbor::decode::Error> {
    use minicbor::data::Type;

    let mut decoder = minicbor::Decoder::new(raw);

    match decoder.datatype()? {
        Type::Array | Type::ArrayIndef => {
            decoder.array()?;
            decoder.skip()?;
            array_items(&mut decoder, raw)
        }
        Type::Tag => {
            decoder.tag()?;
            let len = decoder.map()?;
            let mut read = 0;

            loop {
                match len {
                    Some(len) if read == len => return Ok(vec![]),
                    None if decoder.datatype()? == Type::Break => return Ok(vec![]),
                    _ => read += 1,
                }

                if decoder.u64()? == 1 {
                    return array_items(&mut decoder, raw);
                }

                decoder.skip()?;
            }
        }
        _ => Ok(vec![]),
    }
}

/// The native scripts `tx` carries in its auxiliary data, each as written.
///
/// A native script hashes over its bytes as written, and pallas decodes the
/// auxiliary ones without keeping theirs, so they are read off the auxiliary
/// data's own bytes. Those are what pallas decoded, so reading them does not
/// fail; were it to, the re-encoded scripts stand in.
pub fn aux_native_scripts<'a>(tx: &'a MultiEraTx<'_>) -> Vec<Cow<'a, [u8]>> {
    let written = aux_data_cbor(tx).map(native_scripts_as_written);

    match written {
        None => vec![],
        Some(Ok(scripts)) => scripts.into_iter().map(Cow::Borrowed).collect(),
        #[allow(
            deprecated,
            reason = "Pallas 1.5 deprecates aux_native_scripts; moving to multi_era_aux_native_scripts is a separate change"
        )]
        Some(Err(_)) => tx
            .aux_native_scripts()
            .iter()
            .map(|x| Cow::Owned(minicbor::to_vec(x).expect("encoding a native script cannot fail")))
            .collect(),
    }
}

/// The hash of a native script given as written.
pub fn native_script_hash(cbor: &[u8]) -> Hash<28> {
    Hasher::<224>::hash_tagged(cbor, 0)
}

pub const DREP_KEY_PREFIX: u8 = 0b00100010;
pub const DREP_SCRIPT_PREFIX: u8 = 0b00100011;

/// Check that the first byte of the drep id finishes with the 0011 bytes.
pub fn drep_id_is_script(drep_id: &[u8]) -> bool {
    let first = drep_id.first().unwrap();
    first & 0b00001111 == 0b00000011
}

/// Returns the CIP-129 id bytes of a DRep credential: the key or script header
/// byte, then the 28-byte hash. These are the bytes of the DRep's
/// [`crate::DRepKey`].
pub fn drep_id_bytes(cred: &StakeCredential) -> Vec<u8> {
    match cred {
        StakeCredential::AddrKeyhash(hash) => [&[DREP_KEY_PREFIX][..], hash.as_slice()].concat(),
        StakeCredential::ScriptHash(hash) => [&[DREP_SCRIPT_PREFIX][..], hash.as_slice()].concat(),
    }
}

pub const CC_COLD_KEY_PREFIX: u8 = 0b00010010;
pub const CC_COLD_SCRIPT_PREFIX: u8 = 0b00010011;

pub fn committee_cold_id_bytes(cred: &StakeCredential) -> Vec<u8> {
    match cred {
        StakeCredential::AddrKeyhash(hash) => [&[CC_COLD_KEY_PREFIX][..], hash.as_slice()].concat(),
        StakeCredential::ScriptHash(hash) => {
            [&[CC_COLD_SCRIPT_PREFIX][..], hash.as_slice()].concat()
        }
    }
}

pub const CC_HOT_KEY_PREFIX: u8 = 0b00000010;
pub const CC_HOT_SCRIPT_PREFIX: u8 = 0b00000011;

/// Returns the bytes that identify a governance voter.
///
/// DReps get their CIP-129 DRep id bytes, as [`drep_id_bytes`] builds them.
/// Committee members get their CIP-129 committee-hot id bytes: the hot-role
/// key or script header, then the hot credential hash. Pools get their 28-byte
/// pool hash. The three shapes never collide: the DRep and committee headers
/// differ, and a pool hash is a byte shorter.
pub fn voter_id_bytes(voter: &Voter) -> Vec<u8> {
    match voter {
        Voter::DRepKey(hash) => [&[DREP_KEY_PREFIX][..], hash.as_slice()].concat(),
        Voter::DRepScript(hash) => [&[DREP_SCRIPT_PREFIX][..], hash.as_slice()].concat(),
        Voter::ConstitutionalCommitteeKey(hash) => {
            [&[CC_HOT_KEY_PREFIX][..], hash.as_slice()].concat()
        }
        Voter::ConstitutionalCommitteeScript(hash) => {
            [&[CC_HOT_SCRIPT_PREFIX][..], hash.as_slice()].concat()
        }
        Voter::StakePoolKey(hash) => hash.to_vec(),
    }
}

pub fn stake_cred_to_drep(cred: &StakeCredential) -> DRep {
    match cred {
        StakeCredential::AddrKeyhash(key) => DRep::Key(*key),
        StakeCredential::ScriptHash(key) => DRep::Script(*key),
    }
}

pub fn parse_reward_account(reward_account: &[u8]) -> Option<StakeCredential> {
    let pool_address = Address::from_bytes(reward_account).ok()?;
    let (cred, _) = address_as_stake_cred(&pool_address)?;

    Some(cred)
}

pub fn keyhash_to_stake_cred(keyhash: Hash<28>) -> StakeCredential {
    StakeCredential::AddrKeyhash(keyhash)
}

pub fn cred_matches_hash(cred: &StakeCredential, hash: &str) -> bool {
    let hash: Hash<28> = hash.parse().unwrap();

    match cred {
        StakeCredential::AddrKeyhash(x) => x == &hash,
        StakeCredential::ScriptHash(x) => x == &hash,
    }
}

/// Whether `tx` is a Dijkstra sub-transaction rather than a top-level
/// transaction.
pub fn is_sub_tx(tx: &MultiEraTx<'_>) -> bool {
    tx.as_dijkstra_sub().is_some()
}

enum BlockLedgerTxs<'a> {
    Plain(std::iter::Enumerate<std::vec::IntoIter<MultiEraTx<'a>>>),
    Expanded(std::vec::IntoIter<(TxOrder, MultiEraTx<'a>)>),
}

impl<'a> Iterator for BlockLedgerTxs<'a> {
    type Item = (TxOrder, MultiEraTx<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Plain(iter) => iter.next(),
            Self::Expanded(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Plain(iter) => iter.size_hint(),
            Self::Expanded(iter) => iter.size_hint(),
        }
    }
}

impl DoubleEndedIterator for BlockLedgerTxs<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Plain(iter) => iter.next_back(),
            Self::Expanded(iter) => iter.next_back(),
        }
    }
}

impl ExactSizeIterator for BlockLedgerTxs<'_> {}

/// Every ledger transaction a block applies, in execution order: for each
/// top-level transaction, its sub-transactions in body order followed by the
/// top-level transaction itself, each paired with the top-level transaction's
/// index in the block.
///
/// Eras before Dijkstra carry no sub-transactions, so they yield
/// `block.txs()` unchanged with each transaction's index.
pub fn block_ledger_txs<'a>(
    block: &'a MultiEraBlock<'_>,
) -> impl DoubleEndedIterator<Item = (TxOrder, MultiEraTx<'a>)> + ExactSizeIterator {
    let txs = block.txs();

    if !matches!(block, MultiEraBlock::Dijkstra(_)) {
        return BlockLedgerTxs::Plain(txs.into_iter().enumerate());
    }

    let mut out = Vec::with_capacity(txs.len());

    for (order, tx) in txs.into_iter().enumerate() {
        let has_subs = tx
            .as_dijkstra()
            .is_some_and(|d| d.transaction_body.sub_transactions.is_some());

        if has_subs {
            for sub in tx.clone().into_sub_transactions() {
                out.push((order, sub));
            }
        }

        out.push((order, tx));
    }

    BlockLedgerTxs::Expanded(out.into_iter())
}

pub fn tx_treasury_donation(tx: &MultiEraTx) -> Option<Lovelace> {
    tx.donation()
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use crate::model::pools::testing::any_pool_params;
    use crate::model::testing as root;
    use proptest::prelude::*;

    prop_compose! {
        pub fn any_multi_era_pool_registration()(
            operator in root::any_hash_28(),
            params in any_pool_params(),
        ) -> MultiEraPoolRegistration {
            MultiEraPoolRegistration {
                operator,
                vrf_keyhash: params.vrf_keyhash,
                pledge: params.pledge,
                cost: params.cost,
                margin: params.margin,
                reward_account: params.reward_account,
                pool_owners: params.pool_owners,
                relays: params.relays,
                pool_metadata: params.pool_metadata,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;

    use pallas::{
        codec::minicbor,
        codec::utils::{Bytes, Int, KeepRaw, NonEmptySet, NonZeroInt, Nullable, Set},
        ledger::{
            primitives::{
                conway::{
                    Anchor, Certificate as ConwayCert, GovAction, GovActionId, ProposalProcedure,
                    Redeemer, RedeemerTag, Redeemers, TransactionBody, TransactionInput, Tx, Vote,
                    VotingProcedure, WitnessSet,
                },
                BigInt, PlutusData,
            },
            traverse::Era,
        },
    };

    /// The address of output 0 of preview transaction
    /// `88fb40d473c9c3cac7ec9dc20d06c1b38f7931f8ec34de8583001b60b71ce3ce`
    /// (slot 129752291). Its pointer is `(129000000, 2, 0)`, and preview has
    /// no block at slot 129000000.
    #[test]
    fn pointer_address_with_unregistered_pointer_has_no_stake_cred() {
        let address = Address::from_bech32(
            "addr_test1gquc8vumn4yxqustvwznwsft4lz3v6glh524h3mcu3hvgzdac8zyqqsq7jzad6",
        )
        .unwrap();

        let Address::Shelley(shelley) = &address else {
            panic!("expected a shelley address");
        };

        let ShelleyDelegationPart::Pointer(pointer) = shelley.delegation() else {
            panic!("expected a pointer address");
        };

        assert_eq!(
            (pointer.slot(), pointer.tx_idx(), pointer.cert_idx()),
            (129000000, 2, 0)
        );

        assert_eq!(address_as_stake_cred(&address), None);
        assert_eq!(address_account(&address), None);
    }

    /// A pointer the table has never seen resolves to no stake credential.
    #[test]
    fn pointer_address_with_unknown_pointer_has_no_stake_cred() {
        let address = Address::Shelley(ShelleyAddress::new(
            Network::Testnet,
            ShelleyPaymentPart::Key(Hash::new([7; 28])),
            ShelleyDelegationPart::Pointer(pallas::ledger::addresses::Pointer::new(
                987_654_321,
                7,
                3,
            )),
        ));

        assert_eq!(address_as_stake_cred(&address), None);
    }

    static REWARD_ACCOUNT: [u8; 29] = [
        224, 185, 111, 206, 243, 185, 53, 26, 246, 131, 75, 216, 80, 227, 169, 120, 89, 215, 189,
        91, 114, 157, 36, 191, 54, 70, 174, 172, 207,
    ];

    #[test]
    fn committee_cold_id_bytes_pins_cip129_key_and_script_headers() {
        let hash = Hash::new([0x99; 28]);
        let key = committee_cold_id_bytes(&StakeCredential::AddrKeyhash(hash));
        let script = committee_cold_id_bytes(&StakeCredential::ScriptHash(hash));

        assert_eq!(key, [&[0x12u8][..], hash.as_slice()].concat());
        assert_eq!(script, [&[0x13u8][..], hash.as_slice()].concat());
        assert_eq!(key.len(), 29);
        assert_eq!(script.len(), 29);
        assert_ne!(key, script);
    }

    #[test]
    fn test_pool_reward_account() {
        let parsed = parse_reward_account(&REWARD_ACCOUNT).unwrap();
        dbg!(&parsed);
    }

    const SCRIPT_HASH: [u8; 28] = [0xAA; 28];

    fn redeemer(tag: RedeemerTag, index: u32) -> Redeemer {
        Redeemer {
            tag,
            index,
            data: PlutusData::BigInt(BigInt::Int(Int::from(0))),
            ex_units: ExUnits {
                mem: 10,
                steps: 100,
            },
        }
    }

    /// A conway tx with one redeemer of every purpose. Each redeemer points
    /// at an entity under [`SCRIPT_HASH`]: the first input (resolved by the
    /// injected closure), a mint of its policy, a stake deregistration of
    /// its stake credential, a withdrawal from its reward account, a vote by
    /// it as a script DRep, and a treasury withdrawal guarded by it.
    fn tx_with_redeemers() -> Vec<u8> {
        let script = Hash::<28>::from(SCRIPT_HASH);

        let input = TransactionInput {
            transaction_id: Hash::from([9u8; 32]),
            index: 0,
        };

        let asset_name = Bytes::from(b"UNIT".to_vec());
        let mint_amount = NonZeroInt::try_from(-1).expect("non-zero mint");
        let mint =
            BTreeMap::from_iter([(script, BTreeMap::from_iter([(asset_name, mint_amount)]))]);

        let cert = ConwayCert::StakeDeregistration(StakeCredential::ScriptHash(script));

        let reward_account = StakeAddress::new(Network::Testnet, StakePayload::Script(script));
        let withdrawals = BTreeMap::from_iter([(Bytes::from(reward_account.to_vec()), 0)]);

        let ballot = BTreeMap::from_iter([(
            GovActionId {
                transaction_id: Hash::from([7u8; 32]),
                action_index: 0,
            },
            VotingProcedure {
                vote: Vote::Yes,
                anchor: None,
            },
        )]);
        let voting_procedures = BTreeMap::from_iter([(Voter::DRepScript(script), ballot.clone())]);

        let proposal = ProposalProcedure {
            deposit: 0,
            reward_account: Bytes::from(reward_account.to_vec()),
            gov_action: GovAction::TreasuryWithdrawals(BTreeMap::new(), Some(script)),
            anchor: Anchor {
                url: "https://example.com".to_string(),
                content_hash: Hash::from([8u8; 32]),
            },
        };

        let body = TransactionBody {
            inputs: Set::from(vec![input]),
            outputs: vec![],
            fee: 0,
            ttl: None,
            certificates: Some(NonEmptySet::try_from(vec![cert]).expect("non-empty certs")),
            withdrawals: Some(withdrawals),
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: Some(mint),
            script_data_hash: None,
            collateral: None,
            required_signers: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: Some(voting_procedures),
            proposal_procedures: Some(
                NonEmptySet::try_from(vec![proposal]).expect("non-empty proposals"),
            ),
            treasury_value: None,
            donation: None,
        };

        let redeemers = Redeemers::List(vec![
            redeemer(RedeemerTag::Spend, 0),
            redeemer(RedeemerTag::Mint, 0),
            redeemer(RedeemerTag::Cert, 0),
            redeemer(RedeemerTag::Reward, 0),
            redeemer(RedeemerTag::Vote, 0),
            redeemer(RedeemerTag::Propose, 0),
        ]);

        let witness_set = WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: Some(KeepRaw::from(redeemers)),
            plutus_v2_script: None,
            plutus_v3_script: None,
        };

        let body_cbor = minicbor::to_vec(&body).expect("failed to encode body");
        let body = minicbor::decode::<KeepRaw<'_, TransactionBody<'_>>>(&body_cbor)
            .expect("failed to decode body")
            .to_owned();

        let tx = Tx {
            transaction_body: body,
            transaction_witness_set: KeepRaw::from(witness_set),
            success: true,
            auxiliary_data: Nullable::Null,
        };

        minicbor::to_vec(tx).expect("failed to encode tx")
    }

    fn shelley_address(payment: ShelleyPaymentPart) -> Address {
        Address::Shelley(ShelleyAddress::new(
            Network::Testnet,
            payment,
            ShelleyDelegationPart::Null,
        ))
    }

    #[test]
    fn redeemer_script_hash_resolves_every_purpose() {
        let bytes = tx_with_redeemers();
        let tx = MultiEraTx::decode_for_era(Era::Conway, &bytes).expect("decodable tx");

        let script = Hash::<28>::from(SCRIPT_HASH);
        let redeemers = tx.redeemers();
        assert_eq!(redeemers.len(), 6);

        for redeemer in &redeemers {
            let resolved = redeemer_script_hash(&tx, redeemer, &mut |input| {
                assert_eq!(input.hash().as_slice(), [9u8; 32].as_slice());
                Ok::<_, ()>(Some(shelley_address(ShelleyPaymentPart::Script(script))))
            })
            .expect("resolution failed");

            #[allow(
                deprecated,
                reason = "Pallas 1.5 deprecates tag; moving to multi_era_tag is a separate change"
            )]
            let tag = redeemer.tag();
            assert_eq!(resolved, Some(script), "purpose {:?}", tag);
        }
    }

    #[test]
    fn redeemer_script_hash_ignores_key_held_inputs() {
        let bytes = tx_with_redeemers();
        let tx = MultiEraTx::decode_for_era(Era::Conway, &bytes).expect("decodable tx");

        let redeemers = tx.redeemers();
        #[allow(
            deprecated,
            reason = "Pallas 1.5 deprecates tag; moving to multi_era_tag is a separate change"
        )]
        let spend = redeemers
            .iter()
            .find(|x| matches!(x.tag(), RedeemerTag::Spend))
            .expect("spend redeemer");

        let resolved = redeemer_script_hash(&tx, spend, &mut |_| {
            Ok::<_, ()>(Some(shelley_address(ShelleyPaymentPart::key_hash(
                Hash::from([0xBBu8; 28]),
            ))))
        })
        .expect("resolution failed");

        assert_eq!(resolved, None, "a key-held input names no script");

        let resolved =
            redeemer_script_hash(&tx, spend, &mut |_| Ok::<_, ()>(None)).expect("resolution");

        assert_eq!(resolved, None, "an unresolvable input names no script");
    }

    #[test]
    fn governance_lookups_handle_out_of_range_indexes() {
        let bytes = tx_with_redeemers();
        let tx = MultiEraTx::decode_for_era(Era::Conway, &bytes).expect("decodable tx");

        // the fixture carries one voter and one proposal, both at index 0
        assert_eq!(vote_script_hash(&tx, 1), None);
        assert_eq!(propose_script_hash(&tx, 1), None);
    }

    /// A conway tx whose only content is one voter of every kind.
    fn tx_with_mixed_voters() -> Vec<u8> {
        let ballot = BTreeMap::from_iter([(
            GovActionId {
                transaction_id: Hash::from([7u8; 32]),
                action_index: 0,
            },
            VotingProcedure {
                vote: Vote::Yes,
                anchor: None,
            },
        )]);

        let voting_procedures = BTreeMap::from_iter([
            (
                Voter::ConstitutionalCommitteeKey([1u8; 28].into()),
                ballot.clone(),
            ),
            (
                Voter::ConstitutionalCommitteeScript([2u8; 28].into()),
                ballot.clone(),
            ),
            (Voter::DRepKey([3u8; 28].into()), ballot.clone()),
            (Voter::DRepScript([4u8; 28].into()), ballot.clone()),
            (Voter::StakePoolKey([5u8; 28].into()), ballot),
        ]);

        let body = TransactionBody {
            inputs: Set::from(vec![]),
            outputs: vec![],
            fee: 0,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: None,
            script_data_hash: None,
            collateral: None,
            required_signers: None,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: Some(voting_procedures),
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
        };

        let witness_set = WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: None,
            plutus_v2_script: None,
            plutus_v3_script: None,
        };

        let body_cbor = minicbor::to_vec(&body).expect("failed to encode body");
        let body = minicbor::decode::<KeepRaw<'_, TransactionBody<'_>>>(&body_cbor)
            .expect("failed to decode body")
            .to_owned();

        let tx = Tx {
            transaction_body: body,
            transaction_witness_set: KeepRaw::from(witness_set),
            success: true,
            auxiliary_data: Nullable::Null,
        };

        minicbor::to_vec(tx).expect("failed to encode tx")
    }

    /// The ledger orders voters by group, then script before key. The cbor
    /// tag order puts keys first, so an encoding sort resolves the wrong
    /// voter. This pins the ledger order per index.
    #[test]
    fn vote_script_hash_follows_ledger_voter_order() {
        let bytes = tx_with_mixed_voters();
        let tx = MultiEraTx::decode_for_era(Era::Conway, &bytes).expect("decodable tx");

        // committee script, committee key, drep script, drep key, pool
        assert_eq!(vote_script_hash(&tx, 0), Some([2u8; 28].into()));
        assert_eq!(vote_script_hash(&tx, 1), None);
        assert_eq!(vote_script_hash(&tx, 2), Some([4u8; 28].into()));
        assert_eq!(vote_script_hash(&tx, 3), None);
        assert_eq!(vote_script_hash(&tx, 4), None);
        assert_eq!(vote_script_hash(&tx, 5), None);
    }

    fn dijkstra_tx_with_redeemers(
        guards: Option<dijkstra::Guards>,
        extra_redeemers: &[(dijkstra::RedeemerTag, u32)],
        donation: Option<u64>,
    ) -> Vec<u8> {
        use pallas::codec::utils::MaybeIndefArray;

        let script = Hash::<28>::from(SCRIPT_HASH);

        let input = TransactionInput {
            transaction_id: Hash::from([9u8; 32]),
            index: 0,
        };

        let asset_name = Bytes::from(b"UNIT".to_vec());
        let mint_amount = NonZeroInt::try_from(-1).expect("non-zero mint");
        let mint =
            BTreeMap::from_iter([(script, BTreeMap::from_iter([(asset_name, mint_amount)]))]);

        let cert = dijkstra::Certificate::UnReg(StakeCredential::ScriptHash(script), 2_000_000);

        let reward_account = StakeAddress::new(Network::Testnet, StakePayload::Script(script));
        let withdrawals = BTreeMap::from_iter([(Bytes::from(reward_account.to_vec()), 0)]);

        let ballot = BTreeMap::from_iter([(
            GovActionId {
                transaction_id: Hash::from([7u8; 32]),
                action_index: 0,
            },
            VotingProcedure {
                vote: Vote::Yes,
                anchor: None,
            },
        )]);
        let voting_procedures = BTreeMap::from_iter([(Voter::DRepScript(script), ballot)]);

        let proposal = dijkstra::ProposalProcedure {
            deposit: 0,
            reward_account: Bytes::from(reward_account.to_vec()),
            gov_action: dijkstra::GovAction::TreasuryWithdrawals(BTreeMap::new(), Some(script)),
            anchor: Anchor {
                url: "https://example.com".to_string(),
                content_hash: Hash::from([8u8; 32]),
            },
        };

        let body = dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![input]),
            outputs: MaybeIndefArray::Def(vec![]),
            fee: 0,
            ttl: None,
            certificates: Some(
                dijkstra::NonEmptySet::try_from(vec![cert]).expect("non-empty certs"),
            ),
            withdrawals: Some(withdrawals),
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: Some(mint),
            script_data_hash: None,
            collateral: None,
            guards,
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: Some(voting_procedures),
            proposal_procedures: Some(
                dijkstra::NonEmptySet::try_from(vec![proposal]).expect("non-empty proposals"),
            ),
            treasury_value: None,
            donation: donation.map(|n| {
                pallas::ledger::primitives::PositiveCoin::try_from(n).expect("positive donation")
            }),
            sub_transactions: None,
            required_top_level_guards: None,
            direct_deposits: None,
            account_balance_intervals: None,
            starting_account_balance_intervals: None,
        };

        let val = dijkstra::RedeemersValue {
            data: PlutusData::BigInt(BigInt::Int(Int::from(0))),
            ex_units: ExUnits {
                mem: 10,
                steps: 100,
            },
        };

        let mut map = BTreeMap::from_iter([
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Spend,
                    index: 0,
                },
                val.clone(),
            ),
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Mint,
                    index: 0,
                },
                val.clone(),
            ),
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Cert,
                    index: 0,
                },
                val.clone(),
            ),
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Reward,
                    index: 0,
                },
                val.clone(),
            ),
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Vote,
                    index: 0,
                },
                val.clone(),
            ),
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Propose,
                    index: 0,
                },
                val.clone(),
            ),
        ]);

        for &(tag, index) in extra_redeemers {
            map.insert(dijkstra::RedeemersKey { tag, index }, val.clone());
        }

        let witness_set = dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: Some(KeepRaw::from(dijkstra::Redeemers(map))),
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: None,
        };

        let tx = dijkstra::BlockTransaction {
            transaction_body: KeepRaw::from(body),
            transaction_witness_set: KeepRaw::from(witness_set),
            auxiliary_data: Nullable::Null,
            success: true,
        };

        minicbor::to_vec(tx).expect("failed to encode dijkstra tx")
    }

    #[test]
    fn dijkstra_redeemer_script_hash_resolves_all_purposes_including_guarding() {
        let script = Hash::<28>::from(SCRIPT_HASH);
        let key = Hash::<28>::from([0x11; 28]);
        let guards = dijkstra::Guards::Credentials(
            dijkstra::NonEmptySet::try_from(vec![
                StakeCredential::AddrKeyhash(key),
                StakeCredential::ScriptHash(script),
            ])
            .unwrap(),
        );

        let bytes = dijkstra_tx_with_redeemers(
            Some(guards),
            &[
                (dijkstra::RedeemerTag::Guarding, 0),
                (dijkstra::RedeemerTag::Guarding, 1),
                (dijkstra::RedeemerTag::Guarding, 2),
            ],
            None,
        );
        let tx = MultiEraTx::decode_for_era(Era::Dijkstra, &bytes).expect("decodable dijkstra tx");
        let redeemers = tx.redeemers();
        assert_eq!(redeemers.len(), 9);

        for redeemer in &redeemers {
            let resolved = redeemer_script_hash(&tx, redeemer, &mut |input| {
                assert_eq!(input.hash().as_slice(), [9u8; 32].as_slice());
                Ok::<_, ()>(Some(shelley_address(ShelleyPaymentPart::Script(script))))
            })
            .expect("resolution failed");

            let expected = match (redeemer.multi_era_tag(), redeemer.index()) {
                (MultiEraRedeemerTag::Guarding, 0) | (MultiEraRedeemerTag::Guarding, 2) => None,
                _ => Some(script),
            };
            assert_eq!(
                resolved,
                expected,
                "purpose {:?} index {}",
                redeemer.multi_era_tag(),
                redeemer.index()
            );
        }

        // AddrKeyhashes guards carry no script credentials, so guarding returns None.
        let key_only_guards =
            dijkstra::Guards::AddrKeyhashes(dijkstra::NonEmptySet::try_from(vec![key]).unwrap());
        let bytes = dijkstra_tx_with_redeemers(
            Some(key_only_guards),
            &[(dijkstra::RedeemerTag::Guarding, 0)],
            None,
        );
        let tx = MultiEraTx::decode_for_era(Era::Dijkstra, &bytes).expect("decodable dijkstra tx");
        let guarding = tx
            .redeemers()
            .into_iter()
            .find(|r| matches!(r.multi_era_tag(), MultiEraRedeemerTag::Guarding))
            .expect("guarding redeemer");
        assert_eq!(
            redeemer_script_hash(&tx, &guarding, &mut |_| Ok::<_, ()>(None)).unwrap(),
            None
        );
    }

    #[test]
    fn dijkstra_tx_treasury_donation_reads_donation_without_panicking_in_other_eras() {
        let with_donation = dijkstra_tx_with_redeemers(None, &[], Some(4_200_000));
        let tx =
            MultiEraTx::decode_for_era(Era::Dijkstra, &with_donation).expect("decodable dijkstra");
        assert_eq!(tx_treasury_donation(&tx), Some(4_200_000));

        let without_donation = dijkstra_tx_with_redeemers(None, &[], None);
        let tx = MultiEraTx::decode_for_era(Era::Dijkstra, &without_donation)
            .expect("decodable dijkstra");
        assert_eq!(tx_treasury_donation(&tx), None);

        let conway_bytes = tx_with_redeemers();
        let conway_tx =
            MultiEraTx::decode_for_era(Era::Conway, &conway_bytes).expect("decodable conway");
        assert_eq!(tx_treasury_donation(&conway_tx), None);

        // Pre-Conway transaction returns None rather than panicking.
        let alonzo_body = pallas::ledger::primitives::alonzo::TransactionBody {
            inputs: vec![],
            outputs: vec![],
            fee: 0,
            ttl: None,
            certificates: None,
            withdrawals: None,
            update: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: None,
            script_data_hash: None,
            collateral: None,
            required_signers: None,
            network_id: None,
        };
        let alonzo_tx = pallas::ledger::primitives::alonzo::Tx {
            transaction_body: KeepRaw::from(alonzo_body),
            transaction_witness_set: KeepRaw::from(
                pallas::ledger::primitives::alonzo::WitnessSet {
                    vkeywitness: None,
                    native_script: None,
                    bootstrap_witness: None,
                    plutus_script: None,
                    plutus_data: None,
                    redeemer: None,
                },
            ),
            success: true,
            auxiliary_data: Nullable::Null,
        };
        let alonzo_bytes = minicbor::to_vec(&alonzo_tx).expect("encode alonzo tx");
        let alonzo_tx = MultiEraTx::decode_for_era(Era::Alonzo, &alonzo_bytes).unwrap();
        assert_eq!(tx_treasury_donation(&alonzo_tx), None);
    }

    #[test]
    fn dijkstra_pool_registration_omits_bls_key_and_matches_conway() {
        let operator = Hash::from([0x11; 28]);
        let vrf_keyhash = Hash::from([0x22; 32]);
        let owner = Hash::from([0x33; 28]);
        let margin = RationalNumber {
            numerator: 1,
            denominator: 20,
        };
        let reward_account = Bytes::from(REWARD_ACCOUNT.to_vec());
        let metadata = Some(PoolMetadata {
            url: "https://pool.example".to_string(),
            hash: Bytes::from(vec![0x44; 32]),
        });

        let conway = MultiEraCert::Conway(Box::new(Cow::Owned(ConwayCert::PoolRegistration {
            operator,
            vrf_keyhash,
            pledge: 500_000_000,
            cost: 340_000_000,
            margin: margin.clone(),
            reward_account: reward_account.clone(),
            pool_owners: Set::from(vec![owner]),
            relays: vec![],
            pool_metadata: metadata.clone(),
        })));

        let expected = cert_as_pool_registration(&conway).expect("conway pool registration");

        let bls_variants = [
            None,
            Some(Nullable::Null),
            Some(Nullable::Some(dijkstra::BlsKey {
                bls_pubkey: Bytes::from(vec![0x55; 192]),
                bls_possession_proof: Bytes::from(vec![0x66; 96]),
            })),
        ];

        for bls_key in bls_variants {
            let cert = MultiEraCert::Dijkstra(Box::new(Cow::Owned(
                dijkstra::Certificate::PoolRegistration {
                    operator,
                    vrf_keyhash,
                    bls_key,
                    pledge: 500_000_000,
                    cost: 340_000_000,
                    margin: margin.clone(),
                    reward_account: reward_account.clone(),
                    pool_owners: dijkstra::Set::from(vec![owner]),
                    relays: vec![],
                    pool_metadata: metadata.clone(),
                },
            )));
            assert_eq!(cert_as_pool_registration(&cert), Some(expected.clone()));
        }
    }
}
