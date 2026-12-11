use std::{collections::BTreeMap, sync::Arc};

use dolos_core::{
    config::CustomUtxo, ArchiveStore, ArchiveWriter, BlockSlot, ChainError, Domain, RawBlock,
    TxoRef,
};

use crate::{tx_sequence_to_hash, utxo_with_value};

use bech32::{FromBase32, ToBase32, Variant};
use dolos_cardano::model::{AccountEpochLog, AccountKey};
use pallas::codec::utils::{CborWrap, Int, Nullable};
use pallas::codec::{minicbor, utils::KeepRaw};
use pallas::crypto::{hash::Hasher, key::ed25519::SecretKeyExtended};
use pallas::{
    crypto::hash::Hash,
    ledger::{
        addresses::{
            Address, Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
            StakeAddress, StakePayload,
        },
        primitives::{
            alonzo,
            conway::{
                Anchor, Certificate, DRep, DatumOption, GovAction, GovActionId, PlutusData,
                PlutusScript, PostAlonzoTransactionOutput, ProposalProcedure, Redeemer,
                RedeemerTag, Redeemers, ScriptRef, TransactionBody, TransactionOutput, Value, Vote,
                Voter, VotingProcedure, VotingProcedures, WitnessSet,
            },
            AddrKeyhash, Bytes, ExUnits, NonEmptySet, NonZeroInt, PositiveCoin, Relay, Set,
            StakeCredential, TransactionInput, VrfKeyhash,
        },
        traverse::ComputeHash,
    },
};

#[derive(Clone, Debug)]
pub struct SyntheticBlockConfig {
    pub address: String,
    pub seed_address: String,
    pub block_count: usize,
    pub txs_per_block: usize,
    pub start_block: u64,
    pub slot: u64,
    pub metadata_label: u64,
    pub metadata_value: String,
    pub metadata_entries: Vec<(u64, alonzo::Metadatum)>,
    pub policy_id: [u8; 28],
    pub asset_name: String,
    pub asset_names_by_block: Vec<String>,
    pub lovelace: u64,
    pub asset_amount: u64,
    pub mint_amount: i64,
    pub seed_amount: u64,
    pub pool_id: String,
    pub pool_relays: Vec<Relay>,
    pub drep_keyhash: [u8; 28],
    pub drep_deposit: u64,
    pub gov_actions_by_block: Vec<BlockGovActions>,
    pub votes_by_block: Vec<BlockVotes>,
    /// Certificates to append to each tx, after the ones every synthetic tx
    /// carries.
    pub extra_certs_by_block: Vec<BlockCerts>,
    pub proposal_deposit: u64,
    /// Fund each tx from the previous block's tx at the same index instead of
    /// from a fresh `seed_address` UTxO.
    ///
    /// Seed UTxOs are injected as custom UTxOs, so the tx that produced them
    /// is not in the archive and an endpoint scanning the chain cannot resolve
    /// them. Spending an earlier synthetic output instead gives the account a
    /// resolvable input, which is what the endpoints reading the spent side of
    /// a tx need.
    pub spend_previous_outputs: bool,
    /// Fund each tx after the first of a block from output 0 of the tx before
    /// it in the same block, so every block spends outputs it produced.
    /// Excludes `spend_previous_outputs`, which spends those outputs again.
    pub spend_within_block: bool,
    /// Indices of the phase-2-invalid txs in each block. Each outer entry
    /// represents one block; an empty list leaves every tx valid.
    pub invalid_txs_by_block: Vec<Vec<u32>>,
    /// When set, each tx in `invalid_txs_by_block` puts its own input up as
    /// collateral and returns part of it to this address (raw bytes), so it
    /// produces only that collateral return, after its regular outputs.
    pub collateral_return_address: Option<Vec<u8>>,
    /// Blocks whose txs mint nothing and pay lovelace only. Each entry
    /// represents one block; a missing entry keeps the asset.
    pub ada_only_by_block: Vec<bool>,
    /// Opt-in mint redeemer execution. `None` keeps the default chain
    /// byte-identical, which many endpoint tests assert.
    pub mint_redeemer: Option<MintRedeemerConfig>,
    /// Slots between consecutive blocks.
    pub slot_step: u64,
    /// The mints of each tx, per block, replacing the default mint. Each entry
    /// holds one list per tx; a missing entry keeps the default.
    pub mints_by_block: Vec<Vec<TxMints>>,
    /// Txs carry no withdrawal and no certificates but their
    /// `extra_certs_by_block`. The default ones register a DRep, which a
    /// pre-Conway chain cannot carry across an epoch boundary.
    pub plain_txs: bool,
    /// The addresses of zero-lovelace outputs each tx appends after its own,
    /// per block. Each entry holds one list per tx; a missing entry appends
    /// none.
    pub extra_outputs_by_block: Vec<Vec<TxOutputs>>,
}

/// One tx's mints: policy, asset name and quantity, a burn when negative.
pub type TxMints = Vec<([u8; 28], String, i64)>;

/// One tx's extra outputs, as raw address bytes.
pub type TxOutputs = Vec<Vec<u8>>;

/// Configuration for the opt-in mint redeemer execution.
///
/// When set, the first tx of every block mints under `policy_id` and
/// carries one Mint redeemer for it. The policy then counts as an
/// executed script in the SCRIPT_REDEEMERS dimension.
#[derive(Clone, Debug)]
pub struct MintRedeemerConfig {
    /// Policy that the redeemer executes. The policy is the script hash.
    pub policy_id: [u8; 28],
    /// Append one phase-2-invalid tx to the first block. The tx carries
    /// a redeemer for the same policy. Endpoints must not list it.
    pub include_invalid_tx: bool,
}

impl Default for MintRedeemerConfig {
    fn default() -> Self {
        Self {
            policy_id: [2u8; 28],
            include_invalid_tx: false,
        }
    }
}

/// Execution units of every synthetic mint redeemer.
///
/// With the preview prices (mem 577/10000, steps 721/10000000) the
/// redeemer fee is exactly 93750 lovelace.
pub const MINT_REDEEMER_EX_MEM: u64 = 1_000_000;
pub const MINT_REDEEMER_EX_STEPS: u64 = 500_000_000;

/// The plutus data that every synthetic mint redeemer carries.
fn mint_redeemer_data() -> PlutusData {
    PlutusData::BigInt(pallas::ledger::primitives::BigInt::Int(Int::from(7)))
}

/// Build a testnet Shelley address with both payment and stake key parts.
/// Used by SyntheticBlockConfig to create addresses that carry a stake
/// credential (required for stake registration certificates in synthetic
/// blocks).
fn synthetic_address_with_stake(seed: [u8; 64]) -> String {
    let sk = unsafe { SecretKeyExtended::from_bytes_unchecked(seed) };
    let pk = sk.public_key();
    let keyhash = keyhash_from_pubkey(pk.as_ref());
    let mut stake_seed = seed;
    stake_seed[0] ^= 0xFF;
    let stake_sk = unsafe { SecretKeyExtended::from_bytes_unchecked(stake_seed) };
    let stake_pk = stake_sk.public_key();
    let stake_keyhash = keyhash_from_pubkey(stake_pk.as_ref());
    ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::key_hash(keyhash),
        ShelleyDelegationPart::Key(stake_keyhash),
    )
    .to_bech32()
    .expect("bech32 encode")
}

impl Default for SyntheticBlockConfig {
    fn default() -> Self {
        // Use dedicated seeds to avoid collision with person seeds (11-15)
        // and the submit key seed (3) used inside build_synthetic_blocks.
        // address has a stake part (needed for stake registration certs in synthetic
        // txs). seed_address is payment-only (its UTxOs are consumed as inputs
        // and its stake account is never registered, so no stake part is
        // needed).
        let address = synthetic_address_with_stake([20u8; 64]);
        let seed_address = crate::TestAddress::Eve.as_str().to_string();
        Self {
            seed_address,
            address,
            block_count: 3,
            txs_per_block: 2,
            start_block: 1,
            slot: 1,
            metadata_label: 1990,
            metadata_value: "synthetic".to_string(),
            metadata_entries: vec![],
            policy_id: [1u8; 28],
            asset_name: "SYNTH".to_string(),
            asset_names_by_block: vec![],
            lovelace: crate::MIN_UTXO_AMOUNT,
            asset_amount: 1,
            mint_amount: 1,
            seed_amount: crate::MIN_UTXO_AMOUNT,
            pool_id: "pool1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq"
                .to_string(),
            pool_relays: vec![],
            drep_keyhash: [7u8; 28],
            drep_deposit: 1000,
            gov_actions_by_block: vec![],
            votes_by_block: vec![],
            extra_certs_by_block: vec![],
            proposal_deposit: 100_000_000,
            spend_previous_outputs: false,
            spend_within_block: false,
            invalid_txs_by_block: vec![],
            collateral_return_address: None,
            ada_only_by_block: vec![],
            mint_redeemer: None,
            slot_step: 1,
            mints_by_block: vec![],
            plain_txs: false,
            extra_outputs_by_block: vec![],
        }
    }
}

pub type BlockGovActions = Vec<Vec<GovAction>>;

/// A synthetic vote identifies its target by block index, transaction index,
/// and action index. These indices identify the action location in the chain.
/// Transaction hashes do not exist until the block build is complete.
#[derive(Clone, Copy, Debug)]
pub struct SyntheticProposalRef {
    pub block: usize,
    pub tx: usize,
    pub action: u32,
}

#[derive(Clone, Debug)]
pub struct SyntheticVote {
    pub voter: Voter,
    pub proposal: SyntheticProposalRef,
    pub vote: Vote,
    pub anchor: Option<Anchor>,
}

/// Votes in each transaction of a block. Each outer entry represents one
/// transaction.
pub type BlockVotes = Vec<Vec<SyntheticVote>>;

/// Extra certificates in each transaction of a block. Each outer entry
/// represents one transaction.
pub type BlockCerts = Vec<Vec<Certificate>>;

#[derive(Clone, Debug)]
pub struct SyntheticVectors {
    pub address: String,
    pub stake_address: String,
    pub asset_unit: String,
    pub policy_id: String,
    pub asset_name_hex: String,
    pub metadata_label: String,
    pub block_hash: String,
    pub tx_hash: String,
    pub datum_hash: String,
    pub datum_cbor_hex: String,
    pub script_hash: String,
    pub script_cbor_hex: String,
    pub plutus_script_hash: String,
    pub blocks: Vec<BlockVectors>,
    pub account_addresses: Vec<String>,
    pub account_address_blocks: Vec<(String, u64)>,
    pub account_address_bounds: Vec<(String, u64, u64)>,
    pub account_withdrawals: Vec<AccountWithdrawalVector>,
    pub pool_id: String,
    pub drep_id: String,
    pub tx_cbor: Vec<u8>,
    /// Present when the config sets `mint_redeemer`.
    pub redeemers: Option<RedeemerVectors>,
}

#[derive(Clone, Debug)]
pub struct AccountWithdrawalVector {
    pub tx_hash: String,
    pub amount: u64,
}

/// Test vectors for the opt-in mint redeemer execution.
#[derive(Clone, Debug)]
pub struct RedeemerVectors {
    /// Hex hash of the executed script. Equals the redeemer policy.
    pub script_hash: String,
    /// Hex hash of the redeemer's plutus data.
    pub data_hash: String,
    /// Position of the redeemer policy in each valid tx's sorted mint set.
    pub redeemer_index: u32,
    pub unit_mem: u64,
    pub unit_steps: u64,
    /// Hash of the executing tx in every block, in chain order.
    pub tx_hashes: Vec<String>,
    /// Hash of the phase-2-invalid tx, when configured.
    pub invalid_tx_hash: Option<String>,
}

#[derive(Clone, Debug)]
pub struct BlockVectors {
    pub block_number: u64,
    pub slot: u64,
    pub block_hash: String,
    pub tx_hashes: Vec<String>,
}

impl SyntheticVectors {
    pub fn tx_position(&self, hash: &str) -> (u64, usize) {
        self.blocks
            .iter()
            .find_map(|block| {
                block
                    .tx_hashes
                    .iter()
                    .position(|x| x == hash)
                    .map(|idx| (block.block_number, idx))
            })
            .expect("missing tx hash in vectors")
    }
}

#[derive(Clone)]
struct SyntheticFixtureExtras {
    datum: PlutusData,
    datum_hash: Hash<32>,
    datum_cbor: Vec<u8>,
    script: pallas::ledger::primitives::alonzo::NativeScript,
    script_hash: Hash<28>,
    script_cbor: Vec<u8>,
    plutus_script: PlutusScript<2>,
    plutus_script_hash: Hash<28>,
}

struct SyntheticTxSpec {
    body: TransactionBody<'static>,
    witness_set: WitnessSet<'static>,
    /// False marks the tx as phase-2-invalid in the block.
    valid: bool,
}

pub fn build_synthetic_blocks(
    cfg: SyntheticBlockConfig,
) -> (
    Vec<RawBlock>,
    SyntheticVectors,
    dolos_cardano::CardanoLogicConfig,
) {
    let submit_sk = unsafe { SecretKeyExtended::from_bytes_unchecked([3u8; 64]) };
    let submit_pk = submit_sk.public_key();
    let submit_keyhash = keyhash_from_pubkey(submit_pk.as_ref());
    let submit_address = ShelleyAddress::new(
        Network::Testnet,
        ShelleyPaymentPart::key_hash(submit_keyhash),
        ShelleyDelegationPart::Null,
    )
    .to_bech32()
    .expect("failed to encode submit address");
    let submit_amount = cfg.lovelace * 10;
    let submit_output = cfg.lovelace * 5;

    assert!(
        !(cfg.spend_previous_outputs && cfg.spend_within_block),
        "spend_within_block spends the outputs spend_previous_outputs spends"
    );

    let mut chain_config = dolos_cardano::CardanoLogicConfig::default();

    let address_bytes = Address::from_bech32(&cfg.address)
        .expect("invalid synthetic address")
        .to_vec();
    let network = Address::from_bech32(&cfg.address)
        .ok()
        .and_then(|addr| match addr {
            Address::Shelley(shelley) => Some(shelley.network()),
            Address::Stake(_) | Address::Byron(_) => None,
        })
        .unwrap_or(Network::Testnet);
    let metadata_entries = if cfg.metadata_entries.is_empty() {
        vec![(
            cfg.metadata_label,
            alonzo::Metadatum::Text(cfg.metadata_value.clone()),
        )]
    } else {
        cfg.metadata_entries.clone()
    };
    let metadata_label = metadata_entries
        .first()
        .map(|(label, _)| *label)
        .unwrap_or(cfg.metadata_label);

    let policy_id = Hash::from(cfg.policy_id);
    let block_count = cfg.block_count.max(1);
    let asset_names = if cfg.asset_names_by_block.is_empty() {
        vec![cfg.asset_name.clone(); block_count]
    } else {
        assert_eq!(
            cfg.asset_names_by_block.len(),
            block_count,
            "asset_names_by_block must contain one name per block"
        );
        cfg.asset_names_by_block.clone()
    };

    let gov_actions_by_block = if cfg.gov_actions_by_block.is_empty() {
        vec![vec![]; block_count]
    } else {
        assert_eq!(
            cfg.gov_actions_by_block.len(),
            block_count,
            "gov_actions_by_block must contain one entry per block"
        );
        cfg.gov_actions_by_block.clone()
    };

    let votes_by_block = if cfg.votes_by_block.is_empty() {
        vec![vec![]; block_count]
    } else {
        assert_eq!(
            cfg.votes_by_block.len(),
            block_count,
            "The length of votes_by_block must equal the block count."
        );
        cfg.votes_by_block.clone()
    };

    let extra_certs_by_block = if cfg.extra_certs_by_block.is_empty() {
        vec![vec![]; block_count]
    } else {
        assert_eq!(
            cfg.extra_certs_by_block.len(),
            block_count,
            "The length of extra_certs_by_block must equal the block count."
        );
        cfg.extra_certs_by_block.clone()
    };
    let policy_id_hex = hex::encode(cfg.policy_id);
    let asset_name_hex = hex::encode(asset_names[0].as_bytes());
    let fixture_extras = Some(build_datum_and_script_fixture());

    let stake_cred = Address::from_bech32(&cfg.address)
        .ok()
        .and_then(|addr| dolos_cardano::pallas_extras::address_as_stake_cred(&addr))
        .map(|(cred, _)| cred)
        .unwrap_or_else(|| StakeCredential::AddrKeyhash(AddrKeyhash::from([0u8; 28])));

    let (pool_keyhash, pool_id) = match pool_keyhash_from_bech32(&cfg.pool_id) {
        Ok(hash) => (hash, cfg.pool_id.clone()),
        Err(_) => {
            let fallback = Hash::from([9u8; 28]);
            (fallback, pool_id_from_keyhash(fallback))
        }
    };

    let mut raw_blocks = Vec::with_capacity(cfg.block_count.max(1));
    let mut block_vectors = Vec::with_capacity(cfg.block_count.max(1));
    let mut first_block_hash = None;
    let mut first_tx_hash = None;
    let mut account_addresses = Vec::new();
    let mut account_address_blocks = Vec::new();
    let mut account_addresses_seen = std::collections::HashSet::new();
    let mut account_address_bounds: std::collections::HashMap<String, (u64, u64)> =
        std::collections::HashMap::new();
    let mut account_withdrawals = Vec::new();
    let mut redeemer_tx_hashes = Vec::new();
    let mut invalid_redeemer_tx_hash: Option<String> = None;

    let txs_per_block = cfg.txs_per_block.max(1);
    let submit_tx_hash = tx_sequence_to_hash(block_count as u64 * txs_per_block as u64 + 1);
    let submit_ref = TxoRef(submit_tx_hash, 0);
    let submit_utxo = utxo_with_value(submit_address.clone(), Value::Coin(submit_amount));
    let crate::EraCbor(_, submit_cbor) = submit_utxo;
    chain_config.custom_utxos.push(CustomUtxo {
        ref_: submit_ref.clone(),
        era: Some(pallas::ledger::traverse::Era::Conway.into()),
        cbor: submit_cbor,
    });
    let mut prev_block_hash: Option<Hash<32>> = None;
    let mut prev_block_tx_hashes: Vec<Hash<32>> = Vec::new();
    let mut built_tx_hashes: Vec<Vec<Hash<32>>> = Vec::with_capacity(block_count);

    for (offset, asset_name) in asset_names.iter().enumerate() {
        let slot = cfg.slot + offset as u64 * cfg.slot_step;
        let block_number = cfg.start_block + offset as u64;
        let asset_name = Bytes::from(asset_name.as_bytes().to_vec());
        let ada_only = cfg.ada_only_by_block.get(offset).copied().unwrap_or(false);
        let mut tx_specs: Vec<SyntheticTxSpec> = Vec::with_capacity(txs_per_block);
        let mut tx_hashes = Vec::with_capacity(txs_per_block);
        let mut withdrawal_amounts = Vec::with_capacity(txs_per_block);

        let metadata: alonzo::Metadata = metadata_entries.clone().into_iter().collect();

        let aux_data = alonzo::AuxiliaryData::ShelleyMa(alonzo::ShelleyMaAuxiliaryData {
            transaction_metadata: metadata,
            auxiliary_scripts: fixture_extras.as_ref().map(|_| vec![aux_script()]),
        });
        let aux_hash = aux_data.compute_hash();

        for tx_offset in 0..txs_per_block {
            // the previous block's tx at this index paid an account address,
            // and unlike a seed UTxO it was produced by a tx the archive holds
            let funded_by_account = cfg
                .spend_previous_outputs
                .then(|| prev_block_tx_hashes.get(tx_offset).copied())
                .flatten();

            // the tx before this one in the block, whose output 0 this one
            // spends
            let funded_in_block = cfg
                .spend_within_block
                .then(|| tx_offset.checked_sub(1))
                .flatten()
                .map(|previous| tx_specs[previous].body.compute_hash());

            let seed_tx_hash = match funded_in_block.or(funded_by_account) {
                Some(hash) => hash,
                None => {
                    let seed_tx_hash =
                        tx_sequence_to_hash(1 + (offset * txs_per_block + tx_offset) as u64);
                    let seed_ref = TxoRef(seed_tx_hash, 0);
                    let seed_utxo =
                        utxo_with_value(cfg.seed_address.clone(), Value::Coin(cfg.seed_amount));
                    let crate::EraCbor(_, seed_cbor) = seed_utxo;

                    chain_config.custom_utxos.push(CustomUtxo {
                        ref_: seed_ref,
                        era: Some(pallas::ledger::traverse::Era::Conway.into()),
                        cbor: seed_cbor,
                    });

                    seed_tx_hash
                }
            };

            let output_address = if tx_offset == 0 {
                address_bytes.clone()
            } else {
                let byte = 0x20u8
                    .wrapping_add(offset as u8)
                    .wrapping_add(tx_offset as u8);
                address_with_stake_cred(&stake_cred, network, Hash::from([byte; 28]))
            };

            if let Ok(addr) = Address::from_bytes(&output_address) {
                if let Ok(bech32) = addr.to_bech32() {
                    if account_addresses_seen.insert(bech32.clone()) {
                        account_addresses.push(bech32.clone());
                        account_address_blocks.push((bech32.clone(), block_number));
                    }
                    account_address_bounds
                        .entry(bech32)
                        .and_modify(|bounds| {
                            bounds.0 = bounds.0.min(block_number);
                            bounds.1 = bounds.1.max(block_number);
                        })
                        .or_insert((block_number, block_number));
                }
            }

            let extras = if tx_offset == 0 {
                fixture_extras.as_ref()
            } else {
                None
            };

            let withdrawal_amount =
                (tx_offset == 0 && !cfg.plain_txs).then_some(1_000_000 + block_number);
            withdrawal_amounts.push(withdrawal_amount);

            let gov_actions = gov_actions_by_block[offset]
                .get(tx_offset)
                .cloned()
                .unwrap_or_default();

            let voting_procedures = votes_by_block[offset]
                .get(tx_offset)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .fold(VotingProcedures::new(), |mut procedures, vote| {
                    assert!(
                        vote.proposal.block < offset
                            || (vote.proposal.block == offset && vote.proposal.tx < tx_offset),
                        "A synthetic vote must target an earlier transaction."
                    );

                    let proposal_tx = if vote.proposal.block == offset {
                        tx_specs[vote.proposal.tx].body.compute_hash()
                    } else {
                        built_tx_hashes[vote.proposal.block][vote.proposal.tx]
                    };
                    procedures.entry(vote.voter).or_default().insert(
                        GovActionId {
                            transaction_id: proposal_tx,
                            action_index: vote.proposal.action,
                        },
                        VotingProcedure {
                            vote: vote.vote,
                            anchor: vote.anchor,
                        },
                    );
                    procedures
                });

            let voting_procedures = (!voting_procedures.is_empty()).then_some(voting_procedures);

            let extra_certs = extra_certs_by_block[offset]
                .get(tx_offset)
                .cloned()
                .unwrap_or_default();

            let mints = cfg.mints_by_block.get(offset).map(|txs| {
                assert_eq!(
                    txs.len(),
                    txs_per_block,
                    "mints_by_block needs one list per tx"
                );
                &txs[tx_offset]
            });

            let extra_outputs = cfg.extra_outputs_by_block.get(offset).map(|txs| {
                assert_eq!(
                    txs.len(),
                    txs_per_block,
                    "extra_outputs_by_block needs one list per tx"
                );
                &txs[tx_offset]
            });

            let mint_redeemer = if tx_offset == 0 {
                cfg.mint_redeemer.as_ref()
            } else {
                None
            };

            tx_specs.push(sample_transaction(
                Bytes::from(output_address),
                cfg.lovelace,
                seed_tx_hash,
                policy_id,
                asset_name.clone(),
                cfg.asset_amount,
                cfg.mint_amount,
                ada_only,
                stake_cred.clone(),
                pool_keyhash,
                cfg.pool_relays.clone(),
                cfg.drep_keyhash,
                cfg.drep_deposit,
                withdrawal_amount,
                if tx_offset == 0 { Some(aux_hash) } else { None },
                extras,
                gov_actions,
                voting_procedures,
                extra_certs,
                cfg.proposal_deposit,
                mint_redeemer,
                mints,
                cfg.plain_txs,
                extra_outputs,
            ));
        }

        // the first block also carries the phase-2-invalid execution when
        // the config asks for one. its redeemer must never reach a response.
        let has_invalid_tx = offset == 0
            && cfg
                .mint_redeemer
                .as_ref()
                .is_some_and(|mr| mr.include_invalid_tx);

        if has_invalid_tx {
            let mr = cfg.mint_redeemer.as_ref().expect("mint redeemer config");
            tx_specs.push(phase2_invalid_redeemer_tx_spec(mr));
            withdrawal_amounts.push(None);
        }

        if let (Some(address), Some(invalid)) = (
            cfg.collateral_return_address.as_ref(),
            cfg.invalid_txs_by_block.get(offset),
        ) {
            for &index in invalid {
                let spec = tx_specs
                    .get_mut(index as usize)
                    .expect("invalid_txs_by_block names a tx of its block");
                add_collateral_return(&mut spec.body, address, cfg.seed_amount / 2);
            }
        }

        let (mut block, hashes) = sample_block(
            block_number,
            slot,
            prev_block_hash,
            tx_specs,
            Some(aux_data),
        );

        if let Some(invalid) = cfg.invalid_txs_by_block.get(offset) {
            block.invalid_transactions = (!invalid.is_empty()).then(|| invalid.clone());
        }

        for (idx, hash) in hashes.iter().enumerate() {
            let tx_hash = hex::encode(hash.as_ref());
            tx_hashes.push(tx_hash.clone());

            if let Some(amount) = withdrawal_amounts[idx] {
                account_withdrawals.push(AccountWithdrawalVector { tx_hash, amount });
            }
        }

        if cfg.mint_redeemer.is_some() && !ada_only {
            // the first tx of every block carries the mint redeemer. an
            // ADA-only block mints nothing, so it carries no redeemer.
            redeemer_tx_hashes.push(tx_hashes[0].clone());
        }

        if has_invalid_tx {
            invalid_redeemer_tx_hash = tx_hashes.last().cloned();
        }

        let block_hash = block.header.compute_hash();
        prev_block_hash = Some(block_hash);
        prev_block_tx_hashes = hashes.clone();
        built_tx_hashes.push(hashes.clone());
        let wrapper = (7, block);
        let raw_block = Arc::new(minicbor::to_vec(wrapper).unwrap());

        if first_block_hash.is_none() {
            first_block_hash = Some(block_hash);
            first_tx_hash = hashes.first().cloned();
        }

        block_vectors.push(BlockVectors {
            block_number,
            slot,
            block_hash: hex::encode(block_hash.as_ref()),
            tx_hashes,
        });

        raw_blocks.push(raw_block);
    }

    let asset_unit = format!(
        "{}{}",
        hex::encode(cfg.policy_id),
        hex::encode(asset_names[0].as_bytes())
    );

    let stake_address = match Address::from_bech32(&cfg.address).expect("invalid synthetic address")
    {
        Address::Shelley(shelley) => {
            dolos_cardano::pallas_extras::shelley_address_to_stake_address(&shelley)
                .and_then(|stake| stake.to_bech32().ok())
                .unwrap_or_default()
        }
        _ => String::new(),
    };

    let drep_id = drep_id_from_keyhash(Hash::from(cfg.drep_keyhash));
    let tx_cbor = build_submit_tx_cbor(
        submit_ref,
        submit_amount,
        submit_output,
        Address::from_bech32(&submit_address)
            .expect("invalid submit address")
            .to_vec(),
        &submit_sk,
    );

    let mut account_address_bounds = account_address_bounds
        .into_iter()
        .map(|(address, (min, max))| (address, min, max))
        .collect::<Vec<_>>();
    account_address_bounds.sort_by(|a, b| a.0.cmp(&b.0));

    let redeemers = cfg.mint_redeemer.as_ref().map(|mr| RedeemerVectors {
        script_hash: hex::encode(mr.policy_id),
        data_hash: mint_redeemer_data().compute_hash().to_string(),
        redeemer_index: mint_redeemer_index(cfg.policy_id, mr.policy_id),
        unit_mem: MINT_REDEEMER_EX_MEM,
        unit_steps: MINT_REDEEMER_EX_STEPS,
        tx_hashes: redeemer_tx_hashes,
        invalid_tx_hash: invalid_redeemer_tx_hash,
    });

    let vectors = SyntheticVectors {
        address: cfg.address,
        stake_address,
        asset_unit,
        policy_id: policy_id_hex,
        asset_name_hex,
        metadata_label: metadata_label.to_string(),
        block_hash: hex::encode(first_block_hash.expect("missing block hash").as_ref()),
        tx_hash: hex::encode(first_tx_hash.expect("missing tx hash").as_ref()),
        datum_hash: fixture_extras
            .as_ref()
            .map(|x| x.datum_hash.to_string())
            .unwrap_or_default(),
        datum_cbor_hex: fixture_extras
            .as_ref()
            .map(|x| hex::encode(&x.datum_cbor))
            .unwrap_or_default(),
        script_hash: fixture_extras
            .as_ref()
            .map(|x| x.script_hash.to_string())
            .unwrap_or_default(),
        script_cbor_hex: fixture_extras
            .as_ref()
            .map(|x| hex::encode(&x.script_cbor))
            .unwrap_or_default(),
        plutus_script_hash: fixture_extras
            .as_ref()
            .map(|x| x.plutus_script_hash.to_string())
            .unwrap_or_default(),
        blocks: block_vectors,
        account_addresses,
        account_address_blocks,
        account_address_bounds,
        account_withdrawals,
        pool_id,
        drep_id,
        tx_cbor,
        redeemers,
    };

    (raw_blocks, vectors, chain_config)
}

/// Position of the redeemer policy in the sorted mint set of a valid
/// synthetic tx. The mint set holds the base policy and the redeemer
/// policy, ordered by bytes.
fn mint_redeemer_index(base_policy: [u8; 28], redeemer_policy: [u8; 28]) -> u32 {
    let mut policies = std::collections::BTreeSet::new();
    policies.insert(Hash::from(base_policy));
    policies.insert(Hash::from(redeemer_policy));

    policies
        .iter()
        .position(|p| *p == Hash::from(redeemer_policy))
        .expect("redeemer policy in mint set") as u32
}

/// A Mint redeemer that executes the policy at `index` in the mint set.
fn mint_redeemer(index: u32) -> Redeemer {
    Redeemer {
        tag: RedeemerTag::Mint,
        index,
        data: mint_redeemer_data(),
        ex_units: ExUnits {
            mem: MINT_REDEEMER_EX_MEM,
            steps: MINT_REDEEMER_EX_STEPS,
        },
    }
}

/// A phase-2-invalid tx that carries a Mint redeemer for the given policy.
/// The tx must never contribute rows to redeemer endpoints. It consumes
/// nothing: a failed tx consumes only collateral, and it declares none, so
/// its input needs no seed UTxO.
fn phase2_invalid_redeemer_tx_spec(mr: &MintRedeemerConfig) -> SyntheticTxSpec {
    let input = TransactionInput {
        transaction_id: tx_sequence_to_hash(u64::MAX),
        index: 0,
    };

    let policy = Hash::from(mr.policy_id);
    let amount = NonZeroInt::try_from(1).expect("non-zero mint amount");
    let mut mint_assets = BTreeMap::new();
    mint_assets.insert(Bytes::from(b"REDEEM".to_vec()), amount);
    let mut mint = BTreeMap::new();
    mint.insert(policy, mint_assets);

    let body = TransactionBody {
        inputs: Set::from(vec![input]),
        outputs: vec![],
        fee: 200_000,
        ttl: None,
        certificates: None,
        withdrawals: None,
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
        voting_procedures: None,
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
        // the tx mints one policy, so the redeemer index is 0
        redeemer: Some(KeepRaw::from(Redeemers::List(vec![mint_redeemer(0)]))),
        plutus_v2_script: None,
        plutus_v3_script: None,
    };

    SyntheticTxSpec {
        body,
        witness_set,
        valid: false,
    }
}

/// A native script the fixture blocks carry in their auxiliary data and
/// nowhere else.
pub fn aux_script() -> alonzo::NativeScript {
    alonzo::NativeScript::InvalidBefore(400_001)
}

/// Hex hash of [`aux_script`].
pub fn aux_script_hash() -> String {
    aux_script().compute_hash().to_string()
}

fn build_datum_and_script_fixture() -> SyntheticFixtureExtras {
    let datum = PlutusData::BigInt(pallas::ledger::primitives::BigInt::Int(Int::from(42)));
    let datum_hash = datum.compute_hash();
    let datum_cbor = minicbor::to_vec(&datum).expect("failed to encode synthetic datum");

    let script = pallas::ledger::primitives::alonzo::NativeScript::InvalidHereafter(500_000);
    let script_hash = script.compute_hash();
    let script_cbor = minicbor::to_vec(&script).expect("failed to encode synthetic script");

    // Any bytes hash as a script; the fixture never evaluates it.
    let plutus_script = PlutusScript::<2>(Bytes::from(vec![0x4d, 0x01, 0x00, 0x00, 0x22]));
    let plutus_script_hash = plutus_script.compute_hash();

    SyntheticFixtureExtras {
        datum,
        datum_hash,
        datum_cbor,
        script,
        script_hash,
        script_cbor,
        plutus_script,
        plutus_script_hash,
    }
}

/// Read the merged row at `log_key`, or start an empty one.
///
/// The seeders below fill different legs of the same `(account, epoch)` row,
/// and the namespace is overwrite-by-key: a second seeder that wrote a fresh
/// record would erase the first one's leg. Reading first is what keeps two
/// seeders from behaving like the two writers the merge removed.
fn account_epoch_row<D: Domain>(
    domain: &D,
    slot: BlockSlot,
    account: &AccountKey,
) -> Result<AccountEpochLog, ChainError> {
    let existing = domain
        .archive()
        .read_log_typed::<AccountEpochLog>(slot, account)
        .map_err(ChainError::from)?;

    Ok(existing.unwrap_or_default())
}

/// Seed a member reward for `stake_address` in each of `epochs`.
///
/// The epoch is the one the row is filed under, and the one
/// `/accounts/{stake}/rewards` renders: the merged log wears the stake
/// temporal key, so the rendered label is the key's epoch verbatim.
pub fn seed_reward_logs<D: Domain>(
    domain: &D,
    stake_address: &str,
    pool_id: &str,
    epochs: &[u64],
) -> Result<(), ChainError> {
    let address = Address::from_bech32(stake_address)?;
    let (stake_cred, _) = dolos_cardano::pallas_extras::address_as_stake_cred(&address)
        .ok_or(ChainError::InvalidPoolParams)?;
    let account = AccountKey::from(stake_cred);
    let pool_keyhash =
        pool_keyhash_from_bech32(pool_id).map_err(|_| ChainError::InvalidPoolParams)?;

    let summary = dolos_cardano::eras::load_era_summary::<D>(domain.state())?;
    let writer = domain.archive().start_writer()?;

    for epoch in epochs {
        let slot = summary.epoch_start(*epoch);
        let mut log = account_epoch_row(domain, slot, &account)?;
        log.member_reward = Some(42);
        log.pool_id = Some(pool_keyhash);

        writer
            .write_log_typed(slot, &account, &log)
            .map_err(ChainError::from)?;
    }

    writer.commit().map_err(ChainError::from)?;
    Ok(())
}

/// Seed the stake leg of the merged account-epoch rows for the given epochs.
///
/// Writes one row for `stake_address` and one for a fixed synthetic script
/// credential, both delegated to `pool_id` — two distinct keys so pagination
/// over the epoch's stake distribution is testable. A third credential is
/// seeded with zero stake, which endpoints must exclude (Blockfrost's
/// epoch_stake has no zero-amount rows) and which the ledger must still keep.
pub fn seed_account_stake_logs<D: Domain>(
    domain: &D,
    stake_address: &str,
    pool_id: &str,
    epochs: &[u64],
) -> Result<(), ChainError> {
    let address = Address::from_bech32(stake_address)?;
    let (stake_cred, _) = dolos_cardano::pallas_extras::address_as_stake_cred(&address)
        .ok_or(ChainError::InvalidPoolParams)?;
    let pool_keyhash =
        pool_keyhash_from_bech32(pool_id).map_err(|_| ChainError::InvalidPoolParams)?;

    let extra_cred = StakeCredential::ScriptHash(Hash::from([0xAA; 28]));
    let zero_cred = StakeCredential::ScriptHash(Hash::from([0xBB; 28]));

    let summary = dolos_cardano::eras::load_era_summary::<D>(domain.state())?;
    let writer = domain.archive().start_writer()?;

    for epoch in epochs {
        let slot = summary.epoch_start(*epoch);

        let entries = [
            (&stake_cred, 7_000_000u64),
            (&extra_cred, 3_000_000),
            (&zero_cred, 0),
        ];

        for (credential, amount) in entries {
            let account = AccountKey::from(credential);

            let mut log = account_epoch_row(domain, slot, &account)?;
            log.active_stake = Some(amount);
            log.pool_id = Some(pool_keyhash);

            writer
                .write_log_typed(slot, &account, &log)
                .map_err(ChainError::from)?;
        }
    }

    writer.commit().map_err(ChainError::from)?;
    Ok(())
}

pub fn seed_epoch_logs<D: Domain>(domain: &D, epochs: &[u64]) -> Result<(), ChainError> {
    let summary = dolos_cardano::eras::load_era_summary::<D>(domain.state())?;
    let base = dolos_cardano::load_epoch::<D>(domain.state())?;

    let writer = domain.archive().start_writer()?;

    for epoch in epochs {
        let slot = summary.epoch_start(*epoch);
        let mut state = base.clone();
        state.number = *epoch;
        state.largest_stable_slot = slot;
        writer.write_log_typed(slot, &(), &state)?;
    }

    writer.commit()?;
    Ok(())
}

fn address_with_stake_cred(
    stake_cred: &StakeCredential,
    network: Network,
    payment_hash: Hash<28>,
) -> Vec<u8> {
    let payment = ShelleyPaymentPart::Key(payment_hash);
    let delegation = match stake_cred {
        StakeCredential::AddrKeyhash(hash) => ShelleyDelegationPart::Key(*hash),
        StakeCredential::ScriptHash(hash) => ShelleyDelegationPart::Script(*hash),
    };

    ShelleyAddress::new(network, payment, delegation).to_vec()
}

#[allow(clippy::too_many_arguments)]
fn sample_transaction(
    address: Bytes,
    lovelace: u64,
    tx_hash: Hash<32>,
    policy_id: Hash<28>,
    asset_name: Bytes,
    asset_amount: u64,
    mint_amount: i64,
    ada_only: bool,
    stake_cred: StakeCredential,
    pool_keyhash: Hash<28>,
    pool_relays: Vec<Relay>,
    drep_keyhash: [u8; 28],
    drep_deposit: u64,
    withdrawal_amount: Option<u64>,
    auxiliary_data_hash: Option<Hash<32>>,
    extras: Option<&SyntheticFixtureExtras>,
    gov_actions: Vec<GovAction>,
    voting_procedures: Option<VotingProcedures>,
    extra_certs: Vec<Certificate>,
    proposal_deposit: u64,
    mint_redeemer_cfg: Option<&MintRedeemerConfig>,
    mints: Option<&TxMints>,
    plain: bool,
    extra_outputs: Option<&TxOutputs>,
) -> SyntheticTxSpec {
    let input = TransactionInput {
        transaction_id: tx_hash,
        index: 0,
    };

    // an ADA-only tx mints nothing, so it carries no mint redeemer either
    let (value, mint, redeemer) = if ada_only {
        (Value::Coin(lovelace), None, None)
    } else if let Some(mints) = mints {
        let mut mint: BTreeMap<Hash<28>, BTreeMap<Bytes, NonZeroInt>> = BTreeMap::new();
        let mut output_multiasset: BTreeMap<Hash<28>, BTreeMap<Bytes, PositiveCoin>> =
            BTreeMap::new();

        for (policy, name, amount) in mints {
            let name = Bytes::from(name.as_bytes().to_vec());
            let quantity = NonZeroInt::try_from(*amount).expect("mint amount must be non-zero");
            mint.entry(Hash::from(*policy))
                .or_default()
                .insert(name.clone(), quantity);

            if *amount > 0 {
                let amount = PositiveCoin::try_from(*amount as u64).expect("positive amount");
                output_multiasset
                    .entry(Hash::from(*policy))
                    .or_default()
                    .insert(name, amount);
            }
        }

        let value = if output_multiasset.is_empty() {
            Value::Coin(lovelace)
        } else {
            Value::Multiasset(lovelace, output_multiasset)
        };

        (value, (!mint.is_empty()).then_some(mint), None)
    } else {
        let mint_amount = NonZeroInt::try_from(mint_amount).expect("mint amount must be non-zero");
        let mut mint_assets = BTreeMap::new();
        mint_assets.insert(asset_name.clone(), mint_amount);
        let mut mint = BTreeMap::new();
        mint.insert(policy_id, mint_assets);

        // the opt-in execution mints one extra asset under the redeemer policy
        let redeemer = mint_redeemer_cfg.map(|mr| {
            let policy = Hash::from(mr.policy_id);
            let amount = NonZeroInt::try_from(1).expect("non-zero mint amount");
            mint.entry(policy)
                .or_default()
                .insert(Bytes::from(b"REDEEM".to_vec()), amount);

            let index = mint
                .keys()
                .position(|k| *k == policy)
                .expect("redeemer policy in mint set") as u32;

            mint_redeemer(index)
        });

        let asset_amount =
            PositiveCoin::try_from(asset_amount).expect("asset amount must be non-zero");
        let mut output_assets = BTreeMap::new();
        output_assets.insert(asset_name.clone(), asset_amount);
        let mut output_multiasset = BTreeMap::new();
        output_multiasset.insert(policy_id, output_assets);

        (
            Value::Multiasset(lovelace, output_multiasset),
            Some(mint),
            redeemer,
        )
    };

    let datum_option = extras.map(|extras| KeepRaw::from(DatumOption::Hash(extras.datum_hash)));
    let script_ref = extras.map(|extras| {
        CborWrap(ScriptRef::NativeScript(KeepRaw::from(
            extras.script.clone(),
        )))
    });

    let output = PostAlonzoTransactionOutput {
        address,
        value,
        datum_option,
        script_ref,
    };

    let vrf_keyhash = VrfKeyhash::from([1u8; 32]);
    let pool_owner = AddrKeyhash::from([2u8; 28]);
    let pool_metadata = None;
    let reward_payload = match stake_cred {
        StakeCredential::AddrKeyhash(hash) => StakePayload::Stake(hash),
        StakeCredential::ScriptHash(hash) => StakePayload::Script(hash),
    };
    let reward_account = StakeAddress::new(Network::Testnet, reward_payload);
    let withdrawals = withdrawal_amount
        .map(|amount| BTreeMap::from_iter([(Bytes::from(reward_account.to_vec()), amount)]));

    // `try_from` only fails on an empty vec, which is exactly the no-proposals
    // case the body wants as `None`
    let proposal_procedures = NonEmptySet::try_from(
        gov_actions
            .into_iter()
            .map(|gov_action| ProposalProcedure {
                deposit: proposal_deposit,
                reward_account: Bytes::from(reward_account.to_vec()),
                gov_action,
                anchor: Anchor {
                    // `example.invalid` cannot resolve (RFC 6761). As a result,
                    // a fetch of this anchor always returns a connection error.
                    url: "https://example.invalid/proposal".to_string(),
                    content_hash: Hash::from([6u8; 32]),
                },
            })
            .collect::<Vec<_>>(),
    )
    .ok();
    let pool_cert = Certificate::PoolRegistration {
        operator: pool_keyhash,
        vrf_keyhash,
        pledge: 0,
        cost: 0,
        margin: pallas::ledger::primitives::RationalNumber {
            numerator: 0,
            denominator: 1,
        },
        reward_account: Bytes::from(reward_account.to_vec()),
        pool_owners: Set::from(vec![pool_owner]),
        relays: pool_relays,
        pool_metadata,
    };

    let delegation = Certificate::StakeDelegation(stake_cred.clone(), pool_keyhash);
    let registration = Certificate::StakeRegistration(stake_cred.clone());

    let drep_cred = StakeCredential::AddrKeyhash(AddrKeyhash::from(drep_keyhash));
    let drep_cert = Certificate::RegDRepCert(drep_cred, drep_deposit, None);
    // The stake credential delegates its vote to the DRep in the same tx that
    // registers the DRep.
    let vote_delegation = Certificate::VoteDeleg(stake_cred, DRep::Key(drep_keyhash.into()));

    let mut certificates = if plain {
        vec![]
    } else {
        vec![
            registration,
            delegation,
            pool_cert,
            drep_cert,
            vote_delegation,
        ]
    };
    certificates.extend(extra_certs);

    let certificates = NonEmptySet::try_from(certificates).ok();

    let body =
        TransactionBody {
            inputs: Set::from(vec![input]),
            outputs: std::iter::once(output)
                .chain(extra_outputs.into_iter().flatten().map(|address| {
                    PostAlonzoTransactionOutput {
                        address: Bytes::from(address.clone()),
                        value: Value::Coin(0),
                        datum_option: None,
                        script_ref: None,
                    }
                }))
                .map(|output| TransactionOutput::PostAlonzo(KeepRaw::from(output)))
                .collect(),
            fee: 7,
            ttl: Some(10),
            certificates,
            withdrawals,
            auxiliary_data_hash,
            validity_interval_start: Some(5),
            mint,
            script_data_hash: None,
            collateral: None,
            required_signers: Some(
                NonEmptySet::try_from(vec![AddrKeyhash::from([4u8; 28])])
                    .expect("non-empty required signers"),
            ),
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures,
            proposal_procedures,
            treasury_value: None,
            donation: None,
        };

    let witness_set = WitnessSet {
        vkeywitness: None,
        native_script: None,
        bootstrap_witness: None,
        plutus_v1_script: None,
        plutus_data: extras.map(|extras| {
            KeepRaw::from(
                NonEmptySet::try_from(vec![KeepRaw::from(extras.datum.clone())])
                    .expect("non-empty datum set"),
            )
        }),
        redeemer: redeemer.map(|r| KeepRaw::from(Redeemers::List(vec![r]))),
        plutus_v2_script: extras.map(|extras| {
            NonEmptySet::try_from(vec![extras.plutus_script.clone()])
                .expect("non-empty plutus script set")
        }),
        plutus_v3_script: None,
    };

    SyntheticTxSpec {
        body,
        witness_set,
        valid: true,
    }
}

#[allow(clippy::too_many_arguments)]
fn sample_block(
    block_number: u64,
    slot: u64,
    prev_hash: Option<Hash<32>>,
    tx_specs: Vec<SyntheticTxSpec>,
    aux_data: Option<alonzo::AuxiliaryData>,
) -> (
    pallas::ledger::primitives::conway::Block<'static>,
    Vec<Hash<32>>,
) {
    let header_body = pallas::ledger::primitives::conway::HeaderBody {
        block_number,
        slot,
        prev_hash,
        issuer_vkey: Bytes::from(vec![0x10, 0x11]),
        vrf_vkey: Bytes::from(vec![0x12, 0x13]),
        vrf_result: pallas::ledger::primitives::VrfCert(
            Bytes::from(vec![0x14]),
            Bytes::from(vec![0x15]),
        ),
        block_body_size: 0,
        block_body_hash: Hash::from([0u8; 32]),
        operational_cert: pallas::ledger::primitives::conway::OperationalCert {
            operational_cert_hot_vkey: Bytes::from(vec![0x16]),
            operational_cert_sequence_number: 1,
            operational_cert_kes_period: 0,
            operational_cert_sigma: Bytes::from(vec![0x17]),
        },
        protocol_version: (1, 0),
    };

    let header = pallas::ledger::primitives::conway::Header {
        header_body,
        body_signature: Bytes::from(vec![0x18]),
    };

    let body_hashes: Vec<_> = tx_specs
        .iter()
        .map(|spec| spec.body.compute_hash())
        .collect();

    // stay `None` when every tx is valid: `Some(vec![])` changes the block
    // bytes, and default-config block hashes must not move.
    let invalid_transactions: Vec<u32> = tx_specs
        .iter()
        .enumerate()
        .filter(|(_, spec)| !spec.valid)
        .map(|(idx, _)| idx as u32)
        .collect();
    let invalid_transactions = (!invalid_transactions.is_empty()).then_some(invalid_transactions);

    let block = pallas::ledger::primitives::conway::Block {
        header: KeepRaw::from(header),
        transaction_bodies: tx_specs
            .iter()
            .map(|spec| KeepRaw::from(spec.body.clone()))
            .collect(),
        transaction_witness_sets: tx_specs
            .into_iter()
            .map(|spec| KeepRaw::from(spec.witness_set))
            .collect(),
        auxiliary_data_set: match aux_data {
            Some(aux) => {
                let mut map = BTreeMap::new();
                map.insert(0u32, KeepRaw::from(aux));
                map
            }
            None => BTreeMap::new(),
        },
        invalid_transactions,
    };

    (block, body_hashes)
}

/// A minimal Alonzo block holding one tx that carries the given
/// certificates and mint.
///
/// MIR certificates exist only in pre-Conway eras, and so does a
/// zero-quantity mint entry, so a test that needs one appends this block to a
/// synthetic chain. `input` must name a live UTxO of that chain — the roll
/// pipeline resolves every input it applies. Returns the raw block, its hash
/// and the tx hash.
pub fn sample_alonzo_block(
    block_number: u64,
    slot: u64,
    prev_hash: Option<Hash<32>>,
    input: TransactionInput,
    certificates: Vec<alonzo::Certificate>,
    mint: Option<alonzo::Mint>,
) -> (RawBlock, Hash<32>, Hash<32>) {
    let body = alonzo::TransactionBody {
        inputs: vec![input],
        outputs: vec![],
        fee: 7,
        ttl: None,
        certificates: (!certificates.is_empty()).then_some(certificates),
        withdrawals: None,
        update: None,
        auxiliary_data_hash: None,
        validity_interval_start: None,
        mint,
        script_data_hash: None,
        collateral: None,
        required_signers: None,
        network_id: None,
    };

    let tx_hash = body.compute_hash();

    let header = alonzo::Header {
        header_body: alonzo::HeaderBody {
            block_number,
            slot,
            prev_hash,
            issuer_vkey: Bytes::from(vec![0x10, 0x11]),
            vrf_vkey: Bytes::from(vec![0x12, 0x13]),
            // the nonce evolution reads the eta VRF output, which has to be
            // 32 or 64 bytes
            nonce_vrf: pallas::ledger::primitives::VrfCert(
                Bytes::from(vec![0x14; 32]),
                Bytes::from(vec![0x15]),
            ),
            leader_vrf: pallas::ledger::primitives::VrfCert(
                Bytes::from(vec![0x14; 32]),
                Bytes::from(vec![0x15]),
            ),
            block_body_size: 0,
            block_body_hash: Hash::from([0u8; 32]),
            operational_cert_hot_vkey: Bytes::from(vec![0x16]),
            operational_cert_sequence_number: 1,
            operational_cert_kes_period: 0,
            operational_cert_sigma: Bytes::from(vec![0x17]),
            protocol_major: 6,
            protocol_minor: 0,
        },
        body_signature: Bytes::from(vec![0x18]),
    };

    let block_hash = header.compute_hash();

    let witness_set = alonzo::WitnessSet {
        vkeywitness: None,
        native_script: None,
        bootstrap_witness: None,
        plutus_script: None,
        plutus_data: None,
        redeemer: None,
    };

    let block = alonzo::Block {
        header: KeepRaw::from(header),
        transaction_bodies: vec![KeepRaw::from(body)],
        transaction_witness_sets: vec![KeepRaw::from(witness_set)],
        auxiliary_data_set: BTreeMap::new(),
        invalid_transactions: None,
    };

    let wrapper = (5, block);
    let raw = Arc::new(minicbor::to_vec(wrapper).expect("failed to encode alonzo block"));

    (raw, block_hash, tx_hash)
}

fn pool_keyhash_from_bech32(pool_id: &str) -> Result<Hash<28>, bech32::Error> {
    let (_hrp, data, _variant) = bech32::decode(pool_id)?;
    let raw = Vec::<u8>::from_base32(&data).map_err(|_| bech32::Error::InvalidData(0))?;
    let bytes: [u8; 28] = raw
        .as_slice()
        .try_into()
        .map_err(|_| bech32::Error::InvalidLength)?;
    Ok(Hash::from(bytes))
}

fn pool_id_from_keyhash(hash: Hash<28>) -> String {
    bech32::encode("pool", hash.as_ref().to_base32(), bech32::Variant::Bech32)
        .expect("failed to encode pool id")
}

fn drep_id_from_keyhash(hash: Hash<28>) -> String {
    let mut payload = Vec::with_capacity(29);
    payload.push(0b00100010);
    payload.extend_from_slice(hash.as_ref());
    bech32::encode("drep", payload.to_base32(), Variant::Bech32).expect("failed to encode drep id")
}

fn keyhash_from_pubkey(pubkey: &[u8]) -> Hash<28> {
    let mut hasher = Hasher::<224>::new();
    hasher.input(pubkey);
    hasher.finalize()
}

fn build_submit_tx_cbor(
    input: TxoRef,
    input_amount: u64,
    output_amount: u64,
    output_address: Vec<u8>,
    signing_key: &SecretKeyExtended,
) -> Vec<u8> {
    let input = TransactionInput {
        transaction_id: input.0,
        index: input.1.into(),
    };

    let output = PostAlonzoTransactionOutput {
        address: Bytes::from(output_address),
        value: Value::Coin(output_amount),
        datum_option: None,
        script_ref: None,
    };

    let fee = input_amount
        .checked_sub(output_amount)
        .expect("submit output exceeds input");
    let fee = fee.max(200_000);

    let body = TransactionBody {
        inputs: Set::from(vec![input]),
        outputs: vec![TransactionOutput::PostAlonzo(KeepRaw::from(output))],
        fee,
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
        voting_procedures: None,
        proposal_procedures: None,
        treasury_value: None,
        donation: None,
    };

    let body_cbor = minicbor::to_vec(&body).expect("failed to encode submit body");
    let body_hash = Hasher::<256>::hash(&body_cbor);
    let body_keep = minicbor::decode::<KeepRaw<'_, TransactionBody<'_>>>(&body_cbor)
        .expect("failed to decode submit body")
        .to_owned();
    let signature = signing_key.sign(body_hash.as_ref());
    let vkey_witness = pallas::ledger::primitives::alonzo::VKeyWitness {
        vkey: Bytes::from(signing_key.public_key().as_ref().to_vec()),
        signature: Bytes::from(signature.as_ref().to_vec()),
    };
    let witness_set = pallas::ledger::primitives::conway::WitnessSet {
        vkeywitness: Some(
            NonEmptySet::try_from(vec![vkey_witness]).expect("non-empty vkeywitness"),
        ),
        native_script: None,
        bootstrap_witness: None,
        plutus_v1_script: None,
        plutus_data: None,
        redeemer: None,
        plutus_v2_script: None,
        plutus_v3_script: None,
    };

    let tx = pallas::ledger::primitives::conway::Tx {
        transaction_body: body_keep,
        transaction_witness_set: KeepRaw::from(witness_set),
        success: true,
        auxiliary_data: Nullable::Null,
    };

    minicbor::to_vec(tx).expect("failed to encode submit tx")
}

/// Put `body`'s own inputs up as its collateral, returning `amount` to
/// `address`.
fn add_collateral_return(body: &mut TransactionBody<'static>, address: &[u8], amount: u64) {
    let inputs: Vec<_> = body.inputs.iter().cloned().collect();
    body.collateral = Some(NonEmptySet::try_from(inputs).expect("a tx spends an input"));
    body.collateral_return = Some(TransactionOutput::PostAlonzo(KeepRaw::from(
        PostAlonzoTransactionOutput {
            address: Bytes::from(address.to_vec()),
            value: Value::Coin(amount),
            datum_option: None,
            script_ref: None,
        },
    )));
}

/// A phase-2-invalid (`success: false`) Conway tx. It has no regular outputs;
/// the only output it produces is the collateral return. Collateral returns
/// are indexed after the regular outputs, so here it sits at index 0. Use it
/// to inject phase-2-invalid txs into scenarios that exercise collateral
/// handling.
pub fn build_phase2_invalid_tx_cbor(
    input: TxoRef,
    collateral: TxoRef,
    collateral_return_address: impl Into<crate::TestAddress>,
    collateral_return_amount: u64,
) -> Vec<u8> {
    let input = TransactionInput {
        transaction_id: input.0,
        index: input.1.into(),
    };

    let collateral = TransactionInput {
        transaction_id: collateral.0,
        index: collateral.1.into(),
    };

    let collateral_return = PostAlonzoTransactionOutput {
        address: Bytes::from(collateral_return_address.into().to_bytes()),
        value: Value::Coin(collateral_return_amount),
        datum_option: None,
        script_ref: None,
    };

    let body = TransactionBody {
        inputs: Set::from(vec![input]),
        outputs: vec![],
        fee: 200_000,
        ttl: None,
        certificates: None,
        withdrawals: None,
        auxiliary_data_hash: None,
        validity_interval_start: None,
        mint: None,
        script_data_hash: None,
        collateral: Some(NonEmptySet::try_from(vec![collateral]).expect("non-empty collateral")),
        required_signers: None,
        network_id: None,
        collateral_return: Some(TransactionOutput::PostAlonzo(KeepRaw::from(
            collateral_return,
        ))),
        total_collateral: Some(500_000),
        reference_inputs: None,
        voting_procedures: None,
        proposal_procedures: None,
        treasury_value: None,
        donation: None,
    };

    let body_cbor = minicbor::to_vec(&body).expect("failed to encode phase-2-invalid tx body");
    let body_keep = minicbor::decode::<KeepRaw<'_, TransactionBody<'_>>>(&body_cbor)
        .expect("failed to decode phase-2-invalid tx body")
        .to_owned();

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

    let tx = pallas::ledger::primitives::conway::Tx {
        transaction_body: body_keep,
        transaction_witness_set: KeepRaw::from(witness_set),
        success: false,
        auxiliary_data: Nullable::Null,
    };

    minicbor::to_vec(tx).expect("failed to encode phase-2-invalid tx")
}

#[cfg(test)]
mod tests {

    use pallas::ledger::traverse::MultiEraBlock;

    use super::*;

    #[test]
    fn synthetic_block_decodes() {
        let (blocks, vectors, _cfg) = build_synthetic_blocks(SyntheticBlockConfig::default());
        let block = blocks.first().expect("missing synthetic block");
        let raw = block.as_ref();
        let block = MultiEraBlock::decode(raw).expect("failed to decode synthetic block");
        let label: u64 = vectors
            .metadata_label
            .parse()
            .expect("invalid metadata label");
        let txs = block.txs();
        let found = txs.iter().any(|tx| tx.metadata().find(label).is_some());
        assert!(found, "synthetic metadata label was not found in block");
    }

    #[test]
    fn default_config_carries_no_redeemers() {
        let (blocks, vectors, _cfg) = build_synthetic_blocks(SyntheticBlockConfig::default());

        assert!(vectors.redeemers.is_none());

        for raw in &blocks {
            let block = MultiEraBlock::decode(raw).expect("failed to decode synthetic block");
            for tx in block.txs() {
                assert!(tx.is_valid());
                assert!(tx.redeemers().is_empty());
            }
        }
    }

    #[test]
    fn mint_redeemer_config_executes_the_policy() {
        let cfg = SyntheticBlockConfig {
            mint_redeemer: Some(MintRedeemerConfig {
                include_invalid_tx: true,
                ..Default::default()
            }),
            ..Default::default()
        };

        let (blocks, vectors, _cfg) = build_synthetic_blocks(cfg);
        let redeemers = vectors.redeemers.as_ref().expect("redeemer vectors");
        assert_eq!(redeemers.tx_hashes.len(), blocks.len());

        let script_hash = Hash::<28>::from(
            hex::decode(&redeemers.script_hash)
                .expect("script hash hex")
                .as_slice(),
        );

        for (raw, expected_hash) in blocks.iter().zip(&redeemers.tx_hashes) {
            let block = MultiEraBlock::decode(raw).expect("failed to decode synthetic block");
            let txs = block.txs();
            let tx = &txs[0];

            assert_eq!(tx.hash().to_string(), *expected_hash);
            assert!(tx.is_valid());

            let tx_redeemers = tx.redeemers();
            assert_eq!(tx_redeemers.len(), 1);
            assert_eq!(tx_redeemers[0].index(), redeemers.redeemer_index);

            // a mint redeemer resolves from the tx body alone
            let resolved = dolos_cardano::pallas_extras::redeemer_script_hash(
                tx,
                &tx_redeemers[0],
                &mut |_| Ok::<_, ()>(None),
            )
            .expect("resolution failed");
            assert_eq!(resolved, Some(script_hash));
        }

        // the first block carries the phase-2-invalid execution as its last tx
        let invalid_hash = redeemers.invalid_tx_hash.as_ref().expect("invalid tx hash");
        let block = MultiEraBlock::decode(&blocks[0]).expect("failed to decode synthetic block");
        let txs = block.txs();
        let invalid_tx = txs.last().expect("missing invalid tx");

        assert_eq!(invalid_tx.hash().to_string(), *invalid_hash);
        assert!(!invalid_tx.is_valid());
        assert_eq!(invalid_tx.redeemers().len(), 1);
    }
}
