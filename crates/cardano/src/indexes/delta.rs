//! Cardano-specific index delta builder.
//!
//! This module provides `CardanoIndexDeltaBuilder` for constructing the two
//! index halves from Cardano block data: the live-UTxO tags
//! (`UtxoIndexDelta`, written through the state store) and the archive
//! entries (one `ArchiveIndexDelta` per block, written through the archive
//! store).

use dolos_core::{
    keys, ArchiveIndexDelta, BlockSlot, Tag, TagDimension, TxoRef, UtxoIndexDelta, UtxoMap,
    UtxoPosition, UtxoSetDelta, UtxoValue,
};
use pallas::{
    codec::minicbor,
    ledger::{
        addresses::Address,
        primitives::{
            alonzo::InstantaneousRewardTarget,
            conway::{DatumOption, Voter, VotingProcedures},
        },
        traverse::{MultiEraCert, MultiEraInput, MultiEraOutput, MultiEraTx, MultiEraValue},
    },
};

use super::dimensions::{archive, utxo};
use crate::{model::ProposalKey, pallas_extras};

/// Builder for constructing index deltas from Cardano block data.
///
/// This builder accumulates index tags as blocks are processed and produces
/// the live-UTxO half (a `UtxoIndexDelta`, for `StateWriter::apply_utxo_tags`)
/// and the archive half (the `ArchiveIndexDelta`s, for
/// `ArchiveWriter::apply_index`). Where the cursor lands is the committing
/// writer's business, not the builder's.
///
/// # Example
///
/// ```ignore
/// let mut builder = CardanoIndexDeltaBuilder::new();
///
/// // Start processing a block
/// builder.start_block(slot, block_hash, Some(block_number));
///
/// // Add tags as block is traversed
/// builder.add_tx_hash(tx_hash);
/// builder.add_address(&address);
/// builder.add_produced_utxo(txo_ref, Some(position), &output);
///
/// // Take both halves
/// let (utxo_tags, archive) = builder.into_parts();
/// ```
#[derive(Default)]
pub struct CardanoIndexDeltaBuilder {
    utxo: UtxoIndexDelta,
    archive: Vec<ArchiveIndexDelta>,
}

impl CardanoIndexDeltaBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    // ============ UTxO Operations ============

    /// Add a produced UTxO to the delta.
    ///
    /// Extracts tags from the output (address, assets) and adds them to the
    /// UTxO filter delta for insertion, ordered by `position`.
    pub fn add_produced_utxo(
        &mut self,
        txo_ref: TxoRef,
        position: Option<UtxoPosition>,
        output: &MultiEraOutput,
    ) {
        self.utxo
            .produced
            .push((txo_ref, position, utxo_tags(output)));
    }

    /// Add a consumed UTxO to the delta.
    ///
    /// Extracts tags from the output (address, assets) and adds them to the
    /// UTxO filter delta for removal, at `position`.
    pub fn add_consumed_utxo(
        &mut self,
        txo_ref: TxoRef,
        position: Option<UtxoPosition>,
        output: &MultiEraOutput,
    ) {
        self.utxo
            .consumed
            .push((txo_ref, position, utxo_tags(output)));
    }

    // ============ Archive Block Operations ============

    /// Start a new block in the archive delta.
    ///
    /// Must be called before adding block-level tags.
    pub fn start_block(&mut self, slot: BlockSlot, block_hash: Vec<u8>, number: Option<u64>) {
        self.archive.push(ArchiveIndexDelta {
            slot,
            block_hash,
            block_number: number,
            tx_hashes: Vec::new(),
            tags: Vec::new(),
        });
    }

    /// Get mutable reference to the current block delta.
    fn current_block(&mut self) -> &mut ArchiveIndexDelta {
        self.archive
            .last_mut()
            .expect("must call start_block before adding tags")
    }

    /// Add a transaction hash to the current block.
    pub fn add_tx_hash(&mut self, hash: Vec<u8>) {
        self.current_block().tx_hashes.push(hash);
    }

    /// Add address tags to the current block.
    pub fn add_address(&mut self, addr: &Address) {
        let block = self.current_block();
        match addr {
            Address::Shelley(x) => {
                block.tags.push(Tag::new(archive::ADDRESS, x.to_vec()));
                block
                    .tags
                    .push(Tag::new(archive::PAYMENT, x.payment().to_vec()));
                if let Some(stake) = pallas_extras::shelley_address_to_stake_address(x) {
                    block.tags.push(Tag::new(archive::STAKE, stake.to_vec()));
                }
            }
            Address::Stake(x) => {
                block.tags.push(Tag::new(archive::ADDRESS, x.to_vec()));
                block.tags.push(Tag::new(archive::STAKE, x.to_vec()));
            }
            Address::Byron(x) => {
                block.tags.push(Tag::new(archive::ADDRESS, x.to_vec()));
            }
        }
    }

    /// Add asset tags to the current block.
    pub fn add_assets(&mut self, assets: &MultiEraValue) {
        let block = self.current_block();
        for ma in assets.assets() {
            block
                .tags
                .push(Tag::new(archive::POLICY, ma.policy().to_vec()));
            for asset in ma.assets() {
                let mut subject = asset.policy().to_vec();
                subject.extend(asset.name());
                block.tags.push(Tag::new(archive::ASSET, subject));
            }
        }
    }

    /// Add a datum tag to the current block.
    pub fn add_datum(&mut self, datum: &DatumOption) {
        let hash = match datum {
            DatumOption::Hash(hash) => hash.to_vec(),
            DatumOption::Data(data) => {
                use pallas::ledger::traverse::OriginalHash;
                data.original_hash().to_vec()
            }
        };
        self.current_block()
            .tags
            .push(Tag::new(archive::DATUM, hash));
    }

    /// Add a datum hash directly to the current block.
    pub fn add_datum_hash(&mut self, hash: Vec<u8>) {
        self.current_block()
            .tags
            .push(Tag::new(archive::DATUM, hash));
    }

    /// Add a spent TxO reference to the current block.
    pub fn add_spent_input(&mut self, input: &MultiEraInput) {
        let txo_ref: TxoRef = input.into();
        let bytes: Vec<u8> = txo_ref.into();
        self.current_block()
            .tags
            .push(Tag::new(archive::SPENT_TXO, bytes));
    }

    /// Add a script hash to the current block.
    pub fn add_script_hash(&mut self, hash: Vec<u8>) {
        self.current_block()
            .tags
            .push(Tag::new(archive::SCRIPT, hash));
    }

    /// Add the hash of a script that a redeemer executed to the current
    /// block.
    pub fn add_redeemer_script(&mut self, hash: Vec<u8>) {
        self.current_block()
            .tags
            .push(Tag::new(archive::SCRIPT_REDEEMERS, hash));
    }

    /// Tag the current block with every script a valid `tx` carries outside
    /// the outputs it produces: the witnesses, the auxiliary data and the
    /// collateral return. A phase-2-invalid tx gets none.
    ///
    /// With the produced outputs' reference scripts, tagged with them (see
    /// [`utxo_tags`]), the `script` tag marks exactly what `/scripts` counts
    /// (`roll::scripts::tx_script_hashes`), and a script's first tag is the
    /// block its staged row names.
    pub fn add_tx_scripts(&mut self, tx: &MultiEraTx) {
        use pallas::ledger::traverse::ComputeHash as _;

        if !tx.is_valid() {
            return;
        }

        for script in tx.multi_era_native_scripts() {
            self.add_script_hash(script.hash().to_vec());
        }
        for script in tx.plutus_v1_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }
        for script in tx.plutus_v2_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }
        for script in tx.plutus_v3_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }
        for script in tx.plutus_v4_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }

        for script in tx.multi_era_aux_native_scripts_with_bytes() {
            self.add_script_hash(script.hash().to_vec());
        }
        for script in tx.aux_plutus_v1_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }
        for script in tx.aux_plutus_v2_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }
        for script in tx.aux_plutus_v3_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }
        for script in tx.aux_plutus_v4_scripts() {
            self.add_script_hash(script.compute_hash().to_vec());
        }

        // a phase-2-invalid tx produces its collateral return, which is tagged
        // with the other outputs it produces
        let collateral_return = tx.collateral_return();
        let collateral_script_ref = collateral_return
            .as_ref()
            .and_then(|x| x.multi_era_script_ref());

        if let Some(script_ref) = collateral_script_ref {
            self.add_script_hash(script_ref.hash().to_vec());
        }
    }

    /// Add certificate tags to the current block.
    pub fn add_cert(&mut self, cert: &MultiEraCert) {
        if let Some(cred) = pallas_extras::cert_as_stake_registration(cert) {
            let bytes = minicbor::to_vec(&cred).unwrap();
            self.current_block()
                .tags
                .push(Tag::new(archive::ACCOUNT_CERTS, bytes));
        }

        if let Some(cred) = pallas_extras::cert_as_stake_deregistration(cert) {
            let bytes = minicbor::to_vec(&cred).unwrap();
            self.current_block()
                .tags
                .push(Tag::new(archive::ACCOUNT_CERTS, bytes));
        }

        if let Some(deleg) = pallas_extras::cert_as_stake_delegation(cert) {
            let bytes = minicbor::to_vec(&deleg.delegator).unwrap();
            self.current_block()
                .tags
                .push(Tag::new(archive::ACCOUNT_CERTS, bytes));
        }

        // A MIR certificate pays stake credentials from the reserves or the
        // treasury, so it is account activity like the stake certificates
        // above. The MIR form that only moves funds between reserves and
        // treasury pays no account and produces no tag.
        if let Some(mir) = pallas_extras::cert_as_mir_certificate(cert) {
            if let InstantaneousRewardTarget::StakeCredentials(targets) = mir.target {
                for cred in targets.keys() {
                    let bytes = minicbor::to_vec(cred).unwrap();
                    self.current_block()
                        .tags
                        .push(Tag::new(archive::ACCOUNT_CERTS, bytes));
                }
            }
        }

        if let Some(cert) = pallas_extras::cert_as_pool_registration(cert) {
            self.current_block()
                .tags
                .push(Tag::new(archive::POOL_CERTS, cert.operator.to_vec()));
        }

        if let Some(cert) = pallas_extras::cert_as_pool_retirement(cert) {
            self.current_block()
                .tags
                .push(Tag::new(archive::POOL_CERTS, cert.operator.to_vec()));
        }

        let drep = pallas_extras::cert_as_drep_registration(cert)
            .map(|x| x.cred)
            .or_else(|| pallas_extras::cert_as_drep_unregistration(cert).map(|x| x.cred))
            .or_else(|| pallas_extras::cert_as_drep_update(cert));

        if let Some(cred) = drep {
            self.current_block().tags.push(Tag::new(
                archive::DREP_CERTS,
                pallas_extras::drep_id_bytes(&cred),
            ));
        }

        let cold = pallas_extras::cert_as_committee_auth(cert)
            .map(|x| x.cold)
            .or_else(|| pallas_extras::cert_as_committee_resign(cert).map(|x| x.cold));

        if let Some(cred) = cold {
            self.current_block().tags.push(Tag::new(
                archive::COMMITTEE_CERTS,
                pallas_extras::committee_cold_id_bytes(&cred),
            ));
        }
    }

    /// Add withdrawal tags to the current block.
    pub fn add_withdrawal(&mut self, account: &[u8]) {
        self.current_block()
            .tags
            .push(Tag::new(archive::ACCOUNT_WITHDRAWALS, account.to_vec()));
    }

    /// Tag the current block with the pool that minted it.
    pub fn add_block_issuer(&mut self, vkey: &[u8]) {
        use pallas::crypto::hash::Hasher;

        // The same derivation as the minted-block counter uses, so the
        // tag key equals the `PoolState` entity key.
        let operator = Hasher::<224>::hash(vkey);

        self.current_block()
            .tags
            .push(Tag::new(archive::POOL_BLOCKS, operator.to_vec()));
    }

    /// Tag the current block with the voters and the actions of a
    /// transaction's votes.
    ///
    /// A voter or action already tagged in this block is not tagged again, so
    /// a block holding many votes of one voter carries its tag once.
    pub fn add_votes(&mut self, procedures: &VotingProcedures) {
        for (voter, ballot) in procedures {
            self.add_vote_tag(archive::VOTER_VOTES, pallas_extras::voter_id_bytes(voter));

            if matches!(
                voter,
                Voter::ConstitutionalCommitteeKey(_) | Voter::ConstitutionalCommitteeScript(_)
            ) {
                self.add_vote_tag(
                    archive::COMMITTEE_VOTES,
                    archive::COMMITTEE_VOTES_KEY.to_vec(),
                );
            }

            for action in ballot.keys() {
                let key = ProposalKey::new(action.transaction_id, action.action_index);
                self.add_vote_tag(archive::ACTION_VOTES, keys::encode(&key).to_vec());
            }
        }
    }

    fn add_vote_tag(&mut self, dimension: TagDimension, key: Vec<u8>) {
        let block = self.current_block();

        let tagged = block
            .tags
            .iter()
            .any(|tag| tag.dimension == dimension && tag.key == key);

        if !tagged {
            block.tags.push(Tag::new(dimension, key));
        }
    }

    /// Add a metadata label to the current block.
    pub fn add_metadata_label(&mut self, label: u64) {
        self.current_block()
            .tags
            .push(Tag::new(archive::METADATA, label.to_be_bytes().to_vec()));
    }

    /// Index all archive entries for a single block.
    ///
    /// Calls `start_block`, then iterates all transactions adding
    /// tx hashes, metadata, consumed inputs (with resolved UTxO lookups),
    /// produced outputs (with script refs), witness scripts/datums, certs,
    /// redeemers, and governance votes.
    ///
    /// Input-derived tags follow validity: a transaction is tagged by what it
    /// consumes (`MultiEraTx::consumes`) and produces (`MultiEraTx::produces`),
    /// so a phase-2-invalid one contributes its collateral and collateral
    /// return, never its ordinary inputs. That is the set dependency loading
    /// resolves, so every input looked up here is in `resolved_inputs` however
    /// the blocks were split into work batches, and a map holding more than
    /// that set changes nothing. It is also the set db-sync records as an
    /// invalid transaction's inputs, which Blockfrost's address and UTxO
    /// queries read.
    pub fn index_block(
        &mut self,
        block: &pallas::ledger::traverse::MultiEraBlock<'_>,
        resolved_inputs: &std::collections::HashMap<TxoRef, crate::OwnedMultiEraOutput>,
    ) {
        use pallas::ledger::traverse::{ComputeHash as _, OriginalHash as _};

        // An epoch-boundary block reports the previous main block's number, so
        // it gets no `block_num` entry of its own; its hash is still indexed.
        let number = match block {
            pallas::ledger::traverse::MultiEraBlock::EpochBoundary(_) => None,
            _ => Some(block.number()),
        };

        self.start_block(block.slot(), block.hash().to_vec(), number);

        // Byron blocks carry no issuer key, so they stay untagged.
        if let Some(vkey) = block.header().issuer_vkey() {
            self.add_block_issuer(vkey);
        }

        for (_, tx) in pallas_extras::block_ledger_txs(block) {
            self.add_tx_hash(tx.hash().to_vec());

            for (label, _) in tx.metadata().collect::<Vec<_>>() {
                self.add_metadata_label(label);
            }

            let consumes = tx.consumes();
            let consumed: Vec<TxoRef> = consumes.iter().map(TxoRef::from).collect();

            for (input, txo_ref) in consumes.iter().zip(&consumed) {
                self.add_spent_input(input);

                if let Some(resolved) = resolved_inputs.get(txo_ref) {
                    resolved.with_dependent(|_, output| {
                        if let Ok(addr) = output.address() {
                            self.add_address(&addr);
                        }
                        self.add_assets(&output.value());
                        if let Some(datum) = output.datum() {
                            self.add_datum(&datum);
                        }
                    });
                }
            }

            for (_, output) in tx.produces() {
                if let Ok(addr) = output.address() {
                    self.add_address(&addr);
                }
                self.add_assets(&output.value());
                if let Some(datum) = output.datum() {
                    self.add_datum(&datum);
                }

                if let Some(script_ref) = output.multi_era_script_ref() {
                    self.add_script_hash(script_ref.hash().to_vec());
                }
            }

            self.add_tx_scripts(&tx);

            for datum in tx.plutus_data() {
                self.add_datum_hash(datum.original_hash().to_vec());
            }

            for cert in tx.certs() {
                self.add_cert(&cert);
            }

            for (account, _) in tx.withdrawals().collect::<Vec<_>>() {
                self.add_withdrawal(account);
            }

            for redeemer in tx.redeemers() {
                self.add_datum_hash(redeemer.data().compute_hash().to_vec());
            }

            // tags are candidates, not response rows: a phase-2-failed tx's
            // redeemers get tagged, and the Blockfrost rule (db-sync stores
            // no redeemers for failed txs) stays a query-time filter. A spend
            // redeemer names an ordinary input, so it resolves only when that
            // input is consumed: a failed tx's spend redeemers stay untagged,
            // whatever else the batch loaded.
            for redeemer in tx.redeemers() {
                let resolved =
                    crate::pallas_extras::redeemer_script_hash(&tx, &redeemer, &mut |input| {
                        let txo_ref: TxoRef = input.into();
                        if !consumed.contains(&txo_ref) {
                            return Ok::<_, std::convert::Infallible>(None);
                        }
                        let address = resolved_inputs.get(&txo_ref).and_then(|resolved| {
                            resolved.with_dependent(|_, output| output.address().ok())
                        });
                        Ok(address)
                    });

                let Ok(Some(hash)) = resolved else {
                    continue;
                };

                self.add_redeemer_script(hash.to_vec());
            }

            // Votes in phase-2-invalid txs are tagged too; readers skip them.
            if let Some(procedures) = tx.voting_procedures() {
                self.add_votes(procedures);
            }
        }
    }

    /// Build the archive half: one delta per block started.
    ///
    /// Any live-UTxO tags added to the builder are dropped; a caller that
    /// wants both halves takes them with [`Self::into_parts`].
    pub fn build(self) -> Vec<ArchiveIndexDelta> {
        self.archive
    }

    /// Take both halves: the live-UTxO tags and the archive deltas.
    pub fn into_parts(self) -> (UtxoIndexDelta, Vec<ArchiveIndexDelta>) {
        (self.utxo, self.archive)
    }

    /// Get a reference to the UTxO delta (for inspection/testing).
    pub fn utxo_delta(&self) -> &UtxoIndexDelta {
        &self.utxo
    }

    /// Get a reference to the archive deltas (for inspection/testing).
    pub fn archive_deltas(&self) -> &[ArchiveIndexDelta] {
        &self.archive
    }

    // ============ Batch UTxO Operations (for genesis/import) ============

    /// Add produced UTxOs from a map of stored values.
    ///
    /// This is used for genesis bootstrap, bulk imports and WAL replay, where
    /// UTxOs are provided as stored values rather than parsed block outputs.
    /// Each value's position orders its tags. An output that does not decode
    /// gets no tags, as on the block path.
    pub fn add_produced_utxos(&mut self, utxos: &UtxoMap) {
        for (txo_ref, value) in utxos {
            if let Some(tags) = Self::extract_tags_from_value(value) {
                self.utxo
                    .produced
                    .push((txo_ref.clone(), value.position(), tags));
            }
        }
    }

    /// Add consumed UTxOs from a map of stored values.
    pub fn add_consumed_utxos(&mut self, utxos: &UtxoMap) {
        for (txo_ref, value) in utxos {
            if let Some(tags) = Self::extract_tags_from_value(value) {
                self.utxo
                    .consumed
                    .push((txo_ref.clone(), value.position(), tags));
            }
        }
    }

    /// Add the tag changes a `UtxoSetDelta` implies, in the reading
    /// `StateWriter::apply_utxoset` gives it: produced and recovered refs gain
    /// their tags, consumed and undone refs lose them.
    pub fn add_utxo_tags_from_delta(&mut self, utxo_delta: &UtxoSetDelta) {
        self.add_produced_utxos(&utxo_delta.produced_utxo);
        self.add_produced_utxos(&utxo_delta.recovered_stxi);
        self.add_consumed_utxos(&utxo_delta.consumed_utxo);
        self.add_consumed_utxos(&utxo_delta.undone_utxo);
    }

    /// Extract UTxO filter tags from a stored value.
    fn extract_tags_from_value(value: &UtxoValue) -> Option<Vec<Tag>> {
        let output = MultiEraOutput::try_from(value).ok()?;
        Some(utxo_tags(&output))
    }
}

/// The live-UTxO tags of an output: its address, payment and stake
/// credentials, policies, assets and reference script.
///
/// The one derivation every tag write uses, so a check of the tags against the
/// UTxO set derives them the same way.
pub fn utxo_tags(output: &MultiEraOutput) -> Vec<Tag> {
    let mut tags = Vec::new();

    // Address tags
    if let Ok(addr) = output.address() {
        match addr {
            Address::Shelley(x) => {
                tags.push(Tag::new(utxo::ADDRESS, x.to_vec()));
                tags.push(Tag::new(utxo::PAYMENT, x.payment().to_vec()));
                if let Some(stake) = pallas_extras::shelley_address_to_stake_address(&x) {
                    tags.push(Tag::new(utxo::STAKE, stake.to_vec()));
                }
            }
            Address::Stake(x) => {
                tags.push(Tag::new(utxo::ADDRESS, x.to_vec()));
                tags.push(Tag::new(utxo::STAKE, x.to_vec()));
            }
            Address::Byron(x) => {
                tags.push(Tag::new(utxo::ADDRESS, x.to_vec()));
            }
        }
    }

    // Asset tags
    for ma in output.value().assets() {
        tags.push(Tag::new(utxo::POLICY, ma.policy().to_vec()));
        for asset in ma.assets() {
            let mut subject = asset.policy().to_vec();
            subject.extend(asset.name());
            tags.push(Tag::new(utxo::ASSET, subject));
        }
    }

    // Reference script tag
    if let Some(script_ref) = output.multi_era_script_ref() {
        tags.push(Tag::new(utxo::SCRIPT_REF, script_ref.hash().to_vec()));
    }

    tags
}

/// The live-UTxO tag changes a `UtxoSetDelta` implies.
///
/// Pairs with `StateWriter::apply_utxoset`: every ref that delta puts into the
/// set (produced, recovered) gains its tags, every ref it takes out (consumed,
/// undone) loses them, so applying both through one writer keeps the tags a
/// projection of the set. Used by genesis, WAL replay, the epoch-boundary
/// AVVM deletion and the snapshot restore.
pub fn utxo_index_delta_from_utxo_delta(utxo_delta: &UtxoSetDelta) -> UtxoIndexDelta {
    let mut builder = CardanoIndexDeltaBuilder::new();
    builder.add_utxo_tags_from_delta(utxo_delta);
    builder.into_parts().0
}

#[cfg(test)]
mod tests {
    use super::*;
    use pallas::crypto::hash::Hash;
    use pallas::ledger::addresses::{
        Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
    };
    use pallas::ledger::primitives::conway::{GovActionId, Vote, VotingProcedure};
    use std::collections::BTreeSet;
    use std::sync::Arc;

    fn test_shelley_address() -> Address {
        Address::Shelley(ShelleyAddress::new(
            Network::Testnet,
            ShelleyPaymentPart::Key([1; 28].as_slice().into()),
            ShelleyDelegationPart::Key([2; 28].as_slice().into()),
        ))
    }

    #[test]
    fn test_builder_basic() {
        let mut builder = CardanoIndexDeltaBuilder::new();

        builder.start_block(100, vec![0; 32], Some(50));
        builder.add_tx_hash(vec![1; 32]);
        builder.add_address(&test_shelley_address());

        let archive = builder.build();

        assert_eq!(archive.len(), 1);
        assert_eq!(archive[0].slot, 100);
        assert_eq!(archive[0].block_number, Some(50));
        assert_eq!(archive[0].tx_hashes.len(), 1);
        // Shelley address produces 3 tags: full, payment, stake
        assert_eq!(archive[0].tags.len(), 3);
    }

    /// An output that carries a reference script gets a `script_ref` tag whose
    /// key is the script's on-chain hash.
    #[test]
    fn reference_script_output_gets_script_ref_tag() {
        use pallas::codec::minicbor;
        use pallas::codec::utils::{CborWrap, KeepRaw};
        use pallas::crypto::hash::Hasher;
        use pallas::ledger::primitives::conway::{PostAlonzoTransactionOutput, ScriptRef, Value};
        use pallas::ledger::traverse::{Era, MultiEraOutput};

        let script = pallas::ledger::primitives::alonzo::NativeScript::InvalidHereafter(500_000);

        let output = PostAlonzoTransactionOutput {
            address: test_shelley_address().to_vec().into(),
            value: Value::Coin(1_000_000),
            datum_option: None,
            script_ref: Some(CborWrap(ScriptRef::NativeScript(KeepRaw::from(
                script.clone(),
            )))),
        };

        let cbor = minicbor::to_vec(&output).unwrap();
        let output = MultiEraOutput::decode(Era::Conway, &cbor).unwrap();

        let tags = utxo_tags(&output);

        // Native scripts hash their CBOR behind a leading 0x00 language tag.
        let script_cbor = minicbor::to_vec(&script).unwrap();
        let expected = Hasher::<224>::hash_tagged(&script_cbor, 0);

        let tag = tags
            .iter()
            .find(|tag| tag.dimension == utxo::SCRIPT_REF)
            .expect("output with a reference script must produce a script_ref tag");

        assert_eq!(tag.key, expected.to_vec());
    }

    /// A MIR certificate tags every stake credential it pays, keyed the same
    /// way the other account certs are; a pot-to-pot move tags nothing.
    #[test]
    fn mir_certificate_tags_target_accounts() {
        use pallas::ledger::primitives::alonzo::{
            Certificate, InstantaneousRewardSource, MoveInstantaneousReward,
        };
        use pallas::ledger::primitives::StakeCredential;
        use std::borrow::Cow;
        use std::collections::BTreeMap;

        let key_cred = StakeCredential::AddrKeyhash(Hash::new([0x55; 28]));
        let script_cred = StakeCredential::ScriptHash(Hash::new([0x66; 28]));

        let mir = |target| {
            let cert = Certificate::MoveInstantaneousRewardsCert(MoveInstantaneousReward {
                source: InstantaneousRewardSource::Reserves,
                target,
            });

            let mut builder = CardanoIndexDeltaBuilder::new();
            builder.start_block(100, vec![0; 32], Some(50));
            builder.add_cert(&MultiEraCert::AlonzoCompatible(Box::new(Cow::Owned(cert))));
            builder.build().remove(0).tags
        };

        let tags = mir(InstantaneousRewardTarget::StakeCredentials(BTreeMap::from(
            [(key_cred.clone(), 3i64), (script_cred.clone(), -1i64)],
        )));

        let keys: Vec<_> = tags
            .iter()
            .filter(|tag| tag.dimension == archive::ACCOUNT_CERTS)
            .map(|tag| tag.key.clone())
            .collect();

        // pallas orders credentials the way the ledger does: script first
        assert_eq!(
            keys,
            [
                minicbor::to_vec(&script_cred).unwrap(),
                minicbor::to_vec(&key_cred).unwrap(),
            ]
        );

        let tags = mir(InstantaneousRewardTarget::OtherAccountingPot(5));
        assert!(tags.is_empty());
    }

    /// A script that only the auxiliary data carries is tagged like a
    /// witness: the registry lists it, so its blocks are tagged like any
    /// other carrier's.
    #[test]
    fn auxiliary_scripts_get_script_tags() {
        use pallas::codec::minicbor;
        use pallas::codec::utils::{Bytes, KeepRaw, Nullable};
        use pallas::ledger::primitives::{
            alonzo::{AuxiliaryData, NativeScript, PostAlonzoAuxiliaryData},
            conway::{TransactionBody, TransactionInput, Tx, WitnessSet},
            PlutusScript, Set,
        };
        use pallas::ledger::traverse::{ComputeHash as _, MultiEraTx};

        let native = NativeScript::InvalidBefore(9);
        let plutus = PlutusScript::<1>(Bytes::from(vec![0x46, 0x01, 0x00, 0x00, 0x22, 0x26, 0x01]));

        let body = TransactionBody {
            inputs: Set::from(vec![TransactionInput {
                transaction_id: [1u8; 32].into(),
                index: 0,
            }]),
            outputs: vec![],
            fee: 200_000,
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

        let body = minicbor::to_vec(&body).unwrap();
        let body = minicbor::decode::<KeepRaw<'_, TransactionBody<'_>>>(&body)
            .unwrap()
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

        let tx = Tx {
            transaction_body: body,
            transaction_witness_set: KeepRaw::from(witness_set),
            success: true,
            auxiliary_data: Nullable::Some(KeepRaw::from(AuxiliaryData::PostAlonzo(
                PostAlonzoAuxiliaryData {
                    metadata: None,
                    native_scripts: Some(vec![native.clone()]),
                    plutus_scripts: Some(vec![plutus.clone()]),
                },
            ))),
        };

        let cbor = minicbor::to_vec(tx).unwrap();
        let tx = MultiEraTx::decode(&cbor).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.start_block(1, vec![0xaa; 32], Some(1));
        builder.add_tx_scripts(&tx);

        let archive = builder.build();
        let scripts: Vec<&[u8]> = archive
            .iter()
            .flat_map(|block| block.tags.iter())
            .filter(|tag| tag.dimension == archive::SCRIPT)
            .map(|tag| tag.key.as_slice())
            .collect();

        assert_eq!(
            scripts,
            vec![
                native.compute_hash().as_slice(),
                plutus.compute_hash().as_slice()
            ]
        );
    }

    /// Every script `/scripts` counts a valid tx for, past the reference
    /// scripts of the outputs it produces, gets a tag: the collateral return's,
    /// the witnesses' and the auxiliary data's, an auxiliary native script
    /// under the hash of its bytes as written.
    #[test]
    fn every_listed_script_outside_the_outputs_gets_a_script_tag() {
        use pallas::ledger::traverse::MultiEraTx;

        let (tx, listed) = crate::roll::scripts::tests::every_place();
        let produced = tx.outputs.len();
        let cbor = tx.cbor();
        let tx = MultiEraTx::decode(&cbor).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.start_block(1, vec![0xaa; 32], Some(1));
        builder.add_tx_scripts(&tx);

        let mut tagged: Vec<Vec<u8>> = builder
            .build()
            .iter()
            .flat_map(|block| block.tags.iter())
            .filter(|tag| tag.dimension == archive::SCRIPT)
            .map(|tag| tag.key.clone())
            .collect();
        tagged.sort();

        let mut expected: Vec<Vec<u8>> = listed[produced..].iter().map(|x| x.to_vec()).collect();
        expected.sort();

        assert_eq!(tagged, expected);
    }

    /// The `script` tags of a tx, with the reference scripts of the outputs
    /// it produces, are exactly the scripts `/scripts` counts for it, valid or
    /// not: an invalid tx's witnesses and auxiliary scripts get no tag, so the
    /// first tag is the first counted carrier.
    #[test]
    fn script_tags_follow_phase_2_validity() {
        use pallas::ledger::traverse::MultiEraTx;
        use std::collections::BTreeSet;

        for valid in [true, false] {
            let (mut tx, _) = crate::roll::scripts::tests::every_place();
            tx.success = valid;
            let cbor = tx.cbor();
            let tx = MultiEraTx::decode(&cbor).unwrap();

            let mut builder = CardanoIndexDeltaBuilder::new();
            builder.start_block(1, vec![0xaa; 32], Some(1));
            builder.add_tx_scripts(&tx);

            for (_, output) in tx.produces() {
                if let Some(script_ref) = output.multi_era_script_ref() {
                    builder.add_script_hash(script_ref.hash().to_vec());
                }
            }

            let tagged: BTreeSet<Vec<u8>> = builder
                .build()
                .iter()
                .flat_map(|block| block.tags.iter())
                .filter(|tag| tag.dimension == archive::SCRIPT)
                .map(|tag| tag.key.clone())
                .collect();

            let counted: BTreeSet<Vec<u8>> = crate::roll::scripts::tx_script_hashes(&tx)
                .iter()
                .map(|x| x.to_vec())
                .collect();

            assert_eq!(tagged, counted, "valid: {valid}");
        }
    }

    /// Drive every tag-producing method on the builder once.
    ///
    /// This is the producer side of the registry: what a block turns into.
    /// Kept as one function so the completeness check below and any future
    /// caller see the same set.
    fn tag_every_dimension(builder: &mut CardanoIndexDeltaBuilder) {
        use pallas::ledger::primitives::{
            alonzo::TransactionInput,
            conway::{Certificate, Value},
            StakeCredential,
        };
        use pallas::ledger::traverse::{MultiEraCert, MultiEraInput, MultiEraValue};
        use std::borrow::Cow;
        use std::collections::BTreeMap;

        builder.start_block(100, vec![0; 32], Some(50));
        builder.add_tx_hash(vec![1; 32]);

        // ADDRESS, PAYMENT, STAKE
        builder.add_address(&test_shelley_address());

        // POLICY, ASSET
        let mut names = BTreeMap::new();
        names.insert(
            vec![0xaa; 4].into(),
            1u64.try_into().expect("1 is a positive coin"),
        );
        let mut multiasset = BTreeMap::new();
        multiasset.insert(Hash::new([0x11; 28]), names);
        let value = Value::Multiasset(0, multiasset);
        builder.add_assets(&MultiEraValue::Conway(Cow::Owned(value)));

        // DATUM
        builder.add_datum_hash(vec![0x22; 32]);

        // SPENT_TXO
        let input = TransactionInput {
            transaction_id: Hash::new([0x33; 32]),
            index: 0,
        };
        builder.add_spent_input(&MultiEraInput::from_alonzo_compatible(&input));

        // SCRIPT
        builder.add_script_hash(vec![0x44; 28]);

        // SCRIPT_REDEEMERS
        builder.add_redeemer_script(vec![0x88; 28]);

        // ACCOUNT_CERTS
        let registration =
            Certificate::StakeRegistration(StakeCredential::AddrKeyhash(Hash::new([0x55; 28])));
        builder.add_cert(&MultiEraCert::Conway(Box::new(Cow::Owned(registration))));

        // POOL_CERTS
        let retirement = Certificate::PoolRetirement(Hash::new([0x66; 28]), 42);
        builder.add_cert(&MultiEraCert::Conway(Box::new(Cow::Owned(retirement))));

        // ACCOUNT_WITHDRAWALS
        builder.add_withdrawal(&[0x77; 29]);

        // METADATA
        builder.add_metadata_label(674);

        // DREP_CERTS
        let drep_update =
            Certificate::UpdateDRepCert(StakeCredential::AddrKeyhash(Hash::new([0x88; 28])), None);
        builder.add_cert(&MultiEraCert::Conway(Box::new(Cow::Owned(drep_update))));

        let committee_auth = Certificate::AuthCommitteeHot(
            StakeCredential::AddrKeyhash(Hash::new([0x99; 28])),
            StakeCredential::ScriptHash(Hash::new([0xaa; 28])),
        );
        builder.add_cert(&MultiEraCert::Conway(Box::new(Cow::Owned(committee_auth))));
        builder.add_votes(&BTreeMap::from([(
            Voter::ConstitutionalCommitteeKey(Hash::new([0xaa; 28])),
            BTreeMap::from([(gov_action(0xbb, 0), voting_procedure(Vote::Yes))]),
        )]));

        // POOL_BLOCKS
        builder.add_block_issuer(&[0x88; 32]);

        // VOTER_VOTES, ACTION_VOTES
        builder.add_votes(&BTreeMap::from([(
            pallas::ledger::primitives::conway::Voter::StakePoolKey(Hash::new([0x99; 28])),
            BTreeMap::from([(gov_action(0xaa, 0), voting_procedure(Vote::Yes))]),
        )]));
    }

    fn gov_action(tx: u8, index: u32) -> GovActionId {
        GovActionId {
            transaction_id: Hash::new([tx; 32]),
            action_index: index,
        }
    }

    fn voting_procedure(vote: Vote) -> VotingProcedure {
        VotingProcedure { vote, anchor: None }
    }

    fn sorted_keys(block: &ArchiveIndexDelta, dimension: TagDimension) -> Vec<Vec<u8>> {
        let mut keys: Vec<Vec<u8>> = block
            .tags
            .iter()
            .filter(|tag| tag.dimension == dimension)
            .map(|tag| tag.key.clone())
            .collect();

        keys.sort();
        keys
    }

    /// Every vote tags its block by voter and by action, once per key. DRep
    /// voters are keyed by their CIP-129 DRep id, committee voters by their
    /// CIP-129 committee-hot id and pools by their pool hash; actions by their
    /// proposal entity key. A re-vote in the same block adds no tag, and one
    /// in a later block tags that block.
    #[test]
    fn votes_tag_voters_and_actions() {
        use pallas::ledger::primitives::conway::Voter;
        use pallas::ledger::traverse::MultiEraBlock;
        use std::collections::BTreeMap;

        let drep = Voter::DRepKey(Hash::new([0x01; 28]));
        let committee = Voter::ConstitutionalCommitteeScript(Hash::new([0x02; 28]));
        let pool = Voter::StakePoolKey(Hash::new([0x03; 28]));

        // The DRep votes on two actions in one tx.
        let mut body = empty_tx_body();
        body.voting_procedures = Some(BTreeMap::from([
            (
                drep.clone(),
                BTreeMap::from([
                    (gov_action(0xa0, 0), voting_procedure(Vote::Yes)),
                    (gov_action(0xa0, 1), voting_procedure(Vote::No)),
                ]),
            ),
            (
                committee,
                BTreeMap::from([(gov_action(0xa0, 0), voting_procedure(Vote::Yes))]),
            ),
            (
                pool,
                BTreeMap::from([(gov_action(0xa0, 1), voting_procedure(Vote::Abstain))]),
            ),
        ]));

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_tx(100, body, None, true);
        let block = MultiEraBlock::decode(&raw).unwrap();

        let revote = BTreeMap::from([(
            drep,
            BTreeMap::from([(gov_action(0xa0, 0), voting_procedure(Vote::No))]),
        )]);

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &std::collections::HashMap::new());

        // a later tx of the same block
        builder.add_votes(&revote);

        builder.start_block(101, vec![1; 32], Some(51));
        builder.add_votes(&revote);

        let archive = builder.build();

        let drep_id = [&[0x22u8][..], &[0x01; 28]].concat();
        let committee_id = [&[0x03u8][..], &[0x02; 28]].concat();
        let pool_id = vec![0x03; 28];

        // the whole 36-byte proposal key
        let first = keys::encode(&ProposalKey::new(Hash::new([0xa0; 32]), 0)).to_vec();
        let second = keys::encode(&ProposalKey::new(Hash::new([0xa0; 32]), 1)).to_vec();
        assert_eq!(first.len(), 36);

        let mut voters = vec![drep_id.clone(), committee_id, pool_id];
        voters.sort();
        let mut actions = vec![first.clone(), second];
        actions.sort();

        assert_eq!(sorted_keys(&archive[0], archive::VOTER_VOTES), voters);
        assert_eq!(sorted_keys(&archive[0], archive::ACTION_VOTES), actions);

        assert_eq!(sorted_keys(&archive[1], archive::VOTER_VOTES), [drep_id]);
        assert_eq!(sorted_keys(&archive[1], archive::ACTION_VOTES), [first]);
    }

    /// Every DRep certificate kind tags the DRep under its CIP-129 id bytes,
    /// the key that the endpoint parses from a `drep1…` id. A key and a script
    /// credential with the same hash get different keys.
    #[test]
    fn drep_certificates_tag_the_cip129_drep_id() {
        use crate::model::DRepKey;
        use pallas::ledger::primitives::{
            conway::{Certificate, DRep},
            StakeCredential,
        };
        use std::borrow::Cow;

        let hash = Hash::new([0x99; 28]);
        let key = StakeCredential::AddrKeyhash(hash);
        let script = StakeCredential::ScriptHash(hash);

        let certs = [
            Certificate::RegDRepCert(key.clone(), 500, None),
            Certificate::UnRegDRepCert(key, 500),
            Certificate::UpdateDRepCert(script, None),
        ];

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.start_block(100, vec![0; 32], Some(50));

        for cert in certs {
            builder.add_cert(&MultiEraCert::Conway(Box::new(Cow::Owned(cert))));
        }

        let keys: Vec<Vec<u8>> = builder
            .build()
            .remove(0)
            .tags
            .into_iter()
            .filter(|tag| tag.dimension == archive::DREP_CERTS)
            .map(|tag| tag.key)
            .collect();

        let key_id = [&[0x22u8][..], hash.as_slice()].concat();
        let script_id = [&[0x23u8][..], hash.as_slice()].concat();

        assert_eq!(keys, [key_id.clone(), key_id.clone(), script_id]);

        // the same bytes the dreps namespace keys its entities by
        assert_eq!(
            keys::encode(&DRepKey::from(&DRep::Key(hash))).as_slice(),
            key_id.as_slice()
        );
    }

    #[test]
    fn committee_certificates_tag_the_cip129_cold_id() {
        use pallas::ledger::primitives::{conway::Certificate, StakeCredential};
        use std::borrow::Cow;

        let hash = Hash::new([0x99; 28]);
        let key = StakeCredential::AddrKeyhash(hash);
        let script = StakeCredential::ScriptHash(hash);
        let hot = StakeCredential::AddrKeyhash(Hash::new([0xaa; 28]));
        let certs = [
            Certificate::AuthCommitteeHot(key.clone(), hot.clone()),
            Certificate::ResignCommitteeCold(key, None),
            Certificate::AuthCommitteeHot(script.clone(), hot),
            Certificate::ResignCommitteeCold(script, None),
            Certificate::UpdateDRepCert(StakeCredential::AddrKeyhash(hash), None),
            Certificate::StakeRegistration(StakeCredential::AddrKeyhash(hash)),
        ];

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.start_block(100, vec![0; 32], Some(50));

        for cert in certs {
            builder.add_cert(&MultiEraCert::Conway(Box::new(Cow::Owned(cert))));
        }

        let archive = builder.build();
        let key_id = [&[0x12u8][..], hash.as_slice()].concat();
        let script_id = [&[0x13u8][..], hash.as_slice()].concat();

        assert_eq!(
            sorted_keys(&archive[0], archive::COMMITTEE_CERTS),
            [key_id.clone(), key_id, script_id.clone(), script_id]
        );
    }

    #[test]
    fn committee_votes_tag_once_per_block_and_exclude_dreps_and_pools() {
        use pallas::ledger::traverse::MultiEraBlock;
        use std::collections::BTreeMap;

        let ballot = BTreeMap::from([
            (gov_action(0xa0, 0), voting_procedure(Vote::Yes)),
            (gov_action(0xa0, 1), voting_procedure(Vote::No)),
        ]);
        let committees = BTreeMap::from([
            (
                Voter::ConstitutionalCommitteeKey(Hash::new([0x01; 28])),
                ballot.clone(),
            ),
            (
                Voter::ConstitutionalCommitteeScript(Hash::new([0x02; 28])),
                ballot.clone(),
            ),
        ]);
        let other_voters = BTreeMap::from([
            (Voter::DRepKey(Hash::new([0x03; 28])), ballot.clone()),
            (Voter::DRepScript(Hash::new([0x04; 28])), ballot.clone()),
            (Voter::StakePoolKey(Hash::new([0x05; 28])), ballot),
        ]);
        let mut body = empty_tx_body();
        body.voting_procedures = Some(committees.clone());
        let mut other_body = empty_tx_body();
        other_body.voting_procedures = Some(other_voters);

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_txs(
            100,
            vec![
                (body.clone(), true),
                (body, true),
                (other_body.clone(), true),
            ],
            None,
        );
        let block = MultiEraBlock::decode(&raw).unwrap();
        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &std::collections::HashMap::new());

        let (_, other_raw) =
            dolos_testing::blocks::make_conway_block_with_tx(101, other_body, None, true);
        let other_block = MultiEraBlock::decode(&other_raw).unwrap();
        builder.index_block(&other_block, &std::collections::HashMap::new());

        for (index, (voter, ballot)) in committees.into_iter().enumerate() {
            builder.start_block(102 + index as u64, vec![0; 32], None);
            builder.add_votes(&BTreeMap::from([(voter, ballot)]));
        }

        let archive = builder.build();
        assert_eq!(
            sorted_keys(&archive[0], archive::COMMITTEE_VOTES),
            [b"committee".to_vec()]
        );
        assert_eq!(sorted_keys(&archive[0], archive::VOTER_VOTES).len(), 5);
        assert_eq!(sorted_keys(&archive[0], archive::ACTION_VOTES).len(), 2);
        assert!(sorted_keys(&archive[1], archive::COMMITTEE_VOTES).is_empty());
        assert_eq!(sorted_keys(&archive[1], archive::VOTER_VOTES).len(), 3);
        for block in &archive[2..] {
            assert_eq!(
                sorted_keys(block, archive::COMMITTEE_VOTES),
                [b"committee".to_vec()]
            );
        }
    }

    #[test]
    fn invalid_transactions_keep_committee_certificate_and_vote_candidates() {
        use pallas::codec::utils::NonEmptySet;
        use pallas::ledger::primitives::{conway::Certificate, StakeCredential};
        use pallas::ledger::traverse::MultiEraBlock;
        use std::collections::BTreeMap;

        let hash = Hash::new([0x99; 28]);
        let key = StakeCredential::AddrKeyhash(hash);
        let script = StakeCredential::ScriptHash(hash);
        let hot = StakeCredential::AddrKeyhash(Hash::new([0xaa; 28]));
        let mut body = empty_tx_body();
        body.certificates = Some(
            NonEmptySet::try_from(vec![
                Certificate::AuthCommitteeHot(key.clone(), hot.clone()),
                Certificate::ResignCommitteeCold(key, None),
                Certificate::AuthCommitteeHot(script.clone(), hot),
                Certificate::ResignCommitteeCold(script, None),
            ])
            .unwrap(),
        );
        let ballot = BTreeMap::from([(gov_action(0xbb, 0), voting_procedure(Vote::Yes))]);
        body.voting_procedures = Some(BTreeMap::from([
            (
                Voter::ConstitutionalCommitteeKey(Hash::new([0xaa; 28])),
                ballot.clone(),
            ),
            (
                Voter::ConstitutionalCommitteeScript(Hash::new([0xaa; 28])),
                ballot,
            ),
        ]));

        for valid in [true, false] {
            let (_, raw) =
                dolos_testing::blocks::make_conway_block_with_tx(100, body.clone(), None, valid);
            let block = MultiEraBlock::decode(&raw).unwrap();
            assert_eq!(block.txs()[0].is_valid(), valid);
            let mut builder = CardanoIndexDeltaBuilder::new();
            builder.index_block(&block, &std::collections::HashMap::new());
            let archive = builder.build();
            let key_id = [&[0x12u8][..], hash.as_slice()].concat();
            let script_id = [&[0x13u8][..], hash.as_slice()].concat();

            assert_eq!(
                sorted_keys(&archive[0], archive::COMMITTEE_CERTS),
                [key_id.clone(), key_id, script_id.clone(), script_id]
            );
            assert_eq!(
                sorted_keys(&archive[0], archive::COMMITTEE_VOTES),
                [b"committee".to_vec()]
            );
            assert_eq!(
                sorted_keys(&archive[0], archive::VOTER_VOTES),
                [
                    [&[0x02u8][..], &[0xaa; 28]].concat(),
                    [&[0x03u8][..], &[0xaa; 28]].concat(),
                ]
            );
            assert_eq!(
                sorted_keys(&archive[0], archive::ACTION_VOTES),
                [keys::encode(&ProposalKey::new(Hash::new([0xbb; 32]), 0)).to_vec()]
            );
        }
    }

    /// The dimension registry has to hold every dimension this builder emits.
    ///
    /// `archive::ALL` drives every bulk traversal of archive tags — index
    /// stores keep a hash of the dimension name, not the name, so the set is
    /// not discoverable from disk. A dimension produced here and missing there
    /// does not fail: it silently stops being exported, and a snapshot built
    /// from the traversal is quietly incomplete.
    ///
    /// The reverse direction is checked too. Without it the test could stop
    /// covering a dimension — by a builder method losing its call above — and
    /// still pass, which is the same blind spot one step removed.
    #[test]
    fn every_produced_dimension_is_registered() {
        let mut builder = CardanoIndexDeltaBuilder::new();
        tag_every_dimension(&mut builder);

        let archive = builder.build();

        let produced: BTreeSet<&str> = archive
            .iter()
            .flat_map(|block| block.tags.iter())
            .map(|tag| tag.dimension)
            .collect();

        let registered: BTreeSet<&str> = archive::ALL.iter().copied().collect();

        assert!(
            produced.is_subset(&registered),
            "these dimensions are produced but not in archive::ALL, so they \
             would silently stop being exported: {:?}",
            &produced - &registered,
        );

        assert_eq!(
            produced,
            registered,
            "every registered dimension must be exercised here, otherwise this \
             test stops covering the ones it misses: {:?} are unexercised",
            &registered - &produced,
        );
    }

    /// A minimal Conway body, so a block carries one transaction and nothing
    /// else that produces tags.
    fn empty_tx_body() -> pallas::ledger::primitives::conway::TransactionBody<'static> {
        use pallas::codec::utils::Set;

        pallas::ledger::primitives::conway::TransactionBody {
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
            voting_procedures: None,
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
        }
    }

    /// A block is tagged under the pool that minted it. The tag key is the
    /// hash of the issuer key, which is the pool id.
    #[test]
    fn index_block_tags_the_issuer_pool() {
        use pallas::crypto::hash::Hasher;
        use pallas::ledger::traverse::MultiEraBlock;

        let (_, raw) =
            dolos_testing::blocks::make_conway_block_with_tx(100, empty_tx_body(), None, true);
        let block = MultiEraBlock::decode(&raw).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &std::collections::HashMap::new());

        let archive = builder.build();
        assert_eq!(archive.len(), 1);

        let tags: Vec<&Tag> = archive[0]
            .tags
            .iter()
            .filter(|tag| tag.dimension == archive::POOL_BLOCKS)
            .collect();

        assert_eq!(tags.len(), 1);
        assert_eq!(tags[0].key, Hasher::<224>::hash(&[0x10, 0x11]).to_vec());
    }

    /// Byron blocks carry no issuer key, so they stay untagged.
    #[test]
    fn index_block_skips_byron_issuer() {
        use pallas::ledger::traverse::MultiEraBlock;

        let (_, raw) = dolos_testing::blocks::make_byron_ebb(1, Hash::new([0x00; 32]));
        let block = MultiEraBlock::decode(&raw).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &std::collections::HashMap::new());

        let archive = builder.build();
        assert_eq!(archive.len(), 1);

        assert!(archive[0]
            .tags
            .iter()
            .all(|tag| tag.dimension != archive::POOL_BLOCKS));
    }

    /// An EBB reports the previous main block's number, so it must not claim
    /// that number in the `block_num` index; main blocks of every era,
    /// Byron's included, keep their own.
    #[test]
    fn index_block_gives_ebb_no_block_number() {
        use pallas::ledger::traverse::MultiEraBlock;

        let (_, raw) = dolos_testing::blocks::make_byron_block(0, 21_599, 6, Hash::new([0x00; 32]));
        let byron = MultiEraBlock::decode(&raw).unwrap();

        let (_, raw) = dolos_testing::blocks::make_byron_ebb(1, Hash::new([0x00; 32]));
        let ebb = MultiEraBlock::decode(&raw).unwrap();

        let (_, raw) = dolos_testing::blocks::make_conway_block_with_prev(30_000, None, 7);
        let conway = MultiEraBlock::decode(&raw).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&byron, &std::collections::HashMap::new());
        builder.index_block(&ebb, &std::collections::HashMap::new());
        builder.index_block(&conway, &std::collections::HashMap::new());

        let archive = builder.build();
        assert_eq!(archive.len(), 3);

        assert_eq!(archive[0].block_number, Some(6));
        assert_eq!(archive[1].block_number, None);
        assert_eq!(archive[1].block_hash, ebb.hash().to_vec());
        assert_eq!(archive[2].block_number, Some(7));
    }

    /// One live tag key as the stores order it: dimension, lookup key, the
    /// creation position's tag order, ref.
    type TagKey = (
        TagDimension,
        Vec<u8>,
        [u8; dolos_core::TAG_ORDER_LEN],
        TxoRef,
    );

    fn tag_keys(
        entries: &[(TxoRef, Option<UtxoPosition>, Vec<Tag>)],
    ) -> impl Iterator<Item = TagKey> + '_ {
        entries.iter().flat_map(|(txo, position, tags)| {
            tags.iter().map(move |tag| {
                (
                    tag.dimension,
                    tag.key.clone(),
                    UtxoPosition::tag_order(*position),
                    txo.clone(),
                )
            })
        })
    }

    /// What `apply_utxo_tags` does to the stored keys.
    fn apply(keys: &mut BTreeSet<TagKey>, delta: &UtxoIndexDelta) {
        keys.extend(tag_keys(&delta.produced));
        for key in tag_keys(&delta.consumed) {
            keys.remove(&key);
        }
    }

    /// What `undo_utxo_tags` does to the stored keys: consumed entries come
    /// back first, so an output its own block spent ends up removed.
    fn undo(keys: &mut BTreeSet<TagKey>, delta: &UtxoIndexDelta) {
        keys.extend(tag_keys(&delta.consumed));
        for key in tag_keys(&delta.produced) {
            keys.remove(&key);
        }
    }

    fn value(address: dolos_testing::TestAddress, position: Option<(u64, u16)>) -> Arc<UtxoValue> {
        let output = dolos_testing::utxo_with_value(
            address,
            pallas::ledger::primitives::conway::Value::Coin(2_000_000),
        );
        let position = position.map(|(slot, tx_index)| UtxoPosition::new(slot, tx_index));

        Arc::new(UtxoValue::new(output, position))
    }

    fn map(entries: &[(TxoRef, Arc<UtxoValue>)]) -> UtxoMap {
        entries.iter().cloned().collect()
    }

    /// Produce, consume, roll a block back and recover its inputs: the tag keys
    /// the deltas leave behind are the keys rebuilt from the UTxO set that
    /// remains, creation positions included, so a spent or recovered UTxO is
    /// removed and restored under the key it was written with.
    #[test]
    fn tag_keys_through_a_cycle_equal_the_keys_rebuilt_from_the_set() {
        use dolos_testing::TestAddress::{Alice, Bob};

        let txo = |n: u8, idx: u32| TxoRef(Hash::from([n; 32]), idx);

        let genesis = UtxoSetDelta {
            produced_utxo: map(&[
                (txo(0, 0), value(Alice, None)),
                (txo(0, 1), value(Bob, None)),
            ]),
            ..Default::default()
        };

        let block_a = UtxoSetDelta {
            consumed_utxo: map(&[(txo(0, 0), value(Alice, None))]),
            produced_utxo: map(&[
                (txo(10, 0), value(Bob, Some((10, 0)))),
                (txo(11, 0), value(Alice, Some((10, 1)))),
                (txo(11, 1), value(Bob, Some((10, 1)))),
            ]),
            ..Default::default()
        };

        // its second tx spends an output of its first, so that output is both
        // produced and consumed, as `compute_apply_delta` names it
        let block_b = UtxoSetDelta {
            consumed_utxo: map(&[
                (txo(11, 1), value(Bob, Some((10, 1)))),
                (txo(20, 1), value(Alice, Some((20, 0)))),
            ]),
            produced_utxo: map(&[
                (txo(20, 0), value(Bob, Some((20, 0)))),
                (txo(20, 1), value(Alice, Some((20, 0)))),
                (txo(21, 0), value(Alice, Some((20, 1)))),
            ]),
            ..Default::default()
        };

        // the rollback of block B, as `compute_undo_delta` names it
        let undo_b = UtxoSetDelta {
            undone_utxo: block_b.produced_utxo.clone(),
            recovered_stxi: block_b.consumed_utxo.clone(),
            ..Default::default()
        };

        let mut keys = BTreeSet::new();
        let mut set = UtxoMap::new();

        for delta in [&genesis, &block_a, &block_b] {
            apply(&mut keys, &utxo_index_delta_from_utxo_delta(delta));

            set.extend(delta.produced_utxo.clone());
            for txo in delta.consumed_utxo.keys() {
                set.remove(txo);
            }
        }

        // `compute_undo` builds the rollback's tags the way the block put them
        // in, and `undo_utxo_tags` inverts them
        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.add_produced_utxos(&undo_b.undone_utxo);
        builder.add_consumed_utxos(&undo_b.recovered_stxi);
        undo(&mut keys, &builder.into_parts().0);

        // what `apply_utxoset` does with a rollback: recovered UTxOs are put
        // back before undone ones are deleted
        set.extend(undo_b.recovered_stxi.clone());
        for txo in undo_b.undone_utxo.keys() {
            set.remove(txo);
        }

        let rebuilt = utxo_index_delta_from_utxo_delta(&UtxoSetDelta {
            produced_utxo: set,
            ..Default::default()
        });
        let rebuilt: BTreeSet<TagKey> = tag_keys(&rebuilt.produced).collect();

        assert!(!rebuilt.is_empty());
        assert_eq!(keys, rebuilt);

        // the recovered UTxO is back under its original position
        assert!(keys
            .iter()
            .any(|(_, _, order, txo)| *txo == TxoRef(Hash::from([11; 32]), 1)
                && *order == UtxoPosition::tag_order(Some(UtxoPosition::new(10, 1)))));

        // and the output block B spent itself left no key behind
        let spent_in_block = txo(20, 1);
        assert!(keys.iter().all(|(_, _, _, key)| *key != spent_in_block));
    }

    #[test]
    fn dijkstra_script_and_utxo_tags_match_script_hashes() {
        use pallas::ledger::traverse::{Era, MultiEraBlock};
        use std::collections::BTreeSet;

        let fixture = crate::roll::scripts::tests::dijkstra_script_tx();
        let tx = MultiEraTx::decode_for_era(Era::Dijkstra, &fixture.cbor).unwrap();

        let (_, block_cbor) = dolos_testing::blocks::make_dijkstra_block_with_raw_txs(
            100,
            1,
            None,
            &[&fixture.cbor],
            false,
            None,
        );
        let block = MultiEraBlock::decode(&block_cbor).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &std::collections::HashMap::new());

        for (_, output) in tx.produces() {
            let out_tags = utxo_tags(&output);
            assert!(out_tags
                .iter()
                .any(|t| t.dimension == utxo::SCRIPT_REF && t.key == fixture.ref_v4.to_vec()));
        }

        let tagged: BTreeSet<Vec<u8>> = builder
            .build()
            .iter()
            .flat_map(|block| block.tags.iter())
            .filter(|tag| tag.dimension == archive::SCRIPT)
            .map(|tag| tag.key.clone())
            .collect();

        for expected in [
            fixture.ref_v4,
            fixture.wit_v4,
            fixture.wit_native,
            fixture.aux_native,
            fixture.aux_v2,
            fixture.aux_v3,
            fixture.aux_v4,
        ] {
            assert!(
                tagged.contains(expected.as_slice()),
                "missing archive::SCRIPT tag for {expected}"
            );
        }

        let counted: BTreeSet<Vec<u8>> = crate::roll::scripts::tx_script_hashes(&tx)
            .iter()
            .map(|x| x.to_vec())
            .collect();

        assert_eq!(tagged, counted);
    }

    #[test]
    fn dijkstra_guarding_redeemer_tags_script_redeemers() {
        use pallas::{
            codec::utils::{Int, KeepRaw, MaybeIndefArray, Nullable},
            ledger::{
                primitives::{dijkstra, BigInt, ExUnits, PlutusData, StakeCredential},
                traverse::MultiEraBlock,
            },
        };
        use std::collections::BTreeMap;

        let script = Hash::from([0xCCu8; 28]);
        let body = dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![]),
            outputs: MaybeIndefArray::Def(vec![]),
            fee: 0,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: None,
            script_data_hash: None,
            collateral: None,
            guards: Some(dijkstra::Guards::Credentials(
                dijkstra::NonEmptySet::from_vec(vec![StakeCredential::ScriptHash(script)]).unwrap(),
            )),
            network_id: None,
            collateral_return: None,
            total_collateral: None,
            reference_inputs: None,
            voting_procedures: None,
            proposal_procedures: None,
            treasury_value: None,
            donation: None,
            sub_transactions: None,
            required_top_level_guards: None,
            direct_deposits: None,
            account_balance_intervals: None,
            starting_account_balance_intervals: None,
        };

        let redeemers = BTreeMap::from_iter([(
            dijkstra::RedeemersKey {
                tag: dijkstra::RedeemerTag::Guarding,
                index: 0,
            },
            dijkstra::RedeemersValue {
                data: PlutusData::BigInt(BigInt::Int(Int::from(0))),
                ex_units: ExUnits { mem: 1, steps: 1 },
            },
        )]);

        let witness_set = dijkstra::WitnessSet {
            vkeywitness: None,
            native_script: None,
            bootstrap_witness: None,
            plutus_v1_script: None,
            plutus_data: None,
            redeemer: Some(KeepRaw::from(dijkstra::Redeemers(redeemers))),
            plutus_v2_script: None,
            plutus_v3_script: None,
            plutus_v4_script: None,
        };

        let body_cbor = minicbor::to_vec(&body).unwrap();
        let body = minicbor::decode::<KeepRaw<'_, dijkstra::TransactionBody<'_>>>(&body_cbor)
            .unwrap()
            .to_owned();
        let tx_cbor = minicbor::to_vec(dijkstra::BlockTransaction {
            transaction_body: body,
            transaction_witness_set: KeepRaw::from(witness_set),
            auxiliary_data: Nullable::Null,
            success: true,
        })
        .unwrap();

        let (_, block_cbor) = dolos_testing::blocks::make_dijkstra_block_with_raw_txs(
            100,
            1,
            None,
            &[&tx_cbor],
            false,
            None,
        );
        let block = MultiEraBlock::decode(&block_cbor).unwrap();

        let mut builder = CardanoIndexDeltaBuilder::new();
        builder.index_block(&block, &std::collections::HashMap::new());
        let archive_deltas = builder.build();

        assert!(archive_deltas[0]
            .tags
            .iter()
            .any(|tag| tag.dimension == archive::SCRIPT_REDEEMERS && tag.key == script.to_vec()));
    }
}
