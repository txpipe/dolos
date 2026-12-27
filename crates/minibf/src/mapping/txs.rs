use axum::http::StatusCode;
use futures::future::join_all;
use itertools::Itertools;
use pallas::{
    codec::{
        minicbor,
        utils::{Bytes, Nullable},
    },
    crypto::hash::Hash,
    ledger::{
        addresses::{Address, Network},
        primitives::{
            alonzo::{self, Certificate as AlonzoCert},
            conway::{Certificate as ConwayCert, DatumOption},
            Epoch, ExUnitPrices, StakeCredential,
        },
        traverse::{
            ComputeHash, Era, MultiEraBlock, MultiEraCert, MultiEraInput, MultiEraOutput,
            MultiEraRedeemer, MultiEraRedeemerTag, MultiEraTx, OriginalHash,
        },
    },
};
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    ops::Deref,
};

use blockfrost_openapi::models::{
    tx_content::TxContent,
    tx_content_cbor::TxContentCbor,
    tx_content_delegations_inner::TxContentDelegationsInner,
    tx_content_metadata_cbor_inner::TxContentMetadataCborInner,
    tx_content_mirs_inner::{Pot, TxContentMirsInner},
    tx_content_pool_certs_inner::TxContentPoolCertsInner,
    tx_content_pool_certs_inner_metadata::TxContentPoolCertsInnerMetadata,
    tx_content_pool_retires_inner::TxContentPoolRetiresInner,
    tx_content_redeemers_inner::{Purpose, TxContentRedeemersInner},
    tx_content_required_signers_inner::TxContentRequiredSignersInner,
    tx_content_stake_addr_inner::TxContentStakeAddrInner,
    tx_content_utxo::TxContentUtxo,
    tx_content_utxo_inputs_inner::TxContentUtxoInputsInner,
    tx_content_withdrawals_inner::TxContentWithdrawalsInner,
};

use dolos_cardano::{
    indexes::{pool_certs_in, CardanoArchiveIndexExt as _, PoolCert},
    pallas_extras, pool_history, AccountState, ChainSummary, DRepState, PParamsSet, PoolHash,
};
use dolos_core::{ArchiveStore as _, Domain, EraCbor, TxHash, TxOrder, TxoRef};

use super::{
    bech32_pool,
    direct_json::{drop_value, write_str, write_value, WriteJson},
    list_assets, metadatum_to_json, rational_to_f64, redeemer_fee, redeemer_script_hash,
    stake_cred_to_address, try_into_or_500, vkey_to_stake_address, IntoModel, PoolOffchainMetadata,
    UtxoOutputModelBuilder,
};
use crate::{inputs::InputResolver, Facade};

pub struct UtxoInputModelBuilder<'a> {
    input: MultiEraInput<'a>,
    as_output: Option<MultiEraOutput<'a>>,
    is_reference: bool,
    is_collateral: bool,
}

impl<'a> IntoModel<TxContentUtxoInputsInner> for UtxoInputModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<TxContentUtxoInputsInner, StatusCode> {
        let mut out = TxContentUtxoInputsInner {
            tx_hash: self.input.hash().to_string(),
            output_index: try_into_or_500!(self.input.index()),
            collateral: self.is_collateral,
            reference: Some(self.is_reference),
            ..Default::default()
        };

        if let Some(o) = self.as_output {
            let script_ref = o.multi_era_script_ref();

            out = TxContentUtxoInputsInner {
                address: o.address().into_model()?,
                amount: o
                    .value()
                    .into_model()?
                    .into_iter()
                    .filter(|x| x.unit == "lovelace" || !self.is_collateral)
                    .collect(),
                reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,
                data_hash: o.datum().map(|x| match x {
                    DatumOption::Hash(x) => x.to_string(),
                    DatumOption::Data(x) => x.original_hash().to_string(),
                }),
                inline_datum: o
                    .datum()
                    .and_then(|x| match x {
                        DatumOption::Hash(_) => None,
                        DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                    })
                    .map(hex::encode),
                ..out
            }
        }

        Ok(out)
    }
}

pub struct TxModelBuilder<'a> {
    chain: Option<ChainSummary>,
    pparams: Option<PParamsSet>,
    network: Option<Network>,
    block: MultiEraBlock<'a>,
    order: TxOrder,
    deps: HashMap<TxHash, MultiEraTx<'a>>,
    consumed_deps: HashMap<TxoRef, TxHash>,
    pool_metadata: HashMap<PoolHash, PoolOffchainMetadata>,
    deposit: Option<i64>,
    fee: Option<u64>,
    /// Whether each pool registration certificate of the tx, by index, takes
    /// a fresh registration; see [`TxModelBuilder::is_pool_registration`].
    pool_registrations: HashMap<usize, bool>,
}

impl<'a> TxModelBuilder<'a> {
    pub fn new(block: &'a [u8], order: TxOrder) -> Result<Self, StatusCode> {
        let block = MultiEraBlock::decode(block).map_err(|err| {
            tracing::error!(error = ?err, "failed to decode block in TxModelBuilder");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

        Ok(Self {
            block,
            order,
            chain: None,
            pparams: None,
            network: None,
            deps: HashMap::new(),
            pool_registrations: HashMap::new(),
            consumed_deps: HashMap::new(),
            pool_metadata: HashMap::new(),
            deposit: None,
            fee: None,
        })
    }

    pub fn era(&self) -> Era {
        self.block.era()
    }

    pub fn with_resolved_fee(
        mut self,
        resolver: &mut InputResolver<'_>,
    ) -> Result<Self, StatusCode> {
        self.fee = Some(resolver.fee(&self.tx()?)?);
        Ok(self)
    }

    pub fn with_chain(self, chain: ChainSummary) -> Self {
        Self {
            chain: Some(chain),
            ..self
        }
    }

    pub fn with_pparams(self, pparams: PParamsSet) -> Self {
        Self {
            pparams: Some(pparams),
            ..self
        }
    }

    pub fn with_historical_pparams<D: Domain>(
        self,
        facade: &Facade<D>,
    ) -> Result<Self, StatusCode> {
        let epoch = self.tx_epoch()?;
        let chain = self.chain_or_500()?;
        let pparams = facade.get_effective_pparams_for_epoch(epoch, chain)?;

        Ok(self.with_pparams(pparams))
    }

    pub fn with_network(self, network: Network) -> Self {
        Self {
            network: Some(network),
            ..self
        }
    }

    pub fn with_consumed_deps(self, consumed_deps: HashMap<TxoRef, TxHash>) -> Self {
        Self {
            consumed_deps,
            ..self
        }
    }

    /// The newest certificate of `operator` before certificate `cert_index`
    /// of this tx, in this block or an earlier one, `None` if it never
    /// registered. A pool the Shelley genesis stakes is registered from the
    /// start.
    fn previous_pool_cert<D: Domain>(
        &self,
        facade: &Facade<D>,
        operator: &PoolHash,
        cert_index: usize,
    ) -> Result<Option<PoolCert>, StatusCode> {
        let here = (self.block.slot(), self.order, cert_index);

        let in_block = pool_certs_in(&self.block, operator)
            .into_iter()
            .take_while(|(at, _)| *at < here)
            .last();

        if let Some((_, cert)) = in_block {
            return Ok(Some(cert));
        }

        let previous = facade
            .archive()
            .pool_cert_before(operator, self.block.slot())
            .map_err(crate::log_and_500(
                "failed to read a pool's previous certificate",
            ))?;

        if previous.is_none() && pool_history::genesis_pools(&facade.genesis()).contains(operator) {
            return Ok(Some(PoolCert::Registration));
        }

        Ok(previous)
    }

    /// The epoch of the block before this one, or this block's where the
    /// archive no longer holds it.
    fn previous_block_epoch<D: Domain>(&self, facade: &Facade<D>) -> Result<Epoch, StatusCode> {
        let previous = facade
            .archive()
            .get_range(None, Some(self.block.slot()))
            .map_err(crate::log_and_500("failed to read the previous block"))?
            .next_back();

        match previous {
            Some((slot, _)) => Ok(self.chain_or_500()?.slot_epoch(slot).0),
            None => self.tx_epoch(),
        }
    }

    /// Whether certificate `cert_index`, of `operator`, takes the pool
    /// deposit: when the pool is not registered as the ledger applies it,
    /// because it never registered or its retirement took effect by the
    /// block's epoch.
    fn takes_pool_deposit<D: Domain>(
        &self,
        facade: &Facade<D>,
        operator: &PoolHash,
        cert_index: usize,
    ) -> Result<bool, StatusCode> {
        Ok(
            match self.previous_pool_cert(facade, operator, cert_index)? {
                None => true,
                Some(PoolCert::Registration) => false,
                Some(PoolCert::Retirement(retiring)) => self.tx_epoch()? >= retiring,
            },
        )
    }

    /// db-sync's rule for a pool certificate (`isPoolRegistration`): a
    /// registration, active two epochs on, when the pool was not registered
    /// at the end of the previous block, because it never registered or its
    /// retirement had taken effect, and no earlier certificate in the block
    /// updated it. Otherwise an update, active three epochs on, which cancels
    /// a pending retirement.
    ///
    /// It reads the pools before the ledger ticks into the block's epoch, so
    /// in the first block of the epoch a retirement takes effect in, the
    /// certificate takes the deposit and is still an update.
    fn is_pool_registration<D: Domain>(
        &self,
        facade: &Facade<D>,
        operator: &PoolHash,
        cert_index: usize,
    ) -> Result<bool, StatusCode> {
        Ok(
            match self.previous_pool_cert(facade, operator, cert_index)? {
                None => true,
                Some(PoolCert::Registration) => false,
                Some(PoolCert::Retirement(retiring)) => {
                    self.previous_block_epoch(facade)? >= retiring
                }
            },
        )
    }

    pub fn set_pool_registrations<D: Domain>(
        &mut self,
        facade: &Facade<D>,
    ) -> Result<(), StatusCode> {
        let registrations: Vec<(usize, PoolHash)> = self
            .tx()?
            .certs()
            .iter()
            .enumerate()
            .filter_map(|(cert_index, cert)| {
                pallas_extras::cert_as_pool_registration(cert).map(|reg| (cert_index, reg.operator))
            })
            .collect();

        self.pool_registrations = registrations
            .into_iter()
            .map(|(cert_index, operator)| {
                Ok((
                    cert_index,
                    self.is_pool_registration(facade, &operator, cert_index)?,
                ))
            })
            .collect::<Result<_, StatusCode>>()?;

        Ok(())
    }

    pub async fn fetch_pool_metadata<C: dolos_core::CacheStore>(
        &mut self,
        cache: &C,
    ) -> Result<(), StatusCode> {
        let pool_registrations = self
            .tx()?
            .certs()
            .iter()
            .filter_map(pallas_extras::cert_as_pool_registration)
            .filter_map(|reg| reg.pool_metadata.map(|metadata| (reg.operator, metadata)))
            .collect_vec();

        self.pool_metadata = join_all(pool_registrations.iter().map(
            |(pool_hash, metadata)| async move {
                crate::offchain::fetch_pool_metadata(cache, metadata)
                    .await
                    .0
                    .map(|meta| (*pool_hash, meta))
            },
        ))
        .await
        .into_iter()
        .flatten()
        .collect();

        Ok(())
    }

    pub fn compute_deposit<D>(&mut self, facade: &Facade<D>) -> Result<(), StatusCode>
    where
        D: Domain + Clone + Send + Sync + 'static,
        Option<AccountState>: From<D::Entity>,
        Option<DRepState>: From<D::Entity>,
    {
        let pparms = self.pparams_or_500()?;

        let key_deposit = pparms.key_deposit().unwrap_or_default() as i64;
        let pool_deposit = pparms.pool_deposit().unwrap_or_default() as i64;

        let mut repeated = HashSet::new();
        let mut out = 0;

        for (cert_index, cert) in self.tx()?.certs().into_iter().enumerate() {
            if let Some(reg) = pallas_extras::cert_as_stake_registration(&cert) {
                let key = minicbor::to_vec(&reg).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                if repeated.insert((0, key.clone())) {
                    out += key_deposit;
                }
            }

            if let Some(reg) = pallas_extras::cert_as_pool_registration(&cert) {
                if repeated.insert((1, reg.operator.to_vec()))
                    && self.takes_pool_deposit(facade, &reg.operator, cert_index)?
                {
                    out += pool_deposit;
                }
            }

            if let Some(reg) = pallas_extras::cert_as_drep_registration(&cert) {
                let key =
                    minicbor::to_vec(&reg.cred).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                if repeated.insert((2, key)) {
                    out += reg.deposit as i64;
                }
            }

            if let Some(reg) = pallas_extras::cert_as_stake_deregistration(&cert) {
                let key = minicbor::to_vec(&reg).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                if repeated.insert((3, key.clone())) {
                    out -= key_deposit;
                }
            }

            if let Some(reg) = pallas_extras::cert_as_drep_unregistration(&cert) {
                let key =
                    minicbor::to_vec(&reg.cred).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                if repeated.insert((4, key)) {
                    out -= reg.deposit as i64;
                }
            }
        }

        self.deposit = Some(out);

        Ok(())
    }

    pub fn tx(&self) -> Result<MultiEraTx<'_>, StatusCode> {
        let tx = self
            .block
            .txs()
            .get(self.order)
            .ok_or(StatusCode::NOT_FOUND)?
            .clone();

        Ok(tx)
    }

    fn chain_or_500(&self) -> Result<&ChainSummary, StatusCode> {
        self.chain.as_ref().ok_or_else(|| {
            tracing::error!("chain summary not set on TxModelBuilder");
            StatusCode::INTERNAL_SERVER_ERROR
        })
    }

    fn pparams_or_500(&self) -> Result<&PParamsSet, StatusCode> {
        self.pparams.as_ref().ok_or_else(|| {
            tracing::error!("pparams not set on TxModelBuilder");
            StatusCode::INTERNAL_SERVER_ERROR
        })
    }

    fn tx_epoch(&self) -> Result<Epoch, StatusCode> {
        let (epoch, _) = self.chain_or_500()?.slot_epoch(self.block.slot());
        Ok(epoch)
    }

    pub fn required_deps(&self) -> Result<Vec<TxHash>, StatusCode> {
        let tx = self.tx()?;

        let mut deps = vec![];

        for i in tx.inputs() {
            deps.push(*i.hash());
        }

        for i in tx.collateral() {
            deps.push(*i.hash());
        }

        for i in tx.reference_inputs() {
            deps.push(*i.hash());
        }

        let unique = deps.into_iter().unique().collect();

        Ok(unique)
    }

    pub fn required_consumed_deps(&self) -> Result<Vec<TxoRef>, StatusCode> {
        let tx = self.tx()?;

        let mut deps = vec![];

        for (i, _) in tx.produces() {
            deps.push(TxoRef(tx.hash(), i as u32));
        }

        Ok(deps)
    }

    pub fn load_dep(&mut self, key: TxHash, cbor: &'a EraCbor) -> Result<(), StatusCode> {
        let era = try_into_or_500!(cbor.0);

        let tx = MultiEraTx::decode_for_era(era, &cbor.1)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        self.deps.insert(key, tx);

        Ok(())
    }

    fn new_input_builder<'b, 'c>(
        &'b self,
        input: MultiEraInput<'c>,
        is_collateral: bool,
        is_reference: bool,
    ) -> UtxoInputModelBuilder<'c>
    where
        'b: 'c,
    {
        let tx = self.deps.get(input.hash());
        let as_output = tx.and_then(|tx| tx.output_at(input.index() as usize));

        UtxoInputModelBuilder {
            input,
            as_output,
            is_reference,
            is_collateral,
        }
    }
}

impl<'a> IntoModel<TxContentUtxo> for TxModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<TxContentUtxo, StatusCode> {
        let tx = self.tx()?;

        let mut reference: Vec<_> = tx
            .reference_inputs()
            .into_iter()
            .map(|i| self.new_input_builder(i, false, true))
            .map(|b| b.into_model())
            .try_collect()?;

        reference.sort_by_key(|i| (i.tx_hash.clone(), i.output_index));

        let mut inputs: Vec<_> = tx
            .inputs()
            .into_iter()
            .map(|i| self.new_input_builder(i, false, false))
            .map(|b| b.into_model())
            .try_collect()?;

        inputs.sort_by_key(|i| (i.tx_hash.clone(), i.output_index));

        let mut collateral_inputs: Vec<_> = tx
            .collateral()
            .into_iter()
            .map(|i| self.new_input_builder(i, true, false))
            .map(|b| b.into_model())
            .try_collect()?;

        collateral_inputs.sort_by_key(|i| (i.tx_hash.clone(), i.output_index));

        let all_inputs = reference
            .into_iter()
            .chain(inputs)
            .chain(collateral_inputs)
            .collect();

        let outputs: Vec<_> = tx
            .outputs()
            .into_iter()
            .enumerate()
            .map(|(i, o)| UtxoOutputModelBuilder::from_output(tx.hash(), i as u32, o))
            .map(|b| {
                let builder = if let Some(consumed_by) = self.consumed_deps.get(&b.txo_ref()) {
                    b.with_consumed_by(*consumed_by)
                } else {
                    b
                };
                builder.into_model()
            })
            .try_collect()?;

        let collateral_outputs: Vec<_> = tx
            .collateral_return()
            .into_iter()
            .enumerate()
            .map(|(i, o)| {
                UtxoOutputModelBuilder::from_collateral(tx.hash(), outputs.len(), i as u32, o)
            })
            .map(|b| {
                let builder = if let Some(consumed_by) = self.consumed_deps.get(&b.txo_ref()) {
                    b.with_consumed_by(*consumed_by)
                } else {
                    b
                };
                builder.into_model()
            })
            .try_collect()?;

        let all_outputs = outputs.into_iter().chain(collateral_outputs).collect();

        Ok(TxContentUtxo {
            hash: tx.hash().to_string(),
            inputs: all_inputs,
            outputs: all_outputs,
        })
    }
}

macro_rules! match_certs {
    ($tx:expr, "alonzo", $cert:ident) => {
        $tx.certs()
            .iter()
            .enumerate()
            .filter_map(|(index, x)| x.as_alonzo().map(|x| (index, x)))
            .filter(|(_, x)| matches!(x, AlonzoCert::$cert { .. }))
    };

    ($tx:expr, "conway", $cert:ident) => {
        $tx.certs()
            .iter()
            .enumerate()
            .filter_map(|(index, x)| x.as_conway().map(|x| (index, x)))
            .filter(|(_, x)| matches!(x, ConwayCert::$cert { .. }))
    };
}

macro_rules! count_certs {
    ($tx:expr, "alonzo", $cert:ident) => {{
        let alonzo = match_certs!($tx, "alonzo", $cert).count();
        alonzo
    }};

    ($tx:expr, "conway", $cert:ident) => {{
        let conway = match_certs!($tx, "conway", $cert).count();
        conway
    }};

    ($tx:expr, $cert:ident) => {{
        let alonzo = match_certs!($tx, "alonzo", $cert).count();
        let conway = match_certs!($tx, "conway", $cert).count();

        alonzo + conway
    }};
}

impl IntoModel<TxContent> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<TxContent, StatusCode> {
        let tx = self.tx()?;
        let block = &self.block;
        let order = self.order;
        let txin = tx.inputs();
        let txouts = tx.produces();
        let chain = self.chain_or_500()?;

        let block_time = chain.slot_time(block.slot());
        let treasury_donation = tx
            .as_conway()
            .and_then(|x| x.transaction_body.donation.as_ref())
            .map(u64::from)
            .unwrap_or_default()
            .to_string();

        let tx = TxContent {
            hash: tx.hash().to_string(),
            block: block.hash().to_string(),
            block_height: try_into_or_500!(block.number()),
            slot: try_into_or_500!(block.slot()),
            index: try_into_or_500!(order),
            output_amount: list_assets(txouts.iter().map(|(_, x)| x)),
            fees: self
                .fee
                .unwrap_or_else(|| {
                    if tx.is_valid() {
                        tx.fee_or_compute()
                    } else {
                        tx.total_collateral().unwrap_or_default()
                    }
                })
                .to_string(),
            size: try_into_or_500!(tx.size()),
            invalid_before: tx.validity_start().map(|v| v.to_string()),
            invalid_hereafter: tx.ttl().map(|v| v.to_string()),
            utxo_count: try_into_or_500!(txin.len() + txouts.len()),
            redeemer_count: try_into_or_500!(if tx.is_valid() {
                tx.redeemers().len()
            } else {
                0
            }),
            valid_contract: tx.is_valid(),
            block_time: try_into_or_500!(block_time),
            withdrawal_count: tx.withdrawals().collect::<Vec<_>>().len() as i32,
            mir_cert_count: count_certs!(tx, "alonzo", MoveInstantaneousRewardsCert) as i32,
            delegation_count: count_certs!(tx, StakeDelegation) as i32,
            stake_cert_count: tx.certs().iter().filter_map(stake_cert).count() as i32,
            pool_update_count: count_certs!(tx, PoolRegistration) as i32,
            pool_retire_count: count_certs!(tx, PoolRetirement) as i32,
            asset_mint_or_burn_count: tx.mints().iter().flat_map(|x| x.assets()).count() as i32,
            deposit: self.deposit.unwrap_or_default().to_string(),
            treasury_donation,
        };

        Ok(tx)
    }
}

impl IntoModel<TxContentCbor> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<TxContentCbor, StatusCode> {
        let tx = self.tx()?;

        let cbor = hex::encode(tx_cbor(&tx));

        let tx = TxContentCbor { cbor };

        Ok(tx)
    }
}

/// The transaction's CBOR as it is on chain, from its original bytes.
/// A Byron transaction is the tx alone, without the witnesses a block pairs
/// it with. Shelley, Allegra and Mary transactions have no validity flag:
/// they are the three elements body, witness set and auxiliary data. Later
/// eras keep the four element form, whose parts are written from their
/// original bytes too.
pub(crate) fn tx_cbor(tx: &MultiEraTx) -> Vec<u8> {
    match tx {
        MultiEraTx::Byron(x) => x.transaction.raw_cbor().to_vec(),
        MultiEraTx::AlonzoCompatible(x, era) if *era < Era::Alonzo => {
            let mut cbor = vec![0x83];
            cbor.extend_from_slice(x.transaction_body.raw_cbor());
            cbor.extend_from_slice(x.transaction_witness_set.raw_cbor());

            match &x.auxiliary_data {
                Nullable::Some(aux) => cbor.extend_from_slice(aux.raw_cbor()),
                _ => cbor.push(0xf6),
            }

            cbor
        }
        _ => tx.encode(),
    }
}

/// Converts a top-level metadatum to the `json_metadata` of
/// `/txs/{hash}/metadata`. An integer becomes a string; an array is written
/// as the bare array, as Blockfrost does.
fn tx_metadatum_to_json(metadatum: &alonzo::Metadatum) -> serde_json::Value {
    match metadatum {
        alonzo::Metadatum::Int(x) => serde_json::Value::String(x.to_string()),
        alonzo::Metadatum::Array(_)
        | alonzo::Metadatum::Bytes(_)
        | alonzo::Metadatum::Text(_)
        | alonzo::Metadatum::Map(_) => metadatum_to_json(metadatum),
    }
}

/// One entry of `/txs/{hash}/metadata`. The fields are in sorted order, and
/// serde writes them in this order.
#[derive(Serialize)]
pub struct TxMetadataJsonInner {
    pub json_metadata: serde_json::Value,
    pub label: String,
}

/// The body of `/txs/{hash}/metadata`, byte for byte what `serde_json`
/// encodes for its entries. It writes and frees the metadata with a heap stack.
pub struct TxMetadataJsonBody(pub Vec<TxMetadataJsonInner>);

impl WriteJson for TxMetadataJsonBody {
    fn write_json(&self, out: &mut Vec<u8>) {
        out.push(b'[');

        for (i, item) in self.0.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }

            out.extend_from_slice(b"{\"json_metadata\":");
            write_value(out, &item.json_metadata);
            out.extend_from_slice(b",\"label\":");
            write_str(out, &item.label);
            out.push(b'}');
        }

        out.push(b']');
    }
}

impl Drop for TxMetadataJsonBody {
    fn drop(&mut self) {
        for item in self.0.drain(..) {
            drop_value(item.json_metadata);
        }
    }
}

impl IntoModel<Vec<TxMetadataJsonInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxMetadataJsonInner>, StatusCode> {
        let tx = self.tx()?;
        let metadata = tx.metadata();

        let entries: Vec<_> = metadata.collect();

        let items = entries
            .into_iter()
            .map(|(label, metadatum)| TxMetadataJsonInner {
                json_metadata: tx_metadatum_to_json(metadatum),
                label: label.to_string(),
            })
            .collect();

        Ok(items)
    }
}

impl IntoModel<Vec<TxContentMetadataCborInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentMetadataCborInner>, StatusCode> {
        let tx = self.tx()?;
        let metadata = tx.metadata();

        let entries: Vec<_> = metadata.collect();

        let items = entries
            .into_iter()
            .map(|(label, metadatum)| {
                let meta: alonzo::Metadata = vec![(label, metadatum.clone())].into_iter().collect();
                let encoded = hex::encode(minicbor::to_vec(meta).unwrap());
                Ok(TxContentMetadataCborInner {
                    label: label.to_string(),
                    metadata: Some(encoded.clone()),
                    cbor_metadata: Some(format!("\\x{encoded}")),
                })
            })
            .try_collect()
            .map_err(|_: StatusCode| StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(items)
    }
}

/// The Blockfrost purpose of a tx-content redeemer.
pub fn tx_redeemer_purpose(tag: MultiEraRedeemerTag) -> Option<Purpose> {
    match tag {
        MultiEraRedeemerTag::Spend => Some(Purpose::Spend),
        MultiEraRedeemerTag::Mint => Some(Purpose::Mint),
        MultiEraRedeemerTag::Cert => Some(Purpose::Cert),
        MultiEraRedeemerTag::Reward => Some(Purpose::Reward),
        MultiEraRedeemerTag::Vote => Some(Purpose::Vote),
        MultiEraRedeemerTag::Propose => Some(Purpose::Propose),
        // Blockfrost has no purpose value for Dijkstra's Guarding tag; leave it out.
        MultiEraRedeemerTag::Guarding => None,
        // `MultiEraRedeemerTag` is `#[non_exhaustive]`; leave unknown future tags out.
        _ => None,
    }
}

impl TxModelBuilder<'_> {
    fn find_output_for_input(&self, input: &MultiEraInput<'_>) -> Option<MultiEraOutput<'_>> {
        let tx_hash = input.hash();
        let index = input.index() as usize;

        let source = self.deps.get(tx_hash)?;

        let outputs = source.outputs();
        let output = outputs.get(index)?;

        Some(output.clone())
    }

    fn find_redeemer_script(
        &self,
        redeemer: &MultiEraRedeemer<'_>,
    ) -> Result<Option<Hash<28>>, StatusCode> {
        let tx = self.tx()?;

        redeemer_script_hash(&tx, redeemer, &mut |input| {
            let Some(output) = self.find_output_for_input(input) else {
                return Ok(None);
            };

            output
                .address()
                .map(Some)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        })
    }

    fn build_redeemer_inner(
        &self,
        redeemer: &MultiEraRedeemer<'_>,
        prices: &ExUnitPrices,
    ) -> Result<Option<TxContentRedeemersInner>, StatusCode> {
        let Some(purpose) = tx_redeemer_purpose(redeemer.multi_era_tag()) else {
            return Ok(None);
        };

        let units = redeemer.ex_units();

        let fee = redeemer_fee(&units, prices)?;

        let out = TxContentRedeemersInner {
            purpose,
            tx_index: redeemer.index() as i32,
            // TODO: we should change this in Pallas to ensure that we have a KeepRaw wrapping the
            // redeemer data
            redeemer_data_hash: redeemer.data().compute_hash().to_string(),
            fee: fee.to_string(),
            unit_mem: units.mem.to_string(),
            unit_steps: units.steps.to_string(),
            // deliberate divergence from deployed Blockfrost: db-sync leaves
            // vote and propose redeemers unattributed (script_hash ""), we
            // resolve them from the ledger.
            script_hash: self
                .find_redeemer_script(redeemer)?
                .map(|x| x.to_string())
                .unwrap_or_default(),
            datum_hash: redeemer.data().compute_hash().to_string(),
        };

        Ok(Some(out))
    }
}

impl IntoModel<Vec<TxContentRedeemersInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentRedeemersInner>, StatusCode> {
        let tx = self.tx()?;
        let redeemers = tx.redeemers();

        // a tx without redeemers needs no execution prices, which the
        // protocol parameters before Alonzo do not carry
        if redeemers.is_empty() {
            return Ok(vec![]);
        }

        let pparms = self.pparams_or_500()?;

        let prices = pparms.execution_costs().ok_or_else(|| {
            tracing::error!(tx = %tx.hash(), "no execution prices in effective pparams");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

        let mut items = Vec::with_capacity(redeemers.len());
        for redeemer in redeemers {
            if let Some(item) = self
                .build_redeemer_inner(&redeemer, &prices)
                .map_err(|_: StatusCode| StatusCode::INTERNAL_SERVER_ERROR)?
            {
                items.push(item);
            }
        }

        Ok(items)
    }
}

impl IntoModel<Vec<TxContentWithdrawalsInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentWithdrawalsInner>, StatusCode> {
        let tx = self.tx()?;
        let withdrawals = tx.withdrawals();
        let withdrawals: Vec<_> = withdrawals.collect();

        let items = withdrawals
            .into_iter()
            .map(|(address, amount)| {
                let address =
                    Address::from_bytes(address).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

                Ok(TxContentWithdrawalsInner {
                    address: address.to_string(),
                    amount: amount.to_string(),
                })
            })
            .try_collect()
            .map_err(|_: StatusCode| StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(items)
    }
}

impl IntoModel<Vec<TxContentRequiredSignersInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentRequiredSignersInner>, StatusCode> {
        let tx = self.tx()?;
        let signers = tx.required_signers();

        let items = signers
            .collect::<Vec<_>>()
            .into_iter()
            .map(|hash| TxContentRequiredSignersInner {
                witness_hash: hash.to_string(),
            })
            .collect();

        Ok(items)
    }
}

fn build_delegation_inner(
    index: usize,
    cred: &StakeCredential,
    pool: &Hash<28>,
    network: Network,
    active_epoch: i32,
) -> Result<TxContentDelegationsInner, StatusCode> {
    let pool_hrp = bech32::Hrp::parse("pool").map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let pool_id = bech32::encode::<bech32::Bech32>(pool_hrp, pool.as_slice())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let address = stake_cred_to_address(cred, network);

    let address = address
        .to_bech32()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(TxContentDelegationsInner {
        index: index as i32,
        address,
        pool_id,
        active_epoch: active_epoch + 1,
        // DEPRECATED
        cert_index: index as i32,
    })
}

impl IntoModel<Vec<TxContentDelegationsInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentDelegationsInner>, StatusCode> {
        let tx = self.tx()?;

        let certs = tx.certs();

        let network = self.network.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        // TODO: we're hardcoding a ledger rule here by saying that the active epoch is
        // the epoch number + 1. Although this is correct, the mapping layer
        // shouldn't be the one defining this.
        let active_epoch = self
            .chain
            .as_ref()
            .map(|c| c.slot_epoch(self.block.slot()))
            .map(|(a, _)| (a + 1) as i32)
            .unwrap_or_default();

        let items =
            certs
                .into_iter()
                .enumerate()
                .filter_map(|(index, cert)| match cert {
                    MultiEraCert::AlonzoCompatible(cert) => {
                        match &**cert {
                            AlonzoCert::StakeDelegation(cred, pool) => Some(
                                build_delegation_inner(index, cred, pool, network, active_epoch),
                            ),
                            _ => None,
                        }
                    }
                    MultiEraCert::Conway(cert) => {
                        match &**cert {
                            ConwayCert::StakeDelegation(cred, pool) => Some(
                                build_delegation_inner(index, cred, pool, network, active_epoch),
                            ),
                            ConwayCert::StakeRegDeleg(cred, pool, _) => Some(
                                build_delegation_inner(index, cred, pool, network, active_epoch),
                            ),
                            ConwayCert::StakeVoteRegDeleg(cred, pool, _, _) => Some(
                                build_delegation_inner(index, cred, pool, network, active_epoch),
                            ),
                            _ => None,
                        }
                    }
                    _ => None,
                })
                .try_collect()?;

        Ok(items)
    }
}

fn build_mir_inners(
    index: usize,
    mir: &alonzo::Certificate,
    network: Network,
) -> Result<Vec<TxContentMirsInner>, StatusCode> {
    let AlonzoCert::MoveInstantaneousRewardsCert(mir) = mir else {
        return Ok(vec![]);
    };

    let pot = match mir.source {
        alonzo::InstantaneousRewardSource::Reserves => Pot::Reserve,
        alonzo::InstantaneousRewardSource::Treasury => Pot::Treasury,
    };

    let targets = match &mir.target {
        alonzo::InstantaneousRewardTarget::StakeCredentials(creds) => creds.iter().collect(),
        _ => vec![],
    };

    let items = targets
        .into_iter()
        .map(|(cred, amount)| {
            let address = stake_cred_to_address(cred, network);

            let address = address
                .to_bech32()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

            Ok::<_, StatusCode>(TxContentMirsInner {
                pot,
                cert_index: index as i32,
                address,
                amount: amount.to_string(),
            })
        })
        .try_collect()?;

    Ok(items)
}

impl IntoModel<Vec<TxContentMirsInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentMirsInner>, StatusCode> {
        let tx = self.tx()?;

        let network = self.network.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        let items = match_certs!(tx, "alonzo", MoveInstantaneousRewardsCert)
            .map(|(index, cert)| build_mir_inners(index, cert, network))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect();

        Ok(items)
    }
}

impl IntoModel<Vec<TxContentPoolRetiresInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentPoolRetiresInner>, StatusCode> {
        let tx = self.tx()?;

        let alonzo = match_certs!(tx, "alonzo", PoolRetirement)
            .filter_map(|(index, cert)| {
                let AlonzoCert::PoolRetirement(pool, epoch) = cert else {
                    return None;
                };

                Some(TxContentPoolRetiresInner {
                    pool_id: bech32_pool(pool.as_slice()).ok()?,
                    cert_index: index as i32,
                    retiring_epoch: *epoch as i32,
                })
            })
            .collect::<Vec<_>>();

        let conway = match_certs!(tx, "conway", PoolRetirement)
            .filter_map(|(index, cert)| {
                let ConwayCert::PoolRetirement(pool, epoch) = cert else {
                    return None;
                };

                Some(TxContentPoolRetiresInner {
                    pool_id: bech32_pool(pool.as_slice()).ok()?,
                    cert_index: index as i32,
                    retiring_epoch: *epoch as i32,
                })
            })
            .collect::<Vec<_>>();

        let items = alonzo.into_iter().chain(conway).collect();

        Ok(items)
    }
}

struct PoolUpdateModelBuilder {
    operator: Hash<28>,
    vrf_keyhash: Hash<32>,
    pledge: u64,
    cost: u64,
    margin: alonzo::RationalNumber,
    reward_account: Bytes,
    pool_owners: Vec<Hash<28>>,
    relays: Vec<alonzo::Relay>,
    pool_metadata: Option<alonzo::PoolMetadata>,
    offchain_pool_metadata: Option<PoolOffchainMetadata>,
    cert_index: usize,
    network: Network,
    current_epoch: i32,
    is_registration: bool,
}

impl PoolUpdateModelBuilder {
    fn new_from_alonzo(
        cert: AlonzoCert,
        cert_index: usize,
        network: Network,
        current_epoch: i32,
        is_registration: bool,
    ) -> Option<Self> {
        let AlonzoCert::PoolRegistration {
            operator,
            vrf_keyhash,
            pledge,
            cost,
            margin,
            reward_account,
            pool_owners,
            relays,
            pool_metadata,
        } = cert
        else {
            return None;
        };

        Some(Self {
            operator,
            vrf_keyhash,
            pledge,
            cost,
            margin,
            reward_account,
            pool_owners,
            relays,
            pool_metadata,
            cert_index,
            network,
            current_epoch,
            offchain_pool_metadata: None,
            is_registration,
        })
    }

    fn new_from_conway(
        cert: ConwayCert,
        cert_index: usize,
        network: Network,
        current_epoch: i32,
        is_registration: bool,
    ) -> Option<Self> {
        let ConwayCert::PoolRegistration {
            operator,
            vrf_keyhash,
            pledge,
            cost,
            margin,
            reward_account,
            pool_owners,
            relays,
            pool_metadata,
        } = cert
        else {
            return None;
        };

        Some(Self {
            operator,
            vrf_keyhash,
            pledge,
            cost,
            margin,
            reward_account,
            pool_owners: pool_owners.to_vec(),
            relays,
            pool_metadata,
            cert_index,
            network,
            current_epoch,
            offchain_pool_metadata: None,
            is_registration,
        })
    }

    fn new(
        cert: MultiEraCert,
        cert_index: usize,
        network: Network,
        current_epoch: i32,
        is_registration: bool,
    ) -> Option<Self> {
        match cert {
            MultiEraCert::AlonzoCompatible(cow) => Self::new_from_alonzo(
                (**cow).clone(),
                cert_index,
                network,
                current_epoch,
                is_registration,
            ),
            MultiEraCert::Conway(cow) => Self::new_from_conway(
                (**cow).clone(),
                cert_index,
                network,
                current_epoch,
                is_registration,
            ),
            _ => None,
        }
    }

    fn with_offchain(&mut self, offchain_pool_metadata: Option<PoolOffchainMetadata>) {
        self.offchain_pool_metadata = offchain_pool_metadata
    }
}

impl IntoModel<TxContentPoolCertsInner> for PoolUpdateModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<TxContentPoolCertsInner, StatusCode> {
        let reward_account =
            vkey_to_stake_address(self.reward_account.as_slice()[1..].into(), self.network)
                .to_bech32()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let owners: Vec<_> = self
            .pool_owners
            .iter()
            .map(|owner| vkey_to_stake_address(*owner, self.network))
            .map(|owner| {
                owner
                    .to_bech32()
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
            })
            .try_collect()?;

        Ok(TxContentPoolCertsInner {
            vrf_key: self.vrf_keyhash.to_string(),
            pledge: self.pledge.to_string(),
            margin_cost: rational_to_f64::<3>(&self.margin),
            fixed_cost: self.cost.to_string(),
            reward_account,
            owners,
            metadata: Some(Box::new(TxContentPoolCertsInnerMetadata {
                url: self.pool_metadata.as_ref().map(|x| x.url.clone()),
                hash: self.pool_metadata.as_ref().map(|x| x.hash.to_string()),
                ticker: self
                    .offchain_pool_metadata
                    .as_ref()
                    .map(|x| x.ticker.clone()),
                name: self.offchain_pool_metadata.as_ref().map(|x| x.name.clone()),
                description: self
                    .offchain_pool_metadata
                    .as_ref()
                    .map(|x| x.description.clone()),
                homepage: self
                    .offchain_pool_metadata
                    .as_ref()
                    .map(|x| x.homepage.clone()),
            })),
            relays: self
                .relays
                .iter()
                .map(|relay| relay.clone().into_model())
                .try_collect()?,
            cert_index: self.cert_index as i32,
            pool_id: bech32_pool(self.operator.as_slice())?,
            active_epoch: self.current_epoch + if self.is_registration { 2 } else { 3 },
        })
    }
}

impl IntoModel<Vec<TxContentPoolCertsInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentPoolCertsInner>, StatusCode> {
        let tx = self.tx()?;

        let network = self.network.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
        let chain = self
            .chain
            .as_ref()
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        let epoch = chain.slot_epoch(self.block.slot()).0;
        let items = tx
            .certs()
            .into_iter()
            .enumerate()
            .filter_map(|(cert_index, cert)| {
                let is_registration = self
                    .pool_registrations
                    .get(&cert_index)
                    .copied()
                    .unwrap_or(true);
                let builder = PoolUpdateModelBuilder::new(
                    cert,
                    cert_index,
                    network,
                    epoch as i32,
                    is_registration,
                );
                builder.map(|mut x| {
                    x.with_offchain(self.pool_metadata.get(&x.operator).cloned());
                    x
                })
            })
            .map(|builder| builder.into_model())
            .try_collect()?;

        Ok(items)
    }
}

struct StakeCertModelBuilder {
    stake_credential: StakeCredential,
    is_registration: bool,
    cert_index: usize,
    network: Network,
}

impl StakeCertModelBuilder {
    fn new(cert: MultiEraCert, cert_index: usize, network: Network) -> Option<Self> {
        let (stake_credential, is_registration) = stake_cert(&cert)?;

        Some(Self {
            stake_credential,
            is_registration,
            cert_index,
            network,
        })
    }
}

/// The credential of a stake key registration or deregistration certificate,
/// in any era's shape, and whether it registers. These are the certificates
/// `/txs/{hash}/stakes` lists and `stake_cert_count` counts.
fn stake_cert(cert: &MultiEraCert) -> Option<(StakeCredential, bool)> {
    match cert {
        MultiEraCert::AlonzoCompatible(cow) => match cow.deref().deref() {
            AlonzoCert::StakeRegistration(cred) => Some((cred.clone(), true)),
            AlonzoCert::StakeDeregistration(cred) => Some((cred.clone(), false)),
            _ => None,
        },
        MultiEraCert::Conway(cow) => match cow.deref().deref() {
            ConwayCert::StakeRegistration(cred) => Some((cred.clone(), true)),
            ConwayCert::StakeDeregistration(cred) => Some((cred.clone(), false)),
            ConwayCert::Reg(cred, _) => Some((cred.clone(), true)),
            ConwayCert::StakeRegDeleg(cred, _, _) => Some((cred.clone(), true)),
            ConwayCert::StakeVoteRegDeleg(cred, _, _, _) => Some((cred.clone(), true)),
            ConwayCert::UnReg(cred, _) => Some((cred.clone(), false)),
            _ => None,
        },
        _ => None,
    }
}

impl IntoModel<TxContentStakeAddrInner> for StakeCertModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<TxContentStakeAddrInner, StatusCode> {
        let address = stake_cred_to_address(&self.stake_credential, self.network)
            .to_bech32()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let out = TxContentStakeAddrInner {
            address,
            registration: self.is_registration,
            cert_index: self.cert_index as i32,
        };

        Ok(out)
    }
}

impl IntoModel<Vec<TxContentStakeAddrInner>> for TxModelBuilder<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentStakeAddrInner>, StatusCode> {
        let tx = self.tx()?;

        let network = self.network.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        let items = tx
            .certs()
            .into_iter()
            .enumerate()
            .filter_map(|(index, cert)| StakeCertModelBuilder::new(cert, index, network))
            .map(|builder| builder.into_model())
            .try_collect()?;

        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{byron_block, byron_tx};
    use dolos_core::TxoRef;

    #[test]
    fn redeemers_of_a_tx_without_prices_in_its_pparams_are_empty() {
        let raw = byron_block(
            11,
            vec![byron_tx(&[TxoRef([0x77; 32].into(), 0)], &[1_000_000])],
        );
        let builder = TxModelBuilder::new(&raw, 0)
            .unwrap()
            .with_pparams(PParamsSet::default());

        let items: Vec<TxContentRedeemersInner> = builder.into_model().unwrap();
        assert!(items.is_empty());
    }

    #[test]
    fn redeemers_of_a_tx_with_redeemers_and_no_prices_are_an_error() {
        use dolos_testing::synthetic::{
            build_synthetic_blocks, MintRedeemerConfig, SyntheticBlockConfig,
        };

        let (blocks, vectors, _) = build_synthetic_blocks(SyntheticBlockConfig {
            mint_redeemer: Some(MintRedeemerConfig::default()),
            ..Default::default()
        });
        let tx_hash = &vectors.redeemers.unwrap().tx_hashes[0];

        let (raw, order) = blocks
            .iter()
            .find_map(|raw| {
                let block = MultiEraBlock::decode(raw).unwrap();
                let order = block
                    .txs()
                    .iter()
                    .position(|tx| tx.hash().to_string() == *tx_hash)?;
                Some((raw, order))
            })
            .unwrap();

        let builder = TxModelBuilder::new(raw, order)
            .unwrap()
            .with_pparams(PParamsSet::default());

        let result: Result<Vec<TxContentRedeemersInner>, _> = builder.into_model();
        assert_eq!(result.unwrap_err(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}

#[cfg(test)]
pub(crate) mod tx_cbor_tests {
    use super::*;
    use pallas::codec::minicbor::data::Type;
    use pallas::ledger::traverse::MultiEraBlock;

    /// The mainnet Byron, Shelley, Allegra and Mary blocks of `testdata/`.
    pub(crate) fn pre_alonzo_blocks() -> Vec<(&'static str, Vec<u8>)> {
        include_str!("../../testdata/mainnet-pre-alonzo-blocks.txt")
            .lines()
            .filter(|line| !line.starts_with('#'))
            .map(|line| {
                let (era, cbor) = line.split_once(' ').unwrap();
                (era, hex::decode(cbor.trim()).unwrap())
            })
            .collect()
    }

    /// Skips the next item, an indefinite array's break included.
    fn skip(d: &mut minicbor::Decoder) {
        d.skip().unwrap();
    }

    /// Calls `each` on every element of the array at the decoder.
    fn each_element<'a>(
        d: &mut minicbor::Decoder<'a>,
        mut each: impl FnMut(&mut minicbor::Decoder<'a>),
    ) {
        match d.array().unwrap() {
            Some(len) => (0..len).for_each(|_| each(d)),
            None => {
                while d.datatype().unwrap() != Type::Break {
                    each(d);
                }
                d.set_position(d.position() + 1);
            }
        }
    }

    /// The bytes of the next item.
    fn item<'a>(d: &mut minicbor::Decoder<'a>) -> &'a [u8] {
        let start = d.position();
        skip(d);
        &d.input()[start..d.position()]
    }

    /// Each transaction of a Byron, Shelley, Allegra or Mary block as it is
    /// on chain, cut from the block's bytes without decoding it: the tx of
    /// each Byron pair, or `[body, witness set, auxiliary data]`.
    pub(crate) fn on_chain_txs(raw: &[u8]) -> Vec<Vec<u8>> {
        let mut d = minicbor::Decoder::new(raw);
        d.array().unwrap();
        let era = d.u8().unwrap();
        d.array().unwrap();
        skip(&mut d); // header

        let mut txs = vec![];

        if era == 1 {
            d.array().unwrap();
            each_element(&mut d, |d| {
                d.array().unwrap();
                txs.push(item(d).to_vec());
                skip(d); // witnesses
            });

            return txs;
        }

        let mut bodies = vec![];
        each_element(&mut d, |d| bodies.push(item(d)));

        let mut witnesses = vec![];
        each_element(&mut d, |d| witnesses.push(item(d)));

        let mut aux = HashMap::new();
        let len = d.map().unwrap().unwrap();
        for _ in 0..len {
            let index = d.u32().unwrap() as usize;
            aux.insert(index, item(&mut d));
        }

        for (index, (body, witness)) in bodies.iter().zip(witnesses).enumerate() {
            let mut tx = vec![0x83];
            tx.extend_from_slice(body);
            tx.extend_from_slice(witness);
            tx.extend_from_slice(aux.get(&index).copied().unwrap_or(&[0xf6]));
            txs.push(tx);
        }

        txs
    }

    #[test]
    fn pre_alonzo_txs_answer_their_on_chain_bytes() {
        let mut with_aux = 0;

        for (era, raw) in pre_alonzo_blocks() {
            let block = MultiEraBlock::decode(&raw).unwrap();
            let expected = on_chain_txs(&raw);
            let txs = block.txs();

            assert!(!txs.is_empty(), "{era} block has no txs");
            assert_eq!(txs.len(), expected.len(), "{era}");

            for (tx, expected) in txs.iter().zip(expected) {
                let cbor = tx_cbor(tx);

                assert_eq!(cbor, expected, "{era} tx {}", tx.hash());
                assert_eq!(cbor.len(), tx.size(), "{era} tx {}", tx.hash());

                if era != "byron" {
                    assert_eq!(cbor[0], 0x83, "{era} tx {}", tx.hash());
                    with_aux += usize::from(matches!(
                        tx,
                        MultiEraTx::AlonzoCompatible(x, _)
                            if matches!(x.auxiliary_data, Nullable::Some(_))
                    ));
                }
            }
        }

        assert!(with_aux > 0, "no pre-Alonzo tx with auxiliary data");
    }

    /// Blockfrost answers a Byron tx without its witnesses: the 821 bytes of
    /// its `size`, starting `839f82`.
    #[test]
    fn a_byron_tx_answers_the_tx_without_its_witnesses() {
        let pair = include_str!("../../testdata/mainnet-byron-tx.txt")
            .lines()
            .find(|line| !line.starts_with('#'))
            .unwrap();
        let pair = hex::decode(pair.trim()).unwrap();
        let tx = MultiEraTx::decode_for_era(Era::Byron, &pair).unwrap();

        let cbor = tx_cbor(&tx);

        let mut d = minicbor::Decoder::new(&pair);
        d.array().unwrap();
        assert_eq!(cbor, item(&mut d));
        assert_eq!(cbor.len(), 821);
        assert_eq!(cbor.len(), tx.size());
        assert_eq!(hex::encode(&cbor[..3]), "839f82");
    }

    fn shelley_tx_bytes() -> Vec<u8> {
        let hex = include_str!("../../testdata/mainnet-shelley-tx.txt")
            .lines()
            .find(|line| !line.starts_with('#'))
            .unwrap();

        hex::decode(hex.trim()).unwrap()
    }

    /// Builds the transaction from its three parts, as a block of its era
    /// does, since the three element form does not decode on its own.
    fn shelley_tx(bytes: &[u8], era: Era) -> MultiEraTx<'_> {
        let mut d = minicbor::Decoder::new(bytes);
        assert_eq!(d.array().unwrap(), Some(3));

        let tx = alonzo::Tx {
            transaction_body: d.decode().unwrap(),
            transaction_witness_set: d.decode().unwrap(),
            success: true,
            auxiliary_data: d.decode().unwrap(),
        };

        MultiEraTx::AlonzoCompatible(Box::new(std::borrow::Cow::Owned(tx)), era)
    }

    #[test]
    fn a_shelley_tx_answers_its_three_elements_as_on_chain() {
        let bytes = shelley_tx_bytes();
        let tx = shelley_tx(&bytes, Era::Shelley);

        let cbor = tx_cbor(&tx);

        assert_eq!(cbor[0], 0x83);
        assert_eq!(cbor, bytes);
        assert_eq!(cbor.len(), tx.size());
    }

    /// Each part of the fixture tx written with its first map key in two bytes
    /// (`1800` for `00`), and auxiliary data `{1: 1}` likewise, which decode
    /// alike but re-encode a byte shorter: an answer re-encoding any part
    /// differs from the bytes on chain.
    #[test]
    fn no_part_of_a_pre_alonzo_tx_is_re_encoded() {
        let on_chain = shelley_tx_bytes();
        let original = shelley_tx(&on_chain, Era::Shelley);

        let (body, witness_set) = match &original {
            MultiEraTx::AlonzoCompatible(x, _) => (
                x.transaction_body.raw_cbor(),
                x.transaction_witness_set.raw_cbor(),
            ),
            _ => unreachable!(),
        };

        let widen_first_key = |part: &[u8]| {
            assert!(part[1] < 0x18, "a one byte key");
            [&part[..1], &[0x18, part[1]], &part[2..]].concat()
        };

        let mut bytes = vec![0x83];
        bytes.extend(widen_first_key(body));
        bytes.extend(widen_first_key(witness_set));
        bytes.extend([0xa1, 0x18, 0x01, 0x18, 0x01]);

        let tx = shelley_tx(&bytes, Era::Mary);

        let MultiEraTx::AlonzoCompatible(x, _) = &tx else {
            unreachable!()
        };
        let Nullable::Some(aux) = &x.auxiliary_data else {
            panic!("aux data decodes")
        };
        assert_ne!(
            minicbor::to_vec(&*x.transaction_body).unwrap(),
            widen_first_key(body)
        );
        assert_ne!(
            minicbor::to_vec(&*x.transaction_witness_set).unwrap(),
            widen_first_key(witness_set)
        );
        assert_ne!(minicbor::to_vec(&**aux).unwrap(), aux.raw_cbor());

        assert_eq!(tx_cbor(&tx), bytes);
    }

    #[test]
    fn an_alonzo_tx_keeps_its_validity_flag() {
        let bytes = shelley_tx_bytes();
        let tx = shelley_tx(&bytes, Era::Alonzo);

        let cbor = tx_cbor(&tx);

        assert_eq!(cbor[0], 0x84);
        assert_eq!(cbor, tx.encode());
    }

    #[test]
    fn tx_redeemer_purpose_maps_conway_and_omits_guarding() {
        assert_eq!(
            tx_redeemer_purpose(MultiEraRedeemerTag::Spend),
            Some(Purpose::Spend)
        );
        assert_eq!(
            tx_redeemer_purpose(MultiEraRedeemerTag::Mint),
            Some(Purpose::Mint)
        );
        assert_eq!(
            tx_redeemer_purpose(MultiEraRedeemerTag::Cert),
            Some(Purpose::Cert)
        );
        assert_eq!(
            tx_redeemer_purpose(MultiEraRedeemerTag::Reward),
            Some(Purpose::Reward)
        );
        assert_eq!(
            tx_redeemer_purpose(MultiEraRedeemerTag::Vote),
            Some(Purpose::Vote)
        );
        assert_eq!(
            tx_redeemer_purpose(MultiEraRedeemerTag::Propose),
            Some(Purpose::Propose)
        );
        assert_eq!(tx_redeemer_purpose(MultiEraRedeemerTag::Guarding), None);
    }

    #[test]
    fn utxo_input_model_preserves_conway_reference_script_hash() {
        use pallas::{
            codec::utils::CborWrap,
            ledger::primitives::{
                alonzo::TransactionInput,
                conway::{PostAlonzoTransactionOutput, ScriptRef, Value},
                PlutusScript,
            },
        };

        let script = PlutusScript::<2>(Bytes::from(vec![0x4d, 0x01, 0x00]));
        let output_cbor = minicbor::to_vec(PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(1_500_000),
            datum_option: None,
            script_ref: Some(CborWrap(ScriptRef::PlutusV2Script(script.clone()))),
        })
        .unwrap();
        let output = MultiEraOutput::decode(Era::Conway, &output_cbor).unwrap();

        let input_struct = TransactionInput {
            transaction_id: Hash::from([0x11; 32]),
            index: 0,
        };
        let input =
            MultiEraInput::AlonzoCompatible(Box::new(std::borrow::Cow::Borrowed(&input_struct)));

        let model: TxContentUtxoInputsInner = UtxoInputModelBuilder {
            input,
            as_output: Some(output),
            is_reference: true,
            is_collateral: false,
        }
        .into_model()
        .unwrap();

        assert_eq!(
            model.reference_script_hash.as_deref(),
            Some(script.compute_hash().to_string().as_str())
        );
    }

    #[test]
    fn tx_redeemers_model_omits_dijkstra_guarding_redeemer() {
        use dolos_cardano::model::PParamValue;
        use pallas::{
            codec::utils::{Int, KeepRaw, MaybeIndefArray, NonZeroInt},
            ledger::primitives::{
                alonzo::RationalNumber, dijkstra, BigInt, ExUnitPrices, ExUnits, PlutusData,
            },
        };
        use std::collections::BTreeMap;

        let script = Hash::from([0xCCu8; 28]);
        let mint = BTreeMap::from_iter([(
            script,
            BTreeMap::from_iter([(
                Bytes::from(b"TOK".to_vec()),
                NonZeroInt::try_from(1).unwrap(),
            )]),
        )]);
        let body = dijkstra::TransactionBody {
            inputs: dijkstra::Set::from(vec![]),
            outputs: MaybeIndefArray::Def(vec![]),
            fee: 0,
            ttl: None,
            certificates: None,
            withdrawals: None,
            auxiliary_data_hash: None,
            validity_interval_start: None,
            mint: Some(mint),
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

        let redeemer_val = |mem, steps| dijkstra::RedeemersValue {
            data: PlutusData::BigInt(BigInt::Int(Int::from(0))),
            ex_units: ExUnits { mem, steps },
        };
        let redeemers = BTreeMap::from_iter([
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Mint,
                    index: 0,
                },
                redeemer_val(100, 1000),
            ),
            (
                dijkstra::RedeemersKey {
                    tag: dijkstra::RedeemerTag::Guarding,
                    index: 0,
                },
                redeemer_val(200, 2000),
            ),
        ]);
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

        let (_, block_cbor) =
            dolos_testing::blocks::make_dijkstra_block_with_raw_txs(100, 1, None, &[&tx_cbor]);

        let mut pparams = PParamsSet::default();
        pparams.set(PParamValue::ExecutionCosts(ExUnitPrices {
            mem_price: RationalNumber {
                numerator: 1,
                denominator: 100,
            },
            step_price: RationalNumber {
                numerator: 1,
                denominator: 1000,
            },
        }));

        let items: Vec<TxContentRedeemersInner> = TxModelBuilder::new(&block_cbor, 0)
            .unwrap()
            .with_pparams(pparams)
            .into_model()
            .unwrap();

        assert_eq!(items.len(), 1);
        assert_eq!(items[0].purpose, Purpose::Mint);
        assert_eq!(items[0].script_hash, script.to_string());
    }
}
