//! The facade the routes read through: the domain with minibf's
//! configuration, and the reads several routes share.

use axum::http::StatusCode;
use dolos_cardano::{model::EpochState, ChainSummary, PParamsSet};
use pallas::{
    crypto::hash::Hash,
    ledger::{addresses::Network, primitives::Epoch},
};
use std::{
    collections::HashMap,
    ops::{Deref, Range},
};

use dolos_core::{
    config::MinibfConfig, ArchiveStore as _, AsyncQueryFacade, BlockSlot, Domain, EraCbor,
    LogEntity, RangeOf, StateEntity, StateError, StateStore as _, TxOrder,
};

use crate::log_and_500;

#[derive(Clone)]
pub struct Facade<D: Domain> {
    pub inner: D,
    pub config: MinibfConfig,
}

impl<D: Domain> Deref for Facade<D> {
    type Target = D;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub type TxMap = HashMap<Hash<32>, Option<EraCbor>>;

pub type BlockWithTx = (Vec<u8>, TxOrder);

pub type BlockWithTxMap = HashMap<Hash<32>, BlockWithTx>;

impl<D: Domain> Facade<D> {
    pub fn query(&self) -> AsyncQueryFacade<D>
    where
        D: Clone + Send + Sync + 'static,
    {
        AsyncQueryFacade::new(self.inner.clone())
    }

    pub async fn get_block_by_tx_hash(
        &self,
        tx_hash: &[u8],
    ) -> Result<(Vec<u8>, TxOrder), StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        self.query()
            .block_by_tx_hash(tx_hash.to_vec())
            .await
            .map_err(log_and_500("failed to query block by tx hash"))?
            .ok_or(StatusCode::NOT_FOUND)
    }

    pub fn get_tip_slot(&self) -> Result<BlockSlot, StatusCode> {
        let tip = self
            .state()
            .read_cursor()
            .map_err(log_and_500("failed to read cursor from state"))?
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(tip.slot())
    }

    pub fn get_network_id(&self) -> Result<Network, StatusCode> {
        match self.genesis().shelley.network_id.as_ref() {
            Some(x) if x == "Mainnet" => Ok(Network::Mainnet),
            Some(x) if x == "Testnet" => Ok(Network::Testnet),
            _ => Err(StatusCode::INTERNAL_SERVER_ERROR),
        }
    }

    pub fn get_chain_summary(&self) -> Result<ChainSummary, StatusCode> {
        let summary = dolos_cardano::eras::load_era_summary::<D>(self.state())
            .map_err(log_and_500("failed to load era summary"))?;

        Ok(summary)
    }

    pub fn get_current_effective_pparams(&self) -> Result<PParamsSet, StatusCode> {
        let pparams = dolos_cardano::load_effective_pparams::<D>(self.state())
            .map_err(log_and_500("failed to load effective pparams"))?;

        Ok(pparams)
    }

    pub fn get_effective_pparams_for_epoch(
        &self,
        effective_in_epoch: Epoch,
        chain_summary: &ChainSummary,
    ) -> Result<PParamsSet, StatusCode> {
        let tip = self.get_tip_slot()?;
        let (current_epoch, _) = chain_summary.slot_epoch(tip);

        if effective_in_epoch == current_epoch {
            self.get_current_effective_pparams()
        } else {
            self.get_historical_effective_pparams(effective_in_epoch, chain_summary)
        }
    }

    pub fn get_epoch_log(
        &self,
        epoch: Epoch,
        chain_summary: &ChainSummary,
    ) -> Result<Option<EpochState>, StatusCode> {
        let slot = chain_summary.epoch_start(epoch);

        let log = self
            .archive()
            .read_log_typed::<EpochState>(slot, &())
            .map_err(log_and_500("failed to read epoch log from archive"))?;

        Ok(log)
    }

    pub fn get_historical_effective_pparams(
        &self,
        effective_in_epoch: Epoch,
        chain_summary: &ChainSummary,
    ) -> Result<PParamsSet, StatusCode> {
        let log = self
            .get_epoch_log(effective_in_epoch, chain_summary)?
            .ok_or_else(|| {
                tracing::error!(epoch = effective_in_epoch, "epoch log not found for epoch");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;

        // TODO: epoch logs should be its own structure without the excessive
        // multi-epoch values
        Ok(log.pparams.live().cloned().unwrap_or_default())
    }

    pub async fn get_tx(&self, hash: Hash<32>) -> Result<Option<EraCbor>, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let tx = self
            .query()
            .tx_cbor(hash.as_slice().to_vec())
            .await
            .map_err(log_and_500("failed to fetch tx cbor"))?;

        Ok(tx)
    }

    pub async fn get_tx_batch(
        &self,
        hashes: impl IntoIterator<Item = Hash<32>>,
    ) -> Result<TxMap, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let txs = self
            .query()
            .tx_cbor_batch(hashes)
            .await
            .map_err(log_and_500("failed to fetch tx cbor batch"))?;

        Ok(txs.into_iter().collect())
    }

    pub async fn get_block_with_tx_batch(
        &self,
        hashes: impl IntoIterator<Item = Hash<32>>,
    ) -> Result<BlockWithTxMap, StatusCode>
    where
        D: Clone + Send + Sync + 'static,
    {
        let mut out = BlockWithTxMap::new();
        for hash in hashes.into_iter() {
            let block = self
                .query()
                .block_by_tx_hash(hash.as_slice().to_vec())
                .await
                .map_err(log_and_500("failed to fetch block_with_tx batch"))?;
            if let Some(block) = block {
                out.insert(hash, block);
            }
        }

        Ok(out)
    }

    pub fn iter_cardano_entities<T>(
        &self,
        range: Option<RangeOf<T::Key>>,
    ) -> Result<impl Iterator<Item = Result<(T::Key, T), StateError>>, StatusCode>
    where
        T: StateEntity,
    {
        let mapped = self
            .state()
            .iter_entities_typed::<T>(range)
            .map_err(log_and_500("failed to iterate cardano entities"))?;

        Ok(mapped)
    }

    pub fn iter_cardano_logs_per_epoch<T>(
        &self,
        key: &T::Key,
        range: Range<Epoch>,
    ) -> Result<Vec<(Epoch, T)>, StatusCode>
    where
        T: LogEntity,
    {
        let summary = self.get_chain_summary()?;

        let mut out = vec![];
        for epoch in range {
            let slot = summary.epoch_start(epoch);
            if let Some(entity) = self
                .archive()
                .read_log_typed::<T>(slot, key)
                .map_err(log_and_500("failed to read log for epoch iteration"))?
            {
                out.push((epoch, entity));
            }
        }

        Ok(out)
    }

    pub fn read_cardano_entity<T>(&self, key: &T::Key) -> Result<Option<T>, StatusCode>
    where
        T: StateEntity,
    {
        self.state()
            .read_entity_typed::<T>(key)
            .map_err(log_and_500("failed to read cardano entity"))
    }

    pub fn cardano_entity_exists<T>(&self, key: &T::Key) -> Result<bool, StatusCode>
    where
        T: StateEntity,
    {
        Ok(self.read_cardano_entity::<T>(key)?.is_some())
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn get_tx_batch_reads_each_body_once_however_many_of_its_txs_are_asked() {
        use std::sync::atomic::Ordering;

        use dolos_core::{
            config::MinibfConfig, indexes::ArchiveIndexDelta, ArchiveStore as _,
            ArchiveWriter as _, ChainPoint, Domain as _,
        };
        use dolos_testing::{
            measured::MeasuredStores,
            synthetic::{build_synthetic_blocks, SyntheticBlockConfig},
            toy_domain::{MemoryStores, ToyDomain, ToyStores as _},
        };
        use pallas::ledger::traverse::MultiEraBlock;

        use crate::Facade;

        let domain = ToyDomain::with_stores(
            ToyDomain::new(None, None).genesis(),
            dolos_cardano::CardanoLogicConfig::default(),
            None,
            None,
            MeasuredStores::new(MemoryStores::open()),
        );
        let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig {
            block_count: 3,
            txs_per_block: 4,
            ..Default::default()
        });
        let writer = domain.archive().start_writer().unwrap();
        let mut hashes = Vec::new();
        let mut indexes = Vec::new();
        for raw in &blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            let tx_hashes: Vec<_> = block.txs().iter().map(|tx| tx.hash()).collect();
            writer
                .apply(&ChainPoint::Specific(block.slot(), block.hash()), raw)
                .unwrap();
            indexes.push(ArchiveIndexDelta {
                slot: block.slot(),
                block_hash: block.hash().to_vec(),
                block_number: Some(block.number()),
                tx_hashes: tx_hashes.iter().map(|hash| hash.to_vec()).collect(),
                tags: Vec::new(),
            });
            hashes.extend(tx_hashes);
        }
        writer.apply_index(&indexes).unwrap();
        writer.commit().unwrap();

        let reads = || {
            domain
                .archive()
                .counters
                .block_reads
                .load(Ordering::Relaxed)
        };
        let facade = Facade {
            inner: domain.clone(),
            config: MinibfConfig::new("[::]:0".parse().expect("invalid listen address")),
        };

        let before = reads();
        let txs = facade.get_tx_batch(hashes.iter().copied()).await.unwrap();

        assert_eq!(txs.len(), 12);
        assert!(txs.values().all(Option::is_some));
        assert_eq!(reads() - before, 3);
    }
}
