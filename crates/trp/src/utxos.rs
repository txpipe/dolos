use std::collections::HashSet;

use dolos_cardano::indexes::{utxo_dimensions, utxo_tags};
use dolos_core::{Domain, MempoolAwareUtxoStore, StateError, TagDimension, TxoRef};
use pallas::ledger::traverse::MultiEraOutput;
use tx3_resolver::{Error as Tx3Error, UtxoPattern, UtxoRef, UtxoSet, UtxoStore};

use crate::{
    mapping::{from_tx3_utxoref, into_tx3_utxo, into_tx3_utxoref},
    Error,
};

/// Whether `output` carries the live-UTxO tag `(dimension, key)`.
///
/// The state store answers a tag lookup from the tags `utxo_tags` derived when
/// the output was committed; a pending output has no stored tags, so the
/// mempool side derives them the same way and keeps the outputs that match.
fn has_tag(output: &MultiEraOutput<'_>, dimension: TagDimension, key: &[u8]) -> bool {
    utxo_tags(output)
        .iter()
        .any(|tag| tag.dimension == dimension && tag.key == key)
}

fn search_state_utxos<D: Domain>(
    pattern: &UtxoPattern<'_>,
    store: &MempoolAwareUtxoStore<D>,
) -> Result<HashSet<TxoRef>, StateError> {
    let (dimension, key) = match pattern {
        UtxoPattern::ByAddress(address) => (utxo_dimensions::ADDRESS, address.to_vec()),
        UtxoPattern::ByAssetPolicy(policy) => (utxo_dimensions::POLICY, policy.to_vec()),
        UtxoPattern::ByAsset(policy, name) => (utxo_dimensions::ASSET, [*policy, *name].concat()),
    };

    store.get_utxos_by_tag(dimension, &key, |output| has_tag(output, dimension, &key))
}

pub struct UtxoStoreAdapter<'a, D: Domain> {
    inner: MempoolAwareUtxoStore<'a, D>,
}

impl<'a, D: Domain> UtxoStoreAdapter<'a, D> {
    pub fn new(inner: MempoolAwareUtxoStore<'a, D>) -> Self {
        Self { inner }
    }

    async fn narrow_refs(&self, pattern: UtxoPattern<'_>) -> Result<HashSet<UtxoRef>, Error> {
        let refs = search_state_utxos::<D>(&pattern, &self.inner)?;

        let mapped = refs.into_iter().map(into_tx3_utxoref).collect();

        Ok(mapped)
    }

    async fn fetch_utxos(&self, refs: HashSet<UtxoRef>) -> Result<UtxoSet, Error> {
        let refs: HashSet<_> = refs.into_iter().map(from_tx3_utxoref).collect();

        let utxos = self.inner.get_utxos(refs)?;

        let utxos = utxos
            .into_iter()
            .map(|(txoref, utxo)| into_tx3_utxo(txoref, utxo))
            .collect::<Result<_, _>>()?;

        Ok(utxos)
    }
}

impl<'a, D: Domain> UtxoStore for UtxoStoreAdapter<'a, D> {
    async fn narrow_refs(&self, pattern: UtxoPattern<'_>) -> Result<HashSet<UtxoRef>, Tx3Error> {
        self.narrow_refs(pattern)
            .await
            .map_err(|e| Tx3Error::StoreError(e.to_string()))
    }

    async fn fetch_utxos(&self, refs: HashSet<UtxoRef>) -> Result<UtxoSet, Tx3Error> {
        self.fetch_utxos(refs)
            .await
            .map_err(|e| Tx3Error::StoreError(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use dolos_core::{Domain as _, MempoolStore as _};
    use dolos_testing::toy_domain::ToyDomain;
    use dolos_testing::{
        mempool::make_test_mempool_tx_producing, utxo_with_random_amount, utxo_with_random_asset,
        TestAddress, TestAsset,
    };

    use super::*;
    use crate::methods::tests::setup_test_context_with_metrics;
    use crate::metrics::Metrics;

    /// The refs a pattern narrows to, with a pending transaction producing
    /// `#0` (Dave, lovelace only) and `#1` (Eve, holding Hosky).
    async fn narrow_with_pending(pattern: UtxoPattern<'_>) -> (HashSet<UtxoRef>, UtxoRef, UtxoRef) {
        let context = setup_test_context_with_metrics(Metrics::default()).await;

        let tx = make_test_mempool_tx_producing(
            &[
                utxo_with_random_amount(TestAddress::Dave, 2_000_000..3_000_000),
                utxo_with_random_asset(TestAddress::Eve, TestAsset::Hosky, 1..10),
            ],
            0,
        );
        let hash = tx.hash;
        context.domain.mempool().receive(tx).unwrap();

        let store = MempoolAwareUtxoStore::<ToyDomain>::new(
            context.domain.state(),
            context.domain.mempool(),
        );
        let refs = UtxoStoreAdapter::new(store)
            .narrow_refs(pattern)
            .await
            .unwrap();

        let pending = |index| into_tx3_utxoref(TxoRef(hash, index));

        (refs, pending(0), pending(1))
    }

    #[tokio::test]
    async fn by_address_keeps_only_the_pending_outputs_at_that_address() {
        let dave = TestAddress::Dave.to_bytes();
        let (refs, to_dave, to_eve) = narrow_with_pending(UtxoPattern::ByAddress(&dave)).await;

        assert!(refs.contains(&to_dave));
        assert!(!refs.contains(&to_eve));
    }

    #[tokio::test]
    async fn by_address_leaves_out_pending_outputs_to_other_addresses() {
        let carol = TestAddress::Carol.to_bytes();
        let (refs, to_dave, to_eve) = narrow_with_pending(UtxoPattern::ByAddress(&carol)).await;

        assert!(!refs.contains(&to_dave));
        assert!(!refs.contains(&to_eve));
        // Carol's confirmed outputs are still found.
        assert!(!refs.is_empty());
    }

    #[tokio::test]
    async fn by_policy_keeps_only_the_pending_outputs_holding_it() {
        let hosky = TestAsset::Hosky.policy();
        let (refs, to_dave, to_eve) =
            narrow_with_pending(UtxoPattern::ByAssetPolicy(hosky.as_ref())).await;

        assert!(refs.contains(&to_eve));
        assert!(!refs.contains(&to_dave));
    }

    #[tokio::test]
    async fn by_asset_keeps_only_the_pending_outputs_holding_it() {
        let policy = TestAsset::Hosky.policy();
        let name = TestAsset::Hosky.name().unwrap();
        let (refs, to_dave, to_eve) =
            narrow_with_pending(UtxoPattern::ByAsset(policy.as_ref(), name)).await;

        assert!(refs.contains(&to_eve));
        assert!(!refs.contains(&to_dave));

        let policy = TestAsset::Snek.policy();
        let name = TestAsset::Snek.name().unwrap();
        let (refs, to_dave, to_eve) =
            narrow_with_pending(UtxoPattern::ByAsset(policy.as_ref(), name)).await;

        assert!(!refs.contains(&to_dave));
        assert!(!refs.contains(&to_eve));
    }
}
