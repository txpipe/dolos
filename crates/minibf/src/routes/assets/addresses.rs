use std::{collections::HashMap, sync::Arc};

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use blockfrost_openapi::models::asset_addresses_inner::AssetAddressesInner;
use dolos_cardano::indexes::CardanoStateIndexExt;
use dolos_core::{ArchiveStore as _, BlockSlot, Domain, StateStore as _, TxoRef};
use itertools::Itertools;
use pallas::ledger::traverse::MultiEraOutput;

use crate::{
    error::Error,
    mapping::assets::resolve_asset,
    pagination::{Order, Pagination, PaginationParameters},
    Facade,
};

/// UTxOs of an asset read and decoded per blocking task. Each UTxO's chain
/// position comes from its stored value; only one that stores none (genesis,
/// AVVM, configured) costs an archive index lookup.
const ASSET_ADDRESS_CHUNK: usize = 256;

/// Sort key of a UTxO: its chain position (slot, then tx index), then its
/// output index, as Blockfrost ranks holders by their oldest UTxO. The tx index
/// is 0 for a UTxO that stores no position.
type HoldingKey = (BlockSlot, u16, u32);

/// Per address: the least key of a UTxO holding the asset, and the quantity
/// held.
type AssetHoldings = HashMap<String, (HoldingKey, u128)>;

pub async fn by_subject_addresses<D>(
    Path(subject): Path<String>,
    Query(params): Query<PaginationParameters>,
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<AssetAddressesInner>>, Error>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let pagination = Pagination::try_from(params.checked_from_to()?)?;
    let (asset, _) = resolve_asset(&domain, &subject).await?;

    let addresses = asset_holdings(&domain, asset, ASSET_ADDRESS_CHUNK).await?;

    let mut items = addresses
        .into_iter()
        .sorted_by_key(|(_, (sort, _))| *sort)
        .map(|(address, (_, amount))| AssetAddressesInner {
            address,
            quantity: amount.to_string(),
        })
        .collect_vec();

    if matches!(pagination.order, Order::Desc) {
        items.reverse();
    }

    let sorted = items
        .into_iter()
        .skip(pagination.skip())
        .take(pagination.count)
        .collect_vec();

    Ok(Json(sorted))
}

/// The holdings of every address with a UTxO that holds `asset`, `chunk`
/// UTxOs per blocking task.
async fn asset_holdings<D>(
    domain: &Facade<D>,
    asset: Vec<u8>,
    chunk: usize,
) -> Result<AssetHoldings, StatusCode>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let asset = Arc::new(asset);

    let utxoset = {
        let asset = asset.clone();
        domain
            .blocking(move |domain| {
                domain
                    .state()
                    .utxos_by_asset(&asset)
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
            })
            .await?
    };

    let mut refs = utxoset.into_iter().collect_vec();
    refs.sort();

    let mut addresses = AssetHoldings::new();

    for refs in refs.chunks(chunk.max(1)) {
        let refs = refs.to_vec();
        let asset = asset.clone();

        let holdings = domain
            .blocking(move |domain| chunk_holdings(&domain, refs, &asset))
            .await?;

        for (address, (sort, amount)) in holdings {
            addresses
                .entry(address)
                .and_modify(|entry| {
                    entry.0 = entry.0.min(sort);
                    entry.1 += amount;
                })
                .or_insert((sort, amount));
        }
    }

    Ok(addresses)
}

fn chunk_holdings<D>(
    domain: &Facade<D>,
    refs: Vec<TxoRef>,
    asset: &[u8],
) -> Result<AssetHoldings, StatusCode>
where
    D: Domain,
{
    let utxos = domain
        .state()
        .get_utxos(refs)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut addresses = AssetHoldings::new();
    for (txoref, eracbor) in utxos {
        let (slot, tx_index) = match eracbor.position() {
            Some(at) => (at.slot, at.tx_index),
            None => {
                let slot = domain
                    .archive()
                    .slot_by_tx_hash(txoref.0.as_slice())
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                    .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
                (slot, 0)
            }
        };
        let sort = (slot, tx_index, txoref.1);

        let utxo = MultiEraOutput::decode(eracbor.era().try_into().unwrap(), eracbor.cbor())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let amount = utxo
            .value()
            .assets()
            .iter()
            .flat_map(|x| {
                let subject = x.policy().to_vec();
                x.assets()
                    .iter()
                    .find(|x| [subject.as_slice(), x.name()].concat() == asset)
                    .map(|x| x.any_coin() as u128)
            })
            .sum();

        // an output before Conway may name the asset with a quantity of
        // zero: it holds none, and Blockfrost counts no such output
        if amount == 0 {
            continue;
        }

        addresses
            .entry(
                utxo.address()
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                    .to_string(),
            )
            .and_modify(|entry| {
                entry.0 = entry.0.min(sort);
                entry.1 += amount;
            })
            .or_insert((sort, amount));
    }

    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        mapping::assets::decode_asset_subject,
        routes::assets::testing::*,
        test_support::{health_beside, TestApp, TestFault, SLOW_READ},
    };
    use dolos_core::{
        async_query::BlockMetaResolver, EraCbor, StateWriter as _, UtxoSetDelta, UtxoValue,
    };
    use dolos_testing::{synthetic::SyntheticBlockConfig, MIN_UTXO_AMOUNT};
    use pallas::{
        codec::utils::Bytes,
        crypto::hash::Hash,
        ledger::{
            addresses::{Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart},
            primitives::conway::{
                PositiveCoin, PostAlonzoTransactionOutput, TransactionOutput, Value,
            },
        },
    };
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn assets_by_subject_addresses_happy_path() {
        let app = TestApp::new();
        let asset = app.vectors().asset_unit.as_str();
        let path = format!("/assets/{asset}/addresses");
        let (status, bytes) = app.get_bytes(&path).await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let addresses: Vec<AssetAddressesInner> =
            serde_json::from_slice(&bytes).expect("failed to parse asset addresses");
        assert!(!addresses.is_empty());
    }

    #[tokio::test]
    async fn assets_by_subject_addresses_bad_request() {
        let app = TestApp::new();
        for asset in invalid_assets().into_iter().chain(odd_assets()) {
            let path = format!("/assets/{asset}/addresses");
            assert_status(&app, &path, StatusCode::BAD_REQUEST).await;
        }
    }

    #[tokio::test]
    async fn assets_by_subject_addresses_not_found() {
        let app = TestApp::new();
        let path = format!("/assets/{}/addresses", missing_asset());
        assert_status(&app, &path, StatusCode::NOT_FOUND).await;
    }

    #[tokio::test]
    async fn assets_by_subject_addresses_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        let asset = app.vectors().asset_unit.as_str();
        let path = format!("/assets/{asset}/addresses");
        assert_status(&app, &path, StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn slow_asset_addresses_do_not_stall_health() {
        let app = TestApp::new_with_fault(Some(TestFault::SlowUtxoReads(SLOW_READ)));
        let path = format!("/assets/{}/addresses", app.vectors().asset_unit);

        assert_eq!(health_beside(&app, &path).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn chunked_asset_holdings_match_unchunked() {
        let app = TestApp::new();
        let facade = app.facade();
        let asset = decode_asset_subject(&app.vectors().asset_unit).expect("asset subject");

        let utxos = facade.state().utxos_by_asset(&asset).expect("asset refs");
        assert!(utxos.len() > 2, "too few utxos to split into chunks");

        let whole = asset_holdings(&facade, asset.clone(), usize::MAX)
            .await
            .expect("holdings");

        for chunk in [1, 2] {
            let chunked = asset_holdings(&facade, asset.clone(), chunk)
                .await
                .expect("holdings");
            assert_eq!(chunked, whole);
        }
    }

    /// The synthetic asset's subject: every synthetic tx pays it at output 0.
    fn synthetic_asset() -> Vec<u8> {
        let cfg = SyntheticBlockConfig::default();
        [cfg.policy_id.as_slice(), cfg.asset_name.as_bytes()].concat()
    }

    /// An output paying `quantity` of the synthetic asset to the enterprise
    /// address of key hash `[key; 28]`.
    fn asset_output(key: u8, quantity: u64) -> EraCbor {
        let cfg = SyntheticBlockConfig::default();
        let address = ShelleyAddress::new(
            Network::Testnet,
            ShelleyPaymentPart::key_hash(Hash::from([key; 28])),
            ShelleyDelegationPart::Null,
        );
        let multi = BTreeMap::from_iter([(
            Hash::from(cfg.policy_id),
            BTreeMap::from_iter([(
                Bytes::from(cfg.asset_name.into_bytes()),
                PositiveCoin::try_from(quantity).expect("non-zero quantity"),
            )]),
        )]);
        let output = TransactionOutput::PostAlonzo(
            PostAlonzoTransactionOutput {
                address: address.to_vec().into(),
                value: Value::Multiasset(MIN_UTXO_AMOUNT, multi),
                datum_option: None,
                script_ref: None,
            }
            .into(),
        );

        EraCbor(
            pallas::ledger::traverse::Era::Conway.into(),
            pallas::codec::minicbor::to_vec(&output).expect("encode output"),
        )
    }

    /// An Alonzo output to the enterprise address of key hash `[key; 28]`
    /// that names the synthetic asset with a quantity of zero, which an
    /// output before Conway may do.
    fn zero_asset_output(key: u8) -> EraCbor {
        use pallas::ledger::primitives::alonzo;

        let cfg = SyntheticBlockConfig::default();
        let address = ShelleyAddress::new(
            Network::Testnet,
            ShelleyPaymentPart::key_hash(Hash::from([key; 28])),
            ShelleyDelegationPart::Null,
        );
        let multi = BTreeMap::from_iter([(
            Hash::from(cfg.policy_id),
            BTreeMap::from_iter([(Bytes::from(cfg.asset_name.into_bytes()), 0)]),
        )]);
        let output = alonzo::TransactionOutput {
            address: address.to_vec().into(),
            amount: alonzo::Value::Multiasset(MIN_UTXO_AMOUNT, multi),
            datum_hash: None,
        };

        EraCbor(
            pallas::ledger::traverse::Era::Alonzo.into(),
            pallas::codec::minicbor::to_vec(&output).expect("encode output"),
        )
    }

    /// An address whose only output names the asset with a quantity of zero
    /// holds none of it and is not listed, as on Blockfrost, and such an
    /// output adds nothing to an address that also holds the asset.
    #[tokio::test]
    async fn an_output_naming_the_asset_at_zero_makes_no_holder() {
        fn bech32(key: u8) -> String {
            ShelleyAddress::new(
                Network::Testnet,
                ShelleyPaymentPart::key_hash(Hash::from([key; 28])),
                ShelleyDelegationPart::Null,
            )
            .to_bech32()
            .expect("bech32 address")
        }

        let cfg = SyntheticBlockConfig {
            block_count: 4,
            txs_per_block: 3,
            ..Default::default()
        };

        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, _| {
            let mut refs: Vec<_> = domain
                .state()
                .utxos_by_asset(&synthetic_asset())
                .expect("asset refs")
                .into_iter()
                .collect();
            refs.sort();

            let current = domain.state().get_utxos(refs.clone()).expect("asset utxos");
            let produced_utxo = refs
                .iter()
                .enumerate()
                .map(|(i, txo_ref)| {
                    let output = match i {
                        0 => zero_asset_output(0xa0),
                        1 => zero_asset_output(0xb0),
                        2 => asset_output(0xb0, 7),
                        _ => asset_output(0xc0, 1),
                    };
                    let position = current[txo_ref].position();
                    (txo_ref.clone(), Arc::new(UtxoValue::new(output, position)))
                })
                .collect();

            let writer = domain.state().start_writer().expect("state writer");
            writer
                .apply_utxoset(&UtxoSetDelta {
                    produced_utxo,
                    ..Default::default()
                })
                .expect("replace asset utxos");
            writer.commit().expect("commit asset utxos");
        });

        let asset = hex::encode(synthetic_asset());
        let (status, bytes) = app.get_bytes(&format!("/assets/{asset}/addresses")).await;
        assert_eq!(status, StatusCode::OK);
        let mut holders: Vec<AssetAddressesInner> = serde_json::from_slice(&bytes).unwrap();
        holders.sort_by(|a, b| a.address.cmp(&b.address));

        let mut expected = vec![(bech32(0xb0), "7"), (bech32(0xc0), "9")];
        expected.sort();

        assert_eq!(
            holders
                .iter()
                .map(|x| (x.address.clone(), x.quantity.as_str()))
                .collect::<Vec<_>>(),
            expected
        );
    }

    /// Four blocks of three txs, each tx paying the asset at output 0, so the
    /// UTxOs of one block tie on slot and output index. The `i`-th asset UTxO
    /// in ref order (not chain order) goes to the address of key `holder(i)`
    /// with quantity `i + 1`; those in `positionless` store no position.
    fn chain_with_holders(holder: fn(usize) -> u8, positionless: &'static [usize]) -> TestApp {
        let cfg = SyntheticBlockConfig {
            block_count: 4,
            txs_per_block: 3,
            ..Default::default()
        };

        TestApp::new_with_cfg_and_setup(cfg, move |domain, _| {
            let mut refs: Vec<_> = domain
                .state()
                .utxos_by_asset(&synthetic_asset())
                .expect("asset refs")
                .into_iter()
                .collect();
            refs.sort();
            assert_eq!(refs.len(), 12, "one asset UTxO per synthetic tx");

            let current = domain.state().get_utxos(refs.clone()).expect("asset utxos");
            let produced_utxo = refs
                .iter()
                .enumerate()
                .map(|(i, txo_ref)| {
                    let position = current[txo_ref].position();
                    assert!(position.is_some(), "a block's UTxO stores its position");
                    let position = position.filter(|_| !positionless.contains(&i));
                    let output = asset_output(holder(i), i as u64 + 1);
                    (txo_ref.clone(), Arc::new(UtxoValue::new(output, position)))
                })
                .collect();

            let writer = domain.state().start_writer().expect("state writer");
            writer
                .apply_utxoset(&UtxoSetDelta {
                    produced_utxo,
                    ..Default::default()
                })
                .expect("replace asset utxos");
            writer.commit().expect("commit asset utxos");
        })
    }

    /// The route's holders, located by the archive's tx lookup as before the
    /// stored positions: per address the least `(slot, output index)` and the
    /// quantity summed.
    fn lookup_holdings(app: &TestApp) -> HashMap<String, ((BlockSlot, u32), u128)> {
        let facade = app.facade();
        let asset = synthetic_asset();
        let refs = facade.state().utxos_by_asset(&asset).expect("asset refs");
        let utxos = facade
            .state()
            .get_utxos(refs.into_iter().collect())
            .expect("asset utxos");

        let mut holdings = HashMap::<String, ((BlockSlot, u32), u128)>::new();
        for (txo_ref, value) in utxos {
            let slot = facade
                .archive()
                .slot_by_tx_hash(txo_ref.0.as_slice())
                .expect("archive lookup")
                .expect("tx in archive");
            let output = MultiEraOutput::try_from(value.as_ref()).expect("decode output");
            let amount: u128 = output
                .value()
                .assets()
                .iter()
                .flat_map(|ma| ma.assets())
                .map(|a| a.any_coin() as u128)
                .sum();
            let address = output.address().expect("address").to_string();

            let key = (slot, txo_ref.1);
            holdings
                .entry(address)
                .and_modify(|entry| {
                    entry.0 = entry.0.min(key);
                    entry.1 += amount;
                })
                .or_insert((key, amount));
        }

        holdings
    }

    /// The stored positions give each holder the slot, output index and
    /// quantity the archive lookup gives, a UTxO without a stored position
    /// included, and only that UTxO costs a lookup.
    #[tokio::test]
    async fn stored_positions_match_the_archive_lookup() {
        // five holders over twelve UTxOs, so holders keep their least key
        let app = chain_with_holders(|i| 1 + (i % 5) as u8, &[0]);
        let facade = app.facade();

        let before = facade.inner.tx_lookups();
        let holdings = asset_holdings(&facade, synthetic_asset(), ASSET_ADDRESS_CHUNK)
            .await
            .expect("holdings");
        assert_eq!(facade.inner.tx_lookups() - before, 1);

        let expected = lookup_holdings(&app);
        assert_eq!(expected.len(), 5);

        let got: HashMap<_, _> = holdings
            .into_iter()
            .map(|(address, ((slot, _, index), amount))| (address, ((slot, index), amount)))
            .collect();
        assert_eq!(got, expected);
    }

    /// With every UTxO storing its position, the holdings are computed without
    /// reading the archive.
    #[tokio::test]
    async fn stored_positions_read_no_archive() {
        let healthy = TestApp::new();
        let broken = TestApp::new_with_fault(Some(TestFault::ArchiveStoreError));
        let asset = decode_asset_subject(&healthy.vectors().asset_unit).expect("asset subject");

        let facade = broken.facade();
        let refs = facade.state().utxos_by_asset(&asset).expect("asset refs");
        let utxos = facade
            .state()
            .get_utxos(refs.into_iter().collect())
            .expect("asset utxos");
        assert!(!utxos.is_empty());
        assert!(utxos.values().all(|value| value.position().is_some()));

        let got = asset_holdings(&facade, asset.clone(), ASSET_ADDRESS_CHUNK)
            .await
            .expect("holdings without the archive");
        let expected = asset_holdings(&healthy.facade(), asset, ASSET_ADDRESS_CHUNK)
            .await
            .expect("holdings");
        assert_eq!(got, expected);
        assert_eq!(healthy.facade().inner.tx_lookups(), 0);
    }

    async fn route_addresses(app: &TestApp, query: &str) -> Vec<String> {
        let path = format!(
            "/assets/{}/addresses?{query}",
            hex::encode(synthetic_asset())
        );
        let (status, bytes) = app.get_bytes(&path).await;
        assert_eq!(status, StatusCode::OK, "{path}");

        serde_json::from_slice::<Vec<AssetAddressesInner>>(&bytes)
            .expect("failed to parse asset addresses")
            .into_iter()
            .map(|item| item.address)
            .collect()
    }

    /// Holders of one slot rank by tx index before output index, as Blockfrost
    /// ranks them by chain position. One block: tx 0 pays A at output 1, tx 1
    /// pays B at output 0 and tx 2 pays A at output 0; tx 0's output 0 is
    /// spent. A ranks by its tx-0 UTxO, ahead of B.
    #[tokio::test]
    async fn tx_index_ranks_before_output_index() {
        use dolos_cardano::indexes::utxo_tags;
        use dolos_core::{indexes::UtxoIndexDelta, UtxoPosition};

        let cfg = SyntheticBlockConfig {
            block_count: 1,
            txs_per_block: 3,
            ..Default::default()
        };

        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let block = &vectors.blocks[0];
            let tx = |i: usize| -> Hash<32> { block.tx_hashes[i].parse().expect("tx hash") };
            let at = |i: u16| Some(UtxoPosition::new(block.slot, i));

            let spent = TxoRef(tx(0), 0);
            let spent_value = domain
                .state()
                .get_utxos(vec![spent.clone()])
                .expect("spent utxo")
                .remove(&spent)
                .expect("tx 0 pays the asset at output 0");
            let spent_output = MultiEraOutput::try_from(spent_value.as_ref()).expect("decode");

            let added = (TxoRef(tx(0), 1), at(0), asset_output(1, 1));
            let rows = [
                added.clone(),
                (TxoRef(tx(1), 0), at(1), asset_output(2, 1)),
                (TxoRef(tx(2), 0), at(2), asset_output(1, 1)),
            ];

            let added_output = MultiEraOutput::try_from(&added.2).expect("decode output");
            let tags = UtxoIndexDelta {
                produced: vec![(added.0.clone(), added.1, utxo_tags(&added_output))],
                consumed: vec![(spent.clone(), at(0), utxo_tags(&spent_output))],
            };

            let writer = domain.state().start_writer().expect("state writer");
            writer
                .apply_utxoset(&UtxoSetDelta {
                    produced_utxo: rows
                        .iter()
                        .map(|(txo_ref, position, output)| {
                            let value = UtxoValue::new(output.clone(), *position);
                            (txo_ref.clone(), Arc::new(value))
                        })
                        .collect(),
                    consumed_utxo: [(spent.clone(), spent_value.clone())].into(),
                    ..Default::default()
                })
                .expect("write asset utxos");
            writer
                .apply_utxo_tags(&tags)
                .expect("retag the asset utxos");
            writer.commit().expect("commit asset utxos");
        });

        let address = |key: u8| {
            let output = asset_output(key, 1);
            let output = MultiEraOutput::try_from(&output).expect("decode output");
            output.address().expect("address").to_string()
        };
        // A (slot, 0, 1), B (slot, 1, 0)
        let asc = vec![address(1), address(2)];
        let desc: Vec<_> = asc.iter().rev().cloned().collect();

        assert_eq!(route_addresses(&app, "order=asc").await, asc);
        assert_eq!(route_addresses(&app, "order=desc").await, desc);
    }

    /// Holders paid by one tx rank by output index on every request: without
    /// it they tie, and a tie comes out in a different order per request. One
    /// block of one tx: it pays C at output 0 and A at output 1.
    #[tokio::test]
    async fn output_index_ranks_holders_of_one_tx() {
        use dolos_cardano::indexes::utxo_tags;
        use dolos_core::{indexes::UtxoIndexDelta, UtxoPosition};

        let cfg = SyntheticBlockConfig {
            block_count: 1,
            txs_per_block: 1,
            ..Default::default()
        };

        let app = TestApp::new_with_cfg_and_setup(cfg, |domain, vectors| {
            let block = &vectors.blocks[0];
            let tx: Hash<32> = block.tx_hashes[0].parse().expect("tx hash");
            let at = Some(UtxoPosition::new(block.slot, 0));

            let added = (TxoRef(tx, 1), asset_output(1, 1));
            let rows = [(TxoRef(tx, 0), asset_output(3, 1)), added.clone()];

            let added_output = MultiEraOutput::try_from(&added.1).expect("decode output");
            let tags = UtxoIndexDelta {
                produced: vec![(added.0.clone(), at, utxo_tags(&added_output))],
                consumed: vec![],
            };

            let writer = domain.state().start_writer().expect("state writer");
            writer
                .apply_utxoset(&UtxoSetDelta {
                    produced_utxo: rows
                        .iter()
                        .map(|(txo_ref, output)| {
                            let value = UtxoValue::new(output.clone(), at);
                            (txo_ref.clone(), Arc::new(value))
                        })
                        .collect(),
                    ..Default::default()
                })
                .expect("write asset utxos");
            writer.apply_utxo_tags(&tags).expect("tag the added utxo");
            writer.commit().expect("commit asset utxos");
        });

        let address = |key: u8| {
            let output = asset_output(key, 1);
            let output = MultiEraOutput::try_from(&output).expect("decode output");
            output.address().expect("address").to_string()
        };
        // C (slot, 0, 0), A (slot, 0, 1)
        let asc = vec![address(3), address(1)];
        let desc: Vec<_> = asc.iter().rev().cloned().collect();

        for (name, expected) in [("asc", asc), ("desc", desc)] {
            for _ in 0..20 {
                let got = route_addresses(&app, &format!("order={name}")).await;
                assert_eq!(got, expected, "order={name}");
            }
        }
    }

    /// Holders of one slot come out in tx-index order on every request, in
    /// both orders, whole and across pages that cut a slot.
    #[tokio::test]
    async fn holders_of_one_slot_come_out_in_tx_index_order() {
        // one holder per UTxO, keys descending in ref order
        let app = chain_with_holders(|i| 0x80 - i as u8, &[]);
        let facade = app.facade();

        let refs = facade
            .state()
            .utxos_by_asset(&synthetic_asset())
            .expect("asset refs");
        let utxos = facade
            .state()
            .get_utxos(refs.into_iter().collect())
            .expect("asset utxos");
        let blocks = BlockMetaResolver::new(facade.query())
            .resolve_batch(utxos.keys().map(|txo_ref| txo_ref.0))
            .await
            .expect("block metadata");

        let mut holders: Vec<_> = utxos
            .iter()
            .map(|(txo_ref, value)| {
                let meta = &blocks[&txo_ref.0];
                let output = MultiEraOutput::try_from(value.as_ref()).expect("decode output");
                let address = output.address().expect("address").to_string();
                ((meta.slot, meta.tx_index, txo_ref.1), address)
            })
            .collect();
        holders.sort();

        // the fixture must put several holders in one slot
        assert!(holders.windows(2).any(|w| w[0].0 .0 == w[1].0 .0));

        let asc: Vec<_> = holders.into_iter().map(|(_, address)| address).collect();
        let desc: Vec<_> = asc.iter().rev().cloned().collect();

        for (name, expected) in [("asc", asc), ("desc", desc)] {
            for _ in 0..20 {
                let whole = route_addresses(&app, &format!("order={name}")).await;
                assert_eq!(whole, expected, "order={name}");
            }

            let mut paged = Vec::new();
            for page in 1.. {
                let addresses =
                    route_addresses(&app, &format!("order={name}&count=2&page={page}")).await;
                if addresses.is_empty() {
                    break;
                }
                paged.extend(addresses);
            }
            assert_eq!(paged, expected, "order={name}, paged");
        }
    }
}
