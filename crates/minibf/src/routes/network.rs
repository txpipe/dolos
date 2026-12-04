use axum::{extract::State, http::StatusCode, Json};
use blockfrost_openapi::models::{
    network::Network, network_eras_inner::NetworkErasInner,
    network_eras_inner_end::NetworkErasInnerEnd,
    network_eras_inner_parameters::NetworkErasInnerParameters,
    network_eras_inner_start::NetworkErasInnerStart, network_stake::NetworkStake,
    network_supply::NetworkSupply,
};
use dolos_cardano::{
    model::EpochState, mutable_slots, AccountState, EraProtocol, EraSummary, FixedNamespace,
};
use dolos_core::{BlockSlot, Domain, Genesis, StateStore};

use crate::{mapping::IntoModel, routes::genesis::parse_datetime_into_timestamp, Facade};

struct ChainModelBuilder<'a> {
    tip: BlockSlot,
    eras: Vec<(u16, EraSummary)>,
    genesis: &'a Genesis,
}

impl<'a> IntoModel<Vec<NetworkErasInner>> for ChainModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<NetworkErasInner>, StatusCode> {
        let system_start = self
            .genesis
            .shelley
            .system_start
            .as_ref()
            .map(|x| parse_datetime_into_timestamp(x))
            .transpose()?
            .unwrap_or_default() as u64;

        let mut out = vec![];

        // Special, hardcoded stuff.
        let known_hardforks = [2, 3, 4, 5, 7, 9];
        let mut previous = match self.genesis.shelley.network_magic {
            Some(764824073) => {
                let epoch_length = 21600;
                let slot_length = 20;
                let safe_zone = 4320;
                let end_epoch = 208;

                NetworkErasInner {
                    start: Box::new(NetworkErasInnerStart {
                        time: 0,
                        slot: 0,
                        epoch: 0,
                    }),
                    end: Box::new(NetworkErasInnerEnd {
                        time: end_epoch * epoch_length * slot_length,
                        slot: end_epoch * epoch_length,
                        epoch: end_epoch,
                    }),
                    parameters: Box::new(NetworkErasInnerParameters {
                        epoch_length,
                        slot_length,
                        safe_zone,
                    }),
                }
            }
            Some(1) => {
                let epoch_length = 21600;
                let slot_length = 20;
                let safe_zone = 4320;
                let end_epoch = 4;

                NetworkErasInner {
                    start: Box::new(NetworkErasInnerStart {
                        time: 0,
                        slot: 0,
                        epoch: 0,
                    }),
                    end: Box::new(NetworkErasInnerEnd {
                        time: end_epoch * epoch_length * slot_length,
                        slot: end_epoch * epoch_length,
                        epoch: end_epoch,
                    }),
                    parameters: Box::new(NetworkErasInnerParameters {
                        epoch_length,
                        slot_length,
                        safe_zone,
                    }),
                }
            }
            Some(2) => {
                let epoch_length = 4320;
                let slot_length = 20;
                let safe_zone = 864;
                let end_epoch = 0;

                out.push(NetworkErasInner {
                    start: Box::new(NetworkErasInnerStart {
                        time: 0,
                        slot: 0,
                        epoch: 0,
                    }),
                    end: Box::new(NetworkErasInnerEnd {
                        time: end_epoch * epoch_length * slot_length,
                        slot: end_epoch * epoch_length,
                        epoch: end_epoch,
                    }),
                    parameters: Box::new(NetworkErasInnerParameters {
                        epoch_length,
                        slot_length,
                        safe_zone,
                    }),
                });

                // In the case of preview, we add the skipped eras
                let other = NetworkErasInner {
                    start: Box::new(NetworkErasInnerStart {
                        time: 0,
                        slot: 0,
                        epoch: 0,
                    }),
                    end: Box::new(NetworkErasInnerEnd {
                        time: end_epoch * epoch_length * slot_length,
                        slot: end_epoch * epoch_length,
                        epoch: end_epoch,
                    }),
                    parameters: Box::new(NetworkErasInnerParameters {
                        epoch_length: self.genesis.shelley.epoch_length.unwrap() as i32,
                        slot_length: self.genesis.shelley.slot_length.unwrap() as i32,
                        safe_zone: mutable_slots(self.genesis) as i32,
                    }),
                };
                out.push(other.clone());
                out.push(other.clone());
                out.push(other.clone());
                other
            }
            _ => return Err(StatusCode::INTERNAL_SERVER_ERROR),
        };

        let eras: Vec<_> = self
            .eras
            .iter()
            .filter(|(protocol, _)| known_hardforks.contains(protocol))
            .collect();

        let safe_zone = mutable_slots(self.genesis);

        for (_, era) in eras {
            let start_time = era.slot_time(era.start.slot);
            let start_delta = start_time - system_start;

            // Calculate for the final one. The rest will be overwritten
            let (end_slot, end_epoch) = safe_zone_horizon(era, self.tip, safe_zone);
            let end_time = era.slot_time(end_slot);
            let end_delta = end_time - system_start;

            previous.end = Box::new(NetworkErasInnerEnd {
                time: start_delta as i32,
                slot: era.start.slot as i32,
                epoch: era.start.epoch as i32,
            });
            let current = NetworkErasInner {
                start: Box::new(NetworkErasInnerStart {
                    time: start_delta as i32,
                    slot: era.start.slot as i32,
                    epoch: era.start.epoch as i32,
                }),
                end: Box::new(NetworkErasInnerEnd {
                    time: end_delta as i32,
                    slot: end_slot as i32,
                    epoch: end_epoch as i32,
                }),
                parameters: Box::new(NetworkErasInnerParameters {
                    epoch_length: era.epoch_length as i32,
                    slot_length: era.slot_length as i32,
                    safe_zone: safe_zone as i32,
                }),
            };

            out.push(previous.clone());
            previous = current;
        }
        out.push(previous);

        Ok(out)
    }
}

/// Where the open era ends: the first epoch boundary at or after
/// `max(tip + 1, era start) + safe_zone`, as cardano-node's era history and
/// Blockfrost report it. Clients that convert slots to time (Hydra, Atlas)
/// need the era to reach past the tip.
fn safe_zone_horizon(era: &EraSummary, tip: BlockSlot, safe_zone: u64) -> (BlockSlot, u64) {
    let from = tip.saturating_add(1).max(era.start.slot);
    let reach = from + safe_zone - era.start.slot;
    let epochs = reach.div_ceil(era.epoch_length);

    (
        era.start.slot + epochs * era.epoch_length,
        era.start.epoch + epochs,
    )
}

pub async fn eras<D: Domain>(
    State(domain): State<Facade<D>>,
) -> Result<Json<Vec<NetworkErasInner>>, StatusCode> {
    let genesis = domain.genesis();
    let tip = domain
        .get_tip_slot()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let eras = domain
        .state()
        .iter_entities_typed::<EraSummary>(EraSummary::NS, None)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map(|x| {
            let (key, era) = x.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let protocol = EraProtocol::from(key);
            Ok((protocol.into(), era))
        })
        .collect::<Result<Vec<_>, StatusCode>>()?;

    let builder = ChainModelBuilder {
        eras,
        genesis: &genesis,
        tip,
    };

    let model = builder.into_model()?;
    Ok(Json(model))
}

struct NetworkModelBuilder<'a> {
    genesis: &'a Genesis,
    active: EpochState,
    live_stake: u64,
    active_stake: u64,
}

impl<'a> IntoModel<Network> for NetworkModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<Network, StatusCode> {
        let max_supply = self.genesis.shelley.max_lovelace_supply.unwrap_or_default();

        // TODO: check why we have this semantic discrepancy. BF uses the name
        // `total_supply` for what we call `circulating`. For BF, the `circulating`
        // supply is total supply minus deposits.
        let total_supply = self.active.initial_pots.circulating();
        let circulating = self.active.initial_pots.utxos + self.active.initial_pots.rewards;

        Ok(Network {
            supply: Box::new(NetworkSupply {
                max: max_supply.to_string(),
                total: total_supply.to_string(),
                circulating: circulating.to_string(),
                locked: self.active.initial_pots.utxos.to_string(),
                treasury: self.active.initial_pots.treasury.to_string(),
                reserves: self.active.initial_pots.reserves.to_string(),
            }),
            // TODO: should compute snapshots as we do during sweep
            stake: Box::new(NetworkStake {
                live: self.live_stake.to_string(),
                active: self.active_stake.to_string(),
            }),
        })
    }
}

fn compute_network_sync<D: Domain>(domain: Facade<D>) -> Result<Network, StatusCode>
where
    Option<EpochState>: From<D::Entity>,
{
    let genesis = domain.genesis();

    let active = dolos_cardano::load_epoch::<D>(domain.state())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut live_stake = 0;
    let mut active_stake = 0;

    let accounts = domain
        .state()
        .iter_entities_typed::<AccountState>(AccountState::NS, None)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    for account in accounts {
        let (_, account) = account.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        live_stake += account.live_stake();
        active_stake += account.active_stake();
    }

    let builder = NetworkModelBuilder {
        genesis: &genesis,
        active,
        live_stake,
        active_stake,
    };

    builder.into_model()
}

pub async fn naked<D>(State(domain): State<Facade<D>>) -> Result<Json<Network>, StatusCode>
where
    Option<EpochState>: From<D::Entity>,
    D: Domain + Clone + Send + Sync + 'static,
{
    const TTL: std::time::Duration = std::time::Duration::from_secs(30);

    let domain_clone = domain.clone();
    let fetcher = move || compute_network_sync(domain_clone);

    let res = domain
        .cache
        .get_or_fetch_blocking(TTL, fetcher)
        .await
        .map_err(|e| match e {
            crate::cache::CacheError::Inner(status) => status,
            crate::cache::CacheError::JoinError(e) => {
                tracing::error!("cache refresh task failed: {:?}", e);
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;

    Ok(Json(res))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{TestApp, TestFault};
    use blockfrost_openapi::models::{network::Network, network_eras_inner::NetworkErasInner};
    use dolos_cardano::EraBoundary;

    async fn assert_status(app: &TestApp, path: &str, expected: StatusCode) {
        let (status, bytes) = app.get_bytes(path).await;
        assert_eq!(
            status,
            expected,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn network_happy_path() {
        let app = TestApp::new();
        let (status, bytes) = app.get_bytes("/network").await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: Network = serde_json::from_slice(&bytes).expect("failed to parse network response");
    }

    #[tokio::test]
    async fn network_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        assert_status(&app, "/network", StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    #[tokio::test]
    async fn network_eras_happy_path() {
        let app = TestApp::new();
        let (status, bytes) = app.get_bytes("/network/eras").await;

        assert_eq!(
            status,
            StatusCode::OK,
            "unexpected status {status} with body: {}",
            String::from_utf8_lossy(&bytes)
        );
        let _: Vec<NetworkErasInner> =
            serde_json::from_slice(&bytes).expect("failed to parse network eras");
    }

    #[tokio::test]
    async fn network_eras_internal_error() {
        let app = TestApp::new_with_fault(Some(TestFault::StateStoreError));
        assert_status(&app, "/network/eras", StatusCode::INTERNAL_SERVER_ERROR).await;
    }

    /// Era rows as the store holds them, from `(protocol, epoch)` pairs past
    /// Byron, given where the first Shelley-based era starts (epoch, slot and
    /// seconds since system start). Every such era has 1-second slots.
    fn shelley_rows(
        genesis: &Genesis,
        anchor: (u64, u64, u64),
        protocols: &[(u16, u64)],
    ) -> Vec<(u16, EraSummary)> {
        let system_start =
            parse_datetime_into_timestamp(genesis.shelley.system_start.as_ref().unwrap()).unwrap()
                as u64;
        let epoch_length = genesis.shelley.epoch_length.unwrap() as u64;
        let (anchor_epoch, anchor_slot, anchor_time) = anchor;

        protocols
            .iter()
            .map(|&(protocol, epoch)| {
                let offset = (epoch - anchor_epoch) * epoch_length;
                let era = EraSummary {
                    start: EraBoundary {
                        epoch,
                        slot: anchor_slot + offset,
                        timestamp: system_start + anchor_time + offset,
                    },
                    end: None,
                    epoch_length,
                    slot_length: 1,
                    protocol,
                };
                (protocol, era)
            })
            .collect()
    }

    fn mainnet() -> (Genesis, Vec<(u16, EraSummary)>) {
        let genesis = dolos_cardano::include::mainnet::load();
        let eras = shelley_rows(
            &genesis,
            (208, 4492800, 89856000),
            &[
                (2, 208),
                (3, 236),
                (4, 251),
                (5, 290),
                (6, 298),
                (7, 365),
                (8, 394),
                (9, 507),
                (10, 537),
            ],
        );
        (genesis, eras)
    }

    fn preprod() -> (Genesis, Vec<(u16, EraSummary)>) {
        let genesis = dolos_cardano::include::preprod::load();
        let eras = shelley_rows(
            &genesis,
            (4, 86400, 1728000),
            &[(2, 4), (3, 5), (4, 6), (5, 7), (7, 12), (9, 163)],
        );
        (genesis, eras)
    }

    fn preview() -> (Genesis, Vec<(u16, EraSummary)>) {
        let genesis = dolos_cardano::include::preview::load();
        let eras = shelley_rows(&genesis, (0, 0, 0), &[(6, 0), (7, 3), (9, 646)]);
        (genesis, eras)
    }

    fn eras_json(
        (genesis, eras): (Genesis, Vec<(u16, EraSummary)>),
        tip: BlockSlot,
    ) -> serde_json::Value {
        let model = ChainModelBuilder {
            tip,
            eras,
            genesis: &genesis,
        }
        .into_model()
        .unwrap();

        serde_json::to_value(model).unwrap()
    }

    fn open_era_end(network: (Genesis, Vec<(u16, EraSummary)>), tip: BlockSlot) -> (i32, i32, i32) {
        let rows: Vec<NetworkErasInner> = serde_json::from_value(eras_json(network, tip)).unwrap();
        let end = &rows.last().unwrap().end;
        (end.time, end.slot, end.epoch)
    }

    /// Each file is hosted Blockfrost's whole `/network/eras` response, named
    /// by the slot `/blocks/latest` gave just before and after it.
    #[test]
    fn the_table_matches_hosted_blockfrost() {
        let cases = [
            (
                mainnet(),
                204828773,
                include_str!("../../testdata/blockfrost-network-eras/mainnet-204828773.json"),
            ),
            (
                preprod(),
                140711802,
                include_str!("../../testdata/blockfrost-network-eras/preprod-140711802.json"),
            ),
            (
                preview(),
                129739062,
                include_str!("../../testdata/blockfrost-network-eras/preview-129739062.json"),
            ),
        ];

        for (network, tip, recorded) in cases {
            let recorded: serde_json::Value = serde_json::from_str(recorded).unwrap();
            assert_eq!(eras_json(network, tip), recorded, "tip {tip}");
        }
    }

    #[test]
    fn the_reported_preprod_tip_ends_the_open_era_at_the_safe_zone_horizon() {
        assert_eq!(
            open_era_end(preprod(), 140675239),
            (142560000, 140918400, 330)
        );
    }

    #[test]
    fn the_horizon_skips_a_boundary_once_the_tip_is_inside_the_safe_zone() {
        // preprod epoch 329 starts at slot 140486400; its last 129600 slots
        // start at 140788800 (epoch_length - safe_zone into the epoch)
        let end_epoch = |tip| open_era_end(preprod(), tip).2;

        assert_eq!(end_epoch(140486400), 330);
        assert_eq!(end_epoch(140788799), 330);
        assert_eq!(end_epoch(140788800), 331);
        assert_eq!(end_epoch(140918399), 331);
    }

    #[test]
    fn a_tip_behind_the_open_era_counts_the_safe_zone_from_its_start() {
        // preprod's Conway row starts at slot 68774400, epoch 163
        assert_eq!(open_era_end(preprod(), 68774399).2, 164);
    }

    #[test]
    fn the_horizon_lands_on_epoch_boundaries() {
        let era = EraSummary {
            start: EraBoundary {
                epoch: 10,
                slot: 1000,
                timestamp: 0,
            },
            end: None,
            epoch_length: 100,
            slot_length: 1,
            protocol: 9,
        };

        assert_eq!(safe_zone_horizon(&era, 1000, 30), (1100, 11));
        assert_eq!(safe_zone_horizon(&era, 1068, 30), (1100, 11));
        assert_eq!(safe_zone_horizon(&era, 1069, 30), (1100, 11));
        assert_eq!(safe_zone_horizon(&era, 1070, 30), (1200, 12));
        assert_eq!(safe_zone_horizon(&era, 1099, 30), (1200, 12));
        assert_eq!(safe_zone_horizon(&era, 1100, 30), (1200, 12));
        assert_eq!(safe_zone_horizon(&era, 1000, 250), (1300, 13));
        // a tip more than one slot behind the era start counts from the start
        assert_eq!(safe_zone_horizon(&era, 900, 30), (1100, 11));
        assert_eq!(safe_zone_horizon(&era, 0, 30), (1100, 11));
    }
}
