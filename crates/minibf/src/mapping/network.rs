use axum::http::StatusCode;
use blockfrost_openapi::models::{
    network::Network, network_eras_inner::NetworkErasInner,
    network_eras_inner_end::NetworkErasInnerEnd,
    network_eras_inner_parameters::NetworkErasInnerParameters,
    network_eras_inner_start::NetworkErasInnerStart, network_stake::NetworkStake,
    network_supply::NetworkSupply,
};
use dolos_cardano::{era_safe_zone, model::EpochState, EraState};
use dolos_core::{BlockSlot, Genesis};

use super::{parse_datetime_into_timestamp, IntoModel};

pub struct ChainModelBuilder<'a> {
    pub tip: BlockSlot,
    pub eras: Vec<(u16, EraState)>,
    pub genesis: &'a Genesis,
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

        let table = dolos_cardano::era_table(&self.eras, self.genesis)
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(table
            .iter()
            .map(|era| {
                let safe_zone = era_safe_zone(era.protocol, self.genesis);

                // the open era ends at the node's horizon, not at the tip:
                // clients convert future times with it
                let end = era
                    .end
                    .clone()
                    .unwrap_or_else(|| era.horizon(self.tip, safe_zone));

                NetworkErasInner {
                    start: Box::new(NetworkErasInnerStart {
                        time: era.start.timestamp.saturating_sub(system_start) as i32,
                        slot: era.start.slot as i32,
                        epoch: era.start.epoch as i32,
                    }),
                    end: Box::new(NetworkErasInnerEnd {
                        time: end.timestamp.saturating_sub(system_start) as i32,
                        slot: end.slot as i32,
                        epoch: end.epoch as i32,
                    }),
                    parameters: Box::new(NetworkErasInnerParameters {
                        epoch_length: era.epoch_length as i32,
                        slot_length: era.slot_length as i32,
                        safe_zone: safe_zone as i32,
                    }),
                }
            })
            .collect())
    }
}

pub struct NetworkModelBuilder<'a> {
    pub genesis: &'a Genesis,
    /// The active epoch; its stored active stake is `stake.active`, as
    /// `/epochs/latest` reports it.
    pub active: EpochState,
    /// The active epoch as read when the body is built, after the live
    /// stake: its rolling stats carry `supply.circulating` to the tip.
    pub current: EpochState,
    /// The live stake delegated to pools that are not retired.
    pub live_stake: u64,
}

/// The lovelace in the UTxO set plus the withdrawable reward balances at the
/// tip: the epoch-start pots moved by the epoch's UTxO changes and
/// withdrawals so far.
fn circulating_supply(epoch: &EpochState) -> u64 {
    let pots = &epoch.initial_pots;
    let rolling = epoch.rolling.live().cloned().unwrap_or_default();

    let utxos = (pots.utxos + rolling.produced_utxos).saturating_sub(rolling.consumed_utxos);
    let rewards = pots.rewards.saturating_sub(rolling.withdrawals);

    utxos + rewards
}

impl<'a> IntoModel<Network> for NetworkModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<Network, StatusCode> {
        let max_supply = self.genesis.shelley.max_lovelace_supply.unwrap_or_default();

        // the supply not in the reserves at the epoch start
        let total_supply = max_supply.saturating_sub(self.active.initial_pots.reserves);
        let circulating = circulating_supply(&self.current);

        Ok(Network {
            supply: Box::new(NetworkSupply {
                max: max_supply.to_string(),
                total: total_supply.to_string(),
                circulating: circulating.to_string(),
                locked: self.active.initial_pots.utxos.to_string(),
                treasury: self.active.initial_pots.treasury.to_string(),
                reserves: self.active.initial_pots.reserves.to_string(),
            }),
            stake: Box::new(NetworkStake {
                live: self.live_stake.to_string(),
                active: self.active.active_stake.unwrap_or_default().to_string(),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use dolos_testing::era_fixtures::PublicNetwork;
    use serde_json::{json, Value};

    use super::*;

    fn row(start: (i64, i64, i64), end: (i64, i64, i64), params: (i64, i64, i64)) -> Value {
        json!({
            "start": { "time": start.0, "slot": start.1, "epoch": start.2 },
            "end": { "time": end.0, "slot": end.1, "epoch": end.2 },
            "parameters": { "epoch_length": params.0, "slot_length": params.1, "safe_zone": params.2 },
        })
    }

    fn eras_json(network: &PublicNetwork, eras: Vec<(u16, EraState)>, tip: BlockSlot) -> Value {
        let model = ChainModelBuilder {
            tip,
            eras,
            genesis: &network.genesis,
        }
        .into_model()
        .unwrap();

        serde_json::to_value(model).unwrap()
    }

    fn table_json(network: &PublicNetwork) -> Value {
        eras_json(network, network.eras.clone(), network.tip)
    }

    #[test]
    fn mainnet_era_table_is_stable() {
        let shelley = (432000, 1, 129600);

        assert_eq!(
            table_json(&PublicNetwork::mainnet()),
            json!([
                row((0, 0, 0), (89856000, 4492800, 208), (21600, 20, 4320)),
                row(
                    (89856000, 4492800, 208),
                    (101952000, 16588800, 236),
                    shelley
                ),
                row(
                    (101952000, 16588800, 236),
                    (108432000, 23068800, 251),
                    shelley
                ),
                row(
                    (108432000, 23068800, 251),
                    (125280000, 39916800, 290),
                    shelley
                ),
                row(
                    (125280000, 39916800, 290),
                    (157680000, 72316800, 365),
                    shelley
                ),
                row(
                    (157680000, 72316800, 365),
                    (219024000, 133660800, 507),
                    shelley
                ),
                row(
                    (219024000, 133660800, 507),
                    (288144000, 202780800, 667),
                    shelley
                ),
            ])
        );
    }

    #[test]
    fn preprod_era_table_is_stable() {
        let shelley = (432000, 1, 129600);

        assert_eq!(
            table_json(&PublicNetwork::preprod()),
            json!([
                row((0, 0, 0), (1728000, 86400, 4), (21600, 20, 4320)),
                row((1728000, 86400, 4), (2160000, 518400, 5), shelley),
                row((2160000, 518400, 5), (2592000, 950400, 6), shelley),
                row((2592000, 950400, 6), (3024000, 1382400, 7), shelley),
                row((3024000, 1382400, 7), (5184000, 3542400, 12), shelley),
                row((5184000, 3542400, 12), (70416000, 68774400, 163), shelley),
                row(
                    (70416000, 68774400, 163),
                    (140400000, 138758400, 325),
                    shelley
                ),
            ])
        );
    }

    #[test]
    fn preview_era_table_is_stable() {
        let shelley = (86400, 1, 25920);

        assert_eq!(
            table_json(&PublicNetwork::preview()),
            json!([
                row((0, 0, 0), (0, 0, 0), (4320, 20, 864)),
                row((0, 0, 0), (0, 0, 0), shelley),
                row((0, 0, 0), (0, 0, 0), shelley),
                row((0, 0, 0), (0, 0, 0), shelley),
                row((0, 0, 0), (259200, 259200, 3), shelley),
                row((259200, 259200, 3), (55814400, 55814400, 646), shelley),
                row(
                    (55814400, 55814400, 646),
                    (127440000, 127440000, 1475),
                    shelley
                ),
            ])
        );
    }

    #[test]
    fn an_early_tip_keeps_the_padded_bounds() {
        // state holds nothing past the padding yet
        let mainnet = PublicNetwork::mainnet();
        assert_eq!(
            eras_json(&mainnet, vec![], 1000),
            json!([row((0, 0, 0), (89856000, 4492800, 208), (21600, 20, 4320))])
        );

        let preview = PublicNetwork::preview();
        let table = eras_json(&preview, preview.eras[..1].to_vec(), 1000);
        assert_eq!(
            table.as_array().unwrap().last().unwrap(),
            &row((0, 0, 0), (0, 0, 0), (86400, 1, 25920))
        );
    }

    #[test]
    fn a_tip_behind_the_open_era_counts_the_safe_zone_from_its_start() {
        // a rollback can leave the tip behind the open era
        let mainnet = PublicNetwork::mainnet();
        let table = eras_json(&mainnet, mainnet.eras.clone(), 0);

        assert_eq!(
            table.as_array().unwrap().last().unwrap(),
            &row(
                (219024000, 133660800, 507),
                (219456000, 134092800, 508),
                (432000, 1, 129600)
            )
        );
    }

    /// The open era ends where hosted Blockfrost ends it at the same tip:
    /// each file is its whole `/network/eras` response, named by the slot of
    /// `/blocks/latest` read just before and after it.
    #[test]
    fn the_table_matches_hosted_blockfrost() {
        let cases = [
            (
                PublicNetwork::mainnet(),
                204828773,
                include_str!("../../testdata/blockfrost-network-eras/mainnet-204828773.json"),
            ),
            (
                PublicNetwork::preprod(),
                140711802,
                include_str!("../../testdata/blockfrost-network-eras/preprod-140711802.json"),
            ),
            (
                PublicNetwork::preview(),
                129739062,
                include_str!("../../testdata/blockfrost-network-eras/preview-129739062.json"),
            ),
        ];

        for (network, tip, recorded) in cases {
            let recorded: Value = serde_json::from_str(recorded).unwrap();
            assert_eq!(eras_json(&network, network.eras.clone(), tip), recorded);
        }
    }

    #[test]
    fn the_reported_preprod_capture_ends_at_the_safe_zone_horizon() {
        // txpipe/dolos#1729: Blockfrost at 2026-12-04T04:27:24Z, tip 140675239
        let preprod = PublicNetwork::preprod();
        let table = eras_json(&preprod, preprod.eras.clone(), 140675239);

        assert_eq!(
            table.as_array().unwrap().last().unwrap(),
            &row(
                (70416000, 68774400, 163),
                (142560000, 140918400, 330),
                (432000, 1, 129600)
            )
        );
    }

    #[test]
    fn the_horizon_moves_by_whole_epochs_as_the_tip_crosses_into_the_safe_zone() {
        let preprod = PublicNetwork::preprod();
        // epoch 329 starts at slot 140486400; its last 129600 slots start at 140788800
        let end_epoch = |tip| {
            let table = eras_json(&preprod, preprod.eras.clone(), tip);
            table.as_array().unwrap().last().unwrap()["end"]["epoch"].clone()
        };

        assert_eq!(end_epoch(140486400), json!(330));
        assert_eq!(end_epoch(140788799), json!(330));
        assert_eq!(end_epoch(140788800), json!(331));
    }

    fn network_stake(active_stake: Option<u64>, live_stake: u64) -> NetworkStake {
        let preview = PublicNetwork::preview();
        let active = EpochState {
            active_stake,
            ..Default::default()
        };

        let network = NetworkModelBuilder {
            genesis: &preview.genesis,
            current: active.clone(),
            active,
            live_stake,
        }
        .into_model()
        .unwrap();

        *network.stake
    }

    #[test]
    fn the_stake_is_the_delegated_live_stake_and_the_epoch_active_stake() {
        let stake = network_stake(Some(1_828_951_198_474_548), 1_828_961_978_224_070);

        assert_eq!(stake.live, "1828961978224070");
        assert_eq!(stake.active, "1828951198474548");
    }

    #[test]
    fn an_epoch_without_an_active_stake_reports_zero() {
        let stake = network_stake(None, 0);

        assert_eq!(stake.live, "0");
        assert_eq!(stake.active, "0");
    }

    #[test]
    fn a_custom_network_is_an_internal_error() {
        let mut genesis = dolos_cardano::include::preview::load();
        genesis.shelley.network_magic = Some(42);

        let result = ChainModelBuilder {
            tip: 0,
            eras: vec![],
            genesis: &genesis,
        }
        .into_model();

        assert_eq!(result.unwrap_err(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
