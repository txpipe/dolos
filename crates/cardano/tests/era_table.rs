use std::sync::Arc;

use dolos_cardano::{
    active_era_index, era_table, load_era_table, networks::KnownNetwork, EraBoundary, EraKey,
    EraState,
};
use dolos_core::{Domain as _, StateStore as _, StateWriter as _};
use dolos_testing::{era_fixtures::PublicNetwork, toy_domain::ToyDomain};
use pallas::crypto::hash::Hash;

fn protocols(table: &[EraState]) -> Vec<u16> {
    table.iter().map(|era| era.protocol).collect()
}

#[test]
fn public_networks_list_every_era_contiguously_from_slot_zero() {
    for network in PublicNetwork::all() {
        let table = era_table(&network.eras, &network.genesis).unwrap();

        assert_eq!(protocols(&table), [0, 2, 3, 4, 5, 7, 9]);
        assert_eq!(table[0].start.slot, 0);
        assert_eq!(table[0].start.epoch, 0);

        for pair in table.windows(2) {
            let end = pair[0].end.as_ref().unwrap();

            assert_eq!(end.slot, pair[1].start.slot);
            assert_eq!(end.epoch, pair[1].start.epoch);
            assert_eq!(end.timestamp, pair[1].start.timestamp);
        }

        assert!(table.last().unwrap().end.is_none());
    }
}

#[test]
fn padded_rows_start_at_the_system_start() {
    let table = era_table(&[], &dolos_cardano::include::mainnet::load()).unwrap();

    assert_eq!(table[0].start.timestamp, 1506203091);
    assert_eq!(table[0].end.as_ref().unwrap().slot, 4492800);
    assert_eq!(
        table[0].end.as_ref().unwrap().timestamp,
        1506203091 + 89856000
    );

    let preview = dolos_cardano::include::preview::load();
    let table = era_table(&[], &preview).unwrap();

    assert_eq!(protocols(&table), [0, 2, 3, 4, 5]);
    assert_eq!(table[0].epoch_length, 4320);
    assert_eq!(table[0].slot_length, 20);
    assert_eq!(table[1].epoch_length, 86400);
    assert_eq!(table[1].slot_length, 1);
    assert!(table
        .iter()
        .all(|era| { era.start.timestamp == 1666656000 && era.end.as_ref().unwrap().slot == 0 }));
}

#[test]
fn a_custom_magic_or_unusable_genesis_has_no_known_history() {
    let mut genesis = dolos_cardano::include::preview::load();
    genesis.shelley.network_magic = Some(42);
    assert!(era_table(&[], &genesis).is_none());

    let mut genesis = dolos_cardano::include::preview::load();
    genesis.shelley.network_magic = None;
    assert!(era_table(&[], &genesis).is_none());

    let mut genesis = dolos_cardano::include::preview::load();
    genesis.shelley.system_start = Some("not a date".into());
    assert!(era_table(&[], &genesis).is_none());

    let mut genesis = dolos_cardano::include::preview::load();
    genesis.shelley.epoch_length = None;
    assert!(era_table(&[], &genesis).is_none());
}

#[test]
fn loading_serves_the_table_with_the_last_row_open() {
    for network in PublicNetwork::all() {
        let domain = ToyDomain::new_with_genesis(network.genesis.clone(), None, None);
        network.seed(&domain);

        let loaded = load_era_table(domain.state(), &network.genesis).unwrap();

        assert_eq!(protocols(&loaded), [0, 2, 3, 4, 5, 7, 9]);
        assert!(loaded.last().unwrap().end.is_none());
    }
}

#[test]
fn loading_opens_a_padded_last_row() {
    // a preview store fresh from genesis holds protocol 6 only
    let genesis = Arc::new(dolos_cardano::include::preview::load());
    let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);

    let loaded = load_era_table(domain.state(), &genesis).unwrap();

    assert_eq!(protocols(&loaded), [0, 2, 3, 4, 5]);
    assert!(loaded[3].end.is_some());
    assert!(loaded[4].end.is_none());
}

#[test]
fn loading_a_custom_network_returns_what_state_holds() {
    let mut genesis = dolos_cardano::include::preview::load();
    genesis.shelley.network_magic = Some(42);
    let genesis = Arc::new(genesis);
    let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);

    let boundary = |slot| EraBoundary {
        epoch: 1,
        slot,
        timestamp: 1666656000 + slot,
    };
    let writer = domain.state().start_writer().unwrap();
    writer
        .write_entity_typed(
            &EraKey::from(7),
            &EraState {
                start: boundary(86400),
                end: None,
                epoch_length: 86400,
                slot_length: 1,
                // an old record without its protocol; the key has it
                protocol: 0,
            },
        )
        .unwrap();
    writer.commit().unwrap();

    let loaded = load_era_table(domain.state(), &genesis).unwrap();

    assert_eq!(protocols(&loaded), [6, 7]);
    assert_eq!(loaded[0].start.slot, 0);
    assert_eq!(loaded[1].start.slot, 86400);
    assert!(loaded[1].end.is_none());
}

#[test]
fn loading_a_custom_chain_on_a_public_magic_returns_what_state_holds() {
    for (magic, starting_protocol) in [(1, 10), (1, 9), (764824073, 10), (2, 9)] {
        let mut genesis = dolos_cardano::include::preview::load();
        genesis.shelley.network_magic = Some(magic);
        genesis.shelley_hash = Hash::new([7; 32]);
        genesis.force_protocol = Some(starting_protocol);
        let genesis = Arc::new(genesis);
        let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);

        let loaded = load_era_table(domain.state(), &genesis).unwrap();

        assert_eq!(protocols(&loaded), [starting_protocol as u16]);
        assert_eq!(loaded[0].slot_length, 1);
        assert_eq!(loaded[0].start.slot, 0);
        assert!(loaded[0].end.is_none());
    }
}

#[test]
fn loading_a_custom_chain_on_a_public_magic_that_starts_where_its_files_say_returns_what_state_holds(
) {
    for magic in [1, 764824073] {
        let mut genesis = dolos_cardano::include::preview::load();
        genesis.shelley.network_magic = Some(magic);
        genesis.shelley_hash = Hash::new([7; 32]);
        genesis.shelley.protocol_params.protocol_version.major = 10;
        genesis.force_protocol = None;
        let genesis = Arc::new(genesis);
        let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);

        let loaded = load_era_table(domain.state(), &genesis).unwrap();

        assert_eq!(protocols(&loaded), [10]);
        assert_eq!(loaded[0].slot_length, 1);
        assert!(loaded[0].end.is_none());
    }
}

#[test]
fn loading_a_forced_start_after_the_force_is_removed_returns_what_state_holds() {
    for magic in [764824073, 1, 2] {
        let mut forced = KnownNetwork::by_magic(magic).unwrap().genesis();
        forced.force_protocol = Some(10);
        let domain = ToyDomain::new_with_genesis(Arc::new(forced), None, None);

        let unforced = KnownNetwork::by_magic(magic).unwrap().genesis();
        let loaded = load_era_table(domain.state(), &unforced).unwrap();

        assert_eq!(protocols(&loaded), [10]);
        assert_eq!(loaded[0].slot_length, 1);
        assert!(loaded[0].end.is_none());
    }
}

#[test]
fn loading_a_custom_start_on_a_public_networks_files_returns_what_state_holds() {
    let cases = [
        (764824073, 10),
        (764824073, 2),
        (1, 10),
        (1, 9),
        (1, 2),
        (2, 10),
    ];

    for (magic, starting_protocol) in cases {
        let mut genesis = KnownNetwork::by_magic(magic).unwrap().genesis();
        genesis.force_protocol = Some(starting_protocol);
        let genesis = Arc::new(genesis);
        let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);

        let loaded = load_era_table(domain.state(), &genesis).unwrap();

        assert_eq!(protocols(&loaded), [starting_protocol as u16]);
        assert_eq!(loaded[0].start.slot, 0);
        assert!(loaded[0].end.is_none());
    }
}

#[test]
fn loading_a_public_networks_files_keeps_its_history_unless_the_start_moves() {
    for force_protocol in [None, Some(6)] {
        let network = PublicNetwork::preview();
        let mut genesis = (*network.genesis).clone();
        genesis.force_protocol = force_protocol;
        let genesis = Arc::new(genesis);
        let domain = ToyDomain::new_with_genesis(genesis.clone(), None, None);
        network.seed(&domain);

        let loaded = load_era_table(domain.state(), &genesis).unwrap();

        assert_eq!(protocols(&loaded), [0, 2, 3, 4, 5, 7, 9]);
    }
}

#[test]
fn byron_rows_of_a_store_synced_from_genesis_collapse_into_one() {
    let network = PublicNetwork::mainnet();
    let first_shelley = network.eras[0].1.start.clone();

    let byron = |protocol, start_epoch: u64, end: EraBoundary| {
        let start_slot = start_epoch * 21600;

        (
            protocol,
            EraState {
                start: EraBoundary {
                    epoch: start_epoch,
                    slot: start_slot,
                    timestamp: 1506203091 + start_slot * 20,
                },
                end: Some(end),
                epoch_length: 21600,
                slot_length: 20,
                protocol,
            },
        )
    };

    let mut recorded = vec![byron(1, 176, first_shelley)];
    recorded.extend(network.eras.iter().cloned());

    let table = era_table(&recorded, &network.genesis).unwrap();

    assert_eq!(protocols(&table), [0, 2, 3, 4, 5, 7, 9]);
    assert_eq!(table[0].end.as_ref().unwrap().slot, 4492800);
}

#[test]
fn loading_an_empty_store_returns_nothing() {
    let genesis = dolos_cardano::include::mainnet::load();
    let state = dolos_testing::toy_domain::empty_state_store();

    assert!(load_era_table(&state, &genesis).unwrap().is_empty());
}

#[test]
fn the_active_era_covers_the_bumps_inside_it() {
    let network = PublicNetwork::mainnet();
    let table = era_table(&network.eras, &network.genesis).unwrap();
    let name = |protocol| active_era_index(&table, protocol).map(|index| table[index].protocol);

    for (active, row) in [
        (0, 0),
        (1, 0),
        (2, 2),
        (4, 4),
        (5, 5),
        (6, 5),
        (7, 7),
        (8, 7),
        (9, 9),
        (10, 9),
        (11, 9),
    ] {
        assert_eq!(name(active), Some(row), "active protocol {active}");
    }

    assert_eq!(active_era_index(&[], 10), None);
}

#[test]
fn dijkstra_protocol_12_opens_era_index_7_while_protocol_11_stays_conway() {
    let network = PublicNetwork::mainnet();
    let conway = network.eras.last().unwrap().1.clone();
    let conway_11 = EraState {
        start: EraBoundary {
            epoch: conway.start.epoch + 10,
            slot: conway.start.slot + 10 * conway.epoch_length,
            timestamp: conway.start.timestamp + 10 * conway.epoch_length * conway.slot_length,
        },
        end: None,
        epoch_length: conway.epoch_length,
        slot_length: conway.slot_length,
        protocol: 11,
    };
    let dijkstra_12 = EraState {
        start: EraBoundary {
            epoch: conway_11.start.epoch + 5,
            slot: conway_11.start.slot + 5 * conway.epoch_length,
            timestamp: conway_11.start.timestamp + 5 * conway.epoch_length * conway.slot_length,
        },
        end: None,
        epoch_length: conway.epoch_length,
        slot_length: conway.slot_length,
        protocol: 12,
    };

    let mut recorded = network.eras.clone();
    recorded.push((11, conway_11));
    recorded.push((12, dijkstra_12.clone()));

    let table = era_table(&recorded, &network.genesis).unwrap();
    assert_eq!(protocols(&table), [0, 2, 3, 4, 5, 7, 9, 12]);
    assert_eq!(table[6].end.as_ref().unwrap().slot, dijkstra_12.start.slot);
    assert_eq!(
        table[6].end.as_ref().unwrap().epoch,
        dijkstra_12.start.epoch
    );
    assert_eq!(table[7].start.slot, dijkstra_12.start.slot);
    assert!(table[7].end.is_none());
    assert_eq!(active_era_index(&table, 11), Some(6));
    assert_eq!(active_era_index(&table, 12), Some(7));
}
