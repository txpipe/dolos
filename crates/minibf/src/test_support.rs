use std::{
    collections::HashMap,
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    http::{HeaderMap, Method, Request, StatusCode},
    Router,
};
use dolos_cardano::{indexes::CardanoIndexDeltaBuilder, periods::stats::TOTALS};
use dolos_core::{
    config::{CacheConfig, HistoryConfig, HistoryWindow, MinibfConfig, RoutePrefix},
    import::ImportExt as _,
    ArchiveStore as _, ArchiveWriter as _, CacheStore as _, ChainPoint, Domain, QueryLimiter,
    RawBlock, StateStore,
};
use dolos_testing::{
    synthetic::{
        build_synthetic_blocks, seed_account_stake_logs, seed_epoch_logs, seed_reward_logs,
        SyntheticBlockConfig, SyntheticVectors,
    },
    toy_domain::{MemoryStores, ToyDomain, ToyStores},
};
use http_body_util::BodyExt;
use pallas::ledger::{
    primitives::{conway::ProtocolParamUpdate, Epoch},
    traverse::MultiEraBlock,
};
use tower::util::ServiceExt;

use dolos_core::telemetry::requests::{Family, RequestMetrics};
use dolos_testing::metrics::MetricsRecorder;

use crate::{metrics, router::build_router_with_metrics, Facade};

pub use dolos_testing::faults::TestFault;

pub const REG_POOL_HEX: &str = "5fe086be9d20749a9e59d6cae6ff1df9dae2e0ee95798bd83a143efe";
pub const REG_POOL_ID: &str = "pool1tlsgd05ayp6f48je6m9wdlcal8dw9c8wj4uchkp6zsl0uuvslt4";
pub const MISSING_POOL_ID: &str = "pool1qurswpc8qurswpc8qurswpc8qurswpc8qurswpc8qursw2w89e2";

const CHARSET: &[u8; 32] = b"qpzry9x8gf2tvdw0s3jn54khce6mua7l";
const KELVIN: char = '\u{212A}';

fn polymod(values: &[u8]) -> u32 {
    const GENERATOR: [u32; 5] = [
        0x3b6a_57b2,
        0x2650_8e6d,
        0x1ea1_19fa,
        0x3d42_33dd,
        0x2a14_62b3,
    ];
    let mut checksum = 1u32;
    for value in values {
        let top = checksum >> 25;
        checksum = ((checksum & 0x01ff_ffff) << 5) ^ u32::from(*value);
        for (bit, generator) in GENERATOR.iter().enumerate() {
            if (top >> bit) & 1 == 1 {
                checksum ^= generator;
            }
        }
    }
    checksum
}

pub fn bech32_values_from_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut values = Vec::new();
    let (mut acc, mut bits) = (0u32, 0u32);
    for byte in bytes {
        acc = (acc << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            values.push(((acc >> bits) & 31) as u8);
        }
        acc &= (1 << bits) - 1;
    }
    if bits > 0 {
        values.push(((acc << (5 - bits)) & 31) as u8);
    }
    values
}

pub fn bech32_encode_values(hrp: &str, values: &[u8], constant: u32) -> String {
    let mut input: Vec<u8> = hrp.bytes().map(|c| c >> 5).collect();
    input.push(0);
    input.extend(hrp.bytes().map(|c| c & 31));
    input.extend_from_slice(values);
    input.extend([0; 6]);
    let residue = polymod(&input) ^ constant;
    let checksum = (0..6u32).map(|i| ((residue >> (5 * (5 - i))) & 31) as u8);
    let data: String = values
        .iter()
        .copied()
        .chain(checksum)
        .map(|v| CHARSET[usize::from(v)] as char)
        .collect();
    format!("{hrp}1{data}")
}

pub struct PoolIdCase {
    pub label: &'static str,
    pub id: String,
    pub unbounded_status: u16,
    pub bounded_status: u16,
}

impl PoolIdCase {
    pub fn path_id(&self) -> String {
        self.id.replace(KELVIN, "%E2%84%AA")
    }
}

/// Statuses for an app that registers `REG_POOL_ID`.
pub fn pool_id_cases() -> Vec<PoolIdCase> {
    let reg = hex::decode(REG_POOL_HEX).expect("Cannot decode the pool hex.");
    let hex = REG_POOL_HEX;
    let with_zeros = |n: usize| {
        let mut bytes = reg.clone();
        bytes.resize(reg.len() + n, 0);
        bytes
    };
    let encode = |bytes: &[u8]| bech32_encode_values("pool", &bech32_values_from_bytes(bytes), 1);
    let values = bech32_values_from_bytes(&reg);
    let mut pad_bit = values.clone();
    if let Some(last) = pad_bit.last_mut() {
        *last |= 1;
    }
    let mut pad_word = values.clone();
    pad_word.push(0);
    let mut values_1001 = values.clone();
    values_1001.resize(1001 - 11, 0);
    let mixed: String = hex
        .chars()
        .enumerate()
        .map(|(i, c)| {
            if i % 2 == 1 {
                c.to_ascii_uppercase()
            } else {
                c
            }
        })
        .collect();
    let upper = REG_POOL_ID.to_uppercase();
    let case = |label, id: String, unbounded_status, bounded_status| PoolIdCase {
        label,
        id,
        unbounded_status,
        bounded_status,
    };

    vec![
        case("b28", REG_POOL_ID.to_string(), 200, 200),
        case("b29", encode(&with_zeros(1)), 404, 404),
        case("b27", encode(&reg[..27]), 404, 404),
        case("bmissing", MISSING_POOL_ID.to_string(), 404, 404),
        case("h56", hex.to_string(), 200, 200),
        case("h56upper", hex.to_uppercase(), 200, 200),
        case("h56mixed", mixed, 200, 200),
        case("h57", format!("{hex}0"), 400, 200),
        case("h55", hex[..55].to_string(), 400, 404),
        case("h58", format!("{hex}00"), 404, 404),
        case("h54", hex[..54].to_string(), 404, 404),
        case("h1", "a".to_string(), 400, 404),
        case("h98", format!("{hex}{}", "00".repeat(21)), 404, 404),
        case("h99", format!("{hex}{}0", "00".repeat(21)), 400, 404),
        case("h100", format!("{hex}{}", "00".repeat(22)), 404, 400),
        case("hex2000", format!("{hex}{}", "00".repeat(972)), 404, 400),
        case("hex2001", format!("{hex}{}0", "00".repeat(972)), 400, 400),
        case("hex9000", format!("{hex}{}", "00".repeat(4472)), 404, 400),
        case("invalid", "not-a-pool".to_string(), 400, 400),
        case("bupper", upper.clone(), 404, 404),
        case(
            "bech32m",
            bech32_encode_values("pool", &values, 0x2bc8_30a3),
            404,
            400,
        ),
        case(
            "hrp_pool1x",
            bech32_encode_values("pool1x", &values, 1),
            400,
            400,
        ),
        case(
            "pad_bit",
            bech32_encode_values("pool", &pad_bit, 1),
            404,
            404,
        ),
        case(
            "pad_word",
            bech32_encode_values("pool", &pad_word, 1),
            404,
            404,
        ),
        case("b1000", encode(&with_zeros(590)), 404, 404),
        case(
            "b1001",
            bech32_encode_values("pool", &values_1001, 1),
            404,
            400,
        ),
        case("b1002", encode(&with_zeros(591)), 404, 400),
        case("b1023", encode(&with_zeros(604)), 404, 400),
        case("b1024", encode(&with_zeros(605)), 404, 400),
        case("b5000", encode(&with_zeros(3094)), 404, 400),
        case("kelvin_upper", upper.replace('K', "\u{212A}"), 400, 404),
        case(
            "kelvin_lower",
            REG_POOL_ID.replace('k', "\u{212A}"),
            400,
            400,
        ),
    ]
}

/// Policies of [`first_mint_chain`]. `SIBLING` shares `ALPHA`'s first fourteen
/// bytes, the prefix staged first mints are grouped by.
pub mod first_mint_policies {
    pub const ALPHA: [u8; 28] = [0x11; 28];
    pub const BETA: [u8; 28] = [0x22; 28];
    pub const GAMMA: [u8; 28] = [0x33; 28];
    pub const SIBLING: [u8; 28] = [
        0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x99,
        0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99,
    ];
}

/// Twelve blocks over preview epochs 2 to 7, two per epoch, whose mints cover
/// what first-mint order has to get right: several mints in one tx, several
/// policies in one block and in one tx, re-mints within and across epochs, a
/// full burn minted again, a repeat across the txs of one block, a policy
/// sharing another's group-key prefix, and an epoch with more first mints than
/// a sealed chunk holds. The tip's epoch seals epochs 2 to 5 and leaves 6 and 7
/// staged.
pub fn first_mint_chain() -> SyntheticBlockConfig {
    use first_mint_policies::*;

    let mint = |policy: [u8; 28], name: &str, amount: i64| (policy, name.to_string(), amount);

    let many: Vec<_> = (0..300)
        .map(|i| mint(BETA, &format!("N{i:03}"), 1))
        .collect();

    let mints_by_block = vec![
        vec![
            vec![mint(ALPHA, "A", 1), mint(ALPHA, "B", 1)],
            vec![mint(BETA, "X", 5)],
        ],
        vec![vec![mint(ALPHA, "A", 1)], vec![mint(SIBLING, "A", 1)]],
        vec![
            vec![mint(ALPHA, "A", -2)],
            vec![mint(GAMMA, "Z", 1), mint(BETA, "Y", 1)],
        ],
        vec![vec![mint(ALPHA, "C", 1)], many],
        vec![
            vec![mint(ALPHA, "A", 1)],
            vec![mint(ALPHA, "E", 1), mint(ALPHA, "D", 1), mint(BETA, "W", 1)],
        ],
        vec![vec![], vec![mint(GAMMA, "Z", -1)]],
        vec![vec![mint(ALPHA, "F", 1)], vec![mint(ALPHA, "B", 1)]],
        vec![vec![mint(BETA, "V", 1)], vec![]],
        vec![
            vec![mint(ALPHA, "G", 1), mint(ALPHA, "H", 1)],
            vec![mint(ALPHA, "G", 1)],
        ],
        vec![vec![mint(GAMMA, "Y", 1)], vec![mint(SIBLING, "B", 1)]],
        vec![vec![mint(BETA, "U", 1)], vec![mint(ALPHA, "I", 1)]],
        vec![vec![mint(ALPHA, "A", 1)], vec![mint(ALPHA, "J", 1)]],
    ];

    SyntheticBlockConfig {
        block_count: mints_by_block.len(),
        txs_per_block: 2,
        slot_step: 43_200,
        mints_by_block,
        plain_txs: true,
        // each tx pays a fee of 7 out of its seed, so the pots balance across
        // the boundaries
        seed_amount: dolos_testing::MIN_UTXO_AMOUNT + 7,
        ..Default::default()
    }
}

/// Accounts of [`stake_address_chain`].
pub mod stake_address_accounts {
    use pallas::ledger::{
        addresses::{
            Address, Network, Pointer, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
        },
        primitives::StakeCredential,
    };

    use dolos_testing::synthetic::SyntheticBlockConfig;

    /// The synthetic chain's own account: every tx's first output pays it.
    pub fn primary() -> StakeCredential {
        let address = Address::from_bech32(&SyntheticBlockConfig::default().address).unwrap();
        dolos_cardano::pallas_extras::address_as_stake_cred(&address)
            .unwrap()
            .0
    }

    /// Another key account, paid only by extra outputs.
    pub fn other() -> StakeCredential {
        StakeCredential::AddrKeyhash([0x5a; 28].into())
    }

    /// A script account sharing `other`'s hash.
    pub fn script() -> StakeCredential {
        StakeCredential::ScriptHash([0x5a; 28].into())
    }

    /// The base address paying `payment` under `account`.
    pub fn base(account: &StakeCredential, payment: u8) -> Vec<u8> {
        let delegation = match account {
            StakeCredential::AddrKeyhash(hash) => ShelleyDelegationPart::Key(*hash),
            StakeCredential::ScriptHash(hash) => ShelleyDelegationPart::Script(*hash),
        };

        ShelleyAddress::new(
            Network::Testnet,
            ShelleyPaymentPart::Key([payment; 28].into()),
            delegation,
        )
        .to_vec()
    }

    /// Addresses no account lists: an enterprise address and a pointer one.
    pub fn unlisted(payment: u8) -> [Vec<u8>; 2] {
        let payment = ShelleyPaymentPart::Key([payment; 28].into());

        [
            ShelleyAddress::new(
                Network::Testnet,
                payment.clone(),
                ShelleyDelegationPart::Null,
            )
            .to_vec(),
            ShelleyAddress::new(
                Network::Testnet,
                payment,
                // one the pointer table resolves, which the ledger needs
                ShelleyDelegationPart::Pointer(Pointer::new(53_004_562, 9, 0)),
            )
            .to_vec(),
        ]
    }
}

/// Twelve blocks over preview epochs 2 to 7, two per epoch, of three txs each,
/// whose outputs cover what first-appearance order has to get right. Each tx
/// pays the primary account first, and the builder's own outputs reuse
/// addresses across consecutive blocks and every epoch. Extra outputs add
/// several addresses of one account in one tx, an address repeated within a
/// tx and a block, addresses whose bytes sort against their chain order, one
/// returning epochs after it first appeared, a hundred and fifty fresh ones in
/// one tx for deep pages, and other accounts and unlisted addresses between
/// them. The tip's epoch seals epochs 2 to 5 and leaves 6 and 7 staged.
pub fn stake_address_chain() -> SyntheticBlockConfig {
    use stake_address_accounts::*;

    let (a, b, c) = (primary(), other(), script());

    let none = || vec![vec![], vec![], vec![]];

    let mut extra = vec![none(); 12];

    // several outputs to one account in one tx, against byte order, with a
    // repeat inside the tx and another account in between
    extra[0][1] = vec![
        base(&a, 0x90),
        base(&b, 0x91),
        base(&a, 0x80),
        base(&a, 0x90),
    ];
    // the repeat again in the next tx of the same block, and unlisted ones
    let [enterprise, pointer] = unlisted(0x92);
    extra[0][2] = vec![enterprise, base(&a, 0x90), pointer, base(&c, 0x93)];

    // a hundred and fifty fresh addresses in one tx
    extra[3][0] = (0..150u8).rev().map(|i| base(&a, i)).collect();

    // an epoch-2 address returning in epoch 6, beside a fresh one
    extra[8][1] = vec![base(&a, 0x80), base(&a, 0xa0), base(&b, 0x91)];

    // a staged epoch with the script account and more fresh ones
    extra[10][2] = vec![
        base(&c, 0x93),
        base(&c, 0xa1),
        base(&a, 0xa2),
        base(&a, 0x05),
    ];

    SyntheticBlockConfig {
        block_count: 12,
        txs_per_block: 3,
        slot_step: 43_200,
        plain_txs: true,
        ada_only_by_block: vec![true; 12],
        extra_outputs_by_block: extra,
        // each tx pays a fee of 7 out of its seed, so the pots balance across
        // the boundaries
        seed_amount: dolos_testing::MIN_UTXO_AMOUNT + 7,
        ..Default::default()
    }
}

/// [`TestApp::new`]'s chain, five blocks of three txs, with the first tx of
/// block 2 phase-2-invalid, and that tx's hash. Every synthetic tx registers
/// and delegates the vector account and registers the vector pool, and the
/// first tx of a block also withdraws from the account and carries the
/// metadata label: the invalid one does all of that, and none of it took
/// effect.
pub fn invalid_tx_app() -> (TestApp, String) {
    let (block, tx) = (2, 0);

    let mut invalid_txs_by_block = vec![vec![]; 5];
    invalid_txs_by_block[block] = vec![tx as u32];

    let app = TestApp::new_with_cfg(SyntheticBlockConfig {
        block_count: 5,
        txs_per_block: 3,
        invalid_txs_by_block,
        ..Default::default()
    });

    let hash = app.vectors().blocks[block].tx_hashes[tx].clone();

    (app, hash)
}

pub struct TestDomainBuilder<B: ToyStores = MemoryStores> {
    domain: ToyDomain<B>,
    vectors: SyntheticVectors,
}

impl TestDomainBuilder {
    pub fn new_with_synthetic(cfg: SyntheticBlockConfig) -> Self {
        Self::new_with_synthetic_and_protocol(cfg, None)
    }

    pub fn new_with_synthetic_and_protocol(
        cfg: SyntheticBlockConfig,
        force_protocol: Option<usize>,
    ) -> Self {
        Self::new_with_synthetic_and_genesis(cfg, |genesis| {
            if let Some(protocol) = force_protocol {
                genesis.force_protocol = Some(protocol);
            }
        })
    }

    /// The synthetic chain over the preview genesis as `adjust` leaves it.
    pub fn new_with_synthetic_and_genesis(
        cfg: SyntheticBlockConfig,
        adjust: impl FnOnce(&mut dolos_core::Genesis),
    ) -> Self {
        Self::new_with_synthetic_in(cfg, adjust)
    }
}

impl<B: ToyStores> TestDomainBuilder<B> {
    /// [`TestDomainBuilder::new_with_synthetic_and_genesis`] over a fresh
    /// set of `B` stores.
    pub fn new_with_synthetic_in(
        mut cfg: SyntheticBlockConfig,
        adjust: impl FnOnce(&mut dolos_core::Genesis),
    ) -> Self {
        let mut genesis = dolos_cardano::include::preview::load();
        adjust(&mut genesis);
        let genesis = Arc::new(genesis);
        let min_slot = {
            let temp = ToyDomain::new_with_genesis_and_config(
                genesis.clone(),
                dolos_cardano::CardanoLogicConfig::default(),
                None,
                None,
            );
            let summary = dolos_cardano::eras::load_era_summary::<ToyDomain>(temp.state())
                .expect("era summary");
            summary.epoch_start(2)
        };
        if cfg.slot < min_slot {
            cfg.slot = min_slot;
        }
        let (blocks, vectors, chain_config) = build_synthetic_blocks(cfg);

        let domain = ToyDomain::<B>::with_backend(genesis, chain_config, None, None);
        domain
            .import_blocks(blocks.clone())
            .expect("failed to import synthetic blocks");
        let summary = dolos_cardano::eras::load_era_summary::<ToyDomain<B>>(domain.state())
            .expect("era summary");
        let tip_slot = domain
            .state()
            .read_cursor()
            .expect("cursor read failed")
            .expect("missing tip")
            .slot();
        let (epoch, _) = summary.slot_epoch(tip_slot);
        if epoch >= 1 {
            let epochs = [epoch - 1, epoch];
            seed_epoch_logs(&domain, &epochs).expect("failed to seed epoch logs");
        }
        if epoch >= 2 {
            let reward_epochs = [epoch - 2, epoch - 1];
            seed_reward_logs(
                &domain,
                &vectors.stake_address,
                &vectors.pool_id,
                &reward_epochs,
            )
            .expect("failed to seed reward logs");
        }
        if epoch >= 1 {
            seed_account_stake_logs(
                &domain,
                &vectors.stake_address,
                &vectors.pool_id,
                &[epoch - 1],
            )
            .expect("failed to seed account stake logs");
        }

        Self { domain, vectors }
    }

    pub fn finish(self) -> (ToyDomain<B>, SyntheticVectors) {
        (self.domain, self.vectors)
    }
}

/// Taken by tests whose submit timing matters. Submission holds a
/// process-wide lock (`dolos_core::submit`), so a submit held in one test
/// would otherwise delay or cut a submit in another.
pub static SUBMIT_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub struct TestApp {
    router: Router,
    facade: Facade<dolos_testing::faults::FaultyToyDomain>,
    vectors: Option<SyntheticVectors>,
    metrics: MetricsRecorder,
}

impl TestApp {
    pub fn new() -> Self {
        Self::new_with_fault(None)
    }

    pub fn new_with_fault(fault: Option<TestFault>) -> Self {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        Self::new_with_cfg_and_fault(cfg, fault)
    }

    pub fn new_with_cfg(cfg: SyntheticBlockConfig) -> Self {
        Self::new_with_cfg_and_fault(cfg, None)
    }

    /// Customize the app beyond what the `new_*` constructors cover (e.g.
    /// forcing the bootstrap protocol version). Defaults match [`Self::new`].
    pub fn builder() -> TestAppBuilder {
        TestAppBuilder {
            cfg: SyntheticBlockConfig {
                block_count: 5,
                txs_per_block: 3,
                ..Default::default()
            },
            force_protocol: None,
            fault: None,
            setup: None,
            genesis_pools: Vec::new(),
            max_scan_items: None,
        }
    }

    pub fn new_with_cfg_and_fault(cfg: SyntheticBlockConfig, fault: Option<TestFault>) -> Self {
        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"));
        Self::build(cfg, fault, minibf)
    }

    /// App that serves each route under `route_prefix`, parsed as a
    /// configuration file would be.
    pub fn new_with_route_prefix(route_prefix: &str) -> Self {
        let route_prefix = RoutePrefix::parse(route_prefix).expect("invalid route prefix");
        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"))
            .with_route_prefix(route_prefix);
        Self::build(
            SyntheticBlockConfig {
                block_count: 5,
                txs_per_block: 3,
                ..Default::default()
            },
            None,
            minibf,
        )
    }

    fn build(cfg: SyntheticBlockConfig, fault: Option<TestFault>, minibf: MinibfConfig) -> Self {
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
        Self::from_domain(domain, Some(vectors), fault, minibf)
    }

    pub fn new_with_cfg_and_setup(
        cfg: SyntheticBlockConfig,
        setup: impl FnOnce(&ToyDomain, &SyntheticVectors),
    ) -> Self {
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
        setup(&domain, &vectors);
        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"));
        Self::from_domain(domain, Some(vectors), None, minibf)
    }

    /// App over `cfg`'s chain on the domain `adjust` returns, for a domain
    /// configured otherwise than the default.
    pub fn new_with_cfg_and_domain(
        cfg: SyntheticBlockConfig,
        adjust: impl FnOnce(ToyDomain) -> ToyDomain,
    ) -> Self {
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"));
        Self::from_domain(adjust(domain), Some(vectors), None, minibf)
    }

    /// The default chain with the archive pruned behind it: the synthetic
    /// blocks sit in consecutive slots, so keeping a two-slot window drops
    /// the first two blocks while their UTxOs stay live.
    pub fn new_pruned() -> Self {
        use dolos_core::ArchiveStore as _;

        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };

        Self::new_with_cfg_and_setup(cfg, |domain, _| {
            domain
                .archive()
                .prune_history(2, None, None)
                .expect("failed to prune the synthetic archive");
        })
    }

    /// App whose minibf config caps scans at `max_scan_items`, so scan budgets
    /// can be exercised without building a chain of thousands of blocks.
    pub fn new_with_scan_limit(cfg: SyntheticBlockConfig, max_scan_items: u64) -> Self {
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"))
            .with_max_scan_items(max_scan_items);
        Self::from_domain(domain, Some(vectors), None, minibf)
    }

    /// App over a fresh domain for `genesis` whose archive holds `blocks`,
    /// written and indexed by the pipeline's own index builder, so a Byron
    /// epoch-boundary block is filed as in production: by hash and slot, under
    /// no number. No ledger logic runs over them, so this is for routes that
    /// read the archive only.
    pub fn new_with_archived_blocks(genesis: dolos_core::Genesis, blocks: &[RawBlock]) -> Self {
        let domain = ToyDomain::new_with_genesis_and_config(
            Arc::new(genesis),
            dolos_cardano::CardanoLogicConfig::default(),
            None,
            None,
        );

        let writer = domain.archive().start_writer().expect("archive writer");
        let mut indexes = CardanoIndexDeltaBuilder::new();

        for raw in blocks {
            let block = MultiEraBlock::decode(raw).expect("archived block decodes");
            let point = ChainPoint::Specific(block.slot(), block.hash());

            writer.apply(&point, raw).expect("archive block");
            indexes.index_block(&block, &HashMap::new());
        }

        writer
            .apply_index(&indexes.build())
            .expect("index archived blocks");
        writer.commit().expect("commit archived blocks");

        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"));
        Self::from_domain(domain, None, None, minibf)
    }

    /// App on a query limiter of `limiter` whose requests time out after
    /// `request_timeout_seconds`.
    pub fn new_admitting(
        fault: Option<TestFault>,
        limiter: QueryLimiter,
        request_timeout_seconds: u64,
    ) -> Self {
        let cfg = SyntheticBlockConfig {
            block_count: 5,
            txs_per_block: 3,
            ..Default::default()
        };
        let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
        let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"))
            .with_request_timeout_seconds(request_timeout_seconds);
        Self::from_domain(domain.with_query_limiter(limiter), vectors, fault, minibf)
    }

    /// App over `domain`, its chain described by `vectors`.
    pub fn from_domain(
        domain: ToyDomain,
        vectors: impl Into<Option<SyntheticVectors>>,
        fault: Option<TestFault>,
        minibf: MinibfConfig,
    ) -> Self {
        let domain = match fault {
            Some(fault) => dolos_testing::faults::FaultyToyDomain::new(domain, fault),
            None => dolos_testing::faults::FaultyToyDomain::new(domain, TestFault::None),
        };

        let facade = Facade {
            inner: domain,
            config: minibf,
        };

        let metrics = MetricsRecorder::default();
        let requests = RequestMetrics::with_meter(
            Family::Http,
            &metrics.meter(metrics::METER),
            metrics::SURFACE,
        );
        let router = build_router_with_metrics(facade.clone(), requests);

        Self {
            router,
            facade,
            vectors: vectors.into(),
            metrics,
        }
    }

    pub async fn get_bytes(&self, path: &str) -> (StatusCode, Vec<u8>) {
        let (status, _, bytes) = self.get_with_headers(path).await;
        (status, bytes)
    }

    /// Requests `path`, checks it answers `expected`, and returns its body
    /// parsed as JSON. An empty or non-JSON body fails, as a handler that
    /// returns a bare status answers.
    pub async fn get_error_body(&self, path: &str, expected: StatusCode) -> serde_json::Value {
        let (status, bytes) = self.get_bytes(path).await;
        assert_eq!(status, expected, "{path}");

        serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            panic!(
                "{path}: no JSON body: {:?}",
                String::from_utf8_lossy(&bytes)
            )
        })
    }

    pub async fn get_with_headers(&self, path: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
        let req = Request::builder()
            .method(Method::GET)
            .uri(path)
            .body(Body::empty())
            .expect("failed to build request");

        let res = self
            .router
            .clone()
            .oneshot(req)
            .await
            .expect("request failed");

        let status = res.status();
        let headers = res.headers().clone();
        let bytes = res
            .into_body()
            .collect()
            .await
            .expect("failed to read response body")
            .to_bytes();
        (status, headers, bytes.to_vec())
    }

    pub async fn post_bytes(
        &self,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>) {
        let req = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header("content-type", content_type)
            .body(Body::from(body))
            .expect("failed to build request");

        let res = self
            .router
            .clone()
            .oneshot(req)
            .await
            .expect("request failed");

        let status = res.status();
        let bytes = res
            .into_body()
            .collect()
            .await
            .expect("failed to read response body")
            .to_bytes();
        (status, bytes.to_vec())
    }

    /// The status, headers and body of the answer to `request`.
    pub async fn respond(&self, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
        let res = self
            .router
            .clone()
            .oneshot(request)
            .await
            .expect("request failed");

        let status = res.status();
        let headers = res.headers().clone();
        let bytes = res
            .into_body()
            .collect()
            .await
            .expect("failed to read response body")
            .to_bytes();
        (status, headers, bytes.to_vec())
    }

    /// The status of `request`, its body read to the end.
    pub async fn send(&self, request: Request<Body>) -> StatusCode {
        let res = self
            .router
            .clone()
            .oneshot(request)
            .await
            .expect("request failed");

        let status = res.status();
        res.into_body()
            .collect()
            .await
            .expect("failed to read response body");
        status
    }

    /// The exported points of the request instrument `name`; see
    /// [`MetricsRecorder::points_of`].
    pub fn metric_points(&self, name: &str) -> Vec<String> {
        self.metrics.points_of(name)
    }

    pub fn facade(&self) -> Facade<dolos_testing::faults::FaultyToyDomain> {
        self.facade.clone()
    }

    pub fn vectors(&self) -> &SyntheticVectors {
        self.vectors
            .as_ref()
            .expect("app built from synthetic blocks")
    }

    /// Height of the tip block, as `/blocks/latest` reports it.
    pub async fn tip_height(&self) -> u64 {
        let (status, bytes) = self.get_bytes("/blocks/latest").await;
        assert_eq!(status, StatusCode::OK, "/blocks/latest");
        let block: serde_json::Value =
            serde_json::from_slice(&bytes).expect("failed to parse latest block");

        block["height"].as_u64().expect("latest block height")
    }

    /// The entries the totals cache holds in memory, if it is registered.
    pub fn cache_entries(&self) -> Option<u64> {
        let stats = self.facade.inner.cache().stats().expect("cache stats");

        stats
            .namespaces
            .iter()
            .find(|ns| ns.name == TOTALS.name)
            .map(|ns| ns.memory.entries)
    }

    /// Epoch at the domain's tip. Only usable on fault-free apps — fault
    /// wrappers make the underlying state reads fail.
    pub fn tip_epoch(&self) -> u64 {
        let summary =
            dolos_cardano::eras::load_era_summary::<dolos_testing::faults::FaultyToyDomain>(
                self.facade.state(),
            )
            .expect("era summary");

        let tip = self
            .facade
            .state()
            .read_cursor()
            .expect("cursor read failed")
            .expect("missing tip")
            .slot();

        summary.slot_epoch(tip).0
    }

    /// First slot of the given epoch. Only usable on fault-free apps — fault
    /// wrappers make the underlying state reads fail.
    pub fn epoch_start(&self, epoch: u64) -> u64 {
        let summary =
            dolos_cardano::eras::load_era_summary::<dolos_testing::faults::FaultyToyDomain>(
                self.facade.state(),
            )
            .expect("era summary");

        summary.epoch_start(epoch)
    }
}

/// Checks that `path` answers `expected`, showing the body when it does not.
pub async fn assert_status(app: &TestApp, path: &str, expected: StatusCode) {
    let (status, bytes) = app.get_bytes(path).await;
    assert_eq!(
        status,
        expected,
        "unexpected status {status} for {path} with body: {}",
        String::from_utf8_lossy(&bytes)
    );
}

/// The body of a `200` response to `path`.
pub async fn get_ok<T: serde::de::DeserializeOwned>(app: &TestApp, path: &str) -> T {
    let (status, bytes) = app.get_bytes(path).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected status {status} for {path} with body: {}",
        String::from_utf8_lossy(&bytes)
    );

    serde_json::from_slice(&bytes).expect("failed to parse response")
}

/// A protocol-parameter update that changes nothing.
pub fn empty_update() -> ProtocolParamUpdate {
    ProtocolParamUpdate {
        minfee_a: None,
        minfee_b: None,
        max_block_body_size: None,
        max_transaction_size: None,
        max_block_header_size: None,
        key_deposit: None,
        pool_deposit: None,
        maximum_epoch: None,
        desired_number_of_stake_pools: None,
        pool_pledge_influence: None,
        expansion_rate: None,
        treasury_growth_rate: None,
        min_pool_cost: None,
        ada_per_utxo_byte: None,
        cost_models_for_script_languages: None,
        execution_costs: None,
        max_tx_ex_units: None,
        max_block_ex_units: None,
        max_value_size: None,
        collateral_percentage: None,
        max_collateral_inputs: None,
        pool_voting_thresholds: None,
        drep_voting_thresholds: None,
        min_committee_size: None,
        committee_term_limit: None,
        governance_action_validity_period: None,
        governance_action_deposit: None,
        drep_deposit: None,
        drep_inactivity_period: None,
        minfee_refscript_cost_per_byte: None,
    }
}

/// The epoch of `domain`'s tip.
pub fn tip_epoch_of(domain: &ToyDomain) -> Epoch {
    let summary =
        dolos_cardano::eras::load_era_summary::<ToyDomain>(domain.state()).expect("era summary");
    let tip = domain
        .state()
        .read_cursor()
        .expect("cursor read failed")
        .expect("missing tip")
        .slot();

    summary.slot_epoch(tip).0
}

/// App whose address holds `assets` assets of one policy, minted in its first
/// block, on a query limiter of `permits`.
pub fn many_assets_app(assets: usize, permits: usize) -> TestApp {
    let mints = (0..assets)
        .map(|i| ([0x5a; 28], format!("M{i:02}"), 1))
        .collect();

    let cfg = SyntheticBlockConfig {
        block_count: 5,
        txs_per_block: 1,
        mints_by_block: vec![vec![mints]],
        ..Default::default()
    };

    TestApp::new_with_cfg_and_domain(cfg, |domain| {
        domain.with_query_limiter(QueryLimiter::new(permits))
    })
}

/// The most archive entity-index reads `app` runs at once while `f` runs, with
/// `f`'s output. Each read is held a few milliseconds, so that reads that may
/// overlap do: an asset read starts with one, under a query permit.
pub async fn readers_at_once<T>(app: &TestApp, f: impl Future<Output = T>) -> (usize, T) {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    app.facade.inner.during_entity_slots({
        let (in_flight, peak) = (in_flight.clone(), peak.clone());

        move || {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(5));
            in_flight.fetch_sub(1, Ordering::SeqCst);
        }
    });

    let out = f.await;

    (peak.load(Ordering::SeqCst), out)
}

/// The delay of a slow-read fault in a stall test.
pub const SLOW_READ: Duration = Duration::from_secs(1);

/// How long `/health` may take beside a slow request.
pub const HEALTH_BUDGET: Duration = Duration::from_millis(300);

/// Sends `path` and `/health` together and checks that `/health` answers
/// within [`HEALTH_BUDGET`]. Returns the status of `path`.
///
/// `/health` answers on its first poll, so this sees only the blocking work
/// `path` does before its first await; [`health_throughout`] sees all of it.
pub async fn health_beside(app: &TestApp, path: &str) -> StatusCode {
    let started = Instant::now();
    let heavy = app.get_bytes(path);
    let health = async {
        let (status, _) = app.get_bytes("/health").await;
        (status, started.elapsed())
    };

    let ((status, _), (health_status, health_took)) = tokio::join!(heavy, health);

    assert_eq!(health_status, StatusCode::OK);
    assert!(
        health_took < HEALTH_BUDGET,
        "/health took {health_took:?} behind {path}"
    );

    status
}

/// The pause between two `/health` probes of [`health_throughout`].
const PROBE_GAP: Duration = Duration::from_millis(50);

/// Sends `path` and probes `/health` beside it until `path` answers, checking
/// that every probe answers within [`HEALTH_BUDGET`] of its due time. A probe
/// that falls due while `path` holds the worker answers late, wherever the
/// request does its blocking work. Returns the status of `path`.
pub async fn health_throughout(app: &TestApp, path: &str) -> StatusCode {
    let started = Instant::now();
    let done = std::cell::Cell::new(false);

    let heavy = async {
        let (status, _) = app.get_bytes(path).await;
        done.set(true);
        status
    };

    // The first probe is due from the start: `path` is polled first, so work
    // it blocks on before its first await delays that probe.
    let probes = async {
        let mut since = started;

        loop {
            tokio::time::sleep(PROBE_GAP).await;
            let (status, _) = app.get_bytes("/health").await;
            let took = since.elapsed().saturating_sub(PROBE_GAP);

            assert_eq!(status, StatusCode::OK);
            assert!(took < HEALTH_BUDGET, "/health took {took:?} behind {path}");

            if done.get() {
                break;
            }

            since = Instant::now();
        }
    };

    let (status, ()) = tokio::join!(heavy, probes);

    status
}

/// Writes `copies` copies of every account and every pool under new keys, so
/// that a scan of either reads several chunks. The account copies keep the
/// delegations of the originals.
pub fn replicate_accounts_and_pools<D: Domain>(domain: &D, copies: u8) {
    use dolos_cardano::{
        model::{AccountState, PoolState},
        AccountKey, PoolKey,
    };
    use dolos_core::StateWriter as _;
    use pallas::{crypto::hash::Hash, ledger::primitives::StakeCredential};

    let accounts: Vec<_> = domain
        .state()
        .iter_entities_typed::<AccountState>(None)
        .expect("account scan")
        .collect::<Result<_, _>>()
        .expect("account read");
    let pools: Vec<_> = domain
        .state()
        .iter_entities_typed::<PoolState>(None)
        .expect("pool scan")
        .collect::<Result<_, _>>()
        .expect("pool read");

    let writer = domain.state().start_writer().expect("state writer");

    for copy in 1..=copies {
        for (_, account) in &accounts {
            let mut account = account.clone();
            account.credential = StakeCredential::AddrKeyhash(Hash::from([copy; 28]));
            writer
                .write_entity_typed(&AccountKey::from(&account.credential), &account)
                .expect("account write");
        }

        for (_, pool) in &pools {
            let mut pool = pool.clone();
            pool.operator = Hash::from([copy; 28]);
            writer
                .write_entity_typed(&PoolKey(pool.operator), &pool)
                .expect("pool write");
        }
    }

    writer.commit().expect("state commit");
}

/// The active epoch's state.
pub fn active_epoch(app: &TestApp) -> dolos_cardano::model::EpochState {
    dolos_cardano::load_epoch::<dolos_testing::faults::FaultyToyDomain>(app.facade().state())
        .expect("epoch state")
}

/// Writes `state` as the active epoch's, as ESTART or a rollback's undo does.
pub fn write_epoch(app: &TestApp, state: &dolos_cardano::model::EpochState) {
    use dolos_core::StateWriter as _;

    let facade = app.facade();
    let writer = facade.state().start_writer().expect("state writer");
    writer.write_entity_typed(&(), state).expect("epoch write");
    writer.commit().expect("state commit");
}

/// Writes the next epoch's state, as ESTART would, with reserves moved to
/// the treasury so the pots differ from every earlier epoch's.
pub fn cross_into_next_epoch(app: &TestApp) -> dolos_cardano::model::EpochState {
    let mut state = active_epoch(app);
    state.number += 1;
    state.initial_pots.reserves -= 1_000_000;
    state.initial_pots.treasury += 1_000_000;

    write_epoch(app, &state);

    state
}

/// An app whose accounts and pools span several chunks of two.
pub fn replicated_app() -> TestApp {
    replicated_app_with_fault(None)
}

pub fn replicated_app_with_fault(fault: Option<TestFault>) -> TestApp {
    let cfg = SyntheticBlockConfig {
        block_count: 5,
        txs_per_block: 3,
        ..Default::default()
    };

    let (domain, vectors) = TestDomainBuilder::new_with_synthetic(cfg).finish();
    replicate_accounts_and_pools(&domain, 4);

    let minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"));
    TestApp::from_domain(domain, Some(vectors), fault, minibf)
}

/// The body of a totals route with the totals cache off, then on and keeping
/// every entry, missed and hit, over [`stake_address_chain`], whose first
/// epochs are sealed and last staged. The miss must keep its entry.
pub async fn totals_bodies(path: impl Fn(&SyntheticVectors) -> String) -> [Vec<u8>; 3] {
    let history = HistoryConfig::rolling(HistoryWindow::slots(1_000));

    let off = TestApp::new_with_cfg_and_domain(stake_address_chain(), |domain| {
        domain.with_history_config(history)
    });

    let cache = CacheConfig {
        admission: [(TOTALS.name.to_string(), 0)].into(),
        ..CacheConfig::default()
    };

    let on = TestApp::new_with_cfg_and_domain(stake_address_chain(), |domain| {
        domain.with_cache_config(cache)
    });

    let off_body = ok_body(&off, &path(off.vectors())).await;
    assert!(off.cache_entries().is_none(), "the totals cache is on");

    let path = path(on.vectors());

    let miss = ok_body(&on, &path).await;
    assert_eq!(
        on.cache_entries(),
        Some(1),
        "{path}: the miss kept no entry"
    );

    let hit = ok_body(&on, &path).await;
    assert_eq!(on.cache_entries(), Some(1), "{path}");

    [off_body, miss, hit]
}

async fn ok_body(app: &TestApp, path: &str) -> Vec<u8> {
    let (status, bytes) = app.get_bytes(path).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "{path}: {}",
        String::from_utf8_lossy(&bytes)
    );

    bytes
}

/// A Shelley genesis `staking` section that stakes `pools`, with no
/// delegation.
fn genesis_staking(pools: &[[u8; 28]]) -> pallas::interop::hardano::configs::shelley::Staking {
    let pools: serde_json::Map<String, serde_json::Value> = pools
        .iter()
        .map(|operator| {
            let operator = hex::encode(operator);

            let pool = serde_json::json!({
                "cost": 0,
                "margin": 0.0,
                "pledge": 0,
                "publicKey": operator,
                "relays": [],
                "rewardAccount": {
                    "credential": { "keyHash": operator },
                    "network": "Testnet"
                },
                "vrf": hex::encode([0x01; 32]),
            });

            (operator, pool)
        })
        .collect();

    serde_json::from_value(serde_json::json!({ "pools": pools, "stake": {} }))
        .expect("a valid staking section")
}

type TestAppSetup = Box<dyn FnOnce(&ToyDomain, &SyntheticVectors)>;

pub struct TestAppBuilder {
    cfg: SyntheticBlockConfig,
    force_protocol: Option<usize>,
    fault: Option<TestFault>,
    setup: Option<TestAppSetup>,
    genesis_pools: Vec<[u8; 28]>,
    max_scan_items: Option<u64>,
}

impl TestAppBuilder {
    pub fn with_cfg(mut self, cfg: SyntheticBlockConfig) -> Self {
        self.cfg = cfg;
        self
    }

    pub fn with_protocol(mut self, protocol: usize) -> Self {
        self.force_protocol = Some(protocol);
        self
    }

    pub fn with_fault(mut self, fault: TestFault) -> Self {
        self.fault = Some(fault);
        self
    }

    /// Runs `setup` over the built chain before the app wraps it.
    pub fn with_setup(
        mut self,
        setup: impl FnOnce(&ToyDomain, &SyntheticVectors) + 'static,
    ) -> Self {
        self.setup = Some(Box::new(setup));
        self
    }

    /// Stakes `operator` in the Shelley genesis, which registers no pool by
    /// certificate.
    pub fn with_genesis_pool(mut self, operator: [u8; 28]) -> Self {
        self.genesis_pools.push(operator);
        self
    }

    /// Caps scans at `max_scan_items` in the app's minibf config.
    pub fn with_max_scan_items(mut self, max_scan_items: u64) -> Self {
        self.max_scan_items = Some(max_scan_items);
        self
    }

    pub fn build(self) -> TestApp {
        let force_protocol = self.force_protocol;
        let genesis_pools = self.genesis_pools;

        let (domain, vectors) =
            TestDomainBuilder::new_with_synthetic_and_genesis(self.cfg, |genesis| {
                if let Some(protocol) = force_protocol {
                    genesis.force_protocol = Some(protocol);
                }

                if !genesis_pools.is_empty() {
                    genesis.shelley.staking = Some(genesis_staking(&genesis_pools));
                }
            })
            .finish();

        if let Some(setup) = self.setup {
            setup(&domain, &vectors);
        }

        let mut minibf = MinibfConfig::new("[::]:0".parse().expect("invalid listen address"));

        if let Some(max_scan_items) = self.max_scan_items {
            minibf = minibf.with_max_scan_items(max_scan_items);
        }

        TestApp::from_domain(domain, Some(vectors), self.fault, minibf)
    }
}

/// The nesting depth that the conversion and route tests use. A route that
/// serializes this depth with `serde_json` fails its test in a debug build.
pub const NESTING: usize = 6_000;

/// The nesting levels of [`nested_value`] in the tests that free bodies. The
/// default `Drop` of `serde_json::Value` cannot free this depth on a test
/// thread, so these tests fail if a body frees its values that way.
pub const VALUE_LEVELS: usize = 100_000;

/// A `serde_json::Value` of `levels` times `{"k":[..]}` around `0`.
pub fn nested_value(levels: usize) -> serde_json::Value {
    let mut value = serde_json::json!(0);
    for _ in 0..levels {
        value = serde_json::Value::Object(
            [("k".to_string(), serde_json::Value::Array(vec![value]))]
                .into_iter()
                .collect(),
        );
    }
    value
}

/// A metadatum of `depth` nodes on its longest path: arrays around an integer.
pub fn nested_metadatum(depth: usize) -> pallas::ledger::primitives::Metadatum {
    use pallas::ledger::primitives::Metadatum;

    let mut node = Metadatum::Int(0.into());
    for _ in 1..depth {
        node = Metadatum::Array(vec![node]);
    }
    node
}

/// A Conway block with one tx. The tx holds `metadata` as its auxiliary data
/// and mints `mint`.
pub fn block_with_metadata(
    slot: u64,
    mint: Option<pallas::ledger::primitives::conway::Mint>,
    metadata: Vec<(u64, pallas::ledger::primitives::Metadatum)>,
) -> dolos_core::RawBlock {
    use pallas::{
        codec::utils::Set,
        ledger::primitives::{alonzo::AuxiliaryData, conway::TransactionBody},
    };

    let body = TransactionBody {
        inputs: Set::from(vec![]),
        outputs: vec![],
        fee: 0,
        ttl: None,
        certificates: None,
        withdrawals: None,
        auxiliary_data_hash: None,
        validity_interval_start: None,
        mint,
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

    let aux = AuxiliaryData::Shelley(metadata.into_iter().collect());
    let (_, raw) = dolos_testing::blocks::make_conway_block_with_txs_at(
        slot,
        slot,
        None,
        vec![(body, true)],
        Some(aux),
    );

    raw
}

/// A metadatum with every variant, structured and duplicate keys, an integer
/// outside the `i64` range, and bytes that are not UTF-8.
pub fn mixed_metadatum() -> pallas::ledger::primitives::Metadatum {
    use pallas::{codec::utils::KeyValuePairs, ledger::primitives::Metadatum};

    let int = |x: i64| Metadatum::Int(x.into());
    let text = |x: &str| Metadatum::Text(x.to_string());
    let bytes = |x: &[u8]| Metadatum::Bytes(x.to_vec().into());
    let map = |kvs: Vec<(Metadatum, Metadatum)>| Metadatum::Map(KeyValuePairs::Def(kvs));
    let huge = Metadatum::Int(pallas::codec::utils::Int(
        pallas::codec::minicbor::data::Int::try_from(-(1i128 << 64)).unwrap(),
    ));

    map(vec![
        (text("b"), text("first")),
        (
            text("a"),
            Metadatum::Array(vec![int(1), text("x"), bytes(b"ok")]),
        ),
        (
            int(7),
            map(vec![
                (text("z"), int(-3)),
                (text("y"), Metadatum::Array(vec![])),
            ]),
        ),
        (bytes(&[0xff, 0x00]), bytes(&[0xff, 0x00])),
        (bytes(b"name"), huge.clone()),
        (huge, text("huge key")),
        (Metadatum::Array(vec![int(1)]), text("array key")),
        (map(vec![]), text("map key")),
        (text("b"), text("second")),
    ])
}

pub fn byron_tx(
    inputs: &[dolos_core::TxoRef],
    outputs: &[u64],
) -> pallas::ledger::primitives::byron::TxPayload<'static> {
    use pallas::{
        codec::utils::{CborWrap, EmptyMap, KeepRaw, MaybeIndefArray, TagWrap},
        ledger::primitives::byron,
    };

    byron::TxPayload {
        transaction: KeepRaw::from(byron::Tx {
            inputs: MaybeIndefArray::Def(
                inputs
                    .iter()
                    .map(|input| byron::TxIn::Variant0(CborWrap((input.0, input.1))))
                    .collect(),
            ),
            outputs: MaybeIndefArray::Def(
                outputs
                    .iter()
                    .map(|amount| byron::TxOut {
                        address: byron::Address {
                            payload: TagWrap::new(vec![0x83, 0x58, 0x1c].into()),
                            crc: 0,
                        },
                        amount: *amount,
                    })
                    .collect(),
            ),
            attributes: EmptyMap,
        }),
        witness: KeepRaw::from(MaybeIndefArray::Def(vec![])),
    }
}

pub fn byron_block(
    slot: u64,
    txs: Vec<pallas::ledger::primitives::byron::TxPayload<'static>>,
) -> dolos_core::BlockBody {
    use pallas::{codec::minicbor, codec::utils::MaybeIndefArray, ledger::primitives::byron};

    let (_, raw) = dolos_testing::blocks::make_byron_block(0, slot, slot, [0; 32].into());
    let (era, mut block): (u16, byron::Block<'_>) = minicbor::decode(&raw).unwrap();
    block.body.tx_payload = MaybeIndefArray::Def(txs);
    minicbor::to_vec((era, block)).unwrap()
}

pub fn byron_facade(
    blocks: Vec<dolos_core::BlockBody>,
) -> Facade<dolos_testing::faults::FaultyToyDomain> {
    byron_app(blocks).facade
}

pub fn byron_funding(outputs: &[u64]) -> (dolos_core::BlockBody, dolos_core::TxHash) {
    let raw = byron_block(10, vec![byron_tx(&[], outputs)]);
    let block = pallas::ledger::traverse::MultiEraBlock::decode(&raw).unwrap();
    let hash = block.txs()[0].hash();
    (raw, hash)
}

pub fn byron_app(blocks: Vec<dolos_core::BlockBody>) -> TestApp {
    use dolos_core::{ArchiveIndexDelta, ArchiveStore as _, ArchiveWriter as _, ChainPoint};
    use pallas::ledger::traverse::MultiEraBlock;

    TestApp::new_with_cfg_and_setup(SyntheticBlockConfig::default(), move |domain, _| {
        seed_epoch_logs(domain, &[0]).unwrap();
        let writer = domain.archive().start_writer().unwrap();
        for raw in &blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            writer
                .apply(
                    &ChainPoint::Specific(block.slot(), block.hash()),
                    &Arc::new(raw.clone()),
                )
                .unwrap();
            writer
                .apply_index(&[ArchiveIndexDelta {
                    slot: block.slot(),
                    block_hash: block.hash().to_vec(),
                    block_number: Some(block.number()),
                    tx_hashes: block.txs().iter().map(|tx| tx.hash().to_vec()).collect(),
                    tags: vec![],
                }])
                .unwrap();
        }
        writer.commit().unwrap();
    })
}

/// Blocks past the synthetic chain's tip where the outputs of one address, of
/// its payment credential and of the synthetic asset are spent in a later
/// block and in the same block, by valid txs and through the collateral and
/// collateral return of phase-2-invalid ones. One block is tagged with the
/// payment credential alone, through an enterprise address sharing it, and
/// one holds all three keys only in a collateral return.
pub mod spending_chain {
    use std::{
        collections::{BTreeMap, HashMap},
        sync::Arc,
    };

    use axum::http::StatusCode;
    use dolos_cardano::{indexes::CardanoIndexDeltaBuilder, owned::OwnedMultiEraOutput};
    use dolos_core::{
        ArchiveStore as _, ArchiveWriter as _, BlockSlot, ChainPoint, Domain, EraCbor, RawBlock,
        TxHash, TxoRef, UtxoValue,
    };
    use dolos_testing::blocks::make_conway_block_with_txs_at;
    use pallas::{
        codec::utils::{Bytes, KeepRaw, NonEmptySet},
        crypto::hash::Hash,
        ledger::{
            addresses::Address,
            primitives::conway::{
                PositiveCoin, PostAlonzoTransactionOutput, TransactionBody, TransactionInput,
                TransactionOutput, Value,
            },
            traverse::{ComputeHash as _, MultiEraBlock},
        },
    };
    use serde::de::DeserializeOwned;

    use super::{stake_address_accounts, TestApp};
    use crate::pagination::{Order, Pagination, PaginationNumberAndIndex};

    /// Archive `blocks` indexed the way the roll indexes them: every consumed
    /// input resolved against the outputs the blocks produce.
    pub fn archive_indexed<D: Domain>(domain: &D, blocks: &[&RawBlock]) {
        let mut produced = HashMap::new();
        for raw in blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            for tx in block.txs() {
                for (index, output) in tx.produces() {
                    let value = UtxoValue::new(EraCbor::from(output), None);
                    let output = OwnedMultiEraOutput::decode(Arc::new(value)).unwrap();
                    produced.insert(TxoRef(tx.hash(), index as _), output);
                }
            }
        }

        let writer = domain.archive().start_writer().unwrap();
        let mut indexes = CardanoIndexDeltaBuilder::new();
        for raw in blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            writer
                .apply(&ChainPoint::Specific(block.slot(), block.hash()), raw)
                .unwrap();
            indexes.index_block(&block, &produced);
        }
        writer.apply_index(&indexes.build()).unwrap();
        writer.commit().unwrap();
    }

    fn output(address: &[u8], subject: Option<&[u8]>) -> TransactionOutput<'static> {
        let value = match subject {
            None => Value::Coin(1_000_000),
            Some(subject) => {
                let (policy, name) = subject.split_at(28);
                let assets = BTreeMap::from_iter([(
                    Bytes::from(name.to_vec()),
                    PositiveCoin::try_from(5).unwrap(),
                )]);
                let policy: [u8; 28] = policy.try_into().unwrap();
                Value::Multiasset(
                    1_000_000,
                    BTreeMap::from_iter([(Hash::from(policy), assets)]),
                )
            }
        };

        TransactionOutput::PostAlonzo(KeepRaw::from(PostAlonzoTransactionOutput {
            address: address.to_vec().into(),
            value,
            datum_option: None,
            script_ref: None,
        }))
    }

    fn tx_body(outputs: Vec<TransactionOutput<'static>>) -> TransactionBody<'static> {
        TransactionBody {
            inputs: vec![].into(),
            outputs,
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
        }
    }

    fn input(transaction_id: TxHash, index: u64) -> TransactionInput {
        TransactionInput {
            transaction_id,
            index,
        }
    }

    /// `height` or `height:index`, as the `from` and `to` parameters take it.
    pub type Bound = (u64, Option<usize>);

    pub struct SpendingChain {
        pub app: TestApp,
        /// The base address whose outputs the chain spends.
        pub address: Vec<u8>,
        /// Its payment credential, shared with an enterprise address.
        pub payment: Vec<u8>,
        /// The synthetic chain's asset.
        pub subject: Vec<u8>,
        pub heights: [u64; 6],
        /// The third block, which spends outputs of the first two and its own.
        pub spending: RawBlock,
        /// The tx of the second block, which only the enterprise address tags.
        pub unowned: TxHash,
        pub hashes: HashMap<&'static str, String>,
    }

    impl SpendingChain {
        pub async fn new() -> Self {
            let app = TestApp::new();
            let domain = app.facade();
            let subject = hex::decode(&app.vectors().asset_unit).unwrap();
            let tip = app.tip_height().await;
            let tip_slot = domain.get_tip_slot().unwrap();
            let heights = [tip + 1, tip + 2, tip + 3, tip + 4, tip + 5, tip + 6];
            let slot = |n: u64| -> BlockSlot { tip_slot + 1_000 * n };

            let owned = stake_address_accounts::base(&stake_address_accounts::other(), 0xe0);
            let [enterprise, _] = stake_address_accounts::unlisted(0xe0);
            let foreign = stake_address_accounts::base(&stake_address_accounts::other(), 0xe9);
            let with_subject = Some(subject.as_slice());

            let paid = tx_body(vec![
                output(&owned, with_subject),
                output(&enterprise, None),
                output(&foreign, with_subject),
                output(&owned, None),
            ]);
            let paid_hash = paid.compute_hash();
            let mut refunded = tx_body(vec![output(&foreign, None)]);
            refunded.collateral_return = Some(output(&enterprise, with_subject));
            let refunded_hash = refunded.compute_hash();
            let (_, first) = make_conway_block_with_txs_at(
                slot(1),
                heights[0],
                None,
                vec![(paid, true), (refunded, false)],
                None,
            );

            let unowned = tx_body(vec![
                output(&foreign, None),
                output(&enterprise, None),
                output(&foreign, None),
            ]);
            let unowned_hash = unowned.compute_hash();
            let (_, second) = make_conway_block_with_txs_at(
                slot(2),
                heights[1],
                None,
                vec![(unowned, true)],
                None,
            );

            let same_block = tx_body(vec![output(&owned, None)]);
            let same_block_hash = same_block.compute_hash();
            let mut spend = tx_body(vec![output(&foreign, None)]);
            spend.inputs = vec![
                input(same_block_hash, 0),
                input(paid_hash, 1),
                input(refunded_hash, 1),
                input(unowned_hash, 0),
                input([0xff; 32].into(), 0),
            ]
            .into();
            spend.collateral = NonEmptySet::from_vec(vec![input(paid_hash, 2)]);
            let spend_hash = spend.compute_hash();
            let mut fail = tx_body(vec![output(&foreign, None)]);
            fail.inputs = vec![input(paid_hash, 0)].into();
            fail.collateral =
                NonEmptySet::from_vec(vec![input(paid_hash, 2), input(unowned_hash, 2)]);
            fail.collateral_return = Some(output(&owned, None));
            let fail_hash = fail.compute_hash();
            let (_, spending) = make_conway_block_with_txs_at(
                slot(3),
                heights[2],
                None,
                vec![(same_block, true), (spend, true), (fail, false)],
                None,
            );

            let mut later = tx_body(vec![output(&foreign, None)]);
            later.inputs = vec![input(spend_hash, 0), input(fail_hash, 1)].into();
            let later_hash = later.compute_hash();
            let mut drain = tx_body(vec![output(&foreign, None)]);
            drain.inputs = vec![input(paid_hash, 0), input(paid_hash, 3)].into();
            let drain_hash = drain.compute_hash();
            let mut enterprise_only = tx_body(vec![output(&foreign, None)]);
            enterprise_only.inputs = vec![input(unowned_hash, 1)].into();
            let enterprise_only_hash = enterprise_only.compute_hash();
            let (_, fourth) = make_conway_block_with_txs_at(
                slot(4),
                heights[3],
                None,
                vec![(later, true), (drain, true), (enterprise_only, true)],
                None,
            );

            // the fifth block holds the keys only in an invalid tx's
            // collateral return, so its tags rest on that output alone
            let mut bounced = tx_body(vec![output(&foreign, None)]);
            bounced.collateral = NonEmptySet::from_vec(vec![input([0xfd; 32].into(), 0)]);
            bounced.collateral_return = Some(output(&owned, with_subject));
            let bounced_hash = bounced.compute_hash();
            let (_, fifth) = make_conway_block_with_txs_at(
                slot(5),
                heights[4],
                None,
                vec![(bounced, false)],
                None,
            );

            // the sixth spends an output holding the asset in its own block,
            // and bounced's collateral return through forfeit's collateral
            let held = tx_body(vec![output(&foreign, with_subject)]);
            let held_hash = held.compute_hash();
            let mut swept = tx_body(vec![output(&foreign, None)]);
            swept.inputs = vec![input(held_hash, 0)].into();
            let swept_hash = swept.compute_hash();
            let mut forfeit = tx_body(vec![output(&foreign, None)]);
            forfeit.collateral = NonEmptySet::from_vec(vec![input(bounced_hash, 1)]);
            forfeit.collateral_return = Some(output(&foreign, None));
            let forfeit_hash = forfeit.compute_hash();
            let (_, sixth) = make_conway_block_with_txs_at(
                slot(6),
                heights[5],
                None,
                vec![(held, true), (swept, true), (forfeit, false)],
                None,
            );

            archive_indexed(
                &*domain,
                &[&first, &second, &spending, &fourth, &fifth, &sixth],
            );

            let payment = match Address::from_bytes(&owned).unwrap() {
                Address::Shelley(shelley) => shelley.payment().to_vec(),
                _ => unreachable!(),
            };
            let hashes = [
                ("paid", paid_hash),
                ("refunded", refunded_hash),
                ("unowned", unowned_hash),
                ("same_block", same_block_hash),
                ("spend", spend_hash),
                ("fail", fail_hash),
                ("later", later_hash),
                ("drain", drain_hash),
                ("enterprise_only", enterprise_only_hash),
                ("bounced", bounced_hash),
                ("held", held_hash),
                ("swept", swept_hash),
                ("forfeit", forfeit_hash),
            ]
            .into_iter()
            .map(|(name, hash)| (name, hash.to_string()))
            .collect();

            Self {
                app,
                address: owned,
                payment,
                subject,
                heights,
                spending,
                unowned: unowned_hash,
                hashes,
            }
        }

        /// The address as the route takes it.
        pub fn address_bech32(&self) -> String {
            Address::from_bytes(&self.address).unwrap().to_string()
        }

        /// The payment credential as the route takes it.
        pub fn payment_bech32(&self) -> String {
            let hrp = bech32::Hrp::parse("addr_vkh").unwrap();
            bech32::encode::<bech32::Bech32>(hrp, &self.payment).unwrap()
        }

        /// The asset subject as the route takes it.
        pub fn subject_hex(&self) -> String {
            hex::encode(&self.subject)
        }

        /// The names of the chain's txs among `hashes`, in their order.
        pub fn names<'a>(&self, hashes: impl IntoIterator<Item = &'a String>) -> Vec<&'static str> {
            hashes
                .into_iter()
                .filter_map(|hash| {
                    self.hashes
                        .iter()
                        .find(|(_, known)| *known == hash)
                        .map(|(name, _)| *name)
                })
                .collect()
        }

        /// Ranges over the chain's blocks, cutting the first, third, fourth
        /// and last ones between their txs; every one ends at a height the
        /// chain holds, since a range open at the top ends at the state's tip,
        /// below these blocks.
        pub fn bounds(&self) -> [(Option<Bound>, Bound); 9] {
            let [first, _, third, fourth, _, last] = self.heights;
            [
                (None, (last, None)),
                (None, (third, Some(1))),
                (None, (third, Some(0))),
                (Some((third, Some(1))), (last, None)),
                (Some((third, Some(2))), (last, None)),
                (Some((first, None)), (third, Some(1))),
                (Some((third, Some(1))), (third, Some(1))),
                (Some((first, Some(1))), (fourth, Some(1))),
                (Some((first, Some(1))), (last, Some(1))),
            ]
        }

        /// The pagination of `order` over `from` and `to`, with the query
        /// string that asks for it a hundred rows at a time.
        pub fn pagination(order: Order, from: Option<Bound>, to: Bound) -> (Pagination, String) {
            let bound = |(number, index): Bound| PaginationNumberAndIndex { number, index };
            let param = |name: &str, (number, index): Bound| match index {
                None => format!("&{name}={number}"),
                Some(index) => format!("&{name}={number}:{index}"),
            };
            let order_param = match order {
                Order::Asc => "asc",
                Order::Desc => "desc",
            };
            let query = format!(
                "order={order_param}{}{}",
                from.map(|from| param("from", from)).unwrap_or_default(),
                param("to", to),
            );
            let pagination = Pagination {
                order,
                from: from.map(bound),
                to: Some(bound(to)),
                ..Default::default()
            };

            (pagination, query)
        }

        /// Every row `path` answers for `query`, page after page.
        pub async fn rows<T: DeserializeOwned>(&self, path: &str, query: &str) -> Vec<T> {
            let mut rows = vec![];
            for page in 1.. {
                let url = format!("{path}?count=100&page={page}&{query}");
                let (status, bytes) = self.app.get_bytes(&url).await;
                assert_eq!(
                    status,
                    StatusCode::OK,
                    "{url}: {}",
                    String::from_utf8_lossy(&bytes)
                );
                let page: Vec<T> = serde_json::from_slice(&bytes).unwrap();
                let last = page.len() < 100;
                rows.extend(page);
                if last {
                    return rows;
                }
            }
            unreachable!()
        }
    }
}

/// Blockfrost's `404` body, for a route that gives no message of its own.
pub fn not_found_body() -> serde_json::Value {
    serde_json::json!({
        "status_code": 404,
        "error": "Not Found",
        "message": "The requested component has not been found.",
    })
}

/// Blockfrost's `500` body, for a route that gives no message of its own.
pub fn internal_error_body() -> serde_json::Value {
    serde_json::json!({
        "status_code": 500,
        "error": "Internal Server Error",
        "message": "An unexpected response was received from the backend.",
    })
}
