//! The accounts that delegate their vote to each DRep, from one scan of every
//! account, cached for `/governance/dreps/{drep_id}/delegators`.

use std::{
    collections::BTreeMap,
    sync::LazyLock,
    time::{Duration, Instant},
};

use axum::{body::Bytes, http::StatusCode};
use dolos_cardano::{
    model::{AccountState, DRepKey},
    AccountKey,
};
use dolos_core::{
    cache::Cost, keys, BlockSlot, CacheEntry, CacheError, CacheNamespace, CacheStore, Domain,
    FillError, FixedKey as _, KeyCodec as _, StateStore as _, TxOrder,
};
use pallas::ledger::primitives::conway::DRep;

use crate::{
    log_and_500,
    pagination::{Order, Pagination},
    Facade,
};

/// The index, rebuilt at most every 30 s and only while requests come.
pub const CACHE: CacheNamespace =
    CacheNamespace::tip_scoped("drep-delegators", 1, Duration::from_secs(30));

/// The one entry: every DRep's delegators.
pub(crate) const KEY: &[u8] = b"all";

/// The oldest index a request is answered from. Past it, the request waits for
/// the rebuild.
const MAX_AGE: Duration = Duration::from_secs(120);

/// What the entry costs per byte: below the one `live-stake` entry and above
/// every other namespace's, so a full memory tier makes room from neither of
/// the two.
const COST_PER_BYTE: Cost = 1_000_000_000;

pub fn register_cache(cache: &impl CacheStore) -> Result<(), CacheError> {
    cache.register(CACHE)
}

/// Milliseconds on a monotonic clock of this process, which the entry, kept in
/// memory only, never outlives.
fn clock() -> i64 {
    static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

    ORIGIN.elapsed().as_millis() as i64
}

/// When the index was built, then how many DReps it holds.
const HEADER_LEN: usize = 8 + 8;

/// A DRep's stored key, zero-padded for the two special DReps.
const DREP_LEN: usize = 29;

/// A DRep and the end of its rows, which start where the previous DRep's end.
const DREP_RECORD_LEN: usize = DREP_LEN + 8;

/// Whether the delegation has a position, its slot and its tx order.
const POSITION_LEN: usize = 1 + 8 + 4;

/// One delegation: its position, then the account's stored key. Rows sort by
/// their bytes as `(vote_delegated_at, account key)` does.
const ROW_LEN: usize = POSITION_LEN + AccountKey::LEN;

type DRepBytes = [u8; DREP_LEN];
type Row = [u8; ROW_LEN];

fn drep_bytes(drep: &DRep) -> DRepBytes {
    let key = keys::encode(&DRepKey::from(drep));
    let mut out = [0; DREP_LEN];
    out[..key.len()].copy_from_slice(&key);
    out
}

fn position(at: Option<(BlockSlot, TxOrder)>) -> [u8; POSITION_LEN] {
    let mut out = [0; POSITION_LEN];

    if let Some((slot, order)) = at {
        // no block holds anywhere near `u32::MAX` txs
        let order = u32::try_from(order).unwrap_or(u32::MAX);

        out[0] = 1;
        out[1..9].copy_from_slice(&slot.to_be_bytes());
        out[9..].copy_from_slice(&order.to_be_bytes());
    }

    out
}

/// What a build collects.
#[derive(Default)]
struct Builder {
    dreps: BTreeMap<DRepBytes, Vec<Row>>,
}

impl Builder {
    fn add_account(&mut self, key: &AccountKey, account: &AccountState) {
        let Some(drep) = account.delegated_drep_live() else {
            return;
        };

        let mut row = [0; ROW_LEN];
        row[..POSITION_LEN].copy_from_slice(&position(account.vote_delegated_at));
        row[POSITION_LEN..].copy_from_slice(&keys::encode(key));

        self.dreps.entry(drep_bytes(drep)).or_default().push(row);
    }

    /// The header, one record per DRep in key order, then every DRep's rows in
    /// the same order, all of fixed width.
    fn encode(self, built_at: i64) -> Vec<u8> {
        let rows: usize = self.dreps.values().map(Vec::len).sum();
        let len = HEADER_LEN + DREP_RECORD_LEN * self.dreps.len() + ROW_LEN * rows;
        let mut out = Vec::with_capacity(len);

        out.extend_from_slice(&built_at.to_be_bytes());
        out.extend_from_slice(&(self.dreps.len() as u64).to_be_bytes());

        let mut end = 0u64;

        for (drep, rows) in &self.dreps {
            end += rows.len() as u64;
            out.extend_from_slice(drep);
            out.extend_from_slice(&end.to_be_bytes());
        }

        for (_, mut rows) in self.dreps {
            rows.sort_unstable();
            out.extend_from_slice(rows.as_flattened());
        }

        out
    }
}

fn read_u64(bytes: &[u8]) -> u64 {
    let mut word = [0; 8];
    word.copy_from_slice(&bytes[..8]);
    u64::from_be_bytes(word)
}

/// A cached index, read in place.
#[derive(Debug, Clone)]
pub struct DRepDelegators {
    bytes: Bytes,
    /// Where the rows start.
    rows_at: usize,
}

impl DRepDelegators {
    fn decode(bytes: Bytes) -> Result<Self, StatusCode> {
        Self::parse(bytes).ok_or_else(|| {
            tracing::error!("malformed drep-delegators entry");
            StatusCode::INTERNAL_SERVER_ERROR
        })
    }

    fn parse(bytes: Bytes) -> Option<Self> {
        let dreps = usize::try_from(read_u64(bytes.get(8..HEADER_LEN)?)).ok()?;
        let rows_at = dreps
            .checked_mul(DREP_RECORD_LEN)?
            .checked_add(HEADER_LEN)?;

        let (records, _) = bytes.get(HEADER_LEN..rows_at)?.as_chunks();
        let rows = records.last().map_or(0, rows_end);

        (bytes.len() - rows_at == rows.checked_mul(ROW_LEN)?).then_some(Self { bytes, rows_at })
    }

    fn age(&self) -> Duration {
        let built_at = read_u64(&self.bytes) as i64;
        Duration::from_millis(clock().saturating_sub(built_at).max(0) as u64)
    }

    /// The rows of `drep`, oldest delegation first.
    fn rows(&self, drep: &DRep) -> &[Row] {
        let (records, _) = self.bytes[HEADER_LEN..self.rows_at].as_chunks::<DREP_RECORD_LEN>();
        let (rows, _) = self.bytes[self.rows_at..].as_chunks();
        let drep = drep_bytes(drep);

        match records.binary_search_by(|record| record[..DREP_LEN].cmp(&drep)) {
            Ok(index) => {
                let start = index.checked_sub(1).map_or(0, |i| rows_end(&records[i]));
                &rows[start..rows_end(&records[index])]
            }
            Err(_) => &[],
        }
    }

    /// The page of `drep`'s delegators that `pagination` asks for, in the order
    /// of their delegations. With `since`, only those that delegated at or
    /// after it count.
    pub fn page(
        &self,
        drep: &DRep,
        since: Option<(BlockSlot, TxOrder)>,
        pagination: &Pagination,
    ) -> Result<Vec<AccountKey>, StatusCode> {
        let rows = self.rows(drep);

        let from = since.map_or(0, |since| {
            let since = position(Some(since));
            rows.partition_point(|row| row[..POSITION_LEN] < since[..])
        });

        let rows = rows[from..].iter();

        let page: Vec<&Row> = match pagination.order {
            Order::Asc => rows
                .skip(pagination.skip())
                .take(pagination.count)
                .collect(),
            Order::Desc => rows
                .rev()
                .skip(pagination.skip())
                .take(pagination.count)
                .collect(),
        };

        page.into_iter()
            .map(|row| AccountKey::decode_key(&row[POSITION_LEN..]))
            .collect::<Result<_, _>>()
            .map_err(log_and_500("malformed account key in the DRep delegators"))
    }
}

fn rows_end(record: &[u8; DREP_RECORD_LEN]) -> usize {
    read_u64(&record[DREP_LEN..]) as usize
}

/// The encoded index as one scan of every account finds it. Its age counts
/// from the scan's start, the state it shows.
fn fill<D: Domain>(domain: &Facade<D>) -> Result<CacheEntry, FillError> {
    let built_at = clock();
    let mut index = Builder::default();

    let accounts = domain
        .state()
        .iter_entities_typed::<AccountState>(None)
        .map_err(|error| error.to_string())?;

    for account in accounts {
        let (key, account) = account.map_err(|error| error.to_string())?;
        index.add_account(&key, &account);
    }

    Ok(costed(index.encode(built_at)))
}

fn costed(value: Vec<u8>) -> CacheEntry {
    let size = (KEY.len() + value.len()) as Cost;

    CacheEntry::new(value, size.saturating_mul(COST_PER_BYTE))
}

/// The index, at most [`MAX_AGE`] old or built for this request. Past 30 s one
/// rebuild replaces it in the background; past [`MAX_AGE`] the requests wait
/// for that rebuild, all of them for the same one.
pub async fn load<D>(domain: &Facade<D>) -> Result<DRepDelegators, StatusCode>
where
    D: Domain + Clone + Send + Sync + 'static,
{
    let failed = log_and_500("failed to fill the DRep delegators");
    let cache = domain.cache();

    let build = {
        let domain = domain.clone();
        move || fill(&domain)
    };

    let served = cache.get_or_fill(CACHE.name, KEY, build.clone()).await;
    let index = DRepDelegators::decode(served.map_err(&failed)?)?;

    if index.age() <= MAX_AGE {
        return Ok(index);
    }

    // the lookup above left a rebuild under way, or it has just ended: this
    // one joins it, and builds only if it failed meanwhile
    let limiter = domain.query_limiter().clone();
    let rebuild = domain.query_limiter().carry_heavy_scan(async move {
        limiter
            .run_blocking(build)
            .await
            .map_err(|error| FillError::from(error.to_string()))?
    });

    let rebuilt = cache
        .get_or_fill_now(CACHE.name, KEY, rebuild, Duration::MAX)
        .await;

    DRepDelegators::decode(rebuilt.map_err(&failed)?)
}

/// `bytes`, an encoded index, as if it had been built `age` ago.
#[cfg(test)]
pub(crate) fn aged(bytes: &[u8], age: Duration) -> CacheEntry {
    let mut value = bytes.to_vec();
    value[..8].copy_from_slice(&(clock() - age.as_millis() as i64).to_be_bytes());
    costed(value)
}

#[cfg(test)]
mod tests {
    use dolos_cardano::model::{DRepDelegation, EpochValue};
    use dolos_core::{cache::Validity, config::CacheConfig, QueryLimiter, TieredCache};
    use pallas::{crypto::hash::Hash, ledger::primitives::StakeCredential};

    use super::*;
    use crate::{live_stake, test_support::TestApp, token_registry};

    type Position = Option<(BlockSlot, TxOrder)>;

    fn drep(n: u8) -> DRep {
        DRep::Key(Hash::from([n; 28]))
    }

    fn add(builder: &mut Builder, credential: StakeCredential, to: DRepDelegation, at: Position) {
        let mut account = AccountState::new(3, credential.clone());
        account.drep = EpochValue::with_live(3, to);
        account.vote_delegated_at = at;
        builder.add_account(&AccountKey(credential), &account);
    }

    fn read(builder: Builder) -> DRepDelegators {
        DRepDelegators::decode(Bytes::from(builder.encode(clock()))).unwrap()
    }

    fn whole(index: &DRepDelegators, drep: &DRep, since: Position) -> Vec<AccountKey> {
        let all = Pagination {
            count: usize::MAX,
            ..Default::default()
        };
        index.page(drep, since, &all).unwrap()
    }

    /// Rows sort as `(vote_delegated_at, account key)`: no position first,
    /// then by slot, by tx order and by key, a key hash before a script.
    #[test]
    fn rows_are_in_delegation_order() {
        let key = |n: u8| StakeCredential::AddrKeyhash(Hash::from([n; 28]));
        let script = |n: u8| StakeCredential::ScriptHash(Hash::from([n; 28]));

        let ordered: Vec<(Position, StakeCredential)> = vec![
            (None, key(9)),
            (Some((0, 0)), key(8)),
            (Some((0, 1)), key(7)),
            (Some((1, 0)), key(1)),
            (Some((1, 0)), key(2)),
            (Some((1, 0)), script(0)),
            (Some((1, 255)), key(6)),
            (Some((1, 256)), key(5)),
            (Some((256, 0)), key(4)),
        ];

        let mut builder = Builder::default();
        for (at, credential) in ordered.iter().rev() {
            let to = DRepDelegation::Delegated(drep(1));
            add(&mut builder, credential.clone(), to, *at);
        }
        let index = read(builder);

        let keys = |rows: &[(Position, StakeCredential)]| -> Vec<AccountKey> {
            rows.iter().map(|(_, c)| AccountKey(c.clone())).collect()
        };

        assert_eq!(whole(&index, &drep(1), None), keys(&ordered));

        // a bound leaves out the rows before it, those with no position
        // included
        for (from, (at, _)) in ordered.iter().enumerate().skip(1) {
            let first = ordered.iter().position(|(other, _)| other == at).unwrap();
            assert!(first <= from);
            assert_eq!(whole(&index, &drep(1), *at), keys(&ordered[first..]));
        }

        assert!(whole(&index, &drep(1), Some((256, 1))).is_empty());
    }

    #[test]
    fn each_drep_reads_back_its_own_accounts() {
        let script = DRep::Script(Hash::from([3; 28]));
        let dreps = [drep(1), drep(3), script, DRep::Abstain, DRep::NoConfidence];

        let credential = |drep: usize, n: usize| {
            StakeCredential::AddrKeyhash(Hash::from([(drep * 10 + n) as u8; 28]))
        };

        let mut builder = Builder::default();
        for (i, drep) in dreps.iter().enumerate() {
            for n in 0..=i {
                let to = DRepDelegation::Delegated(drep.clone());
                add(&mut builder, credential(i, n), to, Some((n as u64, 0)));
            }
        }
        let undelegated = StakeCredential::AddrKeyhash(Hash::from([0xee; 28]));
        add(
            &mut builder,
            undelegated,
            DRepDelegation::NotDelegated,
            None,
        );

        let index = read(builder);

        for (i, drep) in dreps.iter().enumerate() {
            let expected: Vec<_> = (0..=i).map(|n| AccountKey(credential(i, n))).collect();
            assert_eq!(whole(&index, drep, None), expected, "{drep:?}");
        }

        for missing in [drep(0), drep(2), drep(0xff)] {
            assert!(whole(&index, &missing, None).is_empty());
        }
        assert!(whole(&read(Builder::default()), &drep(1), None).is_empty());
    }

    #[test]
    fn a_malformed_entry_is_refused() {
        let mut builder = Builder::default();
        let credential = StakeCredential::AddrKeyhash(Hash::from([1; 28]));
        let to = DRepDelegation::Delegated(drep(1));
        add(&mut builder, credential, to, None);
        let encoded = builder.encode(0);

        assert!(DRepDelegators::decode(Bytes::from(encoded.clone())).is_ok());

        for len in 0..encoded.len() {
            let cut = Bytes::copy_from_slice(&encoded[..len]);
            assert!(DRepDelegators::decode(cut).is_err(), "{len}");
        }

        let mut too_many = encoded.clone();
        too_many[8..16].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(DRepDelegators::decode(Bytes::from(too_many)).is_err());

        let longer = [encoded, vec![0]].concat();
        assert!(DRepDelegators::decode(Bytes::from(longer)).is_err());
    }

    /// An entry the cache still counts as fresh is served whatever its age, so
    /// the age bound holds only with a lifetime well below it.
    #[test]
    fn the_index_goes_stale_after_30_seconds() {
        let ttl = Duration::from_secs(30);

        assert_eq!(CACHE.validity, Validity::TipScoped { ttl });
        assert!(ttl < MAX_AGE);
    }

    #[test]
    fn a_built_index_costs_what_ranks_it() {
        let built = fill(&TestApp::new().facade()).unwrap();

        assert!(!built.value.is_empty());
        assert_eq!(built, costed(built.value.to_vec()));
    }

    /// A full memory tier makes room from the token registry's answers, not
    /// from the index or the live stake, and a new index never takes the room
    /// of the live stake.
    #[test]
    fn a_full_memory_tier_keeps_the_index_and_the_live_stake() {
        use token_registry::TOKEN_REGISTRY;

        let config = CacheConfig {
            memory_mb: 1,
            ..Default::default()
        };
        let cache = TieredCache::memory(&config, QueryLimiter::default());
        register_cache(&cache).unwrap();
        live_stake::register_cache(&cache).unwrap();
        token_registry::register(&cache).unwrap();

        let budget = config.memory_bytes() as usize;
        let live = live_stake::cache_key(500);

        let put_index = |len: usize| {
            cache
                .replace(CACHE.name, KEY, costed(vec![0; len]))
                .unwrap()
        };
        let has_index = || cache.peek(CACHE.name, KEY).is_some();
        let has_live_stake = || cache.peek(live_stake::CACHE.name, &live).is_some();

        // as on a small chain, where the index is the smaller of the two
        put_index(HEADER_LEN);
        cache
            .replace(
                live_stake::CACHE.name,
                &live,
                live_stake::costed(vec![0; budget / 4]),
            )
            .unwrap();

        let unit = |i: usize| format!("{i:056x}");
        let answers = 2 * budget / (unit(0).len() + 4);
        let fill_tier = || {
            for i in 0..answers {
                let answer = token_registry::costed(&unit(i), b"null".to_vec());
                cache
                    .replace(TOKEN_REGISTRY.name, unit(i).as_bytes(), answer)
                    .unwrap();
            }
        };

        fill_tier();
        assert!(has_index() && has_live_stake());

        // a larger index takes its room from the answers
        put_index(budget / 2);
        assert!(has_index() && has_live_stake());
        fill_tier();
        assert!(has_index() && has_live_stake());

        // one that fits only in place of the live stake is not kept
        put_index(budget - budget / 8);
        assert!(!has_index() && has_live_stake());
    }
}
