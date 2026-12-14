use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::ToPrimitive;
use pallas::{
    codec::{minicbor, tree::fold_tree},
    crypto::hash::{Hash, Hasher},
    ledger::{
        addresses::{Address, Network, StakeAddress, StakePayload},
        primitives::{
            alonzo,
            conway::{DRep, DatumOption, RedeemerTag, ScriptRef},
            ExUnitPrices, ExUnits, PlutusData, StakeCredential,
        },
        traverse::{MultiEraOutput, MultiEraValue, OriginalHash},
    },
};
use serde::{Deserialize, Serialize};
use std::ops::Deref;
use std::{
    collections::{BTreeMap, HashMap},
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::{Arc, LazyLock},
    time::Duration,
};

use blockfrost_openapi::models::{
    address_content::{AddressContent, Type as AddressType},
    address_content_extended::{AddressContentExtended, Type as AddressExtendedType},
    address_content_extended_amount_inner::AddressContentExtendedAmountInner,
    address_utxo_content_inner::AddressUtxoContentInner,
    asset_utxo_content_inner::AssetUtxoContentInner,
    dreps_inner_metadata_error::{Code, DrepsInnerMetadataError},
    script_redeemers_inner::Purpose as ScriptRedeemerPurpose,
    script_utxos_inner::ScriptUtxosInner,
    tx_content_output_amount_inner::TxContentOutputAmountInner,
    tx_content_pool_certs_inner_relays_inner::TxContentPoolCertsInnerRelaysInner,
    tx_content_utxo_outputs_inner::TxContentUtxoOutputsInner,
};

use dolos_cardano::pallas_extras;
use dolos_core::{async_query::BlockRefMeta, TxHash, TxoIdx, TxoRef, UtxoValue};

pub mod accounts;
pub mod address_stats;
pub mod assets;
pub mod blocks;
pub mod cost_models;
pub mod direct_json;
pub mod epochs;
pub mod genesis;
pub mod governance;
pub mod metadata;
pub mod network;
pub mod pools;
pub mod protocol_params;
pub mod txs;

macro_rules! try_into_or_500 {
    ($expr:expr) => {
        $expr.try_into().map_err(|err| {
            tracing::error!(error = ?err, expr = stringify!($expr), "numeric conversion failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
    };
}
pub(crate) use try_into_or_500;

/// The `i32` a Blockfrost model types a parameter as, or a 500 when the value
/// does not fit: the chain lets a proposal set fees, sizes and counts anywhere
/// in `u64`, and a wrapped number would read as a valid, negative parameter.
pub fn i32_or_500<T>(value: T) -> Result<i32, StatusCode>
where
    T: TryInto<i32> + Copy + std::fmt::Debug,
{
    value.try_into().map_err(|_| {
        tracing::error!(value = ?value, "parameter does not fit the i32 the model types it as");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

/// Text in the order db-sync's Postgres collation (`en_US.UTF-8`) sorts it,
/// which Blockfrost's address listings follow: case-insensitively, the
/// lowercase spelling first on a tie. Byte order would put every Byron
/// base58 address starting with an uppercase letter first.
pub fn collated(a: &str, b: &str) -> std::cmp::Ordering {
    a.to_lowercase()
        .cmp(&b.to_lowercase())
        .then_with(|| b.cmp(a))
}

#[cfg(test)]
mod collated_tests {
    use super::collated;

    #[test]
    fn collated_ignores_case_before_the_tie_break() {
        let mut addresses = vec![
            "DdzFFzCqrhsjZHKn8Y9Txr4B9PaEtYcYp8TGa4gQTfJfjvuNLqvB",
            "addr1q9m3e9ps3xmxv9tn0x3nmhjzxp2sqm5d8f3nz4g7snjsxtxd",
            "Ae2tdPwUPEZ6RAwsZ4RqHnB3LjhEbyAGVbJFLKpwuGYHRB2WY6mZ",
            "ae2tdPwUPEZ6RAwsZ4RqHnB3LjhEbyAGVbJFLKpwuGYHRB2WY6mZ",
            "37btjrVyb4KEB2STADSsj3MYSAdj52X5FrFWpw2r7Wmj2GDzXjFRsHWuZqrw7zSkwopv8Ci",
        ];
        addresses.sort_by(|a, b| collated(a, b));

        assert_eq!(
            addresses,
            [
                "37btjrVyb4KEB2STADSsj3MYSAdj52X5FrFWpw2r7Wmj2GDzXjFRsHWuZqrw7zSkwopv8Ci",
                "addr1q9m3e9ps3xmxv9tn0x3nmhjzxp2sqm5d8f3nz4g7snjsxtxd",
                "ae2tdPwUPEZ6RAwsZ4RqHnB3LjhEbyAGVbJFLKpwuGYHRB2WY6mZ",
                "Ae2tdPwUPEZ6RAwsZ4RqHnB3LjhEbyAGVbJFLKpwuGYHRB2WY6mZ",
                "DdzFFzCqrhsjZHKn8Y9Txr4B9PaEtYcYp8TGa4gQTfJfjvuNLqvB",
            ]
        );
    }
}

pub fn round_f64<const DECIMALS: u8>(val: f64) -> f64 {
    let multiplier = 10_f64.powi(DECIMALS as i32);
    (val * multiplier).round() / multiplier
}

pub fn parse_datetime_into_timestamp(s: &str) -> Result<i32, StatusCode> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|x| x.timestamp() as i32)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// A ratio as the plain quotient, at the precision `f64` gives it.
pub fn rational_to_f64_unrounded(val: &alonzo::RationalNumber) -> f64 {
    val.numerator as f64 / val.denominator as f64
}

/// A ratio rounded to `DECIMALS` places.
pub fn rational_to_f64<const DECIMALS: u8>(val: &alonzo::RationalNumber) -> f64 {
    round_f64::<DECIMALS>(rational_to_f64_unrounded(val))
}

/// How a protocol parameter model writes its ratios out.
///
/// Blockfrost rounds the parameters in force to the places it shows them
/// with, but serves the change a proposal asks for straight from db-sync's
/// `param_proposal` columns at full `double precision`: a proposal setting
/// tau to 1/6 comes back as 0.16666666666666666 where
/// `/epochs/{n}/parameters` says 0.167. The models that share their field
/// mapping through `protocol_params_model!` name the format as a type, so
/// the places stay written at the field and only whether they apply varies.
pub trait RatioFormat {
    /// `value` as served, `DECIMALS` being the places the field is shown
    /// with whenever it is rounded at all.
    fn to_f64<const DECIMALS: u8>(value: &alonzo::RationalNumber) -> f64;
}

/// Rounded to the places written at the field.
pub struct Rounded;

impl RatioFormat for Rounded {
    fn to_f64<const DECIMALS: u8>(value: &alonzo::RationalNumber) -> f64 {
        rational_to_f64::<DECIMALS>(value)
    }
}

/// The quotient as is, whatever places the field writes.
pub struct Unrounded;

impl RatioFormat for Unrounded {
    fn to_f64<const DECIMALS: u8>(value: &alonzo::RationalNumber) -> f64 {
        rational_to_f64_unrounded(value)
    }
}

pub const DREP_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("drep");
const POOL_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("pool");
const ASSET_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("asset");
const CALIDUS_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("calidus");
const GOV_ACTION_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("gov_action");
const CC_COLD_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("cc_cold");
const CC_HOT_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("cc_hot");

/// Whether a hex id from a request path has an uppercase digit. Blockfrost
/// matches hashes and hex ids as lowercase text, so such an id names nothing
/// and answers 404, even when its lowercase spelling names a record.
pub fn has_uppercase_hex(id: &str) -> bool {
    id.bytes().any(|c| c.is_ascii_uppercase())
}

#[inline]
pub fn bech32(hrp: bech32::Hrp, key: impl AsRef<[u8]>) -> Result<String, StatusCode> {
    bech32::encode::<bech32::Bech32>(hrp, key.as_ref())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

pub fn bech32_drep(drep: &DRep) -> Result<String, StatusCode> {
    let mut payload = [0; 29];

    let key_prefix: [u8; 1] = [0b00100010];
    let script_prefix: [u8; 1] = [0b00100011];

    match drep {
        DRep::Key(key) => {
            payload[..1].copy_from_slice(&key_prefix);
            payload[1..].copy_from_slice(key.as_slice());
        }
        DRep::Script(key) => {
            payload[..1].copy_from_slice(&script_prefix);
            payload[1..].copy_from_slice(key.as_slice());
        }
        DRep::Abstain => return Ok("drep_always_abstain".to_string()),
        DRep::NoConfidence => return Ok("drep_always_no_confidence".to_string()),
    };

    bech32(DREP_HRP, payload)
}

/// The role of a constitutional-committee credential.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitteeCredentialRole {
    Hot,
    Cold,
}

impl CommitteeCredentialRole {
    /// The high nibble of the CIP-129 header byte.
    const fn nibble(self) -> u8 {
        match self {
            Self::Hot => 0x0,
            Self::Cold => 0x1,
        }
    }

    const fn hrp(self) -> bech32::Hrp {
        match self {
            Self::Hot => CC_HOT_HRP,
            Self::Cold => CC_COLD_HRP,
        }
    }
}

/// The low nibble of the CIP-129 header byte for a key hash.
const CC_KEY_NIBBLE: u8 = 0x2;

/// The low nibble of the CIP-129 header byte for a script hash.
const CC_SCRIPT_NIBBLE: u8 = 0x3;

/// CIP-129 credential ID for the constitutional committee.
///
/// The header byte contains the role in the high nibble (cold `0x1`, hot
/// `0x0`). It contains the credential kind in the low nibble (key `0x2`, script
/// `0x3`). The 28-byte hash follows the header byte. The `cc_cold` or `cc_hot`
/// bech32 payload contains this header. The `..._hex` field that Blockfrost
/// returns is the bare hash.
fn bech32_committee(
    role: CommitteeCredentialRole,
    cred: &StakeCredential,
) -> Result<String, StatusCode> {
    let (hash, kind_nibble): (&[u8], u8) = match cred {
        StakeCredential::AddrKeyhash(key) => (key.as_ref(), CC_KEY_NIBBLE),
        StakeCredential::ScriptHash(key) => (key.as_ref(), CC_SCRIPT_NIBBLE),
    };

    let header = (role.nibble() << 4) | kind_nibble;

    bech32(role.hrp(), [&[header], hash].concat())
}

pub fn bech32_committee_cold(cred: &StakeCredential) -> Result<String, StatusCode> {
    bech32_committee(CommitteeCredentialRole::Cold, cred)
}

pub fn bech32_committee_hot(cred: &StakeCredential) -> Result<String, StatusCode> {
    bech32_committee(CommitteeCredentialRole::Hot, cred)
}

/// This function parses a CIP-129 constitutional-committee credential ID. It
/// is the inverse of `bech32_committee_hot` and `bech32_committee_cold`.
///
/// The Bech32 prefix and the header byte both give the role. If the two roles
/// are not the same, the ID is not valid. Bech32 permits an ID in upper case.
/// The function accepts the prefix in upper case or in lower case.
pub fn parse_committee_id(
    id: &str,
) -> Result<(CommitteeCredentialRole, StakeCredential), StatusCode> {
    let parsed = bech32::primitives::decode::CheckedHrpstring::new::<bech32::Bech32>(id)
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let role = if parsed.hrp() == CC_HOT_HRP {
        CommitteeCredentialRole::Hot
    } else if parsed.hrp() == CC_COLD_HRP {
        CommitteeCredentialRole::Cold
    } else {
        return Err(StatusCode::BAD_REQUEST);
    };

    let payload: Vec<u8> = parsed.byte_iter().collect();
    let (header, hash) = payload.split_first().ok_or(StatusCode::BAD_REQUEST)?;
    let hash: Hash<28> = <[u8; 28]>::try_from(hash)
        .map_err(|_| StatusCode::BAD_REQUEST)?
        .into();

    if header >> 4 != role.nibble() {
        return Err(StatusCode::BAD_REQUEST);
    }

    let credential = match header & 0x0f {
        CC_KEY_NIBBLE => StakeCredential::AddrKeyhash(hash),
        CC_SCRIPT_NIBBLE => StakeCredential::ScriptHash(hash),
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    Ok((role, credential))
}

#[cfg(test)]
mod committee_id_tests {
    use super::*;

    fn credentials() -> [StakeCredential; 2] {
        [
            StakeCredential::AddrKeyhash(Hash::from([21u8; 28])),
            StakeCredential::ScriptHash(Hash::from([22u8; 28])),
        ]
    }

    fn encode(hrp: &str, payload: &[u8]) -> String {
        bech32::encode::<bech32::Bech32>(bech32::Hrp::parse_unchecked(hrp), payload)
            .expect("The test payload cannot be encoded.")
    }

    #[test]
    fn parse_committee_id_inverts_the_encoders() {
        for cred in credentials() {
            let hot = bech32_committee_hot(&cred).unwrap();
            assert_eq!(
                parse_committee_id(&hot).unwrap(),
                (CommitteeCredentialRole::Hot, cred.clone())
            );

            let cold = bech32_committee_cold(&cred).unwrap();
            assert_eq!(
                parse_committee_id(&cold).unwrap(),
                (CommitteeCredentialRole::Cold, cred.clone())
            );
        }
    }

    #[test]
    fn parse_committee_id_ignores_the_case() {
        for cred in credentials() {
            let hot = bech32_committee_hot(&cred).unwrap();
            assert_eq!(
                parse_committee_id(&hot.to_ascii_uppercase()).unwrap(),
                (CommitteeCredentialRole::Hot, cred.clone())
            );

            let cold = bech32_committee_cold(&cred).unwrap();
            assert_eq!(
                parse_committee_id(&cold.to_ascii_uppercase()).unwrap(),
                (CommitteeCredentialRole::Cold, cred)
            );
        }
    }

    #[test]
    fn parse_committee_id_rejects_malformed_ids() {
        let hash = [21u8; 28];

        let rejected = [
            // The payload has no header byte.
            encode("cc_hot", &hash),
            // The payload has one byte too many.
            encode("cc_hot", &[&[0x02u8][..], &hash[..], &[0u8][..]].concat()),
            // The low nibble is not a key or a script.
            encode("cc_hot", &[&[0x00u8][..], &hash[..]].concat()),
            encode("cc_hot", &[&[0x01u8][..], &hash[..]].concat()),
            // The high nibble is not a role.
            encode("cc_hot", &[&[0x22u8][..], &hash[..]].concat()),
            // The prefix and the header give different roles.
            encode("cc_hot", &[&[0x12u8][..], &hash[..]].concat()),
            encode("cc_cold", &[&[0x02u8][..], &hash[..]].concat()),
            // The prefix is not a committee prefix.
            encode("drep", &[&[0x22u8][..], &hash[..]].concat()),
            // The text is not Bech32.
            "cc_hot1deadbeef".to_string(),
            hex::encode(hash),
        ];

        for id in rejected {
            assert_eq!(
                parse_committee_id(&id),
                Err(StatusCode::BAD_REQUEST),
                "The parser accepted {id}."
            );
        }
    }
}

pub fn bech32_pool(key: impl AsRef<[u8]>) -> Result<String, StatusCode> {
    bech32(POOL_HRP, key)
}

pub fn bech32_calidus(key: impl AsRef<[u8]>) -> Result<String, StatusCode> {
    bech32(CALIDUS_HRP, key)
}

/// CIP-129 governance action id: the proposing tx hash followed by the index
/// of the action inside that tx.
///
/// Blockfrost writes the index as the shortest big-endian byte string that
/// holds it, so index 0 still costs a byte and an index past 255 costs two.
/// No tx comes close to 256 proposals, but matching the rule is free.
pub fn bech32_gov_action(tx: &Hash<32>, idx: u32) -> Result<String, StatusCode> {
    let bytes = idx.to_be_bytes();
    let first = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);

    bech32(GOV_ACTION_HRP, [tx.as_slice(), &bytes[first..]].concat())
}

/// Read a CIP-129 governance action id back into the proposing tx hash and
/// the action index, the inverse of [`bech32_gov_action`].
///
/// The index is whatever big-endian bytes trail the hash, at any length and
/// zero padding included: Blockfrost parses the whole suffix, so a padded
/// `00 01` and the bare 32-byte form are both aliases it serves. An index
/// past `u32` can never name a proposal; it saturates so the lookup misses
/// instead of failing the parse.
///
/// CIP-129 identifiers carry the Bech32 checksum, so this decodes with Bech32
/// and rejects the Bech32m checksum that `bech32::decode` would also accept.
pub fn parse_gov_action_id(id: &str) -> Result<(Hash<32>, u32), StatusCode> {
    let parsed = bech32::primitives::decode::CheckedHrpstring::new::<bech32::Bech32>(id)
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    if parsed.hrp() != GOV_ACTION_HRP {
        return Err(StatusCode::BAD_REQUEST);
    }

    let payload: Vec<u8> = parsed.byte_iter().collect();

    let Some((tx, idx)) = payload.split_at_checked(32) else {
        return Err(StatusCode::BAD_REQUEST);
    };

    let significant = idx.iter().position(|byte| *byte != 0).unwrap_or(idx.len());
    let idx = &idx[significant..];

    let idx = if idx.len() > size_of::<u32>() {
        u32::MAX
    } else {
        idx.iter().fold(0u32, |acc, byte| (acc << 8) | *byte as u32)
    };

    Ok((Hash::from(tx), idx))
}

pub fn asset_fingerprint(subject: &[u8]) -> Result<String, StatusCode> {
    let mut hasher = pallas::crypto::hash::Hasher::<160>::new();
    hasher.input(subject);
    let hash = hasher.finalize();
    bech32(ASSET_HRP, hash.as_ref())
}

pub fn stake_cred_to_address(cred: &StakeCredential, network: Network) -> StakeAddress {
    match cred {
        StakeCredential::AddrKeyhash(key) => StakeAddress::new(network, StakePayload::Stake(*key)),
        StakeCredential::ScriptHash(key) => StakeAddress::new(network, StakePayload::Script(*key)),
    }
}

pub fn vkey_to_stake_address(vkey: Hash<28>, network: Network) -> StakeAddress {
    StakeAddress::new(network, StakePayload::Stake(vkey))
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PoolOffchainMetadata {
    pub name: String,
    pub description: String,
    pub ticker: String,
    pub homepage: String,
}

pub(crate) fn pool_http_response_error(url: &str, status: StatusCode) -> DrepsInnerMetadataError {
    let reason = status.canonical_reason().unwrap_or("Unknown");

    DrepsInnerMetadataError::new(
        Code::HttpResponseError,
        format!(
            "Error Offchain Pool: HTTP Response error from {url} resulted in HTTP status code : {} \"{reason}\"",
            status.as_u16(),
        ),
    )
}

pub(crate) fn pool_connection_error(url: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::ConnectionError,
        format!("Error Offchain Pool: Connection failure error when fetching metadata from {url}."),
    )
}

fn pool_size_error(url: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::SizeExceeded,
        format!(
            "Error Offchain Pool: Size error, fetching metadata from {url} exceeded {MAX_POOL_METADATA_BYTES} bytes."
        ),
    )
}

pub(crate) fn pool_fetch_error(
    url: &str,
    error: OffchainFetchError,
) -> Option<DrepsInnerMetadataError> {
    match error {
        OffchainFetchError::Client => None,
        OffchainFetchError::Connection | OffchainFetchError::Body => {
            Some(pool_connection_error(url))
        }
        OffchainFetchError::HttpResponse(status) => Some(pool_http_response_error(url, status)),
        OffchainFetchError::SizeExceeded => Some(pool_size_error(url)),
    }
}

pub(crate) async fn pool_offchain_body(url: &str) -> Result<Vec<u8>, OffchainFetchError> {
    let client = offchain_http_client().map_err(|_| OffchainFetchError::Client)?;

    fetch_offchain_body(client, url, POOL_FETCH_TIMEOUT, MAX_POOL_METADATA_BYTES).await
}

#[derive(Debug)]
pub(crate) enum OffchainFetchError {
    Client,
    Connection,
    HttpResponse(StatusCode),
    Body,
    SizeExceeded,
}

impl OffchainFetchError {
    fn into_metadata_error(self, url: &str) -> DrepsInnerMetadataError {
        match self {
            Self::Client => offchain_unknown_error(url),
            Self::Connection | Self::Body => offchain_connection_error(url),
            Self::HttpResponse(status) => offchain_http_response_error(url, status),
            Self::SizeExceeded => offchain_size_error(url),
        }
    }
}

/// This structure contains governance metadata from an anchor.
pub struct AnchorMetadata {
    /// This field contains the JSON body for `json_metadata`.
    pub json: serde_json::Value,

    /// This field contains the raw body in the PostgreSQL `bytea` format.
    /// The value starts with `\x` and then contains lowercase hexadecimal
    /// bytes.
    pub bytes: String,
}

pub(crate) const MAX_POOL_METADATA_BYTES: usize = 512;
const MAX_ANCHOR_METADATA_BYTES: usize = 3_000_000;
const MAX_OFFCHAIN_REDIRECTS: usize = 3;

/// The total timeout for one pool metadata request.
pub(crate) const POOL_FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// This is the total timeout for one governance-anchor request. It is more than
/// a plain HTTP metadata request needs. An `ipfs://` anchor resolves through a
/// public gateway. A cold content lookup on that gateway can take several
/// seconds.
const ANCHOR_FETCH_TIMEOUT: Duration = Duration::from_secs(15);

struct PublicDnsResolver;

impl reqwest::dns::Resolve for PublicDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();

        Box::pin(async move {
            let addresses = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?
                .filter(|address| is_public_ip(address.ip()))
                .collect::<Vec<_>>();

            if addresses.is_empty() {
                return Err(Box::new(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "the host has no public IP address",
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }

            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();

    !(a == 0
        || a == 10
        || (a == 100 && (64..=127).contains(&b))
        || a == 127
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 192 && b == 168)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(ip) = ip.to_ipv4() {
        return is_public_ipv4(ip);
    }

    let [a, b, ..] = ip.segments();

    (a & 0xe000) == 0x2000
        && !(a == 0x2001 && b < 0x0200)
        && !(a == 0x2001 && b == 0x0db8)
        && a != 0x2002
        && !(a == 0x3fff && (b & 0xf000) == 0)
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => is_public_ipv6(ip),
    }
}

fn is_public_http_url(url: &reqwest::Url) -> bool {
    if url.scheme() != "http" && url.scheme() != "https" {
        return false;
    }

    let Some(host) = url.host_str() else {
        return false;
    };

    let host = host.trim_end_matches('.');

    if host.eq_ignore_ascii_case("localhost") || host.ends_with(".localhost") {
        return false;
    }

    // `host_str` keeps the brackets around an IPv6 literal, so the client never
    // resolves it through the DNS filter. Strip them to classify the literal.
    let literal = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);

    literal.parse::<IpAddr>().map(is_public_ip).unwrap_or(true)
}

fn offchain_http_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(Arc::new(PublicDnsResolver))
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() > MAX_OFFCHAIN_REDIRECTS {
                attempt.error("The number of redirects is more than the limit.")
            } else if is_public_http_url(attempt.url()) {
                attempt.follow()
            } else {
                attempt.error("The redirect target is not public.")
            }
        }))
        .user_agent("Dolos MiniBF")
}

/// This function returns the HTTP client for metadata outside the blockchain.
///
/// This function creates the client one time and stores the result. All
/// metadata requests use this client and its connection pool. If the builder
/// returns an error, this function stores and returns the same error.
fn offchain_http_client() -> Result<&'static reqwest::Client, &'static reqwest::Error> {
    static CLIENT: LazyLock<Result<reqwest::Client, reqwest::Error>> =
        LazyLock::new(|| offchain_http_client_builder().build());

    CLIENT.as_ref()
}

async fn fetch_offchain_body(
    client: &reqwest::Client,
    url: &str,
    timeout: Duration,
    max_bytes: usize,
) -> Result<Vec<u8>, OffchainFetchError> {
    fetch_offchain_response(client, url, timeout, max_bytes)
        .await
        .map(|response| response.body)
}

/// A successful off-chain answer: its body and its `Content-Type` header, if
/// the server sent one.
struct OffchainResponse {
    body: Vec<u8>,
    content_type: Option<String>,
}

async fn fetch_offchain_response(
    client: &reqwest::Client,
    url: &str,
    timeout: Duration,
    max_bytes: usize,
) -> Result<OffchainResponse, OffchainFetchError> {
    let url = match reqwest::Url::parse(url) {
        Ok(url) if is_public_http_url(&url) => url,
        _ => return Err(OffchainFetchError::Connection),
    };

    let response = client
        .get(url)
        .timeout(timeout)
        .send()
        .await
        .map_err(|_| OffchainFetchError::Connection)?;

    if response.status() != StatusCode::OK {
        return Err(OffchainFetchError::HttpResponse(response.status()));
    }

    // a header value is bytes; decoding them as Latin-1 keeps every one
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .map(|value| {
            value
                .as_bytes()
                .iter()
                .map(|&byte| char::from(byte))
                .collect()
        });
    let body = read_offchain_body(response, max_bytes).await?;

    Ok(OffchainResponse { body, content_type })
}

/// The content types Blockfrost accepts for a governance anchor, matched
/// anywhere in the header value, case-sensitively.
const ANCHOR_CONTENT_TYPES: &[&str] = &[
    "application/json",
    "application/ld+json",
    "text/plain",
    "binary/octet-stream",
    "application/octet-stream",
    "application/binary",
];

/// Whether Blockfrost reads an anchor answer with this content type as JSON.
/// A `text/html` answer passes only when its body starts with `{`, as some
/// servers label JSON that way; an answer without the header passes too.
fn anchor_content_type_accepted(content_type: &str, body: &[u8]) -> bool {
    if content_type.contains("text/html") {
        return body.trim_ascii_start().first() == Some(&b'{');
    }

    ANCHOR_CONTENT_TYPES
        .iter()
        .any(|accepted| content_type.contains(accepted))
}

/// The prefix Blockfrost gives every governance-anchor fetch error except a
/// hash mismatch.
const ANCHOR_ERROR_PREFIX: &str = "Error Offchain Voting Anchor: ";

pub(crate) fn offchain_hash_mismatch_error(
    url: &str,
    expected_hash: &[u8],
    actual_hash: &[u8],
) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::HashMismatch,
        format!(
            "Hash mismatch when fetching metadata from {url}. Expected \"{}\" but got \"{}\".",
            hex::encode(expected_hash),
            hex::encode(actual_hash),
        ),
    )
}

fn offchain_http_response_error(url: &str, status: StatusCode) -> DrepsInnerMetadataError {
    let reason = status.canonical_reason().unwrap_or("Unknown");

    DrepsInnerMetadataError::new(
        Code::HttpResponseError,
        format!(
            "{ANCHOR_ERROR_PREFIX}HTTP Response error from {url} resulted in HTTP status code : {} \"{reason}\"",
            status.as_u16(),
        ),
    )
}

fn offchain_content_type_error(url: &str, content_type: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::HttpResponseError,
        format!(
            "{ANCHOR_ERROR_PREFIX}HTTP Response error from {url}: expected JSON, but got : {content_type:?}"
        ),
    )
}

pub(crate) fn offchain_connection_error(url: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::ConnectionError,
        format!("{ANCHOR_ERROR_PREFIX}Connection failure error when fetching metadata from {url}."),
    )
}

fn offchain_decode_error(url: &str, error: &serde_json::Error) -> DrepsInnerMetadataError {
    // Blockfrost prints the URL as an optional value, hence the `Just`
    DrepsInnerMetadataError::new(
        Code::DecodeError,
        format!(
            "{ANCHOR_ERROR_PREFIX}JSON decode error from when fetching metadata from Just {url} resulted in : {:?}",
            error.to_string(),
        ),
    )
}

fn offchain_size_error(url: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::SizeExceeded,
        format!(
            "{ANCHOR_ERROR_PREFIX}Size error, fetching metadata from {url} exceeded {MAX_ANCHOR_METADATA_BYTES} bytes."
        ),
    )
}

fn offchain_unknown_error(url: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::UnknownError,
        format!("{ANCHOR_ERROR_PREFIX}The API cannot create an HTTP client for {url}."),
    )
}

fn offchain_no_gateway_error(url: &str) -> DrepsInnerMetadataError {
    DrepsInnerMetadataError::new(
        Code::UnknownError,
        format!("{ANCHOR_ERROR_PREFIX}No IPFS gateway is configured to fetch {url}."),
    )
}

async fn read_offchain_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, OffchainFetchError> {
    if response
        .content_length()
        .is_some_and(|size| size > max_bytes as u64)
    {
        return Err(OffchainFetchError::SizeExceeded);
    }

    let capacity = response
        .content_length()
        .unwrap_or_default()
        .min(max_bytes as u64) as usize;
    let mut body = Vec::with_capacity(capacity);

    loop {
        let chunk = response
            .chunk()
            .await
            .map_err(|_| OffchainFetchError::Body)?;

        let Some(chunk) = chunk else {
            break;
        };

        if chunk.len() > max_bytes - body.len() {
            return Err(OffchainFetchError::SizeExceeded);
        }

        body.extend_from_slice(&chunk);
    }

    Ok(body)
}

/// This function resolves a governance-anchor URL to an ordered list of HTTP(S)
/// URLs.
///
/// An `ipfs://<cid>[/<path>]` URL expands to one
/// `<gateway>/ipfs/<cid>[/<path>]` candidate for each gateway, in gateway
/// order. The function also accepts a redundant `ipfs/` after the scheme.
///
/// An IPFS gateway URL (see [`ipfs_gateway_path`]) gives the URL as written,
/// then the same candidates for each gateway, except one equal to the URL as
/// written. The query string is not carried to the gateways.
///
/// The CID keeps its original case. The CID stays in the path, so it does not
/// pass through URL host normalization. That normalization lowercases a base58
/// CIDv0.
///
/// Every other URL gives a single candidate, unchanged. An `ipfs://` URL with
/// no gateways gives no candidates.
fn resolve_anchor_urls(url: &str, ipfs_gateways: &[String]) -> Vec<String> {
    let through_gateways = |path: &str| -> Vec<String> {
        ipfs_gateways
            .iter()
            .map(|gateway| format!("{}/ipfs/{path}", gateway.trim_end_matches('/')))
            .collect()
    };

    if let Some(rest) = url.strip_prefix("ipfs://") {
        let rest = rest.strip_prefix("ipfs/").unwrap_or(rest);
        return through_gateways(rest);
    }

    let Some(path) = ipfs_gateway_path(url) else {
        return vec![url.to_string()];
    };

    let written = url.split(['?', '#']).next().unwrap_or(url);

    std::iter::once(url.to_string())
        .chain(
            through_gateways(&path)
                .into_iter()
                .filter(|candidate| candidate != written),
        )
        .collect()
}

/// The `<cid>[/<path>]` an HTTP(S) IPFS gateway URL names, if `url` is one: a
/// path gateway URL, whose path starts with `/ipfs/<cid>`, or a subdomain
/// gateway URL, whose host starts with `<cid>.ipfs.`.
fn ipfs_gateway_path(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;

    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }

    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));

    if let Some(cid_path) = path.strip_prefix("ipfs/") {
        let cid = cid_path.split('/').next().unwrap_or_default();
        return (!cid.is_empty()).then(|| cid_path.to_string());
    }

    let host = authority.rsplit('@').next().unwrap_or(authority);
    let (cid, domain) = host.split_once('.')?;
    let on_ipfs = domain
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ipfs."));

    if cid.is_empty() || !on_ipfs {
        return None;
    }

    Some(match path {
        "" => cid.to_string(),
        path => format!("{cid}/{path}"),
    })
}

/// The longest [`anchor_offchain_body`] can take for `url`: one request
/// timeout for each candidate URL it tries in turn.
pub(crate) fn anchor_fetch_budget(url: &str, ipfs_gateways: &[String]) -> Duration {
    let candidates = resolve_anchor_urls(url, ipfs_gateways).len().max(1);

    ANCHOR_FETCH_TIMEOUT.saturating_mul(u32::try_from(candidates).unwrap_or(u32::MAX))
}

/// This function fetches the raw body of a governance anchor and makes sure
/// that its hash matches `expected_hash`.
///
/// The function resolves an `ipfs://` URL through `ipfs_gateways`, and tries
/// an IPFS gateway URL as written and then through `ipfs_gateways`. It sends a
/// request to each candidate in order. It stops at the first candidate that
/// serves content with a hash equal to `expected_hash`. The function fetches
/// every other URL directly.
///
/// If every candidate fails, the function returns a typed error from the URL as
/// written, or for an `ipfs://` URL from the last gateway. Every error keeps
/// the original on-chain URL.
pub async fn anchor_offchain_body(
    url: &str,
    expected_hash: &[u8],
    ipfs_gateways: &[String],
) -> Result<Vec<u8>, DrepsInnerMetadataError> {
    let candidates = resolve_anchor_urls(url, ipfs_gateways);

    // The candidate list is empty only for an `ipfs://` URL with no gateway. A
    // direct HTTP(S) URL always gives one candidate.
    if candidates.is_empty() {
        return Err(offchain_no_gateway_error(url));
    }

    let client = offchain_http_client().map_err(|error| {
        tracing::error!(%error, "cannot create the HTTP client for governance metadata");
        offchain_unknown_error(url)
    })?;

    fetch_anchor_candidates(client, &candidates, url, expected_hash).await
}

/// This function tries each resolved candidate of `url` in turn for
/// [`anchor_offchain_body`]. It reports the last candidate's error for an
/// `ipfs://` URL, and the first's, the URL as written, for any other.
async fn fetch_anchor_candidates(
    client: &reqwest::Client,
    candidates: &[String],
    url: &str,
    expected_hash: &[u8],
) -> Result<Vec<u8>, DrepsInnerMetadataError> {
    let report_last = url.starts_with("ipfs://");
    let mut reported = None;

    for candidate in candidates {
        match fetch_anchor_candidate(client, candidate, url, expected_hash).await {
            Ok(body) => return Ok(body),
            Err(error) if report_last || reported.is_none() => reported = Some(error),
            Err(_) => {}
        }
    }

    Err(reported.unwrap_or_else(|| offchain_connection_error(url)))
}

/// This function decodes a verified anchor body into the JSON value and the
/// raw bytes in the PostgreSQL `bytea` format.
///
/// A body that is not JSON gives a decode error that names `url`.
pub fn anchor_metadata_from_body(
    url: &str,
    body: &[u8],
) -> Result<AnchorMetadata, DrepsInnerMetadataError> {
    serde_json::from_slice(body)
        .map(|json| AnchorMetadata {
            json,
            bytes: format!("\\x{}", hex::encode(body)),
        })
        .map_err(|error| offchain_decode_error(url, &error))
}

/// This function fetches one resolved candidate URL for
/// [`anchor_offchain_body`]. The function refuses a content type Blockfrost
/// does not read as JSON, then makes sure that the body hash matches
/// `expected_hash`.
///
/// `request_url` is the URL that the function fetches. For an IPFS anchor,
/// `request_url` may be a gateway URL. `original_url` is the on-chain URL.
/// Every error keeps `original_url`, so the caller reports what the chain
/// recorded.
async fn fetch_anchor_candidate(
    client: &reqwest::Client,
    request_url: &str,
    original_url: &str,
    expected_hash: &[u8],
) -> Result<Vec<u8>, DrepsInnerMetadataError> {
    let OffchainResponse { body, content_type } = fetch_offchain_response(
        client,
        request_url,
        ANCHOR_FETCH_TIMEOUT,
        MAX_ANCHOR_METADATA_BYTES,
    )
    .await
    .map_err(|error| error.into_metadata_error(original_url))?;

    if let Some(content_type) = content_type {
        if !anchor_content_type_accepted(&content_type, &body) {
            return Err(offchain_content_type_error(original_url, &content_type));
        }
    }

    let actual_hash = Hasher::<256>::hash(body.as_ref());

    if actual_hash.as_ref() != expected_hash {
        return Err(offchain_hash_mismatch_error(
            original_url,
            expected_hash,
            actual_hash.as_ref(),
        ));
    }

    Ok(body)
}

#[cfg(test)]
mod offchain_tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::{SocketAddr, TcpListener},
        thread::{self, JoinHandle},
    };

    struct FixedDnsResolver(SocketAddr);

    impl reqwest::dns::Resolve for FixedDnsResolver {
        fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            let address = self.0;
            let addresses = Box::new(std::iter::once(address)) as reqwest::dns::Addrs;

            Box::pin(async move { Ok(addresses) })
        }
    }

    fn serve_body(body: Vec<u8>, content_length: Option<usize>) -> (String, JoinHandle<()>) {
        let headers = content_length
            .map(|size| format!("Content-Length: {size}\r\n"))
            .unwrap_or_default();

        serve_response(body, "200 OK", &headers)
    }

    fn serve_response(body: Vec<u8>, status: &str, headers: &str) -> (String, JoinHandle<()>) {
        let headers = format!("HTTP/1.1 {status}\r\n{headers}Connection: close\r\n\r\n");
        let listener = TcpListener::bind("127.0.0.1:0").expect("Cannot bind the test server.");
        let address = listener
            .local_addr()
            .expect("Cannot read the test server address.");

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("Cannot accept the test request.");
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request);

            stream
                .write_all(headers.as_bytes())
                .expect("Cannot write the test response headers.");
            let _ = stream.write_all(&body);
        });

        (format!("http://{address}/metadata"), server)
    }

    fn local_candidate_client(url: &str) -> (reqwest::Client, String) {
        let port = reqwest::Url::parse(url)
            .expect("Cannot parse the test URL.")
            .port()
            .expect("The test URL has no port.");
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        let client = offchain_http_client_builder()
            .dns_resolver(Arc::new(FixedDnsResolver(address)))
            .build()
            .expect("Cannot create the test HTTP client.");

        (client, format!("http://anchor.test:{port}/metadata"))
    }

    #[tokio::test]
    async fn anchor_fetch_rejects_loopback_before_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("Cannot bind the test server.");
        listener
            .set_nonblocking(true)
            .expect("Cannot configure the test server.");
        let url = format!(
            "http://{}/metadata",
            listener
                .local_addr()
                .expect("Cannot read the test server address.")
        );

        let error = anchor_offchain_body(&url, &[0; 32], &[])
            .await
            .expect_err("The loopback URL was accepted.");
        assert_eq!(error.code, Code::ConnectionError);
        assert_eq!(
            error.message,
            format!(
                "Error Offchain Voting Anchor: Connection failure error when fetching metadata from {url}."
            ),
        );
        assert_eq!(
            listener
                .accept()
                .expect_err("The client made a connection.")
                .kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn offchain_fetch_rejects_oversized_content_length() {
        for max_bytes in [MAX_POOL_METADATA_BYTES, MAX_ANCHOR_METADATA_BYTES] {
            let (url, server) = serve_body(Vec::new(), Some(max_bytes + 1));
            let (client, request_url) = local_candidate_client(&url);

            let error =
                fetch_offchain_body(&client, &request_url, Duration::from_secs(5), max_bytes)
                    .await
                    .expect_err("The client accepted a response with more bytes than the limit.");

            server.join().expect("The test server did not stop.");
            assert!(matches!(error, OffchainFetchError::SizeExceeded));
        }
    }

    #[tokio::test]
    async fn offchain_fetch_rejects_oversized_stream() {
        for max_bytes in [MAX_POOL_METADATA_BYTES, MAX_ANCHOR_METADATA_BYTES] {
            let body = vec![b'x'; max_bytes + 1];
            let (url, server) = serve_body(body, None);
            let (client, request_url) = local_candidate_client(&url);

            let error =
                fetch_offchain_body(&client, &request_url, Duration::from_secs(5), max_bytes)
                    .await
                    .expect_err("The client accepted a response with more bytes than the limit.");

            server.join().expect("The test server did not stop.");
            assert!(matches!(error, OffchainFetchError::SizeExceeded));
        }
    }

    #[tokio::test]
    async fn offchain_fetch_accepts_size_limit() {
        for max_bytes in [MAX_POOL_METADATA_BYTES, MAX_ANCHOR_METADATA_BYTES] {
            for content_length in [Some(max_bytes), None] {
                let body = vec![b'x'; max_bytes];
                let (url, server) = serve_body(body, content_length);
                let (client, request_url) = local_candidate_client(&url);

                let body =
                    fetch_offchain_body(&client, &request_url, Duration::from_secs(5), max_bytes)
                        .await
                        .expect("The client did not accept the response at the size limit.");

                server.join().expect("The test server did not stop.");
                assert_eq!(body.len(), max_bytes);
            }
        }
    }

    #[tokio::test]
    async fn offchain_client_filters_private_dns_results() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!(
            "http://localhost:{}/metadata",
            listener.local_addr().unwrap().port()
        );

        let result = offchain_http_client()
            .unwrap()
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await;

        assert!(result.is_err());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn offchain_fetch_blocks_private_redirects_before_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let headers = format!(
            "Location: http://{}/metadata\r\n",
            listener.local_addr().unwrap()
        );
        let (url, server) = serve_response(Vec::new(), "302 Found", &headers);
        let (client, request_url) = local_candidate_client(&url);

        let error = fetch_offchain_body(
            &client,
            &request_url,
            Duration::from_secs(5),
            MAX_POOL_METADATA_BYTES,
        )
        .await
        .expect_err("The client accepted a redirect to a private address.");

        server.join().unwrap();
        assert!(matches!(error, OffchainFetchError::Connection));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn offchain_fetch_enforces_chunked_body_limit() {
        for max_bytes in [MAX_POOL_METADATA_BYTES, MAX_ANCHOR_METADATA_BYTES] {
            for extra in [0, 1] {
                let first = "x".repeat(max_bytes / 2);
                let second = "x".repeat(max_bytes - first.len() + extra);
                let body = format!(
                    "{:x}\r\n{first}\r\n{:x}\r\n{second}\r\n0\r\n\r\n",
                    first.len(),
                    second.len(),
                )
                .into_bytes();
                let (url, server) =
                    serve_response(body, "200 OK", "Transfer-Encoding: chunked\r\n");
                let (client, request_url) = local_candidate_client(&url);

                let result =
                    fetch_offchain_body(&client, &request_url, Duration::from_secs(5), max_bytes)
                        .await;

                server.join().unwrap();
                if extra == 0 {
                    assert_eq!(result.unwrap().len(), max_bytes);
                } else {
                    assert!(matches!(result, Err(OffchainFetchError::SizeExceeded)));
                }
            }
        }
    }

    #[tokio::test]
    async fn offchain_fetch_allows_three_redirects_and_rejects_four() {
        use axum::response::IntoResponse;
        use std::sync::atomic::{AtomicUsize, Ordering};

        for redirects in [3, 4] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/metadata", listener.local_addr().unwrap());
            let requests = Arc::new(AtomicUsize::new(0));
            let calls = requests.clone();
            let app = axum::Router::new().fallback(move || {
                let index = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if index < redirects {
                        (
                            StatusCode::FOUND,
                            [(
                                axum::http::header::LOCATION,
                                format!("/metadata/{}", index + 1),
                            )],
                        )
                            .into_response()
                    } else {
                        "metadata".into_response()
                    }
                }
            });
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let (client, request_url) = local_candidate_client(&url);

            let result = fetch_offchain_body(
                &client,
                &request_url,
                Duration::from_secs(5),
                MAX_POOL_METADATA_BYTES,
            )
            .await;

            server.abort();
            if redirects == 3 {
                assert_eq!(result.unwrap(), b"metadata");
            } else {
                assert!(matches!(result, Err(OffchainFetchError::Connection)));
            }
            assert_eq!(requests.load(Ordering::SeqCst), 4);
        }
    }

    #[tokio::test]
    async fn offchain_fetch_preserves_http_and_body_errors() {
        let (url, server) = serve_response(Vec::new(), "404 Not Found", "");
        let (client, request_url) = local_candidate_client(&url);
        let error = fetch_offchain_body(
            &client,
            &request_url,
            Duration::from_secs(5),
            MAX_POOL_METADATA_BYTES,
        )
        .await
        .unwrap_err();
        server.join().unwrap();
        assert!(matches!(
            error,
            OffchainFetchError::HttpResponse(StatusCode::NOT_FOUND)
        ));

        let (url, server) = serve_body(Vec::new(), Some(1));
        let (client, request_url) = local_candidate_client(&url);
        let error = fetch_offchain_body(
            &client,
            &request_url,
            Duration::from_secs(5),
            MAX_POOL_METADATA_BYTES,
        )
        .await
        .unwrap_err();
        server.join().unwrap();
        assert!(matches!(error, OffchainFetchError::Body));
    }

    #[tokio::test]
    async fn anchor_candidate_keeps_governance_size_limit() {
        assert_eq!(MAX_POOL_METADATA_BYTES, 512);
        assert_eq!(MAX_ANCHOR_METADATA_BYTES, 3_000_000);
        let original_url = "ipfs://bafy-size-limit";

        for size in [
            MAX_POOL_METADATA_BYTES + 1,
            MAX_ANCHOR_METADATA_BYTES,
            MAX_ANCHOR_METADATA_BYTES + 1,
        ] {
            let mut expected = b"{}".to_vec();
            expected.resize(size, b' ');
            let hash = Hasher::<256>::hash(&expected);
            let response_body = if size <= MAX_ANCHOR_METADATA_BYTES {
                expected.clone()
            } else {
                Vec::new()
            };
            let (url, server) = serve_body(response_body, Some(size));
            let (client, request_url) = local_candidate_client(&url);

            let result =
                fetch_anchor_candidate(&client, &request_url, original_url, hash.as_ref()).await;

            server.join().unwrap();
            if size <= MAX_ANCHOR_METADATA_BYTES {
                assert_eq!(result.unwrap(), expected);
            } else {
                assert_eq!(
                    result.err().unwrap(),
                    DrepsInnerMetadataError::new(
                        Code::SizeExceeded,
                        format!(
                            "Error Offchain Voting Anchor: Size error, fetching metadata from {original_url} exceeded 3000000 bytes."
                        ),
                    ),
                );
            }
        }
    }

    #[tokio::test]
    async fn anchor_candidate_rejects_hash_mismatch() {
        let body = br#"{"name":"Dolos"}"#.to_vec();
        let (url, server) = serve_body(body, None);
        let (client, request_url) = local_candidate_client(&url);
        let original_url = "ipfs://bafy-mismatched";

        let error = fetch_anchor_candidate(&client, &request_url, original_url, &[0; 32])
            .await
            .expect_err("The hash mismatch was accepted.");

        server.join().expect("The test server did not stop.");
        assert_eq!(error.code, Code::HashMismatch);
        assert!(error.message.contains(original_url));
    }

    #[tokio::test]
    async fn anchor_candidate_refuses_html_before_hashing() {
        let body = b"<!doctype html><html></html>".to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());
        let original_url = "https://anchor.example/drep";

        // a matching hash does not let an HTML answer through
        for hash in [expected_hash.as_ref(), &[0; 32]] {
            let (url, server) = serve_response(
                body.clone(),
                "200 OK",
                "Content-Type: text/html; charset=utf-8\r\n",
            );
            let (client, request_url) = local_candidate_client(&url);

            let error = fetch_anchor_candidate(&client, &request_url, original_url, hash)
                .await
                .expect_err("The HTML answer was accepted.");

            server.join().unwrap();
            assert_eq!(
                error,
                DrepsInnerMetadataError::new(
                    Code::HttpResponseError,
                    "Error Offchain Voting Anchor: HTTP Response error from https://anchor.example/drep: expected JSON, but got : \"text/html; charset=utf-8\"".to_string(),
                ),
            );
        }
    }

    #[tokio::test]
    async fn anchor_candidate_refuses_other_content_types() {
        let (url, server) = serve_response(b"{}".to_vec(), "200 OK", "Content-Type: image/png\r\n");
        let (client, request_url) = local_candidate_client(&url);

        let error =
            fetch_anchor_candidate(&client, &request_url, "https://anchor.example/a", &[0; 32])
                .await
                .expect_err("The image answer was accepted.");

        server.join().unwrap();
        assert_eq!(error.code, Code::HttpResponseError);
        assert!(error
            .message
            .ends_with(": expected JSON, but got : \"image/png\""));
    }

    #[tokio::test]
    async fn anchor_candidate_refuses_html_with_braces() {
        // a `{` inside the page is not a body that starts with one
        let body = b"<html><style>p{color:red}</style></html>".to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());
        let (url, server) = serve_response(body, "200 OK", "Content-Type: text/html\r\n");
        let (client, request_url) = local_candidate_client(&url);

        let error = fetch_anchor_candidate(
            &client,
            &request_url,
            "https://anchor.example/a",
            expected_hash.as_ref(),
        )
        .await
        .expect_err("The HTML answer was accepted.");

        server.join().unwrap();
        assert_eq!(error.code, Code::HttpResponseError);
        assert!(error
            .message
            .ends_with(": expected JSON, but got : \"text/html\""));
    }

    #[tokio::test]
    async fn anchor_candidate_matches_content_types_as_blockfrost() {
        let body = br#"{"name":"Dolos"}"#.to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());

        // matching is case-sensitive, and a header byte above 0x7f is kept
        // as its Latin-1 character rather than dropping the header
        for (content_type, shown) in [
            ("Application/JSON", "Application/JSON"),
            ("text/json", "text/json"),
            ("image/png; name=\u{e9}", "image/png; name=\u{c3}\u{a9}"),
        ] {
            let headers = format!("Content-Type: {content_type}\r\n");
            let (url, server) = serve_response(body.clone(), "200 OK", &headers);
            let (client, request_url) = local_candidate_client(&url);

            let error = fetch_anchor_candidate(
                &client,
                &request_url,
                "https://anchor.example/a",
                expected_hash.as_ref(),
            )
            .await
            .expect_err(content_type);

            server.join().unwrap();
            assert_eq!(error.code, Code::HttpResponseError, "{content_type}");
            assert!(
                error
                    .message
                    .ends_with(&format!(": expected JSON, but got : {shown:?}")),
                "{}",
                error.message,
            );
        }
    }

    #[tokio::test]
    async fn anchor_without_gateway_reports_no_gateway() {
        let url = "ipfs://bafy-no-gateway";

        let error = anchor_offchain_body(url, &[0; 32], &[])
            .await
            .expect_err("The anchor without a gateway was fetched.");

        assert_eq!(
            error,
            DrepsInnerMetadataError::new(
                Code::UnknownError,
                "Error Offchain Voting Anchor: No IPFS gateway is configured to fetch ipfs://bafy-no-gateway.".to_string(),
            ),
        );
    }

    #[tokio::test]
    async fn anchor_candidate_accepts_json_content_types() {
        let body = b"  {\"name\":\"Dolos\"}".to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());

        for content_type in [
            "application/json",
            "application/ld+json; charset=utf-8",
            "text/plain",
            "binary/octet-stream",
            "application/octet-stream",
            "application/binary",
            // HTML that is a JSON object, as some servers label it
            "text/html",
        ] {
            let headers = format!("Content-Type: {content_type}\r\n");
            let (url, server) = serve_response(body.clone(), "200 OK", &headers);
            let (client, request_url) = local_candidate_client(&url);

            let fetched = fetch_anchor_candidate(
                &client,
                &request_url,
                "https://anchor.example/a",
                expected_hash.as_ref(),
            )
            .await;

            server.join().unwrap();
            assert_eq!(fetched.expect(content_type), body);
        }
    }

    #[tokio::test]
    async fn anchor_candidate_reports_json_hash_mismatch() {
        let body = br#"{"name":"Dolos"}"#.to_vec();
        let actual_hash = Hasher::<256>::hash(body.as_ref());
        let (url, server) = serve_response(body, "200 OK", "Content-Type: application/json\r\n");
        let (client, request_url) = local_candidate_client(&url);
        let original_url = "https://anchor.example/drep";

        let error = fetch_anchor_candidate(&client, &request_url, original_url, &[0; 32])
            .await
            .expect_err("The hash mismatch was accepted.");

        server.join().unwrap();
        assert_eq!(
            error,
            DrepsInnerMetadataError::new(
                Code::HashMismatch,
                format!(
                    "Hash mismatch when fetching metadata from {original_url}. Expected \"{}\" but got \"{}\".",
                    hex::encode([0; 32]),
                    hex::encode(actual_hash),
                ),
            ),
        );
    }

    #[tokio::test]
    async fn anchor_candidate_words_http_status_as_blockfrost() {
        let (url, server) = serve_response(
            b"<html></html>".to_vec(),
            "404 Not Found",
            "Content-Type: text/html\r\n",
        );
        let (client, request_url) = local_candidate_client(&url);
        let original_url = "https://example.com/my-drep-info.json";

        let error = fetch_anchor_candidate(&client, &request_url, original_url, &[0; 32])
            .await
            .expect_err("The 404 answer was accepted.");

        server.join().unwrap();
        assert_eq!(
            error,
            DrepsInnerMetadataError::new(
                Code::HttpResponseError,
                "Error Offchain Voting Anchor: HTTP Response error from https://example.com/my-drep-info.json resulted in HTTP status code : 404 \"Not Found\"".to_string(),
            ),
        );
    }

    #[tokio::test]
    async fn anchor_candidate_accepts_valid_json_and_hash() {
        let body = br#"{"name":"Dolos"}"#.to_vec();
        let expected_hex = hex::encode(body.as_slice());
        let expected_hash = Hasher::<256>::hash(body.as_ref());
        let (url, server) = serve_body(body, None);
        let (client, request_url) = local_candidate_client(&url);

        let body = fetch_anchor_candidate(
            &client,
            &request_url,
            "ipfs://bafy-valid-json",
            expected_hash.as_ref(),
        )
        .await
        .expect("The valid body was rejected.");

        server.join().expect("The test server did not stop.");

        let metadata = anchor_metadata_from_body("ipfs://bafy-valid-json", &body)
            .expect("The valid metadata was rejected.");
        assert_eq!(metadata.json["name"], "Dolos");
        assert_eq!(metadata.bytes, format!("\\x{expected_hex}"));
    }

    #[tokio::test]
    async fn anchor_candidate_rejects_invalid_json() {
        let body = b"not JSON".to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());
        let (url, server) = serve_body(body, None);
        let (client, request_url) = local_candidate_client(&url);
        let original_url = "ipfs://bafy-invalid-json";

        // the hash matches, so the body comes back; only decoding refuses it
        let body =
            fetch_anchor_candidate(&client, &request_url, original_url, expected_hash.as_ref())
                .await
                .expect("The body with a matching hash was rejected.");

        server.join().expect("The test server did not stop.");

        let error = anchor_metadata_from_body(original_url, &body)
            .err()
            .expect("The invalid JSON was accepted.");
        assert_eq!(error.code, Code::DecodeError);
        assert!(error.message.contains(original_url));
        assert!(
            error.message.starts_with(
                "Error Offchain Voting Anchor: JSON decode error from when fetching metadata from Just ipfs://bafy-invalid-json resulted in : \""
            ),
            "{}",
            error.message,
        );
    }

    #[test]
    fn public_url_predicate_blocks_non_public_targets() {
        let public = [
            "https://example.com/metadata",
            "http://1.1.1.1/metadata",
            "https://[2606:4700:4700::1111]/metadata",
        ];
        for url in public {
            let url = reqwest::Url::parse(url).expect("Cannot parse the URL.");
            assert!(is_public_http_url(&url), "{url} is not public");
        }

        let blocked = [
            "ftp://example.com/metadata",
            "https://localhost/metadata",
            "https://service.localhost/metadata",
            "http://127.0.0.1/metadata",
            "http://10.0.0.1/metadata",
            "http://169.254.169.254/metadata",
            "http://[::1]/metadata",
            "http://[::ffff:127.0.0.1]/metadata",
            "http://[fd00::1]/metadata",
        ];
        for url in blocked {
            let url = reqwest::Url::parse(url).expect("Cannot parse the URL.");
            assert!(!is_public_http_url(&url), "{url} is public");
        }
    }

    #[test]
    fn resolve_anchor_urls_expands_ipfs_across_gateways_in_order() {
        assert_eq!(
            resolve_anchor_urls(
                "ipfs://bafkreigmd7xasljkmisbal5pu2xcqolr2fkre4jnlllgqrof4wctadxa7m",
                &[
                    "https://ipfs.io".to_string(),
                    "https://gateway.pinata.cloud".to_string(),
                ],
            ),
            vec![
                "https://ipfs.io/ipfs/bafkreigmd7xasljkmisbal5pu2xcqolr2fkre4jnlllgqrof4wctadxa7m"
                    .to_string(),
                "https://gateway.pinata.cloud/ipfs/bafkreigmd7xasljkmisbal5pu2xcqolr2fkre4jnlllgqrof4wctadxa7m"
                    .to_string(),
            ],
        );
    }

    #[test]
    fn anchor_fetch_budget_allows_one_timeout_per_candidate() {
        let gateways = [
            "https://ipfs.io".to_string(),
            "https://gateway.pinata.cloud".to_string(),
        ];

        let direct = anchor_fetch_budget("https://example.com/a.json", &gateways);
        assert_eq!(direct, ANCHOR_FETCH_TIMEOUT);

        let ipfs = anchor_fetch_budget("ipfs://bafyfoo", &gateways);
        assert_eq!(ipfs, ANCHOR_FETCH_TIMEOUT * 2);

        let gateway_url = anchor_fetch_budget("https://dweb.link/ipfs/bafyfoo", &gateways);
        assert_eq!(gateway_url, ANCHOR_FETCH_TIMEOUT * 3);

        // no gateway, no request: the budget still has one timeout
        assert_eq!(
            anchor_fetch_budget("ipfs://bafyfoo", &[]),
            ANCHOR_FETCH_TIMEOUT
        );
    }

    #[test]
    fn resolve_anchor_urls_keeps_cid_path_and_trims_gateway_slash() {
        assert_eq!(
            resolve_anchor_urls(
                "ipfs://bafyfoo/dir/doc.json",
                &["https://gateway.example/".to_string()]
            ),
            vec!["https://gateway.example/ipfs/bafyfoo/dir/doc.json".to_string()],
        );
    }

    #[test]
    fn resolve_anchor_urls_tolerates_redundant_ipfs_prefix() {
        assert_eq!(
            resolve_anchor_urls("ipfs://ipfs/bafyfoo", &["https://ipfs.io".to_string()]),
            vec!["https://ipfs.io/ipfs/bafyfoo".to_string()],
        );
    }

    #[test]
    fn resolve_anchor_urls_preserves_cidv0_case() {
        // A base58 CIDv0 is case-sensitive. The CID stays in the path, so it
        // does not pass through host normalization. That normalization
        // lowercases the CID and corrupts it.
        assert_eq!(
            resolve_anchor_urls(
                "ipfs://QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG",
                &["https://ipfs.io".to_string()],
            ),
            vec!["https://ipfs.io/ipfs/QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG".to_string()],
        );
    }

    #[test]
    fn resolve_anchor_urls_passes_http_through_as_single_candidate() {
        for url in [
            "https://example.com/metadata.json",
            "http://example.com/a?b=c",
        ] {
            assert_eq!(
                resolve_anchor_urls(url, &["https://ipfs.io".to_string()]),
                vec![url.to_string()],
            );
        }
    }

    #[test]
    fn resolve_anchor_urls_without_gateways_yields_no_candidates() {
        assert!(resolve_anchor_urls("ipfs://bafyfoo", &[]).is_empty());
    }

    #[test]
    fn resolve_anchor_urls_expands_gateway_urls_after_the_url_as_written() {
        let gateways = [
            "https://ipfs.io".to_string(),
            "https://gateway.pinata.cloud/".to_string(),
        ];

        assert_eq!(
            resolve_anchor_urls(
                "https://dweb.link/ipfs/QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG/Doc.json",
                &gateways,
            ),
            vec![
                "https://dweb.link/ipfs/QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG/Doc.json"
                    .to_string(),
                "https://ipfs.io/ipfs/QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG/Doc.json"
                    .to_string(),
                "https://gateway.pinata.cloud/ipfs/QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG/Doc.json"
                    .to_string(),
            ],
        );

        assert_eq!(
            resolve_anchor_urls("https://bafyfoo.ipfs.dweb.link/Dir/doc.json?x=1", &gateways),
            vec![
                "https://bafyfoo.ipfs.dweb.link/Dir/doc.json?x=1".to_string(),
                "https://ipfs.io/ipfs/bafyfoo/Dir/doc.json".to_string(),
                "https://gateway.pinata.cloud/ipfs/bafyfoo/Dir/doc.json".to_string(),
            ],
        );

        assert_eq!(
            resolve_anchor_urls("http://bafyfoo.ipfs.localhost:8080", &gateways),
            vec![
                "http://bafyfoo.ipfs.localhost:8080".to_string(),
                "https://ipfs.io/ipfs/bafyfoo".to_string(),
                "https://gateway.pinata.cloud/ipfs/bafyfoo".to_string(),
            ],
        );

        // scheme and `ipfs.` label in any case; the CID comes after userinfo
        assert_eq!(
            resolve_anchor_urls("HTTPS://u@bafyfoo.IPFS.dweb.link/doc.json", &gateways),
            vec![
                "HTTPS://u@bafyfoo.IPFS.dweb.link/doc.json".to_string(),
                "https://ipfs.io/ipfs/bafyfoo/doc.json".to_string(),
                "https://gateway.pinata.cloud/ipfs/bafyfoo/doc.json".to_string(),
            ],
        );
    }

    #[test]
    fn resolve_anchor_urls_does_not_repeat_the_gateway_a_url_names() {
        let gateways = [
            "https://ipfs.io".to_string(),
            "https://gateway.pinata.cloud".to_string(),
        ];

        for url in [
            "https://ipfs.io/ipfs/bafyfoo",
            "https://ipfs.io/ipfs/bafyfoo?a=b",
            "https://ipfs.io/ipfs/bafyfoo#f",
        ] {
            assert_eq!(
                resolve_anchor_urls(url, &gateways),
                vec![
                    url.to_string(),
                    "https://gateway.pinata.cloud/ipfs/bafyfoo".to_string(),
                ],
            );
        }
    }

    #[test]
    fn resolve_anchor_urls_keeps_other_urls_single() {
        let gateways = ["https://ipfs.io".to_string()];

        for url in [
            "https://example.com/x/ipfs/abc",
            "https://example.com/ipfs/",
            "https://example.com/ipfsdoc.json",
            "https://ipfs.example.com/bafyfoo",
            "https://example.com/metadata.json",
            "ftp://example.com/ipfs/bafyfoo",
        ] {
            assert_eq!(resolve_anchor_urls(url, &gateways), vec![url.to_string()]);
        }

        // without gateways a gateway URL is still fetched as written
        assert_eq!(
            resolve_anchor_urls("https://ipfs.io/ipfs/bafyfoo", &[]),
            vec!["https://ipfs.io/ipfs/bafyfoo".to_string()],
        );
    }

    /// A client that sends every host to loopback on the URL's port, so
    /// candidates with public-looking names reach the local test servers.
    fn loopback_client() -> reqwest::Client {
        offchain_http_client_builder()
            .dns_resolver(Arc::new(FixedDnsResolver(SocketAddr::from((
                [127, 0, 0, 1],
                0,
            )))))
            .build()
            .expect("Cannot create the test HTTP client.")
    }

    fn port_of(url: &str) -> u16 {
        reqwest::Url::parse(url)
            .expect("Cannot parse the test URL.")
            .port()
            .expect("The test URL has no port.")
    }

    #[tokio::test]
    async fn gateway_url_anchor_falls_back_to_the_next_gateway() {
        let body = br#"{"name":"Dolos"}"#.to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());
        let (limited, limited_server) = serve_response(Vec::new(), "429 Too Many Requests", "");
        let (wrong, wrong_server) = serve_response(
            br#"{"name":"Other"}"#.to_vec(),
            "200 OK",
            "Content-Type: application/json\r\n",
        );
        let (right, right_server) =
            serve_response(body.clone(), "200 OK", "Content-Type: application/json\r\n");

        let url = format!(
            "http://anchor.test:{}/ipfs/bafyfoo/doc.json",
            port_of(&limited)
        );
        let gateways = [
            format!("http://gw-a.test:{}", port_of(&wrong)),
            format!("http://gw-b.test:{}", port_of(&right)),
        ];
        let candidates = resolve_anchor_urls(&url, &gateways);
        assert_eq!(candidates.len(), 3);

        let fetched = fetch_anchor_candidates(
            &loopback_client(),
            &candidates,
            &url,
            expected_hash.as_ref(),
        )
        .await
        .expect("The anchor did not resolve through the next gateway.");

        for server in [limited_server, wrong_server, right_server] {
            server.join().expect("The test server did not stop.");
        }
        assert_eq!(fetched, body);
    }

    #[tokio::test]
    async fn gateway_url_anchor_stops_at_the_url_as_written_when_it_serves() {
        let body = br#"{"name":"Dolos"}"#.to_vec();
        let expected_hash = Hasher::<256>::hash(body.as_ref());
        let (written, written_server) =
            serve_response(body.clone(), "200 OK", "Content-Type: application/json\r\n");
        let gateway = TcpListener::bind("127.0.0.1:0").expect("Cannot bind the test gateway.");
        gateway
            .set_nonblocking(true)
            .expect("Cannot configure the test gateway.");
        let gateway_port = gateway
            .local_addr()
            .expect("Cannot read the test gateway address.")
            .port();

        let url = format!(
            "http://anchor.test:{}/ipfs/bafyfoo/doc.json",
            port_of(&written)
        );
        let gateways = [format!("http://gw-a.test:{gateway_port}")];
        let candidates = resolve_anchor_urls(&url, &gateways);
        assert_eq!(candidates.len(), 2);

        let fetched = fetch_anchor_candidates(
            &loopback_client(),
            &candidates,
            &url,
            expected_hash.as_ref(),
        )
        .await
        .expect("The anchor as written was not accepted.");

        written_server
            .join()
            .expect("The test server did not stop.");
        assert_eq!(fetched, body);
        assert_eq!(
            gateway
                .accept()
                .expect_err("The gateway was fetched after the anchor resolved.")
                .kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn gateway_url_anchor_reports_the_url_as_written_when_all_fail() {
        let (limited, limited_server) = serve_response(Vec::new(), "429 Too Many Requests", "");
        let (missing, missing_server) = serve_response(Vec::new(), "404 Not Found", "");

        let url = format!("http://anchor.test:{}/ipfs/bafyfoo", port_of(&limited));
        let gateways = [format!("http://gw-a.test:{}", port_of(&missing))];
        let candidates = resolve_anchor_urls(&url, &gateways);

        let error = fetch_anchor_candidates(&loopback_client(), &candidates, &url, &[0; 32])
            .await
            .expect_err("The failing anchor was accepted.");

        for server in [limited_server, missing_server] {
            server.join().expect("The test server did not stop.");
        }
        assert_eq!(
            error,
            offchain_http_response_error(&url, StatusCode::TOO_MANY_REQUESTS)
        );
    }

    #[tokio::test]
    async fn ipfs_anchor_still_reports_the_last_gateway() {
        let (limited, limited_server) = serve_response(Vec::new(), "429 Too Many Requests", "");
        let (missing, missing_server) = serve_response(Vec::new(), "404 Not Found", "");

        let url = "ipfs://bafyfoo";
        let gateways = [
            format!("http://gw-a.test:{}", port_of(&limited)),
            format!("http://gw-b.test:{}", port_of(&missing)),
        ];
        let candidates = resolve_anchor_urls(url, &gateways);

        let error = fetch_anchor_candidates(&loopback_client(), &candidates, url, &[0; 32])
            .await
            .expect_err("The failing anchor was accepted.");

        for server in [limited_server, missing_server] {
            server.join().expect("The test server did not stop.");
        }
        assert_eq!(
            error,
            offchain_http_response_error(url, StatusCode::NOT_FOUND)
        );
    }
}

pub trait IntoModel<T>
where
    T: serde::Serialize,
    Self: Sized,
{
    type SortKey: Ord + Clone + Default + Sized;

    fn sort_key(&self) -> Option<Self::SortKey> {
        None
    }

    fn into_model(self) -> Result<T, StatusCode>;

    #[allow(unused)]
    fn into_model_with_sort_key(self) -> Result<(Self::SortKey, T), StatusCode> {
        let sort_key = self.sort_key().unwrap_or_default();
        let model = self.into_model()?;
        Ok((sort_key, model))
    }

    fn into_response(self) -> Result<Json<T>, StatusCode> {
        let tx = self.into_model()?;

        Ok(Json(tx))
    }
}

/// Gives a stable key order to DTOs with `HashMap` fields.
///
/// A `HashMap` serializes its keys in a random order for each instance.
/// `serde_json::Value` sorts object keys while serde_json's `preserve_order`
/// feature stays off.
pub fn sorted_json<T: Serialize>(model: T) -> Result<Json<serde_json::Value>, StatusCode> {
    serde_json::to_value(model)
        .map(Json)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// [`sorted_json`], with every integral number written as an integer.
///
/// The models type ratios as `f64`, which serde_json writes as `15.0` when
/// the value is integral, where db-sync-backed Blockfrost writes `15`. A
/// client decoding such a field into an integer type rejects the decimal
/// form. Numbers with a fractional part keep their value and encoding.
pub fn integral_json<T: Serialize>(model: T) -> Result<Json<serde_json::Value>, StatusCode> {
    let Json(mut value) = sorted_json(model)?;
    write_integral_as_int(&mut value);
    Ok(Json(value))
}

/// Above 2^53 an `f64` no longer holds every integer, so it stays a float.
const MAX_EXACT_F64_INT: f64 = 9_007_199_254_740_992.0;

/// The integer an integral `f64` holds exactly, if it holds one.
fn exact_integer(float: f64) -> Option<i64> {
    (float.fract() == 0.0 && float.abs() <= MAX_EXACT_F64_INT).then_some(float as i64)
}

/// A float field Blockfrost writes as an integer when its value is whole
/// (`15`, not `15.0`) and as a float otherwise. Reads either form back.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct IntegralF64(pub f64);

impl From<f64> for IntegralF64 {
    fn from(value: f64) -> Self {
        Self(value)
    }
}

impl Serialize for IntegralF64 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match exact_integer(self.0) {
            Some(integer) => serializer.serialize_i64(integer),
            None => serializer.serialize_f64(self.0),
        }
    }
}

fn write_integral_as_int(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Number(number) => {
            let Some(float) = number.as_f64().filter(|_| number.is_f64()) else {
                return;
            };

            if let Some(integer) = exact_integer(float) {
                *number = integer.into();
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(write_integral_as_int),
        serde_json::Value::Object(fields) => fields.values_mut().for_each(write_integral_as_int),
        _ => (),
    }
}

/// A model served as `application/json` like `Json`, but with the integral
/// floats of the named fields written as integers.
///
/// Blockfrost writes some `f64` fields of a model as integers and others,
/// such as the ratios of `/pools/{id}`, as floats, so each route names the
/// fields it writes as integers. Unlike [`integral_json`], the model keeps
/// its own field order.
pub struct IntegralJson<T> {
    model: T,
    fields: &'static [&'static str],
}

impl<T> IntegralJson<T> {
    pub fn new(model: T, fields: &'static [&'static str]) -> Self {
        Self { model, fields }
    }
}

impl<T: Serialize> IntoResponse for IntegralJson<T> {
    fn into_response(self) -> Response {
        let mut body = Vec::with_capacity(128);
        let formatter = IntegralFormatter {
            fields: self.fields,
            key: String::new(),
            in_key: false,
        };
        let mut serializer = serde_json::Serializer::with_formatter(&mut body, formatter);

        match self.model.serialize(&mut serializer) {
            Ok(()) => (
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                body,
            )
                .into_response(),
            Err(err) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/plain; charset=utf-8"),
                )],
                err.to_string(),
            )
                .into_response(),
        }
    }
}

/// serde_json's compact output, but an integral `f64` under one of `fields`
/// goes out as an integer. It reads each object key as it is written, so a
/// value is matched to the key just before it.
struct IntegralFormatter {
    fields: &'static [&'static str],
    key: String,
    in_key: bool,
}

impl serde_json::ser::Formatter for IntegralFormatter {
    fn begin_object_key<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> io::Result<()> {
        self.key.clear();
        self.in_key = true;
        serde_json::ser::CompactFormatter.begin_object_key(writer, first)
    }

    fn end_object_key<W: ?Sized + io::Write>(&mut self, writer: &mut W) -> io::Result<()> {
        self.in_key = false;
        serde_json::ser::CompactFormatter.end_object_key(writer)
    }

    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        if self.in_key {
            self.key.push_str(fragment);
        }

        serde_json::ser::CompactFormatter.write_string_fragment(writer, fragment)
    }

    fn write_f64<W: ?Sized + io::Write>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        let named = self.fields.contains(&self.key.as_str());

        match exact_integer(value).filter(|_| named) {
            Some(integer) => self.write_i64(writer, integer),
            None => serde_json::ser::CompactFormatter.write_f64(writer, value),
        }
    }
}

#[derive(Default)]
pub struct AssetTotals {
    lovelace: u128,
    by_asset: HashMap<String, u128>,
}

impl AssetTotals {
    pub fn add_output(&mut self, txout: &MultiEraOutput) {
        let value = txout.value();

        // Add lovelace amount
        self.lovelace += value.coin() as u128;

        // Add other assets
        for ma in value.assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let amount = asset.output_coin().unwrap_or_default() as u128;
                *self.by_asset.entry(unit).or_insert(0) += amount;
            }
        }
    }

    pub fn into_amounts(self) -> Vec<TxContentOutputAmountInner> {
        let lovelace = TxContentOutputAmountInner {
            unit: "lovelace".to_string(),
            quantity: self.lovelace.to_string(),
        };

        let mut assets: Vec<_> = self
            .by_asset
            .into_iter()
            .map(|(unit, quantity)| TxContentOutputAmountInner {
                unit,
                quantity: quantity.to_string(),
            })
            .collect();

        assets.sort_by_key(|a| a.unit.clone());

        std::iter::once(lovelace).chain(assets).collect()
    }
}

pub fn list_assets<'a>(
    txouts: impl Iterator<Item = &'a MultiEraOutput<'a>>,
) -> Vec<TxContentOutputAmountInner> {
    let mut lovelace = 0;
    let mut assets: Vec<TxContentOutputAmountInner> = vec![];

    for txout in txouts {
        let value = txout.value();

        // Add lovelace amount
        lovelace += value.coin();

        // Add other assets
        for ma in value.assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let amount = asset.output_coin().unwrap_or_default();
                assets.push(TxContentOutputAmountInner {
                    unit,
                    quantity: amount.to_string(),
                });
            }
        }
    }

    let lovelace = TxContentOutputAmountInner {
        unit: "lovelace".to_string(),
        quantity: lovelace.to_string(),
    };

    assets.sort_by_key(|a| a.unit.clone());

    std::iter::once(lovelace).chain(assets).collect()
}

pub struct AssetAggregate {
    pub quantity: u128,
    pub oldest: Option<(u64, usize, TxoIdx)>,
    pub newest: Option<(u64, usize, TxoIdx)>,
}

/// Adds the asset quantities of `utxos` to `by_unit`, tracking the chain
/// position of the oldest and newest utxo holding each asset — Blockfrost
/// orders account assets by these. The BTreeMap keeps units sorted,
/// providing the tie-break order for assets sharing a position.
pub fn add_account_assets(
    by_unit: &mut BTreeMap<String, AssetAggregate>,
    utxos: &HashMap<TxoRef, Arc<UtxoValue>>,
) -> Result<(), StatusCode> {
    for (txo_ref, cbor) in utxos.iter() {
        let output = MultiEraOutput::try_from(cbor.as_ref())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        // the stored creation position, so no block is read to locate the tx;
        // a UTxO no block produced (genesis, AVVM, configured) has none
        let position = cbor
            .position()
            .map(|at| (at.slot, usize::from(at.tx_index), txo_ref.1));

        for ma in output.value().assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let quantity = asset.output_coin().unwrap_or_default() as u128;

                let agg = by_unit.entry(unit).or_insert(AssetAggregate {
                    quantity: 0,
                    oldest: None,
                    newest: None,
                });

                agg.quantity += quantity;

                if let Some(position) = position {
                    agg.oldest = Some(agg.oldest.map_or(position, |x| x.min(position)));
                    agg.newest = Some(agg.newest.map_or(position, |x| x.max(position)));
                }
            }
        }
    }

    Ok(())
}

pub enum AddressKind {
    Payment {
        script: bool,
    },
    Shelley {
        stake_address: Option<String>,
        script: bool,
    },
    Byron,
}

impl AddressKind {
    /// Every address model shares these three response fields:
    /// - the stake address that controls the key
    /// - whether the address is from the Byron era
    /// - whether the payment part is a script
    ///
    /// A bare payment credential has no stake part. As a result, it reports no
    /// stake address.
    fn parts(self) -> (Option<String>, bool, bool) {
        match self {
            AddressKind::Payment { script } => (None, false, script),
            AddressKind::Shelley {
                stake_address,
                script,
            } => (stake_address, false, script),
            AddressKind::Byron => (None, true, false),
        }
    }
}

pub struct AddressModelBuilder {
    pub address: String,
    pub amount: Vec<TxContentOutputAmountInner>,
    pub kind: AddressKind,
}

impl IntoModel<AddressContent> for AddressModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<AddressContent, StatusCode> {
        let (stake_address, byron, script) = self.kind.parts();

        Ok(AddressContent {
            address: self.address,
            amount: self.amount,
            stake_address,
            r#type: if byron {
                AddressType::Byron
            } else {
                AddressType::Shelley
            },
            script,
        })
    }
}

pub struct AddressExtendedModelBuilder {
    pub address: String,
    pub amount: Vec<AddressContentExtendedAmountInner>,
    pub kind: AddressKind,
}

impl IntoModel<AddressContentExtended> for AddressExtendedModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<AddressContentExtended, StatusCode> {
        let (stake_address, byron, script) = self.kind.parts();

        Ok(AddressContentExtended {
            address: self.address,
            amount: self.amount,
            stake_address,
            r#type: if byron {
                AddressExtendedType::Byron
            } else {
                AddressExtendedType::Shelley
            },
            script,
        })
    }
}

impl IntoModel<Vec<TxContentOutputAmountInner>> for MultiEraValue<'_> {
    type SortKey = ();

    fn into_model(self) -> Result<Vec<TxContentOutputAmountInner>, StatusCode> {
        let mut out = vec![];

        out.push(TxContentOutputAmountInner {
            unit: "lovelace".to_string(),
            quantity: self.coin().to_string(),
        });

        for ma in self.assets() {
            for asset in ma.assets() {
                let unit = format!("{}{}", ma.policy(), hex::encode(asset.name()));
                let amount = asset.output_coin().unwrap_or_default();

                out.push(TxContentOutputAmountInner {
                    unit,
                    quantity: amount.to_string(),
                });
            }
        }

        Ok(out)
    }
}

impl IntoModel<String> for Result<Address, pallas::ledger::addresses::Error> {
    type SortKey = ();

    fn into_model(self) -> Result<String, StatusCode> {
        self.map(|a| a.to_string())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }
}

impl<'a> IntoModel<String> for ScriptRef<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<String, StatusCode> {
        Ok(pallas_extras::script_ref_hash(&self).to_string())
    }
}

pub struct UtxoOutputModelBuilder<'a> {
    txo_ref: TxoRef,
    output: MultiEraOutput<'a>,
    is_collateral: bool,
    block_data: Option<BlockRefMeta>,
    /// The time of the creating block, for the models that report it.
    block_time: Option<u64>,
    consumed_by_tx: Option<TxHash>,
}

impl<'a> UtxoOutputModelBuilder<'a> {
    pub fn txo_ref(&self) -> TxoRef {
        self.txo_ref.clone()
    }

    pub fn from_output(tx_hash: TxHash, tx_index: TxoIdx, output: MultiEraOutput<'a>) -> Self {
        Self {
            txo_ref: TxoRef(tx_hash, tx_index),
            output,
            is_collateral: false,
            block_data: None,
            block_time: None,
            consumed_by_tx: None,
        }
    }

    pub fn from_collateral(
        tx_hash: TxHash,
        output_count: usize,
        collateral_idx: TxoIdx,
        output: MultiEraOutput<'a>,
    ) -> Self {
        Self {
            txo_ref: TxoRef(tx_hash, (output_count + collateral_idx as usize) as u32),
            output,
            is_collateral: true,
            block_data: None,
            block_time: None,
            consumed_by_tx: None,
        }
    }

    pub fn with_block_data(self, block_data: BlockRefMeta) -> Self {
        Self {
            block_data: Some(block_data),
            ..self
        }
    }

    pub fn with_block_time(self, block_time: u64) -> Self {
        Self {
            block_time: Some(block_time),
            ..self
        }
    }

    pub fn with_consumed_by(self, tx: TxHash) -> Self {
        Self {
            consumed_by_tx: Some(tx),
            ..self
        }
    }
}

impl<'a> IntoModel<TxContentUtxoOutputsInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = u64;

    fn into_model(self) -> Result<TxContentUtxoOutputsInner, StatusCode> {
        #[allow(
            deprecated,
            reason = "Pallas 1.5 deprecates script_ref; moving to multi_era_script_ref is a separate change"
        )]
        let script_ref = self.output.script_ref();

        let out = TxContentUtxoOutputsInner {
            address: self.output.address().into_model()?,
            amount: self
                .output
                .value()
                .into_model()?
                .into_iter()
                .filter(|x| x.unit == "lovelace" || !self.is_collateral)
                .collect(),
            output_index: try_into_or_500!(self.txo_ref.1),
            consumed_by_tx: Some(self.consumed_by_tx.map(|x| x.to_string())),
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            inline_datum: self
                .output
                .datum()
                .and_then(|x| match x {
                    DatumOption::Hash(_) => None,
                    DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                })
                .map(hex::encode),
            collateral: self.is_collateral,
            reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,
        };

        Ok(out)
    }
}

impl<'a> IntoModel<AddressUtxoContentInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = (u64, usize, u32);

    fn sort_key(&self) -> Option<Self::SortKey> {
        self.block_data
            .as_ref()
            .map(|data| (data.slot, data.tx_index, self.txo_ref.1))
    }

    fn into_model(self) -> Result<AddressUtxoContentInner, StatusCode> {
        #[allow(
            deprecated,
            reason = "Pallas 1.5 deprecates script_ref; moving to multi_era_script_ref is a separate change"
        )]
        let script_ref = self.output.script_ref();

        let out = AddressUtxoContentInner {
            address: self.output.address().into_model()?,
            // source the tx_hash from the UTxO's own TxoRef (always present),
            // not the archive block_data lookup which is None for blocks older
            // than `max_history` and would yield an empty hash.
            tx_hash: self.txo_ref.0.to_string(),
            block: self
                .block_data
                .as_ref()
                .map(|b| b.hash.to_string())
                .unwrap_or_default(),
            output_index: try_into_or_500!(self.txo_ref.1),
            amount: self.output.value().into_model()?,
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            inline_datum: self
                .output
                .datum()
                .and_then(|x| match x {
                    DatumOption::Hash(_) => None,
                    DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                })
                .map(hex::encode),
            reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,

            // DEPRECATED
            tx_index: try_into_or_500!(self.txo_ref.1),
        };

        Ok(out)
    }
}

impl<'a> IntoModel<ScriptUtxosInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = (u64, usize, u32);

    fn sort_key(&self) -> Option<Self::SortKey> {
        self.block_data
            .as_ref()
            .map(|data| (data.slot, data.tx_index, self.txo_ref.1))
    }

    fn into_model(self) -> Result<ScriptUtxosInner, StatusCode> {
        #[allow(
            deprecated,
            reason = "Pallas 1.5 deprecates script_ref; moving to multi_era_script_ref is a separate change"
        )]
        let script_ref = self.output.script_ref();

        let out = ScriptUtxosInner {
            address: self.output.address().into_model()?,
            // source the tx_hash from the UTxO's own TxoRef (always present),
            // not the archive block_data lookup which is None for blocks older
            // than `max_history` and would yield an empty hash.
            tx_hash: self.txo_ref.0.to_string(),
            block: self
                .block_data
                .as_ref()
                .map(|b| b.hash.to_string())
                .unwrap_or_default(),
            output_index: try_into_or_500!(self.txo_ref.1),
            amount: self.output.value().into_model()?,
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            inline_datum: self
                .output
                .datum()
                .and_then(|x| match x {
                    DatumOption::Hash(_) => None,
                    DatumOption::Data(x) => Some(minicbor::to_vec(&x.0).unwrap()),
                })
                .map(hex::encode),
            // the model requires the hash; callers only build this model for
            // outputs that carry a reference script.
            reference_script_hash: script_ref
                .map(|h| h.into_model())
                .transpose()?
                .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
        };

        Ok(out)
    }
}

impl<'a> IntoModel<AssetUtxoContentInner> for UtxoOutputModelBuilder<'a> {
    type SortKey = (u64, usize, u32);

    fn sort_key(&self) -> Option<Self::SortKey> {
        self.block_data
            .as_ref()
            .map(|data| (data.slot, data.tx_index, self.txo_ref.1))
    }

    fn into_model(self) -> Result<AssetUtxoContentInner, StatusCode> {
        let inline_datum = self.output.datum().and_then(|x| match x {
            DatumOption::Hash(_) => None,
            DatumOption::Data(x) => Some(x),
        });

        let inline_datum_json = inline_datum
            .as_ref()
            .map(|x| PlutusDataWrapper(x.0.deref().clone()).as_value())
            .transpose()?;

        // As on the address listing, a live UTxO whose creating block the
        // archive no longer holds (pruned history) is still listed, its block
        // fields left empty.
        let block_hash = self
            .block_data
            .as_ref()
            .map(|b| b.hash.to_string())
            .unwrap_or_default();
        let block_height = self.block_data.as_ref().map_or(0, |b| b.height);
        let block_time = self.block_time.unwrap_or_default();

        #[allow(
            deprecated,
            reason = "Pallas 1.5 deprecates script_ref; moving to multi_era_script_ref is a separate change"
        )]
        let script_ref = self.output.script_ref();

        let out = AssetUtxoContentInner {
            address: self.output.address().into_model()?,
            tx_hash: self.txo_ref.0.to_string(),
            output_index: try_into_or_500!(self.txo_ref.1),
            amount: self.output.value().into_model()?,
            block: block_hash,
            block_height: try_into_or_500!(block_height),
            block_time: try_into_or_500!(block_time),
            data_hash: self.output.datum().map(|x| match x {
                DatumOption::Hash(x) => x.to_string(),
                DatumOption::Data(x) => x.original_hash().to_string(),
            }),
            // re-encode the raw datum so the hex matches the on-chain bytes
            inline_datum: inline_datum
                .map(|x| minicbor::to_vec(&x.0))
                .transpose()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                .map(hex::encode),
            inline_datum_json,
            reference_script_hash: script_ref.map(|h| h.into_model()).transpose()?,
        };

        Ok(out)
    }
}

/// Converts a metadatum to JSON.
pub fn metadatum_to_json(metadatum: &alonzo::Metadatum) -> serde_json::Value {
    fold_tree(
        metadatum,
        |node, children: Vec<serde_json::Value>| match node {
            alonzo::Metadatum::Int(x) => serde_json::Number::from_i128(i128::from(*x))
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| serde_json::Value::String(x.to_string())),
            alonzo::Metadatum::Text(x) => serde_json::Value::String(x.clone()),
            alonzo::Metadatum::Bytes(x) => {
                serde_json::Value::String(format!("0x{}", hex::encode(x.as_slice())))
            }
            alonzo::Metadatum::Array(_) => serde_json::Value::Array(children),
            alonzo::Metadatum::Map(_) => {
                let mut fields = serde_json::Map::new();
                let mut children = children.into_iter();

                // children alternate key and value
                while let (Some(key), Some(value)) = (children.next(), children.next()) {
                    let key = match key {
                        serde_json::Value::String(key) => key,
                        serde_json::Value::Number(key) => key.to_string(),
                        // a structured key becomes the word `array` or `map`
                        other => {
                            let word = if other.is_array() { "array" } else { "map" };
                            direct_json::drop_value(other);
                            word.to_string()
                        }
                    };

                    // a repeated key keeps its last value
                    if let Some(replaced) = fields.insert(key, value) {
                        direct_json::drop_value(replaced);
                    }
                }

                serde_json::Value::Object(fields)
            }
        },
    )
}

impl IntoModel<serde_json::Value> for alonzo::Metadatum {
    type SortKey = ();

    fn into_model(self) -> Result<serde_json::Value, StatusCode> {
        Ok(metadatum_to_json(&self))
    }
}

/// The redeemer-to-script matching lives in `dolos_cardano::pallas_extras`:
/// the archive indexer uses it at index time, and this crate uses it at
/// query time.
pub use dolos_cardano::pallas_extras::redeemer_script_hash;

/// The Blockfrost purpose of a script redeemer. Same mapping as
/// [`txs::tx_redeemer_purpose`], distinct generated enum.
pub fn script_redeemer_purpose(tag: RedeemerTag) -> ScriptRedeemerPurpose {
    match tag {
        RedeemerTag::Spend => ScriptRedeemerPurpose::Spend,
        RedeemerTag::Mint => ScriptRedeemerPurpose::Mint,
        RedeemerTag::Cert => ScriptRedeemerPurpose::Cert,
        RedeemerTag::Reward => ScriptRedeemerPurpose::Reward,
        RedeemerTag::Vote => ScriptRedeemerPurpose::Vote,
        RedeemerTag::Propose => ScriptRedeemerPurpose::Propose,
    }
}

/// The fee to run a redeemer. The inputs are the redeemer's execution units
/// and the era's execution prices.
pub fn redeemer_fee(units: &ExUnits, prices: &ExUnitPrices) -> Result<u64, StatusCode> {
    let ExUnitPrices {
        mem_price,
        step_price,
    } = prices;

    // BigRational::new panics on a zero denominator
    if mem_price.denominator == 0 || step_price.denominator == 0 {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    let unit_mem = BigRational::from_integer(BigInt::from(units.mem));
    let unit_steps = BigRational::from_integer(BigInt::from(units.steps));

    let mem_price = BigRational::new(
        BigInt::from(mem_price.numerator),
        BigInt::from(mem_price.denominator),
    );

    let step_price = BigRational::new(
        BigInt::from(step_price.numerator),
        BigInt::from(step_price.denominator),
    );

    let mem_fee = unit_mem * mem_price;
    let step_fee = unit_steps * step_price;

    let fee = mem_fee + step_fee;

    let fee: u64 = fee
        .ceil()
        .to_integer()
        .try_into()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(fee)
}

impl IntoModel<TxContentPoolCertsInnerRelaysInner> for alonzo::Relay {
    type SortKey = ();

    fn into_model(self) -> Result<TxContentPoolCertsInnerRelaysInner, StatusCode> {
        let out = match self {
            alonzo::Relay::SingleHostAddr(port, ipv4, ipv6) => TxContentPoolCertsInnerRelaysInner {
                ipv4: ipv4.map(|ipv4| {
                    if let Ok(slice) = <[u8; 4]>::try_from(ipv4.as_slice()) {
                        std::net::Ipv4Addr::from(slice).to_string()
                    } else {
                        Default::default()
                    }
                }),
                ipv6: ipv6.map(|ipv6| {
                    if let Ok(mut bytes) = <[u8; 16]>::try_from(ipv6.as_slice()) {
                        // cardano-ledger serializes relay IPv6 addresses as
                        // four 32-bit words in little-endian order; swap each
                        // word back to network order (same as dbsync).
                        for word in bytes.chunks_exact_mut(4) {
                            word.reverse();
                        }
                        std::net::Ipv6Addr::from(bytes).to_string()
                    } else {
                        Default::default()
                    }
                }),
                dns: None,
                dns_srv: None,
                port: port.unwrap_or_default() as i32,
            },
            alonzo::Relay::SingleHostName(port, dns) => TxContentPoolCertsInnerRelaysInner {
                ipv4: None,
                ipv6: None,
                dns: Some(dns.to_string()),
                dns_srv: None,
                port: port.unwrap_or_default() as i32,
            },
            alonzo::Relay::MultiHostName(dns) => TxContentPoolCertsInnerRelaysInner {
                ipv4: None,
                ipv6: None,
                dns: None,
                dns_srv: Some(dns.to_string()),
                port: Default::default(),
            },
        };

        Ok(out)
    }
}

/// An integer as a JSON number: exact within the `i64` and `u64` ranges, and
/// the nearest `f64` past them, the widest number `serde_json` holds here.
fn json_integer(value: &BigInt) -> Result<serde_json::Number, StatusCode> {
    if let Some(x) = value.to_i64() {
        return Ok(x.into());
    }

    if let Some(x) = value.to_u64() {
        return Ok(x.into());
    }

    value
        .to_f64()
        .and_then(serde_json::Number::from_f64)
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)
}

pub struct PlutusDataWrapper(pub PlutusData);
impl PlutusDataWrapper {
    fn as_value(&self) -> Result<serde_json::Value, StatusCode> {
        match &self.0 {
            PlutusData::Constr(x) => {
                let values = x
                    .fields
                    .iter()
                    .map(|d| PlutusDataWrapper(d.clone()).as_value())
                    .collect::<Result<Vec<serde_json::Value>, _>>()?;

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([
                    (
                        "constructor".to_string(),
                        serde_json::Value::Number(x.constr_index().into()),
                    ),
                    ("fields".to_string(), serde_json::Value::Array(values)),
                ])))
            }

            PlutusData::Map(x) => {
                let values = x
                    .iter()
                    .map(|(k, v)| -> Result<serde_json::Value, StatusCode> {
                        let key = PlutusDataWrapper(k.clone()).as_value()?;
                        let value = PlutusDataWrapper(v.clone()).as_value()?;
                        Ok(serde_json::Value::Object(serde_json::Map::from_iter([
                            ("k".to_string(), key),
                            ("v".to_string(), value),
                        ])))
                    })
                    .collect::<Result<Vec<serde_json::Value>, StatusCode>>()?;

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "map".to_string(),
                    serde_json::Value::Array(values),
                )])))
            }

            PlutusData::Array(x) => {
                let values = x
                    .iter()
                    .map(|d| PlutusDataWrapper(d.clone()).as_value())
                    .collect::<Result<Vec<serde_json::Value>, _>>()?;

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "list".to_string(),
                    serde_json::Value::Array(values),
                )])))
            }

            PlutusData::BigInt(x) => {
                let value = match x {
                    pallas::ledger::primitives::BigInt::Int(int) => {
                        BigInt::from(Into::<i128>::into(*int))
                    }
                    pallas::ledger::primitives::BigInt::BigUInt(bounded_bytes) => {
                        BigInt::from(num_bigint::BigUint::from_bytes_be(bounded_bytes.as_slice()))
                    }
                    // a CBOR negative bignum (tag 3) holds n for the value -1 - n
                    pallas::ledger::primitives::BigInt::BigNInt(bounded_bytes) => {
                        let n = num_bigint::BigUint::from_bytes_be(bounded_bytes.as_slice());
                        -BigInt::from(n) - 1
                    }
                };

                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "int".to_string(),
                    serde_json::Value::Number(json_integer(&value)?),
                )])))
            }

            PlutusData::BoundedBytes(x) => {
                Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "bytes".to_string(),
                    serde_json::Value::String(x.to_string()),
                )])))
            }
        }
    }
}
impl IntoModel<HashMap<String, serde_json::Value>> for PlutusDataWrapper {
    type SortKey = ();

    fn into_model(self) -> Result<HashMap<String, serde_json::Value>, StatusCode> {
        let value = self.as_value()?;
        serde_json::from_value(value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{mixed_metadatum, nested_metadatum};

    /// Integral floats lose their fraction; fractional floats, integers, huge
    /// floats and the rest of the tree stay as they were.
    #[test]
    fn integral_json_writes_integral_floats_as_integers() {
        let model = serde_json::json!({
            "fifteen": 15.0,
            "zero": 0.0,
            "negative_zero": -0.0,
            "negative": -3.0,
            "fraction": 0.0577,
            "tiny": 7.21e-5,
            "huge": 1e300,
            "past_exact": 18446744073709551616.0,
            "integer": 42,
            "past_i64": u64::MAX,
            "text": "15.0",
            "nested": {"list": [1.0, 0.5, null, true]},
        });

        let Json(value) = integral_json(model).unwrap();

        assert_eq!(
            serde_json::to_string(&value).unwrap(),
            r#"{"fifteen":15,"fraction":0.0577,"huge":1e+300,"integer":42,"negative":-3,"negative_zero":0,"nested":{"list":[1,0.5,null,true]},"past_exact":1.8446744073709552e+19,"past_i64":18446744073709551615,"text":"15.0","tiny":0.0000721,"zero":0}"#
        );
    }

    /// A whole value is written as an integer up to 2^53, past which an
    /// `f64` no longer holds every integer; any other value as a float.
    /// Both forms read back to the same value.
    #[test]
    fn integral_f64_writes_whole_values_as_integers() {
        let cases = [
            (15.0, "15"),
            (-3.0, "-3"),
            (0.0577, "0.0577"),
            (0.5, "0.5"),
            (0.0, "0"),
            (-0.0, "0"),
            (MAX_EXACT_F64_INT, "9007199254740992"),
            (2.0 * MAX_EXACT_F64_INT, "1.8014398509481984e+16"),
            (f64::NAN, "null"),
        ];

        for (value, written) in cases {
            let json = serde_json::to_string(&IntegralF64(value)).unwrap();
            assert_eq!(json, written, "{value}");
        }

        for (json, value) in [("15", 15.0), ("15.0", 15.0), ("0.0577", 0.0577), ("0", 0.0)] {
            let read: IntegralF64 = serde_json::from_str(json).unwrap();
            assert_eq!(read, IntegralF64(value), "{json}");
        }
    }

    /// Only the named fields lose the fraction of an integral float, at any
    /// depth; other floats, fractions and integers keep their encoding.
    #[tokio::test]
    async fn integral_json_response_writes_named_integral_fields_as_integers() {
        use http_body_util::BodyExt as _;

        let model = serde_json::json!({
            "count": 12.0,
            "ratio": 0.0,
            "items": [{"count": 3.0, "ratio": 1.0}, {"count": 0.5}],
            "huge": {"count": 1e300},
            "text": "count",
            "integer": 42,
        });

        let response = IntegralJson::new(model, &["count"]).into_response();
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");

        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            std::str::from_utf8(&body).unwrap(),
            r#"{"count":12,"huge":{"count":1e+300},"integer":42,"items":[{"count":3,"ratio":1.0},{"count":0.5}],"ratio":0.0,"text":"count"}"#
        );
    }

    /// The JSON of a metadatum with every variant, structured and duplicate
    /// keys, and an integer outside the `i64` range.
    #[test]
    fn metadatum_json_keeps_its_output() {
        let json: serde_json::Value = mixed_metadatum().into_model().unwrap();

        assert_eq!(
            serde_json::to_string(&json).unwrap(),
            r#"{"-18446744073709551616":"huge key","0x6e616d65":"-18446744073709551616","0xff00":"0xff00","7":{"y":[],"z":-3},"a":[1,"x","0x6f6b"],"array":"array key","b":"second","map":"map key"}"#
        );
    }

    /// The converter frees what it does not keep: the JSON of a structured key
    /// and the value that a repeated key replaces. Both hold many nesting
    /// levels here.
    #[test]
    fn metadatum_json_frees_the_parts_it_drops() {
        use pallas::codec::utils::KeyValuePairs;

        let text = |x: &str| alonzo::Metadatum::Text(x.to_string());
        let int = |x: i64| alonzo::Metadatum::Int(x.into());
        let metadatum = alonzo::Metadatum::Map(KeyValuePairs::Def(vec![
            (nested_metadatum(100_000), int(1)),
            (text("a"), nested_metadatum(100_000)),
            (text("a"), int(2)),
        ]));

        let json = metadatum_to_json(&metadatum);
        assert_eq!(json, serde_json::json!({"array": 1, "a": 2}));

        // pallas frees the metadatum itself, which is outside this test
        std::mem::forget(metadatum);
    }

    #[test]
    fn redeemer_fee_charges_ceiled_price() {
        let units = ExUnits {
            mem: 10,
            steps: 100,
        };

        let prices = ExUnitPrices {
            mem_price: alonzo::RationalNumber {
                numerator: 577,
                denominator: 10_000,
            },
            step_price: alonzo::RationalNumber {
                numerator: 721,
                denominator: 10_000_000,
            },
        };

        // 10 * 577/10000 + 100 * 721/10000000 = 0.584... — the fee rounds up
        assert_eq!(redeemer_fee(&units, &prices).expect("fee"), 1);
    }

    fn asset_utxo_output(datum: Option<PlutusData>) -> Vec<u8> {
        use pallas::codec::utils::{CborWrap, KeepRaw};
        use pallas::ledger::primitives::conway::{PostAlonzoTransactionOutput, Value};

        let output = PostAlonzoTransactionOutput {
            address: vec![0x60; 29].into(),
            value: Value::Coin(1_000_000),
            datum_option: datum
                .map(|datum| KeepRaw::from(DatumOption::Data(CborWrap(KeepRaw::from(datum))))),
            script_ref: None,
        };

        minicbor::to_vec(&output).unwrap()
    }

    /// The asset UTxO model carries the block height and time and decodes the
    /// inline datum into JSON next to its CBOR.
    #[test]
    fn asset_utxo_model_exposes_block_position_and_datum_json() {
        use pallas::ledger::traverse::Era;

        let datum = PlutusData::BigInt(pallas::ledger::primitives::BigInt::Int(42.into()));
        let bytes = asset_utxo_output(Some(datum));
        let output = MultiEraOutput::decode(Era::Conway, &bytes).unwrap();

        let builder = UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 3, output)
            .with_block_data(BlockRefMeta {
                slot: 100,
                hash: Hash::from([0x11; 32]),
                height: 7,
                tx_hash: Hash::from([0xaa; 32]),
                tx_index: 2,
            })
            .with_block_time(1_700_000_000);

        let model: AssetUtxoContentInner = builder.into_model().unwrap();

        assert_eq!(model.tx_hash, Hash::from([0xaa; 32]).to_string());
        assert_eq!(model.output_index, 3);
        assert_eq!(model.block, Hash::from([0x11; 32]).to_string());
        assert_eq!(model.block_height, 7);
        assert_eq!(model.block_time, 1_700_000_000);
        assert_eq!(model.inline_datum.as_deref(), Some("182a"));
        assert_eq!(
            model.inline_datum_json,
            Some(serde_json::json!({ "int": 42 }))
        );
        assert!(model.data_hash.is_some());
        assert_eq!(model.reference_script_hash, None);
    }

    /// An output whose creating block the archive no longer holds is still a
    /// row, its block fields left empty, as on the address listing.
    #[test]
    fn asset_utxo_model_without_block_data_leaves_block_fields_empty() {
        use pallas::ledger::traverse::Era;

        let bytes = asset_utxo_output(None);
        let output = MultiEraOutput::decode(Era::Conway, &bytes).unwrap();
        let builder = UtxoOutputModelBuilder::from_output(Hash::from([0xaa; 32]), 0, output);

        let model: AssetUtxoContentInner = builder.into_model().unwrap();
        assert_eq!(model.tx_hash, Hash::from([0xaa; 32]).to_string());
        assert_eq!(model.block, "");
        assert_eq!(model.block_height, 0);
        assert_eq!(model.block_time, 0);
    }

    /// Datum integers keep their value in JSON: exact across the `i64` and
    /// `u64` ranges, a negative bignum read as -1 minus its magnitude, and the
    /// nearest float only past `u64`.
    #[test]
    fn plutus_data_integers_keep_their_value_in_json() {
        use pallas::ledger::primitives::{BigInt as PlutusInt, BoundedBytes, Int};

        let json = |x: PlutusInt| {
            PlutusDataWrapper(PlutusData::BigInt(x))
                .as_value()
                .unwrap()
                .to_string()
        };
        let int = |x: i128| PlutusInt::Int(Int::try_from(x).unwrap());
        let bytes = |x: Vec<u8>| BoundedBytes::from(x);

        assert_eq!(json(int(42)), r#"{"int":42}"#);
        assert_eq!(json(int(-42)), r#"{"int":-42}"#);
        assert_eq!(
            json(int(9_223_372_036_854_775_808)),
            r#"{"int":9223372036854775808}"#
        );
        assert_eq!(
            json(int(u64::MAX as i128)),
            r#"{"int":18446744073709551615}"#
        );
        assert_eq!(
            json(int(i64::MIN as i128)),
            r#"{"int":-9223372036854775808}"#
        );

        // tag 2 and tag 3 bignums
        assert_eq!(
            json(PlutusInt::BigUInt(bytes(vec![0x80, 0, 0, 0, 0, 0, 0, 0]))),
            r#"{"int":9223372036854775808}"#
        );
        assert_eq!(
            json(PlutusInt::BigNInt(bytes(vec![0x80]))),
            r#"{"int":-129}"#
        );
        assert_eq!(
            json(PlutusInt::BigNInt(bytes(vec![
                0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
            ]))),
            r#"{"int":-9223372036854775808}"#
        );

        // past `u64` only a float holds it
        let past_u64 = json(PlutusInt::BigUInt(bytes(vec![1, 0, 0, 0, 0, 0, 0, 0, 0])));
        assert_eq!(past_u64, r#"{"int":1.8446744073709552e+19}"#);
    }
}
