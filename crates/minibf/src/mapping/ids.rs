//! The bech32 identifiers Blockfrost answers with (pools, DReps, committee
//! credentials, governance actions, asset fingerprints) and the stake address
//! of a credential.

use axum::http::StatusCode;
use pallas::{
    crypto::hash::Hash,
    ledger::{
        addresses::{Network, StakeAddress, StakePayload},
        primitives::{conway::DRep, StakeCredential},
    },
};

pub const DREP_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("drep");
const POOL_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("pool");
const ASSET_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("asset");
const CALIDUS_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("calidus");
const GOV_ACTION_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("gov_action");
const CC_COLD_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("cc_cold");
const CC_HOT_HRP: bech32::Hrp = bech32::Hrp::parse_unchecked("cc_hot");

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
