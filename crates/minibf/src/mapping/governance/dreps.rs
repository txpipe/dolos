use crate::{
    error::Error,
    mapping::{bech32, bech32_drep, stake_cred_to_address, IntoModel, DREP_HRP},
};
use std::collections::BTreeMap;

use axum::http::StatusCode;
use blockfrost_openapi::models::{drep_delegators_inner::DrepDelegatorsInner, Drep, DrepsInner};
use dolos_cardano::{
    model::{DRepKey, DRepState},
    pallas_extras, ChainSummary, PParamsSet,
};
use dolos_core::BlockSlot;
use pallas::ledger::{
    addresses::Network,
    primitives::{conway::DRep, Epoch, StakeCredential},
};

pub const DREP_ALWAYS_ABSTAIN: &str = "drep_always_abstain";
pub const DREP_ALWAYS_NO_CONFIDENCE: &str = "drep_always_no_confidence";

#[derive(Debug, PartialEq, Eq)]
pub struct ParsedDRep {
    pub drep_id: String,
    pub encoded: Vec<u8>,
    pub is_legacy: bool,
    pub is_special: bool,
}

impl ParsedDRep {
    fn special(drep_id: &str, key: u8) -> Self {
        Self {
            drep_id: drep_id.to_string(),
            encoded: vec![key],
            is_legacy: false,
            is_special: true,
        }
    }

    fn cip129(drep_id: &str, encoded: Vec<u8>) -> Self {
        Self {
            drep_id: drep_id.to_string(),
            encoded,
            is_legacy: false,
            is_special: false,
        }
    }

    fn legacy(drep_id: String, hash: Vec<u8>, prefix: u8) -> Self {
        Self {
            drep_id,
            encoded: [vec![prefix], hash].concat(),
            is_legacy: true,
            is_special: false,
        }
    }
}

pub fn parse_drep_id(drep_id: &str) -> Result<ParsedDRep, Error> {
    match drep_id {
        DREP_ALWAYS_ABSTAIN => Ok(ParsedDRep::special(drep_id, 0)),
        DREP_ALWAYS_NO_CONFIDENCE => Ok(ParsedDRep::special(drep_id, 1)),
        drep_id => {
            let (hrp, payload) = bech32::decode(drep_id).map_err(|_| Error::InvalidDRepId)?;

            match (hrp.as_str(), payload.len()) {
                ("drep", 29) => {
                    let header_byte = payload.first().ok_or(Error::InvalidDRepId)?;

                    // CIP-129 defines exactly two DRep headers: 0x22 (key
                    // hash) and 0x23 (script hash); credential values 0 and 1
                    // are reserved. Blockfrost rejects everything else.
                    let valid_headers = [
                        pallas_extras::DREP_KEY_PREFIX,
                        pallas_extras::DREP_SCRIPT_PREFIX,
                    ];

                    if !valid_headers.contains(header_byte) {
                        return Err(Error::InvalidDRepId);
                    }

                    Ok(ParsedDRep::cip129(drep_id, payload))
                }
                ("drep", 28) => Ok(ParsedDRep::legacy(
                    drep_id.to_string(),
                    payload,
                    pallas_extras::DREP_KEY_PREFIX,
                )),
                // Blockfrost accepts only the `drep` and `drep_script`
                // prefixes; `drep_vkh` gets 400 there, so it gets 400 here.
                ("drep_script", 28) => Ok(ParsedDRep::legacy(
                    bech32(DREP_HRP, &payload).map_err(|_| Error::InvalidDRepId)?,
                    payload,
                    pallas_extras::DREP_SCRIPT_PREFIX,
                )),
                _ => Err(Error::InvalidDRepId),
            }
        }
    }
}

/// Blockfrost's `retired` flag: the latest lifecycle certificate is an
/// unregistration, down to the certificate order within a transaction, as
/// db-sync orders them. The stamps name no certificate, so when both share a
/// transaction the deposit breaks the tie the way the epoch boundary does: an
/// unregistration refunds it, a registration takes one. Zero-deposit devnets
/// degrade at this tie. Special DReps never hold a `registered_at`, so they
/// never read as retired.
pub fn drep_is_retired(state: &DRepState) -> bool {
    let same_tx = state.registered_at.is_some() && state.registered_at == state.unregistered_at;

    state.is_unregistered() || (same_tx && state.deposit == 0)
}

/// Blockfrost's `expired` flag.
///
/// Blockfrost derives this in SQL from the epoch of the DRep's latest
/// registration or vote: `registered AND current_epoch - last_active_epoch >
/// drep_activity`. A DRep that has neither registered nor voted has no such
/// epoch, and SQL's `NULL > n` sends that row to the `ELSE FALSE` arm, so
/// Blockfrost never reports one as expired — which is why the `None` case
/// here answers `false` rather than falling back to anything.
///
/// Deliberately *not* read off the ledger expiry dolos keeps in
/// [`DRepState::expiry`] and `expired`. That value is the Haskell ledger's
/// own, dormancy credit and all, and it is what the epoch boundary rules on;
/// Blockfrost's flag is a db-sync heuristic that knows nothing of either.
/// The two part company exactly on the DReps that were never registered:
/// the ledger expires them, Blockfrost does not. Serving the ledger value
/// here disagreed with live Blockfrost on 13 of the first 3000 preview
/// DReps, all of them never-registered vote-delegation targets, so the
/// endpoint keeps Blockfrost's rule and the ledger keeps its own.
pub fn drep_is_expired(
    state: &DRepState,
    chain: &ChainSummary,
    tip: BlockSlot,
    pparams: &PParamsSet,
) -> bool {
    if drep_is_retired(state) {
        return false;
    }

    let last_active_epoch = state.last_active_slot.map(|x| chain.slot_epoch(x).0);
    let inactivity_period = pparams.drep_inactivity_period().unwrap_or_default();
    let expiring_epoch = last_active_epoch.map(|x| x + inactivity_period);
    let (current_epoch, _) = chain.slot_epoch(tip);

    expiring_epoch
        .map(|expiration| expiration < current_epoch)
        .unwrap_or(false)
}

/// Blockfrost's `amount`: the DRep's entry in the last completed
/// distribution, `GovState.prev_distr`, which the newest `drep-epochs` rows
/// hold too. `distr` is partial while a boundary's shards run. A DRep
/// registered after that boundary has no entry, so it serves 0, as does one
/// that unregistered. The special DReps serve their entries.
pub fn drep_amount(
    identifier: &DRep,
    state: Option<&DRepState>,
    distribution: &BTreeMap<DRep, u64>,
) -> u64 {
    if state.is_some_and(drep_is_retired) {
        return 0;
    }

    distribution.get(identifier).copied().unwrap_or_default()
}

pub struct DrepModelBuilder<'a> {
    pub drep_id: String,
    pub drep_id_encoded: Vec<u8>,
    pub is_legacy: bool,
    pub is_special: bool,
    pub state: Option<DRepState>,
    /// See [`drep_amount`].
    pub amount: u64,
    pub pparams: &'a PParamsSet,
    pub chain: &'a ChainSummary,
    pub tip: BlockSlot,
}

impl<'a> DrepModelBuilder<'a> {
    fn first_active_epoch(&self) -> Option<Epoch> {
        if self.is_special {
            return None;
        }

        if self.state.as_ref().map(drep_is_retired).unwrap_or(true) {
            return None;
        }

        self.state
            .as_ref()?
            .registered_at
            .map(|x| self.chain.slot_epoch(x.0).0)
    }

    fn last_active_epoch(&self) -> Option<Epoch> {
        if self.is_special {
            return None;
        }

        self.state
            .as_ref()?
            .last_active_slot
            .map(|x| self.chain.slot_epoch(x).0)
    }

    fn is_drep_expired(&self) -> bool {
        if self.is_special {
            return false;
        }

        self.state
            .as_ref()
            .map(|state| drep_is_expired(state, self.chain, self.tip, self.pparams))
            .unwrap_or(false)
    }

    fn is_drep_retired(&self) -> bool {
        if self.is_special {
            return false;
        }

        self.state.as_ref().map(drep_is_retired).unwrap_or(false)
    }

    fn is_drep_active(&self) -> bool {
        !self.is_drep_retired()
    }

    fn hex_value(&self) -> String {
        if self.is_special {
            "".to_string()
        } else if self.is_legacy {
            hex::encode(&self.drep_id_encoded[1..])
        } else {
            hex::encode(&self.drep_id_encoded)
        }
    }
}

impl<'a> IntoModel<Drep> for DrepModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<Drep, StatusCode> {
        let out = Drep {
            drep_id: self.drep_id.clone(),
            hex: self.hex_value(),
            amount: self.amount.to_string(),
            active: self.is_drep_active(),
            active_epoch: self.first_active_epoch().map(|x| x as i32),
            has_script: pallas_extras::drep_id_is_script(&self.drep_id_encoded),
            retired: self.is_drep_retired(),
            expired: self.is_drep_expired(),
            last_active_epoch: self.last_active_epoch().map(|x| x as i32),
        };

        Ok(out)
    }
}

impl<'a> IntoModel<DrepsInner> for DrepModelBuilder<'a> {
    type SortKey = ();

    fn into_model(self) -> Result<DrepsInner, StatusCode> {
        let out = DrepsInner {
            drep_id: self.drep_id.clone(),
            hex: self.hex_value(),
            amount: self.amount.to_string(),
            has_script: pallas_extras::drep_id_is_script(&self.drep_id_encoded),
            retired: self.is_drep_retired(),
            expired: self.is_drep_expired(),
            last_active_epoch: self.last_active_epoch().map(|x| x as i32),
            // off-chain metadata is fetched and attached by the caller
            metadata: None,
        };

        Ok(out)
    }
}

/// A listed DRep. `state` is its ledger row, which a DRep only a vote
/// delegation named does not have: it lists neither retired nor expired.
pub fn drep_list_item(
    identifier: DRep,
    state: Option<DRepState>,
    amount: u64,
    pparams: &PParamsSet,
    chain: &ChainSummary,
    tip: BlockSlot,
) -> Result<DrepsInner, StatusCode> {
    let drep_id = bech32_drep(&identifier)?;
    let drep_id_encoded = dolos_core::keys::encode(&DRepKey::from(&identifier)).to_vec();
    let is_special = matches!(identifier, DRep::Abstain | DRep::NoConfidence);

    let builder = DrepModelBuilder {
        drep_id,
        drep_id_encoded,
        is_legacy: false,
        is_special,
        state,
        amount,
        pparams,
        chain,
        tip,
    };

    builder.into_model()
}

pub struct DrepDelegatorModelBuilder {
    pub delegator: StakeCredential,
    pub live_stake: u64,
    pub network: Network,
}

impl IntoModel<DrepDelegatorsInner> for DrepDelegatorModelBuilder {
    type SortKey = ();

    fn into_model(self) -> Result<DrepDelegatorsInner, StatusCode> {
        let address = stake_cred_to_address(&self.delegator, self.network)
            .to_bech32()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(DrepDelegatorsInner {
            address,
            amount: self.live_stake.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bech32::{Bech32, Hrp};

    fn encode_id(hrp: &str, payload: &[u8]) -> String {
        let hrp = Hrp::parse_unchecked(hrp);
        bech32::encode::<Bech32>(hrp, payload).expect("failed to encode bech32 id")
    }

    #[test]
    fn drep_is_retired_follows_same_tx_certificate_order() {
        use dolos_cardano::{DRepExpiry, DRepRegistration, DRepUnRegistration};
        use dolos_core::EntityDelta as _;

        let drep = DRep::Key([7u8; 28].into());

        let replay = |certs: &[bool]| {
            let mut entity = None;
            DRepRegistration::new(drep.clone(), 10, 0, 500, DRepExpiry::new(30, 1))
                .apply(&mut entity);

            // one tx, its certificates in order: `true` registers
            for registers in certs {
                if *registers {
                    DRepRegistration::new(drep.clone(), 20, 1, 500, DRepExpiry::new(30, 1))
                        .apply(&mut entity);
                } else {
                    DRepUnRegistration::new(drep.clone(), 20, 1).apply(&mut entity);
                }
            }

            entity.unwrap()
        };

        assert!(drep_is_retired(&replay(&[false])));
        assert!(!drep_is_retired(&replay(&[true])));
        assert!(drep_is_retired(&replay(&[true, false])));
        assert!(!drep_is_retired(&replay(&[false, true])));
    }

    /// Blockfrost's `COALESCE(drep_distr.amount, 0)` over the distribution of
    /// the current epoch, the last one completed.
    #[test]
    fn drep_amount_is_the_completed_distribution_entry() {
        use dolos_cardano::DRepExpiry;

        let registered = DRep::Key([1u8; 28].into());
        let absent = DRep::Key([2u8; 28].into());
        let unregistered = DRep::Key([3u8; 28].into());

        let distribution = BTreeMap::from([
            (registered.clone(), 300),
            (unregistered.clone(), 200),
            (DRep::Abstain, 40),
            (DRep::NoConfidence, 50),
        ]);

        let row = |drep: &DRep, unregistered_at| {
            let mut state = DRepState::new(drep.clone(), DRepExpiry::new(30, 1));
            state.registered_at = Some((10, 0));
            state.unregistered_at = unregistered_at;
            state.deposit = 500;
            state
        };

        let amount = |drep: &DRep, state: Option<DRepState>| {
            drep_amount(drep, state.as_ref(), &distribution)
        };

        assert_eq!(amount(&registered, Some(row(&registered, None))), 300);

        // registered after the distribution's boundary: none of its deposit
        assert_eq!(amount(&absent, Some(row(&absent, None))), 0);

        // unregistered since the boundary that still counted it
        assert_eq!(
            amount(&unregistered, Some(row(&unregistered, Some((20, 0))))),
            0
        );

        assert_eq!(amount(&DRep::Abstain, None), 40);
        assert_eq!(amount(&DRep::NoConfidence, None), 50);
    }

    #[test]
    fn parse_drep_id_special_cases() {
        assert_eq!(
            parse_drep_id(DREP_ALWAYS_ABSTAIN).ok(),
            Some(ParsedDRep::special(DREP_ALWAYS_ABSTAIN, 0))
        );

        assert_eq!(
            parse_drep_id(DREP_ALWAYS_NO_CONFIDENCE).ok(),
            Some(ParsedDRep::special(DREP_ALWAYS_NO_CONFIDENCE, 1))
        );
    }

    #[test]
    fn parse_drep_id_cip105_key() {
        let hash = vec![7u8; 28];
        let drep_id = encode_id("drep", &hash);

        assert_eq!(
            parse_drep_id(&drep_id).ok(),
            Some(ParsedDRep::legacy(
                drep_id.clone(),
                hash,
                pallas_extras::DREP_KEY_PREFIX,
            ))
        );
    }

    #[test]
    fn parse_drep_id_normalizes_script() {
        let hash = vec![7u8; 28];
        let cip105 = encode_id("drep", &hash);

        assert_eq!(
            parse_drep_id(&encode_id("drep_script", &hash)).ok(),
            Some(ParsedDRep::legacy(
                cip105,
                hash,
                pallas_extras::DREP_SCRIPT_PREFIX,
            ))
        );
    }

    #[test]
    fn parse_drep_id_cip129_accepts_only_key_and_script_headers() {
        let hash = vec![7u8; 28];

        for header in [
            pallas_extras::DREP_KEY_PREFIX,
            pallas_extras::DREP_SCRIPT_PREFIX,
        ] {
            let payload = [vec![header], hash.clone()].concat();
            assert!(parse_drep_id(&encode_id("drep", &payload)).is_ok());
        }

        // upper nibble matches, credential nibble is reserved or invalid
        for header in [0x20u8, 0x21, 0x24, 0x2f] {
            let payload = [vec![header], hash.clone()].concat();
            assert!(matches!(
                parse_drep_id(&encode_id("drep", &payload)),
                Err(Error::InvalidDRepId)
            ));
        }
    }

    #[test]
    fn parse_drep_id_rejects_malformed_ids() {
        // not bech32
        assert!(parse_drep_id("not-a-drep").is_err());
        // wrong hrp
        assert!(parse_drep_id(&encode_id("pool", &[7u8; 28])).is_err());
        // Blockfrost does not accept the drep_vkh prefix
        assert!(parse_drep_id(&encode_id("drep_vkh", &[7u8; 28])).is_err());
        // wrong payload
        assert!(parse_drep_id(&encode_id("drep", &[7u8; 27])).is_err());
        assert!(parse_drep_id(&encode_id("drep", &[7u8; 30])).is_err());
        assert!(parse_drep_id(&encode_id("drep_script", &[7u8; 29])).is_err());
    }

    #[test]
    fn parse_drep_id_rejects_hex_id() {
        // Blockfrost decodes a DRep id as bech32 and does no other check.
        // As a result, both the CIP-129 and the legacy hex forms are a 400,
        // never a lookup.
        let cip129 = [vec![pallas_extras::DREP_KEY_PREFIX], vec![7u8; 28]].concat();
        assert!(matches!(
            parse_drep_id(&hex::encode(&cip129)),
            Err(Error::InvalidDRepId)
        ));
        assert!(matches!(
            parse_drep_id(&hex::encode([7u8; 28])),
            Err(Error::InvalidDRepId)
        ));
    }

    #[test]
    fn parse_drep_id_rejects_invalid_cip129_header() {
        // 0x20 has the DRep high nibble. 0x20 is not a DRep key or script header.
        let mut payload = vec![0x20u8];
        payload.extend_from_slice(&[7u8; 28]);

        let bech32_id = bech32(bech32::Hrp::parse("drep").unwrap(), &payload)
            .expect("failed to encode drep id");

        assert!(matches!(
            parse_drep_id(&bech32_id),
            Err(Error::InvalidDRepId)
        ));
    }
}
