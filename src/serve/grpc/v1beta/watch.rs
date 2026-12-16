use futures_core::Stream;
use futures_util::{pin_mut, StreamExt};
use pallas::interop::utxorpc::v1beta::{self as interop, spec as u5c};
use pallas::interop::utxorpc::LedgerContext;
use pallas::{
    interop::utxorpc::v1beta::spec::watch::any_chain_tx_pattern::Chain,
    ledger::{addresses::Address, traverse::MultiEraBlock},
};
use std::pin::Pin;
use tonic::{Request, Response, Status};

use crate::prelude::*;
use crate::serve::grpc::block_ledger::BlockLedger;
use crate::serve::grpc::convert::chain_stream_status;
use crate::serve::grpc::stream::ChainStream;

fn outputs_match_address(
    pattern: &u5c::cardano::AddressPattern,
    outputs: &[u5c::cardano::TxOutput],
) -> bool {
    let exact_matches = pattern.exact_address.is_empty()
        || outputs.iter().any(|o| o.address == pattern.exact_address);

    let delegation_matches = pattern.delegation_part.is_empty()
        || outputs.iter().any(|o| {
            let addr = Address::from_bytes(&o.address).unwrap();
            match addr {
                Address::Shelley(s) => s.delegation().to_vec().eq(&pattern.delegation_part),
                _ => false,
            }
        });
    let payment_matches = pattern.payment_part.is_empty()
        || outputs.iter().any(|o| {
            let addr = Address::from_bytes(&o.address).unwrap();
            match addr {
                Address::Shelley(s) => s.payment().to_vec().eq(&pattern.payment_part),
                _ => false,
            }
        });

    exact_matches && delegation_matches && payment_matches
}

fn outputs_match_asset(
    asset_pattern: &u5c::cardano::AssetPattern,
    outputs: &[u5c::cardano::TxOutput],
) -> bool {
    outputs
        .iter()
        .any(|o| matches_asset(asset_pattern, &o.assets))
}

fn matches_asset(
    asset_pattern: &u5c::cardano::AssetPattern,
    assets: &[u5c::cardano::Multiasset],
) -> bool {
    assets.iter().any(|ma| {
        if !asset_pattern.policy_id.is_empty() && asset_pattern.policy_id.ne(&ma.policy_id) {
            return false;
        }
        if asset_pattern.asset_name.is_empty() {
            return true;
        }
        ma.assets
            .iter()
            .any(|ma| asset_pattern.asset_name.eq(&ma.name))
    })
}

fn matches_output(
    pattern: &u5c::cardano::TxOutputPattern,
    outputs: &[u5c::cardano::TxOutput],
) -> bool {
    let address_match = pattern
        .address
        .as_ref()
        .is_none_or(|addr_pattern| outputs_match_address(addr_pattern, outputs));

    let asset_match = pattern
        .asset
        .as_ref()
        .is_none_or(|asset_pattern| outputs_match_asset(asset_pattern, outputs));

    address_match && asset_match
}

fn credential_hash_eq(cred: &u5c::cardano::StakeCredential, hash: &[u8]) -> bool {
    use u5c::cardano::stake_credential::StakeCredential as SC;
    match &cred.stake_credential {
        Some(SC::AddrKeyHash(h) | SC::ScriptHash(h)) => h == hash,
        None => false,
    }
}

fn drep_hash_eq(drep: &u5c::cardano::DRep, hash: &[u8]) -> bool {
    use u5c::cardano::d_rep::Drep;
    match &drep.drep {
        Some(Drep::AddrKeyHash(h) | Drep::ScriptHash(h)) => h == hash,
        _ => false,
    }
}

fn matches_stake_credential_pattern(
    pattern: &u5c::cardano::StakeCredential,
    actual: &u5c::cardano::StakeCredential,
) -> bool {
    pattern.stake_credential.is_none() || pattern.stake_credential == actual.stake_credential
}

fn cert_involves_stake_credential(
    cert: &u5c::cardano::certificate::Certificate,
    hash: &[u8],
) -> bool {
    use u5c::cardano::certificate::Certificate as C;
    match cert {
        C::StakeRegistration(c) | C::StakeDeregistration(c) => credential_hash_eq(c, hash),
        C::StakeDelegation(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::RegCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::UnregCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::VoteDelegCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::StakeVoteDelegCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::StakeRegDelegCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::VoteRegDelegCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::StakeVoteRegDelegCert(c) => c
            .stake_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::AuthCommitteeHotCert(c) => {
            c.committee_cold_credential
                .as_ref()
                .is_some_and(|sc| credential_hash_eq(sc, hash))
                || c.committee_hot_credential
                    .as_ref()
                    .is_some_and(|sc| credential_hash_eq(sc, hash))
        }
        C::ResignCommitteeColdCert(c) => c
            .committee_cold_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::RegDrepCert(c) => c
            .drep_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::UnregDrepCert(c) => c
            .drep_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::UpdateDrepCert(c) => c
            .drep_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::MirCert(c) => c.to.iter().any(|t| {
            t.stake_credential
                .as_ref()
                .is_some_and(|sc| credential_hash_eq(sc, hash))
        }),
        _ => false,
    }
}

fn cert_involves_pool(cert: &u5c::cardano::certificate::Certificate, hash: &[u8]) -> bool {
    use u5c::cardano::certificate::Certificate as C;
    match cert {
        C::StakeDelegation(c) => c.pool_keyhash == hash,
        C::PoolRegistration(c) => c.operator == hash,
        C::PoolRetirement(c) => c.pool_keyhash == hash,
        C::StakeVoteDelegCert(c) => c.pool_keyhash == hash,
        C::StakeRegDelegCert(c) => c.pool_keyhash == hash,
        C::StakeVoteRegDelegCert(c) => c.pool_keyhash == hash,
        _ => false,
    }
}

fn cert_involves_drep(cert: &u5c::cardano::certificate::Certificate, hash: &[u8]) -> bool {
    use u5c::cardano::certificate::Certificate as C;
    match cert {
        C::VoteDelegCert(c) => c.drep.as_ref().is_some_and(|d| drep_hash_eq(d, hash)),
        C::StakeVoteDelegCert(c) => c.drep.as_ref().is_some_and(|d| drep_hash_eq(d, hash)),
        C::VoteRegDelegCert(c) => c.drep.as_ref().is_some_and(|d| drep_hash_eq(d, hash)),
        C::StakeVoteRegDelegCert(c) => c.drep.as_ref().is_some_and(|d| drep_hash_eq(d, hash)),
        C::RegDrepCert(c) => c
            .drep_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::UnregDrepCert(c) => c
            .drep_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        C::UpdateDrepCert(c) => c
            .drep_credential
            .as_ref()
            .is_some_and(|sc| credential_hash_eq(sc, hash)),
        _ => false,
    }
}

fn matches_certificate_pattern(
    pattern: &u5c::cardano::CertificatePattern,
    certs: &[u5c::cardano::Certificate],
) -> bool {
    use u5c::cardano::certificate::Certificate as Cert;
    use u5c::cardano::certificate_pattern::CertificateType;

    let Some(ref cert_type) = pattern.certificate_type else {
        return true;
    };

    certs.iter().any(|cert| {
        let Some(ref c) = cert.certificate else {
            return false;
        };

        match cert_type {
            CertificateType::StakeRegistration(pat) => {
                matches!(c, Cert::StakeRegistration(cred) if matches_stake_credential_pattern(pat, cred))
            }
            CertificateType::StakeDeregistration(pat) => {
                matches!(c, Cert::StakeDeregistration(cred) if matches_stake_credential_pattern(pat, cred))
            }
            CertificateType::StakeDelegation(pat) => {
                if let Cert::StakeDelegation(deleg) = c {
                    let cred_match = pat.stake_credential.as_ref().is_none_or(|p| {
                        deleg
                            .stake_credential
                            .as_ref()
                            .is_some_and(|a| matches_stake_credential_pattern(p, a))
                    });
                    let pool_match =
                        pat.pool_keyhash.is_empty() || pat.pool_keyhash == deleg.pool_keyhash;
                    cred_match && pool_match
                } else {
                    false
                }
            }
            CertificateType::PoolRegistration(pat) => {
                if let Cert::PoolRegistration(reg) = c {
                    let operator_match = pat.operator.is_empty() || pat.operator == reg.operator;
                    let pool_match =
                        pat.pool_keyhash.is_empty() || pat.pool_keyhash == reg.operator;
                    operator_match && pool_match
                } else {
                    false
                }
            }
            CertificateType::PoolRetirement(pat) => {
                if let Cert::PoolRetirement(ret) = c {
                    let pool_match =
                        pat.pool_keyhash.is_empty() || pat.pool_keyhash == ret.pool_keyhash;
                    let epoch_match = pat.epoch == 0 || pat.epoch == ret.epoch;
                    pool_match && epoch_match
                } else {
                    false
                }
            }
            CertificateType::AnyStakeCredential(hash) => {
                cert_involves_stake_credential(c, hash)
            }
            CertificateType::AnyPoolKeyhash(hash) => cert_involves_pool(c, hash),
            CertificateType::AnyDrep(hash) => cert_involves_drep(c, hash),
        }
    })
}

fn matches_cardano_pattern(tx_pattern: &u5c::cardano::TxPattern, tx: &u5c::cardano::Tx) -> bool {
    let has_address_match = tx_pattern.has_address.as_ref().is_none_or(|addr_pattern| {
        let outputs: Vec<_> = tx.outputs.to_vec();
        let inputs: Vec<_> = tx
            .inputs
            .iter()
            .filter_map(|x| x.as_output.as_ref().cloned())
            .collect();

        outputs_match_address(addr_pattern, &inputs)
            || outputs_match_address(addr_pattern, &outputs)
    });

    let consumes_match = tx_pattern.consumes.as_ref().is_none_or(|out_pattern| {
        let inputs: Vec<_> = tx
            .inputs
            .iter()
            .filter_map(|x| x.as_output.as_ref().cloned())
            .collect();
        matches_output(out_pattern, &inputs)
    });

    let mints_asset_match = tx_pattern
        .mints_asset
        .as_ref()
        .is_none_or(|asset_pattern| matches_asset(asset_pattern, &tx.mint));

    let moves_asset_match = tx_pattern.moves_asset.as_ref().is_none_or(|asset_pattern| {
        let inputs: Vec<_> = tx
            .inputs
            .iter()
            .filter_map(|x| x.as_output.as_ref().cloned())
            .collect();
        outputs_match_asset(asset_pattern, &inputs)
            || outputs_match_asset(asset_pattern, &tx.outputs)
    });

    let produces_match = tx_pattern
        .produces
        .as_ref()
        .is_none_or(|out_pattern| matches_output(out_pattern, &tx.outputs));

    let has_certificate_match = tx_pattern
        .has_certificate
        .as_ref()
        .is_none_or(|cert_pattern| matches_certificate_pattern(cert_pattern, &tx.certificates));

    has_address_match
        && consumes_match
        && mints_asset_match
        && moves_asset_match
        && produces_match
        && has_certificate_match
}

fn matches_chain(chain: &Chain, tx: &u5c::cardano::Tx) -> bool {
    match chain {
        Chain::Cardano(tx_pattern) => matches_cardano_pattern(tx_pattern, tx),
    }
}

pub(in crate::serve::grpc) fn apply_predicate(
    predicate: &u5c::watch::TxPredicate,
    tx: &u5c::cardano::Tx,
) -> bool {
    let tx_matches = predicate
        .r#match
        .as_ref()
        .and_then(|pattern| pattern.chain.as_ref())
        .is_none_or(|chain| matches_chain(chain, tx));

    let not_clause = predicate.not.iter().any(|p| apply_predicate(p, tx));

    let and_clause = predicate.all_of.iter().all(|p| apply_predicate(p, tx));

    let or_clause =
        predicate.any_of.is_empty() || predicate.any_of.iter().any(|p| apply_predicate(p, tx));

    tx_matches && !not_clause && and_clause && or_clause
}

/// Whether the predicate reads what a transaction's inputs resolve to.
fn needs_inputs(predicate: &u5c::watch::TxPredicate) -> bool {
    let own = predicate
        .r#match
        .as_ref()
        .and_then(|pattern| pattern.chain.as_ref())
        .is_some_and(|Chain::Cardano(tx)| {
            tx.has_address.is_some() || tx.consumes.is_some() || tx.moves_asset.is_some()
        });

    let mut nested = [&predicate.not, &predicate.all_of, &predicate.any_of]
        .into_iter()
        .flatten();

    own || nested.any(needs_inputs)
}

fn block_mapper(ledger: BlockLedger) -> interop::Mapper<BlockLedger> {
    interop::Mapper::new(ledger).omit_absent_datums()
}

/// What one chain event sends: a response per matching transaction, or at most
/// an idle one.
#[derive(Default)]
pub(in crate::serve::grpc) struct EventResponses {
    idle: Option<u5c::watch::BlockRef>,
    undo: bool,
    txs: Vec<u5c::cardano::Tx>,
    /// The mapped block every matching transaction carries.
    block: Option<u5c::watch::AnyChainBlock>,
}

impl EventResponses {
    /// The matches of one block, mapped once. Inputs are resolved only when the
    /// predicate reads them or a match sends them.
    fn matching<L: LedgerContext>(
        ledger: &L,
        raw: &RawBlock,
        block: &MultiEraBlock,
        predicate: Option<&u5c::watch::TxPredicate>,
    ) -> Self {
        if let Some(predicate) = predicate.filter(|x| !needs_inputs(x)) {
            let mapper = block_mapper(BlockLedger::default());

            if !block
                .txs()
                .iter()
                .any(|tx| apply_predicate(predicate, &mapper.map_tx(tx)))
            {
                return Self::default();
            }
        }

        let mapped = block_mapper(BlockLedger::resolve(ledger, block)).map_block(block);

        let txs: Vec<_> = mapped
            .body
            .iter()
            .flat_map(|body| &body.tx)
            .filter(|tx| predicate.is_none_or(|predicate| apply_predicate(predicate, tx)))
            .cloned()
            .collect();

        if txs.is_empty() {
            return Self::default();
        }

        Self {
            txs,
            block: Some(u5c::watch::AnyChainBlock {
                native_bytes: raw.to_vec().into(),
                chain: Some(u5c::watch::any_chain_block::Chain::Cardano(mapped)),
            }),
            ..Default::default()
        }
    }

    pub(in crate::serve::grpc) fn of<L: LedgerContext>(
        ledger: &L,
        event: &TipEvent,
        predicate: Option<&u5c::watch::TxPredicate>,
    ) -> Result<Self, DomainError> {
        let (raw, undo) = match event {
            TipEvent::Apply(_, raw) => (raw, false),
            TipEvent::Undo(_, raw) => (raw, true),
            // TODO: shouldn't we have a u5c event for origin?
            TipEvent::Mark(..) => return Ok(Self::default()),
        };

        let block = MultiEraBlock::decode(raw).map_err(ArchiveError::from)?;
        let matches = Self::matching(ledger, raw, &block, predicate);

        let idle = (!undo && matches.txs.is_empty()).then(|| u5c::watch::BlockRef {
            slot: block.slot(),
            hash: block.hash().to_vec().into(),
            height: block.number(),
        });

        Ok(Self {
            idle,
            undo,
            ..matches
        })
    }

    /// The responses in order, each built as it is asked for: every one carries
    /// a copy of the whole block.
    pub(in crate::serve::grpc) fn into_responses(
        self,
    ) -> impl Iterator<Item = u5c::watch::WatchTxResponse> {
        use u5c::watch::watch_tx_response::Action;

        let wrap = if self.undo {
            Action::Undo
        } else {
            Action::Apply
        };
        let block = self.block;

        let matches = self.txs.into_iter().map(move |tx| {
            wrap(u5c::watch::AnyChainTx {
                chain: Some(u5c::watch::any_chain_tx::Chain::Cardano(tx)),
                block: block.clone(),
            })
        });

        self.idle
            .map(Action::Idle)
            .into_iter()
            .chain(matches)
            .map(|action| u5c::watch::WatchTxResponse {
                action: Some(action),
            })
    }
}

pub struct WatchServiceImpl<D, C>
where
    D: Domain + LedgerContext,
    C: CancelToken,
{
    domain: D,
    cancel: C,
}

impl<D, C> WatchServiceImpl<D, C>
where
    D: Domain + LedgerContext,
    C: CancelToken,
{
    pub fn new(domain: D, cancel: C) -> Self {
        Self { domain, cancel }
    }
}

#[async_trait::async_trait]
impl<D, C> u5c::watch::watch_service_server::WatchService for WatchServiceImpl<D, C>
where
    D: Domain + LedgerContext,
    C: CancelToken,
{
    type WatchTxStream = Pin<
        Box<dyn Stream<Item = Result<u5c::watch::WatchTxResponse, tonic::Status>> + Send + 'static>,
    >;

    async fn watch_tx(
        &self,
        request: Request<u5c::watch::WatchTxRequest>,
    ) -> Result<Response<Self::WatchTxStream>, Status> {
        let inner_req = request.into_inner();

        let intersect = inner_req
            .intersect
            .iter()
            .map(|x| ChainPoint::Specific(x.slot, x.hash.to_vec().as_slice().into()))
            .collect::<Vec<ChainPoint>>();

        let predicate = inner_req.predicate;

        let events = ChainStream::start(
            self.domain.clone(),
            intersect.clone(),
            self.cancel.clone(),
            move |domain, event| EventResponses::of(domain, &event, predicate.as_ref()),
        )
        .await
        .map_err(|e| chain_stream_status("failed to start chain stream", &e))?
        .ok_or_else(|| {
            Status::not_found(format!(
                "none of the requested points intersect with local history: {intersect:?}"
            ))
        })?;

        let stream = async_stream::try_stream! {
            pin_mut!(events);

            while let Some(event) = events.next().await {
                let event = event.map_err(|e| chain_stream_status("chain stream failed", &e))?;

                for (sent, response) in event.into_responses().enumerate() {
                    // Copying and encoding one response is a block's work, so
                    // the worker is given back between two of them.
                    if sent > 0 {
                        tokio::task::yield_now().await;
                    }

                    yield response;
                }
            }
        };

        Ok(Response::new(Box::pin(stream)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watch_tx_from(point: &ChainPoint) -> Request<u5c::watch::WatchTxRequest> {
        Request::new(u5c::watch::WatchTxRequest {
            intersect: vec![u5c::watch::BlockRef {
                slot: point.slot(),
                hash: point.hash().unwrap().to_vec().into(),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn watch_tx_tells_the_client_to_retry_when_it_loses_the_overlap() {
        use pallas::interop::utxorpc::v1beta::spec::watch::watch_service_server::WatchService as _;

        let domain = dolos_testing::toy_domain::ToyDomain::new(None, None);
        let chain = crate::serve::grpc::stream::tests::archived_chain(&domain, &[100, 110, 120]);

        let service = WatchServiceImpl::new(domain, crate::serve::CancelTokenImpl::default());

        let response = service
            .watch_tx(watch_tx_from(&chain[0].0))
            .await
            .unwrap()
            .into_inner();

        let items: Vec<_> = response.collect().await;

        assert_eq!(
            items.last().unwrap().as_ref().unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }

    #[tokio::test]
    async fn watch_tx_tells_the_client_to_retry_when_it_starts_without_overlap() {
        use pallas::interop::utxorpc::v1beta::spec::watch::watch_service_server::WatchService as _;

        let domain = dolos_testing::toy_domain::ToyDomain::new(None, None);
        let chain = crate::serve::grpc::stream::tests::archived_chain(&domain, &[100]);

        let service = WatchServiceImpl::new(domain, crate::serve::CancelTokenImpl::default());

        let status = match service.watch_tx(watch_tx_from(&chain[0].0)).await {
            Ok(_) => panic!("expected the start to fail"),
            Err(status) => status,
        };

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }
    use pallas::ledger::traverse::MultiEraTx;

    // Real mainnet tx
    // 9f8de76622a4474cc8386a85cceffd62c2bf762a004941972546d635490ec465
    // Contains: StakeRegistration + StakeDelegation to
    // pool1398lzhvtaa0hgz305d2jz4urfkwkkt66yv476wqe6att2f7dphh
    const DELEGATION_TX_CBOR: &str = "84a500d901028182582012e3d7a496de1939bc681a662884b1668f77cf1660dbc57b0aa84b1c264bd3b700018182583901376a4625c82451cc13a265b0f362ee24f85d2054158257c0fcdb7b6a493e5224dc0f58895a75ac89911186ef7e853edc65108e2fdaccb0211a59257118021a0002aa69031a0a390ad604d901028282008200581c493e5224dc0f58895a75ac89911186ef7e853edc65108e2fdaccb02183028200581c493e5224dc0f58895a75ac89911186ef7e853edc65108e2fdaccb021581c894ff15d8bef5f740a2fa3552157834d9d6b2f5a232bed3819d756b5a100d9010282825820341834b6cbf8c7c524e9c0238b23a934c9bdc4e2c4ba5c4c2b96fb4431e4455c5840e0ebed89ba8f273098b323cae468759a7f3aafca03b7de8bdb95fd8d2cadcd8f98c691729be59ad3a80ab0011463ccf36195864944da59365ebfa4d3141e8e0982582056a47150e2fa8164a59985a05a935a464917a818647f072fe7a7238d772d7d7558401a9de51c89274147107fdc3fdb261ce9f995e3d5f131ee891a1c240f1c585b9e0b714b8c261cd1cf88e394ab0054a84c8e679fdf0a3d9587c7417f8ece94bd0ef5f6";
    const STAKE_CRED: &str = "493e5224dc0f58895a75ac89911186ef7e853edc65108e2fdaccb021";
    const POOL_HASH: &str = "894ff15d8bef5f740a2fa3552157834d9d6b2f5a232bed3819d756b5";

    fn decoded_tx() -> u5c::cardano::Tx {
        let domain = dolos_testing::toy_domain::ToyDomain::new(None, None);
        let mapper = interop::Mapper::new(domain);
        let cbor = hex::decode(DELEGATION_TX_CBOR).unwrap();
        let multi_era_tx = MultiEraTx::decode(&cbor).unwrap();
        mapper.map_tx(&multi_era_tx)
    }

    fn stake_cred_bytes() -> Vec<u8> {
        hex::decode(STAKE_CRED).unwrap()
    }

    fn pool_hash_bytes() -> Vec<u8> {
        hex::decode(POOL_HASH).unwrap()
    }

    fn make_stake_credential(hash: Vec<u8>) -> u5c::cardano::StakeCredential {
        u5c::cardano::StakeCredential {
            stake_credential: Some(
                u5c::cardano::stake_credential::StakeCredential::AddrKeyHash(hash.into()),
            ),
        }
    }

    #[test]
    fn real_tx_contains_expected_certificates() {
        let tx = decoded_tx();
        assert_eq!(tx.certificates.len(), 2);

        let cert0 = tx.certificates[0].certificate.as_ref().unwrap();
        assert!(matches!(
            cert0,
            u5c::cardano::certificate::Certificate::StakeRegistration(_)
        ));

        let cert1 = tx.certificates[1].certificate.as_ref().unwrap();
        match cert1 {
            u5c::cardano::certificate::Certificate::StakeDelegation(deleg) => {
                assert_eq!(deleg.pool_keyhash.as_ref(), pool_hash_bytes().as_slice());
                let cred = deleg.stake_credential.as_ref().unwrap();
                assert!(matches!(
                    &cred.stake_credential,
                    Some(u5c::cardano::stake_credential::StakeCredential::AddrKeyHash(h))
                        if h.as_ref() == stake_cred_bytes().as_slice()
                ));
            }
            other => panic!("expected StakeDelegation, got {other:?}"),
        }
    }

    #[test]
    fn matches_delegation_to_specific_pool() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::StakeDelegation(
                    u5c::cardano::StakeDelegationPattern {
                        stake_credential: None,
                        pool_keyhash: pool_hash_bytes().into(),
                    },
                ),
            ),
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn matches_delegation_from_specific_wallet() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::StakeDelegation(
                    u5c::cardano::StakeDelegationPattern {
                        stake_credential: Some(make_stake_credential(stake_cred_bytes())),
                        pool_keyhash: Default::default(),
                    },
                ),
            ),
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn matches_delegation_with_both_credential_and_pool() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::StakeDelegation(
                    u5c::cardano::StakeDelegationPattern {
                        stake_credential: Some(make_stake_credential(stake_cred_bytes())),
                        pool_keyhash: pool_hash_bytes().into(),
                    },
                ),
            ),
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn rejects_delegation_to_wrong_pool() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::StakeDelegation(
                    u5c::cardano::StakeDelegationPattern {
                        stake_credential: None,
                        pool_keyhash: vec![0xaa; 28].into(),
                    },
                ),
            ),
        };
        assert!(!matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn matches_stake_registration_in_same_tx() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::StakeRegistration(
                    make_stake_credential(stake_cred_bytes()),
                ),
            ),
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn any_pool_keyhash_matches_delegation() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::AnyPoolKeyhash(
                    pool_hash_bytes().into(),
                ),
            ),
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn any_stake_credential_matches_registration_and_delegation() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: Some(
                u5c::cardano::certificate_pattern::CertificateType::AnyStakeCredential(
                    stake_cred_bytes().into(),
                ),
            ),
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn empty_certificate_pattern_matches_all() {
        let tx = decoded_tx();
        let pattern = u5c::cardano::CertificatePattern {
            certificate_type: None,
        };
        assert!(matches_certificate_pattern(&pattern, &tx.certificates));
    }

    #[test]
    fn cardano_pattern_with_certificate_filter() {
        let tx = decoded_tx();
        let tx_pattern = u5c::cardano::TxPattern {
            has_certificate: Some(u5c::cardano::CertificatePattern {
                certificate_type: Some(
                    u5c::cardano::certificate_pattern::CertificateType::StakeDelegation(
                        u5c::cardano::StakeDelegationPattern {
                            stake_credential: None,
                            pool_keyhash: pool_hash_bytes().into(),
                        },
                    ),
                ),
            }),
            ..Default::default()
        };
        assert!(matches_cardano_pattern(&tx_pattern, &tx));
    }
}
