use futures_core::Stream;
use futures_util::TryStreamExt as _;
use itertools::Itertools;
use pallas::interop::utxorpc::v1alpha as interop;
use pallas::interop::utxorpc::v1alpha::spec::sync::BlockRef;
use pallas::interop::utxorpc::v1alpha::{spec as u5c, Mapper};
use pallas::interop::utxorpc::LedgerContext;
use pallas::ledger::traverse::MultiEraBlock;
use std::pin::Pin;
use tonic::{Request, Response, Status};

use crate::prelude::*;
use crate::serve::grpc::block_ledger::{slot_timestamp_ms, BlockLedger};
use crate::serve::grpc::convert::chain_stream_status;
use crate::serve::grpc::masking::BlockMask;
use crate::serve::grpc::stream::ChainStream;

const MAX_DUMP_HISTORY_ITEMS: u32 = 100;

fn u5c_to_chain_point(block_ref: u5c::sync::BlockRef) -> Result<ChainPoint, Status> {
    Ok(ChainPoint::Specific(
        block_ref.slot,
        crate::serve::grpc::convert::bytes_to_hash32(&block_ref.hash)?,
    ))
}

fn raw_to_anychain<C: LedgerContext>(
    mapper: &Mapper<C>,
    body: &BlockBody,
    mask: BlockMask,
) -> u5c::sync::AnyChainBlock {
    u5c::sync::AnyChainBlock {
        native_bytes: if mask.native_bytes {
            body.to_vec().into()
        } else {
            Default::default()
        },
        chain: if mask.chain {
            u5c::sync::any_chain_block::Chain::Cardano(mapper.map_block_cbor(body)).into()
        } else {
            None
        },
    }
}

fn raw_to_blockref<C: LedgerContext>(
    mapper: &Mapper<C>,
    body: &BlockBody,
) -> Option<u5c::sync::BlockRef> {
    let block = mapper.map_block_cbor(body);
    let header = block.header?;

    Some(u5c::sync::BlockRef {
        slot: header.slot,
        hash: header.hash,
        height: header.height,
        timestamp: block.timestamp,
    })
}

fn point_to_blockref(point: &ChainPoint, timestamp: u64) -> u5c::sync::BlockRef {
    BlockRef {
        hash: point.hash().map(|h| h.to_vec()).unwrap_or_default().into(),
        slot: point.slot(),
        timestamp,
        ..Default::default()
    }
}

/// A block as `mask` asks for it, and a reference to it, from one decode and
/// at most one mapping.
fn map_event_block<L: LedgerContext>(
    ledger: &L,
    body: &BlockBody,
    mask: BlockMask,
) -> Result<(u5c::sync::AnyChainBlock, u5c::sync::BlockRef), DomainError> {
    let block = MultiEraBlock::decode(body).map_err(ArchiveError::from)?;

    let mapped = mask.chain.then(|| {
        Mapper::new(BlockLedger::resolve(ledger, &block))
            .omit_absent_datums()
            .map_block(&block)
    });

    let block_ref = BlockRef {
        slot: block.slot(),
        hash: block.hash().to_vec().into(),
        height: block.number(),
        timestamp: match &mapped {
            Some(mapped) => mapped.timestamp,
            None => slot_timestamp_ms(ledger, block.slot()),
        },
    };

    let any_chain = u5c::sync::AnyChainBlock {
        native_bytes: if mask.native_bytes {
            body.to_vec().into()
        } else {
            Default::default()
        },
        chain: mapped.map(u5c::sync::any_chain_block::Chain::Cardano),
    };

    Ok((any_chain, block_ref))
}

pub(in crate::serve::grpc) fn tip_event_to_response<L: LedgerContext>(
    ledger: &L,
    event: &TipEvent,
    mask: BlockMask,
) -> Result<u5c::sync::FollowTipResponse, DomainError> {
    use u5c::sync::follow_tip_response::Action;

    let (action, tip) = match event {
        TipEvent::Apply(_, body) => {
            let (block, block_ref) = map_event_block(ledger, body, mask)?;
            (Action::Apply(block), Some(block_ref))
        }
        TipEvent::Undo(_, body) => {
            let (block, _) = map_event_block(ledger, body, mask)?;
            // TODO: we don't have easy access to the new tip here
            (Action::Undo(block), None)
        }
        TipEvent::Mark(x) => {
            // TODO: we don't have the timestamp here
            let block_ref = point_to_blockref(x, 0);
            (Action::Reset(block_ref.clone()), Some(block_ref))
        }
    };

    Ok(u5c::sync::FollowTipResponse {
        action: Some(action),
        tip,
    })
}

pub struct SyncServiceImpl<D, C>
where
    D: Domain + LedgerContext,
    C: CancelToken,
{
    domain: D,
    mapper: interop::Mapper<D>,
    cancel: C,
}

impl<D, C> SyncServiceImpl<D, C>
where
    D: Domain + LedgerContext,
    C: CancelToken,
{
    pub fn new(domain: D, cancel: C) -> Self {
        let mapper = Mapper::new(domain.clone()).omit_absent_datums();

        Self {
            domain,
            mapper,
            cancel,
        }
    }
}

#[async_trait::async_trait]
impl<D, C> u5c::sync::sync_service_server::SyncService for SyncServiceImpl<D, C>
where
    D: Domain + LedgerContext,
    C: CancelToken,
{
    type FollowTipStream =
        Pin<Box<dyn Stream<Item = Result<u5c::sync::FollowTipResponse, Status>> + Send + 'static>>;

    async fn fetch_block(
        &self,
        request: Request<u5c::sync::FetchBlockRequest>,
    ) -> Result<Response<u5c::sync::FetchBlockResponse>, Status> {
        let message = request.into_inner();

        let mask = BlockMask::from_paths(
            message
                .field_mask
                .as_ref()
                .map(|m| m.paths.as_slice())
                .unwrap_or_default(),
        );

        let query = dolos_core::AsyncQueryFacade::new(self.domain.clone());

        let mut out = Vec::new();
        for br in message.r#ref.iter() {
            let mut body: Option<BlockBody> = None;

            if !br.hash.is_empty() {
                body = query
                    .block_by_hash(br.hash.to_vec())
                    .await
                    .map_err(|_| Status::internal("Failed to query chain service."))?;
            }

            if body.is_none() && br.height != 0 {
                body = query
                    .block_by_number(br.height)
                    .await
                    .map_err(|_| Status::internal("Failed to query chain service."))?;
            }

            if body.is_none() && br.slot != 0 {
                body = query
                    .block_by_slot(br.slot)
                    .await
                    .map_err(|_| Status::internal("Failed to query chain service."))?;
            }

            let Some(body) = body else {
                return Err(Status::not_found(format!("Failed to find block: {br:?}")));
            };

            out.push(raw_to_anychain(&self.mapper, &body, mask));
        }

        let response = u5c::sync::FetchBlockResponse { block: out };

        Ok(Response::new(response))
    }

    async fn dump_history(
        &self,
        request: Request<u5c::sync::DumpHistoryRequest>,
    ) -> Result<Response<u5c::sync::DumpHistoryResponse>, Status> {
        let msg = request.into_inner();

        let mask = BlockMask::from_paths(
            msg.field_mask
                .as_ref()
                .map(|m| m.paths.as_slice())
                .unwrap_or_default(),
        );

        let mut from = None;

        if let Some(ref br) = msg.start_token {
            let mut slot: Option<u64> = None;

            if !br.hash.is_empty() {
                slot = self
                    .domain
                    .archive()
                    .slot_by_block_hash(&br.hash)
                    .map_err(|_| Status::internal("Failed to query chain service."))?;
            }

            if slot.is_none() && br.height != 0 {
                slot = self
                    .domain
                    .archive()
                    .slot_by_block_number(br.height)
                    .map_err(|_| Status::internal("Failed to query chain service."))?;
            }

            if slot.is_none() && br.slot != 0 {
                slot = Some(br.slot);
            }

            from = match slot {
                Some(s) => Some(s),
                None if !br.hash.is_empty() || br.height != 0 || br.slot != 0 => {
                    return Err(Status::not_found(format!(
                        "Failed to find block for start_token: {br:?}"
                    )));
                }
                None => None,
            };
        }

        if msg.max_items > MAX_DUMP_HISTORY_ITEMS {
            return Err(Status::invalid_argument(format!(
                "max_items must be less than or equal to {MAX_DUMP_HISTORY_ITEMS}"
            )));
        }

        let len = msg.max_items as usize;

        let mut range = self
            .domain
            .archive()
            .get_range(from, None)
            .map_err(|_| Status::internal("cant query archive"))?;

        let items = range
            .by_ref()
            .take(len)
            .map(|(_, body)| raw_to_anychain(&self.mapper, &body, mask))
            .collect();

        let next_token = range
            .next()
            .and_then(|(_, body)| raw_to_blockref(&self.mapper, &body));

        let response = u5c::sync::DumpHistoryResponse {
            block: items,
            next_token,
        };

        Ok(Response::new(response))
    }

    async fn follow_tip(
        &self,
        request: Request<u5c::sync::FollowTipRequest>,
    ) -> Result<Response<Self::FollowTipStream>, tonic::Status> {
        let request = request.into_inner();

        let mask = BlockMask::from_paths(
            request
                .field_mask
                .as_ref()
                .map(|m| m.paths.as_slice())
                .unwrap_or_default(),
        );

        let intersect: Vec<_> = request
            .intersect
            .into_iter()
            .map(u5c_to_chain_point)
            .try_collect()?;

        let stream = ChainStream::start(
            self.domain.clone(),
            intersect.clone(),
            self.cancel.clone(),
            move |domain, event| tip_event_to_response(domain, &event, mask),
        )
        .await
        .map_err(|e| chain_stream_status("failed to start chain stream", &e))?
        .ok_or_else(|| {
            Status::not_found(format!(
                "none of the requested points intersect with local history: {intersect:?}"
            ))
        })?
        .map_err(|e| chain_stream_status("chain stream failed", &e));

        Ok(Response::new(Box::pin(stream)))
    }

    async fn read_tip(
        &self,
        _request: tonic::Request<u5c::sync::ReadTipRequest>,
    ) -> std::result::Result<tonic::Response<u5c::sync::ReadTipResponse>, tonic::Status> {
        let (point, _) = self
            .domain
            .wal()
            .find_tip()
            .map_err(|e| Status::internal(format!("Unable to read WAL: {e:?}")))?
            .ok_or(Status::internal("chain has no data."))?;

        let timestamp = self
            .domain
            .get_slot_timestamp(point.slot())
            .map(|s| s * 1000)
            .unwrap_or(0);
        let response = u5c::sync::ReadTipResponse {
            tip: Some(point_to_blockref(&point, timestamp)),
        };

        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use dolos_testing::toy_domain::ToyDomain;
    use futures_util::StreamExt as _;
    use pallas::interop::utxorpc::v1alpha::spec::sync::sync_service_server::SyncService as _;

    use super::*;

    fn follow_tip_from(point: &ChainPoint) -> Request<u5c::sync::FollowTipRequest> {
        Request::new(u5c::sync::FollowTipRequest {
            intersect: vec![u5c::sync::BlockRef {
                slot: point.slot(),
                hash: point.hash().unwrap().to_vec().into(),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn follow_tip_tells_the_client_to_retry_when_it_loses_the_overlap() {
        let domain = ToyDomain::new(None, None);
        let chain = crate::serve::grpc::stream::tests::archived_chain(&domain, &[100, 110, 120]);

        let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());

        let response = service
            .follow_tip(follow_tip_from(&chain[0].0))
            .await
            .unwrap()
            .into_inner();

        let items: Vec<_> = response.collect().await;

        // The intersection and the two archived blocks after it, then the failure.
        assert_eq!(items.len(), 4);
        assert_eq!(
            items.last().unwrap().as_ref().unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }

    #[tokio::test]
    async fn follow_tip_tells_the_client_to_retry_when_it_starts_without_overlap() {
        let domain = ToyDomain::new(None, None);
        let chain = crate::serve::grpc::stream::tests::archived_chain(&domain, &[100]);

        let service = SyncServiceImpl::new(domain, CancelTokenImpl::default());

        let status = match service.follow_tip(follow_tip_from(&chain[0].0)).await {
            Ok(_) => panic!("expected the start to fail"),
            Err(status) => status,
        };

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[tokio::test]
    async fn test_dump_history_pagination() {
        let domain = ToyDomain::new(None, None);
        let cancel = CancelTokenImpl::default();

        let batch = (0..34)
            .map(|i| dolos_testing::blocks::make_conway_block(i).1)
            .collect_vec();

        use dolos_core::ImportExt;
        domain.import_blocks(batch).unwrap();

        let service = SyncServiceImpl::new(domain, cancel);

        let mut start_token = None;

        for _ in 0..3 {
            let request = u5c::sync::DumpHistoryRequest {
                start_token,
                max_items: 10,
                field_mask: None,
            };

            let response = service
                .dump_history(Request::new(request))
                .await
                .unwrap()
                .into_inner();

            assert_eq!(response.block.len(), 10);

            start_token = response.next_token;
        }

        let request = u5c::sync::DumpHistoryRequest {
            start_token,
            max_items: 10,
            field_mask: None,
        };

        let response = service
            .dump_history(Request::new(request))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(response.block.len(), 4);
        assert_eq!(response.next_token, None);
    }

    #[tokio::test]
    async fn dump_history_applies_field_mask() {
        let domain = ToyDomain::new(None, None);
        let cancel = CancelTokenImpl::default();

        let batch = (0..3)
            .map(|i| dolos_testing::blocks::make_conway_block(i).1)
            .collect_vec();

        use dolos_core::ImportExt;
        domain.import_blocks(batch).unwrap();

        let service = SyncServiceImpl::new(domain, cancel);

        let mut request = u5c::sync::DumpHistoryRequest {
            start_token: None,
            max_items: 10,
            field_mask: Some(Default::default()),
        };
        request.field_mask.as_mut().unwrap().paths = vec!["block.native_bytes".to_string()];

        let response = service
            .dump_history(Request::new(request))
            .await
            .unwrap()
            .into_inner();

        assert!(!response.block.is_empty());
        for block in response.block {
            assert!(!block.native_bytes.is_empty());
            assert!(block.chain.is_none());
        }
    }

    #[tokio::test]
    async fn test_dump_history_max_items() {
        let domain = ToyDomain::new(None, None);
        let cancel = CancelTokenImpl::default();

        let service = SyncServiceImpl::new(domain, cancel);

        let request = u5c::sync::DumpHistoryRequest {
            start_token: None,
            max_items: MAX_DUMP_HISTORY_ITEMS + 1,
            field_mask: None,
        };

        let response = service
            .dump_history(Request::new(request))
            .await
            .unwrap_err();

        assert_eq!(response.code(), tonic::Code::InvalidArgument);
    }
}
