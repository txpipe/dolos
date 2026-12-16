use std::sync::Arc;

use dolos_core::{crawl::ChainCrawler, AsyncQueryFacade};
use futures_core::Stream;
use tracing::warn;

use crate::prelude::*;

/// The next block of the replay, or `None` once it reaches the tip.
fn next_replayed<D: Domain>(
    domain: &D,
    crawler: &mut ChainCrawler<D>,
) -> Result<Option<(ChainPoint, RawBlock)>, DomainError> {
    loop {
        let err = match crawler.next_block() {
            Ok(next) => return Ok(next),
            Err(err) => err,
        };

        // Lost the archive/WAL overlap mid-stream. Re-seek from where we
        // stalled, and report the failure if that doesn't restore it so the
        // client can tell it from an orderly end of stream.
        warn!(%err, "crawler lost its overlap, re-seeking from the last point");

        match ChainCrawler::start(domain, std::slice::from_ref(crawler.last_point()))? {
            Some((next, _)) => *crawler = next,
            None => return Err(err),
        }
    }
}

pub struct ChainStream;

impl ChainStream {
    /// Follow the chain from the first of `intersect` this node knows, or
    /// return `None` when it knows none of them. The stream yields what `map`
    /// makes of each event.
    ///
    /// The store reads and `map` run on the blocking pool, under the domain's
    /// query limiter: one closure per event and one event at a time, so a
    /// stream keeps its order, holds at most one permit and queues for it again
    /// behind every other query. Dropping the stream starts no more of them.
    ///
    /// An error, or a panic in `map`, is the last item of the stream.
    pub async fn start<D, C, T, F>(
        domain: D,
        intersect: Vec<ChainPoint>,
        cancel: C,
        map: F,
    ) -> Result<Option<impl Stream<Item = Result<T, DomainError>> + Send + 'static>, DomainError>
    where
        D: Domain,
        C: CancelToken,
        T: Send + 'static,
        F: Fn(&D, TipEvent) -> Result<T, DomainError> + Send + Sync + 'static,
    {
        let query = AsyncQueryFacade::new(domain);
        let map = Arc::new(map);

        let mapper = map.clone();
        let started = query
            .run_blocking(move |domain| {
                let Some((crawler, point)) = ChainCrawler::start(&domain, &intersect)? else {
                    return Ok(None);
                };
                let mark = mapper(&domain, TipEvent::Mark(point))?;
                Ok(Some((crawler, mark)))
            })
            .await?;

        let Some((mut crawler, mark)) = started else {
            return Ok(None);
        };

        Ok(Some(async_stream::try_stream! {
            yield mark;

            loop {
                let mapper = map.clone();
                let (next, item) = query
                    .run_blocking(move |domain| {
                        let item = next_replayed(&domain, &mut crawler)?
                            .map(|(point, block)| mapper(&domain, TipEvent::Apply(point, block)))
                            .transpose()?;
                        Ok((crawler, item))
                    })
                    .await?;
                crawler = next;

                match item {
                    Some(item) => yield item,
                    None => break,
                }
            }

            loop {
                let event = tokio::select! {
                    _ = cancel.cancelled() => break,
                    event = crawler.next_tip() => event,
                };

                let mapper = map.clone();
                yield query
                    .run_blocking(move |domain| mapper(&domain, event))
                    .await?;
            }
        }))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use dolos_core::{ArchiveStore as _, ArchiveWriter as _};
    use dolos_testing::blocks::make_conway_block;
    use dolos_testing::synthetic::{build_synthetic_blocks, SyntheticBlockConfig};
    use dolos_testing::toy_domain::ToyDomain;
    use futures_util::{pin_mut, StreamExt};
    use pallas::ledger::traverse::MultiEraBlock;
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::serve::CancelTokenImpl;

    /// Blocks at `slots`, written to the archive only, so a crawl runs out of
    /// overlap once it drains them.
    pub(crate) fn archived_chain(domain: &ToyDomain, slots: &[u64]) -> Vec<(ChainPoint, RawBlock)> {
        let chain: Vec<_> = slots.iter().map(|slot| make_conway_block(*slot)).collect();

        let writer = domain.archive().start_writer().unwrap();
        for (point, block) in &chain {
            writer.apply(point, block).unwrap();
        }
        writer.commit().unwrap();

        chain
    }

    fn event_itself(_: &ToyDomain, event: TipEvent) -> Result<TipEvent, DomainError> {
        Ok(event)
    }

    #[tokio::test]
    async fn test_stream_waiting() {
        let domain = ToyDomain::new(None, None);

        for i in 0..=100 {
            let (_, block) = make_conway_block(i * 10);

            use dolos_core::SyncExt;
            domain.roll_forward(block).unwrap();
        }

        let domain2 = domain.clone();
        let background = tokio::spawn(async move {
            for i in 101..=200 {
                let (_, block) = make_conway_block(i * 10);

                use dolos_core::SyncExt;
                domain2.roll_forward(block).unwrap();

                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        });

        let chain_point = make_conway_block(500).0;
        let s = ChainStream::start(
            domain,
            vec![chain_point.clone()],
            CancelTokenImpl(CancellationToken::new()),
            event_itself,
        )
        .await
        .unwrap()
        .expect("intersect point should be found");

        pin_mut!(s);

        let first = s.next().await.unwrap().unwrap();

        assert_eq!(first, TipEvent::Mark(chain_point));

        for i in 51..=200 {
            let evt = timeout(Duration::from_secs(5), s.next())
                .await
                .expect("took too long");
            let value = evt.unwrap().unwrap();

            match value {
                TipEvent::Apply(p, _) => {
                    assert_eq!(p.slot(), i * 10)
                }
                _ => panic!("unexpected log value variant"),
            }
        }

        background.abort();
    }

    #[tokio::test]
    async fn test_stream_unknown_intersect() {
        let domain = ToyDomain::new(None, None);

        for i in 0..=10 {
            let (_, block) = make_conway_block(i * 10);

            use dolos_core::SyncExt;
            domain.roll_forward(block).unwrap();
        }

        // this point was never rolled forward, so the domain can't intersect it.
        let unknown_point = make_conway_block(9999).0;

        let result = ChainStream::start(
            domain,
            vec![unknown_point],
            CancelTokenImpl(CancellationToken::new()),
            event_itself,
        )
        .await;

        assert!(result.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_stream_reports_a_lost_overlap() {
        let domain = ToyDomain::new(None, None);

        let (blocks, _, _) = build_synthetic_blocks(SyntheticBlockConfig::default());

        let writer = domain.archive().start_writer().unwrap();
        for raw in &blocks {
            let block = MultiEraBlock::decode(raw).unwrap();
            let point = ChainPoint::Specific(block.slot(), block.hash());

            writer.apply(&point, raw).unwrap();
        }
        writer.commit().unwrap();

        let first = MultiEraBlock::decode(&blocks[0]).unwrap();
        let start = ChainPoint::Specific(first.slot(), first.hash());

        let s = ChainStream::start(
            domain,
            vec![start.clone()],
            CancelTokenImpl(CancellationToken::new()),
            event_itself,
        )
        .await
        .unwrap()
        .expect("the archive covers the start point");

        pin_mut!(s);

        assert_eq!(s.next().await.unwrap().unwrap(), TipEvent::Mark(start));

        // Every block after the start point arrives once, then the gap is an
        // error rather than a replay or an orderly end of stream.
        for raw in &blocks[1..] {
            match s.next().await.unwrap().unwrap() {
                TipEvent::Apply(_, block) => assert_eq!(&block, raw),
                other => panic!("unexpected event: {other:?}"),
            }
        }

        assert!(matches!(
            s.next().await,
            Some(Err(DomainError::NoOverlap(_)))
        ));
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_stream_reports_a_cursor_gone_from_both_stores() {
        let domain = ToyDomain::new(None, None);
        let chain = archived_chain(&domain, &[100, 110, 120]);

        let s = ChainStream::start(
            domain.clone(),
            vec![chain[0].0.clone()],
            CancelTokenImpl(CancellationToken::new()),
            event_itself,
        )
        .await
        .unwrap()
        .expect("the archive covers the start point");

        pin_mut!(s);

        s.next().await.unwrap().unwrap();
        s.next().await.unwrap().unwrap();
        s.next().await.unwrap().unwrap();

        // Re-seeking finds nothing now, which must not read as reaching the tip.
        domain.archive().truncate_front(&chain[0].0).unwrap();

        assert!(matches!(
            s.next().await,
            Some(Err(DomainError::NoOverlap(120)))
        ));
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn dropping_a_replaying_stream_starts_no_more_work() {
        let domain = ToyDomain::new(None, None);
        let chain = archived_chain(&domain, &(1..=50).map(|x| x * 10).collect::<Vec<_>>());
        let limiter = domain.query_limiter().clone();

        let mapped = Arc::new(AtomicUsize::new(0));
        let counter = mapped.clone();

        let stream = ChainStream::start(
            domain,
            vec![chain[0].0.clone()],
            CancelTokenImpl::default(),
            move |_, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap()
        .expect("the archive covers the start point");

        let mut stream = Box::pin(stream);
        for _ in 0..5 {
            stream.next().await.unwrap().unwrap();
        }

        // Start the sixth and leave, whether or not it has ended by then.
        let _ = futures_util::poll!(stream.next());
        drop(stream);

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(mapped.load(Ordering::SeqCst) <= 6);
        assert_eq!(limiter.in_use(), 0);
    }

    #[tokio::test]
    async fn a_stream_holds_no_permit_between_events() {
        let domain =
            ToyDomain::new(None, None).with_query_limiter(dolos_core::QueryLimiter::new(1));
        let chain = archived_chain(&domain, &[100, 110, 120, 130]);
        let limiter = domain.query_limiter().clone();

        let follow = || {
            ChainStream::start(
                domain.clone(),
                vec![chain[0].0.clone()],
                CancelTokenImpl::default(),
                event_itself,
            )
        };

        let a = follow().await.unwrap().expect("the start point is known");
        let b = follow().await.unwrap().expect("the start point is known");
        pin_mut!(a, b);

        // Two replays and a query share the only permit, none of them done.
        for _ in &chain {
            let event = a.next().await.unwrap().unwrap();
            assert_eq!(limiter.in_use(), 0);

            let query = limiter.run_blocking(|| ());
            timeout(Duration::from_secs(5), query)
                .await
                .expect("a replay under way keeps the permit")
                .unwrap();

            assert_eq!(b.next().await.unwrap().unwrap(), event);
        }
    }

    #[tokio::test]
    async fn a_panic_while_mapping_ends_the_stream_with_an_error() {
        let domain = ToyDomain::new(None, None);
        let chain = archived_chain(&domain, &[100, 110, 120]);

        let stream = ChainStream::start(
            domain,
            vec![chain[0].0.clone()],
            CancelTokenImpl::default(),
            |_, event| match event {
                TipEvent::Mark(_) => Ok(()),
                _ => panic!("a block the mapper can't take"),
            },
        )
        .await
        .unwrap()
        .expect("the archive covers the start point");

        pin_mut!(stream);

        stream.next().await.unwrap().unwrap();

        let err = stream.next().await.unwrap().unwrap_err();
        let status = crate::serve::grpc::convert::chain_stream_status("failed", &err);
        assert_eq!(status.code(), tonic::Code::Internal);

        assert!(stream.next().await.is_none());
    }
}
