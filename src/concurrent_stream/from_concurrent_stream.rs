use super::{ConcurrentStream, Consumer, ConsumerState, IntoConcurrentStream};
use crate::future::FutureGroup;
#[cfg(all(feature = "alloc", not(feature = "std")))]
use alloc::vec::Vec;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::Pin;
use futures_lite::StreamExt;

/// Conversion from a [`ConcurrentStream`]
#[allow(async_fn_in_trait)]
pub trait FromConcurrentStream<A>: Sized {
    /// Creates a value from a concurrent iterator.
    async fn from_concurrent_stream<T>(iter: T) -> Self
    where
        T: IntoConcurrentStream<Item = A>;
}

impl<T> FromConcurrentStream<T> for Vec<T> {
    async fn from_concurrent_stream<S>(iter: S) -> Self
    where
        S: IntoConcurrentStream<Item = T>,
    {
        let stream = iter.into_co_stream();
        let mut output = Vec::with_capacity(stream.size_hint().1.unwrap_or_default());
        let limit = stream.concurrency_limit();
        stream.drive(VecConsumer::new(limit, &mut output)).await;
        output
    }
}

impl<T, E> FromConcurrentStream<Result<T, E>> for Result<Vec<T>, E> {
    async fn from_concurrent_stream<S>(iter: S) -> Self
    where
        S: IntoConcurrentStream<Item = Result<T, E>>,
    {
        let stream = iter.into_co_stream();
        let mut output = Ok(Vec::with_capacity(stream.size_hint().1.unwrap_or_default()));
        let limit = stream.concurrency_limit();
        stream
            .drive(ResultVecConsumer::new(limit, &mut output))
            .await;
        output
    }
}

// TODO: replace this with a generalized `fold` operation
pub(crate) struct VecConsumer<'a, Fut: Future> {
    group: FutureGroup<Fut>,
    limit: usize,
    output: &'a mut Vec<Fut::Output>,
}

impl<'a, Fut: Future> VecConsumer<'a, Fut> {
    pub(crate) fn new(limit: Option<NonZeroUsize>, output: &'a mut Vec<Fut::Output>) -> Self {
        Self {
            group: FutureGroup::new(),
            limit: limit.map_or(usize::MAX, NonZeroUsize::get),
            output,
        }
    }
}

impl<Item, Fut> Consumer<Item, Fut> for VecConsumer<'_, Fut>
where
    Fut: Future<Output = Item>,
{
    type Output = ();

    async fn send(self: Pin<&mut Self>, future: Fut) -> super::ConsumerState {
        let this = self.get_mut();
        // If we have no space, we're going to provide backpressure until we have space
        while this.group.len() >= this.limit {
            if let Some(item) = this.group.next().await {
                this.output.push(item);
            }
        }
        this.group.insert(future);
        ConsumerState::Continue
    }

    async fn progress(self: Pin<&mut Self>) -> super::ConsumerState {
        let this = self.get_mut();
        while let Some(item) = this.group.next().await {
            this.output.push(item);
        }
        ConsumerState::Empty
    }
    async fn flush(self: Pin<&mut Self>) -> Self::Output {
        let this = self.get_mut();
        while let Some(item) = this.group.next().await {
            this.output.push(item);
        }
    }
}

pub(crate) struct ResultVecConsumer<'a, Fut: Future, T, E> {
    group: FutureGroup<Fut>,
    limit: usize,
    output: &'a mut Result<Vec<T>, E>,
}

impl<'a, Fut: Future, T, E> ResultVecConsumer<'a, Fut, T, E> {
    pub(crate) fn new(limit: Option<NonZeroUsize>, output: &'a mut Result<Vec<T>, E>) -> Self {
        Self {
            group: FutureGroup::new(),
            limit: limit.map_or(usize::MAX, NonZeroUsize::get),
            output,
        }
    }
}

impl<Fut, T, E> Consumer<Result<T, E>, Fut> for ResultVecConsumer<'_, Fut, T, E>
where
    Fut: Future<Output = Result<T, E>>,
{
    type Output = ();

    async fn send(self: Pin<&mut Self>, future: Fut) -> super::ConsumerState {
        let this = self.get_mut();
        let Ok(items) = this.output else {
            return ConsumerState::Break;
        };

        // If we have no space, we're going to provide backpressure until we have space
        while this.group.len() >= this.limit {
            match this.group.next().await {
                Some(Ok(item)) => items.push(item),
                Some(Err(e)) => {
                    *this.output = Err(e);
                    return ConsumerState::Break;
                }
                None => {}
            }
        }
        this.group.insert(future);
        ConsumerState::Continue
    }

    async fn progress(self: Pin<&mut Self>) -> super::ConsumerState {
        let this = self.get_mut();
        let Ok(items) = this.output else {
            return ConsumerState::Break;
        };

        while let Some(item) = this.group.next().await {
            match item {
                Ok(item) => {
                    items.push(item);
                }
                Err(e) => {
                    *this.output = Err(e);
                    return ConsumerState::Break;
                }
            }
        }
        ConsumerState::Empty
    }

    async fn flush(self: Pin<&mut Self>) -> Self::Output {
        self.progress().await;
    }
}

#[cfg(test)]
mod test {
    use crate::prelude::*;
    use core::num::NonZeroUsize;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use futures_lite::{future::yield_now, stream};

    #[test]
    fn collect_respects_limit() {
        futures_lite::future::block_on(async {
            for limit in 1..4 {
                let running = AtomicUsize::new(0);
                let most = AtomicUsize::new(0);
                let work = |n| {
                    let (running, most) = (&running, &most);
                    async move {
                        most.fetch_max(
                            running.fetch_add(1, Ordering::Relaxed) + 1,
                            Ordering::Relaxed,
                        );
                        for _ in 0..10 {
                            yield_now().await;
                        }
                        running.fetch_sub(1, Ordering::Relaxed);
                        n
                    }
                };

                let stream = stream::iter(0..10).co().limit(NonZeroUsize::new(limit));
                let mut v: Vec<_> = stream.map(work).collect().await;
                v.sort();
                assert_eq!(v, (0..10).collect::<Vec<_>>());
                assert_eq!(most.swap(0, Ordering::Relaxed), limit);

                let stream = stream::iter(0..10).co().limit(NonZeroUsize::new(limit));
                let v: Result<Vec<_>, ()> = stream
                    .map(|n| async move { Ok(work(n).await) })
                    .collect()
                    .await;
                assert_eq!(v.unwrap().len(), 10);
                assert_eq!(most.load(Ordering::Relaxed), limit);

                let stream = stream::iter(0..10).co().limit(NonZeroUsize::new(limit));
                let v: Result<Vec<_>, _> = stream
                    .map(|n| async move {
                        if n == 5 {
                            Err(n)
                        } else {
                            Ok(n)
                        }
                    })
                    .collect()
                    .await;
                assert_eq!(v, Err(5));
            }
        });
    }

    #[test]
    fn collect() {
        futures_lite::future::block_on(async {
            let v: Vec<_> = stream::repeat(1).co().take(5).collect().await;
            assert_eq!(v, &[1, 1, 1, 1, 1]);
        });
    }

    #[test]
    fn collect_to_result_ok() {
        futures_lite::future::block_on(async {
            let v: Result<Vec<_>, ()> = stream::repeat(Ok(1)).co().take(5).collect().await;
            assert_eq!(v, Ok(vec![1, 1, 1, 1, 1]));
        });
    }

    #[test]
    fn collect_to_result_err() {
        futures_lite::future::block_on(async {
            let v: Result<Vec<_>, _> = stream::repeat(Err::<u8, _>(()))
                .co()
                .take(5)
                .collect()
                .await;
            assert_eq!(v, Err(()));
        });
    }
}
