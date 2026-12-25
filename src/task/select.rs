//! The wait for the first of two futures.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

/// The output of the future that completed first, from [`select`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum First<A, B> {
    /// The output of the left future.
    Left(A),
    /// The output of the right future.
    Right(B),
}

/// Waits for the first of two futures, and drops the other one.
///
/// Each poll polls `left` first. So put a stop on the left, and a future that can always be ready on
/// the right. To wait for three futures, put a `select` in a `select`. To keep the future that did
/// not complete, pin it with [`pin!`](core::pin::pin), and give its `as_mut()`.
///
/// The futures stay where they are during the wait, so a `select` takes only their memory.
///
/// # Example
///
/// A [`sleep`](super::sleep) on the right is the time limit of the work on the left:
///
/// ```
/// use core::future::{pending, ready};
/// use core::time::Duration;
///
/// use rsasync::runtime::Runtime;
/// use rsasync::task::{First, TimerError, select, sleep};
///
/// async fn reply(work: impl Future<Output = u32>) -> Result<Option<u32>, TimerError> {
///     let First::Left(reply) = select(work, sleep(Duration::from_millis(5))?).await else {
///         return Ok(None);
///     };
///     Ok(Some(reply))
/// }
///
/// let runtime = Runtime::builder().build()?;
/// assert_eq!(runtime.block_on(reply(ready(7)))?, Ok(Some(7)));
/// assert_eq!(runtime.block_on(reply(pending()))?, Ok(None));
/// // Both futures are ready, and the left one gives its output.
/// assert_eq!(runtime.block_on(select(ready(1), ready(2)))?, First::Left(1));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub const fn select<A: Future, B: Future>(left: A, right: B) -> Select<A, B> {
    Select { left, right }
}

/// The future of [`select`].
#[derive(Debug)]
#[must_use = "a future does nothing unless you poll it"]
pub struct Select<A, B> {
    left: A,
    right: B,
}

impl<A: Future, B: Future> Future for Select<A, B> {
    type Output = First<A::Output, B::Output>;

    #[expect(unsafe_code, reason = "both futures are pinned with this one")]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned, and nothing moves a field out of it: it has no `Drop`, and it is
        // `Unpin` only when both futures are.
        let (left, right) = unsafe {
            let Self { left, right } = self.get_unchecked_mut();
            (Pin::new_unchecked(left), Pin::new_unchecked(right))
        };
        if let Poll::Ready(output) = left.poll(cx) {
            return Poll::Ready(First::Left(output));
        }
        right.poll(cx).map(First::Right)
    }
}
