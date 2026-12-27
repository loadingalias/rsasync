//! The wait for both of two futures.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

/// Runs two futures at one time in the current task, and gives both outputs.
///
/// Each poll polls the futures that still run, `left` first, and a future drops when it ends. To run
/// three futures, put a `join` in a `join`. The futures can borrow from the task, and a `join` takes
/// only their memory.
///
/// # Example
///
/// ```
/// use core::time::Duration;
///
/// use rsasync::runtime::Runtime;
/// use rsasync::task::{join, sleep};
///
/// let runtime = Runtime::builder().build()?;
/// let name = String::from("rsasync");
/// let (length, slept) = runtime.block_on(async {
///     let sleep = sleep(Duration::from_millis(5))?;
///     Ok::<_, rsasync::task::TimerError>(join(async { name.len() }, sleep).await)
/// })??;
/// assert_eq!((length, slept), (7, Ok(())));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub const fn join<A: Future, B: Future>(left: A, right: B) -> Join<A, B> {
    Join {
        left: Side::Runs(left),
        right: Side::Runs(right),
    }
}

/// The future of [`join`].
#[must_use = "a future does nothing unless you poll it"]
pub struct Join<A: Future, B: Future> {
    left: Side<A>,
    right: Side<B>,
}

opaque!(impl<A: Future, B: Future> Join<A, B>);

impl<A: Future, B: Future> Future for Join<A, B> {
    type Output = (A::Output, B::Output);

    #[expect(unsafe_code, reason = "both sides are pinned with this future")]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: nothing moves a side: a `Join` has no `Drop`, and it is `Unpin` only when both sides are.
        let Self { left, right } = unsafe { self.get_unchecked_mut() };
        // SAFETY: `self` is pinned, and so are its sides.
        let ended = unsafe { (left.poll(cx), right.poll(cx)) };
        let (Some(left), Some(right)) = ended else {
            return Poll::Pending;
        };
        left.take().zip(right.take()).map_or(Poll::Pending, Poll::Ready)
    }
}

/// One future of a [`Join`], or its output until the other future ends.
enum Side<F: Future> {
    Runs(F),
    Ended(Option<F::Output>),
}

impl<F: Future> Side<F> {
    /// Polls the future while it runs. Gives its output when it ended.
    ///
    /// # Safety
    ///
    /// The side is pinned.
    #[expect(unsafe_code, reason = "the future is pinned with its side")]
    unsafe fn poll(&mut self, cx: &mut Context<'_>) -> Option<&mut Option<F::Output>> {
        if let Self::Runs(future) = self
            // SAFETY: the side is pinned, and the end of the future drops it in its place.
            && let Poll::Ready(output) = unsafe { Pin::new_unchecked(future) }.poll(cx)
        {
            *self = Self::Ended(Some(output));
        }
        match self {
            Self::Ended(output) => Some(output),
            Self::Runs(_) => None,
        }
    }
}
