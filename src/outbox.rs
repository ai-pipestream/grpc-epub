// SPDX-License-Identifier: Apache-2.0

//! The response stream of a parse, which can be ended from the server's side.
//!
//! A client that keeps a call open and reads nothing keeps its unread events
//! in memory, up to [`crate::service`]'s bound for one call. The parse slot is
//! given back without them, so many such calls would hold memory that no limit
//! counts. Once a call has run out of time nobody waits for its events, and
//! [`Cutter::cut`] drops them and leaves only the status.

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use tokio::sync::{mpsc, oneshot};
use tokio_stream::Stream;
use tonic::Status;

use crate::proto::v1 as pb;

/// What a response stream carries.
pub(crate) type Message = Result<pb::ParseEpubResponse, Status>;

/// Where the next message comes from.
enum State {
    /// From the parse.
    Open(mpsc::Receiver<Message>),
    /// Nowhere: at most this status is left to say.
    Ended(Option<Status>),
}

struct Shared {
    state: State,
    /// The task to wake when the state changes under it.
    waker: Option<Waker>,
}

/// Nothing here can panic with the lock held and leave the state half changed.
fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The response stream. tonic drops it when the call is over.
pub struct Outbox {
    shared: Arc<Mutex<Shared>>,
    /// Dropped with the stream, which tells the [`Cutter`].
    _open: oneshot::Sender<()>,
}

/// The server's hold on an [`Outbox`].
pub(crate) struct Cutter {
    shared: Arc<Mutex<Shared>>,
    open: oneshot::Receiver<()>,
}

/// A stream of what `events` receives.
pub(crate) fn outbox(events: mpsc::Receiver<Message>) -> (Outbox, Cutter) {
    let shared = Arc::new(Mutex::new(Shared {
        state: State::Open(events),
        waker: None,
    }));
    let (open, closed) = oneshot::channel();
    let cutter = Cutter {
        shared: Arc::clone(&shared),
        open: closed,
    };
    (
        Outbox {
            shared,
            _open: open,
        },
        cutter,
    )
}

/// Put the stream in its last state, and hand back what it held so that it is
/// dropped without the lock.
fn end(shared: &Mutex<Shared>, status: Option<Status>) -> Option<(State, Option<Waker>)> {
    let mut shared = lock(shared);
    if matches!(shared.state, State::Ended(_)) {
        return None;
    }
    let old = std::mem::replace(&mut shared.state, State::Ended(status));
    Some((old, shared.waker.take()))
}

impl Cutter {
    /// Drop the events the client has not taken and end the stream with
    /// `status`. A stream that has ended already stays as it is.
    pub(crate) fn cut(&self, status: Status) {
        if let Some((events, waker)) = end(&self.shared, Some(status)) {
            drop(events);
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Wait until the call is over and its stream dropped.
    pub(crate) async fn closed(&mut self) {
        // Nothing is ever sent; the error is the news.
        let _ = (&mut self.open).await;
    }
}

impl Stream for Outbox {
    type Item = Message;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Message>> {
        let mut shared = lock(&self.shared);
        let next = match &mut shared.state {
            State::Open(events) => events.poll_recv(cx),
            State::Ended(status) => return Poll::Ready(status.take().map(Err)),
        };
        match next {
            Poll::Pending => match &mut shared.waker {
                Some(waker) => waker.clone_from(cx.waker()),
                none => *none = Some(cx.waker().clone()),
            },
            Poll::Ready(None) => shared.state = State::Ended(None),
            Poll::Ready(Some(_)) => {}
        }
        next
    }
}

/// A client that hangs up closes the channel, which is how the parse learns
/// of it, although the [`Cutter`] is still there.
impl Drop for Outbox {
    fn drop(&mut self) {
        drop(end(&self.shared, None));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt;
    use tonic::Code;

    fn event() -> Message {
        Ok(pb::ParseEpubResponse::default())
    }

    #[tokio::test]
    async fn a_cut_stream_drops_its_events_and_says_why() {
        let (tx, rx) = mpsc::channel(4);
        let (mut stream, cutter) = outbox(rx);
        for _ in 0..3 {
            tx.send(event()).await.expect("room");
        }
        assert!(stream.next().await.expect("the first event").is_ok());
        cutter.cut(Status::deadline_exceeded("late"));
        // The receiver is gone, and what it held with it.
        assert!(tx.is_closed());
        cutter.cut(Status::internal("the first end counts"));
        let last = stream.next().await.expect("the status");
        assert_eq!(last.expect_err("the status").code(), Code::DeadlineExceeded);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn a_reader_that_waits_hears_of_the_cut() {
        let (_tx, rx) = mpsc::channel(4);
        let (mut stream, cutter) = outbox(rx);
        let reader = tokio::spawn(async move { stream.next().await });
        tokio::task::yield_now().await;
        cutter.cut(Status::deadline_exceeded("late"));
        let last = tokio::time::timeout(std::time::Duration::from_secs(20), reader)
            .await
            .expect("the reader was not woken")
            .expect("no panic");
        assert!(last.expect("the status").is_err());
    }

    #[tokio::test]
    async fn a_stream_that_ended_well_is_not_cut() {
        let (tx, rx) = mpsc::channel(4);
        let (mut stream, cutter) = outbox(rx);
        tx.send(event()).await.expect("room");
        drop(tx);
        assert!(stream.next().await.expect("the event").is_ok());
        assert!(stream.next().await.is_none());
        cutter.cut(Status::deadline_exceeded("late"));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn a_dropped_stream_closes_the_channel_and_tells_the_cutter() {
        let (tx, rx) = mpsc::channel(4);
        let (stream, mut cutter) = outbox(rx);
        tx.send(event()).await.expect("room");
        drop(stream);
        assert!(tx.is_closed());
        cutter.closed().await;
    }
}
