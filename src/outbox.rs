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
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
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

    /// Whether the client has taken every event sent so far.
    fn all_taken(&self) -> bool {
        match &lock(&self.shared).state {
            State::Open(events) => events.is_empty(),
            State::Ended(_) => true,
        }
    }

    /// End a call whose parse is over: say `status` once the client has made
    /// room for it, and wait until the client has everything or has gone.
    ///
    /// What it has not read by `deadline` is dropped. So is what stands before
    /// a `status` when the client takes nothing for `stall`, as it is while
    /// the parse runs. A whole book without a deadline waits for its client.
    ///
    /// `events` is the last sender. The stream ends well once it is gone.
    pub(crate) async fn see_out(
        mut self,
        events: mpsc::Sender<Message>,
        status: Option<Status>,
        deadline: Option<Instant>,
        stall: Duration,
    ) {
        let whole = status.is_none();
        // Out here, because it must outlive the cut: `select!` drops the
        // future that lost first, and a reader that looks in between would
        // take a stream without senders for a book that ended well.
        let mut events = Some(events);
        let out_of_time = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        let read_to_the_end = async {
            if let (Some(status), Some(events)) = (status, &events) {
                // A client that has gone needs no status. One that is there
                // must get it, or a cut-off book would end like a whole one.
                let sent = events.send(Err(status.clone()));
                if tokio::time::timeout(stall, sent).await.is_err() {
                    self.cut(status);
                }
            }
            drop(events.take());
            // Nothing is ever sent; the error is the news.
            let _ = (&mut self.open).await;
        };
        tokio::select! {
            biased;
            () = out_of_time => {
                // Every event is out, so only the end of the stream is
                // missing, which comes with the last sender.
                let sent = whole || events.is_none();
                if !(sent && self.all_taken()) {
                    self.cut(Status::deadline_exceeded(
                        "the call's deadline passed before the client had read the whole book",
                    ));
                }
            }
            () = read_to_the_end => {}
        }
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

    /// Longer than any test takes, in real time.
    const STALL: Duration = Duration::from_secs(30);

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
        let (stream, cutter) = outbox(rx);
        tx.send(event()).await.expect("room");
        drop(stream);
        assert!(tx.is_closed());
        cutter.see_out(tx, None, None, STALL).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_reads_late_still_gets_the_status() {
        let (tx, rx) = mpsc::channel(1);
        let (mut stream, cutter) = outbox(rx);
        tx.send(event()).await.expect("room for one event");
        let late = Status::deadline_exceeded("cut short");
        let ending = tokio::spawn(cutter.see_out(tx, Some(late), None, STALL));
        tokio::time::sleep(STALL / 2).await;
        assert!(stream.next().await.expect("the event").is_ok());
        let last = stream.next().await.expect("not a clean end");
        assert_eq!(last.expect_err("the status").code(), Code::DeadlineExceeded);
        assert!(stream.next().await.is_none());
        drop(stream);
        ending.await.expect("no panic");
    }

    /// Nothing else would end the wait for a client that stays and never reads.
    #[tokio::test(start_paused = true)]
    async fn a_failed_call_that_nobody_reads_keeps_only_its_status() {
        let (tx, rx) = mpsc::channel(1);
        let (mut stream, cutter) = outbox(rx);
        tx.send(event()).await.expect("room for one event");
        let failed = Status::internal("the parse failed");
        let watch = tx.clone();
        let begun = Instant::now();
        let ending = tokio::spawn(cutter.see_out(tx, Some(failed), None, STALL));
        watch.closed().await;
        assert_eq!(begun.elapsed(), STALL, "the event was dropped then");
        let last = stream.next().await.expect("not a clean end");
        assert_eq!(last.expect_err("the status").code(), Code::Internal);
        assert!(stream.next().await.is_none());
        drop(stream);
        ending.await.expect("no panic");
    }

    /// The deadline passes between the last event and the look that would
    /// have found the end, in either order of the two halves.
    #[tokio::test(start_paused = true)]
    async fn a_book_that_was_read_whole_in_time_ends_well() {
        for wait in [Duration::ZERO, Duration::from_secs(1)] {
            let (tx, rx) = mpsc::channel(4);
            let (mut stream, cutter) = outbox(rx);
            tx.send(event()).await.expect("room");
            assert!(stream.next().await.expect("the event").is_ok());
            let deadline = Some(Instant::now() + wait);
            cutter.see_out(tx, None, deadline, STALL).await;
            assert!(stream.next().await.is_none(), "after {wait:?}");
        }
    }

    /// An error is never taken for a book that was read whole.
    #[tokio::test(start_paused = true)]
    async fn a_failed_call_out_of_time_does_not_end_well() {
        let (tx, rx) = mpsc::channel(4);
        let (mut stream, cutter) = outbox(rx);
        let failed = Status::internal("the parse failed");
        cutter
            .see_out(tx, Some(failed), Some(Instant::now()), STALL)
            .await;
        assert!(stream.next().await.expect("not a clean end").is_err());
    }

    /// The reader here looks all the time, as one on another core may at the
    /// moment the deadline passes.
    #[tokio::test]
    async fn a_reader_never_sees_a_cut_book_end_well() {
        let passed = Instant::now();
        tokio::time::sleep(Duration::from_millis(20)).await;
        for round in 0..2000 {
            let (tx, rx) = mpsc::channel(1);
            let (mut stream, cutter) = outbox(rx);
            let (ready, begin) = oneshot::channel();
            let reader = std::thread::spawn(move || {
                let mut context = Context::from_waker(Waker::noop());
                ready.send(()).expect("the test waits");
                loop {
                    if let Poll::Ready(end) = Pin::new(&mut stream).poll_next(&mut context) {
                        return end;
                    }
                }
            });
            begin.await.expect("the reader runs");
            let status = Status::internal("the parse failed");
            cutter.see_out(tx, Some(status), Some(passed), STALL).await;
            let end = reader.join().expect("no panic");
            assert!(matches!(end, Some(Err(_))), "round {round}: {end:?}");
        }
    }
}
