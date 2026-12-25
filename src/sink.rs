// SPDX-License-Identifier: Apache-2.0

//! The way out of a parse: the [`Sink`] events leave through, and the ways a
//! call can end.
//!
//! The parse runs on a blocking thread and its client is on the other side of
//! a bounded channel, so this is where the parse learns that the client is
//! slow, has gone, or has stopped waiting because its deadline passed.

use std::cell::RefCell;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::Status;

use crate::document_fold::DocumentFold;
use crate::proto::v1 as pb;

/// How the call ended.
#[derive(Debug)]
pub enum Outcome {
    /// A `status` trailer was delivered. The stream ends cleanly.
    Complete,
    /// The client hung up. Nothing further can be said to it.
    Abandoned,
    /// The client is still there but took nothing for the whole stall
    /// window, so the book was cut short. The call must end with this
    /// DEADLINE_EXCEEDED status: what was buffered is dropped, and a reader
    /// that is slow rather than gone must not then see a clean end.
    Stalled(Box<Status>),
    /// The call must end with this gRPC status.
    Failed(Box<Status>),
}

/// Internal control flow: the client is gone, has stalled, or the call has
/// failed.
pub(crate) enum Abort {
    /// The client hung up.
    Gone,
    /// The client took nothing for the whole stall window.
    Stalled,
    /// The call must end with this status.
    Failed(Box<Status>),
}

impl From<Status> for Abort {
    fn from(status: Status) -> Self {
        Self::Failed(Box::new(status))
    }
}

/// The outbound half of a response stream, usable from a blocking thread.
///
/// Backpressure lives here. The fast path is a non-blocking `try_send`; only a
/// consumer that is genuinely behind reaches the waiting path, and that wait
/// is bounded, because a client that has stopped reading altogether would
/// otherwise pin a blocking-pool thread forever.
///
/// The optional Document fold also lives here, because this is the one place
/// every outbound event passes through: an event that never reaches the client
/// must not reach the projection either (but see [`Sink::leave_out`]), and
/// putting the fold anywhere else
/// would mean remembering to feed it at each `emit` call site.
pub struct Sink {
    /// The channel feeding the tonic response stream.
    tx: mpsc::Sender<Result<pb::ParseEpubResponse, Status>>,
    /// How long to wait on a full channel before giving the call up.
    stall: Duration,
    /// When the caller stops waiting for the call, if it said.
    deadline: Option<Instant>,
    /// The Document projection, present only when the caller asked for one.
    ///
    /// `RefCell` rather than a lock: a parse runs on exactly one blocking
    /// thread, and the whole emission path holds `&Sink`, so this is interior
    /// mutability without contention rather than shared state.
    fold: Option<RefCell<DocumentFold>>,
}

impl Sink {
    /// Wrap a response channel, with a Document fold when one was asked for.
    #[must_use]
    pub fn new(
        tx: mpsc::Sender<Result<pb::ParseEpubResponse, Status>>,
        stall: Duration,
        fold: Option<DocumentFold>,
    ) -> Self {
        Self {
            tx,
            stall,
            deadline: None,
            fold: fold.map(RefCell::new),
        }
    }

    /// Give the parse up once the caller's own deadline has passed.
    #[must_use]
    pub fn with_deadline(mut self, deadline: Option<Instant>) -> Self {
        self.deadline = deadline;
        self
    }

    /// How long a client may take nothing before the call is given up.
    pub(crate) fn stall(&self) -> Duration {
        self.stall
    }

    /// Whether anyone is still waiting for what the parse is doing.
    ///
    /// Called between chunks while an entry inflates, because one entry can be
    /// the whole decompression budget, before an entry is parsed, and before
    /// every event.
    ///
    /// # Errors
    ///
    /// [`Abort::Gone`] when the client has hung up, and a `DEADLINE_EXCEEDED`
    /// failure once the call's deadline has passed.
    pub(crate) fn check(&self) -> Result<(), Abort> {
        if self.tx.is_closed() {
            return Err(Abort::Gone);
        }
        if self.deadline.is_some_and(|at| at <= Instant::now()) {
            return Err(deadline_passed());
        }
        Ok(())
    }

    /// Tell the projection what the archive's bytes hash to.
    ///
    /// The hash is a fact about the upload rather than about any event, so it
    /// reaches the fold here rather than riding on one. Called before the
    /// trailer, which completes the Document; with no fold `hash` is not
    /// asked.
    pub fn set_source_hash(&self, hash: impl FnOnce() -> u64) {
        if let Some(fold) = self.fold.as_ref() {
            fold.borrow_mut().set_source_hash(hash());
        }
    }

    /// Tell the projection of an event that is not sent because its bytes are
    /// too many for the caller. The Document holds no bytes, so nothing is
    /// missing from it: a picture that was left out is still a picture of the
    /// book, and may be its cover.
    pub(crate) fn leave_out(&self, event: &pb::parse_epub_response::Event) {
        if let Some(fold) = self.fold.as_ref() {
            fold.borrow_mut().consume(event);
        }
    }

    /// Send one event, folding it into the Document projection on the way.
    ///
    /// The trailer is the trigger: when `status` is emitted the fold has seen
    /// everything, so the `document` event goes out first and `status` stays
    /// last. With no fold this is exactly [`Sink::send`] and costs nothing.
    pub(crate) fn emit(&self, event: pb::parse_epub_response::Event) -> Result<(), Abort> {
        if let Some(fold) = self.fold.as_ref() {
            let document = {
                let mut fold = fold.borrow_mut();
                fold.consume(&event);
                matches!(event, pb::parse_epub_response::Event::Status(_)).then(|| fold.take())
            };
            if let Some(document) = document {
                self.send(pb::parse_epub_response::Event::Document(document))?;
            }
        }
        self.send(event)
    }

    /// Put one event on the wire, waiting for the client if the channel is
    /// full, for the stall window or until the call's deadline, whichever
    /// ends first.
    fn send(&self, event: pb::parse_epub_response::Event) -> Result<(), Abort> {
        // A channel with room says nothing about the deadline.
        self.check()?;
        let message = Ok(pb::ParseEpubResponse { event: Some(event) });
        let message = match self.tx.try_send(message) {
            Ok(()) => return Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(Abort::Gone),
            Err(mpsc::error::TrySendError::Full(message)) => message,
        };
        // Inside `spawn_blocking` there is always a runtime handle; be
        // defensive anyway, because blocking without one panics.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return Err(Abort::Gone);
        };
        let left = self
            .deadline
            .map(|at| at.saturating_duration_since(Instant::now()))
            .filter(|left| *left < self.stall);
        match runtime.block_on(self.tx.send_timeout(message, left.unwrap_or(self.stall))) {
            Ok(()) => Ok(()),
            Err(mpsc::error::SendTimeoutError::Closed(_)) => Err(Abort::Gone),
            Err(mpsc::error::SendTimeoutError::Timeout(_)) if left.is_some() => {
                Err(deadline_passed())
            }
            // A client that has read nothing for the whole stall window may
            // be slow rather than gone. The thread is freed either way, and
            // the stall is reported so the call does not end as a success.
            Err(mpsc::error::SendTimeoutError::Timeout(_)) => Err(Abort::Stalled),
        }
    }
}

/// The end of a call whose deadline passed while its book was being read.
fn deadline_passed() -> Abort {
    Abort::from(Status::deadline_exceeded(
        "the call's deadline passed while the book was being read, so the parse stopped and the \
         events already delivered are not the whole book",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_that_finds_room_is_not_sent_after_the_deadline() {
        let (tx, mut rx) = mpsc::channel(4);
        let sink = Sink::new(tx, Duration::from_secs(30), None).with_deadline(Some(Instant::now()));
        let sent = sink.emit(pb::parse_epub_response::Event::Status(
            pb::ParseStatus::default(),
        ));
        assert!(matches!(sent, Err(Abort::Failed(_))));
        drop(sink);
        assert!(rx.blocking_recv().is_none());
    }
}
