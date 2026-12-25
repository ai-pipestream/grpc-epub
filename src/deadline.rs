// SPDX-License-Identifier: Apache-2.0

//! The deadline a caller puts on its own call.
//!
//! tonic applies the `grpc-timeout` header only until a handler returns its
//! response, and answers `CANCELLED` when it fires. A streaming call returns
//! its response before the work starts, so without this module a parse went on
//! long after its caller had stopped waiting, and a call that ran out of time
//! while it waited its turn was told it had been cancelled.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;
use tonic::{Request, Status};

/// The request header that carries a caller's deadline.
const TIMEOUT_HEADER: &str = "grpc-timeout";

/// Most digits the gRPC protocol allows in a timeout. It also keeps every
/// timeout small enough to multiply and add without overflow.
const MAX_DIGITS: usize = 8;

/// The most by which a call that has not opened its response is answered before
/// its deadline, so that this server's status is the one sent and not tonic's.
/// It is never more than a tenth of the time the caller gave.
const ANSWER_EARLY: Duration = Duration::from_millis(5);

/// When a call reached the server.
#[derive(Clone, Copy, Debug)]
struct Arrival(Instant);

/// An interceptor for the whole server that notes when each call arrived.
///
/// tonic starts its own timer for a call before the task that runs the handler
/// gets its turn, which on a busy machine can be many milliseconds. A deadline
/// counted from the handler's start would then come after tonic's. Give it to
/// the server builder, as [`crate::service::server`] does: around a single
/// service it runs as late as the handler.
///
/// # Errors
///
/// None.
#[allow(clippy::result_large_err)] // The signature is tonic's.
pub fn note_arrival(mut request: Request<()>) -> Result<Request<()>, Status> {
    request.extensions_mut().insert(Arrival(Instant::now()));
    Ok(request)
}

/// When a call's caller stops waiting for it, if it said.
#[derive(Clone, Copy, Debug)]
pub struct CallDeadline {
    /// The instant, absent when the caller set no deadline.
    at: Option<Instant>,
    /// How long before that a call without a response is answered.
    early: Duration,
}

impl CallDeadline {
    /// Read the deadline from a request's headers, counting from its arrival,
    /// or from now on a server without [`note_arrival`].
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` when the header is there and is not a gRPC timeout:
    /// the caller asked for a bound, and running without one is not it.
    pub fn of<T>(request: &Request<T>) -> Result<Self, Status> {
        let Some(value) = request.metadata().get(TIMEOUT_HEADER) else {
            return Ok(Self {
                at: None,
                early: Duration::ZERO,
            });
        };
        let timeout = value.to_str().ok().and_then(parse_timeout).ok_or_else(|| {
            Status::invalid_argument(format!(
                "{TIMEOUT_HEADER} {value:?} is not a gRPC timeout: up to {MAX_DIGITS} digits and \
                 one of the units H, M, S, m, u, n"
            ))
        })?;
        let arrival = request
            .extensions()
            .get()
            .map_or_else(Instant::now, |&Arrival(at)| at);
        Ok(Self {
            at: Some(arrival + timeout),
            early: ANSWER_EARLY.min(timeout / 10),
        })
    }

    /// The instant the caller stops waiting, if it set one.
    #[must_use]
    pub fn at(&self) -> Option<Instant> {
        self.at
    }

    /// Run `work`, giving it up when the deadline comes first.
    ///
    /// # Errors
    ///
    /// `DEADLINE_EXCEEDED` saying the deadline passed `during`, or whatever
    /// `work` failed with.
    pub async fn bound<T>(
        &self,
        during: &str,
        work: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let Some(at) = self.at else {
            return work.await;
        };
        let limit = at.checked_sub(self.early).unwrap_or(at);
        // The clock is asked again: `work` that is ready at once, with an error
        // of its own perhaps, is polled before the timer.
        match tokio::time::timeout_at(limit, work).await {
            Ok(done) if Instant::now() < limit => done,
            _ => Err(Status::deadline_exceeded(format!(
                "the call's deadline passed {during}"
            ))),
        }
    }
}

/// Read a gRPC timeout: up to [`MAX_DIGITS`] digits and a unit.
fn parse_timeout(value: &str) -> Option<Duration> {
    let digits = value.trim_end_matches(|c: char| !c.is_ascii_digit());
    if digits.is_empty()
        || digits.len() > MAX_DIGITS
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let count: u64 = digits.parse().ok()?;
    match &value[digits.len()..] {
        "H" => Some(Duration::from_secs(count * 60 * 60)),
        "M" => Some(Duration::from_secs(count * 60)),
        "S" => Some(Duration::from_secs(count)),
        "m" => Some(Duration::from_millis(count)),
        "u" => Some(Duration::from_micros(count)),
        "n" => Some(Duration::from_nanos(count)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_unit_of_a_grpc_timeout_is_read() {
        for (value, expected) in [
            ("2H", Duration::from_secs(7200)),
            ("3M", Duration::from_secs(180)),
            ("4S", Duration::from_secs(4)),
            ("50m", Duration::from_millis(50)),
            ("60u", Duration::from_micros(60)),
            ("70n", Duration::from_nanos(70)),
            ("0S", Duration::ZERO),
            ("99999999H", Duration::from_secs(99_999_999 * 3600)),
        ] {
            assert_eq!(parse_timeout(value), Some(expected), "{value}");
        }
    }

    /// An answer that is there at once is still an answer after the deadline.
    #[tokio::test]
    async fn a_passed_deadline_comes_before_an_answer_that_is_ready() {
        let late = CallDeadline {
            at: Some(Instant::now()),
            early: Duration::ZERO,
        };
        for work in [Ok(()), Err(Status::invalid_argument("no options"))] {
            let status = late
                .bound("in the test", std::future::ready(work))
                .await
                .expect_err("too late");
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
        }
    }

    #[test]
    fn what_is_not_a_grpc_timeout_is_refused() {
        for value in [
            "",
            "S",
            "5",
            "5s",
            "5 S",
            "+5S",
            "-5S",
            "1.5S",
            "5Sm",
            "123456789S",
            "5\u{e9}",
        ] {
            assert_eq!(parse_timeout(value), None, "{value}");
        }
    }

    #[test]
    fn the_longest_timeout_can_be_added_to_now() {
        let deadline = CallDeadline::of(&request("99999999H")).expect("a timeout");
        assert!(deadline.at().expect("a deadline") > Instant::now());
    }

    /// A request with this timeout.
    fn request(timeout: &str) -> Request<()> {
        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert(TIMEOUT_HEADER, timeout.parse().expect("a header value"));
        request
    }

    /// How long a call with this timeout lets work run that never ends, and
    /// the status it ends with.
    async fn time_allowed(timeout: &str) -> (Duration, Status) {
        let start = Instant::now();
        let deadline = CallDeadline::of(&request(timeout)).expect("a timeout");
        let status = deadline
            .bound("in a test", std::future::pending::<Result<(), Status>>())
            .await
            .expect_err("the work never ends");
        (start.elapsed(), status)
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_is_answered_just_before_its_deadline() {
        // Before it, or tonic's own timer answers first; and only just, or a
        // short deadline leaves no time to answer in.
        for (timeout, least, below) in [("1S", 990, 1000), ("20m", 17, 20), ("4m", 3, 5)] {
            let (allowed, status) = time_allowed(timeout).await;
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
            assert!(status.message().contains("in a test"), "{status:?}");
            let (least, below) = (Duration::from_millis(least), Duration::from_millis(below));
            assert!(
                least <= allowed && allowed < below,
                "{timeout}: {allowed:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_counts_from_the_arrival() {
        let arrived = Instant::now();
        let request = note_arrival(request("1S")).expect("an arrival");
        tokio::time::advance(Duration::from_millis(400)).await;
        let deadline = CallDeadline::of(&request).expect("a timeout");
        assert_eq!(deadline.at(), Some(arrived + Duration::from_secs(1)));
    }
}
