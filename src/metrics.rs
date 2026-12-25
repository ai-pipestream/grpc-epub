// SPDX-License-Identifier: Apache-2.0

//! Process counters and the interval line they are printed on.
//!
//! Deliberately small: monotonic counters and one line of text every N seconds
//! on stdout, which is what the fleet siblings do and what a container log
//! aggregator can already read. [`crate::metrics_http`] serves the same
//! [`Snapshot`] to Prometheus where an operator asks for it.
//!
//! Counters are `Relaxed`. They are read for a log line and for tests, never
//! to order anything, so paying for stronger ordering on a per-chapter counter
//! would be paying for nothing.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Monotonic counters for the lifetime of the process.
#[derive(Debug, Default)]
pub struct Metrics {
    /// `ParseEpub` calls whose upload was complete and whose parse began.
    parses_started: AtomicU64,
    /// Parses that read their book to its end.
    parses_succeeded: AtomicU64,
    /// Parses that ended with a gRPC error status.
    parses_failed: AtomicU64,
    /// Parses whose client hung up before the book was sent.
    parses_abandoned: AtomicU64,
    /// Of the failed parses, those whose client took no event for the whole
    /// stall window.
    consumer_stalls: AtomicU64,
    /// `info` events emitted, the first event of a book.
    infos_emitted: AtomicU64,
    /// `chapter` events emitted.
    chapters_emitted: AtomicU64,
    /// `resource` events emitted.
    resources_emitted: AtomicU64,
    /// Compressed bytes received on request streams.
    bytes_uploaded: AtomicU64,
    /// Bytes produced by inflating archive entries.
    bytes_inflated: AtomicU64,
    /// Uploads refused because the uploads of all calls had used up the
    /// budget of the process.
    uploads_rejected_budget: AtomicU64,
    /// Uploads ended by the idle timeout or the upload timeout.
    uploads_timed_out: AtomicU64,
    /// Calls that found every parse slot taken and had to wait for one.
    slot_waits: AtomicU64,
    /// Microseconds calls waited for a parse slot, also those that gave up.
    slot_wait_micros: AtomicU64,
    /// Microseconds from the start of a parse to its `info` event, over all
    /// `infos_emitted`.
    time_to_info_micros: AtomicU64,
    /// Microseconds parses took, with the time they waited for a client that
    /// reads slowly.
    parse_micros: AtomicU64,
}

/// A consistent-enough read of every counter, for logging and for tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// `ParseEpub` calls whose upload was complete and whose parse began.
    pub parses_started: u64,
    /// Parses that read their book to its end.
    pub parses_succeeded: u64,
    /// Parses that ended with a gRPC error status.
    pub parses_failed: u64,
    /// Parses whose client hung up before the book was sent.
    pub parses_abandoned: u64,
    /// Of the failed parses, those whose client took no event for the whole
    /// stall window.
    pub consumer_stalls: u64,
    /// `info` events emitted, the first event of a book.
    pub infos_emitted: u64,
    /// `chapter` events emitted.
    pub chapters_emitted: u64,
    /// `resource` events emitted.
    pub resources_emitted: u64,
    /// Compressed bytes received on request streams.
    pub bytes_uploaded: u64,
    /// Bytes produced by inflating archive entries.
    pub bytes_inflated: u64,
    /// Uploads refused because the uploads of all calls had used up the
    /// budget of the process.
    pub uploads_rejected_budget: u64,
    /// Uploads ended by the idle timeout or the upload timeout.
    pub uploads_timed_out: u64,
    /// Calls that found every parse slot taken and had to wait for one.
    pub slot_waits: u64,
    /// Milliseconds calls waited for a parse slot, also those that gave up.
    pub slot_wait_ms_total: u64,
    /// Milliseconds from the start of a parse to its `info` event, over all
    /// `infos_emitted`.
    pub time_to_info_ms_total: u64,
    /// Milliseconds parses took, with the time they waited for a client that
    /// reads slowly.
    pub parse_ms_total: u64,
}

/// One counter as it is reported.
#[derive(Clone, Copy, Debug)]
pub struct Counter {
    /// Its name on the metrics line.
    pub name: &'static str,
    /// What it counts, in one sentence.
    pub help: &'static str,
    /// Its value.
    pub value: u64,
}

impl Metrics {
    /// A fresh set of counters.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Count a call whose upload completed and whose parse is starting.
    pub fn parse_started(&self) {
        self.parses_started.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a call that ended with a `status` event.
    pub fn parse_succeeded(&self) {
        self.parses_succeeded.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a call that ended with a gRPC error status.
    pub fn parse_failed(&self) {
        self.parses_failed.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a call whose client hung up before the book was sent.
    pub fn parse_abandoned(&self) {
        self.parses_abandoned.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a failed parse whose client took nothing for the stall window.
    pub fn consumer_stalled(&self) {
        self.consumer_stalls.fetch_add(1, Ordering::Relaxed);
    }

    /// Add how long a parse took, however it ended.
    pub fn parse_ended(&self, took: Duration) {
        self.parse_micros.fetch_add(micros(took), Ordering::Relaxed);
    }

    /// Count one emitted `info` event, `after` the start of its parse.
    pub fn info_emitted(&self, after: Duration) {
        self.infos_emitted.fetch_add(1, Ordering::Relaxed);
        self.time_to_info_micros
            .fetch_add(micros(after), Ordering::Relaxed);
    }

    /// Count one emitted `chapter` event.
    pub fn chapter_emitted(&self) {
        self.chapters_emitted.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one emitted `resource` event.
    pub fn resource_emitted(&self) {
        self.resources_emitted.fetch_add(1, Ordering::Relaxed);
    }

    /// Count uploaded compressed bytes.
    pub fn uploaded(&self, bytes: u64) {
        self.bytes_uploaded.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Count inflated bytes.
    pub fn inflated(&self, bytes: u64) {
        self.bytes_inflated.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Count an upload that found the upload budget used up.
    pub fn upload_rejected(&self) {
        self.uploads_rejected_budget.fetch_add(1, Ordering::Relaxed);
    }

    /// Count an upload that ran into one of its two timeouts.
    pub fn upload_timed_out(&self) {
        self.uploads_timed_out.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a call that has to wait for a parse slot. The wait lasts until
    /// the returned guard is dropped, so a call that gives up is timed too.
    #[must_use]
    pub fn slot_wait(&self) -> SlotWait<'_> {
        self.slot_waits.fetch_add(1, Ordering::Relaxed);
        SlotWait {
            metrics: self,
            since: Instant::now(),
        }
    }

    /// Read every counter.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        Snapshot {
            parses_started: read(&self.parses_started),
            parses_succeeded: read(&self.parses_succeeded),
            parses_failed: read(&self.parses_failed),
            parses_abandoned: read(&self.parses_abandoned),
            consumer_stalls: read(&self.consumer_stalls),
            infos_emitted: read(&self.infos_emitted),
            chapters_emitted: read(&self.chapters_emitted),
            resources_emitted: read(&self.resources_emitted),
            bytes_uploaded: read(&self.bytes_uploaded),
            bytes_inflated: read(&self.bytes_inflated),
            uploads_rejected_budget: read(&self.uploads_rejected_budget),
            uploads_timed_out: read(&self.uploads_timed_out),
            slot_waits: read(&self.slot_waits),
            slot_wait_ms_total: read(&self.slot_wait_micros) / 1000,
            time_to_info_ms_total: read(&self.time_to_info_micros) / 1000,
            parse_ms_total: read(&self.parse_micros) / 1000,
        }
    }
}

/// A call that waits for a parse slot. See [`Metrics::slot_wait`].
#[derive(Debug)]
pub struct SlotWait<'a> {
    metrics: &'a Metrics,
    since: Instant,
}

impl Drop for SlotWait<'_> {
    fn drop(&mut self) {
        self.metrics
            .slot_wait_micros
            .fetch_add(micros(self.since.elapsed()), Ordering::Relaxed);
    }
}

/// The sums are kept in microseconds: most of what they time is short, and
/// whole milliseconds would add up to nothing.
fn micros(time: Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

impl Snapshot {
    /// Every counter, in the order in which it is reported.
    #[must_use]
    pub fn counters(&self) -> [Counter; 16] {
        let counter = |name, help, value| Counter { name, help, value };
        [
            counter(
                "parses_started",
                "ParseEpub calls whose upload was complete and whose parse began.",
                self.parses_started,
            ),
            counter(
                "parses_succeeded",
                "Parses that read their book to its end.",
                self.parses_succeeded,
            ),
            counter(
                "parses_failed",
                "Parses that ended with a gRPC error status.",
                self.parses_failed,
            ),
            counter(
                "parses_abandoned",
                "Parses whose client hung up before the book was sent.",
                self.parses_abandoned,
            ),
            counter(
                "consumer_stalls",
                "Of the failed parses, those whose client took no event for the whole stall window.",
                self.consumer_stalls,
            ),
            counter(
                "infos_emitted",
                "info events emitted, the first event of a book.",
                self.infos_emitted,
            ),
            counter(
                "chapters_emitted",
                "chapter events emitted.",
                self.chapters_emitted,
            ),
            counter(
                "resources_emitted",
                "resource events emitted.",
                self.resources_emitted,
            ),
            counter(
                "bytes_uploaded",
                "Compressed bytes received on request streams.",
                self.bytes_uploaded,
            ),
            counter(
                "bytes_inflated",
                "Bytes produced by inflating archive entries.",
                self.bytes_inflated,
            ),
            counter(
                "uploads_rejected_budget",
                "Uploads refused because the uploads of all calls had used up the budget of the process.",
                self.uploads_rejected_budget,
            ),
            counter(
                "uploads_timed_out",
                "Uploads ended by the idle timeout or the upload timeout.",
                self.uploads_timed_out,
            ),
            counter(
                "slot_waits",
                "Calls that found every parse slot taken and had to wait for one.",
                self.slot_waits,
            ),
            counter(
                "slot_wait_ms_total",
                "Milliseconds calls waited for a parse slot, also those that gave up.",
                self.slot_wait_ms_total,
            ),
            counter(
                "time_to_info_ms_total",
                "Milliseconds from the start of a parse to its info event, over all infos_emitted.",
                self.time_to_info_ms_total,
            ),
            counter(
                "parse_ms_total",
                "Milliseconds parses took, with the time they waited for a client that reads slowly.",
                self.parse_ms_total,
            ),
        ]
    }
}

impl std::fmt::Display for Snapshot {
    /// One line, key=value, ordered so a `grep` over a day of logs lines up.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "grpc-epub metrics")?;
        for counter in self.counters() {
            write!(f, " {}={}", counter.name, counter.value)?;
        }
        Ok(())
    }
}

/// Print the counters on `interval` until the process ends.
///
/// A zero interval disables reporting entirely, which is the right default for
/// a test or a one-shot container. The task is detached: it holds a `Weak`
/// nothing else waits on and prints nothing after the last counter is dropped.
pub fn spawn_reporter(metrics: &Arc<Metrics>, interval: Duration) {
    if interval.is_zero() {
        return;
    }
    let metrics = Arc::downgrade(metrics);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        // The first tick fires immediately; skip it so startup logs are not
        // padded with a line of zeroes.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let Some(metrics) = metrics.upgrade() else {
                return;
            };
            println!("{}", metrics.snapshot());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate_and_render() {
        let metrics = Metrics::new();
        metrics.parse_started();
        metrics.chapter_emitted();
        metrics.chapter_emitted();
        metrics.inflated(4096);
        // Half a millisecond twice is a whole one.
        metrics.info_emitted(Duration::from_micros(500));
        metrics.info_emitted(Duration::from_micros(500));
        metrics.parse_ended(Duration::from_millis(2));
        metrics.parse_succeeded();

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.parses_started, 1);
        assert_eq!(snapshot.chapters_emitted, 2);
        assert_eq!(snapshot.bytes_inflated, 4096);
        assert_eq!(snapshot.parses_failed, 0);

        assert_eq!(snapshot.infos_emitted, 2);
        assert_eq!(snapshot.time_to_info_ms_total, 1);
        assert_eq!(snapshot.parse_ms_total, 2);

        let line = snapshot.to_string();
        assert!(line.contains(" parse_ms_total=2"), "{line}");
        assert!(line.contains("chapters_emitted=2"), "{line}");
        assert!(line.contains("parses_failed=0"), "{line}");
        assert!(line.contains("parses_abandoned=0"), "{line}");
    }

    /// Every counter gets a value of its own, so that two that were mixed up
    /// would show.
    #[test]
    fn every_counter_reports_its_own_value() {
        let metrics = Metrics::new();
        let times = |count: u64, call: &dyn Fn()| (0..count).for_each(|_| call());
        times(1, &|| metrics.parse_started());
        times(2, &|| metrics.parse_succeeded());
        times(3, &|| metrics.parse_failed());
        times(4, &|| metrics.parse_abandoned());
        times(5, &|| metrics.consumer_stalled());
        times(6, &|| metrics.info_emitted(Duration::from_millis(100)));
        times(7, &|| metrics.chapter_emitted());
        times(8, &|| metrics.resource_emitted());
        metrics.uploaded(9);
        metrics.inflated(10);
        times(11, &|| metrics.upload_rejected());
        times(12, &|| metrics.upload_timed_out());
        times(13, &|| drop(metrics.slot_wait()));
        metrics.slot_wait_micros.store(14_000, Ordering::Relaxed);
        metrics.parse_ended(Duration::from_millis(16));

        assert_eq!(
            metrics.snapshot().to_string(),
            "grpc-epub metrics parses_started=1 parses_succeeded=2 parses_failed=3 \
             parses_abandoned=4 consumer_stalls=5 infos_emitted=6 chapters_emitted=7 \
             resources_emitted=8 bytes_uploaded=9 bytes_inflated=10 \
             uploads_rejected_budget=11 uploads_timed_out=12 slot_waits=13 \
             slot_wait_ms_total=14 time_to_info_ms_total=600 parse_ms_total=16"
        );
    }

    #[test]
    fn a_wait_for_a_slot_is_timed_until_it_ends() {
        let metrics = Metrics::new();
        let wait = metrics.slot_wait();
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(metrics.snapshot().slot_waits, 1);
        assert_eq!(metrics.snapshot().slot_wait_ms_total, 0);
        drop(wait);
        assert_eq!(metrics.snapshot().slot_waits, 1);
        assert!(metrics.snapshot().slot_wait_ms_total >= 5);
    }
}
