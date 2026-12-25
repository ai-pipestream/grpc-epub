// SPDX-License-Identifier: Apache-2.0

//! The tests that fail if this service is ever turned back into a batch API.
//!
//! Everything else in the suite would still pass if someone rewrote the driver
//! to inflate the whole book, collect the events in a `Vec`, and send them at
//! the end: the same events would arrive in the same order. That rewrite is
//! the single most likely way to lose the property this service exists for, so
//! it needs a test that can tell the difference, and "the events looked right"
//! cannot.
//!
//! What can tell the difference is *how far the server has got* when an early
//! event reaches the client. The counters in [`grpc_epub::Metrics`] answer
//! that, and [`the_stream_is_not_a_batch`] asks: at the moment `info` arrives,
//! a streaming implementation has inflated almost nothing, while a batching
//! one has inflated the entire book — because it could not have sent `info`
//! until it had.
//!
//! [`the_stream_is_not_a_batch`] drives [`grpc_epub::extract`] in-process with
//! a one-slot channel, so the bound is exact: the parser can be at most one
//! event ahead of the reader, with no transport buffer in between to blur it.
//! The socket-level tests that follow repeat the question end to end, with the
//! client's HTTP/2 receive windows pinned to about one chapter so flow control
//! bounds the parser's lead the same way the one-slot channel does. Unpinned,
//! the whole book can cross into transport buffers before anyone reads it, and
//! whether that happens is a property of the machine, not of the design.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use grpc_epub::extract::{self, Sink};
use grpc_epub::limits::Effective;
use grpc_epub::metrics::Metrics;
use grpc_epub::proto::v1 as pb;
use grpc_epub::upload::Upload;
use tokio::sync::mpsc;

/// Chapters in the fixtures below.
const CHAPTERS: usize = 12;

/// Bytes of body text per chapter.
///
/// Comfortably under the per-entry compression ratio floor, so this
/// deliberately repetitive filler is not mistaken for a decompression bomb,
/// and large enough that "the server inflated one" and "the server inflated
/// all twelve" are far apart in the counters.
const CHAPTER_BYTES: usize = 256 * 1024;

/// Total body text across the book, the number a batching implementation would
/// have inflated before it could send anything at all.
const BOOK_BYTES: u64 = (CHAPTERS * CHAPTER_BYTES) as u64;

/// HTTP/2 receive window for the socket-level tests, in bytes.
///
/// One chapter plus slack: `info` and the chapter being read always fit, but
/// the whole book cannot be in flight at once, so the server can only run
/// ahead of the reader by the channel buffer plus a chapter or two of
/// returned credit. A batching implementation is untouched by this: it has
/// inflated all twelve chapters before it can send `info`, whatever the
/// window.
const WINDOW: u32 = (CHAPTER_BYTES + 64 * 1024) as u32;

/// `info` must reach the client before the book has been inflated.
///
/// The load-bearing test of this repository. Driven in-process against a
/// one-slot channel so the parser can be at most one event ahead of the
/// reader: when `info` is received, a streaming implementation has inflated
/// only `mimetype`, `container.xml` and the OPF, plus at most the one or two
/// chapters it could get ahead by. A batching implementation has inflated all
/// twelve, because that is what it would have had to do before it could send
/// the first event.
#[tokio::test]
async fn the_stream_is_not_a_batch() {
    let archive = common::long_book(CHAPTERS, CHAPTER_BYTES);
    let metrics = Metrics::new();
    let (tx, mut rx) = mpsc::channel(1);

    let counters = Arc::clone(&metrics);
    let parser = tokio::task::spawn_blocking(move || {
        let sink = Sink::new(tx, Duration::from_secs(10), None);
        extract::run(
            &Upload::whole(&archive),
            &Effective::default(),
            &counters,
            &sink,
            std::time::Instant::now(),
        )
    });

    let first = rx
        .recv()
        .await
        .expect("a stream always opens")
        .expect("no error");
    let Some(pb::parse_epub_response::Event::Info(info)) = first.event else {
        panic!("the first event must be `info`");
    };
    assert_eq!(info.spine_item_count, CHAPTERS as u32);

    // The whole assertion, in one line: a batch would read BOOK_BYTES before
    // sending anything.
    let opened = metrics.snapshot();
    assert!(
        opened.bytes_inflated < BOOK_BYTES / 3,
        "`info` arrived only after {} of {BOOK_BYTES} body bytes had been inflated, which is \
         what a batched implementation looks like",
        opened.bytes_inflated
    );
    assert!(
        opened.chapters_emitted <= 2,
        "with a one-slot channel the parser can be at most one chapter ahead, saw {}",
        opened.chapters_emitted
    );

    // Backpressure: while the reader does nothing, the parser must not run
    // ahead into a buffer of its own.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let idle = metrics.snapshot();
    assert!(
        idle.chapters_emitted <= 2,
        "the parser kept going while nobody was reading, reaching chapter {}; the outbound \
         channel is supposed to be the only buffer",
        idle.chapters_emitted
    );

    // Now drain, and check the shape while we are here.
    let mut shape = vec!["info"];
    while let Some(event) = rx.recv().await {
        let event = event.expect("no error");
        shape.push(
            match event.event.expect("every response carries an event") {
                pb::parse_epub_response::Event::Info(_) => "info",
                pb::parse_epub_response::Event::Chapter(_) => "chapter",
                pb::parse_epub_response::Event::Resource(_) => "resource",
                pb::parse_epub_response::Event::Status(_) => "status",
                pb::parse_epub_response::Event::Document(_) => "document",
                pb::parse_epub_response::Event::Navigation(_) => "navigation",
                pb::parse_epub_response::Event::MediaOverlay(_) => "media_overlay",
            },
        );
    }
    assert!(matches!(
        parser.await.expect("the parser thread"),
        extract::Outcome::Complete
    ));

    assert_eq!(shape.first(), Some(&"info"));
    assert_eq!(shape.last(), Some(&"status"));
    assert_eq!(
        shape.iter().filter(|kind| **kind == "chapter").count(),
        CHAPTERS
    );
}

/// The same question end to end, over a socket.
///
/// The client's receive windows are pinned to [`WINDOW`], so the parser's
/// lead over the reader is bounded by flow control rather than by a race:
/// with an unpinned window the parser can finish the whole book before
/// chapter 0 is read on a fast machine, which would say nothing about
/// whether the stream is live. The assertion itself is the one the
/// in-process test makes exact — when chapter 0 is read, later chapters
/// are still compressed — and a batch cannot pass it, because a batch has
/// inflated all twelve chapters before it could send `info`.
#[tokio::test]
async fn a_chapter_reaches_the_client_while_later_ones_are_still_compressed() {
    let harness = common::start_with_window(WINDOW).await;
    let archive = common::long_book(CHAPTERS, CHAPTER_BYTES);

    let mut client = harness.client.clone();
    let frames = vec![
        pb::ParseEpubRequest {
            frame: Some(pb::parse_epub_request::Frame::Options(
                pb::ParseOptions::default(),
            )),
        },
        pb::ParseEpubRequest {
            frame: Some(pb::parse_epub_request::Frame::Chunk(archive)),
        },
    ];

    let mut stream = client
        .parse_epub(tokio_stream::iter(frames))
        .await
        .expect("open the call")
        .into_inner();

    let info = stream.message().await.expect("no error").expect("an event");
    assert!(matches!(
        info.event,
        Some(pb::parse_epub_response::Event::Info(_))
    ));

    let first = stream.message().await.expect("no error").expect("an event");
    let Some(pb::parse_epub_response::Event::Chapter(chapter)) = first.event else {
        panic!("the second event of a book with no early resources must be a chapter");
    };
    assert_eq!(chapter.spine_index, 0);

    assert!(
        harness.metrics.snapshot().chapters_emitted < CHAPTERS as u64,
        "chapter 0 reached the client only after the whole book had been inflated"
    );

    // Drain and confirm the trailer really is last.
    let mut seen = 1;
    let mut trailer = None;
    while let Some(event) = stream.message().await.expect("no error") {
        match event.event.expect("every response carries an event") {
            pb::parse_epub_response::Event::Chapter(_) => {
                assert!(trailer.is_none(), "a chapter arrived after `status`");
                seen += 1;
            }
            pb::parse_epub_response::Event::Status(status) => trailer = Some(status),
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert_eq!(seen, CHAPTERS);
    assert_eq!(
        trailer.expect("a trailer").chapters_emitted,
        CHAPTERS as u32
    );
}

/// A client that hangs up mid-stream must not wedge the server.
///
/// The window is pinned here as well, so "mid-stream" is a fact of the
/// fixture rather than of timing: with [`WINDOW`] in force the parser is
/// still waiting on flow control when the drop lands, whatever the machine.
#[tokio::test]
async fn dropping_the_stream_early_frees_the_parser() {
    let harness = common::start_with_window(WINDOW).await;
    let archive = common::long_book(CHAPTERS, CHAPTER_BYTES);

    let mut client = harness.client.clone();
    let frames = vec![
        pb::ParseEpubRequest {
            frame: Some(pb::parse_epub_request::Frame::Options(
                pb::ParseOptions::default(),
            )),
        },
        pb::ParseEpubRequest {
            frame: Some(pb::parse_epub_request::Frame::Chunk(archive)),
        },
    ];
    let mut stream = client
        .parse_epub(tokio_stream::iter(frames))
        .await
        .expect("open the call")
        .into_inner();

    let _info = stream.message().await.expect("no error").expect("an event");
    drop(stream);

    // The parser notices a closed channel on its next send and stops. If it
    // did not, this counter would keep climbing.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stopped = harness.metrics.snapshot();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        harness.metrics.snapshot().chapters_emitted,
        stopped.chapters_emitted,
        "the parser kept working for a client that had gone away"
    );
    assert!(
        stopped.chapters_emitted < CHAPTERS as u64,
        "the parser finished the whole book for a client that had gone away"
    );
    assert_eq!((stopped.parses_abandoned, stopped.parses_failed), (1, 0));
    assert_eq!((stopped.infos_emitted, stopped.consumer_stalls), (1, 0));
}

/// A reader that stops taking events for longer than the stall window must
/// not be told the book ended cleanly.
///
/// Before the fix the parser gave up exactly as it does for a client that has
/// gone, the stream ended with gRPC OK, and a slow but live reader that came
/// back drained the buffered chapters and saw a successful, shorter book. The
/// outcome now names the stall, and the service turns it into
/// DEADLINE_EXCEEDED.
#[tokio::test]
async fn a_reader_that_stalls_past_the_window_is_not_reported_as_gone() {
    let archive = common::long_book(CHAPTERS, CHAPTER_BYTES);
    let metrics = Metrics::new();
    let (tx, mut rx) = mpsc::channel(1);
    let parser = tokio::task::spawn_blocking(move || {
        let sink = Sink::new(tx, Duration::from_millis(100), None);
        extract::run(
            &Upload::whole(&archive),
            &Effective::default(),
            &metrics,
            &sink,
            std::time::Instant::now(),
        )
    });

    // Take `info`, then read nothing until the parser has given up.
    rx.recv()
        .await
        .expect("a stream always opens")
        .expect("no error");
    let outcome = parser.await.expect("the parser thread");
    let extract::Outcome::Stalled(status) = outcome else {
        panic!("a stalled reader must be reported as stalled, got {outcome:?}");
    };
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert!(status.message().contains("100 ms"), "{}", status.message());
    drop(rx);
}

/// A reader that has gone is still just gone: there is nobody to tell.
#[tokio::test]
async fn a_reader_that_hangs_up_is_reported_as_gone() {
    let archive = common::long_book(CHAPTERS, CHAPTER_BYTES);
    let metrics = Metrics::new();
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let outcome = tokio::task::spawn_blocking(move || {
        let sink = Sink::new(tx, Duration::from_secs(10), None);
        extract::run(
            &Upload::whole(&archive),
            &Effective::default(),
            &metrics,
            &sink,
            std::time::Instant::now(),
        )
    })
    .await
    .expect("the parser thread");
    assert!(
        matches!(outcome, extract::Outcome::Abandoned),
        "{outcome:?}"
    );
}

/// Prints how long a big book's `info` takes once its last chunk is sent, with
/// and without a `Document`. Run it in release mode:
/// `cargo test --release --test streaming -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, not a check"]
async fn time_from_the_last_chunk_to_info() {
    const CHUNK: usize = 1 << 20;
    for (mebibytes, emit_document) in [(20, false), (200, false), (20, true), (200, true)] {
        // Every byte value as often as the next, as in a compressed picture.
        let mut state = 1_u32;
        let plate: Vec<u8> = std::iter::repeat_with(|| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .take(mebibytes << 20)
        .collect();
        let archive = common::shell()
            .add(
                common::OPF_PATH,
                common::package(
                    "<item id=\"c\" href=\"c.xhtml\" media-type=\"application/xhtml+xml\"/>",
                    "<itemref idref=\"c\"/>",
                ),
            )
            .add("OEBPS/c.xhtml", common::chapter_xhtml("One", "Text"))
            .add_stored("OEBPS/plate.png", plate)
            .build();
        let mut harness = common::start().await;
        let mut waits = Vec::new();
        let mut totals = Vec::new();
        for _ in 0..7 {
            let (tx, rx) = mpsc::channel(4);
            let options = pb::ParseOptions {
                emit_document,
                ..Default::default()
            };
            let frame = |frame| pb::ParseEpubRequest { frame: Some(frame) };
            let begun = Instant::now();
            tx.send(frame(pb::parse_epub_request::Frame::Options(options)))
                .await
                .expect("a reader");
            let split = archive.len() - CHUNK;
            let (most, last) = (archive[..split].to_vec(), archive[split..].to_vec());
            let sender = tokio::spawn(async move {
                for chunk in most.chunks(CHUNK) {
                    let chunk = pb::parse_epub_request::Frame::Chunk(chunk.to_vec());
                    tx.send(frame(chunk)).await.expect("a reader");
                }
                let sent = begun.elapsed();
                // The server catches up, so that only what comes after the
                // last chunk is timed.
                tokio::time::sleep(Duration::from_millis(700)).await;
                let ended = Instant::now();
                let last = pb::parse_epub_request::Frame::Chunk(last);
                tx.send(frame(last)).await.expect("a reader");
                (sent, ended)
            });
            let mut events = harness
                .client
                .parse_epub(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .expect("the call starts")
                .into_inner();
            let first = events.message().await.expect("no error").expect("an event");
            let now = Instant::now();
            assert!(matches!(
                first.event,
                Some(pb::parse_epub_response::Event::Info(_))
            ));
            let (sent, ended) = sender.await.expect("the sender");
            waits.push(now - ended);
            totals.push(sent + (now - ended));
            while events.message().await.expect("no error").is_some() {}
        }
        waits.sort();
        totals.sort();
        println!(
            "{mebibytes} MiB, document {emit_document}: {:?} after the last chunk, {:?} in all",
            waits[3], totals[3]
        );
    }
}

/// With its slot taken a call can still wait for a thread to parse on. The
/// client waits for its first event all that time, so the time to it has to
/// count from the slot, as the README says and as the whole parse does.
#[test]
fn the_time_to_the_first_event_counts_the_wait_for_a_thread() {
    const HELD: Duration = Duration::from_millis(600);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    let times = runtime.block_on(async {
        let harness = common::start().await;
        let metrics = Arc::clone(&harness.metrics);
        let (held, holding) = std::sync::mpsc::channel();
        // Keeps the only thread until the call has had its slot for a while.
        let holder = tokio::task::spawn_blocking(move || {
            held.send(()).expect("the test waits");
            while metrics.snapshot().parses_started == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(HELD);
        });
        holding.recv().expect("the thread is held");
        harness.parse_ok(&common::minimal()).await;
        holder.await.expect("the holder ends");
        harness.metrics.snapshot()
    });
    assert_eq!(times.infos_emitted, 1);
    assert!(
        u128::from(times.time_to_info_ms_total) >= HELD.as_millis(),
        "the wait for a thread is missing: {} ms",
        times.time_to_info_ms_total
    );
}
