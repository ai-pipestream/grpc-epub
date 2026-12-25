// SPDX-License-Identifier: Apache-2.0

//! A parse stops when nobody is waiting for it any more: the client hung up,
//! or the deadline it set on the call passed.

mod common;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_epub::Limits;
use grpc_epub::extract::{self, Outcome, Sink};
use grpc_epub::limits::Effective;
use grpc_epub::metrics::{Metrics, Snapshot};
use grpc_epub::proto::v1 as pb;
use grpc_epub::proto::v1::epub_parse_service_client::EpubParseServiceClient;
use grpc_epub::proto::v1::epub_parse_service_server::{EpubParseService, EpubParseServiceServer};
use grpc_epub::upload::Upload;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::{Code, Request, Response, Status, Streaming};

/// Size of the one large entry, far more than a parse may read after its
/// client has gone.
const LARGE: usize = 32 * 1024 * 1024;

/// The most one read of an entry produces, and so the furthest a parse may
/// run past the moment nobody waits for it.
const ONE_READ: u64 = 64 * 1024;

/// Longest a test waits for the server to notice something.
const PATIENCE: Duration = Duration::from_secs(20);

/// HTTP/2 window for a client that must not be able to take a whole book.
const WINDOW: u32 = 320 * 1024;

/// A book whose stored `mimetype`, the first entry a parse reads, is [`LARGE`].
fn book_with_a_large_first_entry() -> Vec<u8> {
    common::Builder::new()
        .add_stored("mimetype", vec![b' '; LARGE])
        .add(
            "META-INF/container.xml",
            common::container_xml(common::OPF_PATH),
        )
        .build()
}

/// The request frames that upload `archive` with default options.
fn upload(archive: Vec<u8>) -> impl tokio_stream::Stream<Item = pb::ParseEpubRequest> {
    tokio_stream::iter(vec![
        pb::ParseEpubRequest {
            frame: Some(pb::parse_epub_request::Frame::Options(
                pb::ParseOptions::default(),
            )),
        },
        pb::ParseEpubRequest {
            frame: Some(pb::parse_epub_request::Frame::Chunk(archive)),
        },
    ])
}

/// A connection that leaves a call's deadline to the server.
///
/// tonic's channel runs a timer of its own for `grpc-timeout`, and which of
/// the two ends first is a race the server cannot win every time.
#[derive(Clone)]
struct Untimed(hyper::client::conn::http2::SendRequest<tonic::body::Body>);

impl tower_service::Service<hyper::Request<tonic::body::Body>> for Untimed {
    type Response = hyper::Response<hyper::body::Incoming>;
    type Error = hyper::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: hyper::Request<tonic::body::Body>) -> Self::Future {
        Box::pin(self.0.send_request(request))
    }
}

/// A client of the harness's server over an [`Untimed`] connection with a
/// small window.
async fn untimed_client(harness: &common::Harness) -> EpubParseServiceClient<Untimed> {
    let socket = tokio::net::TcpStream::connect(harness.addr)
        .await
        .expect("connect");
    let (sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(WINDOW)
        .handshake(TokioIo::new(socket))
        .await
        .expect("handshake");
    tokio::spawn(connection);
    let origin = format!("http://{}", harness.addr);
    EpubParseServiceClient::with_origin(Untimed(sender), origin.parse().expect("an address"))
}

/// Wait until the counters satisfy `done`, failing after [`PATIENCE`].
async fn wait_for(metrics: &Metrics, what: &str, done: impl Fn(&Snapshot) -> bool) -> Snapshot {
    let give_up = Instant::now() + PATIENCE;
    loop {
        let now = metrics.snapshot();
        if done(&now) {
            return now;
        }
        assert!(Instant::now() < give_up, "{what} never happened: {now}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A client that has gone costs one read of the entry in hand, not all of it.
#[test]
fn an_entry_stops_inflating_once_the_client_has_gone() {
    let metrics = Metrics::new();
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let sink = Sink::new(tx, PATIENCE, None);
    let outcome = extract::run(
        &Upload::whole(&book_with_a_large_first_entry()),
        &Effective::default(),
        &metrics,
        &sink,
        std::time::Instant::now(),
    );
    assert!(matches!(outcome, Outcome::Abandoned), "{outcome:?}");
    let read = metrics.snapshot().bytes_inflated;
    assert!(read <= ONE_READ, "{read} bytes were read for nobody");
}

/// Nobody is told that a book is broken once the call is over: the parse may
/// have waited for a thread until then.
#[test]
fn a_broken_book_is_no_answer_after_the_call_has_ended() {
    let metrics = Metrics::new();
    let broken = |sink: &Sink| {
        extract::run(
            &Upload::default(),
            &Effective::default(),
            &metrics,
            sink,
            std::time::Instant::now(),
        )
    };
    let (tx, rx) = mpsc::channel(1);
    let sink = Sink::new(tx, PATIENCE, None);
    let outcome = broken(&sink);
    assert!(
        matches!(&outcome, Outcome::Failed(status) if status.code() == Code::InvalidArgument),
        "{outcome:?}"
    );
    let sink = sink.with_deadline(Some(Instant::now()));
    let outcome = broken(&sink);
    assert!(
        matches!(&outcome, Outcome::Failed(status) if status.code() == Code::DeadlineExceeded),
        "{outcome:?}"
    );
    drop(rx);
    let outcome = broken(&sink);
    assert!(matches!(outcome, Outcome::Abandoned), "{outcome:?}");
}

/// So does a deadline that has passed, and the call says why it ended.
#[test]
fn an_entry_stops_inflating_once_the_deadline_has_passed() {
    let metrics = Metrics::new();
    let (tx, _rx) = mpsc::channel(1);
    let sink = Sink::new(tx, PATIENCE, None).with_deadline(Some(Instant::now()));
    let outcome = extract::run(
        &Upload::whole(&book_with_a_large_first_entry()),
        &Effective::default(),
        &metrics,
        &sink,
        std::time::Instant::now(),
    );
    let Outcome::Failed(status) = outcome else {
        panic!("a passed deadline fails the call, got {outcome:?}");
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    let read = metrics.snapshot().bytes_inflated;
    assert!(read <= ONE_READ, "{read} bytes were read past the deadline");
}

/// The receiving end of a parse.
type Events = mpsc::Receiver<Result<pb::ParseEpubResponse, tonic::Status>>;

/// [`book_with_a_large_first_entry`], compressed to next to nothing, so that
/// inflating the entry is all a parse does before it finds no book.
fn small_book_with_a_large_first_entry() -> (Upload, Effective) {
    let book = common::Builder::new()
        .add("mimetype", vec![b' '; LARGE])
        .build();
    let limits = Effective {
        max_compression_ratio: u32::MAX,
        ..Effective::default()
    };
    (Upload::whole(&book), limits)
}

/// Runs parses of a large entry until one ended while the entry was
/// inflating, and says how that one ended.
///
/// When a parse is interrupted relative to its entry is up to the scheduler,
/// hence the attempts; `deadline` gets which part of them this one is, from 0
/// to 1. A parse that only looks before or after an entry never ends inside
/// one.
fn interrupted_while_inflating(
    deadline: impl Fn(f64) -> Option<Duration>,
    client: impl Fn(&Metrics, Events) -> Option<Events>,
) -> Outcome {
    let (book, limits) = small_book_with_a_large_first_entry();
    for attempt in 0..60 {
        let metrics = Metrics::new();
        let (tx, rx) = mpsc::channel(1);
        let sink = Sink::new(tx, PATIENCE, None)
            .with_deadline(deadline(f64::from(attempt) / 60.0).map(|left| Instant::now() + left));
        let outcome = std::thread::scope(|scope| {
            let (book, limits, metrics) = (&book, &limits, &metrics);
            let parse = scope.spawn(move || {
                extract::run(book, limits, metrics, &sink, std::time::Instant::now())
            });
            let _still_there = client(metrics, rx);
            parse.join().expect("no panic")
        });
        let read = metrics.snapshot().bytes_inflated;
        if ONE_READ < read && read < LARGE as u64 {
            return outcome;
        }
    }
    panic!("no parse ever stopped inside an entry");
}

/// A client that leaves while an entry is being read stops the parse there.
#[test]
fn an_entry_stops_inflating_when_the_client_leaves() {
    let outcome = interrupted_while_inflating(
        |_| None,
        |metrics, _rx| {
            while metrics.snapshot().bytes_inflated == 0 {
                std::hint::spin_loop();
            }
            None
        },
    );
    assert!(matches!(outcome, Outcome::Abandoned), "{outcome:?}");
}

/// So does a deadline that passes there.
#[test]
fn an_entry_stops_inflating_when_the_deadline_passes() {
    let (book, limits) = small_book_with_a_large_first_entry();
    let (tx, _rx) = mpsc::channel(1);
    let start = Instant::now();
    let _ = extract::run(
        &book,
        &limits,
        &Metrics::new(),
        &Sink::new(tx, PATIENCE, None),
        std::time::Instant::now(),
    );
    let whole = start.elapsed();
    let outcome = interrupted_while_inflating(|part| Some(whole.mul_f64(part)), |_, rx| Some(rx));
    let Outcome::Failed(status) = outcome else {
        panic!("a passed deadline fails the call, got {outcome:?}");
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
}

/// An overlay that many chapters share is parsed once. Parsed again for each of
/// them, this small book took minutes.
#[test]
fn a_shared_overlay_is_parsed_once() {
    const CHAPTERS: usize = 3000;
    let manifest: String = (0..CHAPTERS)
        .map(|at| {
            format!(
                "<item id=\"c{at}\" href=\"c{at}.xhtml\" \
                 media-type=\"application/xhtml+xml\" media-overlay=\"ov\"/>"
            )
        })
        .chain([
            "<item id=\"ov\" href=\"ov.smil\" media-type=\"application/smil+xml\"/>".to_owned(),
        ])
        .collect();
    let spine: String = (0..CHAPTERS)
        .map(|at| format!("<itemref idref=\"c{at}\"/>"))
        .collect();
    let overlay = format!(
        "<smil xmlns=\"http://www.w3.org/ns/SMIL\" version=\"3.0\"><body>{}</body></smil>",
        "<seq/>".repeat(LARGE / 32 / 6)
    );
    let mut book = common::shell()
        .add(common::OPF_PATH, common::package(&manifest, &spine))
        .add_stored("OEBPS/ov.smil", overlay);
    for at in 0..CHAPTERS {
        book = book.add(
            &format!("OEBPS/c{at}.xhtml"),
            common::chapter_xhtml("One", "Text"),
        );
    }
    let book = book.build();

    let metrics = Metrics::new();
    // Room for every event, so none of them has to wait.
    let (tx, _rx) = mpsc::channel(2 * CHAPTERS);
    let limits = Effective {
        parse_media_overlays: true,
        ..Effective::default()
    };
    let in_time = Instant::now() + Duration::from_secs(20);
    let sink = Sink::new(tx, PATIENCE, None).with_deadline(Some(in_time));
    let outcome = extract::run(
        &Upload::whole(&book),
        &limits,
        &metrics,
        &sink,
        std::time::Instant::now(),
    );
    assert!(matches!(outcome, Outcome::Complete), "{outcome:?}");
}

/// An overlay is still parsed for every path that leads to it. One without
/// cues sends no event, so nothing else ends that work.
#[test]
fn an_overlay_with_many_paths_stops_being_parsed_at_the_deadline() {
    let manifest: String = (0..3000)
        .map(|at| {
            format!(
                "<item id=\"o{at}\" href=\"d{at}%2Fy/../o.smil\" \
                 media-type=\"application/smil+xml\" media-overlay=\"o{at}\"/>"
            )
        })
        .chain([
            "<item id=\"c\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\"/>"
                .to_owned(),
        ])
        .collect();
    let book = common::shell()
        .add(
            common::OPF_PATH,
            common::package(&manifest, "<itemref idref=\"c\"/>"),
        )
        .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
        .add_stored(
            "OEBPS/o.smil",
            format!(
                "<smil><body>{}</body></smil>",
                "<seq/>".repeat(LARGE / 32 / 6)
            ),
        )
        .build();
    let metrics = Metrics::new();
    let (tx, _rx) = mpsc::channel(10);
    let limits = Effective {
        parse_media_overlays: true,
        ..Effective::default()
    };
    let start = Instant::now();
    let sink = Sink::new(tx, PATIENCE, None).with_deadline(Some(start + Duration::from_secs(1)));
    let outcome = extract::run(
        &Upload::whole(&book),
        &limits,
        &metrics,
        &sink,
        std::time::Instant::now(),
    );
    let took = start.elapsed();
    let Outcome::Failed(status) = outcome else {
        panic!("the deadline passed, got {outcome:?}");
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(took < Duration::from_secs(6), "it went on for {took:?}");
}

/// A client that cancels its upload has not sent a book: what arrived is not
/// parsed, and not counted as a parse that failed.
#[tokio::test]
async fn a_cancelled_upload_is_not_parsed() {
    let harness = common::start_with(Limits::default()).await;
    let mut client = untimed_client(&harness).await;
    let (tx, rx) = mpsc::channel(2);
    for frame in [
        pb::parse_epub_request::Frame::Options(pb::ParseOptions::default()),
        pb::parse_epub_request::Frame::Chunk(vec![b'P'; 1024]),
    ] {
        tx.send(pb::ParseEpubRequest { frame: Some(frame) })
            .await
            .expect("room");
    }
    let requests = tokio_stream::wrappers::ReceiverStream::new(rx);
    let call = tokio::time::timeout(Duration::from_millis(500), client.parse_epub(requests)).await;
    assert!(call.is_err(), "the upload is not over");
    drop(tx);

    // On the same connection, so the server has seen the cancellation.
    let mut stream = client
        .parse_epub(upload(common::minimal()))
        .await
        .expect("open the call")
        .into_inner();
    while stream.message().await.expect("no error").is_some() {}
    let end = wait_for(&harness.metrics, "the whole book", |now| {
        now.parses_succeeded == 1
    })
    .await;
    assert_eq!(
        (end.parses_started, end.parses_failed, end.parses_abandoned),
        (1, 0, 0)
    );
}

/// A client that hangs up is counted as gone, not as a parse that failed, and
/// its slot is free again.
#[tokio::test]
async fn a_client_that_hangs_up_is_counted_as_abandoned() {
    let harness = common::start_with_window_and_one_slot(WINDOW).await;
    let mut client = harness.client.clone();
    let mut stream = client
        .parse_epub(upload(common::long_book(40, 256 * 1024)))
        .await
        .expect("open the call")
        .into_inner();
    stream.message().await.expect("no error").expect("an event");
    drop(stream);

    let end = wait_for(&harness.metrics, "the parse ending", |now| {
        now.parses_abandoned + now.parses_failed + now.parses_succeeded > 0
    })
    .await;
    assert_eq!(
        (
            end.parses_abandoned,
            end.parses_failed,
            end.parses_succeeded
        ),
        (1, 0, 0)
    );
    the_slot_is_free(&harness).await;
}

/// The next call gets through a server that has one parse slot.
async fn the_slot_is_free(harness: &common::Harness) {
    let book = common::minimal();
    tokio::time::timeout(PATIENCE, harness.parse_ok(&book))
        .await
        .expect("the slot was not given back");
}

/// The caller's deadline ends a parse that is waiting for its client, long
/// before the 30 s a silent client is otherwise given.
#[tokio::test]
async fn the_callers_deadline_ends_a_parse_in_progress() {
    let harness = common::start_with_window_and_one_slot(WINDOW).await;
    let mut request = Request::new(upload(common::long_book(40, 256 * 1024)));
    request.set_timeout(Duration::from_secs(4));
    let mut client = harness.client.clone();
    let mut stream = client
        .parse_epub(request)
        .await
        .expect("open the call")
        .into_inner();

    // Nothing is read until the server has given up, so the parse is waiting
    // for room when the deadline passes.
    let end = wait_for(&harness.metrics, "the deadline", |now| {
        now.parses_failed > 0
    })
    .await;
    assert_eq!((end.parses_failed, end.parses_abandoned), (1, 0));
    let status = loop {
        match stream.message().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("a book cut short by the deadline ended as a success"),
            Err(status) => break status,
        }
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(status.message().contains("deadline"), "{status:?}");
    the_slot_is_free(&harness).await;
}

/// A whole book that its client did not read in time is dropped too, or a few
/// calls nobody reads would hold more memory than any limit allows. The client
/// is told that it did not get everything.
#[tokio::test]
async fn a_whole_book_that_is_not_read_in_time_ends_at_the_deadline() {
    let harness = common::start_with_window(WINDOW).await;
    let timeout = Duration::from_secs(3);
    let mut request = Request::new(upload(common::long_book(3, 256 * 1024)));
    request.set_timeout(timeout);
    let mut client = untimed_client(&harness).await;
    let started = Instant::now();
    let mut stream = client
        .parse_epub(request)
        .await
        .expect("open the call")
        .into_inner();
    wait_for(&harness.metrics, "the end of the parse", |now| {
        now.parses_succeeded > 0
    })
    .await;
    // Past the deadline as the server counts it, from the call's arrival.
    tokio::time::sleep_until(started + timeout + Duration::from_millis(500)).await;
    let status = loop {
        match stream.message().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("the unread book was still there"),
            Err(status) => break status,
        }
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
}

/// A failed call that nobody reads is cut short after the stall limit too, and
/// not only at a deadline: its client gets the book's own error, without the
/// chapters it left lying.
#[tokio::test]
async fn a_failed_call_that_nobody_reads_drops_its_events() {
    let service = grpc_epub::EpubGrpc::with_metrics(Limits::default(), Metrics::new())
        .with_consumer_stall(Duration::from_millis(300));
    let metrics = service.metrics();
    let harness = common::serve_on(service.into_service(), metrics, Some(WINDOW)).await;
    let mut book = common::long_book(5, 1024 * 1024);
    common::patch_declared_size(&mut book, "OEBPS/text/chap4.xhtml", 10);
    let mut stream = untimed_client(&harness)
        .await
        .parse_epub(Request::new(upload(book)))
        .await
        .expect("open the call")
        .into_inner();
    wait_for(&harness.metrics, "the end of the parse", |now| {
        now.parses_failed > 0
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut chapters = 0;
    let status = loop {
        match stream.message().await {
            Ok(Some(event)) => {
                chapters += usize::from(matches!(
                    event.event,
                    Some(pb::parse_epub_response::Event::Chapter(_))
                ));
            }
            Ok(None) => panic!("a broken book ended well"),
            Err(status) => break status,
        }
    };
    assert!(status.message().contains("chap4"), "{status:?}");
    assert!(chapters < 4, "all {chapters} chapters were kept");
}

/// A client that stops reading ends its call, and hears so when it reads again:
/// a book cut there must not look like a short one.
#[tokio::test]
async fn a_client_that_stops_reading_is_told_that_its_call_ended() {
    let service = grpc_epub::EpubGrpc::with_metrics(Limits::default(), Metrics::new())
        .with_consumer_stall(Duration::from_millis(300));
    let harness = common::start_service(service).await;
    let mut stream = untimed_client(&harness)
        .await
        .parse_epub(Request::new(upload(common::long_book(40, 256 * 1024))))
        .await
        .expect("open the call")
        .into_inner();
    wait_for(&harness.metrics, "the end of the parse", |now| {
        now.parses_failed > 0
    })
    .await;
    assert_eq!(harness.metrics.snapshot().consumer_stalls, 1);
    let mut chapters = 0;
    let status = loop {
        match stream.message().await {
            Ok(Some(_)) => chapters += 1,
            Ok(None) => panic!("the call ended well after {chapters} events"),
            Err(status) => break status,
        }
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(status.message().contains("300 ms"), "{status:?}");
    // Four or so that the transport had taken already. The four that waited
    // behind them are dropped.
    assert!(chapters <= 5, "{chapters} events came after the cut");
}

/// A client that keeps a whole book open without reading it, and without a
/// deadline, keeps its own events and nothing that others wait for.
#[tokio::test]
async fn a_book_nobody_reads_holds_no_slot_and_no_budget() {
    let book = common::long_book(3, 256 * 1024);
    let size = book.len() as u64;
    let service = grpc_epub::EpubGrpc::with_metrics(
        Limits {
            max_concurrent_parses: 1,
            max_document_bytes: size,
            // Room for this book once.
            max_buffered_upload_bytes: size * 3 / 2,
            ..Limits::default()
        },
        Metrics::new(),
    );
    let harness = common::start_service(service).await;
    let mut client = untimed_client(&harness).await;
    let unread = client
        .parse_epub(Request::new(upload(book.clone())))
        .await
        .expect("the call opens");
    wait_for(&harness.metrics, "the end of the parse", |now| {
        now.parses_succeeded > 0
    })
    .await;
    tokio::time::timeout(PATIENCE, harness.parse_ok(&book))
        .await
        .expect("the slot or the budget was not given back");
    drop(unread);
}

/// The last status waits for as long as the client keeps the call open. The
/// parse slot and the upload's share of the budget do not wait with it.
#[tokio::test]
async fn a_status_nobody_reads_holds_no_slot_and_no_budget() {
    let book = common::long_book(40, 256 * 1024);
    let size = book.len() as u64;
    let service = grpc_epub::EpubGrpc::with_metrics(
        Limits {
            max_concurrent_parses: 1,
            max_document_bytes: size,
            // Room for this book once.
            max_buffered_upload_bytes: size * 3 / 2,
            ..Limits::default()
        },
        Metrics::new(),
    );
    let harness = common::start_service(service).await;
    let mut request = Request::new(upload(book.clone()));
    request.set_timeout(Duration::from_secs(2));
    let mut client = untimed_client(&harness).await;
    let unread = client.parse_epub(request).await.expect("the call opens");
    wait_for(&harness.metrics, "the deadline", |now| {
        now.parses_failed > 0
    })
    .await;

    tokio::time::timeout(PATIENCE, harness.parse_ok(&book))
        .await
        .expect("the slot was not given back");
    drop(unread);
}

/// A call whose deadline passes while it waits its turn is told so, and gives
/// back the upload it was holding.
#[tokio::test]
async fn the_callers_deadline_ends_the_wait_for_a_slot() {
    let first_book = common::long_book(40, 256 * 1024);
    let second_book = common::long_book(8, 256 * 1024);
    let budget = (first_book.len() + second_book.len() * 3 / 2) as u64;
    let service = grpc_epub::EpubGrpc::with_metrics(
        Limits {
            max_concurrent_parses: 1,
            max_document_bytes: first_book.len() as u64,
            max_buffered_upload_bytes: budget,
            ..Limits::default()
        },
        Metrics::new(),
    );
    let harness = common::start_service(service).await;

    // The first call keeps the only slot: its client opens it and reads
    // nothing.
    let mut client = untimed_client(&harness).await;
    let first = client
        .parse_epub(upload(first_book))
        .await
        .expect("the first call opens");

    // Twice, because a call that kept its share of the budget would leave no
    // room for the next one.
    for _ in 0..2 {
        let mut request = Request::new(upload(second_book.clone()));
        request.set_timeout(Duration::from_secs(1));
        let status = client
            .parse_epub(request)
            .await
            .expect_err("there is no slot for this call");
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(status.message().contains("parse slot"), "{status:?}");
    }
    assert_eq!(harness.metrics.snapshot().parses_started, 1);
    drop(first);
}

/// A call that never says what it wants ends at the caller's deadline.
#[tokio::test]
async fn the_callers_deadline_ends_the_wait_for_options() {
    let harness = common::start_with(Limits::default()).await;
    let mut request = Request::new(tokio_stream::pending());
    request.set_timeout(Duration::from_millis(500));
    let status = untimed_client(&harness)
        .await
        .parse_epub(request)
        .await
        .expect_err("no options ever come");
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(status.message().contains("options"), "{status:?}");
}

/// The service on a machine so busy that a handler gets its turn long after
/// its call arrived.
struct Late(grpc_epub::EpubGrpc);

#[tonic::async_trait]
impl EpubParseService for Late {
    type ParseEpubStream = <grpc_epub::EpubGrpc as EpubParseService>::ParseEpubStream;

    async fn parse_epub(
        &self,
        request: Request<Streaming<pb::ParseEpubRequest>>,
    ) -> Result<Response<Self::ParseEpubStream>, Status> {
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.0.parse_epub(request).await
    }

    async fn get_service_info(
        &self,
        request: Request<pb::GetServiceInfoRequest>,
    ) -> Result<Response<pb::GetServiceInfoResponse>, Status> {
        self.0.get_service_info(request).await
    }
}

/// The deadline counts from the call's arrival, as tonic's own timer does.
/// Counted from the handler's start it would come after that timer, which
/// answers `CANCELLED`.
#[tokio::test]
async fn a_handler_that_starts_late_still_answers_first() {
    let service = grpc_epub::EpubGrpc::new(Limits::default());
    let metrics = service.metrics();
    let server = EpubParseServiceServer::new(Late(service));
    let harness = common::serve_on(server, metrics, None).await;
    let mut request = Request::new(tokio_stream::pending());
    request.set_timeout(Duration::from_secs(1));
    let status = untimed_client(&harness)
        .await
        .parse_epub(request)
        .await
        .expect_err("no options ever come");
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
}

/// An upload that never finishes ends at the caller's deadline too.
#[tokio::test]
async fn the_callers_deadline_ends_an_unfinished_upload() {
    let harness = common::start_with(Limits::default()).await;
    let (tx, rx) = mpsc::channel(1);
    tx.send(pb::ParseEpubRequest {
        frame: Some(pb::parse_epub_request::Frame::Options(
            pb::ParseOptions::default(),
        )),
    })
    .await
    .expect("options");
    let mut request = Request::new(tokio_stream::wrappers::ReceiverStream::new(rx));
    request.set_timeout(Duration::from_millis(500));
    let mut client = untimed_client(&harness).await;
    let status = client
        .parse_epub(request)
        .await
        .expect_err("the upload never ends");
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(status.message().contains("upload"), "{status:?}");
    drop(tx);
}

/// A deadline that cannot be read is refused rather than ignored, and a
/// generous one changes nothing.
#[tokio::test]
async fn a_deadline_is_read_or_refused() {
    let harness = common::start_with(Limits::default()).await;
    let mut client = harness.client.clone();

    let mut request = Request::new(upload(common::minimal()));
    request
        .metadata_mut()
        .insert("grpc-timeout", "soon".parse().expect("a header value"));
    let status = client
        .parse_epub(request)
        .await
        .expect_err("`soon` is not a timeout");
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");

    let mut request = Request::new(upload(common::minimal()));
    request.set_timeout(Duration::from_secs(600));
    let mut stream = client
        .parse_epub(request)
        .await
        .expect("open the call")
        .into_inner();
    let mut last = None;
    while let Some(event) = stream.message().await.expect("no error") {
        last = event.event;
    }
    assert!(matches!(
        last,
        Some(pb::parse_epub_response::Event::Status(_))
    ));
    let metrics = Arc::clone(&harness.metrics);
    wait_for(&metrics, "the parse being counted", |now| {
        now.parses_succeeded == 1
    })
    .await;
}
