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
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::{Code, Request};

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

/// A client of the harness's server over an [`Untimed`] connection.
async fn untimed_client(harness: &common::Harness) -> EpubParseServiceClient<Untimed> {
    let socket = tokio::net::TcpStream::connect(harness.addr)
        .await
        .expect("connect");
    let (sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(socket))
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
        &book_with_a_large_first_entry(),
        &Effective::default(),
        &metrics,
        &sink,
    );
    assert!(matches!(outcome, Outcome::Abandoned), "{outcome:?}");
    let read = metrics.snapshot().bytes_inflated;
    assert!(read <= ONE_READ, "{read} bytes were read for nobody");
}

/// So does a deadline that has passed, and the call says why it ended.
#[test]
fn an_entry_stops_inflating_once_the_deadline_has_passed() {
    let metrics = Metrics::new();
    let (tx, _rx) = mpsc::channel(1);
    let sink = Sink::new(tx, PATIENCE, None).with_deadline(Some(Instant::now()));
    let outcome = extract::run(
        &book_with_a_large_first_entry(),
        &Effective::default(),
        &metrics,
        &sink,
    );
    let Outcome::Failed(status) = outcome else {
        panic!("a passed deadline fails the call, got {outcome:?}");
    };
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    let read = metrics.snapshot().bytes_inflated;
    assert!(read <= ONE_READ, "{read} bytes were read past the deadline");
}

/// A client that hangs up is counted as gone, not as a parse that failed.
#[tokio::test]
async fn a_client_that_hangs_up_is_counted_as_abandoned() {
    let harness = common::start_with_window(WINDOW).await;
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
}

/// The caller's deadline ends a parse that is waiting for its client, long
/// before the 30 s a silent client is otherwise given.
#[tokio::test]
async fn the_callers_deadline_ends_a_parse_in_progress() {
    let harness = common::start_with_window(WINDOW).await;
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
