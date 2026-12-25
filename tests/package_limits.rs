// SPDX-License-Identifier: Apache-2.0

//! What a package document may make the server build.
//!
//! The archive's entry cap says nothing about it: an OPF may name files that
//! do not exist, so one entry of a small archive can list millions of items.

mod common;

use grpc_epub::archive::MAX_PACKAGE_DOCUMENT_BYTES;
use grpc_epub::limits::DEFAULT_MAX_ENTRIES;
use grpc_epub::proto::v1 as pb;
use prost::Message as _;
use tonic::Code;

/// Most manifest items, and most spine items, under the default limits.
const ITEMS: usize = 2 * DEFAULT_MAX_ENTRIES as usize;

/// Most metadata elements.
const METADATA: usize = 10_000;

/// A book with one chapter, and `manifest`, `spine` and `metadata` elements
/// on top of what that takes, whose lists hold two, one and five.
fn book(manifest: &str, spine: &str, metadata: &str) -> Vec<u8> {
    let opf = common::package(
        &format!(
            "<item id=\"c\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\"/>\
             <item id=\"d\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\"/>{manifest}"
        ),
        &format!("<itemref idref=\"c\"/>{spine}"),
    );
    let opf = opf.replacen("</metadata>", &format!("{metadata}</metadata>"), 1);
    common::shell()
        .add_stored(common::OPF_PATH, opf)
        .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
        .build()
}

/// `count` elements, each written by `element` from its number.
fn many(count: usize, element: impl Fn(usize) -> String) -> String {
    (0..count).map(element).collect()
}

/// A manifest item for a file that the archive does not have.
fn missing_item(at: usize) -> String {
    format!("<item id=\"m{at}\" href=\"m{at}\" media-type=\"image/png\"/>")
}

/// The metadata elements the fixture's OPF has by itself.
async fn metadata_of_the_fixture(harness: &common::Harness) -> usize {
    let events = harness.parse_ok(&book("", "", "")).await;
    common::info(&events).metadata.len()
}

/// Parse `archive`, which must be refused for listing too many `what`.
async fn refused(harness: &common::Harness, archive: &[u8], what: &str) {
    let status = harness
        .parse_chunked(archive, pb::ParseOptions::default(), 1 << 20)
        .await
        .expect_err("it lists too much");
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert!(status.message().contains(what), "{}", status.message());
}

#[tokio::test]
async fn a_manifest_lists_only_so_many_items() {
    let harness = common::start().await;
    let fits = book(&many(ITEMS - 2, missing_item), "", "");
    let events = harness.parse_ok(&fits).await;
    assert_eq!(
        common::status(&events).resources_skipped as usize,
        ITEMS - 2
    );
    let over = book(&many(ITEMS - 1, missing_item), "", "");
    refused(&harness, &over, "20000 manifest items").await;
}

#[tokio::test]
async fn a_spine_lists_only_so_many_items() {
    let harness = common::start().await;
    let itemref = |_| "<itemref idref=\"c\"/>".to_owned();
    let events = harness
        .parse_ok(&book("", &many(ITEMS - 1, itemref), ""))
        .await;
    assert_eq!(common::chapters(&events).len(), 1);
    let over = book("", &many(ITEMS, itemref), "");
    refused(&harness, &over, "20000 spine items").await;
}

/// Entries of every kind count together: a refinement whose target is missing
/// becomes an entry, and one that has a target is searched for among them.
#[tokio::test]
async fn metadata_holds_only_so_many_elements() {
    let harness = common::start().await;
    let element = |at: usize| match at % 4 {
        0 => format!("<dc:subject>s{at}</dc:subject>"),
        1 => format!("<meta name=\"n{at}\" content=\"v\"/>"),
        2 => format!("<meta refines=\"#gone{at}\" property=\"role\">r</meta>"),
        _ => format!("<meta refines=\"#x{at}\" property=\"p\"/>"),
    };
    let room = METADATA - metadata_of_the_fixture(&harness).await;
    let events = harness.parse_ok(&book("", "", &many(room, element))).await;
    let info = common::info(&events);
    assert_eq!(info.metadata.len(), METADATA);
    assert!(
        info.encoded_len() < 4 << 20,
        "a client with the default receive limit takes it: {} bytes",
        info.encoded_len()
    );
    let over = book("", "", &many(room + 1, element));
    refused(&harness, &over, "10000 metadata elements").await;
}

/// The limit follows `max_entries` up and not down: a caller that wants small
/// archives still gets a book that names many remote files.
#[tokio::test]
async fn a_caller_who_wants_few_entries_may_have_a_long_manifest() {
    let harness = common::start().await;
    let options = pb::ParseOptions {
        max_entries: 10,
        ..Default::default()
    };
    let archive = book(&many(100, missing_item), "", "");
    let events = harness.parse(&archive, options).await.expect("it parses");
    assert_eq!(common::status(&events).resources_skipped, 100);
}

#[tokio::test]
async fn a_package_document_over_the_cap_is_never_inflated() {
    let harness = common::start().await;
    let cap = usize::try_from(MAX_PACKAGE_DOCUMENT_BYTES).expect("it fits");
    let padded = |document: String, size: usize| {
        let comment = size - document.len();
        document + &format!("<!--{}-->", " ".repeat(comment - "<!---->".len()))
    };
    let with = |container: String, opf: String| {
        common::Builder::new()
            .add_stored("mimetype", "application/epub+zip")
            .add_stored("META-INF/container.xml", container)
            .add_stored(common::OPF_PATH, opf)
            .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
            .build()
    };
    let container = common::container_xml(common::OPF_PATH);
    let opf = common::opf_xml(&[("ch1", "text/chap1.xhtml")], &[]);

    for fits in [
        with(padded(container.clone(), cap), opf.clone()),
        with(container.clone(), padded(opf.clone(), cap)),
    ] {
        let events = harness
            .parse_chunked(&fits, pb::ParseOptions::default(), 1 << 20)
            .await
            .expect("it parses");
        assert_eq!(common::chapters(&events).len(), 1);
    }

    let before = harness.metrics.snapshot().bytes_inflated;
    let over = with(container.clone(), padded(opf.clone(), cap + 1));
    refused(&harness, &over, "content.opf").await;
    let over = with(padded(container.clone(), cap + 1), opf.clone());
    refused(&harness, &over, "container.xml").await;
    let descriptor = padded("<encryption></encryption>".to_owned(), cap + 1);
    let over = common::shell()
        .add_stored("META-INF/encryption.xml", descriptor)
        .add(common::OPF_PATH, opf)
        .build();
    refused(&harness, &over, "encryption.xml").await;
    let inflated = harness.metrics.snapshot().bytes_inflated - before;
    assert!(inflated < 10_000, "{inflated} bytes were inflated");
}

/// A forged directory is refused as soon as it holds too much, while its
/// client goes on sending.
#[tokio::test]
async fn too_many_directory_records_end_the_upload() {
    let harness = common::start().await;
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let forged = b"PK\x01\x02".repeat(DEFAULT_MAX_ENTRIES as usize + 1);
    for frame in [
        pb::parse_epub_request::Frame::Options(pb::ParseOptions::default()),
        pb::parse_epub_request::Frame::Chunk(forged.clone()),
    ] {
        tx.send(pb::ParseEpubRequest { frame: Some(frame) })
            .await
            .expect("room");
    }
    let mut client = harness.client.clone();
    let call = client.parse_epub(tokio_stream::wrappers::ReceiverStream::new(rx));
    let status = tokio::time::timeout(std::time::Duration::from_secs(20), call)
        .await
        .expect("the server waited for the end of the upload")
        .expect_err("over the entry cap");
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
    assert_eq!(
        harness.metrics.snapshot().bytes_uploaded,
        forged.len() as u64
    );
    drop(tx);
}
