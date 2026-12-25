// SPDX-License-Identifier: Apache-2.0

//! What a package document may make the server build.
//!
//! The archive's entry cap says nothing about it: an OPF may name files that
//! do not exist, so one entry of a small archive can list millions of items.

mod common;

use grpc_epub::archive::MAX_PACKAGE_DOCUMENT_BYTES;
use grpc_epub::extract::{self, MAX_CUE_BYTES, Outcome, Sink};
use grpc_epub::limits::{DEFAULT_MAX_ENTRIES, Effective, Limits};
use grpc_epub::metrics::Metrics;
use grpc_epub::proto::v1 as pb;
use grpc_epub::upload::Upload;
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

/// Exactly as many as the README allows, on a server whose cap is raised.
#[tokio::test]
async fn a_raised_entry_cap_allows_a_longer_manifest() {
    let harness = common::start_with(Limits {
        max_entries: DEFAULT_MAX_ENTRIES + 5,
        ..Limits::default()
    })
    .await;
    let events = harness
        .parse_ok(&book(&many(ITEMS + 10 - 2, missing_item), "", ""))
        .await;
    assert_eq!(
        common::status(&events).resources_skipped as usize,
        ITEMS + 10 - 2
    );
    let over = book(&many(ITEMS + 10 - 1, missing_item), "", "");
    refused(&harness, &over, "20010 manifest items").await;
}

/// The archive may hold exactly `max_entries` files.
#[tokio::test]
async fn an_archive_of_exactly_the_entry_cap_is_read() {
    let archive = book("", "", "");
    let entries = 4;
    for (max_entries, fits) in [(entries, true), (entries - 1, false)] {
        let harness = common::start_with(Limits {
            max_entries,
            ..Limits::default()
        })
        .await;
        let parsed = harness.parse(&archive, pb::ParseOptions::default()).await;
        assert_eq!(parsed.is_ok(), fits, "{max_entries}");
    }
}

/// One overlay named by many chapters: every chapter gets its cues until they
/// take too much memory, whether by their text or by their number.
#[test]
fn the_cues_of_a_book_take_only_so_much_memory() {
    const OWNERS: usize = 400;
    let owners = many(OWNERS, |at| {
        format!(
            "<item id=\"o{at}\" href=\"text/chap1.xhtml\" media-type=\"image/png\" media-overlay=\"ov\"/>"
        )
    });
    let one_long = format!(
        "<par id=\"{}\"><text src=\"a\"/></par>",
        "x".repeat(3 << 20)
    );
    let limits = Effective {
        parse_media_overlays: true,
        ..Effective::default()
    };
    let long_paths = format!(
        "<par><text src=\"a\"/><audio src=\"{}\"/></par>",
        "x".repeat(1000)
    )
    .repeat(2000);
    for cues in [
        one_long,
        long_paths,
        "<par><text src=\"a\"/></par>".repeat(19_999),
    ] {
        // The last owner names the same file by another path, which the pass
        // never gets to. Debug builds assert that nothing is still held.
        let manifest = owners.clone()
            + "<item id=\"ov\" href=\"o%20v.smil\" media-type=\"application/smil+xml\"/>\
               <item id=\"ov2\" href=\"o%2520v.smil\" media-type=\"application/smil+xml\"/>\
               <item id=\"o\" href=\"text/chap1.xhtml\" media-type=\"image/png\" media-overlay=\"ov2\"/>";
        let opf = common::package(
            &format!(
                "<item id=\"c\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\"/>{manifest}"
            ),
            "<itemref idref=\"c\"/>",
        );
        let archive = common::shell()
            .add_stored(common::OPF_PATH, opf)
            .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
            .add_stored(
                "OEBPS/o%20v.smil",
                format!("<smil><body>{cues}</body></smil>"),
            )
            .build();
        // Room for every event, so none of them has to wait.
        let (tx, mut rx) = tokio::sync::mpsc::channel(OWNERS + 10);
        let sink = Sink::new(tx, std::time::Duration::from_secs(60), None);
        let outcome = extract::run(
            &Upload::whole(&archive),
            &limits,
            &Metrics::new(),
            &sink,
            std::time::Instant::now(),
        );
        assert!(matches!(outcome, Outcome::Complete), "{outcome:?}");
        drop(sink);
        let mut events = Vec::new();
        while let Some(message) = rx.blocking_recv() {
            events.push(message.expect("no error").event.expect("an event"));
        }
        let overlays = common::overlays(&events);
        let sent = overlays.len();
        let bytes: usize = overlays
            .iter()
            .flat_map(|overlay| &overlay.cues)
            .map(|cue| {
                size_of_val(cue) + cue.text_href.len() + cue.audio_href.len() + cue.identifier.len()
            })
            .sum();
        let status = common::status(&events);
        assert!(sent > 0, "{status:?}");
        assert!(bytes <= MAX_CUE_BYTES, "{bytes}");
        assert!(bytes + bytes / sent + 100_000 > MAX_CUE_BYTES, "{bytes}");
        let left_out: Vec<_> = status
            .warnings
            .iter()
            .filter(|warning| warning.code() == pb::ParseWarningCode::IncompleteStructure)
            .collect();
        assert_eq!(left_out.len(), 1, "{left_out:?}");
        assert_eq!(left_out[0].href, "OEBPS/o v.smil");
        let count = format!("last {} media overlays", OWNERS + 1 - sent);
        assert!(left_out[0].message.contains(&count), "{left_out:?}");
    }
}

/// A navigation document or an overlay over the cap costs the book its
/// outline or its cues, and nothing else.
#[tokio::test]
async fn an_oversized_navigation_document_or_overlay_is_left_unread() {
    let cap = usize::try_from(MAX_PACKAGE_DOCUMENT_BYTES).expect("it fits");
    let padded = |document: &str, size: usize| {
        format!("{document}<!--{}-->", " ".repeat(size - document.len() - 7))
    };
    let manifest = "\
        <item id=\"c\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\" media-overlay=\"ov\"/>\
        <item id=\"t\" href=\"toc.ncx\" media-type=\"application/x-dtbncx+xml\"/>\
        <item id=\"ov\" href=\"overlays/chap1.smil\" media-type=\"application/smil+xml\"/>";
    let opf = common::package(manifest, "<itemref idref=\"c\"/>").replacen(
        "<spine",
        "<spine toc=\"t\"",
        1,
    );
    for (size, read) in [(cap, 1), (cap + 1, 0)] {
        let archive = common::shell()
            .add_stored(common::OPF_PATH, opf.clone())
            .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
            .add_stored("OEBPS/toc.ncx", padded(&common::ncx_xml(), size))
            .add_stored(common::OVERLAY, padded(&common::smil_xml(), size))
            .build();
        let (tx, mut rx) = tokio::sync::mpsc::channel(100);
        let limits = Effective {
            parse_media_overlays: true,
            parse_navigation: true,
            ..Effective::default()
        };
        let sink = Sink::new(tx, std::time::Duration::from_secs(60), None);
        let outcome = extract::run(
            &Upload::whole(&archive),
            &limits,
            &Metrics::new(),
            &sink,
            std::time::Instant::now(),
        );
        assert!(matches!(outcome, Outcome::Complete), "{outcome:?}");
        drop(sink);
        let mut events = Vec::new();
        while let Some(message) = rx.recv().await {
            events.push(message.expect("no error").event.expect("an event"));
        }
        assert_eq!(common::overlays(&events).len(), read, "{size}");
        assert_eq!(
            usize::from(common::navigation(&events).is_some()),
            read,
            "{size}"
        );
        assert_eq!(common::chapters(&events).len(), 1, "{size}");
        let unread: Vec<&str> = common::status(&events)
            .warnings
            .iter()
            .filter(|warning| warning.message.contains("16777217 bytes"))
            .map(|warning| warning.href.as_str())
            .collect();
        let expected: &[&str] = if read == 0 {
            &["OEBPS/toc.ncx", common::OVERLAY]
        } else {
            &[]
        };
        assert_eq!(unread, expected);
    }
}
