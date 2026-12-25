// SPDX-License-Identifier: Apache-2.0

//! What a book can say about itself, end to end.
//!
//! The parsers are unit-tested in `src/nav.rs`, `src/smil.rs` and `src/opf.rs`
//! against bytes the tests hand them directly. What is tested here is the
//! *wiring*: that a real archive going through a real server produces the
//! navigation and overlay events, that they arrive where the contract says
//! they do, that they reach `Document.outline` and `Document.source_meta`, and
//! that the options which turn them off turn them all the way off.

mod common;

use grpc_epub::document_fold::integrity_errors;
use grpc_epub::proto::v1 as pb;

/// Options that ask for the projection and nothing else.
fn with_document() -> pb::ParseOptions {
    pb::ParseOptions {
        emit_document: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn the_navigation_document_arrives_after_info_and_before_the_chapters() {
    let harness = common::start().await;
    let events = harness.parse_ok(&common::with_nav()).await;

    assert_eq!(
        common::shape(&events),
        [
            "info",
            "navigation",
            "resource",
            "chapter",
            "chapter",
            "resource",
            "status"
        ],
        "navigation is contracted to precede the chapters; the nav document's own bytes \
         still go out as a resource when its entry is reached"
    );

    let navigation = common::navigation(&events).expect("a navigation event");
    assert_eq!(navigation.source_href, "OEBPS/nav.xhtml");
    assert!(!navigation.from_ncx);
    assert_eq!(navigation.toc.len(), 1, "one top-level entry, one nested");
    assert_eq!(navigation.toc[0].label, "Chapter One");
    assert_eq!(navigation.toc[0].href, "OEBPS/text/chap1.xhtml");
    assert_eq!(navigation.toc[0].children.len(), 1);
    assert_eq!(
        navigation.toc[0].children[0].href,
        "OEBPS/text/chap2.xhtml#part2"
    );
    assert_eq!(navigation.toc[0].children[0].depth, 1);
}

#[tokio::test]
async fn the_nav_document_bytes_are_still_delivered_verbatim() {
    let harness = common::start().await;
    let events = harness.parse_ok(&common::with_nav()).await;

    let nav = common::resources(&events)
        .into_iter()
        .find(|resource| resource.href == "OEBPS/nav.xhtml")
        .expect("the nav document is an ordinary resource too");
    assert_eq!(
        nav.content,
        common::nav_xhtml().into_bytes(),
        "parsing a document is not a licence to stop shipping it"
    );
    assert_eq!(nav.kind, pb::ResourceKind::Document as i32);
    assert_eq!(nav.properties, ["nav"]);
}

#[tokio::test]
async fn reading_the_navigation_charges_the_budget_once() {
    let harness = common::start().await;
    let with = harness.parse_ok(&common::with_nav()).await;
    let without = harness
        .parse(
            &common::with_nav(),
            pb::ParseOptions {
                parse_navigation: Some(false),
                ..Default::default()
            },
        )
        .await
        .expect("the book should parse");

    // The nav document is inflated before the chapters so it can be parsed,
    // and handed back rather than re-inflated when the walk reaches it. If it
    // were inflated twice, the parsing run would show it.
    assert_eq!(
        common::status(&with).uncompressed_bytes,
        common::status(&without).uncompressed_bytes,
        "the same archive costs the same to unpack whether or not its outline is read"
    );
    assert_eq!(
        common::status(&with).entries_read,
        common::status(&without).entries_read
    );
}

/// An EPUB 3 book that lists its navigation document in the spine, as many
/// do so a reader can page to the table of contents.
fn nav_in_spine() -> Vec<u8> {
    common::shell()
        .add(
            common::OPF_PATH,
            common::package(
                "    <item id=\"nav\" href=\"nav.xhtml\" media-type=\"application/xhtml+xml\" \
                 properties=\"nav\"/>\n    \
                 <item id=\"ch1\" href=\"text/chap1.xhtml\" \
                 media-type=\"application/xhtml+xml\"/>\n    \
                 <item id=\"ch2\" href=\"text/chap2.xhtml\" \
                 media-type=\"application/xhtml+xml\"/>\n",
                "    <itemref idref=\"nav\"/>\n    <itemref idref=\"ch1\"/>\n    \
                 <itemref idref=\"ch2\"/>\n",
            ),
        )
        .add(common::NAV, common::nav_xhtml())
        .add(
            common::CHAP1,
            common::chapter_xhtml("Chapter One", "The first chapter."),
        )
        .add(
            common::CHAP2,
            common::chapter_xhtml("Chapter Two", "The second chapter."),
        )
        .build()
}

/// A navigation document in the spine is read ahead to be parsed and then
/// sent as its chapter from those same bytes, not inflated a second time.
#[tokio::test]
async fn a_navigation_document_in_the_spine_is_inflated_once() {
    let harness = common::start().await;
    let with = harness.parse_ok(&nav_in_spine()).await;
    let without = harness
        .parse(
            &nav_in_spine(),
            pb::ParseOptions {
                parse_navigation: Some(false),
                ..Default::default()
            },
        )
        .await
        .expect("the book should parse");

    assert!(common::navigation(&with).is_some());
    let chapters = common::chapters(&with);
    assert_eq!(chapters[0].href, common::NAV);
    assert_eq!(chapters[0].content, common::nav_xhtml().into_bytes());
    assert!(
        common::resources(&with).is_empty(),
        "the nav document is a chapter here, so it is not a resource as well"
    );
    assert_eq!(
        common::status(&with).uncompressed_bytes,
        common::status(&without).uncompressed_bytes,
        "reading the outline must not charge the nav document twice"
    );
    assert_eq!(
        common::status(&with).entries_read,
        common::status(&without).entries_read
    );
}

/// The default book narrated chapter by chapter from one shared overlay.
fn shared_overlay() -> Vec<u8> {
    let manifest = "\
    <item id=\"ch1\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\" \
     media-overlay=\"ov\"/>\n\
    <item id=\"ch2\" href=\"text/chap2.xhtml\" media-type=\"application/xhtml+xml\" \
     media-overlay=\"ov\"/>\n\
    <item id=\"ov\" href=\"overlays/chap1.smil\" media-type=\"application/smil+xml\"/>\n";
    common::shell()
        .add(
            common::OPF_PATH,
            common::package(
                manifest,
                "    <itemref idref=\"ch1\"/>\n    <itemref idref=\"ch2\"/>\n",
            ),
        )
        .add(common::OVERLAY, common::smil_xml())
        .add(
            common::CHAP1,
            common::chapter_xhtml("Chapter One", "The first chapter."),
        )
        .add(
            common::CHAP2,
            common::chapter_xhtml("Chapter Two", "The second chapter."),
        )
        .build()
}

/// An overlay read for its cues is not held for the rest of the call when
/// the walk will not send it, and is inflated once however many chapters it
/// narrates.
///
/// SMIL classifies as `Other`, which the default options do not send, so
/// held for the walk it would have sat in memory until the call ended, every
/// overlay of a narrated book at once. Debug builds assert at the end of
/// every parse that nothing read ahead is still held.
#[tokio::test]
async fn an_overlay_read_for_its_cues_is_inflated_once_and_not_held() {
    let harness = common::start().await;
    let overlays_on = pb::ParseOptions {
        parse_media_overlays: Some(true),
        ..Default::default()
    };

    let parsed = harness
        .parse(&shared_overlay(), overlays_on)
        .await
        .expect("the book should parse");
    assert_eq!(
        common::overlays(&parsed).len(),
        2,
        "one per narrated chapter"
    );
    assert!(
        common::resources(&parsed).is_empty(),
        "SMIL is not sent by default"
    );
    let unparsed = harness.parse_ok(&shared_overlay()).await;
    assert_eq!(
        common::status(&parsed).entries_read,
        common::status(&unparsed).entries_read + 1,
        "the shared overlay is inflated once, not once per chapter"
    );

    // Asked for as well, its bytes go out once, from the same inflation.
    let everything = pb::ParseOptions {
        parse_media_overlays: Some(true),
        include_all_resources: Some(true),
        ..Default::default()
    };
    let sent = harness
        .parse(&shared_overlay(), everything)
        .await
        .expect("the book should parse");
    let smil: Vec<&pb::Resource> = common::resources(&sent)
        .into_iter()
        .filter(|resource| resource.href == common::OVERLAY)
        .collect();
    assert_eq!(smil.len(), 1);
    assert_eq!(smil[0].content, common::smil_xml().into_bytes());
    assert_eq!(
        common::status(&sent).entries_read,
        common::status(&parsed).entries_read
    );
}

/// Every chapter gets its own overlay, in the order of the manifest, and all
/// paths are the manifest's. This book spells a space `%20` in the names of
/// its files as well, so its entries have other names than its hrefs mean.
#[tokio::test]
async fn cues_name_the_paths_of_the_chapters_and_resources() {
    let item = |at: usize| {
        format!(
            "<item id=\"c{at}\" href=\"Part%201/ch%20{at}.xhtml\" \
             media-type=\"application/xhtml+xml\" media-overlay=\"o{at}\"/>\
             <item id=\"o{at}\" href=\"Part%201/ch%20{at}.smil\" \
             media-type=\"application/smil+xml\"/>"
        )
    };
    let mut book = common::shell().add(
        common::OPF_PATH,
        common::package(
            &(item(1) + &item(2)),
            "<itemref idref=\"c1\"/><itemref idref=\"c2\"/>",
        ),
    );
    for at in [1, 2] {
        book = book
            .add(
                &format!("OEBPS/Part%201/ch%20{at}.xhtml"),
                common::chapter_xhtml("One", "Text"),
            )
            .add(
                &format!("OEBPS/Part%201/ch%20{at}.smil"),
                format!(
                    "<smil><body><par><text src=\"ch%20{at}.xhtml#s\"/>\
                     <audio src=\"ch%20{at}.mp3\"/></par></body></smil>"
                ),
            );
    }
    let options = pb::ParseOptions {
        parse_media_overlays: Some(true),
        ..Default::default()
    };
    let harness = common::start().await;
    let events = harness
        .parse(&book.build(), options)
        .await
        .expect("it parses");
    let (chapters, overlays) = (common::chapters(&events), common::overlays(&events));
    assert_eq!((chapters.len(), overlays.len()), (2, 2));
    for (at, (chapter, overlay)) in chapters.iter().zip(overlays).enumerate() {
        let stem = format!("OEBPS/Part 1/ch {}", at + 1);
        assert_eq!(chapter.href, format!("{stem}.xhtml"));
        assert_eq!(chapter.media_overlay_href, format!("{stem}.smil"));
        assert_eq!(overlay.chapter_href, chapter.href);
        assert_eq!(overlay.source_href, chapter.media_overlay_href);
        assert_eq!(overlay.cues[0].text_href, format!("{stem}.xhtml#s"));
        assert_eq!(overlay.cues[0].audio_href, format!("{stem}.mp3"));
    }
}

/// Two hrefs may reach one entry: `%20` as the producer wrote it, and `%2520`
/// as the specification wants that name spelled. The entry is still inflated
/// once, and each overlay's cues are resolved against its own path.
#[tokio::test]
async fn an_overlay_reached_by_two_paths_is_inflated_once() {
    let manifest = "\
        <item id=\"c1\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\" media-overlay=\"o1\"/>\
        <item id=\"c2\" href=\"text/chap2.xhtml\" media-type=\"application/xhtml+xml\" media-overlay=\"o2\"/>\
        <item id=\"o1\" href=\"a%201/o.smil\" media-type=\"application/smil+xml\"/>\
        <item id=\"o2\" href=\"a%25201/o.smil\" media-type=\"application/smil+xml\"/>";
    let book = common::shell()
        .add(
            common::OPF_PATH,
            common::package(manifest, "<itemref idref=\"c1\"/><itemref idref=\"c2\"/>"),
        )
        .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
        .add(common::CHAP2, common::chapter_xhtml("Two", "Text"))
        .add(
            "OEBPS/a%201/o.smil",
            "<smil><body><par><text src=\"t.xhtml\"/></par></body></smil>",
        )
        .build();
    let options = pb::ParseOptions {
        parse_media_overlays: Some(true),
        ..Default::default()
    };
    let harness = common::start().await;
    let events = harness.parse(&book, options).await.expect("it parses");
    let paths: Vec<_> = common::overlays(&events)
        .iter()
        .map(|overlay| (&overlay.source_href[..], &overlay.cues[0].text_href[..]))
        .collect();
    assert_eq!(
        paths,
        [
            ("OEBPS/a 1/o.smil", "OEBPS/a 1/t.xhtml"),
            ("OEBPS/a%201/o.smil", "OEBPS/a%201/t.xhtml"),
        ]
    );
    let without = harness.parse_ok(&book).await;
    assert_eq!(
        common::status(&events).entries_read,
        common::status(&without).entries_read + 1
    );
}

/// Nor is a path always one entry: when no entry has the decoded name, each
/// href falls back to the entry it spells.
#[tokio::test]
async fn two_overlays_with_one_path_keep_their_own_cues() {
    let manifest = "\
        <item id=\"c1\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\" media-overlay=\"o1\"/>\
        <item id=\"c2\" href=\"text/chap2.xhtml\" media-type=\"application/xhtml+xml\" media-overlay=\"o2\"/>\
        <item id=\"o1\" href=\"a%20b/o.smil\" media-type=\"application/smil+xml\"/>\
        <item id=\"o2\" href=\"a%20b%2Fo.smil\" media-type=\"application/smil+xml\"/>";
    let smil = |text: &str| format!("<smil><body><par><text src=\"{text}\"/></par></body></smil>");
    let book = common::shell()
        .add(
            common::OPF_PATH,
            common::package(manifest, "<itemref idref=\"c1\"/><itemref idref=\"c2\"/>"),
        )
        .add(common::CHAP1, common::chapter_xhtml("One", "Text"))
        .add(common::CHAP2, common::chapter_xhtml("Two", "Text"))
        .add("OEBPS/a%20b/o.smil", smil("one.xhtml"))
        .add("OEBPS/a%20b%2Fo.smil", smil("two.xhtml"))
        .build();
    let options = pb::ParseOptions {
        parse_media_overlays: Some(true),
        ..Default::default()
    };
    let harness = common::start().await;
    let events = harness.parse(&book, options).await.expect("it parses");
    let texts: Vec<_> = common::overlays(&events)
        .iter()
        .map(|overlay| &overlay.cues[0].text_href[..])
        .collect();
    assert_eq!(texts, ["OEBPS/a b/one.xhtml", "OEBPS/a b/two.xhtml"]);
}

#[tokio::test]
async fn an_epub_2_book_falls_back_to_its_ncx() {
    let harness = common::start().await;
    let events = harness.parse_ok(&common::with_ncx()).await;

    let navigation = common::navigation(&events).expect("a navigation event");
    assert!(
        navigation.from_ncx,
        "no manifest carries a `nav` property, so the spine's `toc` is the only pointer"
    );
    assert_eq!(navigation.source_href, "OEBPS/toc.ncx");
    assert_eq!(navigation.toc[0].label, "Chapter One");
    assert_eq!(navigation.toc[0].children[0].label, "Chapter Two");

    let info = common::info(&events);
    assert_eq!(info.ncx_href, "OEBPS/toc.ncx");
    assert_eq!(info.nav_href, "", "this book has no navigation document");
}

#[tokio::test]
async fn turning_navigation_off_removes_the_event_and_the_outline() {
    let harness = common::start().await;
    let events = harness
        .parse(
            &common::with_nav(),
            pb::ParseOptions {
                emit_document: true,
                parse_navigation: Some(false),
                ..Default::default()
            },
        )
        .await
        .expect("the book should parse");

    assert!(common::navigation(&events).is_none());
    let document = common::documents(&events)[0];
    assert!(document.outline.is_empty());
    assert!(integrity_errors(document).is_empty());
}

#[tokio::test]
async fn the_outline_points_at_the_chapter_groups_it_names() {
    let harness = common::start().await;
    let events = harness
        .parse(&common::with_nav(), with_document())
        .await
        .expect("the book should parse");
    let document = common::documents(&events)[0];

    let titles: Vec<&str> = document
        .outline
        .iter()
        .map(|entry| entry.title.as_str())
        .collect();
    assert_eq!(titles, ["Chapter One", "Chapter Two"]);
    assert_eq!(document.outline[0].level, 0);
    assert_eq!(document.outline[1].level, 1);

    assert_eq!(
        document.outline[0]
            .target
            .as_ref()
            .map(|t| t.r#ref.as_str()),
        Some("#/groups/0")
    );
    assert_eq!(
        document.outline[1]
            .target
            .as_ref()
            .map(|t| t.r#ref.as_str()),
        Some("#/groups/1"),
        "the entry's fragment names a place in chapter two, which is still chapter two"
    );
    assert!(integrity_errors(document).is_empty());
}

#[tokio::test]
async fn the_document_carries_the_books_own_metadata_typed() {
    let harness = common::start().await;
    let events = harness
        .parse(&common::minimal(), with_document())
        .await
        .expect("the book should parse");
    let info = common::info(&events);
    let document = common::documents(&events)[0];

    let meta = document.source_meta.as_ref().expect("source meta");
    assert_eq!(meta.title.as_deref(), Some(info.title.as_str()));
    assert_eq!(meta.authors, info.creators);
    assert_eq!(
        meta.created,
        grpc_epub::datetime::parse("1843-10-01"),
        "the book's dc:date, read as the instant it names"
    );
    assert_eq!(
        meta.created_raw.as_deref(),
        Some("1843-10-01"),
        "and its own spelling, kept beside the reading"
    );
    assert_eq!(meta.language.as_deref(), Some("en-GB"));
    assert_eq!(meta.keywords, ["Computing"]);

    // The publisher and the identifiers have typed slots now.
    assert_eq!(meta.publisher.as_deref(), Some("Analytical Press"));
    assert_eq!(meta.identifiers.len(), 1);
    assert_eq!(meta.identifiers[0].value, "urn:isbn:9780000000000");
    assert_eq!(meta.identifiers[0].kind, "ISBN");
    assert!(
        !meta
            .extra
            .keys()
            .any(|key| key.starts_with("epub.identifier") || key == "epub.publisher"),
        "and no string copy beside them: {:?}",
        meta.extra
    );

    let body = document
        .body
        .as_ref()
        .expect("a body")
        .meta
        .as_ref()
        .expect("body meta");
    let language = body.language.as_ref().expect("a typed language");
    assert_eq!(language.code_raw.as_deref(), Some("en-GB"));
    assert_eq!(
        body.keywords.as_ref().expect("typed keywords").values,
        ["Computing"]
    );

    // The string copies the typed fields replaced are gone from both maps.
    for typed in [
        "epub.language",
        "epub.subjects",
        "epub.creators",
        "epub.date",
    ] {
        assert!(!meta.extra.contains_key(typed), "{typed} is typed");
    }
    // And every other statement has a typed home, so the open map is empty.
    assert!(meta.extra.is_empty(), "{:?}", meta.extra);
    assert!(
        body.custom_fields.is_empty(),
        "no custom field bag on the body"
    );
}

#[tokio::test]
async fn a_book_whose_dates_parse_reaches_the_document_as_two_instants() {
    let harness = common::start().await;
    let events = harness
        .parse(
            &common::dated("1843-10-01", "2026-08-25T09:41:07Z"),
            with_document(),
        )
        .await
        .expect("the book should parse");
    let meta = common::documents(&events)[0]
        .source_meta
        .as_ref()
        .expect("source meta");

    assert_eq!(
        meta.created.expect("dc:date parses").seconds,
        -3_984_163_200
    );
    assert_eq!(meta.created_raw.as_deref(), Some("1843-10-01"));
    assert_eq!(
        meta.modified.expect("dcterms:modified parses").seconds,
        1_787_650_867
    );
    assert_eq!(meta.modified_raw.as_deref(), Some("2026-08-25T09:41:07Z"));
}

#[tokio::test]
async fn a_book_whose_dates_are_prose_reaches_the_document_raw_and_only_raw() {
    let harness = common::start().await;
    let events = harness
        .parse(
            &common::dated("sometime in the 1840s", "whenever this was last touched"),
            with_document(),
        )
        .await
        .expect("the book should parse");
    let meta = common::documents(&events)[0]
        .source_meta
        .as_ref()
        .expect("source meta");

    assert!(
        meta.created.is_none() && meta.modified.is_none(),
        "a producer's prose is not an instant and is not turned into one"
    );
    assert_eq!(meta.created_raw.as_deref(), Some("sometime in the 1840s"));
    assert_eq!(
        meta.modified_raw.as_deref(),
        Some("whenever this was last touched"),
        "nothing the book wrote is dropped for failing to parse"
    );
}

#[tokio::test]
async fn the_origin_hash_is_the_archive_and_two_uploads_of_it_agree() {
    let harness = common::start().await;
    let archive = common::minimal();

    let first = harness
        .parse(&archive, with_document())
        .await
        .expect("the book should parse");
    let second = harness
        .parse(&archive, with_document())
        .await
        .expect("the book should parse");

    let hash = |events: &[pb::parse_epub_response::Event]| {
        common::documents(events)[0]
            .origin
            .as_ref()
            .expect("an origin")
            .binary_hash
    };
    assert_ne!(hash(&first), 0, "the bytes are in hand; the key is free");
    assert_eq!(hash(&first), hash(&second));

    let other = harness
        .parse(&common::with_nav(), with_document())
        .await
        .expect("the book should parse");
    assert_ne!(
        hash(&first),
        hash(&other),
        "a different archive is a different key"
    );
}

#[tokio::test]
async fn a_narrated_chapter_says_so_without_the_overlay_being_parsed() {
    let harness = common::start().await;
    let events = harness
        .parse(&common::narrated(), with_document())
        .await
        .expect("the book should parse");

    assert!(
        common::overlays(&events).is_empty(),
        "parsing the SMIL is opt-in"
    );

    // Which chapter has narration is a manifest fact, so it costs nothing.
    let chapters = common::chapters(&events);
    assert_eq!(chapters[0].media_overlay_href, "OEBPS/overlays/chap1.smil");
    assert_eq!(chapters[1].media_overlay_href, "");

    let document = common::documents(&events)[0];
    let spine = document.groups[0].spine.as_ref().expect("spine facts");
    assert_eq!(
        spine.overlay_href.as_deref(),
        Some("OEBPS/overlays/chap1.smil")
    );
    assert!(
        spine.overlay_cues.is_empty(),
        "no cues were read, so none are claimed"
    );
    assert!(document.media.is_none());
}

#[tokio::test]
async fn asking_for_media_overlays_yields_cue_level_timings() {
    let harness = common::start().await;
    let events = harness
        .parse(
            &common::narrated(),
            pb::ParseOptions {
                emit_document: true,
                parse_media_overlays: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("the book should parse");

    let overlays = common::overlays(&events);
    assert_eq!(overlays.len(), 1, "one narrated chapter, one overlay");
    let overlay = overlays[0];
    assert_eq!(overlay.source_href, "OEBPS/overlays/chap1.smil");
    assert_eq!(overlay.chapter_href, "OEBPS/text/chap1.xhtml");
    assert_eq!(overlay.cues.len(), 2);
    assert_eq!(overlay.cues[0].text_href, "OEBPS/text/chap1.xhtml#s1");
    assert_eq!(
        overlay.cues[0].audio_href, "OEBPS/audio/chap1.mp3",
        "resolved against the overlay's own directory, not the OPF's"
    );
    assert!((overlay.cues[0].end_time.expect("stated") - 12.5).abs() < f64::EPSILON);
    assert!((overlay.cues[1].start_time.expect("stated") - 12.5).abs() < f64::EPSILON);

    // The alignment is available even though the recording itself was not
    // requested: audio is excluded by the default include options.
    assert!(
        !common::resources(&events)
            .iter()
            .any(|resource| resource.href == "OEBPS/audio/chap1.mp3"),
        "the audio bytes are still opt-in"
    );

    let document = common::documents(&events)[0];
    assert_eq!(
        document
            .media
            .as_ref()
            .expect("media meta")
            .duration_ms
            .expect("a duration"),
        20_000.0
    );
    let cues = &document.groups[0]
        .spine
        .as_ref()
        .expect("spine facts")
        .overlay_cues;
    assert_eq!(cues.len(), 2);
    assert_eq!(cues[1].end_seconds, Some(20.0));
    assert!(integrity_errors(document).is_empty());
}

#[tokio::test]
async fn a_book_with_neither_navigation_nor_overlays_streams_exactly_as_before() {
    let harness = common::start().await;
    let events = harness.parse_ok(&common::minimal()).await;
    assert_eq!(
        common::shape(&events),
        ["info", "chapter", "chapter", "resource", "status"],
        "the new events are added where there is something to say and nowhere else"
    );
}

#[tokio::test]
async fn the_build_advertises_what_it_can_now_read() {
    let harness = common::start().await;
    let info = harness
        .client
        .clone()
        .get_service_info(pb::GetServiceInfoRequest {})
        .await
        .expect("service info")
        .into_inner();

    for capability in ["navigation", "media-overlays"] {
        assert!(
            info.features.contains(&capability.to_owned()),
            "a client should branch on the capability, not the version: {:?}",
            info.features
        );
    }
}

/// A navigation document that breaks part way through used to arrive as a
/// shorter outline with nothing to say it was cut. The outline still carries
/// what came before the break, and the trailer now says it is incomplete.
#[tokio::test]
async fn a_navigation_document_that_breaks_part_way_is_reported_incomplete() {
    let broken_nav = common::nav_xhtml().replace(
        "<ol><li><a href=\"text/chap2.xhtml#part2\">",
        "<!x><ol><li><a href=\"text/chap2.xhtml#part2\">",
    );
    assert_ne!(broken_nav, common::nav_xhtml(), "the fixture changed shape");
    let book = common::shell()
        .add(
            common::OPF_PATH,
            common::opf_xml(
                &[("ch1", "text/chap1.xhtml"), ("ch2", "text/chap2.xhtml")],
                &[
                    ("cover-img", "images/cover.png", "image/png", "cover-image"),
                    ("nav", "nav.xhtml", "application/xhtml+xml", "nav"),
                ],
            ),
        )
        .add(common::NAV, broken_nav)
        .add(
            common::CHAP1,
            common::chapter_xhtml("Chapter One", "The first chapter."),
        )
        .add(
            common::CHAP2,
            common::chapter_xhtml("Chapter Two", "The second chapter."),
        )
        .add(common::COVER, common::IMAGE)
        .build();

    let harness = common::start().await;
    let events = harness.parse_ok(&book).await;
    let navigation = common::navigation(&events).expect("a navigation event");
    assert_eq!(
        navigation.toc.len(),
        1,
        "the entry before the break is kept"
    );
    assert!(
        navigation.toc[0].children.is_empty(),
        "the nested entry after the break is not"
    );

    let incomplete: Vec<&pb::ParseWarning> = common::status(&events)
        .warnings
        .iter()
        .filter(|warning| warning.code == pb::ParseWarningCode::IncompleteStructure as i32)
        .collect();
    assert_eq!(
        incomplete.len(),
        1,
        "{:?}",
        common::status(&events).warnings
    );
    assert_eq!(incomplete[0].href, common::NAV);
    assert!(
        incomplete[0].message.contains("at byte"),
        "{}",
        incomplete[0].message
    );

    // The sound book reports nothing of the kind.
    let sound = harness.parse_ok(&common::with_nav()).await;
    assert!(
        !common::status(&sound)
            .warnings
            .iter()
            .any(|warning| warning.code == pb::ParseWarningCode::IncompleteStructure as i32)
    );
}

/// The same for a media overlay: the cues before the break go out, and the
/// trailer says the narration alignment is incomplete.
#[tokio::test]
async fn a_media_overlay_that_breaks_part_way_is_reported_incomplete() {
    let broken_smil = common::smil_xml().replace("<par id=\"p2\">", "<!x><par id=\"p2\">");
    assert_ne!(broken_smil, common::smil_xml(), "the fixture changed shape");
    let manifest = "\
    <item id=\"ch1\" href=\"text/chap1.xhtml\" media-type=\"application/xhtml+xml\" \
     media-overlay=\"ov1\"/>\n\
    <item id=\"ch2\" href=\"text/chap2.xhtml\" media-type=\"application/xhtml+xml\"/>\n\
    <item id=\"ov1\" href=\"overlays/chap1.smil\" media-type=\"application/smil+xml\"/>\n";
    let book = common::shell()
        .add(
            common::OPF_PATH,
            common::package(
                manifest,
                "    <itemref idref=\"ch1\"/>\n    <itemref idref=\"ch2\"/>\n",
            ),
        )
        .add(common::OVERLAY, broken_smil)
        .add(
            common::CHAP1,
            common::chapter_xhtml("Chapter One", "The first chapter."),
        )
        .add(
            common::CHAP2,
            common::chapter_xhtml("Chapter Two", "The second chapter."),
        )
        .build();

    let harness = common::start().await;
    let events = harness
        .parse(
            &book,
            pb::ParseOptions {
                parse_media_overlays: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("the book should parse");
    let overlays = common::overlays(&events);
    assert_eq!(overlays.len(), 1);
    assert_eq!(
        overlays[0].cues.len(),
        1,
        "the cue before the break is kept"
    );
    let status = common::status(&events);
    assert!(
        status.warnings.iter().any(|warning| {
            warning.code == pb::ParseWarningCode::IncompleteStructure as i32
                && warning.href == common::OVERLAY
        }),
        "{:?}",
        status.warnings
    );
}

/// The `PARSE_WARNING_CODE_METADATA` warnings of a parse, as (href, message).
fn metadata_warnings(events: &[pb::parse_epub_response::Event]) -> Vec<(String, String)> {
    common::status(events)
        .warnings
        .iter()
        .filter(|warning| warning.code == pb::ParseWarningCode::Metadata as i32)
        .map(|warning| (warning.href.clone(), warning.message.clone()))
        .collect()
}

#[tokio::test]
async fn package_defaults_the_opf_got_wrong_are_reported() {
    // Three silent defaults in one package:
    // - `unique-identifier` names an id no `dc:identifier` carries;
    // - two manifest items share the id `ch1`;
    // - an item's attribute is not quoted.
    // Each used to read as an ordinary book.
    let opf = r#"<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="nosuch">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>T</dc:title>
    <dc:identifier id="bookid">urn:isbn:9780000000000</dc:identifier>
    <dc:language>en</dc:language>
  </metadata>
  <manifest>
    <item id="ch1" href="text/chap1.xhtml" media-type="application/xhtml+xml"/>
    <item id="ch1" href="text/chap2.xhtml" media-type="application/xhtml+xml"/>
    <item id="cover-img" href="images/cover.png" media-type=image/png/>
  </manifest>
  <spine><itemref idref="ch1"/></spine>
</package>"#;
    let book = common::shell()
        .add(common::OPF_PATH, opf)
        .add(
            common::CHAP1,
            common::chapter_xhtml("Chapter One", "The first chapter."),
        )
        .add(
            common::CHAP2,
            common::chapter_xhtml("Chapter Two", "The second chapter."),
        )
        .add(common::COVER, common::IMAGE)
        .build();
    let harness = common::start().await;
    let events = harness.parse_ok(&book).await;
    let warnings = metadata_warnings(&events);
    let said = |needle: &str| warnings.iter().any(|(_, message)| message.contains(needle));
    assert!(
        said("nosuch"),
        "the dangling unique-identifier: {warnings:?}"
    );
    assert!(said("ch1"), "the duplicated manifest id: {warnings:?}");
    assert!(said("attribute"), "the malformed attribute: {warnings:?}");

    // The sound book raises none of these.
    let sound = harness.parse_ok(&common::minimal()).await;
    assert_eq!(metadata_warnings(&sound), Vec::<(String, String)>::new());
}
