# grpc-epub design

## 1. Goals

- Diskless unpack: entries stay in RAM under a hard uncompressed cap.
- Preserve spine order: chapters become `GroupItem`s in that order after the
  HTML collector returns.
- Stream chapter XHTML as soon as that zip entry is read, so a 50 MB EPUB does
  not wait for the last image. Live UI is the contract: paint spine order as it
  unzips. A unary Document convenience RPC is not the path UIs use.

## 2. Non-goals (v1)

- Transcribing narration audio (that is ASR's job if we ever ingest the audio).
  The *alignment* is a different question: an EPUB 3 media overlay ships the
  text-to-audio mapping already authored in the book, so reading it needs no
  model and is done here, under `ParseOptions.parse_media_overlays`.
- Writing EPUB.
- Full CSS paged media.
- Nested ZIP / ZIP-in-ZIP.

## 3. Wire API (sketch)

`ai.pipestream.epub.v1.EpubParseService`

```text
rpc ParseEpub(stream ParseEpubRequest) returns (stream ParseEpubEvent);
rpc GetServiceInfo(GetServiceInfoRequest) returns (ServiceInfo);
```

Options:

- `max_document_mib`: compressed upload
- `max_uncompressed_mib`: zip bomb cap
- `max_entries`
- `include_images` (default true)
- `max_resource_bytes`: skip a resource the client would throw away

Events:

1. `EpubInfo`: title, creators, language, identifier, spine length
2. `Chapter`: spine index, href, media-type, XHTML/HTML bytes
3. `Resource`: href, media-type, bytes (images, css skipped unless requested)
4. `ParseStatus`

gRParse concatenates: for each `Chapter`, call the HTML collector (in-process
mapper or the `grpc-lol-html` Document projection) with a base href so relative
images resolve against `Resource`s already seen. Forward references (image
after chapter) are allowed: the coordinator buffers resources until the chapter
mapper asks, then drops them.

## 4. Mapping to Document

| EPUB | Document |
|---|---|
| OPF title/creators | origin metadata |
| spine item | `GroupItem` (chapter) whose children are the HTML collector's items |
| img in XHTML | `PictureItem` with `ImageRef` from the matching resource |
| NCX / nav | optional `GroupItem` of links; not required for v1 |

`CollectorSource.collector = "epub"` on the groups; HTML-derived items keep
`html` as well so merge stays additive.

### 4.1 Implemented in this repo (`src/document_fold.rs`)

The mapping above is implemented here, behind `ParseOptions.emit_document`,
rather than only in gRParse. The fold is a single pass over the service's own
response events, the same messages that go on the wire, and the server emits
the result as one `document` event immediately before `status`.
`ai.pipestream.document.v1` is vendored byte-identical from gRParse into
`proto/ai/pipestream/document/v1/document.proto`; it is never edited here.

What is mapped:

| Event | Document |
|---|---|
| `info` | `Document.name` = title; `origin.mimetype` = `application/epub+zip`; `origin.binary_hash` = FNV-1a over the archive; `Document.source_meta` = `DocumentMeta{title, authors, creators (name, relator roles, file-as), identifiers (scheme, value, id), publisher, description, license.statement (dc:rights), format_version (EPUB version), epub (opf, nav and ncx hrefs, the unique identifier's id), created + created_raw, modified + modified_raw, language, keywords, extra}`; the body group's `BaseMeta.language` and `.keywords`. No `custom_fields` anywhere |
| `navigation` | `Document.outline`, one `OutlineEntry{title, level, target}` per nav point, depth-first in reading order; `target` is a `FineRef` at the chapter group the entry names, unset when the href resolves to no spine item |
| `chapter` | one `GROUP_LABEL_CHAPTER` group under `#/body`, `name` = resolved href, `source` = the collector stamp, `spine` = `SpineItemMeta{idref, media_type, linear, spine_index, properties, overlay_href}` |
| `media_overlay` | `Document.media.duration_ms` = where the last cue ends, and the cues on the narrated chapter's `SpineItemMeta.overlay_cues`, typed; an overlay for a chapter not in the spine is a `SOURCE_REFERENCE_UNRESOLVED` warning in `Document.warnings` |
| `resource`, image | one `PictureItem` under `#/body`, `label = DOC_ITEM_LABEL_PICTURE`, `ImageRef{mimetype, uri = "epub:<href>"}`, `PictureMeta.source_id` = the manifest id; the cover is `DocumentMeta.cover`, a ref to its picture |
| `status` | each warning a `Document.warnings` entry with the fleet code its wire code stands for and the href in its message, plus one entry counting `warnings_dropped`; the counts stay on the stream |

**Typed slots win, and the old keys are gone.** `dc:language`,
`dc:subject`, the title, the creators and the dates once existed
only as `epub.*` custom fields, which the coordinator merges
first-writer-wins: a competing fragment silently kept its own. The previous
wave gave each of them a first-class slot and kept the old key beside it for
one release. **That release has passed: the duplicates are gone.** A fact the
schema types is now written to its typed field and to nothing else, because a
string beside a typed field is a second answer with no tiebreaker, and because
the canonical schema says so at `DocumentMeta.extra` itself ("Data whose shape
the fleet knows gets a typed field, never an entry here").

Removed from the body group's `meta.custom_fields`, each because the fact now
has a home the merge and the query layer understand:

| Gone | Now |
|---|---|
| `epub.language` | `BaseMeta.language` (`LanguageMetaField`) and `DocumentMeta.language` |
| `epub.subjects` | `BaseMeta.keywords` (`KeywordsMetaField`) and `DocumentMeta.keywords` |
| `epub.creators` | `DocumentMeta.authors` |
| `epub.date` | `DocumentMeta.created` + `.created_raw` |
| `epub.modified` | `DocumentMeta.modified` + `.modified_raw` |

**The dates are instants.** `DocumentMeta.created` and `.modified` are
`google.protobuf.Timestamp`s and the schema states the contract for the pair:
the typed field carries the parsed instant, the `_raw` twin keeps the source's
own spelling, and the twin is the only field set when the value does not parse.
`src/datetime.rs` is the reader, hand-written because the crate deliberately
carries no date library (`zip` is built without its `time` feature) and because
what is needed is one fixed grammar plus an integer calendar conversion.
`created` prefers `dcterms:created`, which is a claim about creation, and falls
back to `dc:date`, which is what an EPUB 2 book has instead and means "a date
associated with an event in the life cycle of the resource". The raw twin is
written whenever the book stated a date at all, not only on failure: reading
`1843-10-01` as an instant means taking W3CDTF's UTC default for an offset the
book never wrote, and the twin is what makes that reading reversible.

**Nothing goes in `extra`.** The titles beside the main one are
`title_variants`, each with its `title-type` as a `TitleKind` (a kind EPUB does
not name is `TITLE_KIND_OTHER` with the book's own word in `kind_raw`, and an
EPUB 2 title with no kind that is not the main title is kept with none). The
Dublin Core elements with no field of their own (source, type, format, coverage,
relation) are `dublin_core` statements, every one in file order with its
`opf:scheme`. Everything else
the OPF states has a typed field now: the publisher, the description and the
rights statement; every credit as a `Creator` with its MARC relator codes and
sort name (so two people with the same name are two credits, not one key);
every `dc:identifier` as an `Identifier` with its scheme and its own id; the
EPUB version as `format_version`; and the package's own files and the id its
`unique-identifier` names as `DocumentMeta.epub`.

The Document also carries the schema identifier declared by the vendored
schema, copied through verbatim:

```text
schema_name = "docling_document_v2"
```

What is deliberately not mapped, and why:

**Chapter contents.** The XHTML is never parsed here. The chapter groups are
emitted with no children on purpose: they are the sockets the HTML collector's
items merge into downstream, and an empty-children group is valid output (the
fold's integrity checker accepts it). Reimplementing HTML in the EPUB packager
is the thing this service exists not to do. The one exception has no XHTML to
reimplement: a spine item that is itself an image, with no markup fallback (a
comic page), is its chapter's whole content, so its group holds its picture.

**Non-image resources.** Stylesheets, fonts, audio, video, nav documents, SMIL:
the schema has no item kind for them, labelling them as something else would be
a lie, and they are already on the typed stream in full for anyone who wants
them. `Document.attachments` was weighed and left empty rather than filled with
these. A `SubDocumentRef` is a nested payload "addressable for fan-out
parsing", and the resources here that anything would ever fan out to parse are
exactly the two this service already parses itself, whose *results* are the
projection: the nav document is `Document.outline` and the overlays are
`Document.media`. A stylesheet, a font or an audio track is not a sub-document
and would not be parsed by anyone downstream, so listing them there would be a
plausible-looking slot filled with things that do not belong in it.

**`DocumentMeta.generator` and `.schema_location`.** Both left unset, both
deliberately. An OPF states no producing software: the closest thing is a
`bkp` (book producer) credit, which is as often a person or an imprint as it is
a program, so reading one as a generator would be an invention rather than a
reading. And a package document declares no grammar for itself; which one it
follows is fixed by the EPUB version, which is `epub.version`, not by an
`xsi:schemaLocation`.

**Image bytes.** A Document is one gRPC message and clients commonly cap
receives at 4 MiB, so `ImageRef.uri` is a pointer, `epub:` plus the resolved
archive path, naming the `resource` event on this same stream that carries the
bytes (or, for an image spine item, the `chapter` event). An image left out for
`max_resource_bytes` keeps its picture and its pointer, but no event carries its
bytes. Not a data URI, not
even for the cover. `ImageRef.size` is left unset because nothing here decodes
an image; a `Size` of 0x0 would be a claim rather than a gap.

**Provenance.** No `prov` anywhere: an EPUB is reflowable and has no pages and
no bounding boxes. Source locators are typed: a chapter's spine facts on
`GroupItem.spine`, a picture's manifest id on `PictureMeta.source_id`, its
href in `ImageRef.uri`.

**`DocumentOrigin.filename`.** The server is handed bytes on a gRPC stream and
is never told what the file was called.

**Navigation beyond the `toc`.** The EPUB 3 navigation document and the EPUB 2
NCX are now parsed into `Document.outline`; the documents themselves are still
emitted as ordinary `resource` events carrying their bytes, unchanged. Only the
`toc` nav is read. `page-list` (printed page numbers, which `Document.pages`
and `ProvenanceItem.page_no` are shaped for) and `landmarks` are the same shape
and the same parser away, and are deferred only because neither has a wired-up
Document slot yet; reading them now would produce facts with nowhere to go.

**Cue-level media provenance.** SMIL overlays are parsed under
`ParseOptions.parse_media_overlays` and the cues go out in full on the typed
`media_overlay` event. On the Document plane the cues cannot yet land where
they belong: `SourceType.track` (`TrackSource{start_time, end_time,
identifier}`) hangs on text items, a cue addresses a fragment *inside* a
chapter, and this fold emits chapter groups with no children. Until the HTML
collector contributes those items downstream, the Document carries the
narration length in `MediaMeta.duration_ms` (a typed slot, a real fact) and the
cues on the chapter group's `SpineItemMeta.overlay_cues`. Which chapters
have narration at all is a manifest fact and is reported either way, on
`Chapter.media_overlay_href` and `SpineItemMeta.overlay_href`, whether or not
the SMIL was parsed. An overlay naming a chapter the spine does not hold has
no group to ride on; it becomes a `SOURCE_REFERENCE_UNRESOLVED` warning that
names the overlay, the chapter and how many cues it holds.

**Chapter to picture attribution.** Which chapter references an image is a fact
about the XHTML, so pictures hang off the body rather than off a chapter group.
The coordinator learns it from the HTML collector's own picture items. An image
spine item's picture is the exception again: that image is the chapter.

Two conventions worth restating:

- A chapter group carries the collector stamp on `GroupItem.source`, the way
  a picture carries it on its own `source`. Keeping one group per spine item
  also preserves chapter identity, which a fold into a single concatenated HTML
  string would lose. Pictures carry the real thing: `collector = "epub"`,
  `version` = the running build, no `model` (one engine) and no `confidence`
  (a declarative mapping has none to report).
- The book metadata is in `Document.source_meta`, and root meta is
  first-writer-wins in the coordinator's additive merge: if another collector's
  fragment lands first, those keys can be dropped. Per-item meta does not have
  that problem.

Ordering is arrival order. Chapters and resources interleave by archive
position and the fold appends as they come, never buffering or reordering; the
cover is still recognised because `info` names it and `info` is always first.

## 5. Zip policy

- Refuse encrypted entries.
- Refuse compression methods other than store/deflate.
- Running uncompressed byte counter; exceed cap and the call fails with
  `RESOURCE_EXHAUSTED` without finishing the extract.
- Path traversal (`../`, absolute paths) fails with `INVALID_ARGUMENT`.

## 6. Tests

- Minimal EPUB (one chapter, one PNG) built in the test, no binary committed.
  Assert title, one chapter href, image bytes round-trip.
- Zip bomb (small compressed, huge uncompressed) hits the cap.
- Missing OPF / empty spine fails with `INVALID_ARGUMENT`.
- Chapter HTML with a relative image resolves after the `Resource` event, not
  before (ordering test).

## 7. What the implementation did differently

Recorded here rather than by editing the sketch above, so the reasoning
survives review.

**`ParseEpubEvent` is `ParseEpubResponse`.** buf's `STANDARD` lint set requires
an RPC's response type to be named `<Rpc>Response`, and the fleet rule is that
lint runs clean without comment ignores. The oneof inside is unchanged.
`GetServiceInfo` returns `GetServiceInfoResponse` for the same reason, wrapping
the fields section 3 called `ServiceInfo`.

**Two more options than section 3 lists.** `max_compression_ratio`, because a
total cap alone lets an attacker sit just under it and still buy a
thousandfold amplification, and `include_all_resources`, so fonts and media are
reachable without a boolean per kind.

**`include_images` and `include_stylesheets` are `optional bool`.** Section 3
wants images on by default, and proto3 gives a bare bool no way to tell "the
caller said false" from "the caller said nothing".

**Non-spine markup is always emitted.** A nav document or an NCX is small and
is what a reader needs to build navigation, so it is not gated behind the image
or stylesheet options. Fonts, audio, video and everything else are off unless
`include_all_resources` is set.

**Broken spine references fail before the first event.** Section 5 does not say
when. The central directory lists every file up front, so a dangling `idref` or
a missing chapter is diagnosed before the stream opens rather than after three
chapters have been delivered.

**Unusable paths cost the file, not the book.** Section 5 has traversal fail
the call. The implementation does that only where the book needs the path: an
unusable spine href or rootfile is `INVALID_ARGUMENT`. An archive entry whose
name escapes the root, is absolute or holds a NUL is left out with
`UNUSABLE_ENTRY_NAME`, since nothing can name it and so nothing in it is ever
read or sent; a non-spine manifest href that cannot be resolved is a
`MISSING_MANIFEST_ENTRY` warning. A backslash is read as a separator, because
that is what a zip tool on Windows means by it. Two entries at the same path,
named identically or only normalizing alike, fail the call with
`INVALID_ARGUMENT`, because the archive then has no single reading: the file served would be a choice, and a shadow
`META-INF/encryption.xml` could decide the DRM policy.

**Spine items that are not XHTML read through their fallbacks.** EPUB lets a
spine item be any media type as long as its manifest `fallback` chain reaches
a content document, which is how comics and fixed-layout books put image pages
in the spine. Emitting the image as the chapter left the HTML collector
nothing to read. The chapter is now the first markup item (XHTML, HTML or
OEB 1.0) in the chain that the archive holds, with `Chapter.primary_href` naming the spine item it
stands in for, and the spine item's own bytes go out as an ordinary resource,
so the page's `<img>` resolves like any other. A spine item with no such
fallback is still its own chapter, whatever its type.

**Resource ordering is by archive position.** Section 3 allows a resource to
arrive after the chapter referencing it. The implementation emits each resource
at the point its archive entry is reached during the spine walk, which is
deterministic per file and is what `architecture.md` means by "when their
entries are hit". The `tests/parse_epub.rs` ordering test pins it by packing
the same book two ways.

**The DRM split.** An entry with the encryption bit set, or a
`META-INF/encryption.xml` declaring any algorithm other than font obfuscation,
is `UNIMPLEMENTED`, matching the ownership table in `architecture.md`. Font
obfuscation (the IDPF `http://www.idpf.org/2008/embedding` and Adobe
`http://ns.adobe.com/pdf/enc#RC` algorithms) is not DRM: it scrambles the first
kilobyte of an embedded font with a key taken from the book's own identifier,
and retail and tool-built books use it while their text and images stay plain.
Such a book parses. The obfuscated resources are never emitted (fonts are
excluded by default anyway, and one that was asked for is skipped with
`OBFUSCATED_RESOURCE`), and obfuscation applied to a spine item is
`UNIMPLEMENTED` like any encrypted chapter.
A ZIP that never claimed to be an EPUB is also `UNIMPLEMENTED`; a file that
says `application/epub+zip` and then has no container is `INVALID_ARGUMENT`,
because that is a broken book rather than an unsupported format.
