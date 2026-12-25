# grpc-epub

A gRPC server that unpacks EPUB archives in memory and streams the spine
back chapter by chapter, as each entry comes off the ZIP.

It is a packager, not a document parser. It owns the ZIP, `META-INF/container.xml`,
the OPF package document and the spine; it hands chapter XHTML on as bytes for
the HTML collector to read. Nothing here parses, sanitizes, or rewrites HTML,
and nothing here touches disk.

```mermaid
flowchart LR
    client([client]) -->|"ParseEpub: options frame, then chunk frames"| svc[grpc-epub]
    svc --> walk["in-memory ZIP + OPF walk"]
    walk --> svc
    svc -->|"info, chapter, resource, document?, status"| client
    hc([orchestrator]) -.->|"grpc.health.v1"| svc
```

## Why it streams

`info` goes out before a single chapter has been inflated, and each `chapter`
goes out as its entry is read, so a client can render chapter 1 while chapter
12 is still compressed. `status` is a receipt, not the payload.

The upload itself is buffered, and that is the format's doing rather than a
choice: a ZIP's central directory sits at the end of the file, so nothing in an
archive can be located until its last byte has arrived. Streaming begins the
moment it is possible to begin.

`tests/streaming.rs` fails if someone turns this back into a batch API. It
watches the server's own counters: at the moment `info` reaches the client, a
streaming implementation has inflated almost nothing and a batching one has
inflated the whole book.

## Build and run

```sh
cargo build --release
cargo test                 # 158 tests and a doc test, no network, no fixtures on disk
./target/release/grpc-epub # listens on 0.0.0.0:50064
```

Protobuf work goes through `buf`, never `protoc`:

```sh
buf lint                                       # STANDARD + COMMENTS, comment ignores disallowed
buf generate                                   # regenerate src/gen (protoc-gen-prost, protoc-gen-tonic)
buf build -o src/gen/file_descriptor_set.binpb # refresh the reflection descriptor
```

Container:

```sh
docker build -t grpc-epub .        # the test suite runs inside the build and gates it
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 50064:50064 grpc-epub
```

The runtime image is `dhi.io/debian-base:trixie-debian13` (Docker Hardened
Images) running as uid 65532, with no shell and no package manager.
`--read-only` is not a precaution here but a statement of fact: the hot path
never writes anything.

## Wire API

Package `ai.pipestream.epub.v1`, defined in
[`proto/ai/pipestream/epub/v1/`](proto/ai/pipestream/epub/v1). Server
reflection is registered, so `grpcurl -plaintext localhost:50064 list` works
against a live server without the `.proto` files.

```protobuf
service EpubParseService {
  rpc ParseEpub(stream ParseEpubRequest) returns (stream ParseEpubResponse);
  rpc GetServiceInfo(GetServiceInfoRequest) returns (GetServiceInfoResponse);
}
```

**Request.** The first frame must carry `options`; every frame after it carries
a `chunk` of archive bytes, in order. Half-close to signal the end of the
upload.

`ParseOptions`. Every limit is clamped to the server's own ceiling and can
only ever be lowered from the wire. Zero means "use the server default".

| Field | Meaning |
|---|---|
| `max_document_mib` | compressed upload cap |
| `max_uncompressed_mib` | total inflated bytes for the call, the zip-bomb ceiling |
| `max_entries` | archive entry count |
| `max_compression_ratio` | per-entry inflated-to-stored ratio |
| `include_images` | emit image resources (absent = true) |
| `include_stylesheets` | emit CSS (absent = false) |
| `include_all_resources` | emit fonts, audio, video and everything else too (absent = false) |
| `max_resource_bytes` | largest resource to send, by inflated size (0 = any); a larger one is not inflated, is counted as skipped and named by a `RESOURCE_TOO_LARGE` warning. Chapters are always sent; the image of a page that is read through its fallback page is a resource |
| `emit_document` | also fold the call into one `Document` event (default false) |

The package document has fixed limits of its own, because a small archive can
hold an OPF that lists millions of files it does not have. It may list twice
`max_entries` manifest items and as many spine items (20 000 each by default,
more when the server's `max_entries` is raised) and 10 000 metadata elements.
It, `container.xml` and `encryption.xml` may be 16 MiB each. A book past one
of them is refused with `RESOURCE_EXHAUSTED` before any event.

The navigation document and each media overlay may be 16 MiB too. A larger one
is not read, which is a warning on `status`; the book is still sent. The cues
of one book may take 256 MiB in memory, which is more than a million. They
count once for every chapter they are sent for, and the overlays past that are
left out with a warning.

**Response.** A successful stream is exactly one `info`, then `chapter` events
in spine order interleaved with `resource` events in archive order, then, only
when `emit_document` was set, one `document`, then one `status`.

| Event | Carries |
|---|---|
| `info` | title, creators, contributors, language, identifiers, publisher, date, subjects, spine length, OPF path, EPUB version, cover href |
| `chapter` | spine index, idref, resolved href, media type, XHTML bytes verbatim, `linear`, EPUB 3 properties; for a spine item read through its manifest fallback (an image page of a comic), the fallback's href and bytes, with `primary_href` naming the spine item |
| `resource` | resolved href, media type, kind, bytes, manifest id, properties |
| `document` | the whole book as one `ai.pipestream.document.v1.Document`; opt-in, and always the event before `status` |
| `status` | chapters and resources emitted, resources skipped, inflated bytes, entries read, warnings |

Non-spine markup (a nav document, an NCX) is always emitted; images are emitted
by default; stylesheets, fonts and media are opt-in. A resource is emitted when
its archive entry is reached during the spine walk, so a chapter may reference
a resource that has not arrived yet: buffer by href and resolve at the end of
the stream.

## The Document projection

Set `emit_document` and the server folds this call's own events into one
[`ai.pipestream.document.v1.Document`](proto/ai/pipestream/document/v1/document.proto)
and sends it as a `document` event immediately before the trailer. The typed
events stay the lossless wire; the Document is the lossy structural projection
of them, for clients that speak the Document plane and would otherwise fold the
stream themselves. Off by default, and a false costs nothing: the fold is never
built.

What it contains is the skeleton of the book:

- `Document.name` is the title, `origin.mimetype` is `application/epub+zip`,
  and the book's account of itself is in `Document.source_meta`, typed:
  `title`, `authors`, `language`, `keywords`, and the two dates as instants.
- The book's table of contents is `Document.outline` and, when the media
  overlays were parsed, the narration's length is `Document.media.duration_ms`.
- One `GROUP_LABEL_CHAPTER` group per spine item, in spine order, named by its
  resolved href, its spine facts typed in `GroupItem.spine` (`idref`,
  `media_type`, `linear`, `spine_index`, `properties`, the overlay href and,
  when the overlays were parsed, its cues) and the collector stamp on
  `GroupItem.source`.
- One `PictureItem` per emitted image resource, and per image left out for
  `max_resource_bytes`, its manifest id in
  `PictureMeta.source_id`; the cover is `DocumentMeta.cover`, a ref to it.
- The stream's warnings in `Document.warnings`, each with a fleet
  `WarningCode`.

The chapter groups have no children, on purpose: chapter XHTML is not parsed
here, and the groups exist so the HTML collector's items can merge into them
downstream. The exception is a spine item that is itself an image with no XHTML
or HTML fallback, a comic page: its group holds its picture. Non-image resources
(stylesheets, fonts, media, the nav document) are not projected at all; the
Document schema has no item kind for them, and they are already on the typed
stream in full.

**Dates are instants, not strings.** `dcterms:created` (or `dc:date`, which is
what an EPUB 2 book has instead) and `dcterms:modified` are read into
`DocumentMeta.created` and `.modified` as `google.protobuf.Timestamp`s, with
`created_raw` and `modified_raw` keeping the book's own spelling beside them.
A value that is not a date at all, which producers do write, sets the raw twin
and leaves the typed field unset rather than being guessed at. The reader is
`src/datetime.rs`: W3CDTF in every truncation the profile allows, no date
library, and no timezone invented beyond the UTC default the profile itself
specifies.

The publisher, description, rights statement, identifiers (with their ids),
credits (with relator codes and sort names), EPUB version and package files
are typed `DocumentMeta` fields. So are the titles beside the main one
(`title_variants`, each with its `title-type` as a `TitleKind`) and every
`dc:source`, `dc:type`, `dc:format`, `dc:coverage` and `dc:relation`
(`dublin_core`, in file order, with its `opf:scheme`). Nothing is written to
`DocumentMeta.extra` or to a `custom_fields` bag, and a fact the schema types is written
to its typed field and nowhere else.

**No bytes go inside the Document.** A Document is one gRPC message and clients
commonly cap receives at 4 MiB, so `ImageRef.uri` is a pointer, not a data URI:

```text
epub:OEBPS/images/cover.png    the `resource` event with that href carries the bytes
                               (the `chapter` event, for an image spine item;
                               none, for an image over `max_resource_bytes`)
```

`ImageRef.size` is left unset because nothing here decodes an image, and `prov`
is empty everywhere because an EPUB is reflowable and has no pages or bounding
boxes. Items carry `CollectorSource{collector: "epub", version: <build>}`: no
model, since there is one engine, and no confidence, since the mapping is a
declarative walk of the OPF. `GetServiceInfo` advertises the capability as the
`document-fold` feature token.

The fold is a standalone module, `src/document_fold.rs`, testable without a
server, and it ships with the integrity checker (`integrity_errors`) that every
fold test asserts is silent: dense `self_ref`s, symmetric parent/children, and
no reference to anything outside this fragment except `#/body` and
`#/furniture`.

**Errors.** A failed stream ends with a gRPC status and no `status` event.
Events already delivered stay valid.

| Code | When |
|---|---|
| `RESOURCE_EXHAUSTED` | upload, entry count, total inflated size or an entry's compression ratio over its cap, or the server already holding as much upload as its process-wide budget allows |
| `INVALID_ARGUMENT` | not a ZIP, truncated, or an EPUB whose `container.xml`, OPF or spine is missing or unusable, a spine href that escapes the archive included; also a `grpc-timeout` header that is not a gRPC timeout |
| `UNIMPLEMENTED` | a ZIP that is not an EPUB, or one this build cannot open: DRM, entry encryption, or a compression method outside store and deflate |
| `DEADLINE_EXCEEDED` | no request frame arrived within the idle timeout, the whole upload was not in within the upload timeout, or the client took no response event for 30 s while the book was being sent (the events it did receive are not the whole book); also when the deadline the caller set on the call (`grpc-timeout`) passes during the upload, the wait for a parse slot or the parse, or before the client has read the whole book |
| `INTERNAL` | a bug here; the parser panicked |

`grpc.health.v1.Health` is registered and reports
`ai.pipestream.epub.v1.EpubParseService` as `SERVING`.

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `GRPC_EPUB_ADDR` | `0.0.0.0:50064` | listen address |
| `GRPC_EPUB_WORKERS` | CPU count | tokio worker threads |
| `GRPC_EPUB_WINDOW_BYTES` | `4194304` | HTTP/2 initial stream and connection window |
| `GRPC_EPUB_METRICS_INTERVAL_SECS` | `60` | seconds between metrics lines on stdout; `0` disables |
| `GRPC_EPUB_METRICS_ADDR` | unset | address, such as `0.0.0.0:9464`, on which `GET /metrics` gives the same counters to Prometheus; unset, nothing listens. It has no access control, so keep it inside your network |
| `GRPC_EPUB_MAX_DOCUMENT_MIB` | `256` | compressed upload ceiling |
| `GRPC_EPUB_MAX_UNCOMPRESSED_MIB` | `512` | total inflated ceiling per call |
| `GRPC_EPUB_MAX_ENTRIES` | `10000` | archive entry ceiling |
| `GRPC_EPUB_MAX_COMPRESSION_RATIO` | `200` | per-entry inflated-to-stored ceiling |
| `GRPC_EPUB_COMPRESSION_RATIO_FLOOR_BYTES` | `1048576` | size an entry must exceed before the ratio rule applies |
| `GRPC_EPUB_MAX_CHUNK_BYTES` | `16777216` | largest single inbound `chunk` frame |
| `GRPC_EPUB_MAX_CONCURRENT_PARSES` | `8` | calls that may inflate at once; further calls wait |
| `GRPC_EPUB_MAX_BUFFERED_UPLOAD_MIB` | document cap × parse slots (`2048`) | upload bytes the process holds at once across every call; an upload that would pass it fails with `RESOURCE_EXHAUSTED` instead of waiting; never below the document cap |
| `GRPC_EPUB_IDLE_TIMEOUT_SECONDS` | `30` | longest wait for the next request frame; past it the call ends with `DEADLINE_EXCEEDED` and frees its share of the upload budget |
| `GRPC_EPUB_UPLOAD_TIMEOUT_SECONDS` | `300` | longest a call's whole upload may take, options frame included; past it the call ends with `DEADLINE_EXCEEDED` and frees its share of the upload budget, however steadily it was sending |

A numeric variable that is set and is not a whole number (`20k`, `64MiB`)
stops the server at startup with an error naming it, rather than running it
on the default. A limit set to `0` means the default, as it always has.

Every size limit, and the idle and upload timeouts, are also readable at
runtime through `GetServiceInfo`, so a client can tell how long it may pause
between two frames.
The same RPC carries a `ui` block (`title`, `path`, `description`)
advertising this service's tab in the shared demo shell.

## Web demo

`demos/node-client` is a dependency-light node bridge and browser page that
watches a book unpack live: the upload bar, then `info`, then each chapter as
its entry comes off the archive. It serves under a configurable `UI_BASE`
(`/ui/epub` in the demo shell) on port 8086:

```sh
cd demos/node-client
npm install
UI_BASE=/ui/epub npm start   # page at http://127.0.0.1:8086/ui/epub/
```

The sample books under `demos/sample-data` are generated by
`npm run samples`, never committed.

Metrics are one line on stdout per interval:

```text
grpc-epub metrics parses_started=3 parses_succeeded=3 parses_failed=0 \
  parses_abandoned=0 consumer_stalls=0 infos_emitted=3 chapters_emitted=214 \
  resources_emitted=88 bytes_uploaded=4194304 bytes_inflated=9437184 \
  uploads_rejected_budget=0 uploads_timed_out=0 slot_waits=1 \
  slot_wait_ms_total=120 time_to_info_ms_total=9 parse_ms_total=412
```

With `GRPC_EPUB_METRICS_ADDR` set, `GET /metrics` gives each of them as
`grpc_epub_<name>_total`.

`parses_started` counts calls whose upload was complete and whose parse began.
Of those, `parses_failed` ended with an error status, and in `parses_abandoned`
the client hung up before the book was sent. A book that was parsed to its end
counts as succeeded, also when its client did not read it in time. A call that
ends before its parse, during the upload or while it waits for a slot, is in
none of the three.

What tells an operator how to size the server:

- `slot_waits` and `slot_wait_ms_total`: calls that had to wait for a parse
  slot, and for how long. Raise `GRPC_EPUB_MAX_CONCURRENT_PARSES` when they grow
  and there is memory to spare.
- `uploads_rejected_budget`: uploads refused because all uploads together had
  used up `GRPC_EPUB_MAX_BUFFERED_UPLOAD_MIB`.
- `uploads_timed_out`: uploads ended by the idle or the upload timeout.
- `consumer_stalls`: of `parses_failed`, those whose client took no event for
  30 s.
- `time_to_info_ms_total` divided by `infos_emitted`: how long a client waits
  for the first event once its book is there. `parse_ms_total` divided by
  `parses_started`: how long a parse takes, with the time it waits for a client
  that reads slowly. Both begin once the call has its parse slot; the wait for
  one is in `slot_wait_ms_total`.

A parse looks whether its client is still there, and whether the deadline of
the call has passed, after every 64 KiB it inflates, before it parses an entry
and before every event.

## Hostile input

An EPUB is a ZIP full of XML supplied by whoever made the file, so the
interesting cases are not malformed books but well-formed hostile ones. Each
control below has a test in `tests/security.rs` built by the test itself, so
the attack is legible in the source.

Decompression bombs are covered by three rules, because each covers a hole the
others leave: an entry-count check made before the central directory is even
parsed (the parse allocates for every entry it lists), a running total of
inflated bytes, and a per-entry inflated-to-stored ratio above a size floor.
The last two are enforced against what actually comes out of the decompressor,
not just against the sizes the archive declares, so a lying header is caught
too. Over any of them is `RESOURCE_EXHAUSTED`, raised partway through the
extract rather than after it.

Memory is bounded per call and across calls. One upload is cut off at the
document cap as it arrives, and the upload bytes the whole process holds,
summed over every open stream, are capped by
`GRPC_EPUB_MAX_BUFFERED_UPLOAD_MIB`: an upload that would pass it is refused
with `RESOURCE_EXHAUSTED` while it arrives, so opening many streams cannot make
the server buffer an upload's worth of memory for each. A stream that sends
nothing for the idle timeout is ended and its share given back, and so is one
whose upload is still not complete after the upload timeout, so a client
trickling bytes in just inside the idle timeout cannot hold its share forever.

Path traversal is refused, not sanitized. Entry names and OPF hrefs are
percent-decoded, then normalized (a backslash is read as the `/` a Windows zip
tool meant), then rejected if they escape the archive root, are absolute, or
contain a NUL. Nothing here writes to disk, but the paths go out on the wire
and a client that does write files would otherwise inherit the traversal.
Refusing a path is not refusing the book: an unusable spine href or rootfile
fails the call, while an unusable entry name or resource href only leaves that
one file out, with a warning. Two entries at one path, whether their names
are identical or only normalize alike (`OEBPS/ch1.xhtml` beside
`OEBPS\ch1.xhtml`), are `INVALID_ARGUMENT`: whichever
was served, a conforming reader might pick the other, and a second
`META-INF/encryption.xml` could otherwise stand in for the one declaring DRM.

XXE cannot happen by construction: quick-xml has no DTD processor, so it cannot
fetch an external entity. On top of that, a `<!DOCTYPE>` declaring an
`<!ENTITY>` is refused outright, and any other general reference is copied
through verbatim, so `&xxe;` reaches the client as four literal characters.
Both halves are asserted.

Any entry with the encryption bit set, or a `META-INF/encryption.xml`
declaring anything but font obfuscation, is `UNIMPLEMENTED`. Font obfuscation
alone (the IDPF and Adobe algorithms, which scramble embedded fonts and leave
text and images plain) is not DRM: the book parses and the obfuscated fonts are
never emitted. The `zip` crate is built without the features that decode
anything but store and deflate, so the refusal of other compression methods is
a build flag rather than a check that can be forgotten. Nested archives are
reported and never opened; recursing is how a bomb hides from a single-level
cap. Remote resources are recorded as a warning and never fetched; there is no
network on the parse path.

## Layout

| Path | What lives there |
|---|---|
| `proto/ai/pipestream/epub/v1/` | the wire contract; `buf lint` is the gate |
| `proto/ai/pipestream/document/v1/` | the Document schema, vendored byte-identical from gRParse; never edited here |
| `src/gen/` | `buf generate` output plus the reflection descriptor; never hand-edited |
| `src/upload.rs` | the upload in memory: its record count, kept while the chunks arrive, and its hash |
| `src/archive.rs` | ZIP opening, the entry scan, and the zip-bomb budget |
| `src/datetime.rs` | W3CDTF dates read as instants, for the schema's typed date fields |
| `src/opf.rs` | `container.xml` and OPF parsing, the metadata refinement model, and the entity policy |
| `src/encryption.rs` | `encryption.xml`: which entries are font-obfuscated, and which books are DRM'd |
| `src/nav.rs` | the EPUB 3 navigation document and the EPUB 2 NCX |
| `src/smil.rs` | media-overlay cues and SMIL clock values |
| `src/extract/spine.rs` | which entry a spine item's chapter is read from, and the repeats |
| `src/extract/overlays.rs` | the overlay pass: each overlay read once, the cap on a book's cues |
| `src/href.rs` | path normalization and the traversal policy |
| `src/extract.rs` | the parse driver and the emission order |
| `src/document_fold.rs` | the opt-in Document projection and its integrity checker |
| `src/service.rs` | tonic wiring, upload handling, concurrency bound, panic supervisor |
| `src/metrics.rs`, `src/metrics_http.rs` | the counters, their log line and the page for Prometheus |
| `src/limits.rs` | the ceilings and how a request is clamped to them |
| `tests/` | fixtures the tests author in memory; nothing binary is committed |
| `demos/node-client/` | the web viewer: a node:http-to-gRPC bridge plus its page |
| `demos/sample-data/` | the viewer's books, generated by `npm run samples`; nothing binary is committed here either |

## Not in v1

Transcribing narration audio, writing EPUB, CSS paged media, ZIP-in-ZIP, and
DRM. `docs/design.md` has the reasoning. Media-overlay *alignment* is read, as
`ParseOptions.parse_media_overlays`: the mapping from text to audio is authored
into the book and needs no model to recover.

Wiring this collector into gRParse (the `COLLECTOR_*` enum and the endpoint
env) is a follow-up in that repo, not here.

## Docs

- [`AGENTS.md`](AGENTS.md): read order, definition of done, git
- [`docs/architecture.md`](docs/architecture.md): where this sits in the collector fleet
- [`docs/design.md`](docs/design.md): wire API, Document mapping, tests
- [`docs/guidelines.md`](docs/guidelines.md): fleet rules (streaming, proto, diskless, git)

## Remotes

- **Forgejo** (`git.rokkon.com/ai-pipestream/grpc-epub`) is the source of truth. `main` lives here.
- **GitHub** is a public push-mirror of `main`. Do not merge to GitHub `main`.
- GitHub's default branch is `development` so LLM / `gh` work lands there instead of clobbering the mirror.

Push Forgejo first. GitHub `main` updates from the Forgejo push-mirror.

## License

Apache-2.0. See [LICENSE](LICENSE).
