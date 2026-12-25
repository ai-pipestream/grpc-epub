// SPDX-License-Identifier: Apache-2.0

//! The pass that sends a book's media overlays.

use std::collections::HashMap;

use super::{Resolved, Warnings};
use crate::proto::v1 as pb;
use crate::sink::{Abort, Sink};
use crate::smil::Overlay;

/// Most memory the cues of one book may take, counted once for every chapter
/// they go out for.
///
/// Any number of manifest items may name one overlay, so a small book could
/// ask for the same cues thousands of times. This is room for more than a
/// million ordinary cues, a Bible with one for every word.
pub const MAX_CUE_BYTES: usize = 256 << 20;

/// Every `(narrated item, its overlay)` pair the manifest declares.
///
/// Both halves are manifest positions. The `media-overlay` attribute names an
/// item `id`, so an attribute pointing at nothing yields no pair rather than a
/// dangling one.
pub(super) fn links(
    resolved: &[Resolved<'_>],
    by_id: &HashMap<&str, usize>,
) -> Vec<(usize, usize)> {
    resolved
        .iter()
        .enumerate()
        .filter_map(|(position, target)| {
            let overlay = *by_id.get(target.item.media_overlay.as_str())?;
            // An overlay whose href is no archive path has no path to report.
            resolved[overlay]
                .unusable
                .is_none()
                .then_some((position, overlay))
        })
        .collect()
}

/// Send the cues of every narrated item, reading each overlay once.
///
/// `read` gets an overlay's archive entry and its path as the manifest has it,
/// which is not always the entry's name, and whether it will be asked for the
/// same entry under another path. It reports what is wrong with the overlay.
/// Overlays past [`MAX_CUE_BYTES`] are left out with a warning.
pub(super) fn emit(
    links: &[(usize, usize)],
    resolved: &[Resolved<'_>],
    mut read: impl FnMut(usize, &str, bool, &mut Warnings) -> Result<Overlay, Abort>,
    warnings: &mut Warnings,
    sink: &Sink,
) -> Result<(), Abort> {
    // An overlay is held from its first chapter to its last. What is held has
    // been sent, so the cap bounds it too.
    // The key is its entry and the path its cues are resolved against: one
    // entry may have two paths, and one path may reach two entries.
    let key = |overlay: usize| {
        let target = &resolved[overlay];
        target.entry.map(|entry| (entry, target.path.as_str()))
    };
    let last_use: HashMap<(usize, &str), usize> = links
        .iter()
        .enumerate()
        .filter_map(|(at, (_, overlay))| Some((key(*overlay)?, at)))
        .collect();
    let mut held: HashMap<(usize, &str), Overlay> = HashMap::new();
    // How many paths of each entry are still to be read.
    let mut unread: HashMap<usize, usize> = HashMap::new();
    for (entry, _) in last_use.keys() {
        *unread.entry(*entry).or_default() += 1;
    }
    let mut room = MAX_CUE_BYTES;
    for (at, (position, overlay)) in links.iter().enumerate() {
        let Some(overlay) = key(*overlay) else {
            continue;
        };
        let (entry, path) = overlay;
        let parsed = match held.remove(&overlay) {
            Some(parsed) => parsed,
            None => {
                let left = unread.entry(entry).or_default();
                *left -= 1;
                read(entry, path, *left > 0, warnings)?
            }
        };
        if !parsed.is_empty() {
            let chapter = &resolved[*position].path;
            let Some(left) = room.checked_sub(size(&parsed, chapter)) else {
                warnings.push(
                    pb::ParseWarningCode::IncompleteStructure,
                    path,
                    format!(
                        "the cues of this book take more than {MAX_CUE_BYTES} bytes, so its \
                         last {} media overlays, from this one on, were left out",
                        links.len() - at
                    ),
                );
                return Ok(());
            };
            room = left;
            sink.emit(event(&parsed, chapter))?;
        }
        if last_use[&overlay] > at {
            held.insert(overlay, parsed);
        }
    }
    Ok(())
}

/// Warn about what could not be read of an overlay.
pub(super) fn report(parsed: &Overlay, path: &str, warnings: &mut Warnings) {
    if parsed.is_empty() {
        warnings.push(
            pb::ParseWarningCode::Metadata,
            path,
            match &parsed.broken_at {
                Some(broken) => {
                    format!("the media overlay broke before declaring any cue: {broken}")
                }
                None => "the media overlay declared no cues this server could read".to_owned(),
            },
        );
        return;
    }
    if let Some(broken) = &parsed.broken_at {
        warnings.push(
            pb::ParseWarningCode::IncompleteStructure,
            path,
            format!(
                "the media overlay stopped being readable part way through, so it \
                 holds only the {} cues before the break: {broken}",
                parsed.cues.len()
            ),
        );
    }
    if parsed.unreadable_clocks > 0 {
        warnings.push(
            pb::ParseWarningCode::Metadata,
            path,
            format!(
                "{} clip bounds in the media overlay are not SMIL clock values; those \
                 cues carry no start or end time rather than a zero one",
                parsed.unreadable_clocks
            ),
        );
    }
}

/// What the event for one chapter takes in memory.
fn size(overlay: &Overlay, chapter: &str) -> usize {
    let cues = overlay.cues.iter().map(|cue| {
        size_of::<pb::MediaOverlayCue>()
            + cue.text_href.len()
            + cue.audio_href.len()
            + cue.identifier.len()
    });
    overlay.source_href.len() + chapter.len() + cues.sum::<usize>()
}

/// The event that gives `chapter` its cues.
fn event(overlay: &Overlay, chapter: &str) -> pb::parse_epub_response::Event {
    let cues = overlay.cues.iter().map(|cue| pb::MediaOverlayCue {
        text_href: cue.text_href.clone(),
        audio_href: cue.audio_href.clone(),
        start_time: cue.start_time,
        end_time: cue.end_time,
        identifier: cue.identifier.clone(),
    });
    pb::parse_epub_response::Event::MediaOverlay(pb::MediaOverlay {
        source_href: overlay.source_href.clone(),
        chapter_href: chapter.to_owned(),
        cues: cues.collect(),
    })
}
