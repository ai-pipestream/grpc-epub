// SPDX-License-Identifier: Apache-2.0

//! Which archive entry each spine item's chapter is read from.

use std::collections::HashMap;

use super::Resolved;

/// The archive entries the spine has already claimed as chapters.
///
/// Every archive entry goes out at most once, and the spine is the one place
/// a package can ask for the same entry twice: an itemref repeated, or two
/// itemrefs whose fallback chains meet in one file. Honouring each repeat
/// would send the entry once per itemref, and the per-entry ratio rule
/// cannot see that, so a spine a few hundred bytes long could cost the whole
/// decompression budget. The first itemref keeps the chapter; the repeats
/// are counted here and reported on the trailer, once per entry.
#[derive(Default)]
pub(super) struct Repeats {
    /// Repeat count by archive entry, for every entry the spine named.
    counts: HashMap<usize, u32>,
    /// Entries named more than once, in the order their first repeat came.
    repeated: Vec<usize>,
}

impl Repeats {
    /// Claim `entry` for the chapter walk; `false` when the spine already has.
    pub(super) fn first_time(&mut self, entry: usize) -> bool {
        match self.counts.get_mut(&entry) {
            None => {
                self.counts.insert(entry, 0);
                true
            }
            Some(count) => {
                if *count == 0 {
                    self.repeated.push(entry);
                }
                *count = count.saturating_add(1);
                false
            }
        }
    }

    /// Every entry the spine repeated, with how many times, in order.
    pub(super) fn reported(&self) -> impl Iterator<Item = (usize, u32)> + '_ {
        self.repeated
            .iter()
            .map(|entry| (*entry, self.counts[entry]))
    }
}

/// Longest manifest fallback chain followed from a spine item.
///
/// A chain is a list of manifest ids that a hostile OPF can make as long as
/// the manifest, or loop; real ones are one or two links long.
const MAX_FALLBACK_CHAIN: usize = 16;

/// Whether a media type is markup the HTML collector reads as a chapter.
fn is_markup(media_type: &str) -> bool {
    let media_type = media_type.trim().to_ascii_lowercase();
    matches!(
        media_type.split(';').next().unwrap_or("").trim(),
        "application/xhtml+xml" | "text/html" | "text/x-oeb1-document"
    )
}

/// The manifest item a spine item's chapter is read from.
///
/// The spine item itself when it is markup ([`is_markup`]), which every
/// reflowable EPUB 3 chapter is. Otherwise the first markup item in its
/// `fallback` chain that the archive holds: the reading the EPUB
/// specification asks of a reader that cannot use the spine item, and the
/// right one here, because the chapter is for the HTML collector. A comic or
/// fixed-layout book whose spine items are images, each falling back to the
/// XHTML page that shows it, is read through those pages. Failing that, the
/// first item in the chain the archive holds at all, so an image page with
/// no fallback is still a chapter. `None` when the chain holds nothing the
/// archive has.
pub(super) fn chapter_source(
    primary: usize,
    resolved: &[Resolved<'_>],
    by_id: &HashMap<&str, usize>,
) -> Option<usize> {
    let mut chain = vec![primary];
    while chain.len() < MAX_FALLBACK_CHAIN {
        let fallback = resolved[chain[chain.len() - 1]].item.fallback.as_str();
        if fallback.is_empty() {
            break;
        }
        match by_id.get(fallback) {
            Some(next) if !chain.contains(next) => chain.push(*next),
            _ => break,
        }
    }
    let held = |position: &&usize| resolved[**position].entry.is_some();
    chain
        .iter()
        .filter(held)
        .find(|position| is_markup(&resolved[**position].item.media_type))
        .or_else(|| chain.iter().find(held))
        .copied()
}
