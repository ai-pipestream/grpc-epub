// SPDX-License-Identifier: Apache-2.0

//! The upload as it is collected, and what a parse needs to know about all of
//! its bytes.
//!
//! Two facts need every byte of the archive: how many central directory
//! records it can hold at most ([`archive::open`](crate::archive::open) refuses
//! a forged directory by it) and, for a call that asked for a `Document`, the
//! hash of its origin. Both are kept up to date while the chunks arrive, when
//! the server waits for the network anyway. Reading the whole upload again for
//! them after its last chunk would put that time in front of the first event.

use memchr::memmem;

use crate::archive::CENTRAL_RECORD_SIGNATURE;

/// The bytes of a signature that can lie in earlier chunks than its last one.
const OVERLAP: usize = CENTRAL_RECORD_SIGNATURE.len() - 1;

/// FNV-1a 64-bit offset basis.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// The integrity key recorded as `DocumentOrigin.binary_hash`.
///
/// FNV-1a over the whole archive. Not a cryptographic digest and not offered
/// as one: the field is 64 bits, which rules that out by construction. What it
/// is good for is what the schema asks of it, deduplicating identical uploads
/// and noticing that two calls did not receive the same bytes.
///
/// Spelled out here rather than taken from `std`, because
/// `std::collections::hash_map::DefaultHasher` is explicitly not stable across
/// releases, and a hash that changes when the toolchain does is worse than no
/// hash at all: it would silently stop matching yesterday's records.
#[derive(Debug)]
struct SourceHash(u64);

impl SourceHash {
    /// The hash of no bytes.
    const EMPTY: Self = Self(FNV_OFFSET);

    /// Take in the next bytes.
    fn push(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(FNV_PRIME);
        }
    }
}

/// An archive in memory, whole or still arriving.
#[derive(Debug)]
pub struct Upload {
    /// What has arrived.
    bytes: Vec<u8>,
    /// Central directory signatures in `bytes`.
    records: usize,
    /// The hash of `bytes`, for a call that asked for a `Document`.
    hash: Option<SourceHash>,
}

impl Upload {
    /// An upload with nothing in it yet. `hashed` is whether anyone will ask
    /// for [`Upload::source_hash`], which costs a step for every byte.
    #[must_use]
    pub fn new(hashed: bool) -> Self {
        Self {
            bytes: Vec::new(),
            records: 0,
            hash: hashed.then_some(SourceHash::EMPTY),
        }
    }

    /// An archive that is in memory already.
    #[must_use]
    pub fn whole(bytes: &[u8], hashed: bool) -> Self {
        let mut upload = Self::new(hashed);
        upload.push(bytes);
        upload
    }

    /// Append one chunk.
    pub fn push(&mut self, chunk: &[u8]) {
        // From where a signature can begin that this chunk completes. The
        // signature cannot overlap itself, so the search misses none.
        let from = self.bytes.len().saturating_sub(OVERLAP);
        let old = self.bytes.len() - from;
        self.bytes.extend_from_slice(chunk);
        let seam = &self.bytes[from..self.bytes.len().min(from + old + OVERLAP)];
        self.records += memmem::find_iter(seam, CENTRAL_RECORD_SIGNATURE).count()
            + memmem::find_iter(chunk, CENTRAL_RECORD_SIGNATURE).count();
        if let Some(hash) = &mut self.hash {
            hash.push(chunk);
        }
    }

    /// Make room for `capacity` bytes in all, and not for more.
    pub fn grow_to(&mut self, capacity: usize) {
        self.bytes
            .reserve_exact(capacity.saturating_sub(self.bytes.len()));
    }

    /// Bytes the upload has room for.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// The bytes that have arrived.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// How often the signature of a central directory record occurs.
    #[must_use]
    pub const fn records(&self) -> usize {
        self.records
    }

    /// The hash of the bytes, when the upload was made with one.
    #[must_use]
    pub fn source_hash(&self) -> Option<u64> {
        self.hash.as_ref().map(|hash| hash.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `bytes`, sent as chunks that end at each of `cuts`.
    fn sent(bytes: &[u8], cuts: &[usize]) -> Upload {
        let mut upload = Upload::new(true);
        let mut from = 0;
        for &cut in cuts {
            upload.push(&bytes[from..cut]);
            from = cut;
        }
        upload.push(&bytes[from..]);
        assert_eq!(upload.bytes(), bytes);
        upload
    }

    #[test]
    fn a_signature_counts_once_wherever_the_chunks_are_cut() {
        let bytes = b"PK\x01\x02";
        for first in 0..=bytes.len() {
            for second in first..=bytes.len() {
                for third in second..=bytes.len() {
                    let cuts = [first, second, third];
                    assert_eq!(sent(bytes, &cuts).records(), 1, "cut at {cuts:?}");
                }
            }
        }
    }

    #[test]
    fn signatures_side_by_side_and_broken_off_ones_are_told_apart() {
        let bytes = b"PKPK\x01\x02PK\x01\x02PK\x01PK\x01\x02\x02K\x01\x02PK\x01";
        for first in 0..=bytes.len() {
            for second in first..=bytes.len() {
                assert_eq!(sent(bytes, &[first, second]).records(), 3);
            }
        }
        let single: Vec<usize> = (0..bytes.len()).collect();
        assert_eq!(sent(bytes, &single).records(), 3);
    }

    /// Counted as the reader before this one did: one window after the other.
    #[test]
    fn any_chunks_give_the_count_and_the_hash_of_the_whole() {
        // Four letters only, so that signatures and broken ones are frequent.
        let mut state = 7_u32;
        let mut next = |below: usize| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) as usize % below
        };
        let bytes: Vec<u8> = (0..20_000).map(|_| b"PK\x01\x02"[next(4)]).collect();
        let records = bytes
            .windows(CENTRAL_RECORD_SIGNATURE.len())
            .filter(|window| window == CENTRAL_RECORD_SIGNATURE)
            .count();
        assert!(records > 10, "{records} signatures test little");
        let whole = Upload::whole(&bytes, true);
        assert_eq!(whole.records(), records);
        for longest in [1, 2, 3, 5, 100, 9000] {
            let mut cuts = Vec::new();
            let mut at = 0;
            while at < bytes.len() {
                cuts.push(at);
                at += next(longest + 1);
            }
            let chunked = sent(&bytes, &cuts);
            assert_eq!(chunked.records(), records, "chunks up to {longest}");
            assert_eq!(chunked.source_hash(), whole.source_hash());
        }
    }

    #[test]
    fn the_hash_is_stable_and_separates_different_bytes() {
        // Pinned: the value is a record consumers may have stored, so a change
        // to the algorithm has to be a deliberate one that fails here first.
        let hash = |bytes: &[u8]| Upload::whole(bytes, true).source_hash().expect("asked for");
        assert_eq!(hash(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(hash(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_ne!(hash(b"epub"), hash(b"epuc"));
        assert_eq!(hash(b"epub"), hash(b"epub"));
    }

    #[test]
    fn a_call_without_a_document_pays_for_no_hash() {
        assert_eq!(Upload::whole(b"epub", false).source_hash(), None);
    }
}
