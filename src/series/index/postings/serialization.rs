//! Wire format for a single [`Postings`] index.
//!
//! This module owns the byte layout of the index body and nothing else — no db numbering, no
//! payload framing, no magic. Those belong to whoever is embedding the body (today, the RDB aux
//! payload in `super::super::persistence`), which lets the container evolve without touching the
//! index encoding and keeps the field-level knowledge that encoding needs inside `postings`.
//!
//! The body does carry its own [`BODY_VERSION`], so the two version lines are independent:
//! reordering a field here costs a body bump and leaves the envelope alone, while a new framing
//! or a new section header costs an envelope bump and leaves bodies written by this module
//! readable as they are. It also makes a body self-describing to anything that can hand it a
//! byte slice, rather than only to the one container that happens to embed it today.
//!
//! Layout, in order:
//!
//! 1. **[`BODY_VERSION`]**, one byte.
//! 2. **`all_postings`**, one bitmap. Leads the rest so the decoder can check every label bitmap
//!    against it as it reads, rather than in a second pass over the rebuilt ART.
//! 3. **Label index**, as a group directory followed by the entries it describes. Keys are
//!    written grouped by their shared `name=` prefix, emitted once per group rather than once
//!    per entry — the on-disk analogue of the prefix sharing the ART gives us in memory. Label
//!    *value* cardinality is what grows (hosts, instances); the set of label *names* is small
//!    and schema-bound, so a name with k values costs one copy of the name instead of k. Each
//!    entry is a key suffix and a posting list: one byte for the list's form, then varint id
//!    deltas for a short list or a bitmap for a long one ([`PostingList::write`]).
//! 4. **Id directory**, ascending, as varint id deltas paired with key names.
//!
//! Stale ids are not part of the format; see [`serialize`].

use super::{HiddenSet, IndexKey, PostingList, Postings, PostingsBitmap, PostingsIndex, StaleSet};
use crate::common::encoding::{
    try_read_byte_slice, try_read_u8, try_read_uvarint, write_byte_slice, write_u8, write_uvarint,
};
use crate::series::SeriesRef;
use croaring::{Bitmap64, Portable};
use std::borrow::Cow;
use std::collections::BTreeMap;

/// Decoding is best-effort: any failure is reported as a message and leaves the caller to fall
/// back to rebuilding the index from the keyspace.
pub(in crate::series::index) type DecodeResult<T> = Result<T, String>;

/// Encoding fails only on an internal inconsistency; the caller skips persisting the index, which
/// the next load answers with the per-key rebuild.
pub(in crate::series::index) type EncodeResult<T> = Result<T, String>;

/// Version of the field layout below, written as the first byte of every body.
///
/// Separate from the envelope's `INDEX_AUX_VERSION`, which versions the framing around the body
/// (magic, section count, per-section db number). Keeping the two apart means a change on either
/// side is priced on its own: the reorder that put `all_postings` first would have cost an
/// envelope bump under a single shared version, invalidating the framing along with it.
///
/// Per body rather than once per payload — one byte times the handful of non-empty dbs — because
/// a body that does not describe its own layout is only readable through the container that
/// wrote it, which is the coupling this module exists to avoid.
///
/// To evolve: keep [`serialize`] emitting the newest version and branch in [`deserialize`] on
/// what was read. An unrecognised version is rejected like any other decode failure, which falls
/// back to the per-key keyspace rebuild.
pub(in crate::series::index) const BODY_VERSION: u8 = 1;

// --- Decode limits -------------------------------------------------------------------------
//
// The body arrives from an RDB aux field, which means a replica syncing from a hostile master,
// a restored backup, or bit-rot that survived the CRC. Every length below is already bounded
// against the remaining buffer by `try_read_byte_slice`, so nothing here is about memory safety
// — it is about how much memory a given number of *payload* bytes can be made to allocate.
// Decode runs on the main thread before the keyspace exists, and an allocation failure aborts
// the process, so an amplifying payload is a replica crash-loop rather than a slow load.
//
// Every limit below is generous enough that only a corrupt or hostile payload trips it, and the
// cost of a false positive is a soft fallback to the per-key rebuild, never data loss.

// No ceiling on one label key or one timeseries key name. The write path bounds neither (a
// label value or key name is limited only by the server's bulk-length limit), so any fixed
// ceiling rejects real data — and every restart then pays the full rebuild. Nor does either need
// one: a key name and a key's suffix are copied from the payload byte for byte, and the one part
// that is reused per entry, a group's prefix, is charged against the expansion budget below
// before its key is allocated.

/// Ceiling on one serialized bitmap blob. The largest legitimate bitmap is `all_postings` for a
/// very large db — a densely packed billion-id set serializes to roughly 120 MiB — so this
/// leaves room to spare while still rejecting a wildly corrupt length.
const MAX_BITMAP_BLOB_BYTES: usize = 256 * 1024 * 1024;

/// How much label-key data a payload may expand into, as a multiple of the bytes it was decoded
/// from. Enforced through a [`KeyBudget`] shared by every body in the payload.
///
/// This is the bound that closes prefix-fanout amplification, and neither a per-key cap nor an
/// entry count closes it alone (nor is needed beside it): the directory writes a group's prefix
/// *once* and the decoder rebuilds it *per entry*, so `n` minimum-size entries under one long
/// prefix cost `n * MIN_ENTRY_BYTES` bytes of payload but `n * prefix.len()` bytes of memory.
///
/// Prefix sharing is real compression, so an honest payload can expand too, but not by much: an
/// entry carries its value and at least one id (ten bytes, with the epoch in its high bits), and
/// each series its key name, none of which sharing shrinks. Real schemas sit well under 1. A
/// 200-byte label name over short values, one series each, reaches about 9; 32 leaves room for
/// longer ones.
const MAX_KEY_EXPANSION_RATIO: usize = 32;

/// The label-key bytes still allowed to be reconstructed, out of [`MAX_KEY_EXPANSION_RATIO`]
/// times a whole payload.
///
/// One budget per payload, not per body: the payload's sections are decoded back to back before
/// any is installed, so a budget sized from the bytes remaining at each body's start would let
/// every section spend against the same trailing bytes, and the total expansion would grow with
/// the number of sections rather than staying within the ratio.
pub(in crate::series::index) struct KeyBudget {
    limit: usize,
    used: usize,
}

impl KeyBudget {
    /// The budget for a payload of `encoded_len` bytes, taken before any of it is decoded.
    /// Saturates rather than wrapping; only reachable on a 32-bit target, where the result is
    /// already past the address space.
    pub(in crate::series::index) fn for_payload(encoded_len: usize) -> Self {
        Self {
            limit: encoded_len.saturating_mul(MAX_KEY_EXPANSION_RATIO),
            used: 0,
        }
    }

    /// Fails if `len` more bytes would cross the limit, without spending them.
    fn check(&self, len: usize) -> DecodeResult<()> {
        if self.used.saturating_add(len) > self.limit {
            return Err(format!(
                "label index keys expand past {} bytes, {MAX_KEY_EXPANSION_RATIO}x the encoded payload",
                self.limit
            ));
        }
        Ok(())
    }

    /// Spends `len` bytes, failing if they cross the limit.
    fn charge(&mut self, len: usize) -> DecodeResult<()> {
        self.check(len)?;
        self.used += len;
        Ok(())
    }
}

/// Cheapest possible group-directory entry: a one-byte zero length and a one-byte count.
const MIN_GROUP_BYTES: usize = 2;

/// Cheapest possible label entry: a one-byte zero-length suffix, a one-byte list form, a one-byte
/// id count and a one-byte id. Pinned by `min_entry_bytes_is_the_cheapest_encoder_shape`.
const MIN_ENTRY_BYTES: usize = 4;

/// Cheapest possible id-directory entry: a one-byte delta varint and a one-byte zero length.
const MIN_ID_ENTRY_BYTES: usize = 2;

/// Rejects a declared element count that the bytes still in `buf` could not possibly hold, before
/// the loop that reads them turns each promised element into an allocation. `min_bytes` is the
/// smallest encoding one element can have.
fn check_declared_count(
    what: &str,
    count: usize,
    buf: &[u8],
    min_bytes: usize,
) -> DecodeResult<()> {
    let capacity = buf.len() / min_bytes;
    if count > capacity {
        return Err(format!(
            "{what}: declared count {count} exceeds what the remaining {} bytes can hold ({capacity})",
            buf.len()
        ));
    }
    Ok(())
}

/// Reads a declared element count, rejecting one that does not fit in `usize` rather than
/// truncating it past [`check_declared_count`]. Exact on the 64-bit targets the module ships for.
pub(in crate::series::index) fn read_count(buf: &mut &[u8], what: &str) -> DecodeResult<usize> {
    let count = try_read_uvarint(buf).map_err(|e| e.to_string())?;
    usize::try_from(count).map_err(|_| format!("{what}: declared count {count} overflows usize"))
}

/// Writes `bitmap` as a length-prefixed portable blob.
///
/// The prefix is written before the blob, from croaring's size calculation, so the decoder can
/// only frame the stream if the blob takes exactly that many bytes. croaring derives the
/// appended length from the same calculation, so the check below cannot fail today; it is there
/// so that a change in how croaring appends (alignment padding ahead of the data, say) fails this
/// save loudly instead of writing a body that every later load silently discards.
pub(in crate::series::index) fn write_bitmap(
    buf: &mut Vec<u8>,
    bitmap: &PostingsBitmap,
) -> EncodeResult<()> {
    let size = bitmap.get_serialized_size_in_bytes::<Portable>();
    write_uvarint(buf, size as u64);
    buf.reserve(size);
    let before = buf.len();
    let _ = bitmap.serialize_into_vec::<Portable>(buf);
    let appended = buf.len() - before;
    if appended != size {
        return Err(format!(
            "bitmap serialized to {appended} bytes after declaring {size}"
        ));
    }
    Ok(())
}

/// Stays permissive about *emptiness*: `all_postings` is legitimately empty for a db with no
/// live series. Label entries are not — [`deserialize`] rejects those at their own call site.
pub(in crate::series::index) fn read_bitmap(buf: &mut &[u8]) -> DecodeResult<PostingsBitmap> {
    let blob = try_read_byte_slice(buf).map_err(|e| e.to_string())?;
    if blob.len() > MAX_BITMAP_BLOB_BYTES {
        return Err(format!(
            "bitmap blob of {} bytes exceeds maximum {MAX_BITMAP_BLOB_BYTES}",
            blob.len()
        ));
    }
    Bitmap64::try_deserialize::<Portable>(blob)
        .ok_or_else(|| "corrupt roaring bitmap blob".to_string())
}

/// Splits a label key *after* its first `=`, so that `prefix + suffix` reproduces the key byte for
/// byte, whatever it contains — a value with an `=` in it, or a key with none at all. The offset
/// is the one [`IndexKey::split`] has cached, but the load does not depend on where it falls: any
/// split point reproduces the key.
fn split_label_key(key: &IndexKey) -> (&[u8], &[u8]) {
    // `as_str` strips the NUL sentinel; `IndexKey::from(&[u8])` re-appends it on load.
    let full = key.as_str().as_bytes();
    let split_at = key.split().map_or(full.len(), |(name, _)| name.len() + 1);
    full.split_at(split_at)
}

/// Appends the encoded index body to `buf`. On error `buf` holds a partial body and must be
/// discarded.
///
/// Stale ids are subtracted here rather than persisted: `mark_ids_as_stale` already cleans
/// `id_to_key` and `all_postings` at mark time, so the label bitmaps are the only structures
/// still carrying stale ids — persisting them would persist a cleanup obligation. Subtracting
/// yields exactly the state a completed GC drain would produce. A stale id whose key is still
/// in the RDB (a fork can land mid-ASM-export, before the engine's lazy delete) is resurrected
/// by the post-load repair scan, matching the keyspace either way. The subtraction
/// only costs anything when `stale_ids` is non-empty (rare: the cron GC drains continuously);
/// entries that become empty are dropped, so the group directory is built in a first pass over
/// the label index and the entries are written straight into `buf` by a second.
pub(in crate::series::index) fn serialize(
    buf: &mut Vec<u8>,
    postings: &Postings,
) -> EncodeResult<()> {
    write_u8(buf, BODY_VERSION);

    // First, so the decoder has it before the label bitmaps it validates. Needs no stale masking
    // of its own: `mark_ids_as_stale` evicts from this set eagerly, which is also what makes the
    // subset property hold on the written form — every label bitmap below is masked by the same
    // stale set that `all_postings` has already had removed. Hidden ids are written as ordinary
    // ones: their keys are in the snapshot too, and hiding them again is the load's job.
    let directory = postings.hidden_ids.union_with(&postings.all_postings);
    write_bitmap(buf, &directory.to_bitmap())?;

    // label_index in tree iteration order (sorted): cache-friendly ART rebuild on load. Sorted
    // order is also what makes the grouping a single pass — a group's entries are necessarily
    // contiguous, because every key in it shares the prefix up to and including the first `=`,
    // and no other group's prefix can fall between them (a prefix never contains `=` except as
    // its last byte, so no prefix is a prefix of another).
    let stale: &StaleSet = &postings.stale_ids;
    // The entries both passes write, decided without masking so the first pass copies nothing:
    // an entry survives iff stale masking leaves its bitmap non-empty.
    let live_entries = || {
        postings
            .label_index
            .iter()
            .filter(|(_, list)| stale.has_live(list))
    };

    // Pass 1, the group directory: (prefix, entry count) pairs, one per distinct label name.
    // Small — one per label name, not per value — so it is staged and then copied.
    let mut groups: Vec<u8> = Vec::new();
    let mut group_count: u64 = 0;
    let mut open_group: Option<(&[u8], u64)> = None;
    for (key, _) in live_entries() {
        let (prefix, _) = split_label_key(key);
        match open_group {
            Some((open, ref mut count)) if open == prefix => *count += 1,
            _ => {
                if let Some((open, count)) = open_group {
                    write_byte_slice(&mut groups, open);
                    write_uvarint(&mut groups, count);
                    group_count += 1;
                }
                open_group = Some((prefix, 1));
            }
        }
    }
    if let Some((open, count)) = open_group {
        write_byte_slice(&mut groups, open);
        write_uvarint(&mut groups, count);
        group_count += 1;
    }
    write_uvarint(buf, group_count);
    buf.extend_from_slice(&groups);
    drop(groups);

    // Pass 2, the entries, in the same order, written in place.
    for (key, list) in live_entries() {
        let (_, suffix) = split_label_key(key);
        let cleaned = stale.mask_cow(Cow::Borrowed(list));
        debug_assert!(!cleaned.is_empty(), "pass 1 counted an entry pass 2 drops");
        write_byte_slice(buf, suffix);
        cleaned.write(buf)?;
    }

    // id_to_key in ascending id order: ids share their high epoch bits and increment densely,
    // so varint deltas stay small.
    write_uvarint(buf, postings.id_to_key.len() as u64);
    let mut prev_id: SeriesRef = 0;
    for (id, key) in postings.id_to_key.iter() {
        write_uvarint(buf, id - prev_id);
        prev_id = *id;
        write_byte_slice(buf, key.as_ref());
    }
    Ok(())
}

/// Reads one index body from `buf`, advancing it past the bytes consumed, and charges the label
/// keys it rebuilds to `key_budget` — which the caller sizes from, and shares across, the whole
/// payload the body sits in (see [`KeyBudget`]).
///
/// Assumes hostile input; see the decode limits above for what is bounded and why.
pub(in crate::series::index) fn deserialize(
    buf: &mut &[u8],
    key_budget: &mut KeyBudget,
) -> DecodeResult<Postings> {
    let version = try_read_u8(buf).map_err(|e| e.to_string())?;
    if version != BODY_VERSION {
        return Err(format!(
            "unsupported index body version {version} (expected {BODY_VERSION})"
        ));
    }

    // Leads the body so each label bitmap can be checked against it as it is read.
    let all_postings = read_bitmap(buf)?;

    // Group directory next (see [`serialize`]), then the entries for each group in the same
    // order. `with_capacity` is clamped: the count comes from the payload, and a corrupt one
    // must not turn into an unbounded allocation before the read that rejects it.
    let group_count = read_count(buf, "label group directory")?;
    check_declared_count("label group directory", group_count, buf, MIN_GROUP_BYTES)?;
    let mut groups: Vec<(&[u8], usize)> = Vec::with_capacity(group_count.min(64));
    let mut entry_count: usize = 0;
    for _ in 0..group_count {
        let prefix = try_read_byte_slice(buf).map_err(|e| e.to_string())?;
        let count = read_count(buf, "label group")?;
        entry_count = entry_count.saturating_add(count);
        groups.push((prefix, count));
    }
    // The directory is fully read, so `buf` now starts at the entries it describes and its
    // length is the budget those entries have to fit in.
    check_declared_count("label index entries", entry_count, buf, MIN_ENTRY_BYTES)?;

    let mut label_index = PostingsIndex::new();
    let mut key_bytes: Vec<u8> = Vec::new();
    for (prefix, count) in groups {
        for _ in 0..count {
            let suffix = try_read_byte_slice(buf).map_err(|e| e.to_string())?;
            // Checked before the key is built, so no allocation outruns the budget.
            let key_len = prefix.len() + suffix.len();
            key_budget.check(key_len)?;
            key_bytes.clear();
            key_bytes.reserve(key_len);
            key_bytes.extend_from_slice(prefix);
            key_bytes.extend_from_slice(suffix);
            let key = IndexKey::from(key_bytes.as_slice());

            // Charged after construction, at the built length: `IndexKey::from` converts
            // lossily, and each invalid byte expands into a 3-byte U+FFFD. Charging only the
            // encoded length would leave the budget short by 3x on a payload of invalid UTF-8,
            // which is free for an attacker to produce. The check above bounds this one
            // allocation to 3x what it was checked against.
            key_budget.charge(key.len())?;
            // The live index never holds a label with a NUL (`IndexKey::has_interior_nul`): one
            // here came from an older build, and kept, it would block a later valid `a=b` that
            // it has as a prefix. Discarding falls back to the rebuild, which leaves it out.
            if key.has_interior_nul() {
                return Err("label index entry with a NUL byte in its label".to_string());
            }

            let list = PostingList::read(buf)?;
            // `serialize` drops entries whose list is empty, before and after stale masking, so
            // an empty one here is corrupt. Rejecting it is also what keeps MIN_ENTRY_BYTES
            // honest: an empty array is a byte shorter than any entry the encoder writes.
            if list.is_empty() {
                return Err("empty posting list in label index entry".to_string());
            }
            // `id_to_key` is the authoritative membership set and `all_postings` tracks it, so an
            // id here that is absent from it exists nowhere else in the index: it would survive
            // into query results as a phantom, resolve to no key, and never be reached by the
            // post-load reconciliation sweep (which walks `id_to_key`, where it does not appear).
            // Rejecting rather than intersecting keeps decode a pure round-trip — the payload is
            // reproduced exactly or discarded — and discarding is already the soft path back to a
            // keyspace rebuild.
            if !list.is_subset(&all_postings) {
                return Err(format!(
                    "label index entry {} holds ids absent from all_postings",
                    key.as_str()
                ));
            }
            // The writer emits each key once. A repeat — within a group, or across two groups
            // whose prefix and suffix split the same bytes differently — would replace the
            // earlier bitmap and silently drop its membership, while the directory and
            // `all_postings` stay intact and the post-load digest still matches.
            match label_index.try_insert(key, list) {
                Ok(None) => {}
                Ok(Some(_)) => {
                    return Err(format!(
                        "duplicate label index entry {}",
                        String::from_utf8_lossy(&key_bytes)
                    ));
                }
                Err(e) => return Err(format!("label index insert failed: {e}")),
            }
        }
    }

    // The directory must name exactly the ids in `all_postings`: the writer folds hidden ids into
    // the written set, and stale ids leave both at mark time, so any disagreement is corruption.
    // An id only in `all_postings` is a phantom member resolving to no key; one only in the
    // directory is missing from every `all_postings`-based read. Ids arrive strictly ascending,
    // each checked for membership as it is read, so equal counts at the end mean equal sets
    // without building a second bitmap.
    let id_count = read_count(buf, "id directory")?;
    check_declared_count("id directory", id_count, buf, MIN_ID_ENTRY_BYTES)?;
    let mut id_to_key = BTreeMap::new();
    let mut prev_id: SeriesRef = 0;
    for _ in 0..id_count {
        let delta = try_read_uvarint(buf).map_err(|e| e.to_string())?;
        // Zero would repeat the previous id (overwriting its key) or, first, yield id 0, which
        // the allocator reserves for "unassigned".
        if delta == 0 {
            return Err(format!("id directory: zero delta after id {prev_id}"));
        }
        let id = prev_id
            .checked_add(delta)
            .ok_or_else(|| "series id overflow".to_string())?;
        prev_id = id;
        if !all_postings.contains(id) {
            return Err(format!(
                "id directory entry {id} is absent from all_postings"
            ));
        }
        let key = try_read_byte_slice(buf).map_err(|e| e.to_string())?;
        id_to_key.insert(id, key.into());
    }
    let members = all_postings.cardinality();
    if id_to_key.len() as u64 != members {
        return Err(format!(
            "all_postings holds {members} ids but the id directory names {}",
            id_to_key.len()
        ));
    }

    Ok(Postings {
        label_index,
        id_to_key,
        // Stale ids were subtracted at save time; the loaded index starts clean.
        stale_ids: StaleSet::default(),
        hidden_ids: HiddenSet::default(),
        all_postings: PostingList::from_bitmap(all_postings),
    })
}

/// [`deserialize`] for a body that is a whole payload on its own, so the key budget is sized from
/// the body alone.
#[cfg(test)]
pub(in crate::series::index) fn deserialize_standalone(buf: &mut &[u8]) -> DecodeResult<Postings> {
    let mut key_budget = KeyBudget::for_payload(buf.len());
    deserialize(buf, &mut key_budget)
}

#[cfg(test)]
mod tests {
    use super::super::posting_list::{SAVED_ARRAY, SAVED_BITMAP};
    use super::*;

    fn bitmap_of(ids: &[u64]) -> PostingsBitmap {
        let mut bitmap = PostingsBitmap::new();
        bitmap.add_many(ids);
        bitmap
    }

    /// `ids` as a label entry's list in bitmap form, whatever form the encoder would pick.
    fn saved_bitmap(ids: &[u64]) -> Vec<u8> {
        let mut buf = vec![SAVED_BITMAP];
        write_bitmap(&mut buf, &bitmap_of(ids)).unwrap();
        buf
    }

    /// The `all_postings` that `saved_bitmap(&[1])` is a subset of, so a test
    /// exercising some other check is not preempted by the subset check.
    fn live_ids() -> PostingsBitmap {
        bitmap_of(&[1])
    }

    /// Encodes a body directly, so a test can declare counts and lengths the encoder would never
    /// produce. Each entry is a key suffix and an encoded list. `groups` carries each prefix with its *declared* entry count, which the `entries`
    /// that follow need not actually back.
    fn hostile_body(
        all_postings: &PostingsBitmap,
        groups: &[(Vec<u8>, u64)],
        entries: &[(Vec<u8>, Vec<u8>)],
        declared_id_count: u64,
        ids: &[(u64, Vec<u8>)],
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        write_u8(&mut buf, BODY_VERSION);
        write_bitmap(&mut buf, all_postings).unwrap();
        write_uvarint(&mut buf, groups.len() as u64);
        for (prefix, count) in groups {
            write_byte_slice(&mut buf, prefix);
            write_uvarint(&mut buf, *count);
        }
        for (suffix, list) in entries {
            write_byte_slice(&mut buf, suffix);
            buf.extend_from_slice(list);
        }
        write_uvarint(&mut buf, declared_id_count);
        let mut prev = 0u64;
        for (id, key) in ids {
            write_uvarint(&mut buf, id - prev);
            prev = *id;
            write_byte_slice(&mut buf, key);
        }
        buf
    }

    fn decode_err(body: &[u8]) -> String {
        let mut slice = body;
        match deserialize_standalone(&mut slice) {
            Err(e) => e,
            Ok(_) => panic!("hostile body must be rejected"),
        }
    }

    /// The version must be the *first* byte of the body, or a reader cannot decide how to parse
    /// the rest before parsing it.
    #[test]
    fn body_leads_with_its_version() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "web");
        postings.set_timeseries_key(1, b"ts:1", None);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        assert_eq!(buf.first(), Some(&BODY_VERSION));
    }

    /// A body from a future layout is rejected on its own terms, without the envelope having to
    /// know anything changed.
    #[test]
    fn rejects_unknown_body_version() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "web");
        postings.set_timeseries_key(1, b"ts:1", None);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        buf[0] = BODY_VERSION + 1;

        let err = decode_err(&buf);
        assert!(
            err.contains("unsupported index body version"),
            "unexpected rejection: {err}"
        );
    }

    /// [`MIN_ENTRY_BYTES`] is important for the entry-count check. Pin it against what the encoder
    /// writes for every shape that can be the cheapest: if it exceeds any of them, valid snapshots
    /// are rejected.
    #[test]
    fn min_entry_bytes_is_the_cheapest_encoder_shape() {
        let entry_len = |list: PostingList| {
            let mut entry = Vec::new();
            write_byte_slice(&mut entry, b"");
            list.write(&mut entry).unwrap();
            entry.len()
        };
        let mut single_run = bitmap_of(&[1, 2, 3, 4]);
        assert!(
            single_run.run_optimize(),
            "four consecutive ids must become a run"
        );

        let shapes = [
            PostingList::of(&[1]),
            bitmap_of(&[1]).into(),
            single_run.into(),
        ];
        assert_eq!(
            shapes.map(entry_len).into_iter().min(),
            Some(MIN_ENTRY_BYTES)
        );
    }

    /// The two forms in one body, with ids of two epochs, and a stale id in each.
    #[test]
    fn round_trips_short_and_long_lists() {
        let mut postings = Postings::default();
        let epoch = 0xABCDEF_u64 << 40;
        for id in (1..=300).chain(epoch..epoch + 300) {
            postings.add_posting_for_label_value(id, "job", "all");
            postings.add_posting_for_label_value(id, "pod", &format!("p{}", id % 50));
            postings.set_timeseries_key(id, format!("ts:{id}").as_bytes(), None);
        }
        postings.mark_id_as_stale(7);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded = deserialize_standalone(&mut slice).expect("body should round-trip");

        assert!(slice.is_empty(), "decoder must consume exactly the body");
        assert_eq!(loaded.all_postings, postings.all_postings);
        assert_eq!(loaded.label_index.len(), 51);
        for ((ka, va), (kb, vb)) in loaded.label_index.iter().zip(postings.label_index.iter()) {
            assert_eq!(ka, kb);
            assert_eq!(va, &vb.andnot(&bitmap_of(&[7])), "{}", ka.as_str());
        }
    }

    /// What `deserialize` rejects in an entry's list, beyond what reading an array checks.
    #[test]
    fn rejects_a_bad_array_entry() {
        for (list, expected) in [
            (vec![SAVED_ARRAY, 0], "empty posting list"),
            (vec![SAVED_ARRAY, 2, 1, 1], "absent from all_postings"),
            (vec![SAVED_ARRAY, 2, 1, 0], "zero delta"),
            // Where the form is now, a body written before there was one has a blob length.
            (vec![27, 1, 1], "unknown posting list form 27"),
        ] {
            let entries = [(b"web".to_vec(), list)];
            let body = hostile_body(&live_ids(), &[(b"job=".to_vec(), 1)], &entries, 0, &[]);
            let err = decode_err(&body);
            assert!(err.contains(expected), "unexpected rejection: {err}");
        }
    }

    /// The shape the cron's `run_optimize` leaves behind: a handful of series created together,
    /// sharing many labels, so every bitmap is one short run. Near the minimum entry size with no
    /// trailing slack, this is what an entry-size bound set above the run shape rejects.
    #[test]
    fn round_trips_run_optimized_postings() {
        let mut postings = Postings::default();
        for id in 1..=4u64 {
            for label in 0..20 {
                postings.add_posting_for_label_value(id, &format!("label{label}"), "v");
            }
            postings.set_timeseries_key(id, format!("t{id}").as_bytes(), None);
        }
        assert!(postings.optimize_postings(None, usize::MAX).is_none());

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded =
            deserialize_standalone(&mut slice).expect("run-optimized postings must round-trip");

        assert!(slice.is_empty(), "decoder must consume exactly the body");
        assert_eq!(loaded.id_to_key, postings.id_to_key);
        assert_eq!(loaded.all_postings, postings.all_postings);
        assert_eq!(loaded.label_index.len(), postings.label_index.len());
        for ((ka, va), (kb, vb)) in loaded.label_index.iter().zip(postings.label_index.iter()) {
            assert_eq!(ka, kb);
            assert_eq!(va, vb);
        }
    }

    /// The amplification this hardening exists for: one long group prefix, rebuilt once per
    /// entry, turns a small body into an arbitrarily large index. Before the expansion budget
    /// this decoded happily at ~929x.
    #[test]
    fn rejects_amplifying_payload() {
        let mut prefix = vec![b'x'; 16 * 1024];
        prefix.push(b'=');
        let list = saved_bitmap(&[1]);
        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..2_000u64)
            .map(|i| (format!("{i:06}").into_bytes(), list.clone()))
            .collect();

        let body = hostile_body(
            &live_ids(),
            &[(prefix, entries.len() as u64)],
            &entries,
            0,
            &[],
        );
        let err = decode_err(&body);
        assert!(err.contains("expand past"), "unexpected rejection: {err}");
    }

    /// Invalid UTF-8 is free to produce and `IndexKey::from` expands each bad byte into a 3-byte
    /// U+FFFD, so a prefix of `0xFF` triples on the way in. Sized to clear the budget on its
    /// encoded length and blow it only on its constructed length: charging `key_len` instead of
    /// `key.len()` lets this body through.
    #[test]
    fn rejects_lossy_utf8_expansion() {
        let prefix = vec![0xFFu8; 600];
        let list = saved_bitmap(&[1]);
        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..50u64)
            .map(|i| (format!("{i:02}").into_bytes(), list.clone()))
            .collect();

        let body = hostile_body(
            &live_ids(),
            &[(prefix, entries.len() as u64)],
            &entries,
            0,
            &[],
        );
        let encoded_key_bytes = 50 * 602;
        assert!(
            encoded_key_bytes <= body.len() * MAX_KEY_EXPANSION_RATIO,
            "test is only meaningful if the encoded length stays inside the budget"
        );
        let err = decode_err(&body);
        assert!(err.contains("expand past"), "unexpected rejection: {err}");
    }

    /// A long prefix fanned out over entries is charged per entry before each key is built, so
    /// the budget stops it at the first entry that would cross it rather than after allocating.
    #[test]
    fn rejects_a_long_prefix_fanned_out_before_building_the_key() {
        let prefix = vec![b'x'; 64 * 1024];
        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..64)
            .map(|i| (format!("{i:02}").into_bytes(), saved_bitmap(&[1])))
            .collect();
        let body = hostile_body(
            &live_ids(),
            &[(prefix, entries.len() as u64)],
            &entries,
            0,
            &[],
        );
        let err = decode_err(&body);
        assert!(err.contains("expand past"), "unexpected rejection: {err}");
    }

    /// A directory promising more entries than the remaining bytes could encode must fail before
    /// the entry loop allocates anything, not after it runs out of buffer.
    #[test]
    fn rejects_inflated_entry_count() {
        let body = hostile_body(
            &live_ids(),
            &[(b"job=".to_vec(), u32::MAX as u64)],
            &[],
            0,
            &[],
        );
        let err = decode_err(&body);
        assert!(
            err.contains("label index entries") && err.contains("declared count"),
            "unexpected rejection: {err}"
        );
    }

    #[test]
    fn rejects_inflated_group_count() {
        let mut body = Vec::new();
        write_u8(&mut body, BODY_VERSION);
        write_bitmap(&mut body, &PostingsBitmap::new()).unwrap();
        write_uvarint(&mut body, u32::MAX as u64);
        body.extend_from_slice(&[0u8; 16]);
        let err = decode_err(&body);
        assert!(
            err.contains("label group directory"),
            "unexpected rejection: {err}"
        );
    }

    #[test]
    fn rejects_inflated_id_count() {
        let body = hostile_body(&live_ids(), &[], &[], u32::MAX as u64, &[]);
        let err = decode_err(&body);
        assert!(err.contains("id directory"), "unexpected rejection: {err}");
    }

    /// `serialize` never emits one.
    /// The suffix is long enough that the body clears the entry-count budget, so the empty
    /// bitmap is what the decoder rejects rather than the cheaper check that runs before it.
    #[test]
    fn rejects_empty_label_bitmap() {
        let body = hostile_body(
            &live_ids(),
            &[(b"job=".to_vec(), 1)],
            &[(vec![b'w'; 24], saved_bitmap(&[]))],
            0,
            &[],
        );
        let err = decode_err(&body);
        assert!(
            err.contains("empty posting list"),
            "unexpected rejection: {err}"
        );
    }

    /// A label bitmap may only name ids `all_postings` knows about. One that does not would reach
    /// the query planner as a phantom — resolving to no key, and invisible to the post-load
    /// reconciliation sweep, which walks `id_to_key`.
    #[test]
    fn rejects_phantom_id() {
        let body = hostile_body(
            &bitmap_of(&[2]),
            &[(b"job=".to_vec(), 1)],
            // the list holds id 1, which `all_postings` above does not.
            &[(vec![b'w'; 24], saved_bitmap(&[1]))],
            0,
            &[],
        );
        let err = decode_err(&body);
        assert!(
            err.contains("absent from all_postings"),
            "unexpected rejection: {err}"
        );
    }

    /// A directory id that `all_postings` lacks would answer `has_id` while every
    /// `all_postings`-based read, subtractive predicates included, misses it.
    #[test]
    fn rejects_directory_id_absent_from_all_postings() {
        let body = hostile_body(
            &PostingsBitmap::new(),
            &[],
            &[],
            1,
            &[(1, b"ts:1".to_vec())],
        );
        let err = decode_err(&body);
        assert!(
            err.contains("entry 1 is absent from all_postings"),
            "unexpected rejection: {err}"
        );
    }

    /// The other direction: a member every bitmap agrees on, resolving to no key.
    #[test]
    fn rejects_member_without_directory_entry() {
        let body = hostile_body(
            &live_ids(),
            &[(b"job=".to_vec(), 1)],
            &[(b"web".to_vec(), saved_bitmap(&[1]))],
            0,
            &[],
        );
        let err = decode_err(&body);
        assert!(
            err.contains("all_postings holds 1 ids but the id directory names 0"),
            "unexpected rejection: {err}"
        );
    }

    /// A zero delta either repeats the previous id, overwriting its key, or (first) yields id 0,
    /// the allocator's "unassigned" sentinel.
    #[test]
    fn rejects_zero_id_delta() {
        let repeated = hostile_body(
            &bitmap_of(&[1, 2]),
            &[],
            &[],
            2,
            &[(1, b"ts:1".to_vec()), (1, b"ts:2".to_vec())],
        );
        let id_zero = hostile_body(&bitmap_of(&[0]), &[], &[], 1, &[(0, b"ts:0".to_vec())]);
        for body in [repeated, id_zero] {
            let err = decode_err(&body);
            assert!(err.contains("zero delta"), "unexpected rejection: {err}");
        }
    }

    /// A repeated label key used to replace the earlier bitmap, losing its membership while the
    /// directory and `all_postings` (and so the post-load digest) stayed intact. It must be
    /// rejected, not merged — whether the repeat is within a group or split differently across
    /// two.
    #[test]
    fn rejects_duplicate_label_keys() {
        let all = bitmap_of(&[1, 2]);
        let ids = [(1, b"ts:1".to_vec()), (2, b"ts:2".to_vec())];
        let within_group = hostile_body(
            &all,
            &[(b"job=".to_vec(), 2)],
            &[
                (b"web".to_vec(), saved_bitmap(&[1])),
                (b"web".to_vec(), saved_bitmap(&[2])),
            ],
            2,
            &ids,
        );
        let across_groups = hostile_body(
            &all,
            &[(b"jo".to_vec(), 1), (b"job=".to_vec(), 1)],
            &[
                (b"b=web".to_vec(), saved_bitmap(&[1])),
                (b"web".to_vec(), saved_bitmap(&[2])),
            ],
            2,
            &ids,
        );
        for body in [within_group, across_groups] {
            let err = decode_err(&body);
            assert!(
                err.contains("duplicate label index entry job=web"),
                "unexpected rejection: {err}"
            );
        }
    }

    /// The shape most at risk from a subset check written in the wrong direction: a series with
    /// no labels is in `all_postings` and `id_to_key` but in no label bitmap at all, which
    /// [`Postings::count`] treats as a first-class member.
    #[test]
    fn accepts_series_with_no_labels() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "web");
        postings.set_timeseries_key(1, b"ts:1", None);
        // Id 7 gets a key and membership, but no labels.
        postings.all_postings.add(7);
        postings.set_timeseries_key(7, b"ts:7", None);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded =
            deserialize_standalone(&mut slice).expect("a label-less series must round-trip");

        assert!(slice.is_empty(), "decoder must consume exactly the body");
        assert_eq!(loaded.count(), 2);
        assert!(loaded.all_postings.contains(7));
        assert_eq!(
            loaded.get_key_by_id(7).map(|k| k.as_ref().to_vec()),
            Some(b"ts:7".to_vec())
        );
    }

    /// An index an older build persisted may hold a label key with a NUL inside. The live index
    /// never holds one (a later valid `a=b` would clash with `a=b\0c`), so the payload is
    /// discarded, which falls back to the keyspace rebuild that skips such labels. Alone, with no
    /// sibling to clash with, it used to decode.
    #[test]
    fn a_label_key_with_an_interior_nul_discards_the_index() {
        for key in [
            IndexKey::for_label_value("a", "b\0c"),
            IndexKey::for_label_value("a\0b", "v"),
        ] {
            let mut postings = Postings::default();
            let mut bitmap = PostingsBitmap::new();
            bitmap.add(1);
            postings
                .label_index
                .try_insert(key, PostingList::from_bitmap(bitmap))
                .unwrap();
            postings.all_postings.add(1);
            postings.id_to_key.insert(1, b"k".to_vec().into());
            let mut buf = Vec::new();
            serialize(&mut buf, &postings).unwrap();
            let err = deserialize_standalone(&mut buf.as_slice())
                .err()
                .expect("a NUL label key must not decode");
            assert!(err.contains("NUL"), "{err}");
        }
    }

    /// The write path bounds neither a label value nor a key name, so neither may the decoder:
    /// past the former 64 KiB ceilings, the index round-trips instead of forcing a rebuild.
    #[test]
    fn round_trips_label_values_and_key_names_past_64_kib() {
        let long_value = "v".repeat(100 * 1024);
        let long_name = "n".repeat(100 * 1024);
        let mut postings = Postings::default();
        for (id, key) in [
            (1u64, IndexKey::for_label_value("blob", &long_value)),
            (2, IndexKey::for_label_value(&long_name, "x")),
            (3, IndexKey::for_label_value("job", "api")),
        ] {
            let mut bitmap = PostingsBitmap::new();
            bitmap.add(id);
            postings
                .label_index
                .try_insert(key, PostingList::from_bitmap(bitmap))
                .unwrap();
            postings.all_postings.add(id);
        }
        let long_key: super::super::KeyType = vec![b'k'; 100 * 1024].into();
        postings.id_to_key.insert(1, long_key.clone());
        postings.id_to_key.insert(2, b"b".to_vec().into());
        postings.id_to_key.insert(3, b"c".to_vec().into());

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let decoded = deserialize_standalone(&mut buf.as_slice()).expect("long keys must decode");
        assert_eq!(decoded.id_to_key.get(&1), Some(&long_key));
        let keys: Vec<String> = decoded
            .label_index
            .iter()
            .map(|(k, _)| k.as_str().to_string())
            .collect();
        assert!(keys.contains(&format!("blob={long_value}")));
        assert!(keys.contains(&format!("{long_name}=x")));
    }

    /// The guard that matters most is the one that must *not* fire. A long label name over
    /// single-character values is the worst shape real data takes — the expansion ratio it
    /// reaches has to stay comfortably inside the budget, or index persistence silently
    /// degrades to a keyspace rebuild on ordinary workloads.
    #[test]
    fn accepts_worst_case_realistic_prefix_sharing() {
        let name =
            "k8s_pod_annotation_prometheus_io_custom_scrape_configuration_parameter".repeat(3);
        let mut postings = Postings::default();
        for i in 0..2_000u64 {
            let mut bitmap = PostingsBitmap::new();
            bitmap.add(i + 1);
            postings
                .label_index
                .try_insert(
                    IndexKey::for_label_value(&name, &format!("{i}")),
                    PostingList::from_bitmap(bitmap),
                )
                .unwrap();
            postings.all_postings.add(i + 1);
            postings.set_timeseries_key(i + 1, format!("{i}").as_bytes(), None);
        }

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded =
            deserialize_standalone(&mut slice).expect("realistic prefix sharing must decode");
        assert_eq!(loaded.label_index.len(), postings.label_index.len());

        let key_bytes: usize = loaded.label_index.iter().map(|(k, _)| k.len()).sum();
        let ratio = key_bytes as f64 / buf.len() as f64;
        assert!(
            ratio < MAX_KEY_EXPANSION_RATIO as f64 / 2.0,
            "realistic data reached {ratio:.1}x, too close to the {MAX_KEY_EXPANSION_RATIO}x budget"
        );
    }

    #[test]
    fn rejects_corrupt_bitmap_blob() {
        // A blob whose declared length is intact but whose contents are not a valid portable
        // bitmap: the leading u64 bucket count is absurd relative to the remaining bytes.
        // (Bit flips that still decode as *some* valid bitmap are the RDB CRC's job to catch.)
        let mut buf = Vec::new();
        write_byte_slice(&mut buf, &[0xFF; 9]);
        let mut slice = buf.as_slice();
        assert!(read_bitmap(&mut slice).is_err());
    }

    #[test]
    fn body_roundtrips_without_db_framing() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "web");
        postings.add_posting_for_label_value(2, "job", "web");
        postings.add_posting_for_label_value(3, "job", "batch");
        postings.add_posting_for_label_value(1, "host", "a");
        postings.set_timeseries_key(1, b"ts:1", None);
        postings.set_timeseries_key(2, b"ts:2", None);
        postings.set_timeseries_key(3, b"ts:3", None);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded = deserialize_standalone(&mut slice).expect("body should round-trip");

        assert!(slice.is_empty(), "decoder must consume exactly the body");
        assert_eq!(loaded.id_to_key, postings.id_to_key);
        assert_eq!(loaded.all_postings, postings.all_postings);
        assert_eq!(loaded.label_index.len(), postings.label_index.len());
        for ((ka, va), (kb, vb)) in loaded.label_index.iter().zip(postings.label_index.iter()) {
            assert_eq!(ka, kb);
            assert_eq!(va, vb);
        }
    }

    /// The group directory and the entries are written by separate passes, which must agree on
    /// which entries stale masking empties — including one in the middle of a group, and a group
    /// that empties entirely.
    #[test]
    fn stale_emptied_entries_drop_out_of_their_group() {
        let mut postings = Postings::default();
        for (id, value) in [(1, "a"), (2, "b"), (3, "c")] {
            postings.add_posting_for_label_value(id, "job", value);
            postings.set_timeseries_key(id, format!("ts:{id}").as_bytes(), None);
        }
        postings.add_posting_for_label_value(2, "only", "two");
        postings.mark_id_as_stale(2);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded = deserialize_standalone(&mut slice).expect("body should round-trip");

        assert!(slice.is_empty(), "decoder must consume exactly the body");
        let keys: Vec<String> = loaded
            .label_index
            .iter()
            .map(|(k, _)| k.as_str().to_string())
            .collect();
        assert_eq!(keys, ["job=a", "job=c"]);
    }

    #[test]
    fn stale_ids_are_subtracted_and_not_persisted() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "web");
        postings.add_posting_for_label_value(2, "job", "web");
        postings.set_timeseries_key(1, b"ts:1", None);
        postings.set_timeseries_key(2, b"ts:2", None);
        postings.mark_id_as_stale(2);

        let mut buf = Vec::new();
        serialize(&mut buf, &postings).unwrap();
        let mut slice = buf.as_slice();
        let loaded = deserialize_standalone(&mut slice).expect("body should round-trip");

        assert!(loaded.stale_ids.is_empty(), "stale set is not persisted");
        assert!(!loaded.all_postings.contains(2));
        for (_key, bitmap) in loaded.label_index.iter() {
            assert!(!bitmap.contains(2), "stale id survived serialization");
        }
        assert!(loaded.all_postings.contains(1));
    }
}
