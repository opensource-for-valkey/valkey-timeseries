//! A [`Chunk`](crate::series::chunks::Chunk) backed by a pair of block codecs.
//!
//! Block codecs compress whole columns rather than individual samples, so [`BlockChunk`]
//! stores its samples in two tiers: the encoded columns, and an append buffer of writes not
//! folded into them yet. This module is that structure and everything that reads or edits
//! it directly; the surrounding modules are the jobs built on top of it - [`merge`] for
//! batched writes, [`serialization`] for persistence, and [`contracts`] for the interface
//! the series layer sees.

mod merge;
mod serialization;
mod traits;

use crate::common::{SAMPLE_SIZE, Sample, Timestamp};
use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
use crate::error::{TsdbError, TsdbResult};
use crate::series::DuplicatePolicy;
use crate::series::chunks::chunk::{ChunkOps, MAX_LOADED_CHUNK_BYTES};

use super::delta_for_codec::DeltaForCodec;
use super::types::{DoubleCodec, TimestampCodec};
use get_size2::GetSize;
use itertools::Either;
use std::hash::{Hash, Hasher};

/// Appends buffered before the block is re-encoded.
///
/// Every flush re-encodes the whole block, so this trades write amplification against how
/// much of the chunk is left sitting uncompressed between flushes.
pub const DEFAULT_APPEND_BUFFER_SIZE: usize = 128;

#[derive(Debug, Clone, GetSize)]
pub(crate) enum DeltaOp {
    Update(f64),
    Tombstone, // Represents a deleted sample
}

/// Compares the buffered value by bit pattern rather than by float equality.
///
/// A chunk is a store: it hands back the bits it was given, NaN payloads and the sign of
/// zero included, and there are tests that hold it to that. Its identity has to draw the
/// same distinctions, which float equality does not - it calls every NaN different and
/// `-0.0` the same as `0.0`. Comparing the bits is also what makes the comparison
/// reflexive, and so what lets this be [`Eq`] and agree with [`Hash`].
impl PartialEq for DeltaOp {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (DeltaOp::Update(left), DeltaOp::Update(right)) => left.to_bits() == right.to_bits(),
            (DeltaOp::Tombstone, DeltaOp::Tombstone) => true,
            _ => false,
        }
    }
}

impl Eq for DeltaOp {}

impl Hash for DeltaOp {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            DeltaOp::Update(value) => {
                state.write_u8(0);
                state.write_u64(value.to_bits());
            }
            DeltaOp::Tombstone => state.write_u8(1),
        }
    }
}

/// A chunk whose samples are stored as two independently compressed columns.
///
/// `D` compresses values and `T` compresses timestamps. Pending writes are buffered until
/// `APPEND_BUFFER_SIZE` is reached, then folded directly into new encoded columns.
#[derive(Debug, Clone, GetSize)]
pub struct BlockChunk<
    D,
    const APPEND_BUFFER_SIZE: usize = DEFAULT_APPEND_BUFFER_SIZE,
    T = DeltaForCodec,
> {
    double_codec: D,
    timestamp_codec: T,
    encoded_values: Vec<u8>,
    encoded_timestamps: Vec<u8>,
    /// Number of samples the encoded columns hold, not counting buffered writes.
    compressed_len: usize,
    compressed_first_timestamp: Option<Timestamp>,
    compressed_last_timestamp: Option<Timestamp>,
    compressed_last_value: Option<f64>,
    /// Count of `buffer` entries that stand on top of a sample of the compressed block.
    ///
    /// A tombstone hides the sample underneath it and an update replaces it, so either way
    /// the pair is one sample to a reader. Subtracting the shadowed entries is what keeps
    /// [`len`](Self::len) equal to the number of samples [`iter`](Self::iter) yields.
    shadowed_count: usize,
    buffer: Vec<(i64, DeltaOp)>,
    /// Maximum number of bytes the chunk is allowed to occupy
    max_size: usize,
}

/// Two chunks are equal when they hold the same samples in the same tiers.
///
/// Both codecs take part: they are what the encoded bytes mean, so two chunks carrying
/// identical bytes under differently configured codecs are not the same chunk. The values
/// compare by bit pattern, for the reason [`DeltaOp`]'s own impl gives.
impl<D, const APPEND_BUFFER_SIZE: usize, T> PartialEq for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: PartialEq,
    T: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.max_size == other.max_size
            && self.compressed_len == other.compressed_len
            && self.shadowed_count == other.shadowed_count
            && self.compressed_first_timestamp == other.compressed_first_timestamp
            && self.compressed_last_timestamp == other.compressed_last_timestamp
            && self.compressed_last_value.map(f64::to_bits)
                == other.compressed_last_value.map(f64::to_bits)
            && self.encoded_timestamps == other.encoded_timestamps
            && self.encoded_values == other.encoded_values
            && self.buffer == other.buffer
            && self.double_codec == other.double_codec
            && self.timestamp_codec == other.timestamp_codec
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Eq for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: Eq,
    T: Eq,
{
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Hash for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: Hash,
    T: Hash,
{
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.max_size.hash(state);
        self.compressed_len.hash(state);
        self.shadowed_count.hash(state);
        self.compressed_first_timestamp.hash(state);
        self.compressed_last_timestamp.hash(state);
        self.compressed_last_value.map(f64::to_bits).hash(state);
        self.encoded_timestamps.hash(state);
        self.encoded_values.hash(state);
        self.buffer.hash(state);
        self.double_codec.hash(state);
        self.timestamp_codec.hash(state);
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Default for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn default() -> Self {
        Self::with_max_size(DEFAULT_CHUNK_SIZE_BYTES)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_size(max_size: usize) -> Self {
        Self::with_codecs(D::default(), T::default(), max_size)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    pub fn with_codecs(double_codec: D, timestamp_codec: T, max_size: usize) -> Self {
        assert!(
            APPEND_BUFFER_SIZE > 0,
            "append buffer size must be non-zero"
        );
        let buffer_capacity = Self::initial_buffer_capacity(&double_codec, max_size);
        Self {
            double_codec,
            timestamp_codec,
            encoded_values: Vec::new(),
            encoded_timestamps: Vec::new(),
            buffer: Vec::with_capacity(buffer_capacity),
            compressed_len: 0,
            compressed_first_timestamp: None,
            compressed_last_timestamp: None,
            compressed_last_value: None,
            shadowed_count: 0,
            max_size,
        }
    }

    /// Entries to pre-size the append buffer for.
    ///
    /// `APPEND_BUFFER_SIZE` is one of the two bounds on how long a write stays
    /// uncompressed; the other is the value codec's share of the byte budget
    /// ([`DoubleCodec::max_append_buffer_bytes`]), and a write folds in at whichever it
    /// reaches first. Sizing the allocation to the constant alone therefore reserves slots
    /// a small chunk can never fill: at a 1 KiB budget and the default quarter share, the
    /// buffer flushes after ten entries however many the constant names, so the rest is
    /// memory the chunk holds and never uses.
    ///
    /// That mattered more than it looks, because the reservation is charged to every chunk
    /// at every budget while the constant only pays off at large ones. It is what kept
    /// `APPEND_BUFFER_SIZE` pinned low: raising it to buy cheaper appends on a 64 KiB
    /// chunk used to multiply the resident size of a 1 KiB one by the same factor.
    ///
    /// Taking the smaller of the two bounds decouples them. The share is the cap that
    /// actually binds on a small chunk, the constant is the cap that binds on a large one,
    /// and each budget now reserves only what it can reach. This is a hint, not a limit -
    /// a batched write that overshoots both bounds simply grows the `Vec` as usual.
    fn initial_buffer_capacity(double_codec: &D, max_size: usize) -> usize {
        // `+ 1` because the byte rule folds the buffer in once it is *over* its share, so
        // the entry that crosses the line is still stored before the flush.
        let admitted_by_share =
            double_codec.max_append_buffer_bytes(max_size) / size_of::<(Timestamp, DeltaOp)>() + 1;
        APPEND_BUFFER_SIZE.min(admitted_by_share)
    }

    /// Number of samples a full read of this chunk yields.
    pub(crate) fn len(&self) -> usize {
        let buffered_updates = self
            .buffer
            .iter()
            .filter(|(_, operation)| matches!(operation, DeltaOp::Update(_)))
            .count();
        (self.compressed_len + buffered_updates).saturating_sub(self.shadowed_count)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn encoded_len(&self) -> usize {
        self.encoded_timestamps.len() + self.encoded_values.len()
    }

    /// Test-only: the number of writes buffered since the last rebuild.
    #[cfg(test)]
    pub(crate) fn buffered_len(&self) -> usize {
        self.buffer.len()
    }

    /// Bytes the stored samples occupy: the encoded columns plus the pending writes.
    ///
    /// This is what a byte budget should be measured against - unlike
    /// [`heap_size`](Self::heap_size) it ignores reserved-but-unused capacity, so an empty
    /// chunk reports zero however large its append buffer was pre-sized. A pending write
    /// costs what it costs uncompressed, which is the point of folding the buffer in.
    pub fn data_size(&self) -> usize {
        self.encoded_len() + self.buffered_size()
    }

    /// Bytes the writes buffered since the last rebuild occupy, uncompressed.
    pub(crate) fn buffered_size(&self) -> usize {
        self.buffer.len() * size_of::<(Timestamp, DeltaOp)>()
    }

    /// Bytes this chunk holds on the heap, including reserved-but-unused capacity.
    pub(crate) fn heap_size(&self) -> usize {
        self.encoded_timestamps.capacity()
            + self.encoded_values.capacity()
            + self.buffer.capacity() * size_of::<(Timestamp, DeltaOp)>()
    }

    /// Test-only: the encoded timestamp column.
    #[cfg(test)]
    pub(crate) fn encoded_timestamps(&self) -> &[u8] {
        &self.encoded_timestamps
    }

    /// Test-only: the encoded value column.
    #[cfg(test)]
    pub(crate) fn encoded_values(&self) -> &[u8] {
        &self.encoded_values
    }

    /// The writes buffered since the last rebuild, in ascending timestamp order.
    ///
    /// Test-only.
    #[cfg(test)]
    fn pending(&self) -> &[(Timestamp, DeltaOp)] {
        &self.buffer
    }

    /// The pending writes in ascending order, the tombstones among them skipped.
    fn buffered_writes(&self) -> impl DoubleEndedIterator<Item = (Timestamp, f64)> + '_ {
        self.buffer
            .iter()
            .filter_map(|(timestamp, operation)| match operation {
                DeltaOp::Update(value) => Some((*timestamp, *value)),
                DeltaOp::Tombstone => None,
            })
    }

    /// Timestamp of the first sample a read yields.
    ///
    /// A buffered write can sit below the block - nothing is encoded down there for it to
    /// collide with, so it waits in the buffer like any append does.
    fn first_timestamp_opt(&self) -> Option<Timestamp> {
        let buffered = self
            .buffered_writes()
            .next()
            .map(|(timestamp, _)| timestamp);
        match (self.compressed_first_timestamp, buffered) {
            (Some(compressed), Some(buffered)) => Some(compressed.min(buffered)),
            (compressed, buffered) => compressed.or(buffered),
        }
    }

    fn last_timestamp_opt(&self) -> Option<Timestamp> {
        let buffered = self
            .buffered_writes()
            .next_back()
            .map(|(timestamp, _)| timestamp);
        match (self.compressed_last_timestamp, buffered) {
            (Some(compressed), Some(buffered)) => Some(compressed.max(buffered)),
            (compressed, buffered) => compressed.or(buffered),
        }
    }

    /// Value of the sample at [`last_timestamp`](Self::last_timestamp).
    ///
    /// A buffered write on the block's last timestamp shadows it, so ties go to the buffer.
    fn last_value_opt(&self) -> Option<f64> {
        match (
            self.buffered_writes().next_back(),
            self.compressed_last_timestamp,
        ) {
            (Some((timestamp, value)), Some(compressed)) if timestamp >= compressed => Some(value),
            (Some((_, value)), None) => Some(value),
            _ => self.compressed_last_value,
        }
    }

    fn add_sample_inner(&mut self, sample: Sample) -> TsdbResult<()> {
        self.add_with_policy(sample, DuplicatePolicy::Block)
    }

    /// Adds `sample`, resolving a collision with an existing timestamp through `policy`.
    fn upsert_sample_inner(&mut self, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        self.add_with_policy(sample, policy)
    }

    pub(crate) fn samples(&self) -> TsdbResult<Vec<Sample>> {
        Ok(self.iter()?.collect())
    }

    /// Every stored sample, in order, or an error. The column iterators end early rather
    /// than fail mid-stream, so a short read is detected against [`Self::len`]: rewrites
    /// (see `merge_by_capacity`) must not proceed on a partial read.
    pub(crate) fn decode_all(&self) -> TsdbResult<Vec<Sample>> {
        let expected = self.len();
        let mut samples = Vec::new();
        samples.try_reserve_exact(expected).map_err(|e| {
            TsdbError::DecodingError(format!(
                "cannot reserve {expected} samples for a block chunk: {e}"
            ))
        })?;
        samples.extend(self.iter()?);
        if samples.len() != expected {
            return Err(TsdbError::ChunkDecoding);
        }
        Ok(samples)
    }

    fn compressed_iter(&self) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        // Both columns stream. Nothing here decodes ahead of what the caller pulls, so a
        // reader that wants the first few samples of a full chunk - a range query clipped
        // to the head of the block, say - costs whatever granularity the codecs decode at
        // rather than the whole column. Codecs that cannot seek internally decide that for
        // themselves; see [`DoubleCodec::iter`].
        let timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        Ok(timestamps
            .zip(values)
            .map(|(timestamp, value)| Sample { timestamp, value }))
    }

    pub fn iter(&self) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        let iter = self.compressed_iter()?;
        Ok(MergeSortIterator::new(iter, &self.buffer))
    }

    pub(crate) fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        Ok(self.range_iter(start, end)?.collect())
    }

    /// Replaces the chunk's contents with `samples`, which must be strictly ascending.
    pub(crate) fn set_data(&mut self, samples: &[Sample]) -> TsdbResult<()> {
        if samples
            .windows(2)
            .any(|pair| pair[0].timestamp >= pair[1].timestamp)
        {
            return Err(TsdbError::ChunkEncoding);
        }

        if samples.is_empty() {
            self.clear();
            return Ok(());
        }

        // Build a complete replacement before changing the current chunk. Compression can
        // fail, and a rejected replacement must leave the prior samples available.
        let mut timestamps = Vec::with_capacity(samples.len());
        let mut values = Vec::with_capacity(samples.len());
        for sample in samples {
            timestamps.push(sample.timestamp);
            values.push(sample.value);
        }

        let mut encoded_timestamps = Vec::with_capacity(encoded_size_estimate(
            self.encoded_timestamps.len(),
            self.compressed_len,
            timestamps.len(),
        ));
        let timestamp_metadata = self
            .timestamp_codec
            .compress(&timestamps, &mut encoded_timestamps)
            .map_err(|_| TsdbError::ChunkEncoding)?;
        let mut encoded_values = Vec::with_capacity(encoded_size_estimate(
            self.encoded_values.len(),
            self.compressed_len,
            values.len(),
        ));
        let value_metadata = self
            .double_codec
            .compress(&values, &mut encoded_values)
            .map_err(|_| TsdbError::ChunkEncoding)?;
        if timestamp_metadata.total_count != samples.len()
            || value_metadata.total_count != samples.len()
        {
            return Err(TsdbError::ChunkEncoding);
        }

        self.commit_encoded(encoded_timestamps, encoded_values, &timestamps, &values);
        Ok(())
    }

    /// Drops every sample in the inclusive range, returning how many were removed.
    ///
    /// Buffered writes inside the window are dropped outright. Block samples are tombstoned,
    /// so reads skip them without paying for a rebuild - except where the window reaches the
    /// block's first or last timestamp, which would leave
    /// [`first_timestamp`](Self::first_timestamp) and [`last_timestamp`](Self::last_timestamp)
    /// reporting a sample reads no longer yield, or where the tombstones would outgrow the
    /// append buffer. Those rebuild the block immediately.
    pub(crate) fn remove_range(&mut self, start: Timestamp, end: Timestamp) -> TsdbResult<usize> {
        if start > end || self.is_empty() {
            return Ok(0);
        }

        if self.first_timestamp_opt().is_some_and(|first| end < first)
            || self.last_timestamp_opt().is_some_and(|last| start > last)
        {
            return Ok(0);
        }

        let length = self.len();
        let (pending, removed) = self.plan_removal(start, end)?;
        if removed == 0 {
            return Ok(0);
        }

        if removed >= length {
            // Nothing survives, so there is no block left to encode.
            self.clear();
            return Ok(removed);
        }

        let rebuild = self
            .compressed_first_timestamp
            .is_some_and(|first| first >= start && first <= end)
            || self
                .compressed_last_timestamp
                .is_some_and(|last| last >= start && last <= end)
            || pending.len() > APPEND_BUFFER_SIZE;

        if rebuild {
            self.recompress_with(&pending)?;
        } else {
            self.shadowed_count = self.count_shadowed(&pending)?;
            self.buffer = pending;
        }

        Ok(removed)
    }

    /// Works out the buffer that removing `[start, end]` leaves behind, and how many samples
    /// that drops from a read.
    ///
    /// The append buffer and the block's timestamps are both ascending, so the two merge in
    /// a single pass. A covered block sample becomes a tombstone unless a buffered entry
    /// already stands in for it; either way the pair counts once, never twice.
    fn plan_removal(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> TsdbResult<(Vec<(Timestamp, DeltaOp)>, usize)> {
        let covered = self.compressed_timestamps_in_range(start, end)?;
        let mut pending = Vec::with_capacity(self.buffer.len());
        let mut block = covered.peekable();
        let mut removed = 0usize;

        for (timestamp, operation) in &self.buffer {
            while block
                .peek()
                .is_some_and(|candidate| *candidate < *timestamp)
            {
                pending.push((block.next().expect("peeked above"), DeltaOp::Tombstone));
                removed += 1;
            }

            let shadows_block = block.peek() == Some(timestamp);
            if shadows_block {
                block.next();
            }

            if *timestamp < start || *timestamp > end {
                pending.push((*timestamp, operation.clone()));
                continue;
            }

            match operation {
                // The buffered write is the sample a read yields here, so it counts once
                // whether or not the block holds one underneath. What is underneath still
                // needs a tombstone to stay hidden once the write is gone.
                DeltaOp::Update(_) => {
                    removed += 1;
                    if shadows_block {
                        pending.push((*timestamp, DeltaOp::Tombstone));
                    }
                }
                // Already deleted: it does not count again, and the tombstone has to stay or
                // the block sample under it would reappear.
                DeltaOp::Tombstone => pending.push((*timestamp, DeltaOp::Tombstone)),
            }
        }

        for candidate in block {
            pending.push((candidate, DeltaOp::Tombstone));
            removed += 1;
        }

        Ok((pending, removed))
    }

    /// The block's timestamps that fall inside the inclusive window, ascending.
    fn compressed_timestamps_in_range(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> TsdbResult<impl Iterator<Item = Timestamp> + '_> {
        let block: Either<_, _> = if self.compressed_len == 0
            || self
                .compressed_first_timestamp
                .is_some_and(|first| end < first)
            || self
                .compressed_last_timestamp
                .is_some_and(|last| start > last)
        {
            Either::Left(std::iter::empty())
        } else {
            Either::Right(
                self.timestamp_codec
                    .iter(&self.encoded_timestamps)
                    .map_err(|_| TsdbError::ChunkDecoding)?
                    .skip_while(move |timestamp| *timestamp < start)
                    .take_while(move |timestamp| *timestamp <= end),
            )
        };
        Ok(block)
    }

    /// Counts `buffer` entries that sit on top of a sample the block already holds.
    fn count_shadowed(&self, buffer: &[(Timestamp, DeltaOp)]) -> TsdbResult<usize> {
        if self.compressed_len == 0 || buffer.is_empty() {
            return Ok(0);
        }

        let mut buffered = buffer.iter().map(|(timestamp, _)| *timestamp).peekable();
        let mut shadowed = 0;
        for timestamp in self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?
        {
            while buffered
                .peek()
                .is_some_and(|candidate| *candidate < timestamp)
            {
                buffered.next();
            }
            match buffered.peek() {
                Some(candidate) if *candidate == timestamp => {
                    buffered.next();
                    shadowed += 1;
                }
                None => break,
                _ => {}
            }
        }

        Ok(shadowed)
    }

    fn clear_compressed(&mut self) {
        self.encoded_timestamps.clear();
        self.encoded_values.clear();
        self.compressed_len = 0;
        self.compressed_first_timestamp = None;
        self.compressed_last_timestamp = None;
        self.compressed_last_value = None;
        self.shadowed_count = 0;
    }

    /// Discards every sample, keeping the configured codecs.
    pub(crate) fn clear(&mut self) {
        self.buffer.clear();
        self.clear_compressed();
    }

    /// Releases the capacity the encoded blocks and the append buffer are not using.
    pub(crate) fn shrink_to_fit(&mut self) {
        self.encoded_timestamps.shrink_to_fit();
        self.encoded_values.shrink_to_fit();
        self.buffer.shrink_to_fit();
    }

    /// Adds `sample`, resolving a collision through `policy` without re-encoding.
    ///
    /// A write never rebuilds the block. Whatever the policy decides, the decision is
    /// recorded in the append buffer as an [`DeltaOp::Update`] standing over the encoded
    /// sample - which is what the buffer is for, and what `MergeSortIterator` already
    /// prefers when the two collide. Folding it into the columns is the flush's job, on
    /// the flush's schedule.
    ///
    /// What the write does have to establish is what the policy needs, and that is a
    /// three-way split:
    ///
    /// - Nothing at all, where a pending entry already stands here or the timestamp is
    ///   outside the block, or where the policy settles without reading anything.
    /// - Existence only, for [`DuplicatePolicy::Block`], which refuses every duplicate
    ///   whatever is stored. That is a timestamp-column question and never touches the
    ///   values.
    /// - The stored value, for the policies that fold the two together - and even then
    ///   only as far as this timestamp, not to the end of the block.
    fn add_with_policy(&mut self, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        // A pending entry is what a reader observes at this timestamp, so it - not the
        // block sample hidden underneath it - is what an incoming duplicate resolves
        // against. An update resolves through the policy; a tombstone reads as absent and
        // `insert_sample` revives the slot outright. Neither consults the block.
        if self
            .buffer
            .binary_search_by_key(&sample.timestamp, |item| item.0)
            .is_ok()
        {
            return self.buffer_write(sample, policy);
        }

        // Nothing is encoded at this timestamp to resolve against, or the policy resolves
        // without looking at it. Either way the write can wait in the append buffer.
        if !self.is_in_compressed_range(sample.timestamp)
            || merge::resolves_without_block_value(policy, sample.value)
        {
            return self.buffer_write(sample, policy);
        }

        self.resolve_against_block(sample, policy)
    }

    /// Settles a write that landed inside the block's range against what the block holds.
    ///
    /// The buffer is known to hold nothing at this timestamp, which is what lets the
    /// resolved write be inserted rather than merged again.
    fn resolve_against_block(&mut self, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        if policy == DuplicatePolicy::Block {
            if !self.compressed_contains(sample.timestamp)? {
                return self.buffer_write(sample, policy);
            }
            // Every branch of `duplicate_value` refuses under this policy, whatever is
            // stored, so the refusal is produced from the incoming value rather than by
            // decoding the one underneath. That independence is what puts `Block` in the
            // existence-only tier; asking the policy for the error rather than spelling
            // it here is what keeps the message the one `DuplicatePolicy` defines.
            return policy
                .duplicate_value(sample.timestamp, sample.value, sample.value)
                .map(|_| ());
        }

        let Some(stored) = self.compressed_value_at(sample.timestamp)? else {
            // Inside the block's range but in a gap: there is no sample here to resolve
            // against, so this is an ordinary insert that happens to be out of order.
            return self.buffer_write(sample, policy);
        };

        let resolved = policy.duplicate_value(sample.timestamp, stored, sample.value)?;
        if resolved.to_bits() == stored.to_bits() {
            // The chunk already reads this value here. Buffering a write that changes
            // nothing would spend a slot and bring the next flush forward for nothing.
            // Compared by bits rather than by `==` for the reason [`DeltaOp`]'s own
            // `PartialEq` gives - `KeepFirst` over a stored `-0.0` must not be mistaken
            // for a no-op against an incoming `0.0`.
            return Ok(());
        }

        // The resolution is final, so it is inserted rather than merged: the buffer holds
        // nothing here, and the block sample it stands over has already been consulted.
        self.insert_buffered(
            Sample {
                timestamp: sample.timestamp,
                value: resolved,
            },
            DuplicatePolicy::KeepLast,
            true,
        )
    }

    /// The value the block holds at `timestamp`, if it holds one.
    ///
    /// Both columns are walked together and only as far as `timestamp`, so a write
    /// landing near the start of the block pays for the start of the block. A codec with
    /// no interior seek point decides that for itself; see [`DoubleCodec::iter`].
    fn compressed_value_at(&self, timestamp: Timestamp) -> TsdbResult<Option<f64>> {
        if !self.is_in_compressed_range(timestamp) {
            return Ok(None);
        }

        let timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?;

        Ok(timestamps
            .zip(values)
            .take_while(|(candidate, _)| *candidate <= timestamp)
            .find(|(candidate, _)| *candidate == timestamp)
            .map(|(_, value)| value))
    }

    /// Buffers `sample` as a pending write, resolving a collision with another pending
    /// write through `policy` and accounting for the block sample it may stand on.
    ///
    /// A write that replaces an existing buffer entry - a tombstone included - shadows
    /// exactly what that entry already did, so only a newly inserted one can add to
    /// [`shadowed_count`](Self::shadowed_count).
    fn buffer_write(&mut self, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        let shadows_block = if self.is_in_compressed_range(sample.timestamp)
            && self
                .buffer
                .binary_search_by_key(&sample.timestamp, |item| item.0)
                .is_err()
        {
            self.compressed_contains(sample.timestamp)?
        } else {
            false
        };

        self.insert_buffered(sample, policy, shadows_block)
    }

    /// Buffers `sample` where the caller already knows whether it stands on an encoded
    /// sample, sparing the scan [`buffer_write`](Self::buffer_write) would run to find
    /// out.
    fn insert_buffered(
        &mut self,
        sample: Sample,
        policy: DuplicatePolicy,
        shadows_block: bool,
    ) -> TsdbResult<()> {
        insert_sample(&mut self.buffer, sample, policy)?;
        if shadows_block {
            self.shadowed_count += 1;
        }
        self.flush_if_needed()
    }

    /// Removes the sample at `timestamp`, reporting whether one was there to remove.
    ///
    /// A sample still sitting in the append buffer is dropped outright. One already
    /// compressed is tombstoned instead, so reads skip it without paying for a rebuild -
    /// except on the block's first or last timestamp, where a deferred delete would leave
    /// [`first_timestamp`](Self::first_timestamp) and [`last_timestamp`](Self::last_timestamp)
    /// reporting a sample that no longer exists. Those rebuild immediately.
    pub fn delete_sample(&mut self, timestamp: Timestamp) -> TsdbResult<bool> {
        let count = self.remove_range(timestamp, timestamp)?;
        Ok(count > 0)
    }

    /// The block's last timestamp, or `None` where there is no encoded block for a write
    /// to land on.
    fn block_horizon(&self) -> Option<Timestamp> {
        self.compressed_last_timestamp
            .filter(|_| self.compressed_len != 0)
    }

    fn is_in_compressed_range(&self, timestamp: Timestamp) -> bool {
        self.compressed_len > 0
            && self
                .compressed_first_timestamp
                .is_some_and(|first| timestamp >= first)
            && self
                .compressed_last_timestamp
                .is_some_and(|last| timestamp <= last)
    }

    fn compressed_contains(&self, timestamp: Timestamp) -> TsdbResult<bool> {
        if !self.is_in_compressed_range(timestamp) {
            return Ok(false);
        }

        let mut timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        Ok(timestamps
            .by_ref()
            .take_while(|candidate| *candidate <= timestamp)
            .any(|candidate| candidate == timestamp))
    }

    fn flush_if_needed(&mut self) -> TsdbResult<()> {
        if self.buffer.len() >= APPEND_BUFFER_SIZE {
            self.flush()
        } else {
            Ok(())
        }
    }

    /// Folds every buffered write into the encoded block.
    ///
    /// The buffer has to be moved out to be folded in - it is read while the chunk it
    /// belongs to is written - but it is handed back afterwards rather than dropped. The
    /// writes that follow refill the same `APPEND_BUFFER_SIZE` slots, and regrowing that
    /// allocation from nothing on every flush is churn the chunk has already paid for.
    pub(crate) fn flush(&mut self) -> TsdbResult<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let mut pending = std::mem::take(&mut self.buffer);
        if let Err(err) = self.recompress_with(&pending) {
            self.buffer = pending;
            return Err(err);
        }
        pending.clear();
        self.buffer = pending;
        self.shadowed_count = 0;
        Ok(())
    }

    /// Folds `pending` into the encoded block, decoding it once.
    fn recompress_with(&mut self, pending: &[(Timestamp, DeltaOp)]) -> TsdbResult<()> {
        let rebuild = self.plan_rebuild(pending, &[], DuplicatePolicy::KeepLast, &mut [])?;
        self.encode_rebuild(rebuild)
    }

    /// Works out the data that replaces the block once `pending` and `batch` are folded
    /// into it, resolving `batch` against what the block holds as the same walk goes.
    ///
    /// Resolving a write means reading the sample underneath it, and rebuilding the block
    /// means reading every sample: these are one traversal, not two, so the block is
    /// decoded once however the write got here. The three streams - the block, the pending
    /// writes standing over it, and `batch` - all ascend, so they advance together.
    ///
    /// A pending write is what a read yields at its timestamp, so it, rather than the block
    /// sample hidden underneath it, is what an incoming duplicate resolves against.
    /// `batch` may repeat a timestamp, and each repeat then resolves against what its
    /// predecessor left standing.
    ///
    /// Nothing is committed: the caller holds the columns and decides whether encoding them
    /// is worth it. `rejections` is indexed by the input index `batch` carries, and takes
    /// the [`DuplicatePolicy::Block`] refusal for a write the policy turned away - which is
    /// per-sample, unlike the decoding and ordering failures this returns.
    fn plan_rebuild(
        &self,
        pending: &[(Timestamp, DeltaOp)],
        batch: &[(usize, Sample)],
        policy: DuplicatePolicy,
        rejections: &mut [Option<TsdbError>],
    ) -> TsdbResult<Rebuild> {
        let mut block_timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let mut block_values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let mut decoded_count = 0;
        let mut block =
            next_compressed_sample(&mut block_timestamps, &mut block_values, &mut decoded_count)?;

        let capacity = self
            .compressed_len
            .saturating_add(pending.len())
            .saturating_add(batch.len());
        let mut timestamps = Vec::with_capacity(capacity);
        let mut values = Vec::with_capacity(capacity);

        let mut pending = pending.iter().peekable();
        let mut batch = batch.iter().peekable();

        loop {
            let next = [
                block.map(|sample| sample.timestamp),
                pending.peek().map(|(timestamp, _)| *timestamp),
                batch.peek().map(|(_, sample)| sample.timestamp),
            ]
            .into_iter()
            .flatten()
            .min();
            let Some(timestamp) = next else { break };

            let stored = match block.filter(|sample| sample.timestamp == timestamp) {
                Some(sample) => {
                    block = next_compressed_sample(
                        &mut block_timestamps,
                        &mut block_values,
                        &mut decoded_count,
                    )?;
                    Some(sample.value)
                }
                None => None,
            };

            let mut state = pending
                .next_if(|(pending_timestamp, _)| *pending_timestamp == timestamp)
                .map(|(_, operation)| operation.clone());

            while let Some((input_index, sample)) =
                batch.next_if(|(_, sample)| sample.timestamp == timestamp)
            {
                // A tombstone reads as absent, so the sample underneath it is not a
                // duplicate to resolve against - the write simply revives the slot.
                let existing = match &state {
                    Some(DeltaOp::Update(value)) => Some(*value),
                    Some(DeltaOp::Tombstone) => None,
                    None => stored,
                };
                match existing.map_or(Ok(sample.value), |old| {
                    policy.duplicate_value(timestamp, old, sample.value)
                }) {
                    Ok(value) => state = Some(DeltaOp::Update(value)),
                    Err(error @ TsdbError::DuplicateSample(_)) => {
                        rejections[*input_index] = Some(error);
                    }
                    Err(error) => return Err(error),
                }
            }

            match state {
                Some(DeltaOp::Update(value)) => {
                    push_ordered_sample(
                        &mut timestamps,
                        &mut values,
                        Sample::new(timestamp, value),
                    )?;
                }
                // The block sample the tombstone hides does not survive the rebuild.
                Some(DeltaOp::Tombstone) => {}
                None => {
                    if let Some(value) = stored {
                        push_ordered_sample(
                            &mut timestamps,
                            &mut values,
                            Sample::new(timestamp, value),
                        )?;
                    }
                }
            }
        }

        if decoded_count != self.compressed_len {
            return Err(TsdbError::ChunkDecoding);
        }

        Ok(Rebuild { timestamps, values })
    }

    /// Encodes the columns a [`plan_rebuild`](Self::plan_rebuild) walk produced and swaps
    /// them in for the ones the chunk holds.
    fn encode_rebuild(&mut self, rebuild: Rebuild) -> TsdbResult<()> {
        let Rebuild { timestamps, values } = rebuild;
        let mut encoded_timestamps = Vec::with_capacity(encoded_size_estimate(
            self.encoded_timestamps.len(),
            self.compressed_len,
            timestamps.len(),
        ));
        let timestamp_metadata = self
            .timestamp_codec
            .compress(&timestamps, &mut encoded_timestamps)
            .map_err(|_| TsdbError::ChunkEncoding)?;
        let mut encoded_values = Vec::with_capacity(encoded_size_estimate(
            self.encoded_values.len(),
            self.compressed_len,
            values.len(),
        ));
        let value_metadata = self
            .double_codec
            .compress(&values, &mut encoded_values)
            .map_err(|_| TsdbError::ChunkEncoding)?;
        if timestamp_metadata.total_count != timestamps.len()
            || value_metadata.total_count != values.len()
        {
            return Err(TsdbError::ChunkEncoding);
        }

        self.commit_encoded(encoded_timestamps, encoded_values, &timestamps, &values);
        Ok(())
    }

    fn commit_encoded(
        &mut self,
        encoded_timestamps: Vec<u8>,
        encoded_values: Vec<u8>,
        timestamps: &[Timestamp],
        values: &[f64],
    ) {
        self.encoded_timestamps = encoded_timestamps;
        self.encoded_values = encoded_values;
        self.buffer.clear();
        self.compressed_len = timestamps.len();
        self.compressed_first_timestamp = timestamps.first().copied();
        self.compressed_last_timestamp = timestamps.last().copied();
        self.compressed_last_value = values.last().copied();
        self.shadowed_count = 0;
    }
}

/// Records `sample` among the pending writes, resolving a collision with one already
/// there through `policy`.
///
/// A write on a tombstone revives the slot outright: the tombstone means a read yields
/// nothing at that timestamp, so there is no duplicate for the policy to settle.
fn insert_sample(
    samples: &mut Vec<(i64, DeltaOp)>,
    sample: Sample,
    policy: DuplicatePolicy,
) -> TsdbResult<()> {
    if samples.is_empty() || sample.timestamp > samples.last().unwrap().0 {
        samples.push((sample.timestamp, DeltaOp::Update(sample.value)));
        return Ok(());
    }
    match samples.binary_search_by_key(&sample.timestamp, |item| item.0) {
        Ok(index) => match &mut samples[index].1 {
            DeltaOp::Update(value) => {
                *value = policy.duplicate_value(sample.timestamp, *value, sample.value)?;
            }
            DeltaOp::Tombstone => {
                samples[index].1 = DeltaOp::Update(sample.value);
            }
        },
        Err(index) => {
            samples.insert(index, (sample.timestamp, DeltaOp::Update(sample.value)));
        }
    }
    Ok(())
}

/// How many bytes to reserve for a column that is about to be encoded, going on what the
/// last encode of that column produced.
///
/// The destination is grown from nothing otherwise, which for a codec that writes as it
/// goes costs a realloc every doubling and leaves the slack the last one overshot by
/// sitting in the chunk until [`shrink_to_fit`](BlockChunk::shrink_to_fit) runs. A rebuild
/// re-encodes the column it just decoded with a handful of writes folded in, so the bytes
/// that column took last time, scaled by how the sample count moved, lands close.
///
/// Close is not enough on its own, though, because a `Vec` that comes up short by a
/// single byte grows to twice its capacity, and a rebuild allocates the column afresh,
/// so that doubling is what the chunk keeps until the next rebuild - or for good, once
/// the chunk seals. The proportional figure is short about half the time: bytes per
/// sample drift with the column's length, since every codec here has per-block overhead
/// (a vector prefix, a miniblock header, a page) that the last partial block pays
/// unevenly. Measured on the compression report's `drift` column, the miss was 1 to 40
/// bytes on 14 of 21 ALP rebuilds and 108 of 192 Pco ones, and left the sealed chunk at
/// twice its data on the rows where the last rebuild happened to be one of them.
///
/// So the estimate carries a margin: a thirty-second of itself, and never less than
/// [`ENCODED_SIZE_MARGIN_FLOOR`] bytes, so that a column too small for the fraction to
/// cover a block header still clears it. Three percent of slack on every column is the
/// price of never paying a hundred.
///
/// It is only a reservation: an estimate that still comes up short costs the growth the
/// destination would have paid anyway, and before the first encode there is nothing to go
/// on and the caller reserves nothing.
fn encoded_size_estimate(previous_bytes: usize, previous_count: usize, count: usize) -> usize {
    if previous_bytes == 0 || previous_count == 0 {
        return 0;
    }
    // Widened because the product of a byte count and a sample count need not fit a
    // `usize`, and a reservation computed from a wrapped one would be catastrophic.
    let estimate = (previous_bytes as u128 * count as u128).div_ceil(previous_count as u128);
    let estimate = usize::try_from(estimate).unwrap_or(previous_bytes);
    estimate.saturating_add((estimate / 32).max(ENCODED_SIZE_MARGIN_FLOOR))
}

/// The least headroom a column reservation carries over its proportional estimate.
///
/// Sized to cover what one more block of any codec here can cost beyond its share of the
/// samples: an ALP vector's length prefix and exception table, a delta-for miniblock's
/// bit-width header, a Pco page. See [`encoded_size_estimate`].
const ENCODED_SIZE_MARGIN_FLOOR: usize = 64;

/// The columns a rebuild would encode, before anything is committed to the chunk.
struct Rebuild {
    timestamps: Vec<Timestamp>,
    values: Vec<f64>,
}

/// Pulls the next sample from the two columns, which have to run out together.
fn next_compressed_sample<TI, VI>(
    timestamps: &mut TI,
    values: &mut VI,
    decoded_count: &mut usize,
) -> TsdbResult<Option<Sample>>
where
    TI: Iterator<Item = Timestamp>,
    VI: Iterator<Item = f64>,
{
    match (timestamps.next(), values.next()) {
        (Some(timestamp), Some(value)) => {
            *decoded_count = decoded_count
                .checked_add(1)
                .ok_or(TsdbError::ChunkDecoding)?;
            Ok(Some(Sample::new(timestamp, value)))
        }
        (None, None) => Ok(None),
        _ => Err(TsdbError::ChunkDecoding),
    }
}

fn push_ordered_sample(
    timestamps: &mut Vec<Timestamp>,
    values: &mut Vec<f64>,
    sample: Sample,
) -> TsdbResult<()> {
    if timestamps
        .last()
        .is_some_and(|previous| sample.timestamp <= *previous)
    {
        return Err(TsdbError::ChunkEncoding);
    }
    timestamps.push(sample.timestamp);
    values.push(sample.value);
    Ok(())
}

/// The stateful read-side iterator that merges compressed arrays with the OOO map
pub(crate) struct MergeSortIterator<'a, I: Iterator<Item = Sample> + 'a> {
    block_iter: std::iter::Peekable<I>,
    delta_iter: std::iter::Peekable<std::slice::Iter<'a, (i64, DeltaOp)>>,
}

impl<'a, I: Iterator<Item = Sample> + 'a> MergeSortIterator<'a, I> {
    fn new(block_iter: I, delta_map: &'a [(i64, DeltaOp)]) -> Self {
        Self {
            block_iter: block_iter.peekable(),
            delta_iter: delta_map.iter().peekable(),
        }
    }
}

impl<'a, I: Iterator<Item = Sample> + 'a> Iterator for MergeSortIterator<'a, I> {
    type Item = Sample;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match (self.block_iter.peek(), self.delta_iter.peek()) {
                (Some(sample), Some((timestamp, _))) if sample.timestamp < *timestamp => {
                    return self.block_iter.next();
                }
                (Some(sample), Some((timestamp, _))) if sample.timestamp == *timestamp => {
                    self.block_iter.next();
                }
                (Some(_), None) => return self.block_iter.next(),
                (None, None) => return None,
                _ => {}
            }

            if let Some((timestamp, operation)) = self.delta_iter.next() {
                match operation {
                    DeltaOp::Update(value) => {
                        return Some(Sample {
                            timestamp: *timestamp,
                            value: *value,
                        });
                    }
                    DeltaOp::Tombstone => continue,
                }
            }
        }
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    pub fn range_iter(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        Ok(self
            .iter()?
            .skip_while(move |sample| sample.timestamp < start)
            .take_while(move |sample| sample.timestamp <= end))
    }

    pub fn memory_usage(&self) -> usize {
        size_of::<Self>() + self.heap_size()
    }

    pub fn compression_ratio(&self) -> f64 {
        let compressed_size = self.data_size();
        if self.is_empty() || compressed_size == 0 {
            return 0.0;
        }
        (self.len() * SAMPLE_SIZE) as f64 / compressed_size as f64
    }

    pub fn remaining_capacity(&self) -> usize {
        self.max_size.saturating_sub(self.data_size())
    }

    pub fn remaining_samples(&self) -> usize {
        if self.is_empty() {
            return 0;
        }
        self.remaining_capacity() / self.bytes_per_sample()
    }

    /// Lowers the budget to `max`. A block chunk has no allocation cap tied to it.
    pub(crate) fn clamp_max_size(&mut self, max: usize) {
        self.max_size = max;
    }

    /// The XOR chunks' `check_write_limits`: at most [`MAX_LOADED_CHUNK_BYTES`] of encoded
    /// columns plus buffer, and a non-negative first timestamp. O(1).
    pub(crate) fn check_write_limits(&self) -> Result<(), String> {
        let bytes = self.data_size();
        if bytes > MAX_LOADED_CHUNK_BYTES {
            return Err(format!(
                "{bytes}-byte block exceeds the {MAX_LOADED_CHUNK_BYTES}-byte chunk limit"
            ));
        }
        match self.first_timestamp_opt() {
            Some(first) if first < 0 => Err(format!("negative first timestamp {first}")),
            _ => Ok(()),
        }
    }

    /// Decodes the block and requires the header to describe it: `compressed_len` samples with
    /// non-negative, strictly increasing timestamps, the stored first/last timestamp and last
    /// value, a strictly increasing buffer, and `shadowed_count` buffer entries landing on block
    /// timestamps. Costs a decode of both columns, so the loader runs it only for a foreign
    /// payload.
    pub(crate) fn verify_stream(&self) -> Result<(), String> {
        let decoded: Vec<Sample> = if self.compressed_len == 0 {
            Vec::new()
        } else {
            self.compressed_iter()
                .map_err(|e| format!("undecodable block: {e}"))?
                .collect()
        };
        if decoded.len() != self.compressed_len {
            return Err(format!(
                "block decodes {} samples, header says {}",
                decoded.len(),
                self.compressed_len
            ));
        }
        check_ascending(decoded.iter().map(|s| s.timestamp))?;
        let first = decoded.first().map(|s| s.timestamp);
        let last = decoded.last();
        if first != self.compressed_first_timestamp
            || last.map(|s| s.timestamp) != self.compressed_last_timestamp
            || last.map(|s| s.value.to_bits()) != self.compressed_last_value.map(f64::to_bits)
        {
            return Err("header disagrees with the encoded samples".to_owned());
        }
        check_ascending(self.buffer.iter().map(|(timestamp, _)| *timestamp))?;
        let shadowed = self
            .count_shadowed(&self.buffer)
            .map_err(|e| format!("undecodable block: {e}"))?;
        if shadowed != self.shadowed_count {
            return Err(format!(
                "{shadowed} buffered writes shadow the block, header says {}",
                self.shadowed_count
            ));
        }
        Ok(())
    }
}

/// Requires non-negative, strictly increasing timestamps.
fn check_ascending(timestamps: impl Iterator<Item = Timestamp>) -> Result<(), String> {
    let mut prev: Option<Timestamp> = None;
    for timestamp in timestamps {
        if timestamp < 0 {
            return Err(format!("negative timestamp {timestamp}"));
        }
        if let Some(p) = prev
            && timestamp <= p
        {
            return Err(format!("timestamp {timestamp} does not follow {p}"));
        }
        prev = Some(timestamp);
    }
    Ok(())
}

#[cfg(test)]
mod test_support {
    //! Fixtures shared by this module's tests and [`super::merge`]'s.

    use super::BlockChunk;
    use crate::common::Sample;
    use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
    use crate::series::chunks::block::test_codecs::{
        PagedDoubleCodec, RawDoubleCodec, RawTimestampCodec,
    };
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    /// A short series with room either side of it, so a test can write above, below, and
    /// on top of what the block holds.
    pub(super) const SERIES: [Sample; 4] = [
        Sample {
            timestamp: 10,
            value: 1.0,
        },
        Sample {
            timestamp: 20,
            value: 2.0,
        },
        Sample {
            timestamp: 30,
            value: 3.0,
        },
        Sample {
            timestamp: 40,
            value: 4.0,
        },
    ];

    /// Long enough that a per-sample walk of the block would cost visibly more than a
    /// single one.
    pub(super) const PAGED_SERIES: usize = 200;

    /// A chunk holding `samples` with nothing left in the append buffer.
    ///
    /// The buffer is sized well past what these tests write, so a flush only happens where
    /// a test asks for one.
    pub(super) fn flushed(samples: &[Sample]) -> BlockChunk<RawDoubleCodec, 16> {
        let mut chunk = BlockChunk::<RawDoubleCodec, 16>::new();
        for sample in samples {
            chunk.add_sample_inner(*sample).unwrap();
        }
        chunk.flush().unwrap();
        chunk
    }

    /// A chunk whose value column reports how much of itself a read decoded.
    pub(super) fn paged_chunk(
        decoded: &Arc<AtomicUsize>,
        page: usize,
    ) -> BlockChunk<PagedDoubleCodec, 512, RawTimestampCodec> {
        BlockChunk::with_codecs(
            PagedDoubleCodec::new(page, Arc::clone(decoded)),
            RawTimestampCodec,
            DEFAULT_CHUNK_SIZE_BYTES,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{PAGED_SERIES, SERIES, flushed, paged_chunk};
    use super::{BlockChunk, DeltaOp};
    use crate::common::{Sample, Timestamp};
    use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
    use crate::error::TsdbError;
    use crate::series::DuplicatePolicy;
    use crate::series::chunks::ChunkOps;
    use crate::series::chunks::block::delta_for_codec::DeltaForCodec;
    use crate::series::chunks::block::test_codecs::{
        PagedDoubleCodec, RawDoubleCodec, RawTimestampCodec,
    };
    use crate::series::chunks::block::types::DoubleCodec;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn double_codec_iterator_validates_and_decodes_its_buffer() {
        let codec = RawDoubleCodec;
        let values = [-0.0, f64::from_bits(0x7ff8_0000_0000_0042)];
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();

        let decoded = codec
            .iter(&encoded)
            .unwrap()
            .map(f64::to_bits)
            .collect::<Vec<_>>();
        assert_eq!(decoded, values.map(f64::to_bits));
        assert!(codec.iter(&encoded[..encoded.len() - 1]).is_err());
    }

    #[test]
    fn reading_a_prefix_does_not_decode_the_whole_value_column() {
        const SAMPLES: usize = 1000;
        const PAGE: usize = 16;

        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = BlockChunk::<PagedDoubleCodec, 8, RawTimestampCodec>::with_codecs(
            PagedDoubleCodec::new(PAGE, Arc::clone(&decoded)),
            RawTimestampCodec,
            DEFAULT_CHUNK_SIZE_BYTES,
        );
        for index in 0..SAMPLES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        // Encoding walked the column; the question is what a *read* costs from here.
        decoded.store(0, Ordering::Relaxed);
        let prefix = chunk.iter().unwrap().take(3).collect::<Vec<_>>();

        assert_eq!(
            prefix,
            [
                Sample::new(0, 0.0),
                Sample::new(10, 1.0),
                Sample::new(20, 2.0)
            ]
        );
        assert!(
            decoded.load(Ordering::Relaxed) <= 2 * PAGE,
            "reading 3 samples decoded {} of {SAMPLES} values",
            decoded.load(Ordering::Relaxed)
        );

        // And a full read still yields everything exactly once.
        decoded.store(0, Ordering::Relaxed);
        assert_eq!(chunk.iter().unwrap().count(), SAMPLES);
        assert_eq!(decoded.load(Ordering::Relaxed), SAMPLES);
    }

    #[test]
    fn an_upsert_onto_the_block_decodes_the_value_column_once() {
        const SAMPLES: usize = 200;
        const PAGE: usize = 16;

        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = BlockChunk::<PagedDoubleCodec, 8, RawTimestampCodec>::with_codecs(
            PagedDoubleCodec::new(PAGE, Arc::clone(&decoded)),
            RawTimestampCodec,
            DEFAULT_CHUNK_SIZE_BYTES,
        );
        for index in 0..SAMPLES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        // Encoding walked the column; the question is what the write costs from here.
        decoded.store(0, Ordering::Relaxed);
        chunk
            .upsert_sample_inner(Sample::new(500, 1.0), DuplicatePolicy::Sum)
            .unwrap();

        // `Sum` has to read the sample underneath, and reading it is the same walk that
        // rebuilds the block around it - so the column is decoded once, not twice.
        let walks = decoded.load(Ordering::Relaxed);
        assert!(
            walks <= SAMPLES + PAGE,
            "one upsert decoded {walks} of {SAMPLES} values"
        );
        assert_eq!(chunk.len(), SAMPLES);
        assert_eq!(chunk.get_range(500, 500).unwrap(), [Sample::new(500, 51.0)]);
    }

    /// A rejected write must leave the block untouched, and not pay to re-encode it -
    /// which a pending write still sitting in the buffer afterwards is what shows.
    #[test]
    fn an_upsert_the_policy_blocks_leaves_the_chunk_alone() {
        let mut chunk = flushed(&SERIES);
        chunk.add_sample_inner(Sample::new(1_000, 7.0)).unwrap();
        let encoded_timestamps = chunk.encoded_timestamps.clone();
        let encoded_values = chunk.encoded_values.clone();
        let buffer = chunk.buffer.clone();

        let error = chunk
            .upsert_sample_inner(SERIES[1], DuplicatePolicy::Block)
            .unwrap_err();

        assert!(matches!(error, TsdbError::DuplicateSample(_)));
        assert_eq!(chunk.encoded_timestamps, encoded_timestamps);
        assert_eq!(chunk.encoded_values, encoded_values);
        assert_eq!(chunk.buffer, buffer);
    }

    /// A flush moves the append buffer out to fold it in. It has to come back, or every
    /// flush cycle regrows the same allocation from nothing.
    #[test]
    fn flush_hands_the_append_buffer_its_allocation_back() {
        const BUFFER: usize = 16;
        let mut chunk = BlockChunk::<RawDoubleCodec, BUFFER, RawTimestampCodec>::default();
        for index in 0..BUFFER as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        assert!(chunk.buffer.is_empty());
        assert!(
            chunk.buffer.capacity() >= BUFFER,
            "flush left the buffer with capacity {} of {BUFFER}",
            chunk.buffer.capacity()
        );
    }

    /// The append buffer is reserved for the smaller of its two bounds, so a chunk too
    /// small to reach the entry count does not hold slots it can never fill.
    #[test]
    fn the_append_buffer_is_reserved_for_what_the_budget_can_reach() {
        const BUFFER: usize = 512;
        let entry = size_of::<(Timestamp, DeltaOp)>();

        // A small budget: the quarter share admits far fewer entries than the constant, so
        // the share is what the reservation follows.
        let small = BlockChunk::<RawDoubleCodec, BUFFER, RawTimestampCodec>::with_max_size(1024);
        let admitted = 1024 / 4 / entry + 1;
        assert!(admitted < BUFFER, "the small budget must be share-bound");
        assert_eq!(small.buffer.capacity(), admitted);
        assert!(
            small.memory_usage() < 1024,
            "an empty 1 KiB chunk holds {} bytes, more than the budget it respects",
            small.memory_usage()
        );

        // A large budget: the share admits more than the constant, so the constant binds
        // and the chunk reserves all of it.
        let large = BlockChunk::<RawDoubleCodec, BUFFER, RawTimestampCodec>::with_max_size(1 << 20);
        assert_eq!(large.buffer.capacity(), BUFFER);
    }

    /// Reserving less must not change *when* a write folds in - only how much the chunk
    /// reserved up front. A budget that admits fewer entries than the constant still
    /// buffers and flushes on the share, and still reads back everything written.
    ///
    /// The write goes through [`ChunkOps::add_sample`] rather than the inner method
    /// because the share rule lives in that layer; the inner path knows only the entry
    /// count. That split is also why the reservation is a hint: an internal caller can
    /// legitimately push past the share, and the `Vec` grows for it.
    #[test]
    fn a_share_bound_chunk_still_buffers_and_flushes_correctly() {
        const BUFFER: usize = 512;
        const BUDGET: usize = 4096;
        let entry = size_of::<(Timestamp, DeltaOp)>();
        let mut chunk =
            BlockChunk::<RawDoubleCodec, BUFFER, RawTimestampCodec>::with_max_size(BUDGET);
        assert!(
            chunk.buffer.capacity() < BUFFER,
            "this budget must be share-bound for the test to mean anything"
        );

        let samples = (0..400)
            .map(|index| Sample::new((index as i64 + 1) * 10, index as f64))
            .collect::<Vec<_>>();
        for sample in &samples {
            ChunkOps::add_sample(&mut chunk, sample).unwrap();
            // One entry may sit above the share: the rule folds in once it is exceeded.
            assert!(
                chunk.buffered_size() <= BUDGET / 4 + entry,
                "buffer grew past its share: {} bytes",
                chunk.buffered_size()
            );
        }
        assert!(chunk.encoded_len() > 0, "nothing was ever folded in");
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples);
    }

    /// The encoded columns are grown from nothing only before the first encode; after that
    /// the previous encode says how much to reserve, so a codec that writes as it goes
    /// stops doubling its way up and leaving the overshoot in the chunk.
    ///
    /// [`DeltaForCodec`] is the production timestamp codec and writes a miniblock at a
    /// time, which is the shape that pays for this; a codec that emits its column in one
    /// `extend_from_slice` reserves exactly either way and would show nothing.
    #[test]
    fn a_rebuild_reserves_its_encoded_columns_from_the_previous_encode() {
        const SAMPLES: i64 = 400;
        // Jittered gaps, so the column is a few hundred bytes rather than the handful a
        // constant cadence collapses to - the reservation has to matter to be observable.
        let timestamp = |index: i64| index * 1000 + (index * 7919) % 617;
        let mut chunk = BlockChunk::<RawDoubleCodec, 8, DeltaForCodec>::default();
        for index in 0..SAMPLES {
            chunk
                .add_sample_inner(Sample::new(timestamp(index), index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        chunk
            .add_sample_inner(Sample::new(timestamp(SAMPLES), 1.0))
            .unwrap();
        chunk.flush().unwrap();

        let (len, capacity) = (
            chunk.encoded_timestamps.len(),
            chunk.encoded_timestamps.capacity(),
        );
        assert!(
            len > 128,
            "the column has to be big enough to matter: {len}"
        );
        assert!(
            capacity <= len + len / 8,
            "timestamp column holds {len} bytes in capacity {capacity}"
        );
        assert_eq!(chunk.len(), SAMPLES as usize + 1);
    }

    #[test]
    fn the_encoded_size_estimate_scales_with_the_sample_count() {
        use super::{ENCODED_SIZE_MARGIN_FLOOR as FLOOR, encoded_size_estimate as estimate};

        // Nothing encoded yet, so nothing to go on - and no margin on nothing.
        assert_eq!(estimate(0, 0, 100), 0);
        assert_eq!(estimate(0, 10, 100), 0);
        assert_eq!(estimate(80, 0, 100), 0);

        // The same column again costs what it cost last time, plus the margin floor:
        // a thirty-second of 800 is under 64 bytes, so the floor is what applies.
        assert_eq!(estimate(800, 100, 100), 800 + FLOOR);
        // A flush folds a few writes in, and the estimate follows them up.
        assert_eq!(estimate(800, 100, 110), 880 + FLOOR);
        // A removal shrinks it back down; the estimate rounds up rather than short.
        assert_eq!(estimate(800, 100, 51), 408 + FLOOR);
        assert_eq!(estimate(10, 3, 1), 4 + FLOOR);

        // Past 2 KiB the fractional margin overtakes the floor.
        assert_eq!(estimate(64_000, 1_000, 1_000), 64_000 + 2_000);
        assert_eq!(estimate(64_000, 1_000, 1_010), 64_640 + 2_020);

        // A product that overruns a `usize` falls back rather than wrapping into a
        // reservation the allocator would choke on, and the margin saturates on top.
        assert_eq!(estimate(usize::MAX, 1, usize::MAX), usize::MAX);
    }

    /// The reservation has to hold under the production codecs, not just a raw one: the
    /// value codecs' per-block overhead is what makes the proportional figure land short
    /// about half the time, and a one-byte shortfall doubles the column. This drives the
    /// two block encodings through the same fill the compression report uses and checks
    /// that no rebuild leaves either column with more than an eighth of slack.
    #[test]
    fn a_rebuild_never_doubles_a_column_under_the_production_codecs() {
        use crate::series::chunks::alp::AlpChunk;
        use crate::series::chunks::pco::PcoChunk;
        use crate::tests::generators::{
            DATASET_SAMPLES, DatasetKey, DatasetRegistry, TimestampModel, ValueWorkload,
        };

        fn fill<D, const N: usize>(chunk: &mut BlockChunk<D, N, DeltaForCodec>, name: &str)
        where
            D: DoubleCodec + Default,
        {
            let registry = DatasetRegistry::with_samples(DATASET_SAMPLES);
            let data = registry.dataset(DatasetKey::new(
                ValueWorkload::Drift,
                TimestampModel::Jitter,
            ));
            let mut rebuilds = 0;
            let mut last_len = 0;
            for sample in data {
                if chunk.is_full() {
                    break;
                }
                chunk.add_sample(sample).unwrap();
                if chunk.compressed_len == last_len {
                    continue;
                }
                last_len = chunk.compressed_len;
                rebuilds += 1;
                for (column, bytes) in [
                    ("timestamps", &chunk.encoded_timestamps),
                    ("values", &chunk.encoded_values),
                ] {
                    let (len, capacity) = (bytes.len(), bytes.capacity());
                    assert!(
                        capacity <= len + len / 8 + super::ENCODED_SIZE_MARGIN_FLOOR,
                        "{name} rebuild {rebuilds}: {column} column holds {len} bytes in \
                         capacity {capacity}"
                    );
                }
            }
            assert!(
                rebuilds > 10,
                "{name}: only {rebuilds} rebuilds - the fill has to exercise the estimate"
            );
        }

        fill(&mut AlpChunk::with_max_size(64 * 1024), "alp");
        fill(&mut PcoChunk::with_max_size(64 * 1024), "pco");
    }

    #[test]
    fn supports_a_custom_timestamp_codec() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2, RawTimestampCodec>::default();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn flushes_at_the_configured_sample_count() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        assert_eq!(chunk.buffered_len(), 1);
        assert_eq!(chunk.encoded_len(), 0);

        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();
        assert_eq!(chunk.buffered_len(), 0);
        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    /// `Block` refuses a duplicate whatever is stored, so settling one is a
    /// timestamp-column question: the value column is never opened, and the block is
    /// left exactly as it stands.
    #[test]
    fn a_blocked_duplicate_never_decodes_the_value_column() {
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = paged_chunk(&decoded, 16);
        for index in 0..PAGED_SERIES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        // Encoding walked the column; the question is what the collision costs from here.
        decoded.store(0, Ordering::Relaxed);
        let encoded = chunk.encoded_values().to_vec();
        let before = chunk.len();

        let error = chunk
            .upsert_sample_inner(Sample::new(40, -1.0), DuplicatePolicy::Block)
            .expect_err("BLOCK must refuse a duplicate");

        assert!(matches!(error, TsdbError::DuplicateSample(_)));
        assert_eq!(
            decoded.load(Ordering::Relaxed),
            0,
            "BLOCK rejects whatever is stored, so no stored value is worth decoding"
        );
        assert_eq!(
            chunk.encoded_values(),
            encoded,
            "a refusal must not re-encode"
        );
        assert_eq!(chunk.len(), before);
        assert_eq!(chunk.samples().unwrap()[4], Sample::new(40, 4.0));
    }

    /// The same for a `Block` write into a gap: nothing is stored at that timestamp, so
    /// the refusal never fires and the write is simply buffered.
    #[test]
    fn a_blocked_gap_insert_never_decodes_the_value_column() {
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = paged_chunk(&decoded, 16);
        for index in 0..PAGED_SERIES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        decoded.store(0, Ordering::Relaxed);
        let encoded = chunk.encoded_values().to_vec();

        // 45 sits between the block's 40 and 50.
        chunk
            .upsert_sample_inner(Sample::new(45, 99.0), DuplicatePolicy::Block)
            .unwrap();

        assert_eq!(
            decoded.load(Ordering::Relaxed),
            0,
            "a gap insert has nothing underneath it to decode"
        );
        assert_eq!(
            chunk.encoded_values(),
            encoded,
            "a gap insert must not re-encode the block"
        );
        assert_eq!(chunk.len(), PAGED_SERIES + 1);
        assert_eq!(chunk.samples().unwrap()[5], Sample::new(45, 99.0));
    }

    /// A policy that folds the two values together has to read the stored one, but
    /// reading it is all it has to do: the resolution lands in the buffer, over the
    /// sample it resolved against, and the columns stay as they were.
    #[test]
    fn a_value_resolving_policy_reads_the_block_but_does_not_re_encode() {
        for (policy, expected) in [
            (DuplicatePolicy::Min, 4.0),
            (DuplicatePolicy::Max, 10.0),
            (DuplicatePolicy::Sum, 14.0),
        ] {
            let decoded = Arc::new(AtomicUsize::new(0));
            let mut chunk = paged_chunk(&decoded, 16);
            for index in 0..PAGED_SERIES as i64 {
                chunk
                    .add_sample_inner(Sample::new(index * 10, index as f64))
                    .unwrap();
            }
            chunk.flush().unwrap();

            let encoded = chunk.encoded_values().to_vec();
            let before = chunk.len();
            chunk
                .upsert_sample_inner(Sample::new(40, 10.0), policy)
                .unwrap();

            assert_eq!(
                chunk.encoded_values(),
                encoded,
                "{policy:?} must not re-encode the block"
            );
            assert_eq!(chunk.len(), before, "{policy:?} must not change the count");
            assert_eq!(
                chunk.samples().unwrap()[4],
                Sample::new(40, expected),
                "{policy:?} resolved wrongly"
            );
            assert_eq!(chunk.iter().unwrap().count(), before);
        }
    }

    /// Reading the stored value stops at the write, so a collision near the front of a
    /// long block does not pay for the back of it.
    #[test]
    fn resolving_decodes_only_as_far_as_the_write() {
        const PAGE: usize = 8;
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = paged_chunk(&decoded, PAGE);
        for index in 0..PAGED_SERIES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        decoded.store(0, Ordering::Relaxed);
        chunk
            .upsert_sample_inner(Sample::new(30, 100.0), DuplicatePolicy::Max)
            .unwrap();

        let decoded_values = decoded.load(Ordering::Relaxed);
        assert!(
            decoded_values <= 2 * PAGE,
            "resolving at the 4th sample decoded {decoded_values} values of {PAGED_SERIES}"
        );
    }

    /// A resolution that lands back on the stored value changes nothing a reader can
    /// see, so it must not spend a buffer slot bringing the next flush forward.
    #[test]
    fn a_no_op_resolution_does_not_buffer() {
        let mut chunk = flushed(&SERIES);
        let buffered = chunk.buffered_len();
        let encoded = chunk.encoded_values().to_vec();

        // KEEP_FIRST keeps what is stored, so this is a no-op by construction.
        chunk
            .upsert_sample_inner(
                Sample::new(SERIES[1].timestamp, 99.0),
                DuplicatePolicy::KeepFirst,
            )
            .unwrap();

        assert_eq!(chunk.buffered_len(), buffered, "a no-op must not buffer");
        assert_eq!(chunk.encoded_values(), encoded);
        assert_eq!(chunk.samples().unwrap(), SERIES);
    }

    /// A write into a gap inside the block's range is an ordinary insert that happens to
    /// be out of order: there is no sample under it to resolve against, so it waits in
    /// the buffer like any other pending write and the encoded columns are not touched.
    #[test]
    fn late_insert_into_a_gap_is_buffered_not_recompressed() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 3>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(30, 3.0)).unwrap();
        chunk.add_sample_inner(Sample::new(40, 4.0)).unwrap();
        chunk.add_sample_inner(Sample::new(50, 5.0)).unwrap();

        assert_eq!(chunk.buffered_len(), 1);
        let encoded = chunk.encoded_values().to_vec();

        // 20 falls between the block's 10 and 30, inside its range but on no sample.
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        assert_eq!(chunk.buffered_len(), 2, "the late write should be buffered");
        assert_eq!(
            chunk.encoded_values(),
            encoded,
            "a gap insert must not re-encode the block"
        );
        assert_eq!(
            chunk.iter().unwrap().collect::<Vec<_>>(),
            [
                Sample::new(10, 1.0),
                Sample::new(20, 2.0),
                Sample::new(30, 3.0),
                Sample::new(40, 4.0),
                Sample::new(50, 5.0),
            ]
        );
        assert_eq!(chunk.len(), 5);
    }

    #[test]
    fn recompression_applies_tombstones_and_appends() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        assert!(chunk.delete_sample(10).unwrap());
        chunk.add_sample_inner(Sample::new(30, 3.0)).unwrap();

        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(20, 2.0), Sample::new(30, 3.0)]
        );
    }

    #[test]
    fn remove_range_recompresses_compressed_and_buffered_samples() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();
        chunk.add_sample_inner(Sample::new(30, 3.0)).unwrap();

        // 10 and 20 are encoded; 30 is still an append-buffer entry.
        assert_eq!(chunk.compressed_len, 2);
        assert_eq!(chunk.buffered_len(), 1);

        assert_eq!(chunk.remove_range(10, 20).unwrap(), 2);
        assert_eq!(chunk.buffered_len(), 0);
        assert_eq!(chunk.compressed_len, 1);
        assert_eq!(chunk.samples().unwrap(), [Sample::new(30, 3.0)]);
    }

    #[test]
    fn recompression_rejects_mismatched_compressed_columns() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();
        chunk.encoded_values.truncate(size_of::<f64>());

        assert!(
            chunk
                .recompress_with(&[(30, DeltaOp::Update(3.0))])
                .is_err()
        );
    }

    #[test]
    fn a_buffered_write_on_the_last_timestamp_reports_its_own_value() {
        let mut chunk = flushed(&SERIES);

        chunk
            .upsert_sample_inner(Sample::new(40, 99.0), DuplicatePolicy::KeepLast)
            .unwrap();

        assert_eq!(chunk.buffered_len(), 1);
        assert_eq!(chunk.last_timestamp(), 40);
        assert_eq!(chunk.last_value(), 99.0);
        assert_eq!(chunk.len(), SERIES.len());
    }

    #[test]
    fn an_update_resolves_against_the_buffered_value_not_the_compressed_value() {
        let mut chunk = flushed(&SERIES);

        chunk
            .upsert_sample_inner(Sample::new(20, 100.0), DuplicatePolicy::KeepLast)
            .unwrap();
        chunk
            .upsert_sample_inner(Sample::new(20, 3.0), DuplicatePolicy::Sum)
            .unwrap();

        assert_eq!(chunk.buffered_len(), 1);
        assert_eq!(chunk.get_range(20, 20).unwrap(), [Sample::new(20, 103.0)]);
    }

    #[test]
    fn iteration_preserves_float_bits_across_a_flush() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, -0.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, f64::NAN)).unwrap();
        chunk
            .add_sample_inner(Sample::new(30, f64::INFINITY))
            .unwrap();

        let values = chunk
            .iter()
            .unwrap()
            .map(|sample| sample.value.to_bits())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                (-0.0f64).to_bits(),
                f64::NAN.to_bits(),
                f64::INFINITY.to_bits()
            ]
        );
    }
}
