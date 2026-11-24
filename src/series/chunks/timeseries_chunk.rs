use crate::common::rdb::{rdb_load_u8, rdb_save_u8};
use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::error_consts;
use crate::iterators::SampleIter;
use crate::series::chunks::alp::AlpChunk;
use crate::series::chunks::chimp::ChimpChunk;
use crate::series::chunks::pco::PcoChunk;
use crate::series::{
    DuplicatePolicy, SPLIT_SLACK_DIVISOR, SampleAddResult,
    chunks::{Chunk, ChunkEncoding, ChunkOps, GorillaChunk, UncompressedChunk},
};
use core::mem::size_of;
use enum_dispatch::enum_dispatch;
use get_size2::GetSize;
use std::cmp::Ordering;
use valkey_module::digest::Digest;
use valkey_module::{RedisModuleIO, ValkeyResult};

#[derive(Debug, Clone, Hash, PartialEq, GetSize)]
#[enum_dispatch(ChunkOps)]
pub enum TimeSeriesChunk {
    Uncompressed(UncompressedChunk),
    Gorilla(GorillaChunk),
    Chimp(ChimpChunk),
    Pco(PcoChunk),
    Alp(AlpChunk),
}

impl TimeSeriesChunk {
    /// Every stored sample, in order, or the decode error that stops the read: unlike
    /// `iter()`/`get_range`, which end early, for rewrites that must refuse a partial read.
    pub(crate) fn decode_all(&self) -> TsdbResult<Vec<Sample>> {
        match self {
            TimeSeriesChunk::Uncompressed(chunk) => Ok(chunk.samples.clone()),
            TimeSeriesChunk::Gorilla(chunk) => chunk.decode_all(),
            TimeSeriesChunk::Chimp(chunk) => chunk.decode_all(),
            TimeSeriesChunk::Pco(chunk) => chunk.decode_all(),
            TimeSeriesChunk::Alp(chunk) => chunk.decode_all(),
        }
    }

    pub fn new(compression: ChunkEncoding, chunk_size: usize) -> Self {
        use TimeSeriesChunk::*;
        match compression {
            ChunkEncoding::Uncompressed => {
                let chunk = UncompressedChunk::with_max_size(chunk_size);
                Uncompressed(chunk)
            }
            ChunkEncoding::Gorilla => {
                let chunk = GorillaChunk::with_max_size(chunk_size);
                Gorilla(chunk)
            }
            ChunkEncoding::Chimp => Chimp(ChimpChunk::with_max_size(chunk_size)),
            ChunkEncoding::Pco => Pco(PcoChunk::with_max_size(chunk_size)),
            ChunkEncoding::Alp => Alp(AlpChunk::with_max_size(chunk_size)),
        }
    }

    pub fn get_encoding(&self) -> ChunkEncoding {
        match self {
            TimeSeriesChunk::Uncompressed(_) => ChunkEncoding::Uncompressed,
            TimeSeriesChunk::Gorilla(_) => ChunkEncoding::Gorilla,
            TimeSeriesChunk::Chimp(_) => ChunkEncoding::Chimp,
            TimeSeriesChunk::Pco(_) => ChunkEncoding::Pco,
            TimeSeriesChunk::Alp(_) => ChunkEncoding::Alp,
        }
    }

    pub fn utilization(&self) -> f64 {
        let total = self.max_size();
        if total == 0 {
            return 0.0;
        }
        self.size() as f64 / total as f64
    }

    /// Get an estimate of the remaining capacity in the number of samples.
    ///
    /// **Accuracy note:** For compressed encodings, this estimate relies on
    /// `bytes_per_sample()`, which is an amortized ratio of `data_size() / len()`.
    /// The estimate is unreliable when the chunk contains fewer than
    /// [`MIN_SAMPLES_FOR_BPS_ESTIMATE`](super::MIN_SAMPLES_FOR_BPS_ESTIMATE) samples
    /// (header overhead dominates); in that case `bytes_per_sample()` falls back to
    /// a conservative constant (`SAMPLE_SIZE / 2`). Callers that use this for
    /// pre-allocation should treat the result as a rough upper bound, not an exact count.
    pub fn estimate_remaining_sample_capacity(&self) -> usize {
        let used = self.size();
        let total = self.max_size();
        if used >= total {
            return 0;
        }
        let remaining = total - used;
        let bytes_per_sample = self.bytes_per_sample();
        if bytes_per_sample == 0 {
            return 0;
        }
        remaining / bytes_per_sample
    }

    pub fn is_timestamp_in_range(&self, ts: Timestamp) -> bool {
        !self.is_empty() && ts >= self.first_timestamp() && ts <= self.last_timestamp()
    }

    pub fn is_contained_by_range(&self, start_ts: Timestamp, end_ts: Timestamp) -> bool {
        !self.is_empty() && self.first_timestamp() >= start_ts && self.last_timestamp() <= end_ts
    }

    pub fn overlaps(&self, start_time: i64, end_time: i64) -> bool {
        !self.is_empty()
            && self.first_timestamp() <= end_time
            && self.last_timestamp() >= start_time
    }

    pub fn has_samples_in_range(&self, start_time: Timestamp, end_time: Timestamp) -> bool {
        if self.is_empty() || !self.overlaps(start_time, end_time) {
            return false;
        }

        if self.range_iter(start_time, end_time).next().is_some() {
            return true;
        }

        false
    }

    // NOTE! this function assumes that timestamps are sorted ascending and de-duped
    pub fn samples_by_timestamps(&self, timestamps: &[Timestamp]) -> TsdbResult<Vec<Sample>> {
        if let TimeSeriesChunk::Uncompressed(c) = self {
            return c.samples_by_timestamps(timestamps);
        }
        if self.len() == 0 || timestamps.is_empty() {
            return Ok(vec![]);
        }

        let mut samples = Vec::with_capacity(timestamps.len());

        let first_ts = timestamps[0];
        let mut index: usize = 0;

        let first_timestamp = first_ts.max(self.first_timestamp());
        let last_timestamp = timestamps[timestamps.len() - 1].min(self.last_timestamp());

        for sample in self.range_iter(first_timestamp, last_timestamp) {
            if index >= timestamps.len() {
                break;
            }
            let mut first_ts = timestamps[index];
            match sample.timestamp.cmp(&first_ts) {
                Ordering::Less => continue,
                Ordering::Equal => {
                    samples.push(sample);
                    index += 1;
                }
                Ordering::Greater => {
                    // Advance the index while ensuring we don't go out of bounds.
                    // Use a flag to avoid pushing the same sample twice (when we break out of the loop
                    // after a match and then perform the post-loop equality check).
                    let mut matched = false;
                    while index + 1 < timestamps.len() && first_ts < sample.timestamp {
                        index += 1;
                        first_ts = timestamps[index];
                        if first_ts == sample.timestamp {
                            samples.push(sample);
                            index += 1;
                            matched = true;
                            break;
                        }
                    }
                    // If we reached the last timestamp (or didn't match in the loop), check equality once more
                    // without advancing past bounds. Only push if we haven't already matched above.
                    if !matched && index < timestamps.len() && first_ts == sample.timestamp {
                        samples.push(sample);
                        index += 1;
                    }
                }
            }
        }

        Ok(samples)
    }

    pub fn memory_usage(&self) -> usize {
        size_of::<Self>() + self.get_heap_size()
    }

    /// Whether this chunk is big enough that a split should halve it: the one split rule, for
    /// an upsert's pre-check and for the post-check after a merge or an upsert. "Full" is not
    /// the test: a chunk completed by appends sits just under its size limit, and the next
    /// append seals it and starts a new chunk — halving it later would re-encode every sample
    /// it holds only to leave two half-empty chunks, once per chunk-full of appends. Only a
    /// chunk grown past `max_size + max_size / SPLIT_SLACK_DIVISOR` is split, which only merges
    /// into existing chunks and upserts reach: bulk ingest fills new chunks up to `is_full`, as
    /// appends do (see `bulk_add`). Bytes alone decide: an uncompressed chunk's `is_full`
    /// counts samples against a capacity the RDB loader raises to the loaded count, so testing
    /// it left the halves of an oversized loaded chunk unsplit and still over
    /// `MAX_LOADED_CHUNK_BYTES`. See the `# Capacity` section on [`ChunkOps`].
    pub fn should_split(&self) -> bool {
        let max = self.max_size();
        // A single sample cannot be split, however small the budget.
        self.len() > 1 && self.size() > max + max / SPLIT_SLACK_DIVISOR
    }

    pub(crate) fn upsert(
        &mut self,
        sample: Sample,
        policy: DuplicatePolicy,
    ) -> (bool, SampleAddResult) {
        match self.upsert_sample(sample, policy) {
            Ok(inserted) => (inserted, SampleAddResult::Ok(sample)),
            Err(TsdbError::DuplicateSample(_)) => (false, SampleAddResult::Duplicate),
            Err(_) => (
                false,
                SampleAddResult::Error(error_consts::CANNOT_ADD_SAMPLE),
            ),
        }
    }

    pub fn last_sample(&self) -> Option<Sample> {
        if self.is_empty() {
            None
        } else {
            Some(Sample {
                timestamp: self.last_timestamp(),
                value: self.last_value(),
            })
        }
    }

    pub fn is_compressed(&self) -> bool {
        !matches!(self, TimeSeriesChunk::Uncompressed(_))
    }

    /// Whether a loaded compressed chunk's header is exactly what its stream encodes; see
    /// `XorChunk::verify_stream`. An uncompressed chunk has no header to disagree with, and its
    /// loader already requires strictly increasing timestamps.
    pub(crate) fn verify_stream(&self) -> Result<(), String> {
        match self {
            TimeSeriesChunk::Uncompressed(_) => Ok(()),
            TimeSeriesChunk::Gorilla(chunk) => chunk.verify_stream(),
            TimeSeriesChunk::Chimp(chunk) => chunk.verify_stream(),
            TimeSeriesChunk::Pco(chunk) => chunk.verify_stream(),
            TimeSeriesChunk::Alp(chunk) => chunk.verify_stream(),
        }
    }

    /// The size limit and timestamp domain the write path keeps every stored chunk within; see
    /// `XorChunk::check_write_limits`. O(1).
    pub(crate) fn check_write_limits(&self) -> Result<(), String> {
        match self {
            TimeSeriesChunk::Uncompressed(chunk) => chunk.check_write_limits(),
            TimeSeriesChunk::Gorilla(chunk) => chunk.check_write_limits(),
            TimeSeriesChunk::Chimp(chunk) => chunk.check_write_limits(),
            TimeSeriesChunk::Pco(chunk) => chunk.check_write_limits(),
            TimeSeriesChunk::Alp(chunk) => chunk.check_write_limits(),
        }
    }

    /// Lowers the chunk's budget to `max` if it is larger, and reports whether it was. The data
    /// is untouched: a budget only decides when a chunk counts as full or needs a split.
    pub(crate) fn clamp_max_size(&mut self, max: usize) -> bool {
        if self.max_size() <= max {
            return false;
        }
        match self {
            TimeSeriesChunk::Uncompressed(chunk) => chunk.max_size = max,
            TimeSeriesChunk::Gorilla(chunk) => chunk.clamp_max_size(max),
            TimeSeriesChunk::Chimp(chunk) => chunk.clamp_max_size(max),
            TimeSeriesChunk::Pco(chunk) => chunk.clamp_max_size(max),
            TimeSeriesChunk::Alp(chunk) => chunk.clamp_max_size(max),
        }
        true
    }
}

impl Default for TimeSeriesChunk {
    fn default() -> Self {
        TimeSeriesChunk::Uncompressed(UncompressedChunk::default())
    }
}

impl Chunk for TimeSeriesChunk {
    fn split(&mut self) -> TsdbResult<Self> {
        use TimeSeriesChunk::*;
        match self {
            Uncompressed(chunk) => Ok(Uncompressed(chunk.split()?)),
            Gorilla(chunk) => Ok(Gorilla(chunk.split()?)),
            Chimp(chunk) => Ok(Chimp(chunk.split()?)),
            Pco(chunk) => Ok(Pco(chunk.split()?)),
            Alp(chunk) => Ok(Alp(chunk.split()?)),
        }
    }

    fn save_rdb(&self, rdb: *mut RedisModuleIO) {
        use TimeSeriesChunk::*;
        save_chunk_type(self, rdb);
        match self {
            Uncompressed(chunk) => chunk.save_rdb(rdb),
            Gorilla(chunk) => chunk.save_rdb(rdb),
            Chimp(chunk) => chunk.save_rdb(rdb),
            Pco(chunk) => chunk.save_rdb(rdb),
            Alp(chunk) => chunk.save_rdb(rdb),
        }
    }

    fn load_rdb(rdb: *mut RedisModuleIO, enc_ver: i32) -> ValkeyResult<Self> {
        use TimeSeriesChunk::*;
        let chunk_type_byte = rdb_load_u8(rdb)?;
        let chunk_type: ChunkEncoding = chunk_type_byte.try_into()?;
        let chunk = match chunk_type {
            ChunkEncoding::Uncompressed => Uncompressed(UncompressedChunk::load_rdb(rdb, enc_ver)?),
            ChunkEncoding::Gorilla => Gorilla(GorillaChunk::load_rdb(rdb, enc_ver)?),
            ChunkEncoding::Chimp => Chimp(ChimpChunk::load_rdb(rdb, enc_ver)?),
            ChunkEncoding::Pco => Pco(PcoChunk::load_rdb(rdb, enc_ver)?),
            ChunkEncoding::Alp => Alp(AlpChunk::load_rdb(rdb, enc_ver)?),
        };
        Ok(chunk)
    }

    fn serialize(&self, dest: &mut Vec<u8>) {
        use TimeSeriesChunk::*;
        match self {
            Uncompressed(chunk) => {
                dest.push(ChunkEncoding::Uncompressed as u8);
                chunk.serialize(dest)
            }
            Gorilla(chunk) => {
                dest.push(ChunkEncoding::Gorilla as u8);
                chunk.serialize(dest)
            }
            Chimp(chunk) => {
                dest.push(ChunkEncoding::Chimp as u8);
                chunk.serialize(dest)
            }
            Pco(chunk) => {
                dest.push(ChunkEncoding::Pco as u8);
                chunk.serialize(dest)
            }
            Alp(chunk) => {
                dest.push(ChunkEncoding::Alp as u8);
                chunk.serialize(dest)
            }
        }
    }

    fn deserialize(buf: &[u8]) -> TsdbResult<Self> {
        use TimeSeriesChunk::*;
        if buf.is_empty() {
            return Err(TsdbError::DecodingError(
                "Empty buffer deserializing chunk".to_string(),
            ));
        }
        // The first byte indicates the chunk type
        let chunk_type = ChunkEncoding::try_from(buf[0])?;
        match chunk_type {
            ChunkEncoding::Uncompressed => {
                let chunk = UncompressedChunk::deserialize(&buf[1..])?;
                Ok(Uncompressed(chunk))
            }
            ChunkEncoding::Gorilla => {
                let chunk = GorillaChunk::deserialize(&buf[1..])?;
                Ok(Gorilla(chunk))
            }
            ChunkEncoding::Chimp => {
                let chunk = ChimpChunk::deserialize(&buf[1..])?;
                Ok(Chimp(chunk))
            }
            ChunkEncoding::Pco => {
                let chunk = PcoChunk::deserialize(&buf[1..])?;
                Ok(Pco(chunk))
            }
            ChunkEncoding::Alp => {
                let chunk = AlpChunk::deserialize(&buf[1..])?;
                Ok(Alp(chunk))
            }
        }
    }

    fn debug_digest(&self, dig: &mut Digest) {
        use TimeSeriesChunk::*;
        match self {
            Uncompressed(chunk) => chunk.debug_digest(dig),
            Gorilla(chunk) => chunk.debug_digest(dig),
            Chimp(chunk) => chunk.debug_digest(dig),
            Pco(chunk) => chunk.debug_digest(dig),
            Alp(chunk) => chunk.debug_digest(dig),
        }
    }
}

fn save_chunk_type(chunk: &TimeSeriesChunk, rdb: *mut RedisModuleIO) {
    let chunk_type: u8 = chunk.get_encoding() as u8;
    rdb_save_u8(rdb, chunk_type);
}
