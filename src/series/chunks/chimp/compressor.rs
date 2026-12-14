//! The Chimp sample codec: delta-of-delta timestamps interleaved with Chimp-encoded values in
//! one bit stream.
//!
//! ```text
//! [varint first timestamp | dod timestamp][chimp value]
//! ```
//!
//! The timestamp grammar is `stream::timestamps`; the value grammar is `encoder` (the first
//! value is 64 raw bits, every later one is its XOR with the previous value under a 2-bit
//! flag, a repeat being flag `00`).
//!
//! The stream carries no terminator: the decoder is told how many samples to
//! read (`ChimpDecompressor::new(bytes, count)`), so the trailing bit padding
//! is never mistaken for another sample and no bit pattern — NaN included —
//! has to be reserved as a sentinel.

use super::chimp_iterator::ChimpIterator;
use super::encoder::{ChimpDec, ChimpEnc, ChimpEncState};
use crate::common::encoding::{
    try_read_f64_le, try_read_signed_varint, try_read_uvarint, write_f64_le, write_signed_varint,
    write_uvarint,
};
use crate::common::hash::hash_f64;
use crate::common::rdb::{
    RdbSerializable, rdb_load_timestamp, rdb_load_usize, rdb_save_timestamp, rdb_save_usize,
};
use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::series::chunks::stream::bitstream::BitStream;
use crate::series::chunks::stream::bitstream_reader::BitStreamReader;
use crate::series::chunks::stream::timestamps::{read_timestamp_dod, write_timestamp_dod};
use get_size2::{GetSize, GetSizeTracker};
use std::ffi::c_longlong;
use std::hash::Hash;
use std::io;
use valkey_module::digest::Digest;
use valkey_module::error::Error as ValkeyError;
use valkey_module::raw;

/// How `write_value` encoded each sample, for tests.
#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub(crate) struct ChimpStats {
    /// Values equal, bit for bit, to the one before them.
    pub repeats: u32,
    /// Chimp flag `10`: the value's XOR reused the stored window. Counted in the Chimp
    /// encoder and copied here after each sample.
    pub window_reuse: u32,
}

/// Streaming Chimp sample compressor.
///
/// Compress one sample at a time with [`add_sample`](Self::add_sample); the
/// packed bytes are readable at any point via [`bytes`](Self::bytes) or
/// [`into_bytes`](Self::into_bytes). Decoding them needs [`count`](Self::count)
/// as well, since the stream has no terminator.
#[derive(Debug, Clone)]
pub struct ChimpCompressor {
    writer: BitStream,
    chimp: ChimpEnc,
    count: u64,
    first_timestamp: Timestamp,
    last_timestamp: Timestamp,
    last_delta: i64,
    last_value: f64,
    /// Not part of the codec state: excluded from `Hash`, `PartialEq` and persistence.
    #[cfg(test)]
    pub(crate) stats: ChimpStats,
}

impl Default for ChimpCompressor {
    fn default() -> Self {
        Self::new()
    }
}

impl GetSize for ChimpCompressor {
    // See `GorillaEncoder`: containers call `get_heap_size_with_tracker`, so
    // that is what a manual impl has to provide. Only the bit stream is on the
    // heap; every other field is inline.
    fn get_heap_size_with_tracker<T: GetSizeTracker>(&self, tracker: T) -> (usize, T) {
        self.writer.get_heap_size_with_tracker(tracker)
    }
}

impl Hash for ChimpCompressor {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.writer.hash(state);
        self.chimp.hash(state);
        self.count.hash(state);
        self.first_timestamp.hash(state);
        self.last_timestamp.hash(state);
        self.last_delta.hash(state);
        hash_f64(self.last_value, state);
    }
}

impl PartialEq for ChimpCompressor {
    fn eq(&self, other: &Self) -> bool {
        self.count == other.count
            && self.first_timestamp == other.first_timestamp
            && self.last_timestamp == other.last_timestamp
            && self.last_delta == other.last_delta
            && self.last_value.to_bits() == other.last_value.to_bits()
            && self.chimp == other.chimp
            && self.writer == other.writer
    }
}

impl Eq for ChimpCompressor {}

impl ChimpCompressor {
    pub fn new() -> Self {
        Self {
            writer: BitStream::new(),
            chimp: ChimpEnc::new(),
            count: 0,
            first_timestamp: 0,
            last_timestamp: 0,
            last_delta: 0,
            last_value: 0.0,
            #[cfg(test)]
            stats: ChimpStats::default(),
        }
    }

    /// An empty compressor whose bit stream will not allocate past `max_size` (plus a few
    /// bytes of slack) while it is within budget; see `BitStream::set_soft_cap`.
    pub fn with_soft_cap(max_size: usize) -> Self {
        let mut c = Self::new();
        c.writer.set_soft_cap(max_size);
        c
    }

    /// See `BitStream::set_soft_cap`. A loaded chunk calls this once it knows its budget.
    pub fn set_soft_cap(&mut self, max_size: usize) {
        self.writer.set_soft_cap(max_size);
    }

    /// Makes room for a reserved round: see `BitStream::reserve_spare`.
    pub(crate) fn reserve_spare(&mut self, min: usize) -> usize {
        self.writer.reserve_spare(min)
    }

    /// Number of samples added so far.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Timestamp of the first sample, or `0` if empty.
    pub fn first_timestamp(&self) -> Timestamp {
        self.first_timestamp
    }

    /// Timestamp of the most recently added sample, or `0` if empty.
    pub fn last_timestamp(&self) -> Timestamp {
        self.last_timestamp
    }

    /// Value of the most recently added sample, or `0.0` if empty.
    pub fn last_value(&self) -> f64 {
        self.last_value
    }

    /// Drop every sample and reset the codec state.
    pub fn clear(&mut self) {
        self.writer.clear();
        self.chimp = ChimpEnc::new();
        self.count = 0;
        self.first_timestamp = 0;
        self.last_timestamp = 0;
        self.last_delta = 0;
        self.last_value = 0.0;
        #[cfg(test)]
        {
            self.stats = ChimpStats::default();
        }
    }

    /// Release the bit stream's unused capacity.
    pub fn shrink_to_fit(&mut self) {
        self.writer.shrink_to_fit();
    }

    /// The persisted header, writable, as a forged payload could set it:
    /// `(count, first_timestamp, last_timestamp, last_value, last_delta)`.
    #[cfg(test)]
    pub(crate) fn header_mut_for_test(
        &mut self,
    ) -> (&mut u64, &mut Timestamp, &mut Timestamp, &mut f64, &mut i64) {
        (
            &mut self.count,
            &mut self.first_timestamp,
            &mut self.last_timestamp,
            &mut self.last_value,
            &mut self.last_delta,
        )
    }

    /// Overwrites Chimp's stored value, keeping the rest of its window.
    #[cfg(test)]
    pub(crate) fn set_stored_val_for_test(&mut self, stored_val: u64) {
        let mut state = self.chimp.state();
        state.stored_val = stored_val;
        self.chimp = ChimpEnc::from_state(state).expect("window unchanged");
    }

    /// The bit stream, for tests that forge one.
    #[cfg(test)]
    pub(crate) fn stream_mut_for_test(&mut self) -> &mut BitStream {
        &mut self.writer
    }

    /// Iterate the samples written so far.
    pub fn iter(&'_ self) -> ChimpIterator<'_> {
        ChimpIterator::new(self)
    }

    /// Bits written so far (excluding the final terminator/flush).
    pub fn len_bits(&self) -> u64 {
        // `count` is the number of *free* bits left in the trailing byte.
        (self.writer.len() as u64) * 8 - self.writer.count as u64
    }

    /// Add the next sample: the timestamp is delta-of-delta encoded and the
    /// value goes through Chimp. The codec is causal (each point is compressed
    /// using only the previous point).
    ///
    /// Every `f64` is accepted, including `NaN`: values are stored by bit
    /// pattern, so payload bits (a Prometheus stale
    /// marker, say) survive the round trip unchanged.
    pub fn add_sample(&mut self, timestamp: Timestamp, value: f64) -> io::Result<()> {
        self.add_sample_r::<false>(timestamp, value)
    }

    /// [`add_sample`](Self::add_sample) in a reserved round with `R`: see
    /// `BitStream::reserve_spare`.
    #[inline(always)]
    pub(crate) fn add_sample_r<const R: bool>(
        &mut self,
        timestamp: Timestamp,
        value: f64,
    ) -> io::Result<()> {
        let count = self
            .count
            .checked_add(1)
            .ok_or_else(|| io::Error::other("sample count overflows"))?;
        self.write_timestamp::<R>(timestamp)?;
        self.write_value::<R>(value)?;
        self.last_value = value;
        self.count = count;
        #[cfg(test)]
        {
            self.stats.window_reuse = self.chimp.window_reuse.0;
        }
        Ok(())
    }

    /// [`add_sample`](Self::add_sample) for an existing [`Sample`].
    pub fn add(&mut self, sample: Sample) -> io::Result<()> {
        self.add_sample(sample.timestamp, sample.value)
    }

    /// Bytes written so far. Pair them with [`count`](Self::count) to decode.
    pub fn bytes(&self) -> &[u8] {
        self.writer.bytes()
    }

    /// Consume the compressor and take the packed bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.writer.into_bytes()
    }

    pub fn rdb_save(&self, rdb: *mut raw::RedisModuleIO) {
        let state = self.chimp.state();
        rdb_save_usize(rdb, self.count as usize);
        rdb_save_timestamp(rdb, self.first_timestamp);
        rdb_save_timestamp(rdb, self.last_timestamp);
        raw::save_double(rdb, self.last_value);
        raw::save_signed(rdb, self.last_delta);
        raw::save_signed(rdb, state.stored_lz as i64);
        raw::save_signed(rdb, state.stored_tz as i64);
        raw::save_unsigned(rdb, state.stored_val);
        raw::save_unsigned(rdb, state.first as u64);
        self.writer.rdb_save(rdb);
    }

    pub fn rdb_load(rdb: *mut raw::RedisModuleIO) -> Result<Self, ValkeyError> {
        let count = rdb_load_usize(rdb)? as u64;
        let first_timestamp = rdb_load_timestamp(rdb)?;
        let last_timestamp = rdb_load_timestamp(rdb)?;
        let last_value = raw::load_double(rdb)?;
        let last_delta = raw::load_signed(rdb)?;
        let stored_lz = raw::load_signed(rdb)?;
        let stored_tz = raw::load_signed(rdb)?;
        let stored_val = raw::load_unsigned(rdb)?;
        let first = raw::load_unsigned(rdb)? != 0;
        let chimp = codec_state(stored_lz, stored_tz, stored_val, first)
            .ok_or_else(|| ValkeyError::generic("Invalid chimp chunk codec state"))?;
        let writer = BitStream::rdb_load(rdb)?;

        Ok(Self {
            writer,
            chimp,
            count,
            first_timestamp,
            last_timestamp,
            last_delta,
            last_value,
            #[cfg(test)]
            stats: ChimpStats::default(),
        })
    }

    pub fn serialize(&self, buf: &mut Vec<u8>) {
        let state = self.chimp.state();

        write_uvarint(buf, self.count);
        // Timestamps and the deltas are signed (out-of-order samples are legal
        // for this codec), so they go out zig-zagged.
        write_signed_varint(buf, self.first_timestamp);
        write_signed_varint(buf, self.last_timestamp);
        write_signed_varint(buf, self.last_delta);
        write_f64_le(buf, self.last_value);
        write_signed_varint(buf, state.stored_lz as i64);
        write_signed_varint(buf, state.stored_tz as i64);
        write_uvarint(buf, state.stored_val);
        write_uvarint(buf, state.first as u64);

        self.writer.serialize(buf);
    }

    pub fn deserialize(buf: &[u8]) -> TsdbResult<Self> {
        let mut buf = buf;

        let count = read_uvarint(&mut buf)?;
        let first_timestamp = read_signed_varint(&mut buf)?;
        let last_timestamp = read_signed_varint(&mut buf)?;
        let last_delta = read_signed_varint(&mut buf)?;
        let last_value = try_read_f64_le(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
        let stored_lz = read_signed_varint(&mut buf)?;
        let stored_tz = read_signed_varint(&mut buf)?;
        let stored_val = read_uvarint(&mut buf)?;
        let first = read_uvarint(&mut buf)? != 0;
        let chimp =
            codec_state(stored_lz, stored_tz, stored_val, first).ok_or(TsdbError::ChunkDecoding)?;

        let writer = BitStream::deserialize(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;

        Ok(Self {
            writer,
            chimp,
            count,
            first_timestamp,
            last_timestamp,
            last_delta,
            last_value,
            #[cfg(test)]
            stats: ChimpStats::default(),
        })
    }

    pub fn debug_digest(&self, dig: &mut Digest) {
        let state = self.chimp.state();
        self.writer.debug_digest(dig);
        dig.add_long_long(self.count as c_longlong);
        dig.add_long_long(self.first_timestamp);
        dig.add_long_long(self.last_timestamp);
        dig.add_long_long(self.last_delta);
        dig.add_long_long(self.last_value.to_bits() as c_longlong);
        dig.add_long_long(state.stored_lz.into());
        dig.add_long_long(state.stored_tz.into());
        dig.add_long_long(state.stored_val as c_longlong);
        dig.add_long_long(state.first as c_longlong);
    }

    /// Writes the next value. A repeat (bit-for-bit, so `-0.0` never repeats `0.0` and a NaN
    /// repeats only its own payload) is Chimp's `00` flag; anything else is its XOR with the
    /// previous value.
    #[inline(always)]
    fn write_value<const R: bool>(&mut self, v: f64) -> io::Result<()> {
        if self.count > 0 && v.to_bits() == self.last_value.to_bits() {
            #[cfg(test)]
            {
                self.stats.repeats += 1;
            }
            return self
                .chimp
                .add_repeat_prefixed_r::<R>(&mut self.writer, 0, 0);
        }
        self.chimp
            .add_value_prefixed_r::<R>(&mut self.writer, 0, 0, v.to_bits())
    }

    /// Writes the timestamp of the next sample: a varint for the first, then the
    /// delta-of-delta in the grammar of `stream::timestamps`.
    #[inline(always)]
    fn write_timestamp<const R: bool>(&mut self, timestamp: Timestamp) -> io::Result<()> {
        if self.count == 0 {
            self.writer.write_varint(timestamp)?;
            self.first_timestamp = timestamp;
            self.last_timestamp = timestamp;
            self.last_delta = 0;
            return Ok(());
        }
        let new_delta = timestamp.wrapping_sub(self.last_timestamp);
        write_timestamp_dod::<R>(&mut self.writer, new_delta.wrapping_sub(self.last_delta))?;
        self.last_delta = new_delta;
        self.last_timestamp = timestamp;
        Ok(())
    }
}

/// Streaming Chimp sample decompressor.
///
/// Constructed with the sample count the matching [`ChimpCompressor`] reported,
/// since the stream itself is unterminated.
pub struct ChimpDecompressor<'a> {
    reader: BitStreamReader<'a>,
    chimp: ChimpDec,
    count: u64,
    sample_count: u64,
    last_timestamp: Timestamp,
    last_delta: i64,
    /// The previously decoded value, returned verbatim for a repeat.
    last_value: f64,
}

impl<'a> ChimpDecompressor<'a> {
    pub fn new(data: &'a [u8], sample_count: u64) -> Self {
        Self {
            reader: BitStreamReader::new(data),
            chimp: ChimpDec::new(),
            count: 0,
            sample_count,
            last_timestamp: 0,
            last_delta: 0,
            last_value: 0.0,
        }
    }

    /// Read the next sample. Returns `Ok(None)` once all `sample_count`
    /// samples have been read.
    #[inline]
    pub fn next_sample(&mut self) -> io::Result<Option<Sample>> {
        if self.count == self.sample_count {
            return Ok(None);
        }
        let timestamp = self.read_timestamp()?;
        let value = self.read_value()?;
        self.count += 1;
        Ok(Some(Sample { timestamp, value }))
    }

    /// Reads the delta-of-delta encoded timestamp of the next sample.
    #[inline]
    fn read_timestamp(&mut self) -> io::Result<Timestamp> {
        if self.count == 0 {
            let timestamp = self.reader.read_varint()?;
            self.last_timestamp = timestamp;
            self.last_delta = 0;
            return Ok(timestamp);
        }

        let delta_d = read_timestamp_dod(&mut self.reader)?;

        self.last_delta = self.last_delta.wrapping_add(delta_d);
        self.last_timestamp = self.last_timestamp.wrapping_add(self.last_delta);
        Ok(self.last_timestamp)
    }

    #[inline]
    fn read_value(&mut self) -> io::Result<f64> {
        let (bits, repeat) = self.chimp.read_value_flagged(&mut self.reader)?;
        if repeat {
            // The stored bits are the previous value's; returning it verbatim skips the
            // conversion.
            return Ok(self.last_value);
        }
        let value = f64::from_bits(bits);
        self.last_value = value;
        Ok(value)
    }

    /// Consume the rest of the stream into a `Vec<Sample>`.
    pub fn collect(mut self) -> io::Result<Vec<Sample>> {
        let mut out = Vec::new();
        while let Some(sample) = self.next_sample()? {
            out.push(sample);
        }
        Ok(out)
    }
}

/// Validate a persisted Chimp window: `None` rejects the chunk. Range checks run on the
/// persisted `i64`s, so a value that only truncates to a valid `i32` is rejected too.
fn codec_state(stored_lz: i64, stored_tz: i64, stored_val: u64, first: bool) -> Option<ChimpEnc> {
    ChimpEnc::from_state(ChimpEncState {
        stored_lz: i32::try_from(stored_lz).ok()?,
        stored_tz: i32::try_from(stored_tz).ok()?,
        stored_val,
        first,
    })
}

fn read_uvarint(buf: &mut &[u8]) -> TsdbResult<u64> {
    try_read_uvarint(buf).map_err(|_| TsdbError::ChunkDecoding)
}

fn read_signed_varint(buf: &mut &[u8]) -> TsdbResult<i64> {
    try_read_signed_varint(buf).map_err(|_| TsdbError::ChunkDecoding)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::encoding::zigzag_encode;

    fn round_trip(samples: &[Sample]) {
        let mut compressor = ChimpCompressor::new();
        for sample in samples {
            compressor.add(*sample).unwrap();
        }
        let count = compressor.count();
        assert_eq!(count, samples.len() as u64);
        let bytes = compressor.into_bytes();

        let decoded = ChimpDecompressor::new(&bytes, count).collect().unwrap();
        assert_eq!(decoded.len(), samples.len(), "sample count mismatch");
        for (actual, expected) in decoded.iter().zip(samples) {
            assert_eq!(actual.timestamp, expected.timestamp, "timestamp mismatch");
            assert_eq!(
                actual.value.to_bits(),
                expected.value.to_bits(),
                "value mismatch at ts {}",
                expected.timestamp
            );
        }
    }

    #[test]
    fn empty_stream() {
        round_trip(&[]);
    }

    #[test]
    fn single_sample() {
        round_trip(&[Sample::new(1_700_000_000_000, 123.456)]);
    }

    #[test]
    fn regular_interval() {
        let samples: Vec<Sample> = (0..500)
            .map(|i| Sample::new(1_700_000_000_000 + i * 1000, 100.5 + (i as f64) * 0.25))
            .collect();
        round_trip(&samples);
    }

    #[test]
    fn special_values() {
        let values = [
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.0,
            -1.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            1e-300,
            123.456,
            -0.001,
        ];
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Sample::new(1000 + i as Timestamp * 7, *v))
            .collect();
        round_trip(&samples);
    }

    #[test]
    fn irregular_and_out_of_order_timestamps() {
        let timestamps = [
            0i64,
            1,
            100,
            101,
            5_000_000,
            5_000_001,
            // backwards
            4_000_000,
            4_000_100,
            // delta-of-delta wider than 32 bits
            i64::from(i32::MAX) * 4,
            1,
            i64::MAX / 4,
        ];
        let samples: Vec<Sample> = timestamps
            .iter()
            .enumerate()
            .map(|(i, ts)| Sample::new(*ts, i as f64 * 1.5))
            .collect();
        round_trip(&samples);
    }

    /// A delta-of-delta of `dod` after two regular samples, repeating the value: the stream
    /// holds the timestamp code plus the 2-bit value repeat, so subtracting 2 leaves the
    /// timestamp code's length.
    fn timestamp_code_bits(dod: i64) -> u64 {
        let mut c = ChimpCompressor::new();
        c.add_sample(0, 1.0).unwrap();
        c.add_sample(1000, 1.0).unwrap();
        let before = c.len_bits();
        c.add_sample(2000 + dod, 1.0).unwrap();
        c.len_bits() - before - 2
    }

    #[test]
    fn timestamp_tiers_cost_their_documented_bits() {
        // (delta-of-delta, bits) at each bucket's upper edge and one past it.
        for (dod, bits) in [
            (0i64, 1),
            (63, 9),
            (-64, 9),
            (64, 12),
            (255, 12),
            (256, 16),
            (2047, 16),
            (2048, 21),
            (32767, 21),
            (32768, 38),
            (i64::from(i32::MAX), 38),
            (i64::from(i32::MAX) + 1, 70),
        ] {
            assert_eq!(timestamp_code_bits(dod), bits, "dod {dod}");
        }
    }

    /// The stream after the first sample is the timestamp codes spelled out in the grammar
    /// (prefix, then the zig-zagged delta-of-delta in the tier's width), each followed by the
    /// `00` of a repeated value. Spelling the bits out pins the prefixes, not just the lengths.
    #[test]
    fn timestamp_tiers_write_their_documented_bits() {
        // (delta-of-delta, expected code); the payload is the zig-zag in the tier's width.
        let cases: [(i64, &str, usize, u64); 12] = [
            (1, "10", 7, 2),
            (-1, "10", 7, 1),
            (64, "110", 9, 128),
            (-65, "110", 9, 129),
            (256, "1110", 12, 512),
            (-2048, "1110", 12, 4095),
            (2048, "11110", 16, 4096),
            (-32768, "11110", 16, 65535),
            (32768, "111110", 32, 65536),
            (-i64::from(i32::MAX) - 1, "111110", 32, (1 << 32) - 1),
            (i64::from(i32::MAX) + 1, "111111", 64, 1 << 32),
            (-i64::from(i32::MAX) - 2, "111111", 64, (1 << 32) + 1),
        ];
        let mut c = ChimpCompressor::new();
        c.add_sample(1_000_000, 1.0).unwrap();
        let start = c.len_bits() as usize;
        // The second sample's delta-of-delta is its whole delta, 1000: zig-zag 2000, 12 bits.
        c.add_sample(1_001_000, 1.0).unwrap();
        let mut expected = format!("1110{:012b}00", zigzag_encode(1000));
        let (mut ts, mut delta) = (1_001_000i64, 1000i64);
        for (dod, prefix, width, zig) in cases {
            assert_eq!(zigzag_encode(dod), zig, "dod {dod}");
            delta += dod;
            ts += delta;
            c.add_sample(ts, 1.0).unwrap();
            expected.push_str(&format!("{prefix}{zig:0width$b}00"));
        }
        let bytes = c.bytes();
        let actual: String = (start..c.len_bits() as usize)
            .map(|i| {
                if bytes[i / 8] >> (7 - i % 8) & 1 == 1 {
                    '1'
                } else {
                    '0'
                }
            })
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn timestamp_tier_edges_round_trip() {
        // Every edge of every tier, both signs, in one stream so the delta state carries
        // across tier changes. The deltas are cumulative, so each step lands on the intended
        // delta-of-delta.
        let edges: [i64; 13] = [
            1,
            63,
            64,
            255,
            256,
            2047,
            2048,
            32767,
            32768,
            i64::from(i32::MAX),
            i64::from(i32::MAX) + 1,
            1 << 40,
            i64::MAX / 8,
        ];
        let mut dods = vec![0i64];
        for e in edges {
            dods.extend([e, -e, 0, e - 1, -(e - 1), -e - 1]);
        }
        let mut samples = vec![Sample::new(1_700_000_000_000, 1.0)];
        let (mut ts, mut delta) = (1_700_000_000_000i64, 0i64);
        for (i, dod) in dods.iter().enumerate() {
            delta = delta.wrapping_add(*dod);
            ts = ts.wrapping_add(delta);
            samples.push(Sample::new(ts, i as f64));
        }
        round_trip(&samples);
    }

    #[test]
    fn truncated_timestamp_escape_reports_eof() {
        let mut c = ChimpCompressor::new();
        c.add_sample(0, 1.0).unwrap();
        c.add_sample(1000, 1.0).unwrap();
        c.add_sample(2000 + (1i64 << 40), 1.0).unwrap();
        let bytes = c.bytes();
        let cut = &bytes[..bytes.len() - 4];
        assert!(ChimpDecompressor::new(cut, 3).collect().is_err());
    }

    #[test]
    fn pseudo_random_samples() {
        // Deterministic LCG so failures are reproducible.
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };

        let mut timestamp = 1_600_000_000_000i64;
        let samples: Vec<Sample> = (0..2000)
            .map(|_| {
                timestamp += (next() % 60_000) as i64;
                // Values with a small number of decimal digits, mixed with
                // coarser magnitudes.
                let value = (next() % 1_000_000) as f64 / 100.0 - 5000.0;
                Sample::new(timestamp, value)
            })
            .collect();
        round_trip(&samples);
    }

    #[test]
    fn nan_round_trips_bit_exactly() {
        // Every NaN payload must survive, including the canonical quiet NaN
        // that the reference codec reserves as its end-of-stream sentinel and
        // the Prometheus stale marker.
        let values = [
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0000), // canonical quiet NaN
            f64::from_bits(0xfff8_0000_0000_0000), // negative quiet NaN
            f64::from_bits(0x7ff0_0000_0000_0002), // Prometheus stale NaN
            f64::from_bits(0x7ff0_0000_0000_0001), // signalling NaN
            1.5,
            f64::NAN,
            f64::NAN,
            0.0,
            f64::NAN,
        ];
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Sample::new(1000 + i as Timestamp * 100, *v))
            .collect();
        round_trip(&samples);
    }

    #[test]
    fn nan_leading_a_stream() {
        // The first value goes through Chimp's verbatim 64-bit path.
        round_trip(&[
            Sample::new(1, f64::NAN),
            Sample::new(2, 42.0),
            Sample::new(3, f64::NEG_INFINITY),
        ]);
    }

    #[test]
    fn repeated_values_round_trip() {
        for run in [1usize, 2, 3, 4, 17, 500] {
            let mut samples = vec![Sample::new(1000, 1.25)];
            for i in 0..run {
                samples.push(Sample::new(1010 + i as Timestamp * 10, 1.25));
            }
            samples.push(Sample::new(9_000_000, -3.5));
            samples.push(Sample::new(9_000_010, -3.5));
            round_trip(&samples);
        }
    }

    #[test]
    fn repeats_of_special_values_round_trip_bit_exactly() {
        // `-0.0` must not count as a repeat of `0.0`, and a NaN repeats only
        // the exact payload before it.
        let values = [
            0.0,
            0.0,
            0.0,
            -0.0,
            -0.0,
            0.0,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::from_bits(0x7ff0_0000_0000_0002),
            f64::from_bits(0x7ff0_0000_0000_0002),
            f64::NAN,
            f64::INFINITY,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Sample::new(1000 + i as Timestamp * 10, *v))
            .collect();
        round_trip(&samples);
    }

    #[test]
    fn a_long_flat_stretch_round_trips() {
        let n = 8_192;
        let mut samples: Vec<Sample> = (0..n).map(|i| Sample::new(1000 + i * 10, 8.75)).collect();
        samples.push(Sample::new(1000 + n * 10, 8.76));
        round_trip(&samples);
    }

    #[test]
    fn repeats_interleaved_with_distinct_values_round_trip() {
        // Walks the state machine through None -> One -> Run and back out
        // again at every position.
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let mut samples = Vec::new();
        let mut ts = 1_600_000_000_000i64;
        let mut value = 100.0f64;
        for _ in 0..5000 {
            // Three samples in four repeat the one before them.
            if next() % 4 == 0 {
                value = (next() % 100_000) as f64 / 100.0;
            }
            ts += 1000;
            samples.push(Sample::new(ts, value));
        }
        round_trip(&samples);
    }

    #[test]
    fn near_miss_values_do_not_masquerade_as_repeats() {
        // A distinct value can erase onto the bit pattern the Chimp layer
        // already holds; the encoder falls back to a raw write so the decoder
        // cannot read the result as a repeat.
        let mut samples = Vec::new();
        let mut ts = 0;
        for k in 1..2000u64 {
            let nice = k as f64 / 100.0;
            let bits = nice.to_bits();
            for v in [
                nice,
                f64::from_bits(bits - 1),
                f64::from_bits(bits + 1),
                nice,
            ] {
                ts += 10;
                samples.push(Sample::new(ts, v));
            }
        }
        round_trip(&samples);
    }

    #[test]
    fn every_repeat_costs_three_bits() {
        // Settle the timestamp delta first, so from here each sample's
        // delta-of-delta is zero and costs exactly one bit. On top of that a
        // repeat is Chimp's 2-bit zero-XOR flag.
        let mut compressor = ChimpCompressor::new();
        compressor.add_sample(1000, 12.5).unwrap();
        compressor.add_sample(2000, 13.5).unwrap();
        compressor.add_sample(3000, 14.5).unwrap();

        let mut ts = 4000;
        for _ in 0..8 {
            let before = compressor.len_bits();
            compressor.add_sample(ts, 14.5).unwrap();
            assert_eq!(compressor.len_bits() - before, 1 + 2);
            ts += 1000;
        }
    }

    #[test]
    fn a_flat_series_costs_three_bits_per_sample() {
        let n = 4096;
        let mut compressor = ChimpCompressor::new();
        for i in 0..n {
            compressor
                .add_sample(1_700_000_000_000 + i * 1000, 19.5)
                .unwrap();
        }
        let bits_per_sample = compressor.len_bits() as f64 / n as f64;
        assert!(
            bits_per_sample < 3.1,
            "flat series cost {bits_per_sample} bits/sample"
        );
    }

    #[test]
    fn appending_after_serialization_still_detects_repeats() {
        // Repeat detection reads `last_value`, so it has to survive a
        // serialization round trip: split at every point and keep going.
        let samples: Vec<Sample> = (0..24).map(|i| Sample::new(1000 + i * 10, 7.5)).collect();

        for split in 1..samples.len() {
            let mut compressor = ChimpCompressor::new();
            for sample in &samples[..split] {
                compressor.add(*sample).unwrap();
            }

            let mut buf = Vec::new();
            compressor.serialize(&mut buf);
            let mut restored = ChimpCompressor::deserialize(&buf).unwrap();
            assert_eq!(restored, compressor, "split at {split}");

            for sample in &samples[split..] {
                restored.add(*sample).unwrap();
            }

            let count = restored.count();
            let bytes = restored.into_bytes();
            let decoded = ChimpDecompressor::new(&bytes, count).collect().unwrap();
            assert_eq!(decoded.len(), samples.len(), "split at {split}");
            for (actual, want) in decoded.iter().zip(&samples) {
                assert_eq!(actual.timestamp, want.timestamp, "split at {split}");
                assert_eq!(
                    actual.value.to_bits(),
                    want.value.to_bits(),
                    "split at {split}"
                );
            }
        }
    }

    #[test]
    fn negative_quantized_values_recover_bit_exactly() {
        round_trip(&[
            Sample::new(1, -100.23),
            Sample::new(2, -0.01),
            Sample::new(3, -99.9),
            Sample::new(4, -1e-5),
            Sample::new(5, 0.01),
            Sample::new(6, -0.01),
        ]);
    }

    /// The hint reads only persisted state, so a reloaded encoder writes the same bytes as one
    /// that never stopped (the digest covers the bytes).
    #[test]
    fn reloading_mid_stream_does_not_change_the_bytes() {
        let mut values = mixed_dyadic_values();
        values.truncate(400);
        for block in 0..4 {
            for i in 1..60 {
                values.push(if block % 2 == 0 {
                    100.0 + i as f64 * 0.01
                } else {
                    100.0 + i as f64 * 1e-9
                });
            }
        }
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Sample::new(i as Timestamp * 1000, *v))
            .collect();
        let mut whole = ChimpCompressor::new();
        for s in &samples {
            whole.add(*s).unwrap();
        }
        for split in (1..samples.len()).step_by(7) {
            let mut c = ChimpCompressor::new();
            for s in &samples[..split] {
                c.add(*s).unwrap();
            }
            let mut buf = Vec::new();
            c.serialize(&mut buf);
            let mut restored = ChimpCompressor::deserialize(&buf).unwrap();
            for s in &samples[split..] {
                restored.add(*s).unwrap();
            }
            assert_eq!(restored.bytes(), whole.bytes(), "split at {split}");
        }
    }

    #[test]
    fn mixed_precision_stream_round_trips() {
        let mut samples = Vec::new();
        let mut ts = 0;
        for block in 0..6 {
            for i in 0..200 {
                ts += 1000;
                let v = if block % 2 == 0 {
                    100.0 + (i as f64) * 0.01
                } else {
                    100.0 + (i as f64) * 1e-9
                };
                samples.push(Sample::new(ts, v));
            }
        }
        round_trip(&samples);
    }

    /// Counter + 2^50: consecutive XORs are a few low bits under ~60 leading zeros, which a
    /// leading-zero code topping out at 24 pads by up to 36 bits per value.
    #[test]
    fn shifted_counter_payload_is_bounded() {
        use crate::tests::generators::{
            DatasetKey, TimestampModel, ValueWorkload, dataset_seed, generate_dataset,
        };
        // 5,636 B with the {0, 8, .., 24} table alone; 2,160 B with extended windows.
        let key = DatasetKey::new(ValueWorkload::Counter, TimestampModel::Regular);
        let mut samples = generate_dataset(key, 1000, dataset_seed(key));
        for s in &mut samples {
            s.value += (1u64 << 50) as f64;
        }
        let mut c = ChimpCompressor::new();
        for s in &samples {
            c.add(*s).unwrap();
        }
        assert!(c.bytes().len() < 2_500, "{} bytes", c.bytes().len());
        round_trip(&samples);
    }

    /// The leading-zero counts of the XORs the encoder actually writes, per header, over the
    /// gorilla_report matrix (12 workloads x 3 timestamp models, plus counters offset by
    /// 2^30, 2^40 and 2^50). Input for choosing `LZ_BUCKETS` and the extended counts.
    #[test]
    #[ignore = "diagnostic: cargo test print_leading_zero_histogram -- --ignored --nocapture"]
    fn print_leading_zero_histogram() {
        use super::super::encoder::{LEADING_ZERO_LOG, LZ_BUCKETS, LeadingZeroLog};
        use crate::tests::generators::{
            DatasetKey, TimestampModel, ValueWorkload, dataset_seed, generate_dataset,
        };
        // nlz ranges for the summary columns.
        const RANGES: [(usize, usize); 10] = [
            (0, 7),
            (8, 11),
            (12, 15),
            (16, 19),
            (20, 23),
            (24, 31),
            (32, 39),
            (40, 47),
            (48, 55),
            (56, 63),
        ];
        let mut cases = Vec::new();
        for &w in ValueWorkload::workloads() {
            for &t in TimestampModel::all() {
                let offsets: &[u32] = if w == ValueWorkload::Counter {
                    &[0, 30, 40, 50]
                } else {
                    &[0]
                };
                for &shift in offsets {
                    cases.push((w, t, shift));
                }
            }
        }
        println!("LZ_BUCKETS = {LZ_BUCKETS:?}");
        print!("case,bytes,xors,reuse,trailing,plain,pad_reuse,pad_trailing,pad_plain");
        for (lo, hi) in RANGES {
            print!(",nlz{lo}-{hi}");
        }
        println!();
        let mut totals = [[0u64; 64]; 2];
        for (w, t, shift) in cases {
            let key = DatasetKey::new(w, t);
            let mut samples = generate_dataset(key, 1000, dataset_seed(key));
            if shift > 0 {
                for s in &mut samples {
                    s.value += (1u64 << shift) as f64;
                }
            }
            LEADING_ZERO_LOG.set(Some(Box::new(LeadingZeroLog {
                by_header: [[0; 64]; 3],
                padding_bits: [0; 3],
            })));
            let mut c = ChimpCompressor::new();
            for s in &samples {
                c.add(*s).unwrap();
            }
            let log = LEADING_ZERO_LOG.take().unwrap();
            let per_nlz: Vec<u64> = (0..64)
                .map(|n| log.by_header.iter().map(|h| u64::from(h[n])).sum())
                .collect();
            for (n, count) in per_nlz.iter().enumerate() {
                totals[usize::from(shift > 0)][n] += count;
            }
            let headers = log
                .by_header
                .map(|h| h.iter().map(|&x| u64::from(x)).sum::<u64>());
            let name = if shift > 0 {
                format!("{}/{}/2^{shift}", w.id(), t.id())
            } else {
                format!("{}/{}", w.id(), t.id())
            };
            print!(
                "{name},{},{},{},{},{},{},{},{}",
                c.bytes().len(),
                per_nlz.iter().sum::<u64>(),
                headers[0],
                headers[1],
                headers[2],
                log.padding_bits[0],
                log.padding_bits[1],
                log.padding_bits[2]
            );
            for (lo, hi) in RANGES {
                print!(",{}", per_nlz[lo..=hi].iter().sum::<u64>());
            }
            println!();
        }
        for (label, total) in ["unshifted", "shifted counters"].iter().zip(totals) {
            println!("{label}: nonzero XORs by nlz (nlz:count)");
            let line: Vec<String> = total
                .iter()
                .enumerate()
                .filter(|(_, c)| **c > 0)
                .map(|(n, c)| format!("{n}:{c}"))
                .collect();
            println!("  {}", line.join(" "));
        }
    }

    #[test]
    fn tracks_first_and_last_timestamp() {
        let mut compressor = ChimpCompressor::new();
        for i in 0..10 {
            compressor.add_sample(500 + i * 250, i as f64).unwrap();
        }
        assert_eq!(compressor.first_timestamp(), 500);
        assert_eq!(compressor.last_timestamp(), 500 + 9 * 250);
        assert!(compressor.len_bits() > 0);
    }

    /// FNV-1a over the packed bytes: a stable fingerprint for the golden streams below.
    fn fnv1a(bytes: &[u8]) -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
            (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3)
        })
    }

    fn pack(values: &[f64]) -> Vec<u8> {
        let mut compressor = ChimpCompressor::new();
        for (i, v) in values.iter().enumerate() {
            compressor
                .add_sample(1_700_000_000_000 + i as Timestamp * 1000, *v)
                .unwrap();
        }
        compressor.into_bytes()
    }

    /// Integers and short binary fractions interleaved with decimals, repeats and raw bit
    /// patterns.
    fn mixed_dyadic_values() -> Vec<f64> {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut values = vec![
            1.0,
            2.0,
            3.0,
            0.5,
            12.5,
            -7.0,
            123456789.0,
            1e15 + 0.5,
            0.0625,
            4.0,
            4.0,
            100.23,
            7.0,
            0.25,
            17582400172190.2,
            1e18,
            9430104406.3555,
        ];
        for _ in 0..2000 {
            let r = next();
            let n = (r >> 8) % 100_000;
            values.push(match r % 7 {
                0 => n as f64,
                1 => -(n as f64),
                2 => 1e6 + (n % 4096) as f64 / 16.0,
                3 => n as f64 / 100.0,
                4 => (n as f64) / 8.0 + 3.0,
                5 => 1e11 + n as f64 / 1000.0,
                _ => f64::from_bits(r),
            });
        }
        values
    }

    /// Pins the Chimp stream byte for byte: past the top leading-zero bucket (24), a `01`
    /// header can name an exact count of 32..=54, and `10` reuses the stored leading *and*
    /// trailing zeros. Integers and short binary fractions interleaved with decimals.
    ///
    /// History of `mixed`: 13617 -> 13591 bytes with the ELF alpha header, 13591 -> 13569 with
    /// the previous-alpha hint, 13569 -> 13169 with the full window (`small` 58 -> 57 bytes),
    /// 13169 -> 13100 with extended windows, 13100 -> 13936 with the ELF layer removed
    /// (2026-12-14).
    /// The stream is the format: change it on purpose and re-record.
    #[test]
    fn streams_match_the_extended_window_encoder_byte_for_byte() {
        let small = pack(&[
            1.0,
            2.0,
            3.0,
            0.5,
            12.5,
            -7.0,
            1e15 + 0.5,
            0.0625,
            4.0,
            4.0,
            100.23,
        ]);
        assert_eq!(
            small,
            [
                0x80, 0xa0, 0xab, 0xfe, 0xf9, 0x62, 0x3f, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0xe7, 0xd0, 0x41, 0x8f, 0xfe, 0x50, 0x32, 0x0d, 0x7f, 0xe9, 0x08, 0x3f, 0xe4, 0xa8,
                0x03, 0x56, 0x20, 0xc4, 0x1a, 0xfd, 0x49, 0x8d, 0x00, 0x01, 0x13, 0xe5, 0xe3, 0x5f,
                0xa9, 0x31, 0xa0, 0x00, 0x21, 0x05, 0xbf, 0xd0, 0xca, 0x48, 0x75, 0xc2, 0x8f, 0x5c,
                0x28, 0xf8
            ]
        );

        let mixed = pack(&mixed_dyadic_values());
        assert_eq!(mixed.len(), 13936);
        assert_eq!(fnv1a(&mixed), 0xffdf_1dcf_3d11_a086);
    }

    /// Pins the timestamp grammar byte for byte (2026-10-29): delta-of-delta tiers of 7, 9, 12,
    /// 16 and 32 bits, each written in one call, and the 64-bit escape. The values are the
    /// `mixed` stream above, so only the timestamps differ from it. That stream's own
    /// timestamps are regular (one 12-bit code, then dod `0`), which is why it did not move
    /// when the 16-bit tier was added. The stream is the format: change it on purpose and
    /// re-record.
    #[test]
    fn irregular_timestamp_stream_matches_the_tiered_encoder_byte_for_byte() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        // Each delta is 1000 plus a jitter spanning 2^scale values (none for scale 0), widths
        // chosen so the delta-of-deltas land in every tier, `0` included.
        const SCALES: [u32; 8] = [0, 5, 8, 10, 14, 30, 40, 5];
        let mut compressor = ChimpCompressor::new();
        let mut timestamp = 1_700_000_000_000i64;
        let mut last_delta = 0i64;
        // Which code each delta-of-delta takes: 0, then the 7/9/12/16/32/64-bit tiers.
        let mut tiers = [0u32; 7];
        for v in mixed_dyadic_values() {
            let r = next();
            let scale = SCALES[(r % 8) as usize];
            let jitter = if scale == 0 {
                0
            } else {
                ((r >> 8) % (1u64 << scale)) as i64 - (1i64 << (scale - 1))
            };
            let delta = 1000 + jitter;
            let width = 64 - zigzag_encode(delta - last_delta).leading_zeros();
            tiers[[0, 7, 9, 12, 16, 32]
                .iter()
                .take_while(|w| width > **w)
                .count()] += 1;
            last_delta = delta;
            timestamp += delta;
            compressor.add_sample(timestamp, v).unwrap();
        }
        assert!(
            tiers.iter().all(|n| *n > 20),
            "every tier is exercised: {tiers:?}"
        );
        let bytes = compressor.into_bytes();
        assert_eq!(bytes.len(), 21395);
        assert_eq!(fnv1a(&bytes), 0x0dcd_6949_bf8b_cb09);
    }
}
