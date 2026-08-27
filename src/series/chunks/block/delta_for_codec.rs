//! Timestamp codec: first-order delta, frame of reference per miniblock.
//!
//! Gaps are cut into fixed runs of [`MINIBLOCK_VALUES`], and each run stores its own
//! minimum gap and its own bit width. Subtracting the minimum is the frame of reference:
//! it turns a constant cadence into a run of zeros (width 0, no payload at all) and, more
//! importantly, localizes the cost of an outlier. A single ingest outage widens the one
//! miniblock that contains it instead of every gap in the block, which is what a global
//! width - see [`DeltaBitpackCodec`](super::timestamp_codec::DeltaBitpackCodec) - cannot
//! avoid.
//!
//! Measured bits per timestamp against that global-width codec, 4096 timestamps:
//!
//! | shape | global width | this codec |
//! |---|---|---|
//! | 1 s cadence | 10.02 | 0.21 |
//! | 1 s ± 5 ms | 10.02 | 4.21 |
//! | 1 s ± 250 ms | 11.02 | 9.21 |
//! | 1 s + 3 outages | 22.02 | 2.27 |
//! | random 1-10 s gaps | 14.02 | 14.17 |
//!
//! The last row is the trade: the per-miniblock minimum and width cost about a sixth of a
//! bit per timestamp, which structureless gaps never earn back. Everything else does.
//!
//! Because the frame of reference is a signed minimum, gaps may be negative at no extra
//! cost, so this codec does not need timestamps to be monotonic. The block layer supplies
//! them in ascending order anyway.

use get_size2::GetSize;
use std::convert::TryInto;

use crate::common::encoding::{try_read_signed_varint, write_signed_varint};

use super::types::{CodecError, TimestampBlockMetadata, TimestampCodec};

/// Gaps per independently sized miniblock.
///
/// This is a property of the wire format, not a tuning knob: encoder and decoder have to
/// agree on it, so changing it is a format change. 128 keeps the per-miniblock header
/// (a varint minimum plus a width byte) under a bit per timestamp while still being short
/// enough that an outlier's cost stays local.
pub const MINIBLOCK_VALUES: usize = 128;

/// Sample count plus anchor timestamp.
const HEADER_LEN: usize = 12;

/// [`TimestampCodec`] storing per-miniblock frames of reference.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, GetSize)]
pub struct DeltaForCodec;

impl DeltaForCodec {
    pub fn new() -> Self {
        Self
    }
}

impl TimestampCodec for DeltaForCodec {
    type Iterator<'a> = DeltaForIterator<'a>;

    fn codec_id(&self) -> &'static str {
        "DELTA_FOR"
    }

    fn compress(
        &self,
        timestamps: &[i64],
        dst: &mut Vec<u8>,
    ) -> Result<TimestampBlockMetadata, CodecError> {
        if timestamps.is_empty() {
            return Ok(TimestampBlockMetadata {
                total_count: 0,
                compressed_size: 0,
                min_timestamp: 0,
                max_timestamp: 0,
            });
        }

        let start = dst.len();
        dst.extend_from_slice(&(timestamps.len() as u32).to_le_bytes());
        dst.extend_from_slice(&timestamps[0].to_le_bytes());

        let gaps = timestamps
            .windows(2)
            .map(|pair| pair[1].wrapping_sub(pair[0]))
            .collect::<Vec<_>>();
        for miniblock in gaps.chunks(MINIBLOCK_VALUES) {
            let minimum = *miniblock.iter().min().expect("chunks are non-empty");
            // Residuals are `gap - minimum`, which is non-negative by construction but can
            // exceed `i64::MAX` when the gaps straddle the whole range - so they are
            // carried, and packed, as unsigned.
            let width = miniblock
                .iter()
                .map(|gap| bits_needed(gap.wrapping_sub(minimum) as u64))
                .max()
                .expect("chunks are non-empty");

            write_signed_varint(dst, minimum);
            dst.push(width as u8);
            pack(
                miniblock.iter().map(|gap| gap.wrapping_sub(minimum) as u64),
                width,
                dst,
            );
        }

        Ok(TimestampBlockMetadata {
            total_count: timestamps.len(),
            compressed_size: dst.len() - start,
            // Not `first`/`last`: this codec does not require ascending input, so the
            // bounds have to be measured rather than assumed.
            min_timestamp: *timestamps.iter().min().expect("checked non-empty"),
            max_timestamp: *timestamps.iter().max().expect("checked non-empty"),
        })
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        DeltaForIterator::new(src).ok_or(CodecError::CorruptedData)
    }

    fn decompress(&self, src: &[u8], dst_timestamps: &mut [i64]) -> Result<(), CodecError> {
        let mut timestamps = self.iter(src)?;
        let count = timestamps.len();
        if dst_timestamps.len() < count {
            return Err(CodecError::LengthMismatch {
                data_len: dst_timestamps.len(),
                bitmap_bits: count,
            });
        }

        for timestamp in dst_timestamps.iter_mut().take(count) {
            *timestamp = timestamps.next().ok_or(CodecError::CorruptedData)?;
        }
        Ok(())
    }
}

#[inline]
fn bits_needed(value: u64) -> u32 {
    u64::BITS - value.leading_zeros()
}

/// Appends `values` at `width` bits each, padding the tail out to a byte boundary.
///
/// Byte-aligning every miniblock wastes under 7 bits per 128 timestamps and buys a decoder
/// that can start each miniblock from a clean accumulator.
fn pack(values: impl Iterator<Item = u64>, width: u32, dst: &mut Vec<u8>) {
    if width == 0 {
        return;
    }

    let mut buffer = 0u128;
    let mut buffered_bits = 0u32;
    for value in values {
        buffer |= (value as u128) << buffered_bits;
        buffered_bits += width;

        while buffered_bits >= u8::BITS {
            dst.push(buffer as u8);
            buffer >>= u8::BITS;
            buffered_bits -= u8::BITS;
        }
    }
    if buffered_bits != 0 {
        dst.push(buffer as u8);
    }
}

/// Reads the minimum and width at `cursor`, returning them with the offset of the payload.
fn read_miniblock_header(src: &[u8], cursor: usize) -> Option<(i64, u32, usize)> {
    let mut rest = src.get(cursor..)?;
    let before = rest.len();
    let minimum = try_read_signed_varint(&mut rest).ok()?;
    let width_offset = cursor + (before - rest.len());

    let width = u32::from(*src.get(width_offset)?);
    if width > u64::BITS {
        return None;
    }
    Some((minimum, width, width_offset + 1))
}

fn packed_bytes(count: usize, width: u32) -> Option<usize> {
    Some(count.checked_mul(width as usize)?.checked_add(7)? / 8)
}

/// A stateful iterator that streams timestamps directly from a compressed block.
pub struct DeltaForIterator<'a> {
    src: &'a [u8],
    cursor: usize,
    total_count: usize,
    emitted: usize,
    previous: i64,
    miniblock_minimum: i64,
    miniblock_width: u32,
    miniblock_mask: u128,
    miniblock_remaining: usize,
    buffer: u128,
    buffered_bits: u32,
}

impl<'a> DeltaForIterator<'a> {
    pub fn new(src: &'a [u8]) -> Option<Self> {
        if src.is_empty() {
            return Some(Self::over(src, 0, 0));
        }
        if src.len() < HEADER_LEN {
            return None;
        }

        let total_count = u32::from_le_bytes(src[0..4].try_into().ok()?) as usize;
        if total_count == 0 {
            return None;
        }
        let first = i64::from_le_bytes(src[4..HEADER_LEN].try_into().ok()?);

        // Walk the miniblock headers once so that iteration itself cannot run off the end:
        // every header has to parse, every payload has to fit, and the stream has to end
        // exactly where the last miniblock does.
        let mut cursor = HEADER_LEN;
        let mut remaining = total_count - 1;
        while remaining > 0 {
            let count = remaining.min(MINIBLOCK_VALUES);
            let (_, width, payload) = read_miniblock_header(src, cursor)?;
            let bytes = packed_bytes(count, width)?;
            let end = payload.checked_add(bytes)?;
            if end > src.len() || !padding_is_zero(src, payload, count, width) {
                return None;
            }
            cursor = end;
            remaining -= count;
        }
        if cursor != src.len() {
            return None;
        }

        Some(Self::over(src, total_count, first))
    }

    fn over(src: &'a [u8], total_count: usize, first: i64) -> Self {
        Self {
            src,
            cursor: HEADER_LEN,
            total_count,
            emitted: 0,
            previous: first,
            miniblock_minimum: 0,
            miniblock_width: 0,
            miniblock_mask: 0,
            miniblock_remaining: 0,
            buffer: 0,
            buffered_bits: 0,
        }
    }

    fn load_miniblock(&mut self) {
        // Miniblocks are byte-aligned, so whatever is left in the accumulator is padding.
        self.buffer = 0;
        self.buffered_bits = 0;

        let (minimum, width, payload) =
            read_miniblock_header(self.src, self.cursor).expect("validated by `new`");
        self.miniblock_minimum = minimum;
        self.miniblock_width = width;
        self.miniblock_mask = if width == 0 { 0 } else { (1u128 << width) - 1 };
        self.cursor = payload;
        self.miniblock_remaining = (self.total_count - self.emitted + 1).min(MINIBLOCK_VALUES);
    }
}

/// Checks that the bits past the last packed value in a miniblock are zero.
fn padding_is_zero(src: &[u8], payload: usize, count: usize, width: u32) -> bool {
    let bits = count * width as usize;
    let used = bits % 8;
    if used == 0 {
        return true;
    }
    let last = payload + bits.div_ceil(8) - 1;
    src.get(last).is_some_and(|byte| byte >> used == 0)
}

impl Iterator for DeltaForIterator<'_> {
    type Item = i64;

    fn next(&mut self) -> Option<Self::Item> {
        if self.emitted >= self.total_count {
            return None;
        }
        self.emitted += 1;

        if self.emitted == 1 {
            return Some(self.previous);
        }

        if self.miniblock_remaining == 0 {
            self.load_miniblock();
        }
        self.miniblock_remaining -= 1;

        while self.buffered_bits < self.miniblock_width {
            let byte = self.src[self.cursor];
            self.buffer |= (byte as u128) << self.buffered_bits;
            self.cursor += 1;
            self.buffered_bits += u8::BITS;
        }

        let residual = (self.buffer & self.miniblock_mask) as u64;
        self.buffer >>= self.miniblock_width;
        self.buffered_bits -= self.miniblock_width;

        let gap = self.miniblock_minimum.wrapping_add(residual as i64);
        self.previous = self.previous.wrapping_add(gap);
        Some(self.previous)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.total_count - self.emitted;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for DeltaForIterator<'_> {}

#[cfg(test)]
mod tests {
    use super::{DeltaForCodec, HEADER_LEN, MINIBLOCK_VALUES};
    use crate::series::chunks::block::delta_bitpack_codec::DeltaBitpackCodec;
    use crate::series::chunks::block::types::TimestampCodec;

    fn encode(timestamps: &[i64]) -> Vec<u8> {
        let mut encoded = Vec::new();
        let metadata = DeltaForCodec::new()
            .compress(timestamps, &mut encoded)
            .unwrap();

        assert_eq!(metadata.total_count, timestamps.len());
        assert_eq!(metadata.compressed_size, encoded.len());
        if !timestamps.is_empty() {
            assert_eq!(metadata.min_timestamp, *timestamps.iter().min().unwrap());
            assert_eq!(metadata.max_timestamp, *timestamps.iter().max().unwrap());
        }
        encoded
    }

    fn round_trip(timestamps: &[i64]) {
        let codec = DeltaForCodec::new();
        let encoded = encode(timestamps);

        let iterated = codec.iter(&encoded).unwrap().collect::<Vec<_>>();
        assert_eq!(iterated, timestamps, "iter round trip");
        assert_eq!(codec.iter(&encoded).unwrap().len(), timestamps.len());

        let mut decompressed = vec![0; timestamps.len()];
        codec.decompress(&encoded, &mut decompressed).unwrap();
        assert_eq!(decompressed, timestamps, "decompress round trip");
    }

    /// Deterministic pseudo-random gaps; the point is the shape, not the distribution.
    fn scatter(seed: u64, count: usize, span: u64) -> Vec<i64> {
        let mut state = seed | 1;
        let mut timestamp = 1_700_000_000_000i64;
        (0..count)
            .map(|_| {
                let current = timestamp;
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                timestamp += 1 + (state % span) as i64;
                current
            })
            .collect()
    }

    #[test]
    fn round_trips_a_constant_cadence() {
        let timestamps = (0..1000)
            .map(|i| 1_700_000_000_000 + i * 1000)
            .collect::<Vec<_>>();
        round_trip(&timestamps);
    }

    #[test]
    fn round_trips_shapes_that_straddle_miniblock_boundaries() {
        for count in [
            1,
            2,
            3,
            MINIBLOCK_VALUES,
            MINIBLOCK_VALUES + 1,
            2 * MINIBLOCK_VALUES + 1,
        ] {
            round_trip(&scatter(0x51ce, count, 5000));
            let cadence = (0..count as i64).map(|i| i * 250).collect::<Vec<_>>();
            round_trip(&cadence);
        }
    }

    #[test]
    fn round_trips_a_cadence_interrupted_by_outages() {
        let mut timestamps = Vec::new();
        let mut timestamp = 1_700_000_000_000i64;
        for index in 0..1000 {
            timestamps.push(timestamp);
            timestamp += if index % 337 == 336 { 3_600_000 } else { 1000 };
        }
        round_trip(&timestamps);
    }

    #[test]
    fn round_trips_negative_and_extreme_gaps() {
        // The frame of reference is signed, so descending runs cost no more than ascending
        // ones, and the residuals stay correct where the span overflows `i64`.
        round_trip(&[100, 90, 80, 70, 60]);
        round_trip(&[i64::MIN, 0, i64::MAX]);
        round_trip(&[i64::MAX, 0, i64::MIN]);
        round_trip(&[-10, -5, 0, 5, 10]);
    }

    #[test]
    fn an_empty_block_encodes_to_no_bytes() {
        let codec = DeltaForCodec::new();
        let encoded = encode(&[]);

        assert!(encoded.is_empty());
        assert_eq!(codec.iter(&encoded).unwrap().count(), 0);
    }

    #[test]
    fn rejects_payloads_it_did_not_produce() {
        let codec = DeltaForCodec::new();
        let encoded = encode(&scatter(0x9a1d, 300, 5000));

        let mut truncated = encoded.clone();
        truncated.pop();
        let mut extended = encoded.clone();
        extended.push(0);
        let mut bad_count = encoded.clone();
        bad_count[0] = bad_count[0].wrapping_add(1);
        // The tail of the last miniblock is padding and must be clear.
        let mut dirty_padding = encoded.clone();
        *dirty_padding.last_mut().unwrap() |= 0x80;

        assert!(codec.iter(&truncated).is_err());
        assert!(codec.iter(&extended).is_err());
        assert!(codec.iter(&bad_count).is_err());
        assert!(codec.iter(&dirty_padding).is_err());
        assert!(codec.iter(&encoded[..HEADER_LEN - 1]).is_err());
    }

    #[test]
    fn rejects_an_impossible_miniblock_width() {
        let codec = DeltaForCodec::new();
        let mut encoded = encode(&scatter(0x77, 200, 5000));
        // Byte 12 opens the first miniblock: a one-byte minimum, then the width.
        encoded[13] = 65;

        assert!(codec.iter(&encoded).is_err());
    }

    #[test]
    fn decompress_rejects_a_short_destination() {
        let codec = DeltaForCodec::new();
        let encoded = encode(&[10, 20, 30]);

        assert!(codec.decompress(&encoded, &mut [0; 2]).is_err());
        assert!(codec.decompress(&encoded, &mut [0; 3]).is_ok());
    }

    #[test]
    fn a_constant_cadence_costs_only_its_miniblock_headers() {
        let timestamps = (0..1024)
            .map(|i| 1_700_000_000_000 + i * 1000)
            .collect::<Vec<_>>();
        let encoded = encode(&timestamps);

        // Every gap equals its miniblock's minimum, so the residuals are all zero and the
        // width collapses to 0 - a miniblock is then just its minimum and that width byte.
        // A 1000 ms minimum zigzags to 2000, which is a two-byte varint.
        let miniblocks = (timestamps.len() - 1).div_ceil(MINIBLOCK_VALUES);
        assert_eq!(encoded.len(), HEADER_LEN + miniblocks * 3);

        let mut global = Vec::new();
        DeltaBitpackCodec::new()
            .compress(&timestamps, &mut global)
            .unwrap();
        assert!(
            encoded.len() * 10 < global.len(),
            "{} bytes vs {} for a global width",
            encoded.len(),
            global.len()
        );
    }

    #[test]
    fn an_outage_only_widens_the_miniblock_that_contains_it() {
        let mut timestamps = Vec::new();
        let mut timestamp = 1_700_000_000_000i64;
        for index in 0..1024 {
            timestamps.push(timestamp);
            timestamp += if index == 500 { 3_600_000 } else { 1000 };
        }

        let encoded = encode(&timestamps);
        let mut global = Vec::new();
        DeltaBitpackCodec::new()
            .compress(&timestamps, &mut global)
            .unwrap();

        // A global width prices all 1023 gaps at the outage's 22 bits; here only the one
        // miniblock pays, so the whole block should still cost well under 4 bits a sample.
        assert!(encoded.len() * 8 < timestamps.len() * 4);
        assert!(encoded.len() * 4 < global.len());
    }
}
