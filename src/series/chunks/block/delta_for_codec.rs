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

    fn id(&self) -> &'static str {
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
            });
        }

        let start = dst.len();
        dst.extend_from_slice(&(timestamps.len() as u32).to_le_bytes());
        dst.extend_from_slice(&timestamps[0].to_le_bytes());

        let gap_count = timestamps.len() - 1;
        for first in (0..gap_count).step_by(MINIBLOCK_VALUES) {
            let last = (first + MINIBLOCK_VALUES).min(gap_count);
            // One more timestamp than gaps: neighbouring miniblocks share the timestamp that
            // ends the last gap of one and starts the first gap of the next.
            let miniblock = &timestamps[first..=last];
            let (minimum, maximum) = gap_bounds(miniblock);
            // Residuals are `gap - minimum`, which is non-negative by construction but can
            // exceed `i64::MAX` when the gaps straddle the whole range - so they are
            // packed as unsigned. The largest residual is therefore the signed maximum
            // minus the signed minimum, even when that subtraction wraps.
            let width = bits_needed(maximum.wrapping_sub(minimum) as u64);

            write_signed_varint(dst, minimum);
            dst.push(width as u8);
            pack(miniblock, minimum, width, dst);
        }

        Ok(TimestampBlockMetadata {
            total_count: timestamps.len(),
            compressed_size: dst.len() - start,
        })
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        DeltaForIterator::new(src).ok_or(CodecError::CorruptedData)
    }

    fn decompress(&self, src: &[u8], dst_timestamps: &mut [i64]) -> Result<(), CodecError> {
        let timestamps = self.iter(src)?;
        let count = timestamps.len();
        if dst_timestamps.len() < count {
            return Err(CodecError::LengthMismatch {
                data_len: dst_timestamps.len(),
                bitmap_bits: count,
            });
        }

        // Threading an `Option` through a `Result` per timestamp costs more than decoding
        // one does; the iterator was validated by `iter`, so this counts what arrives
        // instead and checks the total once.
        let mut written = 0;
        for (slot, timestamp) in dst_timestamps.iter_mut().zip(timestamps) {
            *slot = timestamp;
            written += 1;
        }
        if written != count {
            return Err(CodecError::CorruptedData);
        }
        Ok(())
    }
}

#[inline]
fn bits_needed(value: u64) -> u32 {
    u64::BITS - value.leading_zeros()
}

/// The gaps between neighbouring `timestamps`, in order.
#[inline(always)]
fn gaps(timestamps: &[i64]) -> impl ExactSizeIterator<Item = i64> + '_ {
    timestamps
        .iter()
        .zip(&timestamps[1..])
        .map(|(previous, next)| next.wrapping_sub(*previous))
}

/// The smallest and largest gap between neighbouring `timestamps`.
///
/// A plain loop over slices, with nothing carried between iterations but the bounds, so that
/// the compiler can vectorize it.
#[inline]
fn gap_bounds(timestamps: &[i64]) -> (i64, i64) {
    let mut minimum = i64::MAX;
    let mut maximum = i64::MIN;
    for gap in gaps(timestamps) {
        minimum = minimum.min(gap);
        maximum = maximum.max(gap);
    }
    (minimum, maximum)
}

/// Appends the distance of each gap between `timestamps` above `minimum`, at `width` bits,
/// padding the tail out to a byte boundary.
///
/// Byte-aligning every miniblock wastes under 7 bits per 128 timestamps and buys a decoder
/// that can start each miniblock from a clean accumulator.
#[inline]
fn pack(timestamps: &[i64], minimum: i64, width: u32, dst: &mut Vec<u8>) {
    if width == 0 {
        return;
    }

    let gaps = gaps(timestamps);
    dst.reserve((gaps.len() * width as usize).div_ceil(8));
    let mut word = 0u64;
    let mut used_bits = 0u32;
    for gap in gaps {
        let residual = gap.wrapping_sub(minimum) as u64;
        word |= residual << used_bits;
        used_bits += width;
        if used_bits >= u64::BITS {
            dst.extend_from_slice(&word.to_le_bytes());
            used_bits -= u64::BITS;
            // The high bits of this residual that the full word had no room for.
            word = if used_bits == 0 {
                0
            } else {
                residual >> (width - used_bits)
            };
        }
    }
    dst.extend_from_slice(&word.to_le_bytes()[..used_bits.div_ceil(8) as usize]);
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

/// Bytes the decoder buffers at a time.
///
/// A value is at most 64 bits wide and the accumulator holds fewer than one width when it
/// is refilled, so a single word always covers the next value, whatever its width.
const WORD_BYTES: usize = size_of::<u64>();

fn packed_bytes(count: usize, width: u32) -> Option<usize> {
    Some(count.checked_mul(width as usize)?.checked_add(7)? / 8)
}

/// A stateful iterator that streams timestamps directly from a compressed block.
pub struct DeltaForIterator<'a> {
    src: &'a [u8],
    cursor: usize,
    /// One past the last payload byte of the current miniblock.
    ///
    /// A refill takes a whole word, which reads past the end of a short miniblock and into
    /// the next one's header; this is where that header actually starts.
    miniblock_end: usize,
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
            miniblock_end: HEADER_LEN,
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
        // Miniblocks are byte-aligned, so whatever is left in the accumulator is padding -
        // and a refill may have read beyond this miniblock, so the next header is at the
        // recorded end rather than wherever the cursor happened to stop.
        self.buffer = 0;
        self.buffered_bits = 0;
        self.cursor = self.miniblock_end;

        let (minimum, width, payload) =
            read_miniblock_header(self.src, self.cursor).expect("validated by `new`");
        let count = (self.total_count - self.emitted + 1).min(MINIBLOCK_VALUES);
        self.miniblock_minimum = minimum;
        self.miniblock_width = width;
        self.miniblock_mask = if width == 0 { 0 } else { (1u128 << width) - 1 };
        self.cursor = payload;
        self.miniblock_end = payload + packed_bytes(count, width).expect("validated by `new`");
        self.miniblock_remaining = count;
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

    /// Inlined unconditionally, which is worth about a third of the decode time.
    ///
    /// This is large enough that LLVM declines to inline it into a consumer's loop even
    /// under `#[inline]`, and once it is a call the iterator's state has to live in memory
    /// across every iteration instead of in registers - the accumulator and the cursor
    /// most of all. Measured over 4096 timestamps, leaving that to the inliner costs 23%
    /// on a constant cadence and 46% on a cadence broken by outages.
    #[inline(always)]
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

        // A constant cadence packs to width 0: every gap is its miniblock's minimum and
        // there is no payload at all, so the accumulator can be skipped entirely.
        if self.miniblock_width == 0 {
            self.previous = self.previous.wrapping_add(self.miniblock_minimum);
            return Some(self.previous);
        }

        // One unaligned load covers a value of any width, where taking a byte at a time
        // takes up to eight. Only the last few values of a block, where a word would read
        // off the end, fall back to bytes.
        if self.buffered_bits < self.miniblock_width {
            let word = self
                .src
                .get(self.cursor..)
                .and_then(<[u8]>::first_chunk::<WORD_BYTES>);
            if let Some(word) = word {
                self.buffer |= u128::from(u64::from_le_bytes(*word)) << self.buffered_bits;
                self.cursor += WORD_BYTES;
                self.buffered_bits += u64::BITS;
            } else {
                while self.buffered_bits < self.miniblock_width {
                    self.buffer |= u128::from(self.src[self.cursor]) << self.buffered_bits;
                    self.cursor += 1;
                    self.buffered_bits += u8::BITS;
                }
            }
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
    use crate::common::encoding::write_signed_varint;
    use crate::series::chunks::block::delta_bitpack_codec::DeltaBitpackCodec;
    use crate::series::chunks::block::types::TimestampCodec;

    fn encode(timestamps: &[i64]) -> Vec<u8> {
        let mut encoded = Vec::new();
        let metadata = DeltaForCodec::new()
            .compress(timestamps, &mut encoded)
            .unwrap();

        assert_eq!(metadata.total_count, timestamps.len());
        assert_eq!(metadata.compressed_size, encoded.len());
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

    /// The format written the obvious way: one value at a time, one bit at a time.
    fn reference_encode(timestamps: &[i64]) -> Vec<u8> {
        let mut encoded = Vec::new();
        let Some(first) = timestamps.first() else {
            return encoded;
        };
        encoded.extend_from_slice(&(timestamps.len() as u32).to_le_bytes());
        encoded.extend_from_slice(&first.to_le_bytes());

        let gaps = timestamps
            .windows(2)
            .map(|pair| pair[1].wrapping_sub(pair[0]))
            .collect::<Vec<_>>();
        for miniblock in gaps.chunks(MINIBLOCK_VALUES) {
            let minimum = *miniblock.iter().min().unwrap();
            let maximum = *miniblock.iter().max().unwrap();
            let width = u64::BITS - (maximum.wrapping_sub(minimum) as u64).leading_zeros();
            write_signed_varint(&mut encoded, minimum);
            encoded.push(width as u8);

            let mut payload = vec![0u8; (miniblock.len() * width as usize).div_ceil(8)];
            for (index, gap) in miniblock.iter().enumerate() {
                let residual = gap.wrapping_sub(minimum) as u64;
                for bit in 0..width as usize {
                    let position = index * width as usize + bit;
                    payload[position / 8] |= ((residual >> bit & 1) as u8) << (position % 8);
                }
            }
            encoded.extend_from_slice(&payload);
        }
        encoded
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
    fn round_trips_every_miniblock_width() {
        // The decoder refills its accumulator a word at a time and falls back to single
        // bytes where a word would read off the end of the block, so every width has to
        // come back out of both paths. Alternating between the minimum gap and one span
        // above it pins each miniblock to exactly the width under test.
        for width in 0..=u64::BITS {
            let span = if width == 0 {
                0
            } else {
                u64::MAX >> (u64::BITS - width)
            };

            let mut timestamp = 0i64;
            let mut timestamps = vec![timestamp];
            for index in 0..2 * MINIBLOCK_VALUES + 3 {
                let residual = if index % 2 == 0 { 0 } else { span };
                timestamp = timestamp.wrapping_add(i64::MIN.wrapping_add(residual as i64));
                timestamps.push(timestamp);
            }

            // A minimum of `i64::MIN` zigzags to `u64::MAX`, a ten-byte varint, so the
            // width byte of the first miniblock sits right behind it.
            let encoded = encode(&timestamps);
            assert_eq!(encoded[HEADER_LEN + 10], width as u8, "width {width}");
            round_trip(&timestamps);
        }
    }

    #[test]
    fn encodes_the_reference_bytes_at_every_width_and_length() {
        // The encoder packs whole words and flushes a partial one, so what matters is where
        // a miniblock ends relative to a word: lengths on both sides of every boundary, at
        // every width.
        let mut state = 0x2545_f491_4f6c_dd1du64;
        for width in 0..=u64::BITS {
            let mask = u64::MAX.checked_shr(u64::BITS - width).unwrap_or(0);
            for gaps in [0, 1, 2, 7, 8, 9, 63, 64, 65, 127, 128, 129, 256, 300] {
                let mut timestamp = 1_700_000_000_000i64;
                let mut timestamps = vec![timestamp];
                for index in 0..gaps {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    // Both ends of the range, so each miniblock of two or more gaps is
                    // exactly this wide.
                    let residual = match index % MINIBLOCK_VALUES {
                        0 => 0,
                        1 => mask,
                        _ => state & mask,
                    };
                    timestamp = timestamp.wrapping_add((residual as i64).wrapping_sub(17));
                    timestamps.push(timestamp);
                }
                assert_eq!(
                    encode(&timestamps),
                    reference_encode(&timestamps),
                    "width {width}, {gaps} gaps"
                );
            }
        }
    }

    #[test]
    fn compress_appends_after_what_the_destination_holds() {
        let timestamps = scatter(0xbeef, 200, 5000);
        let mut encoded = vec![0xAB; 5];
        let metadata = DeltaForCodec::new()
            .compress(&timestamps, &mut encoded)
            .unwrap();

        assert_eq!(encoded[..5], [0xAB; 5]);
        assert_eq!(encoded[5..], reference_encode(&timestamps));
        assert_eq!(metadata.compressed_size, encoded.len() - 5);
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
