use std::convert::TryInto;
use std::fmt::Debug;

use super::double_codec::CodecError;

/// Metadata describing a compressed timestamp block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimestampBlockMetadata {
    pub total_count: usize,
    pub compressed_size: usize,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
}

/// Trait for a pluggable i64 timestamp compression codec.
pub trait TimestampCodec: Send + Sync + Debug {
    /// Iterator over the timestamps encoded in a compressed buffer.
    type Iterator<'a>: Iterator<Item = i64> + 'a
    where
        Self: 'a;

    fn codec_id(&self) -> &'static str;

    /// Compresses monotonically increasing timestamps into `dst`.
    fn compress(
        &self,
        timestamps: &[i64],
        dst: &mut Vec<u8>,
    ) -> Result<TimestampBlockMetadata, CodecError>;

    /// Validates `src` and returns an iterator over its decompressed timestamps.
    ///
    /// Implementations must return an error if `src` could not have been
    /// produced by [`TimestampCodec::compress`]. Once constructed, the
    /// iterator yields only decoded timestamps and is therefore infallible.
    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError>;

    /// Decompresses data directly into a pre-allocated destination slice.
    fn decompress(&self, src: &[u8], dst_timestamps: &mut [i64]) -> Result<(), CodecError>;
}

/// A timestamp block is an anchor timestamp followed by bit-packed unsigned gaps.
///
/// Timestamps are assumed to be monotonically increasing. That makes each gap
/// unsigned, so this codec needs neither delta-of-delta state nor ZigZag encoding.
#[derive(Clone, Debug, Default)]
pub struct DeltaBitpackCodec;

impl DeltaBitpackCodec {
    pub fn new() -> Self {
        Self
    }

    #[inline]
    fn bits_needed(value: u64) -> u32 {
        (u64::BITS - value.leading_zeros()).max(1)
    }
}

impl TimestampCodec for DeltaBitpackCodec {
    type Iterator<'a> = DeltaBitpackIterator<'a>;

    fn codec_id(&self) -> &'static str {
        "DELTA_BITPACK"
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
        let first = timestamps[0];
        let last = *timestamps.last().unwrap();
        let max_gap = timestamps
            .windows(2)
            .map(|pair| pair[1].wrapping_sub(pair[0]) as u64)
            .max()
            .unwrap_or(0);
        let bits_per_gap = Self::bits_needed(max_gap);

        dst.extend_from_slice(&(timestamps.len() as u32).to_le_bytes());
        dst.extend_from_slice(&first.to_le_bytes());

        if timestamps.len() > 1 {
            dst.push(bits_per_gap as u8);

            let mut buffer = 0u128;
            let mut buffered_bits = 0u32;
            for pair in timestamps.windows(2) {
                let gap = pair[1].wrapping_sub(pair[0]) as u64;
                buffer |= (gap as u128) << buffered_bits;
                buffered_bits += bits_per_gap;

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

        Ok(TimestampBlockMetadata {
            total_count: timestamps.len(),
            compressed_size: dst.len() - start,
            min_timestamp: first,
            max_timestamp: last,
        })
    }

    fn decompress(&self, src: &[u8], dst_timestamps: &mut [i64]) -> Result<(), CodecError> {
        let mut timestamps = self.iter(src)?;
        if dst_timestamps.len() < timestamps.len() {
            return Err(CodecError::LengthMismatch {
                data_len: dst_timestamps.len(),
                bitmap_bits: timestamps.len(),
            });
        }

        for timestamp in dst_timestamps.iter_mut().take(timestamps.len()) {
            *timestamp = timestamps.next().ok_or(CodecError::CorruptedData)?;
        }
        Ok(())
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        DeltaBitpackIterator::new(src).ok_or(CodecError::CorruptedData)
    }
}

/// A stateful iterator that streams timestamps directly from a compressed block.
pub struct DeltaBitpackIterator<'a> {
    src: &'a [u8],
    current_ptr: usize,
    total_count: usize,
    current_idx: usize,
    bits_per_gap: u32,
    bit_mask: u128,
    buffer: u128,
    buffered_bits: u32,
    previous: i64,
}

impl<'a> DeltaBitpackIterator<'a> {
    pub fn new(src: &'a [u8]) -> Option<Self> {
        if src.is_empty() {
            return Some(Self {
                src,
                current_ptr: 0,
                total_count: 0,
                current_idx: 0,
                bits_per_gap: 0,
                bit_mask: 0,
                buffer: 0,
                buffered_bits: 0,
                previous: 0,
            });
        }

        if src.len() < 12 {
            return None;
        }

        let total_count = u32::from_le_bytes(src[0..4].try_into().ok()?) as usize;
        if total_count == 0 {
            return None;
        }
        let first = i64::from_le_bytes(src[4..12].try_into().ok()?);
        let (current_ptr, bits_per_gap) = match total_count {
            1 => (12, 0),
            _ if src.len() >= 13 => (13, src[12] as u32),
            _ => return None,
        };

        if total_count > 1 && !(1..=u64::BITS).contains(&bits_per_gap) {
            return None;
        }

        let gap_bits = total_count
            .saturating_sub(1)
            .checked_mul(bits_per_gap as usize)?;
        let gap_bytes = gap_bits.checked_add(7)? / 8;
        if src.len().checked_sub(current_ptr)? != gap_bytes {
            return None;
        }
        if !gap_bits.is_multiple_of(8) {
            let used_bits = gap_bits % 8;
            let padding_mask = !((1u8 << used_bits) - 1);
            if src.last().is_some_and(|byte| byte & padding_mask != 0) {
                return None;
            }
        }

        Some(Self {
            src,
            current_ptr,
            total_count,
            current_idx: 0,
            bits_per_gap,
            bit_mask: (1u128 << bits_per_gap) - 1,
            buffer: 0,
            buffered_bits: 0,
            previous: first,
        })
    }

    #[inline]
    fn len(&self) -> usize {
        self.total_count
    }
}

impl Iterator for DeltaBitpackIterator<'_> {
    type Item = i64;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current_idx >= self.total_count {
            return None;
        }
        self.current_idx += 1;

        if self.current_idx == 1 {
            return Some(self.previous);
        }

        while self.buffered_bits < self.bits_per_gap {
            let byte = self.src[self.current_ptr];
            self.buffer |= (byte as u128) << self.buffered_bits;
            self.current_ptr += 1;
            self.buffered_bits += u8::BITS;
        }

        let gap = self.buffer & self.bit_mask;
        self.buffer >>= self.bits_per_gap;
        self.buffered_bits -= self.bits_per_gap;
        self.previous = self.previous.wrapping_add(gap as i64);
        Some(self.previous)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.total_count - self.current_idx;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for DeltaBitpackIterator<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_monotonic_timestamps() {
        let timestamps = [-10, 0, 1, 1_000, 1_001, i64::MAX];
        let mut compressed = Vec::new();
        DeltaBitpackCodec::new()
            .compress(&timestamps, &mut compressed)
            .unwrap();

        let mut decoded = [0; 6];
        DeltaBitpackCodec::new()
            .decompress(&compressed, &mut decoded)
            .unwrap();
        assert_eq!(decoded, timestamps);
    }

    #[test]
    fn iterator_rejects_a_truncated_payload() {
        let codec = DeltaBitpackCodec::new();
        let mut compressed = Vec::new();
        codec.compress(&[1, 2, 3], &mut compressed).unwrap();
        let mut extended = compressed.clone();
        extended.push(0);
        let mut invalid_padding = compressed.clone();
        *invalid_padding.last_mut().unwrap() |= 0x80;
        compressed.pop();

        assert!(codec.iter(&compressed).is_err());
        assert!(codec.iter(&extended).is_err());
        assert!(codec.iter(&invalid_padding).is_err());
    }

    #[test]
    fn iterator_accepts_an_empty_compressed_block() {
        let codec = DeltaBitpackCodec::new();
        let mut compressed = Vec::new();
        codec.compress(&[], &mut compressed).unwrap();

        assert_eq!(codec.iter(&compressed).unwrap().count(), 0);
    }
}
