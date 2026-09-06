//! Lossless pcodec value-column codec.

use super::iterator::StreamState;
use crate::series::chunks::block::{BlockMetadata, CodecError, DoubleCodec};
use crate::series::chunks::{TimestampBlockMetadata, TimestampCodec};
use get_size2::GetSize;
use pco::standalone::{simple_compress, simple_decompress, simple_decompress_into};
use pco::{ChunkConfig, DeltaSpec};

/// [`DoubleCodec`] backed by pcodec's adaptive numerical compressor.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, GetSize)]
pub struct PcoCodec;

impl PcoCodec {
    /// Block length at and above which a value column encodes at
    /// [`Self::LARGE_BLOCK_LEVEL`] instead of pcodec's default.
    const LARGE_BLOCK_LEN: usize = 1024;

    /// Compression level for blocks of [`Self::LARGE_BLOCK_LEN`] values or more.
    const LARGE_BLOCK_LEVEL: usize = 7;

    /// The compression level to encode a block of `len` values at.
    ///
    /// A level is not a fixed amount of work. Pcodec turns it into the width of the bin
    /// search it runs over the column - `floor(log2(len)) - 4`, or the level itself where
    /// that is smaller - so a level only starts costing what it names once the block grows
    /// long enough for the length term to reach it. The default level of 8 reaches that
    /// point at 4096 values, and the encode goes superlinear the moment it does: a drift
    /// column costs 70us at 1000 values and 426us at 4096 - six times the work for four
    /// times the data, and it buys under 1% of the bytes.
    ///
    /// Level 7 holds the search one step below that ceiling, so however far a block runs
    /// it never searches wider than 2^7 bins. That is worth 2.2x at 4096 values and 1.6x
    /// at 16384 while tracking level 8's output closely enough to stay inside the
    /// compression baseline's regression gate; level 6 is faster again, but costs
    /// `counter` and `bursty_q2` more than 5% of their ratio over a full 4KB chunk.
    /// Shorter blocks keep the default, where pcodec's own length term already holds the
    /// width down and lowering the level would only cost bytes.
    fn compression_level(len: usize) -> usize {
        let default = ChunkConfig::default().compression_level;
        if len >= Self::LARGE_BLOCK_LEN {
            Self::LARGE_BLOCK_LEVEL.min(default)
        } else {
            default
        }
    }

    fn compression_config(len: usize) -> ChunkConfig {
        ChunkConfig::default().with_compression_level(Self::compression_level(len))
    }

    fn decode(src: &[u8]) -> Result<Vec<f64>, CodecError> {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        simple_decompress(src).map_err(|error| CodecError::ProviderError(error.to_string()))
    }
}

impl DoubleCodec for PcoCodec {
    type Iterator<'a> = StreamState<'a, f64>;

    fn id(&self) -> &'static str {
        "PCO"
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        StreamState::new(src)
    }

    fn compress(&self, data: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError> {
        if data.is_empty() {
            return Ok(BlockMetadata {
                total_count: 0,
                compressed_size: 0,
            });
        }

        let encoded = simple_compress(data, &Self::compression_config(data.len()))
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        let compressed_size = encoded.len();
        dst.extend_from_slice(&encoded);
        Ok(BlockMetadata {
            total_count: data.len(),
            compressed_size,
        })
    }

    fn decompress(&self, src: &[u8], dst_data: &mut [f64]) -> Result<(), CodecError> {
        if src.is_empty() {
            return Ok(());
        }

        let progress = simple_decompress_into(src, dst_data)
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        if progress.finished {
            return Ok(());
        }

        // `dst_data` was too short to hold every value: `simple_decompress_into` does not
        // treat that as an error, it just leaves `progress.finished` false. Fall back to a
        // full decode to report the count `dst_data` needed to hold, mirroring the other
        // codecs' `LengthMismatch`. This path only runs when the caller already misused the
        // API, so paying for a second decode here is fine.
        let total = Self::decode(src)?.len();
        Err(CodecError::LengthMismatch {
            data_len: dst_data.len(),
            bitmap_bits: total,
        })
    }

    /// Pcodec is a block format: a rebuild re-encodes the whole column, and its bulk
    /// encode is the most expensive of the four encodings per sample. That is why it
    /// takes a larger share of the budget than a streaming codec would - what an append
    /// pays is the number of rebuilds - and the space comes back when the chunk folds its
    /// buffer in before declaring itself full.
    fn max_append_buffer_bytes(&self, chunk_budget: usize) -> usize {
        chunk_budget / 2
    }
}

#[derive(Debug, Default, Clone, Hash, PartialEq, GetSize)]
pub struct PcoTimestampCodec;

impl PcoTimestampCodec {
    /// Block length at and above which a timestamp column encodes at
    /// [`Self::LARGE_BLOCK_LEVEL`] instead of pcodec's default. Far below the value
    /// column's threshold, for the reason [`Self::compression_level`] gives.
    const LARGE_BLOCK_LEN: usize = 64;

    /// Compression level for blocks of [`Self::LARGE_BLOCK_LEN`] timestamps or more.
    const LARGE_BLOCK_LEVEL: usize = 6;

    /// The compression level to encode a block of `len` timestamps at.
    ///
    /// The same bin-search width that drives [`PcoCodec::compression_level`] applies here,
    /// but a timestamp column reaches it from a very different place. Under
    /// [`DeltaSpec::TryConsecutive`] a regular grid collapses to constant deltas, leaving
    /// the encoder one bin and nothing to search: every level produces the same bytes in
    /// the same time, so this choice is invisible to the series that make up most of a
    /// normal workload. It is jittered and irregular grids, whose deltas keep a real
    /// distribution, that pay for the search and gain from capping it.
    ///
    /// Those gain more from level 6 than from the value column's 7, which is why the two
    /// differ. Pcodec rounds a level above the length term down to the same width as its
    /// neighbour, and for a timestamp column level 7 lands on level 8's width at half the
    /// block lengths in the sweep - 512 and 2048 measure at 1.00x, no work saved. Level 6
    /// stays below it throughout: 1.3x to 2.3x across the range, for at most 0.8% of the
    /// bytes and often fewer of them than level 8 spends.
    ///
    /// The step also comes far sooner than the value column's. There, a short block has
    /// nothing to give: pcodec's length term already holds the width to where level 8
    /// would put it, so lowering the level buys no time and only costs bytes. Here level 6
    /// sits one width below level 8 at every length from 64 values up, and on a jittered
    /// or irregular grid that is worth 1.1x to 1.5x while the encoded bytes stay identical
    /// out to about 160 values and within 0.8% past that. This matters most to the small
    /// blocks: an irregular series fills a 1k chunk at around 110 timestamps and a 4k
    /// chunk at around 500, so a threshold up at the value column's 1024 would have missed
    /// every chunk such a series actually writes. Below 64 the encode is a few microseconds
    /// either way and the difference disappears into fixed overhead.
    fn compression_level(len: usize) -> usize {
        let default = ChunkConfig::default().compression_level;
        if len >= Self::LARGE_BLOCK_LEN {
            Self::LARGE_BLOCK_LEVEL.min(default)
        } else {
            default
        }
    }

    fn compression_config(len: usize) -> ChunkConfig {
        ChunkConfig::default()
            .with_compression_level(Self::compression_level(len))
            .with_delta_spec(DeltaSpec::TryConsecutive(2))
    }

    fn decode(src: &[u8]) -> Result<Vec<i64>, CodecError> {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        simple_decompress(src).map_err(|error| CodecError::ProviderError(error.to_string()))
    }
}

impl TimestampCodec for PcoTimestampCodec {
    type Iterator<'a> = StreamState<'a, i64>;

    fn id(&self) -> &'static str {
        "PCO"
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        StreamState::new(src)
    }

    fn compress(
        &self,
        data: &[i64],
        dst: &mut Vec<u8>,
    ) -> Result<TimestampBlockMetadata, CodecError> {
        if data.is_empty() {
            return Ok(TimestampBlockMetadata {
                total_count: 0,
                compressed_size: 0,
            });
        }
        let encoded = simple_compress(data, &Self::compression_config(data.len()))
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        let compressed_size = encoded.len();
        dst.extend_from_slice(&encoded);
        Ok(TimestampBlockMetadata {
            total_count: data.len(),
            compressed_size,
        })
    }

    fn decompress(&self, src: &[u8], dst_data: &mut [i64]) -> Result<(), CodecError> {
        if src.is_empty() {
            return Ok(());
        }

        let progress = simple_decompress_into(src, dst_data)
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        if progress.finished {
            return Ok(());
        }

        // See the value-column `decompress` above: `dst_data` was too short, and a full
        // decode is the only way to report how short.
        let total = Self::decode(src)?.len();
        Err(CodecError::LengthMismatch {
            data_len: dst_data.len(),
            bitmap_bits: total,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{PcoCodec, PcoTimestampCodec};
    use crate::series::chunks::block::{DoubleCodec, TimestampCodec};
    use pco::ChunkConfig;
    use pco::standalone::simple_compress;

    #[test]
    fn round_trips_float_bits() {
        let values = [
            -0.0,
            0.0,
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0042),
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
            f64::MIN,
        ];
        let codec = PcoCodec;
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();

        let decoded = codec.iter(&encoded).unwrap().collect::<Vec<_>>();
        assert_eq!(
            decoded
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>(),
            values.map(f64::to_bits)
        );
    }

    /// Long blocks step down a level; short ones keep pcodec's default, where its own
    /// length term already holds the bin search to the same width.
    #[test]
    fn value_compression_level_steps_down_for_long_blocks() {
        let default = ChunkConfig::default().compression_level;
        assert_eq!(PcoCodec::compression_level(0), default);
        assert_eq!(PcoCodec::compression_level(1), default);
        assert_eq!(PcoCodec::compression_level(1023), default);
        assert_eq!(PcoCodec::compression_level(1024), 7);
        assert_eq!(PcoCodec::compression_level(1_000_000), 7);
        // The step never asks pcodec for more work than its own default would.
        for len in [0, 1, 512, 1023, 1024, 65_536] {
            assert!(PcoCodec::compression_level(len) <= default);
        }
    }

    /// The level is an encoder-side knob - pcodec does not record it in the payload - so
    /// both sides of the step have to round-trip bit-for-bit through the same decoder.
    #[test]
    fn round_trips_float_bits_on_both_sides_of_the_level_step() {
        let codec = PcoCodec;
        for len in [1023usize, 1024, 4096] {
            let values = (0..len)
                .map(|index| match index % 97 {
                    0 => f64::NAN,
                    1 => f64::from_bits(0x7ff8_0000_0000_0042),
                    2 => f64::INFINITY,
                    3 => -0.0,
                    other => (index as f64) * 0.125 - (other as f64),
                })
                .collect::<Vec<f64>>();

            let mut encoded = Vec::new();
            let metadata = codec.compress(&values, &mut encoded).unwrap();
            assert_eq!(metadata.total_count, len);

            let decoded = codec.iter(&encoded).unwrap().collect::<Vec<_>>();
            assert_eq!(
                decoded
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>(),
                values
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>(),
                "round trip differs at len {len}"
            );
        }
    }

    #[test]
    fn rejects_invalid_and_truncated_payloads() {
        let codec = PcoCodec;
        let mut encoded = Vec::new();
        codec.compress(&[1.0, 2.0, 3.0], &mut encoded).unwrap();
        let mut truncated = encoded.clone();
        truncated.pop();

        assert!(codec.iter(b"not a PCO block").is_err());
        assert!(codec.iter(&truncated).is_err());
    }

    #[test]
    fn decompress_rejects_a_short_destination_and_accepts_an_oversized_one() {
        let codec = PcoCodec;
        let mut encoded = Vec::new();
        codec.compress(&[1.0, 2.0, 3.0], &mut encoded).unwrap();

        assert!(codec.decompress(&encoded, &mut [0.0; 2]).is_err());

        let mut exact = [0.0; 3];
        codec.decompress(&encoded, &mut exact).unwrap();
        assert_eq!(exact, [1.0, 2.0, 3.0]);

        let mut oversized = [f64::NAN; 5];
        codec.decompress(&encoded, &mut oversized).unwrap();
        assert_eq!(&oversized[..3], &[1.0, 2.0, 3.0]);
    }

    #[test]
    fn decompress_of_empty_input_matches_iter_and_writes_nothing() {
        let codec = PcoCodec;
        let mut encoded = Vec::new();
        codec.compress(&[], &mut encoded).unwrap();
        assert!(encoded.is_empty());

        let mut dst = [f64::NAN; 2];
        codec.decompress(&encoded, &mut dst).unwrap();
        assert!(dst.iter().all(|value| value.is_nan()));
        assert!(codec.iter(&encoded).unwrap().next().is_none());
    }

    /// Timestamps step down to their own level, and do it far sooner than values - a
    /// jittered series fills a 1k chunk well under the value column's threshold.
    #[test]
    fn timestamp_compression_level_steps_down_sooner_than_values() {
        let default = ChunkConfig::default().compression_level;
        assert_eq!(PcoTimestampCodec::compression_level(0), default);
        assert_eq!(PcoTimestampCodec::compression_level(63), default);
        assert_eq!(PcoTimestampCodec::compression_level(64), 6);
        assert_eq!(PcoTimestampCodec::compression_level(1_000_000), 6);
        for len in [0, 1, 63, 64, 1024, 65_536] {
            assert!(PcoTimestampCodec::compression_level(len) <= default);
        }
        // The block lengths a 1k and a 4k chunk reach on an irregular grid, which the
        // value column's threshold would have left at the default.
        for len in [110, 534] {
            assert_eq!(PcoTimestampCodec::compression_level(len), 6);
            assert_eq!(PcoCodec::compression_level(len), default);
        }
    }

    /// A jittered grid is the case the level actually reaches - a regular one collapses to
    /// constant deltas at every level - so it has to round-trip on both sides of the step.
    #[test]
    fn timestamps_round_trip_on_both_sides_of_the_level_step() {
        let codec = PcoTimestampCodec;
        for len in [63usize, 64, 1023, 4096] {
            let timestamps = (0..len)
                .map(|index| {
                    let jitter = (index as i64 * 2_654_435_761) % 97 - 48;
                    1_700_000_000_000 + index as i64 * 1_000 + jitter
                })
                .collect::<Vec<i64>>();

            let mut encoded = Vec::new();
            let metadata = codec.compress(&timestamps, &mut encoded).unwrap();
            assert_eq!(metadata.total_count, len);
            assert_eq!(
                codec.iter(&encoded).unwrap().collect::<Vec<_>>(),
                timestamps,
                "round trip differs at len {len}"
            );
        }
    }

    #[test]
    fn timestamps_round_trip_with_second_order_deltas() {
        let timestamps = [
            i64::MIN,
            i64::MIN + 1,
            -1,
            0,
            1,
            1_700_000_000_000,
            i64::MAX,
        ];
        let codec = PcoTimestampCodec;
        let mut encoded = Vec::new();
        let metadata = codec.compress(&timestamps, &mut encoded).unwrap();

        assert_eq!(metadata.total_count, timestamps.len());
        assert_eq!(
            codec.iter(&encoded).unwrap().collect::<Vec<_>>(),
            timestamps
        );
    }

    #[test]
    fn timestamps_decompress_rejects_a_short_destination_and_accepts_an_oversized_one() {
        let codec = PcoTimestampCodec;
        let mut encoded = Vec::new();
        codec.compress(&[10, 20, 30], &mut encoded).unwrap();

        assert!(codec.decompress(&encoded, &mut [0; 2]).is_err());

        let mut exact = [0; 3];
        codec.decompress(&encoded, &mut exact).unwrap();
        assert_eq!(exact, [10, 20, 30]);

        let mut oversized = [-1; 5];
        codec.decompress(&encoded, &mut oversized).unwrap();
        assert_eq!(&oversized[..3], &[10, 20, 30]);
    }

    #[test]
    fn timestamps_decompress_of_empty_input_matches_iter_and_writes_nothing() {
        let codec = PcoTimestampCodec;
        let mut encoded = Vec::new();
        codec.compress(&[], &mut encoded).unwrap();
        assert!(encoded.is_empty());

        let mut dst = [-1; 2];
        codec.decompress(&encoded, &mut dst).unwrap();
        assert_eq!(dst, [-1, -1]);
        assert!(codec.iter(&encoded).unwrap().next().is_none());
    }

    #[test]
    fn timestamps_decode_payloads_written_with_legacy_auto_delta() {
        let timestamps = (0..1024)
            .map(|index| 1_700_000_000_000 + index * 1_000)
            .collect::<Vec<i64>>();
        let encoded = simple_compress(&timestamps, &ChunkConfig::default()).unwrap();

        assert_eq!(
            PcoTimestampCodec
                .iter(&encoded)
                .unwrap()
                .collect::<Vec<_>>(),
            timestamps
        );
    }
}
