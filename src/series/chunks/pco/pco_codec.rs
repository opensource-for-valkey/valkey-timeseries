//! Lossless pcodec value-column codec.

use super::iterator::StreamState;
use crate::series::chunks::block::{BlockMetadata, CodecError, DoubleCodec};
use crate::series::chunks::{TimestampBlockMetadata, TimestampCodec};
use get_size2::GetSize;
use pco::ChunkConfig;
use pco::standalone::{simple_compress, simple_decompress, simple_decompress_into};

/// [`DoubleCodec`] backed by pcodec's adaptive numerical compressor.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, GetSize)]
pub struct PcoCodec;

impl PcoCodec {
    fn decode(src: &[u8]) -> Result<Vec<f64>, CodecError> {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        simple_decompress(src).map_err(|error| CodecError::ProviderError(error.to_string()))
    }
}

impl DoubleCodec for PcoCodec {
    type Iterator<'a> = StreamState<'a, f64>;

    fn codec_id(&self) -> &'static str {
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

        let encoded = simple_compress(data, &ChunkConfig::default())
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        let compressed_size = encoded.len();
        dst.extend_from_slice(&encoded);
        Ok(BlockMetadata {
            total_count: data.len(),
            compressed_size,
        })
    }

    fn decompress(&self, src: &[u8], dst_data: &mut [f64]) -> Result<(), CodecError> {
        simple_decompress_into(src, dst_data)
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        Ok(())
    }

    /// Pcodec is a block format like ALP: a rebuild re-encodes the whole column, and the
    /// bulk encode is the most expensive of the four encodings per sample. It wants the
    /// same larger share for the same reason - what an append pays is the number of
    /// rebuilds - and, as for ALP, the space comes back when the chunk folds its buffer in
    /// before declaring itself full.
    fn max_append_buffer_bytes(&self, chunk_budget: usize) -> usize {
        chunk_budget / 2
    }
}

#[derive(Debug, Default, Clone, Hash, PartialEq, GetSize)]
pub struct PcoTimestampCodec;

impl PcoTimestampCodec {
    fn decode(src: &[u8]) -> Result<Vec<i64>, CodecError> {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        // todo: explicitly specify double delta encoding for timestamps, as they are usually monotonically increasing
        simple_decompress(src).map_err(|error| CodecError::ProviderError(error.to_string()))
    }
}

impl TimestampCodec for PcoTimestampCodec {
    type Iterator<'a> = StreamState<'a, i64>;

    fn codec_id(&self) -> &'static str {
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
        // todo: explicitly specify double delta encoding for timestamps, as they are usually monotonically increasing
        let encoded = simple_compress(data, &ChunkConfig::default())
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        let compressed_size = encoded.len();
        dst.extend_from_slice(&encoded);
        Ok(TimestampBlockMetadata {
            total_count: data.len(),
            compressed_size,
        })
    }

    fn decompress(&self, src: &[u8], dst_data: &mut [i64]) -> Result<(), CodecError> {
        simple_decompress_into(src, dst_data)
            .map_err(|error| CodecError::ProviderError(error.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::PcoCodec;
    use crate::series::chunks::block::DoubleCodec;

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
}
