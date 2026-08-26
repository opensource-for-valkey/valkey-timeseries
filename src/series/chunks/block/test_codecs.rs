//! Exactly-reversible codecs used to exercise the block machinery on its own.
//!
//! They store raw little-endian bytes, so a failing test points at the adapter or the
//! chunk rather than at a lossy or approximate compressor.

use super::double_codec::{BlockMetadata, CodecError, DoubleCodec};
use super::timestamp_codec::{TimestampBlockMetadata, TimestampCodec};

#[derive(Clone, Debug, Default)]
pub(crate) struct RawDoubleCodec;

pub(crate) struct RawDoubleIterator<'a>(std::slice::ChunksExact<'a, u8>);

impl Iterator for RawDoubleIterator<'_> {
    type Item = f64;

    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .next()
            .map(|bytes| f64::from_bits(u64::from_le_bytes(bytes.try_into().expect("chunk size"))))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for RawDoubleIterator<'_> {}

impl DoubleCodec for RawDoubleCodec {
    type Iterator<'a> = RawDoubleIterator<'a>;

    fn codec_id(&self) -> &'static str {
        "RAW"
    }

    fn compress(&self, values: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError> {
        let start = dst.len();
        for &value in values {
            dst.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Ok(BlockMetadata {
            total_count: values.len(),
            valid_count: values.len(),
            compressed_size: dst.len() - start,
            has_nulls: false,
        })
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        let chunks = src.chunks_exact(size_of::<f64>());
        if chunks.remainder().is_empty() {
            Ok(RawDoubleIterator(chunks))
        } else {
            Err(CodecError::CorruptedData)
        }
    }

    fn decompress(&self, src: &[u8], dst: &mut [f64]) -> Result<(), CodecError> {
        if src.len() != size_of_val(dst) {
            return Err(CodecError::CorruptedData);
        }
        for (value, bytes) in dst.iter_mut().zip(src.chunks_exact(8)) {
            *value = f64::from_bits(u64::from_le_bytes(bytes.try_into().unwrap()));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RawTimestampCodec;

pub(crate) struct RawTimestampIterator<'a>(std::slice::ChunksExact<'a, u8>);

impl Iterator for RawTimestampIterator<'_> {
    type Item = i64;

    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .next()
            .map(|bytes| i64::from_le_bytes(bytes.try_into().expect("chunk size")))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for RawTimestampIterator<'_> {}

impl TimestampCodec for RawTimestampCodec {
    type Iterator<'a> = RawTimestampIterator<'a>;

    fn codec_id(&self) -> &'static str {
        "RAW"
    }

    fn compress(
        &self,
        timestamps: &[i64],
        dst: &mut Vec<u8>,
    ) -> Result<TimestampBlockMetadata, CodecError> {
        let start = dst.len();
        for timestamp in timestamps {
            dst.extend_from_slice(&timestamp.to_le_bytes());
        }
        Ok(TimestampBlockMetadata {
            total_count: timestamps.len(),
            compressed_size: dst.len() - start,
            min_timestamp: timestamps.first().copied().unwrap_or_default(),
            max_timestamp: timestamps.last().copied().unwrap_or_default(),
        })
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        let chunks = src.chunks_exact(size_of::<i64>());
        if chunks.remainder().is_empty() {
            Ok(RawTimestampIterator(chunks))
        } else {
            Err(CodecError::CorruptedData)
        }
    }

    fn decompress(&self, src: &[u8], dst: &mut [i64]) -> Result<(), CodecError> {
        if src.len() != size_of_val(dst) {
            return Err(CodecError::CorruptedData);
        }
        for (timestamp, bytes) in dst.iter_mut().zip(src.chunks_exact(8)) {
            *timestamp = i64::from_le_bytes(bytes.try_into().unwrap());
        }
        Ok(())
    }
}
