//! Exactly-reversible codecs used to exercise the block machinery on its own.
//!
//! They store raw little-endian bytes, so a failing test points at the adapter or the
//! chunk rather than at a lossy or approximate compressor.

use super::double_codec::{BlockMetadata, CodecError, DoubleCodec};
use super::timestamp_codec::{TimestampBlockMetadata, TimestampCodec};
use std::mem::{size_of, size_of_val};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        let chunks = src.chunks_exact(size_of::<f64>());
        if chunks.remainder().is_empty() {
            Ok(RawDoubleIterator(chunks))
        } else {
            Err(CodecError::CorruptedData)
        }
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

/// A value codec that decodes in fixed-size pages and counts what it decoded.
///
/// This is the shape a real page-oriented codec has - pcodec decodes a page at a time -
/// and the counter is what lets a test show that the block layer only pulls what its
/// caller asked for. The payload is the same raw little-endian doubles as
/// [`RawDoubleCodec`]; only the decode granularity differs.
#[derive(Clone, Debug)]
pub(crate) struct PagedDoubleCodec {
    page: usize,
    decoded: Arc<AtomicUsize>,
}

impl PagedDoubleCodec {
    pub(crate) fn new(page: usize, decoded: Arc<AtomicUsize>) -> Self {
        assert!(page > 0, "page size must be non-zero");
        Self { page, decoded }
    }
}

pub(crate) struct PagedDoubleIterator<'a> {
    src: &'a [u8],
    cursor: usize,
    page: Vec<f64>,
    position: usize,
    page_size: usize,
    decoded: &'a AtomicUsize,
}

impl PagedDoubleIterator<'_> {
    fn fill_page(&mut self) {
        self.page.clear();
        self.position = 0;
        while self.page.len() < self.page_size && self.cursor + size_of::<f64>() <= self.src.len() {
            let bytes = &self.src[self.cursor..self.cursor + size_of::<f64>()];
            self.page.push(f64::from_bits(u64::from_le_bytes(
                bytes.try_into().expect("chunk size"),
            )));
            self.cursor += size_of::<f64>();
        }
        self.decoded.fetch_add(self.page.len(), Ordering::Relaxed);
    }
}

impl Iterator for PagedDoubleIterator<'_> {
    type Item = f64;

    fn next(&mut self) -> Option<Self::Item> {
        if self.position == self.page.len() {
            self.fill_page();
            if self.page.is_empty() {
                return None;
            }
        }
        let value = self.page[self.position];
        self.position += 1;
        Some(value)
    }
}

impl DoubleCodec for PagedDoubleCodec {
    type Iterator<'a> = PagedDoubleIterator<'a>;

    fn codec_id(&self) -> &'static str {
        "PAGED"
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        if !src.len().is_multiple_of(size_of::<f64>()) {
            return Err(CodecError::CorruptedData);
        }
        Ok(PagedDoubleIterator {
            src,
            cursor: 0,
            page: Vec::with_capacity(self.page),
            position: 0,
            page_size: self.page,
            decoded: &self.decoded,
        })
    }

    fn compress(&self, values: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError> {
        RawDoubleCodec.compress(values, dst)
    }

    fn decompress(&self, src: &[u8], dst: &mut [f64]) -> Result<(), CodecError> {
        RawDoubleCodec.decompress(src, dst)
    }
}
