use std::fmt::Debug;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum CodecError {
    #[error("I/O error encountered: {0}")]
    Io(#[from] std::io::Error),
    #[error("Block layout corruption or invalid magic bytes")]
    CorruptedData,
    #[error(
        "Vector length mismatch: data slice length ({data_len}) must match bitmap bits ({bitmap_bits})"
    )]
    LengthMismatch { data_len: usize, bitmap_bits: usize },
    #[error("Invalid block size: {0}. ALP requires vector chunks to be multiples of 1,024.")]
    InvalidBlockSize(usize),
    #[error("Provider specific compression error: {0}")]
    ProviderError(String),
}

/// Metadata describing the compressed payload. Stored in your TSDB block catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockMetadata {
    /// Number of floating point values (including nulls) represented in this block.
    pub total_count: usize,
    /// Number of valid (non-null) samples in this block.
    pub valid_count: usize,
    /// Length of the compressed binary byte payload.
    pub compressed_size: usize,
    /// Indicates if this block contains any null values at all (optimizes query paths).
    pub has_nulls: bool,
}

/// A highly optimized trait for pluggable f64 time-series column codecs.
/// Designed for zero-allocation query execution loops.
pub trait DoubleCodec: Send + Sync + Debug {
    /// Iterator over the values encoded in a compressed buffer.
    type Iterator<'a>: Iterator<Item = f64> + 'a
    where
        Self: 'a;

    /// Returns the unique identifying tag for this codec (e.g., "ALP", "PCO").
    /// Useful for block serialization headers.
    fn codec_id(&self) -> &'static str;

    /// Compresses a slice of `f64` data and its associated bitpacked validity mask.
    ///
    /// # Arguments
    /// * `data` - The array of raw doubles. Null slots must contain a safe placeholder (e.g., `0.0`).
    /// * `dst` - A mutable reference to a destination buffer to append the compressed bytes.
    fn compress(&self, data: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError>;

    /// Validates `src` and returns an iterator over its decompressed values.
    ///
    /// Implementations must return an error if `src` could not have been
    /// produced by [`DoubleCodec::compress`]. Once constructed, the iterator
    /// yields only decoded values and is therefore infallible.
    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError>;

    /// Decompresses data directly into a pre-allocated memory slice.
    /// This avoids runtime allocations within the hot query path.
    ///
    /// # Arguments
    /// * `src` - The raw compressed byte block slice.
    /// * `dst_data` - Target pre-allocated memory slice for the values.
    fn decompress(&self, src: &[u8], dst_data: &mut [f64]) -> Result<(), CodecError>;
}
