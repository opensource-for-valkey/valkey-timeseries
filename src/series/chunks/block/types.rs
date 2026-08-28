use std::fmt::Debug;
use thiserror::Error;

/// Metadata describing a compressed timestamp block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimestampBlockMetadata {
    pub total_count: usize,
    pub compressed_size: usize,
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
    /// Length of the compressed binary byte payload.
    pub compressed_size: usize,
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

    /// Validates `src` and returns an iterator over its decompressed values.
    ///
    /// Implementations must return an error if `src` could not have been produced by
    /// [`DoubleCodec::compress`]. Once constructed, the iterator yields only decoded
    /// values and is therefore infallible.
    ///
    /// The iterator is the reason this is a GAT rather than a boxed trait object, and the
    /// reason it exists alongside [`DoubleCodec::decompress`]: block-oriented does not
    /// have to mean all-or-nothing. A format with independently decodable pages - pcodec,
    /// for one - should decode a page at a time here, so that a reader who wants the first
    /// few samples pays for the first few samples. Formats with no interior seek point
    /// (ALP, whose value widths depend on per-vector exception lists) decode in one go and
    /// hand back an owned iterator; that is a property of the format, and callers of this
    /// trait must not assume it of every codec.
    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError>;

    /// Compresses a slice of `f64` data and its associated bitpacked validity mask.
    ///
    /// # Arguments
    /// * `data` - The array of raw doubles. Null slots must contain a safe placeholder (e.g., `0.0`).
    /// * `dst` - A mutable reference to a destination buffer to append the compressed bytes.
    fn compress(&self, data: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError>;

    /// Decompresses data directly into a pre-allocated memory slice.
    /// This avoids runtime allocations within the hot query path.
    ///
    /// # Arguments
    /// * `src` - The raw compressed byte block slice.
    /// * `dst_data` - Target pre-allocated memory slice for the values.
    fn decompress(&self, src: &[u8], dst_data: &mut [f64]) -> Result<(), CodecError>;

    /// How much of a chunk's byte budget the append buffer may hold before a write folds
    /// it into the block.
    ///
    /// Buffering trades space for rebuilds avoided, and the two are charged to the same
    /// account: a pending write sits uncompressed and counts against the same budget as
    /// the encoded columns, so every byte the buffer holds is a byte the block cannot
    /// use. Where the boundary belongs is a property of the codec, not of the chunk. A
    /// rebuild that costs about what the block is long wants the boundary early - the
    /// deferral saves little and the space is better spent on capacity. A codec that pays
    /// a large fixed cost per rebuild wants it later, and buys the deferral with chunk
    /// capacity.
    ///
    /// The default is a quarter of the budget, which suits a codec whose rebuild scales
    /// with the block it re-encodes.
    fn max_append_buffer_bytes(&self, chunk_budget: usize) -> usize {
        chunk_budget / 4
    }
}
