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

    fn id(&self) -> &'static str;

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
    #[error("Provider specific compression error: {0}")]
    ProviderError(String),
}

/// Metadata describing a compressed value block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockMetadata {
    /// Number of floating point values represented in this block.
    pub total_count: usize,
    /// Length of the compressed binary byte payload.
    pub compressed_size: usize,
}

/// A pluggable f64 time-series column codec.
pub trait DoubleCodec: Send + Sync + Debug {
    /// Iterator over the values encoded in a compressed buffer.
    type Iterator<'a>: Iterator<Item = f64> + 'a
    where
        Self: 'a;

    /// Returns the unique identifying tag for this codec (e.g., "PCO").
    /// Useful for block serialization headers.
    fn id(&self) -> &'static str;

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
    /// few samples pays for the first few samples. A format with no interior seek point -
    /// one whose value widths depend on per-block state - has to decode in one go and hand
    /// back an owned iterator; that is a property of the format, and callers of this trait
    /// must not assume it of every codec.
    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError>;

    /// Compresses a slice of `f64` data.
    ///
    /// # Arguments
    /// * `data` - The array of raw doubles.
    /// * `dst` - A mutable reference to a destination buffer to append the compressed bytes.
    fn compress(&self, data: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError>;

    /// Decompresses data into a pre-allocated destination slice.
    ///
    /// Passing a caller-owned slice spares the caller its own allocation, but does not
    /// guarantee the codec decodes without allocating internally - that is a property of
    /// the implementation, not of this signature. [`DoubleCodec::iter`] is the path a hot
    /// query loop should prefer.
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

    /// How much buffer is worth folding in rather than sealing the chunk around.
    ///
    /// A chunk declared full is judged on [`data_size`], which charges a pending write
    /// its uncompressed width, and it is sealed at that point - so every byte still
    /// buffered when the chunk fills is a byte the block never gets to use, permanently.
    /// Folding in first lets the chunk be judged on what it will actually keep.
    ///
    /// This is the floor that decides whether that last fold is worth its rebuild. Set it
    /// high and a full chunk keeps whatever sits under the floor; set it low and a chunk
    /// near its budget re-encodes more often, which is where a rebuild costs most.
    ///
    /// The default is a sixteenth of the *budget*, and it is deliberately measured
    /// against the budget rather than against
    /// [`max_append_buffer_bytes`](Self::max_append_buffer_bytes). What this floor costs
    /// is bytes of a chunk that will never be reclaimed, and that is a property of the
    /// chunk, not of how much buffer the codec likes to carry. Scaling it off the share
    /// instead hands the most generous floor to whichever codec buffers most - which is
    /// backwards, since a codec earns a large share by compressing hard, and the harder
    /// the column compresses the more samples each unreclaimed byte displaces. At
    /// `pco`'s 0.81 B/sample on a counter column, one 24-byte pending write is worth
    /// about thirty samples.
    ///
    /// It cannot go much lower. Below roughly this value a chunk sitting at its budget
    /// re-encodes every few writes, because each fold drops `data_size` back under the
    /// limit and the next writes push it over again - measured at a 2.5x slower fill for
    /// 3% more samples, which is the wrong end of the trade.
    ///
    /// [`data_size`]: crate::series::chunks::block::BlockChunk::data_size
    fn seal_flush_floor(&self, chunk_budget: usize) -> usize {
        chunk_budget / 16
    }
}
