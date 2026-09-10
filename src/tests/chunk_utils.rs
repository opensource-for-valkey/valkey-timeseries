//! Chunk construction helpers shared by benchmarks and the `compression_report`
//! tool.

use crate::common::Sample;
use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
use crate::series::DuplicatePolicy;
use crate::series::chunks::{ChunkEncoding, ChunkOps, TimeSeriesChunk};

pub const CHUNK_SIZE_1K: usize = 1024;
pub const CHUNK_SIZE_4K: usize = DEFAULT_CHUNK_SIZE_BYTES;
pub const CHUNK_SIZE_8K: usize = 8 * 1024;
pub const CHUNK_SIZE_16K: usize = 16 * 1024;
pub const CHUNK_SIZE_64K: usize = 64 * 1024;

pub fn chunk_size_id(chunk_size: usize) -> &'static str {
    match chunk_size {
        CHUNK_SIZE_1K => "1k",
        CHUNK_SIZE_4K => "4k",
        CHUNK_SIZE_8K => "8k",
        CHUNK_SIZE_16K => "16k",
        CHUNK_SIZE_64K => "64k",
        _ => "custom",
    }
}

/// Parse a chunk-size id (`1k`, `4k`, `8k`, `16k`, `64k`, or a raw byte count).
pub fn parse_chunk_size(text: &str) -> Option<usize> {
    match text.trim() {
        "1k" => Some(CHUNK_SIZE_1K),
        "4k" => Some(CHUNK_SIZE_4K),
        "8k" => Some(CHUNK_SIZE_8K),
        "16k" => Some(CHUNK_SIZE_16K),
        "64k" => Some(CHUNK_SIZE_64K),
        other => other.parse::<usize>().ok(),
    }
}

/// Fill a chunk from `data`, stopping once it reports full.
pub fn build_chunk(encoding: ChunkEncoding, chunk_size: usize, data: &[Sample]) -> TimeSeriesChunk {
    let mut chunk = TimeSeriesChunk::new(encoding, chunk_size);
    for sample in data {
        if chunk.is_full() {
            break;
        }
        chunk
            .add_sample(sample)
            .expect("sample should append to benchmark chunk");
    }
    chunk
}

/// How a benchmark or report writes its samples into a chunk.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Default)]
pub enum WriteMode {
    /// `add_sample`, the append path. Requires ascending timestamps: the
    /// streaming encoders reject a backwards delta outright.
    #[default]
    Append,
    /// `upsert_sample`, the path that tolerates a timestamp landing behind the
    /// ones already written. The only way to feed an encoding samples that do
    /// not arrive in order.
    ///
    /// The policy is [`DuplicatePolicy::Block`] because it is the default the
    /// server runs with, and because it is the policy whose collision handling
    /// costs a block chunk the most - measuring under anything cheaper would
    /// understate what out-of-order arrival costs in production.
    Upsert,
}

/// As [`build_chunk`], but also reports how many samples were consumed.
pub fn build_chunk_until_full(
    encoding: ChunkEncoding,
    chunk_size: usize,
    data: &[Sample],
) -> (TimeSeriesChunk, usize) {
    build_chunk_until_full_with(encoding, chunk_size, data, WriteMode::Append)
}

/// As [`build_chunk_until_full`], choosing the write path.
pub fn build_chunk_until_full_with(
    encoding: ChunkEncoding,
    chunk_size: usize,
    data: &[Sample],
    mode: WriteMode,
) -> (TimeSeriesChunk, usize) {
    let mut chunk = TimeSeriesChunk::new(encoding, chunk_size);
    let mut count = 0;
    for sample in data {
        if chunk.is_full() {
            break;
        }
        write_sample(&mut chunk, sample, mode);
        count += 1;
    }
    (chunk, count)
}

fn write_sample(chunk: &mut TimeSeriesChunk, sample: &Sample, mode: WriteMode) {
    match mode {
        WriteMode::Append => {
            chunk
                .add_sample(sample)
                .expect("sample should append to benchmark chunk");
        }
        WriteMode::Upsert => {
            chunk
                .upsert_sample(*sample, DuplicatePolicy::Block)
                .expect("sample should upsert into benchmark chunk");
        }
    }
}

/// The longest prefix of `data` that fits in a chunk of `chunk_size` bytes.
pub fn filled_prefix(data: &[Sample], encoding: ChunkEncoding, chunk_size: usize) -> &[Sample] {
    &data[..filled_prefix_len(data, encoding, chunk_size)]
}

/// Length of the longest prefix of `data` that fits in a chunk of `chunk_size`
/// bytes.
pub fn filled_prefix_len(data: &[Sample], encoding: ChunkEncoding, chunk_size: usize) -> usize {
    filled_prefix_len_with(data, encoding, chunk_size, WriteMode::Append)
}

/// As [`filled_prefix_len`], choosing the write path.
pub fn filled_prefix_len_with(
    data: &[Sample],
    encoding: ChunkEncoding,
    chunk_size: usize,
    mode: WriteMode,
) -> usize {
    build_chunk_until_full_with(encoding, chunk_size, data, mode).1
}

/// The number of bytes a chunk has actually written, for compression reporting.
///
/// This existed to work around [`ChunkOps::size`] not being comparable across encodings: gorilla
/// and chimp used to return a `get_size()` heap footprint, counting the bit stream's *capacity*
/// and so jumping to the next power of two as it grew, while uncompressed returned the bytes in
/// use. A ratio built on that compared allocator slack rather than compression — at a 64 KiB
/// budget gorilla reported ~128 KiB against uncompressed's exact ~64 KiB.
///
/// `size()` now reports used bytes for every encoding, so this is a thin alias kept for the
/// reporting tools that name it. Its assertion in `test_chunk_size_reports_encoded_bytes` is what
/// keeps the two definitions from drifting apart again.
pub fn encoded_size(chunk: &TimeSeriesChunk) -> usize {
    chunk.size()
}
