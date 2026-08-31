//! [`PcoChunk`]: a [`BlockChunk`] that stores values and timestamps with pcodec.
//!
//! Pcodec chooses a lossless numerical encoding for each flushed value column, while
//! timestamps use an explicit second-order consecutive delta because time-series
//! timestamps are normally monotonic and approximately regular.
//! It is a block codec, so pending appends remain uncompressed until a
//! flush rebuilds both columns.

use super::PcoCodec;
use crate::series::chunks::block::DeltaForCodec;
use crate::series::chunks::block::BlockChunk;

/// Appends buffered before a PCO chunk rebuilds its columns.
pub const PCO_APPEND_BUFFER_SIZE: usize = 64;

/// A chunk that compresses its values with [`PcoCodec`].
pub type PcoChunk = BlockChunk<PcoCodec, PCO_APPEND_BUFFER_SIZE, DeltaForCodec>;
