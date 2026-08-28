//! [`PcoChunk`]: a [`BlockChunk`] that stores values with pcodec and timestamps
//! with miniblock frames of reference.
//!
//! Pcodec chooses a lossless numerical encoding for each flushed value column.
//! Like ALP, it is a block codec, so pending appends remain uncompressed until a
//! flush rebuilds both columns.

use super::{PcoCodec, PcoTimestampCodec};
use crate::series::chunks::block::BlockChunk;

/// Appends buffered before a PCO chunk rebuilds its columns.
pub const PCO_APPEND_BUFFER_SIZE: usize = 64;

/// A chunk that compresses its values with [`PcoCodec`].
pub type PcoChunk = BlockChunk<PcoCodec, PCO_APPEND_BUFFER_SIZE, PcoTimestampCodec>;
