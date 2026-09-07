//! [`PcoChunk`]: a [`BlockChunk`] pairing pcodec's value codec with [`DeltaForCodec`]'s
//! timestamp codec.
//!
//! Pcodec ([`PcoCodec`]) chooses a lossless numerical encoding for each flushed value
//! column. Timestamps go through [`DeltaForCodec`] instead - a first-order delta with a
//! frame of reference computed per miniblock, not pcodec - since time-series timestamps
//! are normally monotonic and approximately regular.
//! It is a block codec, so pending appends remain uncompressed until a
//! flush rebuilds both columns.

use super::PcoCodec;
use crate::series::chunks::block::BlockChunk;
use crate::series::chunks::block::DeltaForCodec;

/// Appends buffered before a PCO chunk rebuilds its columns.
pub const PCO_APPEND_BUFFER_SIZE: usize = 64;

/// A chunk that compresses its values with [`PcoCodec`].
pub type PcoChunk = BlockChunk<PcoCodec, PCO_APPEND_BUFFER_SIZE, DeltaForCodec>;
