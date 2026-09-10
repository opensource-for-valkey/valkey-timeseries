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
///
/// This is the coarser of the two bounds on how long a write stays uncompressed; the other
/// is [`PcoCodec`]'s share of the byte budget, which it sets to half because its rebuild is
/// the most expensive of any encoding here.
///
/// The two disagree, and deliberately so. Half of a 4 KiB budget admits 85 entries and half
/// of a 64 KiB budget admits 1,365, so this count is what actually stops the buffer in both
/// cases - the share is never reached. Letting the share govern instead was measured at
/// 512 entries and is a bad trade for this codec: an 8x cheaper write, but the chunk then
/// seals holding far more uncompressed buffer, and `data_size` charges a pending write at
/// its full 24 bytes. `bursty_q2` loses 43% of its ratio at 4 KiB, `counter` 16%, and the
/// 64 KiB shapes 6-8%. PCO is the ratio-leading encoding here; that is not a trade it
/// should take.
///
/// [`AlpChunk`](crate::series::chunks::AlpChunk) makes the opposite choice because its
/// numbers are the opposite: the same change costs it under 3% and buys the same 8x.
pub const PCO_APPEND_BUFFER_SIZE: usize = 64;

/// A chunk that compresses its values with [`PcoCodec`].
pub type PcoChunk = BlockChunk<PcoCodec, PCO_APPEND_BUFFER_SIZE, DeltaForCodec>;
