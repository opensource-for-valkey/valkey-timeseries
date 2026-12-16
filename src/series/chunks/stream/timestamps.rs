//! The delta-of-delta timestamp grammar of the Chimp sample codec.
//!
//! The first timestamp of a stream is a varint, written by the codec. After that, each
//! zig-zagged delta-of-delta `d` (`n` bits wide) is written as
//!
//! ```text
//! 0                  d = 0
//! 10     [d: 7]      n <= 7
//! 110    [d: 9]      n <= 9
//! 1110   [d: 12]     n <= 12
//! 11110  [d: 16]     n <= 16
//! 111110 [d: 32]     n <= 32
//! 111111 [d: 64]     otherwise
//! ```
//!
//! Every tier but the last is one `write_bits`: the prefix is OR-ed above the payload, so
//! the bits `d` does not use are the prefix's. Timestamps may go backwards; the
//! delta-of-delta is signed, so an out-of-order point costs bits but still round-trips.

use crate::common::encoding::{zigzag_decode, zigzag_encode};
use crate::series::chunks::stream::bitstream::BitStream;
use crate::series::chunks::stream::bitstream_reader::BitStreamReader;
use std::io;

/// Writes one delta-of-delta, through the reserved writes with `R` (see
/// `BitStream::reserve_spare`).
#[inline(always)]
pub(crate) fn write_timestamp_dod<const R: bool>(
    writer: &mut BitStream,
    delta_d: i64,
) -> io::Result<()> {
    if delta_d == 0 {
        writer.write_bit_r::<R>(false);
        return Ok(());
    }
    let enc = zigzag_encode(delta_d);
    // A nonzero `delta_d` zig-zags to a nonzero value, so `length` is at least 1.
    let length = 64 - enc.leading_zeros();

    if length <= 7 {
        writer.write_bits_r::<R>(9, enc | (0b10 << 7))
    } else if length <= 9 {
        writer.write_bits_r::<R>(12, enc | (0b110 << 9))
    } else if length <= 12 {
        writer.write_bits_r::<R>(16, enc | (0b1110 << 12))
    } else if length <= 16 {
        writer.write_bits_r::<R>(21, enc | (0b11110 << 16))
    } else if length <= 32 {
        writer.write_bits_r::<R>(38, enc | (0b111110 << 32))
    } else {
        writer.write_bits_r::<R>(6, 0b111111)?;
        writer.write_bits_r::<R>(64, enc)
    }
}

/// Reads one delta-of-delta.
#[inline(always)]
pub(crate) fn read_timestamp_dod(reader: &mut BitStreamReader) -> io::Result<i64> {
    // The prefix is 1-6 bits, terminated by the first zero (`0`, `10`, `110`, `1110`,
    // `11110`, `111110`) or by `111111`. One peek of six bits decides it, in place of a
    // bit-by-bit loop; past the end of the stream the peek pads with zeros, and `skip`
    // then reports the truncation.
    let head = reader.peek_upto(6);
    Ok(if head < 0b10_0000 {
        reader.skip(1)?;
        0
    } else if head < 0b11_0000 {
        reader.skip(2)?;
        zigzag_decode(reader.read_bits(7)?)
    } else if head < 0b11_1000 {
        reader.skip(3)?;
        zigzag_decode(reader.read_bits(9)?)
    } else if head < 0b11_1100 {
        reader.skip(4)?;
        zigzag_decode(reader.read_bits(12)?)
    } else if head < 0b11_1110 {
        reader.skip(5)?;
        zigzag_decode(reader.read_bits(16)?)
    } else if head == 0b11_1110 {
        reader.skip(6)?;
        zigzag_decode(reader.read_bits(32)?)
    } else {
        reader.skip(6)?;
        zigzag_decode(reader.read_bits(64)?)
    })
}
