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
//! All but the last tier fit before the value header in one word. Timestamps may
//! go backwards and the
//! delta-of-delta is signed, so an out-of-order point costs bits but still round-trips.

use crate::common::encoding::{zigzag_decode, zigzag_encode};
use crate::series::chunks::stream::bitstream::BitStream;
use crate::series::chunks::stream::bitstream_reader::BitStreamReader;
use std::io;

/// Return (code, length) for fusion with the value header. A 64-bit payload
/// won't leave room for a header, so emit that escape here instead.
#[inline(always)]
pub(crate) fn timestamp_prefix<const R: bool>(
    writer: &mut BitStream,
    delta_d: i64,
) -> io::Result<(u64, u32)> {
    if delta_d == 0 {
        return Ok((0, 1));
    }
    let enc = zigzag_encode(delta_d);
    let length = 64 - enc.leading_zeros();
    let (prefix, bits) = match length {
        1..=7 => (0b10 << 7, 9),
        8..=9 => (0b110 << 9, 12),
        10..=12 => (0b1110 << 12, 16),
        13..=16 => (0b11110 << 16, 21),
        17..=32 => (0b111110 << 32, 38),
        _ => {
            writer.write_bits_r::<R>(6, 0b111111)?;
            writer.write_bits_r::<R>(64, enc)?;
            return Ok((0, 0));
        }
    };
    Ok((prefix | enc, bits))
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
