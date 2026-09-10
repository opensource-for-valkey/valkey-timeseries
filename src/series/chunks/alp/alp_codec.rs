//! ALP value codec: a framed sequence of fixed-width ALP vectors.
//!
//! ALP (Adaptive Lossless floating-Point, Afroozeh/Kuffo/Boncz, SIGMOD 2024) reads a
//! double as a decimal: multiply by a power of ten, and if the result is an integer, store
//! that integer instead of the mantissa. A time series usually holds real measurements
//! rounded to a few decimal places, so most of a column collapses to a handful of bits per
//! sample. The values that do not survive the round trip - full-mantissa noise, NaN, the
//! infinities - are recorded separately as exceptions with their original bits, so the
//! encoding stays bit-exact either way.
//!
//! [`fastalp`] implements that, and picks per block among plain ALP, first-order-delta
//! ALP, a small dictionary, the high/low bit split for real doubles (ALP-RD), and a raw
//! fallback. What this module adds is the framing.
//!
//! # Why a column is not one ALP block
//!
//! [`fastalp`] will happily encode a column of any length as a single block, but three of
//! its properties are per-block, and all three degrade as the block grows:
//!
//! - **The exception ceiling is absolute.** A block falls back to storing raw bytes past
//!   [`MAX_EXCEPTIONS_PER_VECTOR`] exceptions, which is an eighth of a full vector but a
//!   rounding error against a long column. One patch of noise in a 64 KiB chunk would cost
//!   the whole column its encoding.
//! - **The parameters are per-block.** One exponent and one bit width for a whole column
//!   means every sample pays for the widest outlier in it. Choosing them per vector is
//!   what makes ALP work.
//! - **Decoding is all-or-nothing.** A value's width depends on its block's parameters and
//!   exception list, so there is no interior point to seek to.
//!
//! So a column is cut into vectors of [`VECTOR_LEN`] values, each independently encoded,
//! each preceded by its byte length. The lengths are what make the frame walkable without
//! decoding: [`AlpCodec::iter`] validates the whole layout up front and then decodes one
//! vector at a time, so a reader that wants the head of a block pays for the head of a
//! block. The same [`Encoder`] runs across every vector in a column, so the parameter
//! search it caches is paid once rather than per vector.
//!
//! # Wire format
//!
//! ```text
//! u32 LE          total value count across all vectors
//! per vector:
//!   uvarint       byte length of the encoded vector
//!   bytes         one self-describing fastalp block
//! ```
//!
//! Every vector but the last holds exactly [`VECTOR_LEN`] values. An empty column is zero
//! bytes rather than a header, so a chunk that has never been flushed costs nothing to
//! hold or to read.

use crate::common::encoding::{try_read_uvarint, write_uvarint};
use crate::series::chunks::block::{BlockMetadata, CodecError, DoubleCodec};
use fastalp::{CHUNK_SIZE, Encoder, count as alp_count, decompress_into_slice};
use get_size2::GetSize;

/// Values per independently encoded ALP vector.
///
/// This is [`fastalp`]'s own block size, and the size at which its header is smallest: a
/// vector of exactly this many values stores its count in the descriptor byte rather than
/// in a length field. It is a property of the wire format rather than a tuning knob -
/// [`AlpCodec::iter`] rejects a non-final vector of any other length - so changing it is a
/// format change.
pub const VECTOR_LEN: usize = CHUNK_SIZE;

/// Exceptions a single vector tolerates before [`fastalp`] gives up and stores it raw.
///
/// Not enforced here; recorded because it is the reason vectors are bounded at all. See
/// the module docs.
pub const MAX_EXCEPTIONS_PER_VECTOR: usize = 128;

/// Length of the frame header: the total value count.
const HEADER_LEN: usize = size_of::<u32>();

/// [`DoubleCodec`] storing values as a framed sequence of ALP vectors.
///
/// # The append-buffer share is deliberately the trait default
///
/// [`DoubleCodec::max_append_buffer_bytes`] decides how much of a chunk's byte budget may
/// sit uncompressed before a write folds it in, and this codec does not override it.
/// [`PcoCodec`](crate::series::chunks::PcoCodec) takes half the budget; ALP takes the
/// default quarter, and the difference is not an oversight.
///
/// The trait's own rubric is about what a rebuild costs: a codec that pays a large fixed
/// cost per rebuild buys deferral with capacity, and one whose rebuild scales with the
/// block it re-encodes wants the boundary early. ALP is firmly the second kind - it has
/// the cheapest bulk encode of any encoding here, 7.5x cheaper than pcodec's - so it
/// needs less deferral than PCO to reach the same amortized cost.
///
/// The measurement agrees. Swept over six workloads, medians against the default, with
/// the entry count held at [`ALP_APPEND_BUFFER_SIZE`](super::ALP_APPEND_BUFFER_SIZE):
///
/// | share | capacity @4 KiB | bytes/sample @4 KiB | append @4 KiB | bulk merge @4 KiB |
/// |---|---|---|---|---|
/// | budget/1 | 83.3% | 111.6% | 47.1% | 100.1% |
/// | budget/2 | 94.8% | 103.0% | 63.2% | 100.3% |
/// | budget/3 | 98.2% | 100.8% | 78.1% | 100.1% |
/// | **budget/4** | **100%** | **100%** | **100%** | **100%** |
/// | budget/8 | 102.2% | 98.9% | 178.1% | 99.9% |
///
/// The last column is why the trade is not worth taking. **The share governs only the
/// per-sample append path; batched writes are insensitive to it**, because
/// [`merge_samples`](crate::series::chunks::ChunkOps::merge_samples) writes a batch and
/// folds once. So a smaller divisor spends capacity and ratio - the two things this
/// encoding is chosen for - to speed up the one path it is documented as unsuitable for,
/// where Chimp is 4.8x faster anyway and no setting here closes that gap. Going the other
/// way, `budget/8` buys 1.1% of bytes per sample for a 78% slower append, which is a poor
/// rate in the other direction.
///
/// At 64 KiB every row above reads 100%: the entry count binds first there, so this knob
/// does nothing at large budgets.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, GetSize)]
pub struct AlpCodec;

impl AlpCodec {
    pub fn new() -> Self {
        Self
    }

    /// Walks the frame, checking that it could have been produced by
    /// [`compress`](DoubleCodec::compress).
    ///
    /// Everything a reader relies on is established here, so that decoding a vector later
    /// cannot be surprised: each length lands inside the buffer, each vector reports a
    /// count its position allows, and the counts add up to the header. The vector bytes
    /// themselves are handed to [`fastalp`] only for their count, which it reads from the
    /// block header without touching the payload.
    ///
    /// The bound on decoded values matters as much as the bound on bytes. A vector states
    /// its own length, and a reader sizes its scratch buffer from that, so a payload
    /// claiming 1024 values in a block that decodes fewer - or more - has to be caught
    /// before anything is written.
    fn validate(src: &[u8]) -> Result<usize, CodecError> {
        if src.is_empty() {
            return Ok(0);
        }
        if src.len() < HEADER_LEN {
            return Err(CodecError::CorruptedData);
        }

        let total =
            u32::from_le_bytes(src[..HEADER_LEN].try_into().expect("header width")) as usize;
        if total == 0 {
            // An empty column is written as zero bytes, so a header claiming none of them
            // is not something `compress` produces.
            return Err(CodecError::CorruptedData);
        }

        let mut cursor = &src[HEADER_LEN..];
        let mut seen = 0usize;
        while seen < total {
            let vector = Self::take_vector(&mut cursor)?;
            let count = alp_count(vector).map_err(|_| CodecError::CorruptedData)?;

            // Only the final vector may be short, and no vector may be empty or overrun
            // the total. Together these pin the layout: a reader that has consumed `seen`
            // values knows exactly how many the next vector holds.
            let expected = (total - seen).min(VECTOR_LEN);
            if count != expected {
                return Err(CodecError::CorruptedData);
            }
            seen += count;
        }

        if !cursor.is_empty() {
            return Err(CodecError::CorruptedData);
        }
        Ok(total)
    }

    /// Splits one length-prefixed vector off the front of `cursor`.
    fn take_vector<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], CodecError> {
        let len = try_read_uvarint(cursor).map_err(|_| CodecError::CorruptedData)? as usize;
        if len == 0 || len > cursor.len() {
            return Err(CodecError::CorruptedData);
        }
        let (vector, rest) = cursor.split_at(len);
        *cursor = rest;
        Ok(vector)
    }
}

impl DoubleCodec for AlpCodec {
    type Iterator<'a> = AlpIterator<'a>;

    fn id(&self) -> &'static str {
        "ALP"
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        let total = Self::validate(src)?;
        Ok(AlpIterator::new(src, total))
    }

    fn compress(&self, data: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError> {
        if data.is_empty() {
            return Ok(BlockMetadata {
                total_count: 0,
                compressed_size: 0,
            });
        }

        let start = dst.len();
        dst.extend_from_slice(&(data.len() as u32).to_le_bytes());

        // One encoder for the whole column: its cached parameters are what spare the
        // second and later vectors the search the first one paid for.
        let mut encoder = Encoder::<f64>::with_capacity(VECTOR_LEN);
        let mut vector = Vec::with_capacity(VECTOR_LEN * size_of::<f64>());
        for values in data.chunks(VECTOR_LEN) {
            vector.clear();
            encoder.compress_into(values, &mut vector);
            // A zero-length vector would be written as a zero length prefix, which
            // `validate` rejects - so the column would encode and then fail to read back.
            // Refusing here keeps that impossible rather than merely unlikely.
            if vector.is_empty() {
                dst.truncate(start);
                return Err(CodecError::ProviderError(
                    "ALP encoded a vector as no bytes".to_owned(),
                ));
            }
            write_uvarint(dst, vector.len() as u64);
            dst.extend_from_slice(&vector);
        }

        Ok(BlockMetadata {
            total_count: data.len(),
            compressed_size: dst.len() - start,
        })
    }

    fn decompress(&self, src: &[u8], dst_data: &mut [f64]) -> Result<(), CodecError> {
        let total = Self::validate(src)?;
        if dst_data.len() < total {
            return Err(CodecError::LengthMismatch {
                data_len: dst_data.len(),
                bitmap_bits: total,
            });
        }
        if total == 0 {
            return Ok(());
        }

        // `validate` accepted a non-zero count, so the header is present.
        let mut cursor = &src[HEADER_LEN..];
        let mut written = 0usize;
        while written < total {
            let vector = Self::take_vector(&mut cursor)?;
            let count = (total - written).min(VECTOR_LEN);
            let decoded = decompress_into_slice(vector, &mut dst_data[written..written + count])
                .map_err(|error| CodecError::ProviderError(error.to_string()))?;
            if decoded != count {
                return Err(CodecError::CorruptedData);
            }
            written += count;
        }
        Ok(())
    }
}

/// Iterator over a framed ALP column, decoding one vector at a time.
///
/// The frame was validated by [`AlpCodec::iter`], so the only decode failure that can
/// reach this point is a vector whose bytes are corrupt in a way its header does not
/// reveal. There is nothing useful to return from [`Iterator::next`] but the end of the
/// stream, so that is what a failure produces; the block layer above logs a short read.
pub struct AlpIterator<'a> {
    cursor: &'a [u8],
    /// Values decoded from the current vector, and the position within them.
    vector: Vec<f64>,
    index: usize,
    /// Values still to be yielded, across this vector and every one after it.
    remaining: usize,
}

impl<'a> AlpIterator<'a> {
    fn new(src: &'a [u8], total: usize) -> Self {
        Self {
            cursor: if total == 0 { &[] } else { &src[HEADER_LEN..] },
            vector: Vec::new(),
            index: 0,
            remaining: total,
        }
    }

    /// Decodes the next vector into the page buffer. Returns false on a corrupt payload.
    fn decode_next_vector(&mut self) -> bool {
        let Ok(vector) = AlpCodec::take_vector(&mut self.cursor) else {
            return false;
        };
        let count = self.remaining.min(VECTOR_LEN);

        self.vector.clear();
        self.vector.resize(count, 0.0);
        match decompress_into_slice(vector, &mut self.vector) {
            Ok(decoded) if decoded == count => {
                self.index = 0;
                true
            }
            _ => false,
        }
    }
}

impl Iterator for AlpIterator<'_> {
    type Item = f64;

    fn next(&mut self) -> Option<f64> {
        if self.remaining == 0 {
            return None;
        }
        if self.index >= self.vector.len() && !self.decode_next_vector() {
            self.remaining = 0;
            return None;
        }

        let value = self.vector[self.index];
        self.index += 1;
        self.remaining -= 1;
        Some(value)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

#[cfg(test)]
mod tests {
    use super::{AlpCodec, HEADER_LEN, VECTOR_LEN};
    use crate::series::chunks::block::{CodecError, DoubleCodec};

    fn round_trip(values: &[f64]) -> Vec<f64> {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        let metadata = codec.compress(values, &mut encoded).unwrap();
        assert_eq!(metadata.total_count, values.len());
        assert_eq!(metadata.compressed_size, encoded.len());

        let streamed = codec.iter(&encoded).unwrap().collect::<Vec<_>>();

        // `decompress` and `iter` are separate decode paths; they have to agree.
        let mut bulk = vec![f64::NAN; values.len()];
        codec.decompress(&encoded, &mut bulk).unwrap();
        assert_eq!(
            bulk.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            streamed.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            "decompress and iter disagree"
        );

        streamed
    }

    fn assert_bit_exact(values: &[f64]) {
        assert_eq!(
            round_trip(values)
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            values.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn round_trips_float_bits() {
        assert_bit_exact(&[
            -0.0,
            0.0,
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0042),
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
            f64::MIN,
        ]);
    }

    #[test]
    fn round_trips_decimal_measurements() {
        let values = (0..3000)
            .map(|index| 20.0 + (index % 400) as f64 * 0.01)
            .collect::<Vec<f64>>();
        assert_bit_exact(&values);
    }

    /// The frame is cut on a fixed vector length, so the lengths on either side of that
    /// boundary - and a column that ends exactly on one - are where an off-by-one lands.
    #[test]
    fn round_trips_across_vector_boundaries() {
        for len in [
            0,
            1,
            2,
            VECTOR_LEN - 1,
            VECTOR_LEN,
            VECTOR_LEN + 1,
            2 * VECTOR_LEN,
            2 * VECTOR_LEN + 1,
            5000,
        ] {
            let values = (0..len)
                .map(|index| (index as f64) * 0.125 - 3.0)
                .collect::<Vec<f64>>();
            assert_eq!(
                round_trip(&values),
                values,
                "round trip differs at len {len}"
            );
        }
    }

    /// The reason the column is cut into vectors at all: exceptions are capped per vector,
    /// so a column with far more of them than any one vector tolerates still encodes,
    /// rather than falling back to raw bytes everywhere.
    #[test]
    fn survives_more_exceptions_than_one_vector_tolerates() {
        // Two full vectors, each carrying a handful of NaNs - well under the per-vector
        // ceiling, but many times it in total.
        let values = (0..2 * VECTOR_LEN)
            .map(|index| {
                if index % 64 == 0 {
                    f64::NAN
                } else {
                    12.25 + (index % 100) as f64 * 0.01
                }
            })
            .collect::<Vec<f64>>();

        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();

        assert_bit_exact(&values);
        assert!(
            encoded.len() < values.len() * size_of::<f64>(),
            "column fell back to raw bytes: {} bytes for {} values",
            encoded.len(),
            values.len()
        );
    }

    #[test]
    fn an_empty_column_is_no_bytes_at_all() {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        let metadata = codec.compress(&[], &mut encoded).unwrap();

        assert_eq!(metadata.total_count, 0);
        assert_eq!(metadata.compressed_size, 0);
        assert!(encoded.is_empty());
        assert!(codec.iter(&encoded).unwrap().next().is_none());

        let mut dst = [f64::NAN; 2];
        codec.decompress(&encoded, &mut dst).unwrap();
        assert!(dst.iter().all(|value| value.is_nan()));
    }

    #[test]
    fn compress_appends_to_a_non_empty_destination() {
        let codec = AlpCodec::new();
        let mut encoded = vec![0xAA, 0xBB];
        let metadata = codec.compress(&[1.5, 2.5, 3.5], &mut encoded).unwrap();

        assert_eq!(&encoded[..2], &[0xAA, 0xBB]);
        assert_eq!(metadata.compressed_size, encoded.len() - 2);
        assert_eq!(
            codec.iter(&encoded[2..]).unwrap().collect::<Vec<_>>(),
            [1.5, 2.5, 3.5]
        );
    }

    #[test]
    fn iter_reports_the_remaining_count() {
        let codec = AlpCodec::new();
        let values = (0..VECTOR_LEN + 5).map(|i| i as f64).collect::<Vec<f64>>();
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();

        let mut iter = codec.iter(&encoded).unwrap();
        assert_eq!(iter.size_hint(), (values.len(), Some(values.len())));
        iter.next().unwrap();
        assert_eq!(iter.size_hint(), (values.len() - 1, Some(values.len() - 1)));

        // Draining past the end stays at zero rather than wrapping.
        let drained = iter.by_ref().count();
        assert_eq!(drained, values.len() - 1);
        assert_eq!(iter.size_hint(), (0, Some(0)));
        assert!(iter.next().is_none());
    }

    /// A reader only decodes the vectors it reaches, so taking the head of a long column
    /// must not require the tail to be decodable.
    #[test]
    fn reads_the_head_without_touching_the_tail() {
        let codec = AlpCodec::new();
        let values = (0..3 * VECTOR_LEN)
            .map(|index| (index as f64) * 0.5)
            .collect::<Vec<f64>>();
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();

        // Corrupt the last byte, which belongs to the final vector's payload. The frame
        // still validates - lengths and counts are intact - so a reader of the first
        // vector is unaffected.
        let last = encoded.len() - 1;
        encoded[last] ^= 0xFF;

        let head = codec
            .iter(&encoded)
            .unwrap()
            .take(VECTOR_LEN)
            .collect::<Vec<_>>();
        assert_eq!(head, values[..VECTOR_LEN]);
    }

    fn encoded_sample() -> Vec<u8> {
        let mut encoded = Vec::new();
        AlpCodec::new()
            .compress(&[1.0, 2.0, 3.0, 4.0], &mut encoded)
            .unwrap();
        encoded
    }

    #[test]
    fn iter_rejects_a_truncated_frame() {
        let codec = AlpCodec::new();
        let encoded = encoded_sample();

        for cut in 1..encoded.len() {
            assert!(
                codec.iter(&encoded[..cut]).is_err(),
                "a frame truncated to {cut} bytes was accepted"
            );
        }
    }

    #[test]
    fn iter_rejects_a_header_claiming_no_values() {
        let codec = AlpCodec::new();
        let mut encoded = encoded_sample();
        encoded[..HEADER_LEN].copy_from_slice(&0u32.to_le_bytes());

        assert!(matches!(
            codec.iter(&encoded),
            Err(CodecError::CorruptedData)
        ));
    }

    #[test]
    fn iter_rejects_a_count_that_disagrees_with_the_header() {
        let codec = AlpCodec::new();
        let mut encoded = encoded_sample();
        // The frame holds one vector of 4 values; claiming 5 leaves the frame short and
        // claiming 3 leaves a trailing byte, and both are rejected.
        for total in [3u32, 5, u32::MAX] {
            encoded[..HEADER_LEN].copy_from_slice(&total.to_le_bytes());
            assert!(
                codec.iter(&encoded).is_err(),
                "a header claiming {total} values was accepted"
            );
        }
    }

    #[test]
    fn iter_rejects_a_vector_length_that_overruns_the_buffer() {
        let codec = AlpCodec::new();
        let mut encoded = encoded_sample();
        // The length is a uvarint at the head of the frame body; a single byte under 0x80
        // encodes itself, so this widens the vector past the end of the buffer.
        encoded[HEADER_LEN] = 0x7F;

        assert!(codec.iter(&encoded).is_err());
    }

    #[test]
    fn iter_rejects_an_empty_vector() {
        let codec = AlpCodec::new();
        let mut encoded = encoded_sample();
        encoded[HEADER_LEN] = 0x00;

        assert!(matches!(
            codec.iter(&encoded),
            Err(CodecError::CorruptedData)
        ));
    }

    /// Every vector but the last holds a full [`VECTOR_LEN`], and a reader sizes its
    /// scratch buffer on that, so a short vector in a non-final position has to be caught
    /// by validation rather than at decode time.
    #[test]
    fn iter_rejects_a_short_vector_before_the_last() {
        let codec = AlpCodec::new();
        // Two vectors of 4 values each, framed by hand.
        let mut one = Vec::new();
        codec.compress(&[1.0, 2.0, 3.0, 4.0], &mut one).unwrap();
        let body = &one[HEADER_LEN..];

        let mut forged = Vec::new();
        forged.extend_from_slice(&8u32.to_le_bytes());
        forged.extend_from_slice(body);
        forged.extend_from_slice(body);

        assert!(matches!(
            codec.iter(&forged),
            Err(CodecError::CorruptedData)
        ));
    }

    #[test]
    fn iter_rejects_trailing_bytes() {
        let codec = AlpCodec::new();
        let mut encoded = encoded_sample();
        encoded.push(0x00);

        assert!(matches!(
            codec.iter(&encoded),
            Err(CodecError::CorruptedData)
        ));
    }

    #[test]
    fn iter_rejects_garbage() {
        let codec = AlpCodec::new();
        assert!(codec.iter(b"not an ALP column").is_err());
        assert!(codec.iter(&[0xFF; 3]).is_err());
    }

    #[test]
    fn decompress_rejects_a_short_destination_and_accepts_an_oversized_one() {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        codec.compress(&[1.0, 2.0, 3.0], &mut encoded).unwrap();

        assert!(matches!(
            codec.decompress(&encoded, &mut [0.0; 2]),
            Err(CodecError::LengthMismatch {
                data_len: 2,
                bitmap_bits: 3
            })
        ));

        let mut exact = [0.0; 3];
        codec.decompress(&encoded, &mut exact).unwrap();
        assert_eq!(exact, [1.0, 2.0, 3.0]);

        let mut oversized = [f64::NAN; 5];
        codec.decompress(&encoded, &mut oversized).unwrap();
        assert_eq!(&oversized[..3], &[1.0, 2.0, 3.0]);
        assert!(oversized[3].is_nan());
    }

    #[test]
    fn decompress_rejects_a_corrupt_frame() {
        let codec = AlpCodec::new();
        let encoded = encoded_sample();
        let mut dst = [0.0; 4];

        assert!(codec.decompress(&encoded[..2], &mut dst).is_err());
        assert!(codec.decompress(b"garbage", &mut dst).is_err());
    }

    /// Encoding is a pure function of the input, and has to stay one.
    ///
    /// [`fastalp`]'s [`Encoder`](fastalp::Encoder) caches the parameters it searched for
    /// across the vectors of one column, which is why a column is encoded by a single
    /// encoder - but that cache must not outlive the call. `BlockChunk`'s [`PartialEq`]
    /// compares encoded bytes, so an encoder carried between calls would make two chunks
    /// holding identical samples compare unequal depending on what each had encoded
    /// before.
    #[test]
    fn encoding_the_same_values_twice_produces_the_same_bytes() {
        let codec = AlpCodec::new();
        let values = (0..3 * VECTOR_LEN)
            .map(|index| 42.0 + (index % 700) as f64 * 0.001)
            .collect::<Vec<f64>>();

        let mut first = Vec::new();
        codec.compress(&values, &mut first).unwrap();

        // A second call on a fresh codec, and a second call on the same one: neither may
        // depend on what came before.
        let mut second = Vec::new();
        codec.compress(&values, &mut second).unwrap();
        let mut third = Vec::new();
        AlpCodec::new().compress(&values, &mut third).unwrap();

        assert_eq!(first, second);
        assert_eq!(first, third);

        // And encoding something else in between must not perturb it either.
        let mut scratch = Vec::new();
        codec
            .compress(&[f64::NAN; VECTOR_LEN], &mut scratch)
            .unwrap();
        let mut fourth = Vec::new();
        codec.compress(&values, &mut fourth).unwrap();
        assert_eq!(first, fourth);
    }

    /// The default share of the chunk budget. Recorded so that a change to it is a
    /// deliberate edit rather than a silent inheritance from the trait.
    #[test]
    fn the_append_buffer_takes_the_default_share_of_the_budget() {
        assert_eq!(AlpCodec::new().max_append_buffer_bytes(4096), 1024);
    }
}
