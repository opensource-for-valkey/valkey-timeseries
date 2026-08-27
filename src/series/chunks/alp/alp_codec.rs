//! ALP value codec.
//!
//! ALP (Adaptive Lossless floating-Point, Afroozeh/Kuffo/Boncz, SIGMOD 2024) encodes a
//! double as a small integer plus a shared decimal exponent, patching the values that do
//! not fit as exceptions. Real measurements - which is what a time series holds - are
//! usually decimals with a handful of significant digits, so most of a block collapses to
//! a few bits per sample. Values that are not (full-mantissa noise, and the special
//! bit patterns) fall back to ALP_rd, which splits the bits instead. Either way the
//! encoding is bit-exact: NaN payloads, `-0.0`, infinities and subnormals all survive.

use crate::series::chunks::block::{BlockMetadata, CodecError, DoubleCodec};
use entropack_alp::{Compressed, compress, decompress};
use get_size2::GetSize;

/// [`DoubleCodec`] over [`entropack_alp`]'s ALPF wire format.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, GetSize)]
pub struct AlpCodec;

impl AlpCodec {
    pub fn new() -> Self {
        Self
    }

    /// Validates an encoded block and decodes it in one pass.
    ///
    /// ALP is a block format with no streaming decoder: a value's width depends on the
    /// vector's exponent and exception list, so there is nothing to seek to. Decoding is
    /// all-or-nothing, and both entry points go through here.
    fn decode(src: &[u8]) -> Result<Vec<f64>, CodecError> {
        // An empty column is written as zero bytes rather than an empty ALPF stream, so
        // that a chunk that has never been flushed costs nothing to hold or to read.
        if src.is_empty() {
            return Ok(Vec::new());
        }

        let compressed =
            Compressed::from_bytes(src).map_err(|e| CodecError::ProviderError(e.to_string()))?;
        Ok(decompress(&compressed))
    }
}

impl DoubleCodec for AlpCodec {
    /// ALP has no interior seek point - a value's width depends on its vector's exponent
    /// and exception list - so iteration walks a buffer this codec decoded in one go
    /// rather than borrowing the compressed bytes. Codecs with independently decodable
    /// pages should stream instead; the block layer reads lazily either way.
    type Iterator<'a> = std::vec::IntoIter<f64>;

    fn codec_id(&self) -> &'static str {
        "ALP"
    }

    fn iter<'a>(&'a self, src: &'a [u8]) -> Result<Self::Iterator<'a>, CodecError> {
        Ok(Self::decode(src)?.into_iter())
    }

    fn compress(&self, data: &[f64], dst: &mut Vec<u8>) -> Result<BlockMetadata, CodecError> {
        if data.is_empty() {
            return Ok(BlockMetadata {
                total_count: 0,
                valid_count: 0,
                compressed_size: 0,
                has_nulls: false,
            });
        }

        let encoded = compress(data).to_bytes();
        dst.extend_from_slice(&encoded);
        Ok(BlockMetadata {
            total_count: data.len(),
            valid_count: data.len(),
            compressed_size: encoded.len(),
            // The block layer stores no validity mask: an absent sample is an absent
            // timestamp, not a null slot in the value column.
            has_nulls: false,
        })
    }

    fn decompress(&self, src: &[u8], dst_data: &mut [f64]) -> Result<(), CodecError> {
        let values = Self::decode(src)?;
        if values.len() != dst_data.len() {
            return Err(CodecError::LengthMismatch {
                data_len: dst_data.len(),
                bitmap_bits: values.len(),
            });
        }
        dst_data.copy_from_slice(&values);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::AlpCodec;
    use crate::series::chunks::block::DoubleCodec;

    fn round_trip(values: &[f64]) -> Vec<f64> {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        let metadata = codec.compress(values, &mut encoded).unwrap();

        assert_eq!(metadata.total_count, values.len());
        assert_eq!(metadata.valid_count, values.len());
        assert_eq!(metadata.compressed_size, encoded.len());
        assert!(!metadata.has_nulls);

        let mut decompressed = vec![0.0; values.len()];
        codec.decompress(&encoded, &mut decompressed).unwrap();
        let iterated = codec.iter(&encoded).unwrap().collect::<Vec<_>>();
        assert_eq!(
            decompressed.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            iterated.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            "decompress and iter disagree"
        );
        iterated
    }

    #[test]
    fn round_trips_decimal_measurements_bit_exactly() {
        let values = (0..4096)
            .map(|index| 21.5 + (index % 97) as f64 / 100.0)
            .collect::<Vec<_>>();

        assert_eq!(round_trip(&values), values);
    }

    #[test]
    fn round_trips_special_bit_patterns() {
        let values = [
            -0.0,
            0.0,
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0042),
            f64::from_bits(0xfff8_0000_0000_0001),
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
            f64::MIN,
        ];

        assert_eq!(
            round_trip(&values)
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            values.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn round_trips_full_mantissa_values_through_the_rd_fallback() {
        // Values with no short decimal form defeat the exponent scheme, so the encoder
        // falls back to splitting the bit pattern. The contract is the same either way.
        let values = (0..2048)
            .map(|index| {
                f64::from_bits(
                    0x3ff0_0000_0000_0000 ^ (index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            round_trip(&values)
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            values.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn an_empty_column_encodes_to_no_bytes() {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        let metadata = codec.compress(&[], &mut encoded).unwrap();

        assert_eq!(metadata.total_count, 0);
        assert!(encoded.is_empty());
        assert_eq!(codec.iter(&encoded).unwrap().count(), 0);
    }

    #[test]
    fn rejects_a_payload_it_did_not_produce() {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        codec.compress(&[1.0, 2.0, 3.0], &mut encoded).unwrap();

        let mut truncated = encoded.clone();
        truncated.pop();
        let mut extended = encoded.clone();
        extended.push(0);
        let mut corrupted = encoded.clone();
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0xff;

        assert!(codec.iter(b"not an ALP block").is_err());
        assert!(codec.iter(&truncated).is_err());
        assert!(codec.iter(&extended).is_err());
        assert!(codec.iter(&corrupted).is_err());
    }

    #[test]
    fn decompress_rejects_a_mismatched_destination() {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        codec.compress(&[1.0, 2.0, 3.0], &mut encoded).unwrap();

        assert!(codec.decompress(&encoded, &mut [0.0; 2]).is_err());
        assert!(codec.decompress(&encoded, &mut [0.0; 4]).is_err());
    }

    #[test]
    fn decimal_measurements_cost_far_less_than_their_raw_form() {
        let values = (0..4096)
            .map(|index| 100.0 + (index % 1000) as f64 / 10.0)
            .collect::<Vec<_>>();
        let mut encoded = Vec::new();
        AlpCodec::new().compress(&values, &mut encoded).unwrap();

        assert!(
            encoded.len() < size_of_val(values.as_slice()) / 4,
            "expected better than 4x on decimal data, got {} bytes for {} values",
            encoded.len(),
            values.len()
        );
    }
}
