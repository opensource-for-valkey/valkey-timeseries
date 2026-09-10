//! Property-based tests for [`AlpCodec`]: fidelity, and survival of corrupt input.
//!
//! Two properties, answering to two different risks.
//!
//! **Fidelity.** ALP is lossless by construction, but only because values it cannot
//! project onto an integer are recorded as exceptions with their original bits. Whether
//! that holds is a question about arbitrary bit patterns, which is what a generator is for:
//! the example-based tests cover the special values a person thinks to write down, and this
//! covers the ones they do not.
//!
//! **Corrupt input.** [`fastalp`] decodes with raw pointers and unchecked indexing, and
//! the bytes reaching it here arrive from `RESTORE` and from RDB load, which is to say
//! from outside the process. The framing in [`AlpCodec`] is what stands between the two,
//! so it has to hold against a payload that has been truncated or had bytes flipped: the
//! codec may return an error or a short read, but it must not panic, and it must not hand
//! [`fastalp`] a buffer whose header disagrees with its length.

use super::AlpCodec;
use crate::series::chunks::block::DoubleCodec;
use proptest::prelude::*;

/// Arbitrary `f64` bit patterns, NaN payloads and infinities included.
///
/// Drawing from the bits rather than from a float strategy is deliberate: it is the only
/// way to reach the signalling NaNs and odd payloads that a codec storing "the original
/// bits" has to preserve, and those are exactly the values an exception list exists for.
fn values_strategy(max_len: usize) -> impl Strategy<Value = Vec<f64>> {
    prop::collection::vec(any::<u64>().prop_map(f64::from_bits), 0..max_len)
}

/// Decimal measurements with a scattering of specials, which is the shape ALP is for.
///
/// Uniform bit patterns almost never look like a decimal, so they exercise the exception
/// and raw-fallback paths and little else. This generator produces columns that actually
/// encode, so the property covers the bit-packing and delta paths too.
fn decimal_values_strategy(max_len: usize) -> impl Strategy<Value = Vec<f64>> {
    let sample = prop_oneof![
        9 => (-100_000i64..100_000i64, 0u32..4).prop_map(|(units, places)| {
            units as f64 / 10f64.powi(places as i32)
        }),
        1 => prop_oneof![
            Just(f64::NAN),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            Just(-0.0),
            any::<u64>().prop_map(f64::from_bits),
        ],
    ];
    prop::collection::vec(sample, 0..max_len)
}

fn assert_round_trip(values: &[f64]) -> Result<(), TestCaseError> {
    let codec = AlpCodec::new();
    let mut encoded = Vec::new();
    let metadata = codec.compress(values, &mut encoded).unwrap();
    prop_assert_eq!(metadata.total_count, values.len());
    prop_assert_eq!(metadata.compressed_size, encoded.len());

    let expected = values.iter().map(|v| v.to_bits()).collect::<Vec<_>>();

    let streamed = codec
        .iter(&encoded)
        .map_err(|error| TestCaseError::fail(format!("iter rejected its own output: {error}")))?
        .map(|v| v.to_bits())
        .collect::<Vec<_>>();
    prop_assert_eq!(&streamed, &expected);

    let mut bulk = vec![0.0f64; values.len()];
    codec.decompress(&encoded, &mut bulk).map_err(|error| {
        TestCaseError::fail(format!("decompress rejected its own output: {error}"))
    })?;
    prop_assert_eq!(
        bulk.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
        expected
    );
    Ok(())
}

/// Runs both decode paths over `bytes` and requires only that neither escapes.
///
/// The two paths validate the same frame but consume it differently - one lazily, one into
/// a caller's slice - so a bound that holds in one is not evidence about the other.
fn assert_survives_corruption(bytes: &[u8]) -> Result<(), TestCaseError> {
    let codec = AlpCodec::new();

    // A frame that validates may still fail to decode; both outcomes are fine, and so is
    // a short read. What is not fine is a panic, or a value count past what the header
    // claimed.
    if let Ok(iter) = codec.iter(bytes) {
        let (lower, upper) = iter.size_hint();
        let claimed = upper.expect("the frame header bounds the value count");
        prop_assert_eq!(lower, claimed);
        let decoded = iter.count();
        prop_assert!(
            decoded <= claimed,
            "iterator yielded {} values against a header claiming {}",
            decoded,
            claimed
        );
    }

    // Sized from the header rather than from the payload, which is what a caller of
    // `decompress` has to do. A destination that is too short is an error, not a write.
    let claimed = bytes
        .get(..4)
        .map(|head| u32::from_le_bytes(head.try_into().unwrap()) as usize)
        .unwrap_or(0);
    let mut dst = vec![0.0f64; claimed.min(8192)];
    let _ = codec.decompress(bytes, &mut dst);
    Ok(())
}

proptest! {
    #[test]
    fn round_trips_arbitrary_bit_patterns(values in values_strategy(600)) {
        assert_round_trip(&values)?;
    }

    #[test]
    fn round_trips_decimal_columns(values in decimal_values_strategy(3000)) {
        assert_round_trip(&values)?;
    }

    /// A column long enough to be cut into several vectors, so the framing is under test
    /// rather than a single block.
    #[test]
    fn round_trips_multi_vector_columns(
        values in decimal_values_strategy(5000).prop_filter(
            "long enough to span vectors",
            |values| values.len() > super::VECTOR_LEN,
        )
    ) {
        assert_round_trip(&values)?;
    }

    /// Every truncation of a valid frame.
    #[test]
    fn survives_truncation(
        values in decimal_values_strategy(2500),
        cut in 0.0f64..1.0,
    ) {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();
        let at = (encoded.len() as f64 * cut) as usize;
        assert_survives_corruption(&encoded[..at])?;
    }

    /// A valid frame with bytes flipped in it. Most such payloads fail validation; the
    /// ones that pass are the interesting half, since they reach the decoder.
    #[test]
    fn survives_bit_flips(
        values in decimal_values_strategy(2500),
        flips in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..12),
    ) {
        let codec = AlpCodec::new();
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();
        prop_assume!(!encoded.is_empty());

        for (index, mask) in flips {
            let at = index.index(encoded.len());
            encoded[at] ^= mask;
        }
        assert_survives_corruption(&encoded)?;
    }

    /// Bytes that were never an ALP column at all. The frame header is four bytes, so a
    /// generator producing arbitrary bytes reaches validation but essentially never
    /// reaches a decoder; this is about the validation path's own bounds.
    #[test]
    fn survives_arbitrary_bytes(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        assert_survives_corruption(&bytes)?;
    }

    /// Arbitrary bytes behind a header that claims a plausible count, which is the shape
    /// that gets furthest into validation before failing.
    #[test]
    fn survives_a_plausible_header_over_garbage(
        count in 1u32..4096,
        body in prop::collection::vec(any::<u8>(), 0..512),
    ) {
        let mut bytes = count.to_le_bytes().to_vec();
        bytes.extend_from_slice(&body);
        assert_survives_corruption(&bytes)?;
    }
}
