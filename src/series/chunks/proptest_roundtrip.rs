//! Property-based round-trip tests for the three chunk encodings.
//!
//! For every encoding, a randomly generated run of samples that is written into a
//! chunk must survive a `serialize` → `deserialize` round-trip unchanged: the
//! decoded chunk yields the same samples the encoder accepted and compares equal
//! to the original. This complements the example-based serialization tests in
//! `timeseries_chunk_tests.rs` with randomized coverage of timestamp deltas and
//! values: every class of `f64`, NaN (with payloads) and the infinities included,
//! compared bit for bit. `model_oracle_tests.rs` covers the write paths.

use crate::common::Sample;
use crate::series::chunks::{Chunk, ChunkEncoding, ChunkOps, TimeSeriesChunk};
use proptest::prelude::*;

/// Every encoding under test.
const CHUNK_TYPES: [ChunkEncoding; 5] = [
    ChunkEncoding::Uncompressed,
    ChunkEncoding::Gorilla,
    ChunkEncoding::Chimp,
    ChunkEncoding::Alp,
    ChunkEncoding::Pco,
];

/// A chunk size comfortably larger than the sample runs we generate, so the
/// encodings under test rarely reject a sample for capacity. (Uncompressed still
/// caps at `MAX_UNCOMPRESSED_SAMPLES`; the round-trip logic handles a full chunk
/// by only comparing the samples that were actually accepted.)
const CHUNK_SIZE: usize = 8192;

/// Upper bound on the number of samples per generated run. Kept below
/// `MAX_UNCOMPRESSED_SAMPLES` (256) so a full run typically fits in every
/// encoding while still exercising multi-sample encode paths.
const MAX_SAMPLES: usize = 200;

/// Strategy producing a run of samples with strictly increasing timestamps.
/// Timestamps are built by prefix-summing positive gaps from a random start,
/// which guarantees strict monotonicity (required by the append-only compressed
/// encoders) without risking `i64` overflow. Values cover every class of `f64`:
/// normal, subnormal and zero of both signs, the infinities, and NaN, including
/// arbitrary bit patterns so NaN payloads and signaling NaNs appear too.
fn samples_strategy() -> impl Strategy<Value = Vec<Sample>> {
    let value = prop_oneof![
        8 => prop::num::f64::POSITIVE
            | prop::num::f64::NEGATIVE
            | prop::num::f64::NORMAL
            | prop::num::f64::SUBNORMAL
            | prop::num::f64::ZERO
            | prop::num::f64::INFINITE
            | prop::num::f64::QUIET_NAN
            | prop::num::f64::SIGNALING_NAN,
        2 => any::<u64>().prop_map(f64::from_bits),
    ];
    let gap = 1i64..1_000_000i64;
    let start = 1i64..1_000_000_000i64;
    (start, prop::collection::vec((gap, value), 0..MAX_SAMPLES)).prop_map(|(start, pairs)| {
        let mut ts = start;
        let mut samples = Vec::with_capacity(pairs.len());
        for (gap, value) in pairs {
            samples.push(Sample {
                timestamp: ts,
                value,
            });
            ts = ts.saturating_add(gap);
        }
        samples
    })
}

/// Writes `samples` into a fresh chunk of the given `encoding`, then asserts the
/// chunk survives a serialize/deserialize round-trip with its data intact.
fn assert_roundtrip(encoding: ChunkEncoding, samples: &[Sample]) -> Result<(), TestCaseError> {
    let mut chunk = TimeSeriesChunk::new(encoding, CHUNK_SIZE);

    // Feed samples until the chunk rejects one for capacity, tracking exactly
    // what was accepted so the comparison below is independent of the cap.
    let mut accepted: Vec<Sample> = Vec::with_capacity(samples.len());
    for sample in samples {
        match chunk.add_sample(sample) {
            Ok(()) => accepted.push(*sample),
            Err(_) => break,
        }
    }

    let mut buf = Vec::new();
    chunk.serialize(&mut buf);
    let restored = TimeSeriesChunk::deserialize(&buf)
        .map_err(|e| TestCaseError::fail(format!("{encoding}: deserialize failed: {e:?}")))?;

    prop_assert_eq!(chunk.get_encoding(), restored.get_encoding());
    prop_assert_eq!(chunk.len(), restored.len());

    let original = chunk
        .get_range(0, i64::MAX)
        .map_err(|e| TestCaseError::fail(format!("{encoding}: get_range failed: {e:?}")))?;
    let decoded = restored
        .get_range(0, i64::MAX)
        .map_err(|e| TestCaseError::fail(format!("{encoding}: get_range failed: {e:?}")))?;

    // `Sample`'s `PartialEq` uses `==` and treats every NaN as equal, so compare
    // bit patterns: a sign flip on zero or a rewritten NaN payload must fail.
    let bits = |samples: &[Sample]| -> Vec<(i64, u64)> {
        samples
            .iter()
            .map(|s| (s.timestamp, s.value.to_bits()))
            .collect()
    };
    // The encoder must reproduce exactly the samples it accepted...
    prop_assert_eq!(bits(&original), bits(&accepted), "{}: encode", encoding);
    // ...and those samples must survive the serialize/deserialize round-trip.
    prop_assert_eq!(bits(&decoded), bits(&accepted), "{}: round trip", encoding);
    // Structural equality is the strongest statement of round-trip fidelity: the
    // decoded chunk (including any internal append/writer state) matches the original.
    prop_assert_eq!(chunk, restored);

    Ok(())
}

proptest! {
    /// A random run of samples round-trips through serialize/deserialize for
    /// every encoding.
    #[test]
    fn chunk_encoding_serialize_roundtrip(samples in samples_strategy()) {
        for &encoding in &CHUNK_TYPES {
            assert_roundtrip(encoding, &samples)?;
        }
    }
}
