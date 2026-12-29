//! Model-based tests: every chunk encoding against a plain sorted `Vec<Sample>`.
//!
//! A random sequence of operations — append, upsert under every duplicate policy, batch
//! merge, range removal, split, and a serialize/deserialize round trip — is applied to one
//! chunk of each encoding and to the model. After every step each chunk must hold exactly
//! the model's samples, compared bit for bit (`f64::to_bits`), so a codec that flips the
//! sign of zero or rewrites a NaN payload fails here even though `Sample`'s `PartialEq`
//! (which uses `==` and treats every NaN as equal) would let it pass.
//!
//! The model is deliberately the simplest thing that can be right: a sorted vector, with
//! collisions resolved by `DuplicatePolicy::duplicate_value`, the one rule every write path
//! uses. Comparing the compressed encodings against it, rather than against each other,
//! also checks the uncompressed encoding, which the rest of the tests treat as the reference.

use crate::common::Sample;
use crate::error::TsdbResult;
use crate::series::chunks::{Chunk, ChunkEncoding, ChunkOps, TimeSeriesChunk};
use crate::series::{DuplicatePolicy, SampleAddResult};
use proptest::prelude::*;

const ENCODINGS: [ChunkEncoding; 5] = [
    ChunkEncoding::Uncompressed,
    ChunkEncoding::Gorilla,
    ChunkEncoding::Chimp,
    ChunkEncoding::Pco,
    ChunkEncoding::Alp,
];

/// Large enough that no encoding refuses a sample for capacity within one case.
const CHUNK_SIZE: usize = 1 << 20;

/// Upserts and merges land in `[0, TS_DOMAIN)`, so they collide with stored samples often.
const TS_DOMAIN: i64 = 3_000;

const POLICIES: [DuplicatePolicy; 6] = [
    DuplicatePolicy::Block,
    DuplicatePolicy::KeepFirst,
    DuplicatePolicy::KeepLast,
    DuplicatePolicy::Min,
    DuplicatePolicy::Max,
    DuplicatePolicy::Sum,
];

/// Values a codec must carry unchanged, bit for bit. The fixed ones are the edge cases of
/// XOR encoding: a repeat (XOR zero), `0.0` next to `-0.0` (only the sign bit differs),
/// NaNs with and without payloads, the infinities and subnormals. Small whole numbers make
/// runs that take the codecs' short paths, two-decimal values are what ALP factors into
/// integers, and arbitrary bit patterns cover everything else (ALP stores them as exceptions).
fn any_value() -> impl Strategy<Value = f64> {
    let specials = prop::sample::select(vec![
        0.0,
        -0.0,
        1.0,
        -1.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
        -f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001), // quiet NaN with a payload
        f64::from_bits(0xfff8_dead_beef_0000), // negative quiet NaN with a payload
        f64::from_bits(0x7ff0_0000_0000_0001), // signaling NaN
        f64::MIN_POSITIVE,
        f64::from_bits(1),  // smallest subnormal
        -f64::from_bits(1), // its negative
        f64::MAX,
        f64::MIN,
    ]);
    prop_oneof![
        4 => specials,
        3 => (0i32..100).prop_map(f64::from),
        2 => (-10_000i32..10_000).prop_map(|cents| f64::from(cents) / 100.0),
        3 => any::<u64>().prop_map(f64::from_bits),
    ]
}

fn any_policy() -> impl Strategy<Value = DuplicatePolicy> {
    prop::sample::select(POLICIES.as_slice())
}

#[derive(Clone, Debug)]
enum Op {
    /// Appends after the last sample, one `add_sample` each; `gap` > 0 between them.
    Append(Vec<(i64, f64)>),
    Upsert(Sample, DuplicatePolicy),
    /// Strictly increasing timestamps (the precondition of `merge_samples`).
    Merge(Vec<Sample>, Option<DuplicatePolicy>),
    RemoveRange(i64, i64),
    /// Splits the chunk in half and keeps the lower half, or the upper one.
    Split {
        keep_upper: bool,
    },
    Roundtrip,
}

fn any_gap() -> impl Strategy<Value = i64> {
    // Mostly small deltas, with some that need the codecs' widest timestamp encodings.
    prop_oneof![
        8 => 1i64..100,
        1 => 1i64..1_000_000,
        1 => 1i64..(1 << 40),
    ]
}

fn any_op() -> impl Strategy<Value = Op> {
    let sample =
        (0..TS_DOMAIN, any_value()).prop_map(|(timestamp, value)| Sample { timestamp, value });
    let sorted_samples =
        prop::collection::btree_map(0..TS_DOMAIN, any_value(), 1..40).prop_map(|m| {
            m.into_iter()
                .map(|(timestamp, value)| Sample { timestamp, value })
                .collect::<Vec<_>>()
        });
    prop_oneof![
        3 => prop::collection::vec((any_gap(), any_value()), 1..40).prop_map(Op::Append),
        4 => (sample, any_policy()).prop_map(|(s, p)| Op::Upsert(s, p)),
        2 => (sorted_samples, prop::option::of(any_policy())).prop_map(|(s, p)| Op::Merge(s, p)),
        2 => (0..TS_DOMAIN, 0i64..500).prop_map(|(start, len)| Op::RemoveRange(start, start + len)),
        1 => any::<bool>().prop_map(|keep_upper| Op::Split { keep_upper }),
        1 => Just(Op::Roundtrip),
    ]
}

/// The model's verdict on one incoming sample: what is stored, and whether it was refused.
fn resolve(model: &mut Vec<Sample>, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<bool> {
    match model.binary_search_by_key(&sample.timestamp, |s| s.timestamp) {
        Ok(i) => {
            model[i].value =
                policy.duplicate_value(sample.timestamp, model[i].value, sample.value)?;
            Ok(false)
        }
        Err(i) => {
            model.insert(i, sample);
            Ok(true)
        }
    }
}

/// `(timestamp, bits)` pairs: the form in which two sample runs must be identical.
fn bits(samples: &[Sample]) -> Vec<(i64, u64)> {
    samples
        .iter()
        .map(|s| (s.timestamp, s.value.to_bits()))
        .collect()
}

fn chunk_bits(chunk: &TimeSeriesChunk) -> Vec<(i64, u64)> {
    chunk
        .iter()
        .map(|s| (s.timestamp, s.value.to_bits()))
        .collect()
}

/// A merge result reduced to what every encoding must agree on. The value reported for an
/// upsert into an existing timestamp is unspecified (see `SampleAddResult::Ok`).
#[derive(Debug, PartialEq)]
enum Outcome {
    Stored(i64),
    Duplicate,
    Other(String),
}

fn outcome(result: &SampleAddResult) -> Outcome {
    match result {
        SampleAddResult::Ok(s) => Outcome::Stored(s.timestamp),
        SampleAddResult::Duplicate => Outcome::Duplicate,
        other => Outcome::Other(format!("{other:?}")),
    }
}

fn check_state(
    step: usize,
    op: &Op,
    chunk: &TimeSeriesChunk,
    model: &[Sample],
    window: (i64, i64),
) -> Result<(), TestCaseError> {
    let enc = chunk.get_encoding();
    let ctx = || format!("{enc} after step {step} ({op:?})");

    prop_assert_eq!(chunk.len(), model.len(), "len: {}", ctx());
    prop_assert_eq!(chunk_bits(chunk), bits(model), "contents: {}", ctx());
    if let (Some(first), Some(last)) = (model.first(), model.last()) {
        prop_assert_eq!(
            chunk.first_timestamp(),
            first.timestamp,
            "first ts: {}",
            ctx()
        );
        prop_assert_eq!(chunk.last_timestamp(), last.timestamp, "last ts: {}", ctx());
        prop_assert_eq!(
            chunk.last_value().to_bits(),
            last.value.to_bits(),
            "last value: {}",
            ctx()
        );
    }

    let (start, end) = window;
    let expected: Vec<Sample> = model
        .iter()
        .filter(|s| s.timestamp >= start && s.timestamp <= end)
        .copied()
        .collect();
    let ranged = chunk
        .get_range(start, end)
        .map_err(|e| TestCaseError::fail(format!("get_range: {e:?}: {}", ctx())))?;
    prop_assert_eq!(
        bits(&ranged),
        bits(&expected),
        "get_range({}, {}): {}",
        start,
        end,
        ctx()
    );
    let iterated: Vec<Sample> = chunk.range_iter(start, end).collect();
    prop_assert_eq!(
        bits(&iterated),
        bits(&expected),
        "range_iter({}, {}): {}",
        start,
        end,
        ctx()
    );
    Ok(())
}

/// Applies `op` to one chunk and returns the merge outcomes, if any, for cross-checking.
fn apply(chunk: &mut TimeSeriesChunk, op: &Op) -> Result<Option<Vec<Outcome>>, TestCaseError> {
    let enc = chunk.get_encoding();
    let fail = |what: &str, e: &dyn std::fmt::Debug| {
        TestCaseError::fail(format!("{enc}: {what}: {e:?} ({op:?})"))
    };
    match op {
        Op::Append(pairs) => {
            let mut ts = if chunk.is_empty() {
                0
            } else {
                chunk.last_timestamp()
            };
            for &(gap, value) in pairs {
                ts += gap;
                chunk
                    .add_sample(&Sample {
                        timestamp: ts,
                        value,
                    })
                    .map_err(|e| fail("add_sample", &e))?;
            }
        }
        Op::Upsert(sample, policy) => {
            let before = chunk_bits(chunk);
            if chunk.upsert_sample(*sample, *policy).is_err() {
                // A refused upsert must leave the chunk as it was.
                prop_assert_eq!(
                    chunk_bits(chunk),
                    before,
                    "{}: refused upsert changed the chunk",
                    enc
                );
            }
        }
        Op::Merge(samples, policy) => {
            let results = chunk
                .merge_samples(samples, *policy)
                .map_err(|e| fail("merge_samples", &e))?;
            return Ok(Some(results.iter().map(outcome).collect()));
        }
        Op::RemoveRange(start, end) => {
            chunk
                .remove_range(*start, *end)
                .map_err(|e| fail("remove_range", &e))?;
        }
        Op::Split { keep_upper } => {
            if chunk.len() >= 2 {
                let upper = chunk.split().map_err(|e| fail("split", &e))?;
                if *keep_upper {
                    *chunk = upper;
                }
            }
        }
        Op::Roundtrip => {
            let mut buf = Vec::new();
            chunk.serialize(&mut buf);
            *chunk = TimeSeriesChunk::deserialize(&buf).map_err(|e| fail("deserialize", &e))?;
        }
    }
    Ok(None)
}

/// The same `op` on the model, returning the merge outcomes it predicts.
fn apply_model(model: &mut Vec<Sample>, op: &Op) -> Option<Vec<Outcome>> {
    match op {
        Op::Append(pairs) => {
            let mut ts = model.last().map_or(0, |s| s.timestamp);
            for &(gap, value) in pairs {
                ts += gap;
                model.push(Sample {
                    timestamp: ts,
                    value,
                });
            }
        }
        Op::Upsert(sample, policy) => {
            let _ = resolve(model, *sample, *policy);
        }
        Op::Merge(samples, policy) => {
            let policy = policy.unwrap_or(DuplicatePolicy::KeepLast);
            let outcomes = samples
                .iter()
                .map(|&s| match resolve(model, s, policy) {
                    Ok(_) => Outcome::Stored(s.timestamp),
                    Err(_) => Outcome::Duplicate,
                })
                .collect();
            return Some(outcomes);
        }
        Op::RemoveRange(start, end) => {
            model.retain(|s| s.timestamp < *start || s.timestamp > *end);
        }
        Op::Split { keep_upper } => {
            if model.len() >= 2 {
                let mid = model.len() / 2;
                if *keep_upper {
                    model.drain(..mid);
                } else {
                    model.truncate(mid);
                }
            }
        }
        Op::Roundtrip => {}
    }
    None
}

proptest! {
    /// Every encoding agrees with the model, bit for bit, after every step of a random
    /// sequence of writes, removals, splits and round trips.
    #[test]
    fn every_encoding_matches_the_uncompressed_model(
        ops in prop::collection::vec(any_op(), 1..40),
        windows in prop::collection::vec((0..TS_DOMAIN * 2, 0i64..TS_DOMAIN), 40),
    ) {
        let mut model: Vec<Sample> = Vec::new();
        let mut chunks: Vec<TimeSeriesChunk> =
            ENCODINGS.iter().map(|&e| TimeSeriesChunk::new(e, CHUNK_SIZE)).collect();

        for (step, op) in ops.iter().enumerate() {
            let expected = apply_model(&mut model, op);
            let (start, len) = windows[step];
            for chunk in chunks.iter_mut() {
                let got = apply(chunk, op)?;
                prop_assert_eq!(
                    &got, &expected,
                    "{} merge outcomes after step {} ({:?})", chunk.get_encoding(), step, op
                );
                check_state(step, op, chunk, &model, (start, start + len))?;
            }
        }
    }
}

/// The cases the random search could miss in a short run, pinned: `-0.0` and `0.0` side by
/// side, NaN payloads, and the infinities, written through every path into every encoding.
#[test]
fn signed_zero_nan_payloads_and_infinities_survive_every_path() {
    let values = [
        0.0,
        -0.0,
        -0.0,
        0.0,
        f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001),
        f64::from_bits(0xfff8_dead_beef_0000),
        f64::from_bits(0x7ff0_0000_0000_0001),
        f64::INFINITY,
        f64::NEG_INFINITY,
        -0.0,
    ];
    let samples: Vec<Sample> = values
        .iter()
        .enumerate()
        .map(|(i, &value)| Sample {
            timestamp: 10 * i as i64,
            value,
        })
        .collect();

    for encoding in ENCODINGS {
        // Appended one at a time.
        let mut appended = TimeSeriesChunk::new(encoding, CHUNK_SIZE);
        for s in &samples {
            appended.add_sample(s).unwrap();
        }
        assert_eq!(
            chunk_bits(&appended),
            bits(&samples),
            "{encoding}: add_sample"
        );

        // Written in one batch, then serialized and read back.
        let mut batch = TimeSeriesChunk::new(encoding, CHUNK_SIZE);
        batch.set_data(&samples).unwrap();
        let mut buf = Vec::new();
        batch.serialize(&mut buf);
        let restored = TimeSeriesChunk::deserialize(&buf).unwrap();
        assert_eq!(
            chunk_bits(&restored),
            bits(&samples),
            "{encoding}: set_data + round trip"
        );

        // Upserted in reverse order, so every write re-encodes the samples after it.
        let mut upserted = TimeSeriesChunk::new(encoding, CHUNK_SIZE);
        for s in samples.iter().rev() {
            upserted
                .upsert_sample(*s, DuplicatePolicy::KeepLast)
                .unwrap();
        }
        assert_eq!(chunk_bits(&upserted), bits(&samples), "{encoding}: upsert");

        // `KeepLast` replaces `0.0` with `-0.0` and the reverse: `==` calls them equal, but
        // the stored value must still change.
        let mut flipped = TimeSeriesChunk::new(encoding, CHUNK_SIZE);
        flipped.set_data(&samples).unwrap();
        flipped
            .upsert_sample(
                Sample {
                    timestamp: 0,
                    value: -0.0,
                },
                DuplicatePolicy::KeepLast,
            )
            .unwrap();
        flipped
            .upsert_sample(
                Sample {
                    timestamp: 10,
                    value: 0.0,
                },
                DuplicatePolicy::KeepLast,
            )
            .unwrap();
        let got = chunk_bits(&flipped);
        assert_eq!(got[0], (0, (-0.0f64).to_bits()), "{encoding}: 0.0 -> -0.0");
        assert_eq!(got[1], (10, 0.0f64.to_bits()), "{encoding}: -0.0 -> 0.0");
    }
}
