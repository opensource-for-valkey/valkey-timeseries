//! [`AlpChunk`]: a [`BlockChunk`] that stores values with ALP and timestamps with
//! miniblock frames of reference.
//!
//! The two columns play to different structure. Timestamps arrive on a cadence, so their
//! gaps are near-constant and collapse to almost nothing once each run of them is measured
//! against its own minimum. Values are decimals with few significant digits, which is
//! exactly what ALP was built for. Neither codec can encode a sample in place, so the
//! chunk buffers appends and rebuilds both columns on flush - see [`BlockChunk`] for that
//! machinery.

use super::alp_codec::AlpCodec;
use crate::series::chunks::block::BlockChunk;

/// Appends buffered before an ALP chunk rebuilds its blocks.
///
/// A pending write is one uncompressed entry, roughly the size of the sample it stands
/// for, and it counts against the chunk's byte budget until it is folded in - so the
/// buffer trades effective chunk capacity for rebuilds avoided. That trade is priced in
/// bytes and [`AlpCodec`]'s `max_append_buffer_bytes` is where ALP prices it; this count
/// is the second, coarser bound.
///
/// The two answer to different things, which is why both are worth having. The byte share
/// is proportional, so it says the same thing at every chunk size; this count is absolute,
/// so it says more the larger the budget. At the 4 KiB default the share binds first, at
/// 85 entries, and this bound never fires. At 64 KiB the share alone would allow 1365
/// entries - a sixth of the budget sitting uncompressed, and measurably more than the
/// fold-before-full rule can recover - so this is what stops it there instead.
pub const ALP_APPEND_BUFFER_SIZE: usize = 128;

/// A chunk that compresses its values with [`AlpCodec`].
///
/// Timestamps use [`DeltaForCodec`](crate::series::chunks::DeltaForCodec), the
/// [`BlockChunk`] default. The third parameter overrides that per workload - see that
/// codec's docs for the shapes where a single global bit width is the better trade.
///
/// ALP pays a fixed cost per block and per 1024-value vector, so it needs a chunk with
/// room to amortize it. Measured against raw samples on three-decimal data at a 1 s
/// cadence, the ratio climbs with the budget: ~1.3x at 1 KiB, ~8x at the 4 KiB default,
/// ~11.5x at 64 KiB. Below roughly 1 KiB the fixed cost swamps the gain and the streaming
/// XOR encodings are the better choice.
pub type AlpChunk = BlockChunk<AlpCodec, ALP_APPEND_BUFFER_SIZE>;

#[cfg(test)]
mod tests {
    use super::AlpChunk;
    use crate::common::{SAMPLE_SIZE, Sample};
    use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
    use crate::series::DuplicatePolicy;
    use crate::series::chunks::chunk::{Chunk, ChunkOps};
    use crate::tests::generators::DataGenerator;
    use std::time::Duration;

    /// Seeded so the compression assertions below measure the codec rather than
    /// whatever values the generator happened to draw.
    fn generate_samples(count: usize) -> Vec<Sample> {
        DataGenerator::builder()
            .samples(count)
            .start(1000)
            .decimal_digits(3)
            .interval(Duration::from_millis(1000))
            .seed(0x05ee_da19)
            .build()
            .generate()
    }

    fn filled(count: usize) -> (AlpChunk, Vec<Sample>) {
        let samples = generate_samples(count);
        let mut chunk = AlpChunk::with_max_size(1024 * 1024);
        for sample in &samples {
            chunk.add_sample(sample).unwrap();
        }
        (chunk, samples)
    }

    #[test]
    fn round_trips_a_realistic_series() {
        let (chunk, samples) = filled(5000);

        assert_eq!(chunk.len(), samples.len());
        assert_eq!(chunk.first_timestamp(), samples[0].timestamp);
        assert_eq!(chunk.last_timestamp(), samples.last().unwrap().timestamp);
        assert_eq!(chunk.last_value(), samples.last().unwrap().value);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples);
    }

    #[test]
    fn compresses_decimal_measurements_well_below_their_raw_size() {
        let (mut chunk, samples) = filled(5000);
        // Fold the append buffer in: the pending writes are uncompressed by definition,
        // and it is the encoded blocks whose size is the point here.
        chunk.optimize().unwrap();

        let raw = samples.len() * SAMPLE_SIZE;
        assert!(
            chunk.data_size() < raw / 6,
            "expected better than 6x, got {} bytes for {raw} raw",
            chunk.data_size()
        );
        assert!(chunk.compression_ratio() > 6.0);
        assert!(chunk.bytes_per_sample() < SAMPLE_SIZE);
    }

    #[test]
    fn reads_a_range_out_of_the_middle() {
        let (chunk, samples) = filled(500);
        let expected = &samples[100..=200];

        assert_eq!(
            chunk
                .get_range(
                    expected[0].timestamp,
                    expected[expected.len() - 1].timestamp
                )
                .unwrap(),
            expected
        );
    }

    #[test]
    fn accepts_out_of_order_and_duplicate_writes() {
        let (mut chunk, samples) = filled(200);
        let target = samples[50];

        assert!(
            !chunk
                .upsert_sample(
                    Sample::new(target.timestamp, 42.5),
                    DuplicatePolicy::KeepLast
                )
                .unwrap()
        );
        assert_eq!(chunk.len(), samples.len());
        assert_eq!(
            chunk.get_range(target.timestamp, target.timestamp).unwrap(),
            [Sample::new(target.timestamp, 42.5)]
        );

        // A timestamp between two existing samples has to land in order.
        let inserted = Sample::new(target.timestamp + 1, 7.25);
        chunk
            .upsert_sample(inserted, DuplicatePolicy::KeepLast)
            .unwrap();
        assert_eq!(chunk.len(), samples.len() + 1);
        assert!(chunk.iter().unwrap().is_sorted_by_key(|s| s.timestamp));
    }

    #[test]
    fn removes_a_range_and_splits() {
        let (mut chunk, samples) = filled(1000);

        let removed = chunk
            .remove_range(samples[10].timestamp, samples[19].timestamp)
            .unwrap();
        assert_eq!(removed, 10);
        assert_eq!(chunk.len(), 990);

        let right = chunk.split().unwrap();
        assert_eq!(chunk.len() + right.len(), 990);
        assert!(chunk.last_timestamp() < right.first_timestamp());
    }

    #[test]
    fn survives_a_serialization_round_trip_with_pending_writes() {
        let (mut chunk, samples) = filled(1000);
        // Leave a partially filled append buffer so both halves have to round trip.
        chunk
            .add_sample(&Sample::new(i64::from(u32::MAX), 1.5))
            .unwrap();

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        let decoded = AlpChunk::deserialize(&encoded).unwrap();

        assert_eq!(decoded.len(), samples.len() + 1);
        assert_eq!(
            decoded.iter().unwrap().collect::<Vec<_>>(),
            chunk.iter().unwrap().collect::<Vec<_>>()
        );
        assert!(encoded.len() < samples.len() * SAMPLE_SIZE / 2);
    }

    #[test]
    fn preserves_float_bits_that_defeat_the_decimal_encoding() {
        let mut chunk = AlpChunk::new();
        let values = [f64::NAN, -0.0, f64::INFINITY, f64::MIN_POSITIVE, 1.0 / 3.0];
        for (index, value) in values.iter().enumerate() {
            chunk
                .add_sample(&Sample::new(index as i64 * 1000, *value))
                .unwrap();
        }
        chunk.optimize().unwrap();

        assert_eq!(
            chunk
                .iter()
                .unwrap()
                .map(|sample| sample.value.to_bits())
                .collect::<Vec<_>>(),
            values.map(f64::to_bits)
        );
    }

    /// Sealing a chunk has to leave nothing uncompressed behind.
    ///
    /// The append buffer earns its keep only while another write might still join it and
    /// share the rebuild. Once the series moves on, an unfolded buffer is pure cost - it
    /// is charged to the chunk's byte budget at its uncompressed width and buys nothing -
    /// so `optimize` is what the series calls when it leaves a chunk behind.
    #[test]
    fn sealing_folds_the_buffer_in_and_shrinks_the_chunk() {
        let mut chunk = AlpChunk::with_max_size(DEFAULT_CHUNK_SIZE_BYTES);
        for sample in generate_samples(20_000) {
            if chunk.is_full() {
                break;
            }
            chunk.add_sample(&sample).unwrap();
        }
        let held = chunk.len();
        let unsealed = chunk.data_size();

        chunk.optimize().unwrap();

        let sealed = chunk.data_size();
        println!(
            "ALP @ {DEFAULT_CHUNK_SIZE_BYTES}B: {held} samples, {unsealed} B unsealed ->              {sealed} B sealed ({:.3} B/sample at rest)",
            sealed as f64 / held as f64
        );
        assert_eq!(chunk.len(), held, "sealing must not lose samples");
        assert!(
            sealed < unsealed,
            "sealing left {sealed} B where the unsealed chunk held {unsealed} B"
        );
    }

    #[test]
    fn fills_up_against_the_configured_byte_budget() {
        let mut chunk = AlpChunk::with_max_size(DEFAULT_CHUNK_SIZE_BYTES);
        assert!(!chunk.is_full());

        for sample in generate_samples(20_000) {
            chunk.add_sample(&sample).unwrap();
            if chunk.is_full() {
                break;
            }
        }

        assert!(chunk.is_full());
        // The budget has to go on encoded samples rather than on a buffer full of
        // pending writes, so a full chunk holds several times what raw samples would.
        let raw_capacity = DEFAULT_CHUNK_SIZE_BYTES / SAMPLE_SIZE;
        assert!(
            chunk.len() > raw_capacity * 6,
            "held {} samples where {raw_capacity} would fit uncompressed",
            chunk.len()
        );
    }
}
