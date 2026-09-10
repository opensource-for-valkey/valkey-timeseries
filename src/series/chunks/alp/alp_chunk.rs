//! [`AlpChunk`]: a [`BlockChunk`] pairing the ALP value codec with [`DeltaForCodec`]'s
//! timestamp codec.
//!
//! The two columns play to different structure. Timestamps arrive on a cadence, so their
//! gaps are near-constant and collapse to almost nothing once each run is measured against
//! its own minimum - that is [`DeltaForCodec`]. Values are decimals with a few significant
//! digits, which is what [`AlpCodec`] was built for. Neither codec encodes a sample in
//! place, so the chunk buffers appends and rebuilds both columns on flush; [`BlockChunk`]
//! is that machinery.

use super::AlpCodec;
#[cfg(doc)]
use crate::series::chunks::block::DoubleCodec;
use crate::series::chunks::block::{BlockChunk, DeltaForCodec};

/// Appends buffered before an ALP chunk rebuilds its columns.
///
/// A pending write sits uncompressed and counts against the chunk's byte budget until it
/// is folded in, so this trades chunk capacity for rebuilds avoided. It is the coarser of
/// the two bounds on that trade; the finer one is proportional to the budget and is
/// [`DoubleCodec::max_append_buffer_bytes`], which [`AlpCodec`] leaves at the trait
/// default. Which of the two binds depends on the budget: the byte share binds at 1 KiB
/// and 4 KiB, this count at 64 KiB.
///
/// # Why 512
///
/// This bound only governs where the byte share does not, which is large budgets: at
/// 1 KiB the quarter share admits about 11 entries and at 4 KiB about 43, so anything
/// above that is unreachable there and costs nothing. At 64 KiB it is the only bound in
/// play, and raising it is worth a great deal. Swept over six workloads, medians against
/// the previous value of 64:
///
/// | entries | append @64 KiB | bulk merge @64 KiB | capacity @64 KiB | bytes/sample @64 KiB |
/// |---|---|---|---|---|
/// | 64 | 100% | 100% | 100% | 100% |
/// | 128 | 49.3% | 49.5% | 99.3% | 100.7% |
/// | 256 | 24.7% | 24.9% | 98.9% | 101.2% |
/// | **512** | **12.8%** | **13.0%** | **99.0%** | **101.0%** |
///
/// Sizes here are [`data_size`](BlockChunk::data_size), not the serialized length: a
/// pending write is charged at its full uncompressed width, which is both what a byte
/// budget is measured against and what the compression baseline divides by. Measuring the
/// serialized length instead understates the cost of a larger buffer by roughly half, and
/// is what made an earlier pass of this sweep reach the wrong answer for PCO.
///
/// Both write paths gain, which is worth noting because the byte share moves only one of
/// them: a batched [`merge_samples`](crate::series::chunks::ChunkOps::merge_samples) folds
/// once per call, so a count low enough to trip on every batch makes every batch a
/// rebuild. 512 buys a 7.8x cheaper write for 1% of bytes per sample - which lands as
/// 1.5-2.8% of ratio on the high-entropy 64 KiB shapes and nothing anywhere else, moving
/// the encoding's geomean by 0.5%. The value is deliberately below the ~682 entries a
/// 64 KiB chunk's quarter share admits, so the two bounds still meet rather than one
/// shadowing the other; past it the ratio cost climbs sharply for little further speed.
///
/// This was 64 until the reservation became budget-aware. [`BlockChunk`] used to pre-size
/// the buffer to this constant at every budget, so the cost was resident memory on every
/// chunk whether it could reach the count or not, and 512 would have put 12 KiB of buffer
/// in an empty 1 KiB chunk. It now reserves the smaller of the two bounds - see
/// `BlockChunk::initial_buffer_capacity` - so an empty 1 KiB chunk holds 408 bytes and an
/// empty 4 KiB chunk 1,176, whatever this says.
pub const ALP_APPEND_BUFFER_SIZE: usize = 512;

/// A chunk that compresses its values with [`AlpCodec`].
pub type AlpChunk = BlockChunk<AlpCodec, ALP_APPEND_BUFFER_SIZE, DeltaForCodec>;

#[cfg(test)]
mod tests {
    use super::{ALP_APPEND_BUFFER_SIZE, AlpChunk};
    use crate::common::Sample;
    use crate::series::chunks::chunk::ChunkOps;

    fn samples(count: usize) -> Vec<Sample> {
        (0..count)
            .map(|index| {
                Sample::new(
                    (index as i64 + 1) * 1000,
                    20.0 + (index % 500) as f64 * 0.01,
                )
            })
            .collect()
    }

    /// A chunk large enough to hold more than one ALP vector, which is the case the
    /// shared encoding rosters never reach: they run at chunk sizes that fill well
    /// before 1024 samples, so the framing between vectors goes untested there.
    #[test]
    fn round_trips_a_column_spanning_several_vectors() {
        let data = samples(4000);
        let mut chunk = AlpChunk::with_max_size(1024 * 1024);
        for sample in &data {
            chunk.add_sample(sample).unwrap();
        }
        chunk.optimize().unwrap();

        assert_eq!(chunk.len(), data.len());
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), data);
        assert_eq!(chunk.first_timestamp(), data[0].timestamp);
        assert_eq!(chunk.last_timestamp(), data[data.len() - 1].timestamp);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        let decoded = AlpChunk::deserialize(&encoded).unwrap();
        assert_eq!(decoded.iter().unwrap().collect::<Vec<_>>(), data);
    }

    /// A read of the head must not decode the whole column. The assertion available here
    /// is behavioural rather than instrumented: taking a handful of samples from a chunk
    /// holding several vectors has to agree with the full scan.
    #[test]
    fn a_partial_read_agrees_with_a_full_scan() {
        let data = samples(3500);
        let mut chunk = AlpChunk::with_max_size(1024 * 1024);
        for sample in &data {
            chunk.add_sample(sample).unwrap();
        }
        chunk.optimize().unwrap();

        let head = chunk.iter().unwrap().take(10).collect::<Vec<_>>();
        assert_eq!(head, data[..10]);

        // A window landing inside the second vector.
        let start = data[1500].timestamp;
        let end = data[1520].timestamp;
        assert_eq!(chunk.get_range(start, end).unwrap(), data[1500..=1520]);
    }

    /// Values ALP cannot project onto an integer become exceptions; they still have to
    /// come back with their bits intact, through the chunk rather than the codec.
    #[test]
    fn preserves_exceptional_values_through_the_chunk() {
        let values = [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            12.34,
        ];
        let mut chunk = AlpChunk::with_max_size(4096);
        for (index, value) in values.iter().enumerate() {
            chunk
                .add_sample(&Sample::new((index as i64 + 1) * 10, *value))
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

    /// The buffer is bounded by a count as well as by a share of the byte budget. With a
    /// budget large enough that the share never binds, this is what folds writes in.
    #[test]
    fn the_append_buffer_is_bounded_by_its_sample_count() {
        let mut chunk = AlpChunk::with_max_size(1024 * 1024);
        for sample in samples(ALP_APPEND_BUFFER_SIZE * 2 + 1) {
            chunk.add_sample(&sample).unwrap();
        }

        assert!(
            chunk.buffered_len() <= ALP_APPEND_BUFFER_SIZE,
            "buffer held {} entries, past the {ALP_APPEND_BUFFER_SIZE} bound",
            chunk.buffered_len()
        );
        assert!(chunk.encoded_len() > 0, "nothing was ever folded in");
        assert_eq!(chunk.len(), ALP_APPEND_BUFFER_SIZE * 2 + 1);
    }
}
