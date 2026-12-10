//! Filling a [`BlockChunk`] from a run of in-order samples.
//!
//! A single add has one sample and no idea what follows it, so it buffers: the write waits
//! uncompressed, and once enough have gathered the whole block is rebuilt around them. That
//! is the right trade for one sample and the wrong one for a run. Filling a chunk through
//! the buffer rebuilds it once per buffer-full, each rebuild re-encoding everything the
//! chunk holds so far - quadratic in the chunk, and worst on exactly the data a block codec
//! is chosen for, since the harder a column compresses the more samples sit behind every
//! rebuild. And the buffer is the expensive place to hold a run: a pending write is charged
//! to the byte budget at its full uncompressed width, so near the budget only a few fit.
//!
//! Bulk ingest already has the run in hand (`bulk_add::fill_chunks`), so this encodes from
//! it directly. The chunk's samples are decoded once, and the run is folded in over a few
//! rounds, each sized by what the columns have cost per sample so far and each one encode
//! of the whole block. The rounds converge on the budget from below, so a chunk fills in a
//! handful of encodes however many samples it ends up holding.
//!
//! Nothing here changes what a fill means. A round is committed only when it encodes
//! within the budget; whatever the rounds do not take - a batch the buffer would have held
//! anyway, the last few samples before the chunk is full, a run that is out of order or
//! that fails to encode - goes through [`add_sample`](ChunkOps::add_sample) as before, so
//! the stopping rule and the error a caller sees are the single add's. What does differ is
//! where the chunk ends: a bulk-filled chunk seals holding less uncompressed buffer than
//! single adds leave, so it does not hold the same number of samples. Chunk layout is not
//! part of a series' identity (see `TimeSeries::debug_digest`), so that is allowed.

use super::{BlockChunk, DeltaOp, Rebuild};
use crate::common::{SAMPLE_SIZE, Sample, Timestamp};
use crate::error::TsdbError;
use crate::series::DuplicatePolicy;
use crate::series::chunks::block::types::{DoubleCodec, TimestampCodec};
use crate::series::chunks::chunk::{ChunkOps, MIN_SAMPLES_FOR_BPS_ESTIMATE};

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    /// Appends `samples` in order until the chunk is full or one fails, returning how many
    /// were stored and the error that stopped it. See [`ChunkOps::append_until_full`].
    pub(super) fn fill(&mut self, samples: &[Sample]) -> (usize, Option<TsdbError>) {
        let done = self.fill_in_rounds(samples);
        for (index, sample) in samples.iter().enumerate().skip(done) {
            if self.is_full() {
                return (index, None);
            }
            if let Err(error) = self.add_sample(sample) {
                return (index, Some(error));
            }
        }
        (samples.len(), None)
    }

    /// Folds as much of `samples` into the block as whole rounds can take, returning how
    /// many that was. Never fails: a round that cannot be committed ends the rounds, and
    /// the caller's per-sample loop finds out why.
    fn fill_in_rounds(&mut self, samples: &[Sample]) -> usize {
        let mut done = 0;
        // What the chunk holds, decoded: built on the first round and then kept in step
        // with every commit, so a fill decodes the block once however many rounds it runs.
        let mut columns: Option<Rebuild> = None;
        while let Some(take) = self.round_size(&samples[done..]) {
            let columns = match &mut columns {
                Some(columns) => columns,
                None => {
                    let Ok(decoded) =
                        self.plan_rebuild(&self.buffer, &[], DuplicatePolicy::KeepLast, &mut [])
                    else {
                        break;
                    };
                    columns.insert(decoded)
                }
            };
            match self.commit_round(columns, &samples[done..done + take]) {
                Some(taken) => done += taken,
                None => break,
            }
        }
        done
    }

    /// How many of `rest` the next round should try to fold in, or `None` when a round is
    /// not worth running.
    ///
    /// The size is what should fit in the budget that is left, going on what the columns
    /// have cost per sample so far - less a sixteenth, so that an estimate that is right
    /// lands just under the budget instead of half the time just over it. An empty chunk
    /// has nothing to go on and takes what would fit uncompressed, which cannot overshoot
    /// and gives the next round its estimate.
    ///
    /// The estimate assumes the samples ahead compress like the ones behind, and a column
    /// that has compressed to almost nothing makes it ask for almost everything. So a
    /// round takes at most [`ROUND_GROWTH`] times what the chunk already holds: the block
    /// still grows geometrically, which keeps the encodes a fill pays for a small multiple
    /// of the samples it stores, and a wrong estimate wastes one bounded encode rather than
    /// one of the whole batch.
    ///
    /// Three things end the rounds, each because a round - which is a rebuild - has
    /// stopped being the cheaper path:
    ///
    /// - The append buffer would hold the samples without a flush falling due. Single
    ///   adds rebuild nothing then, which is what keeps a `TS.MADD` carrying a few samples
    ///   per series from re-encoding the chunk on every call.
    /// - The budget left is no more than single adds would seal the chunk around anyway
    ///   ([`DoubleCodec::seal_flush_floor`]), or than the buffer absorbs without flushing.
    ///   Chasing the last bytes costs a whole encode per sixteenth recovered, and on a
    ///   column that compresses hard those encodes are the most expensive ones there are.
    /// - The next sample is not newer than the chunk's last, so it is not an append.
    fn round_size(&self, rest: &[Sample]) -> Option<usize> {
        let room = self.buffer_room();
        if rest.len() <= room {
            return None;
        }
        let remaining = self.max_size.checked_sub(self.data_size())?;
        let settled = self
            .double_codec
            .seal_flush_floor(self.max_size)
            .min(room * size_of::<(Timestamp, DeltaOp)>());
        if remaining <= settled {
            return None;
        }

        let uncompressed = remaining / SAMPLE_SIZE;
        let fit = if self.compressed_len >= MIN_SAMPLES_FOR_BPS_ESTIMATE {
            let fit =
                remaining as u128 * self.compressed_len as u128 / self.encoded_len().max(1) as u128;
            let fit = usize::try_from(fit).unwrap_or(usize::MAX);
            (fit - fit / 16).min(
                self.compressed_len
                    .saturating_mul(ROUND_GROWTH)
                    .max(uncompressed),
            )
        } else {
            uncompressed
        };
        let take = ascending_prefix(self.last_timestamp_opt(), &rest[..fit.min(rest.len())]);
        (take > room).then_some(take)
    }

    /// Pending writes single adds hold before a flush falls due: the smaller of the count
    /// threshold and the buffer's share of the byte budget.
    fn buffer_room(&self) -> usize {
        Self::initial_buffer_capacity(&self.double_codec, self.max_size)
    }

    /// Encodes `columns` with `run` appended and swaps the result in, provided it fits the
    /// budget. Returns how many of `run` were taken, leaving `columns` holding exactly what
    /// the chunk now does.
    ///
    /// Where the run compresses worse than the estimate behind it, the encode comes back
    /// over budget and nothing is committed. The run is cut to what that encode says would
    /// have fitted and tried again, until it fits or is no longer worth a round.
    fn commit_round(&mut self, columns: &mut Rebuild, run: &[Sample]) -> Option<usize> {
        let room = self.buffer_room();
        let held = columns.timestamps.len();
        let held_bytes = self.encoded_len();
        let mut take = run.len();
        while take > room {
            columns.timestamps.truncate(held);
            columns.values.truncate(held);
            columns
                .timestamps
                .extend(run[..take].iter().map(|sample| sample.timestamp));
            columns
                .values
                .extend(run[..take].iter().map(|sample| sample.value));

            let (timestamps, values) = self
                .encode_columns(&columns.timestamps, &columns.values)
                .ok()?;
            let encoded = timestamps.len() + values.len();
            if encoded <= self.max_size {
                self.commit_encoded(timestamps, values, &columns.timestamps, &columns.values);
                return Some(take);
            }

            // What the run cost against what it was allowed, with the same margin the
            // estimate carries - and never less than a halving, so a run whose cost is
            // all in its tail still converges.
            let allowed = self.max_size.saturating_sub(held_bytes) as u128;
            let cost = encoded.saturating_sub(held_bytes).max(1) as u128;
            let fitted = usize::try_from(take as u128 * allowed / cost).unwrap_or(take);
            take = (fitted - fitted / 16).min(take / 2);
        }
        None
    }
}

/// How much larger than the chunk's current contents one round may make it. See
/// [`BlockChunk::round_size`].
const ROUND_GROWTH: usize = 4;

/// How many leading samples of `run` are each newer than the one before, starting from
/// `last`. A round appends to the columns, so it can only take samples in that order;
/// anything else is a write for the append buffer to resolve.
fn ascending_prefix(last: Option<Timestamp>, run: &[Sample]) -> usize {
    let mut previous = last;
    run.iter()
        .take_while(|sample| {
            let newer = previous.is_none_or(|previous| sample.timestamp > previous);
            previous = Some(sample.timestamp);
            newer
        })
        .count()
}

#[cfg(test)]
mod tests {
    use super::super::BlockChunk;
    use crate::common::{Sample, Timestamp};
    use crate::error::TsdbError;
    use crate::series::DuplicatePolicy;
    use crate::series::chunks::block::test_codecs::{
        CountingTimestampCodec, FailingDoubleCodec, RawDoubleCodec,
    };
    use crate::series::chunks::chunk::ChunkOps;
    use crate::series::chunks::{AlpChunk, AlpCodec, PcoChunk};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const BUDGETS: [usize; 2] = [4096, 64 * 1024];

    /// A one-second cadence carrying a one-decimal reading that wanders a few units at a
    /// time: the shape the block codecs are chosen for. The harder a column compresses the more
    /// samples sit behind every rebuild, so this is also where a fill has most to lose.
    fn regular(count: usize) -> Vec<Sample> {
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut tenths = 200i64;
        (0..count as i64)
            .map(|i| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                tenths += (state >> 57) as i64 - 64;
                Sample::new(1_700_000_000_000 + i * 1000, tenths as f64 / 10.0)
            })
            .collect()
    }

    /// The same cadence carrying values no codec here finds structure in.
    fn noisy(count: usize) -> Vec<Sample> {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        (0..count as i64)
            .map(|i| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                Sample::new(1_700_000_000_000 + i * 1000, (state >> 11) as f64 / 1e3)
            })
            .collect()
    }

    /// A constant column that turns to noise a little way in. A round sized on what the
    /// constant samples cost asks for far more of the noise than the budget can hold.
    fn regime_change(count: usize) -> Vec<Sample> {
        let mut samples = noisy(count);
        for sample in &mut samples[..300] {
            sample.value = 1.0;
        }
        samples
    }

    /// Every sample `chunk` reads back, through the interface the series layer uses.
    fn read<C: ChunkOps>(chunk: &C) -> Vec<Sample> {
        ChunkOps::range_iter(chunk, 0, Timestamp::MAX).collect()
    }

    /// Fills a chunk the way single adds do, which is what a bulk fill is measured against.
    fn fill_one_at_a_time<C: ChunkOps>(chunk: &mut C, samples: &[Sample]) -> usize {
        for (index, sample) in samples.iter().enumerate() {
            if chunk.is_full() {
                return index;
            }
            chunk.add_sample(sample).unwrap();
        }
        samples.len()
    }

    /// What every bulk fill owes its caller, whatever it did inside.
    fn check_fill<C: ChunkOps>(mut chunk: C, single: Option<C>, samples: &[Sample], what: &str) {
        let (appended, error) = chunk.append_until_full(samples);

        assert!(error.is_none(), "{what}: {error:?}");
        assert!(
            appended > 0 && appended < samples.len(),
            "{what}: {appended}"
        );
        assert!(chunk.is_full(), "{what}");
        assert_eq!(chunk.len(), appended, "{what}");
        assert!(
            read(&chunk) == samples[..appended],
            "{what}: the chunk reads back something other than the prefix it reported"
        );

        // The write path keeps a chunk within a quarter over its budget (see
        // `MAX_LOADED_CHUNK_BYTES`). Single adds already use some of that - a rebuild can
        // come back larger than the buffer it folded in - and a bulk fill gets no more.
        assert!(
            chunk.size() <= chunk.max_size() + chunk.max_size() / 4,
            "{what}: {} bytes in a {}-byte budget",
            chunk.size(),
            chunk.max_size()
        );

        // Nor to stop short: it seals holding less uncompressed buffer than single adds
        // leave, so it should hold about as many samples or more.
        if let Some(mut single) = single {
            let one_at_a_time = fill_one_at_a_time(&mut single, samples);
            assert!(
                appended * 20 >= one_at_a_time * 19,
                "{what}: {appended} samples against {one_at_a_time} added singly"
            );
        }

        let (more, error) = chunk.append_until_full(&samples[appended..]);
        assert_eq!((more, error.is_none()), (0, true), "{what}");
    }

    #[test]
    fn a_bulk_fill_stores_the_prefix_it_reports_within_the_budget() {
        for max_size in BUDGETS {
            for (shape, samples) in [
                ("regular", regular(200_000)),
                ("noisy", noisy(20_000)),
                ("regime change", regime_change(40_000)),
            ] {
                // Filling a large chunk a sample at a time is the slow path this replaces,
                // so the comparison against it runs at the small budget only.
                let compare = max_size == BUDGETS[0];
                check_fill(
                    AlpChunk::with_max_size(max_size),
                    compare.then(|| AlpChunk::with_max_size(max_size)),
                    &samples,
                    &format!("alp {shape} {max_size}"),
                );
                check_fill(
                    PcoChunk::with_max_size(max_size),
                    compare.then(|| PcoChunk::with_max_size(max_size)),
                    &samples,
                    &format!("pco {shape} {max_size}"),
                );
            }
        }
    }

    // A single add buffers, and every buffer-full rebuilds the whole block: filling a chunk
    // that way decodes it once per flush, which is quadratic in what the chunk holds. A
    // bulk fill has the samples in hand and has no reason to. Decoded timestamps stand in
    // for rebuilds - each rebuild decodes the column in full.
    #[test]
    fn a_bulk_fill_does_not_rebuild_the_block_once_per_buffer_full() {
        for max_size in BUDGETS {
            let decoded = Arc::new(AtomicUsize::new(0));
            let mut chunk = BlockChunk::<AlpCodec, 512, CountingTimestampCodec>::with_codecs(
                AlpCodec,
                CountingTimestampCodec::new(Arc::clone(&decoded)),
                max_size,
            );
            let samples = regular(20_000);

            let (appended, error) = chunk.append_until_full(&samples);

            assert!(error.is_none(), "{max_size}: {error:?}");
            assert!(chunk.is_full(), "{max_size}");
            assert!(appended > 0 && appended < samples.len(), "{max_size}");
            let decoded = decoded.load(Ordering::Relaxed);
            assert!(
                decoded <= 2 * appended,
                "{max_size}: filling {appended} samples decoded {decoded} timestamps"
            );
        }
    }

    #[test]
    fn a_bulk_fill_folds_in_the_writes_already_pending() {
        let mut chunk = AlpChunk::with_max_size(4096);
        let stored = regular(600);
        for sample in &stored[..300] {
            chunk.add_sample(sample).unwrap();
        }
        // One encoded sample replaced and one deleted, both still pending.
        let replaced = Sample::new(stored[10].timestamp, 77.5);
        chunk
            .upsert_sample(replaced, DuplicatePolicy::KeepLast)
            .unwrap();
        assert_eq!(
            chunk
                .remove_range(stored[20].timestamp, stored[20].timestamp)
                .unwrap(),
            1
        );

        let (appended, error) = chunk.append_until_full(&stored[300..]);

        assert_eq!((appended, error.is_none()), (300, true));
        let mut expected = stored.clone();
        expected[10] = replaced;
        expected.remove(20);
        assert_eq!(chunk.len(), expected.len());
        assert_eq!(read(&chunk), expected);
    }

    // A handful of samples is what the append buffer is for: a `TS.MADD` carrying a few
    // per series must not pay a rebuild on every call.
    #[test]
    fn a_batch_the_buffer_can_hold_is_left_pending() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 16>::new();
        let samples = regular(8);

        let (appended, error) = chunk.append_until_full(&samples);

        assert_eq!((appended, error.is_none()), (8, true));
        assert_eq!((chunk.buffered_len(), chunk.encoded_len()), (8, 0));
    }

    // Where a run cannot be encoded as a whole, the fill has to say which sample stopped
    // it, and that is the answer single adds give.
    #[test]
    fn a_bulk_fill_that_cannot_encode_stops_where_single_adds_would() {
        let mut samples = regular(40);
        samples[25].value = -999.0;

        let mut single = BlockChunk::<FailingDoubleCodec, 4>::new();
        let mut stopped = None;
        for (index, sample) in samples.iter().enumerate() {
            if single.add_sample(sample).is_err() {
                stopped = Some(index);
                break;
            }
        }
        let stopped = stopped.expect("the unencodable value fails a flush");

        let mut chunk = BlockChunk::<FailingDoubleCodec, 4>::new();
        let (appended, error) = chunk.append_until_full(&samples);

        assert_eq!(appended, stopped);
        assert!(error.is_some());
        assert_eq!(read(&chunk), samples[..stopped]);
    }

    #[test]
    fn a_bulk_fill_stops_at_a_sample_that_is_not_newer_than_the_last() {
        let mut samples = regular(100);
        samples[60].timestamp = samples[59].timestamp;
        let mut chunk = BlockChunk::<RawDoubleCodec, 16>::new();

        let (appended, error) = chunk.append_until_full(&samples);

        assert_eq!(appended, 60);
        assert!(matches!(error, Some(TsdbError::DuplicateSample(_))));
        assert_eq!(read(&chunk), samples[..60]);
    }
}
