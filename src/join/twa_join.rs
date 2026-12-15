//! `TS.JOIN ... AGGREGATION twa`: a time-weighted average over the joined rows.
//!
//! The joined rows are a derived stream, not stored samples. They are made again from the two
//! inputs for each pass, so they are never held in memory. This file resolves the query's
//! bounds on that stream, surveys it once for the window's facts, and finds a gap's neighbors
//! with cursors that move forward only. The buckets are the shared [`TwaQueryIterator`]'s.
use crate::aggregators::{BucketAlignment, BucketInterval, TwaNeighbors};
use crate::common::{Sample, Timestamp};
use crate::iterators::{TwaQuery, TwaQueryIterator, TwaSource, WindowFacts};
use crate::join::JoinOptions;
use crate::series::TimestampValue;
use crate::series::request_types::AggregationOptions;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::iter::Peekable;

/// The `twa` buckets of the joined rows `make` makes, over `options`' range. Here `-` and `+`
/// are the joined rows' own first and last timestamps (0 with no rows), not each input's.
pub(super) fn twa_rows<'a>(
    make: StreamMaker<'a>,
    options: &JoinOptions,
    aggregation: &AggregationOptions,
    now: Timestamp,
) -> impl Iterator<Item = Sample> + 'a {
    // The survey finds them for a `-` start and a `+` end; either one elsewhere costs a pass.
    let (start, end) = (options.date_range.start, options.date_range.end);
    let extent = matches!(start, TimestampValue::Latest) || matches!(end, TimestampValue::Earliest);
    let extent = extent.then(|| {
        let mut rows = make();
        let first = rows.next().map_or(0, |p| p.timestamp);
        // Only a `+` start reads the last timestamp here; an open end is the survey's.
        let last = if matches!(start, TimestampValue::Latest) {
            rows.last().map_or(first, |p| p.timestamp)
        } else {
            first
        };
        (first, last)
    });
    let bound = |bound: TimestampValue| match (bound, extent) {
        (TimestampValue::Earliest, Some((first, _))) => Some(first),
        (TimestampValue::Latest, Some((_, last))) => Some(last),
        (TimestampValue::Earliest | TimestampValue::Latest, None) => None,
        (other, _) => Some(other.as_timestamp(Some(now))),
    };
    // A relative end counts from the resolved start: from 0 after `-` (`- +50ms` ends at
    // 50, as in TS.RANGE), from the last joined timestamp after `+`.
    let end = match end {
        TimestampValue::Relative(delta) => {
            let from = match start {
                TimestampValue::Latest => extent.map_or(0, |(_, last)| last),
                other => other.as_timestamp(Some(now)),
            };
            Some(from.saturating_add(delta))
        }
        other => bound(other),
    };
    // Without EMPTY, the survey stops at the window's first row, so COUNT bounds the work.
    // Only `ALIGN end` with a `+` end needs the last row first.
    let tail = aggregation.report_empty
        || end.is_none() && matches!(aggregation.alignment, BucketAlignment::End);
    let (source, window) = TwaStream::survey(make, bound(start), end, tail);
    TwaQueryIterator::new(source, TwaQuery::new(aggregation, window, false))
        .map(|row| Sample::new(row.timestamp, row.values[0]))
}

/// Makes the derived stream again, from its start, for each pass.
pub(crate) type StreamMaker<'a> = Box<dyn Fn() -> Box<dyn Iterator<Item = Sample> + 'a> + 'a>;

/// A derived stream, with the facts about its window that one survey pass found.
pub(crate) struct TwaStream<'a> {
    make: StreamMaker<'a>,
    facts: WindowFacts,
    /// Whether the survey read the whole window, and so found `facts.after` and `has_real`.
    surveyed_tail: bool,
    /// Whether the window holds a real sample; known only after a whole survey (EMPTY).
    has_real: bool,
    /// Gap neighbors, found by cursors that move forward only.
    cursor: RefCell<Option<NeighborCursor<'a>>>,
}

/// The nearest real samples around a gap interval, for intervals that only move forward.
struct NeighborCursor<'a> {
    behind: Peekable<Box<dyn Iterator<Item = Sample> + 'a>>,
    /// The two newest real samples at or before the last interval's start, oldest first.
    left: [Option<Sample>; 2],
    ahead: Box<dyn Iterator<Item = Sample> + 'a>,
    /// Real samples read ahead, at or after the last interval's end, oldest first.
    right: VecDeque<Sample>,
    at: BucketInterval,
}

impl<'a> NeighborCursor<'a> {
    /// Cursors at the start of the stream.
    fn new(make: &StreamMaker<'a>) -> Self {
        Self {
            behind: make().peekable(),
            left: [None; 2],
            ahead: make(),
            right: VecDeque::new(),
            at: BucketInterval {
                start: Timestamp::MIN,
                end: Timestamp::MIN,
            },
        }
    }

    /// The two real samples on each side of `interval`. `interval` must not move back.
    fn neighbors(&mut self, interval: BucketInterval) -> TwaNeighbors {
        while let Some(sample) = self.behind.next_if(|p| p.timestamp <= interval.start) {
            if !sample.value.is_nan() {
                self.left = [self.left[1], Some(sample)];
            }
        }
        while self
            .right
            .front()
            .is_some_and(|p| p.timestamp < interval.end)
        {
            self.right.pop_front();
        }
        while self.right.len() < 2 {
            let Some(sample) = self.ahead.next() else {
                break;
            };
            if sample.timestamp >= interval.end && !sample.value.is_nan() {
                self.right.push_back(sample);
            }
        }
        self.at = interval;
        TwaNeighbors {
            left: self.left.iter().flatten().copied().collect(),
            right: self.right.iter().take(2).copied().collect(),
        }
    }
}

impl<'a> TwaStream<'a> {
    /// Surveys `make`'s stream over `[start, end]`, where `None` is the stream's own first or
    /// last timestamp (0 for an empty stream), and returns the source and its window.
    ///
    /// Without `tail`, the survey stops at the window's first sample, and the reader ends the
    /// buckets. An open end is then `Timestamp::MAX`: no sample is past it, so the last bucket
    /// has no closing sample, and its lines end at its last real sample with either window end.
    /// A closed end's closing sample is read only when the last bucket needs it. EMPTY, and
    /// `ALIGN end` with an open end, need `tail`.
    fn survey(
        make: StreamMaker<'a>,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        tail: bool,
    ) -> (TwaSource<'a>, BucketInterval) {
        let (low, high) = (
            start.unwrap_or(Timestamp::MIN),
            end.unwrap_or(Timestamp::MAX),
        );
        let mut facts = WindowFacts::default();
        let mut has_real = false;
        let (mut stream_first, mut stream_last) = (None, None);
        for sample in make() {
            stream_first = stream_first.or(Some(sample));
            stream_last = Some(sample);
            let real = !sample.value.is_nan();
            if sample.timestamp < low {
                if real {
                    facts.before = Some(sample);
                }
            } else if !tail {
                facts.first = (sample.timestamp <= high).then_some(sample);
                break;
            } else if sample.timestamp <= high {
                facts.first = facts.first.or(Some(sample));
                facts.last = Some(sample);
                has_real |= real;
            } else if real {
                facts.after = Some(sample);
                break;
            }
        }
        let open_end = if tail {
            stream_last.map_or(0, |p| p.timestamp)
        } else {
            Timestamp::MAX
        };
        let window = BucketInterval {
            start: start.unwrap_or(stream_first.map_or(0, |p| p.timestamp)),
            end: end.unwrap_or(open_end),
        };
        let source = TwaSource::Stream(Box::new(Self {
            make,
            facts,
            surveyed_tail: tail,
            has_real,
            cursor: RefCell::new(None),
        }));
        (source, window)
    }

    /// The samples in `interval`, oldest first: a stream is read forward only.
    pub(crate) fn read(
        &self,
        interval: BucketInterval,
        reverse: bool,
    ) -> Box<dyn Iterator<Item = Sample> + 'a> {
        let (start, end) = (interval.start, interval.end);
        if start > end {
            return Box::new(std::iter::empty());
        }
        let forward = (self.make)()
            .skip_while(move |p| p.timestamp < start)
            .take_while(move |p| p.timestamp <= end);
        if reverse {
            debug_assert!(false, "a stream is read forward only");
            let mut samples: Vec<_> = forward.collect();
            samples.reverse();
            Box::new(samples.into_iter())
        } else {
            Box::new(forward)
        }
    }

    /// The newest real sample in `interval`, read forward.
    pub(crate) fn newest_real(&self, interval: BucketInterval) -> Option<Sample> {
        self.read(interval, false)
            .filter(|p| !p.value.is_nan())
            .last()
    }

    /// The window's facts, which the survey found.
    pub(crate) fn facts(&self) -> WindowFacts {
        self.facts
    }

    /// Whether the window holds a real sample. Only EMPTY asks, and EMPTY surveys the whole
    /// window.
    pub(crate) fn has_real(&self) -> bool {
        debug_assert!(self.surveyed_tail, "only a whole survey finds has_real");
        self.has_real
    }

    /// The nearest real sample after `window`, which closes the last bucket. A stream has no
    /// open bucket, so this is also EMPTY's bound. A survey that stopped at the window's first
    /// sample did not read it, so it is read here, once the last bucket needs it.
    pub(crate) fn after(&self, window: BucketInterval) -> Option<Sample> {
        if self.surveyed_tail {
            return self.facts.after;
        }
        (self.make)()
            .skip_while(|p| p.timestamp <= window.end)
            .find(|p| !p.value.is_nan())
    }

    /// The two nearest real samples at or before `interval`'s start, and at or after its end.
    /// The cursors start again only when `interval` moves back.
    pub(crate) fn neighbors(&self, interval: BucketInterval) -> TwaNeighbors {
        let mut cursor = self.cursor.borrow_mut();
        let moved_back = cursor
            .as_ref()
            .is_some_and(|c| interval.start < c.at.start || interval.end < c.at.end);
        if cursor.is_none() || moved_back {
            *cursor = Some(NeighborCursor::new(&self.make));
        }
        cursor.as_mut().unwrap().neighbors(interval)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::{AggregationType, BucketTimestamp};
    use smallvec::smallvec;

    mod stream_properties {
        use super::*;
        use proptest::prelude::*;
        use smallvec::SmallVec;

        const OTHERS: [AggregationType; 8] = [
            AggregationType::Last,
            AggregationType::First,
            AggregationType::Avg,
            AggregationType::Count,
            AggregationType::Max,
            AggregationType::Increase,
            AggregationType::Rate,
            AggregationType::StdS,
        ];

        fn samples() -> impl Strategy<Value = Vec<Sample>> {
            prop::collection::btree_map(
                0i64..300,
                prop_oneof![1 => Just(f64::NAN), 2 => (-50i32..50).prop_map(f64::from)],
                0..40,
            )
            .prop_map(|m| m.into_iter().map(|(t, v)| Sample::new(t, v)).collect())
        }

        fn aggregation() -> impl Strategy<Value = AggregationOptions> {
            (
                prop::sample::subsequence(OTHERS.to_vec(), 0..3),
                any::<bool>(),
                1u64..60,
                prop_oneof![
                    Just(BucketAlignment::Default),
                    Just(BucketAlignment::Start),
                    Just(BucketAlignment::End),
                    (0i64..20).prop_map(BucketAlignment::Timestamp),
                ],
                any::<bool>(),
            )
                .prop_map(|(others, twa_last, width, alignment, empty)| {
                    let mut aggregations: SmallVec<[_; 6]> = smallvec![AggregationType::Twa.into()];
                    for other in others {
                        aggregations.push(other.into());
                    }
                    if twa_last {
                        aggregations.rotate_left(1);
                    }
                    AggregationOptions {
                        aggregations: aggregations.into_iter().collect(),
                        bucket_duration: width,
                        alignment,
                        timestamp_output: BucketTimestamp::Start,
                        report_empty: empty,
                    }
                })
        }

        fn rows(iter: TwaQueryIterator<'_>) -> Vec<(i64, Vec<u64>)> {
            iter.take(400)
                .map(|row| {
                    let bits = row
                        .values
                        .iter()
                        .map(|v| {
                            if v.is_nan() {
                                f64::NAN.to_bits()
                            } else {
                                v.to_bits()
                            }
                        })
                        .collect();
                    (row.timestamp, bits)
                })
                .collect()
        }

        fn stream(samples: &[Sample]) -> StreamMaker<'_> {
            Box::new(move || Box::new(samples.iter().copied()))
        }

        /// Without EMPTY, COUNT ends the read: the survey stops at the window's first sample.
        #[test]
        fn count_stops_reading_a_stream() {
            let samples: Vec<_> = (0..100_000).map(|t| Sample::new(t, t as f64)).collect();
            let samples = &samples;
            let reads = std::rc::Rc::new(std::cell::Cell::new(0usize));
            let counted = || -> StreamMaker<'_> {
                let counter = reads.clone();
                Box::new(move || {
                    let counter = counter.clone();
                    Box::new(
                        samples
                            .iter()
                            .copied()
                            .inspect(move |_| counter.set(counter.get() + 1)),
                    )
                })
            };
            let aggregation = AggregationOptions {
                aggregations: smallvec![AggregationType::Twa.into()],
                bucket_duration: 10,
                ..Default::default()
            };
            // An open end, and a closed one near the stream's end.
            for end in [None, Some(99_990)] {
                reads.set(0);
                let (source, window) = TwaStream::survey(counted(), None, end, false);
                let got: Vec<_> =
                    TwaQueryIterator::new(source, TwaQuery::new(&aggregation, window, false))
                        .take(5)
                        .map(|row| (row.timestamp, row.values[0]))
                        .collect();
                let want: Vec<_> = (0..5).map(|k| (k * 10, k as f64 * 10.0 + 5.0)).collect();
                assert_eq!(got, want, "end {end:?}");
                assert!(
                    reads.get() < 100,
                    "end {end:?}: read {} samples",
                    reads.get()
                );
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(5_000))]

            /// A stream read forward only, in passes, gives the rows a slice of the same
            /// samples gives.
            #[test]
            fn a_stream_gives_the_rows_of_a_slice(
                samples in samples(),
                start in 0i64..320,
                len in 0i64..320,
                aggregation in aggregation(),
                lazy in any::<bool>(),
            ) {
                let window = BucketInterval { start, end: start + len };
                let query = |aggregation: &AggregationOptions| TwaQuery::new(aggregation, window, false);
                let expected = rows(TwaQueryIterator::new(TwaSource::Samples(&samples), query(&aggregation)));
                // A closed end needs the whole survey only for EMPTY.
                let tail = !lazy || aggregation.report_empty;
                let (source, got_window) = TwaStream::survey(stream(&samples), Some(start), Some(start + len), tail);
                prop_assert_eq!(got_window, window);
                prop_assert_eq!(rows(TwaQueryIterator::new(source, query(&aggregation))), expected);
            }

            /// `-` and `+` are the stream's own first and last timestamps.
            #[test]
            fn an_open_bound_is_the_streams_own_edge(
                samples in samples(),
                start in prop::option::of(0i64..320),
                end in prop::option::of(0i64..320),
                aggregation in aggregation(),
                lazy in any::<bool>(),
            ) {
                let window = BucketInterval {
                    start: start.unwrap_or(samples.first().map_or(0, |p| p.timestamp)),
                    end: end.unwrap_or(samples.last().map_or(0, |p| p.timestamp)),
                };
                let query = TwaQuery::new(&aggregation, window, false);
                let expected = rows(TwaQueryIterator::new(TwaSource::Samples(&samples), query));
                let tail = !lazy
                    || end.is_some()
                    || aggregation.report_empty
                    || end.is_none() && aggregation.alignment == BucketAlignment::End;
                let (source, got_window) = TwaStream::survey(stream(&samples), start, end, tail);
                if tail || end.is_some() {
                    prop_assert_eq!(got_window, window);
                } else {
                    prop_assert_eq!(got_window, BucketInterval { end: Timestamp::MAX, ..window });
                }
                let query = TwaQuery::new(&aggregation, got_window, false);
                prop_assert_eq!(rows(TwaQueryIterator::new(source, query)), expected);
            }
        }
    }
}
