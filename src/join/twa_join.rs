//! `TS.JOIN ... AGGREGATION twa`: a time-weighted average over the joined rows.
//!
//! The joined rows are a derived stream, not stored samples. They are made again from the two
//! inputs for each pass, so they are never held in memory. This file resolves the query's
//! bounds on that stream, and finds a gap's neighbors with cursors that move forward only. The
//! buckets, and the window's edges they read on first use, are the shared [`TwaQueryIterator`]'s.
use crate::aggregators::{BucketAlignment, BucketInterval, TwaNeighbors};
use crate::common::{Sample, Timestamp};
use crate::iterators::{TwaQuery, TwaQueryIterator, TwaSource};
use crate::join::JoinOptions;
use crate::series::TimestampValue;
use crate::series::request_types::AggregationOptions;
use std::cell::{OnceCell, RefCell};
use std::collections::VecDeque;
use std::iter::Peekable;
use std::rc::Rc;

/// The `twa` buckets of the joined rows `make` makes, over `options`' range. Here `-` and `+`
/// are the joined rows' own first and last timestamps (0 with no rows), not each input's.
pub(super) fn twa_rows<'a>(
    make: StreamMaker<'a>,
    options: &JoinOptions,
    aggregation: &AggregationOptions,
    now: Timestamp,
) -> impl Iterator<Item = Sample> + 'a {
    // A `-` start and a `+` end are the window's own edges; either one elsewhere costs a pass.
    let (start, end) = (options.date_range.start, options.date_range.end);
    let extent = matches!(start, TimestampValue::Latest) || matches!(end, TimestampValue::Earliest);
    let extent = extent.then(|| {
        let mut rows = make();
        let first = rows.next();
        let first_at = first.map_or(0, |p| p.timestamp);
        // Only a `+` start reads the last timestamp here; an open end is resolved on open.
        let last = if matches!(start, TimestampValue::Latest) {
            rows.last().map_or(first_at, |p| p.timestamp)
        } else {
            first_at
        };
        (first, first_at, last)
    });
    let bound = |bound: TimestampValue| match (bound, extent) {
        (TimestampValue::Earliest, Some((_, first, _))) => Some(first),
        (TimestampValue::Latest, Some((_, _, last))) => Some(last),
        (TimestampValue::Earliest | TimestampValue::Latest, None) => None,
        (other, _) => Some(other.as_timestamp(Some(now))),
    };
    // A relative end counts from the resolved start: from 0 after `-` (`- +50ms` ends at
    // 50, as in TS.RANGE), from the last joined timestamp after `+`.
    let end = match end {
        TimestampValue::Relative(delta) => {
            let from = match start {
                TimestampValue::Latest => extent.map_or(0, |(_, _, last)| last),
                other => other.as_timestamp(Some(now)),
            };
            Some(from.saturating_add(delta))
        }
        other => bound(other),
    };
    // A `+` end is the last row's timestamp only where it decides the buckets: EMPTY's last
    // bucket, and `ALIGN end`. Elsewhere the reader ends the buckets, so COUNT bounds the work.
    let tail = end.is_none()
        && (aggregation.report_empty || matches!(aggregation.alignment, BucketAlignment::End));
    // A `-` start is the first row, which a `-` end has read already.
    let start = match start {
        TimestampValue::Earliest => Start::First(extent.map(|(first, _, _)| first)),
        other => Start::At(bound(other).unwrap_or_default()),
    };
    let (source, window) = TwaStream::open(make, start, end, tail);
    TwaQueryIterator::new(source, TwaQuery::new(aggregation, window, false))
        .map(|row| Sample::new(row.timestamp, row.values[0]))
}

/// The window's start: a timestamp, or `-`, the stream's first row, with that row when a pass
/// has read it already.
enum Start {
    At(Timestamp),
    First(Option<Option<Sample>>),
}

/// Makes the derived stream again, from its start, for each pass.
pub(crate) type StreamMaker<'a> = Box<dyn Fn() -> Box<dyn Iterator<Item = Sample> + 'a> + 'a>;

/// A derived stream over the query window: the window's edges are read from it on first use.
pub(crate) struct TwaStream<'a> {
    make: StreamMaker<'a>,
    window: BucketInterval,
    /// The stream's last row, when resolving an open end read it.
    last: Option<Option<Sample>>,
    /// The nearest real row before the window, and the window's first row.
    head: OnceCell<(Option<Sample>, Option<Sample>)>,
    /// The rows after the end of the last pass that read to its end, for [`Self::after`].
    rest: Rc<RefCell<Option<Rest<'a>>>>,
    /// The nearest real row after the window.
    after: OnceCell<Option<Sample>>,
    /// Gap neighbors, found by cursors that move forward only.
    cursor: RefCell<Option<NeighborCursor<'a>>>,
}

/// The rows after `end`, oldest first.
struct Rest<'a> {
    end: Timestamp,
    rows: Box<dyn Iterator<Item = Sample> + 'a>,
}

/// The rows up to `end` of a pass. At its end it leaves the pass's other rows in `rest`, so
/// the closing sample is read on from there, not by a pass from the stream's start.
struct Pass<'a> {
    rows: Option<Box<dyn Iterator<Item = Sample> + 'a>>,
    end: Timestamp,
    rest: Rc<RefCell<Option<Rest<'a>>>>,
}

impl Iterator for Pass<'_> {
    type Item = Sample;

    fn next(&mut self) -> Option<Sample> {
        let next = self.rows.as_mut()?.next();
        if let Some(sample) = next.filter(|p| p.timestamp <= self.end) {
            return Some(sample);
        }
        let rows = self.rows.take()?;
        let rows: Box<dyn Iterator<Item = Sample>> = match next {
            Some(past) => Box::new(std::iter::once(past).chain(rows)),
            None => Box::new(std::iter::empty()),
        };
        *self.rest.borrow_mut() = Some(Rest {
            end: self.end,
            rows,
        });
        None
    }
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
    /// The source for `make`'s stream over `[start, end]`, and its window. `None` is the
    /// stream's own first or last timestamp (0 for an empty stream).
    ///
    /// Without `tail`, an open end is `Timestamp::MAX`, and the reader ends the buckets: no
    /// sample is past it, so the last bucket has no closing sample, and its lines end at its last
    /// real sample with either window end. EMPTY, and `ALIGN end`, need `tail` for an open end.
    fn open(
        make: StreamMaker<'a>,
        start: Start,
        end: Option<Timestamp>,
        tail: bool,
    ) -> (TwaSource<'a>, BucketInterval) {
        // A `-` start is the first row: nothing is before it, and it is the window's first row.
        let (start, first) = match start {
            Start::At(start) => (start, None),
            Start::First(first) => {
                let first = first.unwrap_or_else(|| make().next());
                (first.map_or(0, |p| p.timestamp), Some(first))
            }
        };
        let last = (end.is_none() && tail).then(|| make().last());
        let end = end.unwrap_or_else(|| match last {
            Some(last) => last.map_or(0, |p| p.timestamp),
            None => Timestamp::MAX,
        });
        let window = BucketInterval { start, end };
        let head = OnceCell::new();
        if let Some(first) = first {
            let _ = head.set((None, first.filter(|p| p.timestamp <= end)));
        }
        let source = TwaSource::Stream(Box::new(Self {
            make,
            window,
            last,
            head,
            rest: Rc::default(),
            after: OnceCell::new(),
            cursor: RefCell::new(None),
        }));
        (source, window)
    }

    /// The query window, which [`Self::open`] resolved.
    pub(crate) fn window(&self) -> BucketInterval {
        self.window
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
        let forward = Pass {
            rows: Some(Box::new(
                (self.make)().skip_while(move |p| p.timestamp < start),
            )),
            end,
            rest: self.rest.clone(),
        };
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

    /// The nearest real row before the window, and the window's first row, from one pass.
    pub(crate) fn head(&self) -> (Option<Sample>, Option<Sample>) {
        let window = self.window;
        *self.head.get_or_init(|| {
            let mut before = None;
            for p in (self.make)() {
                if p.timestamp >= window.start {
                    return (before, (p.timestamp <= window.end).then_some(p));
                }
                if !p.value.is_nan() {
                    before = Some(p);
                }
            }
            (before, None)
        })
    }

    /// The window's newest row: the stream's last row when that ends the window, else a pass.
    pub(crate) fn newest(&self) -> Option<Sample> {
        let window = self.window;
        match self.last {
            Some(last) => last.filter(|p| p.timestamp >= window.start),
            None => self.read(window, false).last(),
        }
    }

    /// The nearest real row after the window: the last bucket's closing sample, and EMPTY's
    /// bound. A stream has no open bucket. It is read on from the end of a pass that read to the
    /// window's end, when one did.
    pub(crate) fn after(&self) -> Option<Sample> {
        let end = self.window.end;
        *self.after.get_or_init(|| {
            let rest = self.rest.take().filter(|rest| rest.end == end);
            let mut rows = match rest {
                Some(rest) => rest.rows,
                None => Box::new((self.make)().skip_while(move |p| p.timestamp <= end)),
            };
            rows.find(|p| !p.value.is_nan())
        })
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
    use crate::series::TimestampRange;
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

        /// A stream of `samples` that counts in `reads` each row it makes.
        fn counted<'s>(
            samples: &'s [Sample],
            reads: &Rc<std::cell::Cell<usize>>,
        ) -> StreamMaker<'s> {
            let reads = reads.clone();
            Box::new(move || {
                let reads = reads.clone();
                Box::new(
                    samples
                        .iter()
                        .copied()
                        .inspect(move |_| reads.set(reads.get() + 1)),
                )
            })
        }

        fn twa(width: u64, empty: bool) -> AggregationOptions {
            AggregationOptions {
                aggregations: smallvec![AggregationType::Twa.into()],
                bucket_duration: width,
                report_empty: empty,
                ..Default::default()
            }
        }

        /// Without EMPTY, COUNT ends the read: no pass reads past the rows it returns.
        #[test]
        fn count_stops_reading_a_stream() {
            let samples: Vec<_> = (0..100_000).map(|t| Sample::new(t, t as f64)).collect();
            let reads = Rc::new(std::cell::Cell::new(0));
            let aggregation = twa(10, false);
            // An open end, and a closed one near the stream's end.
            for end in [None, Some(99_990)] {
                reads.set(0);
                let (source, window) =
                    TwaStream::open(counted(&samples, &reads), Start::First(None), end, false);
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

        /// EMPTY's first row reads only the rows it needs, and the closing sample past a closed
        /// end is read on from the reader's pass, not by a pass from the stream's start.
        #[test]
        fn a_closed_window_reads_its_edges_once() {
            let samples: Vec<_> = (0..100_000).map(|t| Sample::new(t, 1.0)).collect();
            let reads = Rc::new(std::cell::Cell::new(0));
            let (source, window) =
                TwaStream::open(counted(&samples, &reads), Start::At(0), Some(99_999), false);
            let aggregation = twa(1, true);
            let got: Vec<_> =
                TwaQueryIterator::new(source, TwaQuery::new(&aggregation, window, false))
                    .take(1)
                    .map(|row| (row.timestamp, row.values[0]))
                    .collect();
            assert_eq!(got, [(0, 1.0)]);
            assert!(
                reads.get() < 10,
                "EMPTY's first row read {} samples",
                reads.get()
            );

            reads.set(0);
            let (source, window) =
                TwaStream::open(counted(&samples, &reads), Start::At(0), Some(99_998), false);
            let aggregation = twa(100_000, false);
            let got: Vec<_> =
                TwaQueryIterator::new(source, TwaQuery::new(&aggregation, window, false))
                    .map(|row| (row.timestamp, row.values[0]))
                    .collect();
            assert_eq!(got, [(0, 1.0)]);
            assert!(
                reads.get() <= 100_000 + 10,
                "one bucket read {} samples",
                reads.get()
            );
        }

        /// A late start reads the stream's prefix twice: once for the row before the window
        /// and its first row, once for the reader. EMPTY with an open end reads the stream
        /// twice too: once to find the end, once for the rows.
        #[test]
        fn a_late_start_and_an_open_end_read_the_stream_twice() {
            let samples: Vec<_> = (0..40_000).map(|t| Sample::new(t, 1.0)).collect();
            let reads = Rc::new(std::cell::Cell::new(0));
            let (source, window) =
                TwaStream::open(counted(&samples, &reads), Start::At(12_000), None, false);
            let aggregation = twa(1, false);
            let got: Vec<_> =
                TwaQueryIterator::new(source, TwaQuery::new(&aggregation, window, false))
                    .take(1)
                    .map(|row| (row.timestamp, row.values[0]))
                    .collect();
            assert_eq!(got, [(12_000, 1.0)]);
            assert!(
                reads.get() <= 2 * 12_001 + 10,
                "late start read {}",
                reads.get()
            );

            reads.set(0);
            let (source, window) =
                TwaStream::open(counted(&samples, &reads), Start::First(None), None, true);
            let aggregation = twa(1, true);
            let rows =
                TwaQueryIterator::new(source, TwaQuery::new(&aggregation, window, false)).count();
            assert_eq!(rows, 40_000);
            assert!(
                reads.get() <= 2 * 40_000 + 10,
                "open end read {}",
                reads.get()
            );
        }

        /// A `-` start over rows a filter rejects reads that prefix twice: once to resolve `-`,
        /// which also finds the window's first row, once for the reader. A `-` end reuses the
        /// same pass.
        #[test]
        fn an_open_start_reads_a_rejected_prefix_twice() {
            let samples: Vec<_> = (0..40_000)
                .map(|t| Sample::new(t, if t < 12_000 { 1_000.0 } else { 1.0 }))
                .collect();
            let reads = Rc::new(std::cell::Cell::new(0));
            let aggregation = twa(10, false);
            for end in [TimestampValue::Latest, TimestampValue::Earliest] {
                reads.set(0);
                let make: StreamMaker<'_> = {
                    let (samples, reads) = (&samples, reads.clone());
                    Box::new(move || {
                        let reads = reads.clone();
                        Box::new(
                            samples
                                .iter()
                                .copied()
                                .inspect(move |_| reads.set(reads.get() + 1))
                                .filter(|p| p.value <= 100.0),
                        )
                    })
                };
                let options = JoinOptions {
                    date_range: TimestampRange {
                        start: TimestampValue::Earliest,
                        end,
                    },
                    ..Default::default()
                };
                let got: Vec<_> = twa_rows(make, &options, &aggregation, 0)
                    .take(1)
                    .map(|row| (row.timestamp, row.value))
                    .collect();
                assert_eq!(got, [(12_000, 1.0)], "end {end:?}");
                assert!(
                    reads.get() <= 2 * 12_011 + 10,
                    "end {end:?}: read {}",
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
                tail in any::<bool>(),
            ) {
                let window = BucketInterval { start, end: start + len };
                let query = |aggregation: &AggregationOptions| TwaQuery::new(aggregation, window, false);
                let expected = rows(TwaQueryIterator::new(TwaSource::Samples(&samples), query(&aggregation)));
                // `tail` matters only for an open end.
                let (source, got_window) = TwaStream::open(stream(&samples), Start::At(start), Some(start + len), tail);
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
                    || aggregation.report_empty
                    || aggregation.alignment == BucketAlignment::End;
                let start_at = start.map_or(Start::First(None), Start::At);
                let (source, got_window) = TwaStream::open(stream(&samples), start_at, end, tail);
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
