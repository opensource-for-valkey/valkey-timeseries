#[cfg(test)]
mod tests {
    use crate::common::rounding::RoundingStrategy;
    use crate::common::time::current_time_millis;
    use crate::common::{Sample, Timestamp};
    use crate::iterators::create_range_iterator;
    use crate::series::TimestampRange;
    use crate::series::chunks::{
        Chunk, ChunkEncoding, ChunkOps, GorillaChunk, TimeSeriesChunk, UncompressedChunk,
    };
    use crate::series::request_types::RangeOptions;
    use crate::series::{DuplicatePolicy, SampleAddResult, TimeSeries, TimeSeriesOptions};
    use crate::tests::generators::{DataGenerator, ValueWorkload};
    use std::time::Duration;

    /// A series ingesting through every encoding the module can be configured with.
    ///
    /// The block encodings reach the series layer through a different shape than the XOR
    /// ones - two compressed columns behind an append buffer, whose reads are fallible and
    /// whose writes may defer - so the properties the layer above depends on are worth
    /// pinning for all of them together: samples land, ranges read back, boundaries track
    /// what was written, and the whole thing survives being written out and read in.
    #[test]
    fn every_encoding_ingests_queries_and_round_trips() {
        const ENCODINGS: [ChunkEncoding; 5] = [
            ChunkEncoding::Uncompressed,
            ChunkEncoding::Gorilla,
            ChunkEncoding::Chimp,
            ChunkEncoding::Pco,
            ChunkEncoding::Alp,
        ];

        // Enough samples, at a small enough chunk size, to spill past one chunk.
        let samples = DataGenerator::builder()
            .start(1000)
            .interval(Duration::from_millis(1000))
            .decimal_digits(3)
            .samples(4000)
            .seed(0x0a1b_2c3d)
            .build()
            .generate();

        for encoding in ENCODINGS {
            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_encoding: encoding,
                chunk_size: Some(4096),
                ..Default::default()
            })
            .unwrap();

            let results = series.merge_samples(&samples, None).unwrap();
            assert_eq!(results.len(), samples.len(), "{encoding}");
            assert!(results.iter().all(SampleAddResult::is_ok), "{encoding}");

            assert_eq!(series.total_samples, samples.len(), "{encoding}");
            assert!(
                series.chunks.len() > 1,
                "{encoding}: expected more than one chunk"
            );
            assert_eq!(series.first_timestamp, samples[0].timestamp, "{encoding}");
            assert_eq!(
                series.last_sample.map(|sample| sample.timestamp),
                Some(samples[samples.len() - 1].timestamp),
                "{encoding}"
            );

            assert_eq!(
                series.get_range(0, i64::MAX).unwrap(),
                samples,
                "{encoding}"
            );
            let window = &samples[1500..=2500];
            assert_eq!(
                series
                    .get_range(window[0].timestamp, window[window.len() - 1].timestamp)
                    .unwrap(),
                window,
                "{encoding}"
            );

            // Every chunk the series built reports the encoding it was asked for, and
            // survives the wire format that carries it between nodes.
            for chunk in &series.chunks {
                assert_eq!(chunk.get_encoding(), encoding, "{encoding}");
                let mut encoded = Vec::new();
                Chunk::serialize(chunk, &mut encoded);
                let decoded = TimeSeriesChunk::deserialize(&encoded).unwrap();
                assert_eq!(decoded.get_encoding(), encoding, "{encoding}");
                assert_eq!(
                    decoded.iter().collect::<Vec<_>>(),
                    chunk.iter().collect::<Vec<_>>(),
                    "{encoding}"
                );
            }

            // An out-of-order write landing inside an already-encoded region.
            let target = samples[100];
            assert!(
                series
                    .add(target.timestamp, 42.5, Some(DuplicatePolicy::KeepLast))
                    .is_ok(),
                "{encoding}"
            );
            assert_eq!(
                series
                    .get_range(target.timestamp, target.timestamp)
                    .unwrap(),
                [Sample::new(target.timestamp, 42.5)],
                "{encoding}"
            );
            assert_eq!(series.total_samples, samples.len(), "{encoding}");
        }
    }

    /// `TS.RANGE key - +` over a series with enough chunks to leave the linear scan.
    ///
    /// Past [`LINEAR_SCAN_MAX`] chunks the bound search binary-searches, and a search for a
    /// timestamp beyond the last chunk returns the insertion point - one past the end -
    /// where the linear scan it replaces returns the last chunk. Every caller then slices
    /// `chunks[start..=end]` with it, so the query used to panic, which in a module unwinds
    /// into `extern "C"` and takes the server with it.
    #[test]
    fn an_open_ended_range_reads_a_series_of_many_chunks() {
        let samples = (1..=4000)
            .map(|index| Sample::new(index * 1000, index as f64))
            .collect::<Vec<_>>();

        // Uncompressed at the smallest legal budget: 6 samples a chunk, so the series holds
        // far more than the 16 the linear scan covers.
        let mut series = TimeSeries::with_options(TimeSeriesOptions {
            chunk_encoding: ChunkEncoding::Uncompressed,
            chunk_size: Some(96),
            ..Default::default()
        })
        .unwrap();
        series.merge_samples(&samples, None).unwrap();
        assert!(
            series.chunks.len() > 16,
            "expected past the linear scan, got {} chunks",
            series.chunks.len()
        );

        assert_eq!(series.get_range(0, i64::MAX).unwrap(), samples);
        assert_eq!(series.get_range(i64::MIN, i64::MAX).unwrap(), samples);
        // The same bound feeds deletion, which slices the chunk list the same way.
        assert_eq!(series.remove_range(0, i64::MAX).unwrap(), samples.len());
        assert!(series.is_empty());
    }

    fn create_test_series() -> TimeSeries {
        let options = TimeSeriesOptions {
            chunk_size: Some(1024),
            ..Default::default()
        };
        TimeSeries::with_options(options).unwrap()
    }

    fn create_chunk(size: Option<usize>) -> TimeSeriesChunk {
        TimeSeriesChunk::Gorilla(GorillaChunk::with_max_size(size.unwrap_or(1024)))
    }

    fn create_chunk_with_samples(samples: Vec<Sample>) -> TimeSeriesChunk {
        let mut chunk = create_chunk(None);
        for sample in samples {
            chunk.add_sample(&sample).unwrap();
        }
        chunk
    }

    fn create_chunk_with_timestamps(start: Timestamp, end: Timestamp) -> TimeSeriesChunk {
        let mut chunk = create_chunk(None);
        for ts in start..=end {
            chunk
                .add_sample(&Sample {
                    timestamp: ts,
                    value: 1.0 + ts as f64,
                })
                .unwrap();
        }
        chunk
    }

    fn assert_sample_added(result: SampleAddResult, expected_sample: Sample) {
        match result {
            SampleAddResult::Ok(sample) => assert_eq!(sample, expected_sample),
            _ => panic!("Expected SampleAddResult::Ok, got {result:?}"),
        }
    }

    fn assert_duplicate(result: SampleAddResult) {
        match result {
            SampleAddResult::Duplicate => {}
            _ => panic!("Expected SampleAddResult::Duplicate, got {result:?}"),
        }
    }

    #[test]
    fn test_add_first_sample() {
        let mut ts = TimeSeries::new();
        // Add first sample
        let result = ts.add(100, 200.0, None);

        assert!(result.is_ok());
        assert_eq!(ts.total_samples, 1);
        assert_eq!(ts.first_timestamp, 100);
        assert_eq!(ts.last_timestamp(), 100);
        assert_eq!(
            ts.last_sample,
            Some(Sample {
                timestamp: 100,
                value: 200.0
            })
        );
    }

    #[test]
    fn test_add_multiple_samples_in_order() {
        let mut ts = TimeSeries::new();

        // Add samples in chronological order
        assert!(ts.add(100, 200.0, None).is_ok());
        assert!(ts.add(200, 300.0, None).is_ok());
        assert!(ts.add(300, 400.0, None).is_ok());

        assert_eq!(ts.total_samples, 3);
        assert_eq!(ts.first_timestamp, 100);
        assert_eq!(ts.last_timestamp(), 300);
        assert_eq!(
            ts.last_sample,
            Some(Sample {
                timestamp: 300,
                value: 400.0
            })
        );
    }

    #[test]
    fn test_add_with_rounding() {
        let mut ts = TimeSeries::new();
        ts.rounding = Some(RoundingStrategy::DecimalDigits(1));

        // Value should be rounded to 1 decimal place
        let result = ts.add(100, 200.123, None);

        assert!(result.is_ok());
        assert_eq!(
            ts.last_sample,
            Some(Sample {
                timestamp: 100,
                value: 200.1
            })
        );
    }

    #[test]
    fn test_add_duplicate_timestamp() {
        let mut ts = TimeSeries::new();
        ts.sample_duplicates.policy = Some(DuplicatePolicy::KeepLast);

        // Add first sample
        assert!(ts.add(100, 200.0, None).is_ok());

        // Add sample with same timestamp but different value
        let result = ts.add(100, 300.0, None);

        assert!(result.is_ok());
        assert_eq!(ts.total_samples, 1); // Should replace, not add
        assert_eq!(
            ts.last_sample,
            Some(Sample {
                timestamp: 100,
                value: 300.0
            })
        );
    }

    #[test]
    fn test_add_duplicate_with_override_policy() {
        let mut ts = TimeSeries::new();
        ts.sample_duplicates.policy = Some(DuplicatePolicy::Block);

        // Add first sample
        assert!(ts.add(100, 200.0, None).is_ok());

        // Add duplicate but override policy to KeepLast
        let result = ts.add(100, 300.0, Some(DuplicatePolicy::KeepLast));

        assert!(result.is_ok());
        assert_eq!(
            ts.last_sample,
            Some(Sample {
                timestamp: 100,
                value: 300.0
            })
        );
    }

    #[test]
    fn test_add_older_sample() {
        let mut ts = TimeSeries::new();

        // Add first sample
        assert!(ts.add(200, 200.0, None).is_ok());

        // Add older sample
        let result = ts.add(100, 100.0, None);

        assert!(result.is_ok());

        assert_eq!(ts.total_samples, 2);
        assert_eq!(ts.first_timestamp, 100); // First timestamp should update
        assert_eq!(ts.last_timestamp(), 200); // Last timestamp unchanged
    }

    #[test]
    fn test_add_sample_too_old() {
        let mut ts = TimeSeries::new();
        ts.retention = Duration::from_millis(1000);

        // Add a sample
        let now = current_time_millis();
        assert!(ts.add(now, 100.0, None).is_ok());

        // Try to add a sample older than retention period
        let old_ts = now - 2000;
        let result = ts.add(old_ts, 50.0, None);

        assert!(matches!(result, SampleAddResult::TooOld));
        assert_eq!(ts.total_samples, 1); // Sample count unchanged
    }

    #[test]
    fn test_add_extreme_values() {
        let mut series = TimeSeries::new();

        // Test with a very large timestamp (i64::MAX)
        let max_timestamp = i64::MAX as Timestamp;
        let result = series.add(max_timestamp, 100.0, None);
        assert!(result.is_ok());

        // Test with a very large value (close to f64::MAX)
        let large_value = 1.797_693_134_862_315_7e308_f64;
        let result = series.add(160000, large_value, None);
        assert!(result.is_ok());

        // Verify the samples were added correctly
        let range = series.get_range(Timestamp::MIN, Timestamp::MAX).unwrap();
        assert_eq!(range.len(), 2);

        // Check that the large timestamp sample was added
        let max_ts_sample = range.iter().find(|s| s.timestamp == max_timestamp);
        assert!(max_ts_sample.is_some());
        assert_eq!(max_ts_sample.unwrap().value, 100.0);

        // Check that the large value sample was added
        let large_value_sample = range.iter().find(|s| s.timestamp == 160000);
        assert!(large_value_sample.is_some());
        assert!((large_value_sample.unwrap().value - large_value).abs() < 1e300);
    }

    #[test]
    fn test_add_causes_chunk_split() {
        let mut ts = TimeSeries::new();
        // Set a very small chunk size to force a split
        ts.chunk_size_bytes = 64;

        let data = DataGenerator::builder()
            .start(1000)
            .interval(Duration::from_millis(1000))
            .algorithm(ValueWorkload::Deriv)
            .samples(60)
            .build()
            .generate();

        let sample_count = data.len();
        // Add samples until we trigger a split
        for sample in data {
            assert!(ts.add(sample.timestamp, sample.value, None).is_ok());
        }

        // Verify we have more than one chunk
        assert!(ts.chunks.len() > 1);
        assert_eq!(ts.total_samples, sample_count);
    }

    #[test]
    fn test_add_ignores_duplicate_per_policy() {
        let mut ts = TimeSeries::new();
        ts.sample_duplicates.policy = Some(DuplicatePolicy::Block);

        // Add first sample
        assert!(ts.add(100, 200.0, None).is_ok());

        // Try to add duplicate
        let result = ts.add(100, 300.0, None);

        assert!(matches!(result, SampleAddResult::Duplicate));
        assert_eq!(
            ts.last_sample,
            Some(Sample {
                timestamp: 100,
                value: 200.0
            })
        );
    }

    #[test]
    fn test_add_to_empty_series() {
        let mut timeseries = TimeSeries::new();
        let timestamp = Timestamp::from(1_000_000);
        let value = 42.0;

        let result = timeseries.add(timestamp, value, None);

        assert!(result.is_ok(), "Adding to an empty series should succeed");
        assert_eq!(
            timeseries.total_samples, 1,
            "Total samples should increment after adding a sample"
        );
        assert_eq!(
            timeseries.first_timestamp, timestamp,
            "First timestamp should match the added sample"
        );
    }

    #[test]
    fn test_add_duplicate_sample_with_override() {
        let mut timeseries = TimeSeries::new();
        let timestamp = Timestamp::from(1_000_000);
        let value1 = 42.0;
        let value2 = 50.0;
        let duplicate_policy = Some(DuplicatePolicy::KeepLast);

        // Add the first sample
        timeseries.add(timestamp, value1, None);

        // Add a duplicate sample and override the value
        let result = timeseries.add(timestamp, value2, duplicate_policy);

        assert!(
            result.is_ok(),
            "Adding a duplicate sample with override should succeed"
        );
        assert_eq!(
            timeseries.total_samples, 1,
            "Total samples count should remain the same for duplicate policy"
        );
        assert_eq!(
            timeseries.last_sample.unwrap().value,
            value2,
            "Last sample value should be updated with the duplicate policy override"
        );
    }

    #[test]
    fn test_add_sample_before_first() {
        let mut timeseries = TimeSeries::new();
        // set a retention period to allow adding older samples
        timeseries.retention = Duration::from_millis(1000);

        let timestamp1 = Timestamp::from(1_000);
        let timestamp2 = Timestamp::from(500); // Out-of-order timestamp
        let value1 = 42.0;
        let value2 = 24.0;

        // Add the first sample
        timeseries.add(timestamp1, value1, None);

        // Attempt to add an out-of-order sample
        let result = timeseries.add(timestamp2, value2, None);

        assert!(result.is_ok(), "Should add a sample before the first");
    }

    #[test]
    fn test_add_sample_updates_boundaries() {
        let mut timeseries = TimeSeries::new();
        let timestamp1 = Timestamp::from(1_000);
        let timestamp2 = Timestamp::from(2_000);
        let value1 = 42.0;
        let value2 = 50.0;

        // Add the first sample
        timeseries.add(timestamp1, value1, None);

        // Add a second sample
        timeseries.add(timestamp2, value2, None);

        assert_eq!(
            timeseries.first_timestamp, timestamp1,
            "First timestamp should remain unchanged after adding later samples"
        );
        assert_eq!(
            timeseries.last_sample.unwrap().timestamp,
            timestamp2,
            "Last sample should update after adding a later sample"
        );
    }

    #[test]
    fn test_upsert_sample_into_empty_series() {
        let mut series = create_test_series();

        let sample = Sample {
            timestamp: 100,
            value: 1.0,
        };
        let result = series.add(sample.timestamp, sample.value, None);

        assert_sample_added(result, sample);
        assert_eq!(series.len(), 1);
        assert_eq!(series.first_timestamp, 100);
        assert_eq!(series.last_sample, Some(sample));
    }

    #[test]
    fn test_upsert_sample_before_existing_samples() {
        let mut series = create_test_series();

        // Add initial samples in order
        series.add(100, 1.0, None);
        series.add(200, 2.0, None);
        series.add(300, 3.0, None);

        // Add a sample before all existing samples
        let early_sample = Sample {
            timestamp: 50,
            value: 0.5,
        };
        let result = series.add(early_sample.timestamp, early_sample.value, None);

        assert_sample_added(result, early_sample);
        assert_eq!(series.len(), 4);
        assert_eq!(series.first_timestamp, 50);

        // Verify samples are in chronological order
        let samples = series.get_range(0, 400).unwrap();
        assert_eq!(samples.len(), 4);
        assert_eq!(samples[0].timestamp, 50);
        assert_eq!(samples[1].timestamp, 100);
        assert_eq!(samples[2].timestamp, 200);
        assert_eq!(samples[3].timestamp, 300);
    }

    #[test]
    fn test_upsert_sample_in_middle_of_existing_samples() {
        let mut series = create_test_series();

        // Add initial samples with gaps
        series.add(100, 1.0, None);
        series.add(300, 3.0, None);
        series.add(500, 5.0, None);

        // Insert sample in the middle
        let middle_sample = Sample {
            timestamp: 200,
            value: 2.0,
        };
        let result = series.add(middle_sample.timestamp, middle_sample.value, None);

        assert_sample_added(result, middle_sample);
        assert_eq!(series.len(), 4);

        // Verify insertion order
        let samples = series.get_range(0, 600).unwrap();
        assert_eq!(samples.len(), 4);
        assert_eq!(samples[0].timestamp, 100);
        assert_eq!(samples[1].timestamp, 200);
        assert_eq!(samples[2].timestamp, 300);
        assert_eq!(samples[3].timestamp, 500);
    }

    #[test]
    fn test_upsert_multiple_out_of_order_samples() {
        let mut series = create_test_series();

        // Add samples in random order
        let mut samples_to_add = [(300, 3.0), (100, 1.0), (500, 5.0), (200, 2.0), (400, 4.0)];

        for (ts, value) in samples_to_add.iter() {
            series.add(*ts, *value, None);
        }

        assert_eq!(series.len(), 5);

        samples_to_add.sort_by_key(|(ts, _)| *ts);
        // Verify they're stored in chronological order
        samples_to_add.iter().zip(series.iter()).for_each(|(a, b)| {
            assert_eq!(a.0, b.timestamp);
            assert_eq!(a.1, b.value);
        });
    }

    #[test]
    fn test_upsert_with_duplicate_policy() {
        let mut series = create_test_series();

        // Add an initial sample
        series.add(100, 1.0, None);

        // Add duplicate with KeepLast policy (default)
        let result = series.add(100, 2.0, Some(DuplicatePolicy::KeepLast));
        assert!(result.is_ok());
        assert_eq!(series.len(), 1);

        // Verify the value was updated
        let samples = series.get_range(0, 200).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].value, 2.0);

        // Add duplicate with KeepFirst policy
        let result = series.add(100, 10.0, Some(DuplicatePolicy::KeepFirst));
        assert!(result.is_ok());
        assert_eq!(series.len(), 1);

        // Verify the value was updated
        let samples = series.get_range(0, 200).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].value, 2.0);

        // Add duplicate with Sum policy
        let result = series.add(100, 10.0, Some(DuplicatePolicy::Sum));
        assert!(result.is_ok());
        assert_eq!(series.len(), 1);

        // Verify the value was updated
        let samples = series.get_range(0, 200).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].value, 12.0);

        // Add duplicate with Block
        let result = series.add(100, 500.0, Some(DuplicatePolicy::Block));
        assert_duplicate(result);
        assert_eq!(series.len(), 1);

        // Verify the value was NOT updated
        let samples = series.get_range(0, 200).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].value, 12.0);
    }

    #[test]
    fn test_upsert_updates_series_metadata() {
        let mut series = create_test_series();

        // Add an initial sample
        series.add(200, 2.0, None);
        assert_eq!(series.first_timestamp, 200);
        assert_eq!(series.last_sample.unwrap().timestamp, 200);

        // Add an earlier sample (should update first_timestamp)
        series.add(100, 1.0, None);
        assert_eq!(series.first_timestamp, 100);
        assert_eq!(series.last_sample.unwrap().timestamp, 200); // last should remain

        // Add a later sample (should update last_sample)
        series.add(300, 3.0, None);
        assert_eq!(series.first_timestamp, 100); // first should remain
        assert_eq!(series.last_sample.unwrap().timestamp, 300);

        // Add a middle sample (should not change boundaries)
        series.add(150, 1.5, None);
        assert_eq!(series.first_timestamp, 100);
        assert_eq!(series.last_sample.unwrap().timestamp, 300);
    }

    #[test]
    fn test_add_1000_entries() {
        let mut ts = TimeSeries::new();
        let data = DataGenerator::builder()
            .samples(1000)
            .start(0)
            .interval(Duration::from_millis(1000))
            .build()
            .generate();

        for sample in data.iter() {
            assert!(ts.add(sample.timestamp, sample.value, None).is_ok());
        }

        assert_eq!(ts.total_samples, 1000);
        assert_eq!(ts.first_timestamp, data[0].timestamp);
        assert_eq!(ts.last_timestamp(), data[data.len() - 1].timestamp);

        for (sample, orig) in ts.iter().zip(data.iter()) {
            assert_eq!(sample.timestamp, orig.timestamp);
            assert_eq!(sample.value, orig.value);
        }
    }

    fn assert_ok(result: SampleAddResult, expected: SampleAddResult) {
        match (result, expected) {
            (SampleAddResult::Ok(actual), SampleAddResult::Ok(expected)) => {
                assert_eq!(actual, expected);
            }
            _ => panic!("Unexpected result: {result:?}"),
        }
    }

    #[test]
    fn test_merge_samples_empty_timeseries() {
        let mut ts = TimeSeries::new();
        let samples = vec![
            Sample {
                timestamp: 100,
                value: 1.0,
            },
            Sample {
                timestamp: 200,
                value: 2.0,
            },
        ];

        let results = ts.merge_samples(&samples, None).unwrap();

        assert_eq!(results.len(), 2);
        assert_ok(results[0], SampleAddResult::Ok(samples[0]));
        assert_ok(results[1], SampleAddResult::Ok(samples[1]));
        assert_eq!(ts.len(), 2);
        assert_eq!(ts.first_timestamp, 100);
        assert_eq!(ts.last_timestamp(), 200);
    }

    #[test]
    fn test_merge_samples_non_empty_timeseries() {
        let mut ts = TimeSeries::new();
        ts.add(150, 1.5, None);

        let samples = vec![
            Sample {
                timestamp: 100,
                value: 1.0,
            }, // Before existing
            Sample {
                timestamp: 200,
                value: 2.0,
            }, // After existing
        ];

        let results = ts.merge_samples(&samples, None).unwrap();

        assert_eq!(results.len(), 2);
        assert_ok(results[0], SampleAddResult::Ok(samples[0]));
        assert_ok(results[1], SampleAddResult::Ok(samples[1]));
        assert_eq!(ts.len(), 3); // 1 initial + 2 merged
        assert_eq!(ts.first_timestamp, 100);
        assert_eq!(ts.last_timestamp(), 200);
        assert_eq!(
            ts.get_range(0, 300).unwrap(),
            vec![
                Sample {
                    timestamp: 100,
                    value: 1.0
                },
                Sample {
                    timestamp: 150,
                    value: 1.5
                },
                Sample {
                    timestamp: 200,
                    value: 2.0
                },
            ]
        );
    }

    #[test]
    fn test_merge_samples_out_of_order_input() {
        let mut ts = TimeSeries::new();
        let samples = vec![
            Sample {
                timestamp: 200,
                value: 2.0,
            },
            Sample {
                timestamp: 100,
                value: 1.0,
            },
        ];

        let results = ts.merge_samples(&samples, None).unwrap();

        assert_eq!(results.len(), 2);
        // Note: The order in results corresponds to the input order
        assert_ok(results[0], SampleAddResult::Ok(samples[0]));
        assert_ok(results[1], SampleAddResult::Ok(samples[1]));
        assert_eq!(ts.len(), 2);
        assert_eq!(ts.first_timestamp, 100);
        assert_eq!(ts.last_timestamp(), 200);
        assert_eq!(
            ts.get_range(0, 300).unwrap(),
            vec![
                Sample {
                    timestamp: 100,
                    value: 1.0
                },
                Sample {
                    timestamp: 200,
                    value: 2.0
                },
            ]
        );
    }

    #[test]
    fn test_merge_samples_upsert_does_not_inflate_total_samples() {
        let mut ts = TimeSeries::new();
        ts.add(100, 1.0, None);
        ts.add(200, 2.0, None);
        ts.add(300, 3.0, None);
        assert_eq!(ts.total_samples, 3);

        // One sample updates an existing timestamp (upsert), one is genuinely new.
        // The upsert must not be counted as an added sample.
        let samples = vec![
            Sample {
                timestamp: 200,
                value: 20.0,
            },
            Sample {
                timestamp: 400,
                value: 4.0,
            },
        ];
        let results = ts
            .merge_samples(&samples, Some(DuplicatePolicy::KeepLast))
            .unwrap();

        assert!(results.iter().all(|r| r.is_ok()));
        assert_eq!(ts.total_samples, 4);
        assert_eq!(
            ts.get_range(0, 500).unwrap(),
            vec![
                Sample {
                    timestamp: 100,
                    value: 1.0
                },
                Sample {
                    timestamp: 200,
                    value: 20.0
                },
                Sample {
                    timestamp: 300,
                    value: 3.0
                },
                Sample {
                    timestamp: 400,
                    value: 4.0
                },
            ]
        );
    }

    #[test]
    fn test_merge_samples_spanning_multiple_chunks() {
        // Force small chunks
        let mut ts = TimeSeries::with_options(TimeSeriesOptions {
            chunk_encoding: ChunkEncoding::Uncompressed,
            chunk_size: Some(64), // Small chunk size to force splitting
            ..Default::default()
        })
        .unwrap();

        // Add initial data to create multiple chunks
        let mut samples_to_add = vec![];
        let mut len = 0;

        let data = DataGenerator::builder()
            .start(1000)
            .interval(Duration::from_millis(1000))
            .algorithm(ValueWorkload::Deriv)
            .samples(1000)
            .build()
            .generate();

        while ts.chunks.len() < 3 {
            for sample in data.iter() {
                ts.add(sample.timestamp, sample.value, None);
                if len != ts.chunks.len() {
                    samples_to_add.push(Sample::new(sample.timestamp + 500, sample.value));
                    len = ts.chunks.len();
                    break;
                }
            }
        }

        assert!(ts.chunks.len() > 1, "Test requires multiple chunks");
        let initial_len = ts.len();

        let samples_to_add = DataGenerator::builder()
            .start(1500)
            .interval(Duration::from_millis(1000))
            .algorithm(ValueWorkload::StdNorm)
            .samples(5)
            .build()
            .generate();

        let expected = samples_to_add
            .iter()
            .map(|sample| SampleAddResult::Ok(*sample))
            .collect::<Vec<_>>();

        let results = ts.merge_samples(&samples_to_add, None).unwrap();

        assert_eq!(results.len(), samples_to_add.len());
        assert_eq!(expected, results);
        assert_eq!(ts.len(), initial_len + samples_to_add.len());
    }

    #[test]
    fn test_merge_samples_older_than_retention() {
        let mut ts = TimeSeries::with_options(TimeSeriesOptions {
            retention: Some(Duration::from_millis(100)),
            ..Default::default()
        })
        .unwrap();
        ts.add(200, 2.0, None); // Sets last_timestamp to 200
        // Minimum timestamp allowed is 200 - 100 = 100

        let samples = vec![
            Sample {
                timestamp: 50,
                value: 0.5,
            }, // Too old
            Sample {
                timestamp: 150,
                value: 1.5,
            }, // Within retention
        ];

        let results = ts.merge_samples(&samples, None).unwrap();

        assert_eq!(results.len(), 2);
        assert!(matches!(results[0], SampleAddResult::TooOld));
        assert_ok(results[1], SampleAddResult::Ok(samples[1]));
        assert_eq!(ts.len(), 2); // Only the valid sample was added
        assert!(ts.get_sample(50).unwrap().is_none());
        assert!(ts.get_sample(150).unwrap().is_some());
    }

    #[test]
    fn test_merge_empty_sample_list() {
        let mut ts = TimeSeries::new();
        ts.add(100, 1.0, None);
        let initial_len = ts.len();

        let samples: Vec<Sample> = vec![];
        let results = ts.merge_samples(&samples, None).unwrap();

        assert!(results.is_empty());
        assert_eq!(ts.len(), initial_len); // No change
    }

    #[test]
    fn test_merge_samples_with_rounding() {
        let mut ts = TimeSeries::with_options(TimeSeriesOptions {
            rounding: Some(RoundingStrategy::DecimalDigits(2)), // Round to 2 decimal places
            ..Default::default()
        })
        .unwrap();

        let samples = vec![
            Sample {
                timestamp: 100,
                value: 1.234,
            },
            Sample {
                timestamp: 200,
                value: 5.678,
            },
        ];

        let results = ts.merge_samples(&samples, None).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(ts.len(), 2);
        assert_ok(results[0], SampleAddResult::Ok(Sample::new(100, 1.23)));
        assert_ok(results[1], SampleAddResult::Ok(Sample::new(200, 5.68)));
    }

    #[test]
    fn test_samples_by_timestamps_exact_match_one_chunk() {
        // Set up a TimeSeries instance with a single chunk containing specific timestamps
        let mut time_series = TimeSeries::default();
        let mut chunk = TimeSeriesChunk::Gorilla(GorillaChunk::with_max_size(4096));
        let timestamps = vec![1000, 2000, 3000];
        for &ts in &timestamps {
            chunk
                .add_sample(&Sample {
                    timestamp: ts,
                    value: 1.0,
                })
                .unwrap();
        }
        time_series.chunks.push(chunk);

        let mut chunk = TimeSeriesChunk::Gorilla(GorillaChunk::with_max_size(4096));
        chunk
            .add_sample(&Sample {
                timestamp: 4000,
                value: 1.0,
            })
            .unwrap();
        time_series.chunks.push(chunk);

        time_series.update_state_from_chunks();

        // Define the timestamps to fetch, which match exactly one chunk
        let fetch_timestamps = vec![1000, 2000, 3000];

        let result = time_series.samples_by_timestamps(&fetch_timestamps);

        // Verify the results
        assert!(result.is_ok());
        let samples = result.unwrap();
        assert_eq!(samples.len(), fetch_timestamps.len());
        for (i, sample) in samples.iter().enumerate() {
            assert_eq!(sample.timestamp, fetch_timestamps[i]);
            assert_eq!(sample.value, 1.0);
        }
    }

    #[test]
    fn test_samples_by_timestamps_multiple_chunks() {
        // Set up a TimeSeries with multiple chunks
        let mut time_series = TimeSeries::default();

        // Assume create_chunk_with_samples is a helper function to create a chunk with given samples
        let chunk1 = create_chunk_with_samples(vec![
            Sample {
                timestamp: 100,
                value: 1.0,
            },
            Sample {
                timestamp: 200,
                value: 2.0,
            },
        ]);
        let chunk2 = create_chunk_with_samples(vec![
            Sample {
                timestamp: 300,
                value: 3.0,
            },
            Sample {
                timestamp: 400,
                value: 4.0,
            },
        ]);

        time_series.chunks.push(chunk1);
        time_series.chunks.push(chunk2);
        time_series.update_state_from_chunks();

        // Timestamps that match samples across multiple chunks
        let timestamps = vec![100, 300, 400];

        // Fetch samples by timestamps
        let result = time_series.samples_by_timestamps(&timestamps).unwrap();

        // Expected samples
        let expected_samples = vec![
            Sample {
                timestamp: 100,
                value: 1.0,
            },
            Sample {
                timestamp: 300,
                value: 3.0,
            },
            Sample {
                timestamp: 400,
                value: 4.0,
            },
        ];

        // Assert that the fetched samples match the expected samples
        assert_eq!(result, expected_samples);
    }

    #[test]
    fn test_samples_by_timestamps_no_matching_timestamps() {
        // Create a TimeSeries instance with no chunks
        let time_series = TimeSeries::default();

        // Define a set of timestamps that do not match any chunk
        let timestamps = vec![100, 200, 300];

        // Call the samples_by_timestamps method
        let result = time_series.samples_by_timestamps(&timestamps);

        // Assert that the result is an empty vector
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }

    #[test]
    fn test_samples_by_timestamps_with_duplicates_in_same_chunk() {
        // Set up a TimeSeries instance with a single chunk containing duplicate timestamps
        let mut time_series = TimeSeries::default();
        let timestamp = 1000;
        let sample1 = Sample {
            timestamp,
            value: 1.0,
        };
        let sample2 = Sample {
            timestamp,
            value: 2.0,
        };

        // Add samples to the time series
        time_series.add_sample_internal(sample1);
        time_series.add_sample_internal(sample2);

        // Request samples by timestamps, including duplicates
        let timestamps = vec![timestamp, timestamp];
        let result = time_series.samples_by_timestamps(&timestamps).unwrap();

        // Verify that the result contains both samples with the duplicate timestamp
        assert_eq!(result.len(), 2);
        assert!(result.contains(&sample1));
        assert!(result.contains(&sample2));
    }

    #[test]
    fn test_samples_by_timestamps_across_multiple_chunks() {
        // Set up a TimeSeries with multiple chunks
        let mut time_series = TimeSeries::default();

        let chunk1 = create_chunk(None);
        let chunk2 = create_chunk(None);
        let chunk3 = create_chunk(None);

        // Add chunks to the time series
        time_series.chunks.push(chunk1);
        time_series.chunks.push(chunk2);
        time_series.chunks.push(chunk3);

        // Add samples to each chunk
        time_series.chunks[0]
            .add_sample(&Sample {
                timestamp: 1,
                value: 10.0,
            })
            .unwrap();
        time_series.chunks[1]
            .add_sample(&Sample {
                timestamp: 2,
                value: 20.0,
            })
            .unwrap();
        time_series.chunks[2]
            .add_sample(&Sample {
                timestamp: 3,
                value: 30.0,
            })
            .unwrap();
        time_series.total_samples = 3;

        // Define timestamps to fetch
        let timestamps = vec![1, 2, 3];

        // Fetch samples by timestamps
        let result = time_series.samples_by_timestamps(&timestamps);

        // Verify the result
        assert!(result.is_ok());
        let samples = result.unwrap();
        assert_eq!(samples.len(), 3);
        assert_eq!(samples[0].timestamp, 1);
        assert_eq!(samples[0].value, 10.0);
        assert_eq!(samples[1].timestamp, 2);
        assert_eq!(samples[1].value, 20.0);
        assert_eq!(samples[2].timestamp, 3);
        assert_eq!(samples[2].value, 30.0);
    }

    #[test]
    fn test_trim_on_empty_timeseries() {
        let mut timeseries = TimeSeries::new();
        let result = timeseries.trim();
        assert_eq!(result.unwrap(), 0);
        assert_eq!(timeseries.total_samples, 0);
        assert!(timeseries.chunks.is_empty());
    }

    #[test]
    fn test_trim_all_chunks_before_min_timestamp() {
        let mut time_series = TimeSeries::new();
        let mut chunk1 = create_chunk(None);
        let mut chunk2 = create_chunk(None);

        // Add samples to chunks such that they are all before the min_timestamp
        let sample1 = Sample {
            timestamp: 10,
            value: 1.0,
        };
        let sample2 = Sample {
            timestamp: 20,
            value: 2.0,
        };
        let sample3 = Sample {
            timestamp: 60,
            value: 4.0,
        };
        chunk1.add_sample(&sample1).unwrap();
        chunk2.add_sample(&sample2).unwrap();
        chunk2.add_sample(&sample3).unwrap();

        time_series.chunks.push(chunk1);
        time_series.chunks.push(chunk2);

        time_series.update_state_from_chunks();

        // Set retention so that min_timestamp is greater than any sample timestamp
        time_series.retention = Duration::from_millis(30);

        // Perform the trim operation
        let deleted_count = time_series.trim().unwrap();

        // Check that all chunks are removed
        assert_eq!(deleted_count, 2);
        assert_eq!(time_series.chunks.len(), 1);
        assert_eq!(time_series.total_samples, 1);
        assert_eq!(time_series.first_timestamp, 60);
        assert_eq!(time_series.last_sample, Some(sample3));
    }

    /// A sample count that has fallen behind its chunks must not wrap when the trim subtracts
    /// what it removed: debug builds panicked on the main thread, release builds reported
    /// ~`usize::MAX` samples. The trim recounts from the chunks instead.
    #[test]
    fn test_trim_recounts_a_sample_count_below_what_it_removes() {
        for force in [true, false] {
            let mut series = TimeSeries::new();
            for ts in (0..400).step_by(10) {
                series.add(ts, 1.0, None);
            }
            series.total_samples = 3;
            series.retention = Duration::from_millis(100);

            let result = if force {
                series.trim()
            } else {
                series.trim_lazily()
            };
            assert!(result.unwrap() > 3, "force {force}");
            let stored: usize = series.chunks.iter().map(|c| c.len()).sum();
            assert_eq!(series.total_samples, stored, "force {force}");
        }
    }

    #[test]
    fn test_trim_partial_chunks() {
        // Set up a TimeSeries with chunks such that some are before the min_timestamp
        let mut time_series = TimeSeries::default();

        // Assume we have a helper function to create a chunk with given timestamps
        let chunk1 = create_chunk_with_timestamps(0, 10); // Entirely before min_timestamp
        let chunk2 = create_chunk_with_timestamps(14, 18); // Partially before min_timestamp
        let chunk3 = create_chunk_with_timestamps(20, 30); // After min_timestamp

        let chunk1_len = chunk1.len();

        time_series.chunks.push(chunk1);
        time_series.chunks.push(chunk2);
        time_series.chunks.push(chunk3);
        time_series.update_state_from_chunks();

        // Set a retention period such that min_timestamp is 15
        time_series.retention = Duration::from_millis(15);
        time_series.last_sample = Some(Sample {
            timestamp: 30,
            value: 0.0,
        });

        // Call trim and check the results
        let deleted_count = time_series.trim().expect("Trim should succeed");

        // min_timestamp = last(30) - retention(15) = 15. Retention keeps samples
        // with timestamp >= 15, so only 14 is dropped from chunk2 (15 is kept).
        assert_eq!(deleted_count, chunk1_len + 1); // all from chunk1 and just 14 from chunk2
        assert_eq!(time_series.chunks.len(), 2); // Only chunk2 and chunk3 should remain
        assert_eq!(time_series.chunks[0].first_timestamp(), 15); // chunk2 trimmed to the window edge
        assert_eq!(time_series.chunks[1].first_timestamp(), 20); // chunk3 remains unchanged
    }

    #[test]
    fn test_trim_no_chunks_before_min_timestamp() {
        let mut time_series = TimeSeries::new();

        // Create a chunk with timestamps starting from 1000
        let mut chunk = create_chunk(None);
        chunk
            .add_sample(&Sample {
                timestamp: 1000,
                value: 1.0,
            })
            .unwrap();
        chunk
            .add_sample(&Sample {
                timestamp: 1001,
                value: 2.0,
            })
            .unwrap();
        time_series.chunks.push(chunk);

        time_series.update_state_from_chunks();

        // Call trim and assert that no samples are deleted
        let deleted_count = time_series.trim().unwrap();
        assert_eq!(deleted_count, 0);
        assert_eq!(time_series.total_samples, 2);
        assert_eq!(time_series.chunks.len(), 1);
    }

    #[test]
    fn test_trim_partial_overlap_with_min_timestamp() {
        let mut time_series = TimeSeries::new();

        // Create a chunk that is completely before min_timestamp
        let mut chunk = create_chunk(None);
        chunk
            .add_sample(&Sample {
                timestamp: 50,
                value: 0.5,
            })
            .unwrap();
        time_series.chunks.push(chunk);

        // Create a chunk that partially overlaps with min_timestamp
        let mut chunk1 = create_chunk(None);
        chunk1
            .add_sample(&Sample {
                timestamp: 100,
                value: 1.0,
            })
            .unwrap();
        chunk1
            .add_sample(&Sample {
                timestamp: 200,
                value: 2.0,
            })
            .unwrap();
        time_series.chunks.push(chunk1);

        // Set retention to ensure min_timestamp is 150
        time_series.retention = Duration::from_millis(50);

        time_series.update_state_from_chunks();

        // Perform trim operation
        let deleted_count = time_series.trim().unwrap();

        // Verify the results
        assert_eq!(deleted_count, 2); // Only one sample should be deleted from chunk1
        assert_eq!(time_series.total_samples, 1); // Total samples should reflect the deletion
        assert_eq!(time_series.chunks.len(), 1); // Only one chunk should remain
        assert_eq!(time_series.chunks[0].first_timestamp(), 200); // First timestamp should be updated
    }

    #[test]
    fn test_remove_range_partial_overlap_multiple_chunks() {
        // Set up a TimeSeries with multiple chunks
        let mut time_series = TimeSeries::default();

        // Create and add samples to the time series
        for i in 1..15 {
            time_series.add(i as Timestamp, i as f64, None);
        }

        // Remove a range that partially overlaps multiple chunks
        let start_ts = 3;
        let end_ts = 11;
        let removed_samples = time_series.remove_range(start_ts, end_ts).unwrap();

        // Verify the correct number of samples were removed
        assert_eq!(removed_samples, 9);

        // Verify the remaining samples are correct
        let remaining_samples: Vec<_> = time_series.iter().collect();
        let expected_samples = vec![
            Sample {
                timestamp: 1,
                value: 1.0,
            },
            Sample {
                timestamp: 2,
                value: 2.0,
            },
            Sample {
                timestamp: 12,
                value: 12.0,
            },
            Sample {
                timestamp: 13,
                value: 13.0,
            },
            Sample {
                timestamp: 14,
                value: 14.0,
            },
        ];
        assert_eq!(remaining_samples, expected_samples);
    }

    #[test]
    fn test_remove_range_no_overlap() {
        // Arrange
        let mut time_series = TimeSeries::default();
        let sample1 = Sample {
            timestamp: 1000,
            value: 1.0,
        };
        let sample2 = Sample {
            timestamp: 2000,
            value: 2.0,
        };
        let sample3 = Sample {
            timestamp: 3000,
            value: 3.0,
        };

        time_series.add(sample1.timestamp, sample1.value, None);
        time_series.add(sample2.timestamp, sample2.value, None);
        time_series.add(sample3.timestamp, sample3.value, None);

        // Act
        let deleted_samples = time_series.remove_range(4000, 5000).unwrap();

        // Assert
        assert_eq!(deleted_samples, 0);
        assert_eq!(time_series.total_samples, 3);
        assert_eq!(time_series.first_timestamp, 1000);
        assert_eq!(time_series.last_timestamp(), 3000);
    }

    #[test]
    fn test_remove_range_updates_total_samples_correctly() {
        // Set up a TimeSeries with multiple chunks and samples
        let mut time_series = TimeSeries::default();
        let sample1 = Sample {
            timestamp: 1,
            value: 10.0,
        };
        let sample2 = Sample {
            timestamp: 2,
            value: 20.0,
        };
        let sample3 = Sample {
            timestamp: 3,
            value: 30.0,
        };
        let sample4 = Sample {
            timestamp: 4,
            value: 40.0,
        };
        let sample5 = Sample {
            timestamp: 5,
            value: 50.0,
        };

        // Add samples to the time series
        time_series.add(sample1.timestamp, sample1.value, None);
        time_series.add(sample2.timestamp, sample2.value, None);
        time_series.add(sample3.timestamp, sample3.value, None);
        time_series.add(sample4.timestamp, sample4.value, None);
        time_series.add(sample5.timestamp, sample5.value, None);

        // Ensure total_samples is correct before removal
        assert_eq!(time_series.total_samples, 5);

        // Remove a range of samples
        let removed_samples = time_series.remove_range(2, 4).unwrap();

        // Verify the number of samples removed
        assert_eq!(removed_samples, 3);

        // Verify total_samples is updated correctly
        assert_eq!(time_series.total_samples, 2);

        // Verify remaining samples are correct
        let remaining_samples = time_series.get_range(1, 5).unwrap();
        assert_eq!(remaining_samples.len(), 2);
        assert_eq!(remaining_samples[0].timestamp, 1);
        assert_eq!(remaining_samples[1].timestamp, 5);
    }

    #[test]
    fn test_remove_range_exactly_matches_chunk_boundaries() {
        // Set up a TimeSeries with multiple chunks
        let mut time_series = TimeSeries {
            // Assume each chunk can hold 2 samples for simplicity
            chunk_size_bytes: 2 * size_of::<Sample>(),
            ..TimeSeries::default()
        };

        // Add samples to create multiple chunks
        let samples = vec![
            Sample {
                timestamp: 1,
                value: 10.0,
            },
            Sample {
                timestamp: 2,
                value: 20.0,
            },
            Sample {
                timestamp: 3,
                value: 30.0,
            },
            Sample {
                timestamp: 4,
                value: 40.0,
            },
        ];

        for sample in samples {
            time_series.add(sample.timestamp, sample.value, None);
        }

        // Verify initial state. A 32-byte chunk holds one or two of these: `is_full` keeps a
        // worst-case sample of headroom.
        assert!(!time_series.chunks.is_empty());
        assert_eq!(time_series.total_samples, 4);

        // Remove range that exactly matches the boundaries of the chunks
        let removed_samples = time_series.remove_range(1, 4).unwrap();

        // Verify that all samples are removed
        assert_eq!(removed_samples, 4);
        assert_eq!(time_series.total_samples, 0);
        assert!(time_series.chunks.is_empty());
    }

    #[test]
    fn test_remove_range_updates_first_last_timestamps() {
        let mut time_series = TimeSeries::default();
        let samples = vec![
            Sample {
                timestamp: 1,
                value: 10.0,
            },
            Sample {
                timestamp: 2,
                value: 20.0,
            },
            Sample {
                timestamp: 3,
                value: 30.0,
            },
            Sample {
                timestamp: 4,
                value: 40.0,
            },
        ];

        for sample in &samples {
            time_series.add(sample.timestamp, sample.value, None);
        }

        // Remove samples with timestamps 2 and 3
        let removed_count = time_series
            .remove_range(2, 3)
            .expect("Failed to remove range");
        assert_eq!(removed_count, 2);

        // Check if first and last timestamps are updated correctly
        assert_eq!(time_series.first_timestamp, 1);
        assert_eq!(time_series.last_timestamp(), 4);
    }

    // get_range()
    #[test]
    fn test_get_range_returns_empty_when_end_time_less_than_min_timestamp() {
        let mut time_series = TimeSeries::default();

        // Add some samples to the time series
        let sample1 = Sample {
            timestamp: 100,
            value: 1.0,
        };
        let sample2 = Sample {
            timestamp: 200,
            value: 2.0,
        };
        time_series.add(sample1.timestamp, sample1.value, None);
        time_series.add(sample2.timestamp, sample2.value, None);

        // Define a range where end_time is less than the minimum timestamp in the series
        let start_time = 50;
        let end_time = 75;

        // Call get_range and assert that it returns an empty vector
        let result = time_series.get_range(start_time, end_time).unwrap();
        assert!(
            result.is_empty(),
            "Expected an empty vector, got {result:?}"
        );
    }

    #[test]
    fn test_inverted_range_on_uncompressed_series_is_empty_and_does_not_delete() {
        let mut time_series = TimeSeries::with_options(TimeSeriesOptions {
            chunk_encoding: ChunkEncoding::Uncompressed,
            ..Default::default()
        })
        .unwrap();
        for timestamp in [10, 20, 30, 40, 50] {
            time_series.add(timestamp, 1.0, None);
        }

        assert!(time_series.get_range(40, 20).unwrap().is_empty());
        assert_eq!(time_series.range_iter(40, 20).count(), 0);
        assert_eq!(time_series.remove_range(40, 20).unwrap(), 0);
        assert_eq!(time_series.iter().count(), 5);
    }

    /// `range_iter` seeks to its first chunk; over enough chunks to take the binary-search
    /// path, every window still yields exactly what `get_range` returns.
    #[test]
    fn test_range_iter_seeks_and_matches_get_range() {
        let mut ts = TimeSeries::with_options(TimeSeriesOptions {
            chunk_encoding: ChunkEncoding::Uncompressed,
            chunk_size: Some(64),
            ..Default::default()
        })
        .unwrap();
        let data = DataGenerator::builder()
            .start(1000)
            .interval(Duration::from_millis(1000))
            .algorithm(ValueWorkload::Deriv)
            .samples(2000)
            .build()
            .generate();
        for sample in data.iter() {
            ts.add(sample.timestamp, sample.value, None);
        }
        assert!(ts.chunks.len() > 16, "needs the binary-search seek");

        let first = ts.first_timestamp;
        let last = ts.last_timestamp();
        let windows = [
            (Timestamp::MIN, Timestamp::MAX),
            (first, last),
            (first - 1, first),
            (last, last + 1),
            (last + 1, Timestamp::MAX),
            (Timestamp::MIN, first - 1),
            (first + 500, first + 500), // between two samples
            (
                ts.chunks[7].first_timestamp(),
                ts.chunks[7].last_timestamp(),
            ),
            (
                ts.chunks[7].last_timestamp(),
                ts.chunks[8].first_timestamp(),
            ),
            (ts.chunks[3].first_timestamp() + 1500, last - 2500),
        ];
        for (start, end) in windows {
            let got: Vec<Sample> = ts.range_iter(start, end).collect();
            assert_eq!(
                got,
                ts.get_range(start, end).unwrap(),
                "window [{start}, {end}]"
            );
        }
    }

    #[test]
    fn test_get_range_with_matching_start_and_end_time() {
        let mut time_series = TimeSeries::default();

        // Assuming Sample and Timestamp are properly defined and Sample has a constructor
        let timestamp = 1000; // Example timestamp
        let sample = Sample {
            value: 42.0,
            timestamp,
        };

        // Add a sample to the time series
        time_series.add(timestamp, sample.value, None);

        // Call get_range with start_time and end_time being the same and matching the sample timestamp
        let result = time_series.get_range(timestamp, timestamp).unwrap();

        // Assert that the result contains exactly one sample with the expected timestamp and value
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].timestamp, timestamp);
        assert_eq!(result[0].value, sample.value);
    }

    /// Four chunks of five samples: 1000..=5000, 6000..=10000, ...
    fn four_chunks_of_five(new_chunk: fn() -> TimeSeriesChunk) -> TimeSeries {
        let mut series = TimeSeries::default();
        for chunk_index in 0..4 {
            let mut chunk = new_chunk();
            for i in 1..=5 {
                let sample = Sample {
                    timestamp: (chunk_index * 5 + i) * 1000,
                    value: 1.0,
                };
                chunk.add_sample(&sample).unwrap();
            }
            series.chunks.push(chunk);
        }
        series.update_state_from_chunks();
        series
    }

    #[test]
    fn sample_count_bounds_hold_what_the_range_reads() {
        let series = four_chunks_of_five(|| create_chunk(None));
        let bounds = |start, end| series.sample_count_bounds(start, end);
        assert_eq!(bounds(1000, 20000), (20, 20));
        // One sample inside a chunk counts its whole chunk towards the upper bound alone.
        assert_eq!(bounds(7000, 7000), (0, 5));
        // Two partly covered chunks around a whole one.
        assert_eq!(bounds(3000, 12000), (5, 15));
        // Outside the series, or reversed.
        assert_eq!(bounds(21000, 30000), (0, 0));
        assert_eq!(bounds(0, 500), (0, 0));
        assert_eq!(bounds(8000, 7000), (0, 0));
        for start in (0..=21000).step_by(500) {
            for end in (start..=21000).step_by(500) {
                let (lower, upper) = bounds(start, end);
                let read = series.get_range(start, end).unwrap().len();
                assert!(lower <= read && read <= upper, "{start}..={end}");
            }
        }
    }

    #[test]
    fn counted_samples_match_what_get_range_returns() {
        let chunks: [fn() -> TimeSeriesChunk; 3] = [
            || TimeSeriesChunk::Gorilla(GorillaChunk::with_max_size(1024)),
            || TimeSeriesChunk::Chimp(Default::default()),
            || TimeSeriesChunk::Uncompressed(Default::default()),
        ];
        for new_chunk in chunks {
            let mut series = four_chunks_of_five(new_chunk);
            let count = |s: &TimeSeries, start, end| {
                s.count_samples_in_range(start, end, usize::MAX, usize::MAX)
            };
            // One sample inside a chunk is one sample, however long the chunk.
            assert_eq!(count(&series, 7000, 7000), Some(1));
            assert_eq!(count(&series, 1000, 20000), Some(20));
            // Between samples, between chunks, outside the series, and reversed.
            assert_eq!(count(&series, 7001, 7999), Some(0));
            assert_eq!(count(&series, 5001, 5999), Some(0));
            assert_eq!(count(&series, 21000, 30000), Some(0));
            assert_eq!(count(&series, 8000, 7000), Some(0));
            for start in (0..=21000).step_by(500) {
                for end in (start..=21000).step_by(500) {
                    assert_eq!(
                        count(&series, start, end),
                        Some(series.get_range(start, end).unwrap().len()),
                        "{start}..={end}"
                    );
                }
            }

            // A retention window hides the older samples from both.
            series.retention = Duration::from_millis(4500);
            assert_eq!(
                count(&series, 0, 20000),
                Some(series.get_range(0, 20000).unwrap().len())
            );
            assert_eq!(count(&series, 0, 20000), Some(5));
        }
    }

    #[test]
    fn counting_stops_at_its_limit_and_its_scan_budget() {
        let series = four_chunks_of_five(|| create_chunk(None));
        // Stops once the answer is known, here from whole chunks that take no decoding.
        assert_eq!(series.count_samples_in_range(1000, 20000, 3, 0), Some(3));
        assert_eq!(series.count_samples_in_range(3000, 12000, 2, 4), Some(2));
        // Whole chunks need no decoding at all.
        assert_eq!(series.count_samples_in_range(1000, 20000, 100, 0), Some(20));
        // 3000 is the third sample of its chunk: three decoded find it, two run out.
        assert_eq!(series.count_samples_in_range(3000, 3000, 100, 3), Some(1));
        assert_eq!(series.count_samples_in_range(3000, 3000, 100, 2), None);
        // Ranges past the chunk stop decoding at the first sample beyond them.
        assert_eq!(series.count_samples_in_range(1000, 2500, 100, 3), Some(2));
    }

    #[test]
    fn test_get_range_across_multiple_chunks() {
        let mut time_series = TimeSeries::default();

        let start_time = 1000;
        let mut count: usize = 0;
        for _ in 0..4 {
            let mut chunk = create_chunk(None);
            for _ in 0..5 {
                count += 1;
                let timestamp = start_time + (count * 1000) as Timestamp;
                chunk
                    .add_sample(&Sample {
                        timestamp,
                        value: count as f64,
                    })
                    .unwrap();
            }
            time_series.chunks.push(chunk);
        }

        time_series.update_state_from_chunks();

        // Define the range that spans across multiple chunks
        let start_time = 2000;
        let end_time = 14000;

        // Get the range of samples
        let result = time_series.get_range(start_time, end_time).unwrap();

        // Expected samples in the range
        let expected_samples = vec![
            Sample {
                timestamp: 2000,
                value: 1.0,
            },
            Sample {
                timestamp: 3000,
                value: 2.0,
            },
            Sample {
                timestamp: 4000,
                value: 3.0,
            },
            Sample {
                timestamp: 5000,
                value: 4.0,
            },
            Sample {
                timestamp: 6000,
                value: 5.0,
            },
            Sample {
                timestamp: 7000,
                value: 6.0,
            },
            Sample {
                timestamp: 8000,
                value: 7.0,
            },
            Sample {
                timestamp: 9000,
                value: 8.0,
            },
            Sample {
                timestamp: 10000,
                value: 9.0,
            },
            Sample {
                timestamp: 11000,
                value: 10.0,
            },
            Sample {
                timestamp: 12000,
                value: 11.0,
            },
            Sample {
                timestamp: 13000,
                value: 12.0,
            },
            Sample {
                timestamp: 14000,
                value: 13.0,
            },
        ];

        assert_eq!(result, expected_samples);
    }

    #[test]
    fn test_increment_sample_value_with_existing_sample() {
        let mut ts = TimeSeries::new();
        ts.add(100, 200.0, None);

        let result = ts.increment_sample_value(Some(100), 50.0);
        assert!(result.is_ok());
        let sample = ts.get_sample(100).unwrap().unwrap();
        assert_eq!(sample.value, 250.0);
    }

    #[test]
    fn test_increment_sample_value_with_new_sample() {
        let mut ts = TimeSeries::new();

        let result = ts.increment_sample_value(Some(100), 50.0);
        assert!(result.is_ok());
        let sample = ts.get_sample(100).unwrap().unwrap();
        assert_eq!(sample.value, 50.0);
    }

    #[test]
    fn test_increment_sample_value_with_no_timestamp() {
        let mut ts = TimeSeries::new();
        ts.add(100, 200.0, None);

        let before = current_time_millis();
        let result = ts.increment_sample_value(None, 50.0);
        let after = current_time_millis();

        // Appended at the clock's reading; the sample it started from is untouched.
        let Ok(SampleAddResult::Ok(added)) = result else {
            panic!("expected an appended sample, got {result:?}");
        };
        assert!((before..=after).contains(&added.timestamp));
        assert_eq!(added.value, 250.0);
        assert_eq!(ts.total_samples, 2);
        assert_eq!(ts.get_sample(100).unwrap().unwrap().value, 200.0);
    }

    #[test]
    fn test_increment_sample_value_with_no_timestamp_and_last_sample_in_the_future() {
        let mut ts = TimeSeries::new();
        let future = current_time_millis() + 3_600_000;
        ts.add(future, 200.0, None);

        assert!(ts.increment_sample_value(None, 50.0).is_err());
        assert_eq!(ts.total_samples, 1);
        assert_eq!(ts.get_sample(future).unwrap().unwrap().value, 200.0);
    }

    #[test]
    fn test_increment_sample_value_with_lower_timestamp() {
        let mut ts = TimeSeries::new();
        ts.add(100, 200.0, None);

        let result = ts.increment_sample_value(Some(50), 50.0);
        assert!(result.is_err());
    }

    #[test]
    fn test_increment_sample_value_with_existing_sample_and_nan_increment() {
        let mut ts = TimeSeries::new();
        ts.add(100, 200.0, None);

        let result = ts.increment_sample_value(Some(100), f64::NAN);
        assert!(result.is_err());
    }

    #[test]
    fn test_increment_sample_value_on_nan_raises_error() {
        let mut ts = TimeSeries::new();

        let result = ts.increment_sample_value(Some(100), f64::NAN);
        assert!(result.is_err());

        let result = ts.increment_sample_value(Some(100), 50.0);
        assert!(result.is_ok());
    }

    /// An out-of-order add grows `total_samples` by one in every encoding; a duplicate add
    /// under `KEEP_LAST` leaves it unchanged.
    #[test]
    fn test_total_samples_tracks_out_of_order_and_duplicate_adds_per_encoding() {
        for encoding in [
            ChunkEncoding::Uncompressed,
            ChunkEncoding::Gorilla,
            ChunkEncoding::Chimp,
        ] {
            let mut ts = TimeSeries::with_options(TimeSeriesOptions {
                chunk_encoding: encoding,
                ..Default::default()
            })
            .unwrap();
            ts.add(100, 1.0, None);
            ts.add(300, 3.0, None);
            ts.add(200, 2.0, None);
            assert_eq!(ts.total_samples, 3, "{encoding:?}: out-of-order add");
            ts.add(200, 9.0, Some(DuplicatePolicy::KeepLast));
            assert_eq!(ts.total_samples, 3, "{encoding:?}: duplicate add");
        }
    }

    /// Every chunk but the tail must be holding a tight buffer.
    ///
    /// A compressed chunk's bit stream grows by doubling, so a chunk that has just filled to
    /// `chunk_size_bytes` is sitting on up to twice that in allocation -- measured at 1.90x over
    /// a 20,000-sample series before `seal_chunk` was wired into the append path. The tail is
    /// deliberately left alone: it is still the append target.
    #[test]
    fn test_sealed_chunks_do_not_hold_spare_capacity() {
        for encoding in [
            ChunkEncoding::Gorilla,
            ChunkEncoding::Chimp,
            ChunkEncoding::Uncompressed,
        ] {
            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_size: Some(1024),
                chunk_encoding: encoding,
                ..Default::default()
            })
            .unwrap();

            for i in 0..20_000i64 {
                series.add(1_600_000_000_000 + i * 1000, i as f64 * 1.37, None);
            }
            assert!(
                series.chunks.len() > 4,
                "{encoding:?}: only {} chunks, the seal path is barely exercised",
                series.chunks.len()
            );

            let sealed = &series.chunks[..series.chunks.len() - 1];
            for (i, chunk) in sealed.iter().enumerate() {
                let payload = chunk.size();
                let allocated = chunk.memory_usage() - size_of::<TimeSeriesChunk>();
                assert!(
                    allocated <= payload + payload / 8,
                    "{encoding:?}: sealed chunk {i} holds {allocated} bytes of allocation for \
                     {payload} bytes of data",
                );
            }
        }
    }

    /// Sealing must not lose, reorder or corrupt anything it compacts.
    #[test]
    fn test_sealing_preserves_every_sample() {
        for encoding in [ChunkEncoding::Gorilla, ChunkEncoding::Chimp] {
            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_size: Some(1024),
                chunk_encoding: encoding,
                ..Default::default()
            })
            .unwrap();

            let expected: Vec<Sample> = (0..20_000i64)
                .map(|i| Sample {
                    timestamp: 1_600_000_000_000 + i * 1000,
                    value: i as f64 * 1.37,
                })
                .collect();
            for sample in expected.iter() {
                series.add(sample.timestamp, sample.value, None);
            }

            assert_eq!(series.total_samples, expected.len());
            let actual: Vec<Sample> = series.chunks.iter().flat_map(|c| c.iter()).collect();
            assert_eq!(
                actual, expected,
                "{encoding:?}: sealing altered the samples"
            );
        }
    }

    /// A sealed chunk still accepts a back-fill -- the shrink must not make it look full or
    /// immutable.
    #[test]
    fn test_a_sealed_chunk_still_accepts_a_backfill() {
        let mut series = TimeSeries::with_options(TimeSeriesOptions {
            chunk_size: Some(1024),
            chunk_encoding: ChunkEncoding::Gorilla,
            ..Default::default()
        })
        .unwrap();

        for i in 0..20_000i64 {
            series.add(1_600_000_000_000 + i * 1000, i as f64, None);
        }
        let before = series.total_samples;

        // Land between two existing samples in the first, long-sealed chunk.
        let backfilled = Sample {
            timestamp: 1_600_000_000_500,
            value: -1.0,
        };
        assert!(
            series
                .add(backfilled.timestamp, backfilled.value, None)
                .is_ok()
        );

        assert_eq!(series.total_samples, before + 1);
        assert_eq!(
            series.chunks[0]
                .iter()
                .find(|s| s.timestamp == backfilled.timestamp),
            Some(backfilled),
        );
    }

    /// The server's own `LAZYFREE_THRESHOLD`. Anything at or below this is freed inline; above
    /// it, the value is handed to a background thread (`lazyfree.c`).
    const LAZYFREE_THRESHOLD: usize = 64;

    /// A series big enough to be worth a thread hop must report enough effort to get one.
    ///
    /// The callback used to be unregistered, which the server reads as an effort of 1 -- so a
    /// multi-million-sample series was always freed on the main thread and `UNLINK` and the
    /// `lazyfree-lazy-*` settings did nothing for this type.
    #[test]
    fn test_free_effort_crosses_the_lazyfree_threshold_for_a_large_series() {
        let mut series = TimeSeries::with_options(TimeSeriesOptions {
            chunk_size: Some(1024),
            ..Default::default()
        })
        .unwrap();
        for i in 0..200_000i64 {
            series.add(1_600_000_000_000 + i * 1000, i as f64 * 1.37, None);
        }

        assert!(
            series.chunks.len() > LAZYFREE_THRESHOLD,
            "series only has {} chunks; the threshold is not being exercised",
            series.chunks.len()
        );
        assert!(
            series.free_effort() > LAZYFREE_THRESHOLD,
            "a {}-chunk series reports an effort of {}, at or below the threshold of \
             {LAZYFREE_THRESHOLD}: it would still be freed on the main thread",
            series.chunks.len(),
            series.free_effort(),
        );
    }

    /// The converse: a small series must stay inline. Handing every value to the bio thread is
    /// slower than freeing a couple of allocations here, which is the whole reason the server
    /// has a threshold rather than always deferring.
    #[test]
    fn test_free_effort_keeps_a_small_series_inline() {
        let mut series = create_test_series();
        for i in 0..10i64 {
            series.add(1_600_000_000_000 + i * 1000, i as f64, None);
        }
        assert!(
            series.free_effort() <= LAZYFREE_THRESHOLD,
            "a 10-sample series reports an effort of {}",
            series.free_effort()
        );
    }

    /// Effort tracks the allocation count, so it has to grow with the chunks.
    #[test]
    fn test_free_effort_grows_with_the_series() {
        let build = |samples: i64| {
            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_size: Some(1024),
                ..Default::default()
            })
            .unwrap();
            for i in 0..samples {
                series.add(1_600_000_000_000 + i * 1000, i as f64 * 1.37, None);
            }
            series
        };

        let small = build(5_000);
        let large = build(100_000);
        assert!(large.chunks.len() > small.chunks.len());
        assert!(
            large.free_effort() > small.free_effort(),
            "{} chunks reports {} effort, {} chunks reports {}",
            large.chunks.len(),
            large.free_effort(),
            small.chunks.len(),
            small.free_effort(),
        );
    }
    /// A series with `retention_ms` fed one sample per millisecond through the write path.
    fn retained_series(encoding: ChunkEncoding, retention_ms: u64) -> TimeSeries {
        let mut ts = TimeSeries::new();
        ts.chunk_encoding = encoding;
        ts.retention = Duration::from_millis(retention_ms);
        ts
    }

    #[test]
    fn test_lazy_trim_bounds_the_expired_prefix() {
        for encoding in [
            ChunkEncoding::Chimp,
            ChunkEncoding::Gorilla,
            ChunkEncoding::Uncompressed,
        ] {
            let mut ts = retained_series(encoding, 1_000);
            let mut saw_lazy_prefix = false;
            for i in 0..20_000 {
                assert!(ts.add(i, i as f64, None).is_ok());

                let floor = ts.get_min_timestamp();
                // Whole expired chunks never survive an add; only the head chunk may hold
                // expired samples, and then less than a quarter of its time span.
                assert!(
                    ts.chunks
                        .iter()
                        .skip(1)
                        .all(|c| c.first_timestamp() >= floor)
                );
                let head = &ts.chunks[0];
                if head.first_timestamp() < floor {
                    assert!(
                        head.is_compressed(),
                        "{encoding:?}: uncompressed trims eagerly"
                    );
                    let span = head.last_timestamp() - head.first_timestamp();
                    assert!(
                        (floor - head.first_timestamp()) * 4 < span,
                        "{encoding:?} at {i}"
                    );
                    saw_lazy_prefix = true;
                }
            }
            assert_eq!(saw_lazy_prefix, encoding != ChunkEncoding::Uncompressed);
        }
    }

    #[test]
    fn test_untrimmed_expired_samples_are_invisible() {
        for encoding in [ChunkEncoding::Chimp, ChunkEncoding::Gorilla] {
            let mut ts = retained_series(encoding, 1_000);
            let mut i = 0;
            // Stop at a point where the head chunk still holds an expired prefix.
            while i < 3_000 || ts.chunks[0].first_timestamp() >= ts.get_min_timestamp() {
                ts.add(i, i as f64, None);
                i += 1;
            }
            let floor = ts.get_min_timestamp();
            let last = ts.last_timestamp();
            let live = (last - floor + 1) as usize;
            assert!(
                ts.total_samples > live,
                "{encoding:?}: the prefix is still stored"
            );

            assert_eq!(ts.visible_total_samples(), live);
            assert_eq!(ts.visible_first_timestamp(), floor);
            assert_eq!(ts.iter().count(), live);
            assert_eq!(ts.iter().next().map(|s| s.timestamp), Some(floor));
            assert_eq!(ts.get_range(0, last).unwrap().len(), live);
            // FILTER_BY_TS cannot reach below the floor either.
            let filtered = RangeOptions {
                date_range: TimestampRange::from_timestamps(0, last).unwrap(),
                timestamp_filter: Some(vec![0, floor]),
                ..Default::default()
            };
            let hits: Vec<Timestamp> = create_range_iterator(&ts, &filtered, None, false)
                .map(|s| s.timestamp)
                .collect();
            assert_eq!(hits, [floor], "{encoding:?}");
            assert!(!ts.has_samples_in_range(0, floor - 1));
        }
    }

    #[test]
    fn test_delete_does_not_resurrect_untrimmed_samples() {
        let mut ts = retained_series(ChunkEncoding::Chimp, 1_000);
        let mut i = 0;
        while i < 3_000 || ts.chunks[0].first_timestamp() >= ts.get_min_timestamp() {
            ts.add(i, i as f64, None);
            i += 1;
        }
        let floor = ts.get_min_timestamp();
        let last = ts.last_timestamp();

        // Dropping the newer half pulls the floor back by 500ms. Expired samples from that
        // stretch must not come back into view, and must not be counted as deleted.
        let deleted = ts.remove_range(floor + 500, last).unwrap();
        assert_eq!(deleted, (last - floor - 500 + 1) as usize);
        assert_eq!(ts.iter().next().map(|s| s.timestamp), Some(floor));
        assert_eq!(ts.first_timestamp, floor);
        assert_eq!(ts.total_samples, 500);
        assert_eq!(ts.visible_total_samples(), 500);

        // A delete wholly below the floor removes nothing.
        assert_eq!(ts.remove_range(0, floor - 1).unwrap(), 0);
    }

    #[test]
    fn test_add_reporting_insert_counts_before_the_retention_trim() {
        // With uncompressed chunks every append past the window trims one sample, so the
        // series' size is flat and only the pre-trim count shows the insert.
        let mut ts = retained_series(ChunkEncoding::Uncompressed, 100);
        for i in 0..1_000 {
            let (result, inserted) = ts.add_reporting_insert(i, i as f64, None);
            assert!(result.is_ok() && inserted, "append at {i}");
        }
        let (result, inserted) = ts.add_reporting_insert(999, 1.0, Some(DuplicatePolicy::KeepLast));
        assert!(
            result.is_ok() && !inserted,
            "an update in place inserts nothing"
        );
    }

    /// A compressed series whose sealed head chunk holds an untrimmed expired prefix, a fifth
    /// of its span: under the quarter at which the write path re-encodes it. Samples sit on
    /// even timestamps, so odd ones are free for out-of-order inserts. Returns the series and
    /// the first odd timestamp inside the retention window.
    fn series_with_lazy_expired_head() -> (TimeSeries, Timestamp) {
        let mut ts = retained_series(ChunkEncoding::Chimp, 0);
        let mut i = 0;
        while ts.chunks.len() < 2 {
            ts.add(i, i as f64, None);
            i += 2;
        }
        // Retention is set only now, so no write has trimmed against it yet.
        let (first, last) = (
            ts.chunks[0].first_timestamp(),
            ts.chunks[0].last_timestamp(),
        );
        let floor = first + (last - first) / 5;
        ts.retention = Duration::from_millis((ts.last_timestamp() - floor) as u64);
        assert_eq!(ts.get_min_timestamp(), floor);
        (ts, floor | 1)
    }

    /// Out-of-order inserts into the head chunk until it splits; returns whether each insert
    /// was reported, the last one being the one that took the split path.
    fn insert_until_head_splits(
        ts: &mut TimeSeries,
        mut next: Timestamp,
        mut insert: impl FnMut(&mut TimeSeries, Timestamp) -> bool,
    ) -> Vec<bool> {
        let chunk_count = ts.chunks.len();
        let mut reported = Vec::new();
        while ts.chunks.len() == chunk_count {
            assert!(
                next < ts.chunks[0].last_timestamp(),
                "head chunk never split"
            );
            reported.push(insert(ts, next));
            next += 2;
        }
        reported
    }

    #[test]
    fn test_add_reporting_insert_through_a_chunk_split() {
        // The split path used to run the lazy trim before counting its own insert. Splitting
        // halves the head chunk's span, which makes its expired prefix due, so the trim
        // dropped more samples than the insert added and the insert went unreported.
        let (mut ts, next) = series_with_lazy_expired_head();
        let reported = insert_until_head_splits(&mut ts, next, |ts, t| {
            let (result, inserted) = ts.add_reporting_insert(t, 0.5, None);
            assert!(result.is_ok(), "insert at {t}");
            inserted
        });
        assert!(reported.len() > 1);
        assert_eq!(reported.iter().position(|&r| !r), None, "unreported insert");
        assert_eq!(ts.iter().count(), ts.visible_total_samples());
    }

    #[test]
    fn test_deferred_add_through_a_chunk_split_defers_the_trim() {
        // TS.MADD detects inserts by comparing sample counts across the batch, which only holds
        // if nothing inside the batch trims. The split path was the one place that did.
        let (mut ts, next) = series_with_lazy_expired_head();
        let reported = insert_until_head_splits(&mut ts, next, |ts, t| {
            let before = ts.total_samples;
            assert!(
                ts.add_deferring_retention(t, 0.5, None).is_ok(),
                "insert at {t}"
            );
            ts.total_samples == before + 1
        });
        assert_eq!(reported.iter().position(|&r| !r), None, "unreported insert");
        let floor = ts.get_min_timestamp();
        assert!(ts.chunks[0].first_timestamp() < floor, "trim was deferred");

        ts.apply_retention();
        assert!(ts.chunks[0].first_timestamp() >= floor);
        assert_eq!(ts.iter().count(), ts.visible_total_samples());
    }

    /// A series with retention, filled at 1 ms so the write path leaves an expired prefix
    /// in the head chunk, next to a copy of it whose expired samples were all trimmed — the
    /// same data as a node whose trim cron has run and one whose cron has not.
    fn lazily_and_fully_trimmed(encoding: ChunkEncoding) -> (TimeSeries, TimeSeries) {
        let options = TimeSeriesOptions {
            chunk_encoding: encoding,
            retention: Some(Duration::from_millis(100)),
            ..Default::default()
        };
        let mut lazy = TimeSeries::with_options(options).unwrap();
        for ts in 1..=200 {
            assert!(lazy.add(ts, ts as f64, None).is_ok());
        }
        let mut trimmed = lazy.clone();
        trimmed.trim().unwrap();
        (lazy, trimmed)
    }

    #[test]
    fn widening_retention_does_not_resurrect_expired_samples() {
        for encoding in [
            ChunkEncoding::Chimp,
            ChunkEncoding::Gorilla,
            ChunkEncoding::Uncompressed,
        ] {
            for widened in [Duration::ZERO, Duration::from_millis(10_000)] {
                let (mut lazy, mut trimmed) = lazily_and_fully_trimmed(encoding);
                let visible = lazy.get_range(0, Timestamp::MAX).unwrap();
                assert_eq!(visible.len(), 101, "{encoding:?}");

                lazy.set_retention(widened).unwrap();
                trimmed.set_retention(widened).unwrap();

                let context = format!("{encoding:?}, retention -> {widened:?}");
                assert_eq!(
                    lazy.get_range(0, Timestamp::MAX).unwrap(),
                    visible,
                    "{context}"
                );
                assert_eq!(
                    trimmed.get_range(0, Timestamp::MAX).unwrap(),
                    visible,
                    "{context}"
                );
                assert_eq!(lazy.visible_total_samples(), 101, "{context}");
                assert_eq!(lazy.visible_first_timestamp(), 100, "{context}");
            }
        }
    }

    #[test]
    fn narrowing_retention_hides_samples_outside_the_new_window() {
        let (mut lazy, _) = lazily_and_fully_trimmed(ChunkEncoding::Chimp);
        lazy.set_retention(Duration::from_millis(10)).unwrap();
        let range = lazy.get_range(0, Timestamp::MAX).unwrap();
        assert_eq!(range.len(), 11);
        assert_eq!(range[0].timestamp, 190);
        assert_eq!(lazy.visible_total_samples(), 11);
    }

    fn gorilla_chunk(range: std::ops::RangeInclusive<i64>) -> TimeSeriesChunk {
        let mut chunk = TimeSeriesChunk::new(ChunkEncoding::Gorilla, 4096);
        for ts in range {
            chunk
                .add_sample(&Sample::new(ts, ts as f64 * 0.37))
                .unwrap();
        }
        chunk
    }

    /// A chunk whose stream no longer decodes: it claims more samples than it holds.
    fn undecodable_gorilla_chunk(range: std::ops::RangeInclusive<i64>) -> TimeSeriesChunk {
        let mut chunk = gorilla_chunk(range);
        let TimeSeriesChunk::Gorilla(gorilla) = &mut chunk else {
            unreachable!()
        };
        let half = gorilla.encoder.buf().len() / 2;
        gorilla.encoder.truncate_stream_for_test(half);
        chunk
    }

    fn gorilla_series(chunks: Vec<TimeSeriesChunk>, retention_ms: u64) -> TimeSeries {
        let mut series = TimeSeries::new();
        series.chunk_encoding = ChunkEncoding::Gorilla;
        series.chunks = chunks;
        series.update_state_from_chunks();
        series.retention = Duration::from_millis(retention_ms);
        series
    }

    /// A wholly expired chunk (1..=50) and an undecodable boundary chunk (51..=150), under a
    /// retention window whose floor (100) falls inside it.
    fn series_with_undecodable_boundary_chunk() -> TimeSeries {
        gorilla_series(
            vec![gorilla_chunk(1..=50), undecodable_gorilla_chunk(51..=150)],
            50,
        )
    }

    /// A removal that fails on one chunk has already cleared the chunks before it. They must
    /// still be dropped, with the metadata counted from what is left: an empty chunk left in
    /// place reports timestamps of 0 and misdirects the binary chunk search.
    #[test]
    fn failed_remove_range_drops_the_chunks_it_cleared() {
        // 20 chunks of 10 samples, enough for the binary search; the second one undecodable.
        let chunks = (0..20)
            .map(|i| {
                let range = i * 10 + 1..=i * 10 + 10;
                if i == 1 {
                    undecodable_gorilla_chunk(range)
                } else {
                    gorilla_chunk(range)
                }
            })
            .collect();
        let mut series = gorilla_series(chunks, 0);

        // Clears the first chunk, then fails on the second.
        assert!(series.remove_range(1, 15).is_err());

        assert_eq!(series.chunks.len(), 19);
        assert!(series.chunks.iter().all(|chunk| !chunk.is_empty()));
        assert_eq!(series.total_samples, 190);
        assert_eq!(series.first_timestamp, 11);
        let window: Vec<i64> = series.range_iter(151, 160).map(|s| s.timestamp).collect();
        assert_eq!(window, (151..=160).collect::<Vec<_>>());
    }

    #[test]
    fn failed_boundary_trim_still_accounts_for_the_dropped_chunks() {
        let mut series = series_with_undecodable_boundary_chunk();
        assert!(series.trim().is_err());

        assert_eq!(series.chunks.len(), 1);
        assert_eq!(series.total_samples, 100);
        assert_eq!(series.first_timestamp, 51);
    }

    #[test]
    fn set_retention_fails_and_keeps_the_window_when_the_trim_fails() {
        let mut series = series_with_undecodable_boundary_chunk();
        assert!(series.set_retention(Duration::ZERO).is_err());
        assert_eq!(series.retention, Duration::from_millis(50));
    }

    /// Narrowing only raises the floor, so nothing expired can reappear and the old window
    /// need not be trimmed first. Here that trim would fail on the undecodable chunk
    /// (1..=100, partly expired under the old floor of 50) that the new floor of 150 drops
    /// whole, without decoding it.
    #[test]
    fn narrowing_retention_drops_an_undecodable_chunk_it_wholly_expires() {
        let mut series = gorilla_series(
            vec![undecodable_gorilla_chunk(1..=100), gorilla_chunk(101..=200)],
            150,
        );
        series.set_retention(Duration::from_millis(50)).unwrap();

        assert_eq!(series.retention, Duration::from_millis(50));
        assert_eq!(series.chunks.len(), 1);
        let range = series.get_range(0, Timestamp::MAX).unwrap();
        assert_eq!(range.len(), 51);
        assert_eq!(range[0].timestamp, 150);
        assert_eq!(series.visible_total_samples(), 51);
    }

    /// What the retention trim acts on: a stored sample older than the series' floor. A series
    /// without retention, an empty one, or one already trimmed has none, so the trim leaves it
    /// alone (and need not open it for writing).
    #[test]
    fn has_expired_samples_is_what_the_trim_would_drop() {
        let mut series = TimeSeries::with_options(TimeSeriesOptions {
            retention: Some(Duration::from_millis(1000)),
            ..Default::default()
        })
        .unwrap();
        assert!(!series.has_expired_samples(), "empty");
        for ts in (0..5000).step_by(10) {
            assert!(series.add_deferring_retention(ts, 1.0, None).is_ok());
        }
        assert!(
            series.has_expired_samples(),
            "untrimmed samples below the floor"
        );
        series.trim().unwrap();
        assert!(!series.has_expired_samples(), "trimmed");

        let mut plain = TimeSeries::new();
        for ts in (0..5000).step_by(10) {
            assert!(plain.add_deferring_retention(ts, 1.0, None).is_ok());
        }
        assert!(!plain.has_expired_samples(), "no retention");
    }

    /// A Chimp series of `chunks` or more chunks, filled from a generator.
    fn multi_chunk_series(chunks: usize) -> TimeSeries {
        let mut series = TimeSeries::with_options(TimeSeriesOptions {
            chunk_encoding: ChunkEncoding::Chimp,
            chunk_size: Some(256),
            ..Default::default()
        })
        .unwrap();
        let data = DataGenerator::builder()
            .start(1000)
            .interval(Duration::from_millis(10))
            .algorithm(ValueWorkload::StdNorm)
            .samples(chunks * 200)
            .build()
            .generate();
        for sample in data {
            series.add(sample.timestamp, sample.value, None);
        }
        assert!(
            series.chunks.len() >= chunks,
            "{} chunks",
            series.chunks.len()
        );
        series
    }

    /// A read that cannot reserve room for a chunk's samples (a stored count no allocation
    /// holds) fails, on the one-chunk path and the parallel one. It used to answer as an empty
    /// window, which `TS.OUTLIERS` reported as a series with no data.
    #[test]
    fn test_get_range_reports_a_chunk_it_cannot_read() {
        let mut series = multi_chunk_series(3);
        let TimeSeriesChunk::Chimp(chunk) = &mut series.chunks[0] else {
            unreachable!()
        };
        *chunk.encoder.header_mut_for_test().0 = u64::MAX / 2;

        let first_chunk_end = series.chunks[0].last_timestamp();
        assert!(series.get_range(0, first_chunk_end).is_err(), "one chunk");
        assert!(series.get_range(0, i64::MAX).is_err(), "every chunk");
        // Chunks the read does not reach are not read.
        let second = series.chunks[1].first_timestamp();
        assert!(!series.get_range(second, i64::MAX).unwrap().is_empty());
    }

    /// Reads across many chunks come back in timestamp order without a re-sort: chunks are
    /// disjoint and ascending, and the pool's `collect` keeps input order.
    #[test]
    fn test_multi_chunk_reads_come_back_in_order() {
        let series = multi_chunk_series(64);
        let all: Vec<Sample> = series.iter().collect();

        assert_eq!(series.get_range(0, i64::MAX).unwrap(), all);
        let (from, to) = (all[150].timestamp, all[all.len() - 150].timestamp);
        let inner: Vec<Sample> = all
            .iter()
            .copied()
            .filter(|s| s.timestamp >= from && s.timestamp <= to)
            .collect();
        assert_eq!(series.get_range(from, to).unwrap(), inner);

        // Every third sample, so most chunks contribute and none contributes everything.
        let picked: Vec<Sample> = all.iter().copied().step_by(3).collect();
        let timestamps: Vec<Timestamp> = picked.iter().map(|s| s.timestamp).collect();
        assert_eq!(series.samples_by_timestamps(&timestamps).unwrap(), picked);
    }

    /// `Vec`'s own growth would allocate four slots of about 100 bytes for a series' first
    /// chunk, then double.
    fn assert_few_spare_chunk_slots(series: &TimeSeries) {
        let (len, capacity) = (series.chunks.len(), series.chunks.capacity());
        assert!(
            capacity - len <= len / 8,
            "{len} chunks hold {capacity} slots"
        );
    }

    #[test]
    fn appending_chunks_allocates_few_spare_slots() {
        let mut series = small_chunk_series();
        let mut ts = 0;
        while series.chunks.len() < 40 {
            ts += 10;
            assert!(series.add(ts, ts as f64, None).is_ok());
            assert_few_spare_chunk_slots(&series);
        }
    }

    /// A chunk already past its budget, as a load can leave one, is split before the insert.
    #[test]
    fn splitting_an_oversized_chunk_allocates_few_spare_slots() {
        let samples: Vec<Sample> = (1..=12).map(|i| Sample::new(i * 10, i as f64)).collect();
        let chunk = TimeSeriesChunk::Uncompressed(UncompressedChunk::new(128, &samples));
        assert!(chunk.should_split());
        let mut series = TimeSeries::from_chunks(vec![chunk]).unwrap();

        assert!(series.add(15, 1.5, None).is_ok());
        assert_eq!(series.chunks.len(), 2);
        assert_few_spare_chunk_slots(&series);
    }

    #[test]
    fn bulk_writes_allocate_few_spare_slots() {
        let samples = |range: std::ops::Range<i64>| -> Vec<Sample> {
            range.map(|i| Sample::new(i * 10, i as f64)).collect()
        };
        let mut series = small_chunk_series();

        // Into an empty series, then past its last sample, then before its first one. The last
        // batch is small: one that more than doubled the list would leave no spare slots anyway.
        for range in [1000..1100, 1100..1500, 900..1000] {
            let before = series.chunks.len();
            series.merge_samples(&samples(range), None).unwrap();
            assert!(series.chunks.len() > before + 1, "no chunks were added");
            assert_few_spare_chunk_slots(&series);
        }
        assert_eq!(series.len(), 600);
    }

    /// Sixteen-byte samples, eight to a chunk.
    fn small_chunk_series() -> TimeSeries {
        TimeSeries::with_options(TimeSeriesOptions {
            chunk_size: Some(128),
            chunk_encoding: ChunkEncoding::Uncompressed,
            ..Default::default()
        })
        .unwrap()
    }
}
