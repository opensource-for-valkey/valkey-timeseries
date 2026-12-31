#[cfg(test)]
mod tests {
    use crate::aggregators::AggregationType;
    use crate::common::constants::METRIC_NAME_LABEL;
    use crate::labels::Label;
    use crate::labels::filters::{LabelFilter, SeriesSelector};
    use crate::series::index::{
        LabelScan, PostingStat, TimeSeriesIndex, index_loaded_series, index_series_keep_id,
        next_timeseries_id,
    };
    use crate::series::time_series::TimeSeries;
    use crate::series::{CompactionRule, SeriesLink};
    use std::sync::Arc;
    use std::time::Duration;

    fn create_series_from_metric_name(prometheus_name: &str) -> TimeSeries {
        let mut ts = TimeSeries::new();
        ts.id = next_timeseries_id();
        ts.labels = prometheus_name.parse().unwrap();
        ts
    }

    #[test]
    fn test_index_time_series() {
        let index = TimeSeriesIndex::new();
        let ts = create_series_from_metric_name(r#"latency{region="us-east-1",env="qa"}"#);

        index.index_timeseries(&ts, b"time-series-1");

        assert_eq!(index.count(), 1);
        assert_eq!(index.pair_count(), 3); // __name__=latency, region=…, env=…
    }

    #[test]
    fn test_reindex_time_series() {
        let index = TimeSeriesIndex::new();
        let mut ts = create_series_from_metric_name(r#"latency{region="us-east-1",env="qa"}"#);

        index.index_timeseries(&ts, b"time-series-1");

        ts.labels.add_label("service", "web");
        ts.labels.add_label("pod", "pod-1");

        index.reindex_timeseries(&ts, b"time-series-1", b"time-series-1");

        assert_eq!(index.count(), 1);
        assert_eq!(index.pair_count(), 5); // the three above, plus service and pod
    }

    #[test]
    fn test_remove_time_series() {
        let index = TimeSeriesIndex::new();
        let ts = create_series_from_metric_name(r#"latency{region="us-east-1",env="qa"}"#);

        index.index_timeseries(&ts, b"time-series-1");
        assert_eq!(index.count(), 1);

        index.remove_timeseries(&ts);

        assert_eq!(index.count(), 0);
        assert_eq!(index.pair_count(), 0);
    }

    #[test]
    fn test_get_id_by_name_and_labels() {
        let index = TimeSeriesIndex::new();
        let ts = create_series_from_metric_name(r#"latency{region="us-east-1",env="qa"}"#);

        index.index_timeseries(&ts, b"time-series-1");

        let labels = ts
            .labels
            .iter()
            .map(|x| Label::new(x.name, x.value))
            .collect::<Vec<_>>();
        let ids: Vec<_> = index.postings_by_labels(&labels).iter().collect();
        assert_eq!(ids, [ts.id]);
    }

    #[test]
    fn test_get_cardinality_by_selectors_empty() {
        let index = TimeSeriesIndex::new();

        // When no selectors are provided, cardinality should be zero.
        let selectors: Vec<SeriesSelector> = Vec::new();
        let cardinality = index
            .get_cardinality_by_selectors(&selectors)
            .expect("call should succeed");

        assert_eq!(cardinality, 0);
    }

    #[test]
    fn test_get_cardinality_by_single_selector() {
        let index = TimeSeriesIndex::new();

        let ts = create_series_from_metric_name(r#"latency{region="us-east-1",env="qa"}"#);
        index.index_timeseries(&ts, b"time-series-1");

        // Build a selector that matches the inserted series.
        let selector = SeriesSelector::parse("region=us-east-1").unwrap();
        let selectors = vec![selector];

        let cardinality = index
            .get_cardinality_by_selectors(&selectors)
            .expect("call should succeed");

        // We inserted exactly one matching series.
        assert_eq!(cardinality, 1);
    }

    #[test]
    fn test_get_cardinality_by_multiple_selectors_and_intersection() {
        let index = TimeSeriesIndex::new();

        // Two series that share some labels but differ on at least one.
        let ts1 =
            create_series_from_metric_name(r#"latency{region="us-east-1",env="qa",service="api"}"#);
        let ts2 = create_series_from_metric_name(
            r#"latency{region="us-east-1",env="prod",service="api"}"#,
        );

        index.index_timeseries(&ts1, b"time-series-1");
        index.index_timeseries(&ts2, b"time-series-2");

        // You should construct these selectors so that:
        //   selector_env_qa matches only ts1
        //   selector_region matches both ts1 and ts2
        //
        // After AND-ing them, only ts1 should remain, so the
        // resulting cardinality must be 1.
        let selector_env_qa = SeriesSelector::parse("env=qa").unwrap();
        let selector_region = SeriesSelector::parse(r#"{region="us-east-1"}"#).unwrap();

        let selectors = vec![selector_region, selector_env_qa];

        let cardinality = index
            .get_cardinality_by_selectors(&selectors)
            .expect("call should succeed");

        assert_eq!(
            cardinality, 1,
            "intersection of selectors should yield exactly one series"
        );
    }

    #[test]
    fn test_an_index_holding_only_hidden_series_is_not_empty() {
        // Periodic cleanup drops empty indexes: this one holds a whole import in progress.
        let index = TimeSeriesIndex::new();
        assert!(index.is_empty());
        let imported = create_series_from_metric_name(r#"latency{region="imported"}"#);
        index.index_timeseries(&imported, b"{imported}1");
        index.get_postings_mut().hide_indexed_keys_in_slots(
            &range_set_blaze::RangeSetBlaze::from_iter([crate::fanout::calculate_hash_slot(
                b"{imported}1",
            )]),
        );

        assert_eq!(index.count(), 0, "no read sees it");
        assert!(!index.is_empty());

        index.remove_timeseries_for_key(&imported, b"{imported}1");
        assert!(index.is_empty(), "nothing is left to keep the index for");
    }

    #[test]
    fn test_stats_do_not_count_hidden_series() {
        let index = TimeSeriesIndex::new();
        let imported = create_series_from_metric_name(r#"latency{region="imported",env="qa"}"#);
        let local = create_series_from_metric_name(r#"latency{region="local",env="qa"}"#);
        index.index_timeseries(&imported, b"{imported}1");
        index.index_timeseries(&local, b"{local}1");
        index.get_postings_mut().hide_indexed_keys_in_slots(
            &range_set_blaze::RangeSetBlaze::from_iter([crate::fanout::calculate_hash_slot(
                b"{imported}1",
            )]),
        );

        let stats = index.stats(Some("region"), 10).unwrap();
        assert_eq!(stats.series_count, 1);
        let by_region = stats.series_count_by_focus_label_value.unwrap();
        assert_eq!(by_region.len(), 1, "{by_region:?}");
        assert_eq!(by_region[0].name, "local");
        let qa = stats
            .series_count_by_label_value_pairs
            .iter()
            .find(|stat| stat.name == "env=qa")
            .unwrap();
        assert_eq!(qa.count, 1);
    }

    #[test]
    fn term_count_keeps_stale_pairs_until_the_sweep() {
        let index = TimeSeriesIndex::new();
        let kept = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        let lost = create_series_from_metric_name(r#"latency{region="eu-west-1"}"#);
        index.index_timeseries(&kept, b"kept");
        index.index_timeseries(&lost, b"lost");
        let pairs =
            |index: &TimeSeriesIndex| index.stats(None, 10).unwrap().total_label_value_pairs;
        // __name__=latency, region=us-east-1, region=eu-west-1
        assert_eq!((index.counts(0).series, index.counts(0).terms), (2, 3));
        assert_eq!(pairs(&index), 3);

        // The key vanished without the index hearing of it: a read marks its id stale.
        index.mark_ids_as_stale(&[lost.id]);
        assert_eq!((index.counts(0).series, index.counts(0).terms), (1, 3));
        assert_eq!(
            pairs(&index),
            2,
            "LABELSTATS leaves the stale-only pair out at once"
        );

        index.with_postings_mut(&mut (), |postings, _| {
            while postings.remove_stale_ids(None, 100).is_some() {}
        });
        assert_eq!((index.counts(0).series, index.counts(0).terms), (1, 2));
        assert_eq!(pairs(&index), 2);
    }

    #[test]
    fn test_stats_empty_index() {
        let index = TimeSeriesIndex::new();

        let stats = index.stats(Some(""), 10).unwrap();

        // No series present
        assert_eq!(stats.series_count, 0);
        // No labels present (metric name isn't counted when empty)
        assert_eq!(stats.label_count, 0);
        assert_eq!(stats.total_label_value_pairs, 0);

        // All top-N vectors should be empty
        assert!(stats.series_count_by_metric_name.is_empty());
        assert!(stats.series_count_by_label_name.is_empty());
        assert!(stats.series_count_by_label_value_pairs.is_empty());

        // For empty focus label (metric name) we expect the optional vector to be Some(empty vec)
        match stats.series_count_by_focus_label_value {
            Some(v) => assert!(v.is_empty()),
            None => panic!("expected Some(vec) for focus label when empty"),
        }
    }

    #[test]
    fn test_stats_single_series_basic_counts() {
        let index = TimeSeriesIndex::new();
        let ts = create_series_from_metric_name(r#"requests_total{region="us",host="A"}"#);

        index.index_timeseries(&ts, b"time-series-1");

        let stats = index.stats(Some("region"), 10).unwrap();

        // One series indexed
        assert_eq!(stats.series_count, 1);

        // label_count includes metric name + the two other labels
        assert_eq!(stats.label_count, 3);

        // total label value pairs should include metric + two label values
        assert!(stats.total_label_value_pairs >= 2);

        // metric name counts should include our metric with count 1
        let mut found_metric = false;
        for stat in &stats.series_count_by_metric_name {
            if stat.name == "requests_total" {
                assert_eq!(stat.count, 1);
                found_metric = true;
            }
        }
        assert!(
            found_metric,
            "metric name not found in series_count_by_metric_name"
        );

        // label value pairs must include region=us and host=A
        let mut found_region = false;
        let mut found_host = false;
        for stat in &stats.series_count_by_label_value_pairs {
            if stat.name == "region=us" {
                assert_eq!(stat.count, 1);
                found_region = true;
            }
            if stat.name == "host=A" {
                assert_eq!(stat.count, 1);
                found_host = true;
            }
        }
        assert!(
            found_region && found_host,
            "expected region=us and host=A label value pairs"
        );
    }

    #[test]
    fn test_stats_multi_series_and_limit_behavior() {
        let index = TimeSeriesIndex::new();

        let s1 = create_series_from_metric_name(r#"latency{region="us",host="A"}"#);
        let s2 = create_series_from_metric_name(r#"latency{region="us",host="B"}"#);
        let s3 = create_series_from_metric_name(r#"latency{region="eu",host="A"}"#);

        index.index_timeseries(&s1, b"time-series-1");
        index.index_timeseries(&s2, b"time-series-2");
        index.index_timeseries(&s3, b"time-series-3");

        // With limit 2 we should get the top 2 metric names (by count)
        let stats_lim2 = index.stats(Some("region"), 2).unwrap();
        assert_eq!(stats_lim2.series_count, 3);

        // There should be at most 2 entries in the focus list
        match stats_lim2.series_count_by_focus_label_value {
            Some(v) => {
                assert!(v.len() <= 2);
                // ensure "us" with count 2 is present
                let mut found_us = false;
                let mut found_eu = false;
                for st in v {
                    if st.name == "us" {
                        assert_eq!(st.count, 2);
                        found_us = true;
                    }
                    if st.name == "eu" {
                        assert_eq!(st.count, 1);
                        found_eu = true;
                    }
                }
                assert!(
                    found_us && found_eu,
                    "expected both 'us' and 'eu' in top-2 region results"
                );
            }
            None => panic!("expected Some(vec) for focus label results"),
        }

        // With limit 1 we should only get the top ("us", 2)
        let stats_lim1 = index.stats(Some("region"), 1).unwrap();
        match stats_lim1.series_count_by_focus_label_value {
            Some(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].name, "us");
                assert_eq!(v[0].count, 2);
            }
            None => panic!("expected Some(vec) for focus label results"),
        }
    }

    #[test]
    fn test_stats_missing_label_and_zero_limit() {
        let index = TimeSeriesIndex::new();

        let s1 = create_series_from_metric_name(r#"m{a="1",b="x"}"#);
        let s2 = create_series_from_metric_name(r#"m{a="2",b="y"}"#);

        index.index_timeseries(&s1, b"t1");
        index.index_timeseries(&s2, b"t2");

        // Request stats for a label that doesn't exist
        let stats_missing = index.stats(Some("does_not_exist"), 10).unwrap();
        assert_eq!(stats_missing.series_count, 2);

        // The focus vector should exist but be empty since the label is missing
        match stats_missing.series_count_by_focus_label_value {
            Some(v) => assert!(v.is_empty()),
            None => panic!("expected Some(vec) for focus label when label is missing"),
        }

        // Request with zero limit: top lists should be empty but counts preserved
        let stats_zero_limit = index.stats(Some("a"), 0).unwrap();
        assert_eq!(stats_zero_limit.series_count, 2);
        assert!(stats_zero_limit.label_count >= 1);
        assert!(stats_zero_limit.series_count_by_metric_name.is_empty());
        assert!(stats_zero_limit.series_count_by_label_name.is_empty());
        assert!(
            stats_zero_limit
                .series_count_by_label_value_pairs
                .is_empty()
        );
        match stats_zero_limit.series_count_by_focus_label_value {
            Some(v) => assert!(v.is_empty()),
            None => panic!("expected Some(vec) for focus label even when limit is zero"),
        }
    }

    #[test]
    fn test_stats_large_limit() {
        let index = TimeSeriesIndex::new();

        let s1 = create_series_from_metric_name(r#"m{region="us"}"#);
        let s2 = create_series_from_metric_name(r#"m{region="eu"}"#);

        index.index_timeseries(&s1, b"s1");
        index.index_timeseries(&s2, b"s2");

        // Very large limit - should return all items
        let stats = index.stats(Some("region"), 10000).unwrap();

        assert_eq!(stats.series_count, 2);

        match stats.series_count_by_focus_label_value {
            Some(values) => {
                assert_eq!(
                    values.len(),
                    2,
                    "should return both values despite large limit"
                );
            }
            None => panic!("expected focus label values"),
        }
    }

    #[test]
    fn test_stats_label_value_pair_counts() {
        let index = TimeSeriesIndex::new();

        let s1 = create_series_from_metric_name(r#"m{env="prod",dc="us-east"}"#);
        let s2 = create_series_from_metric_name(r#"m{env="prod",dc="us-west"}"#);
        let s3 = create_series_from_metric_name(r#"m{env="dev",dc="us-east"}"#);

        index.index_timeseries(&s1, b"s1");
        index.index_timeseries(&s2, b"s2");
        index.index_timeseries(&s3, b"s3");

        let stats = index.stats(Some(""), 10).unwrap();

        // Check that env=prod appears twice
        let env_prod = stats
            .series_count_by_label_value_pairs
            .iter()
            .find(|s| s.name == "env=prod")
            .expect("env=prod should be present");
        assert_eq!(env_prod.count, 2);

        // Check that dc=us-east appears twice
        let dc_us_east = stats
            .series_count_by_label_value_pairs
            .iter()
            .find(|s| s.name == "dc=us-east")
            .expect("dc=us-east should be present");
        assert_eq!(dc_us_east.count, 2);

        // Check that env=dev appears once
        let env_dev = stats
            .series_count_by_label_value_pairs
            .iter()
            .find(|s| s.name == "env=dev")
            .expect("env=dev should be present");
        assert_eq!(env_dev.count, 1);
    }

    #[test]
    fn test_stats_complex_multi_label_scenario() {
        let index = TimeSeriesIndex::new();

        // Complex scenario with multiple labels and different cardinalities
        let series = [
            r#"http_requests{method="GET",status="200",region="us"}"#,
            r#"http_requests{method="GET",status="404",region="us"}"#,
            r#"http_requests{method="POST",status="200",region="us"}"#,
            r#"http_requests{method="POST",status="200",region="eu"}"#,
            r#"db_queries{method="SELECT",status="200",region="us"}"#,
        ];

        for (i, prom_name) in series.iter().enumerate() {
            let ts = create_series_from_metric_name(prom_name);
            index.index_timeseries(&ts, format!("s{}", i).as_bytes());
        }

        let stats = index.stats(Some("method"), 10).unwrap();

        assert_eq!(stats.series_count, 5);

        // Verify total label value pairs
        assert!(stats.total_label_value_pairs > 0);

        // Check method focus label
        match stats.series_count_by_focus_label_value {
            Some(values) => {
                let get_count = values
                    .iter()
                    .find(|v| v.name == "GET")
                    .map(|v| v.count)
                    .unwrap_or(0);
                assert_eq!(get_count, 2, "GET method appears in 2 series");

                let post_count = values
                    .iter()
                    .find(|v| v.name == "POST")
                    .map(|v| v.count)
                    .unwrap_or(0);
                assert_eq!(post_count, 2, "POST method appears in 2 series");

                let select_count = values
                    .iter()
                    .find(|v| v.name == "SELECT")
                    .map(|v| v.count)
                    .unwrap_or(0);
                assert_eq!(select_count, 1, "SELECT method appears in 1 series");
            }
            None => panic!("expected focus label values for method"),
        }

        // Verify metric name counts
        let http_metric = stats
            .series_count_by_metric_name
            .iter()
            .find(|s| s.name == "http_requests")
            .expect("http_requests metric should be present");
        assert_eq!(http_metric.count, 4);

        let db_metric = stats
            .series_count_by_metric_name
            .iter()
            .find(|s| s.name == "db_queries")
            .expect("db_queries metric should be present");
        assert_eq!(db_metric.count, 1);
    }

    /// The index used by the `stats_filtered` tests: four `region="us"` series (three
    /// `http_requests`, one `db_queries`) plus one `region="eu"` series carrying a `tier` label
    /// that no other series has.
    fn filtered_stats_index() -> TimeSeriesIndex {
        let index = TimeSeriesIndex::new();

        let series = [
            r#"http_requests{method="GET",status="200",region="us"}"#,
            r#"http_requests{method="GET",status="404",region="us"}"#,
            r#"http_requests{method="POST",status="200",region="us"}"#,
            r#"http_requests{method="POST",status="200",region="eu",tier="edge"}"#,
            r#"db_queries{method="SELECT",status="200",region="us"}"#,
        ];

        for (i, prom_name) in series.iter().enumerate() {
            let ts = create_series_from_metric_name(prom_name);
            index.index_timeseries(&ts, format!("s{i}").as_bytes());
        }

        index
    }

    fn count_of(stats: &[PostingStat], name: &str) -> u64 {
        stats
            .iter()
            .find(|s| s.name == name)
            .map(|s| s.count)
            .unwrap_or(0)
    }

    #[test]
    fn test_stats_filtered_no_filters_matches_unfiltered() {
        let index = filtered_stats_index();

        let unfiltered = index.stats(Some("method"), 10).unwrap();
        let filtered = index
            .stats_filtered(&[], Some("method"), 10)
            .expect("call should succeed");

        assert_eq!(filtered.series_count, unfiltered.series_count);
        assert_eq!(filtered.label_count, unfiltered.label_count);
        assert_eq!(
            filtered.total_label_value_pairs,
            unfiltered.total_label_value_pairs
        );
        assert_eq!(
            filtered.series_count_by_label_value_pairs.len(),
            unfiltered.series_count_by_label_value_pairs.len()
        );
        assert_eq!(
            count_of(&filtered.series_count_by_metric_name, "http_requests"),
            4
        );
    }

    #[test]
    fn test_stats_filtered_counts_matching_series_only() {
        let index = filtered_stats_index();

        let filters = [LabelFilter::equals("region".to_string(), "us")];
        let stats = index
            .stats_filtered(&filters, Some("method"), 10)
            .expect("call should succeed");

        // Four of the five series match region="us"; the eu one drops out of every count.
        assert_eq!(stats.series_count, 4);

        assert_eq!(
            count_of(&stats.series_count_by_metric_name, "http_requests"),
            3
        );
        assert_eq!(
            count_of(&stats.series_count_by_metric_name, "db_queries"),
            1
        );

        let focus = stats
            .series_count_by_focus_label_value
            .expect("expected focus label values for method");
        assert_eq!(count_of(&focus, "GET"), 2);
        assert_eq!(
            count_of(&focus, "POST"),
            1,
            "the POST/eu series is excluded"
        );
        assert_eq!(count_of(&focus, "SELECT"), 1);

        let pairs = &stats.series_count_by_label_value_pairs;
        assert_eq!(count_of(pairs, "region=us"), 4);
        assert_eq!(count_of(pairs, "status=200"), 3);
        assert_eq!(count_of(pairs, "status=404"), 1);
        assert_eq!(
            count_of(pairs, "region=eu"),
            0,
            "region=eu has no matching series and must not be reported"
        );
    }

    #[test]
    fn test_stats_filtered_omits_labels_of_non_matching_series() {
        let index = filtered_stats_index();

        let filters = [LabelFilter::equals("region".to_string(), "us")];
        let stats = index
            .stats_filtered(&filters, Some(""), 10)
            .expect("call should succeed");

        // `tier` belongs to the eu series alone, so it contributes neither a label name, a
        // label-value pair, nor a bump to the totals.
        assert_eq!(count_of(&stats.series_count_by_label_name, "tier"), 0);
        assert_eq!(
            count_of(&stats.series_count_by_label_value_pairs, "tier=edge"),
            0
        );

        // __name__, method, status and region — but not tier.
        assert_eq!(stats.label_count, 4);
        // Two metric names, three methods, two statuses and one region.
        assert_eq!(stats.total_label_value_pairs, 8);
    }

    #[test]
    fn test_stats_filtered_no_matching_series() {
        let index = filtered_stats_index();

        let filters = [LabelFilter::equals("region".to_string(), "apac")];
        let stats = index
            .stats_filtered(&filters, Some("method"), 10)
            .expect("call should succeed");

        assert_eq!(stats.series_count, 0);
        assert_eq!(stats.label_count, 0);
        assert_eq!(stats.total_label_value_pairs, 0);
        assert!(stats.series_count_by_metric_name.is_empty());
        assert!(stats.series_count_by_label_name.is_empty());
        assert!(stats.series_count_by_label_value_pairs.is_empty());
        match stats.series_count_by_focus_label_value {
            Some(v) => assert!(v.is_empty()),
            None => panic!("expected Some(vec) for focus label when nothing matches"),
        }
    }

    #[test]
    fn test_stats_filtered_intersects_multiple_filters() {
        let index = filtered_stats_index();

        // AND-ed together: us-east series that are not 404s.
        let filters = [
            LabelFilter::equals("region".to_string(), "us"),
            LabelFilter::not_equals("status".to_string(), "404"),
        ];
        let stats = index
            .stats_filtered(&filters, Some(METRIC_NAME_LABEL), 10)
            .expect("call should succeed");

        assert_eq!(stats.series_count, 3);

        let focus = stats
            .series_count_by_focus_label_value
            .expect("expected focus label values for the metric name");
        assert_eq!(count_of(&focus, "http_requests"), 2);
        assert_eq!(count_of(&focus, "db_queries"), 1);

        assert_eq!(
            count_of(&stats.series_count_by_label_value_pairs, "status=404"),
            0
        );
    }

    /// A tombstoned id is still present in the posting lists until the background pass drains
    /// them, so the filtered path has to mask it out of both `series_count` and every
    /// intersection — otherwise a deleted series keeps inflating the report.
    #[test]
    fn test_stats_by_selectors_excludes_stale_ids() {
        let index = TimeSeriesIndex::new();

        let doomed = create_series_from_metric_name(r#"http_requests{region="us",host="a"}"#);
        let live = create_series_from_metric_name(r#"http_requests{region="us",host="b"}"#);
        index.index_timeseries(&doomed, b"s0");
        index.index_timeseries(&live, b"s1");

        let selectors = vec![SeriesSelector::parse("region=us").unwrap()];

        let before = index
            .stats_by_selectors(&selectors, Some("host"), 10, LabelScan::Inline)
            .expect("call should succeed");
        assert_eq!(before.series_count, 2);
        assert_eq!(
            count_of(&before.series_count_by_label_value_pairs, "region=us"),
            2
        );

        index.mark_id_as_stale(doomed.id);

        let after = index
            .stats_by_selectors(&selectors, Some("host"), 10, LabelScan::Inline)
            .expect("call should succeed");

        assert_eq!(
            after.series_count, 1,
            "the tombstoned series must not be counted"
        );
        assert_eq!(
            count_of(&after.series_count_by_label_value_pairs, "region=us"),
            1,
            "intersections must be taken against the stale-masked set"
        );
        assert_eq!(
            count_of(&after.series_count_by_label_value_pairs, "host=a"),
            0
        );
        assert_eq!(
            count_of(&after.series_count_by_label_value_pairs, "host=b"),
            1
        );

        // The label carried only by the tombstoned series drops out entirely.
        let focus = after
            .series_count_by_focus_label_value
            .expect("expected focus label values for host");
        assert_eq!(count_of(&focus, "a"), 0);
        assert_eq!(count_of(&focus, "b"), 1);
    }

    #[test]
    fn test_index_loaded_series_remaps_an_id_owned_by_another_key() {
        // `RESTORE b <DUMP a>` with `a` live: the copy arrives with `a`'s id.
        let index = TimeSeriesIndex::new();
        let original = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&original, b"a");

        let mut copy = original.clone();
        {
            let mut postings = index.get_postings_mut();
            index_loaded_series(&mut postings, &mut copy, b"b");
        }

        assert_ne!(copy.id, original.id, "the copy must get a fresh id");
        assert_eq!(copy.key.as_ref(), b"b");
        assert_eq!(index.count(), 2);
        let postings = index.get_postings();
        assert_eq!(
            postings.get_key_by_id(original.id).map(|k| k.as_ref()),
            Some(&b"a"[..])
        );
        assert_eq!(
            postings.get_key_by_id(copy.id).map(|k| k.as_ref()),
            Some(&b"b"[..])
        );
    }

    #[test]
    fn test_index_loaded_series_keeps_its_links_through_an_id_remap() {
        // A series migrated to another node (slot import, or a per-key `MIGRATE`) whose id a
        // different local key already owns. Its links name keys, so the remap leaves them alone.
        let index = TimeSeriesIndex::new();
        let local = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&local, b"a");

        let mut imported = create_series_from_metric_name(r#"latency{region="eu-west-1"}"#);
        imported.id = local.id;
        imported.src_series = Some(SeriesLink::from_key(b"{t}src"));
        imported.rules.push(test_rule(b"{t}dst"));
        {
            let mut postings = index.get_postings_mut();
            index_loaded_series(&mut postings, &mut imported, b"b");
        }

        assert_ne!(
            imported.id, local.id,
            "the imported series must get a fresh id"
        );
        assert_eq!(imported.src_series, Some(SeriesLink::from_key(b"{t}src")));
        assert_eq!(imported.rules.len(), 1);
        assert_eq!(imported.rules[0].dest, SeriesLink::from_key(b"{t}dst"));
        let postings = index.get_postings();
        assert_eq!(
            postings.get_key_by_id(imported.id).map(|k| k.as_ref()),
            Some(&b"b"[..])
        );
    }

    fn test_rule(dest_key: &[u8]) -> CompactionRule {
        CompactionRule {
            dest: SeriesLink::from_key(dest_key),
            aggregator: crate::aggregators::Aggregator::try_from(AggregationType::Sum).unwrap(),
            bucket_duration: 1000,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        }
    }

    /// 20 groups of 64 series with consecutive ids: each group's posting list is a run that
    /// the optimizer turns into a run container. 64, because a shorter run is smaller as an
    /// array of ids (from 44 ids the bitmap wins) and the optimizer would leave it one.
    fn index_with_run_shaped_postings() -> TimeSeriesIndex {
        let index = TimeSeriesIndex::new();
        let mut id = 1 << 32;
        for group in 0..20 {
            for member in 0..64 {
                let mut ts = create_series_from_metric_name(&format!(
                    r#"cpu{{group="g{group}",member="m{member}"}}"#
                ));
                ts.id = id;
                id += 1;
                index.index_timeseries(&ts, format!("{group}:{member}").as_bytes());
            }
        }
        index
    }

    fn group_lists_with_runs(index: &TimeSeriesIndex) -> (usize, usize) {
        let postings = index.get_postings();
        let groups: Vec<_> = postings
            .label_index
            .iter()
            .filter(|(key, _)| key.as_str().starts_with("group="))
            .map(|(_, list)| list.to_bitmap().statistics().n_run_containers > 0)
            .collect();
        (groups.iter().filter(|&&runs| runs).count(), groups.len())
    }

    #[test]
    fn test_optimize_all_reaches_every_posting_list_with_its_budget_spent() {
        let index = index_with_run_shaped_postings();
        assert!(index.optimize_all(usize::MAX, Duration::ZERO, || false));
        assert_eq!(group_lists_with_runs(&index), (20, 20));
    }

    #[test]
    fn test_optimize_all_reaches_every_posting_list() {
        let index = index_with_run_shaped_postings();
        assert_eq!(group_lists_with_runs(&index), (0, 20));

        // Far more lists than one batch.
        assert!(index.optimize_all(4, Duration::from_secs(3600), || false));

        assert_eq!(group_lists_with_runs(&index), (20, 20));
        assert!(
            index
                .get_postings()
                .all_postings
                .to_bitmap()
                .statistics()
                .n_run_containers
                > 0
        );
    }

    #[test]
    fn test_optimize_all_stops_when_asked() {
        let index = index_with_run_shaped_postings();
        let calls = std::cell::Cell::new(0);
        let stop_after_one_batch = || {
            calls.set(calls.get() + 1);
            calls.get() > 1
        };

        assert!(!index.optimize_all(4, Duration::from_secs(3600), stop_after_one_batch));

        let (optimized, total) = group_lists_with_runs(&index);
        assert!(
            optimized < total,
            "stopped after one batch, got {optimized}/{total}"
        );
    }

    /// Asserts `id` is gone from every structure of the index: the directory, `all_postings`,
    /// and the `region=us-east-1` posting list the helpers index under.
    fn assert_id_fully_retired(index: &TimeSeriesIndex, id: u64) {
        let postings = index.get_postings();
        assert!(
            postings.get_key_by_id(id).is_none(),
            "id_to_key still maps {id}"
        );
        assert!(
            !postings.all_postings.contains(id),
            "all_postings still has {id}"
        );
        assert!(
            !postings
                .postings_for_label_value("region", "us-east-1")
                .contains(id),
            "label postings still have {id}"
        );
    }

    #[test]
    fn test_index_loaded_series_retires_the_old_id_of_a_key_already_indexed() {
        // A key already indexed under the series' own id (a preloaded index, or an ASM key
        // queued twice) is re-indexed under a fresh id; the old one must not keep resolving.
        let index = TimeSeriesIndex::new();
        let mut series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&series, b"a");
        let old_id = series.id;

        {
            let mut postings = index.get_postings_mut();
            index_loaded_series(&mut postings, &mut series, b"a");
        }

        assert_ne!(series.id, old_id);
        assert_eq!(index.count(), 1);
        assert_id_fully_retired(&index, old_id);
        let postings = index.get_postings();
        assert_eq!(
            postings.get_key_by_id(series.id).map(|k| k.as_ref()),
            Some(&b"a"[..])
        );
        assert!(postings.all_postings.contains(series.id));
        assert!(
            postings
                .postings_for_label_value("region", "us-east-1")
                .contains(series.id)
        );
    }

    #[test]
    fn test_index_series_keep_id_is_a_noop_for_a_key_already_indexed() {
        // The post-load repair scan visits keys the preloaded index already holds.
        let index = TimeSeriesIndex::new();
        let mut series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&series, b"a");
        let id = series.id;

        {
            let mut postings = index.get_postings_mut();
            index_series_keep_id(&mut postings, &mut series, b"a");
        }

        assert_eq!(series.id, id);
        assert_eq!(index.count(), 1);
    }

    #[test]
    fn test_index_series_keep_id_indexes_an_unindexed_series_under_its_own_id() {
        let index = TimeSeriesIndex::new();
        let mut series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        let id = series.id;

        {
            let mut postings = index.get_postings_mut();
            index_series_keep_id(&mut postings, &mut series, b"a");
        }

        assert_eq!(series.id, id);
        let postings = index.get_postings();
        assert_eq!(
            postings.get_key_by_id(id).map(|k| k.as_ref()),
            Some(&b"a"[..])
        );
    }

    #[test]
    fn test_index_series_keep_id_resumes_the_generator_above_the_kept_id() {
        let index = TimeSeriesIndex::new();
        let mut series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        // Well above anything this process has issued: other tests mint from the same generator
        // meanwhile, but nowhere near a million ids.
        let loaded = next_timeseries_id() + 1_000_000;
        series.id = loaded;
        index_series_keep_id(&mut index.get_postings_mut(), &mut series, b"a");

        assert_eq!(series.id, loaded);
        assert!(next_timeseries_id() > loaded);
    }

    #[test]
    fn test_index_series_keep_id_gives_an_unassigned_id_a_fresh_one() {
        // A corrupt RDB can carry id 0, which means "unassigned" and must never be indexed.
        let index = TimeSeriesIndex::new();
        let mut series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        series.id = 0;

        {
            let mut postings = index.get_postings_mut();
            index_series_keep_id(&mut postings, &mut series, b"a");
        }

        assert_ne!(series.id, 0);
        let postings = index.get_postings();
        assert!(postings.get_key_by_id(0).is_none());
        assert_eq!(
            postings.get_key_by_id(series.id).map(|k| k.as_ref()),
            Some(&b"a"[..])
        );
    }

    #[test]
    fn test_index_series_keep_id_remaps_an_id_owned_by_another_key() {
        // Skipping the collision would leave `b` unqueryable; indexing it under the id would
        // merge it into `a`'s postings.
        let index = TimeSeriesIndex::new();
        let original = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&original, b"a");
        let mut copy = original.clone();

        {
            let mut postings = index.get_postings_mut();
            index_series_keep_id(&mut postings, &mut copy, b"b");
        }

        assert_ne!(copy.id, original.id);
        assert_eq!(index.count(), 2);
        let postings = index.get_postings();
        assert_eq!(
            postings.get_key_by_id(original.id).map(|k| k.as_ref()),
            Some(&b"a"[..])
        );
        assert_eq!(
            postings.get_key_by_id(copy.id).map(|k| k.as_ref()),
            Some(&b"b"[..])
        );
    }

    #[test]
    fn a_flush_empties_the_index_it_retires() {
        // The map frees a removed index only once a batch of them fills, so a flushed index must
        // not keep its contents meanwhile: a reader that pinned it before the flush sees it empty.
        // (`FLUSHALL` empties each index the same way; a unit test must not wipe every db.)
        use crate::series::index::{TIMESERIES_INDEX, clear_timeseries_index, get_db_index};
        const DB: i32 = 231;
        const OTHER: i32 = 232;

        for db in [DB, OTHER] {
            let series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
            get_db_index(db).index_timeseries(&series, b"a");
        }
        let guard = TIMESERIES_INDEX.guard();
        let retired = TIMESERIES_INDEX.get(&DB, &guard).expect("indexed");
        let generation = retired.generation();
        assert_eq!(retired.count(), 1);

        clear_timeseries_index(DB);

        assert_eq!(retired.count(), 0);
        assert_ne!(retired.generation(), generation);
        assert!(TIMESERIES_INDEX.get(&DB, &guard).is_none());
        let other = TIMESERIES_INDEX
            .get(&OTHER, &guard)
            .map(TimeSeriesIndex::count);
        assert_eq!(other, Some(1));
        drop(guard);
        clear_timeseries_index(OTHER);
    }

    #[test]
    fn a_flushed_index_is_sized_by_everything_it_frees() {
        // The flush drop goes off the main thread by the entries it frees, not by visible
        // series: hidden ones (a slot import in flight) and terms are freed all the same.
        use crate::labels::MetricName;
        use crate::series::index::postings::Postings;
        use crate::series::index::{FLUSH_DROP_INLINE_MAX_ENTRIES, frees_off_the_main_thread};
        use range_set_blaze::RangeSetBlaze;

        let series = |id: u64, labels: &[Label]| {
            let mut series = TimeSeries::new();
            series.id = id;
            series.labels = MetricName::new(labels);
            series
        };

        // Every series hidden by an import: none visible, all still to free.
        let mut importing = Postings::default();
        let total = FLUSH_DROP_INLINE_MAX_ENTRIES as u64;
        for id in 1..=total {
            let key = format!("{{imp}}{id}");
            importing.index_timeseries(&series(id, &[Label::new("job", "web")]), key.as_bytes());
        }
        let slot = crate::fanout::calculate_hash_slot(b"{imp}");
        let slots = RangeSetBlaze::from_iter([slot..=slot]);
        assert_eq!(importing.hide_indexed_keys_in_slots(&slots), total);
        assert_eq!(importing.count(), 0);
        assert!(frees_off_the_main_thread(&[importing]));

        // Few series, many terms.
        let mut labelled = Postings::default();
        for id in 1..=100u64 {
            let labels: Vec<Label> = (0..100)
                .map(|l| Label::new(&format!("l{l}"), &format!("s{id}")))
                .collect();
            labelled.index_timeseries(&series(id, &labels), format!("k{id}").as_bytes());
        }
        assert_eq!(labelled.count(), 100);
        assert!(frees_off_the_main_thread(&[labelled]));

        let mut small = Postings::default();
        small.index_timeseries(&series(1, &[Label::new("job", "web")]), b"k1");
        assert!(!frees_off_the_main_thread(&[small]));
    }

    #[test]
    // The task tests clear the whole index map.
    #[serial_test::serial]
    fn a_read_of_a_db_without_an_index_creates_none() {
        use crate::series::index::{
            EMPTY_INDEX, TIMESERIES_INDEX, clear_timeseries_index, get_db_index, read_db_index,
        };
        // Database numbers no other test touches: the index map is process-global.
        const DB: i32 = 0x2e_01;

        let read = read_db_index(DB);
        assert_eq!(read.count(), 0);
        assert!(read.is_shared_empty());
        assert!(read.get_label_names().is_empty());
        // Stale marking is a repair; on the shared empty index there is nothing to repair.
        assert_eq!(read.mark_ids_as_stale(&[1, 2]), 0);
        read.mark_id_as_stale(3);
        assert!(TIMESERIES_INDEX.pin().get(&DB).is_none());
        assert_eq!(EMPTY_INDEX.count(), 0);

        // Once the database has an index, the same guard reads it.
        let series = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        get_db_index(DB).index_timeseries(&series, b"a");
        assert_eq!(read.count(), 1);
        assert!(!read.is_shared_empty());
        drop(read);
        clear_timeseries_index(DB);
    }

    #[test]
    #[should_panic(expected = "shared empty index")]
    fn mutable_postings_of_a_read_guard_panic_in_every_build() {
        use crate::series::index::read_db_index;
        const DB: i32 = 0x2e_05;
        drop(read_db_index(DB).get_postings_mut());
    }

    #[test]
    #[should_panic(expected = "shared empty index")]
    fn a_postings_closure_on_a_read_guard_panics_in_every_build() {
        use crate::series::index::read_db_index;
        const DB: i32 = 0x2e_06;
        read_db_index(DB).with_postings_mut(&mut (), |_, _| ());
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "shared empty index")]
    fn a_write_through_a_read_guard_panics_in_debug_builds() {
        use crate::series::index::read_db_index;
        const DB: i32 = 0x2e_02;
        let series = create_series_from_metric_name(r#"latency{region="us-west-1"}"#);
        read_db_index(DB).index_timeseries(&series, b"a");
    }

    #[test]
    // The task tests clear the whole index map.
    #[serial_test::serial]
    fn a_plan_of_an_unindexed_db_survives_the_db_gaining_an_index() {
        use crate::series::index::{
            SeriesCursor, SeriesSelection, clear_timeseries_index, ensure_generation, get_db_index,
        };
        const DB: i32 = 0x2e_03;
        const SWAPPED: i32 = 0x2e_04;

        let plan = SeriesCursor::plan(DB, SeriesSelection::All, None).unwrap();
        let generation = plan.generation();
        let series = create_series_from_metric_name(r#"latency{region="eu-west-1"}"#);
        get_db_index(DB).index_timeseries(&series, b"a");
        // The plan holds no ids, so the index created since cannot mix into it.
        assert!(ensure_generation(DB, generation).is_ok());

        // A plan of a real index still fails once a swap moves another db's postings in.
        let generation = get_db_index(DB).generation();
        get_db_index(DB).swap(&get_db_index(SWAPPED));
        assert!(ensure_generation(DB, generation).is_err());
        clear_timeseries_index(DB);
        clear_timeseries_index(SWAPPED);
    }

    fn totals_fixture() -> TimeSeriesIndex {
        let index = TimeSeriesIndex::new();
        for (i, name) in [
            r#"latency{region="us",host="A"}"#,
            r#"latency{region="us",host="B"}"#,
            r#"latency{region="eu",host="A"}"#,
        ]
        .into_iter()
        .enumerate()
        {
            let series = create_series_from_metric_name(name);
            index.index_timeseries(&series, format!("time-series-{i}").as_bytes());
        }
        index
    }

    #[test]
    fn label_totals_agree_with_stats() {
        let index = totals_fixture();
        let stats = index
            .stats_by_selectors(&[], None, usize::MAX, LabelScan::Inline)
            .unwrap();
        let totals = index
            .label_totals_by_selectors(&[], true, LabelScan::Inline)
            .unwrap();
        assert_eq!(totals.series_count, stats.series_count);
        assert_eq!(totals.label_names.len(), stats.label_count);
        assert_eq!(totals.pair_count as usize, stats.total_label_value_pairs);
        assert_eq!(
            totals.pairs.unwrap().estimate().round() as u64,
            totals.pair_count
        );
        assert!(
            index
                .label_totals_by_selectors(&[], false, LabelScan::Inline)
                .unwrap()
                .pairs
                .is_none()
        );
    }

    #[test]
    fn label_totals_of_a_filter_matching_nothing_are_zero() {
        let index = totals_fixture();
        let selectors = [SeriesSelector::parse(r#"latency{region="nowhere"}"#).unwrap()];
        let totals = index
            .label_totals_by_selectors(&selectors, true, LabelScan::Inline)
            .unwrap();
        assert_eq!((totals.series_count, totals.pair_count), (0, 0));
        assert!(totals.label_names.is_empty());
        assert!(totals.pairs.unwrap().is_empty());
    }

    /// A scan that finishes in one batch is answered, however late: only a read with batches
    /// still to come is abandoned.
    #[test]
    fn a_finished_label_scan_is_answered_after_expiry() {
        let index = TimeSeriesIndex::new();
        for i in 0..3 {
            let series = create_series_from_metric_name(&format!(r#"up{{host="h{i}"}}"#));
            index.index_timeseries(&series, format!("series-{i}").as_bytes());
        }
        let census = index
            .label_census_by_selectors(&[], LabelScan::Background(&|| true))
            .unwrap();
        assert_eq!(census.series_count, 3);
        let totals = index
            .label_totals_by_selectors(&[], false, LabelScan::Background(&|| true))
            .unwrap();
        assert_eq!(totals.pair_count, 4);
    }

    #[test]
    fn label_totals_sketch_of_51_pairs_is_near_exact() {
        let index = TimeSeriesIndex::new();
        for i in 0..50 {
            let series = create_series_from_metric_name(&format!(r#"up{{host="h{i}"}}"#));
            index.index_timeseries(&series, format!("series-{i}").as_bytes());
        }
        let totals = index
            .label_totals_by_selectors(&[], true, LabelScan::Inline)
            .unwrap();
        assert_eq!(totals.pair_count, 51);
        assert_eq!(totals.label_names, ["__name__", "host"]);
        let estimate = totals.pairs.unwrap().estimate();
        assert!((estimate - 51.0).abs() <= 1.0, "estimate {estimate}");
    }

    // --- One key allocation per series, shared with the directory ---------------------------

    /// Whether `series` and its directory entry hold the very same allocation.
    fn shares_key(index: &TimeSeriesIndex, series: &TimeSeries) -> bool {
        index
            .get_postings()
            .get_key_by_id(series.id)
            .is_some_and(|owner| Arc::ptr_eq(owner, &series.key))
    }

    #[test]
    fn creation_shares_the_series_key_with_the_directory() {
        let index = TimeSeriesIndex::new();
        let mut ts = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        ts.key = b"k1"[..].into();
        index.index_timeseries(&ts, b"k1");

        assert!(shares_key(&index, &ts));
        assert_eq!(Arc::strong_count(&ts.key), 2, "series + directory, no copy");
    }

    #[test]
    fn indexing_under_another_name_copies_it() {
        // A caller that has not named the series yet (tests, mostly) still gets an entry.
        let index = TimeSeriesIndex::new();
        let ts = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&ts, b"k1");

        assert!(!shares_key(&index, &ts));
        assert_eq!(
            index
                .get_postings()
                .get_key_by_id(ts.id)
                .map(|k| k.as_ref()),
            Some(&b"k1"[..])
        );
    }

    #[test]
    fn rename_shares_the_new_name_and_drops_the_old() {
        let index = TimeSeriesIndex::new();
        let mut ts = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        ts.key = b"old"[..].into();
        index.index_timeseries(&ts, b"old");
        let old = Arc::downgrade(&ts.key);

        // What the `rename_to` handler does.
        ts.key = b"new"[..].into();
        index.reindex_timeseries(&ts, b"old", b"new");

        assert!(shares_key(&index, &ts));
        assert_eq!(ts.key.as_ref(), b"new");
        assert!(
            old.upgrade().is_none(),
            "the old name is freed, not kept by the index"
        );
        assert_eq!(index.count(), 1);
    }

    #[test]
    fn a_copied_or_restored_series_shares_its_own_name() {
        // COPY / RESTORE / MOVE / an import all index through `index_loaded_series`.
        let index = TimeSeriesIndex::new();
        let mut original = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        original.key = b"a"[..].into();
        index.index_timeseries(&original, b"a");

        // The type's `copy` callback clones the value and names it after the destination.
        let mut copy = original.clone();
        copy.key = b"b"[..].into();
        // A payload restored under a name it was not saved under arrives with the old one.
        let mut restored = original.clone();
        {
            let mut postings = index.get_postings_mut();
            index_loaded_series(&mut postings, &mut copy, b"b");
            index_loaded_series(&mut postings, &mut restored, b"c");
        }

        assert!(shares_key(&index, &original), "the source keeps its own");
        assert!(shares_key(&index, &copy));
        assert!(shares_key(&index, &restored));
        assert_eq!(restored.key.as_ref(), b"c");
        assert!(!Arc::ptr_eq(&original.key, &copy.key));
        assert_eq!(Arc::strong_count(&original.key), 2);
    }

    #[test]
    fn a_loaded_series_adopts_the_preloaded_entry() {
        // The aux payload filled the directory before the key loaded: same id, same name, but
        // the directory's own allocation.
        let index = TimeSeriesIndex::new();
        let mut ts = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        index.index_timeseries(&ts, b"k1");
        ts.key = b"k1"[..].into();
        assert!(
            !shares_key(&index, &ts),
            "two copies of the name before adoption"
        );

        {
            let mut postings = index.get_postings_mut();
            index_series_keep_id(&mut postings, &mut ts, b"k1");
        }

        assert!(shares_key(&index, &ts));
        assert_eq!(Arc::strong_count(&ts.key), 2);
    }

    #[test]
    fn an_id_collision_still_gets_a_fresh_id_and_shares_nothing_with_the_owner() {
        let index = TimeSeriesIndex::new();
        let mut owner = create_series_from_metric_name(r#"latency{region="us-east-1"}"#);
        owner.key = b"a"[..].into();
        index.index_timeseries(&owner, b"a");

        // Another key carrying the owner's id (`RESTORE b <DUMP a>`, a corrupt stream).
        let mut other = owner.clone();
        other.key = b"b"[..].into();
        {
            let mut postings = index.get_postings_mut();
            index_series_keep_id(&mut postings, &mut other, b"b");
        }

        assert_ne!(other.id, owner.id, "collision recovery: a fresh id");
        assert!(shares_key(&index, &owner));
        assert!(shares_key(&index, &other));
        assert!(!Arc::ptr_eq(&owner.key, &other.key));
    }
}
