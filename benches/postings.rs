//! Postings-index lookups: selector planning and the series-create uniqueness check.
//!
//! The cases are chosen around whether the result can borrow a stored posting list or must
//! build one, and whether a short list (a sorted array of ids) stays one through the query, so
//! a regression in either direction shows up as a size-dependent cost.
//! Results are read through `get_postings()` rather than `TimeSeriesIndex::postings_for_selector`,
//! which always copies.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use std::time::Duration;
use valkey_timeseries::Label;
use valkey_timeseries::MetricName;
use valkey_timeseries::series::TimeSeries;
use valkey_timeseries::series::index::{PostingList, PostingsBitmap, TimeSeriesIndex};
use valkey_timeseries::tests::selectors::parse_selector;

const FLEET_SIZES: [u64; 3] = [10_000, 100_000, 1_000_000];

/// Labels of series `id`: `__name__` covers 90 % of the fleet, `host` is unique, `job` has a
/// single value, `env` two and `region` four.
fn fleet_labels(id: u64) -> [(String, String); 5] {
    let name = if id.is_multiple_of(10) { "mem" } else { "cpu" };
    let env = if id.is_multiple_of(2) { "dev" } else { "prod" };
    [
        ("__name__".into(), name.into()),
        ("host".into(), format!("h{id}")),
        ("job".into(), "api".into()),
        ("env".into(), env.into()),
        ("region".into(), format!("r{}", id % 4)),
    ]
}

fn metric_name(pairs: &[(String, String)]) -> MetricName {
    MetricName::from_pairs(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str())))
}

/// Labels as the series-create path builds them for the uniqueness check.
fn query_labels(pairs: &[(String, String)]) -> Vec<Label> {
    metric_name(pairs).to_label_vec()
}

fn build_index(size: u64) -> TimeSeriesIndex {
    let index = TimeSeriesIndex::new();
    for id in 1..=size {
        let labels = fleet_labels(id);
        let mut ts = TimeSeries::new();
        ts.id = id;
        ts.labels = metric_name(&labels);
        index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
    }
    index
}

/// (case id, selector, exact share of the fleet matched, as a numerator over 20)
const SELECTOR_CASES: &[(&str, &str, u64)] = &[
    // single-valued label: one key's bitmap
    ("label_present_one_value", r#"{job!=""}"#, 20),
    ("regex_one_value", r#"{job=~"a.*"}"#, 20),
    // literal list where only one alternative exists on the shard
    ("list_one_present", r#"{env=~"prod|staging"}"#, 10),
    // intersecting set minus a value that does not exist
    ("eq_minus_absent", r#"{__name__="cpu", env!="staging"}"#, 18),
    // intersecting set minus a value that does exist: must materialise (odd ids are all `cpu`)
    ("eq_minus_present", r#"{__name__="cpu", env!="dev"}"#, 10),
    // OR where only one branch matches anything
    (
        "or_one_branch",
        r#"{__name__="cpu" or __name__="nope"}"#,
        18,
    ),
    // control: several keys unioned, owned before and after
    ("list_two_present", r#"{region=~"r0|r1"}"#, 10),
    // control: two intersecting sets
    ("eq_and_eq", r#"{__name__="cpu", env="prod"}"#, 10),
    // owned union as the smallest set of an intersection: narrowed in place
    ("list_and_eq", r#"{region=~"r0|r1", job="api"}"#, 10),
];

fn bench_selectors(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_selector");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in FLEET_SIZES {
        let index = build_index(size);
        for &(case, text, twentieths) in SELECTOR_CASES {
            let selector = parse_selector(text);
            let postings = index.get_postings();
            let matched = postings
                .postings_for_selector(&selector)
                .unwrap()
                .cardinality();
            let expected = size * twentieths / 20;
            assert_eq!(matched, expected, "{case} at {size}");
            group.bench_with_input(BenchmarkId::new(case, size), &selector, |b, selector| {
                b.iter(|| {
                    let result = postings.postings_for_selector(black_box(selector)).unwrap();
                    black_box(result.cardinality())
                })
            });
        }
    }
    group.finish();
}

fn bench_series_id_by_labels(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_series_id_by_labels");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in FLEET_SIZES {
        let index = build_index(size);
        let id = size / 2 + 1;
        // TS.CREATE passes `MetricName::to_label_vec`, which is in label-name order.
        let mut pairs = fleet_labels(id);
        let labels = query_labels(&pairs);
        assert_eq!(
            index.postings_by_labels(&labels).iter().collect::<Vec<_>>(),
            [id]
        );
        // a new series: same labels except an unseen host
        pairs[1].1 = "h-new".into();
        let fresh = query_labels(&pairs);
        assert!(index.postings_by_labels(&fresh).is_empty());

        group.bench_with_input(BenchmarkId::new("existing", size), &labels, |b, labels| {
            b.iter(|| black_box(index.postings_by_labels(black_box(labels))))
        });
        group.bench_with_input(BenchmarkId::new("new_series", size), &fresh, |b, labels| {
            b.iter(|| black_box(index.postings_by_labels(black_box(labels))))
        });
    }
    group.finish();
}

/// Several filters on one label, `host` (one value per series). Each case lists its filters;
/// some share a label and some, as controls, do not.
const SAME_LABEL_CASES: &[(&str, &[&str])] = &[
    // two full walks that must both match
    ("two_regex_walks", &[r#"host=~".*1.*""#, r#"host=~".*2.*""#]),
    // an include with a prefix and an exclude that walks every value
    (
        "prefix_include_exclude",
        &[r#"host=~"h1.*""#, r#"host!~".*7""#],
    ),
    // two excludes that each walk every value
    (
        "two_exclude_walks",
        &[r#"__name__="cpu""#, r#"host!~".*1""#, r#"host!~".*2""#],
    ),
    // literal values next to a walk
    (
        "values_and_walk",
        &[r#"host=~"h1|h2|h3""#, r#"host!~".*2""#],
    ),
    // presence check next to a walk
    ("present_and_walk", &[r#"host!="""#, r#"host=~".*7""#]),
    // control: one walk, the other filter on another label
    (
        "control_walk_other_label",
        &[r#"host=~".*1.*""#, r#"region="r1""#],
    ),
];

fn selector_text(filters: &[&str]) -> String {
    format!("{{{}}}", filters.join(", "))
}

fn bench_same_label(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_same_label");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in FLEET_SIZES {
        let index = build_index(size);
        let postings = index.get_postings();
        for &(case, filters) in SAME_LABEL_CASES {
            bench_filters(&mut group, &postings, case, size, filters);
        }
    }
    group.finish();
}

/// Times the selector made of `filters` after checking it selects what intersecting each
/// filter's own result selects. One filter alone never shares a read, so that intersection is
/// the answer whatever the planner does with several.
fn bench_filters(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    postings: &valkey_timeseries::series::index::PostingsReadGuard<'_>,
    case: &str,
    size: u64,
    filters: &[&str],
) {
    let selector = parse_selector(&selector_text(filters));
    let mut expected: Option<Vec<u64>> = None;
    for filter in filters {
        let alone = postings
            .postings_for_selector(&parse_selector(&selector_text(&[filter])))
            .unwrap();
        expected = Some(match expected {
            None => alone.iter().collect(),
            Some(ids) => ids.into_iter().filter(|id| alone.contains(*id)).collect(),
        });
    }
    let got: Vec<u64> = postings
        .postings_for_selector(&selector)
        .unwrap()
        .iter()
        .collect();
    assert_eq!(Some(got), expected, "{case} at {size}");
    group.bench_with_input(BenchmarkId::new(case, size), &selector, |b, selector| {
        b.iter(|| {
            let result = postings.postings_for_selector(black_box(selector)).unwrap();
            black_box(result.cardinality())
        })
    });
}

/// Long literal lists on one label, where a per-value scan of a list would be quadratic.
fn bench_same_label_long_lists(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_same_label_long");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    let hosts = |ids: &mut dyn Iterator<Item = u64>| {
        ids.map(|i| format!("h{i}")).collect::<Vec<_>>().join("|")
    };
    let values_2k = format!(r#"host=~"{}""#, hosts(&mut (1..=2_000)));
    let odd_1k = format!(r#"host!~"{}""#, hosts(&mut (1..=2_000).step_by(2)));
    let prefixes_1k = format!(
        "host^=({})",
        (1_000..2_000)
            .map(|i| format!("h{i}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let cases: [(&str, [&str; 2]); 3] = [
        // the equality supplies the values; only the exclusion needs testing
        ("values_2k_minus_one", [&values_2k, r#"host!="h5""#]),
        // a second long list tested on each of the first's values
        ("values_2k_minus_odd_1k", [&values_2k, &odd_1k]),
        // 1,000 prefixes supply the ranges; only the exclusion needs testing
        ("prefixes_1k_minus_one", [&prefixes_1k, r#"host!="h1005""#]),
    ];

    for size in [10_000, 100_000] {
        let index = build_index(size);
        let postings = index.get_postings();
        for (case, filters) in &cases {
            bench_filters(&mut group, &postings, case, size, filters);
        }
    }
    group.finish();
}

/// Labels for the mixed-union fleet: `tier` puts 90 % of series on one value, about 1 % on each of
/// seven others and the rest on a value of their own; `tier1` is the same with one series alone.
/// `rare` is on 5 % of series: 3 % share a value, too few to fill a roaring container, and 2 %
/// have one of their own.
fn mixed_labels(id: u64) -> Vec<(String, String)> {
    let shared = |id: u64| {
        if !id.is_multiple_of(10) {
            Some("a".to_string())
        } else if (id / 10) % 10 < 7 {
            Some(format!("b{}", (id / 10) % 10))
        } else {
            None
        }
    };
    let tier = shared(id).unwrap_or_else(|| format!("u{id}"));
    let tier1 = shared(id).unwrap_or_else(|| if id == 80 { "u".into() } else { "a".into() });
    let mut labels = vec![("tier".into(), tier), ("tier1".into(), tier1)];
    match id % 100 {
        1 | 31 | 61 => labels.push(("rare".into(), "a".into())),
        11 | 51 => labels.push(("rare".into(), format!("u{id}"))),
        _ => {}
    }
    labels
}

/// One walk over a label whose values mix one dense posting, a few small ones and one-id ones:
/// the union keeps a large accumulator while it gathers the one-id postings.
fn bench_union_mixed(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_union_mixed");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    // At 1M the dense value spans 16 roaring containers, so copying the accumulator costs more.
    for size in FLEET_SIZES {
        let index = TimeSeriesIndex::new();
        for id in 1..=size {
            let mut labels = mixed_labels(id);
            // Series created together: each value is one run of ids.
            labels.push(("block".into(), format!("v{}", id * 8 / (size + 1))));
            let mut ts = TimeSeries::new();
            ts.id = id;
            ts.labels = metric_name(&labels);
            index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
        }
        // As indexed, then as maintenance leaves the lists: run-optimized.
        for state in ["", "_maintained"] {
            if !state.is_empty() {
                assert!(index.optimize_all(usize::MAX, Duration::from_secs(3600), || false));
            }
            let postings = index.get_postings();
            // `.*[^z]` walks every value and keeps each one.
            for (case, filter) in [
                ("many_one_id", r#"tier=~".*[^z]""#),
                ("one_one_id", r#"tier1=~".*[^z]""#),
                ("sparse_one_id", r#"rare=~".*[^z]""#),
                ("blocks", r#"block=~".*[^z]""#),
            ] {
                let case = format!("{case}{state}");
                bench_filters(&mut group, &postings, &case, size, &[filter]);
            }
        }
    }
    group.finish();
}

/// A literal list of hosts, as a dashboard's multi-select sends it: one union of that many
/// one-id postings, ids spread over the fleet and listed out of id order.
fn bench_host_list(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_host_list");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in FLEET_SIZES {
        let index = build_index(size);
        let postings = index.get_postings();
        for hosts in [8u64, 24, 64, 256] {
            let stride = size / hosts;
            // every `stride`-th series, listed with the halves swapped
            let ids = (0..hosts).map(|i| 1 + ((i + hosts / 2) % hosts) * stride);
            let list = ids.map(|id| format!("h{id}")).collect::<Vec<_>>().join("|");
            let selector = parse_selector(&format!(r#"{{host=~"{list}"}}"#));
            let matched = postings
                .postings_for_selector(&selector)
                .unwrap()
                .cardinality();
            assert_eq!(matched, hosts, "{hosts} hosts at {size}");
            group.bench_with_input(
                BenchmarkId::new(format!("hosts_{hosts}"), size),
                &selector,
                |b, selector| {
                    b.iter(|| {
                        let result = postings.postings_for_selector(black_box(selector)).unwrap();
                        black_box(result.cardinality())
                    })
                },
            );
        }
    }
    group.finish();
}

/// Labels for the short-list fleet. A `pod` is 20 series spread evenly over the fleet and a
/// `rack` is 20 with consecutive ids, so the index stores both as arrays; `host` is one series.
/// A tenth of the fleet, two series of every pod, is `mem`; odd ids are `prod`.
fn short_list_labels(id: u64, size: u64) -> [(String, String); 5] {
    let pods = size / 20;
    let name = if (id / pods).is_multiple_of(10) {
        "mem"
    } else {
        "cpu"
    };
    let env = if id.is_multiple_of(2) { "dev" } else { "prod" };
    [
        ("__name__".into(), name.into()),
        ("env".into(), env.into()),
        ("host".into(), format!("h{id}")),
        ("pod".into(), format!("p{}", id % pods)),
        ("rack".into(), format!("r{}", id / 20)),
    ]
}

/// (case id, filters, series selected)
const SHORT_LIST_CASES: &[(&str, &[&str], u64)] = &[
    ("one_series", &[r#"__name__="mem""#, r#"host="h7""#], 1),
    // control: one filter never intersects
    ("one_series_alone", &[r#"host="h7""#], 1),
    (
        "spread_few_survive",
        &[r#"__name__="mem""#, r#"pod="p7""#],
        2,
    ),
    ("spread_all_survive", &[r#"pod="p7""#, r#"env="prod""#], 20),
    ("spread_none_survive", &[r#"pod="p7""#, r#"env="dev""#], 0),
    (
        "spread_three_sets",
        &[r#"__name__="mem""#, r#"pod="p7""#, r#"env="prod""#],
        2,
    ),
    ("spread_minus", &[r#"pod="p7""#, r#"env!="dev""#], 20),
    // a value list with one value present: the stored list is the whole answer
    ("one_value_present", &[r#"pod=~"p7|nope""#], 20),
    // two short lists
    ("two_short_lists", &[r#"pod="p7""#, r#"rack="r3""#], 0),
    // ids sharing a chunk
    (
        "adjacent_half_survive",
        &[r#"rack="r3""#, r#"env="prod""#],
        10,
    ),
    (
        "adjacent_all_survive",
        &[r#"__name__="mem""#, r#"rack="r3""#],
        20,
    ),
];

/// A short stored list (a pod, a rack, one host) intersected with long ones. At 10,000 series
/// a pod's ids share one 65,536-id chunk, at 100,000 two and at 1,000,000 sixteen.
fn bench_short_lists(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_short_lists");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in FLEET_SIZES {
        let index = TimeSeriesIndex::new();
        for id in 1..=size {
            let mut ts = TimeSeries::new();
            ts.id = id;
            ts.labels = metric_name(&short_list_labels(id, size));
            index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
        }
        let postings = index.get_postings();
        for &(case, filters, selected) in SHORT_LIST_CASES {
            let matched = postings
                .postings_for_selector(&parse_selector(&selector_text(filters)))
                .unwrap()
                .cardinality();
            assert_eq!(matched, selected, "{case} at {size}");
            bench_filters(&mut group, &postings, case, size, filters);
        }
    }
    group.finish();
}

/// Lengths of the stored lists in [`bench_adjacent_ids`], up to the longest kept as an array.
const ADJACENT_LENGTHS: [u64; 8] = [16, 20, 24, 32, 48, 64, 96, 128];

/// A stored list of consecutive ids intersected with a long one holding all, half or none of
/// them. The benchmark parameter is the list's length, not the size of the fleet.
fn bench_adjacent_ids(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_adjacent_ids");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    const SIZE: u64 = 60_000;
    let index = TimeSeriesIndex::new();
    for id in 0..SIZE {
        // Each list starts at a multiple of 1,000.
        let run = ADJACENT_LENGTHS
            .get((id / 1000) as usize)
            .filter(|&&length| id % 1000 < length)
            .map_or_else(|| "rest".to_string(), |length| format!("n{length}"));
        let env = if id.is_multiple_of(2) { "dev" } else { "prod" };
        let half = if id > SIZE / 2 { "high" } else { "low" };
        let mut ts = TimeSeries::new();
        ts.id = id + 100;
        ts.labels = metric_name(&[
            ("job".into(), "api".into()),
            ("env".into(), env.into()),
            ("half".into(), half.into()),
            ("run".into(), run),
        ]);
        index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
    }
    let postings = index.get_postings();
    for length in ADJACENT_LENGTHS {
        let run = format!(r#"run="n{length}""#);
        for (case, long) in [
            ("all_survive", r#"job="api""#),
            ("half_survive", r#"env="prod""#),
            ("none_survive", r#"half="high""#),
        ] {
            bench_filters(&mut group, &postings, case, length, &[&run, long]);
        }
    }
    group.finish();
}

/// Lengths of the stored lists in [`bench_contained_bitmaps`], all too long for an array.
const CONTAINED_LENGTHS: [u64; 4] = [200, 1_000, 4_000, 40_000];

/// A stored bitmap intersected with a longer one holding all of it, all but its last id, or
/// two thirds.
/// `run` has consecutive ids and `odd` every other one. The benchmark parameter is the list's
/// length, not the size of the fleet.
fn bench_contained_bitmaps(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_contained_bitmaps");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    const BLOCK: u64 = 100_000;
    let index = TimeSeriesIndex::new();
    for id in 0..BLOCK * CONTAINED_LENGTHS.len() as u64 {
        let length = CONTAINED_LENGTHS[(id / BLOCK) as usize];
        let at = id % BLOCK;
        let mut pairs: Vec<(String, String)> = vec![("job".into(), "api".into())];
        if at < length {
            pairs.push(("run".into(), format!("n{length}")));
        }
        if at < 2 * length && at % 2 == 1 {
            pairs.push(("odd".into(), format!("n{length}")));
        }
        // Each shape has its own: the last id of `run` is in the middle of `odd`.
        if at != length - 1 {
            pairs.push(("most_run".into(), "yes".into()));
        }
        if at != 2 * length - 1 {
            pairs.push(("most_odd".into(), "yes".into()));
        }
        pairs.push(("third".into(), (at / 2).is_multiple_of(3).to_string()));
        let mut ts = TimeSeries::new();
        ts.id = id + 1;
        ts.labels = metric_name(&pairs);
        index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
    }
    let postings = index.get_postings();
    for length in CONTAINED_LENGTHS {
        for shape in ["run", "odd"] {
            let list = format!(r#"{shape}="n{length}""#);
            let most = format!(r#"most_{shape}="yes""#);
            for (case, long) in [
                ("all_survive", r#"job="api""#),
                ("last_missing", most.as_str()),
                ("some_survive", r#"third="false""#),
            ] {
                let case = format!("{shape}_{case}");
                bench_filters(&mut group, &postings, &case, length, &[&list, long]);
            }
        }
    }
    group.finish();
}

/// Long lists whose first two leave a handful of ids, then a third filter: what is left of two
/// bitmaps is a bitmap, and the third is applied to it. `two` is the same without the third.
fn bench_bitmap_chain(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_bitmap_chain");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in FLEET_SIZES {
        let index = TimeSeriesIndex::new();
        for id in 1..=size {
            // `a` and `b` are the halves of the fleet but for a few ids both hold; `most` is
            // larger than either, so it comes last.
            let both = id.is_multiple_of(size / 5);
            let low = id <= size / 2;
            let mut pairs: Vec<(String, String)> = Vec::new();
            if low || both {
                pairs.push(("a".into(), "x".into()));
            }
            if !low || both {
                pairs.push(("b".into(), "x".into()));
            }
            let wide = if id.is_multiple_of(10) { "no" } else { "yes" };
            pairs.push(("odd".into(), (id % 2).to_string()));
            pairs.push(("most".into(), if both { "yes" } else { wide }.into()));
            let mut ts = TimeSeries::new();
            ts.id = id;
            ts.labels = metric_name(&pairs);
            index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
        }
        let postings = index.get_postings();
        let (a, b, most) = (r#"a="x""#, r#"b="x""#, r#"most="yes""#);
        bench_filters(&mut group, &postings, "two_few_survive", size, &[a, b]);
        bench_filters(
            &mut group,
            &postings,
            "three_few_survive",
            size,
            &[a, b, most],
        );
        let odd = r#"odd="1""#;
        bench_filters(
            &mut group,
            &postings,
            "three_many_survive",
            size,
            &[a, odd, most],
        );
    }
    group.finish();
}

/// The set functions on two short lists, in both operand orders, and on a short list and a long
/// one. The benchmark parameter names the pair.
fn bench_list_pairs(c: &mut Criterion) {
    let mut group = c.benchmark_group("posting_list_pairs");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    let every = |start: u64, step: u64, n: u64| -> PostingList {
        (0..n).map(|i| start + i * step).collect()
    };
    let long = PostingList::from((1..=100_000u64).collect::<PostingsBitmap>());
    let pairs: [(&str, PostingList, PostingList); 9] = [
        ("equal_128", every(1, 7, 128), every(1, 7, 128)),
        // half of each is in the other
        ("half_128", every(1, 6, 128), every(1, 12, 128)),
        ("half_16", every(1, 6, 16), every(1, 12, 16)),
        // interleaved, nothing in common
        ("none_128", every(1, 6, 128), every(4, 6, 128)),
        ("apart_128", every(1, 7, 128), every(10_000, 7, 128)),
        ("few_many", every(1, 210, 4), every(1, 7, 128)),
        ("many_few", every(1, 7, 128), every(1, 210, 4)),
        ("one_many", every(64 * 7 + 1, 1, 1), every(1, 7, 128)),
        ("short_long", every(1, 7, 128), long),
    ];
    for (name, a, b) in &pairs {
        group.bench_function(BenchmarkId::new("and", name), |bench| {
            bench.iter(|| black_box(a).and(black_box(b)))
        });
        group.bench_function(BenchmarkId::new("andnot", name), |bench| {
            bench.iter(|| black_box(a).andnot(black_box(b)))
        });
        group.bench_function(BenchmarkId::new("and_cardinality", name), |bench| {
            bench.iter(|| black_box(a).and_cardinality(black_box(b)))
        });
        group.bench_function(BenchmarkId::new("intersect", name), |bench| {
            bench.iter(|| black_box(a).intersect(black_box(b)))
        });
        group.bench_function(BenchmarkId::new("is_subset", name), |bench| {
            bench.iter(|| black_box(a).is_subset(black_box(b)))
        });
    }
    let gone: Vec<u64> = (0..128).step_by(4).map(|i| 1 + i * 7).collect();
    group.bench_function("remove_many/quarter_of_128", |bench| {
        bench.iter_batched(
            || pairs[0].1.clone(),
            |mut list| {
                list.remove_many(black_box(&gone));
                list
            },
            criterion::BatchSize::SmallInput,
        )
    });
    group.finish();
}

/// Regexes made only of literals and wildcards, over one long value per series. The scan tests
/// every value the prefix admits, so the cost per value shows, and it differs between a value
/// that matches and one that fails: each shape has a case for the outcome it is worst at.
const WILDCARD_CASES: &[(&str, &str)] = &[
    ("suffix_all_match", r#"pod=~".*[.]com""#),
    ("literal_suffix_all_match", r#"pod=~".*example.*com""#),
    // The suffix decides these; searching for the literal first would be wasted.
    ("literal_suffix_miss", r#"pod=~".*prod.*-canary""#),
    ("absent_literal_suffix_miss", r#"pod=~".*foo.*-canary""#),
    ("prefix_suffix_match", r#"pod=~"checkout.*com""#),
    ("prefix_non_empty", r#"pod=~"checkout.+""#),
    ("ordered_literals", r#"pod=~".*api.*prod.*""#),
];

/// Regexes that limit how a value starts to one of several prefixes, over the same values.
const PREFIXES_CASES: &[(&str, &str)] = &[
    (
        "selective",
        r#"pod=~"(checkout-api|auth-gateway)-00[0-9a-f]+-.+""#,
    ),
    ("half", r#"pod=~"(checkout|billing)-.+""#),
    // The ranges cover the whole label, so splitting the scan can only cost.
    ("every_value", r#"pod=~"(auth|billing|checkout|search)-.+""#),
    ("ignore_case", r#"pod=~"(?i)checkout-.+""#),
    ("no_match", r#"pod=~"(nope|nada)-[0-9]+""#),
    (
        "one_prefix_then_class",
        r#"pod=~"checkout-api-[0-9a-f]+-.+""#,
    ),
];

/// `!~` filters over the same values: each subtracts the series its pattern matches, which lie in
/// the ranges its prefixes cover.
const NEGATED_CASES: &[(&str, &[&str])] = &[
    (
        "selective",
        &[r#"pod!~"(checkout-api|auth-gateway)-00[0-9a-f]+-.+""#],
    ),
    ("one_prefix", &[r#"pod!~"checkout-api-[0-9a-f]+-.+""#]),
    ("half", &[r#"pod!~"(checkout|billing)-.+""#]),
    (
        "every_value",
        &[r#"pod!~"(auth|billing|checkout|search)-.+""#],
    ),
    ("no_match", &[r#"pod!~"(nope|nada)-[0-9]+""#]),
    (
        "two_selective",
        &[
            r#"pod!~"(checkout-api|auth-gateway)-00[0-9a-f]+-.+""#,
            r#"pod!~"billing-worker-01[0-9a-f]+-.+""#,
        ],
    ),
    (
        "two_every_value",
        &[
            r#"pod!~"(auth|billing)-.+""#,
            r#"pod!~"(checkout|search)-.+""#,
        ],
    ),
    // The suffix gives no prefix, so the shared read tests every value.
    (
        "selective_and_suffix",
        &[
            r#"pod!~"(checkout-api|auth-gateway)-00[0-9a-f]+-.+""#,
            r#"pod!~".*-canary""#,
        ],
    ),
];

/// `size` series, each with a long `pod` value of its own under one of four services.
fn pod_index(size: u64) -> TimeSeriesIndex {
    let index = TimeSeriesIndex::new();
    for id in 1..=size {
        let service = [
            "checkout-api",
            "billing-worker",
            "search-frontend",
            "auth-gateway",
        ][(id % 4) as usize];
        let env = if id / 4 % 2 == 0 { "prod" } else { "staging" };
        let hash = id.wrapping_mul(2_654_435_761) & 0xff_ffff;
        let labels = [(
            "pod".to_string(),
            format!("{service}-{hash:06x}-{id:06}.{env}.example.com"),
        )];
        let mut ts = TimeSeries::new();
        ts.id = id;
        ts.labels = metric_name(&labels);
        index.index_timeseries(&ts, format!("ts:{id}").as_bytes());
    }
    index
}

fn bench_regex_prefixes(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_regex_prefixes");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in [10_000, 100_000] {
        let index = pod_index(size);
        let postings = index.get_postings();
        for &(case, filter) in PREFIXES_CASES {
            bench_filters(&mut group, &postings, case, size, &[filter]);
        }
    }
    group.finish();
}

fn bench_negated_regexes(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_negated_regex");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in [10_000, 100_000] {
        let index = pod_index(size);
        let postings = index.get_postings();
        for &(case, filters) in NEGATED_CASES {
            bench_filters(&mut group, &postings, case, size, filters);
        }
    }
    group.finish();
}

fn bench_wildcard_regexes(c: &mut Criterion) {
    let mut group = c.benchmark_group("postings_wildcard_regex");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    for size in [10_000u64, 100_000] {
        let index = pod_index(size);
        let postings = index.get_postings();
        for &(case, filter) in WILDCARD_CASES {
            bench_filters(&mut group, &postings, case, size, &[filter]);
        }
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_selectors,
    bench_series_id_by_labels,
    bench_same_label,
    bench_same_label_long_lists,
    bench_union_mixed,
    bench_host_list,
    bench_short_lists,
    bench_adjacent_ids,
    bench_contained_bitmaps,
    bench_bitmap_chain,
    bench_list_pairs,
    bench_wildcard_regexes,
    bench_regex_prefixes,
    bench_negated_regexes
);
criterion_main!(benches);
