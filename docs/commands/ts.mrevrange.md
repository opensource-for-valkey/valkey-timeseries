# TS.MREVRANGE

Reverse range query for multiple time series.

```
TS.MREVRANGE fromTimestamp toTimestamp
    [LATEST]
    [FILTER_BY_TS ts...]
    [FILTER_BY_VALUE min max]
    [WITHLABELS | SELECTED_LABELS label...]
    [COUNT count]
    [[ALIGN align] AGGREGATION aggregator[(op value)][,aggregator[(op value)]...] bucketDuration [BUCKETTIMESTAMP bt] [EMPTY]]
    [GROUPBY label REDUCE reducer[(op value)]]
    [HASHTAG hash_tag,... | LOCAL]
    FILTER selector...
    [EXCLUDEEMPTY]
```

Identical to [TS.MRANGE](ts.mrange.md) except that samples are returned in
descending timestamp order; see that page for the full argument reference, including
[`HASHTAG`](ts.mrange.md#hashtag-hash_tag) and [`LOCAL`](ts.mrange.md#local), which scope the
cluster fan-out.

TWA values are the forward values, with or without grouping: rows are returned
newest first, and `COUNT` selects the newest buckets (DIV-0073).
