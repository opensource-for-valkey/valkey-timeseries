// Named `valkey_module` on purpose: it makes the `#[command]` entry point below lend the
// arguments instead of retaining each one (see `borrowed_args`).
use crate::commands::borrowed_args::{self as valkey_module, BorrowedArgs};
use crate::commands::command_parser::{parse_plain_timestamp, parse_timestamp, parse_value_arg};
use crate::common::block_on_keys::signal_timeseries_ready;
use crate::common::context::notify_keyspace_event;
use crate::common::logging::log_warning;
use crate::common::replies::{reply_error_string, reply_with_array, reply_with_integer};
use crate::common::time::current_time_millis;
use crate::common::{Sample, Timestamp};
use crate::error_consts;
use crate::series::{
    BatchOrder, PerSeriesSamples, SampleAddResult, SeriesGuardMut, batch_feeds_itself,
    compaction_writes_need_preparing, multi_series_merge_samples, prepare_compaction_writes,
    try_get_timeseries_mut,
};
use ahash::{AHashMap, AHashSet};
use smallvec::SmallVec;
use std::collections::hash_map::Entry;
use std::ops::DerefMut;
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

#[derive(Debug)]
struct ParsedInput<'a> {
    key: &'a ValkeyString,
    raw_timestamp: &'a ValkeyString,
    raw_value: &'a ValkeyString,
    timestamp: Timestamp,
    value: f64,
    res: SampleAddResult,
    /// The item's key, as an index into the command's groups.
    group: usize,
}

/// One distinct key of the command.
struct SeriesGroup<'a> {
    key: &'a ValkeyString,
    series: Option<SeriesGuardMut<'a>>,
    /// Why the key cannot be written, which every item naming it reports; `Ok` otherwise.
    err: SampleAddResult,
    /// How many of the key's items parsed, and so are to be written.
    accepted: usize,
    /// The series' sample count before the merge, so blocked `TS.READ` readers are woken only
    /// for a series that actually gained a sample.
    count_before: usize,
}

/// Distinct keys [`KeyIds`] finds by comparing against each one before it moves them to a
/// hash map. A command that fans many samples into a few series stays under it, and never
/// hashes a key.
const KEY_SCAN_MAX: usize = 8;

/// Most distinct keys room is set aside for at once when a command passes [`KEY_SCAN_MAX`].
/// It covers a batch that names a new key per item up to this size in one allocation; a larger
/// command may repeat a few keys, so past it the room grows with the keys seen.
const KEY_RESERVE_MAX: usize = 256;

/// Numbers a command's distinct keys from 0, in order of first appearance.
///
/// A run of one key is answered from the key before it. Past that, a few distinct keys are
/// compared one by one, and more than [`KEY_SCAN_MAX`] go to a hash map of key bytes to id:
/// the bytes are read from each argument once, and the map's entries stay small because the
/// groups themselves live in a vector the ids index.
struct KeyIds<'a> {
    /// The key last asked for, and its id.
    last: Option<(&'a [u8], usize)>,
    /// The distinct keys, at their ids, while there are at most `KEY_SCAN_MAX`.
    few: SmallVec<[&'a [u8]; KEY_SCAN_MAX]>,
    /// Every distinct key once there are more; empty until then.
    many: AHashMap<&'a [u8], usize>,
    /// The most distinct keys the command can hold, which bounds what `many` first reserves.
    at_most: usize,
}

impl<'a> KeyIds<'a> {
    fn new(at_most: usize) -> Self {
        Self {
            last: None,
            few: SmallVec::new(),
            many: AHashMap::new(),
            at_most,
        }
    }

    /// The id of `key`, and whether this is the first time the key is seen.
    fn id_of(&mut self, key: &'a [u8]) -> (usize, bool) {
        if let Some((last, id)) = self.last
            && last == key
        {
            return (id, false);
        }
        let found = if !self.many.is_empty() {
            let next = self.many.len();
            match self.many.entry(key) {
                Entry::Occupied(entry) => (*entry.get(), false),
                Entry::Vacant(entry) => {
                    entry.insert(next);
                    (next, true)
                }
            }
        } else if let Some(id) = self.few.iter().position(|seen| *seen == key) {
            (id, false)
        } else {
            let id = self.few.len();
            if id < KEY_SCAN_MAX {
                self.few.push(key);
            } else {
                self.many
                    .reserve(self.at_most.clamp(id + 1, KEY_RESERVE_MAX));
                self.many
                    .extend(self.few.iter().enumerate().map(|(id, seen)| (*seen, id)));
                self.many.insert(key, id);
            }
            (id, true)
        };
        self.last = Some((key, found.0));
        found
    }
}

/// Every group's accepted samples in one array, group after group and in argument order
/// within a group, with the argument index of each one beside it.
///
/// `group_sizes` is how many accepted items each group has, by group id, and `items` are the
/// accepted items as `(argument index, group id, sample)` in argument order. Group `g`'s
/// samples are the `group_sizes[g]` entries that follow those of the groups before it.
fn lay_out_by_group(
    group_sizes: impl Iterator<Item = usize>,
    items: impl Iterator<Item = (usize, usize, Sample)>,
) -> (Vec<Sample>, Vec<usize>) {
    let mut total = 0usize;
    // Where each group's next sample goes.
    let mut next: SmallVec<[usize; KEY_SCAN_MAX]> = group_sizes
        .map(|size| {
            let start = total;
            total += size;
            start
        })
        .collect();
    let mut samples = vec![Sample::default(); total];
    let mut indices = vec![0usize; total];
    for (index, group, sample) in items {
        let at = next[group];
        next[group] += 1;
        samples[at] = sample;
        indices[at] = index;
    }
    debug_assert!(
        next.last().is_none_or(|&end| end == total),
        "every group must receive as many samples as it declared"
    );
    (samples, indices)
}

/// Everything parsed from the arguments, in argument order, plus the per-key
/// groups the items refer to by index.
struct ParsedCommand<'a> {
    /// One per distinct key, in order of first appearance.
    groups: Vec<SeriesGroup<'a>>,
    all_inputs: Vec<ParsedInput<'a>>,
    /// True when some `*` timestamp was resolved to a concrete time: the
    /// replica must then see the resolved arguments, not the original ones.
    rewrote_args: bool,
}

acl_categories!(TS_MADD, "ts.madd", "write timeseries");
/// TS.MADD key timestamp value [key timestamp value ...]
///
/// The code is a bit involved, but the goal of this implementation is to parallelize the
/// processing of the samples. The idea is to split the input into groups of samples that
/// belong to the same series, and then process each group in parallel. `TimeSeries::merge_samples`
/// allows us to add multiple samples at once per series, while parallelizing across series blocks.
/// Because of that there is extra bookkeeping to do, including mapping results back to the
/// original input and returning results in input order.
#[valkey_module_macros::command({
    name: "ts.madd",
    flags: [Write, DenyOOM],
    summary: "Append new samples to one or more time series.",
    complexity: "O(N) where N is the number of samples added.",
    since: "1.0.0",
    arity: -4,
    key_spec: [{
        flags: [ReadWrite, Update],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: -1, steps: 3, limit: 0 })
    }]
})]
pub fn ts_madd_cmd(ctx: &Context, args: BorrowedArgs<'_>) -> ValkeyResult {
    let arg_count = args.len() - 1;

    if arg_count < 3 || !arg_count.is_multiple_of(3) {
        return Err(ValkeyError::WrongArity);
    }

    // The command's one clock reading: every `*` item stores `now` and is replicated as
    // `current_ts`, the same value as an argument.
    let now = current_time_millis();
    let current_ts = ctx.create_string(now.to_string());

    // Parse once, keep inputs already in original order (no regroup+sort later)
    let ParsedCommand {
        mut groups,
        all_inputs,
        rewrote_args,
    } = parse_args(ctx, &args[1..], now, &current_ts)?;

    // Results aligned by original input order
    let results = handle_update(ctx, &mut groups, &all_inputs)?;

    handle_replication(ctx, &all_inputs, rewrote_args);

    // Reply straight from the results rather than through a `ValkeyValue` tree: one array
    // header and one integer (or error) per item, no per-item enum and no `Vec` of them.
    reply_with_array(ctx, results.len());
    for res in results {
        match res {
            SampleAddResult::Ok(sample) => reply_with_integer(ctx, sample.timestamp),
            SampleAddResult::Ignored(ts) => reply_with_integer(ctx, ts),
            // Per-item failures must be real RESP error replies inside the array (clients
            // type-check the elements), matching RTS.
            SampleAddResult::Duplicate => reply_error_string(ctx, error_consts::DUPLICATE_SAMPLE),
            SampleAddResult::TooOld => reply_error_string(ctx, error_consts::SAMPLE_TOO_OLD),
            SampleAddResult::Error(e) => reply_error_string(ctx, e),
        };
    }
    Ok(ValkeyValue::NoReply)
}

fn handle_update(
    ctx: &Context,
    groups: &mut [SeriesGroup],
    all_inputs: &[ParsedInput],
) -> ValkeyResult<Vec<SampleAddResult>> {
    // Start with the parse-time results: an item that failed to parse, or whose key cannot be
    // written, already carries its error. The merge overwrites the others.
    let mut results: Vec<SampleAddResult> = all_inputs.iter().map(|i| i.res).collect();

    // A batch that writes a rule's source and, further down, its destination is applied item by
    // item (see `handle_update_sequentially`). Every other batch is applied per series: each
    // compaction cascade then writes only series outside the batch, so the order across series
    // does not matter. The order within one series still can (see
    // `TimeSeries::batch_order`).
    //
    // A series whose every item was rejected is not written and is left out of the replicated
    // TS.MADD, so it is outside the batch here too: counting it would send the replica down the
    // other path. Its guard is released first, because the rule walk and the cascades may open
    // it, and the batch must hold a guard only on series it treats as members.
    for group in groups.iter_mut() {
        if group.accepted == 0 {
            group.series = None;
        }
    }
    // Before any series is written. Every key the command names is declared, whatever became of
    // its items.
    if compaction_writes_need_preparing() {
        let declared: Vec<&ValkeyString> = groups.iter().map(|g| g.key).collect();
        prepare_compaction_writes(
            ctx,
            declared,
            groups.iter_mut().filter_map(|g| g.series.as_deref_mut()),
        )?;
    }
    // Only a series with a rule can feed another, and most batches have none: ask that before
    // hashing every key into the member set the walk needs.
    let has_rules = groups
        .iter()
        .filter_map(|g| g.series.as_deref())
        .any(|series| !series.rules.is_empty());
    let feeds_itself = has_rules && {
        let members: AHashSet<&[u8]> = groups
            .iter()
            .filter(|g| g.series.is_some())
            .map(|g| g.key.as_slice())
            .collect();
        batch_feeds_itself(
            ctx,
            groups.iter().filter_map(|g| g.series.as_deref()),
            |key| members.contains(key),
        )
    };
    if feeds_itself {
        handle_update_sequentially(ctx, groups, all_inputs, &mut results);
        return Ok(results);
    }

    // One array of samples for the whole command, each group a slice of it: a group handed to
    // the merge is then a few words, where a sample buffer per group was several hundred bytes
    // for each of a hundred series and grew by reallocation for a series with many samples.
    let (samples, indices) = lay_out_by_group(
        groups.iter().map(|g| g.accepted),
        all_inputs
            .iter()
            .enumerate()
            .filter(|(_, input)| input.res.is_ok())
            .map(|(index, input)| {
                let sample = Sample::new(input.timestamp, input.value);
                (index, input.group, sample)
            }),
    );
    let mut per_series_samples: Vec<PerSeriesSamples> = Vec::with_capacity(groups.len());
    let (mut samples_left, mut indices_left) = (samples.as_slice(), indices.as_slice());
    for group in groups.iter_mut() {
        let (group_samples, group_indices);
        (group_samples, samples_left) = samples_left.split_at(group.accepted);
        (group_indices, indices_left) = indices_left.split_at(group.accepted);
        // Still open means it has an item to write (see above).
        let Some(series) = &mut group.series else {
            continue;
        };
        // Read here because the mutable borrow `PerSeriesSamples` takes below runs until the
        // merge returns.
        group.count_before = series.total_samples;
        // The series' rules can depend on the order of its items. Its cascades write only series
        // outside the batch, so applying its items in parts, before the other series merge,
        // gives what single writes would.
        let order = series.batch_order(ctx, group_samples);
        if order != BatchOrder::Merge {
            let (mut samples, mut indices) = (group_samples, group_indices);
            while !samples.is_empty() {
                let len = match order {
                    BatchOrder::Runs => series.leading_run(samples),
                    _ => 1,
                };
                let (part, part_indices);
                (part, samples) = samples.split_at(len);
                (part_indices, indices) = indices.split_at(len);
                let part = PerSeriesSamples::new(series.deref_mut(), part, part_indices);
                multi_series_merge_samples(vec![part], Some(ctx), &mut results);
            }
            continue;
        }
        per_series_samples.push(PerSeriesSamples::new(
            series.deref_mut(),
            group_samples,
            group_indices,
        ));
    }

    // Merge results overwrite the OK entries with final add results
    multi_series_merge_samples(per_series_samples, Some(ctx), &mut results);

    // The merge leaves the retention trim to us so the counts above still compare like for
    // like: a trim can drop more samples than the batch added. The series visited are the ones
    // the loop above took a count for.
    for group in groups.iter_mut() {
        let Some(series) = &mut group.series else {
            continue;
        };
        if series.total_samples > group.count_before {
            signal_timeseries_ready(ctx, group.key);
        }
        series.apply_retention();
    }

    Ok(results)
}

/// Applies the items one at a time, in argument order, each with its compaction cascade, as
/// RedisTimeSeries does: a direct write to a destination that follows the source item closing
/// the same bucket replaces the rolled-up value, and one that precedes it is replaced.
///
/// The batch's guards are released first, so no series is borrowed twice: each item opens its
/// series, applies the sample and runs the rules, and lets go before the next item, whose own
/// cascade may write that series. Merging per series instead applied every direct write before
/// any rule, so the destination's final value depended on the order the series were merged in.
///
/// Results, the retention trim (deferred to the end, as on the merge path) and the `TS.READ`
/// wake-up are what `handle_update` produces for the same items.
fn handle_update_sequentially(
    ctx: &Context,
    groups: &mut [SeriesGroup],
    all_inputs: &[ParsedInput],
    results: &mut [SampleAddResult],
) {
    let mut counts_before: SmallVec<[(&ValkeyString, usize); 8]> = SmallVec::new();
    for group in groups.iter_mut() {
        if let Some(series) = group.series.take() {
            counts_before.push((group.key, series.total_samples));
        }
    }

    for (index, input) in all_inputs.iter().enumerate() {
        // A parse error or a series-level error is already in `results`.
        if !input.res.is_ok() {
            continue;
        }
        let Ok(Some(mut series)) = try_get_timeseries_mut(ctx, input.key, None) else {
            results[index] = SampleAddResult::Error(error_consts::INVALID_TIMESERIES_KEY);
            continue;
        };
        let sample = [Sample::new(input.timestamp, input.value)];
        let group =
            PerSeriesSamples::new(series.deref_mut(), &sample, std::slice::from_ref(&index));
        multi_series_merge_samples(vec![group], Some(ctx), results);
    }

    for (key, count_before) in counts_before {
        if let Ok(Some(mut series)) = try_get_timeseries_mut(ctx, key, None) {
            if series.total_samples > count_before {
                signal_timeseries_ready(ctx, key);
            }
            series.apply_retention();
        }
    }
}

fn parse_args<'a>(
    ctx: &'a Context,
    args: &'a [ValkeyString],
    now: Timestamp,
    current_ts: &'a ValkeyString,
) -> ValkeyResult<ParsedCommand<'a>> {
    let sample_count = args.len() / 3;

    let mut key_ids = KeyIds::new(sample_count);
    let mut groups: Vec<SeriesGroup> = Vec::with_capacity(KEY_SCAN_MAX.min(sample_count));
    let mut all_inputs: Vec<ParsedInput<'a>> = Vec::with_capacity(sample_count);
    let mut rewrote_args = false;
    // No key checks of our own here. The command's `key_spec` names every key (every third
    // argument) with the write access `Update` asks for, so the server has already checked
    // each of them against the caller before dispatching, and refuses the whole command if
    // one fails: for a client's own command, when one is queued in `MULTI`, and for each
    // call a script makes. `tests/test_ts_acls.py` pins those refusals.

    for (item, chunk) in args.chunks_exact(3).enumerate() {
        let key = &chunk[0];

        let raw_timestamp_in = &chunk[1];
        let raw_value = &chunk[2];

        // A run of digits is milliseconds and is read from the bytes. Anything else goes to the
        // general parser as text, which first normalizes the replication timestamp ("*" becomes
        // the concrete current timestamp).
        let plain_timestamp = parse_plain_timestamp(raw_timestamp_in.as_slice());
        let (raw_timestamp, timestamp_str) = if plain_timestamp.is_some() {
            (raw_timestamp_in, "")
        } else {
            let s = raw_timestamp_in.try_as_str()?;
            if s == "*" {
                rewrote_args = true;
                (current_ts, "*")
            } else {
                (raw_timestamp_in, s)
            }
        };

        // Open each series once, the first time its key is seen, and keep the reason when it
        // cannot be written: every item naming the key reports it.
        let (group_id, first_seen) = key_ids.id_of(key.as_slice());
        if first_seen {
            let (series, err) = match try_get_timeseries_mut(ctx, key, None) {
                Ok(Some(guard)) => (Some(guard), SampleAddResult::Ok(Sample::default())),
                // Unlike TS.ADD, TS.MADD does not create the series: a missing
                // key is a per-item error and the keyspace is left alone
                // (RedisTimeSeries parity — a mistyped key in a batch must not
                // silently materialize a series).
                Ok(None) => (
                    None,
                    SampleAddResult::Error(error_consts::INVALID_TIMESERIES_KEY),
                ),
                Err(ValkeyError::WrongType) => (
                    None,
                    SampleAddResult::Error(error_consts::INVALID_TIMESERIES_KEY),
                ),
                // Lookup failures arrive here.
                Err(ValkeyError::Str(err)) => (None, SampleAddResult::Error(err)),
                // Nothing on this path builds another error; should one appear, it is
                // not a permission problem, so do not report it as one.
                Err(err) => {
                    log_warning(format!("TS.MADD: opening a series failed: {err}"));
                    (None, SampleAddResult::Error(error_consts::INTERNAL_ERROR))
                }
            };
            // Past the few keys a scan covers, any of the items left may name a new one.
            if groups.len() == groups.capacity() {
                groups.reserve((sample_count - item).min(KEY_RESERVE_MAX));
            }
            groups.push(SeriesGroup {
                key,
                series,
                err,
                accepted: 0,
                count_before: 0,
            });
        }
        let group = &mut groups[group_id];

        // Parse timestamp/value only if the series is usable.
        let mut res = group.err;
        let (timestamp, value) = if !res.is_ok() {
            (0, 0.0)
        } else {
            let ts = match item_timestamp(plain_timestamp, timestamp_str, now) {
                Ok(ts) => ts,
                Err(ValkeyError::Str(msg)) => {
                    res = SampleAddResult::Error(msg);
                    0
                }
                Err(_) => {
                    res = SampleAddResult::Error(error_consts::INVALID_TIMESTAMP);
                    0
                }
            };

            let v = match parse_value_arg(raw_value) {
                Ok(v) => v,
                Err(_) => {
                    res = SampleAddResult::Error(error_consts::INVALID_VALUE);
                    0.0
                }
            };

            (ts, v)
        };

        if res.is_ok() {
            group.accepted += 1;
        }
        all_inputs.push(ParsedInput {
            key,
            raw_timestamp,
            raw_value,
            timestamp,
            value,
            res,
            group: group_id,
        });
    }

    Ok(ParsedCommand {
        groups,
        all_inputs,
        rewrote_args,
    })
}

/// The timestamp one item stores: `plain` when its argument was a run of digits, otherwise
/// whatever `text` (the argument) parses to.
///
/// `*` is `now`, the command's one clock reading, and never a reading of its own: the replica
/// is sent `now` for the item, and a second reading can fall in the next millisecond.
fn item_timestamp(plain: Option<Timestamp>, text: &str, now: Timestamp) -> ValkeyResult<Timestamp> {
    match plain {
        Some(ts) => Ok(ts),
        None if text == "*" => Ok(now),
        None => parse_timestamp(text),
    }
}

fn handle_replication(ctx: &Context, inputs: &[ParsedInput], rewrote_args: bool) {
    let ok_count = inputs.iter().filter(|i| i.res.is_ok()).count();
    if ok_count == 0 {
        return;
    }

    if ok_count == inputs.len() && !rewrote_args {
        // Every item was accepted as given: replicate the command as the client
        // sent it instead of re-marshalling every argument.
        ctx.replicate_verbatim();
    } else {
        let mut replication_args: SmallVec<[_; 24]> = SmallVec::new();
        for input in inputs.iter().filter(|i| i.res.is_ok()) {
            replication_args.push(input.key);
            replication_args.push(input.raw_timestamp);
            replication_args.push(input.raw_value);
        }
        ctx.replicate("TS.MADD", &*replication_args);
    }

    for input in inputs.iter().filter(|i| i.res.is_ok()) {
        notify_keyspace_event(ctx, c"ts.add", input.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A plain reference: the position of each key among the distinct keys before it.
    fn ids_by_position<'a>(keys: &[&'a [u8]]) -> Vec<(usize, bool)> {
        let mut seen: Vec<&'a [u8]> = Vec::new();
        keys.iter()
            .map(|key| match seen.iter().position(|k| k == key) {
                Some(id) => (id, false),
                None => {
                    seen.push(key);
                    (seen.len() - 1, true)
                }
            })
            .collect()
    }

    fn ids_of(keys: &[&[u8]]) -> Vec<(usize, bool)> {
        let mut ids = KeyIds::new(keys.len());
        keys.iter().map(|key| ids.id_of(key)).collect()
    }

    #[test]
    fn key_ids_number_keys_in_order_of_first_appearance() {
        let keys: [&[u8]; 7] = [b"b", b"b", b"a", b"b", b"", b"a", b"ab"];
        assert_eq!(
            ids_of(&keys),
            vec![
                (0, true),
                (0, false),
                (1, true),
                (0, false),
                (2, true),
                (1, false),
                (3, true)
            ]
        );
    }

    /// Runs, alternations and one-off keys, with fewer and with more distinct keys than a scan
    /// covers, so the move to the hash map happens at every point of a command.
    #[test]
    fn key_ids_agree_with_a_scan_of_the_keys_seen() {
        let names: Vec<Vec<u8>> = (0..4 * KEY_SCAN_MAX)
            .map(|i| format!("series:{i:04}").into_bytes())
            .collect();
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };

        for case in 0..2_000 {
            let distinct = 1 + next(names.len());
            let len = 1 + next(6 * KEY_SCAN_MAX);
            let mut keys: Vec<&[u8]> = Vec::with_capacity(len);
            while keys.len() < len {
                let key = names[next(distinct)].as_slice();
                // Often a run of the same key, as a batch for one series has.
                let run = if next(3) == 0 { 1 + next(5) } else { 1 };
                keys.extend(std::iter::repeat_n(key, run.min(len - keys.len())));
            }
            assert_eq!(
                ids_of(&keys),
                ids_by_position(&keys),
                "case {case}: {keys:?}"
            );
        }
    }

    /// A large command may repeat a few keys, so passing the scan must not set aside room for a
    /// key per item.
    #[test]
    fn key_ids_do_not_reserve_for_every_item_of_a_large_command() {
        let names: Vec<Vec<u8>> = (0..=KEY_SCAN_MAX)
            .map(|i| format!("series:{i}").into_bytes())
            .collect();
        let mut ids = KeyIds::new(1_000_000);
        for name in &names {
            ids.id_of(name);
        }
        assert_eq!(ids.many.len(), KEY_SCAN_MAX + 1);
        // A hash map may round a reservation up to twice what was asked for.
        assert!(
            ids.many.capacity() <= 2 * KEY_RESERVE_MAX,
            "room for {} keys",
            ids.many.capacity()
        );
    }

    #[test]
    fn samples_are_laid_out_group_after_group_in_argument_order() {
        let s = |timestamp: i64| Sample::new(timestamp, timestamp as f64);
        // Three groups; the middle one has no accepted item, and item 3 was rejected.
        let items = [(0, 2, s(10)), (1, 0, s(11)), (2, 2, s(12)), (4, 0, s(14))];

        let (samples, indices) = lay_out_by_group([2, 0, 2].into_iter(), items.into_iter());

        assert_eq!(samples, vec![s(11), s(14), s(10), s(12)]);
        assert_eq!(indices, vec![1, 4, 0, 2]);
    }

    /// The replica is sent the command's one clock reading for a `*` item, so that reading is
    /// what the item must store. An item that read the clock for itself could land a
    /// millisecond after the timestamp replicated for it, and after another `*` item's.
    #[test]
    fn a_now_timestamp_is_the_commands_one_clock_reading() {
        // Nowhere near the real clock, so a second reading of it cannot pass for this one.
        let now: Timestamp = 1_234;
        assert_eq!(item_timestamp(None, "*", now).unwrap(), now);
    }

    #[test]
    fn an_explicit_timestamp_does_not_depend_on_the_clock_reading() {
        let now: Timestamp = 1_234;
        assert_eq!(item_timestamp(Some(5_000), "", now).unwrap(), 5_000);
        assert_eq!(
            item_timestamp(None, "1970-01-01T00:00:01Z", now).unwrap(),
            1_000
        );
        assert!(item_timestamp(None, "not a timestamp", now).is_err());
    }

    #[test]
    fn a_command_with_nothing_accepted_lays_out_nothing() {
        let (samples, indices) = lay_out_by_group([0, 0].into_iter(), std::iter::empty());
        assert!(samples.is_empty() && indices.is_empty());
    }
}
