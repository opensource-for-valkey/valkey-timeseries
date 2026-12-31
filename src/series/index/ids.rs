//! Timeseries ID generation.
//!
//! IDs are 64-bit values laid out as `[ epoch: 24 bits | counter: 40 bits ]`.
//!
//! The generator is one number, the last id issued. It starts unseeded, and whichever comes
//! first seeds it:
//!
//! - **A load.** Every id a whole-RDB load brings, in the persisted index or in a series, is
//!   passed to [`observe_loaded_id`]. Both count: the two can disagree until the post-load
//!   repair, and an id either holds must not be issued again. A restarted process therefore goes
//!   on right above the ids it loaded, and so does a replica after a full sync.
//! - **The first mint**, when nothing was loaded: it draws an epoch at random.
//!
//! A load only ever **raises** the generator. Lowering it in a running process would issue ids
//! again that this process has freed, while a stale-id pass or a paused batched read may still
//! hold them. Nothing in use is above it: neither an id this process issued nor one it loaded.
//!
//! What this gives:
//!
//! - **Uniqueness within a node**, which is all an id needs. A series that arrives carrying an
//!   id from elsewhere (slot import, `RESTORE`, `TS._RESTORE`) gets a fresh local one as it is
//!   indexed (see `index_loaded_series`) and never seeds the generator. Two nodes that loaded
//!   the same RDB issue the same ids, which is harmless.
//! - **Dense postings bitmaps.** The ids of a dataset increment in the low bits across
//!   restarts, so roaring containers fill before a new one opens. An epoch per process start
//!   would cost every long posting list that grows another container per restart.
//! - **No counter to persist.** The position is read off the loaded ids, so a crash, a copied
//!   RDB file or a replica promotion cannot leave a saved counter out of step with them.
//!
//! Epochs `0` and `MAX` hold no generated ID, and a load does not resume in them. Epoch `0` is
//! left to legacy dense `AtomicU64`-era IDs (small integers) and to `id == 0`, which means
//! "unassigned" elsewhere and is the generator's unseeded state. Epoch `MAX` keeps the generator
//! away from the end of the id space, where it would wrap to `0`. A generator that reaches it
//! draws a new epoch, as a first mint does. That takes up to 2^40 (~1.1 trillion) IDs over a
//! dataset's life, or an RDB made to hold an id near the end of the epoch below.
use crate::series::TimeseriesId;
use rand::{RngExt, rng};
use std::sync::atomic::{AtomicU64, Ordering};

pub const EPOCH_BITS: u32 = 24;
pub const COUNTER_BITS: u32 = 40;

const EPOCH_MASK: u64 = (1 << EPOCH_BITS) - 1;
#[cfg(test)]
const COUNTER_MASK: u64 = (1 << COUNTER_BITS) - 1;

/// The first id of epoch `MAX`. Every id issued is below it, and so is every id a load resumes
/// after: were the two to differ, a restart could issue an id again.
pub(in crate::series::index) const RESUMABLE_IDS_END: TimeseriesId = EPOCH_MASK << COUNTER_BITS;

/// The generator's state until a load or a first mint seeds it. Also the "unassigned" id.
const UNSEEDED: u64 = 0;

/// Generates unique timeseries IDs.
///
/// The packed `[epoch | counter]` state lives in a single atomic, so ID
/// generation is one compare-exchange; a counter wrap carries into the
/// epoch bits, so there is no epoch/counter tearing under contention.
pub struct IdGenerator {
    /// The last issued ID, or [`UNSEEDED`].
    state: AtomicU64,
}

// Module-level generator for the free-function API
static DEFAULT_GENERATOR: IdGenerator = IdGenerator::new();

impl IdGenerator {
    /// An unseeded generator: see the module docs for what seeds it.
    pub const fn new() -> Self {
        IdGenerator {
            state: AtomicU64::new(UNSEEDED),
        }
    }

    /// Create a generator with a fixed epoch. The epoch is truncated to
    /// [EPOCH_BITS]; the counter starts at zero, so the first ID issued is
    /// `epoch << COUNTER_BITS | 1`. Epoch `0` leaves the generator unseeded.
    #[cfg(test)]
    pub fn with_epoch(epoch: u64) -> Self {
        let epoch = epoch & EPOCH_MASK;
        IdGenerator {
            state: AtomicU64::new(epoch << COUNTER_BITS),
        }
    }

    #[cfg(test)]
    fn with_parts(epoch: u64, counter: u64) -> Self {
        let epoch = epoch & EPOCH_MASK;
        IdGenerator {
            state: AtomicU64::new((epoch << COUNTER_BITS) | (counter & COUNTER_MASK)),
        }
    }

    pub fn next_id(&self) -> TimeseriesId {
        let mut last = self.state.load(Ordering::Relaxed);
        loop {
            let next = if last == UNSEEDED || last >= RESUMABLE_IDS_END - 1 {
                // Nothing was loaded, or the ids below epoch `MAX` are used up: draw an epoch.
                (mint_epoch() << COUNTER_BITS) + 1
            } else {
                last + 1
            };
            // Losing the exchange means another thread issued an id or a load raised the
            // generator meanwhile: go on from there, and drop the epoch if one was drawn.
            match self
                .state
                .compare_exchange_weak(last, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return next,
                Err(seen) => last = seen,
            }
        }
    }

    /// Moves the generator up to `id`, one a load brought, so that the ids issued from here on
    /// follow it. Never moves it down.
    ///
    /// An id of epoch `0` or `MAX` is ignored: no generator issues one there (see the module
    /// docs), so going on from below it cannot meet it.
    pub fn observe(&self, id: TimeseriesId) {
        if id >> COUNTER_BITS != 0 && id < RESUMABLE_IDS_END {
            self.state.fetch_max(id, Ordering::Relaxed);
        }
    }

    /// The high bits of the packed state: the generator's epoch, until a counter wrap carries
    /// into them.
    #[cfg(test)]
    pub fn epoch(&self) -> u32 {
        (self.state.load(Ordering::Relaxed) >> COUNTER_BITS) as u32
    }

    #[cfg(test)]
    pub fn extract_epoch(id: TimeseriesId) -> u32 {
        extract_epoch(id)
    }

    #[cfg(test)]
    pub fn extract_counter(id: TimeseriesId) -> u64 {
        extract_counter(id)
    }
}

impl Default for IdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

/// Generate a unique ID using the default generator
pub fn generate() -> TimeseriesId {
    DEFAULT_GENERATOR.next_id()
}

pub fn next_timeseries_id() -> TimeseriesId {
    generate()
}

/// Tells the default generator of an id a load brought: see [`IdGenerator::observe`].
pub(in crate::series::index) fn observe_loaded_id(id: TimeseriesId) {
    DEFAULT_GENERATOR.observe(id);
}

#[cfg(test)]
pub fn extract_epoch(id: TimeseriesId) -> u32 {
    (id >> COUNTER_BITS) as u32
}

#[cfg(test)]
pub fn extract_counter(id: TimeseriesId) -> u64 {
    id & COUNTER_MASK
}

/// Draw an epoch. `0` is reserved (legacy dense IDs and the unassigned sentinel), and so is
/// `MAX` (see the module docs).
fn mint_epoch() -> u64 {
    let mut rng = rng();
    loop {
        let epoch = rng.random::<u64>() & EPOCH_MASK;
        if epoch != 0 && epoch != EPOCH_MASK {
            return epoch;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_id_generation() {
        let generator = IdGenerator::with_epoch(42);
        let id1 = generator.next_id();
        let id2 = generator.next_id();

        assert_ne!(id1, id2, "IDs should be unique");
        assert!(id2 > id1, "IDs should be strictly increasing");
    }

    #[test]
    fn test_first_id_is_counter_one() {
        let generator = IdGenerator::with_epoch(7);
        let id = generator.next_id();

        assert_eq!(extract_epoch(id), 7);
        assert_eq!(extract_counter(id), 1);
        assert_ne!(id, 0, "no generated ID may be the unassigned sentinel");
    }

    #[test]
    fn test_epoch_truncation() {
        let generator = IdGenerator::with_epoch(u64::MAX);
        assert_eq!(generator.epoch() as u64, EPOCH_MASK);
    }

    #[test]
    fn test_extract_roundtrip() {
        let generator = IdGenerator::with_epoch(0x00AB_CDEF);
        let id = generator.next_id();

        assert_eq!(extract_epoch(id), 0x00AB_CDEF);
        assert_eq!(extract_counter(id), 1);
        assert_eq!(IdGenerator::extract_epoch(id), extract_epoch(id));
        assert_eq!(IdGenerator::extract_counter(id), extract_counter(id));
    }

    #[test]
    fn test_minted_epoch_bounds() {
        for _ in 0..64 {
            let epoch = mint_epoch();
            assert_ne!(epoch, 0, "epoch 0 is reserved for legacy IDs");
            assert_ne!(epoch, EPOCH_MASK, "epoch MAX is reserved");
            assert!(epoch <= EPOCH_MASK);
        }
    }

    #[test]
    fn test_default_generator_epoch() {
        let id = generate();
        let epoch = extract_epoch(id) as u64;

        assert_ne!(epoch, 0);
        assert_ne!(epoch, EPOCH_MASK);
    }

    #[test]
    fn test_counter_wrap_carries_into_epoch() {
        let generator = IdGenerator::with_parts(5, COUNTER_MASK - 1);

        let id1 = generator.next_id();
        assert_eq!(extract_epoch(id1), 5);
        assert_eq!(extract_counter(id1), COUNTER_MASK);

        let id2 = generator.next_id();
        assert_eq!(
            extract_epoch(id2),
            6,
            "counter wrap should carry into epoch"
        );
        assert_eq!(extract_counter(id2), 0);
        assert!(id2 > id1, "IDs remain strictly increasing across a wrap");
    }

    #[test]
    fn test_concurrent_generation() {
        use std::sync::Arc;
        use std::thread;

        let generator = Arc::new(IdGenerator::with_epoch(1));
        let mut handles = vec![];
        let mut ids = std::collections::HashSet::new();

        for _ in 0..10 {
            let gen_ = Arc::clone(&generator);
            handles.push(thread::spawn(move || {
                (0..100).map(|_| gen_.next_id()).collect::<Vec<_>>()
            }));
        }

        for handle in handles {
            let thread_ids = handle.join().unwrap();
            for id in thread_ids {
                assert!(!ids.contains(&id), "Duplicate ID found: {}", id);
                ids.insert(id);
            }
        }

        assert_eq!(ids.len(), 1000, "Should have 1000 unique IDs");
    }

    #[test]
    fn test_free_functions() {
        let id1 = generate();
        let id2 = next_timeseries_id();

        // Not "the same epoch": a load in another test may raise the default generator between
        // the two calls.
        assert!(id2 > id1, "default generator IDs are strictly increasing");
    }

    #[test]
    fn test_an_unseeded_generator_draws_its_epoch_at_the_first_mint() {
        let generator = IdGenerator::new();
        assert_eq!(generator.epoch(), 0, "nothing drawn before the first mint");

        let id = generator.next_id();
        let epoch = extract_epoch(id) as u64;
        assert!(epoch != 0 && epoch != EPOCH_MASK);
        assert_eq!(extract_counter(id), 1);
        assert_eq!(generator.next_id(), id + 1, "and keeps it");
    }

    #[test]
    fn test_a_load_seeds_an_unseeded_generator_right_above_its_ids() {
        let generator = IdGenerator::new();
        let loaded = (0x00AB_CDEF << COUNTER_BITS) | 500;
        // Keys load in hash order: the highest id wins, wherever it comes.
        for id in [loaded - 100, loaded, loaded - 1] {
            generator.observe(id);
        }
        assert_eq!(generator.next_id(), loaded + 1, "no fresh epoch is drawn");
    }

    #[test]
    fn test_observe_never_lowers_the_generator() {
        let generator = IdGenerator::with_parts(9, 1000);
        // Below what this process has issued: an earlier epoch, and the generator's own.
        generator.observe((3 << COUNTER_BITS) | 5_000_000);
        generator.observe((9 << COUNTER_BITS) | 400);
        assert_eq!(generator.next_id(), (9 << COUNTER_BITS) | 1001);
    }

    #[test]
    fn test_observe_raises_a_seeded_generator() {
        let generator = IdGenerator::with_parts(9, 1000);
        generator.observe((9 << COUNTER_BITS) | 4000);
        assert_eq!(generator.next_id(), (9 << COUNTER_BITS) | 4001);

        // A full sync from a primary with a higher epoch.
        generator.observe((12 << COUNTER_BITS) | 7);
        assert_eq!(generator.next_id(), (12 << COUNTER_BITS) | 8);
    }

    #[test]
    fn test_observe_ignores_ids_of_the_epochs_no_generator_issues() {
        let generator = IdGenerator::new();
        for id in [0, 12_345, EPOCH_MASK << COUNTER_BITS, u64::MAX] {
            generator.observe(id);
        }
        assert_eq!(generator.epoch(), 0, "still unseeded");

        let seeded = IdGenerator::with_parts(9, 1000);
        seeded.observe(u64::MAX);
        assert_eq!(seeded.next_id(), (9 << COUNTER_BITS) | 1001);
    }

    /// Ids issued after the last one below epoch `MAX` must be ids the next load resumes after.
    /// If they were in epoch `MAX`, that load would ignore them, go back to the last id below,
    /// and issue them a second time.
    #[test]
    fn test_ids_stay_unique_across_a_restart_at_the_last_resumable_id() {
        let mut held = vec![RESUMABLE_IDS_END - 2];
        for _process in 0..3 {
            let generator = IdGenerator::new();
            held.iter().for_each(|&id| generator.observe(id));
            for _ in 0..3 {
                let id = generator.next_id();
                assert!(!held.contains(&id), "{id:#x} is issued twice");
                held.push(id);
            }
        }
        for id in held {
            assert!(id >> COUNTER_BITS != 0 && id < RESUMABLE_IDS_END, "{id:#x}");
        }
    }

    #[test]
    fn test_concurrent_first_mints_share_one_epoch() {
        let generator = IdGenerator::new();
        let mut ids: Vec<TimeseriesId> = std::thread::scope(|scope| {
            let mint = || (0..100).map(|_| generator.next_id()).collect::<Vec<_>>();
            let threads: Vec<_> = (0..8).map(|_| scope.spawn(mint)).collect();
            threads
                .into_iter()
                .flat_map(|thread| thread.join().unwrap())
                .collect()
        });
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 800, "no id is issued twice");
        assert_eq!(ids[799] - ids[0], 799, "one run, from one draw");
    }
}
