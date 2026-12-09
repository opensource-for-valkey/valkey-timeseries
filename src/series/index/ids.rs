//! Timeseries ID generation.
//!
//! IDs are 64-bit values laid out as `[ epoch: 24 bits | counter: 40 bits ]`.
//!
//! The generator is one number, the last id issued. It starts **unseeded**. Whichever comes
//! first seeds it:
//!
//! - **A load.** Every id a load keeps (`index_series_keep_id`, the persisted index) and every
//!   id its extents had reserved is passed to [`observe_loaded_id`], which moves the generator
//!   up to it. A restarted process therefore goes on issuing ids right above the ones it
//!   loaded, in their epoch, and so does a replica after a full sync.
//! - **The first mint**, when nothing was loaded: it draws an epoch at random.
//!
//! Seeding only ever **raises** the generator. Lowering it inside a running process would
//! issue again ids this process has freed, while a stale-id pass or a paused batched read may
//! still hold them. Above the generator there is nothing: no id this process issued, and none
//! it loaded. A fresh epoch per start, which this replaces, put each process lifetime's ids in
//! roaring containers of their own, so every restart cost a container per posting list that
//! grew afterwards.
//!
//! What the layout gives:
//!
//! - **Uniqueness within a node**, which is all an id needs: a series that arrives carrying a
//!   serialized id (slot import, `RESTORE`, `TS._RESTORE`) is given a fresh local id as it is
//!   indexed (see `index_loaded_series`), and never seeds the generator. Two nodes started
//!   from one RDB issue the same ids, and that is harmless. Nodes that started empty differ
//!   in their epoch.
//! - **Dense postings bitmaps**: the ids of a dataset share their high 24 bits and increment
//!   in the low bits, so roaring containers in the postings index fill completely before a
//!   new one opens.
//! - **Nothing persisted but the ids themselves**: the generator's position is read off the
//!   loaded data, so a crash, a copied RDB file or a replica promotion has no counter to get
//!   out of step with it.
//!
//! Epoch `0` is never drawn and never resumed, so no generated ID can collide with legacy
//! dense `AtomicU64`-era IDs (small integers), and no ID is ever `0` (`id == 0` means
//! "unassigned" elsewhere, and is the generator's unseeded state). Epoch `MAX` is also
//! excluded so a counter wrap — which carries into the epoch bits — cannot land on epoch `0`.
//! A wrap requires exhausting 2^40 (~1.1 trillion) IDs over a dataset's life; the carried
//! epoch is as good as a fresh draw, and minting skips an id that is in use.
use crate::series::TimeseriesId;
use rand::{RngExt, rng};
use std::sync::atomic::{AtomicU64, Ordering};

pub const EPOCH_BITS: u32 = 24;
pub const COUNTER_BITS: u32 = 40;

const EPOCH_MASK: u64 = (1 << EPOCH_BITS) - 1;
#[cfg(test)]
const COUNTER_MASK: u64 = (1 << COUNTER_BITS) - 1;

/// The generator's state before a load or a first mint has seeded it. Also the id that
/// means "unassigned", which is never issued.
const UNSEEDED: u64 = 0;

/// Generates unique timeseries IDs.
///
/// The packed `[epoch | counter]` state lives in a single atomic so ID
/// generation is one wait-free `fetch_add`; a counter wrap carries into the
/// epoch bits, so there is no epoch/counter tearing under contention.
pub struct IdGenerator {
    /// The last issued ID; `fetch_add(1)` issues the next one. [`UNSEEDED`] until a load
    /// or a first mint sets it.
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
        self.reserve(1)
    }

    /// Takes `count` consecutive ids and returns the first.
    pub fn reserve(&self, count: u32) -> TimeseriesId {
        if self.state.load(Ordering::Relaxed) == UNSEEDED {
            // Nothing was loaded: draw an epoch. Losing the exchange means another thread
            // seeded the generator in the meantime, by a draw of its own or from a load.
            let _ = self.state.compare_exchange(
                UNSEEDED,
                mint_epoch() << COUNTER_BITS,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
        self.state.fetch_add(count as u64, Ordering::Relaxed) + 1
    }

    /// Moves the generator up to `id`, an id a load kept or had reserved, so the ids issued
    /// from here on follow it. Never moves the generator down.
    ///
    /// An id of epoch `0` or `MAX` is ignored. No generator issues one (see the module docs),
    /// so it is a legacy id, a hand-made one or a corrupt one, and resuming after it would
    /// put the generator in an epoch it must stay out of.
    pub fn observe(&self, id: TimeseriesId) {
        let epoch = id >> COUNTER_BITS;
        if epoch == 0 || epoch == EPOCH_MASK {
            return;
        }
        self.state.fetch_max(id, Ordering::Relaxed);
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

/// Takes `count` consecutive ids from the default generator and returns the first.
pub fn reserve_ids(count: u32) -> TimeseriesId {
    DEFAULT_GENERATOR.reserve(count)
}

/// Tells the default generator of an id a load kept or had reserved: see
/// [`IdGenerator::observe`].
pub fn observe_loaded_id(id: TimeseriesId) {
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

/// Draw the process-lifetime epoch. `0` is reserved (legacy dense IDs and
/// the unassigned sentinel); `MAX` is excluded so a counter-wrap carry
/// cannot produce epoch `0`.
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
            assert_ne!(epoch, EPOCH_MASK, "epoch MAX would carry into 0");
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
    fn test_reserve_hands_out_a_run_no_later_call_overlaps() {
        let generator = IdGenerator::with_epoch(42);
        let before = generator.next_id();
        let run = generator.reserve(8);
        assert_eq!(run, before + 1, "the run starts at the next id");
        assert_eq!(generator.next_id(), run + 8, "and the 8 ids are taken");
        assert_eq!(IdGenerator::extract_epoch(run + 7), 42);
    }

    #[test]
    fn test_free_functions() {
        let id1 = generate();
        let id2 = next_timeseries_id();

        // Not "the same epoch": another test's load may raise the default generator between
        // the two calls.
        assert!(id2 > id1, "default generator IDs are strictly increasing");
    }

    #[test]
    fn test_an_unseeded_generator_draws_its_epoch_at_the_first_mint() {
        let generator = IdGenerator::new();
        assert_eq!(generator.epoch(), 0, "nothing drawn before the first mint");

        let id = generator.next_id();
        let epoch = extract_epoch(id) as u64;
        assert_ne!(epoch, 0);
        assert_ne!(epoch, EPOCH_MASK);
        assert_eq!(extract_counter(id), 1);
        assert_eq!(generator.next_id(), id + 1, "and keeps it");
    }

    #[test]
    fn test_a_load_seeds_an_unseeded_generator_right_above_its_ids() {
        let generator = IdGenerator::new();
        let loaded = (0x00AB_CDEF << COUNTER_BITS) | 500;
        // In any order: the highest wins.
        generator.observe(loaded - 100);
        generator.observe(loaded);
        generator.observe(loaded - 1);

        assert_eq!(generator.next_id(), loaded + 1, "no fresh epoch is drawn");
        assert_eq!(generator.reserve(8), loaded + 2);
    }

    #[test]
    fn test_observe_never_lowers_the_generator() {
        let generator = IdGenerator::with_parts(9, 1000);
        // A load whose highest id is below what this process has issued: an earlier epoch,
        // and the generator's own.
        generator.observe((3 << COUNTER_BITS) | 5_000_000);
        generator.observe((9 << COUNTER_BITS) | 400);

        assert_eq!(generator.next_id(), (9 << COUNTER_BITS) | 1001);
    }

    #[test]
    fn test_observe_raises_a_seeded_generator() {
        let generator = IdGenerator::with_parts(9, 1000);
        generator.observe((9 << COUNTER_BITS) | 4000);
        assert_eq!(generator.next_id(), (9 << COUNTER_BITS) | 4001);

        // A full sync from a primary whose epoch is the higher one.
        generator.observe((12 << COUNTER_BITS) | 7);
        assert_eq!(generator.next_id(), (12 << COUNTER_BITS) | 8);
    }

    #[test]
    fn test_observe_ignores_ids_of_the_epochs_no_generator_issues() {
        let generator = IdGenerator::new();
        // Legacy dense ids, and the top epoch a hostile payload could push the counter
        // towards a wrap from.
        generator.observe(12_345);
        generator.observe(u64::MAX);
        generator.observe(EPOCH_MASK << COUNTER_BITS);
        assert_eq!(generator.epoch(), 0, "still unseeded");

        let epoch = extract_epoch(generator.next_id()) as u64;
        assert_ne!(epoch, 0);
        assert_ne!(epoch, EPOCH_MASK);

        let seeded = IdGenerator::with_parts(9, 1000);
        seeded.observe(u64::MAX);
        assert_eq!(seeded.next_id(), (9 << COUNTER_BITS) | 1001);
    }

    #[test]
    fn test_concurrent_first_mints_share_one_epoch() {
        use std::sync::Arc;
        use std::thread;

        let generator = Arc::new(IdGenerator::new());
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let generator = Arc::clone(&generator);
                thread::spawn(move || (0..100).map(|_| generator.next_id()).collect::<Vec<_>>())
            })
            .collect();
        let mut ids: Vec<TimeseriesId> = handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect();
        ids.sort_unstable();
        ids.dedup();

        assert_eq!(ids.len(), 800, "no id is issued twice");
        assert_eq!(extract_epoch(ids[0]), extract_epoch(ids[799]));
        assert_eq!(ids[799] - ids[0], 799, "one run, from one draw");
    }
}
