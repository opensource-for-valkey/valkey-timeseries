//! Scheduling decisions for fan-out liveness probes.
//!
//! Everything here is a pure function over `Instant`s and durations: no I/O, no timers, no
//! globals. The request timer's callback asks [`plan_tick`] what to do and acts on the answer, so
//! the rules below are testable without a server.
#![allow(dead_code)] // first caller: Task 8

use super::cluster_map::NodeId;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Probe timings for one request, snapshotted when the request is created.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct ProbeConfig {
    /// How long a target may stay silent before it is first probed, and the gap between a
    /// "present" reply and the next probe.
    pub interval: Duration,
    /// How long a probe may stay unanswered before its target counts as silent.
    pub timeout: Duration,
}

/// Probe state of one target. A target absent from the map has never been probed: its first
/// probe is due at `started + interval`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum ProbeState {
    /// A probe was sent at `sent_at` and has not been answered.
    Outstanding { sent_at: Instant },
    /// Nothing is in flight; the next probe is due at `next_at`.
    Idle { next_at: Instant },
}

/// What the request timer's callback must do.
#[derive(Debug, PartialEq)]
pub(super) enum TickPlan {
    /// The command deadline has passed: ordinary timeout.
    Timeout,
    /// This target's outstanding probe expired (lowest node id among expired ones).
    Silent(NodeId),
    /// Send probes to these (in any order), then wake at `wake_at`.
    Continue {
        probe: Vec<NodeId>,
        wake_at: Instant,
    },
}

/// The probe configuration for a new request, or `None` when it must not be probed: a write, an
/// interval of 0, or a budget too small for a probe to ever fail the request before the ordinary
/// timeout (`interval + timeout >= remaining`).
pub(super) fn probing_for(
    cancellable: bool,
    interval: Duration,
    timeout: Duration,
    remaining: Duration,
) -> Option<ProbeConfig> {
    // A zero timeout cannot happen through the config's range; it is refused here so that a
    // probe's expiry is always after the tick that sent it.
    if !cancellable || interval.is_zero() || timeout.is_zero() {
        return None;
    }
    // Checked sum: a saturated duration can only mean "too large", which is also "do not probe".
    match interval.checked_add(timeout) {
        Some(window) if window < remaining => Some(ProbeConfig { interval, timeout }),
        _ => None,
    }
}

/// Decides what the timer does at `now`.
///
/// `eligible` holds the remote targets that are not in `responded` and not in `unsent`.
/// Timeout and Silent are decided over all targets before any probe is listed, so a tick that
/// ends the request never sends anything. Every `Continue` has `wake_at > now`.
pub(super) fn plan_tick(
    now: Instant,
    deadline: Instant,
    started: Instant,
    cfg: &ProbeConfig,
    eligible: &[NodeId],
    probes: &HashMap<NodeId, ProbeState>,
) -> TickPlan {
    // The command deadline wins every tie, including a probe expiring at the same instant.
    if now >= deadline {
        return TickPlan::Timeout;
    }

    // Decide the abort over all targets before listing any probe, so a tick that ends the
    // request sends nothing.
    let silent = eligible
        .iter()
        .filter(|id| {
            matches!(
                probes.get(*id),
                Some(ProbeState::Outstanding { sent_at }) if now >= *sent_at + cfg.timeout
            )
        })
        .min();
    if let Some(id) = silent {
        return TickPlan::Silent(*id);
    }

    let mut probe = Vec::new();
    let mut wake_at = deadline;
    for id in eligible {
        let due_at = match probes.get(id) {
            // Not expired (checked above): wake when it does.
            Some(ProbeState::Outstanding { sent_at }) => {
                wake_at = wake_at.min(*sent_at + cfg.timeout);
                continue;
            }
            Some(ProbeState::Idle { next_at }) => *next_at,
            None => started + cfg.interval,
        };
        if due_at <= now {
            // A target that is probed now contributes only its new probe's expiry, never its
            // old due time (which is `<= now` and would make the wake `now`).
            probe.push(*id);
            wake_at = wake_at.min(now + cfg.timeout);
        } else {
            wake_at = wake_at.min(due_at);
        }
    }
    TickPlan::Continue { probe, wake_at }
}

/// First wake for a new request: `min(deadline, started + interval)`, or `deadline` when the
/// request is not probed.
pub(super) fn first_wake(
    started: Instant,
    deadline: Instant,
    cfg: Option<&ProbeConfig>,
) -> Instant {
    match cfg {
        Some(cfg) => deadline.min(started + cfg.interval),
        None => deadline,
    }
}

/// Re-arm decision for a "present" reply: `Some(next_at)` when the target's next probe
/// (`now + interval`) falls before the armed wake. O(1): the other targets are not scanned.
pub(super) fn rearm_after_present(
    now: Instant,
    interval: Duration,
    wake_at: Instant,
) -> Option<Instant> {
    let next_at = now + interval;
    (next_at < wake_at).then_some(next_at)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::c_char;

    /// A node id made of one repeated hex digit; ids order like their digits.
    fn node_id(hex_digit: u8) -> NodeId {
        let buf = [hex_digit; 41];
        // SAFETY: `from_raw` reads a full 40-byte id from a 41-byte buffer.
        unsafe { NodeId::from_raw(buf.as_ptr().cast::<c_char>()) }
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn cfg(interval_ms: u64, timeout_ms: u64) -> ProbeConfig {
        ProbeConfig {
            interval: ms(interval_ms),
            timeout: ms(timeout_ms),
        }
    }

    fn outstanding(sent_at: Instant) -> ProbeState {
        ProbeState::Outstanding { sent_at }
    }

    fn idle(next_at: Instant) -> ProbeState {
        ProbeState::Idle { next_at }
    }

    #[test]
    fn node_ids_order_like_their_hex_digits() {
        assert!(node_id(b'1') < node_id(b'2'));
        assert!(node_id(b'9') < node_id(b'a'));
        assert_eq!(
            [node_id(b'c'), node_id(b'3')].iter().min(),
            Some(&node_id(b'3'))
        );
    }

    #[test]
    fn no_probe_before_first_interval() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let plan = plan_tick(
            t0 + ms(200),
            t0 + ms(5000),
            t0,
            &cfg(250, 1000),
            &[a],
            &HashMap::new(),
        );
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(250)
            }
        );
    }

    #[test]
    fn first_wake_is_min_of_deadline_and_interval() {
        let t0 = Instant::now();
        let c = cfg(250, 1000);
        assert_eq!(first_wake(t0, t0 + ms(5000), Some(&c)), t0 + ms(250));
        assert_eq!(first_wake(t0, t0 + ms(100), Some(&c)), t0 + ms(100));
        assert_eq!(first_wake(t0, t0 + ms(5000), None), t0 + ms(5000));
    }

    #[test]
    fn due_target_is_probed_once() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let c = cfg(250, 1000);
        let deadline = t0 + ms(5000);

        let plan = plan_tick(t0 + ms(250), deadline, t0, &c, &[a], &HashMap::new());
        match plan {
            TickPlan::Continue { probe, .. } => assert_eq!(probe, vec![a]),
            other => panic!("expected Continue, got {other:?}"),
        }

        let probes = HashMap::from([(a, outstanding(t0 + ms(250)))]);
        let plan = plan_tick(t0 + ms(500), deadline, t0, &c, &[a], &probes);
        match plan {
            TickPlan::Continue { probe, .. } => assert!(probe.is_empty(), "never retransmitted"),
            other => panic!("expected Continue, got {other:?}"),
        }
    }

    #[test]
    fn expiry_is_inclusive() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let c = cfg(250, 1000);
        let deadline = t0 + ms(5000);
        let probes = HashMap::from([(a, outstanding(t0 + ms(250)))]);

        let before = plan_tick(t0 + ms(1249), deadline, t0, &c, &[a], &probes);
        assert_eq!(
            before,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(1250)
            }
        );
        let at = plan_tick(t0 + ms(1250), deadline, t0, &c, &[a], &probes);
        assert_eq!(at, TickPlan::Silent(a));
    }

    #[test]
    fn timeout_shorter_than_interval() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let deadline = t0 + ms(5000);

        // interval 250, timeout 100: probe at 250, wake at 350, silent at 350.
        let c = cfg(250, 100);
        let plan = plan_tick(t0 + ms(250), deadline, t0, &c, &[a], &HashMap::new());
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![a],
                wake_at: t0 + ms(350)
            }
        );
        let probes = HashMap::from([(a, outstanding(t0 + ms(250)))]);
        assert_eq!(
            plan_tick(t0 + ms(350), deadline, t0, &c, &[a], &probes),
            TickPlan::Silent(a)
        );

        // interval 1000, timeout 100: silent at 1100, not at the next interval.
        let c = cfg(1000, 100);
        let plan = plan_tick(t0 + ms(1000), deadline, t0, &c, &[a], &HashMap::new());
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![a],
                wake_at: t0 + ms(1100)
            }
        );
        let probes = HashMap::from([(a, outstanding(t0 + ms(1000)))]);
        assert_eq!(
            plan_tick(t0 + ms(1100), deadline, t0, &c, &[a], &probes),
            TickPlan::Silent(a)
        );
    }

    #[test]
    fn deadline_wins_tie_and_earlier() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let c = cfg(250, 1000);
        let probes = HashMap::from([(a, outstanding(t0 + ms(250)))]);

        // The probe expires exactly at the deadline.
        assert_eq!(
            plan_tick(t0 + ms(1250), t0 + ms(1250), t0, &c, &[a], &probes),
            TickPlan::Timeout
        );
        // The deadline is already behind us and a probe has expired too.
        assert_eq!(
            plan_tick(t0 + ms(1300), t0 + ms(1000), t0, &c, &[a], &probes),
            TickPlan::Timeout
        );
    }

    #[test]
    fn expired_and_due_on_same_tick_aborts_without_probing() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let b = node_id(b'2');
        let c = cfg(250, 1000);
        // `a` expired at 1250; `b` was never probed and has been due since 250.
        let probes = HashMap::from([(a, outstanding(t0 + ms(250)))]);
        let plan = plan_tick(t0 + ms(1250), t0 + ms(5000), t0, &c, &[a, b], &probes);
        assert_eq!(plan, TickPlan::Silent(a));
    }

    #[test]
    fn several_expired_reports_lowest_id() {
        let t0 = Instant::now();
        let low = node_id(b'2');
        let mid = node_id(b'7');
        let high = node_id(b'c');
        let c = cfg(250, 1000);
        let probes = HashMap::from([
            (high, outstanding(t0 + ms(250))),
            (low, outstanding(t0 + ms(250))),
            (mid, outstanding(t0 + ms(250))),
        ]);
        // List order must not matter.
        let plan = plan_tick(
            t0 + ms(1250),
            t0 + ms(5000),
            t0,
            &c,
            &[high, mid, low],
            &probes,
        );
        assert_eq!(plan, TickPlan::Silent(low));
    }

    #[test]
    fn idle_target_waits_until_next_at() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let c = cfg(250, 1000);
        let deadline = t0 + ms(5000);
        let probes = HashMap::from([(a, idle(t0 + ms(900)))]);

        let plan = plan_tick(t0 + ms(800), deadline, t0, &c, &[a], &probes);
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(900)
            }
        );
        let plan = plan_tick(t0 + ms(900), deadline, t0, &c, &[a], &probes);
        match plan {
            TickPlan::Continue { probe, .. } => assert_eq!(probe, vec![a]),
            other => panic!("expected Continue, got {other:?}"),
        }
    }

    #[test]
    fn due_probe_wakes_at_its_expiry_not_now() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let c = cfg(250, 1000);
        let deadline = t0 + ms(5000);

        // An Idle target whose next_at is now: the wake is the probe's expiry, never `now`.
        let probes = HashMap::from([(a, idle(t0 + ms(900)))]);
        let plan = plan_tick(t0 + ms(900), deadline, t0, &c, &[a], &probes);
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![a],
                wake_at: t0 + ms(1900)
            }
        );

        // Same for a target that was never probed, due at started + interval.
        let plan = plan_tick(t0 + ms(250), deadline, t0, &c, &[a], &HashMap::new());
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![a],
                wake_at: t0 + ms(1250)
            }
        );
    }

    #[test]
    fn wake_is_earliest_of_three() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let b = node_id(b'2');
        let c = cfg(250, 1000);
        let now = t0 + ms(300);

        // deadline 2000, Idle next_at 1500, Outstanding expiry 1300 (sent 300).
        let probes = HashMap::from([(a, idle(t0 + ms(1500))), (b, outstanding(t0 + ms(300)))]);
        let plan = plan_tick(now, t0 + ms(2000), t0, &c, &[a, b], &probes);
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(1300)
            }
        );

        // Idle next_at is the earliest.
        let probes = HashMap::from([(a, idle(t0 + ms(800))), (b, outstanding(t0 + ms(300)))]);
        let plan = plan_tick(now, t0 + ms(2000), t0, &c, &[a, b], &probes);
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(800)
            }
        );

        // The deadline is the earliest.
        let plan = plan_tick(now, t0 + ms(700), t0, &c, &[a, b], &probes);
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(700)
            }
        );
    }

    #[test]
    fn answered_and_unsent_targets_are_not_eligible_so_never_probed_or_expire() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let b = node_id(b'2');
        let c = cfg(250, 1000);
        // `a` has an expired outstanding probe in the map but is not eligible (it answered).
        let probes = HashMap::from([(a, outstanding(t0 + ms(250)))]);
        let plan = plan_tick(t0 + ms(1250), t0 + ms(5000), t0, &c, &[b], &probes);
        match plan {
            TickPlan::Continue { probe, wake_at } => {
                assert_eq!(probe, vec![b]);
                assert_eq!(wake_at, t0 + ms(2250));
            }
            other => panic!("expected Continue, got {other:?}"),
        }
        // No eligible targets at all: the only wake is the deadline.
        let plan = plan_tick(t0 + ms(1250), t0 + ms(5000), t0, &c, &[], &probes);
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(5000)
            }
        );
    }

    #[test]
    fn unprobed_when_probe_window_exceeds_budget() {
        // Task 8's `disabled_probing_rearms_for_the_deadline` covers the same case through the
        // real timer path.
        assert_eq!(probing_for(true, ms(250), ms(1000), ms(1250)), None);
        assert_eq!(
            probing_for(true, ms(250), ms(1000), ms(1251)),
            Some(cfg(250, 1000))
        );
        // A write is never probed.
        assert_eq!(probing_for(false, ms(250), ms(1000), ms(60_000)), None);
        // An interval of 0 turns probing off.
        assert_eq!(probing_for(true, ms(0), ms(1000), ms(60_000)), None);
        // A probe timeout longer than the budget can never act.
        assert_eq!(probing_for(true, ms(250), ms(2000), ms(1500)), None);
        // A zero timeout would make every wake land on `now`.
        assert_eq!(probing_for(true, ms(250), ms(0), ms(60_000)), None);
    }

    #[test]
    fn present_rearm_is_constant_time_decision() {
        let t0 = Instant::now();
        assert_eq!(
            rearm_after_present(t0 + ms(300), ms(250), t0 + ms(1250)),
            Some(t0 + ms(550))
        );
        assert_eq!(
            rearm_after_present(t0 + ms(300), ms(250), t0 + ms(400)),
            None
        );
        // Equal to the armed wake: the timer already fires then.
        assert_eq!(
            rearm_after_present(t0 + ms(300), ms(250), t0 + ms(550)),
            None
        );
    }

    #[test]
    fn every_continue_wakes_strictly_after_now() {
        let t0 = Instant::now();
        let a = node_id(b'1');
        let b = node_id(b'2');
        let c = cfg(250, 100);
        let deadline = t0 + ms(5000);
        // Sweep `now` across the whole window with a few state shapes.
        let shapes: Vec<HashMap<NodeId, ProbeState>> = vec![
            HashMap::new(),
            HashMap::from([(a, idle(t0 + ms(300)))]),
            HashMap::from([(a, outstanding(t0 + ms(250))), (b, idle(t0 + ms(400)))]),
        ];
        for probes in &shapes {
            for step in 0..400 {
                let now = t0 + ms(step * 10);
                if let TickPlan::Continue { wake_at, .. } =
                    plan_tick(now, deadline, t0, &c, &[a, b], probes)
                {
                    assert!(wake_at > now, "wake_at {wake_at:?} not after now {now:?}");
                }
            }
        }
    }
}
