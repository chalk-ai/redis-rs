use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rand::{Rng, rng};

use crate::cluster_handling::NodeAddress;
use crate::cluster_handling::client::ClusterParams;
use crate::cluster_handling::read_routing::{ClusterTopology, NodeAvailabilityZoneDiscoveryState};
use crate::cluster_handling::slot_map::{SLOT_SIZE, SlotMap};
use crate::{ConnectionInfo, ErrorKind, RedisError, RedisResult};

const ERROR_REFRESH_FLOOR: Duration = Duration::from_secs(1);
const NO_PERIODIC_DEADLINE: u64 = u64::MAX;

/// One snapshot can be used for a complete routing attempt, without holding a lock.
#[derive(Default)]
pub(super) struct TopologySnapshot {
    pub(super) slots: SlotMap,
    pub(super) generation: u64,
    /// The generation of the last full discovery, independent of MOVED updates.
    pub(super) refresh_generation: u64,
    topology: OnceLock<ClusterTopology>,
}

impl TopologySnapshot {
    pub(super) fn topology(&self) -> &ClusterTopology {
        self.topology.get_or_init(|| self.slots.topology())
    }
}

#[derive(Default)]
struct State {
    snapshot: Arc<TopologySnapshot>,
    moved_generations: HashMap<u16, u64>,
    foreground: Option<Arc<RefreshWaiter>>,
    periodic: Option<PeriodicRefresh>,
    next_moved_refresh: Duration,
    next_error_refresh: Duration,
    next_periodic_refresh: Option<Duration>,
}

enum PeriodicRefresh {
    Running,
    Superseded,
}

/// The discovery and slot state shared by a synchronous client and its connections.
pub(crate) struct SharedTopology {
    state: Mutex<State>,
    generation: AtomicU64,
    initial_nodes: Arc<[ConnectionInfo]>,
    created_at: Instant,
    /// Nanoseconds since `created_at`. Disabled while a discovery is active so
    /// requests avoid taking the mutex even if that discovery runs past its interval.
    next_periodic_refresh: AtomicU64,
    min_slot_refresh_interval: Duration,
    periodic_topology_refresh: Duration,
    pub(super) az_discovery: Arc<NodeAvailabilityZoneDiscoveryState>,
}

impl SharedTopology {
    pub(crate) fn new(initial_nodes: Arc<[ConnectionInfo]>, params: &ClusterParams) -> Self {
        Self {
            state: Mutex::default(),
            generation: AtomicU64::new(0),
            initial_nodes,
            created_at: Instant::now(),
            next_periodic_refresh: AtomicU64::new(NO_PERIODIC_DEADLINE),
            min_slot_refresh_interval: params.min_slot_refresh_interval,
            periodic_topology_refresh: params.periodic_topology_refresh,
            az_discovery: Arc::default(),
        }
    }

    pub(crate) fn initial_nodes(&self) -> &[ConnectionInfo] {
        &self.initial_nodes
    }

    pub(super) fn snapshot(&self) -> Arc<TopologySnapshot> {
        Arc::clone(&self.state.lock().unwrap().snapshot)
    }

    pub(super) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn publish(&self, state: &mut State, snapshot: TopologySnapshot) {
        let generation = snapshot.generation;
        state.snapshot = Arc::new(snapshot);
        self.generation.store(generation, Ordering::Release);
    }

    fn periodic_due(&self) -> bool {
        let next = self.next_periodic_refresh.load(Ordering::Relaxed);
        next != NO_PERIODIC_DEADLINE && self.created_at.elapsed().as_nanos() >= u128::from(next)
    }

    fn rearm_periodic(&self, state: &State) {
        if state.foreground.is_none() && state.periodic.is_none() {
            let next = state
                .next_periodic_refresh
                .and_then(|next| u64::try_from(next.as_nanos()).ok())
                .unwrap_or(NO_PERIODIC_DEADLINE);
            self.next_periodic_refresh.store(next, Ordering::Relaxed);
        }
    }

    pub(super) fn begin_refresh(self: &Arc<Self>, reason: RefreshReason) -> Refresh {
        if reason == RefreshReason::Periodic && !self.periodic_due() {
            return Refresh::Skip;
        }
        let mut state = self.state.lock().unwrap();
        if matches!(reason, RefreshReason::Bootstrap(observed) if state.snapshot.refresh_generation != observed)
        {
            return Refresh::Skip;
        }
        if let Some(waiter) = &state.foreground {
            return match reason {
                RefreshReason::Bootstrap(_) | RefreshReason::Required | RefreshReason::Error => {
                    Refresh::Wait(Arc::clone(waiter))
                }
                RefreshReason::Moved | RefreshReason::Periodic => Refresh::Skip,
            };
        }
        if state.periodic.is_some()
            && matches!(reason, RefreshReason::Periodic | RefreshReason::Moved)
        {
            return Refresh::Skip;
        }

        let now = self.created_at.elapsed();
        let due = match reason {
            RefreshReason::Bootstrap(_) | RefreshReason::Required => true,
            RefreshReason::Moved => now >= state.next_moved_refresh,
            RefreshReason::Error => now >= state.next_error_refresh,
            RefreshReason::Periodic => state.next_periodic_refresh.is_some_and(|next| now >= next),
        };
        if !due {
            return Refresh::Skip;
        }

        state.next_periodic_refresh = (!self.periodic_topology_refresh.is_zero())
            .then(|| refresh_deadline(now, self.periodic_topology_refresh, 0.75..1.25));
        self.next_periodic_refresh
            .store(NO_PERIODIC_DEADLINE, Ordering::Relaxed);
        if reason == RefreshReason::Periodic {
            state.periodic = Some(PeriodicRefresh::Running);
        } else {
            // Once foreground recovery starts, the earlier periodic reply can
            // be stale even if foreground discovery fails. Keep its slot busy
            // until the worker exits so another periodic query cannot pile up.
            if let Some(periodic) = &mut state.periodic {
                *periodic = PeriodicRefresh::Superseded;
            }
            state.foreground = Some(Arc::new(RefreshWaiter::default()));
            state.next_moved_refresh =
                refresh_deadline(now, self.min_slot_refresh_interval, 0.5..1.5);
            state.next_error_refresh = refresh_deadline(now, ERROR_REFRESH_FLOOR, 0.5..1.5);
        }

        Refresh::Start(RefreshTask {
            shared: Arc::clone(self),
            active: true,
            generation: state.snapshot.generation,
            reason,
        })
    }

    pub(super) fn record_moved(
        &self,
        observed: &TopologySnapshot,
        hints: impl IntoIterator<Item = (u16, NodeAddress)>,
    ) {
        self.apply_moved_hints(observed, hints, false);
    }

    /// A successful full discovery can supersede a hint while its target is
    /// being checked, even when the discovered owner is unchanged.
    pub(super) fn record_deferred_moved(
        &self,
        observed: &TopologySnapshot,
        hints: impl IntoIterator<Item = (u16, NodeAddress)>,
    ) {
        self.apply_moved_hints(observed, hints, true);
    }

    fn apply_moved_hints(
        &self,
        observed: &TopologySnapshot,
        hints: impl IntoIterator<Item = (u16, NodeAddress)>,
        require_current_refresh: bool,
    ) {
        let mut updates: Vec<_> = hints.into_iter().collect();
        if updates.is_empty() {
            return;
        }

        let mut state = self.state.lock().unwrap();
        let current = &state.snapshot;
        if require_current_refresh && current.refresh_generation != observed.refresh_generation {
            return;
        }
        updates.retain(|(slot, addr)| {
            let owner = current.slots.primary_for_slot(*slot);
            *slot < SLOT_SIZE
                && owner != Some(addr)
                && owner == observed.slots.primary_for_slot(*slot)
                && state
                    .moved_generations
                    .get(slot)
                    .is_none_or(|generation| *generation <= observed.generation)
        });
        if updates.is_empty() {
            return;
        }

        let generation = current.generation + 1;
        let refresh_generation = current.refresh_generation;
        let mut slots = current.slots.clone();
        state
            .moved_generations
            .extend(updates.iter().map(|(slot, _)| (*slot, generation)));
        if updates.len() == 1 {
            let (slot, addr) = updates.pop().unwrap();
            slots.update_slot(slot, addr);
        } else {
            slots.update_slots(updates);
        }
        self.publish(
            &mut state,
            TopologySnapshot {
                slots,
                generation,
                refresh_generation,
                topology: OnceLock::new(),
            },
        );
    }
}

fn refresh_deadline(now: Duration, interval: Duration, jitter: Range<f64>) -> Duration {
    if interval.is_zero() {
        return now;
    }
    let interval = Duration::try_from_secs_f64(interval.as_secs_f64() * rng().random_range(jitter))
        .unwrap_or(Duration::MAX);
    now.saturating_add(interval)
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum RefreshReason {
    /// The caller's observed full-refresh generation, or zero at first bootstrap.
    Bootstrap(u64),
    Required,
    Moved,
    Error,
    Periodic,
}

pub(super) enum Refresh {
    Skip,
    Wait(Arc<RefreshWaiter>),
    Start(RefreshTask),
}

#[derive(Default)]
pub(super) struct RefreshWaiter {
    result: Mutex<Option<RedisResult<()>>>,
    completed: Condvar,
}

impl RefreshWaiter {
    pub(super) fn wait(&self) -> RedisResult<()> {
        let result = self
            .completed
            .wait_while(self.result.lock().unwrap(), |result| result.is_none())
            .unwrap();
        result.as_ref().unwrap().clone()
    }
}

/// An elected refresh runs discovery outside the lock. Dropping the task also
/// releases waiters if discovery unwinds or its worker fails to spawn.
pub(super) struct RefreshTask {
    shared: Arc<SharedTopology>,
    active: bool,
    generation: u64,
    reason: RefreshReason,
}

impl RefreshTask {
    pub(super) fn finish(mut self, result: RedisResult<SlotMap>) -> RedisResult<()> {
        self.active = false;
        self.complete(result)
    }

    fn complete(&self, result: RedisResult<SlotMap>) -> RedisResult<()> {
        let mut state = self.shared.state.lock().unwrap();
        let waiter = if self.reason == RefreshReason::Periodic {
            if matches!(state.periodic.take(), Some(PeriodicRefresh::Superseded)) {
                self.shared.rearm_periodic(&state);
                drop(state);
                return result.map(|_| ());
            }
            None
        } else {
            state.foreground.take()
        };
        let result = result.map(|mut slots| {
            let current = &state.snapshot;
            // The reply describes an earlier topology for slots moved while
            // discovery was in flight. Keep those observations, and use the
            // discovered map for the other slots and its replica metadata.
            let moved_during_discovery = state
                .moved_generations
                .iter()
                .filter(|&(_, generation)| *generation > self.generation)
                .filter_map(|(&slot, _)| {
                    current
                        .slots
                        .primary_for_slot(slot)
                        .cloned()
                        .map(|addr| (slot, addr))
                });
            slots.update_slots(moved_during_discovery);
            let generation = current.generation + 1;
            self.shared.publish(
                &mut state,
                TopologySnapshot {
                    slots,
                    generation,
                    refresh_generation: generation,
                    topology: OnceLock::new(),
                },
            );
            if self.reason == RefreshReason::Periodic {
                state.next_moved_refresh = refresh_deadline(
                    self.shared.created_at.elapsed(),
                    self.shared.min_slot_refresh_interval,
                    0.5..1.5,
                );
            }
        });
        self.shared.rearm_periodic(&state);
        drop(state);
        if let Some(waiter) = waiter {
            *waiter.result.lock().unwrap() = Some(result.clone());
            waiter.completed.notify_all();
        }
        result
    }
}

impl Drop for RefreshTask {
    fn drop(&mut self) {
        if self.active {
            let _ = self.complete(Err(RedisError::from((
                ErrorKind::Client,
                "Cluster topology refresh was interrupted",
            ))));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_handling::slot_map::SlotRange;

    fn slots(primary: &NodeAddress) -> SlotMap {
        SlotMap::from_slots(vec![SlotRange::new(
            0,
            SLOT_SIZE - 1,
            primary.clone(),
            Vec::new(),
        )])
    }

    #[test]
    fn warm_bootstrap_prevents_deferred_moves_from_the_previous_refresh() {
        let shared = Arc::new(SharedTopology::new(
            Arc::default(),
            &ClusterParams::default(),
        ));
        let initial = NodeAddress::new("localhost", 6379);
        let target = NodeAddress::new("localhost", 6380);
        let Refresh::Start(bootstrap) = shared.begin_refresh(RefreshReason::Bootstrap(0)) else {
            panic!("expected bootstrap discovery");
        };
        bootstrap.finish(Ok(slots(&initial))).unwrap();
        let observed = shared.snapshot();

        // Discovery finishes while the caller checks that the deferred target
        // is reachable. The discovered owner happens to be the same.
        let reason = RefreshReason::Bootstrap(observed.refresh_generation);
        let Refresh::Start(recovery) = shared.begin_refresh(reason) else {
            panic!("expected warm bootstrap discovery");
        };
        recovery.finish(Ok(slots(&initial))).unwrap();
        assert!(matches!(shared.begin_refresh(reason), Refresh::Skip));

        let generation = shared.generation();
        shared.record_deferred_moved(&observed, [(0, target.clone())]);
        assert_eq!(shared.generation(), generation);
        assert_eq!(shared.snapshot().slots.primary_for_slot(0), Some(&initial));

        shared.record_moved(&observed, [(0, target.clone())]);
        assert_eq!(shared.snapshot().slots.primary_for_slot(0), Some(&target));
    }

    #[test]
    fn failed_recovery_supersedes_periodic_discovery() {
        let shared = Arc::new(SharedTopology::new(
            Arc::default(),
            &ClusterParams {
                periodic_topology_refresh: Duration::from_secs(1),
                ..Default::default()
            },
        ));
        let initial = NodeAddress::new("localhost", 6379);
        let Refresh::Start(bootstrap) = shared.begin_refresh(RefreshReason::Bootstrap(0)) else {
            panic!("expected bootstrap discovery");
        };
        bootstrap.finish(Ok(slots(&initial))).unwrap();
        let initial_generation = shared.generation();

        {
            let mut state = shared.state.lock().unwrap();
            state.next_periodic_refresh = Some(Duration::ZERO);
            shared.rearm_periodic(&state);
        }
        let Refresh::Start(periodic) = shared.begin_refresh(RefreshReason::Periodic) else {
            panic!("expected periodic discovery");
        };
        shared.state.lock().unwrap().next_error_refresh = Duration::ZERO;
        let Refresh::Start(recovery) = shared.begin_refresh(RefreshReason::Error) else {
            panic!("expected foreground recovery to proceed while periodic is pending");
        };
        let Refresh::Wait(sibling) = shared.begin_refresh(RefreshReason::Error) else {
            panic!("expected the sibling to join foreground recovery");
        };
        let failure = RedisError::from((ErrorKind::Io, "mock discovery failed"));
        assert!(recovery.finish(Err(failure)).is_err());
        assert!(sibling.wait().is_err());

        // Even after the new deadline expires, the superseded periodic query
        // still occupies the periodic slot and healthy requests skip the lock.
        shared.state.lock().unwrap().next_periodic_refresh = Some(Duration::ZERO);
        assert!(!shared.periodic_due());
        assert!(matches!(
            shared.begin_refresh(RefreshReason::Periodic),
            Refresh::Skip
        ));
        let stale = NodeAddress::new("localhost", 6380);
        periodic.finish(Ok(slots(&stale))).unwrap();
        assert_eq!(shared.generation(), initial_generation);
        assert_eq!(shared.snapshot().slots.primary_for_slot(0), Some(&initial));
        assert!(shared.periodic_due());
    }

    #[test]
    fn maximum_refresh_intervals_do_not_overflow() {
        let shared = Arc::new(SharedTopology::new(
            Arc::default(),
            &ClusterParams {
                min_slot_refresh_interval: Duration::MAX,
                periodic_topology_refresh: Duration::MAX,
                ..Default::default()
            },
        ));
        let Refresh::Start(bootstrap) = shared.begin_refresh(RefreshReason::Bootstrap(0)) else {
            panic!("expected bootstrap discovery");
        };
        bootstrap
            .finish(Ok(slots(&NodeAddress::new("localhost", 6379))))
            .unwrap();

        assert!(matches!(
            shared.begin_refresh(RefreshReason::Periodic),
            Refresh::Skip
        ));
        assert!(matches!(
            shared.begin_refresh(RefreshReason::Moved),
            Refresh::Skip
        ));
    }
}
