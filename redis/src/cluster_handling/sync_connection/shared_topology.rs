use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rand::{Rng, rng};

use crate::cluster_handling::NodeAddress;
use crate::cluster_handling::client::ClusterParams;
use crate::cluster_handling::read_routing::{ClusterTopology, NodeAvailabilityZoneDiscoveryState};
use crate::cluster_handling::slot_map::{SLOT_SIZE, SlotMap};
use crate::{ConnectionInfo, ErrorKind, RedisError, RedisResult};

const ERROR_REFRESH_FLOOR: Duration = Duration::from_secs(1);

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
    in_flight: Option<Arc<RefreshWaiter>>,
    next_moved_refresh: Option<Instant>,
    next_error_refresh: Option<Instant>,
    next_periodic_refresh: Option<Instant>,
}

/// The discovery and slot state shared by a synchronous client and its connections.
pub(crate) struct SharedTopology {
    state: Mutex<State>,
    initial_nodes: Arc<[ConnectionInfo]>,
    min_slot_refresh_interval: Duration,
    periodic_topology_refresh: Duration,
    pub(super) az_discovery: Arc<NodeAvailabilityZoneDiscoveryState>,
}

impl SharedTopology {
    pub(crate) fn new(initial_nodes: Arc<[ConnectionInfo]>, params: &ClusterParams) -> Self {
        Self {
            state: Mutex::default(),
            initial_nodes,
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

    pub(super) fn begin_refresh(self: &Arc<Self>, reason: RefreshReason) -> Refresh {
        if reason == RefreshReason::Periodic && self.periodic_topology_refresh.is_zero() {
            return Refresh::Skip;
        }
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        let due = match reason {
            RefreshReason::Bootstrap => state.snapshot.refresh_generation == 0,
            RefreshReason::Required => true,
            RefreshReason::Moved => state.next_moved_refresh.is_none_or(|next| now >= next),
            RefreshReason::Error => state.next_error_refresh.is_none_or(|next| now >= next),
            RefreshReason::Periodic => state.next_periodic_refresh.is_some_and(|next| now >= next),
        };
        if !due {
            return Refresh::Skip;
        }
        if let Some(waiter) = &state.in_flight {
            return match reason {
                RefreshReason::Bootstrap | RefreshReason::Required => {
                    Refresh::Wait(Arc::clone(waiter))
                }
                _ => Refresh::Skip,
            };
        }

        state.next_periodic_refresh =
            refresh_deadline(now, self.periodic_topology_refresh, 0.75..1.25);
        if !matches!(reason, RefreshReason::Periodic) {
            state.next_moved_refresh =
                refresh_deadline(now, self.min_slot_refresh_interval, 0.5..1.5);
            state.next_error_refresh = refresh_deadline(now, ERROR_REFRESH_FLOOR, 0.5..1.5);
        }

        let waiter = Arc::new(RefreshWaiter::default());
        state.in_flight = Some(Arc::clone(&waiter));
        Refresh::Start(RefreshTask {
            shared: Arc::clone(self),
            waiter: Some(waiter),
            generation: state.snapshot.generation,
            reason,
        })
    }

    pub(super) fn record_moved(
        &self,
        observed: &TopologySnapshot,
        hints: impl IntoIterator<Item = (u16, NodeAddress)>,
    ) {
        let mut updates: Vec<_> = hints.into_iter().collect();
        if updates.is_empty() {
            return;
        }

        let mut state = self.state.lock().unwrap();
        let current = &state.snapshot;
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
        state.snapshot = Arc::new(TopologySnapshot {
            slots,
            generation,
            refresh_generation,
            topology: OnceLock::new(),
        });
    }
}

fn refresh_deadline(
    now: Instant,
    interval: Duration,
    jitter: std::ops::Range<f64>,
) -> Option<Instant> {
    (!interval.is_zero()).then(|| now + interval.mul_f64(rng().random_range(jitter)))
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum RefreshReason {
    Bootstrap,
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
    waiter: Option<Arc<RefreshWaiter>>,
    generation: u64,
    reason: RefreshReason,
}

impl RefreshTask {
    pub(super) fn finish(mut self, result: RedisResult<SlotMap>) -> RedisResult<()> {
        let waiter = self.waiter.take().unwrap();
        self.complete(waiter, result)
    }

    fn complete(
        &self,
        waiter: Arc<RefreshWaiter>,
        result: RedisResult<SlotMap>,
    ) -> RedisResult<()> {
        let mut state = self.shared.state.lock().unwrap();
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
            state.snapshot = Arc::new(TopologySnapshot {
                slots,
                generation,
                refresh_generation: generation,
                topology: OnceLock::new(),
            });
            if matches!(self.reason, RefreshReason::Periodic) {
                state.next_moved_refresh = refresh_deadline(
                    Instant::now(),
                    self.shared.min_slot_refresh_interval,
                    0.5..1.5,
                );
            }
        });
        state.in_flight = None;
        *waiter.result.lock().unwrap() = Some(result.clone());
        waiter.completed.notify_all();
        result
    }
}

impl Drop for RefreshTask {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter.take() {
            let _ = self.complete(
                waiter,
                Err(RedisError::from((
                    ErrorKind::Client,
                    "Cluster topology refresh was interrupted",
                ))),
            );
        }
    }
}
