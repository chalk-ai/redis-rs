use std::collections::{HashSet, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use rand::Rng;

use super::circuit_breaker::{ReadCircuitBreaker, ReadCircuitBreakerConfig, ReadOutcome};
use super::interface::{
    ClusterTopology, ReadCandidates, ReadRoutingStrategy, ReadRoutingStrategyFactory, Replicas,
};
use crate::cluster_handling::NodeAddress;
use crate::cluster_handling::slot_range_map::SlotRangeMap;

struct ShardSelection {
    selected_replica: Option<NodeAddress>,
    replicas: Arc<[NodeAddress]>,
    // Indices into `replicas`, best rendezvous score first, so `ranked[0]` is
    // the selected replica. Reads fall back along this order while the
    // breaker has the preferred replica open.
    ranked: Arc<[usize]>,
    // One-based index into `replicas`; zero means no replica is connected.
    active_replica: AtomicUsize,
}

impl ShardSelection {
    fn new(seed: u64, primary: &NodeAddress, replicas: &[NodeAddress]) -> Self {
        let ranked = rank_replicas(seed, primary, replicas);
        let selected_replica = ranked.first().map(|&index| replicas[index].clone());
        let active_replica = ranked.first().map_or(0, |&index| index + 1);
        Self {
            selected_replica,
            replicas: replicas.into(),
            ranked: ranked.into(),
            active_replica: AtomicUsize::new(active_replica),
        }
    }

    fn update_connected_nodes(&self, connected_nodes: &HashSet<NodeAddress>) {
        let active_replica = self
            .selected_replica
            .as_ref()
            .filter(|selected| connected_nodes.contains(*selected))
            .and_then(|selected| self.replicas.iter().position(|replica| replica == selected))
            .or_else(|| {
                self.replicas
                    .iter()
                    .position(|replica| connected_nodes.contains(replica))
            })
            .map_or(0, |index| index + 1);
        self.active_replica.store(active_replica, Ordering::Relaxed);
    }

    fn mark_connected(&self, connected_node: &NodeAddress) {
        let current = self.active_replica.load(Ordering::Relaxed);
        let connected_index = self
            .replicas
            .iter()
            .position(|replica| replica == connected_node)
            .map(|index| index + 1);
        let selected_index = self
            .selected_replica
            .as_ref()
            .and_then(|selected| self.replicas.iter().position(|replica| replica == selected))
            .map(|index| index + 1);

        if let Some(connected_index) = connected_index {
            if current == 0 || Some(connected_index) == selected_index {
                self.active_replica
                    .store(connected_index, Ordering::Relaxed);
            }
        }
    }

    fn active_replica(&self) -> Option<&NodeAddress> {
        self.active_replica
            .load(Ordering::Relaxed)
            .checked_sub(1)
            .and_then(|index| self.replicas.get(index))
    }

    fn ranked_replicas(&self) -> impl Iterator<Item = &NodeAddress> {
        self.ranked.iter().map(|&index| &self.replicas[index])
    }
}

/// Gives each cluster connection affinity to one uniformly selected replica per shard.
///
/// A connection-specific random seed and rendezvous hashing choose the replica. This
/// keeps the choice stable across unchanged topology refreshes, avoids depending on
/// replica ordering, and only remaps the connections affected by replica membership
/// changes.
///
/// For normal keyed commands, the strategy eagerly maintains every primary plus one
/// replica per shard. Commands routed to all nodes use transient connections for omitted
/// replicas. Explicit-address routing, redirects, and failure recovery can still open a
/// retained connection on demand; a later topology refresh restores the eager set.
///
/// If the selected replica is not connected, optional reads use the primary instead of
/// opening a new connection on every request. Replica-required reads keep trying a
/// replica, and any already-connected replica is preferred. The original affinity is
/// restored when its connection becomes available again.
///
/// # Circuit breaker
///
/// By default the strategy keeps a [`ReadCircuitBreaker`], shared by every
/// connection created from the same strategy value and by its clones, that
/// skips replicas which answered `LOADING` or `MASTERDOWN` or failed several
/// reads in a row. While a connection's usual replica is open, its reads go to
/// the next replica in that connection's rendezvous order that the breaker lets
/// through, so the skipped replica's load spreads evenly over the shard's other
/// replicas. When every replica of a shard is open, reads that allow it go to
/// the primary; a replica-only read still goes to its usual replica. After the
/// breaker's open duration one probe read is sent to the skipped replica, and a
/// reply closes the breaker and restores the original affinity.
pub struct UniformRandom {
    seed: u64,
    slots: Arc<RwLock<SlotRangeMap<Arc<ShardSelection>>>>,
    circuit_breaker: Option<ReadCircuitBreaker>,
}

impl UniformRandom {
    /// Creates a new `UniformRandom` read-routing strategy factory with the
    /// default [`ReadCircuitBreakerConfig`].
    ///
    /// Each cluster connection created from this factory receives an independent
    /// random seed and therefore makes independent per-shard replica selections.
    /// All of those connections share one circuit breaker.
    // Not `Default`: the strategy implements `ReadRoutingStrategyFactory`
    // itself so connections can share the breaker, and a `Default` impl would
    // conflict with the blanket factory impl.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self::with_seed(rand::rng().random())
    }

    /// Replaces the circuit breaker with a new one using `config`.
    pub fn with_circuit_breaker(mut self, config: ReadCircuitBreakerConfig) -> Self {
        self.circuit_breaker = Some(ReadCircuitBreaker::new(config));
        self
    }

    /// Disables the circuit breaker, so reads always go to the selected
    /// replica while it is connected.
    pub fn without_circuit_breaker(mut self) -> Self {
        self.circuit_breaker = None;
        self
    }

    /// Returns the circuit breaker shared by this strategy's connections and
    /// clones, if enabled.
    pub fn circuit_breaker(&self) -> Option<&ReadCircuitBreaker> {
        self.circuit_breaker.as_ref()
    }

    fn with_seed(seed: u64) -> Self {
        Self {
            seed,
            slots: Arc::new(RwLock::new(SlotRangeMap::new())),
            circuit_breaker: Some(ReadCircuitBreaker::default()),
        }
    }

    /// A strategy with `seed` that shares this one's circuit breaker and
    /// starts with empty routing state.
    fn sibling(&self, seed: u64) -> Self {
        Self {
            seed,
            slots: Arc::new(RwLock::new(SlotRangeMap::new())),
            circuit_breaker: self.circuit_breaker.clone(),
        }
    }

    #[cfg(test)]
    fn selected_replica_for_slot(&self, slot: u16) -> Option<NodeAddress> {
        self.slots
            .read()
            .expect("Lock poisoned")
            .get(slot)
            .and_then(|selection| selection.selected_replica.clone())
    }
}

/// Clones keep the seed, and so the replica affinity, and share the circuit
/// breaker. Routing state is rebuilt on the clone's next topology change.
impl Clone for UniformRandom {
    fn clone(&self) -> Self {
        self.sibling(self.seed)
    }
}

impl ReadRoutingStrategyFactory for UniformRandom {
    fn create_strategy(&self) -> Box<dyn ReadRoutingStrategy> {
        Box::new(self.sibling(rand::rng().random()))
    }
}

fn replica_score(seed: u64, primary: &NodeAddress, replica: &NodeAddress) -> u64 {
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    primary.hash(&mut hasher);
    replica.hash(&mut hasher);
    hasher.finish()
}

/// Orders replica indices by rendezvous score, best first.
fn rank_replicas(seed: u64, primary: &NodeAddress, replicas: &[NodeAddress]) -> Vec<usize> {
    let mut ranked: Vec<usize> = (0..replicas.len()).collect();
    ranked.sort_by(|&left, &right| {
        let (left, right) = (&replicas[left], &replicas[right]);
        replica_score(seed, primary, right)
            .cmp(&replica_score(seed, primary, left))
            .then_with(|| right.cmp(left))
    });
    ranked
}

#[cfg(test)]
fn choose_uniform_replica(
    seed: u64,
    primary: &NodeAddress,
    replicas: &[NodeAddress],
) -> Option<NodeAddress> {
    rank_replicas(seed, primary, replicas)
        .first()
        .map(|&index| replicas[index].clone())
}

fn find_candidate<'a>(replicas: &Replicas<'a>, node: &NodeAddress) -> Option<&'a NodeAddress> {
    replicas.iter().find(|replica| *replica == node)
}

impl ReadRoutingStrategy for UniformRandom {
    fn clone_for_refresh(&self) -> Option<Box<dyn ReadRoutingStrategy>> {
        Some(Box::new(self.clone()))
    }

    fn on_topology_changed(&self, topology: ClusterTopology) {
        let mut slots = SlotRangeMap::new();
        for shard in topology.shards() {
            let selection = Arc::new(ShardSelection::new(
                self.seed,
                shard.primary(),
                shard.replicas(),
            ));
            for &(start, end) in shard.slot_ranges() {
                slots.insert(start, end, Arc::clone(&selection));
            }
        }

        *self.slots.write().expect("Lock poisoned") = slots;
    }

    fn eager_connection_nodes(&self, topology: &ClusterTopology) -> Option<HashSet<NodeAddress>> {
        let mut nodes = HashSet::new();
        for shard in topology.shards() {
            nodes.insert(shard.primary().clone());
            let Some(selected) = rank_replicas(self.seed, shard.primary(), shard.replicas())
                .first()
                .map(|&index| shard.replicas()[index].clone())
            else {
                continue;
            };
            // Keep the shard's other replicas connected while the selected one
            // is open, so a topology refresh does not prune the connection
            // reads are falling back to.
            let selected_open = self
                .circuit_breaker
                .as_ref()
                .is_some_and(|breaker| breaker.is_open(&selected));
            if selected_open {
                nodes.extend(shard.replicas().iter().cloned());
            } else {
                nodes.insert(selected);
            }
        }
        Some(nodes)
    }

    fn on_connections_changed(&self, connected_nodes: &HashSet<NodeAddress>) {
        for selection in self.slots.read().expect("Lock poisoned").values() {
            selection.update_connected_nodes(connected_nodes);
        }
    }

    fn on_connection_added(&self, connected_node: &NodeAddress) {
        for selection in self.slots.read().expect("Lock poisoned").values() {
            selection.mark_connected(connected_node);
        }
    }

    fn supports_read_fallback(&self) -> bool {
        true
    }

    fn tracks_node_health(&self) -> bool {
        self.circuit_breaker.is_some()
    }

    fn on_read_outcome(&self, node: &NodeAddress, outcome: ReadOutcome) {
        if let Some(breaker) = &self.circuit_breaker {
            breaker.record(node, outcome);
        }
    }

    fn route_read<'a>(&self, candidates: &ReadCandidates<'a>) -> &'a NodeAddress {
        let slots = self.slots.read().expect("Lock poisoned");
        let selection = slots.get(candidates.slot());
        let replicas = match candidates {
            ReadCandidates::AnyNode(c) => c.replicas(),
            ReadCandidates::ReplicasOnly(c) => c.replicas(),
        };
        let active_replica = selection
            .and_then(|selection| selection.active_replica())
            .and_then(|active| find_candidate(replicas, active));
        let usual = match candidates {
            ReadCandidates::AnyNode(_) => active_replica,
            ReadCandidates::ReplicasOnly(_) => active_replica.or_else(|| {
                selection
                    .and_then(|selection| selection.selected_replica.as_ref())
                    .and_then(|selected| find_candidate(replicas, selected))
            }),
        };

        if let (Some(breaker), Some(selection), Some(usual)) =
            (&self.circuit_breaker, selection, usual)
        {
            // `is_available` grants a pending probe as a side effect, so ask
            // only about nodes in the order reads would go to them and stop
            // at the first one it lets through.
            if breaker.is_available(usual) {
                return usual;
            }
            let fallback = selection
                .ranked_replicas()
                .filter(|replica| *replica != usual)
                .filter_map(|replica| find_candidate(replicas, replica))
                .find(|replica| breaker.is_available(replica));
            if let Some(replica) = fallback {
                return replica;
            }
            if let ReadCandidates::AnyNode(c) = candidates {
                return c.primary();
            }
            return usual;
        }

        match candidates {
            ReadCandidates::AnyNode(c) => usual.unwrap_or_else(|| c.primary()),
            ReadCandidates::ReplicasOnly(_) => usual.unwrap_or_else(|| replicas.first()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_handling::read_routing::{Replicas, Shard};

    fn node(host: &str, port: u16) -> NodeAddress {
        NodeAddress::from_parts(host.into(), port)
    }

    fn topology() -> ClusterTopology {
        ClusterTopology::from_shards(vec![
            Shard::new(
                vec![(0, 1000)],
                node("primary1", 6379),
                vec![
                    node("replica1a", 6379),
                    node("replica1b", 6379),
                    node("replica1c", 6379),
                ],
            ),
            Shard::new(
                vec![(1001, 2000)],
                node("primary2", 6379),
                vec![node("replica2a", 6379), node("replica2b", 6379)],
            ),
        ])
    }

    #[test]
    fn refresh_clone_preserves_affinity_and_isolates_routing_state() {
        let strategy = UniformRandom::with_seed(42);
        let topology = topology();
        strategy.on_topology_changed(topology.clone());
        let cloned = strategy.clone_for_refresh().unwrap();
        assert_eq!(
            cloned.eager_connection_nodes(&topology),
            strategy.eager_connection_nodes(&topology)
        );
        let expected = strategy.selected_replica_for_slot(1).unwrap();
        let shard = topology.shard_for_slot(1).unwrap();
        let candidates =
            ReadCandidates::any_node(1, shard.primary(), Replicas::new(shard.replicas()).unwrap());
        cloned.on_topology_changed(ClusterTopology::from_shards(vec![]));
        assert_eq!(strategy.route_read(&candidates), &expected);
    }

    #[test]
    fn eagerly_connects_to_all_primaries_and_one_replica_per_shard() {
        let strategy = UniformRandom::with_seed(42);
        let topology = topology();
        strategy.on_topology_changed(topology.clone());

        let eager_nodes = strategy.eager_connection_nodes(&topology).unwrap();
        assert_eq!(eager_nodes.len(), 4);
        for shard in topology.shards() {
            assert!(eager_nodes.contains(shard.primary()));
            assert_eq!(
                shard
                    .replicas()
                    .iter()
                    .filter(|replica| eager_nodes.contains(*replica))
                    .count(),
                1
            );
            let selected = strategy
                .selected_replica_for_slot(shard.slot_ranges()[0].0)
                .unwrap();
            assert!(eager_nodes.contains(&selected));
        }
    }

    #[test]
    fn routes_to_the_eagerly_selected_replica() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());

        let selected = strategy.selected_replica_for_slot(1).unwrap();
        let primary = node("primary1", 6379);
        let replicas = [
            node("replica1a", 6379),
            node("replica1b", 6379),
            node("replica1c", 6379),
        ];
        let candidates = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        assert_eq!(strategy.route_read(&candidates), &selected);
    }

    #[test]
    fn routes_around_an_unavailable_selected_replica_without_losing_affinity() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());

        let primary = node("primary1", 6379);
        let replicas = [
            node("replica1a", 6379),
            node("replica1b", 6379),
            node("replica1c", 6379),
        ];
        let selected = strategy.selected_replica_for_slot(1).unwrap();
        let fallback = replicas
            .iter()
            .find(|replica| *replica != &selected)
            .unwrap()
            .clone();

        strategy.on_connections_changed(&HashSet::from([primary.clone()]));
        let any_node = ReadCandidates::any_node(
            1,
            &primary,
            Replicas::new(&replicas).expect("replicas are non-empty"),
        );
        let replicas_only = ReadCandidates::replicas_only(
            1,
            Replicas::new(&replicas).expect("replicas are non-empty"),
        );
        assert_eq!(strategy.route_read(&any_node), &primary);
        assert_eq!(strategy.route_read(&replicas_only), &selected);

        strategy.on_connections_changed(&HashSet::from([primary.clone(), fallback.clone()]));
        assert_eq!(strategy.route_read(&any_node), &fallback);
        assert_eq!(strategy.route_read(&replicas_only), &fallback);

        strategy.on_connections_changed(&HashSet::from([primary.clone(), selected.clone()]));
        assert_eq!(strategy.route_read(&any_node), &selected);
    }

    #[test]
    fn selection_is_stable_across_refresh_and_replica_order() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());
        let selected = strategy.selected_replica_for_slot(1);

        strategy.on_topology_changed(ClusterTopology::from_shards(vec![Shard::new(
            vec![(0, 500), (1000, 1500)],
            node("primary1", 6379),
            vec![
                node("replica1c", 6379),
                node("replica1a", 6379),
                node("replica1b", 6379),
            ],
        )]));

        assert_eq!(strategy.selected_replica_for_slot(1), selected);
        assert_eq!(strategy.selected_replica_for_slot(1200), selected);
    }

    #[test]
    fn adding_a_replica_only_remaps_seeds_that_select_the_new_replica() {
        let primary = node("primary", 6379);
        let old_replicas = [node("replica-a", 6379), node("replica-b", 6379)];
        let new_replica = node("replica-c", 6379);
        let new_replicas = [
            old_replicas[0].clone(),
            old_replicas[1].clone(),
            new_replica.clone(),
        ];

        for seed in 0..1024 {
            let old = choose_uniform_replica(seed, &primary, &old_replicas).unwrap();
            let new = choose_uniform_replica(seed, &primary, &new_replicas).unwrap();
            if new != new_replica {
                assert_eq!(new, old);
            }
        }
    }

    #[test]
    fn selection_is_uniform_across_connection_seeds() {
        let primary = node("primary", 6379);
        let replicas = [
            node("replica-a", 6379),
            node("replica-b", 6379),
            node("replica-c", 6379),
        ];
        let mut counts = [0usize; 3];

        for seed in 0..4096 {
            let selected = choose_uniform_replica(seed, &primary, &replicas).unwrap();
            let index = replicas
                .iter()
                .position(|replica| replica == &selected)
                .unwrap();
            counts[index] += 1;
        }

        let expected = 4096 / replicas.len();
        for count in counts {
            assert!(count.abs_diff(expected) < expected / 10, "{counts:?}");
        }
    }

    fn shard1() -> (NodeAddress, [NodeAddress; 3]) {
        (
            node("primary1", 6379),
            [
                node("replica1a", 6379),
                node("replica1b", 6379),
                node("replica1c", 6379),
            ],
        )
    }

    fn ranked_shard1(seed: u64) -> Vec<NodeAddress> {
        let (primary, replicas) = shard1();
        rank_replicas(seed, &primary, &replicas)
            .into_iter()
            .map(|index| replicas[index].clone())
            .collect()
    }

    #[test]
    fn rank_order_starts_with_the_selected_replica() {
        let (primary, replicas) = shard1();
        for seed in 0..256 {
            let ranked = ranked_shard1(seed);
            assert_eq!(ranked.len(), replicas.len());
            assert_eq!(
                Some(&ranked[0]),
                choose_uniform_replica(seed, &primary, &replicas).as_ref()
            );
        }
    }

    #[test]
    fn circuit_breaker_is_enabled_by_default() {
        let strategy = UniformRandom::new();
        assert!(strategy.circuit_breaker().is_some());
        assert!(strategy.tracks_node_health());
        assert!(strategy.supports_read_fallback());
    }

    #[test]
    fn routes_around_an_open_selected_replica_in_rank_order() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        assert_eq!(
            strategy.selected_replica_for_slot(1).as_ref(),
            Some(&ranked[0])
        );

        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());
        let replicas_only = ReadCandidates::replicas_only(1, Replicas::new(&replicas).unwrap());

        strategy.on_read_outcome(&ranked[0], ReadOutcome::Unavailable);
        assert_eq!(strategy.route_read(&any_node), &ranked[1]);
        assert_eq!(strategy.route_read(&replicas_only), &ranked[1]);

        strategy.on_read_outcome(&ranked[1], ReadOutcome::Unavailable);
        assert_eq!(strategy.route_read(&any_node), &ranked[2]);
        assert_eq!(strategy.route_read(&replicas_only), &ranked[2]);
    }

    #[test]
    fn opens_after_consecutive_failures() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        strategy.on_read_outcome(&ranked[0], ReadOutcome::Failed);
        strategy.on_read_outcome(&ranked[0], ReadOutcome::Failed);
        assert_eq!(strategy.route_read(&any_node), &ranked[0]);
        strategy.on_read_outcome(&ranked[0], ReadOutcome::Failed);
        assert_eq!(strategy.route_read(&any_node), &ranked[1]);
    }

    #[test]
    fn all_replicas_open_sends_optional_reads_to_the_primary() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        for replica in &replicas {
            strategy.on_read_outcome(replica, ReadOutcome::Unavailable);
        }

        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());
        let replicas_only = ReadCandidates::replicas_only(1, Replicas::new(&replicas).unwrap());
        assert_eq!(strategy.route_read(&any_node), &primary);
        assert_eq!(strategy.route_read(&replicas_only), &ranked[0]);
    }

    #[test]
    fn a_successful_probe_restores_affinity() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        strategy.on_read_outcome(&ranked[0], ReadOutcome::Unavailable);
        assert_eq!(strategy.route_read(&any_node), &ranked[1]);

        let breaker = strategy.circuit_breaker().unwrap();
        let later = std::time::Instant::now() + std::time::Duration::from_secs(3600);
        assert!(breaker.is_available_at(&ranked[0], later));
        strategy.on_read_outcome(&ranked[0], ReadOutcome::Responded);
        assert!(!breaker.is_open(&ranked[0]));
        assert_eq!(strategy.route_read(&any_node), &ranked[0]);
    }

    #[test]
    fn eager_set_keeps_all_replicas_of_a_shard_whose_selected_replica_is_open() {
        let strategy = UniformRandom::with_seed(42);
        let topology = topology();
        strategy.on_topology_changed(topology.clone());
        let ranked = ranked_shard1(42);

        strategy.on_read_outcome(&ranked[0], ReadOutcome::Unavailable);
        let eager_nodes = strategy.eager_connection_nodes(&topology).unwrap();
        for shard in topology.shards() {
            assert!(eager_nodes.contains(shard.primary()));
            let connected = shard
                .replicas()
                .iter()
                .filter(|replica| eager_nodes.contains(*replica))
                .count();
            if shard.replicas().contains(&ranked[0]) {
                assert_eq!(connected, shard.replicas().len());
            } else {
                assert_eq!(connected, 1);
            }
        }
    }

    #[test]
    fn connections_from_one_factory_share_the_breaker_but_not_the_seed() {
        let factory = UniformRandom::new();
        let (primary, replicas) = shard1();
        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        let mut selections = HashSet::new();
        for _ in 0..64 {
            let connection = factory.create_strategy();
            connection.on_topology_changed(topology());
            selections.insert(connection.route_read(&any_node).clone());
        }
        assert!(selections.len() > 1, "{selections:?}");

        let first = factory.create_strategy();
        let second = factory.create_strategy();
        first.on_read_outcome(&replicas[0], ReadOutcome::Unavailable);
        assert!(factory.circuit_breaker().unwrap().is_open(&replicas[0]));
        second.on_topology_changed(topology());
        for _ in 0..16 {
            assert_ne!(second.route_read(&any_node), &replicas[0]);
        }
    }

    #[test]
    fn refresh_clone_shares_the_breaker() {
        let strategy = UniformRandom::with_seed(42);
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        let cloned = strategy.clone_for_refresh().unwrap();
        cloned.on_read_outcome(&ranked[0], ReadOutcome::Unavailable);
        assert_eq!(strategy.route_read(&any_node), &ranked[1]);
    }

    #[test]
    fn breaker_can_be_disabled() {
        let strategy = UniformRandom::with_seed(42).without_circuit_breaker();
        assert!(!strategy.tracks_node_health());
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        strategy.on_read_outcome(&ranked[0], ReadOutcome::Unavailable);
        assert_eq!(strategy.route_read(&any_node), &ranked[0]);
    }

    #[test]
    fn custom_breaker_config_is_used() {
        let config = ReadCircuitBreakerConfig {
            failure_threshold: 1,
            ..ReadCircuitBreakerConfig::default()
        };
        let strategy = UniformRandom::with_seed(42).with_circuit_breaker(config);
        assert_eq!(strategy.circuit_breaker().unwrap().config(), &config);
        strategy.on_topology_changed(topology());
        let (primary, replicas) = shard1();
        let ranked = ranked_shard1(42);
        let any_node = ReadCandidates::any_node(1, &primary, Replicas::new(&replicas).unwrap());

        strategy.on_read_outcome(&ranked[0], ReadOutcome::Failed);
        assert_eq!(strategy.route_read(&any_node), &ranked[1]);
    }
}
