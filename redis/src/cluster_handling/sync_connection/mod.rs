//! This module extends the library to support Redis Cluster.
//!
//! The cluster connection is meant to abstract the fact that a cluster is composed of multiple nodes,
//! and to provide an API which is as close as possible to that of a single node connection. In order to do that,
//! the cluster connection maintains connections to each node in the Redis/ Valkey cluster, and can route
//! requests automatically to the relevant nodes. In cases that the cluster connection receives indications
//! that the cluster topology has changed, it will query nodes in order to find the current cluster topology.
//! If it disconnects from some nodes, it will automatically reconnect to those nodes.
//!
//! Note that pubsub & push sending functionality is not currently provided by this module.
//!
//! # Example
//! ```rust,no_run
//! use redis::TypedCommands;
//! use redis::cluster::ClusterClient;
//!
//! let nodes = vec!["redis://127.0.0.1:6379/", "redis://127.0.0.1:6378/", "redis://127.0.0.1:6377/"];
//! let client = ClusterClient::new(nodes).unwrap();
//! let mut connection = client.get_connection().unwrap();
//!
//! connection.set("test", "test_data").unwrap();
//! let rv = connection.get("test").unwrap().unwrap();
//!
//! assert_eq!(rv.as_str(), "test_data");
//! ```
//!
//! # Pipelining
//! ```rust,no_run
//! use redis::TypedCommands;
//! use redis::cluster::{cluster_pipe, ClusterClient};
//!
//! let nodes = vec!["redis://127.0.0.1:6379/", "redis://127.0.0.1:6378/", "redis://127.0.0.1:6377/"];
//! let client = ClusterClient::new(nodes).unwrap();
//! let mut connection = client.get_connection().unwrap();
//!
//! let key = "test";
//!
//! cluster_pipe()
//!     .rpush(key, "123").ignore()
//!     .ltrim(key, -10, -1).ignore()
//!     .expire(key, 60).ignore()
//!     .exec(&mut connection).unwrap();
//! ```
//!
//! # Sending request to specific node
//! In some cases you'd want to send a request to a specific node in the cluster, instead of
//! letting the cluster connection decide by itself to which node it should send the request.
//! This can happen, for example, if you want to send SCAN commands to each node in the cluster.
//!
//! ```rust,no_run
//! use redis::Commands;
//! use redis::cluster::ClusterClient;
//! use redis::cluster_routing::{ RoutingInfo, SingleNodeRoutingInfo };
//!
//! let nodes = vec!["redis://127.0.0.1:6379/", "redis://127.0.0.1:6378/", "redis://127.0.0.1:6377/"];
//! let client = ClusterClient::new(nodes).unwrap();
//! let mut connection = client.get_connection().unwrap();
//!
//! let routing_info = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress{
//!     host: "redis://127.0.0.1".to_string(),
//!     port: 6378
//! });
//! let _: redis::Value = connection.route_command(&redis::cmd("PING"), routing_info).unwrap();
//! ```
use std::cell::{Cell, Ref, RefCell};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use arcstr::ArcStr;

mod pipeline;
mod shared_topology;

pub(crate) use shared_topology::SharedTopology;
use shared_topology::{Refresh, RefreshReason, TopologySnapshot};

pub use super::NodeAddress;
pub use super::client::{ClusterClient, ClusterClientBuilder};
use super::topology::{
    parse_cluster_shards_availability_zones, parse_hostname_availability_zone,
    parse_info_server_availability_zone, parse_slots,
};
use super::{
    client::ClusterParams,
    read_routing::{
        NodeAvailabilityZoneCoverage, NodeAvailabilityZoneDiscoveryCache,
        NodeAvailabilityZoneDiscoveryMethod, ReadOutcome, ReadRoutingStrategy,
    },
    routing::{Redirect, Route, RoutingInfo},
    slot_map::{SLOT_SIZE, SlotMap, SlotRange},
};
use crate::IntoConnectionInfo;
pub use crate::TlsMode; // Pub for backwards compatibility
use crate::cluster_handling::{get_connection_info, info_server_cmd, shard_cmd, slot_cmd};
use crate::cluster_routing::{
    MultipleNodeRoutingInfo, ResponsePolicy, Routable, SingleNodeRoutingInfo, Slot, SlotAddr,
};
use crate::cmd::{Cmd, cmd};
use crate::commands::is_readonly_cmd;
use crate::connection::{Connection, ConnectionLike, connect};
use crate::errors::{ErrorKind, RedisError, RetryMethod, closed_connection_error};
use crate::parser::parse_redis_value;
use crate::types::{HashMap, RedisResult, Value};
use pipeline::UNROUTABLE_ERROR;
use rand::{rng, seq::IteratorRandom, seq::SliceRandom};

pub use pipeline::{ClusterPipeline, cluster_pipe};

#[derive(Clone)]
enum Input<'a> {
    Slice {
        cmd: &'a [u8],
        routable: Value,
    },
    Cmd(&'a Cmd),
    Commands {
        cmd: &'a [u8],
        offset: usize,
        count: usize,
    },
}

impl<'a> Input<'a> {
    fn send(&'a self, connection: &mut impl ConnectionLike) -> RedisResult<Output> {
        match self {
            Input::Slice { cmd, routable: _ } => connection
                .req_packed_command(cmd)
                .and_then(|value| value.extract_error())
                .map(Output::Single),
            Input::Cmd(cmd) => connection
                .req_command(cmd)
                .and_then(|value| value.extract_error())
                .map(Output::Single),
            Input::Commands { cmd, offset, count } => connection
                .req_packed_commands(cmd, *offset, *count)
                .and_then(Value::extract_error_vec)
                .map(Output::Multi),
        }
    }
}

impl Routable for Input<'_> {
    fn arg_idx(&self, idx: usize) -> Option<&[u8]> {
        match self {
            Input::Slice { cmd: _, routable } => routable.arg_idx(idx),
            Input::Cmd(cmd) => cmd.arg_idx(idx),
            Input::Commands { .. } => None,
        }
    }

    fn position(&self, candidate: &[u8]) -> Option<usize> {
        match self {
            Input::Slice { cmd: _, routable } => routable.position(candidate),
            Input::Cmd(cmd) => cmd.position(candidate),
            Input::Commands { .. } => None,
        }
    }
}

enum Output {
    Single(Value),
    Multi(Vec<Value>),
}

impl From<Output> for Value {
    fn from(value: Output) -> Self {
        match value {
            Output::Single(value) => value,
            Output::Multi(values) => Value::Array(values),
        }
    }
}

impl From<Output> for Vec<Value> {
    fn from(value: Output) -> Self {
        match value {
            Output::Single(value) => vec![value],
            Output::Multi(values) => values,
        }
    }
}

/// Implements the process of connecting to a Redis server
/// and obtaining and configuring a connection handle.
pub trait Connect: Sized {
    /// Connect to a node, returning handle for command execution.
    fn connect<T>(info: T, timeout: Option<Duration>) -> RedisResult<Self>
    where
        T: IntoConnectionInfo;

    /// Sends an already encoded (packed) command into the TCP socket and
    /// does not read a response.  This is useful for commands like
    /// `MONITOR` which yield multiple items.  This needs to be used with
    /// care because it changes the state of the connection.
    fn send_packed_command(&mut self, cmd: &[u8]) -> RedisResult<()>;

    /// Sets the write timeout for the connection.
    ///
    /// If the provided value is `None`, then `send_packed_command` call will
    /// block indefinitely. It is an error to pass the zero `Duration` to this
    /// method.
    fn set_write_timeout(&self, dur: Option<Duration>) -> RedisResult<()>;

    /// Sets the read timeout for the connection.
    ///
    /// If the provided value is `None`, then `recv_response` call will
    /// block indefinitely. It is an error to pass the zero `Duration` to this
    /// method.
    fn set_read_timeout(&self, dur: Option<Duration>) -> RedisResult<()>;

    /// Fetches a single response from the connection.  This is useful
    /// if used in combination with `send_packed_command`.
    fn recv_response(&mut self) -> RedisResult<Value>;

    /// Discards the next `count` in-flight responses instead of handing them to
    /// future readers, realigning a connection whose reader abandoned them
    /// (e.g. a pipeline drain that stopped at a read timeout).
    ///
    /// Returns whether the connection supports this. `false` — the default —
    /// means the caller must not reuse the connection and should discard it,
    /// because unaccounted frames would be served as answers to the wrong
    /// commands.
    fn abandon_responses(&mut self, _count: usize) -> bool {
        false
    }
}

impl Connect for Connection {
    fn connect<T>(info: T, timeout: Option<Duration>) -> RedisResult<Self>
    where
        T: IntoConnectionInfo,
    {
        connect(&info.into_connection_info()?, timeout)
    }

    fn send_packed_command(&mut self, cmd: &[u8]) -> RedisResult<()> {
        Self::send_packed_command(self, cmd)
    }

    fn set_write_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        Self::set_write_timeout(self, dur)
    }

    fn set_read_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        Self::set_read_timeout(self, dur)
    }

    fn recv_response(&mut self) -> RedisResult<Value> {
        Self::recv_response(self)
    }

    fn abandon_responses(&mut self, count: usize) -> bool {
        self.abandon_replies(count);
        true
    }
}

/// Options for creation of connection
#[derive(Clone, Default)]
pub struct ClusterConfig {
    pub(crate) connection_timeout: Option<Duration>,
    pub(crate) response_timeout: Option<Duration>,
    pub(crate) client_name_factory: Option<Arc<super::client::ClientNameFactory>>,
    #[cfg(feature = "cluster-async")]
    pub(crate) async_push_sender: Option<std::sync::Arc<dyn crate::aio::AsyncPushSender>>,
    #[cfg(feature = "cluster-async")]
    pub(crate) async_dns_resolver: Option<std::sync::Arc<dyn crate::io::AsyncDNSResolver>>,
}

impl ClusterConfig {
    /// Creates a new instance of the options with nothing set
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the connection timeout
    pub fn set_connection_timeout(mut self, connection_timeout: std::time::Duration) -> Self {
        self.connection_timeout = Some(connection_timeout);
        self
    }

    /// Sets the response timeout
    pub fn set_response_timeout(mut self, response_timeout: std::time::Duration) -> Self {
        self.response_timeout = Some(response_timeout);
        self
    }

    /// Sets a factory that builds a Redis client name for each cluster node
    /// connection opened by this `ClusterConnection`.
    ///
    /// The name is sent with `CLIENT SETNAME` after the connection enters
    /// cluster-read mode. Errors are ignored so naming never prevents a usable
    /// connection from being established.
    pub fn set_client_name_factory(
        mut self,
        factory: impl Fn(&NodeAddress) -> String + Send + Sync + 'static,
    ) -> Self {
        self.client_name_factory = Some(Arc::new(factory));
        self
    }

    #[cfg(feature = "cluster-async")]
    /// Sets a sender to receive pushed values.
    ///
    /// The sender can be a channel, or an arbitrary function that handles [crate::PushInfo] values.
    /// This will fail client creation if the connection isn't configured for RESP3 communications via the [crate::RedisConnectionInfo::set_protocol] function.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use redis::cluster::ClusterConfig;
    /// let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    /// let config = ClusterConfig::new().set_push_sender(tx);
    /// ```
    ///
    /// ```rust
    /// # use std::sync::{Mutex, Arc};
    /// # use redis::cluster::ClusterConfig;
    /// let messages = Arc::new(Mutex::new(Vec::new()));
    /// let config = ClusterConfig::new().set_push_sender(move |msg|{
    ///     let Ok(mut messages) = messages.lock() else {
    ///         return Err(redis::aio::SendError);
    ///     };
    ///     messages.push(msg);
    ///     Ok(())
    /// });
    pub fn set_push_sender(mut self, sender: impl crate::aio::AsyncPushSender) -> Self {
        self.async_push_sender = Some(std::sync::Arc::new(sender));
        self
    }

    /// Set asynchronous DNS resolver for the underlying TCP connection.
    ///
    /// The parameter resolver must implement the [`crate::io::AsyncDNSResolver`] trait.
    #[cfg(feature = "cluster-async")]
    pub fn set_dns_resolver(mut self, resolver: impl crate::io::AsyncDNSResolver) -> Self {
        self.async_dns_resolver = Some(std::sync::Arc::new(resolver));
        self
    }
}

/// This represents a Redis Cluster connection.
///
/// It stores the underlying connections maintained for each node in the cluster,
/// as well as common parameters for connecting to nodes and executing commands.
pub struct ClusterConnection<C = Connection> {
    topology: Arc<SharedTopology>,
    cached_topology: RefCell<Arc<TopologySnapshot>>,
    connections: RefCell<HashMap<NodeAddress, C>>,
    auto_reconnect: RefCell<bool>,
    read_timeout: RefCell<Option<Duration>>,
    write_timeout: RefCell<Option<Duration>>,
    routing_strategy: Option<Box<dyn ReadRoutingStrategy>>,
    read_fallback_enabled: bool,
    /// The strategy wants read outcomes reported and routes around unhealthy
    /// nodes. Implies `read_fallback_enabled`, so a node that fails a read is
    /// also skipped for the rest of that request.
    tracks_node_health: bool,
    /// The last snapshot and full discovery delivered to this connection's strategy.
    adopted_topology: Cell<(u64, u64)>,
    /// The last full discovery for which this connection prepared eager sockets.
    warmed_topology: Cell<u64>,
    pending_connections: RefCell<Option<PendingConnections<C>>>,
    deferred_pipeline_moves: Cell<Option<DeferredPipelineMoves>>,
    cluster_params: ClusterParams,
}

struct PendingConnections<C> {
    refresh_generation: u64,
    timeouts: (Option<Duration>, Option<Duration>),
    result: mpsc::Receiver<HashMap<NodeAddress, C>>,
}

struct DeferredPipelineMoves {
    snapshot: Arc<TopologySnapshot>,
    hints: HashMap<u16, NodeAddress>,
}

impl<C> ClusterConnection<C> {
    /// Returns the node addresses that currently have open connections.
    ///
    /// This method is intended for diagnostics and tests. The result is a
    /// moment-in-time snapshot and should not be used for routing decisions.
    #[doc(hidden)]
    pub fn connected_node_addresses(&self) -> Vec<NodeAddress> {
        let mut addrs = self
            .connections
            .borrow()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        addrs.sort_unstable();
        addrs
    }

    /// Returns the number of node connections currently held by this cluster connection.
    #[doc(hidden)]
    pub fn connected_node_count(&self) -> usize {
        self.connections.borrow().len()
    }
}

/// Upper bound on the number of worker threads used to open node connections
/// concurrently during a slot/connection refresh. Connecting is network-bound,
/// so this is sized to cover typical clusters in a single wave while still
/// capping the thread and file-descriptor burst for unusually large topologies.
const MAX_CONCURRENT_CONNECTS: usize = 256;

/// Per-refresh worker limit for opening background eager-node connections.
/// Periodic discovery can progress in smaller batches than foreground recovery.
const MAX_BACKGROUND_CONCURRENT_CONNECTS: usize = 8;

impl<C> ClusterConnection<C>
where
    // `Send + 'static` is required so connections can be opened on worker
    // threads during parallel connection refresh (see `refresh_slots`) and by
    // the background periodic refresh (see `refresh_slots_if_due`).
    C: ConnectionLike + Connect + Send + 'static,
{
    pub(crate) fn new(
        cluster_params: ClusterParams,
        topology: Arc<SharedTopology>,
    ) -> RedisResult<Self> {
        let routing_strategy = cluster_params
            .read_routing_factory
            .as_ref()
            .map(|f| f.create_strategy());
        let tracks_node_health = routing_strategy
            .as_deref()
            .is_some_and(ReadRoutingStrategy::tracks_node_health);
        let read_fallback_enabled = tracks_node_health
            || routing_strategy
                .as_deref()
                .is_some_and(ReadRoutingStrategy::supports_read_fallback);

        let connection = Self {
            cached_topology: RefCell::new(topology.snapshot()),
            topology,
            connections: RefCell::new(HashMap::new()),
            auto_reconnect: RefCell::new(true),
            read_timeout: RefCell::new(cluster_params.response_timeout),
            write_timeout: RefCell::new(None),
            routing_strategy,
            read_fallback_enabled,
            tracks_node_health,
            adopted_topology: Cell::new((0, 0)),
            warmed_topology: Cell::new(0),
            pending_connections: RefCell::new(None),
            deferred_pipeline_moves: Cell::new(None),
            cluster_params,
        };
        let discovered = connection.refresh_topology(RefreshReason::Bootstrap(0))?;
        if !discovered && connection.connections.borrow().is_empty() {
            // A warm factory can outlive all the nodes in its cached snapshot.
            // Retry bootstrap against the seeds if no peer has discovered a
            // newer topology since we tried to warm this one.
            connection
                .refresh_topology(RefreshReason::Bootstrap(connection.warmed_topology.get()))?;
        }
        if connection.connections.borrow().is_empty() {
            return Err(RedisError::from((
                ErrorKind::ClusterConnectionNotFound,
                "No usable connections to Redis Cluster nodes",
            )));
        }

        Ok(connection)
    }

    /// Set an auto reconnect attribute.
    /// Default value is true;
    pub fn set_auto_reconnect(&self, value: bool) {
        let mut auto_reconnect = self.auto_reconnect.borrow_mut();
        *auto_reconnect = value;
    }

    /// Sets the write timeout for the connection.
    ///
    /// If the provided value is `None`, then `send_packed_command` call will
    /// block indefinitely. It is an error to pass the zero `Duration` to this
    /// method.
    pub fn set_write_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        // Check if duration is valid before updating local value.
        if dur.is_some() && dur.unwrap().is_zero() {
            return Err(RedisError::from((
                ErrorKind::InvalidClientConfig,
                "Duration should be None or non-zero.",
            )));
        }

        let mut t = self.write_timeout.borrow_mut();
        *t = dur;
        let connections = self.connections.borrow();
        for conn in connections.values() {
            conn.set_write_timeout(dur)?;
        }
        Ok(())
    }

    /// Sets the read timeout for the connection.
    ///
    /// If the provided value is `None`, then `recv_response` call will
    /// block indefinitely. It is an error to pass the zero `Duration` to this
    /// method.
    pub fn set_read_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        // Check if duration is valid before updating local value.
        if dur.is_some() && dur.unwrap().is_zero() {
            return Err(RedisError::from((
                ErrorKind::InvalidClientConfig,
                "Duration should be None or non-zero.",
            )));
        }

        let mut t = self.read_timeout.borrow_mut();
        *t = dur;
        let connections = self.connections.borrow();
        for conn in connections.values() {
            conn.set_read_timeout(dur)?;
        }
        Ok(())
    }

    /// Check that all connections it has are available (`PING` internally).
    #[doc(hidden)]
    pub fn check_connection(&mut self) -> bool {
        <Self as ConnectionLike>::check_connection(self)
    }

    pub(crate) fn execute_pipeline(&mut self, pipe: &ClusterPipeline) -> RedisResult<Vec<Value>> {
        self.send_recv_and_retry_cmds(pipe.commands())
    }

    /// Returns the connection status.
    ///
    /// The connection is open until any `read_response` call received an
    /// invalid response from the server (most likely a closed or dropped
    /// connection, otherwise a Redis protocol error). When using unix
    /// sockets the connection is open until writing a command failed with a
    /// `BrokenPipe` error.
    fn create_initial_connections(&self) -> RedisResult<()> {
        let mut connections = HashMap::with_capacity(self.topology.initial_nodes().len());
        let mut failed_connections = Vec::new();

        for info in self.topology.initial_nodes() {
            let addr = NodeAddress::try_from(&info.addr)?;

            match self.connect(&addr) {
                Ok(mut conn) => {
                    if conn.check_connection() {
                        connections.insert(addr, conn);
                        break;
                    } else {
                        failed_connections.push((
                            addr,
                            RedisError::from((
                                ErrorKind::Io,
                                "Node failed to respond to connection check,",
                            )),
                        ));
                    }
                }
                Err(conn_err) => {
                    failed_connections.push((addr, conn_err));
                }
            }
        }

        if connections.is_empty() {
            // Create a composite description of why connecting to each node failed.
            let detail = if failed_connections.is_empty() {
                "List of initial nodes is empty".to_string()
            } else {
                let mut formatted_detail = "Failed to connect to each cluster node (".to_string();

                for (index, (addr, conn_err)) in failed_connections.into_iter().enumerate() {
                    if index != 0 {
                        formatted_detail += "; ";
                    }
                    use std::fmt::Write;
                    let _ = write!(&mut formatted_detail, "{addr}: {conn_err}");
                }
                formatted_detail += ")";
                formatted_detail
            };

            return Err(RedisError::from((
                ErrorKind::Io,
                "It failed to check startup nodes.",
                detail,
            )));
        }

        *self.connections.borrow_mut() = connections;
        Ok(())
    }

    fn refresh_slots_rate_limited(&self) -> RedisResult<()> {
        self.refresh_topology(RefreshReason::Moved).map(|_| ())
    }

    /// Returns whether a refresh was attempted, including a failed attempt.
    fn refresh_slots_after_error(&self) -> bool {
        !matches!(self.refresh_topology(RefreshReason::Error), Ok(false))
    }

    fn refresh_slots(&self) -> RedisResult<()> {
        self.refresh_topology(RefreshReason::Required).map(|_| ())
    }

    fn refresh_topology(&self, reason: RefreshReason) -> RedisResult<bool> {
        let bootstrap = matches!(reason, RefreshReason::Bootstrap(_));
        let refreshed = match self.topology.begin_refresh(reason) {
            Refresh::Skip => false,
            Refresh::Wait(refresh) => {
                refresh.wait()?;
                if !bootstrap {
                    // The next attempt adopts the published map and opens only
                    // the sockets it needs before background warmup catches up.
                    return Ok(true);
                }
                true
            }
            Refresh::Start(refresh) => {
                let result = (|| {
                    if bootstrap {
                        self.create_initial_connections()?;
                    }
                    let mut slots = self.create_new_slots()?;
                    if let Some(strategy) = self
                        .routing_strategy
                        .as_deref()
                        .filter(|strategy| strategy.requires_node_availability_zones())
                    {
                        slots.set_node_availability_zones(
                            self.discover_node_availability_zones(strategy, &slots),
                        );
                    }
                    Ok(slots)
                })();
                refresh.finish(result)?;
                true
            }
        };

        if refreshed || bootstrap {
            let snapshot = self.topology.snapshot();
            self.adopt_topology(&snapshot);
            let mut nodes: Vec<_> = self.eager_nodes(&snapshot).into_iter().collect();
            nodes.sort_unstable();
            self.refresh_connections(nodes);
            self.warmed_topology.set(snapshot.refresh_generation);
        }

        Ok(refreshed)
    }

    fn refresh_slots_if_due(&self) {
        let Refresh::Start(refresh) = self.topology.begin_refresh(RefreshReason::Periodic) else {
            return;
        };
        let snapshot = self.topology.snapshot();
        let mut candidates: Vec<_> = snapshot
            .slots
            .addresses_for_all_nodes()
            .into_iter()
            .cloned()
            .collect();
        candidates.shuffle(&mut rng());
        for info in self.topology.initial_nodes() {
            if let Ok(addr) = NodeAddress::try_from(&info.addr) {
                if !candidates.contains(&addr) {
                    candidates.push(addr);
                }
            }
        }

        let params = self.cluster_params.clone();
        let zone_cache = self
            .routing_strategy
            .as_deref()
            .filter(|strategy| strategy.requires_node_availability_zones())
            .map(|strategy| self.zone_discovery_cache(strategy));
        let _ = thread::Builder::new()
            .name("redis-topology-refresh".to_owned())
            .spawn(move || {
                let result = discover_topology::<C>(&params, candidates, zone_cache);
                let _ = refresh.finish(result);
            });
    }

    /// Borrow the cached snapshot for one routing attempt. Only a publication
    /// takes the shared lock, and the hot path borrows the Arc without cloning it.
    fn routing_snapshot(&self) -> Ref<'_, Arc<TopologySnapshot>> {
        if self.cached_topology.borrow().generation != self.topology.generation() {
            *self.cached_topology.borrow_mut() = self.topology.snapshot();
        }
        let snapshot = self.cached_topology.borrow();
        let (_, previous_refresh) = self.adopted_topology.get();
        if self.adopt_topology(&snapshot) {
            let mut connections = self.connections.borrow_mut();
            if previous_refresh != snapshot.refresh_generation {
                let eager = self.eager_nodes(&snapshot);
                connections.retain(|addr, _| eager.contains(addr));
            }
            self.notify_connections_changed(&connections);
        }
        self.install_background_connections(&snapshot);
        if self.warmed_topology.get() != snapshot.refresh_generation
            && self.pending_connections.borrow().is_none()
        {
            self.warm_connections_in_background(&snapshot);
        }
        snapshot
    }

    fn adopt_topology(&self, snapshot: &TopologySnapshot) -> bool {
        let (generation, refresh_generation) = self.adopted_topology.get();
        if generation == snapshot.generation {
            return false;
        }
        if refresh_generation != snapshot.refresh_generation {
            self.deferred_pipeline_moves.set(None);
        }
        if let Some(strategy) = &self.routing_strategy {
            strategy.on_topology_changed(snapshot.topology().clone());
        }
        self.adopted_topology
            .set((snapshot.generation, snapshot.refresh_generation));
        true
    }

    fn eager_nodes(&self, snapshot: &TopologySnapshot) -> HashSet<NodeAddress> {
        self.routing_strategy
            .as_deref()
            .and_then(|strategy| strategy.eager_connection_nodes(snapshot.topology()))
            .unwrap_or_else(|| {
                snapshot
                    .slots
                    .addresses_for_all_nodes()
                    .into_iter()
                    .cloned()
                    .collect()
            })
    }

    fn warm_connections_in_background(&self, snapshot: &TopologySnapshot) {
        let connections = self.connections.borrow();
        let work: Vec<_> = self
            .eager_nodes(snapshot)
            .into_iter()
            .filter(|addr| !connections.contains_key(addr))
            .map(|addr| (addr, None))
            .collect();
        if work.is_empty() {
            self.warmed_topology.set(snapshot.refresh_generation);
            return;
        }

        let params = self.cluster_params.clone();
        let timeouts = (*self.read_timeout.borrow(), *self.write_timeout.borrow());
        let (tx, rx) = mpsc::channel();
        let spawned = thread::Builder::new()
            .name("redis-node-warmup".to_owned())
            .spawn(move || {
                let _ = tx.send(open_node_connections::<C>(
                    work,
                    &params,
                    timeouts,
                    MAX_BACKGROUND_CONCURRENT_CONNECTS,
                ));
            });
        if spawned.is_ok() {
            self.warmed_topology.set(snapshot.refresh_generation);
            *self.pending_connections.borrow_mut() = Some(PendingConnections {
                refresh_generation: snapshot.refresh_generation,
                timeouts,
                result: rx,
            });
        }
    }

    fn install_background_connections(&self, snapshot: &TopologySnapshot) {
        let finished = {
            let pending = self.pending_connections.borrow();
            let Some(pending) = pending.as_ref() else {
                return;
            };
            match pending.result.try_recv() {
                Ok(connections) => {
                    Some((pending.refresh_generation, pending.timeouts, connections))
                }
                Err(mpsc::TryRecvError::Empty) => return,
                Err(mpsc::TryRecvError::Disconnected) => None,
            }
        };
        *self.pending_connections.borrow_mut() = None;
        let Some((refresh_generation, (old_read, old_write), opened)) = finished else {
            return;
        };
        if refresh_generation != snapshot.refresh_generation {
            return;
        }

        let read = *self.read_timeout.borrow();
        let write = *self.write_timeout.borrow();
        let mut connections = self.connections.borrow_mut();
        for (addr, conn) in opened {
            if let std::collections::hash_map::Entry::Vacant(entry) = connections.entry(addr)
                && (read == old_read || conn.set_read_timeout(read).is_ok())
                && (write == old_write || conn.set_write_timeout(write).is_ok())
            {
                entry.insert(conn);
            }
        }
        self.notify_connections_changed(&connections);
    }

    fn refresh_connections(&self, nodes: Vec<NodeAddress>) {
        let mut connections = self.connections.borrow_mut();
        let work = nodes
            .into_iter()
            .map(|addr| {
                let existing = connections.remove(&addr);
                (addr, existing)
            })
            .collect();
        *connections = open_node_connections(
            work,
            &self.cluster_params,
            (*self.read_timeout.borrow(), *self.write_timeout.borrow()),
            MAX_CONCURRENT_CONNECTS,
        );
        self.notify_connections_changed(&connections);
    }

    /// Fetches the slot map from the first node whose `CLUSTER SLOTS` reply
    /// covers every slot.
    ///
    /// Any single node may be the wrong one to ask: it may be dead, stalled
    /// past the response timeout, or removed from the cluster by
    /// `CLUSTER RESET` and now claiming no slots at all. So a node that errors
    /// is skipped, and a reply that leaves slots uncovered is kept only as a
    /// fallback for a cluster that really does run with partial coverage.
    /// When no connected node answers, the seed nodes are asked too.
    fn create_new_slots(&self) -> RedisResult<SlotMap> {
        let mut discovery = SlotDiscovery::default();
        let (bound, configured) = (
            self.cluster_params.connection_timeout,
            *self.read_timeout.borrow(),
        );
        let mut consider = |addr: &NodeAddress, conn: &mut C| {
            let reply = with_refresh_timeout(conn, bound, configured, |conn| {
                conn.req_command(&slot_cmd())
            });
            discovery.consider(reply, addr, &self.cluster_params);
            discovery.is_complete()
        };

        let found_complete = self
            .connections
            .borrow_mut()
            .iter_mut()
            .any(|(addr, conn)| consider(addr, conn));
        if !found_complete {
            for info in self.topology.initial_nodes() {
                let Ok(addr) = NodeAddress::try_from(&info.addr) else {
                    continue;
                };
                if let Ok(mut conn) = self.connect(&addr) {
                    if consider(&addr, &mut conn) {
                        break;
                    }
                }
            }
        }

        discovery.finish()
    }

    fn zone_discovery_cache(
        &self,
        strategy: &dyn ReadRoutingStrategy,
    ) -> Arc<dyn NodeAvailabilityZoneDiscoveryCache> {
        strategy
            .node_availability_zone_discovery_cache()
            .unwrap_or_else(|| self.topology.az_discovery.clone())
    }

    fn discover_node_availability_zones(
        &self,
        strategy: &dyn ReadRoutingStrategy,
        slots: &SlotMap,
    ) -> std::collections::HashMap<NodeAddress, ArcStr> {
        let nodes = Self::nodes_for_availability_zone_discovery(slots);
        let cache = self.zone_discovery_cache(strategy);
        let mut best_zones = cache.cached_zones(&nodes);

        if Self::zones_cover_all_nodes(&best_zones, &nodes) {
            self.log_node_availability_zone_coverage(cache.as_ref(), best_zones.len(), nodes.len());
            return best_zones;
        }

        let preferred_method = cache.preferred_method();
        if let Some(method) = preferred_method {
            let mut zones = self.discover_node_availability_zones_with_method(method, slots);
            Self::retain_zones_for_nodes(&mut zones, &nodes);
            if Self::zones_cover_all_nodes(&zones, &nodes) {
                cache.record_success(method, &zones);
                self.log_node_availability_zone_coverage(cache.as_ref(), zones.len(), nodes.len());
                return zones;
            }
            best_zones.extend(zones);
            if Self::zones_cover_all_nodes(&best_zones, &nodes) {
                cache.update_zones(&best_zones);
                self.log_node_availability_zone_coverage(
                    cache.as_ref(),
                    best_zones.len(),
                    nodes.len(),
                );
                return best_zones;
            }
            cache.record_failure(method);
        }

        for method in NodeAvailabilityZoneDiscoveryMethod::ALL {
            if Some(method) == preferred_method {
                continue;
            }
            let mut zones = self.discover_node_availability_zones_with_method(method, slots);
            Self::retain_zones_for_nodes(&mut zones, &nodes);
            if Self::zones_cover_all_nodes(&zones, &nodes) {
                cache.record_success(method, &zones);
                self.log_node_availability_zone_coverage(cache.as_ref(), zones.len(), nodes.len());
                return zones;
            }
            best_zones.extend(zones);
            if Self::zones_cover_all_nodes(&best_zones, &nodes) {
                cache.update_zones(&best_zones);
                self.log_node_availability_zone_coverage(
                    cache.as_ref(),
                    best_zones.len(),
                    nodes.len(),
                );
                return best_zones;
            }
        }

        cache.update_zones(&best_zones);
        self.log_node_availability_zone_coverage(cache.as_ref(), best_zones.len(), nodes.len());
        best_zones
    }

    fn log_node_availability_zone_coverage(
        &self,
        cache: &dyn NodeAvailabilityZoneDiscoveryCache,
        known_nodes: usize,
        total_nodes: usize,
    ) {
        let coverage = NodeAvailabilityZoneCoverage::from_counts(known_nodes, total_nodes);
        if !cache.should_log_coverage(coverage) {
            return;
        }

        match coverage {
            NodeAvailabilityZoneCoverage::None => {
                log::info!(
                    "Zonal read routing requested, but no availability-zone metadata could be discovered for any of {total_nodes} cluster nodes using CLUSTER SHARDS, hostname parsing, or INFO SERVER; falling back to non-zonal replica routing until metadata is available"
                );
            }
            NodeAvailabilityZoneCoverage::Partial => {
                log::info!(
                    "Zonal read routing availability-zone metadata is incomplete ({known_nodes}/{total_nodes} cluster nodes); using known zone metadata where available and falling back to non-zonal replica routing for shards without a local replica"
                );
            }
            NodeAvailabilityZoneCoverage::Complete => {
                log::info!(
                    "Zonal read routing availability-zone metadata is complete ({known_nodes}/{total_nodes} cluster nodes); local replica preference is active for the current topology"
                );
            }
        }
    }

    fn discover_node_availability_zones_with_method(
        &self,
        method: NodeAvailabilityZoneDiscoveryMethod,
        slots: &SlotMap,
    ) -> std::collections::HashMap<NodeAddress, ArcStr> {
        match method {
            NodeAvailabilityZoneDiscoveryMethod::ClusterShards => {
                self.discover_node_availability_zones_with_cluster_shards()
            }
            NodeAvailabilityZoneDiscoveryMethod::InfoServer => {
                self.discover_node_availability_zones_with_info_server(slots)
            }
            NodeAvailabilityZoneDiscoveryMethod::Hostname => {
                self.discover_node_availability_zones_with_hostnames(slots)
            }
        }
    }

    fn nodes_for_availability_zone_discovery(slots: &SlotMap) -> Vec<NodeAddress> {
        let mut nodes = slots.values().flatten().cloned().collect::<Vec<_>>();
        nodes.sort_unstable();
        nodes.dedup();
        nodes
    }

    fn zones_cover_all_nodes(
        zones: &std::collections::HashMap<NodeAddress, ArcStr>,
        nodes: &[NodeAddress],
    ) -> bool {
        !nodes.is_empty() && nodes.iter().all(|node| zones.contains_key(node))
    }

    fn retain_zones_for_nodes(
        zones: &mut std::collections::HashMap<NodeAddress, ArcStr>,
        nodes: &[NodeAddress],
    ) {
        zones.retain(|node, _| nodes.binary_search(node).is_ok());
    }

    fn discover_node_availability_zones_with_cluster_shards(
        &self,
    ) -> std::collections::HashMap<NodeAddress, ArcStr> {
        let mut connections = self.connections.borrow_mut();
        let (bound, configured) = (
            self.cluster_params.connection_timeout,
            *self.read_timeout.borrow(),
        );

        for (addr, conn) in connections.iter_mut() {
            let value = with_refresh_timeout(conn, bound, configured, |conn| {
                conn.req_command(&shard_cmd())
            })
            .and_then(|value| value.extract_error());
            if let Ok(value) = value {
                let zones = parse_cluster_shards_availability_zones(&value, addr.host());
                if !zones.is_empty() {
                    return zones;
                }
            }
        }

        std::collections::HashMap::new()
    }

    fn discover_node_availability_zones_with_info_server(
        &self,
        slots: &SlotMap,
    ) -> std::collections::HashMap<NodeAddress, ArcStr> {
        let mut zones = std::collections::HashMap::new();
        let mut nodes = slots.values().flatten().cloned().collect::<Vec<_>>();
        nodes.sort_unstable();
        nodes.dedup();

        for node in nodes {
            let zone = {
                let mut connections = self.connections.borrow_mut();
                connections
                    .get_mut(&node)
                    .and_then(|conn| self.query_info_server_availability_zone(conn))
            };

            let zone = match zone {
                Some(zone) => Some(zone),
                None => self
                    .connect(&node)
                    .ok()
                    .and_then(|mut conn| self.query_info_server_availability_zone(&mut conn)),
            };

            if let Some(zone) = zone {
                zones.insert(node, zone);
            }
        }

        zones
    }

    fn query_info_server_availability_zone(&self, conn: &mut C) -> Option<ArcStr> {
        let (bound, configured) = (
            self.cluster_params.connection_timeout,
            *self.read_timeout.borrow(),
        );
        let value = with_refresh_timeout(conn, bound, configured, |conn| {
            conn.req_command(&info_server_cmd())
        })
        .and_then(|value| value.extract_error())
        .ok()?;
        let info = crate::from_redis_value::<String>(value).ok()?;
        parse_info_server_availability_zone(&info)
    }

    fn discover_node_availability_zones_with_hostnames(
        &self,
        slots: &SlotMap,
    ) -> std::collections::HashMap<NodeAddress, ArcStr> {
        slots
            .values()
            .flat_map(|slot| slot.into_iter())
            .filter_map(|addr| {
                parse_hostname_availability_zone(addr.host()).map(|zone| (addr.clone(), zone))
            })
            .collect()
    }

    fn connect(&self, node: &NodeAddress) -> RedisResult<C> {
        connect_node(
            node,
            &self.cluster_params,
            *self.read_timeout.borrow(),
            *self.write_timeout.borrow(),
        )
    }

    fn get_connection<'a>(
        &self,
        connections: &'a mut HashMap<NodeAddress, C>,
        slots: &SlotMap,
        route: &Route,
    ) -> (NodeAddress, RedisResult<&'a mut C>) {
        if let Some(addr) = slots.slot_addr_for_route(route, self.routing_strategy.as_deref()) {
            (addr.clone(), self.get_connection_by_addr(connections, addr))
        } else {
            // try a random node next. This is safe if slots are involved
            // as a wrong node would reject the request.
            get_random_connection_or_error(connections)
        }
    }

    fn get_connection_excluding<'a>(
        &self,
        connections: &'a mut HashMap<NodeAddress, C>,
        slots: &SlotMap,
        route: &Route,
        excluded_nodes: &mut Vec<NodeAddress>,
        mut preferred_addr: Option<NodeAddress>,
    ) -> (NodeAddress, RedisResult<&'a mut C>) {
        if route.slot_addr() == SlotAddr::ReplicaRequired {
            return self.get_connection_excluding_slow(
                connections,
                slots,
                route,
                excluded_nodes,
                preferred_addr,
            );
        }

        if excluded_nodes.is_empty() {
            let addr = preferred_addr.take().or_else(|| {
                slots
                    .slot_addr_for_route(route, self.routing_strategy.as_deref())
                    .cloned()
            });
            if let Some(addr) = addr {
                let connection = self.get_connection_by_addr(connections, &addr);
                return (addr, connection);
            }
        }

        self.get_connection_excluding_slow(
            connections,
            slots,
            route,
            excluded_nodes,
            preferred_addr,
        )
    }

    fn get_connection_excluding_slow<'a>(
        &self,
        connections: &'a mut HashMap<NodeAddress, C>,
        slots: &SlotMap,
        route: &Route,
        excluded_nodes: &mut Vec<NodeAddress>,
        mut preferred_addr: Option<NodeAddress>,
    ) -> (NodeAddress, RedisResult<&'a mut C>) {
        let mut last_failure = None;

        loop {
            let addr = {
                preferred_addr
                    .take()
                    .filter(|addr| !excluded_nodes.contains(addr))
                    .or_else(|| {
                        slots
                            .slot_addr_for_route_excluding(
                                route,
                                self.routing_strategy.as_deref(),
                                excluded_nodes,
                            )
                            .cloned()
                    })
            };

            let Some(addr) = addr else {
                return match last_failure {
                    Some((addr, err)) => (addr, Err(err)),
                    None if excluded_nodes.is_empty() => {
                        get_random_connection_or_error(connections)
                    }
                    None => (
                        NodeAddress::default(),
                        Err(RedisError::from((
                            ErrorKind::ClusterConnectionNotFound,
                            "No eligible read connection found",
                        ))),
                    ),
                };
            };

            match self.ensure_connection_by_addr(connections, &addr) {
                Ok(()) => {
                    let return_addr = addr.clone();
                    return (
                        return_addr,
                        connections.get_mut(&addr).ok_or_else(|| {
                            RedisError::from((
                                ErrorKind::ClusterConnectionNotFound,
                                "Couldn't find connection",
                            ))
                        }),
                    );
                }
                Err(err) => {
                    if excluded_nodes.contains(&addr) {
                        return (addr, Err(err));
                    }
                    excluded_nodes.push(addr.clone());
                    last_failure = Some((addr, err));
                }
            }
        }
    }

    fn ensure_connection_by_addr(
        &self,
        connections: &mut HashMap<NodeAddress, C>,
        addr: &NodeAddress,
    ) -> RedisResult<()> {
        if connections.contains_key(addr) {
            return Ok(());
        }

        let conn = self.connect(addr)?;
        connections.insert(addr.clone(), conn);
        if let Some(strategy) = &self.routing_strategy {
            strategy.on_connection_added(addr);
        }
        Ok(())
    }

    fn notify_connections_changed(&self, connections: &HashMap<NodeAddress, C>) {
        if let Some(strategy) = &self.routing_strategy {
            let connected_nodes = connections.keys().cloned().collect();
            strategy.on_connections_changed(&connected_nodes);
        }
    }

    fn uses_read_fallback(&self, route: &Route) -> bool {
        self.read_fallback_enabled
            && matches!(
                route.slot_addr(),
                SlotAddr::ReplicaOptional | SlotAddr::ReplicaRequired
            )
    }

    /// Reports a read's outcome to a health-tracking strategy.
    fn report_read_outcome<T>(&self, addr: &NodeAddress, result: &RedisResult<T>) {
        if !self.tracks_node_health || *addr == NodeAddress::default() {
            return;
        }
        let Some(strategy) = &self.routing_strategy else {
            return;
        };
        let outcome = match result {
            Ok(_) => Some(ReadOutcome::Responded),
            Err(err) => ReadOutcome::from_error(err),
        };
        if let Some(outcome) = outcome {
            strategy.on_read_outcome(addr, outcome);
        }
    }

    /// Reports one outcome per node a pipeline attempt was sent to: the worst
    /// error that node returned, or `Responded`.
    fn report_pipeline_outcomes(&self, node_cmds: &[NodeCmd], failed: &[PipelineCmdFailure]) {
        if !self.tracks_node_health {
            return;
        }
        let Some(strategy) = &self.routing_strategy else {
            return;
        };
        for nc in node_cmds {
            let outcome = failed
                .iter()
                .filter(|failure| failure.addr == nc.addr)
                .filter_map(|failure| ReadOutcome::from_error(&failure.error))
                .max()
                .unwrap_or(ReadOutcome::Responded);
            strategy.on_read_outcome(&nc.addr, outcome);
        }
    }

    /// Skips `addr` for the rest of a read that it answered with `LOADING` or
    /// `MASTERDOWN`, as long as another node can still serve the read. Returns
    /// whether the read now goes elsewhere; if not, the caller keeps the
    /// sleep-and-retry behavior rather than failing for lack of a node.
    fn reroute_unavailable_read(
        &self,
        slots: &SlotMap,
        route: &Route,
        addr: &NodeAddress,
        excluded_nodes: &mut Vec<NodeAddress>,
    ) -> bool {
        if !self.uses_read_fallback(route) {
            return false;
        }
        let newly_excluded = !excluded_nodes.contains(addr);
        if newly_excluded {
            excluded_nodes.push(addr.clone());
        }
        let has_alternative = slots
            .slot_addr_for_route_excluding(route, self.routing_strategy.as_deref(), excluded_nodes)
            .is_some();
        if !has_alternative && newly_excluded {
            excluded_nodes.pop();
        }
        has_alternative
    }

    fn is_cluster_down(err: &RedisError) -> bool {
        err.kind() == ErrorKind::Server(crate::ServerErrorKind::ClusterDown)
    }

    fn note_read_node_failure(
        &self,
        routing: &SingleNodeRoutingInfo,
        addr: &NodeAddress,
        excluded_nodes: &mut Vec<NodeAddress>,
    ) {
        if let SingleNodeRoutingInfo::SpecificNode(route) = routing {
            if self.uses_read_fallback(route) && !excluded_nodes.contains(addr) {
                excluded_nodes.push(addr.clone());
            }
        }
    }

    fn get_connection_by_addr<'a>(
        &self,
        connections: &'a mut HashMap<NodeAddress, C>,
        addr: &NodeAddress,
    ) -> RedisResult<&'a mut C> {
        match connections.entry(addr.clone()) {
            std::collections::hash_map::Entry::Occupied(occupied_entry) => {
                Ok(occupied_entry.into_mut())
            }
            std::collections::hash_map::Entry::Vacant(vacant_entry) => {
                // Create new connection.
                // TODO: error handling
                let conn = self.connect(addr)?;
                let connection = vacant_entry.insert(conn);
                if let Some(strategy) = &self.routing_strategy {
                    strategy.on_connection_added(addr);
                }
                Ok(connection)
            }
        }
    }

    fn acquire_redirect_target(&self, addr: &NodeAddress) -> RedisResult<()> {
        let mut connections = self.connections.borrow_mut();
        if connections.get(addr).is_some_and(|conn| !conn.is_open()) {
            if !*self.auto_reconnect.borrow() {
                return Err(closed_connection_error());
            }
            connections.remove(addr);
            self.notify_connections_changed(&connections);
        }
        self.ensure_connection_by_addr(&mut connections, addr)
    }

    fn get_addr_for_cmd(&self, cmd: &Cmd, slots: &SlotMap) -> RedisResult<NodeAddress> {
        let addr_for_slot = |route: Route| -> Option<NodeAddress> {
            slots
                .slot_addr_for_route(&route, self.routing_strategy.as_deref())
                .cloned()
        };

        let addr = match RoutingInfo::for_routable(cmd) {
            Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random)) => {
                addr_for_slot(Route::with_slot(Slot::new_random(), SlotAddr::Master))
            }
            Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(route))) => {
                addr_for_slot(route)
            }
            _ => fail!(UNROUTABLE_ERROR),
        };
        if let Some(addr) = addr {
            return Ok(addr);
        }
        // The slot map has a gap (e.g. a refresh raced a reshard). Try a random
        // connected node, the same fallback the single-command path uses: slots
        // are involved, so a wrong node rejects the command with a MOVED that
        // teaches the next round the real owner.
        self.connections
            .borrow()
            .keys()
            .choose(&mut rng())
            .cloned()
            .ok_or_else(|| {
                RedisError::from((ErrorKind::ClusterConnectionNotFound, "No connections found"))
            })
    }

    /// Group the `pending` commands into one pipeline per node.
    ///
    /// A pending command carries the redirect, if any, that the previous attempt
    /// told us to follow. That redirect wins over the slot map, and an `ASK`
    /// redirect also gets an `ASKING` written into the pipe immediately before
    /// the command it applies to.
    fn map_cmds_to_nodes(
        &self,
        cmds: &[Cmd],
        pending: &[PendingCmd],
        slots: &SlotMap,
    ) -> RedisResult<Vec<NodeCmd>> {
        let mut cmd_map: HashMap<NodeAddress, NodeCmd> = HashMap::new();

        for pending_cmd in pending {
            let cmd = &cmds[pending_cmd.idx];
            let (addr, is_asking) = match &pending_cmd.redirect {
                Some(Redirect::Moved(addr)) => (addr.clone(), false),
                Some(Redirect::Ask(addr)) => (addr.clone(), true),
                None => (self.get_addr_for_cmd(cmd, slots)?, false),
            };
            let nc = cmd_map
                .entry(addr.clone())
                .or_insert_with(|| NodeCmd::new(addr));
            if is_asking {
                // `ASKING` only covers the command that immediately follows it, so
                // it is written once per redirected command rather than once per
                // pipe, and it adds a response that nothing is waiting for.
                nc.pipe.extend_from_slice(ASKING);
                nc.responses.push(NodeResponse::Asking);
            }
            nc.responses
                .push(NodeResponse::Command(pending_cmd.clone()));
            cmd.write_packed_command(&mut nc.pipe);
        }

        Ok(cmd_map.into_values().collect())
    }

    fn execute_on_all(
        &self,
        input: Input,
        addresses: HashSet<NodeAddress>,
    ) -> Vec<RedisResult<(NodeAddress, Value)>> {
        addresses
            .into_iter()
            .map(|addr| {
                self.request(
                    input.clone(),
                    Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                        host: addr.host().to_string(),
                        port: addr.port(),
                    })),
                )
                .map(|res| match res {
                    Output::Single(value) => (addr, value),
                    // technically this shouldn't be possible, but I prefer not to crash here.
                    Output::Multi(values) => (addr, Value::Array(values)),
                })
            })
            .collect()
    }

    fn execute_on_all_nodes(&self, input: Input) -> Vec<RedisResult<(NodeAddress, Value)>> {
        let addresses = self
            .routing_snapshot()
            .slots
            .addresses_for_all_nodes()
            .into_iter()
            .cloned()
            .collect();
        let preserved_connections = self.routing_strategy.as_ref().map(|_| {
            self.connections
                .borrow()
                .keys()
                .cloned()
                .collect::<HashSet<_>>()
        });
        let results = self.execute_on_all(input, addresses);
        if let Some(preserved_connections) = preserved_connections {
            self.prune_to_eager_connections(&preserved_connections);
        }
        results
    }

    fn prune_to_eager_connections(&self, preserved_connections: &HashSet<NodeAddress>) {
        let Some(strategy) = &self.routing_strategy else {
            return;
        };
        let snapshot = self.routing_snapshot();
        let Some(eager_nodes) = strategy.eager_connection_nodes(snapshot.topology()) else {
            return;
        };
        let mut connections = self.connections.borrow_mut();
        connections.retain(|address, _| {
            eager_nodes.contains(address) || preserved_connections.contains(address)
        });
        self.notify_connections_changed(&connections);
    }

    fn execute_on_all_primaries(&self, input: Input) -> Vec<RedisResult<(NodeAddress, Value)>> {
        let addresses = self
            .routing_snapshot()
            .slots
            .addresses_for_all_primaries()
            .into_iter()
            .cloned()
            .collect();
        self.execute_on_all(input, addresses)
    }

    fn execute_multi_slot(
        &self,
        input: Input,
        routes: &[(Route, Vec<usize>)],
    ) -> Vec<RedisResult<(NodeAddress, Value)>> {
        routes
            .iter()
            .map(|(route, indices)| {
                let snapshot = self.routing_snapshot();
                let addr = snapshot
                    .slots
                    .slot_addr_for_route(route, self.routing_strategy.as_deref())
                    .cloned()
                    .ok_or(RedisError::from((
                        ErrorKind::Io,
                        "Couldn't find connection",
                    )))?;
                let cmd =
                    crate::cluster_routing::command_for_multi_slot_indices(&input, indices.iter());
                let response = if self.uses_read_fallback(route) {
                    drop(snapshot);
                    let routing = Some(RoutingInfo::SingleNode(
                        SingleNodeRoutingInfo::SpecificNode(*route),
                    ));
                    self.request_with_preferred_addr(Input::Cmd(&cmd), routing, addr.clone())
                } else {
                    // Stateful strategies must dispatch the address selected above instead of
                    // resolving the route a second time.
                    let response = {
                        let mut connections = self.connections.borrow_mut();
                        self.get_connection_by_addr(&mut connections, &addr)
                            .and_then(|connection| Input::Cmd(&cmd).send(connection))
                    };
                    if let Err(err) = &response
                        && matches!(err.retry_method(), RetryMethod::MovedRedirect)
                        && let Some((slot, target)) = moved_target(err)
                        && self
                            .connections
                            .borrow()
                            .get(&target)
                            .is_some_and(C::is_open)
                    {
                        self.topology.record_moved(&snapshot, [(slot, target)]);
                    }
                    response
                };
                response.map(|res| match res {
                    Output::Single(value) => (addr, value),
                    Output::Multi(values) => (addr, Value::Array(values)),
                })
            })
            .collect()
    }

    fn execute_on_multiple_nodes(
        &self,
        input: Input,
        routing: MultipleNodeRoutingInfo,
        response_policy: Option<ResponsePolicy>,
    ) -> RedisResult<Value> {
        let results = match &routing {
            MultipleNodeRoutingInfo::MultiSlot((routes, _)) => {
                self.execute_multi_slot(input, routes)
            }
            MultipleNodeRoutingInfo::AllMasters => self.execute_on_all_primaries(input),
            MultipleNodeRoutingInfo::AllNodes => self.execute_on_all_nodes(input),
        };

        match response_policy {
            Some(ResponsePolicy::AllSucceeded) => {
                let mut last_result = None;
                for result in results {
                    last_result = Some(result?);
                }

                last_result
                    .ok_or(
                        (
                            ErrorKind::ClusterConnectionNotFound,
                            "No results received for multi-node operation",
                        )
                            .into(),
                    )
                    .map(|(_, res)| res)
            }
            Some(ResponsePolicy::OneSucceeded) => {
                let mut last_failure = None;

                for result in results {
                    match result {
                        Ok((_, val)) => return Ok(val),
                        Err(err) => last_failure = Some(err),
                    }
                }

                Err(last_failure
                    .unwrap_or_else(|| (ErrorKind::Io, "Couldn't find a connection").into()))
            }
            Some(ResponsePolicy::CombineMaps) => crate::cluster_routing::combine_map_results(
                results
                    .into_iter()
                    .map(|result| result.map(|(_, value)| value))
                    .collect::<RedisResult<Vec<_>>>()?,
            ),
            Some(ResponsePolicy::FirstSucceededNonEmptyOrAllEmpty) => {
                // Attempt to return the first result that isn't `Nil` or an error.
                // If no such response is found and all servers returned `Nil`, it indicates that all shards are empty, so return `Nil`.
                // If we received only errors, return the last received error.
                // If we received a mix of errors and `Nil`s, we can't determine if all shards are empty,
                // thus we return the last received error instead of `Nil`.
                let mut last_failure = None;
                let num_of_results = results.len();
                let mut nil_counter = 0;
                for result in results {
                    match result.map(|(_, res)| res) {
                        Ok(Value::Nil) => nil_counter += 1,
                        Ok(val) => return Ok(val),
                        Err(err) => last_failure = Some(err),
                    }
                }
                if nil_counter == num_of_results {
                    Ok(Value::Nil)
                } else {
                    Err(last_failure
                        .unwrap_or_else(|| (ErrorKind::Io, "Couldn't find a connection").into()))
                }
            }
            Some(ResponsePolicy::Aggregate(op)) => {
                let results = results
                    .into_iter()
                    .map(|res| res.map(|(_, val)| val))
                    .collect::<RedisResult<Vec<_>>>()?;
                crate::cluster_routing::aggregate(results, op)
            }
            Some(ResponsePolicy::AggregateLogical(op)) => {
                let results = results
                    .into_iter()
                    .map(|res| res.map(|(_, val)| val))
                    .collect::<RedisResult<Vec<_>>>()?;
                crate::cluster_routing::logical_aggregate(results, op)
            }
            Some(ResponsePolicy::CombineArrays) => {
                let results = results
                    .into_iter()
                    .map(|res| res.map(|(_, val)| val))
                    .collect::<RedisResult<Vec<_>>>()?;
                match routing {
                    MultipleNodeRoutingInfo::MultiSlot((vec, pattern)) => {
                        crate::cluster_routing::combine_and_sort_array_results(
                            results, &vec, &pattern,
                        )
                    }
                    _ => crate::cluster_routing::combine_array_results(results),
                }
            }
            Some(ResponsePolicy::Special) | None => {
                // This is our assumption - if there's no coherent way to aggregate the responses, we just map each response to the sender, and pass it to the user.
                // TODO - once Value::Error is merged, we can use join_all and report separate errors and also pass successes.
                let results = results
                    .into_iter()
                    .map(|result| {
                        result.map(|(addr, val)| {
                            (Value::BulkString(addr.to_string().into_bytes()), val)
                        })
                    })
                    .collect::<RedisResult<Vec<_>>>()?;
                Ok(Value::Map(results))
            }
        }
    }

    #[inline(always)]
    #[allow(clippy::unnecessary_unwrap)]
    fn request(&self, input: Input, route_option: Option<RoutingInfo>) -> RedisResult<Output> {
        self.refresh_slots_if_due();
        self.apply_deferred_pipeline_moves(|| {
            let (single, multiple) = match &route_option {
                Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(route))) => {
                    (Some(route.slot()), &[][..])
                }
                Some(RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::MultiSlot((routes, _)),
                    _,
                ))) => (None, routes.as_slice()),
                _ => (None, &[][..]),
            };
            single
                .into_iter()
                .chain(multiple.iter().map(|(route, _)| route.slot()))
        });
        if self.read_fallback_enabled {
            self.request_inner::<true, false>(input, route_option, None)
        } else {
            self.request_inner::<false, false>(input, route_option, None)
        }
    }

    #[inline(always)]
    fn request_with_preferred_addr(
        &self,
        input: Input,
        route_option: Option<RoutingInfo>,
        preferred_addr: NodeAddress,
    ) -> RedisResult<Output> {
        self.request_inner::<true, true>(input, route_option, Some(preferred_addr))
    }

    #[allow(clippy::unnecessary_unwrap)]
    fn request_inner<const READ_FALLBACK: bool, const HAS_PREFERRED_ADDR: bool>(
        &self,
        input: Input,
        route_option: Option<RoutingInfo>,
        mut preferred_addr: Option<NodeAddress>,
    ) -> RedisResult<Output> {
        let single_node_routing = match route_option {
            Some(RoutingInfo::SingleNode(single_node_routing)) => single_node_routing,
            Some(RoutingInfo::MultiNode((multi_node_routing, response_policy))) => {
                return self
                    .execute_on_multiple_nodes(input, multi_node_routing, response_policy)
                    .map(Output::Single);
            }
            None => fail!(UNROUTABLE_ERROR),
        };

        let mut retries = 0;
        let mut redirected = None::<Redirect>;
        let mut pending_moved_hint = None::<(Arc<TopologySnapshot>, u16, NodeAddress)>;
        let mut excluded_read_nodes = Vec::new();

        loop {
            if let Some((observed, slot, addr)) = pending_moved_hint.take() {
                // A MOVED target may already have left the cluster or be unreachable
                // from this client. Publishing it before connecting would poison the
                // shared slot map for later requests.
                if let Err(err) = self.acquire_redirect_target(&addr) {
                    if !*self.auto_reconnect.borrow()
                        || matches!(err.retry_method(), RetryMethod::NoRetry)
                    {
                        return Err(err);
                    }
                    // Nothing was sent to this redirect target. Drop the hint
                    // and consult the cluster before routing the next attempt.
                    redirected = None;
                    self.refresh_slots_after_error();
                    if retries == self.cluster_params.retry_params.number_of_retries {
                        return Err(err);
                    }
                    retries += 1;
                    continue;
                }
                self.topology.record_moved(&observed, [(slot, addr)]);
                self.refresh_slots_rate_limited()?;
            }

            let snapshot = self.routing_snapshot();

            // A redirect targets a primary named by the server, not a read
            // chosen by the strategy, so only un-redirected attempts count
            // toward read health.
            let read_route = match &single_node_routing {
                SingleNodeRoutingInfo::SpecificNode(route)
                    if redirected.is_none() && route.slot_addr() != SlotAddr::Master =>
                {
                    Some(*route)
                }
                _ => None,
            };

            // Get target address and response.
            let (addr, rv, connection_failed) = {
                let mut connections = self.connections.borrow_mut();
                let mut asking = false;
                let (addr, conn) = if let Some(redirected) = redirected.take() {
                    let (addr, is_asking) = match redirected {
                        Redirect::Moved(addr) => (addr, false),
                        Redirect::Ask(addr) => (addr, true),
                    };
                    asking = is_asking;
                    let conn = self.get_connection_by_addr(&mut connections, &addr);
                    (addr, conn)
                } else {
                    match &single_node_routing {
                        SingleNodeRoutingInfo::Random => {
                            // After joining a refresh, pruning may leave no
                            // local socket until eager connections are ready.
                            if connections.is_empty()
                                && *self.auto_reconnect.borrow()
                                && let Some(primary) = snapshot
                                    .slots
                                    .addresses_for_all_primaries()
                                    .into_iter()
                                    .choose(&mut rng())
                            {
                                (
                                    primary.clone(),
                                    self.get_connection_by_addr(&mut connections, primary),
                                )
                            } else {
                                get_random_connection_or_error(&mut connections)
                            }
                        }
                        SingleNodeRoutingInfo::SpecificNode(route) => {
                            if READ_FALLBACK && self.uses_read_fallback(route) {
                                self.get_connection_excluding(
                                    &mut connections,
                                    &snapshot.slots,
                                    route,
                                    &mut excluded_read_nodes,
                                    if HAS_PREFERRED_ADDR {
                                        preferred_addr.take()
                                    } else {
                                        None
                                    },
                                )
                            } else {
                                self.get_connection(&mut connections, &snapshot.slots, route)
                            }
                        }
                        SingleNodeRoutingInfo::ByAddress { host, port } => {
                            let address = NodeAddress::new(host.as_str(), *port);
                            let conn = self.get_connection_by_addr(&mut connections, &address);
                            (address, conn)
                        }
                        SingleNodeRoutingInfo::RandomPrimary => self.get_connection(
                            &mut connections,
                            &snapshot.slots,
                            &Route::new_random_primary(),
                        ),
                    }
                };
                // Preserve the failure phase: a connect timeout and a response
                // timeout share an error kind, but only the former means that
                // this request could not acquire a connection to its target.
                let connection_failed = conn.is_err();
                let rv = conn.and_then(|conn| {
                    if asking {
                        conn.req_packed_command(ASKING)
                            .and_then(|value| value.extract_error())?;
                    }
                    input.send(conn)
                });
                (addr, rv, connection_failed)
            };

            if read_route.is_some() {
                self.report_read_outcome(&addr, &rv);
            }

            match rv {
                Ok(rv) => return Ok(rv),
                Err(err) => {
                    // Refresh only after releasing the connection/slot borrows.
                    // In particular, TimedOut is RetryImmediately and otherwise
                    // bypasses the failed-reconnect recovery below.
                    if connection_failed
                        && matches!(err.retry_method(), RetryMethod::RetryImmediately)
                        && *self.auto_reconnect.borrow()
                    {
                        self.refresh_slots_after_error();
                    }
                    if err.kind() == ErrorKind::ClusterConnectionNotFound
                        && *self.auto_reconnect.borrow()
                    {
                        for node in self.topology.initial_nodes() {
                            let addr = NodeAddress::try_from(&node.addr)?;
                            if let Ok(mut conn) = self.connect(&addr) {
                                if conn.check_connection() {
                                    self.connections.borrow_mut().insert(addr, conn);
                                }
                            }
                        }
                        self.refresh_slots()?;
                    }

                    if retries == self.cluster_params.retry_params.number_of_retries {
                        return Err(err);
                    }
                    retries += 1;

                    match err.retry_method() {
                        RetryMethod::AskRedirect => {
                            redirected = err.redirect_node().and_then(|(node, _slot)| {
                                NodeAddress::try_from(node).ok().map(Redirect::Ask)
                            });
                        }
                        RetryMethod::MovedRedirect => {
                            match moved_target(&err) {
                                Some((slot, addr)) => {
                                    // A reachable MOVED is authoritative about one
                                    // slot's new owner. Connect before publishing the
                                    // hint so an unreachable target cannot poison the
                                    // shared map for later requests.
                                    pending_moved_hint =
                                        Some((Arc::clone(&snapshot), slot, addr.clone()));
                                    redirected = Some(Redirect::Moved(addr));
                                }
                                None => {
                                    // A redirect we cannot parse teaches us nothing and
                                    // leaves us no node to retry against, so the full
                                    // refresh is the only way to make progress. Never
                                    // rate limit this one.
                                    self.refresh_slots()?;
                                    redirected = None;
                                }
                            }
                        }
                        RetryMethod::WaitAndRetry => {
                            // A replica that is loading or cut off from its
                            // primary will not recover within a retry backoff;
                            // send the read to another node now instead.
                            let rerouted = READ_FALLBACK
                                && self.tracks_node_health
                                && ReadOutcome::is_node_unavailable(&err)
                                && read_route.is_some_and(|route| {
                                    self.reroute_unavailable_read(
                                        &snapshot.slots,
                                        &route,
                                        &addr,
                                        &mut excluded_read_nodes,
                                    )
                                });
                            if !rerouted {
                                // CLUSTERDOWN may come from a node that no
                                // longer serves the slot at all (drained and
                                // reset); retrying it would never succeed.
                                if Self::is_cluster_down(&err) {
                                    self.refresh_slots_after_error();
                                }
                                let sleep_time = self
                                    .cluster_params
                                    .retry_params
                                    .wait_time_for_retry(retries);
                                thread::sleep(sleep_time);
                            }
                        }
                        RetryMethod::Reconnect => {
                            if READ_FALLBACK {
                                self.note_read_node_failure(
                                    &single_node_routing,
                                    &addr,
                                    &mut excluded_read_nodes,
                                );
                            }
                            if *self.auto_reconnect.borrow() {
                                // if the connection is no longer valid, we should remove it.
                                let reconnected = {
                                    let mut connections = self.connections.borrow_mut();
                                    connections.remove(&addr);
                                    let reconnected = match self.connect(&addr) {
                                        Ok(mut conn) => {
                                            let healthy = conn.check_connection();
                                            if healthy {
                                                connections.insert(addr, conn);
                                            }
                                            healthy
                                        }
                                        Err(_) => false,
                                    };
                                    self.notify_connections_changed(&connections);
                                    reconnected
                                };
                                // A node that cannot be reached again may have
                                // been failed over or removed. Nothing redirects
                                // the client away from it, so ask the cluster.
                                if !reconnected {
                                    self.refresh_slots_after_error();
                                }
                            }
                        }
                        RetryMethod::NoRetry => {
                            return Err(err);
                        }
                        RetryMethod::RetryImmediately => {
                            if READ_FALLBACK && err.kind() == ErrorKind::Io {
                                self.note_read_node_failure(
                                    &single_node_routing,
                                    &addr,
                                    &mut excluded_read_nodes,
                                );
                            }
                        }
                        RetryMethod::ReconnectFromInitialConnections => {
                            // TODO - implement reconnect from initial connections
                            if *self.auto_reconnect.borrow() {
                                if let Ok(mut conn) = self.connect(&addr) {
                                    if conn.check_connection() {
                                        self.connections.borrow_mut().insert(addr, conn);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Run every command in `cmds` and collect the responses in the caller's order.
    ///
    /// The commands are grouped into one pipeline per node and sent as a batch.
    /// Whatever comes back asking to be retried is regrouped and re-sent as a
    /// *new pipeline*, so a reshard that displaces `N` commands costs one extra
    /// round trip per node rather than `N` sequential single-command requests.
    fn send_recv_and_retry_cmds(&self, cmds: &[Cmd]) -> RedisResult<Vec<Value>> {
        self.refresh_slots_if_due();
        self.apply_deferred_pipeline_moves(|| {
            cmds.iter()
                .filter_map(|cmd| match RoutingInfo::for_routable(cmd) {
                    Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(route))) => {
                        Some(route.slot())
                    }
                    _ => None,
                })
        });
        // Vector to hold the results, pre-populated with `Nil` values. This allows the original
        // cmd ordering to be re-established by inserting the response directly into the result
        // vector (e.g., results[10] = response).
        let mut results = vec![Value::Nil; cmds.len()];

        let mut pending: Vec<PendingCmd> = (0..cmds.len()).map(PendingCmd::new).collect();
        let mut retries = 0;

        loop {
            let snapshot = self.routing_snapshot();
            let node_cmds = self.map_cmds_to_nodes(cmds, &pending, &snapshot.slots)?;
            let (sent, failed, refresh_after_connect_failure) = self.send_all_commands(&node_cmds);
            let failed = self.recv_all_commands(&mut results, &node_cmds, &sent, failed);
            self.report_pipeline_outcomes(&node_cmds, &failed);

            if failed.is_empty() {
                return Ok(results);
            }

            let retry_as_pipeline = failed
                .iter()
                .all(|failure| Self::is_safe_to_retry_in_pipeline(&cmds[failure.pending.idx]));
            // All replies have been drained. Preserve opportunistic recovery
            // when this batch cannot retry; retryable read batches coalesce
            // this request with the planner's other refresh requirements.
            if refresh_after_connect_failure
                && *self.auto_reconnect.borrow()
                && (retries == self.cluster_params.retry_params.number_of_retries
                    || !retry_as_pipeline
                    || failed.iter().any(|failure| {
                        matches!(failure.error.retry_method(), RetryMethod::NoRetry)
                    }))
            {
                self.refresh_slots_after_error();
            }

            if !*self.auto_reconnect.borrow()
                && let Some(failure) = failed
                    .iter()
                    .find(|failure| !matches!(failure.error.kind(), ErrorKind::Server(_)))
            {
                // Retrying a transport failure may require replacing a connection;
                // preserve the caller's opt-out instead of reconnecting indirectly.
                return Err(failure.error.clone());
            }

            // Regrouping read-only commands cannot change their effects. If any
            // failed command may mutate state, preserve the legacy path for the
            // whole failed set so retries retain their original ordering.
            if !retry_as_pipeline {
                let mut single_retries = failed;
                single_retries.sort_by_key(|failure| failure.pending.idx);
                if let Some(failure) = single_retries
                    .iter()
                    .find(|failure| !matches!(failure.error.kind(), ErrorKind::Server(_)))
                {
                    // Before pipeline retries were batched, transport failures
                    // from the initial pipeline were returned to the caller.
                    return Err(failure.error.clone());
                }
                drop(snapshot);
                self.refresh_slots()?;
                for failure in single_retries {
                    let retry_idx = failure.pending.idx;
                    let cmd = &cmds[retry_idx];
                    let routing = RoutingInfo::for_routable(cmd);
                    results[retry_idx] = self.request(Input::Cmd(cmd), routing)?.into();
                }
                return Ok(results);
            }

            if retries == self.cluster_params.retry_params.number_of_retries {
                return Err(self.give_up_pipeline(failed, &snapshot));
            }
            retries += 1;

            pending = self.plan_pipeline_retry(
                cmds,
                failed,
                retries,
                refresh_after_connect_failure,
                &snapshot,
            )?;
        }
    }

    fn is_safe_to_retry_in_pipeline(cmd: &Cmd) -> bool {
        cmd.command()
            .is_some_and(|command| is_readonly_cmd(&command))
    }

    /// Out of attempts: record what the final round still taught us, then pick
    /// the error to surface.
    ///
    /// The final round's non-conflicting MOVED hints are kept so later requests
    /// do not have to rediscover them. The surfaced error is deterministic — a
    /// terminal failure if there is one, else the earliest command's — rather
    /// than whichever node happened to iterate first out of a HashMap, where a
    /// retryable MOVED could mask a NoRetry error.
    fn give_up_pipeline(
        &self,
        failed: Vec<PipelineCmdFailure>,
        snapshot: &Arc<TopologySnapshot>,
    ) -> RedisError {
        let mut moved_hints = HashMap::new();
        let mut conflicting_moved_slots = HashSet::new();
        for failure in &failed {
            if matches!(failure.error.retry_method(), RetryMethod::MovedRedirect)
                && let Some((slot, addr)) = moved_target(&failure.error)
            {
                Self::record_moved_hint(
                    &mut moved_hints,
                    &mut conflicting_moved_slots,
                    slot,
                    &addr,
                );
            }
        }
        self.remember_terminal_pipeline_moves(snapshot, moved_hints);

        failed
            .into_iter()
            .min_by_key(|failure| {
                (
                    !matches!(failure.error.retry_method(), RetryMethod::NoRetry),
                    failure.pending.idx,
                )
            })
            .expect("the retry loop only gives up on a non-empty failure set")
            .error
    }

    /// Record one authoritative MOVED hint unless this response batch reports
    /// different owners for the same slot. Returns whether this hint introduced
    /// a conflict that requires a topology refresh while retries remain.
    fn record_moved_hint(
        moved_hints: &mut HashMap<u16, NodeAddress>,
        conflicting_moved_slots: &mut HashSet<u16>,
        slot: u16,
        addr: &NodeAddress,
    ) -> bool {
        if conflicting_moved_slots.contains(&slot) {
            return false;
        }
        match moved_hints.get(&slot) {
            Some(existing) if existing != addr => {
                moved_hints.remove(&slot);
                conflicting_moved_slots.insert(slot);
                true
            }
            Some(_) => false,
            None => {
                moved_hints.insert(slot, addr.clone());
                false
            }
        }
    }

    fn remember_terminal_pipeline_moves(
        &self,
        snapshot: &Arc<TopologySnapshot>,
        mut hints: HashMap<u16, NodeAddress>,
    ) {
        if hints.is_empty() {
            return;
        }
        let mut verified = Vec::new();
        {
            let connections = self.connections.borrow();
            hints.retain(|&slot, address| {
                if connections.get(address).is_some_and(C::is_open) {
                    verified.push((slot, address.clone()));
                    false
                } else {
                    true
                }
            });
        }
        self.topology.record_moved(snapshot, verified);
        // An exhausted pipeline must return without dialing new destinations.
        // Retain the latest failed batch's unverified hints locally until
        // another request uses those slots.
        if !hints.is_empty() && *self.auto_reconnect.borrow() {
            self.deferred_pipeline_moves
                .set(Some(DeferredPipelineMoves {
                    snapshot: Arc::clone(snapshot),
                    hints,
                }));
        }
    }

    fn apply_deferred_pipeline_moves<I: IntoIterator<Item = u16>>(
        &self,
        request_slots: impl FnOnce() -> I,
    ) {
        let Some(mut deferred) = self.deferred_pipeline_moves.take() else {
            return;
        };
        if !*self.auto_reconnect.borrow() {
            return;
        }

        let mut relevant: HashMap<_, _> = request_slots()
            .into_iter()
            .filter_map(|slot| deferred.hints.remove(&slot).map(|address| (slot, address)))
            .collect();
        if !relevant.is_empty() {
            let current = self.topology.snapshot();
            if current.refresh_generation != deferred.snapshot.refresh_generation {
                return;
            }
            relevant.retain(|&slot, address| {
                let owner = current.slots.primary_for_slot(slot);
                owner != Some(&*address) && owner == deferred.snapshot.slots.primary_for_slot(slot)
            });
            self.validate_pipeline_moves(&mut relevant);
            // A full discovery may also finish while a target is being dialed.
            self.topology
                .record_deferred_moved(&deferred.snapshot, relevant);
        }
        if !deferred.hints.is_empty() {
            self.deferred_pipeline_moves.set(Some(deferred));
        }
    }

    /// Validate each destination once after draining all pipeline replies.
    fn validate_pipeline_moves(
        &self,
        hints: &mut HashMap<u16, NodeAddress>,
    ) -> HashMap<NodeAddress, RedisError> {
        let mut targets = HashMap::new();
        for address in hints.values() {
            targets
                .entry(address)
                .or_insert_with(|| self.acquire_redirect_target(address));
        }
        let unreachable: HashMap<_, _> = targets
            .into_iter()
            .filter_map(|(address, result)| result.err().map(|err| (address.clone(), err)))
            .collect();
        hints.retain(|_, address| !unreachable.contains_key(address));
        unreachable
    }

    /// Turn one attempt's failures into the next attempt's pending set, applying
    /// the recovery that each error calls for.
    ///
    /// This mirrors the per-`RetryMethod` handling in [`Self::request_inner`], but
    /// resolves a whole batch at once: the slot map is refreshed at most once and
    /// a `WaitAndRetry` backoff is slept at most once per round, no matter how
    /// many commands in the pipeline asked for it. That single shared sleep also
    /// paces the round itself: while a reshard keeps some commands backing off,
    /// recovery and refresh work cannot repeat faster than the backoff cadence.
    fn plan_pipeline_retry(
        &self,
        cmds: &[Cmd],
        failed: Vec<PipelineCmdFailure>,
        retries: u32,
        refresh_after_connect_failure: bool,
        snapshot: &Arc<TopologySnapshot>,
    ) -> RedisResult<Vec<PendingCmd>> {
        let mut pending = Vec::with_capacity(failed.len());
        let mut refresh_now = false;
        let mut refresh_rate_limited = false;
        let mut refresh_after_error =
            refresh_after_connect_failure && *self.auto_reconnect.borrow();
        let mut sleep_time = Duration::ZERO;
        let mut reconnect = HashSet::new();
        let mut reconnect_from_initial = HashSet::new();
        let mut terminal_error = None;
        let mut moved_hints = HashMap::new();
        let mut conflicting_moved_slots = HashSet::new();

        for failure in failed {
            let PipelineCmdFailure {
                pending: mut failed_cmd,
                addr,
                error: err,
            } = failure;
            match err.retry_method() {
                RetryMethod::AskRedirect => {
                    // Unlike MOVED, an ASK slot is still owned by the node that
                    // issued the redirect, so the slot map must not be touched
                    // here; the redirect applies to this one attempt only.
                    let redirect = err
                        .redirect_node()
                        .and_then(|(node, _slot)| NodeAddress::try_from(node).ok())
                        .map(Redirect::Ask);
                    refresh_now |= redirect.is_none();
                    failed_cmd.redirect = redirect;
                    pending.push(failed_cmd);
                }
                RetryMethod::MovedRedirect => {
                    match moved_target(&err) {
                        Some((slot, addr)) => {
                            // A MOVED is authoritative about one slot's new owner,
                            // so collect it instead of discarding it and asking the
                            // cluster to describe all 16384 slots again. Identical
                            // hints are applied once after the whole response batch.
                            if Self::record_moved_hint(
                                &mut moved_hints,
                                &mut conflicting_moved_slots,
                                slot,
                                &addr,
                            ) {
                                // Two authoritative destinations in one response
                                // batch leave no safe map value.
                                refresh_now = true;
                            }
                            refresh_rate_limited = true;
                            failed_cmd.redirect = Some(Redirect::Moved(addr));
                            pending.push(failed_cmd);
                        }
                        None => {
                            // A redirect we cannot parse teaches us nothing and
                            // leaves us no node to retry against, so the full
                            // refresh is the only way to make progress.
                            refresh_now = true;
                            failed_cmd.redirect = None;
                            pending.push(failed_cmd);
                        }
                    }
                }
                RetryMethod::WaitAndRetry => {
                    if Self::is_cluster_down(&err) {
                        // A target that cannot serve slots must not override
                        // the owner learned by the ensuing topology refresh.
                        failed_cmd.redirect = None;
                        refresh_after_error = true;
                    }
                    // A command whose node reported it cannot serve
                    // (`LOADING`/`MASTERDOWN`) and that the health-tracking
                    // strategy now routes elsewhere retries without waiting.
                    // A command with a redirect goes back to the redirect
                    // target whatever the slot map says, so only an unpinned
                    // command can be rerouted.
                    let rerouted = self.tracks_node_health
                        && failed_cmd.redirect.is_none()
                        && ReadOutcome::is_node_unavailable(&err)
                        && self
                            .get_addr_for_cmd(&cmds[failed_cmd.idx], &snapshot.slots)
                            .is_ok_and(|next| next != addr);
                    if !rerouted {
                        // One shared sleep per round: every command that asked
                        // to wait (and everything retried alongside it)
                        // advances together after the longest requested
                        // backoff.
                        let wait = self
                            .cluster_params
                            .retry_params
                            .wait_time_for_retry(retries);
                        sleep_time = sleep_time.max(wait);
                    }
                    pending.push(failed_cmd);
                }
                RetryMethod::Reconnect => {
                    reconnect.insert(addr);
                    pending.push(failed_cmd);
                }
                RetryMethod::ReconnectFromInitialConnections => {
                    reconnect_from_initial.insert(addr);
                    pending.push(failed_cmd);
                }
                RetryMethod::RetryImmediately => pending.push(failed_cmd),
                RetryMethod::NoRetry => {
                    terminal_error = terminal_error.or(Some(err));
                }
            }
        }

        if let Some(err) = terminal_error {
            self.remember_terminal_pipeline_moves(snapshot, moved_hints);
            return Err(err);
        }

        let failed_redirects = self.validate_pipeline_moves(&mut moved_hints);
        self.topology.record_moved(snapshot, moved_hints);
        let auto_reconnect = *self.auto_reconnect.borrow();
        if let Some(err) = pending
            .iter()
            .filter_map(|cmd| match &cmd.redirect {
                Some(Redirect::Moved(addr)) => failed_redirects.get(addr),
                _ => None,
            })
            .find(|err| !auto_reconnect || matches!(err.retry_method(), RetryMethod::NoRetry))
        {
            return Err(err.clone());
        }
        let mut unreachable_redirect_targets =
            self.recover_pipeline_connections(&reconnect, &reconnect_from_initial);
        unreachable_redirect_targets.extend(failed_redirects.into_keys());
        if !unreachable_redirect_targets.is_empty() {
            // A redirect pinned to a node we cannot reach would stick for the
            // whole retry budget, overriding whatever the slot map learns in the
            // meantime. Unpin those commands so the map routes them, and ask for
            // an immediate refresh so it has a chance to know better. Unlike a
            // usable MOVED redirect, unpinning has no recovery path while the
            // slot map still names the unreachable node.
            for cmd in &mut pending {
                cmd.unpin_if_target_in(&unreachable_redirect_targets);
            }
            refresh_now = true;
        }

        if refresh_now {
            // Never rate limit this one: it is the recovery mechanism, not an
            // optimisation.
            self.refresh_slots()?;
        } else {
            // Errors use their shorter refresh floor even when this round also
            // received MOVED. If that floor suppresses the attempt, an eligible
            // MOVED refresh can still run. Never attempt both in one round.
            let error_refresh_attempted = refresh_after_error && self.refresh_slots_after_error();
            if refresh_rate_limited && !error_refresh_attempted {
                // MOVED hints already provide recovery; this full refresh is
                // best-effort replica/node-set discovery and may fail safely.
                let _ = self.refresh_slots_rate_limited();
            }
        }
        if !sleep_time.is_zero() {
            thread::sleep(sleep_time);
        }

        Ok(pending)
    }

    /// Repair connections that failed during one pipeline attempt.
    ///
    /// Recovery is done once per node after every response from the attempt has
    /// been drained. The next attempt can therefore stay scoped to its pending
    /// commands instead of returning an I/O error to the caller and inviting a
    /// replay of the entire original pipeline.
    ///
    /// Returns the addresses that were asked for and remain without a live
    /// connection, so the caller can stop routing to them.
    fn recover_pipeline_connections(
        &self,
        reconnect: &HashSet<NodeAddress>,
        reconnect_from_initial: &HashSet<NodeAddress>,
    ) -> HashSet<NodeAddress> {
        if reconnect.is_empty() && reconnect_from_initial.is_empty() {
            return HashSet::new();
        }
        if !*self.auto_reconnect.borrow() {
            // Nothing gets repaired; report everything unrepaired so the caller
            // routes around these nodes instead of re-sending into them.
            return reconnect.union(reconnect_from_initial).cloned().collect();
        }

        let mut unrepaired = HashSet::new();
        let mut connections = self.connections.borrow_mut();
        for addr in reconnect {
            connections.remove(addr);
            if let Ok(mut conn) = self.connect(addr)
                && conn.check_connection()
            {
                connections.insert(addr.clone(), conn);
            } else {
                unrepaired.insert(addr.clone());
            }
        }
        for addr in reconnect_from_initial {
            if reconnect.contains(addr) {
                continue;
            }
            if let Ok(mut conn) = self.connect(addr)
                && conn.check_connection()
            {
                connections.insert(addr.clone(), conn);
            } else {
                unrepaired.insert(addr.clone());
            }
        }
        self.notify_connections_changed(&connections);
        unrepaired
    }

    // Send each node its pipeline, retaining failures for only that node's
    // pending commands while allowing the other node pipelines to proceed.
    fn send_all_commands(
        &self,
        node_cmds: &[NodeCmd],
    ) -> (Vec<bool>, Vec<PipelineCmdFailure>, bool) {
        let mut connections = self.connections.borrow_mut();
        let mut sent = vec![false; node_cmds.len()];
        let mut failed = Vec::new();
        let mut refresh_after_connect_failure = false;

        let mut dropped_any = false;
        for (node_idx, nc) in node_cmds.iter().enumerate() {
            let conn = self.get_connection_by_addr(&mut connections, &nc.addr);
            let connection_failed = conn.is_err();
            // Reconnect-class failures already have topology recovery in the
            // retry planner. Acquisition timeouts otherwise only retry in place.
            refresh_after_connect_failure |= conn
                .as_ref()
                .is_err_and(|err| matches!(err.retry_method(), RetryMethod::RetryImmediately));
            match conn.and_then(|conn| conn.send_packed_command(&nc.pipe)) {
                Ok(()) => sent[node_idx] = true,
                Err(err) => {
                    // A failed write may have flushed part of the pipe, and the
                    // node will answer whatever prefix it received. Reusing the
                    // connection would hand those responses to the next attempt's
                    // commands, so the socket must not go back into the pool,
                    // whatever the error's retry classification says.
                    dropped_any |= connections.remove(&nc.addr).is_some();
                    let mut unresolved = nc.failures_from(err);
                    if connection_failed {
                        // The pipeline was never written, so a stale redirect
                        // can safely yield to the refreshed slot map.
                        for failure in &mut unresolved {
                            failure.pending.redirect = None;
                        }
                    }
                    failed.extend(unresolved);
                }
            }
        }
        if dropped_any {
            self.notify_connections_changed(&connections);
        }
        (sent, failed, refresh_after_connect_failure)
    }

    // Receive from each node, keeping the errors that ask to be retried alongside
    // the command they belong to.
    fn recv_all_commands(
        &self,
        results: &mut [Value],
        node_cmds: &[NodeCmd],
        sent: &[bool],
        mut failed: Vec<PipelineCmdFailure>,
    ) -> Vec<PipelineCmdFailure> {
        let mut connections = self.connections.borrow_mut();
        let mut dropped_any = false;

        for (node_idx, nc) in node_cmds.iter().enumerate() {
            if !sent[node_idx] {
                continue;
            }
            let conn = match self.get_connection_by_addr(&mut connections, &nc.addr) {
                Ok(conn) => conn,
                Err(err) => {
                    failed.extend(nc.failures_from(err));
                    continue;
                }
            };
            let mut asking_error = None;
            let mut drop_conn = false;

            for (response_idx, response) in nc.responses.iter().enumerate() {
                let received = conn.recv_response();
                if let Err(err) = &received
                    && !err.is_cluster_error()
                {
                    let mut suffix_start = response_idx;
                    if let NodeResponse::Command(pending_cmd) = response
                        && let Some(err) = asking_error.take()
                    {
                        failed.push(PipelineCmdFailure::new(
                            pending_cmd.clone(),
                            nc.addr.clone(),
                            err,
                        ));
                        // The ASKING failure above already enqueued this command;
                        // including it in the suffix as well would run it twice
                        // next round.
                        suffix_start = response_idx + 1;
                    }
                    // Everything at and behind this position remains unresolved
                    // and is retried. The failed read already accounted for its
                    // own frame (`messages_to_skip`); if the socket is intact —
                    // a timeout, not a dropped or protocol-broken connection —
                    // account for the rest of the suffix's frames the same way
                    // and keep the connection. Anything else cannot be realigned
                    // by counting and must not go back into the pool.
                    failed.extend(nc.failures_from_response(suffix_start, err.clone()));
                    let intact = err.as_io_error().is_some() && !err.is_connection_dropped();
                    drop_conn =
                        !(intact && conn.abandon_responses(nc.responses.len() - response_idx - 1));
                    break;
                }

                let pending_cmd = match response {
                    NodeResponse::Asking => {
                        debug_assert!(asking_error.is_none());
                        // Server errors are represented as successful Value reads,
                        // so extract them before draining the guarded command. The
                        // error is assigned to that command on the next iteration.
                        asking_error = received.and_then(Value::extract_error).err();
                        continue;
                    }
                    NodeResponse::Command(pending_cmd) => pending_cmd,
                };

                if let Some(err) = asking_error.take() {
                    // ASKING and the guarded command were already written together.
                    // The latter response is now drained, but the preamble failure
                    // determines the command's result just as it does on the
                    // single-command redirect path.
                    failed.push(PipelineCmdFailure::new(
                        pending_cmd.clone(),
                        nc.addr.clone(),
                        err,
                    ));
                    continue;
                }

                match received {
                    // The RESP parser reports server errors as
                    // `Ok(Value::ServerError(_))` rather than `Err`.
                    // A pipelined sub-command that gets a redirect/retryable error
                    // needs to be processed in the Ok arm and retried
                    Ok(Value::ServerError(err)) if err.requires_action() => {
                        failed.push(PipelineCmdFailure::new(
                            pending_cmd.clone(),
                            nc.addr.clone(),
                            err.into(),
                        ));
                    }
                    Ok(item) => results[pending_cmd.idx] = item,
                    Err(err) => failed.push(PipelineCmdFailure::new(
                        pending_cmd.clone(),
                        nc.addr.clone(),
                        err,
                    )),
                }
            }
            debug_assert!(asking_error.is_none());
            if drop_conn {
                // The socket is dead or its framing can't be trusted, so the
                // abandoned suffix could not be accounted for. A reused
                // connection would answer the next attempt's commands with this
                // attempt's leftovers; drop it and let the retry reconnect
                // lazily.
                dropped_any |= connections.remove(&nc.addr).is_some();
            }
        }
        if dropped_any {
            self.notify_connections_changed(&connections);
        }
        failed
    }

    /// Send a command to the given `routing`.
    pub fn route_command(&mut self, cmd: &Cmd, routing: RoutingInfo) -> RedisResult<Value> {
        self.request(Input::Cmd(cmd), Some(routing))
            .map(|res| res.into())
    }
}

const MULTI: &[u8] = "*1\r\n$5\r\nMULTI\r\n".as_bytes();
const ASKING: &[u8] = "*1\r\n$6\r\nASKING\r\n".as_bytes();
impl<C: Connect + ConnectionLike + Send + 'static> ConnectionLike for ClusterConnection<C> {
    fn supports_pipelining(&self) -> bool {
        false
    }

    fn req_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        if cmd.is_empty() {
            return Err(RedisError::make_empty_command());
        }
        let routing = RoutingInfo::for_routable(cmd);
        self.request(Input::Cmd(cmd), routing).map(|res| res.into())
    }

    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        if cmd.is_empty() {
            return Err(RedisError::make_empty_command());
        }
        let actual_cmd = if cmd.starts_with(MULTI) {
            &cmd[MULTI.len()..]
        } else {
            cmd
        };
        let value = parse_redis_value(actual_cmd)?;
        let routing = RoutingInfo::for_routable(&value);
        self.request(
            Input::Slice {
                cmd,
                routable: value,
            },
            routing,
        )
        .map(|res| res.into())
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        if cmd.is_empty() {
            return Err(RedisError::make_empty_command());
        }
        let actual_cmd = if cmd.starts_with(MULTI) {
            &cmd[MULTI.len()..]
        } else {
            cmd
        };
        let value = parse_redis_value(actual_cmd)?;
        let route = match RoutingInfo::for_routable(&value) {
            // we don't allow routing multiple commands to multiple nodes.
            Some(RoutingInfo::MultiNode(_)) => None,
            Some(RoutingInfo::SingleNode(route)) => Some(route),
            None => None,
        }
        .unwrap_or(SingleNodeRoutingInfo::Random);
        self.request(
            Input::Commands { cmd, offset, count },
            Some(RoutingInfo::SingleNode(route)),
        )
        .map(|res| res.into())
    }

    fn get_db(&self) -> i64 {
        0
    }

    fn is_open(&self) -> bool {
        let connections = self.connections.borrow();
        for conn in connections.values() {
            if !conn.is_open() {
                return false;
            }
        }
        true
    }

    fn check_connection(&mut self) -> bool {
        drop(self.routing_snapshot());
        let mut connections = self.connections.borrow_mut();
        for conn in connections.values_mut() {
            if !conn.check_connection() {
                return false;
            }
        }
        true
    }
}

/// A command from a cluster pipeline that is still waiting for a response.
#[derive(Clone, Debug)]
struct PendingCmd {
    /// Index into the caller's command list, and into the results vector.
    idx: usize,
    /// Where the previous attempt's error said to send this command. Overrides
    /// the slot map, for this attempt only.
    redirect: Option<Redirect>,
}

impl PendingCmd {
    /// A command with no redirect to honour, routed through the slot map.
    fn new(idx: usize) -> PendingCmd {
        PendingCmd {
            idx,
            redirect: None,
        }
    }

    /// Stop overriding the slot map when recovery cannot reach this command's
    /// redirect target.
    fn unpin_if_target_in(&mut self, targets: &HashSet<NodeAddress>) {
        if let Some(Redirect::Moved(addr) | Redirect::Ask(addr)) = &self.redirect
            && targets.contains(addr)
        {
            self.redirect = None;
        }
    }
}

#[derive(Debug)]
enum NodeResponse {
    Asking,
    Command(PendingCmd),
}

#[derive(Debug)]
struct PipelineCmdFailure {
    pending: PendingCmd,
    addr: NodeAddress,
    error: RedisError,
}

impl PipelineCmdFailure {
    fn new(pending: PendingCmd, addr: NodeAddress, error: RedisError) -> Self {
        Self {
            pending,
            addr,
            error,
        }
    }
}

#[derive(Debug)]
struct NodeCmd {
    // Where each response to `pipe` goes, in wire order. A command retains its
    // pending routing so a transport failure can retry the unresolved suffix on
    // the same redirect target.
    responses: Vec<NodeResponse>,
    pipe: Vec<u8>,
    addr: NodeAddress,
}

impl NodeCmd {
    fn new(a: NodeAddress) -> NodeCmd {
        NodeCmd {
            responses: vec![],
            pipe: vec![],
            addr: a,
        }
    }

    fn failures_from(&self, error: RedisError) -> Vec<PipelineCmdFailure> {
        self.failures_from_response(0, error)
    }

    fn failures_from_response(
        &self,
        response_idx: usize,
        error: RedisError,
    ) -> Vec<PipelineCmdFailure> {
        self.responses[response_idx..]
            .iter()
            .filter_map(|response| match response {
                NodeResponse::Asking => None,
                NodeResponse::Command(pending) => Some(PipelineCmdFailure::new(
                    pending.clone(),
                    self.addr.clone(),
                    error.clone(),
                )),
            })
            .collect()
    }
}

fn moved_target(error: &RedisError) -> Option<(u16, NodeAddress)> {
    let (address, slot) = error.redirect_node()?;
    if slot >= SLOT_SIZE {
        return None;
    }
    Some((slot, NodeAddress::try_from(address).ok()?))
}

#[derive(Default)]
struct SlotDiscovery {
    slots: Vec<SlotRange>,
    covered: usize,
    last_error: Option<RedisError>,
}

impl SlotDiscovery {
    /// Keep the reply with the best coverage. Returns true when this reply wins.
    fn consider(
        &mut self,
        reply: RedisResult<Value>,
        addr: &NodeAddress,
        params: &ClusterParams,
    ) -> bool {
        let parsed = reply
            .and_then(|value| parse_slots(value, addr.host(), params.replica_filter.as_deref()));
        match parsed {
            Ok(slots) => {
                let covered = slots
                    .iter()
                    .map(|range| usize::from(range.end - range.start) + 1)
                    .sum::<usize>();
                if covered > self.covered {
                    self.covered = covered;
                    self.slots = slots;
                    return true;
                }
            }
            Err(err) => self.last_error = Some(err),
        }
        false
    }

    fn is_complete(&self) -> bool {
        self.covered >= usize::from(SLOT_SIZE)
    }

    fn finish(self) -> RedisResult<SlotMap> {
        if self.covered > 0 {
            return Ok(SlotMap::from_slots(self.slots));
        }
        Err(self.last_error.unwrap_or_else(|| {
            RedisError::from((
                ErrorKind::Client,
                "Slot refresh error. didn't get any slots from server",
            ))
        }))
    }
}

/// Discover topology using independent probe connections on a background thread.
fn discover_topology<C: ConnectionLike + Connect>(
    params: &ClusterParams,
    candidates: Vec<NodeAddress>,
    zone_cache: Option<Arc<dyn NodeAvailabilityZoneDiscoveryCache>>,
) -> RedisResult<SlotMap> {
    let bound = params.connection_timeout;
    let mut discovery = SlotDiscovery::default();
    let mut source = None;
    for addr in candidates {
        let mut conn = match connect_node::<C>(&addr, params, Some(bound), Some(bound)) {
            Ok(conn) => conn,
            Err(err) => {
                discovery.last_error = Some(err);
                continue;
            }
        };
        if discovery.consider(conn.req_command(&slot_cmd()), &addr, params) {
            source = Some((addr, conn));
        }
        if discovery.is_complete() {
            break;
        }
    }

    let mut new_slots = discovery.finish()?;
    if let Some(cache) = zone_cache {
        let (source_addr, mut source) = source.expect("topology has a source node");
        let mut nodes: Vec<_> = new_slots.values().flatten().cloned().collect();
        nodes.sort_unstable();
        nodes.dedup();
        let mut zones = cache.cached_zones(&nodes);
        let missing = |zones: &std::collections::HashMap<NodeAddress, ArcStr>| {
            nodes
                .iter()
                .filter(|node| !zones.contains_key(*node))
                .cloned()
                .collect::<Vec<_>>()
        };
        if !missing(&zones).is_empty() {
            if let Ok(value) = source
                .req_command(&shard_cmd())
                .and_then(|value| value.extract_error())
            {
                for (node, zone) in
                    parse_cluster_shards_availability_zones(&value, source_addr.host())
                {
                    zones.entry(node).or_insert(zone);
                }
            }
        }
        for node in missing(&zones) {
            let zone = parse_hostname_availability_zone(node.host()).or_else(|| {
                let mut conn = connect_node::<C>(&node, params, Some(bound), Some(bound)).ok()?;
                let value = conn
                    .req_command(&info_server_cmd())
                    .and_then(|value| value.extract_error())
                    .ok()?;
                parse_info_server_availability_zone(&crate::from_redis_value::<String>(value).ok()?)
            });
            if let Some(zone) = zone {
                zones.insert(node, zone);
            }
        }
        cache.update_zones(&zones);
        new_slots.set_node_availability_zones(zones);
    }

    Ok(new_slots)
}

/// Open or reuse node connections with bounded parallelism.
fn open_node_connections<C: ConnectionLike + Connect + Send>(
    work: Vec<(NodeAddress, Option<C>)>,
    params: &ClusterParams,
    (read_timeout, write_timeout): (Option<Duration>, Option<Duration>),
    max_workers: usize,
) -> HashMap<NodeAddress, C> {
    let worker_count = work.len().min(max_workers);
    if worker_count == 0 {
        return HashMap::new();
    }
    let mut buckets: Vec<Vec<_>> = (0..worker_count).map(|_| Vec::new()).collect();
    for (i, item) in work.into_iter().enumerate() {
        buckets[i % worker_count].push(item);
    }

    thread::scope(|scope| {
        let handles: Vec<_> = buckets
            .into_iter()
            .map(|bucket| {
                scope.spawn(move || {
                    let mut opened = Vec::with_capacity(bucket.len());
                    let bound = params.connection_timeout;
                    for (addr, existing) in bucket {
                        if let Some(mut conn) = existing {
                            if with_refresh_timeout(
                                &mut conn,
                                bound,
                                read_timeout,
                                C::check_connection,
                            ) {
                                opened.push((addr, conn));
                                continue;
                            }
                        }
                        if let Ok(mut conn) =
                            connect_node::<C>(&addr, params, read_timeout, write_timeout)
                        {
                            if with_refresh_timeout(
                                &mut conn,
                                bound,
                                read_timeout,
                                C::check_connection,
                            ) {
                                opened.push((addr, conn));
                            }
                        }
                    }
                    opened
                })
            })
            .collect();
        handles
            .into_iter()
            .filter_map(|handle| handle.join().ok())
            .flatten()
            .collect()
    })
}

/// Runs one topology-refresh command on `conn` with its read timeout bounded
/// by the connection timeout, then restores `configured`.
///
/// Refreshes touch every node in the eager set, not just the ones a caller
/// reads from. Without a bound, a client with no response timeout would block
/// on any stalled node during a refresh, spreading one node's stall to every
/// thread that refreshes.
fn with_refresh_timeout<C: Connect, T>(
    conn: &mut C,
    bound: Duration,
    configured: Option<Duration>,
    f: impl FnOnce(&mut C) -> T,
) -> T {
    let bounded = configured.map_or(bound, |configured| configured.min(bound));
    let _ = conn.set_read_timeout(Some(bounded));
    let out = f(conn);
    let _ = conn.set_read_timeout(configured);
    out
}

fn connect_node<C: ConnectionLike + Connect>(
    node: &NodeAddress,
    cluster_params: &ClusterParams,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
) -> RedisResult<C> {
    let info = get_connection_info(node, cluster_params);

    let mut conn = C::connect(info, Some(cluster_params.connection_timeout))?;
    // `connect` clears its handshake timeout when it returns. Keep the setup
    // commands under it, so a node that accepts connections but never answers
    // cannot block here: the configured response timeout is not applied yet.
    conn.set_read_timeout(Some(cluster_params.connection_timeout))?;
    conn.set_write_timeout(Some(cluster_params.connection_timeout))?;
    if cluster_params.read_routing_factory.is_some() {
        cmd("READONLY").exec(&mut conn)?;
    }
    set_client_name(&mut conn, node, cluster_params);
    conn.set_read_timeout(read_timeout)?;
    conn.set_write_timeout(write_timeout)?;
    Ok(conn)
}

fn set_client_name<C: ConnectionLike>(
    conn: &mut C,
    node: &NodeAddress,
    cluster_params: &ClusterParams,
) {
    let Some(factory) = &cluster_params.client_name_factory else {
        return;
    };
    let name = factory(node);
    if name.is_empty() {
        return;
    }
    let _ = cmd("CLIENT").arg("SETNAME").arg(name).exec(conn);
}

fn get_random_connection<C: ConnectionLike + Connect + Sized>(
    connections: &mut HashMap<NodeAddress, C>,
) -> Option<(NodeAddress, &mut C)> {
    connections
        .iter_mut()
        .choose(&mut rng())
        .map(|(addr, conn)| (addr.clone(), conn))
}

fn get_random_connection_or_error<C: ConnectionLike + Connect + Sized>(
    connections: &mut HashMap<NodeAddress, C>,
) -> (NodeAddress, RedisResult<&mut C>) {
    match get_random_connection(connections) {
        Some((addr, conn)) => (addr, Ok(conn)),
        None => (
            // we need to add a fake address in order for the error to be handled - the code that uses it assumes there's an address attached.
            NodeAddress::default(),
            Err(RedisError::from((
                ErrorKind::ClusterConnectionNotFound,
                "No connections found",
            ))),
        ),
    }
}
