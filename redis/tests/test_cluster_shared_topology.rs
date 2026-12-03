#![cfg(feature = "cluster")]

mod support;

use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::{Duration, Instant},
};

use redis::{
    ErrorKind, RedisResult, ServerErrorKind, Value,
    cluster::{ClusterClient, ClusterConnection, cluster_pipe},
    cluster_read_routing::{RandomReplicaStrategy, UniformRandom},
    cluster_routing::{Route, RoutingInfo, SingleNodeRoutingInfo, SlotAddr},
    cmd, parse_redis_value,
};
use support::{
    MockConnection, MockSlotRange, contains_slice, register_mock_cluster, respond_startup,
    respond_startup_two_nodes, respond_startup_with_replica_using_config, set_closed_connections,
    set_connect_errors, take_connect_attempts,
};

const INITIAL_OWNER: u16 = 6379;
const NEW_OWNER: u16 = 6380;
const MOVED_KEY: &str = "test"; // Hash slot 6918.
const WAIT: Duration = Duration::from_secs(5);
const HOLD: Duration = Duration::from_secs(10);

fn client(name: &str, min_refresh_interval: Duration) -> ClusterClient {
    ClusterClient::builder([format!("redis://{name}")])
        .periodic_topology_refresh(Duration::ZERO)
        .min_slot_refresh_interval(min_refresh_interval)
        .build()
        .unwrap()
}

fn is_slots(command: &[u8]) -> bool {
    contains_slice(command, b"CLUSTER") && contains_slice(command, b"SLOTS")
}

fn redirect(kind: &str, name: &str) -> RedisResult<Value> {
    parse_redis_value(format!("-{kind} 6918 {name}:{NEW_OWNER}\r\n").as_bytes())
}

fn slots_for_owner(name: &str, command: &[u8], owner: u16) -> Result<(), RedisResult<Value>> {
    respond_startup_with_replica_using_config(
        name,
        command,
        Some(vec![MockSlotRange {
            primary_port: owner,
            replica_ports: vec![],
            slot_range: 0..16383,
        }]),
    )
}

fn get_port(connection: &mut ClusterConnection<MockConnection>, key: &str) -> u16 {
    cmd("GET").arg(key).query(connection).unwrap()
}

#[test]
fn concurrent_connections_share_bootstrap() {
    let name = "shared_topology_bootstrap";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        move |command, port| {
            if is_slots(command) && discoveries.fetch_add(1, Ordering::SeqCst) == 0 {
                started.send(()).unwrap();
                release_rx.lock().unwrap().recv_timeout(HOLD).unwrap();
            }
            respond_startup(name, command)?;
            Err(Ok(Value::Int(port.into())))
        }
    });

    let first_client = client(name, Duration::from_secs(3600));
    let (connected, connected_rx) = mpsc::channel();
    let launch = Barrier::new(3);
    thread::scope(|scope| {
        for factory in [first_client.clone(), first_client] {
            let connected = connected.clone();
            let launch = &launch;
            scope.spawn(move || {
                launch.wait();
                let mut connection = factory.get_generic_connection::<MockConnection>().unwrap();
                connected
                    .send(get_port(&mut connection, MOVED_KEY))
                    .unwrap();
            });
        }
        launch.wait();
        started_rx.recv_timeout(WAIT).unwrap();
        let early = connected_rx.recv_timeout(Duration::from_millis(50));
        release.send(()).unwrap();
        assert_eq!(early, Err(RecvTimeoutError::Timeout));
        for _ in 0..2 {
            assert_eq!(connected_rx.recv_timeout(WAIT), Ok(INITIAL_OWNER));
        }
    });
    assert_eq!(discoveries.load(Ordering::SeqCst), 1);
}

#[test]
fn connections_share_moved_from_commands_and_pipelines() {
    for (name, pipeline) in [
        ("shared_topology_command_moved", false),
        ("shared_topology_pipeline_moved", true),
    ] {
        let discoveries = Arc::new(AtomicUsize::new(0));
        let initial_owner_requests = Arc::new(AtomicUsize::new(0));
        let _handler = register_mock_cluster(name, {
            let discoveries = discoveries.clone();
            let initial_owner_requests = initial_owner_requests.clone();
            move |command, port| {
                if is_slots(command) {
                    discoveries.fetch_add(1, Ordering::SeqCst);
                }
                respond_startup(name, command)?;
                if port == INITIAL_OWNER {
                    initial_owner_requests.fetch_add(1, Ordering::SeqCst);
                    Err(redirect("MOVED", name))
                } else {
                    assert_eq!(port, NEW_OWNER);
                    Err(Ok(Value::Int(port.into())))
                }
            }
        });
        let factory = client(name, Duration::from_secs(3600));
        let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
        let mut second = factory
            .clone()
            .get_generic_connection::<MockConnection>()
            .unwrap();
        assert_eq!(discoveries.load(Ordering::SeqCst), 1);

        if pipeline {
            let ports: Vec<u16> = cluster_pipe().get(MOVED_KEY).query(&mut first).unwrap();
            assert_eq!(ports, [NEW_OWNER]);
        } else {
            assert_eq!(get_port(&mut first, MOVED_KEY), NEW_OWNER);
        }
        assert_eq!(get_port(&mut second, MOVED_KEY), NEW_OWNER);
        assert_eq!(initial_owner_requests.load(Ordering::SeqCst), 1);
        assert_eq!(discoveries.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn moved_slots_prefer_the_primary_until_discovery_confirms_the_owner() {
    let previous_replica = 6381;
    let new_replica = 6382;
    let moved_slot = 6918;
    for (name, pipeline) in [
        ("shared_topology_moved_command_replica", false),
        ("shared_topology_moved_pipeline_replica", true),
    ] {
        let discoveries = Arc::new(AtomicUsize::new(0));
        let replica_current = Arc::new(AtomicBool::new(false));
        let moved_slot_requests = Arc::new(Mutex::new(Vec::new()));
        let _handler = register_mock_cluster(name, {
            let discoveries = discoveries.clone();
            let replica_current = replica_current.clone();
            let moved_slot_requests = moved_slot_requests.clone();
            move |command, port| {
                let current = replica_current.load(Ordering::SeqCst);
                if is_slots(command) {
                    discoveries.fetch_add(1, Ordering::SeqCst);
                    let previous_shard = |slot_range| MockSlotRange {
                        primary_port: INITIAL_OWNER,
                        replica_ports: vec![previous_replica],
                        slot_range,
                    };
                    let new_shard = |slot_range| MockSlotRange {
                        primary_port: NEW_OWNER,
                        replica_ports: vec![new_replica],
                        slot_range,
                    };
                    let mut slots = vec![new_shard(8192..16383)];
                    if current {
                        slots.extend([
                            previous_shard(0..moved_slot - 1),
                            new_shard(moved_slot..moved_slot),
                            previous_shard(moved_slot + 1..8191),
                        ]);
                    } else {
                        slots.push(previous_shard(0..8191));
                    }
                    return respond_startup_with_replica_using_config(name, command, Some(slots));
                }
                respond_startup(name, command)?;
                if contains_slice(command, b"force-refresh")
                    && discoveries.load(Ordering::SeqCst) == 1
                {
                    return Err(parse_redis_value(b"-MOVED 123\r\n"));
                }
                if contains_slice(command, MOVED_KEY.as_bytes()) {
                    moved_slot_requests.lock().unwrap().push(port);
                    if port == INITIAL_OWNER || port == previous_replica {
                        return Err(redirect("MOVED", name));
                    }
                    if port == new_replica && !current {
                        return Err(parse_redis_value(
                            format!("-MOVED {moved_slot} {name}:{INITIAL_OWNER}\r\n").as_bytes(),
                        ));
                    }
                }
                Err(Ok(Value::Int(port.into())))
            }
        });
        let factory = ClusterClient::builder([format!("redis://{name}")])
            .read_routing_strategy(UniformRandom::new())
            .periodic_topology_refresh(Duration::ZERO)
            .min_slot_refresh_interval(Duration::from_secs(3600))
            .retries(2)
            .build()
            .unwrap();
        let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
        let mut second = factory.get_generic_connection::<MockConnection>().unwrap();

        if pipeline {
            let ports: Vec<u16> = cluster_pipe().get(MOVED_KEY).query(&mut first).unwrap();
            assert_eq!(ports, [NEW_OWNER]);
        } else {
            let port: u16 = cmd("SET")
                .arg(MOVED_KEY)
                .arg("value")
                .query(&mut first)
                .unwrap();
            assert_eq!(port, NEW_OWNER);
        }

        // The destination replica still thinks the slot belongs to the previous owner.
        moved_slot_requests.lock().unwrap().clear();
        assert_eq!(get_port(&mut second, MOVED_KEY), NEW_OWNER);
        assert_eq!(*moved_slot_requests.lock().unwrap(), [NEW_OWNER]);
        assert_eq!(get_port(&mut second, "foo"), new_replica); // Slot 12182 shares the new primary.
        assert_eq!(discoveries.load(Ordering::SeqCst), 1);

        replica_current.store(true, Ordering::SeqCst);
        let route = RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route::with_key(
            MOVED_KEY,
            SlotAddr::ReplicaRequired,
        )));
        assert_eq!(
            second.route_command(cmd("GET").arg(MOVED_KEY), route),
            Ok(Value::Int(new_replica.into()))
        );
        assert_eq!(get_port(&mut second, MOVED_KEY), NEW_OWNER);

        get_port(&mut first, "force-refresh");
        assert_eq!(discoveries.load(Ordering::SeqCst), 2);
        assert_eq!(get_port(&mut second, MOVED_KEY), new_replica);
    }
}

#[test]
fn in_flight_refresh_preserves_a_newer_moved() {
    let name = "shared_topology_refresh_race";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let initial_owner_requests = Arc::new(AtomicUsize::new(0));
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        let initial_owner_requests = initial_owner_requests.clone();
        let refresh_requested = AtomicBool::new(false);
        move |command, port| {
            if is_slots(command) {
                discoveries.fetch_add(1, Ordering::SeqCst);
                if refresh_requested.swap(false, Ordering::SeqCst) {
                    started.send(()).unwrap();
                    release_rx.lock().unwrap().recv_timeout(HOLD).unwrap();
                }
                // This refresh still advertises the original owner for MOVED_KEY.
                return respond_startup(name, command);
            }
            respond_startup(name, command)?;
            if contains_slice(command, b"force-refresh") {
                if discoveries.load(Ordering::SeqCst) == 1 {
                    refresh_requested.store(true, Ordering::SeqCst);
                    // A MOVED without a target forces topology discovery.
                    return Err(parse_redis_value(b"-MOVED 123\r\n"));
                }
            } else if port == INITIAL_OWNER {
                initial_owner_requests.fetch_add(1, Ordering::SeqCst);
                return Err(redirect("MOVED", name));
            }
            Err(Ok(Value::Int(port.into())))
        }
    });
    // A normal MOVED is eligible to trigger discovery with this interval.
    let factory = client(name, Duration::ZERO);
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    let mut second = factory.get_generic_connection::<MockConnection>().unwrap();
    assert_eq!(discoveries.load(Ordering::SeqCst), 1);

    thread::scope(|scope| {
        let refreshing = scope.spawn(move || {
            let port = get_port(&mut first, "force-refresh");
            (first, port)
        });
        started_rx.recv_timeout(WAIT).unwrap();

        let (moved, moved_rx) = mpsc::channel();
        scope.spawn(move || {
            moved.send(get_port(&mut second, MOVED_KEY)).unwrap();
        });
        let moved_while_refreshing = moved_rx.recv_timeout(WAIT);
        release.send(()).unwrap();
        assert_eq!(moved_while_refreshing, Ok(NEW_OWNER));

        let (mut first, port) = refreshing.join().unwrap();
        assert_eq!(port, INITIAL_OWNER);
        assert_eq!(get_port(&mut first, MOVED_KEY), NEW_OWNER);
    });

    assert_eq!(discoveries.load(Ordering::SeqCst), 2);
    assert_eq!(initial_owner_requests.load(Ordering::SeqCst), 1);
}

fn check_sibling_failover(name: &'static str, random_routing: bool) {
    let discoveries = Arc::new(AtomicUsize::new(0));
    let surviving_owner = 6381;
    let (started, started_rx) = mpsc::channel();
    let (sibling_failed, sibling_failed_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        move |command, port| {
            if is_slots(command) {
                return match discoveries.fetch_add(1, Ordering::SeqCst) {
                    0 => slots_for_owner(name, command, NEW_OWNER),
                    1 => {
                        started.send(()).unwrap();
                        release_rx.lock().unwrap().recv_timeout(HOLD).unwrap();
                        slots_for_owner(name, command, surviving_owner)
                    }
                    _ => slots_for_owner(name, command, surviving_owner),
                };
            }
            respond_startup(name, command)?;
            if port == NEW_OWNER {
                if contains_slice(command, b"sibling{test}") {
                    sibling_failed.send(()).unwrap();
                    if random_routing {
                        return Err(Err(std::io::Error::from(
                            std::io::ErrorKind::ConnectionReset,
                        )
                        .into()));
                    }
                }
                Err(parse_redis_value(b"-CLUSTERDOWN failover in progress\r\n"))
            } else {
                assert_eq!(port, surviving_owner);
                Err(Ok(Value::Int(port.into())))
            }
        }
    });
    let factory = ClusterClient::builder([format!("redis://{name}")])
        .periodic_topology_refresh(Duration::ZERO)
        .retries(1)
        .min_retry_wait(1)
        .max_retry_wait(1)
        .build()
        .unwrap();
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    let mut second = factory.get_generic_connection::<MockConnection>().unwrap();
    take_connect_attempts(name);
    set_connect_errors(name, [NEW_OWNER]);
    // The error refresh floor after bootstrap is at most 1.5 seconds.
    thread::sleep(Duration::from_millis(1600));

    thread::scope(|scope| {
        let failover = scope.spawn(move || get_port(&mut first, MOVED_KEY));
        started_rx.recv_timeout(WAIT).unwrap();
        let (completed, completed_rx) = mpsc::channel();
        scope.spawn(move || {
            let command = if random_routing { "ECHO" } else { "GET" };
            completed
                .send(cmd(command).arg("sibling{test}").query::<u16>(&mut second))
                .unwrap();
        });
        sibling_failed_rx.recv_timeout(WAIT).unwrap();
        let early = completed_rx.recv_timeout(Duration::from_millis(50));
        release.send(()).unwrap();

        assert!(matches!(early, Err(RecvTimeoutError::Timeout)), "{early:?}");
        assert_eq!(
            completed_rx.recv_timeout(WAIT).unwrap(),
            Ok(surviving_owner)
        );
        assert_eq!(failover.join().unwrap(), surviving_owner);
    });
    assert_eq!(discoveries.load(Ordering::SeqCst), 2);
    assert!(!take_connect_attempts(name).contains(&INITIAL_OWNER));
}

#[test]
fn sibling_waits_for_in_flight_failover_discovery() {
    check_sibling_failover("shared_topology_failover_wait", false);
}

#[test]
fn random_route_uses_the_new_primary_after_joining_a_failed_connection_recovery() {
    check_sibling_failover("shared_topology_random_failover_wait", true);
}

#[test]
fn required_recovery_finishes_while_periodic_discovery_is_blocked() {
    let name = "shared_topology_required_over_periodic";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let (started, started_rx) = mpsc::channel();
    let (released, released_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        move |command, port| {
            if is_slots(command) {
                return match discoveries.fetch_add(1, Ordering::SeqCst) {
                    0 => slots_for_owner(name, command, INITIAL_OWNER),
                    1 => {
                        started.send(()).unwrap();
                        release_rx.lock().unwrap().recv_timeout(HOLD).unwrap();
                        released.send(()).unwrap();
                        slots_for_owner(name, command, INITIAL_OWNER)
                    }
                    2 => slots_for_owner(name, command, NEW_OWNER),
                    // A later periodic poll cannot repair a stale overwrite.
                    _ => Err(Ok(Value::Array(vec![]))),
                };
            }
            respond_startup(name, command)?;
            if port == INITIAL_OWNER && contains_slice(command, b"force-refresh") {
                // Missing redirect address requires discovering a usable route.
                Err(parse_redis_value(b"-MOVED 123\r\n"))
            } else {
                Err(Ok(Value::Int(port.into())))
            }
        }
    });
    let factory = ClusterClient::builder([format!("redis://{name}")])
        .periodic_topology_refresh(Duration::from_millis(100))
        .retries(1)
        .build()
        .unwrap();
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    let mut second = factory.get_generic_connection::<MockConnection>().unwrap();

    let deadline = Instant::now() + WAIT;
    while started_rx.try_recv().is_err() {
        assert!(
            Instant::now() < deadline,
            "periodic discovery did not start"
        );
        assert_eq!(get_port(&mut first, MOVED_KEY), INITIAL_OWNER);
        thread::sleep(Duration::from_millis(5));
    }

    thread::scope(|scope| {
        let (recovered, recovered_rx) = mpsc::channel();
        scope.spawn(move || {
            recovered
                .send(cmd("GET").arg("force-refresh").query::<u16>(&mut second))
                .unwrap();
        });
        let recovered_while_pending = recovered_rx.recv_timeout(WAIT);
        let discoveries_while_pending = discoveries.load(Ordering::SeqCst);
        release.send(()).unwrap();
        assert_eq!(recovered_while_pending.unwrap(), Ok(NEW_OWNER));
        assert_eq!(discoveries_while_pending, 3);
    });

    released_rx.recv_timeout(WAIT).unwrap();
    set_connect_errors(name, [INITIAL_OWNER]);
    let deadline = Instant::now() + WAIT;
    while discoveries.load(Ordering::SeqCst) == 3 {
        assert!(
            Instant::now() < deadline,
            "periodic discovery did not resume"
        );
        assert_eq!(get_port(&mut first, MOVED_KEY), NEW_OWNER);
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(get_port(&mut first, MOVED_KEY), NEW_OWNER);
}

#[test]
fn exhausted_pipeline_defers_validating_moved_until_its_next_request() {
    for (name, reachable) in [
        ("shared_topology_deferred_reachable_moved", true),
        ("shared_topology_deferred_unreachable_moved", false),
    ] {
        let _handler = register_mock_cluster(name, move |command, port| {
            respond_startup(name, command)?;
            if port == INITIAL_OWNER && contains_slice(command, b"redirect{test}") {
                Err(redirect("MOVED", name))
            } else {
                Err(Ok(Value::Int(port.into())))
            }
        });
        if !reachable {
            set_connect_errors(name, [NEW_OWNER]);
        }
        let factory = ClusterClient::builder([format!("redis://{name}")])
            .periodic_topology_refresh(Duration::ZERO)
            .min_slot_refresh_interval(Duration::from_secs(3600))
            .retries(0)
            .build()
            .unwrap();
        let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
        let mut second = factory.get_generic_connection::<MockConnection>().unwrap();
        take_connect_attempts(name);

        let error = cluster_pipe()
            .get("redirect{test}")
            .query::<Vec<u16>>(&mut first)
            .unwrap_err();
        assert_eq!(error.kind(), ServerErrorKind::Moved.into());
        assert!(take_connect_attempts(name).is_empty());
        assert_eq!(get_port(&mut first, "{unrelated}"), INITIAL_OWNER);
        assert!(take_connect_attempts(name).is_empty());
        assert_eq!(get_port(&mut second, MOVED_KEY), INITIAL_OWNER);
        assert!(take_connect_attempts(name).is_empty());

        let owner = if reachable { NEW_OWNER } else { INITIAL_OWNER };
        assert_eq!(get_port(&mut first, MOVED_KEY), owner);
        assert_eq!(take_connect_attempts(name), [NEW_OWNER]);
        assert_eq!(get_port(&mut second, MOVED_KEY), owner);
    }
}

#[test]
fn full_discovery_supersedes_a_deferred_pipeline_move_to_another_owner() {
    let name = "shared_topology_deferred_move_after_discovery";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        let pipeline_attempts = AtomicUsize::new(0);
        move |command, port| {
            if is_slots(command) {
                discoveries.fetch_add(1, Ordering::SeqCst);
            }
            respond_startup(name, command)?;
            if contains_slice(command, b"redirect{test}") {
                return if pipeline_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(parse_redis_value(b"-TRYAGAIN migration in progress\r\n"))
                } else {
                    Err(redirect("MOVED", name))
                };
            }
            if contains_slice(command, b"force-refresh") && discoveries.load(Ordering::SeqCst) == 1
            {
                return Err(parse_redis_value(b"-MOVED 123\r\n"));
            }
            Err(Ok(Value::Int(port.into())))
        }
    });
    let factory = ClusterClient::builder([format!("redis://{name}")])
        .periodic_topology_refresh(Duration::ZERO)
        .min_slot_refresh_interval(Duration::from_secs(3600))
        .retries(1)
        .min_retry_wait(1)
        .max_retry_wait(1)
        .build()
        .unwrap();
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    let mut second = factory.get_generic_connection::<MockConnection>().unwrap();
    take_connect_attempts(name);

    let error = cluster_pipe()
        .get("redirect{test}")
        .query::<Vec<u16>>(&mut first)
        .unwrap_err();
    assert_eq!(error.kind(), ServerErrorKind::Moved.into());
    assert!(take_connect_attempts(name).is_empty());

    assert_eq!(get_port(&mut second, "force-refresh"), INITIAL_OWNER);
    assert_eq!(discoveries.load(Ordering::SeqCst), 2);
    assert_eq!(get_port(&mut first, MOVED_KEY), INITIAL_OWNER);
    assert!(take_connect_attempts(name).is_empty());
}

#[test]
fn moved_to_closed_mapped_target_does_not_reconnect_when_disabled() {
    let name = "shared_topology_closed_redirect";
    let _handler = register_mock_cluster(name, move |command, port| {
        respond_startup_two_nodes(name, command)?;
        assert_eq!(port, INITIAL_OWNER, "the closed socket was used");
        Err(redirect("MOVED", name))
    });
    let factory = client(name, Duration::from_secs(3600));
    let mut connection = factory.get_generic_connection::<MockConnection>().unwrap();
    let connected = connection.connected_node_addresses();
    assert!(connected.iter().any(|node| node.port() == NEW_OWNER));
    take_connect_attempts(name);

    connection.set_auto_reconnect(false);
    set_closed_connections(name, [NEW_OWNER]);
    let error = cmd("GET")
        .arg(MOVED_KEY)
        .query::<u16>(&mut connection)
        .unwrap_err();
    assert!(error.is_connection_dropped());
    assert!(take_connect_attempts(name).is_empty());
    assert_eq!(connection.connected_node_addresses(), connected);
}

#[test]
fn pipeline_returns_non_retryable_redirect_setup_error_after_one_dial() {
    let name = "shared_topology_terminal_redirect";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        move |command, port| {
            if port == NEW_OWNER && contains_slice(command, b"READONLY") {
                return Err(parse_redis_value(b"-NOPERM READONLY is not permitted\r\n"));
            }
            if is_slots(command) {
                discoveries.fetch_add(1, Ordering::SeqCst);
            }
            respond_startup(name, command)?;
            assert_eq!(port, INITIAL_OWNER);
            Err(redirect("MOVED", name))
        }
    });
    let factory = ClusterClient::builder([format!("redis://{name}")])
        .read_routing_strategy(RandomReplicaStrategy)
        .periodic_topology_refresh(Duration::ZERO)
        .min_slot_refresh_interval(Duration::from_secs(3600))
        .retries(3)
        .build()
        .unwrap();
    let mut connection = factory.get_generic_connection::<MockConnection>().unwrap();
    take_connect_attempts(name);

    let error = cluster_pipe()
        .get(MOVED_KEY)
        .query::<Vec<u16>>(&mut connection)
        .unwrap_err();
    assert_eq!(error.kind(), ServerErrorKind::NoPerm.into());
    assert_eq!(take_connect_attempts(name), [NEW_OWNER]);
    assert_eq!(discoveries.load(Ordering::SeqCst), 1);
}

#[test]
fn cold_discovery_with_no_usable_nodes_does_not_repeat_discovery() {
    let name = "shared_topology_cold_unreachable";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        move |command, _| {
            if is_slots(command) {
                discoveries.fetch_add(1, Ordering::SeqCst);
            }
            slots_for_owner(name, command, NEW_OWNER)
        }
    });
    set_connect_errors(name, [NEW_OWNER]);
    let factory = client(name, Duration::from_secs(3600));
    let connection = factory.get_generic_connection::<MockConnection>();
    assert!(matches!(
        connection,
        Err(err) if err.kind() == ErrorKind::ClusterConnectionNotFound
    ));
    assert_eq!(discoveries.load(Ordering::SeqCst), 1);
}

#[test]
fn concurrent_warm_connections_share_seed_recovery_and_eagerly_open_the_new_owner() {
    let name = "shared_topology_warm_unreachable";
    let discoveries = Arc::new(AtomicUsize::new(0));
    let surviving_owner = 6381;
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let _handler = register_mock_cluster(name, {
        let discoveries = discoveries.clone();
        move |command, port| {
            if is_slots(command) {
                assert_eq!(port, INITIAL_OWNER);
                return match discoveries.fetch_add(1, Ordering::SeqCst) {
                    0 => slots_for_owner(name, command, NEW_OWNER),
                    1 => {
                        started.send(()).unwrap();
                        release_rx.lock().unwrap().recv_timeout(HOLD).unwrap();
                        slots_for_owner(name, command, surviving_owner)
                    }
                    _ => slots_for_owner(name, command, surviving_owner),
                };
            }
            respond_startup(name, command)?;
            Err(Ok(Value::Int(port.into())))
        }
    });
    let factory = client(name, Duration::from_secs(3600));
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    assert_eq!(get_port(&mut first, MOVED_KEY), NEW_OWNER);
    assert_eq!(discoveries.load(Ordering::SeqCst), 1);

    take_connect_attempts(name);
    set_connect_errors(name, [NEW_OWNER]);
    let mut attempts = thread::scope(|scope| {
        let recovering = scope.spawn(|| factory.get_generic_connection::<MockConnection>());
        started_rx.recv_timeout(WAIT).unwrap();
        let following = scope.spawn(|| factory.get_generic_connection::<MockConnection>());
        let mut attempts = take_connect_attempts(name);
        let deadline = Instant::now() + WAIT;
        while attempts.iter().filter(|&&port| port == NEW_OWNER).count() < 2 {
            assert!(
                Instant::now() < deadline,
                "both dials of the cached owner did not occur"
            );
            thread::sleep(Duration::from_millis(1));
            attempts.extend(take_connect_attempts(name));
        }
        release.send(()).unwrap();

        for mut connection in [
            recovering.join().unwrap().unwrap(),
            following.join().unwrap().unwrap(),
        ] {
            let ports: Vec<_> = connection
                .connected_node_addresses()
                .iter()
                .map(|node| node.port())
                .collect();
            assert_eq!(ports, [surviving_owner]);
            assert_eq!(get_port(&mut connection, MOVED_KEY), surviving_owner);
        }
        attempts.extend(take_connect_attempts(name));
        attempts
    });
    attempts.sort_unstable();
    assert_eq!(
        attempts,
        [
            INITIAL_OWNER,
            NEW_OWNER,
            NEW_OWNER,
            surviving_owner,
            surviving_owner
        ]
    );
    assert_eq!(get_port(&mut first, MOVED_KEY), surviving_owner);
    assert_eq!(discoveries.load(Ordering::SeqCst), 2);
}

#[test]
fn late_conflicting_moved_does_not_replace_the_shared_owner() {
    let name = "shared_topology_late_moved";
    let stale_owner = 6381;
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let _handler = register_mock_cluster(name, move |command, port| {
        respond_startup(name, command)?;
        if port == INITIAL_OWNER && contains_slice(command, b"slow{test}") {
            started.send(()).unwrap();
            release_rx.lock().unwrap().recv_timeout(HOLD).unwrap();
            Err(parse_redis_value(
                format!("-MOVED 6918 {name}:{stale_owner}\r\n").as_bytes(),
            ))
        } else if port == INITIAL_OWNER {
            Err(redirect("MOVED", name))
        } else {
            Err(Ok(Value::Int(port.into())))
        }
    });
    let factory = client(name, Duration::from_secs(3600));
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    let mut second = factory.get_generic_connection::<MockConnection>().unwrap();

    thread::scope(|scope| {
        let delayed = scope.spawn(move || {
            get_port(&mut first, "slow{test}");
            first
        });
        started_rx.recv_timeout(WAIT).unwrap();
        let port = get_port(&mut second, MOVED_KEY);
        release.send(()).unwrap();
        assert_eq!(port, NEW_OWNER);
        delayed.join().unwrap();
    });

    assert_eq!(get_port(&mut second, MOVED_KEY), NEW_OWNER);
}

#[test]
fn ask_redirect_stays_local_to_each_request() {
    let name = "shared_topology_ask";
    let initial_owner_requests = Arc::new(AtomicUsize::new(0));
    let asking_requests = Arc::new(AtomicUsize::new(0));
    let _handler = register_mock_cluster(name, {
        let initial_owner_requests = initial_owner_requests.clone();
        let asking_requests = asking_requests.clone();
        move |command, port| {
            respond_startup(name, command)?;
            if port == INITIAL_OWNER {
                initial_owner_requests.fetch_add(1, Ordering::SeqCst);
                Err(redirect("ASK", name))
            } else if contains_slice(command, b"ASKING") {
                assert_eq!(port, NEW_OWNER);
                asking_requests.fetch_add(1, Ordering::SeqCst);
                Err(Ok(Value::Okay))
            } else {
                assert_eq!(port, NEW_OWNER);
                Err(Ok(Value::Int(port.into())))
            }
        }
    });
    let factory = client(name, Duration::from_secs(3600));
    let mut first = factory.get_generic_connection::<MockConnection>().unwrap();
    let mut second = factory.get_generic_connection::<MockConnection>().unwrap();

    assert_eq!(get_port(&mut first, MOVED_KEY), NEW_OWNER);
    assert_eq!(get_port(&mut second, MOVED_KEY), NEW_OWNER);
    assert_eq!(initial_owner_requests.load(Ordering::SeqCst), 2);
    assert_eq!(asking_requests.load(Ordering::SeqCst), 2);
}
