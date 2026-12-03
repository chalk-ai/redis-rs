#![cfg(feature = "cluster")]

mod support;

use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::Duration,
};

use redis::{
    RedisResult, Value,
    cluster::{ClusterClient, ClusterConnection, cluster_pipe},
    cmd, parse_redis_value,
};
use support::{MockConnection, contains_slice, register_mock_cluster, respond_startup};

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
