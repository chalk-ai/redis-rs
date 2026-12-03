#![cfg(feature = "cluster")]

use std::hint::black_box;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use redis::{
    Value,
    cluster::{ClusterClient, ClusterConnection, cluster_pipe},
    cmd, parse_redis_value,
};
use redis_test::redis_value;

use support::{
    MockConnection, MockEnv, RemoveHandler, contains_slice, register_mock_cluster, respond_startup,
    take_connect_attempts, take_connects,
};

#[allow(dead_code)]
#[path = "../tests/support/mock_cluster.rs"]
mod support;

const COMMANDS: usize = 1_500;
const REPEATED_SLOT: u16 = 16_287;
const NEW_PRIMARIES: usize = 24;
const POOL_SIZE: usize = 16;
static ENV_ID: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy)]
enum HintShape {
    Repeated,
    Distributed,
}

impl HintShape {
    fn name(self) -> &'static str {
        match self {
            Self::Repeated => "repeated_slot",
            Self::Distributed => "distinct_slots_24_primaries",
        }
    }

    fn hint(self, response: usize) -> (u16, u16) {
        match self {
            Self::Repeated => (REPEATED_SLOT, 6380),
            // Multiplication by an odd number permutes the 16384-slot domain,
            // giving a deterministic shuffled order without setup in the timed
            // region. Twenty-four destinations model the report's 12→36 reshard.
            Self::Distributed => (
                ((response * 8191 + 17) % 16384) as u16,
                6380 + (response % NEW_PRIMARIES) as u16,
            ),
        }
    }
}

fn make_case(shape: HintShape) -> (MockEnv, redis::cluster::ClusterPipeline) {
    let id = format!(
        "bench_cluster_moved_pipeline_{}_{}",
        shape.name(),
        ENV_ID.fetch_add(1, Ordering::Relaxed)
    );
    let response = AtomicUsize::new(0);
    let handler_id = id.clone();
    let env = MockEnv::new(&id, move |cmd: &[u8], port| {
        respond_startup(&handler_id, cmd)?;

        match port {
            6379 => {
                let (slot, redirect_port) = shape.hint(response.fetch_add(1, Ordering::Relaxed));
                Err(parse_redis_value(
                    format!("-MOVED {slot} {handler_id}:{redirect_port}\r\n").as_bytes(),
                ))
            }
            6380..=6403 => Err(Ok(redis_value!("value"))),
            _ => panic!("unexpected mock node: {port}"),
        }
    });

    let mut pipeline = cluster_pipe();
    for command in 0..COMMANDS {
        pipeline.cmd("GET").arg(format!("{{x}}key{command}"));
    }
    (env, pipeline)
}

fn run_case(shape: HintShape) -> Vec<String> {
    let (mut env, pipeline) = make_case(shape);
    pipeline.query(&mut env.connection).unwrap()
}

fn bench_cluster_moved_pipeline(c: &mut Criterion) {
    let mut group = c.benchmark_group("cluster_moved_pipeline");
    group.throughput(Throughput::Elements(COMMANDS as u64));
    group.sample_size(20);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));

    for shape in [HintShape::Repeated, HintShape::Distributed] {
        let expected = run_case(shape);
        assert_eq!(expected, vec!["value"; COMMANDS]);

        group.bench_function(shape.name(), |b| {
            b.iter_batched(
                || make_case(shape),
                |(mut env, pipeline)| {
                    let values = pipeline.query::<Vec<String>>(&mut env.connection).unwrap();
                    black_box(values);
                },
                BatchSize::PerIteration,
            );
        });
    }

    group.finish();
}

#[derive(Default)]
struct RequestCounts {
    discoveries: AtomicUsize,
    redirects: AtomicUsize,
}

struct TopologyCase {
    name: String,
    factories: Vec<ClusterClient>,
    counts: Arc<RequestCounts>,
    _handler: RemoveHandler,
}

impl TopologyCase {
    fn new(shared: bool) -> Self {
        let name = format!(
            "bench_cluster_shared_topology_{}",
            ENV_ID.fetch_add(1, Ordering::Relaxed)
        );
        let build = || {
            ClusterClient::builder([format!("redis://{name}")])
                .min_slot_refresh_interval(Duration::from_secs(3600))
                .periodic_topology_refresh(Duration::ZERO)
                .build()
                .unwrap()
        };
        let factories = if shared {
            vec![build(); POOL_SIZE]
        } else {
            (0..POOL_SIZE).map(|_| build()).collect()
        };
        let counts = Arc::new(RequestCounts::default());
        let handler = register_mock_cluster(&name, {
            let name = name.clone();
            let counts = counts.clone();
            move |command, port| {
                if contains_slice(command, b"CLUSTER") && contains_slice(command, b"SLOTS") {
                    counts.discoveries.fetch_add(1, Ordering::Relaxed);
                }
                respond_startup(&name, command)?;
                match port {
                    6379 => {
                        counts.redirects.fetch_add(1, Ordering::Relaxed);
                        Err(parse_redis_value(
                            format!("-MOVED {REPEATED_SLOT} {name}:6380\r\n").as_bytes(),
                        ))
                    }
                    6380 => Err(Ok(Value::Int(1))),
                    _ => panic!("unexpected mock node: {port}"),
                }
            }
        });
        Self {
            name,
            factories,
            counts,
            _handler: handler,
        }
    }

    fn connect_all(&self) -> Vec<ClusterConnection<MockConnection>> {
        self.factories
            .iter()
            .map(|client| client.get_generic_connection().unwrap())
            .collect()
    }
}

impl Drop for TopologyCase {
    fn drop(&mut self) {
        take_connects(&self.name);
        take_connect_attempts(&self.name);
    }
}

fn route_moved_slot(connections: &mut [ClusterConnection<MockConnection>]) {
    let mut command = cmd("GET");
    command.arg("{x}key");
    for connection in connections {
        black_box(command.query::<u16>(connection).unwrap());
    }
}

fn bench_cluster_shared_topology(c: &mut Criterion) {
    let mut group = c.benchmark_group("cluster_shared_topology");
    group.throughput(Throughput::Elements(POOL_SIZE as u64));
    group.sample_size(20);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));

    for (mode, shared) in [("shared_factory", true), ("independent_factories", false)] {
        let case = TopologyCase::new(shared);
        route_moved_slot(&mut case.connect_all());
        let expected_requests = if shared { 1 } else { POOL_SIZE };
        assert_eq!(
            case.counts.discoveries.load(Ordering::Relaxed),
            expected_requests
        );
        assert_eq!(
            case.counts.redirects.load(Ordering::Relaxed),
            expected_requests
        );

        group.bench_function(BenchmarkId::new("bootstrap", mode), |b| {
            b.iter_batched(
                || TopologyCase::new(shared),
                |case| {
                    let connections = case.connect_all();
                    (case, connections)
                },
                BatchSize::PerIteration,
            );
        });
        group.bench_function(BenchmarkId::new("moved", mode), |b| {
            b.iter_batched(
                || {
                    let case = TopologyCase::new(shared);
                    let connections = case.connect_all();
                    (case, connections)
                },
                |(case, mut connections)| {
                    route_moved_slot(&mut connections);
                    (case, connections)
                },
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

criterion_group!(
    moved_pipeline_benches,
    bench_cluster_moved_pipeline,
    bench_cluster_shared_topology
);
criterion_main!(moved_pipeline_benches);
