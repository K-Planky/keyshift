//! Measure client GET latency before and during a live join; see README.md.

use std::{
    env, io,
    io::Write,
    net::SocketAddr,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use keyshift::{
    cluster::{Endpoint, View},
    coordinator::{self, Status},
    resp::Reply,
    ring::Member,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    task::JoinSet,
    time::{sleep, timeout},
};

const KEYS: u64 = 8192;
const VNODES: u32 = 128;
const PADDING: &[u8] = &[b'v'; 4096 - 8];
const VALUE_BYTES: usize = 8 + PADDING.len();
const CLIENTS_PER_GROUP: usize = 8;
const WARMUP: Duration = Duration::from_millis(500);
const BASELINE: Duration = Duration::from_secs(1);

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

type Client = BufReader<TcpStream>;

enum Phase {
    Baseline,
    Add {
        coordinator: SocketAddr,
        joiner: SocketAddr,
    },
}

impl Phase {
    fn label(&self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Add { .. } => "add",
        }
    }

    async fn run(&self) -> Result<()> {
        match *self {
            Self::Baseline => sleep(BASELINE).await,
            Self::Add {
                coordinator,
                joiner,
            } => {
                let epoch = coordinator::add_node(coordinator, joiner)
                    .await
                    .map_err(|error| format!("add-node {joiner}: {error}"))?;
                if epoch != 2 {
                    return Err(format!("expected join epoch 2, got {epoch}").into());
                }
            }
        }
        Ok(())
    }
}

struct Group {
    label: &'static str,
    keys: Arc<[Key]>,
}

struct Key {
    index: u64,
    get: Vec<u8>,
}

struct Sample {
    key: u64,
    start: Instant,
    end: Instant,
}

impl Sample {
    fn started_during(&self, start: Instant, end: Instant) -> bool {
        (start..end).contains(&self.start)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [coordinator, router, joiner] = args.as_slice() else {
        return Err("usage: migration_latency <coordinator> <router> <joiner>".into());
    };
    // A deadline invalidates a run; it never authorizes replaying a command.
    let (baseline, add) = timeout(
        Duration::from_secs(120),
        measure(coordinator.parse()?, router.parse()?, joiner.parse()?),
    )
    .await
    .map_err(|_| "migration experiment exceeded 120 seconds")??;
    let mut csv = io::BufWriter::new(io::stdout().lock());
    writeln!(csv, "phase,group,key,start_ns,end_ns,window_ns")?;
    csv.write_all(&baseline)?;
    csv.write_all(&add)?;
    csv.flush()?;
    Ok(())
}

async fn measure(
    coordinator: SocketAddr,
    router: SocketAddr,
    joiner: SocketAddr,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let initial = coordinator::status(coordinator).await?;
    let vnodes = NonZeroU32::new(VNODES).unwrap();
    if initial.change.is_some()
        || initial.view.epoch() != 1
        || initial.key_counts != [Some(0); 3]
        || !initial
            .view
            .endpoints()
            .iter()
            .map(|node| node.member.id.as_str())
            .eq(["alpha", "beta", "gamma"])
        || initial
            .view
            .endpoints()
            .iter()
            .any(|node| node.member.vnodes != vnodes || node.addr == joiner)
    {
        return Err(
            "need a fresh demo cluster with 128 vnodes/node and a separate extra-1 joiner".into(),
        );
    }
    let mut endpoints = initial.view.endpoints().to_vec();
    endpoints.push(Endpoint {
        member: Member {
            id: "extra-1".into(),
            vnodes,
        },
        addr: joiner,
    });
    let joined = View::new(2, endpoints)?;
    let groups = seed(router, &initial.view, &joined).await?;
    eprintln!(
        "seeded {KEYS} keys: {} moving, {} unaffected",
        groups[0].keys.len(),
        groups[1].keys.len()
    );

    let baseline = sample(router, &groups, Phase::Baseline).await?;
    let add = sample(
        router,
        &groups,
        Phase::Add {
            coordinator,
            joiner,
        },
    )
    .await?;
    check_placement(coordinator, &joined).await?;
    Ok((baseline, add))
}

async fn connect(router: SocketAddr) -> io::Result<Client> {
    let socket = TcpStream::connect(router).await?;
    socket.set_nodelay(true)?;
    Ok(BufReader::new(socket))
}

fn request(args: &[&[u8]]) -> Vec<u8> {
    Reply::Array(Some(
        args.iter()
            .map(|bytes| Reply::Bulk(Some(bytes.to_vec())))
            .collect(),
    ))
    .encode()
}

async fn seed(router: SocketAddr, base: &View, joined: &View) -> Result<[Group; 2]> {
    let mut client = connect(router).await?;
    let [mut moving, mut unaffected] = [Vec::new(), Vec::new()];
    let mut value = [b'v'; VALUE_BYTES];
    for index in 0..KEYS {
        let raw = index.to_be_bytes();
        value[..8].copy_from_slice(&raw);
        client.write_all(&request(&[b"SET", &raw, &value])).await?;
        let mut reply = [0; 5];
        client.read_exact(&mut reply).await?;
        if &reply != b"+OK\r\n" {
            return Err(format!("seed SET {index} at {router}: expected OK").into());
        }
        let key = Key {
            index,
            get: request(&[b"GET", &raw]),
        };
        if base.ring().owner(&raw) != joined.ring().owner(&raw) {
            moving.push(key);
        } else {
            unaffected.push(key);
        }
    }
    Ok([
        Group {
            label: "moving",
            keys: moving.into(),
        },
        Group {
            label: "unaffected",
            keys: unaffected.into(),
        },
    ])
}

async fn sample(router: SocketAddr, groups: &[Group], phase: Phase) -> Result<Vec<u8>> {
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = JoinSet::new();
    for group in groups {
        let label = group.label;
        if group.keys.len() < CLIENTS_PER_GROUP {
            return Err(format!("too few {label} keys for the client count").into());
        }
        for lane in 0..CLIENTS_PER_GROUP {
            let client = connect(router).await?;
            let keys = Arc::clone(&group.keys);
            let stop = Arc::clone(&stop);
            workers.spawn(async move {
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                    label,
                    load(client, keys, lane, stop).await?,
                ))
            });
        }
    }
    let (start, end) = tokio::select! {
        result = workers.join_next() => {
            // A worker can't normally finish until the stop flag is set.
            result.expect("worker pool is nonempty")??;
            return Err("load worker stopped before end of window".into());
        }
        result = async {
            sleep(WARMUP).await;
            let start = Instant::now();
            phase.run().await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((start, Instant::now()))
        } => result?,
    };
    stop.store(true, Ordering::Relaxed);
    let duration = end.duration_since(start).as_nanos();
    eprintln!("{} window: {:.3} ms", phase.label(), duration as f64 / 1e6);
    let mut csv = Vec::new();
    // Stop issuing requests, but keep reading and validating the in-flight
    // replies. Their latency includes any time past the end of the window.
    while let Some(worker) = workers.join_next().await {
        let (group, samples) = worker??;
        for sample in samples
            .into_iter()
            .filter(|sample| sample.started_during(start, end))
        {
            writeln!(
                csv,
                "{},{},{},{},{},{}",
                phase.label(),
                group,
                sample.key,
                sample.start.duration_since(start).as_nanos(),
                sample.end.duration_since(start).as_nanos(),
                duration
            )?;
        }
    }
    Ok(csv)
}

async fn load(
    mut client: Client,
    keys: Arc<[Key]>,
    lane: usize,
    stop: Arc<AtomicBool>,
) -> Result<Vec<Sample>> {
    let mut samples = Vec::new();
    let mut header = Vec::new();
    let header_expected = format!("${VALUE_BYTES}\r\n");
    let mut payload = [0; VALUE_BYTES + 2];
    for key in keys.iter().skip(lane).step_by(CLIENTS_PER_GROUP).cycle() {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let start = Instant::now();
        client.write_all(&key.get).await?;
        header.clear();
        client.read_until(b'\n', &mut header).await?;
        if header != header_expected.as_bytes() {
            return Err(format!(
                "GET {}: unexpected header {:?}",
                key.index,
                String::from_utf8_lossy(&header)
            )
            .into());
        }
        client.read_exact(&mut payload).await?;
        let end = Instant::now();
        if payload[..8] != key.index.to_be_bytes()
            || &payload[8..VALUE_BYTES] != PADDING
            || &payload[VALUE_BYTES..] != b"\r\n"
        {
            return Err(format!("GET {}: incorrect bulk payload", key.index).into());
        }
        samples.push(Sample {
            key: key.index,
            start,
            end,
        });
    }
    Ok(samples)
}

async fn check_placement(coordinator: SocketAddr, joined: &View) -> Result<()> {
    let Status {
        view,
        change,
        key_counts,
    } = coordinator::status(coordinator).await?;
    let expected = view.endpoints().iter().map(|node| {
        Some(
            (0..KEYS)
                .filter(|key| joined.ring().owner(&key.to_be_bytes()) == Some(&node.member.id))
                .count() as u64,
        )
    });
    if change.is_some()
        || view.epoch() != joined.epoch()
        || view.endpoints() != joined.endpoints()
        || !key_counts.iter().copied().eq(expected)
    {
        return Err(format!(
            "unexpected final idle epoch, membership, or counts: epoch {}, counts {key_counts:?}",
            view.epoch()
        )
        .into());
    }
    eprintln!("verified epoch 2 idle counts: {key_counts:?}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_by_start_even_when_reply_follows_commit() {
        let before = Instant::now();
        let start = before + Duration::from_millis(1);
        let end = start + Duration::from_millis(1);
        let after = end + Duration::from_millis(1);
        let admitted = |send| {
            Sample {
                key: 0,
                start: send,
                end: after,
            }
            .started_during(start, end)
        };
        assert!(!admitted(before));
        assert!(admitted(start));
        assert!(admitted(end - Duration::from_nanos(1)));
        assert!(!admitted(end));
    }
}
