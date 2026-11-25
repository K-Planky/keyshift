//! Measure and verify placement on a fresh demo cluster; see README.md.

use std::{
    env,
    error::Error,
    io::{self, Write},
    net::SocketAddr,
    num::NonZeroU32,
    time::Duration,
};

use keyshift::{
    cluster::{Endpoint, View},
    coordinator::{self, Status},
    node::{self, DataReply},
    resp::Reply,
    ring::{Member, hash_key},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const KEYS: u64 = 8192;
type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [coordinator, router, joiner, vnodes] = args.as_slice() else {
        return Err("usage: placement <coordinator> <router> <joiner> <vnodes>".into());
    };
    timeout(
        Duration::from_secs(120),
        measure(
            coordinator.parse()?,
            router.parse()?,
            joiner.parse()?,
            vnodes.parse()?,
        ),
    )
    .await
    .map_err(|_| "placement experiment exceeded 120 seconds")?
}

async fn measure(
    coordinator: SocketAddr,
    router: SocketAddr,
    joiner: SocketAddr,
    vnodes: NonZeroU32,
) -> Result<()> {
    let initial = coordinator::status(coordinator).await?;
    let base = &initial.view;
    if initial.change.is_some()
        || base.epoch() != 1
        || !base
            .endpoints()
            .iter()
            .map(|node| node.member.id.as_str())
            .eq(["alpha", "beta", "gamma"])
        || base
            .endpoints()
            .iter()
            .any(|node| node.member.vnodes != vnodes || node.addr == joiner)
        || initial.key_counts != [Some(0); 3]
    {
        return Err(format!("need an empty epoch 1 demo cluster (alpha/beta/gamma, {vnodes} vnodes) and a separate extra-1 joiner").into());
    }
    // Keep this order for the modulo baseline: append the joiner, and later
    // delete alpha without reordering the survivors.
    let mut nodes = base.endpoints().to_vec();
    nodes.push(Endpoint {
        member: Member {
            id: "extra-1".into(),
            vnodes,
        },
        addr: joiner,
    });
    let joined = View::new(2, nodes.clone())?;
    let drained = View::new(3, nodes[1..].to_vec())?;

    seed(router).await?;
    let before = snapshot(coordinator, base, &nodes).await?;
    let epoch = coordinator::add_node(coordinator, joiner)
        .await
        .map_err(|error| format!("add-node {joiner}: {error}"))?;
    if epoch != joined.epoch() {
        return Err(format!("unexpected join epoch {epoch}").into());
    }
    let after_add = snapshot(coordinator, &joined, &nodes).await?;
    let leaver = nodes[0].addr;
    let epoch = coordinator::remove_node(coordinator, leaver)
        .await
        .map_err(|error| format!("remove-node {leaver}: {error}"))?;
    if epoch != drained.epoch() {
        return Err(format!("unexpected drain epoch {epoch}").into());
    }
    let after_remove = snapshot(coordinator, &drained, &nodes).await?;

    report(vnodes, &nodes, &before, &after_add, &after_remove)
}

async fn seed(addr: SocketAddr) -> Result<()> {
    let mut router = TcpStream::connect(addr).await?;
    router.set_nodelay(true)?;
    for index in 0..KEYS {
        let key = index.to_be_bytes();
        // SET a fixed-length binary key to its own bytes. Read every reply
        // before sending the next command (no pipelining or write retry).
        let mut frame = b"*3\r\n$3\r\nSET\r\n$8\r\n".to_vec();
        frame.extend_from_slice(&key);
        frame.extend_from_slice(b"\r\n$8\r\n");
        frame.extend_from_slice(&key);
        frame.extend_from_slice(b"\r\n");
        router.write_all(&frame).await?;
        let mut reply = [0; 5];
        router.read_exact(&mut reply).await?;
        if &reply != b"+OK\r\n" {
            return Err(format!("seed SET {index} on router {addr} did not return OK").into());
        }
    }
    Ok(())
}

async fn snapshot<'a>(
    coordinator: SocketAddr,
    expected: &View,
    nodes: &'a [Endpoint],
) -> Result<Vec<&'a str>> {
    let epoch = expected.epoch();
    eprintln!("verifying all {KEYS} keys at epoch {epoch}");
    let mut owners = Vec::new();
    for index in 0..KEYS {
        let key = index.to_be_bytes().to_vec();
        let value = Reply::Bulk(Some(key.clone())).encode();
        let command = [b"GET".to_vec(), key];
        let mut owner = None;
        // Probe even the not-yet-joined node and the drained node. A null
        // Redis reply, transport failure or Moving is not NotServing.
        for node in nodes {
            let id = node.member.id.as_str();
            let context = || format!("epoch {epoch}, GET {index} on {id} at {}", node.addr);
            match node::request(node.addr, epoch, &command)
                .await
                .map_err(|error| format!("{}: {error}", context()))?
            {
                DataReply::Redis(reply) if reply == value => {
                    if let Some(first) = owner.replace(id) {
                        return Err(
                            format!("{}: both {first} and {id} served the key", context()).into(),
                        );
                    }
                }
                DataReply::NotServing { .. } => {}
                _ => {
                    return Err(format!("{}: expected exact value or NotServing", context()).into());
                }
            }
        }
        let predicted = expected.ring().owner(&command[1]);
        match owner {
            Some(owner) if Some(owner) == predicted => owners.push(owner),
            _ => {
                return Err(format!(
                    "epoch {epoch}, key {index}: observed {owner:?}, predicted {predicted:?}"
                )
                .into());
            }
        }
    }

    let Status {
        view,
        change,
        key_counts,
    } = coordinator::status(coordinator).await?;
    if change.is_some() || view.epoch() != epoch || view.endpoints() != expected.endpoints() {
        return Err(format!("expected idle epoch {epoch} with the predicted membership").into());
    }
    for (node, reported) in view.endpoints().iter().zip(key_counts) {
        let id = node.member.id.as_str();
        let observed = owners.iter().filter(|&&owner| owner == id).count() as u64;
        if Some(observed) != reported {
            return Err(
                format!("epoch {epoch}, {id}: observed {observed}, status {reported:?}").into(),
            );
        }
    }
    Ok(owners)
}

fn report(
    vnodes: NonZeroU32,
    nodes: &[Endpoint],
    before: &[&str],
    added: &[&str],
    drained: &[&str],
) -> Result<()> {
    let mut csv = io::BufWriter::new(io::stdout().lock());
    writeln!(
        csv,
        "key_hex,initial,after_add,after_remove,mod_initial,mod_after_add,mod_after_remove"
    )?;
    let mut ring_moved = [0; 2];
    let mut mod_moved = [0; 2];
    for (index, ((a, b), c)) in before.iter().zip(added).zip(drained).enumerate() {
        let hash = hash_key(&(index as u64).to_be_bytes());
        let mod_initial = modulo_owner(&nodes[..3], hash);
        let mod_add = modulo_owner(nodes, hash);
        let mod_remove = modulo_owner(&nodes[1..], hash);
        ring_moved[0] += u64::from(a != b);
        ring_moved[1] += u64::from(b != c);
        mod_moved[0] += u64::from(mod_initial != mod_add);
        mod_moved[1] += u64::from(mod_add != mod_remove);
        writeln!(
            csv,
            "{index:016x},{a},{b},{c},{mod_initial},{mod_add},{mod_remove}"
        )?;
    }
    csv.flush()?;
    let counts = |owners: &[&str]| -> Vec<_> {
        nodes
            .iter()
            .map(|node| {
                owners
                    .iter()
                    .filter(|&&owner| owner == node.member.id)
                    .count()
            })
            .collect()
    };
    let initial = counts(before);
    let max = initial.iter().copied().max().unwrap_or(0);
    eprintln!("vnodes={vnodes}; counts in alpha,beta,gamma,extra-1 order:");
    eprintln!(
        "initial={initial:?} after_add={:?} after_remove={:?}",
        counts(added),
        counts(drained)
    );
    eprintln!(
        "fullest/mean={:.3}; ring moved={ring_moved:?}; modulo moved={mod_moved:?}; denominator={KEYS}",
        max as f64 / (KEYS as f64 / 3.0)
    );
    Ok(())
}

fn modulo_owner(nodes: &[Endpoint], hash: u64) -> &str {
    &nodes[(hash % nodes.len() as u64) as usize].member.id
}
