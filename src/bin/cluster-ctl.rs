use std::{env, error::Error, net::SocketAddr};

use keyshift::coordinator;

const USAGE: &str = "usage: cluster-ctl --coordinator <ip:port> {status | add-node <ip:port> | remove-node <ip:port>}";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [flag, addr, command @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    if flag != "--coordinator" {
        return Err(USAGE.into());
    }
    let addr: SocketAddr = addr
        .parse()
        .map_err(|_| "--coordinator requires an IP:port")?;
    match command {
        [cmd] if cmd == "status" => print_status(addr).await,
        [cmd, node] if cmd == "add-node" || cmd == "remove-node" => {
            let node = node
                .parse()
                .map_err(|_| format!("{cmd} requires an advertised IP:port"))?;
            let (verb, result) = if cmd == "add-node" {
                ("added", coordinator::add_node(addr, node).await)
            } else {
                ("removed", coordinator::remove_node(addr, node).await)
            };
            let epoch =
                result.map_err(|error| format!("{cmd} {node} via coordinator {addr}: {error}"))?;
            println!("{verb} {node} at epoch {epoch}");
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}

async fn print_status(addr: SocketAddr) -> Result<(), Box<dyn Error>> {
    let status = coordinator::status(addr)
        .await
        .map_err(|error| format!("status via coordinator {addr}: {error}"))?;
    match status.change {
        Some(change) => {
            println!("epoch {}", change.committed_epoch);
            println!(
                "change {} {} target-epoch={} phase={} ready={}/{} cleaned={}/{}",
                change.kind.command(),
                change.addr,
                change.target_epoch,
                change.phase,
                change.ready,
                change.total,
                change.cleaned,
                change.total
            );
            if let Some(failure) = change.failure {
                println!("change failed: {failure}");
            }
            println!("counts physical (may include staged or retained copies)");
        }
        None => {
            println!("epoch {}", status.view.epoch());
            println!("change idle");
        }
    }
    for (node, count) in status.view.endpoints().iter().zip(status.key_counts) {
        let count = count.map_or_else(|| "unavailable".into(), |count| count.to_string());
        println!(
            "node {} {} vnodes={} keys={count}",
            node.member.id, node.addr, node.member.vnodes
        );
    }
    Ok(())
}
