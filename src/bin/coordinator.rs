use std::{env, error::Error, net::SocketAddr};

use keyshift::cluster::{Endpoint, INITIAL_EPOCH, View};
use keyshift::ring::Member;
use tokio::net::TcpListener;

const USAGE: &str =
    "usage: coordinator --listen <ip:port> --node <id> <advertised-ip:port> <vnodes> [--node ...]";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [flag, addr, nodes @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let (nodes, remainder) = nodes.as_chunks::<4>();
    if flag != "--listen" || nodes.is_empty() || !remainder.is_empty() {
        return Err(USAGE.into());
    }
    let addr: SocketAddr = addr.parse().map_err(|_| "--listen requires an IP:port")?;
    let mut endpoints = Vec::new();
    for [flag, id, advertised, vnodes] in nodes {
        if flag != "--node" {
            return Err(USAGE.into());
        }
        endpoints.push(Endpoint {
            member: Member {
                id: id.clone(),
                vnodes: vnodes
                    .parse()
                    .map_err(|_| "--node requires a positive vnode count")?,
            },
            addr: advertised
                .parse()
                .map_err(|_| "--node requires an advertised IP:port")?,
        });
    }
    let view = View::new(INITIAL_EPOCH, endpoints)?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|error| format!("coordinator bind {addr}: {error}"))?;
    keyshift::coordinator::run(listener, view).await?;
    Ok(())
}
