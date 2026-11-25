use std::{env, error::Error, net::SocketAddr};

const USAGE: &str = "usage: cluster-ctl --coordinator <ip:port> status";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [flag, addr, subcommand] = args.as_slice() else {
        return Err(USAGE.into());
    };
    if flag != "--coordinator" || subcommand != "status" {
        return Err(USAGE.into());
    }
    let addr: SocketAddr = addr
        .parse()
        .map_err(|_| "--coordinator requires an IP:port")?;
    let status = keyshift::coordinator::status(addr)
        .await
        .map_err(|error| format!("status via coordinator {addr}: {error}"))?;
    println!("epoch {}", status.view.epoch());
    println!("change idle");
    for (node, count) in status.view.endpoints().iter().zip(status.key_counts) {
        println!(
            "node {} {} vnodes={} keys={count}",
            node.member.id, node.addr, node.member.vnodes
        );
    }
    Ok(())
}
