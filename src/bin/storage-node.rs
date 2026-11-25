use std::{env, error::Error, net::SocketAddr};

use tokio::net::TcpListener;

const USAGE: &str = "usage: storage-node --listen <ip:port> --id <id>";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [listen_flag, addr, id_flag, id] = args.as_slice() else {
        return Err(USAGE.into());
    };
    if listen_flag != "--listen" || id_flag != "--id" {
        return Err(USAGE.into());
    }
    let addr: SocketAddr = addr.parse().map_err(|_| "--listen requires an IP:port")?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|error| format!("storage-node bind {addr}: {error}"))?;
    keyshift::node::run(listener, id.clone()).await?;
    Ok(())
}
