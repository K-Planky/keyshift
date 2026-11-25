use std::{env, error::Error, net::SocketAddr};

const USAGE: &str = "usage: router --listen <ip:port> --coordinator <ip:port>";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [listen_flag, listen, coordinator_flag, coordinator] = args.as_slice() else {
        return Err(USAGE.into());
    };
    if listen_flag != "--listen" || coordinator_flag != "--coordinator" {
        return Err(USAGE.into());
    }
    let listen: SocketAddr = listen.parse().map_err(|_| "--listen requires an IP:port")?;
    let coordinator: SocketAddr = coordinator
        .parse()
        .map_err(|_| "--coordinator requires an IP:port")?;
    keyshift::router::run(listen, coordinator).await?;
    Ok(())
}
