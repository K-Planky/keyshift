use std::{env, error::Error, io, net::SocketAddr};

use tokio::net::TcpListener;

const USAGE: &str = "usage: storage-node --listen <ip:port> --id <id> [--vnodes <count>]";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [listen_flag, addr, id_flag, id, options @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    if listen_flag != "--listen" || id_flag != "--id" {
        return Err(USAGE.into());
    }
    let join_vnodes = match options {
        [] => "128",
        [flag, count] if flag == "--vnodes" => count,
        _ => return Err(USAGE.into()),
    }
    .parse()
    .map_err(|_| "--vnodes requires a positive vnode count")?;
    let addr: SocketAddr = addr.parse().map_err(|_| "--listen requires an IP:port")?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|error| format!("storage-node bind {addr}: {error}"))?;
    keyshift::node::run(listener, id.clone(), join_vnodes, shutdown_signal()?).await?;
    Ok(())
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};

    // Register before reporting readiness. The listener closes first, but
    // accepted handlers must outlive it so a drain never implies a replay.
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
        Ok(())
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}
