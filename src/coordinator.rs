//! Bootstrap and publish the initial ring, and collect per-node key counts.

use std::{io, net::SocketAddr, sync::Arc};

use tokio::net::TcpListener;

use crate::cluster::{INITIAL_EPOCH, View};
use crate::node;
use crate::wire::{self, COORDINATOR_READY, Connection, invalid, parse_field};

#[derive(Debug)]
pub struct Status {
    pub view: View,
    /// Same order as `view.endpoints()`. Each count is a separate local sample.
    pub key_counts: Vec<u64>,
}

pub async fn fetch_view(addr: SocketAddr) -> io::Result<View> {
    let mut conn = query(addr, b"VIEW").await?;
    View::from_fields(wire::read_frame(&mut conn).await?)
}

pub async fn status(addr: SocketAddr) -> io::Result<Status> {
    let mut conn = query(addr, b"STATUS").await?;
    let view = View::from_fields(wire::read_frame(&mut conn).await?)?;
    let counts = wire::read_frame(&mut conn).await?;
    if counts.len() != view.endpoints().len() {
        return Err(invalid("status must contain one count per member"));
    }
    let key_counts = counts
        .iter()
        .map(|count| parse_field(count))
        .collect::<io::Result<_>>()?;
    Ok(Status { view, key_counts })
}

async fn query(addr: SocketAddr, kind: &[u8]) -> io::Result<Connection> {
    let mut conn = wire::connect(addr, COORDINATOR_READY).await?;
    wire::write_frame(&mut conn, vec![kind.to_vec()]).await?;
    if !wire::read_result(&mut conn).await?.is_empty() {
        return Err(invalid("unexpected coordinator reply fields"));
    }
    Ok(conn)
}

pub async fn run(listener: TcpListener, view: View) -> io::Result<()> {
    if view.epoch() != INITIAL_EPOCH {
        return Err(invalid("coordinator startup needs the initial epoch"));
    }
    // Bind first so a port conflict cannot leave any grants installed. Close
    // connections without a ready marker during bootstrap: if an advertised
    // node address points here, waiting to accept would deadlock bootstrap.
    {
        let bootstrap = bootstrap_nodes(&view);
        tokio::pin!(bootstrap);
        loop {
            tokio::select! {
                result = &mut bootstrap => { result?; break; }
                incoming = listener.accept() => { drop(incoming?); }
            }
        }
    }
    println!("coordinator listening {}", listener.local_addr()?);
    let view = Arc::new(view);
    wire::serve(listener, "coordinator", COORDINATOR_READY, move |conn| {
        handle(conn, view.clone())
    })
    .await
}

async fn bootstrap_nodes(view: &View) -> io::Result<()> {
    for endpoint in view.endpoints() {
        node::bootstrap(endpoint, view).await.map_err(|error| {
            io::Error::other(format!(
                "bootstrap epoch {} on {} at {}: {error}",
                view.epoch(),
                endpoint.member.id,
                endpoint.addr,
            ))
        })?;
    }
    Ok(())
}

async fn handle(mut conn: Connection, view: Arc<View>) -> io::Result<()> {
    let header = wire::read_frame(&mut conn).await?;
    match header.as_slice() {
        [kind] if kind == b"VIEW" => {
            wire::write_result(&mut conn, Ok(vec![])).await?;
            wire::write_frame(&mut conn, view.fields()).await
        }
        [kind] if kind == b"STATUS" => {
            let mut counts = Vec::with_capacity(view.endpoints().len());
            for endpoint in view.endpoints() {
                match node::count(endpoint, view.epoch()).await {
                    Ok(count) => counts.push(count.to_string().into_bytes()),
                    Err(error) => {
                        let error = io::Error::other(format!(
                            "count at epoch {} on {} at {}: {error}",
                            view.epoch(),
                            endpoint.member.id,
                            endpoint.addr,
                        ));
                        return wire::write_result(&mut conn, Err(error)).await;
                    }
                }
            }
            wire::write_result(&mut conn, Ok(vec![])).await?;
            wire::write_frame(&mut conn, view.fields()).await?;
            wire::write_frame(&mut conn, counts).await
        }
        _ => {
            wire::write_result(
                &mut conn,
                Err(invalid("unknown or malformed coordinator RPC")),
            )
            .await
        }
    }
}
