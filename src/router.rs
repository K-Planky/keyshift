//! RESP2 client sessions and refusal-driven routing through a cached view.

use std::{io, mem::take, net::SocketAddr, sync::Arc, time::Duration};

use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

use crate::cluster::View;
use crate::command::{self, Command, CommandError};
use crate::coordinator;
use crate::node::{self, DataError, DataReply};
use crate::resp::{self, ReadError, Reply, Request};

struct Router {
    coordinator: SocketAddr,
    view: RwLock<Arc<View>>,
}

pub async fn run(listen: SocketAddr, coordinator: SocketAddr) -> io::Result<()> {
    let view = coordinator::fetch_view(coordinator)
        .await
        .map_err(|error| io::Error::other(format!("initial view from {coordinator}: {error}")))?;
    let router = Arc::new(Router {
        coordinator,
        view: RwLock::new(Arc::new(view)),
    });
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|error| io::Error::other(format!("router bind {listen}: {error}")))?;
    println!("router listening {}", listener.local_addr()?);
    loop {
        let (stream, peer) = listener.accept().await?;
        let router = router.clone();
        tokio::spawn(async move {
            if let Err(error) = serve_client(stream, peer, &router).await {
                eprintln!("router: exchange with {peer}: {error}");
            }
        });
    }
}

async fn serve_client(stream: TcpStream, peer: SocketAddr, router: &Router) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut conn = BufReader::new(stream);
    loop {
        let request = match resp::read_request(&mut conn).await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(ReadError::Protocol(reason)) => {
                let reply = Reply::Error(format!("ERR Protocol error: {reason}").into_bytes());
                return conn.write_all(&reply.encode()).await;
            }
            Err(error) => return Err(io::Error::other(error)),
        };
        let reply = match router.dispatch(request).await {
            Ok(reply) => reply,
            Err(error) => {
                eprintln!("router: routing request from {peer}: {error}");
                Reply::Error(error.to_string().into_bytes()).encode()
            }
        };
        conn.write_all(&reply).await?;
    }
}

impl Router {
    async fn dispatch(&self, mut request: Request) -> io::Result<Vec<u8>> {
        if let Some(reply) = local_reply(&mut request) {
            return Ok(reply.encode());
        }
        match command::parse(request) {
            Err(error) => Ok(error.into_reply().encode()),
            Ok(Command::Key(command)) => self.route(&command.into_request()).await,
            Ok(Command::Exists(keys)) => {
                let mut count = 0;
                for key in keys {
                    match self.route(&[b"EXISTS".to_vec(), key]).await?.as_slice() {
                        b":0\r\n" => {}
                        b":1\r\n" => count += 1,
                        _ => return Err(io::Error::other("ERR invalid storage reply to EXISTS")),
                    }
                }
                Ok(Reply::Integer(count).encode())
            }
        }
    }

    async fn refresh(&self) -> io::Result<Arc<View>> {
        // Slow refreshes must neither hold up other clients nor overwrite a
        // snapshot installed by a concurrent, newer refresh.
        let fetched = coordinator::fetch_view(self.coordinator).await?;
        let mut current = self.view.write().await;
        if fetched.epoch() > current.epoch() {
            *current = Arc::new(fetched);
        }
        Ok(current.clone())
    }

    async fn route(&self, request: &[Vec<u8>]) -> io::Result<Vec<u8>> {
        let key = &request[1]; // dispatch supplies only validated single-key requests
        let mut view = self.view.read().await.clone();
        let mut refreshed = false;
        loop {
            let epoch = view.epoch();
            let addr = destination(&view, key)?;
            let reason = match node::request(addr, epoch, request).await {
                Ok(DataReply::Redis(reply)) => return Ok(reply),
                Ok(DataReply::Moving { epoch: pending }) => {
                    // Only the typed fence refusal authorizes waiting through
                    // an unchanged route. Never resend after an ambiguous reply.
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    view = self.refresh().await.map_err(|error| io::Error::other(format!(
                        "ERR storage {addr} fenced for epoch {pending}; refreshing from {}: {error}",
                        self.coordinator
                    )))?;
                    refreshed = false;
                    continue;
                }
                Ok(DataReply::NotServing { epoch }) => {
                    format!("node refused at local epoch {epoch}")
                }
                Err(error @ DataError::NotSubmitted(_)) => error.to_string(),
                Err(error) => {
                    return Err(io::Error::other(format!(
                        "ERR storage {addr} at routing epoch {epoch}: {error}"
                    )));
                }
            };
            if refreshed {
                return Err(io::Error::other(format!(
                    "ERR storage {addr} at refreshed routing epoch {epoch}: {reason}"
                )));
            }
            view = self.refresh().await.map_err(|error| io::Error::other(format!(
                "ERR storage {addr} at routing epoch {epoch}: {reason}; refreshing from {}: {error}",
                self.coordinator
            )))?;
            if destination(&view, key)? == addr {
                // Static views have no temporary fences. An unchanged route
                // after refresh indicates an inconsistency or unavailable node.
                return Err(io::Error::other(format!(
                    "ERR storage {addr} at routing epoch {epoch}: {reason}; route unchanged after refresh (epoch {})",
                    view.epoch()
                )));
            }
            refreshed = true;
        }
    }
}

fn destination(view: &View, key: &[u8]) -> io::Result<SocketAddr> {
    view.ring()
        .owner(key)
        .and_then(|id| view.endpoint(id))
        .map(|endpoint| endpoint.addr)
        .ok_or_else(|| io::Error::other(format!("ERR no storage owner at epoch {}", view.epoch())))
}

fn local_reply(request: &mut [Vec<u8>]) -> Option<Reply> {
    let [name, args @ ..] = request else {
        return None;
    };
    if name.eq_ignore_ascii_case(b"PING") {
        Some(match args {
            [] => Reply::Simple(b"PONG".to_vec()),
            [message] => Reply::Bulk(Some(take(message))),
            _ => CommandError::Arity("ping").into_reply(),
        })
    } else if name.eq_ignore_ascii_case(b"SELECT") {
        Some(match args {
            [db] => match command::parse_integer(db) {
                Ok(0) => Reply::Simple(b"OK".to_vec()),
                Ok(_) => Reply::Error(b"ERR SELECT is not allowed in cluster mode".to_vec()),
                Err(error) => error.into_reply(),
            },
            _ => CommandError::Arity("select").into_reply(),
        })
    } else {
        None
    }
}
