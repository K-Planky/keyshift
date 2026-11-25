//! Storage RPCs and the local authorization boundary.

use std::{io, net::SocketAddr, sync::Arc};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::cluster::{Endpoint, INITIAL_EPOCH, View, check_id};
use crate::command::{self, Command};
use crate::resp::Reply;
use crate::store::Store;
use crate::wire::{self, Connection, NODE_READY, invalid, parse_field};

/// A refusal guarantees no data was accessed, unlike a transport error.
#[derive(Debug, PartialEq, Eq)]
pub enum DataReply {
    /// Complete RESP2 reply, including ordinary Redis command errors.
    Redis(Vec<u8>),
    /// Epoch of the installed view, or zero on an uninitialized node.
    NotServing { epoch: u64 },
}

#[derive(Debug)]
pub enum DataError {
    InvalidRequest(io::Error),
    NotSubmitted(io::Error),
    UnknownOutcome(io::Error),
}

impl std::fmt::Display for DataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest(error) => write!(f, "invalid data request: {error}"),
            Self::NotSubmitted(error) => write!(f, "data request not submitted: {error}"),
            Self::UnknownOutcome(error) => write!(f, "unknown data request outcome: {error}"),
        }
    }
}

impl std::error::Error for DataError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidRequest(error)
            | Self::NotSubmitted(error)
            | Self::UnknownOutcome(error) => Some(error),
        }
    }
}

/// Issue one single-key data command without retrying. `epoch` is diagnostic.
pub async fn request(
    addr: SocketAddr,
    epoch: u64,
    command: &[Vec<u8>],
) -> Result<DataReply, DataError> {
    let mut frame = Vec::new();
    wire::append_frame(
        &mut frame,
        &[b"DATA".to_vec(), epoch.to_string().into_bytes()],
    )
    .map_err(DataError::InvalidRequest)?;
    wire::append_frame(&mut frame, command).map_err(DataError::InvalidRequest)?;
    let mut conn = wire::connect(addr, NODE_READY)
        .await
        .map_err(DataError::NotSubmitted)?;
    // Never replay after attempting to write: the full command may have run.
    conn.write_all(&frame)
        .await
        .map_err(DataError::UnknownOutcome)?;
    read_data_reply(&mut conn)
        .await
        .map_err(DataError::UnknownOutcome)
}

async fn read_data_reply(conn: &mut Connection) -> io::Result<DataReply> {
    match conn.read_u8().await? {
        b'N' => Ok(DataReply::NotServing {
            epoch: conn.read_u64().await?,
        }),
        b'R' => {
            let len = conn.read_u64().await?;
            // List replies can exceed request limits. Read incrementally rather
            // than allocating the peer's advertised length up front.
            let mut reply = Vec::new();
            conn.take(len).read_to_end(&mut reply).await?;
            if reply.len() as u64 != len || reply.is_empty() {
                return Err(invalid("incomplete or empty Redis reply"));
            }
            Ok(DataReply::Redis(reply))
        }
        _ => Err(invalid("unexpected data reply tag")),
    }
}

pub(crate) async fn bootstrap(endpoint: &Endpoint, view: &View) -> io::Result<()> {
    let mut conn = wire::connect(endpoint.addr, NODE_READY).await?;
    wire::write_frame(
        &mut conn,
        vec![
            b"BOOTSTRAP".to_vec(),
            endpoint.member.id.as_bytes().to_vec(),
        ],
    )
    .await?;
    wire::write_frame(&mut conn, view.fields()).await?;
    if !wire::read_result(&mut conn).await?.is_empty() {
        return Err(invalid("unexpected bootstrap acknowledgement fields"));
    }
    Ok(())
}

pub(crate) async fn count(endpoint: &Endpoint, epoch: u64) -> io::Result<u64> {
    let mut conn = wire::connect(endpoint.addr, NODE_READY).await?;
    wire::write_frame(
        &mut conn,
        vec![b"COUNT".to_vec(), endpoint.member.id.as_bytes().to_vec()],
    )
    .await?;
    let fields = wire::read_result(&mut conn).await?;
    let [node_epoch, count] = fields.as_slice() else {
        return Err(invalid("unexpected key count reply fields"));
    };
    let node_epoch: u64 = parse_field(node_epoch)?;
    if node_epoch != epoch {
        return Err(invalid(format!(
            "node reported epoch {node_epoch}, expected {epoch}"
        )));
    }
    parse_field(count)
}

struct State {
    id: String,
    installed: Option<View>,
    store: Store,
}

impl State {
    fn install_initial(&mut self, view: View) -> io::Result<()> {
        if view.epoch() != INITIAL_EPOCH || view.endpoint(&self.id).is_none() {
            return Err(invalid(
                "bootstrap requires the initial epoch and a grant for this node ID",
            ));
        }
        if let Some(installed) = &self.installed {
            // Identical bootstrap is a no-op even if the first ACK was lost.
            if installed.epoch() != view.epoch() || installed.endpoints() != view.endpoints() {
                return Err(invalid(
                    "refusing to replace a node's installed view with bootstrap",
                ));
            }
        } else {
            self.installed = Some(view);
        }
        Ok(())
    }

    fn epoch(&self) -> u64 {
        self.installed.as_ref().map_or(0, View::epoch)
    }

    fn execute(&mut self, command: Command) -> Result<Reply, u64> {
        let key = match &command {
            Command::Key(command) => command.key(),
            Command::Exists(keys) if keys.len() == 1 => &keys[0],
            Command::Exists(_) => {
                return Ok(Reply::Error(
                    b"ERR storage requires single-key EXISTS".to_vec(),
                ));
            }
        };
        // Grant check and entire local operation share the same critical section.
        // Check before consulting the store, including for absent keys.
        let owner = self
            .installed
            .as_ref()
            .and_then(|view| view.ring().owner(key));
        if owner != Some(self.id.as_str()) {
            return Err(self.epoch());
        }
        Ok(match command {
            Command::Key(command) => self.store.execute_key(command),
            Command::Exists(keys) => self.store.exists(&keys),
        })
    }
}

pub async fn run(listener: TcpListener, id: String) -> io::Result<()> {
    check_id(&id)?;
    println!("storage-node listening {}", listener.local_addr()?);
    let state = Arc::new(Mutex::new(State {
        id,
        installed: None,
        store: Store::default(),
    }));
    wire::serve(listener, "storage-node", NODE_READY, move |conn| {
        handle(conn, state.clone())
    })
    .await
}

async fn handle(mut conn: Connection, state: Arc<Mutex<State>>) -> io::Result<()> {
    let header = wire::read_frame(&mut conn).await?;
    match header.as_slice() {
        [tag, target] if tag == b"BOOTSTRAP" => {
            let fields = wire::read_frame(&mut conn).await?;
            let view = View::from_fields(fields);
            let result = {
                let mut state = state.lock().await;
                check_target(target, &state)
                    .and_then(|()| state.install_initial(view?))
                    .map(|()| vec![])
            };
            wire::write_result(&mut conn, result).await
        }
        [tag, target] if tag == b"COUNT" => {
            let result = {
                let state = state.lock().await;
                check_target(target, &state).map(|()| {
                    vec![
                        state.epoch().to_string().into_bytes(),
                        state.store.key_count().to_string().into_bytes(),
                    ]
                })
            };
            wire::write_result(&mut conn, result).await
        }
        [tag, epoch] if tag == b"DATA" => {
            let epoch: u64 = parse_field(epoch)?;
            let request = wire::read_frame(&mut conn).await?;
            let reply = match command::parse(request) {
                Ok(command) => state.lock().await.execute(command),
                Err(error) => Ok(error.into_reply()),
            };
            // Do not hold a store guard while encoding or sending the reply.
            write_data_reply(&mut conn, reply).await.map_err(|error| {
                io::Error::other(format!(
                    "sending data reply for request epoch {epoch}: {error}"
                ))
            })
        }
        _ => wire::write_result(&mut conn, Err(invalid("unknown or malformed storage RPC"))).await,
    }
}

fn check_target(target: &[u8], state: &State) -> io::Result<()> {
    if target != state.id.as_bytes() {
        return Err(invalid(format!(
            "RPC target does not match node ID {}",
            state.id
        )));
    }
    Ok(())
}

async fn write_data_reply(conn: &mut Connection, reply: Result<Reply, u64>) -> io::Result<()> {
    match reply {
        Ok(reply) => {
            let bytes = reply.encode();
            conn.write_u8(b'R').await?;
            conn.write_u64(bytes.len() as u64).await?;
            conn.write_all(&bytes).await
        }
        Err(epoch) => {
            conn.write_u8(b'N').await?;
            conn.write_u64(epoch).await
        }
    }
}
