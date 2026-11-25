//! Storage RPCs and the local authorization boundary.

use std::{
    collections::BTreeMap,
    future::Future,
    io,
    net::SocketAddr,
    num::NonZeroU32,
    sync::{Arc, Mutex, MutexGuard},
};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::cluster::{Endpoint, INITIAL_EPOCH, View, check_id};
use crate::command::{self, Command, Operation};
use crate::resp::Reply;
use crate::ring::{Member, hash_key};
use crate::store::{IndexedKey, Store, Value, ValueCell};
use crate::wire::{self, Connection, NODE_READY, invalid, parse_field};

pub mod handoff;
use handoff::{LocalChange, Phase};

/// A refusal guarantees no data was accessed, unlike a transport error.
#[derive(Debug, PartialEq, Eq)]
pub enum DataReply {
    /// Complete RESP2 reply, including ordinary Redis command errors.
    Redis(Vec<u8>),
    /// Epoch of the installed view, or zero on an uninitialized node.
    NotServing { epoch: u64 },
    /// A fenced donor refused before execution. Refresh even if the route has
    /// not changed yet. Epoch names the pending handoff, not a routing grant.
    Moving { epoch: u64 },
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
        b'F' => Ok(DataReply::Moving {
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

pub(crate) async fn discover(addr: SocketAddr) -> io::Result<Endpoint> {
    let mut conn = wire::connect(addr, NODE_READY).await?;
    wire::write_fields(&mut conn, &[b"DISCOVER"]).await?;
    let fields = wire::read_result(&mut conn).await?;
    let [id, vnodes] = fields.as_slice() else {
        return Err(invalid("unexpected node discovery reply fields"));
    };
    Ok(Endpoint {
        member: Member {
            id: wire::text(id)?.to_owned(),
            vnodes: parse_field(vnodes)?,
        },
        addr,
    })
}

pub(crate) async fn count(endpoint: &Endpoint) -> io::Result<(u64, u64)> {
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
    Ok((parse_field(node_epoch)?, parse_field(count)?))
}

struct Node {
    id: String,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    installed: Option<View>,
    store: Store,
    // Only in-flight operations, ordered by hash for an interval-local drain.
    active: BTreeMap<u64, usize>,
    change: Option<LocalChange>,
}

#[derive(Debug)]
enum Refusal {
    NotServing(u64),
    Moving(u64),
}

enum Admission<'a> {
    Complete(Reply),
    Queued(Admitted<'a>, Operation),
}

struct Admitted<'a> {
    node: &'a Node,
    hash: u64,
    value: ValueCell,
}

impl Admitted<'_> {
    async fn execute(self, operation: Operation) -> Reply {
        // Drop the value guard before releasing the admission, with the reply
        // already captured. Sending it does not participate in the drain.
        let mut value = self.value.lock().await;
        value.execute(operation)
    }
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        let mut state = self.node.lock();
        let count = state.active.get_mut(&self.hash).expect("active admission");
        *count -= 1;
        if *count == 0 {
            state.active.remove(&self.hash);
        }
        if let Some(moving) = state
            .change
            .as_ref()
            .and_then(|change| change.at(self.hash))
            && moving.phase == Phase::Fencing
        {
            // One waiter per range; notify_one retains a permit if it hasn't waited yet.
            moving.drained.notify_one();
        }
    }
}

impl State {
    fn install_initial(&mut self, view: View, id: &str) -> io::Result<()> {
        if view.epoch() != INITIAL_EPOCH || view.endpoint(id).is_none() {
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
        } else if self.change.is_some() {
            return Err(invalid("refusing bootstrap during a handoff"));
        } else {
            self.installed = Some(view);
        }
        Ok(())
    }

    fn epoch(&self) -> u64 {
        self.installed.as_ref().map_or(0, View::epoch)
    }

    fn check_grant(&self, id: &str, hash: u64) -> Result<(), Refusal> {
        if let Some(moving) = self.change.as_ref().and_then(|change| change.at(hash)) {
            match moving.phase {
                Phase::Fencing
                | Phase::Drained
                | Phase::Copying
                | Phase::Copied
                | Phase::Cleaning
                | Phase::Cleaned => {
                    return Err(Refusal::Moving(moving.handoff.epoch));
                }
                Phase::Active => return Ok(()),
                _ => {} // The prepared donor still serves; staging grants nothing.
            }
        }
        let owner = self
            .installed
            .as_ref()
            .and_then(|view| view.ring().owner_at(hash));
        if owner == Some(id) {
            Ok(())
        } else {
            Err(Refusal::NotServing(self.epoch()))
        }
    }
}

impl Node {
    fn new(id: String) -> Self {
        Self {
            id,
            state: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Never hold this index/admission guard across an await or a value lock.
        self.state.lock().expect("storage admission state poisoned")
    }

    fn admit(&self, key: IndexedKey, operation: Operation) -> Result<Admission<'_>, Refusal> {
        let mut state = self.lock();
        let hash = key.0;
        state.check_grant(&self.id, hash)?;
        if let Some(value) = state.store.get(&key) {
            *state.active.entry(hash).or_default() += 1;
            Ok(Admission::Queued(
                Admitted {
                    node: self,
                    hash,
                    value,
                },
                operation,
            ))
        } else {
            let (value, reply) = Value::on_absent(operation);
            if let Some(value) = value {
                state.store.insert(key, value);
            }
            Ok(Admission::Complete(reply))
        }
    }

    async fn execute(&self, command: Command) -> Result<Reply, Refusal> {
        match command {
            Command::Key(command) => {
                let key = (hash_key(&command.key), Arc::from(command.key));
                match self.admit(key, command.operation)? {
                    Admission::Queued(admitted, operation) => Ok(admitted.execute(operation).await),
                    Admission::Complete(reply) => Ok(reply),
                }
            }
            Command::Exists(mut keys) if keys.len() == 1 => {
                let key = keys.pop().expect("one EXISTS key");
                let key = (hash_key(&key), Arc::from(key));
                let state = self.lock();
                state.check_grant(&self.id, key.0)?;
                // Entry creation is atomic with admission; commands never delete.
                Ok(Reply::Integer(i64::from(state.store.get(&key).is_some())))
            }
            Command::Exists(_) => Ok(Reply::Error(
                b"ERR storage requires single-key EXISTS".to_vec(),
            )),
        }
    }
}

pub async fn run(
    listener: TcpListener,
    id: String,
    join_vnodes: NonZeroU32,
    shutdown: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    check_id(&id)?;
    println!("storage-node listening {}", listener.local_addr()?);
    let node = Arc::new(Node::new(id));
    wire::serve(
        listener,
        "storage-node",
        NODE_READY,
        shutdown,
        move |conn| handle(conn, node.clone(), join_vnodes),
    )
    .await
}

async fn handle(mut conn: Connection, node: Arc<Node>, join_vnodes: NonZeroU32) -> io::Result<()> {
    let header = wire::read_frame(&mut conn).await?;
    match header.as_slice() {
        [tag, target] if tag == b"BOOTSTRAP" => {
            let fields = wire::read_frame(&mut conn).await?;
            let view = View::from_fields(fields);
            let result = {
                check_target(target, &node.id)
                    .and_then(|()| node.lock().install_initial(view?, &node.id))
                    .map(|()| vec![])
            };
            wire::write_result(&mut conn, result).await
        }
        [tag] if tag == b"DISCOVER" => {
            let result = {
                let state = node.lock();
                if state.installed.is_some()
                    || state.change.is_some()
                    || state.store.key_count() != 0
                {
                    Err(invalid(
                        "join requires an empty storage node without grants",
                    ))
                } else {
                    Ok(vec![
                        node.id.as_bytes().to_vec(),
                        join_vnodes.to_string().into_bytes(),
                    ])
                }
            };
            wire::write_result(&mut conn, result).await
        }
        [tag, target] if tag == b"COUNT" => {
            let result = {
                let state = node.lock();
                check_target(target, &node.id).map(|()| {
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
                Ok(command) => node.execute(command).await,
                Err(error) => Ok(error.into_reply()),
            };
            // Do not hold a store guard while encoding or sending the reply.
            write_data_reply(&mut conn, reply).await.map_err(|error| {
                io::Error::other(format!(
                    "sending data reply for request epoch {epoch}: {error}"
                ))
            })
        }
        _ => handoff::handle(&mut conn, &node, header).await,
    }
}

fn check_target(target: &[u8], id: &str) -> io::Result<()> {
    if target != id.as_bytes() {
        return Err(invalid(format!("RPC target does not match node ID {id}")));
    }
    Ok(())
}

async fn write_data_reply(conn: &mut Connection, reply: Result<Reply, Refusal>) -> io::Result<()> {
    match reply {
        Ok(reply) => {
            let bytes = reply.encode();
            conn.write_u8(b'R').await?;
            conn.write_u64(bytes.len() as u64).await?;
            conn.write_all(&bytes).await
        }
        Err(Refusal::NotServing(epoch)) => {
            conn.write_u8(b'N').await?;
            conn.write_u64(epoch).await
        }
        Err(Refusal::Moving(epoch)) => {
            conn.write_u8(b'F').await?;
            conn.write_u64(epoch).await
        }
    }
}
