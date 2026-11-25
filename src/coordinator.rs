//! Bootstrap, serialize live joins, and publish independent routing snapshots.

use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{net::TcpListener, time::timeout};

use crate::cluster::{INITIAL_EPOCH, Routing, View, check_addr};
use crate::node::{self, handoff};
use crate::ring::HashRange;
use crate::wire::{self, COORDINATOR_READY, Connection, invalid, parse_field};

mod status;
pub use status::{ChangeStatus, Status, status};

pub async fn fetch_view(addr: SocketAddr) -> io::Result<Routing> {
    let mut conn = query(addr, &[b"VIEW"]).await?;
    Routing::receive(&mut conn).await
}

pub async fn add_node(coordinator: SocketAddr, addr: SocketAddr) -> io::Result<u64> {
    let mut conn = query(coordinator, &[b"ADD", addr.to_string().as_bytes()]).await?;
    let fields = wire::read_result(&mut conn).await?;
    let [epoch] = fields.as_slice() else {
        return Err(invalid("unexpected add-node reply fields"));
    };
    parse_field(epoch)
}

async fn query(addr: SocketAddr, fields: &[&[u8]]) -> io::Result<Connection> {
    let mut conn = wire::connect(addr, COORDINATOR_READY).await?;
    wire::write_fields(&mut conn, fields).await?;
    Ok(conn)
}

struct Coordinator {
    state: Mutex<State>,
    // A separate permit serializes even preflight, without holding the
    // routing/status state while waiting for a node or an operator socket.
    membership: tokio::sync::Mutex<()>,
}

struct State {
    committed: Arc<View>,
    change: Option<Change>,
}

struct Change {
    target: Arc<View>,
    status: ChangeStatus,
    published: Option<HashRange>,
}

impl State {
    fn routing(&self) -> Routing {
        if let Some(change) = &self.change
            && let Some(arc) = change.published
        {
            return Routing::with_prefix(
                self.committed.clone(),
                change.target.clone(),
                change.status.ready,
                arc,
            );
        }
        Routing::committed(self.committed.clone())
    }
}

impl Coordinator {
    async fn add(&self, addr: SocketAddr) -> io::Result<u64> {
        let _permit = self
            .membership
            .try_lock()
            .map_err(|_| invalid("membership change busy"))?;
        let base = {
            let state = self.state.lock().unwrap();
            if state.change.is_some() {
                return Err(invalid(
                    "membership blocked by an incomplete change; see status",
                ));
            }
            state.committed.clone()
        };
        // Preflight has no side effects. Invalid requests leave the cluster idle.
        check_addr(addr)?;
        if base
            .endpoints()
            .iter()
            .any(|endpoint| endpoint.addr == addr)
        {
            return Err(invalid("address is already a cluster member"));
        }
        // A wrong-role listener may never send a readiness marker (e.g. a
        // router waiting for RESP). Only read-only preflight has this deadline.
        let joiner = timeout(Duration::from_secs(1), node::discover(addr))
            .await
            .unwrap_or_else(|_| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "discovery deadline elapsed",
                ))
            })
            .map_err(|error| io::Error::other(format!("discover joiner at {addr}: {error}")))?;
        let epoch = base
            .epoch()
            .checked_add(1)
            .ok_or_else(|| invalid("epoch exhausted"))?;
        let (target, moves) = tokio::task::spawn_blocking({
            let base = base.clone();
            let joiner = joiner.clone();
            move || {
                let mut endpoints = base.endpoints().to_vec();
                endpoints.push(joiner);
                let target = Arc::new(View::new(epoch, endpoints)?);
                let moves = handoff::plan(&base, &target)?;
                Ok::<_, io::Error>((target, moves))
            }
        })
        .await
        .map_err(io::Error::other)??;

        self.state.lock().unwrap().change = Some(Change {
            target: target.clone(),
            status: ChangeStatus {
                committed_epoch: base.epoch(),
                joiner: addr,
                phase: "begin".into(),
                ready: 0,
                cleaned: 0,
                total: moves.len(),
                failure: None,
            },
            published: None,
        });
        // The handler owns the operation through completion even if the CLI
        // disconnects. Never unwind grants on a transport error.
        let result = async {
            for endpoint in std::iter::once(&joiner).chain(base.endpoints()) {
                handoff::begin(endpoint, &base, &target).await?;
            }
            for moving in moves {
                self.phase("fence");
                moving.fence().await?;
                self.phase("stage");
                moving.stage().await?;
                self.phase("activate");
                moving.activate().await?;
                self.update_change(|change| {
                    let range = moving.range();
                    change.published = Some(HashRange {
                        start_exclusive: change
                            .published
                            .map_or(range.start_exclusive, |prefix| prefix.start_exclusive),
                        end_inclusive: range.end_inclusive,
                    });
                    change.status.ready += 1;
                    change.status.phase = "cleanup".into();
                });
                moving.cleanup().await?;
                self.update_change(|change| change.status.cleaned += 1);
            }
            self.phase("finalize");
            for endpoint in target.endpoints() {
                handoff::finalize(endpoint, epoch).await?;
            }
            Ok::<(), io::Error>(())
        }
        .await;
        match result {
            Ok(()) => {
                let mut state = self.state.lock().unwrap();
                state.committed = target;
                state.change = None;
                Ok(epoch)
            }
            Err(error) => {
                self.update_change(|change| change.status.failure = Some(error.to_string()));
                eprintln!("coordinator: add-node {addr} incomplete: {error}");
                Err(error)
            }
        }
    }

    fn update_change(&self, update: impl FnOnce(&mut Change)) {
        update(
            self.state
                .lock()
                .unwrap()
                .change
                .as_mut()
                .expect("membership permit owns change"),
        );
    }

    fn phase(&self, phase: &str) {
        self.update_change(|change| change.status.phase = phase.to_owned());
    }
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
    let coordinator = Arc::new(Coordinator {
        state: Mutex::new(State {
            committed: Arc::new(view),
            change: None,
        }),
        membership: tokio::sync::Mutex::new(()),
    });
    wire::serve(listener, "coordinator", COORDINATOR_READY, move |conn| {
        handle(conn, coordinator.clone())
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

async fn handle(mut conn: Connection, coordinator: Arc<Coordinator>) -> io::Result<()> {
    let header = wire::read_frame(&mut conn).await?;
    match header.as_slice() {
        [kind] if kind == b"VIEW" => {
            let view = coordinator.state.lock().unwrap().routing();
            view.send(&mut conn).await
        }
        [kind] if kind == b"STATUS" => coordinator.send_status(&mut conn).await,
        [kind, addr] if kind == b"ADD" => {
            let result = match parse_field(addr) {
                Ok(addr) => coordinator
                    .add(addr)
                    .await
                    .map(|epoch| vec![epoch.to_string().into_bytes()]),
                Err(error) => Err(error),
            };
            wire::write_result(&mut conn, result).await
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
