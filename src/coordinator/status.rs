//! Status samples physical counts separately from the routing and change state.

use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use tokio::{task::JoinSet, time::timeout};

use crate::cluster::{Endpoint, View};
use crate::node;
use crate::resp::Request;
use crate::wire::{self, Connection, invalid, parse_field, text};

use super::{ChangeKind, Coordinator, query};

#[derive(Debug)]
pub struct Status {
    /// Participants: committed view if idle, otherwise the larger of the base
    /// and target views. For a drain this still includes the leaver.
    pub view: View,
    pub change: Option<ChangeStatus>,
    /// Physical keys in endpoint order. During a change a count may be
    /// unavailable or include staged bytes or a retained donor copy.
    pub key_counts: Vec<Option<u64>>,
}

#[derive(Debug, Clone)]
pub struct ChangeStatus {
    pub committed_epoch: u64,
    pub target_epoch: u64,
    pub kind: ChangeKind,
    pub addr: SocketAddr,
    pub phase: String,
    pub ready: usize,
    pub cleaned: usize,
    pub total: usize,
    pub failure: Option<String>,
}

impl ChangeStatus {
    fn fields(&self) -> Request {
        vec![
            self.committed_epoch.to_string().into_bytes(),
            self.target_epoch.to_string().into_bytes(),
            self.kind.tag().to_vec(),
            self.addr.to_string().into_bytes(),
            self.phase.as_bytes().to_vec(),
            self.ready.to_string().into_bytes(),
            self.cleaned.to_string().into_bytes(),
            self.total.to_string().into_bytes(),
            self.failure.as_deref().unwrap_or("").as_bytes().to_vec(),
        ]
    }

    fn from_fields(fields: Request) -> io::Result<Option<Self>> {
        match fields.as_slice() {
            [] => Ok(None),
            [
                base,
                target,
                kind,
                addr,
                phase,
                ready,
                cleaned,
                total,
                failure,
            ] => Ok(Some(Self {
                committed_epoch: parse_field(base)?,
                target_epoch: parse_field(target)?,
                kind: ChangeKind::from_tag(kind)?,
                addr: parse_field(addr)?,
                phase: text(phase)?.to_owned(),
                ready: parse_field(ready)?,
                cleaned: parse_field(cleaned)?,
                total: parse_field(total)?,
                failure: if failure.is_empty() {
                    None
                } else {
                    Some(text(failure)?.to_owned())
                },
            })),
            _ => Err(invalid("unexpected status progress fields")),
        }
    }
}

pub async fn status(addr: SocketAddr) -> io::Result<Status> {
    let mut conn = query(addr, &[b"STATUS"]).await?;
    let change = ChangeStatus::from_fields(wire::read_result(&mut conn).await?)?;
    let view = View::from_fields(wire::read_frame(&mut conn).await?)?;
    let counts = wire::read_frame(&mut conn).await?;
    if counts.len() != view.endpoints().len() {
        return Err(invalid("status must contain one count per participant"));
    }
    let key_counts = counts
        .iter()
        .map(|count| {
            if count == b"?" && change.is_some() {
                Ok(None)
            } else {
                parse_field(count).map(Some)
            }
        })
        .collect::<io::Result<_>>()?;
    Ok(Status {
        view,
        change,
        key_counts,
    })
}

impl Coordinator {
    pub(super) async fn send_status(&self, conn: &mut Connection) -> io::Result<()> {
        let (view, change, counts) = loop {
            let (view, change) = {
                let state = self.state.lock().unwrap();
                match &state.change {
                    Some(change) => (change.participants.clone(), Some(change.status.clone())),
                    None => (state.committed.clone(), None),
                }
            };
            let counts = sample_counts(&view, change.is_none()).await;
            if change.is_none() {
                // An idle sample must not mix physical counts from a migration
                // that entered or left the change slot during sampling.
                let state = self.state.lock().unwrap();
                if state.change.is_some() || !Arc::ptr_eq(&view, &state.committed) {
                    continue;
                }
            }
            break (view, change, counts);
        };
        match counts {
            Ok(counts) => {
                wire::write_result(
                    conn,
                    Ok(change.map_or_else(Vec::new, |change| change.fields())),
                )
                .await?;
                wire::write_frame(conn, view.fields()).await?;
                wire::write_frame(conn, counts).await
            }
            Err(error) => wire::write_result(conn, Err(error)).await,
        }
    }
}

async fn sample_counts(view: &View, idle: bool) -> io::Result<Request> {
    let expected_epoch = idle.then_some(view.epoch());
    let mut samples = JoinSet::new();
    for (index, endpoint) in view.endpoints().iter().cloned().enumerate() {
        samples.spawn(async move { (index, sample(&endpoint, expected_epoch).await) });
    }
    let mut counts = vec![Vec::new(); view.endpoints().len()];
    while let Some(result) = samples.join_next().await {
        let (index, count) = result.map_err(io::Error::other)?;
        counts[index] = match count {
            Ok(count) => count.to_string().into_bytes(),
            Err(error) if !idle => {
                eprintln!("coordinator: status count unavailable: {error}");
                b"?".to_vec()
            }
            Err(error) => return Err(error),
        };
    }
    Ok(counts)
}

async fn sample(endpoint: &Endpoint, expected_epoch: Option<u64>) -> io::Result<u64> {
    async {
        // Counts are diagnostic and read-only, unlike transfer and data RPCs.
        let (epoch, count) = timeout(Duration::from_secs(1), node::count(endpoint))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "count deadline elapsed"))??;
        if let Some(expected) = expected_epoch
            && epoch != expected
        {
            return Err(invalid(format!(
                "node reported epoch {epoch}, expected {expected}"
            )));
        }
        Ok(count)
    }
    .await
    .map_err(|error| {
        io::Error::other(format!(
            "count on {} at {}: {error}",
            endpoint.member.id, endpoint.addr
        ))
    })
}
