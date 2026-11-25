//! Change-scoped storage grants and the transfer of each fenced range.

use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::Arc,
};

use tokio::sync::Notify;

use crate::cluster::{Endpoint, View};
use crate::resp::Request;
use crate::ring::{HashRange, hash_key};
use crate::store::{Value, ValueCell};
use crate::wire::{self, Connection, NODE_READY, invalid, parse_field};

use super::{Node, State, check_target};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handoff {
    pub(super) epoch: u64,
    pub(super) range: HashRange,
    donor: Endpoint,
    receiver: Endpoint,
}

/// The exact changed intervals in ascending end-position order. Each node
/// builds this plan once per change; only its local ranges affect admissions.
pub fn plan(before: &View, after: &View) -> io::Result<Vec<Handoff>> {
    if before.epoch().checked_add(1) != Some(after.epoch()) {
        return Err(invalid("handoff requires consecutive epochs"));
    }
    for endpoint in before.endpoints() {
        if after
            .endpoint(&endpoint.member.id)
            .is_some_and(|peer| peer != endpoint)
        {
            return Err(invalid(
                "retained nodes must keep their address and vnode count",
            ));
        }
    }
    before
        .ring()
        .changes_to(after.ring())
        .into_iter()
        .map(|change| {
            let donor = change
                .before
                .and_then(|id| before.endpoint(id))
                .ok_or_else(|| invalid("handoff requires a donor"))?;
            let receiver = change
                .after
                .and_then(|id| after.endpoint(id))
                .ok_or_else(|| invalid("handoff requires a receiver"))?;
            if donor.addr == receiver.addr {
                return Err(invalid("handoff requires distinct peers"));
            }
            Ok(Handoff {
                epoch: after.epoch(),
                range: change.range,
                donor: donor.clone(),
                receiver: receiver.clone(),
            })
        })
        .collect()
}

pub async fn begin(endpoint: &Endpoint, before: &View, after: &View) -> io::Result<()> {
    async {
        let mut conn = wire::connect(endpoint.addr, NODE_READY).await?;
        wire::write_fields(&mut conn, &[b"BEGIN", endpoint.member.id.as_bytes()]).await?;
        wire::write_frame(&mut conn, before.fields()).await?;
        wire::write_frame(&mut conn, after.fields()).await?;
        read_ack(&mut conn).await
    }
    .await
    .map_err(|error| change_error(endpoint, after.epoch(), "begin", error))
}

pub(crate) async fn finalize(endpoint: &Endpoint, epoch: u64) -> io::Result<()> {
    async {
        let mut conn = wire::connect(endpoint.addr, NODE_READY).await?;
        wire::write_fields(
            &mut conn,
            &[
                b"FINALIZE",
                endpoint.member.id.as_bytes(),
                epoch.to_string().as_bytes(),
            ],
        )
        .await?;
        read_ack(&mut conn).await
    }
    .await
    .map_err(|error| change_error(endpoint, epoch, "finalize", error))
}

fn change_error(endpoint: &Endpoint, epoch: u64, phase: &str, error: io::Error) -> io::Error {
    io::Error::other(format!(
        "{phase} epoch {epoch} on {} at {}: {error}",
        endpoint.member.id, endpoint.addr
    ))
}

impl Handoff {
    pub(crate) fn range(&self) -> HashRange {
        self.range
    }

    pub async fn fence(&self) -> io::Result<()> {
        self.control(&self.donor, b"FENCE", "fence").await
    }

    pub async fn stage(&self) -> io::Result<()> {
        self.control(&self.receiver, b"STAGE", "stage").await
    }

    pub async fn activate(&self) -> io::Result<()> {
        self.control(&self.receiver, b"ACTIVATE", "activate").await
    }

    /// Call after publishing the activated range. The donor also checks the
    /// receiver's active grant before deleting anything.
    pub async fn cleanup(&self) -> io::Result<()> {
        self.control(&self.donor, b"CLEANUP", "cleanup").await
    }

    fn header(&self, tag: &[u8]) -> Request {
        vec![
            tag.to_vec(),
            self.epoch.to_string().into_bytes(),
            self.range.start_exclusive.to_string().into_bytes(),
            self.range.end_inclusive.to_string().into_bytes(),
            self.donor.member.id.as_bytes().to_vec(),
            self.receiver.member.id.as_bytes().to_vec(),
        ]
    }

    async fn connect(&self, endpoint: &Endpoint, tag: &[u8]) -> io::Result<Connection> {
        let mut conn = wire::connect(endpoint.addr, NODE_READY).await?;
        wire::write_frame(&mut conn, self.header(tag)).await?;
        Ok(conn)
    }

    async fn control(&self, endpoint: &Endpoint, tag: &[u8], phase: &str) -> io::Result<()> {
        async {
            let mut conn = self.connect(endpoint, tag).await?;
            read_ack(&mut conn).await
        }
        .await
        .map_err(|error| self.context(endpoint, phase, error))
    }

    fn context(&self, endpoint: &Endpoint, phase: &str, error: io::Error) -> io::Error {
        io::Error::other(format!(
            "{phase} epoch {} range ({}, {}] on {} at {}: {error}",
            self.epoch,
            self.range.start_exclusive,
            self.range.end_inclusive,
            endpoint.member.id,
            endpoint.addr
        ))
    }
}

async fn read_ack(conn: &mut Connection) -> io::Result<()> {
    if !wire::read_result(conn).await?.is_empty() {
        return Err(invalid("unexpected handoff acknowledgement fields"));
    }
    Ok(())
}

pub(super) struct LocalChange {
    pending: View,
    moves: BTreeMap<u64, LocalMove>,
    unfinished: usize,
}

impl LocalChange {
    fn new(id: &str, before: &View, pending: View) -> io::Result<Self> {
        if before.endpoint(id).is_none() && pending.endpoint(id).is_none() {
            return Err(invalid("node is not a change participant"));
        }
        let moves = plan(before, &pending)?
            .into_iter()
            .filter_map(|handoff| {
                let phase = if id == handoff.donor.member.id {
                    Phase::DonorReady
                } else if id == handoff.receiver.member.id {
                    Phase::ReceiverReady
                } else {
                    return None;
                };
                Some((
                    handoff.range.end_inclusive,
                    LocalMove {
                        handoff,
                        phase,
                        drained: Arc::new(Notify::new()),
                    },
                ))
            })
            .collect::<BTreeMap<_, _>>();
        Ok(Self {
            pending,
            unfinished: moves.len(),
            moves,
        })
    }

    pub(super) fn at(&self, hash: u64) -> Option<&LocalMove> {
        // The next local end (wrapping if needed) may be past a gap, so
        // also check the start before using its grant.
        self.moves
            .range(hash..)
            .next()
            .or_else(|| self.moves.first_key_value())
            .map(|(_, moving)| moving)
            .filter(|moving| moving.handoff.range.contains(hash))
    }
}

pub(super) struct LocalMove {
    pub(super) handoff: Handoff,
    pub(super) phase: Phase,
    pub(super) drained: Arc<Notify>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    DonorReady,
    Fencing,
    Drained,
    Copying,
    Copied,
    Cleaning,
    Cleaned,
    ReceiverReady,
    Receiving,
    Staged,
    Active,
}

impl State {
    fn moving_in(&mut self, handoff: &Handoff, expected: Phase) -> io::Result<&mut LocalMove> {
        let moving = self
            .change
            .as_mut()
            .and_then(|change| change.moves.get_mut(&handoff.range.end_inclusive))
            .filter(|moving| moving.handoff == *handoff)
            .ok_or_else(|| invalid("no matching prepared handoff"))?;
        if moving.phase != expected {
            return Err(invalid(format!(
                "handoff phase is {:?}, expected {expected:?}",
                moving.phase
            )));
        }
        Ok(moving)
    }
}

impl Node {
    fn begin(&self, before: &View, pending: View) -> io::Result<()> {
        let change = LocalChange::new(&self.id, before, pending)?;
        let mut state = self.lock();
        if state.change.is_some() {
            return Err(invalid("node already has a prepared change"));
        }
        match &state.installed {
            Some(view)
                if view.epoch() == before.epoch() && view.endpoints() == before.endpoints() => {}
            None if before.endpoint(&self.id).is_none() && state.store.key_count() == 0 => {}
            _ => return Err(invalid("installed grant does not match handoff base view")),
        }
        state.change = Some(change);
        Ok(())
    }

    fn finalize(&self, epoch: u64) -> io::Result<()> {
        let mut state = self.lock();
        let change = state
            .change
            .as_ref()
            .filter(|change| change.pending.epoch() == epoch)
            .ok_or_else(|| invalid("no matching change to finalize"))?;
        if change.unfinished != 0 {
            return Err(invalid("cannot finalize with unfinished local ranges"));
        }
        if change.pending.endpoint(&self.id).is_none() && state.store.key_count() != 0 {
            return Err(invalid("cannot finalize removal while local keys remain"));
        }
        let LocalChange { pending, moves, .. } = state.change.take().expect("checked change");
        // Identical serving rights on either side of this atomic update.
        let old = state.installed.replace(pending);
        drop(state);
        drop((old, moves));
        Ok(())
    }

    fn advance(&self, handoff: &Handoff, expected: Phase, next: Phase) -> io::Result<()> {
        let mut state = self.lock();
        state.moving_in(handoff, expected)?.phase = next;
        // These are the only terminal phases; each range reaches one at most once.
        if matches!(next, Phase::Active | Phase::Cleaned) {
            state.change.as_mut().expect("matched change").unfinished -= 1;
        }
        Ok(())
    }

    async fn fence(&self, handoff: &Handoff) -> io::Result<()> {
        let drained = {
            let mut state = self.lock();
            let moving = state.moving_in(handoff, Phase::DonorReady)?;
            moving.phase = Phase::Fencing;
            moving.drained.clone()
        };
        loop {
            let has_active = {
                let state = self.lock();
                handoff
                    .range
                    .segments()
                    .any(|(lo, hi)| state.active.range(lo..=hi).next().is_some())
            };
            if !has_active {
                return self.advance(handoff, Phase::Fencing, Phase::Drained);
            }
            drained.notified().await;
        }
    }

    async fn stage(&self, handoff: &Handoff) -> io::Result<()> {
        self.lock().moving_in(handoff, Phase::ReceiverReady)?;
        async {
            let mut conn = handoff.connect(&handoff.donor, b"COPY").await?;
            // A premature STAGE must not change state. The donor claims COPY
            // only once, after draining; only that exchange can begin staging.
            read_ack(&mut conn).await?;
            self.advance(handoff, Phase::ReceiverReady, Phase::Receiving)?;
            while let Some((key, value)) = read_value(&mut conn, handoff.range).await? {
                if !self.lock().store.insert(key, value) {
                    return Err(invalid("duplicate key in staged range"));
                }
                tokio::task::yield_now().await;
            }
            self.advance(handoff, Phase::Receiving, Phase::Staged)
        }
        .await
        .map_err(|error| handoff.context(&handoff.donor, "copy from donor", error))
    }

    async fn copy(&self, conn: &mut Connection, handoff: &Handoff) -> io::Result<()> {
        let claimed = self.advance(handoff, Phase::Drained, Phase::Copying);
        let copying = claimed.is_ok();
        wire::write_result(conn, claimed.map(|()| vec![])).await?;
        if !copying {
            return Ok(());
        }
        let mut cursor = None;
        loop {
            let next = self.lock().store.next_in(handoff.range, cursor.as_ref());
            let Some((key, cell)) = next else { break };
            {
                // This cell is frozen: no data RPC can hold or wait for it.
                // Keep the index/admission lock free while streaming the value.
                let value = cell.lock().await;
                write_value(conn, &key.1, &value).await?;
            }
            cursor = Some(key);
            tokio::task::yield_now().await;
        }
        self.advance(handoff, Phase::Copying, Phase::Copied)?;
        wire::write_fields(conn, &[b"END"]).await
    }

    async fn cleanup(&self, handoff: &Handoff) -> io::Result<()> {
        // Check locally first, before dialing the receiver. Recheck when
        // claiming cleanup so concurrent requests cannot both remove entries.
        self.lock().moving_in(handoff, Phase::Copied)?;
        handoff
            .control(&handoff.receiver, b"CHECKACTIVE", "check active")
            .await?;
        self.advance(handoff, Phase::Copied, Phase::Cleaning)?;
        loop {
            let removed = {
                let mut state = self.lock();
                let Some((key, _)) = state.store.next_in(handoff.range, None) else {
                    break;
                };
                state.store.remove(&key)
            };
            if let Some(removed) = removed {
                reclaim_copy(removed).await;
            }
            tokio::task::yield_now().await;
        }
        self.advance(handoff, Phase::Cleaning, Phase::Cleaned)
    }
}

async fn reclaim_copy(cell: ValueCell) {
    // The donor is fenced and drained. Reclaim the detached value without
    // monopolizing the node's executor even if a list grew over many pushes.
    const RECLAIM_BATCH: usize = 1024;
    if let Some(cell) = Arc::into_inner(cell)
        && let Value::List(mut items) = cell.into_inner()
    {
        while items.len() > RECLAIM_BATCH {
            items.truncate(items.len() - RECLAIM_BATCH);
            tokio::task::yield_now().await;
        }
    }
}

async fn receive_begin(conn: &mut Connection, node: &Arc<Node>, target: &[u8]) -> io::Result<()> {
    check_target(target, &node.id)?;
    let before = wire::read_frame(conn).await?;
    let after = wire::read_frame(conn).await?;
    let node = node.clone();
    // Building and comparing large rings need not occupy the data executor.
    tokio::task::spawn_blocking(move || {
        let before = View::from_fields(before)?;
        let after = View::from_fields(after)?;
        node.begin(&before, after)
    })
    .await
    .map_err(io::Error::other)?
}

pub(super) async fn handle(
    conn: &mut Connection,
    node: &Arc<Node>,
    header: Request,
) -> io::Result<()> {
    let (tag, end) = match header.as_slice() {
        [tag, target] if tag == b"BEGIN" => {
            let result = receive_begin(conn, node, target).await;
            return wire::write_result(conn, result.map(|()| vec![])).await;
        }
        [tag, target, epoch] if tag == b"FINALIZE" => {
            let result = async {
                check_target(target, &node.id)?;
                let epoch = parse_field(epoch)?;
                let node = node.clone();
                // Reclaiming the previous ring and range table can be expensive.
                tokio::task::spawn_blocking(move || node.finalize(epoch))
                    .await
                    .map_err(io::Error::other)?
            }
            .await;
            return wire::write_result(conn, result.map(|()| vec![])).await;
        }
        [tag, _, _, end, _, _] => (tag, parse_field::<u64>(end)?),
        _ => {
            return wire::write_result(conn, Err(invalid("unknown or malformed storage RPC")))
                .await;
        }
    };
    let handoff = node
        .lock()
        .change
        .as_ref()
        .and_then(|change| change.moves.get(&end))
        .map(|moving| moving.handoff.clone());
    let Some(handoff) = handoff.filter(|handoff| handoff.header(tag) == header) else {
        return wire::write_result(conn, Err(invalid("no matching prepared handoff"))).await;
    };
    let result = match tag.as_slice() {
        b"FENCE" => node.fence(&handoff).await,
        b"STAGE" => node.stage(&handoff).await,
        b"COPY" => {
            return node
                .copy(conn, &handoff)
                .await
                .map_err(|error| handoff.context(&handoff.donor, "sending image", error));
        }
        b"ACTIVATE" => node.advance(&handoff, Phase::Staged, Phase::Active),
        b"CHECKACTIVE" => node.lock().moving_in(&handoff, Phase::Active).map(|_| ()),
        b"CLEANUP" => node.cleanup(&handoff).await,
        _ => Err(invalid("unknown storage handoff RPC")),
    };
    wire::write_result(conn, result.map(|()| vec![])).await
}

async fn write_value(conn: &mut Connection, key: &[u8], value: &Value) -> io::Result<()> {
    match value {
        Value::String(bytes) => {
            wire::write_fields(conn, &[b"STRING", key]).await?;
            wire::write_fields(conn, &[b"BYTES", bytes.as_slice()]).await
        }
        Value::List(items) => {
            wire::write_fields(conn, &[b"LIST", key]).await?;
            for item in items {
                wire::write_fields(conn, &[b"ITEM", item.as_slice()]).await?;
            }
            wire::write_fields(conn, &[b"ENDKEY"]).await
        }
    }
}

async fn read_value(
    conn: &mut Connection,
    range: HashRange,
) -> io::Result<Option<(crate::store::IndexedKey, Value)>> {
    let record = wire::read_frame(conn).await?;
    let mut fields = record.into_iter();
    let (Some(tag), key, None) = (fields.next(), fields.next(), fields.next()) else {
        return Err(invalid("malformed image record"));
    };
    let Some(key) = key else {
        return if tag == b"END" {
            Ok(None)
        } else {
            Err(invalid("expected image key or end"))
        };
    };
    let hash = hash_key(&key);
    if !range.contains(hash) {
        return Err(invalid("image key outside prepared interval"));
    }
    let value = match tag.as_slice() {
        b"STRING" => {
            let mut record = wire::read_frame(conn).await?;
            if !matches!(record.as_slice(), [tag, _] if tag == b"BYTES") {
                return Err(invalid("expected string bytes in image"));
            }
            Value::String(record.pop().expect("validated string record"))
        }
        b"LIST" => {
            let mut items = VecDeque::new();
            loop {
                let mut record = wire::read_frame(conn).await?;
                match record.as_slice() {
                    [tag, _] if tag == b"ITEM" => {
                        items.push_back(record.pop().expect("validated item record"))
                    }
                    [tag] if tag == b"ENDKEY" && !items.is_empty() => break,
                    _ => return Err(invalid("malformed list in image")),
                }
            }
            Value::List(items)
        }
        _ => return Err(invalid("unknown image value type")),
    };
    Ok(Some(((hash, Arc::from(key)), value)))
}

#[cfg(test)]
mod tests;
