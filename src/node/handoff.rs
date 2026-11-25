//! Single-range transfer between two nodes. The coordinator must prepare the
//! same old/new views on both sides and publish routing after activation.

use std::{collections::VecDeque, io, sync::Arc};

use crate::cluster::{Endpoint, View};
use crate::resp::Request;
use crate::ring::{HashRange, hash_key};
use crate::store::Value;
use crate::wire::{self, Connection, NODE_READY, invalid, parse_field};

use super::{Node, State};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handoff {
    pub(super) epoch: u64,
    pub(super) range: HashRange,
    donor: Endpoint,
    receiver: Endpoint,
}

impl Handoff {
    /// Select an exact changed interval from two consecutive views. Neither a
    /// new router view nor preparation alone changes who serves the interval.
    pub fn between(before: &View, after: &View, range: HashRange) -> io::Result<Self> {
        if before.epoch().checked_add(1) != Some(after.epoch()) {
            return Err(invalid("handoff requires consecutive epochs"));
        }
        let change = before
            .ring()
            .changes_to(after.ring())
            .into_iter()
            .find(|change| change.range == range)
            .ok_or_else(|| invalid("handoff requires an exact changed interval"))?;
        let donor = change
            .before
            .and_then(|id| before.endpoint(id))
            .ok_or_else(|| invalid("handoff requires a donor"))?;
        let receiver = change
            .after
            .and_then(|id| after.endpoint(id))
            .ok_or_else(|| invalid("handoff requires a receiver"))?;
        if donor.addr == receiver.addr
            || before
                .endpoint(&receiver.member.id)
                .is_some_and(|node| node.addr != receiver.addr)
        {
            return Err(invalid(
                "handoff requires distinct peers and stable receiver address",
            ));
        }
        Ok(Self {
            epoch: after.epoch(),
            range,
            donor: donor.clone(),
            receiver: receiver.clone(),
        })
    }

    pub async fn prepare(&self, before: &View, after: &View) -> io::Result<()> {
        for endpoint in [&self.receiver, &self.donor] {
            async {
                let mut conn = self.connect(endpoint, b"PREPARE").await?;
                wire::write_frame(&mut conn, before.fields()).await?;
                wire::write_frame(&mut conn, after.fields()).await?;
                read_ack(&mut conn).await
            }
            .await
            .map_err(|error| self.context(endpoint, "prepare", error))?;
        }
        Ok(())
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

pub(super) struct LocalMove {
    pub(super) handoff: Handoff,
    pub(super) phase: Phase,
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
            .moving
            .as_mut()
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
    fn prepare(&self, handoff: Handoff, before: &View) -> io::Result<()> {
        let mut state = self.lock();
        if state.moving.is_some() {
            return Err(invalid("node already has a prepared handoff"));
        }
        let phase = if self.id == handoff.donor.member.id {
            Phase::DonorReady
        } else if self.id == handoff.receiver.member.id {
            Phase::ReceiverReady
        } else {
            return Err(invalid("node is not a handoff participant"));
        };
        match &state.installed {
            Some(view)
                if view.epoch() == before.epoch() && view.endpoints() == before.endpoints() => {}
            None if phase == Phase::ReceiverReady
                && before.endpoint(&self.id).is_none()
                && state.store.key_count() == 0 => {}
            _ => return Err(invalid("installed grant does not match handoff base view")),
        }
        state.moving = Some(LocalMove { handoff, phase });
        Ok(())
    }

    fn advance(&self, handoff: &Handoff, expected: Phase, next: Phase) -> io::Result<()> {
        self.lock().moving_in(handoff, expected)?.phase = next;
        Ok(())
    }

    async fn fence(&self, handoff: &Handoff) -> io::Result<()> {
        self.advance(handoff, Phase::DonorReady, Phase::Fencing)?;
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
            self.drained.notified().await;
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
            // A large list can be expensive to drop. Do it outside the index guard.
            drop(removed);
            tokio::task::yield_now().await;
        }
        self.advance(handoff, Phase::Cleaning, Phase::Cleaned)
    }
}

async fn prepare(conn: &mut Connection, node: &Arc<Node>, header: Request) -> io::Result<()> {
    let range = HashRange {
        start_exclusive: parse_field(&header[2])?,
        end_inclusive: parse_field(&header[3])?,
    };
    let before = wire::read_frame(conn).await?;
    let after = wire::read_frame(conn).await?;
    let node = node.clone();
    // Building and comparing large rings need not occupy the data executor.
    tokio::task::spawn_blocking(move || {
        let before = View::from_fields(before)?;
        let after = View::from_fields(after)?;
        let handoff = Handoff::between(&before, &after, range)?;
        if handoff.header(b"PREPARE") != header {
            return Err(invalid("prepare header disagrees with views"));
        }
        node.prepare(handoff, &before)
    })
    .await
    .map_err(io::Error::other)?
}

pub(super) async fn handle(
    conn: &mut Connection,
    node: &Arc<Node>,
    header: Request,
) -> io::Result<()> {
    let [tag, _, _, _, _, _] = header.as_slice() else {
        return wire::write_result(conn, Err(invalid("unknown or malformed storage RPC"))).await;
    };
    if tag == b"PREPARE" {
        let result = prepare(conn, node, header).await;
        return wire::write_result(conn, result.map(|()| vec![])).await;
    }
    let handoff = node
        .lock()
        .moving
        .as_ref()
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
