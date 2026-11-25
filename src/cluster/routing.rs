//! Router snapshots: the committed ring plus a published prefix of a change.

use std::{io, sync::Arc};

use crate::ring::{HashRange, hash_key};
use crate::wire::{self, Connection, invalid, parse_field};

use super::{Endpoint, View};

pub struct Routing {
    base: Arc<View>,
    prefix: Option<Prefix>,
}

struct Prefix {
    ready: usize,
    arc: HashRange,
    pending: Arc<View>,
}

impl Routing {
    pub(crate) fn committed(base: Arc<View>) -> Self {
        Self { base, prefix: None }
    }

    pub(crate) fn with_prefix(
        base: Arc<View>,
        pending: Arc<View>,
        ready: usize,
        arc: HashRange,
    ) -> Self {
        Self {
            base,
            prefix: Some(Prefix {
                ready,
                arc,
                pending,
            }),
        }
    }

    pub fn base(&self) -> &View {
        &self.base
    }

    pub fn version(&self) -> (u64, usize) {
        (
            self.base.epoch(),
            self.prefix.as_ref().map_or(0, |prefix| prefix.ready),
        )
    }

    pub fn destination(&self, key: &[u8]) -> Option<&Endpoint> {
        self.destination_at(hash_key(key))
    }

    fn destination_at(&self, hash: u64) -> Option<&Endpoint> {
        // Between the first and last ready interval, all gaps are unchanged.
        // One clockwise arc therefore represents the entire published prefix.
        let view = match &self.prefix {
            Some(prefix) if prefix.arc.contains(hash) => &prefix.pending,
            _ => &self.base,
        };
        view.ring().owner_at(hash).and_then(|id| view.endpoint(id))
    }

    pub(crate) async fn send(&self, conn: &mut Connection) -> io::Result<()> {
        let metadata = self.prefix.as_ref().map_or_else(Vec::new, |prefix| {
            vec![
                prefix.ready.to_string().into_bytes(),
                prefix.arc.start_exclusive.to_string().into_bytes(),
                prefix.arc.end_inclusive.to_string().into_bytes(),
            ]
        });
        wire::write_result(conn, Ok(metadata)).await?;
        wire::write_frame(conn, self.base.fields()).await?;
        if let Some(prefix) = &self.prefix {
            wire::write_frame(conn, prefix.pending.fields()).await?;
        }
        Ok(())
    }

    pub(crate) async fn receive(conn: &mut Connection) -> io::Result<Self> {
        let metadata = wire::read_result(conn).await?;
        let base = wire::read_frame(conn).await?;
        let prefix = match metadata.as_slice() {
            [] => None,
            [ready, start, end] => {
                let ready = parse_field::<std::num::NonZeroUsize>(ready)?.get();
                let arc = HashRange {
                    start_exclusive: parse_field(start)?,
                    end_inclusive: parse_field(end)?,
                };
                Some((ready, arc, wire::read_frame(conn).await?))
            }
            _ => return Err(invalid("unexpected routing reply fields")),
        };
        tokio::task::spawn_blocking(move || {
            let base = Arc::new(View::from_fields(base)?);
            match prefix {
                None => Ok(Self::committed(base)),
                Some((ready, arc, fields)) => {
                    let pending = Arc::new(View::from_fields(fields)?);
                    if base.epoch().checked_add(1) != Some(pending.epoch()) {
                        return Err(invalid("routing prefix requires consecutive epochs"));
                    }
                    Ok(Self::with_prefix(base, pending, ready, arc))
                }
            }
        })
        .await
        .map_err(io::Error::other)?
    }
}

#[cfg(test)]
mod tests {
    use crate::ring::Member;

    use super::*;

    #[test]
    fn routing_arc_matches_exact_ready_ranges_including_wrap_and_gaps() {
        let node = |id: &str, vnodes: u32, port: u16| Endpoint {
            member: Member {
                id: id.into(),
                vnodes: vnodes.try_into().unwrap(),
            },
            addr: ([127, 0, 0, 1], port).into(),
        };
        let base = Arc::new(View::new(1, vec![node("alpha", 32, 1), node("beta", 19, 2)]).unwrap());
        let mut endpoints = base.endpoints().to_vec();
        endpoints.push(node("gamma", 8, 3));
        let target = Arc::new(View::new(2, endpoints).unwrap());
        let changes = base.ring().changes_to(target.ring());
        let start = changes[0].range.start_exclusive;
        assert!(
            start > changes[0].range.end_inclusive,
            "fixture has a wrapping first range"
        );
        let hashes: Vec<_> = changes
            .iter()
            .flat_map(|change| {
                let range = change.range;
                [
                    range.start_exclusive,
                    range.start_exclusive.wrapping_add(1),
                    range.end_inclusive,
                    range.end_inclusive.wrapping_add(1),
                ]
            })
            .chain([0, u64::MAX])
            .chain((0..1024u32).map(|n| hash_key(&n.to_be_bytes())))
            .collect();
        for ready in 1..=changes.len() {
            let arc = HashRange {
                start_exclusive: start,
                end_inclusive: changes[ready - 1].range.end_inclusive,
            };
            let routing = Routing::with_prefix(base.clone(), target.clone(), ready, arc);
            assert_eq!(routing.version(), (1, ready));
            for &hash in &hashes {
                let view = if changes[..ready]
                    .iter()
                    .any(|change| change.range.contains(hash))
                {
                    &target
                } else {
                    &base
                };
                let owner = view.ring().owner_at(hash).unwrap();
                assert_eq!(
                    routing.destination_at(hash),
                    view.endpoint(owner),
                    "prefix {ready}, hash {hash}"
                );
            }
        }
    }
}
