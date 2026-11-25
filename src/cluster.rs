//! The coordinator's routing view: placement plus advertised storage endpoints.

use std::collections::BTreeSet;
use std::{
    io,
    net::{IpAddr, SocketAddr},
};

use crate::resp::{MAX_ARGUMENTS, Request};
use crate::ring::{Member, Ring};
use crate::wire::{invalid, parse_field, text};

mod routing;
pub use routing::Routing;

pub const INITIAL_EPOCH: u64 = 1;
const MAX_MEMBERS: usize = (MAX_ARGUMENTS - 1) / 3;
const MAX_TOTAL_VNODES: u64 = 1_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub member: Member,
    pub addr: SocketAddr,
}

#[derive(Debug)]
pub struct View {
    epoch: u64,
    endpoints: Vec<Endpoint>,
    ring: Ring,
}

impl View {
    pub fn new(epoch: u64, mut endpoints: Vec<Endpoint>) -> io::Result<Self> {
        if epoch == 0 || !(1..=MAX_MEMBERS).contains(&endpoints.len()) {
            return Err(invalid(format!(
                "view requires a positive epoch and 1..={MAX_MEMBERS} members"
            )));
        }
        let mut addrs = BTreeSet::new();
        let mut vnodes = 0;
        for endpoint in &endpoints {
            check_id(&endpoint.member.id)?;
            let addr = endpoint.addr;
            check_addr(addr)?;
            if !addrs.insert(addr) {
                return Err(invalid(format!(
                    "duplicate advertised storage address {addr}"
                )));
            }
            vnodes += u64::from(endpoint.member.vnodes.get());
        }
        if vnodes > MAX_TOTAL_VNODES {
            return Err(invalid(format!(
                "view exceeds {MAX_TOTAL_VNODES} total vnodes"
            )));
        }
        endpoints.sort_unstable_by(|a, b| a.member.id.cmp(&b.member.id));
        let ring = Ring::new(endpoints.iter().map(|node| node.member.clone()).collect())
            .map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            epoch,
            endpoints,
            ring,
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn ring(&self) -> &Ring {
        &self.ring
    }

    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }

    pub fn endpoint(&self, id: &str) -> Option<&Endpoint> {
        let index = self
            .endpoints
            .binary_search_by_key(&id, |node| node.member.id.as_str())
            .ok()?;
        self.endpoints.get(index)
    }

    pub(crate) fn fields(&self) -> Request {
        let mut fields = vec![self.epoch.to_string().into_bytes()];
        for node in &self.endpoints {
            fields.extend([
                node.member.id.as_bytes().to_vec(),
                node.addr.to_string().into_bytes(),
                node.member.vnodes.to_string().into_bytes(),
            ]);
        }
        fields
    }

    pub(crate) fn from_fields(fields: Request) -> io::Result<Self> {
        let [epoch, members @ ..] = fields.as_slice() else {
            return Err(invalid("missing view epoch"));
        };
        let (members, remainder) = members.as_chunks::<3>();
        if !remainder.is_empty() {
            return Err(invalid("incomplete view member"));
        }
        let endpoints = members
            .iter()
            .map(|[id, addr, vnodes]| {
                Ok(Endpoint {
                    member: Member {
                        id: text(id)?.to_owned(),
                        vnodes: parse_field(vnodes)?,
                    },
                    addr: parse_field(addr)?,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        Self::new(parse_field(epoch)?, endpoints)
    }
}

pub(crate) fn check_addr(addr: SocketAddr) -> io::Result<()> {
    let ip = addr.ip().to_canonical();
    if addr.port() == 0
        || ip.is_unspecified()
        || ip.is_multicast()
        || matches!(ip, IpAddr::V4(ip) if ip.is_broadcast())
    {
        return Err(invalid(format!(
            "invalid advertised storage address {addr}"
        )));
    }
    Ok(())
}

pub(crate) fn check_id(id: &str) -> io::Result<()> {
    if !(1..=64).contains(&id.len())
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(invalid(
            "node ID must contain 1–64 ASCII letters, digits, '_', '.', or '-'",
        ));
    }
    Ok(())
}
