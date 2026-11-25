//! Deterministic placement and ownership differences between immutable ring views.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU32;

use xxhash_rust::xxh3::{Xxh3, xxh3_64};

/// Hash the raw key bytes with 64-bit XXH3, seed zero.
pub fn hash_key(key: &[u8]) -> u64 {
    xxh3_64(key)
}

/// A storage node's placement configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// Stable, nonempty, case-sensitive ID. Address resolution is outside the ring.
    pub id: String,
    pub vnodes: NonZeroU32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingError {
    EmptyNodeId,
    DuplicateNodeId(String),
}

impl fmt::Display for RingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyNodeId => write!(f, "ring node ID must not be empty"),
            Self::DuplicateNodeId(id) => write!(f, "duplicate ring node ID {id:?}"),
        }
    }
}

impl std::error::Error for RingError {}

/// `(start_exclusive, end_inclusive]` clockwise on the u64 ring.
/// Equal endpoints denote the full ring, not an empty interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashRange {
    pub start_exclusive: u64,
    pub end_inclusive: u64,
}

impl HashRange {
    pub fn contains(&self, position: u64) -> bool {
        if self.start_exclusive < self.end_inclusive {
            self.start_exclusive < position && position <= self.end_inclusive
        } else {
            self.start_exclusive < position || position <= self.end_inclusive
        }
    }

    /// Non-wrapping inclusive segments in index order, low positions first.
    pub(crate) fn segments(self) -> impl Iterator<Item = (u64, u64)> {
        let Self {
            start_exclusive: start,
            end_inclusive: end,
        } = self;
        if start == end {
            [Some((0, u64::MAX)), None]
        } else if start < end {
            [Some((start + 1, end)), None]
        } else {
            [
                Some((0, end)),
                start.checked_add(1).map(|lo| (lo, u64::MAX)),
            ]
        }
        .into_iter()
        .flatten()
    }
}

/// A range whose owner differs between two ring views. `None` means no owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnershipChange<'a> {
    pub range: HashRange,
    pub before: Option<&'a str>,
    pub after: Option<&'a str>,
}

/// Immutable placement only: an owner here is not a grant of serving rights.
#[derive(Debug, Clone)]
pub struct Ring {
    members: Vec<Member>,
    // Winning vnode at each position, stored as an index into members.
    positions: BTreeMap<u64, usize>,
}

impl Ring {
    /// Build from member definitions in any order. Zero members is valid.
    pub fn new(members: Vec<Member>) -> Result<Self, RingError> {
        Self::build(members, vnode_position)
    }

    fn build(
        mut members: Vec<Member>,
        position: impl Fn(&str, u32) -> u64,
    ) -> Result<Self, RingError> {
        members.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        if members.first().is_some_and(|member| member.id.is_empty()) {
            return Err(RingError::EmptyNodeId);
        }
        for pair in members.windows(2) {
            if pair[0].id == pair[1].id {
                return Err(RingError::DuplicateNodeId(pair[0].id.clone()));
            }
        }

        let mut positions = BTreeMap::new();
        for (index, member) in members.iter().enumerate() {
            for ordinal in 0..member.vnodes.get() {
                // On collision the first (node ID, ordinal) in sorted order wins.
                positions
                    .entry(position(&member.id, ordinal))
                    .or_insert(index);
            }
        }
        Ok(Self { members, positions })
    }

    /// All configured members in ID order, including any fully shadowed by collisions.
    pub fn members(&self) -> &[Member] {
        &self.members
    }

    pub fn owner(&self, key: &[u8]) -> Option<&str> {
        self.owner_at(hash_key(key))
    }

    /// Take the first vnode at or clockwise from the position, wrapping as needed.
    pub fn owner_at(&self, position: u64) -> Option<&str> {
        self.positions
            .range(position..)
            .next()
            .or_else(|| self.positions.first_key_value())
            .map(|(_, &index)| self.members[index].id.as_str())
    }

    /// Return disjoint changed ranges in ascending end-position order. Adjacent
    /// ranges with the same owner pair are not merged.
    pub fn changes_to<'a>(&'a self, next: &'a Self) -> Vec<OwnershipChange<'a>> {
        let boundaries: BTreeSet<_> = self
            .positions
            .keys()
            .chain(next.positions.keys())
            .copied()
            .collect();
        let Some(&last) = boundaries.last() else {
            return Vec::new();
        };

        // Neither owner can change within an interval ending at a union boundary.
        let mut changes = Vec::new();
        let mut start = last;
        for end in boundaries {
            let before = self.owner_at(end);
            let after = next.owner_at(end);
            if before != after {
                changes.push(OwnershipChange {
                    range: HashRange {
                        start_exclusive: start,
                        end_inclusive: end,
                    },
                    before,
                    after,
                });
            }
            start = end;
        }
        changes
    }
}

fn vnode_position(id: &str, ordinal: u32) -> u64 {
    // The fixed-width suffix makes the tuple unambiguous. Retained ordinals
    // keep their positions regardless of the member list or vnode count.
    let mut hash = Xxh3::new();
    hash.update(id.as_bytes());
    hash.update(&ordinal.to_be_bytes());
    hash.digest()
}

#[cfg(test)]
mod tests;
