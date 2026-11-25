//! In-memory values only. Callers must enforce ownership before accessing a key.

use std::collections::{BTreeMap, VecDeque, btree_map::Entry};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::command::{End, Operation};
use crate::resp::Reply;
use crate::ring::HashRange;

pub(crate) enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

pub(crate) type IndexedKey = (u64, Arc<[u8]>);
pub(crate) type ValueCell = Arc<Mutex<Value>>;

#[derive(Default)]
pub(crate) struct Store {
    // Raw bytes distinguish collisions. The hash prefix supports range-local scans.
    values: BTreeMap<IndexedKey, ValueCell>,
}

impl Store {
    pub(crate) fn key_count(&self) -> usize {
        self.values.len()
    }

    pub(crate) fn get(&self, key: &IndexedKey) -> Option<ValueCell> {
        self.values.get(key).cloned()
    }

    /// Stage only a new entry; do not silently replace a value on duplicate input.
    pub(crate) fn insert(&mut self, key: IndexedKey, value: Value) -> bool {
        if let Entry::Vacant(slot) = self.values.entry(key) {
            slot.insert(Arc::new(Mutex::new(value)));
            true
        } else {
            false
        }
    }

    pub(crate) fn next_in(
        &self,
        range: HashRange,
        after: Option<&IndexedKey>,
    ) -> Option<(IndexedKey, ValueCell)> {
        for (lo, hi) in range.segments() {
            if after.is_some_and(|key| key.0 > hi) {
                continue;
            }
            let first = match after {
                Some(key) if key.0 >= lo => Excluded(key.clone()),
                _ => Included((lo, Arc::from([]))),
            };
            let end = hi
                .checked_add(1)
                .map_or(Unbounded, |pos| Excluded((pos, Arc::from([]))));
            if let Some((key, value)) = self.values.range((first, end)).next() {
                return Some((key.clone(), value.clone()));
            }
        }
        None
    }

    pub(crate) fn remove(&mut self, key: &IndexedKey) -> Option<ValueCell> {
        self.values.remove(key)
    }
}

impl Value {
    /// A first write can create its value immediately at admission: all request
    /// bytes are already available and at most one request's items are moved.
    pub(crate) fn on_absent(operation: Operation) -> (Option<Self>, Reply) {
        match operation {
            Operation::Set(value) => (Some(Self::String(value)), ok()),
            Operation::Push { end, values } => {
                let mut items = VecDeque::new();
                let reply = push(&mut items, end, values);
                (Some(Self::List(items)), reply)
            }
            Operation::Get => (None, Reply::Bulk(None)),
            Operation::ListLength => (None, Reply::Integer(0)),
            Operation::ListRange { .. } => (None, Reply::Array(Some(Vec::new()))),
        }
    }

    pub(crate) fn execute(&mut self, operation: Operation) -> Reply {
        match (self, operation) {
            (slot, Operation::Set(value)) => {
                *slot = Self::String(value);
                ok()
            }
            (Self::String(value), Operation::Get) => Reply::Bulk(Some(value.clone())),
            (Self::List(items), Operation::Push { end, values }) => push(items, end, values),
            (Self::List(items), Operation::ListLength) => Reply::Integer(items.len() as i64),
            (Self::List(items), Operation::ListRange { start, stop }) => {
                list_range(items, start, stop)
            }
            _ => wrong_type(),
        }
    }
}

fn ok() -> Reply {
    Reply::Simple(b"OK".to_vec())
}

fn push(items: &mut VecDeque<Vec<u8>>, end: End, values: Vec<Vec<u8>>) -> Reply {
    for bytes in values {
        match end {
            End::Left => items.push_front(bytes),
            End::Right => items.push_back(bytes),
        }
    }
    Reply::Integer(items.len() as i64)
}

fn wrong_type() -> Reply {
    Reply::Error(b"WRONGTYPE Operation against a key holding the wrong kind of value".to_vec())
}

fn list_range(items: &VecDeque<Vec<u8>>, start: i64, stop: i64) -> Reply {
    let len = items.len() as i64;
    let from_head = |index| if index < 0 { len + index } else { index };
    // Clamp only the start at the head and the stop at the tail. A stop
    // before the head must give an empty range, not include the first item.
    let start = from_head(start).max(0);
    let stop = from_head(stop).min(len - 1);
    let items = if start <= stop {
        items
            .range(start as usize..=stop as usize)
            .cloned()
            .map(|bytes| Reply::Bulk(Some(bytes)))
            .collect()
    } else {
        Vec::new()
    };
    Reply::Array(Some(items))
}

#[cfg(test)]
mod tests;
