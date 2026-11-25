//! In-memory values only. Callers must enforce ownership before accessing a key.

use std::collections::{HashMap, VecDeque};

use crate::command::{End, KeyCommand, Operation};
use crate::resp::Reply;

enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

#[derive(Default)]
pub struct Store {
    values: HashMap<Vec<u8>, Value>,
}

impl Store {
    pub fn key_count(&self) -> usize {
        self.values.len()
    }

    /// Execute one validated command on the local data. This does not check ownership.
    pub fn execute_key(&mut self, command: KeyCommand) -> Reply {
        let KeyCommand { key, operation } = command;
        match operation {
            Operation::Get => match self.values.get(&key) {
                None => Reply::Bulk(None),
                Some(Value::String(value)) => Reply::Bulk(Some(value.clone())),
                Some(_) => wrong_type(),
            },
            Operation::Set(value) => {
                self.values.insert(key, Value::String(value));
                Reply::Simple(b"OK".to_vec())
            }
            Operation::Push { end, values } => {
                let value = self
                    .values
                    .entry(key)
                    .or_insert_with(|| Value::List(VecDeque::new()));
                let Value::List(items) = value else {
                    return wrong_type();
                };
                for bytes in values {
                    match end {
                        End::Left => items.push_front(bytes),
                        End::Right => items.push_back(bytes),
                    }
                }
                Reply::Integer(items.len() as i64)
            }
            Operation::ListLength => match self.values.get(&key) {
                None => Reply::Integer(0),
                Some(Value::List(items)) => Reply::Integer(items.len() as i64),
                Some(_) => wrong_type(),
            },
            Operation::ListRange { start, stop } => match self.values.get(&key) {
                None => Reply::Array(Some(Vec::new())),
                Some(Value::List(items)) => list_range(items, start, stop),
                Some(_) => wrong_type(),
            },
        }
    }

    /// Count occurrences of keys present in this store. Only pass keys the
    /// caller has checked; a router can split a multi-key EXISTS across owners.
    pub fn exists(&self, keys: &[Vec<u8>]) -> Reply {
        let count = keys
            .iter()
            .filter(|key| self.values.contains_key(*key))
            .count();
        Reply::Integer(count as i64)
    }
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
