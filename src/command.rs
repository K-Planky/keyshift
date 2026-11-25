//! Validate client data commands without inspecting local storage.

use std::mem::take;

use crate::resp::{Reply, Request};

#[derive(Debug)]
pub enum Command {
    Key(KeyCommand),
    /// Keep every occurrence so a router can count repeated keys correctly.
    Exists(Vec<Vec<u8>>),
}

/// A validated single-key request. Check ownership of `key()` before executing.
#[derive(Debug)]
pub struct KeyCommand {
    pub(crate) key: Vec<u8>,
    pub(crate) operation: Operation,
}

impl KeyCommand {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Build the single-key wire request, moving rather than copying payloads.
    pub(crate) fn into_request(self) -> Request {
        use Operation::*;

        let Self { key, operation } = self;
        match operation {
            Get => vec![b"GET".to_vec(), key],
            Set(value) => vec![b"SET".to_vec(), key, value],
            Push { end, values } => {
                let name = match end {
                    End::Left => b"LPUSH",
                    End::Right => b"RPUSH",
                };
                let mut request = vec![name.to_vec(), key];
                request.extend(values);
                request
            }
            ListLength => vec![b"LLEN".to_vec(), key],
            ListRange { start, stop } => vec![
                b"LRANGE".to_vec(),
                key,
                start.to_string().into_bytes(),
                stop.to_string().into_bytes(),
            ],
        }
    }
}

#[derive(Debug)]
pub(crate) enum Operation {
    Get,
    Set(Vec<u8>),
    Push { end: End, values: Vec<Vec<u8>> },
    ListLength,
    ListRange { start: i64, stop: i64 },
}

#[derive(Debug)]
pub(crate) enum End {
    Left,
    Right,
}

#[derive(Debug, Eq, PartialEq)]
pub enum CommandError {
    Empty,
    Unknown,
    Arity(&'static str),
    InvalidInteger,
}

impl CommandError {
    pub fn into_reply(self) -> Reply {
        let text = match self {
            Self::Empty => "ERR empty command".to_owned(),
            Self::Unknown => "ERR unknown command".to_owned(),
            Self::Arity(name) => format!("ERR wrong number of arguments for '{name}' command"),
            Self::InvalidInteger => "ERR value is not an integer or out of range".to_owned(),
        };
        Reply::Error(text.into_bytes())
    }
}

/// Parse the data commands only. PING and SELECT are handled by the router.
pub fn parse(mut request: Request) -> Result<Command, CommandError> {
    use Operation::*;

    let [name, args @ ..] = request.as_mut_slice() else {
        return Err(CommandError::Empty);
    };
    // Only the command name is case-insensitive; keys and values are raw bytes.
    name.make_ascii_uppercase();
    let (key, operation) = match (name.as_slice(), args) {
        (b"GET", [key]) => (key, Get),
        (b"SET", [key, value]) => (key, Set(take(value))),
        (b"LPUSH" | b"RPUSH", [key, values @ ..]) if !values.is_empty() => {
            let end = if name == b"LPUSH" {
                End::Left
            } else {
                End::Right
            };
            (
                key,
                Push {
                    end,
                    values: values.iter_mut().map(take).collect(),
                },
            )
        }
        (b"LLEN", [key]) => (key, ListLength),
        (b"LRANGE", [key, start, stop]) => (
            key,
            ListRange {
                start: parse_integer(start)?,
                stop: parse_integer(stop)?,
            },
        ),
        (b"EXISTS", keys) if !keys.is_empty() => {
            return Ok(Command::Exists(keys.iter_mut().map(take).collect()));
        }
        (name, _) => {
            let name = match name {
                b"GET" => "get",
                b"SET" => "set",
                b"LPUSH" => "lpush",
                b"RPUSH" => "rpush",
                b"LLEN" => "llen",
                b"LRANGE" => "lrange",
                b"EXISTS" => "exists",
                _ => return Err(CommandError::Unknown),
            };
            return Err(CommandError::Arity(name));
        }
    };
    Ok(Command::Key(KeyCommand {
        key: take(key),
        operation,
    }))
}

pub(crate) fn parse_integer(bytes: &[u8]) -> Result<i64, CommandError> {
    if bytes == b"0" {
        return Ok(0);
    }
    // Redis accepts canonical decimal integers, not +1, -0, or leading zeroes.
    let digits = bytes.strip_prefix(b"-").unwrap_or(bytes);
    if bytes.len() > 20
        || !matches!(digits, [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit))
    {
        return Err(CommandError::InvalidInteger);
    }
    str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(CommandError::InvalidInteger)
}
