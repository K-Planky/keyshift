//! RESP2 request framing and reply encoding, independent of command semantics.

use std::io;

use tokio::io::{AsyncBufRead, AsyncReadExt};

pub const MAX_ARGUMENTS: usize = 1024;
pub const MAX_BULK_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_LENGTH_DIGITS: usize = 20;

pub type Request = Vec<Vec<u8>>;

#[derive(Debug)]
pub enum ReadError {
    Protocol(&'static str),
    Truncated,
    Io(io::Error),
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(reason) => write!(f, "RESP2 protocol error: {reason}"),
            Self::Truncated => f.write_str("truncated RESP2 request"),
            Self::Io(error) => write!(f, "reading RESP2 request: {error}"),
        }
    }
}

impl std::error::Error for ReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for ReadError {
    fn from(error: io::Error) -> Self {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            Self::Truncated
        } else {
            Self::Io(error)
        }
    }
}

struct Budget(usize);

impl Budget {
    fn take(&mut self, bytes: usize) -> Result<(), ReadError> {
        self.0 = self
            .0
            .checked_sub(bytes)
            .ok_or(ReadError::Protocol("request exceeds byte limit"))?;
        Ok(())
    }
}

// Length headers are consumed once, even when the peer sends one byte at a time.
// Reject untrusted sizes before allocation and never scan/copy a growing frame.
async fn read_length<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    budget: &mut Budget,
) -> Result<usize, ReadError> {
    let mut value = 0usize;
    let mut digits = 0;
    loop {
        budget.take(1)?;
        let byte = reader.read_u8().await?;
        if byte == b'\r' && digits > 0 {
            budget.take(1)?;
            if reader.read_u8().await? == b'\n' {
                return Ok(value);
            }
            return Err(ReadError::Protocol("expected LF after CR"));
        }
        if !byte.is_ascii_digit() || digits == MAX_LENGTH_DIGITS {
            return Err(ReadError::Protocol("invalid length"));
        }
        value = value
            .checked_mul(10)
            .and_then(|n| n.checked_add(usize::from(byte - b'0')))
            .ok_or(ReadError::Protocol("length out of range"))?;
        digits += 1;
    }
}

/// Read one array of non-null bulk strings. EOF before a frame is normal;
/// EOF within it is truncation. Inline commands, nested requests, and RESP3
/// are not accepted. Drop the reader/connection after an error or cancellation:
/// the decoder may have consumed part of a frame and cannot resynchronize.
pub async fn read_request<R: AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Request>, ReadError> {
    let mut first = [0];
    if reader.read(&mut first).await? == 0 {
        return Ok(None);
    }
    if first[0] != b'*' {
        return Err(ReadError::Protocol("expected array of bulk strings"));
    }
    let mut budget = Budget(MAX_FRAME_BYTES - 1);
    let count = read_length(reader, &mut budget).await?;
    if count > MAX_ARGUMENTS {
        return Err(ReadError::Protocol("too many arguments"));
    }
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        budget.take(1)?;
        if reader.read_u8().await? != b'$' {
            return Err(ReadError::Protocol("expected non-null bulk string"));
        }
        let length = read_length(reader, &mut budget).await?;
        if length > MAX_BULK_BYTES {
            return Err(ReadError::Protocol("bulk string exceeds byte limit"));
        }
        // The bulk bound makes this addition safe on supported platforms.
        budget.take(length + 2)?;
        let mut data = vec![0; length];
        reader.read_exact(&mut data).await?;
        // A bad CR is already a protocol error, even if the peer sends no LF.
        if reader.read_u8().await? != b'\r' || reader.read_u8().await? != b'\n' {
            return Err(ReadError::Protocol("expected CRLF after bulk string"));
        }
        args.push(data);
    }
    Ok(Some(args))
}

/// RESP2 replies. Binary payloads belong in bulk strings.
/// Null and empty bulk strings/arrays remain distinct.
#[derive(Debug, Eq, PartialEq)]
pub enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
}

impl Reply {
    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.encode_into(&mut output);
        output
    }

    fn encode_into(&self, output: &mut Vec<u8>) {
        match self {
            Self::Simple(text) | Self::Error(text) => {
                output.push(if matches!(self, Self::Simple(_)) {
                    b'+'
                } else {
                    b'-'
                });
                // Status/error text must not introduce extra frames.
                output.extend(
                    text.iter()
                        .map(|&b| if b == b'\r' || b == b'\n' { b' ' } else { b }),
                );
                output.extend_from_slice(b"\r\n");
            }
            Self::Integer(value) => {
                output.push(b':');
                output.extend_from_slice(value.to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
            }
            Self::Bulk(None) => output.extend_from_slice(b"$-1\r\n"),
            Self::Bulk(Some(bytes)) => {
                output.push(b'$');
                output.extend_from_slice(bytes.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                output.extend_from_slice(bytes);
                output.extend_from_slice(b"\r\n");
            }
            Self::Array(None) => output.extend_from_slice(b"*-1\r\n"),
            Self::Array(Some(items)) => {
                output.push(b'*');
                output.extend_from_slice(items.len().to_string().as_bytes());
                output.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode_into(output);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
