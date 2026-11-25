//! One typed RPC per connection on trusted internal TCP endpoints.

use std::{future::Future, io, net::SocketAddr};

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::resp::{self, Request};

pub(crate) const NODE_READY: &[u8; 4] = b"KS1N";
pub(crate) const COORDINATOR_READY: &[u8; 4] = b"KS1C";
pub(crate) type Connection = BufReader<TcpStream>;

pub(crate) fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(crate) fn text(bytes: &[u8]) -> io::Result<&str> {
    str::from_utf8(bytes).map_err(|_| invalid("invalid UTF-8 in control field"))
}

pub(crate) fn parse_field<T: std::str::FromStr>(bytes: &[u8]) -> io::Result<T> {
    text(bytes)?
        .parse()
        .map_err(|_| invalid("invalid control field value"))
}

pub(crate) async fn connect(addr: SocketAddr, ready: &[u8; 4]) -> io::Result<Connection> {
    let mut conn = BufReader::new(TcpStream::connect(addr).await?);
    conn.get_ref().set_nodelay(true)?;
    let mut got = [0; 4];
    conn.read_exact(&mut got).await?;
    if &got != ready {
        return Err(invalid("unexpected internal role or protocol version"));
    }
    Ok(conn)
}

pub(crate) async fn serve<F, Fut>(
    listener: TcpListener,
    role: &'static str,
    ready: &'static [u8; 4],
    handle: F,
) -> io::Result<()>
where
    F: Fn(Connection) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    loop {
        let (stream, peer) = listener.accept().await?;
        if let Err(error) = stream.set_nodelay(true) {
            eprintln!("{role}: setting TCP_NODELAY for {peer}: {error}");
            continue;
        }
        let handle = handle.clone();
        tokio::spawn(async move {
            let mut conn = BufReader::new(stream);
            // Signal from an accepted handler, not just because connect succeeded.
            let result = match conn.write_all(ready).await {
                Ok(()) => handle(conn).await,
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                eprintln!("{role}: exchange with {peer}: {error}");
            }
        });
    }
}

pub(crate) fn append_frame(encoded: &mut Vec<u8>, fields: &[impl AsRef<[u8]>]) -> io::Result<()> {
    if fields.len() > resp::MAX_ARGUMENTS {
        return Err(invalid("too many fields in internal frame"));
    }
    let start = encoded.len();
    encoded.extend_from_slice(format!("*{}\r\n", fields.len()).as_bytes());
    for field in fields {
        let field = field.as_ref();
        let header = format!("${}\r\n", field.len());
        if field.len() > resp::MAX_BULK_BYTES
            || encoded.len() - start + header.len() + field.len() + 2 > resp::MAX_FRAME_BYTES
        {
            return Err(invalid("internal frame exceeds RESP2 size limit"));
        }
        encoded.extend_from_slice(header.as_bytes());
        encoded.extend_from_slice(field);
        encoded.extend_from_slice(b"\r\n");
    }
    Ok(())
}

pub(crate) async fn write_frame(conn: &mut Connection, fields: Request) -> io::Result<()> {
    write_fields(conn, &fields).await
}

pub(crate) async fn write_fields(
    conn: &mut Connection,
    fields: &[impl AsRef<[u8]>],
) -> io::Result<()> {
    let mut encoded = Vec::new();
    append_frame(&mut encoded, fields)?;
    conn.write_all(&encoded).await
}

pub(crate) async fn read_frame(conn: &mut Connection) -> io::Result<Request> {
    resp::read_request(conn)
        .await
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "missing internal frame"))
}

pub(crate) async fn write_result(
    conn: &mut Connection,
    result: io::Result<Request>,
) -> io::Result<()> {
    let frame = match result {
        Ok(mut fields) => {
            fields.insert(0, b"OK".to_vec());
            fields
        }
        Err(error) => vec![b"ERR".to_vec(), error.to_string().into_bytes()],
    };
    write_frame(conn, frame).await
}

pub(crate) async fn read_result(conn: &mut Connection) -> io::Result<Request> {
    let mut response = read_frame(conn).await?;
    match response.as_slice() {
        [tag, ..] if tag == b"OK" => {
            response.remove(0);
            Ok(response)
        }
        [tag, detail] if tag == b"ERR" => Err(io::Error::other(text(detail)?)),
        _ => Err(invalid("unexpected control reply")),
    }
}
