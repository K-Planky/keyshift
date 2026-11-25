use tokio::io::BufReader;

use super::*;

#[test]
fn every_reply_type_and_nested_binary_arrays() {
    let reply = Reply::Array(Some(vec![
        Reply::Simple(b"OK".to_vec()),
        Reply::Error(b"ERR bad\r\nreply".to_vec()),
        Reply::Integer(i64::MIN),
        Reply::Integer(i64::MAX),
        Reply::Bulk(None),
        Reply::Bulk(Some(vec![])),
        Reply::Bulk(Some(b"\0\xff\r\n".to_vec())),
        Reply::Array(None),
        Reply::Array(Some(vec![])),
        Reply::Array(Some(vec![Reply::Integer(0)])),
    ]));
    assert_eq!(reply.encode(), b"*10\r\n+OK\r\n-ERR bad  reply\r\n:-9223372036854775808\r\n:9223372036854775807\r\n$-1\r\n$0\r\n\r\n$4\r\n\0\xff\r\n\r\n*-1\r\n*0\r\n*1\r\n:0\r\n");
    assert_eq!(Reply::Simple(b"x\ny".to_vec()).encode(), b"+x y\r\n");
}

#[tokio::test]
async fn binary_empty_and_coalesced_requests() {
    // Force header/payload reads through one-byte buffer boundaries.
    let mut reader = BufReader::with_capacity(
        1,
        &b"*3\r\n$4\r\nPING\r\n$0\r\n\r\n$4\r\n\0\xff\r\n\r\n*0\r\n"[..],
    );
    assert_eq!(
        read_request(&mut reader).await.unwrap(),
        Some(vec![b"PING".to_vec(), vec![], b"\0\xff\r\n".to_vec()])
    );
    assert_eq!(read_request(&mut reader).await.unwrap(), Some(vec![]));
    assert_eq!(read_request(&mut reader).await.unwrap(), None);
}

#[tokio::test]
async fn every_incomplete_prefix_is_truncated_not_a_command() {
    let wire = b"*2\r\n$4\r\nPING\r\n$3\r\nabc\r\n";
    for end in 1..wire.len() {
        let mut reader = BufReader::new(&wire[..end]);
        assert!(
            matches!(read_request(&mut reader).await, Err(ReadError::Truncated)),
            "prefix {end}"
        );
    }
}

#[tokio::test]
async fn malformed_types_lengths_and_terminators_are_rejected() {
    for wire in [
        &b"PING\r\n"[..],
        b"+PING\r\n",
        b"_\r\n",
        b"*-1\r\n",
        b"*\r\n",
        b"*+1\r\n",
        b"*1\n",
        b"*1\rx",
        b"*1\r\n:1\r\n",
        b"*1\r\n*0\r\n",
        b"*1\r\n$-1\r\n",
        b"*1\r\n$x\r\n",
        b"*1\r\n$1\r\naX",
        b"*1\r\n$1\r\na\rX",
        b"*999999999999999999999999\r\n",
        b"*1\r\n$18446744073709551616\r\n",
    ] {
        assert!(
            matches!(
                read_request(&mut BufReader::new(wire)).await,
                Err(ReadError::Protocol(_))
            ),
            "{wire:?}"
        );
    }
}

#[tokio::test]
async fn declared_limits_are_checked_without_reading_payloads() {
    for header in [
        format!("*{}\r\n", MAX_ARGUMENTS + 1),
        format!("*1\r\n${}\r\n", MAX_BULK_BYTES + 1),
    ] {
        assert!(matches!(
            read_request(&mut BufReader::new(header.as_bytes())).await,
            Err(ReadError::Protocol(_))
        ));
    }
    // The exact argument limit is allowed, not an off-by-one rejection.
    let mut wire = format!("*{MAX_ARGUMENTS}\r\n").into_bytes();
    for _ in 0..MAX_ARGUMENTS {
        wire.extend_from_slice(b"$0\r\n\r\n");
    }
    assert_eq!(
        read_request(&mut BufReader::new(wire.as_slice()))
            .await
            .unwrap()
            .unwrap()
            .len(),
        MAX_ARGUMENTS
    );
}

#[tokio::test]
async fn bulk_and_total_frame_bounds_apply_before_payload_allocation() {
    let mut wire = format!("*1\r\n${MAX_BULK_BYTES}\r\n").into_bytes();
    wire.resize(wire.len() + MAX_BULK_BYTES, b'x');
    wire.extend_from_slice(b"\r\n");
    assert_eq!(
        read_request(&mut BufReader::new(wire.as_slice()))
            .await
            .unwrap()
            .unwrap()[0]
            .len(),
        MAX_BULK_BYTES
    );
    // Each bulk is allowed separately, but their headers plus contents
    // exceed the aggregate bound. No second payload need be transmitted.
    wire[1] = b'2';
    wire.extend_from_slice(format!("${MAX_BULK_BYTES}\r\n").as_bytes());
    assert!(matches!(
        read_request(&mut BufReader::new(wire.as_slice())).await,
        Err(ReadError::Protocol("request exceeds byte limit"))
    ));

    // At the exact aggregate boundary, headers count but bytes are allowed.
    let header = format!("*2\r\n${MAX_BULK_BYTES}\r\n");
    let remaining = MAX_FRAME_BYTES - header.len() - MAX_BULK_BYTES - 2;
    let second_length = remaining - format!("${MAX_BULK_BYTES}\r\n").len() - 2;
    let mut exact = header.into_bytes();
    exact.resize(exact.len() + MAX_BULK_BYTES, b'x');
    exact.extend_from_slice(format!("\r\n${second_length}\r\n").as_bytes());
    exact.resize(exact.len() + second_length, b'y');
    exact.extend_from_slice(b"\r\n");
    assert_eq!(exact.len(), MAX_FRAME_BYTES);
    let request = read_request(&mut BufReader::new(exact.as_slice()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request[1].len(), second_length);
}
