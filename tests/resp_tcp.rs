//! Exercise the framing boundary on real loopback TCP streams, without a service.

use std::future::{Future, ready};
use std::time::Duration;

use keyshift::resp::{ReadError, read_request};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn bounded<T>(test: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(5), test)
        .await
        .expect("TCP test timed out")
}

async fn loopback_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (client, server)
}

#[tokio::test]
async fn read_waits_for_fragmented_payload_and_preserves_the_next_frame() {
    bounded(async {
        let (mut client, server) = loopback_pair().await;
        client
            .write_all(b"*3\r\n$3\r\nSET\r\n$0\r\n\r\n$4\r\n\0")
            .await
            .unwrap();
        server.readable().await.unwrap();

        let mut reader = BufReader::with_capacity(2, server);
        let first = {
            let request = read_request(&mut reader);
            tokio::pin!(request);
            // Poll the same decoder we will resume; never restart a partial read.
            tokio::select! {
                biased;
                result = &mut request => panic!("decoded an incomplete request: {result:?}"),
                () = ready(()) => {}
            }
            client
                .write_all(b"\xff\r\n\r\n*2\r\n$3\r\nGET\r\n$0\r\n\r\n")
                .await
                .unwrap();
            client.shutdown().await.unwrap();
            request.await.unwrap()
        };
        assert_eq!(
            first,
            Some(vec![b"SET".to_vec(), vec![], b"\0\xff\r\n".to_vec()])
        );
        assert_eq!(
            read_request(&mut reader).await.unwrap(),
            Some(vec![b"GET".to_vec(), vec![]])
        );
        assert_eq!(read_request(&mut reader).await.unwrap(), None);
    })
    .await;
}

#[tokio::test]
async fn malformed_and_truncated_frames_do_not_produce_requests_over_tcp() {
    bounded(async {
        for (bytes, malformed) in [
            (&b"*1\r\n$3\r\nGETx"[..], true),
            (b"*1\r\n$3\r\nGET\r", false),
        ] {
            let (mut client, server) = loopback_pair().await;
            client.write_all(bytes).await.unwrap();
            if !malformed {
                // A FIN mid-terminator is truncation. Malformed input must
                // be rejected without waiting for a FIN.
                client.shutdown().await.unwrap();
            }
            let error = read_request(&mut BufReader::new(server)).await.unwrap_err();
            assert!(
                match error {
                    ReadError::Protocol(_) => malformed,
                    ReadError::Truncated => !malformed,
                    ReadError::Io(_) => false,
                },
                "unexpected error: {error}"
            );
        }
    })
    .await;
}
