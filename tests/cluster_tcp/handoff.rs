use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use keyshift::node::handoff;
use tokio::sync::Notify;

use super::*;

#[derive(Default)]
struct Holds {
    push_reply: Notify,
    release_push: Notify,
    copy_end: Notify,
    release_copy: Notify,
    refused_push: Notify,
    refused_creation: Notify,
}

async fn read_frame(conn: &mut AsyncBufReader<TcpStream>) -> Vec<Vec<u8>> {
    read_request(conn).await.unwrap().unwrap()
}

async fn send_frame(conn: &mut AsyncBufReader<TcpStream>, frame: &[Vec<u8>]) {
    let fields: Vec<_> = frame.iter().map(Vec::as_slice).collect();
    conn.write_all(&request_bytes(&fields)).await.unwrap();
}

async fn proxy(listener: TcpListener, addr: SocketAddr, holds: Arc<Holds>) {
    loop {
        let (client, _) = listener.accept().await.unwrap();
        let holds = holds.clone();
        tokio::spawn(async move {
            let mut donor = AsyncBufReader::new(TcpStream::connect(addr).await.unwrap());
            let mut client = AsyncBufReader::new(client);
            let mut ready = [0; 4];
            donor.read_exact(&mut ready).await.unwrap();
            client.write_all(&ready).await.unwrap();
            let header = read_frame(&mut client).await;
            send_frame(&mut donor, &header).await;
            match header[0].as_slice() {
                b"DATA" => {
                    let command = read_frame(&mut client).await;
                    send_frame(&mut donor, &command).await;
                    let payload = command.last().map(Vec::as_slice);
                    if payload == Some(b"late") {
                        assert_eq!(donor.read_u8().await.unwrap(), b'R');
                        assert_eq!(donor.read_u64().await.unwrap(), 4);
                        let mut reply = [0; 4];
                        donor.read_exact(&mut reply).await.unwrap();
                        assert_eq!(&reply, b":3\r\n");
                        holds.push_reply.notify_one();
                        holds.release_push.notified().await;
                        client.write_u8(b'R').await.unwrap();
                        client.write_u64(4).await.unwrap();
                        client.write_all(&reply).await.unwrap();
                    } else if let Some(refused) = match payload {
                        Some(b"after") => Some(&holds.refused_push),
                        Some(b"new\0\xff") => Some(&holds.refused_creation),
                        _ => None,
                    } {
                        let mut reply = [0; 9];
                        donor.read_exact(&mut reply).await.unwrap();
                        assert_eq!(&reply, b"F\0\0\0\0\0\0\0\x02");
                        client.write_all(&reply).await.unwrap();
                        refused.notify_one();
                    } else {
                        tokio::io::copy(&mut donor, &mut client).await.unwrap();
                    }
                }
                b"COPY" => {
                    let reply = read_frame(&mut donor).await;
                    send_frame(&mut client, &reply).await;
                    if reply != [b"OK".to_vec()] {
                        return;
                    }
                    loop {
                        let record = read_frame(&mut donor).await;
                        let end = matches!(record.as_slice(), [tag] if tag == b"END");
                        if end {
                            holds.copy_end.notify_one();
                            holds.release_copy.notified().await;
                        }
                        send_frame(&mut client, &record).await;
                        if end {
                            break;
                        }
                    }
                }
                _ => {
                    tokio::io::copy_bidirectional(&mut client, &mut donor)
                        .await
                        .unwrap();
                }
            }
        });
    }
}

fn endpoint(id: &str, addr: SocketAddr) -> Endpoint {
    Endpoint {
        member: Member {
            id: id.into(),
            vnodes: "1".parse().unwrap(),
        },
        addr,
    }
}

async fn count(addr: SocketAddr, id: &str, epoch: &[u8], expected: &[u8]) {
    let mut conn = AsyncBufReader::new(TcpStream::connect(addr).await.unwrap());
    let mut ready = [0; 4];
    conn.read_exact(&mut ready).await.unwrap();
    assert_eq!(&ready, b"KS1N");
    conn.write_all(&request_bytes(&[b"COUNT", id.as_bytes()]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut conn).await,
        [b"OK".to_vec(), epoch.to_vec(), expected.to_vec()]
    );
}

#[tokio::test]
async fn range_handoff_preserves_bytes_and_order_through_held_tcp_phases() {
    timeout(WAIT, check_handoff()).await.unwrap();
}

async fn check_handoff() {
    let (_donor, a) = start_node("alpha");
    let (_receiver, b) = start_node("beta");
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxied = proxy_listener.local_addr().unwrap();
    let holds = Arc::new(Holds::default());
    let proxy_task = tokio::spawn(proxy(proxy_listener, a, holds.clone()));
    // Coordinator bootstrap needs the in-test proxy to be polled concurrently.
    let (_coordinator, c) = tokio::task::spawn_blocking(move || {
        let mut coordinator = Process::spawn(
            env!("CARGO_BIN_EXE_coordinator"),
            &[
                "--listen",
                "127.0.0.1:0",
                "--node",
                "alpha",
                &proxied.to_string(),
                "1",
            ],
        );
        let addr = coordinator.ready_addr("coordinator");
        (coordinator, addr)
    })
    .await
    .unwrap();
    let routing = coordinator::fetch_view(c).await.unwrap();
    let before = routing.base();
    let after = View::new(2, vec![endpoint("alpha", proxied), endpoint("beta", b)]).unwrap();
    let [handoff] = <[_; 1]>::try_from(handoff::plan(before, &after).unwrap())
        .expect("the test publisher switches the entire view");
    let moving: Vec<_> = (0..1000u32)
        .map(u32::to_be_bytes)
        .filter(|key| after.ring().owner(key) == Some("beta"))
        .take(3)
        .collect();
    let [list, string, absent] = moving.as_slice() else {
        panic!("need three moving keys")
    };
    let fixed = &owned_key(&after, "alpha");

    let fake = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_addr = fake.local_addr().unwrap();
    let published = Arc::new(AtomicBool::new(false));
    let refreshed_old_view = Arc::new(Notify::new());
    let publisher = tokio::spawn({
        let endpoints = after.endpoints().to_vec();
        let initial = before.endpoints().to_vec();
        let published = published.clone();
        let refreshed_old_view = refreshed_old_view.clone();
        async move {
            respond_view(&fake, 1, &initial).await;
            loop {
                if published.load(Ordering::SeqCst) {
                    respond_view(&fake, 2, &endpoints).await;
                } else {
                    respond_view(&fake, 1, &initial).await;
                    refreshed_old_view.notify_one();
                }
            }
        }
    });
    let (_router, r) = tokio::task::spawn_blocking(move || start_router(fake_addr))
        .await
        .unwrap();
    let mut other = TcpStream::connect(r).await.unwrap();
    exchange(&mut other, &[b"SET", fixed, b"stays"], b"+OK\r\n").await;
    exchange(&mut other, &[b"SET", string, b"\0\xff\r\n"], b"+OK\r\n").await;
    exchange(&mut other, &[b"RPUSH", list, b"seed", b""], b":2\r\n").await;
    assert!(handoff.fence().await.is_err());
    for endpoint in after.endpoints() {
        handoff::begin(endpoint, before, &after).await.unwrap();
    }
    assert!(
        handoff
            .stage()
            .await
            .unwrap_err()
            .to_string()
            .contains("expected Drained")
    );
    assert!(handoff.activate().await.is_err());
    let not_serving = DataReply::NotServing { epoch: 0 };
    let fenced = DataReply::Moving { epoch: 2 };
    assert_eq!(
        data(b, 2, &[b"SET", absent, b"too soon"]).await,
        not_serving
    );
    assert_eq!(
        data(a, 1, &[b"GET", string]).await,
        redis(b"$4\r\n\0\xff\r\n\r\n")
    );

    let late = tokio::spawn({
        let list = *list;
        async move {
            let mut client = TcpStream::connect(r).await.unwrap();
            exchange(&mut client, &[b"RPUSH", &list, b"late"], b":3\r\n").await;
        }
    });
    holds.push_reply.notified().await;
    handoff.fence().await.unwrap();
    assert_eq!(data(a, 1, &[b"SET", absent, b"fenced"]).await, fenced);
    assert_eq!(
        data(b, 2, &[b"LRANGE", list, b"0", b"-1"]).await,
        not_serving
    );
    exchange(&mut other, &[b"GET", fixed], b"$5\r\nstays\r\n").await;

    let copy = tokio::spawn({
        let handoff = handoff.clone();
        async move { handoff.stage().await.unwrap() }
    });
    holds.copy_end.notified().await;
    assert!(handoff.activate().await.is_err());
    assert!(
        handoff
            .cleanup()
            .await
            .unwrap_err()
            .to_string()
            .contains("expected Active")
    );
    assert_eq!(data(a, 1, &[b"GET", string]).await, fenced);
    assert_eq!(data(b, 2, &[b"GET", string]).await, not_serving);
    let mut moving_push = TcpStream::connect(r).await.unwrap();
    let mut creation = TcpStream::connect(r).await.unwrap();
    moving_push
        .write_all(&request_bytes(&[b"RPUSH", list, b"after"]))
        .await
        .unwrap();
    creation
        .write_all(&request_bytes(&[b"SET", absent, b"new\0\xff"]))
        .await
        .unwrap();
    holds.refused_push.notified().await;
    holds.refused_creation.notified().await;
    refreshed_old_view.notified().await;
    exchange(&mut other, &[b"SET", fixed, b"still here"], b"+OK\r\n").await;

    holds.release_copy.notify_one();
    copy.await.unwrap();
    count(b, "beta", b"0", b"2").await;
    assert_eq!(data(a, 1, &[b"GET", string]).await, fenced);
    assert_eq!(data(b, 2, &[b"GET", string]).await, not_serving);
    assert!(handoff.cleanup().await.is_err());
    exchange(&mut other, &[b"GET", fixed], b"$10\r\nstill here\r\n").await;
    handoff.activate().await.unwrap();
    assert!(handoff.stage().await.is_err());
    assert!(
        handoff::begin(after.endpoint("beta").unwrap(), before, &after)
            .await
            .is_err()
    );
    assert_eq!(data(a, 1, &[b"RPUSH", list, b"wrong owner"]).await, fenced);
    assert_eq!(
        data(b, 2, &[b"GET", string]).await,
        redis(b"$4\r\n\0\xff\r\n\r\n")
    );
    assert_eq!(data(b, 2, &[b"EXISTS", absent]).await, redis(b":0\r\n"));
    count(a, "alpha", b"1", b"3").await; // Activation did not delete donor bytes.
    exchange(&mut other, &[b"GET", fixed], b"$10\r\nstill here\r\n").await;

    published.store(true, Ordering::SeqCst);
    let mut push_reply = [0; 4];
    moving_push.read_exact(&mut push_reply).await.unwrap();
    assert_eq!(&push_reply, b":4\r\n");
    let mut set_reply = [0; 5];
    creation.read_exact(&mut set_reply).await.unwrap();
    assert_eq!(&set_reply, b"+OK\r\n");
    handoff.cleanup().await.unwrap();
    assert!(handoff.fence().await.is_err());
    count(a, "alpha", b"1", b"1").await;
    count(b, "beta", b"0", b"3").await;
    assert_eq!(data(a, 1, &[b"GET", absent]).await, fenced);
    assert_eq!(data(b, 2, &[b"GET", fixed]).await, not_serving);
    holds.release_push.notify_one();
    late.await.unwrap();
    exchange(
        &mut other,
        &[b"LRANGE", list, b"0", b"-1"],
        b"*4\r\n$4\r\nseed\r\n$0\r\n\r\n$4\r\nlate\r\n$5\r\nafter\r\n",
    )
    .await;
    exchange(&mut other, &[b"GET", absent], b"$5\r\nnew\0\xff\r\n").await;
    exchange(&mut other, &[b"GET", string], b"$4\r\n\0\xff\r\n\r\n").await;
    exchange(&mut other, &[b"GET", fixed], b"$10\r\nstill here\r\n").await;
    publisher.abort();
    proxy_task.abort();
}
