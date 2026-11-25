use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use keyshift::coordinator::ChangeKind;
use keyshift::ring::hash_key;

use super::*;

#[derive(Default)]
struct Holds {
    copy: Gate,
    copying: AtomicBool,
    refused_push: Notify,
    finalize: Gate,
}

async fn proxy(listener: TcpListener, storage: SocketAddr, holds: Arc<Holds>) {
    loop {
        let (client, _) = listener.accept().await.unwrap();
        let holds = holds.clone();
        tokio::spawn(async move {
            let mut client = AsyncBufReader::new(client);
            let mut storage = AsyncBufReader::new(TcpStream::connect(storage).await.unwrap());
            let mut ready = [0; 4];
            storage.read_exact(&mut ready).await.unwrap();
            client.write_all(&ready).await.unwrap();
            let header = read_request(&mut client).await.unwrap().unwrap();
            match header[0].as_slice() {
                b"COPY" if !holds.copying.swap(true, Ordering::Relaxed) => holds.copy.hold().await,
                b"FINALIZE" if header[2] == b"2" => holds.finalize.hold().await,
                _ => {}
            }
            let fields: Vec<_> = header.iter().map(Vec::as_slice).collect();
            storage.write_all(&request_bytes(&fields)).await.unwrap();
            if header[0] == b"DATA" {
                let command = read_request(&mut client).await.unwrap().unwrap();
                let args: Vec<_> = command.iter().map(Vec::as_slice).collect();
                storage.write_all(&request_bytes(&args)).await.unwrap();
                if matches!(args.as_slice(), [b"RPUSH", _, b"after"]) {
                    let mut reply = [0; 9];
                    storage.read_exact(&mut reply).await.unwrap();
                    assert_eq!(&reply, b"F\0\0\0\0\0\0\0\x02");
                    client.write_all(&reply).await.unwrap();
                    holds.refused_push.notify_one();
                    return;
                }
            }
            tokio::io::copy_bidirectional(&mut client, &mut storage)
                .await
                .unwrap();
        });
    }
}

#[tokio::test]
async fn drain_moves_data_to_multiple_owners_and_stale_router_survives_shutdown() {
    timeout(Duration::from_secs(10), check_drain())
        .await
        .unwrap();
}

async fn check_drain() {
    let (_alpha, a) = start_node("alpha");
    let (_beta, b) = start_node("beta");
    let (leaver, g) = start_node("gamma");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let holds = Arc::new(Holds::default());
    let proxy = tokio::spawn(proxy(listener, g, holds.clone()));
    let (_coordinator, c) = tokio::task::spawn_blocking(move || {
        let mut coord = Process::spawn(
            env!("CARGO_BIN_EXE_coordinator"),
            &[
                "--listen",
                "127.0.0.1:0",
                "--node",
                "alpha",
                &a.to_string(),
                "32",
                "--node",
                "beta",
                &b.to_string(),
                "19",
                "--node",
                "gamma",
                &addr.to_string(),
                "8",
            ],
        );
        let c = coord.ready_addr("coordinator");
        (coord, c)
    })
    .await
    .unwrap();
    let initial = coordinator::fetch_view(c).await.unwrap();
    let base = initial.base();
    let target = View::new(2, base.endpoints()[..2].to_vec()).unwrap();
    let ranges = base.ring().changes_to(target.ring());
    let first = ranges[0];
    assert_eq!(first.before, Some("gamma"));
    let other = ranges
        .iter()
        .find(|range| range.after != first.after)
        .unwrap();
    let [moving_list] = keys(|key| first.range.contains(hash_key(key)));
    let [later_list, later_string] = keys(|key| other.range.contains(hash_key(key)));
    let [fixed_list, fixed_string] = keys(|key| base.ring().owner(key) == first.after);

    let (_active, r) = start_router(c);
    let (_stale, s) = start_router(c);
    let mut client = TcpStream::connect(r).await.unwrap();
    let mut stale = TcpStream::connect(s).await.unwrap();
    // No data requests from this router until the leaver is offline. PING
    // keeps the client connected without refreshing its epoch 1 snapshot.
    exchange(&mut stale, &[b"PING"], b"+PONG\r\n").await;
    for key in [&moving_list, &later_list, &fixed_list] {
        exchange(&mut client, &[b"RPUSH", key, b"seed"], b":1\r\n").await;
    }
    for key in [&later_string, &fixed_string] {
        exchange(&mut client, &[b"SET", key, b"seed"], b"+OK\r\n").await;
    }

    let mut remove = ctl(c, &["remove-node", &addr.to_string()]);
    holds.copy.reached.notified().await;
    let (ok, status) = finish(ctl(c, &["status"])).await;
    assert!(ok);
    assert!(status.starts_with(&format!("epoch 1\nchange remove-node {addr} target-epoch=2 phase=stage ready=0/{n} cleaned=0/{n}\n", n = ranges.len())), "{status}");
    assert!(status.contains(&format!("node gamma {addr} vnodes=8 keys=3\n")));
    let progress = coordinator::status(c).await.unwrap().change.unwrap();
    assert_eq!(progress.kind, ChangeKind::Remove);
    for error in [
        coordinator::remove_node(c, a).await.unwrap_err(),
        coordinator::add_node(c, addr).await.unwrap_err(),
    ] {
        assert!(error.to_string().contains("busy"), "{error}");
    }
    assert_eq!(coordinator::fetch_view(c).await.unwrap().version(), (1, 0));
    let receiver = target.endpoint(first.after.unwrap()).unwrap().addr;
    assert_eq!(
        data(receiver, 2, &[b"LRANGE", &moving_list, b"0", b"-1"]).await,
        DataReply::NotServing { epoch: 1 }
    );
    let mut moving = TcpStream::connect(r).await.unwrap();
    moving
        .write_all(&request_bytes(&[b"RPUSH", &moving_list, b"after"]))
        .await
        .unwrap();
    holds.refused_push.notified().await;
    // Both unaffected keys and keys on the leaver that have not reached
    // their fence can take writes while this range's copy is held.
    for key in [&later_string, &fixed_string] {
        exchange(&mut client, &[b"SET", key, b"\0\xff"], b"+OK\r\n").await;
    }
    for key in [&later_list, &fixed_list] {
        exchange(&mut client, &[b"RPUSH", key, b"during"], b":2\r\n").await;
    }
    holds.copy.release.notify_one();
    let mut reply = [0; 4];
    moving.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b":2\r\n");

    holds.finalize.reached.notified().await;
    assert!(remove.0.try_wait().unwrap().is_none());
    let status = coordinator::status(c).await.unwrap();
    let change = status.change.unwrap();
    assert_eq!(
        (change.phase.as_str(), change.ready, change.cleaned),
        ("finalize", ranges.len(), ranges.len())
    );
    assert_eq!(status.key_counts.last(), Some(&Some(0))); // gamma still in status
    assert_eq!(
        coordinator::fetch_view(c).await.unwrap().version(),
        (1, ranges.len())
    );
    count(g, "gamma", b"1", b"0").await;
    assert_eq!(
        data(g, 1, &[b"GET", &later_string]).await,
        DataReply::Moving { epoch: 2 }
    );
    exchange(&mut client, &[b"GET", &later_string], b"$2\r\n\0\xff\r\n").await;
    holds.finalize.release.notify_one();
    assert_eq!(
        finish(remove).await,
        (true, format!("removed {addr} at epoch 2\n"))
    );

    let mut checks: [(&[&[u8]], &[u8]); 5] = [
        (
            &[b"LRANGE", &moving_list, b"0", b"-1"],
            b"*2\r\n$4\r\nseed\r\n$5\r\nafter\r\n",
        ),
        (
            &[b"LRANGE", &later_list, b"0", b"-1"],
            b"*2\r\n$4\r\nseed\r\n$6\r\nduring\r\n",
        ),
        (
            &[b"LRANGE", &fixed_list, b"0", b"-1"],
            b"*2\r\n$4\r\nseed\r\n$6\r\nduring\r\n",
        ),
        (&[b"GET", &later_string], b"$2\r\n\0\xff\r\n"),
        (&[b"GET", &fixed_string], b"$2\r\n\0\xff\r\n"),
    ];
    check_placement(c, &target, &checks).await;
    count(g, "gamma", b"2", b"0").await;
    for (read, _) in checks {
        assert_eq!(data(g, 1, read).await, DataReply::NotServing { epoch: 2 });
        assert_eq!(
            data(g, 2, &[b"SET", read[1], b"never"]).await,
            DataReply::NotServing { epoch: 2 }
        );
    }
    assert!(
        coordinator::remove_node(c, addr)
            .await
            .unwrap_err()
            .to_string()
            .contains("not a cluster member")
    );
    assert!(
        coordinator::add_node(c, addr)
            .await
            .unwrap_err()
            .to_string()
            .contains("without grants")
    );

    #[cfg(unix)]
    shutdown_with_ready_request(leaver, g, &moving_list).await;
    #[cfg(not(unix))]
    drop(leaver);
    proxy.abort();
    assert!(proxy.await.unwrap_err().is_cancelled());
    let args = vec![b"GET".to_vec(), moving_list.to_vec()];
    assert!(matches!(
        request(addr, 1, &args).await,
        Err(DataError::NotSubmitted(_))
    ));
    exchange(&mut stale, &[b"RPUSH", &moving_list, b"resumed"], b":3\r\n").await;
    checks[0].1 = b"*3\r\n$4\r\nseed\r\n$5\r\nafter\r\n$7\r\nresumed\r\n";
    for (cmd, reply) in checks {
        exchange(&mut client, cmd, reply).await;
        exchange(&mut stale, cmd, reply).await;
    }

    let (_fresh_gamma, next) = start_joiner("gamma", "8");
    assert_eq!(
        finish(ctl(c, &["add-node", &next.to_string()])).await,
        (true, format!("added {next} at epoch 3\n"))
    );
    let mut endpoints = target.endpoints().to_vec();
    endpoints.push(Endpoint {
        addr: next,
        member: base.endpoint("gamma").unwrap().member.clone(),
    });
    check_placement(c, &View::new(3, endpoints).unwrap(), &checks).await;
    assert_eq!(
        finish(ctl(c, &["remove-node", &next.to_string()])).await,
        (true, format!("removed {next} at epoch 4\n"))
    );
    check_placement(
        c,
        &View::new(4, target.endpoints().to_vec()).unwrap(),
        &checks,
    )
    .await;
    count(next, "gamma", b"4", b"0").await;
}

#[cfg(unix)]
async fn shutdown_with_ready_request(mut leaver: Process, addr: SocketAddr, list: &[u8]) {
    // A router could pause immediately after reading readiness. Once the
    // listener has closed, this already-ready handler still owes a refusal.
    let mut pending = TcpStream::connect(addr).await.unwrap();
    let mut ready = [0; 4];
    pending.read_exact(&mut ready).await.unwrap();
    assert_eq!(&ready, b"KS1N");
    assert!(
        Command::new("kill")
            .args(["-TERM", &leaver.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    loop {
        match TcpStream::connect(addr).await {
            Ok(_) => tokio::time::sleep(Duration::from_millis(1)).await,
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => break,
            Err(error) => panic!("checking leaver listener: {error}"),
        }
    }
    assert!(leaver.0.try_wait().unwrap().is_none());
    let mut frame = request_bytes(&[b"DATA", b"1"]);
    frame.extend(request_bytes(&[b"RPUSH", list, b"never"]));
    pending.write_all(&frame).await.unwrap();
    let mut reply = Vec::new();
    pending.read_to_end(&mut reply).await.unwrap();
    assert_eq!(reply, b"N\0\0\0\0\0\0\0\x02");
    loop {
        if let Some(status) = leaver.0.try_wait().unwrap() {
            assert!(status.success(), "{status}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test]
async fn delayed_refresh_retries_when_a_key_returns_to_the_same_owner() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha");
        let (_beta, b) = start_node("beta");
        let (_gamma, g) = start_joiner("gamma", "8");
        let (_coord, c) = start_coordinator(a, b);
        let initial = coordinator::fetch_view(c).await.unwrap();
        let mut endpoints = initial.base().endpoints().to_vec();
        endpoints.push(Endpoint {
            member: Member {
                id: "gamma".into(),
                vnodes: 8.try_into().unwrap(),
            },
            addr: g,
        });
        let joined = View::new(2, endpoints).unwrap();
        let [list] = keys(|key| {
            initial.base().ring().owner(key) == Some("alpha")
                && joined.ring().owner(key) == Some("gamma")
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        let refresh = Arc::new(Gate::default());
        let hold = refresh.clone();
        let proxy = tokio::spawn(async move {
            // Forward startup normally; delay the next VIEW until after the drain.
            for should_hold in [false, true] {
                let (mut router, _) = listener.accept().await.unwrap();
                if should_hold {
                    hold.hold().await;
                }
                let mut coordinator = TcpStream::connect(c).await.unwrap();
                tokio::io::copy_bidirectional(&mut router, &mut coordinator)
                    .await
                    .unwrap();
            }
        });
        let (_stale, addr) = tokio::task::spawn_blocking(move || start_router(proxy_addr))
            .await
            .unwrap();
        let mut stale = TcpStream::connect(addr).await.unwrap();
        exchange(&mut stale, &[b"RPUSH", &list, b"seed"], b":1\r\n").await;
        assert_eq!(coordinator::add_node(c, g).await.unwrap(), 2);
        assert_eq!(
            data(g, 2, &[b"RPUSH", &list, b"joined"]).await,
            redis(b":2\r\n")
        );

        let push = tokio::spawn(async move {
            // Alpha refuses under epoch 2; the router won't see the VIEW until epoch 3.
            exchange(&mut stale, &[b"RPUSH", &list, b"once"], b":3\r\n").await;
            stale
        });
        refresh.reached.notified().await;
        assert_eq!(coordinator::remove_node(c, g).await.unwrap(), 3);
        refresh.release.notify_one();
        let mut stale = push.await.unwrap();
        proxy.await.unwrap();

        let (_fresh, addr) = start_router(c);
        let mut fresh = TcpStream::connect(addr).await.unwrap();
        for client in [&mut stale, &mut fresh] {
            exchange(
                client,
                &[b"LRANGE", &list, b"0", b"-1"],
                b"*3\r\n$4\r\nseed\r\n$6\r\njoined\r\n$4\r\nonce\r\n",
            )
            .await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_removals_leave_the_last_owner_serving() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha");
        let mut coord = Process::spawn(
            env!("CARGO_BIN_EXE_coordinator"),
            &[
                "--listen",
                "127.0.0.1:0",
                "--node",
                "alpha",
                &a.to_string(),
                "1",
            ],
        );
        let c = coord.ready_addr("coordinator");
        assert_eq!(
            data(a, 1, &[b"SET", b"k", b"kept"]).await,
            redis(b"+OK\r\n")
        );
        for (addr, message) in [(c, "not a cluster member"), (a, "last storage node")] {
            let error = coordinator::remove_node(c, addr).await.unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        for addr in [a.to_string().as_str(), "localhost:8000"] {
            assert_eq!(
                finish(ctl(c, &["remove-node", addr])).await,
                (false, String::new())
            );
        }
        let base = coordinator::fetch_view(c).await.unwrap();
        assert_eq!(base.version(), (1, 0));
        check_placement(c, base.base(), &[(&[b"GET", b"k"], b"$4\r\nkept\r\n")]).await;
    })
    .await
    .unwrap();
}
