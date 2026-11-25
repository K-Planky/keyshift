use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use keyshift::ring::hash_key;
use tokio::sync::Notify;

use super::*;

#[derive(Default)]
struct Gate {
    reached: Notify,
    release: Notify,
}

impl Gate {
    async fn hold(&self) {
        self.reached.notify_one();
        self.release.notified().await;
    }
}

#[derive(Default)]
struct Steps {
    checks: AtomicUsize,
    stages: AtomicUsize,
    first_cleanup: Gate,
    second_staged: Gate,
    finalize: Gate,
}

// Only the joiner's control RPCs are held. Other connections still reach the
// real storage process, including COUNT and guarded data probes.
async fn proxy(listener: TcpListener, store: SocketAddr, steps: Option<Arc<Steps>>) {
    loop {
        let (client, _) = listener.accept().await.unwrap();
        let steps = steps.clone();
        tokio::spawn(async move {
            let mut client = AsyncBufReader::new(client);
            let mut node = AsyncBufReader::new(TcpStream::connect(store).await.unwrap());
            let mut ready = [0; 4];
            node.read_exact(&mut ready).await.unwrap();
            client.write_all(&ready).await.unwrap();
            let header = read_request(&mut client).await.unwrap().unwrap();
            if let Some(steps) = &steps {
                match header[0].as_slice() {
                    b"CHECKACTIVE" if steps.checks.fetch_add(1, Ordering::Relaxed) == 0 => {
                        steps.first_cleanup.hold().await
                    }
                    b"FINALIZE" if header[2] == b"2" => steps.finalize.hold().await,
                    _ => {}
                }
            }
            let fields: Vec<_> = header.iter().map(Vec::as_slice).collect();
            node.write_all(&request_bytes(&fields)).await.unwrap();
            if header[0] == b"STAGE" {
                let reply = read_request(&mut node).await.unwrap().unwrap();
                assert_eq!(reply, [b"OK".to_vec()]);
                let Some(steps) = &steps else { return }; // Lose the STAGE acknowledgement.
                if steps.stages.fetch_add(1, Ordering::Relaxed) == 1 {
                    steps.second_staged.hold().await;
                }
                client.write_all(&request_bytes(&[b"OK"])).await.unwrap();
            } else {
                tokio::io::copy_bidirectional(&mut client, &mut node)
                    .await
                    .unwrap();
            }
        });
    }
}

fn start_joiner(id: &str, vnodes: &str) -> (Process, SocketAddr) {
    let mut node = Process::spawn(
        env!("CARGO_BIN_EXE_storage-node"),
        &["--listen", "127.0.0.1:0", "--id", id, "--vnodes", vnodes],
    );
    let addr = node.ready_addr("storage-node");
    (node, addr)
}

fn ctl(coordinator: SocketAddr, args: &[&str]) -> Process {
    let address = coordinator.to_string();
    let mut prefix = vec!["--coordinator", &address];
    prefix.extend_from_slice(args);
    Process::spawn(env!("CARGO_BIN_EXE_cluster-ctl"), &prefix)
}

async fn finish(mut process: Process) -> (bool, String) {
    tokio::task::spawn_blocking(move || process.finish())
        .await
        .unwrap()
}

fn keys<const N: usize>(matches: impl Fn(&[u8]) -> bool) -> [[u8; 4]; N] {
    (0..100_000u32)
        .map(u32::to_be_bytes)
        .filter(|key| matches(key))
        .take(N)
        .collect::<Vec<_>>()
        .try_into()
        .expect("enough matching keys")
}

#[tokio::test]
async fn live_join_publishes_only_ready_ranges_and_finalizes_before_cli_success() {
    timeout(Duration::from_secs(10), check_live_join())
        .await
        .unwrap();
}

async fn check_live_join() {
    let (_alpha, a) = start_node("alpha");
    let (_beta, b) = start_node("beta");
    let (_coordinator, c) = start_coordinator(a, b);
    let (_joiner, j) = start_joiner("gamma", "8");
    let (_next, next) = start_joiner("delta", "8");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let steps = Arc::new(Steps::default());
    let proxy = tokio::spawn(proxy(listener, j, Some(steps.clone())));
    let initial = coordinator::fetch_view(c).await.unwrap();
    let base = initial.base();
    let mut endpoints = base.endpoints().to_vec();
    endpoints.push(Endpoint {
        member: Member {
            id: "gamma".into(),
            vnodes: "8".parse().unwrap(),
        },
        addr,
    });
    let target = View::new(2, endpoints).unwrap();
    let ranges = base.ring().changes_to(target.ring());
    let (first, second) = (ranges[0], ranges[1]);
    let donor = |id| base.endpoint(id).unwrap().addr;
    let [moved_list, moved_string] = keys(|key| first.range.contains(hash_key(key)));
    let [later_list] = keys(|key| second.range.contains(hash_key(key)));
    let [fixed_list, fixed_string] = keys(|key| {
        base.ring().owner(key) == second.before && target.ring().owner(key) == second.before
    });

    let (_router, r) = start_router(c);
    let (_stale, s) = start_router(c);
    let mut client = TcpStream::connect(r).await.unwrap();
    let mut other = TcpStream::connect(s).await.unwrap();
    exchange(&mut client, &[b"SET", &moved_string, b"\0\xff"], b"+OK\r\n").await;
    exchange(&mut client, &[b"SET", &fixed_string, b"fixed"], b"+OK\r\n").await;
    for key in [&moved_list, &later_list, &fixed_list] {
        exchange(&mut client, &[b"RPUSH", key, b"seed"], b":1\r\n").await;
    }

    let mut add = ctl(c, &["add-node", &addr.to_string()]);
    steps.first_cleanup.reached.notified().await;
    let (ok, status) = finish(ctl(c, &["status"])).await;
    assert!(ok);
    assert!(status.starts_with(&format!("epoch 1\nchange add-node {addr} target-epoch=2 phase=cleanup ready=1/{n} cleaned=0/{n}\n", n = ranges.len())), "{status}");
    assert!(status.contains("counts physical"));
    assert!(status.contains(&format!("node gamma {addr} vnodes=8 keys=2\n")));
    assert!(
        coordinator::add_node(c, next)
            .await
            .unwrap_err()
            .to_string()
            .contains("busy")
    );
    assert_eq!(
        finish(ctl(c, &["add-node", &next.to_string()])).await,
        (false, String::new())
    );
    assert_eq!(
        data(next, 2, &[b"EXISTS", &moved_list]).await,
        DataReply::NotServing { epoch: 0 }
    );
    let prefix = coordinator::fetch_view(c).await.unwrap();
    assert_eq!(prefix.version(), (1, 1));
    assert_eq!(prefix.destination(&moved_list).unwrap().addr, addr);
    assert_eq!(
        prefix.destination(&later_list).unwrap().addr,
        donor(second.before.unwrap())
    );
    assert_eq!(
        data(donor(first.before.unwrap()), 1, &[b"GET", &moved_string]).await,
        DataReply::Moving { epoch: 2 }
    );
    assert_eq!(
        data(j, 2, &[b"LRANGE", &later_list, b"0", b"-1"]).await,
        DataReply::NotServing { epoch: 0 }
    );
    exchange(&mut client, &[b"RPUSH", &moved_list, b"ready"], b":2\r\n").await;
    exchange(&mut client, &[b"RPUSH", &later_list, b"before"], b":2\r\n").await;

    steps.first_cleanup.release.notify_one();
    steps.second_staged.reached.notified().await;
    let status = coordinator::status(c).await.unwrap();
    let progress = status.change.unwrap();
    assert_eq!(
        (progress.phase.as_str(), progress.ready, progress.cleaned),
        ("stage", 1, 1)
    );
    assert_eq!(
        status.key_counts.iter().copied().sum::<Option<u64>>(),
        Some(6)
    ); // five live keys, one extra copy
    assert_eq!(
        data(j, 2, &[b"LRANGE", &later_list, b"0", b"-1"]).await,
        DataReply::NotServing { epoch: 0 }
    );
    assert_eq!(
        data(
            donor(second.before.unwrap()),
            1,
            &[b"RPUSH", &later_list, b"refused"]
        )
        .await,
        DataReply::Moving { epoch: 2 }
    );
    let mut moving = TcpStream::connect(r).await.unwrap();
    moving
        .write_all(&request_bytes(&[b"RPUSH", &later_list, b"after"]))
        .await
        .unwrap();
    exchange(
        &mut client,
        &[b"SET", &fixed_string, b"changed"],
        b"+OK\r\n",
    )
    .await;
    exchange(&mut client, &[b"RPUSH", &fixed_list, b"fixed"], b":2\r\n").await;
    steps.second_staged.release.notify_one();
    let mut appended = [0; 4];
    moving.read_exact(&mut appended).await.unwrap();
    assert_eq!(&appended, b":3\r\n");

    steps.finalize.reached.notified().await;
    assert!(add.0.try_wait().unwrap().is_none());
    let progress = coordinator::status(c).await.unwrap().change.unwrap();
    assert_eq!(
        (progress.phase.as_str(), progress.ready, progress.cleaned),
        ("finalize", ranges.len(), ranges.len())
    );
    assert_eq!(
        coordinator::fetch_view(c).await.unwrap().version(),
        (1, ranges.len())
    );
    assert_eq!(
        data(donor(first.before.unwrap()), 1, &[b"GET", &moved_string]).await,
        DataReply::NotServing { epoch: 2 }
    );
    // This router has not refreshed since startup. During mixed finalize
    // it must follow the full prefix even though epoch 1 is still committed.
    exchange(&mut other, &[b"GET", &moved_string], b"$2\r\n\0\xff\r\n").await;
    steps.finalize.release.notify_one();
    assert_eq!(
        finish(add).await,
        (true, format!("added {addr} at epoch 2\n"))
    );

    let checks: [(&[&[u8]], &[u8]); 5] = [
        (&[b"GET", &moved_string], b"$2\r\n\0\xff\r\n"),
        (&[b"GET", &fixed_string], b"$7\r\nchanged\r\n"),
        (
            &[b"LRANGE", &moved_list, b"0", b"-1"],
            b"*2\r\n$4\r\nseed\r\n$5\r\nready\r\n",
        ),
        (
            &[b"LRANGE", &later_list, b"0", b"-1"],
            b"*3\r\n$4\r\nseed\r\n$6\r\nbefore\r\n$5\r\nafter\r\n",
        ),
        (
            &[b"LRANGE", &fixed_list, b"0", b"-1"],
            b"*2\r\n$4\r\nseed\r\n$5\r\nfixed\r\n",
        ),
    ];
    check_placement(c, &target, &checks).await;
    // Reuse the node rejected as busy: no precutover work leaked to it,
    // and the former joiner can now participate in another epoch.
    assert_eq!(
        finish(ctl(c, &["add-node", &next.to_string()])).await,
        (true, format!("added {next} at epoch 3\n"))
    );
    let mut endpoints = target.endpoints().to_vec();
    endpoints.push(Endpoint {
        member: Member {
            id: "delta".into(),
            vnodes: "8".parse().unwrap(),
        },
        addr: next,
    });
    check_placement(c, &View::new(3, endpoints).unwrap(), &checks).await;
    proxy.abort();
}

async fn check_placement(c: SocketAddr, expected: &View, checks: &[(&[&[u8]], &[u8])]) {
    let routing = coordinator::fetch_view(c).await.unwrap();
    assert_eq!(routing.version(), (expected.epoch(), 0));
    let status = coordinator::status(c).await.unwrap();
    assert!(status.change.is_none());
    assert_eq!(status.view.endpoints(), expected.endpoints());
    for (endpoint, count) in expected.endpoints().iter().zip(status.key_counts) {
        let owns = |key| expected.ring().owner(key) == Some(&endpoint.member.id);
        assert_eq!(
            count,
            Some(checks.iter().filter(|(cmd, _)| owns(cmd[1])).count() as u64)
        );
        for (cmd, reply) in checks {
            let result = data(endpoint.addr, 1, cmd).await;
            if owns(cmd[1]) {
                assert_eq!(result, redis(reply));
            } else {
                let refuse = DataReply::NotServing {
                    epoch: expected.epoch(),
                };
                assert_eq!(result, refuse);
                assert_eq!(
                    data(endpoint.addr, expected.epoch(), &[b"SET", cmd[1], b"never"]).await,
                    refuse
                );
            }
        }
    }
}

#[tokio::test]
async fn invalid_joins_leave_epoch_and_grants_unchanged() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha");
        let (_beta, b) = start_node("beta");
        let (_coordinator, c) = start_coordinator(a, b);
        let (_router, r) = start_router(c);
        let (_duplicate, duplicate) = start_node("alpha");
        let (_oversized, oversized) = start_joiner("oversized", "1000001");
        let (_other_a, oa) = start_node("other-a");
        let (_other_b, ob) = start_node("other-b");
        let (_other_coordinator, _) = {
            let mut p = Process::spawn(
                env!("CARGO_BIN_EXE_coordinator"),
                &[
                    "--listen",
                    "127.0.0.1:0",
                    "--node",
                    "other-a",
                    &oa.to_string(),
                    "1",
                    "--node",
                    "other-b",
                    &ob.to_string(),
                    "1",
                ],
            );
            let addr = p.ready_addr("coordinator");
            (p, addr)
        };
        for (addr, message) in [
            (a, "already a cluster member"),
            (c, "internal role"),
            (r, "discovery deadline elapsed"),
            (duplicate, "duplicate ring node ID"),
            (oversized, "total vnodes"),
            (oa, "empty storage node without grants"),
            (
                "0.0.0.0:1234".parse().unwrap(),
                "invalid advertised storage address",
            ),
        ] {
            let error = coordinator::add_node(c, addr)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
        assert_eq!(
            finish(ctl(c, &["add-node", "localhost:8000"])).await,
            (false, String::new())
        );
        assert_eq!(
            data(duplicate, 2, &[b"SET", b"k", b"never"]).await,
            DataReply::NotServing { epoch: 0 }
        );
        let status = coordinator::status(c).await.unwrap();
        assert!(status.change.is_none());
        assert_eq!(status.view.epoch(), 1);
        assert_eq!(status.key_counts, [Some(0), Some(0)]);
        let key = owned_key(&status.view, "alpha");
        assert_eq!(data(a, 1, &[b"SET", &key, b"yes"]).await, redis(b"+OK\r\n"));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lost_stage_ack_never_publishes_or_reopens_a_fenced_range() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha");
        let (_beta, b) = start_node("beta");
        let (_coord, c) = start_coordinator(a, b);
        let (_joiner, j) = start_joiner("gamma", "1");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let proxy = tokio::spawn(proxy(listener, j, None));
        let before = coordinator::fetch_view(c).await.unwrap();
        let mut endpoints = before.base().endpoints().to_vec();
        endpoints.push(Endpoint {
            member: Member {
                id: "gamma".into(),
                vnodes: "1".parse().unwrap(),
            },
            addr,
        });
        let target = View::new(2, endpoints).unwrap();
        let ranges = before.base().ring().changes_to(target.ring());
        let [moving] = keys(|key| ranges[0].range.contains(hash_key(key)));
        let [fixed] = keys(|key| target.ring().owner(key) == Some("alpha"));
        let donor = before.destination(&moving).unwrap().addr;
        assert_eq!(
            data(donor, 1, &[b"SET", &moving, b"survives"]).await,
            redis(b"+OK\r\n")
        );
        assert_eq!(
            finish(ctl(c, &["add-node", &addr.to_string()])).await,
            (false, String::new())
        );
        let status = coordinator::status(c).await.unwrap();
        let change = status.change.unwrap();
        assert_eq!(
            (change.phase.as_str(), change.ready, change.cleaned),
            ("stage", 0, 0)
        );
        assert!(change.failure.unwrap().contains("stage epoch 2"));
        assert_eq!(
            status.key_counts.iter().copied().sum::<Option<u64>>(),
            Some(2)
        );
        assert_eq!(coordinator::fetch_view(c).await.unwrap().version(), (1, 0));
        assert_eq!(
            data(donor, 1, &[b"GET", &moving]).await,
            DataReply::Moving { epoch: 2 }
        );
        assert_eq!(
            data(j, 2, &[b"GET", &moving]).await,
            DataReply::NotServing { epoch: 0 }
        );
        assert!(
            coordinator::add_node(c, addr)
                .await
                .unwrap_err()
                .to_string()
                .contains("incomplete change")
        );
        assert_eq!(
            data(a, 1, &[b"SET", &fixed, b"unaffected"]).await,
            redis(b"+OK\r\n")
        );
        proxy.abort();
        assert!(proxy.await.unwrap_err().is_cancelled());
        let status = coordinator::status(c).await.unwrap();
        assert!(status.change.unwrap().failure.is_some());
        assert_eq!(
            status.key_counts,
            [
                Some(u64::from(donor == a) + 1),
                Some(u64::from(donor == b)),
                None
            ]
        );
    })
    .await
    .unwrap();
}
