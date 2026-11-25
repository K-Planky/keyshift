//! Exercise cluster processes over internal TCP and client RESP2.

use std::io::{BufRead, BufReader, Read};
use std::net::{Ipv4Addr, SocketAddr};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use keyshift::cluster::{Endpoint, INITIAL_EPOCH, View};
use keyshift::coordinator;
use keyshift::node::{DataError, DataReply, request};
use keyshift::resp::read_request;
use keyshift::ring::Member;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader as AsyncBufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

#[path = "cluster_tcp/handoff.rs"]
mod handoff;
#[path = "cluster_tcp/join.rs"]
mod join;
#[path = "cluster_tcp/remove.rs"]
mod remove;

struct Process(Child);

impl Process {
    fn spawn(program: &str, args: &[&str]) -> Self {
        Self(
            Command::new(program)
                .args(args)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    fn read_output<T: Send + 'static>(
        &mut self,
        read: impl FnOnce(ChildStdout) -> T + Send + 'static,
    ) -> T {
        let stdout = self.0.stdout.take().unwrap();
        let (send, recv) = mpsc::channel();
        std::thread::spawn(move || drop(send.send(read(stdout))));
        recv.recv_timeout(WAIT).expect("child stdout timed out")
    }

    fn ready_addr(&mut self, role: &str) -> SocketAddr {
        let line = self.read_output(|stdout| {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        });
        line.trim()
            .strip_prefix(&format!("{role} listening "))
            .unwrap_or_else(|| {
                panic!("expected {role} readiness, got {line:?}");
            })
            .parse()
            .unwrap()
    }

    fn finish(&mut self) -> (bool, String) {
        let stdout = self.read_output(|mut stdout| {
            let mut text = String::new();
            stdout.read_to_string(&mut text).unwrap();
            text
        });
        (self.0.wait().unwrap().success(), stdout)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn data(addr: SocketAddr, epoch: u64, args: &[&[u8]]) -> DataReply {
    let command: Vec<_> = args.iter().map(|arg| arg.to_vec()).collect();
    request(addr, epoch, &command).await.unwrap()
}

fn redis(bytes: &[u8]) -> DataReply {
    DataReply::Redis(bytes.to_vec())
}

#[tokio::test]
async fn processes_publish_grants_refuse_misroutes_and_report_exact_counts() {
    timeout(WAIT, check_processes()).await.unwrap();
}

async fn check_processes() {
    let mut alpha = Process::spawn(
        env!("CARGO_BIN_EXE_storage-node"),
        &["--listen", "0.0.0.0:0", "--id", "alpha"],
    );
    let a_bind = alpha.ready_addr("storage-node");
    let a = SocketAddr::from((Ipv4Addr::LOCALHOST, a_bind.port()));
    let (beta, b) = start_node("beta");
    let mut misaddressed = Process::spawn(
        env!("CARGO_BIN_EXE_coordinator"),
        &[
            "--listen",
            "127.0.0.1:0",
            "--node",
            "wrong-id",
            &a.to_string(),
            "1",
        ],
    );
    assert_eq!(misaddressed.finish(), (false, String::new()));
    for addr in [a, b] {
        for args in [
            &[&b"SET"[..], b"before", b"must-not-appear"][..],
            &[b"GET", b"before"],
        ] {
            assert_eq!(
                data(addr, 1, args).await,
                DataReply::NotServing { epoch: 0 }
            );
        }
    }

    let (_coord, c) = start_coordinator(a, b);
    let routing = coordinator::fetch_view(c).await.unwrap();
    let view = routing.base();
    assert_eq!(view.epoch(), 1);
    assert_eq!(view.endpoint("alpha").unwrap().addr, a);
    assert_eq!(view.endpoint("beta").unwrap().addr, b);
    assert_eq!(
        coordinator::status(c).await.unwrap().key_counts,
        [Some(0), Some(0)]
    );
    let string = owned_key(view, "alpha");
    let list = owned_key(view, "beta");
    let refuse = DataReply::NotServing { epoch: 1 };

    assert_eq!(data(b, 1, &[b"SET", &string, b"wrong"]).await, refuse);
    assert_eq!(data(a, 1, &[b"GET", &string]).await, redis(b"$-1\r\n"));
    // Epoch zero is deliberately stale. Only the local grant decides.
    assert_eq!(
        data(a, 0, &[b"SET", &string, b"\0\xff"]).await,
        redis(b"+OK\r\n")
    );
    assert_eq!(data(b, 0, &[b"GET", &string]).await, refuse);
    assert_eq!(data(b, 2, &[b"EXISTS", &string]).await, refuse);
    assert_eq!(
        data(a, 1, &[b"GET", &string]).await,
        redis(b"$2\r\n\0\xff\r\n")
    );
    assert_eq!(data(a, 1, &[b"EXISTS", &string]).await, redis(b":1\r\n"));
    assert_eq!(
        data(a, 1, &[b"EXISTS", &string, &list]).await,
        redis(b"-ERR storage requires single-key EXISTS\r\n")
    );

    assert_eq!(data(a, 0, &[b"RPUSH", &list, b"x"]).await, refuse);
    assert_eq!(data(a, 1, &[b"LRANGE", &list, b"0", b"-1"]).await, refuse);
    assert_eq!(
        coordinator::status(c).await.unwrap().key_counts,
        [Some(1), Some(0)]
    );
    assert_eq!(data(b, 1, &[b"RPUSH", &list, b"x"]).await, redis(b":1\r\n"));
    assert_eq!(
        data(b, 1, &[b"LRANGE", &list, b"0", b"-1"]).await,
        redis(b"*1\r\n$1\r\nx\r\n")
    );
    assert_eq!(
        data(b, 1, &[b"GET", &list]).await,
        redis(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
    );

    let cli = ["--coordinator", &c.to_string(), "status"];
    let mut ctl = Process::spawn(env!("CARGO_BIN_EXE_cluster-ctl"), &cli);
    assert_eq!(
        ctl.finish(),
        (
            true,
            format!(
                "epoch 1\nchange idle\nnode alpha {a} vnodes=32 keys=1\nnode beta {b} vnodes=19 keys=1\n"
            )
        )
    );

    // A conflicting bootstrap cannot unilaterally take over the installed node.
    let mut conflict = Process::spawn(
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
    assert_eq!(conflict.finish(), (false, String::new()));
    assert_eq!(
        data(a, 1, &[b"GET", &string]).await,
        redis(b"$2\r\n\0\xff\r\n")
    );

    // An unreachable count is an error, not a fabricated zero. View is independent.
    drop(beta);
    let mut ctl = Process::spawn(env!("CARGO_BIN_EXE_cluster-ctl"), &cli);
    assert_eq!(ctl.finish(), (false, String::new()));
    assert_eq!(coordinator::fetch_view(c).await.unwrap().version(), (1, 0));
}

#[tokio::test]
async fn bootstrap_address_pointing_back_to_coordinator_fails_instead_of_hanging() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let view = View::new(
        INITIAL_EPOCH,
        vec![Endpoint {
            member: Member {
                id: "alpha".into(),
                vnodes: "1".parse().unwrap(),
            },
            addr: listener.local_addr().unwrap(),
        }],
    )
    .unwrap();
    let error = timeout(WAIT, coordinator::run(listener, view))
        .await
        .expect("bootstrap waited on its own listener")
        .unwrap_err();
    assert!(error.to_string().contains("bootstrap epoch 1 on alpha"));
}

#[tokio::test]
async fn closure_before_ready_and_truncated_reply_are_not_the_same_outcome() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Close the reply side before readiness and verify no bytes were submitted.
            stream.shutdown().await.unwrap();
            let mut received = Vec::new();
            stream.read_to_end(&mut received).await.unwrap();
            assert!(received.is_empty());
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(b"KS1N").await.unwrap();
            let mut conn = AsyncBufReader::new(stream);
            for expected in [
                vec![b"DATA".to_vec(), b"1".to_vec()],
                vec![b"RPUSH".to_vec(), b"k".to_vec(), b"x".to_vec()],
            ] {
                assert_eq!(read_request(&mut conn).await.unwrap(), Some(expected));
            }
            conn.write_all(b"R\0\0\0\0\0\0\0\x04:1").await.unwrap();
            // A normal EOF inside the declared reply still leaves the outcome unknown.
        });
        let args = vec![b"RPUSH".to_vec(), b"k".to_vec(), b"x".to_vec()];
        assert!(matches!(
            request(addr, 1, &args).await,
            Err(DataError::NotSubmitted(_))
        ));
        assert!(matches!(
            request(addr, 1, &args).await,
            Err(DataError::UnknownOutcome(_))
        ));
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

fn start_node(id: &str) -> (Process, SocketAddr) {
    let mut node = Process::spawn(
        env!("CARGO_BIN_EXE_storage-node"),
        &["--listen", "127.0.0.1:0", "--id", id],
    );
    let addr = node.ready_addr("storage-node");
    (node, addr)
}

fn start_coordinator(a: SocketAddr, b: SocketAddr) -> (Process, SocketAddr) {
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
        ],
    );
    let addr = coord.ready_addr("coordinator");
    (coord, addr)
}

fn start_router(coordinator: SocketAddr) -> (Process, SocketAddr) {
    let mut router = Process::spawn(
        env!("CARGO_BIN_EXE_router"),
        &[
            "--listen",
            "127.0.0.1:0",
            "--coordinator",
            &coordinator.to_string(),
        ],
    );
    let addr = router.ready_addr("router");
    (router, addr)
}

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

async fn check_placement(c: SocketAddr, expected: &View, checks: &[(&[&[u8]], &[u8])]) {
    let routing = coordinator::fetch_view(c).await.unwrap();
    assert_eq!(routing.version(), (expected.epoch(), 0));
    let status = coordinator::status(c).await.unwrap();
    assert!(status.change.is_none());
    assert_eq!(status.view.epoch(), expected.epoch());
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

async fn count(addr: SocketAddr, id: &str, epoch: &[u8], expected: &[u8]) {
    let mut conn = AsyncBufReader::new(TcpStream::connect(addr).await.unwrap());
    let mut ready = [0; 4];
    conn.read_exact(&mut ready).await.unwrap();
    assert_eq!(&ready, b"KS1N");
    conn.write_all(&request_bytes(&[b"COUNT", id.as_bytes()]))
        .await
        .unwrap();
    assert_eq!(
        read_request(&mut conn).await.unwrap().unwrap(),
        [b"OK".to_vec(), epoch.to_vec(), expected.to_vec()]
    );
}

fn owned_key(view: &View, id: &str) -> [u8; 4] {
    (0..1_000u32)
        .map(u32::to_be_bytes)
        .find(|key| view.ring().owner(key) == Some(id))
        .unwrap()
}

fn request_bytes(args: &[&[u8]]) -> Vec<u8> {
    let mut encoded = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        encoded.extend(format!("${}\r\n", arg.len()).as_bytes());
        encoded.extend_from_slice(arg);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded
}

async fn exchange(conn: &mut TcpStream, args: &[&[u8]], expected: &[u8]) {
    conn.write_all(&request_bytes(args)).await.unwrap();
    let mut got = vec![0; expected.len()];
    conn.read_exact(&mut got).await.unwrap();
    assert_eq!(
        got,
        expected,
        "command {:?}",
        String::from_utf8_lossy(args[0])
    );
}

#[tokio::test]
async fn two_router_processes_share_data_across_owners_and_speak_resp2() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha");
        let (_beta, b) = start_node("beta");
        let (_coord, c) = start_coordinator(a, b);
        let routing = coordinator::fetch_view(c).await.unwrap();
        let string = &owned_key(routing.base(), "alpha");
        let list = &owned_key(routing.base(), "beta");
        let (_r1, r1) = start_router(c);
        let (_r2, r2) = start_router(c);
        let mut left = TcpStream::connect(r1).await.unwrap();
        let mut right = TcpStream::connect(r2).await.unwrap();

        exchange(&mut left, &[b"PiNg"], b"+PONG\r\n").await;
        exchange(
            &mut right,
            &[b"PING", b"\0\xff\r\n"],
            b"$4\r\n\0\xff\r\n\r\n",
        )
        .await;
        exchange(
            &mut left,
            &[b"PING", b"a", b"b"],
            b"-ERR wrong number of arguments for 'ping' command\r\n",
        )
        .await;
        exchange(&mut left, &[b"SELECT", b"0"], b"+OK\r\n").await;
        exchange(
            &mut left,
            &[b"SELECT", b"1"],
            b"-ERR SELECT is not allowed in cluster mode\r\n",
        )
        .await;
        exchange(
            &mut left,
            &[b"SELECT", b"no"],
            b"-ERR value is not an integer or out of range\r\n",
        )
        .await;
        exchange(
            &mut left,
            &[b"SELECT"],
            b"-ERR wrong number of arguments for 'select' command\r\n",
        )
        .await;
        exchange(&mut right, &[b"GET", string], b"$-1\r\n").await;
        exchange(&mut left, &[b"sEt", string, b"\0\xff"], b"+OK\r\n").await;
        exchange(&mut right, &[b"GET", string], b"$2\r\n\0\xff\r\n").await;
        exchange(&mut right, &[b"RPUSH", list, b"r", b"s"], b":2\r\n").await;
        exchange(&mut left, &[b"LPUSH", list, b"p", b"q"], b":4\r\n").await;
        exchange(&mut left, &[b"LLEN", list], b":4\r\n").await;
        exchange(
            &mut right,
            &[b"LRANGE", list, b"-4", b"-2"],
            b"*3\r\n$1\r\nq\r\n$1\r\np\r\n$1\r\nr\r\n",
        )
        .await;
        exchange(
            &mut right,
            &[b"EXISTS", string, list, b"missing", string],
            b":3\r\n",
        )
        .await;
        exchange(
            &mut left,
            &[b"GET", list],
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        )
        .await;
        exchange(
            &mut left,
            &[b"SET", string],
            b"-ERR wrong number of arguments for 'set' command\r\n",
        )
        .await;
        assert_eq!(
            coordinator::status(c).await.unwrap().key_counts,
            [Some(1), Some(1)]
        );

        right.write_all(b"*1\r\n+PING\r\n").await.unwrap();
        let mut reply = Vec::new();
        right.read_to_end(&mut reply).await.unwrap();
        assert_eq!(
            reply,
            b"-ERR Protocol error: expected non-null bulk string\r\n"
        );
        exchange(&mut left, &[b"GET", string], b"$2\r\n\0\xff\r\n").await;
    })
    .await
    .unwrap();
}

// The real coordinator and node grants never change. A test-only VIEW endpoint
// serves an obsolete mapping first, then the actual mapping at a higher routing
// epoch. The storage epoch is independent of the router's diagnostic epoch.
async fn respond_view(listener: &TcpListener, epoch: u64, endpoints: &[Endpoint]) {
    let (mut conn, _) = listener.accept().await.unwrap();
    conn.write_all(b"KS1C").await.unwrap();
    let mut conn = AsyncBufReader::new(conn);
    assert_eq!(
        read_request(&mut conn).await.unwrap(),
        Some(vec![b"VIEW".to_vec()])
    );
    conn.write_all(b"*1\r\n$2\r\nOK\r\n").await.unwrap();
    let mut fields = vec![epoch.to_string()];
    for endpoint in endpoints {
        fields.extend([
            endpoint.member.id.clone(),
            endpoint.addr.to_string(),
            endpoint.member.vnodes.to_string(),
        ]);
    }
    let fields: Vec<_> = fields.iter().map(|field| field.as_bytes()).collect();
    conn.write_all(&request_bytes(&fields)).await.unwrap();
}

#[tokio::test]
async fn router_refreshes_after_a_real_ownership_refusal_and_pushes_once() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha");
        let (_beta, b) = start_node("beta");
        let (_coord, c) = start_coordinator(a, b);
        let routing = coordinator::fetch_view(c).await.unwrap();
        let list = &owned_key(routing.base(), "beta");
        let fake = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fake_addr = fake.local_addr().unwrap();
        let snapshots = tokio::spawn(async move {
            let view = routing.base();
            respond_view(&fake, 1, &view.endpoints()[..1]).await;
            respond_view(&fake, 2, view.endpoints()).await;
        });
        let (_r1, r1) = tokio::task::spawn_blocking(move || start_router(fake_addr))
            .await
            .unwrap();
        let (_r2, r2) = start_router(c);
        let mut stale = TcpStream::connect(r1).await.unwrap();
        let mut fresh = TcpStream::connect(r2).await.unwrap();
        exchange(&mut stale, &[b"RPUSH", list, b"once"], b":1\r\n").await;
        snapshots.await.unwrap();
        for client in [&mut fresh, &mut stale] {
            exchange(
                client,
                &[b"LRANGE", list, b"0", b"-1"],
                b"*1\r\n$4\r\nonce\r\n",
            )
            .await;
        }
        assert_eq!(
            coordinator::status(c).await.unwrap().key_counts,
            [Some(0), Some(1)]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn router_returns_an_error_if_refresh_leaves_a_refused_version_unchanged() {
    timeout(WAIT, async {
        let (_alpha, a) = start_node("alpha"); // no grant: all requests are refused
        let fake = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fake_addr = fake.local_addr().unwrap();
        let snapshots = tokio::spawn(async move {
            let endpoints = [Endpoint {
                member: Member {
                    id: "alpha".into(),
                    vnodes: "1".parse().unwrap(),
                },
                addr: a,
            }];
            respond_view(&fake, 1, &endpoints).await;
            respond_view(&fake, 1, &endpoints).await;
        });
        let (_router, addr) = tokio::task::spawn_blocking(move || start_router(fake_addr))
            .await
            .unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let expected = format!(
            "-ERR storage {a} at routing epoch 1: node refused at local epoch 0; \
             routing version unchanged after refresh (epoch 1)\r\n"
        );
        exchange(&mut client, &[b"GET", b"k"], expected.as_bytes()).await;
        snapshots.await.unwrap();
        exchange(&mut client, &[b"PING"], b"+PONG\r\n").await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn router_waits_for_success_and_does_not_retry_an_unknown_outcome() {
    timeout(WAIT, async {
        let storage = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage_addr = storage.local_addr().unwrap();
        let fake = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fake_addr = fake.local_addr().unwrap();
        let snapshots = tokio::spawn(async move {
            respond_view(
                &fake,
                1,
                &[Endpoint {
                    member: Member {
                        id: "alpha".into(),
                        vnodes: "1".parse().unwrap(),
                    },
                    addr: storage_addr,
                }],
            )
            .await;
        });
        let (_router, addr) = tokio::task::spawn_blocking(move || start_router(fake_addr))
            .await
            .unwrap();
        snapshots.await.unwrap();
        let (submitted, received) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let peer = tokio::spawn(async move {
            let mut delay = Some((submitted, wait));
            for (value, reply) in [
                (b"delayed".as_slice(), b":1\r\n".as_slice()),
                (b"truncated", b":2"),
            ] {
                let (mut stream, _) = storage.accept().await.unwrap();
                stream.write_all(b"KS1N").await.unwrap();
                let mut conn = AsyncBufReader::new(stream);
                for expected in [
                    [b"DATA".as_slice(), b"1"].as_slice(),
                    &[b"RPUSH", b"k", value],
                ] {
                    assert_eq!(read_request(&mut conn).await.unwrap().unwrap(), expected);
                }
                if let Some((submitted, wait)) = delay.take() {
                    submitted.send(()).unwrap();
                    wait.await.unwrap();
                }
                conn.write_all(b"R\0\0\0\0\0\0\0\x04").await.unwrap();
                conn.write_all(reply).await.unwrap();
            }
        });
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(&request_bytes(&[b"RPUSH", b"k", b"delayed"]))
            .await
            .unwrap();
        received.await.unwrap();
        let mut other = TcpStream::connect(addr).await.unwrap();
        exchange(&mut other, &[b"PING"], b"+PONG\r\n").await;
        release.send(()).unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b":1\r\n");
        let expected = format!(
            "-ERR storage {storage_addr} at routing epoch 1: \
             unknown data request outcome: incomplete or empty Redis reply\r\n"
        );
        exchange(
            &mut client,
            &[b"RPUSH", b"k", b"truncated"],
            expected.as_bytes(),
        )
        .await;
        exchange(&mut client, &[b"PING"], b"+PONG\r\n").await;
        peer.await.unwrap();
    })
    .await
    .unwrap();
}
