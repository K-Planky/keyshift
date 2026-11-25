//! Bootstrap independent processes and probe the internal TCP boundary directly.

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
use tokio::net::TcpListener;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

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
    let mut beta = Process::spawn(
        env!("CARGO_BIN_EXE_storage-node"),
        &["--listen", "127.0.0.1:0", "--id", "beta"],
    );
    let b = beta.ready_addr("storage-node");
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

    let mut coord = Process::spawn(
        env!("CARGO_BIN_EXE_coordinator"),
        &[
            "--listen",
            "127.0.0.1:0",
            "--node",
            "beta",
            &b.to_string(),
            "19",
            "--node",
            "alpha",
            &a.to_string(),
            "32",
        ],
    );
    let c = coord.ready_addr("coordinator");
    let view = coordinator::fetch_view(c).await.unwrap();
    assert_eq!(view.epoch(), 1);
    assert_eq!(view.endpoint("alpha").unwrap().addr, a);
    assert_eq!(view.endpoint("beta").unwrap().addr, b);
    assert_eq!(coordinator::status(c).await.unwrap().key_counts, [0, 0]);
    let owned = |id| {
        (0..1_000u32)
            .map(|i| i.to_be_bytes())
            .find(|key| view.ring().owner(key) == Some(id))
            .unwrap()
    };
    let string = owned("alpha");
    let list = owned("beta");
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
    assert_eq!(coordinator::status(c).await.unwrap().key_counts, [1, 0]);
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
    assert_eq!(coordinator::fetch_view(c).await.unwrap().epoch(), 1);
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
