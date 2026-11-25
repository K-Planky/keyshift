use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use crate::command::{End, Operation, parse};
use crate::node::{Admission, Refusal};
use crate::ring::Member;

use super::*;

fn endpoint(id: &str, port: u16) -> Endpoint {
    Endpoint {
        member: Member {
            id: id.into(),
            vnodes: 1.try_into().unwrap(),
        },
        addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
    }
}

#[tokio::test]
async fn fence_waits_for_admitted_writes_in_its_range_only() {
    let a = endpoint("alpha", 7001);
    let b = endpoint("beta", 7002);
    let before = View::new(1, vec![a.clone()]).unwrap();
    let after = View::new(2, vec![a, b]).unwrap();
    let range = before.ring().changes_to(after.ring())[0].range;
    let handoff = plan(&before, &after).unwrap().remove(0);
    let key_for = |moves| -> Vec<u8> {
        (0..1000u32)
            .map(|n| n.to_be_bytes().to_vec())
            .find(|key| range.contains(hash_key(key)) == moves)
            .unwrap()
    };
    let moving = key_for(true);
    let fixed = key_for(false);
    let donor = Node::new("alpha".into());
    donor
        .lock()
        .install_initial(
            View::new(1, before.endpoints().to_vec()).unwrap(),
            &donor.id,
        )
        .unwrap();
    for key in [&moving, &fixed] {
        donor
            .execute(parse(vec![b"RPUSH".to_vec(), key.clone(), b"first".to_vec()]).unwrap())
            .await
            .unwrap();
    }
    let admit = |key: &[u8], bytes: &[u8]| {
        let admission = donor
            .admit(
                (hash_key(key), Arc::from(key)),
                Operation::Push {
                    end: End::Right,
                    values: vec![bytes.to_vec()],
                },
            )
            .expect("admission granted");
        let Admission::Queued(admitted, operation) = admission else {
            panic!("expected an existing key");
        };
        (admitted, operation)
    };
    // These tickets precede PREPARE. The fence must close without first
    // waiting on the per-key lock; it may ACK only after the tickets leave.
    let write = admit(&moving, b"admitted");
    let canceled = admit(&moving, b"never");
    let unrelated = admit(&fixed, b"unrelated");
    donor.begin(&before, after).unwrap();
    assert!(donor.finalize(2).is_err());
    let fence = donor.fence(&handoff);
    tokio::pin!(fence);
    tokio::select! {
        biased;
        result = &mut fence => panic!("fence did not wait: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert!(matches!(
        donor
            .execute(parse(vec![b"GET".to_vec(), moving.clone()]).unwrap())
            .await,
        Err(Refusal::Moving(2))
    ));
    assert_eq!(
        donor
            .execute(parse(vec![b"LLEN".to_vec(), fixed]).unwrap())
            .await
            .unwrap()
            .encode(),
        b":1\r\n"
    );
    assert_eq!(write.0.execute(write.1).await.encode(), b":2\r\n");
    tokio::select! {
        biased;
        result = &mut fence => panic!("fence skipped a second ticket for the same hash: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    drop(canceled);
    tokio::time::timeout(Duration::from_secs(1), fence)
        .await
        .unwrap()
        .unwrap();
    let (_, cell) = donor.lock().store.next_in(range, None).unwrap();
    assert!(
        matches!(&*cell.lock().await, Value::List(items) if items == &[b"first".to_vec(), b"admitted".to_vec()])
    );
    assert_eq!(unrelated.0.execute(unrelated.1).await.encode(), b":2\r\n");
}

#[tokio::test]
async fn reclaiming_a_large_list_yields_before_completion() {
    let value = Value::List(VecDeque::from(vec![b"item".to_vec(); 4096]));
    let cell = Arc::new(tokio::sync::Mutex::new(value));
    let reclaim = reclaim_copy(cell);
    tokio::pin!(reclaim);
    tokio::select! {
        biased;
        () = &mut reclaim => panic!("reclaimed the entire list without yielding"),
        _ = std::future::ready(()) => {}
    }
    reclaim.await;
}

#[tokio::test]
async fn truncated_image_leaves_staged_bytes_inaccessible() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut a = endpoint("alpha", 7001);
        a.addr = source.local_addr().unwrap();
        let before = View::new(1, vec![a.clone()]).unwrap();
        let after = View::new(2, vec![a, endpoint("beta", 7002)]).unwrap();
        let range = before.ring().changes_to(after.ring())[0].range;
        let handoff = plan(&before, &after).unwrap().remove(0);
        let keys: Vec<_> = (0..1000u32)
            .map(u32::to_be_bytes)
            .filter(|key| range.contains(hash_key(key)))
            .take(2)
            .collect();
        let [string, list] = keys.as_slice() else {
            panic!("expected two moving keys")
        };
        let receiver = Node::new("beta".into());
        receiver.begin(&before, after).unwrap();

        let serve = async {
            let (stream, _) = source.accept().await.unwrap();
            let mut conn = BufReader::new(stream);
            conn.write_all(NODE_READY).await.unwrap();
            assert_eq!(
                wire::read_frame(&mut conn).await.unwrap(),
                handoff.header(b"COPY")
            );
            wire::write_fields(&mut conn, &[b"OK"]).await.unwrap();
            wire::write_fields(&mut conn, &[b"STRING", string.as_slice()])
                .await
                .unwrap();
            wire::write_fields(&mut conn, &[b"BYTES", b"already staged".as_slice()])
                .await
                .unwrap();
            wire::write_fields(&mut conn, &[b"LIST", list.as_slice()])
                .await
                .unwrap();
            wire::write_fields(&mut conn, &[b"ITEM", b"partial list".as_slice()])
                .await
                .unwrap();
            // EOF without completing this list or the image.
        };
        let (stage, ()) = tokio::join!(receiver.stage(&handoff), serve);
        assert!(
            stage
                .unwrap_err()
                .to_string()
                .contains("missing internal frame")
        );
        assert_eq!(receiver.lock().store.key_count(), 1);
        assert!(receiver.finalize(2).is_err());
        assert!(
            receiver
                .advance(&handoff, Phase::Staged, Phase::Active)
                .is_err()
        );
        assert!(matches!(
            receiver
                .execute(parse(vec![b"GET".to_vec(), string.to_vec()]).unwrap())
                .await,
            Err(Refusal::NotServing(0))
        ));
    })
    .await
    .unwrap();
}
