use crate::command::{self, Command};

use super::*;

type Case<'a> = (&'a [&'a [u8]], &'a [u8]);

fn run(store: &mut Store, cases: &[Case<'_>]) {
    for &(args, expected) in cases {
        let reply = match command::parse(args.iter().map(|arg| arg.to_vec()).collect()) {
            Ok(Command::Key(command)) => store.execute_key(command),
            Ok(Command::Exists(keys)) => store.exists(&keys),
            Err(error) => error.into_reply(),
        };
        assert_eq!(reply.encode(), expected, "args: {args:?}");
    }
}

const WRONG_TYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const INVALID_INTEGER: &[u8] = b"-ERR value is not an integer or out of range\r\n";

#[test]
fn strings_and_existence_distinguish_raw_empty_and_missing_bytes() {
    let key = b"k\0\xff\r\n";
    run(
        &mut Store::default(),
        &[
            (&[b"GET", key], b"$-1\r\n"),
            (&[b"sEt", key, b""], b"+OK\r\n"),
            (&[b"GET", key], b"$0\r\n\r\n"),
            (&[b"GET", b"K\0\xff\r\n"], b"$-1\r\n"),
            (&[b"SET", key, b"\0\xff\r\n"], b"+OK\r\n"),
            (&[b"GET", key], b"$4\r\n\0\xff\r\n\r\n"),
            (&[b"SET", b"", b"empty key"], b"+OK\r\n"),
            (&[b"GET", b""], b"$9\r\nempty key\r\n"),
            (&[b"RPUSH", b"list", b"one"], b":1\r\n"),
            (&[b"eXiStS", key, b"missing", key, b"list", b""], b":4\r\n"),
            (&[b"EXISTS", b"missing", b"missing"], b":0\r\n"),
        ],
    );
}

#[test]
fn pushes_and_type_errors_preserve_order_and_set_can_replace_a_list() {
    run(
        &mut Store::default(),
        &[
            (&[b"LLEN", b"list"], b":0\r\n"),
            (&[b"LRANGE", b"list", b"0", b"-1"], b"*0\r\n"),
            (&[b"EXISTS", b"list"], b":0\r\n"),
            (&[b"rpush", b"list", b"\0\xff\r\n", b""], b":2\r\n"),
            (&[b"LPUSH", b"list", b"a", b"b"], b":4\r\n"),
            (&[b"RPUSH", b"list", b"z"], b":5\r\n"),
            (&[b"LLEN", b"list"], b":5\r\n"),
            (&[b"GET", b"list"], WRONG_TYPE),
            (
                &[b"LRANGE", b"list", b"0", b"-1"],
                b"*5\r\n$1\r\nb\r\n$1\r\na\r\n$4\r\n\0\xff\r\n\r\n$0\r\n\r\n$1\r\nz\r\n",
            ),
            (&[b"LPUSH", b"other", b"a", b"b"], b":2\r\n"),
            (
                &[b"LRANGE", b"other", b"0", b"-1"],
                b"*2\r\n$1\r\nb\r\n$1\r\na\r\n",
            ),
            (&[b"SET", b"list", b"value"], b"+OK\r\n"),
            (&[b"LLEN", b"list"], WRONG_TYPE),
            (&[b"LRANGE", b"list", b"0", b"-1"], WRONG_TYPE),
            (&[b"LPUSH", b"list", b"x"], WRONG_TYPE),
            (&[b"RPUSH", b"list", b"x"], WRONG_TYPE),
            (&[b"GET", b"list"], b"$5\r\nvalue\r\n"),
        ],
    );
}

#[test]
fn lrange_handles_inclusive_negative_and_out_of_bounds_indices() {
    let mut store = Store::default();
    run(
        &mut store,
        &[
            (&[b"RPUSH", b"list", b"a", b"b", b"c"], b":3\r\n"),
            (&[b"LRANGE", b"list", b"0", b"0"], b"*1\r\n$1\r\na\r\n"),
            (
                &[b"LRANGE", b"list", b"0", b"1"],
                b"*2\r\n$1\r\na\r\n$1\r\nb\r\n",
            ),
            (
                &[b"LRANGE", b"list", b"-2", b"-1"],
                b"*2\r\n$1\r\nb\r\n$1\r\nc\r\n",
            ),
            (&[b"LRANGE", b"list", b"-3", b"-3"], b"*1\r\n$1\r\na\r\n"),
            (&[b"LRANGE", b"list", b"-4", b"0"], b"*1\r\n$1\r\na\r\n"),
            (&[b"LRANGE", b"list", b"0", b"-4"], b"*0\r\n"),
            (&[b"LRANGE", b"list", b"3", b"99"], b"*0\r\n"),
            (&[b"LRANGE", b"list", b"2", b"1"], b"*0\r\n"),
            (
                &[b"LRANGE", b"list", b"0", b"-9223372036854775808"],
                b"*0\r\n",
            ),
            (
                &[b"LRANGE", b"list", b"9223372036854775807", b"-1"],
                b"*0\r\n",
            ),
            (
                &[
                    b"LRANGE",
                    b"list",
                    b"-9223372036854775808",
                    b"9223372036854775807",
                ],
                b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
            ),
        ],
    );
}

#[test]
fn syntax_errors_do_not_create_or_overwrite_data() {
    run(
        &mut Store::default(),
        &[
            (&[], b"-ERR empty command\r\n"),
            (&[b""], b"-ERR unknown command\r\n"),
            (&[b"nOt\r\n\xff"], b"-ERR unknown command\r\n"),
            (
                &[b"GET"],
                b"-ERR wrong number of arguments for 'get' command\r\n",
            ),
            (
                &[b"GET", b"k", b"extra"],
                b"-ERR wrong number of arguments for 'get' command\r\n",
            ),
            (
                &[b"SET", b"k"],
                b"-ERR wrong number of arguments for 'set' command\r\n",
            ),
            (
                &[b"SET", b"k", b"v", b"NX"],
                b"-ERR wrong number of arguments for 'set' command\r\n",
            ),
            (
                &[b"LPUSH", b"k"],
                b"-ERR wrong number of arguments for 'lpush' command\r\n",
            ),
            (
                &[b"RPUSH", b"k"],
                b"-ERR wrong number of arguments for 'rpush' command\r\n",
            ),
            (
                &[b"LLEN", b"k", b"extra"],
                b"-ERR wrong number of arguments for 'llen' command\r\n",
            ),
            (
                &[b"LRANGE", b"k", b"0"],
                b"-ERR wrong number of arguments for 'lrange' command\r\n",
            ),
            (
                &[b"EXISTS"],
                b"-ERR wrong number of arguments for 'exists' command\r\n",
            ),
            (&[b"EXISTS", b"k"], b":0\r\n"),
            (&[b"SET", b"k", b"v"], b"+OK\r\n"),
            (
                &[b"SET", b"k", b"new", b"XX"],
                b"-ERR wrong number of arguments for 'set' command\r\n",
            ),
            (&[b"GET", b"k"], b"$1\r\nv\r\n"),
        ],
    );
}

#[test]
fn lrange_validates_both_integers_before_accessing_the_key() {
    let mut store = Store::default();
    run(
        &mut store,
        &[
            (&[b"SET", b"string", b"value"], b"+OK\r\n"),
            (&[b"RPUSH", b"list", b"value"], b":1\r\n"),
        ],
    );
    for bad in [
        &b""[..],
        b"-",
        b"-0",
        b"+1",
        b"01",
        b"-01",
        b" 1",
        b"1 ",
        b"1.0",
        b"1e0",
        b"\xff",
        b"1\0",
        b"9223372036854775808",
        b"-9223372036854775809",
        &[b'9'; 100],
    ] {
        for key in [&b"list"[..], b"missing", b"string"] {
            run(
                &mut store,
                &[
                    (&[b"LRANGE", key, bad, b"0"], INVALID_INTEGER),
                    (&[b"LRANGE", key, b"0", bad], INVALID_INTEGER),
                ],
            );
        }
    }
}
