//! The workers of a pool over the wire (ADR-067): typed and as text, said by
//! the handshake, and held to the user's keys and commands.

use super::super::typed::{Typed, at, bin, encode, map, reply};
use super::super::{Client, TestResult, start};
use super::{COMMAND_EXEC, Guarded, STATUS_NOPERM, auth, exec, serving};

const HELLO: u16 = 0x0001;
const HEARTBEAT: u16 = 0x0263;
const LEAVE: u16 = 0x0264;
const WORKERS: u16 = 0x0265;

fn typed(client: &mut Client, opcode: u16, entries: &[(&str, Typed)]) -> TestResult<(u16, Typed)> {
    reply(&client.call(opcode, 0, 0, &encode(&map(entries))?)?.body)
}

fn beat(client: &mut Client, pool: &str, partition: &str) -> TestResult<(u16, Typed)> {
    let partitions = Typed::List(vec![bin(partition)]);
    let named = [
        ("pool", bin(pool)),
        ("worker", bin("w1")),
        ("ttl_ms", Typed::Int(30_000)),
        ("partition_keys", partitions),
    ];
    typed(client, HEARTBEAT, &named)
}

#[test]
fn each_has_an_opcode_and_a_text_form_and_the_handshake_says_so() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let hello = [("compression", bin("none"))];
    let (_, value) = typed(&mut client, HELLO, &hello)?;
    for can in ["worker_heartbeat", "flow_archive"] {
        let told = at(&value, &["capabilities", can])?;
        assert_eq!(told, &Typed::Bool(true), "{can}");
    }
    // The scripted node echoes the pool.
    let pool = (0, bin("gpu"));
    assert_eq!(beat(&mut client, "gpu", "a")?, pool);
    let who = [("pool", bin("gpu")), ("worker", bin("w1"))];
    assert_eq!(typed(&mut client, LEAVE, &who)?, pool);
    assert_eq!(typed(&mut client, WORKERS, &who[..1])?, pool);
    for (command, args) in [
        (
            "FLOW.WORKER_HEARTBEAT",
            &["gpu", "w1", "PARTITIONS", "1", "a"][..],
        ),
        ("FLOW.WORKER_LEAVE", &["gpu", "w1"]),
        ("FLOW.WORKERS", &["gpu"]),
    ] {
        let answer = client.call(COMMAND_EXEC, 0, 0, &exec(command, args)?)?;
        assert_eq!(reply(&answer.body)?, pool, "{command}");
    }
    Ok(())
}

/// The pool and the partitions are keys, and the right to claim or to count is
/// the right to heartbeat or to list.
#[test]
fn a_user_heartbeats_where_it_may_claim() -> TestResult {
    for (rules, heartbeats, lists) in [
        (&["resetkeys", "~p:*"][..], true, true),
        (&["resetkeys", "~p:*", "-flow.claim_due"], false, true),
        (&["resetkeys", "~p:*", "-flow.info"], true, false),
        (&["resetkeys", "%R~p:*"], false, true),
    ] {
        let guarded = Guarded::new()?;
        guarded.alice(rules)?;
        let (running, _) = serving(guarded)?;
        let mut client = Client::connect(&running)?;
        assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
        let expected = |may| if may { 0 } else { STATUS_NOPERM };
        let may = beat(&mut client, "p:gpu", "p:a")?.0;
        assert_eq!(may, expected(heartbeats), "{rules:?}");
        let who = [("pool", bin("p:gpu")), ("worker", bin("w1"))];
        assert_eq!(typed(&mut client, LEAVE, &who)?.0, expected(heartbeats));
        let list = typed(&mut client, WORKERS, &who[..1])?.0;
        assert_eq!(list, expected(lists), "{rules:?}");
        // Neither another's pool nor another's partition.
        assert_eq!(beat(&mut client, "q:gpu", "p:a")?.0, STATUS_NOPERM);
        assert_eq!(beat(&mut client, "p:gpu", "q:a")?.0, STATUS_NOPERM);
        let other = [("pool", bin("q:gpu"))];
        assert_eq!(typed(&mut client, WORKERS, &other)?.0, STATUS_NOPERM);
    }
    Ok(())
}
