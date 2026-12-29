//! A caller limited to some keys sends its rights along with a read that
//! only the node can check (ADR-062), whichever way the read arrives, and
//! one who may read everything does not.

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;

use super::super::pipeline_rules::{command, pipeline};
use super::super::typed::{Typed, bin, encode, map};
use super::super::{Client, TestResult};
use super::keys::burst;
use super::{COMMAND_EXEC, Guarded, auth, exec, serving};

const GET: u16 = 0x0202;
const VALUE_MGET: u16 = 0x020C;
const PIPELINE: u16 = 0x000E;

/// A way to send a read: what it is, how many reads it has, its opcode,
/// flags and body.
type Way = (&'static str, usize, u16, u8, Vec<u8>);

fn ways() -> TestResult<Vec<Way>> {
    let get = || map(&[("id", bin("f1")), ("partition_key", bin("p:1"))]);
    let refs = || map(&[("refs", Typed::List(vec![bin("f:{fa:1}:v:p:f1:1")]))]);
    let mut compact = vec![0x9D];
    compact.extend_from_slice(&i64::MIN.to_be_bytes());
    compact.extend_from_slice(&1_u32.to_be_bytes());
    compact.extend_from_slice(&17_u32.to_be_bytes());
    compact.extend_from_slice(b"f:{fa:1}:v:p:f1:1");
    let both = vec![
        command(i64::from(GET), 1, get()),
        command(i64::from(VALUE_MGET), 2, refs()),
    ];
    let text = exec("FLOW.GET", &["f1", "PARTITION", "p:1"])?;
    Ok(vec![
        ("a typed get", 1, GET, 0, encode(&get())?),
        ("a get as text", 1, COMMAND_EXEC, 0, text),
        ("typed references", 1, VALUE_MGET, 0, encode(&refs())?),
        ("compact ones", 1, VALUE_MGET, FLAG_CUSTOM_PAYLOAD, compact),
        ("a pipeline", 2, PIPELINE, 0, pipeline(None, both)?),
    ])
}

#[test]
fn a_limited_caller_sends_its_rights_with_every_read() -> TestResult {
    for (rules, limited) in [(["resetkeys", "~p:*"], true), (["resetkeys", "~*"], false)] {
        let guarded = Guarded::new()?;
        guarded.alice(&rules)?;
        let (running, guarded) = serving(guarded)?;
        let mut client = Client::connect(&running)?;
        assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
        for (way, reads, opcode, flags, body) in ways()? {
            let _answer = client.call(opcode, 0, flags, &body)?;
            assert_eq!(guarded.reads(), vec![limited; reads], "{way}, {rules:?}");
        }
        // Several in one write are run together.
        let get = encode(&map(&[("id", bin("f1")), ("partition_key", bin("p:1"))]))?;
        burst(&mut client, &vec![(GET, get); 4])?;
        assert_eq!(guarded.reads(), vec![limited; 4], "a burst, {rules:?}");
    }
    Ok(())
}
