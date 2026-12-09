//! Key-value commands on a connection (ADR-036): the native opcodes read
//! their typed-map bodies, `MGET` and `MSET` the SDK's compact ones too,
//! `COMMAND_EXEC` reads them as text, and a pipeline runs them as they run
//! alone. The scripted service answers how each command was read.

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;
use wf_application::commands::flow::Term;
use wf_application::commands::kv::{KvCommand, native, text};

use super::pipeline_rules::{command, items, pipeline};
use super::typed::{Typed, at, bin, encode, map, reply};
use super::{Client, TestResult, start};

const COMMAND_EXEC: u16 = 0x0100;
const GET: u16 = 0x0101;
const SET: u16 = 0x0102;
const DEL: u16 = 0x0103;
const MGET: u16 = 0x0104;
const MSET: u16 = 0x0105;
const CAS: u16 = 0x0106;
const PIPELINE: u16 = 0x000E;
const STATUS_ERROR: u16 = 1;
const STATUS_BAD_REQUEST: u16 = 6;

fn read(command: &KvCommand) -> Typed {
    Typed::Bin(format!("{command:?}").into_bytes())
}

fn term(text: &str) -> Term {
    Term::Bin(text.as_bytes().to_vec())
}

/// The term the application reads for a typed body.
fn as_term(value: &Typed) -> Term {
    match value {
        Typed::Nil => Term::Nil,
        Typed::Bool(flag) => Term::Bool(*flag),
        Typed::Int(number) => Term::Int(*number),
        Typed::Bin(bytes) => Term::Bin(bytes.clone()),
        Typed::List(items) => Term::List(items.iter().map(as_term).collect()),
        Typed::Map(entries) => Term::Map(
            entries
                .iter()
                .map(|(key, value)| (key.as_bytes().to_vec(), as_term(value)))
                .collect(),
        ),
    }
}

fn fields(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn call(client: &mut Client, opcode: u16, flags: u8, body: &[u8]) -> TestResult<(u16, Typed)> {
    reply(&client.call(opcode, 1, flags, body)?.body)
}

fn exec(words: &[&str]) -> TestResult<Vec<u8>> {
    let (name, args) = words.split_first().ok_or("a command")?;
    encode(&map(&[
        ("command", bin(name)),
        (
            "args",
            Typed::List(args.iter().map(|arg| bin(arg)).collect()),
        ),
    ]))
}

fn compact(mode: u8, items: &[&str]) -> TestResult<Vec<u8>> {
    let count = if mode == 1 {
        items.len() / 2
    } else {
        items.len()
    };
    let mut out = vec![0x94, mode];
    out.extend_from_slice(&u32::try_from(count)?.to_be_bytes());
    for item in items {
        out.extend_from_slice(&u32::try_from(item.len())?.to_be_bytes());
        out.extend_from_slice(item.as_bytes());
    }
    Ok(out)
}

#[test]
fn native_opcodes_read_their_typed_bodies() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let pairs = Typed::List(vec![Typed::List(vec![bin("a"), bin("1")])]);
    let cases = [
        (GET, "GET", map(&[("key", bin("k"))])),
        (
            SET,
            "SET",
            map(&[
                ("key", bin("k")),
                ("value", bin("v")),
                ("nx", Typed::Bool(true)),
            ]),
        ),
        (
            DEL,
            "DEL",
            map(&[("keys", Typed::List(vec![bin("a"), bin("b")]))]),
        ),
        (MSET, "MSET", map(&[("pairs", pairs)])),
        (
            CAS,
            "CAS",
            map(&[
                ("key", bin("k")),
                ("expected", bin("1")),
                ("value", bin("2")),
            ]),
        ),
    ];
    for (opcode, name, body) in cases {
        let answer = call(&mut client, opcode, 0, &encode(&body)?)?;
        let expected = native::parse(name, &as_term(&body))?;
        assert_eq!(answer, (0, read(&expected)), "{name}");
    }
    // A malformed field is a bad request, as in Elixir.
    let (status, refused) = call(
        &mut client,
        GET,
        0,
        &encode(&map(&[("key", Typed::Int(1))]))?,
    )?;
    assert_eq!(status, STATUS_BAD_REQUEST);
    assert_eq!(
        at(&refused, &["message"])?,
        &bin("ERR native field key must be binary")
    );
    Ok(())
}

#[test]
fn compact_mget_and_mset_read_the_sdk_s_bodies() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let keys = call(
        &mut client,
        MGET,
        FLAG_CUSTOM_PAYLOAD,
        &compact(2, &["a", "b"])?,
    )?;
    assert_eq!(
        keys,
        (
            0,
            read(&KvCommand::MGet {
                keys: vec![b"a".to_vec(), b"b".to_vec()],
                native: true,
            })
        )
    );
    let pairs = call(
        &mut client,
        MSET,
        FLAG_CUSTOM_PAYLOAD,
        &compact(1, &["a", "1", "b", "2"])?,
    )?;
    let expected = native::parse(
        "MSET",
        &fields(&[(
            "pairs",
            Term::List(vec![
                Term::List(vec![term("a"), term("1")]),
                Term::List(vec![term("b"), term("2")]),
            ]),
        )]),
    )?;
    assert_eq!(pairs, (0, read(&expected)));
    let (status, refused) = call(
        &mut client,
        MGET,
        FLAG_CUSTOM_PAYLOAD,
        &compact(1, &["a", "1"])?,
    )?;
    assert_eq!(status, STATUS_ERROR);
    assert_eq!(
        at(&refused, &["message"])?,
        &bin("ERR native compact MGET payload is invalid")
    );
    Ok(())
}

#[test]
fn command_exec_reads_key_value_text() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    for words in [
        &["SET", "k", "v", "EX", "10"][..],
        &["set", "k", "v"],
        &["INCRBY", "n", "5"],
        &["mget", "a", "b"],
        &["GETEX", "k", "PERSIST"],
    ] {
        let args: Vec<Term> = words.iter().skip(1).map(|word| term(word)).collect();
        let upper = words.first().ok_or("a name")?.to_ascii_uppercase();
        let expected = read(&text::parse(&upper, &args)?);
        assert_eq!(
            call(&mut client, COMMAND_EXEC, 0, &exec(words)?)?,
            (0, expected),
            "{words:?}"
        );
    }
    let (status, refused) = call(&mut client, COMMAND_EXEC, 0, &exec(&["INCR"])?)?;
    assert_eq!(status, STATUS_ERROR);
    assert_eq!(
        at(&refused, &["message"])?,
        &bin("ERR wrong number of arguments for 'incr' command")
    );
    // Commands of later phases stay refused by name.
    let (status, refused) = call(&mut client, COMMAND_EXEC, 0, &exec(&["KEYS", "*"])?)?;
    assert_eq!(status, STATUS_ERROR);
    assert_eq!(
        at(&refused, &["message"])?,
        &bin("ERR command KEYS is not supported by this server")
    );
    Ok(())
}

#[test]
fn a_pipeline_runs_key_value_opcodes_as_they_run_alone() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let frame = pipeline(
        None,
        vec![
            command(i64::from(GET), 1, map(&[("key", bin("k"))])),
            command(i64::from(GET), 2, map(&[("key", Typed::Int(1))])),
        ],
    )?;
    let answers = items(&client.call(PIPELINE, 1, 0, &frame)?.body)?;
    let get = KvCommand::Get {
        key: b"k".to_vec(),
        native: true,
    };
    assert_eq!(
        answers,
        [
            (bin("ok"), read(&get)),
            (
                bin("bad_request"),
                bin("ERR native field key must be binary")
            ),
        ]
    );
    Ok(())
}
