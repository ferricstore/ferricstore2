use wf_application::commands::flow::{Term, term};

use super::{Batch, Command, Encoding, Wire, read};
use crate::codec::msgpack;
use crate::error::Refusal;

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn json(body: &str) -> Result<Batch, Refusal> {
    read(Wire::Json, body.as_bytes(), 1_000)
}

fn packed(envelope: &Term) -> Result<Batch, Refusal> {
    let mut body = Vec::new();
    msgpack::write(&mut body, envelope).ok_or(Refusal::Internal)?;
    read(Wire::MsgPack, &body, 1_000)
}

fn text(name: &str, args: Vec<Term>) -> Command {
    Command::Text {
        name: name.as_bytes().to_vec(),
        args,
    }
}

#[test]
fn the_content_type_picks_the_wire_form() {
    for (header, wire) in [
        (None, Wire::Json),
        (Some("application/json"), Wire::Json),
        (Some("text/plain"), Wire::Json),
        (
            Some("application/vnd.ferricstore.commands+msgpack"),
            Wire::MsgPack,
        ),
        (
            Some("  Application/VND.FerricStore.Commands+MsgPack ; charset=binary"),
            Wire::MsgPack,
        ),
        (Some("application/msgpack"), Wire::Json),
        (Some(""), Wire::Json),
    ] {
        assert_eq!(Wire::of(header.map(str::as_bytes)), wire, "{header:?}");
    }
    assert_eq!(Wire::Json.content_type(), "application/json; charset=utf-8");
    assert_eq!(
        Wire::MsgPack.content_type(),
        "application/vnd.ferricstore.commands+msgpack"
    );
}

#[test]
fn the_plain_envelope_is_a_list_of_text_commands() {
    assert_eq!(
        json(r#"{"commands":[["ping"],["FLOW.GET","f-1",7,null]]}"#),
        Ok(Batch {
            encoding: Encoding::Plain,
            commands: vec![
                text("PING", Vec::new()),
                text("FLOW.GET", vec![bin("f-1"), Term::Int(7), Term::Nil]),
            ],
        })
    );
    // An encoding the node does not know is the plain one, as Elixir reads it.
    assert_eq!(
        json(r#"{"encoding":"other","commands":[]}"#),
        Ok(Batch {
            encoding: Encoding::Plain,
            commands: Vec::new(),
        })
    );
}

#[test]
fn the_binary_safe_envelope_reads_its_markers() {
    let body = r#"{"encoding":"ferricstore-json-v1","commands":[
        ["FLOW.VALUE.PUT","f-1",{"$ferricstore_bytes":"/wA="}],
        {"command":"flow.create","opcode":513,
         "payload":{"$ferricstore_map":[["id",{"$ferricstore_bytes":"Zi0x"}],["priority",3]]}}
    ]}"#;
    assert_eq!(
        json(body),
        Ok(Batch {
            encoding: Encoding::JsonV1,
            commands: vec![
                text(
                    "FLOW.VALUE.PUT",
                    vec![bin("f-1"), Term::Bin(vec![0xff, 0x00])]
                ),
                Command::Typed {
                    name: "FLOW.CREATE",
                    options: term::map(vec![("id", bin("f-1")), ("priority", Term::Int(3))]),
                },
            ],
        })
    );
}

#[test]
fn the_messagepack_envelope_carries_bytes_as_they_are() {
    let envelope = term::map(vec![
        ("encoding", bin("ferricstore-msgpack-v1")),
        (
            "commands",
            Term::List(vec![
                Term::List(vec![bin("FLOW.VALUE.PUT"), Term::Bin(vec![0xff])]),
                term::map(vec![
                    ("command", bin("COMMAND_EXEC")),
                    ("opcode", Term::Int(0x0100)),
                    (
                        "payload",
                        term::map(vec![
                            ("command", bin("PING")),
                            ("args", Term::List(Vec::new())),
                        ]),
                    ),
                ]),
            ]),
        ),
    ]);
    assert_eq!(
        packed(&envelope),
        Ok(Batch {
            encoding: Encoding::MsgPackV1,
            commands: vec![
                text("FLOW.VALUE.PUT", vec![Term::Bin(vec![0xff])]),
                Command::Typed {
                    name: "COMMAND_EXEC",
                    options: term::map(vec![
                        ("command", bin("PING")),
                        ("args", Term::List(Vec::new())),
                    ]),
                },
            ],
        })
    );
    // The envelope's encoding decides the answer's, whatever the wire form.
    assert_eq!(
        json(r#"{"encoding":"ferricstore-msgpack-v1","commands":[]}"#).map(|batch| batch.encoding),
        Ok(Encoding::MsgPackV1)
    );
}

#[test]
fn a_body_that_is_no_envelope_is_refused_by_its_wire_form() {
    for body in [
        "",
        "not json",
        "[]",
        "\"text\"",
        "7",
        "null",
        "{\"commands\":[1e999]}",
    ] {
        assert_eq!(json(body), Err(Refusal::MalformedJson), "{body:?}");
    }
    for body in [&b""[..], b"\xc1", b"\x90", b"\xa1x", b"\x81\xa1"] {
        assert_eq!(
            read(Wire::MsgPack, body, 1_000),
            Err(Refusal::MalformedMsgPack),
            "{body:02x?}"
        );
    }
    for body in [
        "{}",
        r#"{"commands":"PING"}"#,
        r#"{"commands":{"0":["PING"]}}"#,
        r#"{"encoding":"ferricstore-msgpack-v1","commands":7}"#,
        r#"{"encoding":"ferricstore-json-v1"}"#,
    ] {
        assert_eq!(json(body), Err(Refusal::MalformedEnvelope), "{body}");
    }
    for body in [
        r#"{"encoding":"ferricstore-json-v1","commands":"PING"}"#,
        r#"{"encoding":"ferricstore-json-v1","commands":{"$ferricstore_bytes":"AA=="}}"#,
        r#"{"encoding":"ferricstore-json-v1","commands":[["PING",{"$ferricstore_bytes":"*"}]]}"#,
        r#"{"encoding":"ferricstore-json-v1","commands":[["PING",{"$ferricstore_map":[[1,2]]}]]}"#,
    ] {
        assert_eq!(json(body), Err(Refusal::MalformedBinaryEnvelope), "{body}");
    }
}

#[test]
fn a_malformed_command_is_named_by_its_place() {
    let at = |index| Err(Refusal::MalformedCommand { index });
    for (commands, index) in [
        (r#"[["PING"],[]]"#, 1),
        (r#"[["PING"],["PING"],[7,"x"]]"#, 2),
        (r#"["PING"]"#, 0),
        (r"[null]", 0),
        (r#"[{"command":"PING","opcode":3}]"#, 0),
        (
            r#"[{"command":"PING","opcode":3,"payload":{},"more":1}]"#,
            0,
        ),
        (r#"[{"command":"PING","opcode":4,"payload":{}}]"#, 0),
        (r#"[{"command":"PING","opcode":"3","payload":{}}]"#, 0),
        (r#"[{"command":"PING","opcode":3.0,"payload":{}}]"#, 0),
        (r#"[{"command":"PING","opcode":-3,"payload":{}}]"#, 0),
        (r#"[{"command":"PING","opcode":65539,"payload":{}}]"#, 0),
        (r#"[{"command":"PING","opcode":3,"payload":[]}]"#, 0),
        (r#"[{"command":7,"opcode":3,"payload":{}}]"#, 0),
        (r#"[{"command":"NOPE","opcode":61166,"payload":{}}]"#, 0),
        // The connection's own opcodes name no command.
        (r#"[{"command":"AUTH","opcode":2,"payload":{}}]"#, 0),
        (r#"[{"command":"HELLO","opcode":1,"payload":{}}]"#, 0),
    ] {
        assert_eq!(
            json(&format!(r#"{{"commands":{commands}}}"#)),
            at(index),
            "{commands}"
        );
    }
    // A name that is not text.
    let envelope = term::map(vec![(
        "commands",
        Term::List(vec![Term::List(vec![Term::Bin(vec![0xff, 0xfe])])]),
    )]);
    assert_eq!(packed(&envelope), at(0));
}

#[test]
fn a_command_that_needs_its_own_connection_is_refused_before_any_runs() {
    for name in [
        "AUTH",
        "CLIENT",
        "HELLO",
        "QUIT",
        "SELECT",
        "SUBSCRIBE",
        "UNSUBSCRIBE",
        "PSUBSCRIBE",
        "PUNSUBSCRIBE",
        "MULTI",
        "EXEC",
        "DISCARD",
        "WATCH",
        "UNWATCH",
    ] {
        let lower = name.to_ascii_lowercase();
        assert_eq!(
            json(&format!(r#"{{"commands":[["PING"],["{lower}","x"]]}}"#)),
            Err(Refusal::UnsupportedCommand {
                index: 1,
                command: name.to_owned(),
            })
        );
    }
}

#[test]
fn too_many_commands_are_refused_with_the_limit() {
    let commands = |count: usize| {
        format!(
            r#"{{"commands":[{}]}}"#,
            vec![r#"["PING"]"#; count].join(",")
        )
    };
    assert_eq!(
        read(Wire::Json, commands(3).as_bytes(), 3).map(|batch| batch.commands.len()),
        Ok(3)
    );
    assert_eq!(
        read(Wire::Json, commands(4).as_bytes(), 3),
        Err(Refusal::TooManyCommands { max: 3 })
    );
}

#[test]
fn refusals_come_in_ferricstore_https_order() {
    // A malformed descriptor anywhere comes first, then the count, then
    // the text commands in order.
    let body = r#"{"commands":[["AUTH"],[],["PING"],{"command":"PING"}]}"#;
    assert_eq!(
        read(Wire::Json, body.as_bytes(), 2),
        Err(Refusal::MalformedCommand { index: 3 })
    );
    let body = r#"{"commands":[["AUTH"],[],["PING"]]}"#;
    assert_eq!(
        read(Wire::Json, body.as_bytes(), 2),
        Err(Refusal::TooManyCommands { max: 2 })
    );
    assert_eq!(
        read(Wire::Json, body.as_bytes(), 3),
        Err(Refusal::UnsupportedCommand {
            index: 0,
            command: "AUTH".to_owned()
        })
    );
    let body = r#"{"commands":[[],["AUTH"]]}"#;
    assert_eq!(
        read(Wire::Json, body.as_bytes(), 3),
        Err(Refusal::MalformedCommand { index: 0 })
    );
}

#[test]
fn values_nest_no_deeper_than_on_the_native_port() {
    let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
    // A text argument sits two levels inside its command's option map.
    let arg = |depth| {
        json(&format!(
            r#"{{"commands":[["FLOW.SIGNAL",{}]]}}"#,
            nested(depth)
        ))
    };
    assert!(arg(30).is_ok());
    assert_eq!(arg(31), Err(Refusal::MalformedCommand { index: 0 }));
    // A descriptor's payload is the option map itself.
    let payload = |depth| {
        json(&format!(
            r#"{{"commands":[["PING"],{{"command":"PING","opcode":3,"payload":{{"message":{}}}}}]}}"#,
            nested(depth)
        ))
    };
    assert!(payload(31).is_ok());
    assert_eq!(payload(32), Err(Refusal::MalformedCommand { index: 1 }));
}

/// The most Flows one batch creates, named and given as briefly as may be:
/// a body of the default size (1 MiB) holds them.
#[test]
fn a_batch_of_the_most_small_flows_is_read_in_both_forms() -> Result<(), Refusal> {
    let items: Vec<Term> = (0..100_000)
        .map(|index| Term::List(vec![bin(&format!("o{index:05}")), Term::Nil]))
        .collect();
    let payload = term::map(vec![
        ("type", bin("jobs")),
        ("state", bin("queued")),
        ("items", Term::List(items)),
    ]);
    let command = term::map(vec![
        ("command", bin("FLOW.CREATE_MANY")),
        ("opcode", Term::Int(0x020F)),
        ("payload", payload),
    ]);
    let envelope = term::map(vec![("commands", Term::List(vec![command]))]);
    let mut body = Vec::new();
    msgpack::write(&mut body, &envelope).ok_or(Refusal::Internal)?;
    assert!(body.len() < 1024 * 1024, "{} bytes", body.len());
    let mut text = Vec::new();
    crate::codec::json::plain(&mut text, &envelope).ok_or(Refusal::Internal)?;
    for (wire, body) in [(Wire::Json, &text), (Wire::MsgPack, &body)] {
        assert_eq!(read(wire, body, 1_000)?.commands.len(), 1, "{wire:?}");
    }
    Ok(())
}
