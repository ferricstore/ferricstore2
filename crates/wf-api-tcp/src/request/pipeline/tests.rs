use crate::codec::{Value, decode_term_exact};
use crate::request;

use super::{exec_body_is_flow, pipeline_borrowed, pong_borrowed};

fn encode(value: &Value) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    value
        .encode(&mut out)
        .map_err(|_| "encode failed".to_owned())?;
    Ok(out)
}

#[test]
fn pipeline_borrowed_matches_term_pipeline_decoder() -> Result<(), String> {
    let frame = Value::Map(vec![
        (b"atomicity".to_vec(), Value::Bin(b"none".to_vec())),
        (b"return".to_vec(), Value::Bin(b"pairs".to_vec())),
        (
            b"commands".to_vec(),
            Value::Arr(vec![
                Value::Map(vec![
                    (b"opcode".to_vec(), Value::Int(0x0003)),
                    (b"lane_id".to_vec(), Value::Int(1)),
                    (b"request_id".to_vec(), Value::Int(10)),
                    (
                        b"body".to_vec(),
                        Value::Map(vec![(b"message".to_vec(), Value::Bin(b"hello".to_vec()))]),
                    ),
                ]),
                Value::Map(vec![
                    (b"opcode".to_vec(), Value::Int(0x0100)),
                    (b"request_id".to_vec(), Value::Int(11)),
                    (
                        b"body".to_vec(),
                        Value::Map(vec![(
                            b"command".to_vec(),
                            Value::Bin(b"FLOW.GET".to_vec()),
                        )]),
                    ),
                ]),
                Value::Map(vec![(b"opcode".to_vec(), Value::Int(0x0003))]),
            ]),
        ),
    ]);
    let bytes = encode(&frame)?;
    let borrowed = pipeline_borrowed(&bytes).map_err(|e| e.to_string())?;
    let owned = request::pipeline(&bytes).map_err(|e| e.to_string())?;
    assert_eq!(borrowed.same_shard, owned.same_shard);
    assert_eq!(borrowed.pairs, owned.pairs);
    assert_eq!(borrowed.commands.len(), owned.commands.len());
    for (b, o) in borrowed.commands.iter().zip(&owned.commands) {
        assert_eq!(b.opcode, o.opcode);
        assert_eq!(b.lane_id, o.lane_id);
        assert_eq!(b.request_id, o.request_id);
        let b_term = match b.body {
            Some(slice) => decode_term_exact(slice).map_err(|e| format!("{e:?}"))?,
            None => wf_application::commands::flow::Term::Map(Vec::new()),
        };
        assert_eq!(b_term, o.body);
    }
    assert_eq!(
        pong_borrowed(borrowed.commands[0].body),
        wf_application::commands::flow::Term::text("hello")
    );
    assert!(exec_body_is_flow(borrowed.commands[1].body));
    assert_eq!(
        pong_borrowed(borrowed.commands[2].body),
        wf_application::commands::flow::Term::text("PONG")
    );

    // Error parity for unsupported atomicity, non-map, and missing opcode.
    for bad in [
        Value::Int(7),
        Value::Map(vec![
            (b"atomicity".to_vec(), Value::Bin(b"bogus".to_vec())),
            (b"commands".to_vec(), Value::Arr(Vec::new())),
        ]),
        Value::Map(vec![(
            b"commands".to_vec(),
            Value::Arr(vec![Value::Map(Vec::new())]),
        )]),
    ] {
        let bytes = encode(&bad)?;
        assert_eq!(
            pipeline_borrowed(&bytes).err(),
            request::pipeline(&bytes).err()
        );
    }
    Ok(())
}
