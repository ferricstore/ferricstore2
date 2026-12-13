//! Direct wire encoder for typed `PIPELINE` (`0x000E`) replies (ADR-014, Wave 10B):
//! writes the reply list and each `[status, value]` pair or `{lane_id, opcode,
//! request_id, status, value}` map straight into the output frame buffer without
//! allocating wrapper `Term::Map` / `Term::List` nodes.

use std::sync::{Arc, OnceLock};

use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;

use crate::codec::{put_bin, put_len};

use super::{ReplyTooLong, STATUS_OK};

/// Pre-encoded or `Term` value for one `PIPELINE` command reply, allowing
/// `FLOW.GET` items to embed their encoded FSNP typed-map bytes directly
/// without constructing intermediate `Term::Map` trees.
#[derive(Clone, Debug)]
pub(crate) enum PipelineValue {
    Term(Term),
    Encoded(Arc<[u8]>),
    Nil,
}

impl PipelineValue {
    fn encoded_len(&self) -> usize {
        match self {
            Self::Term(term) => term.encoded_len(),
            Self::Encoded(bytes) => bytes.len(),
            Self::Nil => 1,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
        match self {
            Self::Term(term) => term.encode(out).ok_or(ReplyTooLong),
            Self::Encoded(bytes) => {
                out.extend_from_slice(bytes);
                Ok(())
            }
            Self::Nil => {
                out.push(0);
                Ok(())
            }
        }
    }
}

/// Wire metadata echoed per item in map-mode `PIPELINE` replies.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PipelineMeta {
    pub(crate) lane_id: i64,
    pub(crate) opcode: u16,
    pub(crate) request_id: i64,
}

/// Fast-path pre-encoded `["ok", "OK"]` pair (`Term::List([Bin("ok"), Bin("OK")])`).
const PAIR_OK_OK: [u8; 19] = [
    5, 0, 0, 0, 2, // List(2)
    4, 0, 0, 0, 2, b'o', b'k', // Bin("ok")
    4, 0, 0, 0, 2, b'O', b'K', // Bin("OK")
];

/// Pre-encoded `[status, ...]` prefix for `["ok", <value>]` pairs.
const PAIR_OK_PREFIX: [u8; 12] = [
    5, 0, 0, 0, 2, // List(2)
    4, 0, 0, 0, 2, b'o', b'k', // Bin("ok")
];

fn put_map_int(key: &[u8], value: i64, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(3);
    out.extend_from_slice(&value.to_be_bytes());
    Ok(())
}

fn put_map_bin(key: &[u8], value: &[u8], out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(4);
    put_bin(value, out)?;
    Ok(())
}

fn refused_status_and_term(error: &ServiceError) -> (&'static [u8], Term) {
    let text = |err: &ServiceError| Term::Bin(err.to_string().into_bytes());
    match error {
        ServiceError::Query(failure) => (b"bad_request", failure.payload()),
        ServiceError::Governance(denial) => (b"error", denial.payload()),
        ServiceError::BadRequest(message) => {
            (b"bad_request", Term::Bin(message.as_bytes().to_vec()))
        }
        ServiceError::Busy => (b"busy", text(error)),
        ServiceError::NoAuth(message) => (b"auth", Term::Bin(message.as_bytes().to_vec())),
        ServiceError::NoPerm(message) => (b"noperm", Term::Bin(message.as_bytes().to_vec())),
        ServiceError::Reroute => (b"reroute", text(error)),
        other => (b"error", text(other)),
    }
}

fn encode_pair(
    outcome: &Result<PipelineValue, ServiceError>,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    match outcome {
        Ok(PipelineValue::Term(Term::Bin(bytes))) if bytes.as_slice() == b"OK" => {
            out.extend_from_slice(&PAIR_OK_OK);
            Ok(())
        }
        Ok(value) => {
            out.extend_from_slice(&PAIR_OK_PREFIX);
            value.encode(out)
        }
        Err(error) => {
            let (status, value) = refused_status_and_term(error);
            out.push(5);
            put_len(2, out)?;
            out.push(4);
            put_bin(status, out)?;
            value.encode(out).ok_or(ReplyTooLong)
        }
    }
}

fn encode_map_item(
    meta: PipelineMeta,
    outcome: &Result<PipelineValue, ServiceError>,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    out.push(6);
    put_len(5, out)?;
    put_map_int(b"lane_id", meta.lane_id, out)?;
    put_map_int(b"opcode", i64::from(meta.opcode), out)?;
    put_map_int(b"request_id", meta.request_id, out)?;
    match outcome {
        Ok(value) => {
            put_map_bin(b"status", b"ok", out)?;
            put_bin(b"value", out)?;
            value.encode(out)
        }
        Err(error) => {
            let (status, value) = refused_status_and_term(error);
            put_map_bin(b"status", status, out)?;
            put_bin(b"value", out)?;
            value.encode(out).ok_or(ReplyTooLong)
        }
    }
}

/// Estimates encoded reply size for a `PIPELINE` response.
pub(crate) fn pipeline_encoded_cap(
    outcomes: &[OnceLock<Result<PipelineValue, ServiceError>>],
    pairs: bool,
) -> usize {
    let shell: usize = if pairs { 20 } else { 112 };
    let mut cap = 7_usize;
    for slot in outcomes {
        let val_len = match slot.get() {
            Some(Ok(value)) => value.encoded_len(),
            Some(Err(_)) | None => 64,
        };
        cap = cap.saturating_add(shell.saturating_add(val_len));
    }
    cap
}

/// Encodes a `PIPELINE` response body directly into `out` without allocating
/// wrapper `Term::Map` / `Term::List` shells. When `pairs` is `true`, `meta`
/// may be empty.
pub(crate) fn pipeline_outcomes_into(
    meta: &[PipelineMeta],
    outcomes: &[OnceLock<Result<PipelineValue, ServiceError>>],
    pairs: bool,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(5);
    let unavailable = Err(ServiceError::Unavailable);
    if pairs {
        put_len(outcomes.len(), out)?;
        for slot in outcomes {
            let outcome = slot.get().unwrap_or(&unavailable);
            encode_pair(outcome, out)?;
        }
        return Ok(());
    }
    put_len(meta.len(), out)?;
    for (&command, slot) in meta.iter().zip(outcomes) {
        let outcome = slot.get().unwrap_or(&unavailable);
        encode_map_item(command, outcome, out)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, OnceLock};

    use wf_application::commands::flow::{self, Term};
    use wf_application::commands::queue::ServiceError;

    use super::{PipelineMeta, PipelineValue, pipeline_outcomes_into};
    use crate::response;

    fn reference_item(
        meta: PipelineMeta,
        outcome: Result<Term, ServiceError>,
        pairs: bool,
    ) -> Term {
        let (status, value) = match outcome {
            Ok(value) => ("ok", value),
            Err(error) => {
                let text = |e: &ServiceError| Term::Bin(e.to_string().into_bytes());
                match error {
                    ServiceError::Query(f) => ("bad_request", f.payload()),
                    ServiceError::Governance(d) => ("error", d.payload()),
                    ServiceError::BadRequest(m) => ("bad_request", Term::Bin(m.into_bytes())),
                    ServiceError::Busy => ("busy", text(&error)),
                    ServiceError::NoAuth(m) => ("auth", Term::Bin(m.into_bytes())),
                    ServiceError::NoPerm(m) => ("noperm", Term::Bin(m.into_bytes())),
                    ServiceError::Reroute => ("reroute", text(&error)),
                    other => ("error", text(&other)),
                }
            }
        };
        if pairs {
            return Term::List(vec![Term::text(status), value]);
        }
        flow::term::map(vec![
            ("lane_id", Term::Int(meta.lane_id)),
            ("opcode", Term::Int(i64::from(meta.opcode))),
            ("request_id", Term::Int(meta.request_id)),
            ("status", Term::text(status)),
            ("value", value),
        ])
    }

    #[test]
    fn direct_pipeline_encoding_is_byte_identical_to_term_encoding() -> Result<(), String> {
        let sample_map = flow::term::map(vec![("id", Term::text("f1")), ("fence", Term::Int(2))]);
        let mut encoded_map = Vec::new();
        sample_map.encode(&mut encoded_map).ok_or("encode sample")?;
        let meta = [
            PipelineMeta {
                lane_id: 0,
                opcode: 0x0201,
                request_id: 1,
            },
            PipelineMeta {
                lane_id: 2,
                opcode: 0x0003,
                request_id: 2,
            },
            PipelineMeta {
                lane_id: 3,
                opcode: 0x0209,
                request_id: 3,
            },
            PipelineMeta {
                lane_id: 4,
                opcode: 0x0201,
                request_id: 4,
            },
            PipelineMeta {
                lane_id: 5,
                opcode: 0x0201,
                request_id: 5,
            },
            PipelineMeta {
                lane_id: 6,
                opcode: 0x0202,
                request_id: 6,
            },
            PipelineMeta {
                lane_id: 7,
                opcode: 0x0202,
                request_id: 7,
            },
        ];
        let term_outcomes = vec![
            Some(Ok(Term::text("OK"))),
            Some(Ok(Term::text("PONG"))),
            Some(Err(ServiceError::BadRequest("bad".to_owned()))),
            Some(Err(ServiceError::Busy)),
            Some(Err(ServiceError::NoPerm("denied".to_owned()))),
            Some(Ok(sample_map)),
            Some(Ok(Term::Nil)),
        ];
        let outcomes: Vec<OnceLock<Result<PipelineValue, ServiceError>>> = [
            Ok(PipelineValue::Term(Term::text("OK"))),
            Ok(PipelineValue::Term(Term::text("PONG"))),
            Err(ServiceError::BadRequest("bad".to_owned())),
            Err(ServiceError::Busy),
            Err(ServiceError::NoPerm("denied".to_owned())),
            Ok(PipelineValue::Encoded(Arc::from(encoded_map))),
            Ok(PipelineValue::Nil),
        ]
        .into_iter()
        .map(|item| {
            let cell = OnceLock::new();
            let _set = cell.set(item);
            cell
        })
        .collect();

        for pairs in [false, true] {
            let mut direct = Vec::new();
            let meta_slice = if pairs { &[][..] } else { &meta[..] };
            pipeline_outcomes_into(meta_slice, &outcomes, pairs, &mut direct)
                .map_err(|e| e.to_string())?;
            let items: Vec<Term> = meta
                .iter()
                .zip(term_outcomes.clone())
                .map(|(&m, o)| {
                    reference_item(m, o.unwrap_or(Err(ServiceError::Unavailable)), pairs)
                })
                .collect();
            let expected = response::term(&Term::List(items)).map_err(|e| e.to_string())?;
            assert_eq!(direct, expected, "mismatch for pairs={pairs}");
        }
        Ok(())
    }
}
