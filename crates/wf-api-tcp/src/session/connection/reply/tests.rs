use std::mem::size_of;
use std::sync::Arc;

use tokio::sync::mpsc::unbounded_channel;
use wf_application::commands::flow::Term;
use wf_application::commands::queue::PackedClaimedFlows;

use crate::frame::{FLAG_CUSTOM_PAYLOAD, HEADER_LEN, Header};
use crate::request::ClaimShape;
use crate::response;

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::{Connections, InFlight, generic};
use super::{INLINE_BODY_CAP, Outgoing, ReplyFrame, ReplyTo};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn make_reply(
    outgoing: &tokio::sync::mpsc::UnboundedSender<Outgoing>,
    budget: &Arc<ConnBudget>,
) -> TestResult<ReplyTo> {
    let permits = budget.try_admit(16).ok_or("admit failed")?;
    Ok(ReplyTo {
        outgoing: outgoing.clone(),
        header: Header {
            flags: 0,
            lane: 0,
            opcode: 0x0201,
            request_id: 7,
            body_len: 0,
        },
        order: 0,
        permits,
    })
}

fn reference_frame(
    header: &Header,
    flags: u8,
    encode: impl FnOnce(&mut Vec<u8>) -> Result<(), response::ReplyTooLong>,
) -> TestResult<Vec<u8>> {
    let mut body = Vec::new();
    encode(&mut body).map_err(|_| "encode failed")?;
    let mut out = Vec::new();
    header
        .encode_response(flags, &body, &mut out)
        .map_err(|_| "frame encode failed")?;
    Ok(out)
}

#[test]
fn reply_frame_inline_stays_compact_and_matches_reference_encoders() -> TestResult {
    assert!(
        size_of::<ReplyFrame>() <= 64,
        "ReplyFrame = {}",
        size_of::<ReplyFrame>()
    );
    let guards = Connections::default();
    let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
    let (tx, mut rx) = unbounded_channel();

    // `send_ok_text(b"OK")` stays inline and matches `ok_text_into`.
    let r = make_reply(&tx, &budget)?;
    let header = r.header;
    r.send_ok_text(b"OK");
    let out = rx.try_recv()?;
    assert!(matches!(out.frame, ReplyFrame::Inline { .. }));
    assert_eq!(
        out.frame.as_slice(),
        reference_frame(&header, 0, |buf| response::ok_text_into(b"OK", buf))?.as_slice()
    );

    // `send_compact_ok_list(42)` stays inline and matches `compact_ok_list_into`.
    make_reply(&tx, &budget)?.send_compact_ok_list(42);
    let out = rx.try_recv()?;
    assert!(matches!(out.frame, ReplyFrame::Inline { .. }));
    assert_eq!(
        out.frame.as_slice(),
        reference_frame(&header, FLAG_CUSTOM_PAYLOAD, |buf| {
            response::compact_ok_list_into(42, buf)
        })?
        .as_slice()
    );

    // Empty compact & typed claims stay inline and match `*_claim_packed_into`.
    let empty = PackedClaimedFlows::default();
    for (compact, flags) in [(true, FLAG_CUSTOM_PAYLOAD), (false, 0_u8)] {
        make_reply(&tx, &budget)?.send_empty_claim(compact);
        let out = rx.try_recv()?;
        assert!(matches!(out.frame, ReplyFrame::Inline { .. }));
        let expected = reference_frame(&header, flags, |buf| {
            if compact {
                response::compact_claim_packed_into(&empty, ClaimShape::Jobs, buf)
            } else {
                response::typed_claim_packed_into(&empty, ClaimShape::Jobs, buf)
            }
        })?;
        assert_eq!(out.frame.as_slice(), expected.as_slice());
    }

    // Small `Term` values (`Nil`, `Bool`, `Int`, `Bin("OK")`, empty `List`) stay inline.
    for term in [
        Term::Nil,
        Term::Bool(true),
        Term::Bool(false),
        Term::Int(123_456_789),
        Term::Bin(b"OK".to_vec()),
        Term::List(Vec::new()),
    ] {
        generic::send(make_reply(&tx, &budget)?, &term);
        let out = rx.try_recv()?;
        assert!(
            matches!(out.frame, ReplyFrame::Inline { .. }),
            "expected inline for {term:?}"
        );
        let expected = reference_frame(&header, 0, |buf| response::term_into(&term, buf))?;
        assert_eq!(out.frame.as_slice(), expected.as_slice());
    }

    // Payloads larger than `INLINE_BODY_CAP` spill cleanly to `ReplyFrame::Heap`.
    let big = vec![b'x'; INLINE_BODY_CAP + 1];
    make_reply(&tx, &budget)?.send(0, &big);
    let out = rx.try_recv()?;
    assert!(matches!(out.frame, ReplyFrame::Heap(_)));
    assert_eq!(out.frame.len(), HEADER_LEN + big.len());
    Ok(())
}
