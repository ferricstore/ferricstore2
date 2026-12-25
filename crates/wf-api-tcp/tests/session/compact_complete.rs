//! The SDK's compact `FLOW.COMPLETE_MANY`: a batch that is not independent goes
//! together, whichever way it reaches the server (ADR-014): the whole batch in one
//! named partition, else the Flows of each partition.

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;
use wf_api_tcp::response::{self, ItemOutcome, STATUS_ERROR};
use wf_application::commands::flow::Term;

use super::handshake::negotiate;
use super::{Client, TestResult, start};

const COMPLETE_MANY: u16 = 0x0210;

/// Independence markers as the SDK writes them: not given, no, yes.
const DEFAULT: u8 = 0;
const TOGETHER: u8 = 1;
const INDEPENDENT: u8 = 2;

fn binary(out: &mut Vec<u8>, bytes: &[u8]) -> TestResult {
    out.extend(u32::try_from(bytes.len())?.to_be_bytes());
    out.extend(bytes);
    Ok(())
}

fn optional(out: &mut Vec<u8>, bytes: Option<&str>) -> TestResult {
    if let Some(bytes) = bytes {
        return binary(out, bytes.as_bytes());
    }
    out.extend(u32::MAX.to_be_bytes());
    Ok(())
}

/// Completes `ids`, in the batch's partition or each in partition `own`.
fn body(partition: Option<&str>, independent: u8, ids: &[&str]) -> TestResult<Vec<u8>> {
    let mut out = vec![0x92];
    optional(&mut out, partition)?;
    out.extend(1_000_i64.to_be_bytes());
    out.push(independent);
    out.extend(u32::try_from(ids.len())?.to_be_bytes());
    for id in ids {
        binary(&mut out, id.as_bytes())?;
        optional(&mut out, partition.is_none().then_some("own"))?;
        binary(&mut out, b"w:1:1")?;
        out.extend(1_i64.to_be_bytes());
    }
    Ok(out)
}

#[test]
fn one_stale_flow_refuses_a_batch_that_goes_together() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;
    for together in [DEFAULT, TOGETHER] {
        let refused = client.call(
            COMPLETE_MANY,
            1,
            FLAG_CUSTOM_PAYLOAD,
            &body(Some("p"), together, &["a", "stale1"])?,
        )?;
        assert_eq!(
            refused.body,
            response::error(STATUS_ERROR, "ERR stale flow lease")?
        );
    }
    Ok(())
}

#[test]
fn independent_batches_decide_each_flow() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;
    let each = [ItemOutcome::Ok, ItemOutcome::Error("ERR stale flow lease")];
    for partition in [Some("p"), None] {
        let partial = client.call(
            COMPLETE_MANY,
            1,
            FLAG_CUSTOM_PAYLOAD,
            &body(partition, INDEPENDENT, &["a", "stale1"])?,
        )?;
        assert_eq!(partial.body, response::item_outcomes(&each)?);
    }
    Ok(())
}

/// The general command groups them by partition; the fast path decides each.
#[test]
fn flows_of_several_partitions_go_to_the_general_command() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;
    // The general command of the test's service names the Flows.
    let general = response::term(&Term::List(vec![Term::text("a"), Term::text("b")]))?;
    for together in [DEFAULT, TOGETHER] {
        let answer = client.call(
            COMPLETE_MANY,
            1,
            FLAG_CUSTOM_PAYLOAD,
            &body(None, together, &["a", "b"])?,
        )?;
        assert_eq!(answer.body, general);
    }
    Ok(())
}

#[test]
fn batches_sent_at_once_are_answered_in_order() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;
    let mut sent = Vec::new();
    for (independent, id) in [(INDEPENDENT, "a"), (TOGETHER, "stale1"), (INDEPENDENT, "b")] {
        let body = body(Some("p"), independent, &[id])?;
        sent.push(client.send(COMPLETE_MANY, 1, FLAG_CUSTOM_PAYLOAD, &body)?);
    }
    let ok = response::compact_ok_list(1)?;
    let stale = response::error(STATUS_ERROR, "ERR stale flow lease")?;
    for (id, expected) in sent.into_iter().zip([&ok, &stale, &ok]) {
        let answer = client.receive()?;
        assert_eq!((answer.request_id, &answer.body), (id, expected));
    }
    Ok(())
}
