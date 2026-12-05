//! A leader's request to hand leadership on, and its answer (ADR-034):
//! kind `10`. The request is the leader's vote, the member to take over
//! and the last log id it must hold. The answer is `10` and `0` when it was
//! taken; `1` and the expected and actual votes when the member saw
//! another vote; `2` and the expected and actual last log ids when its log
//! was not yet flushed that far.

use std::io;

use openraft::raft::{TransferLeaderError, TransferLeaderRequest, TransferLeaderResponse};

use super::super::Config;
use super::reader::Reader;
use super::{invalid, put_log_id, put_u64, put_vote};

pub(super) fn put_request(out: &mut Vec<u8>, request: &TransferLeaderRequest<Config>) {
    put_vote(out, request.from_leader());
    put_u64(out, *request.to_node_id());
    put_log_id(out, request.last_log_id());
}

pub(super) fn read_request(reader: &mut Reader<'_>) -> io::Result<TransferLeaderRequest<Config>> {
    let from = reader.vote()?;
    let to = reader.u64()?;
    Ok(TransferLeaderRequest::new(from, to, reader.log_id()?))
}

pub(super) fn put_response(out: &mut Vec<u8>, response: &TransferLeaderResponse<Config>) {
    match response {
        Ok(()) => out.push(0),
        Err(TransferLeaderError::VoteChanged { expected, actual }) => {
            out.push(1);
            put_vote(out, expected);
            put_vote(out, actual);
        }
        Err(TransferLeaderError::LogNotFlushed { expected, actual }) => {
            out.push(2);
            put_log_id(out, expected.as_ref());
            put_log_id(out, actual.as_ref());
        }
    }
}

pub(super) fn read_response(reader: &mut Reader<'_>) -> io::Result<TransferLeaderResponse<Config>> {
    Ok(match reader.u8()? {
        0 => Ok(()),
        1 => Err(TransferLeaderError::VoteChanged {
            expected: reader.vote()?,
            actual: reader.vote()?,
        }),
        2 => Err(TransferLeaderError::LogNotFlushed {
            expected: reader.log_id()?,
            actual: reader.log_id()?,
        }),
        _ => return Err(invalid()),
    })
}
