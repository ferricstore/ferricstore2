//! Encoding and decoding peer responses (`wire` format).

use std::io;

use openraft::raft::{AppendError, SnapshotResponse, VoteResponse};
use wf_ports::consensus::reserves::Left;

use super::reader::Reader;
use super::transfer;
use super::{
    Held, Leader, Response, invalid, put_bytes, put_log_id, put_snapshot, put_u64, put_vote,
};

/// A response as bytes.
///
/// # Errors
/// A failure text too long for the format.
#[cfg(test)]
pub(crate) fn encode_response(response: &Response) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_response_into(response, &mut out)?;
    Ok(out)
}

/// Encodes `response` into a reusable `out` buffer.
///
/// # Errors
/// A failure text too long for the format.
pub(crate) fn encode_response_into(response: &Response, out: &mut Vec<u8>) -> io::Result<()> {
    out.clear();
    match response {
        Response::Append(Ok(matched)) => {
            out.push(0);
            put_log_id(out, matched.as_ref());
        }
        Response::Append(Err(AppendError::Conflict { log_id, .. })) => {
            out.push(1);
            put_log_id(out, Some(log_id));
        }
        Response::Append(Err(AppendError::HigherVote(vote))) => {
            out.push(2);
            put_vote(out, vote);
        }
        Response::Vote(vote) => {
            out.push(3);
            put_vote(out, &vote.vote);
            out.push(u8::from(vote.vote_granted));
            put_log_id(out, vote.last_log_id.as_ref());
        }
        Response::Failed(text) => {
            out.push(4);
            put_bytes(out, text.as_bytes())?;
        }
        Response::Snapshot(taken) => {
            out.push(5);
            put_vote(out, &taken.vote);
        }
        Response::Status(held) => {
            out.push(6);
            match held.last_log {
                None => out.push(0),
                Some(index) => {
                    out.push(1);
                    put_u64(out, index);
                }
            }
            put_u64(out, held.vote.term);
            put_u64(out, held.vote.member);
            out.push(u8::from(held.voter));
        }
        Response::Newest(newest) => {
            out.push(7);
            out.push(u8::from(newest.is_some()));
            if let Some((meta, length)) = newest {
                put_snapshot(out, meta, *length)?;
            }
        }
        Response::ReadIndex(index) => {
            out.push(8);
            put_u64(out, *index);
        }
        Response::Changed => out.push(9),
        Response::Transferred(transferred) => {
            out.push(10);
            transfer::put_response(out, transferred);
        }
        Response::Level(level) => {
            out.push(11);
            out.extend_from_slice(&level.to_be_bytes());
        }
        Response::Left(left) => {
            let takes = [left.small, left.large, left.room.is_some()].map(u8::from);
            out.extend_from_slice(&[12, left.memory, left.disk]);
            out.extend_from_slice(&takes);
            if let Some(room) = left.room {
                put_u64(out, room);
            }
        }
        Response::Told(answer) => {
            out.push(13);
            put_bytes(out, answer)?;
        }
    }
    Ok(())
}

/// A response from its bytes.
///
/// # Errors
/// Bytes no member wrote.
pub(crate) fn decode_response(bytes: &[u8]) -> io::Result<Response> {
    let mut reader = Reader(bytes);
    let response = match reader.u8()? {
        0 => Response::Append(Ok(reader.log_id()?)),
        1 => Response::Append(Err(AppendError::Conflict {
            log_id: reader.log_id()?.ok_or_else(invalid)?,
            hint: None,
        })),
        2 => Response::Append(Err(AppendError::HigherVote(reader.vote()?))),
        3 => {
            let vote = reader.vote()?;
            let granted = reader.u8()? == 1;
            Response::Vote(VoteResponse::new(vote, reader.log_id()?, granted))
        }
        4 => Response::Failed(String::from_utf8_lossy(reader.bytes()?).into_owned()),
        5 => Response::Snapshot(SnapshotResponse::new(reader.vote()?)),
        6 => {
            let last_log = match reader.u8()? {
                0 => None,
                1 => Some(reader.u64()?),
                _ => return Err(invalid()),
            };
            let vote = Leader {
                term: reader.u64()?,
                member: reader.u64()?,
            };
            let voter = match reader.u8()? {
                0 => false,
                1 => true,
                _ => return Err(invalid()),
            };
            Response::Status(Held {
                last_log,
                vote,
                voter,
            })
        }
        7 => Response::Newest(match reader.u8()? {
            0 => None,
            1 => Some(reader.snapshot()?),
            _ => return Err(invalid()),
        }),
        8 => Response::ReadIndex(reader.u64()?),
        9 => Response::Changed,
        10 => Response::Transferred(transfer::read_response(&mut reader)?),
        11 => Response::Level(reader.u16()?),
        12 => {
            let (memory, disk) = (reader.u8()?, reader.u8()?);
            let (small, large) = (reader.flag()?, reader.flag()?);
            let room = reader.flag()?.then(|| reader.u64()).transpose()?;
            Response::Left(Left {
                memory,
                disk,
                small,
                large,
                room,
            })
        }
        13 => Response::Told(reader.bytes()?.to_vec()),
        _ => return Err(invalid()),
    };
    reader.done(response)
}
