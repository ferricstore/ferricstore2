use std::collections::BTreeSet;
use std::sync::Arc;

use openraft::impls::{Entry, EntryPayload, Membership, Vote};
use openraft::raft::{
    AppendEntriesRequest, AppendError, TransferLeaderError, TransferLeaderRequest, VoteRequest,
    VoteResponse,
};
use openraft::type_config::alias::SnapshotOf;
use openraft::{Snapshot, SnapshotMeta, StoredMembership};
use wf_ports::consensus::log::EntryId;
use wf_ports::consensus::reserves::Left;

mod left;
mod passed;

use super::super::roles::Role;
use super::super::supplies::Need;
use super::super::{Proposal, codec};
use super::{
    AppendWire, Held, Leader, Recipient, Request, Response, decode_request, decode_request_owned,
    decode_response, encode_append, encode_append_wire, encode_request, encode_response, group_id,
    is_nonempty_append,
};

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 2,
        index,
    }
}

/// A snapshot at index 9 of a three-member group, its membership from 4.
fn taken() -> SnapshotOf<super::Config, Vec<u8>> {
    let membership = Membership::new_with_defaults(vec![BTreeSet::from([1, 2, 3])], []);
    Snapshot {
        meta: SnapshotMeta {
            last_log_id: Some(codec::log_id(id(3, 9))),
            last_membership: StoredMembership::new(Some(codec::log_id(id(2, 4))), membership),
        },
        snapshot: b"image".to_vec(),
    }
}

#[test]
fn requests_read_back_as_sent() {
    let membership = Membership::new_with_defaults(
        vec![BTreeSet::from([1, 2, 3])],
        BTreeSet::from([1, 2, 3, 4]),
    );
    let append = AppendEntriesRequest {
        vote: Vote::new_committed(3, 2),
        prev_log_id: Some(codec::log_id(id(2, 4))),
        entries: vec![
            Entry {
                log_id: codec::log_id(id(3, 5)),
                payload: EntryPayload::Blank,
            },
            Entry {
                log_id: codec::log_id(id(3, 6)),
                payload: EntryPayload::Normal(Proposal::new(b"round")),
            },
            Entry {
                log_id: codec::log_id(id(3, 7)),
                payload: EntryPayload::Membership(membership),
            },
        ],
        leader_commit: None,
    };
    let vote = VoteRequest::new(Vote::new(4, 1), Some(codec::log_id(id(3, 7))));
    for request in [
        Request::Append(append),
        Request::Vote(vote.clone()),
        Request::PreVote(vote),
        Request::Snapshot(Vote::new_committed(3, 2), taken().meta, 5),
        Request::Newest {
            after: 4,
            upto: 9,
            held: vec![3, 8],
        },
        Request::ReadIndex,
        Request::Change(3, Role::Voter),
        Request::Change(2, Role::Replica),
    ] {
        let bytes = encode_request(RECIPIENT, &request).unwrap_or_default();
        let (recipient, read) = decode_request(&bytes).map_or((None, None), |(recipient, read)| {
            (Some(recipient), Some(read))
        });
        assert_eq!(recipient, Some(RECIPIENT));
        let same = match (&request, &read) {
            (Request::Append(sent), Some(Request::Append(read))) => {
                format!("{sent:?}") == format!("{read:?}")
            }
            (Request::Vote(sent), Some(Request::Vote(read)))
            | (Request::PreVote(sent), Some(Request::PreVote(read))) => sent == read,
            (
                Request::Snapshot(vote, meta, length),
                Some(Request::Snapshot(read_vote, read_meta, read_length)),
            ) => (vote, meta, length) == (read_vote, read_meta, read_length),
            (
                Request::Newest { after, upto, held },
                Some(Request::Newest {
                    after: read_after,
                    upto: read_upto,
                    held: read_held,
                }),
            ) => (after, upto, held) == (read_after, read_upto, read_held),
            (Request::ReadIndex, Some(Request::ReadIndex)) => true,
            (Request::Change(member, role), Some(Request::Change(read_member, read_role))) => {
                (member, role) == (read_member, read_role)
            }
            _ => false,
        };
        assert!(same, "{bytes:?}");
    }
    assert!(decode_request(&[9]).is_err());
    let mut status = 7_u64.to_be_bytes().to_vec();
    status.extend_from_slice(&3_u64.to_be_bytes());
    status.push(6);
    assert!(matches!(
        decode_request(&status),
        Ok((
            Recipient {
                group: 7,
                member: 3
            },
            Request::Status
        ))
    ));
    let level = encode_request(RECIPIENT, &Request::Level).unwrap_or_default();
    assert_eq!(level.get(16..), Some([11].as_slice()));
    assert!(matches!(
        decode_request(&level),
        Ok((RECIPIENT, Request::Level))
    ));
}

const RECIPIENT: Recipient = Recipient {
    group: 0x0123_4567_89ab_cdef,
    member: 2,
};

/// A group's id is the digest of its member list: the same list gives the
/// same id, and another id, address or member gives another.
#[test]
fn a_group_is_known_by_its_member_list() {
    let list = |entries: &[(u64, &str)]| {
        entries
            .iter()
            .map(|(id, address)| (*id, (*address).to_owned()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let group = list(&[(1, "a:1"), (2, "b:2"), (3, "c:3")]);
    // The first eight bytes of the SHA-256 of each id, address length and
    // address: 1, 3, "a:1", 2, 3, "b:2", 3, 3, "c:3" (u64s big-endian).
    assert_eq!(group_id(&group), 0x83dd_368e_ce33_933b);
    assert_eq!(group_id(&group), group_id(&group.clone()));
    for other in [
        list(&[(1, "a:1"), (2, "b:2"), (3, "c:4")]),
        list(&[(1, "a:1"), (2, "b:2"), (4, "c:3")]),
        list(&[(1, "a:1"), (2, "b:2")]),
        // The length keeps an address's bytes from running into the next id.
        list(&[(1, "a:1"), (2, "b:2c:3")]),
    ] {
        assert_ne!(group_id(&group), group_id(&other), "{other:?}");
    }
}

#[test]
fn responses_read_back_as_sent() {
    let responses = [
        Response::Append(Ok(Some(codec::log_id(id(3, 7))))),
        Response::Append(Ok(None)),
        Response::Append(Err(AppendError::Conflict {
            log_id: codec::log_id(id(3, 7)),
            hint: None,
        })),
        Response::Append(Err(AppendError::HigherVote(Vote::new(5, 3)))),
        Response::Vote(VoteResponse::new(Vote::new(5, 3), None, true)),
        Response::Failed("stopped".to_owned()),
        Response::Status(Held {
            last_log: Some(7),
            vote: Leader { term: 5, member: 3 },
            voter: true,
        }),
        Response::Status(Held {
            last_log: Some(0),
            vote: Leader::default(),
            voter: true,
        }),
        Response::Status(Held {
            last_log: None,
            vote: Leader {
                term: 2,
                member: u64::MAX,
            },
            voter: false,
        }),
        Response::Newest(Some((taken().meta, 5))),
        Response::Newest(None),
        Response::ReadIndex(41),
        Response::Changed,
        Response::Level(0x0102),
    ];
    for response in responses {
        let bytes = encode_response(&response).unwrap_or_default();
        let read = decode_response(&bytes).ok();
        let same = match (&response, &read) {
            (Response::Append(sent), Some(Response::Append(read))) => sent == read,
            (Response::Vote(sent), Some(Response::Vote(read))) => sent == read,
            (Response::Failed(sent), Some(Response::Failed(read))) => sent == read,
            (Response::Status(sent), Some(Response::Status(read))) => sent == read,
            (Response::Newest(Some(sent)), Some(Response::Newest(Some(read)))) => sent == read,
            (Response::Newest(None), Some(Response::Newest(None)))
            | (Response::Changed, Some(Response::Changed)) => true,
            (Response::ReadIndex(sent), Some(Response::ReadIndex(read))) => sent == read,
            (Response::Level(sent), Some(Response::Level(read))) => sent == read,
            _ => false,
        };
        assert!(same, "{bytes:?}");
    }
    // A status names whether a log is held as 0 or 1, as a newest snapshot
    // answer names whether one follows.
    assert!(decode_response(&[6, 2, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
    assert!(decode_response(&[7, 2]).is_err());
    // A status names its role as 0 or 1.
    assert!(decode_response(&[6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]).is_err());
}

/// An append whose entries do not fit one frame goes as several, each at
/// most the limit, its entries in order, each part's previous log id the
/// last entry of the one before; one entry too large for the limit fails,
/// and an append without entries stays one request.
#[test]
fn an_append_larger_than_a_frame_goes_in_parts_that_follow_each_other() {
    let entries: Vec<_> = (5..15)
        .map(|index| Entry {
            log_id: codec::log_id(id(3, index)),
            payload: EntryPayload::Normal(Proposal::new(&[7; 100])),
        })
        .collect();
    let append = AppendEntriesRequest {
        vote: Vote::new_committed(3, 2),
        prev_log_id: Some(codec::log_id(id(2, 4))),
        entries,
        leader_commit: Some(codec::log_id(id(3, 6))),
    };
    let limit = 400;
    let parts = encode_append(RECIPIENT, &append, limit).unwrap_or_default();
    assert!(parts.len() > 1, "{}", parts.len());
    let mut prev = append.prev_log_id;
    let mut sent = Vec::new();
    for part in &parts {
        assert!(part.len() <= limit, "{}", part.len());
        let decoded = decode_request(part);
        assert!(
            matches!(decoded, Ok((_, Request::Append(_)))),
            "not an append"
        );
        let Ok((recipient, Request::Append(read))) = decoded else {
            return;
        };
        assert_eq!(recipient, RECIPIENT);
        assert_eq!(read.prev_log_id, prev);
        assert_eq!(read.vote, append.vote);
        assert_eq!(read.leader_commit, append.leader_commit);
        prev = read.entries.last().map(|entry| entry.log_id);
        sent.extend(read.entries);
    }
    assert_eq!(format!("{sent:?}"), format!("{:?}", append.entries));
    // The whole append fits a larger limit as one request, as encoded alone.
    let whole = encode_append(RECIPIENT, &append, 1 << 20).unwrap_or_default();
    let alone = encode_request(RECIPIENT, &Request::Append(append.clone())).unwrap_or_default();
    assert_eq!(whole, vec![alone]);
    assert!(encode_append(RECIPIENT, &append, 150).is_err());
    // A limit exactly one entry's request fits it alone; exactly two
    // entries' request takes both.
    let alone = |entries: &[Entry<_, _>]| {
        let append = AppendEntriesRequest {
            entries: entries.to_vec(),
            ..append.clone()
        };
        encode_request(RECIPIENT, &Request::Append(append)).map_or(0, |bytes| bytes.len())
    };
    let one = alone(&append.entries[..1]);
    let parts = encode_append(RECIPIENT, &append, one).unwrap_or_default();
    assert_eq!(parts.len(), append.entries.len());
    assert!(parts.iter().all(|part| part.len() == one));
    let two = alone(&append.entries[..2]);
    let parts = encode_append(RECIPIENT, &append, two).unwrap_or_default();
    assert_eq!(parts.len(), append.entries.len() / 2);
    let heartbeat = AppendEntriesRequest {
        entries: Vec::new(),
        ..append
    };
    assert_eq!(
        encode_append(RECIPIENT, &heartbeat, 100)
            .map(|parts| parts.len())
            .ok(),
        Some(1)
    );
}

/// A request to take over leadership and each answer read back as sent
/// (ADR-034).
#[test]
fn a_hand_over_and_its_answers_read_back_as_sent() -> std::io::Result<()> {
    let recipient = Recipient {
        group: 7,
        member: 2,
    };
    for last in [None, Some(codec::log_id(id(3, 9)))] {
        let request = TransferLeaderRequest::new(Vote::new_committed(3, 1), 2, last);
        let bytes = encode_request(recipient, &Request::TransferLeader(request.clone()))?;
        let (to, read) = decode_request(&bytes)?;
        assert_eq!(to, recipient);
        assert!(matches!(read, Request::TransferLeader(read) if read == request));
    }
    let answers = [
        Ok(()),
        Err(TransferLeaderError::VoteChanged {
            expected: Vote::new_committed(3, 1),
            actual: Vote::new(4, 3),
        }),
        Err(TransferLeaderError::LogNotFlushed {
            expected: Some(codec::log_id(id(3, 9))),
            actual: None,
        }),
    ];
    for answer in answers {
        let bytes = encode_response(&Response::Transferred(answer.clone()))?;
        let read = decode_response(&bytes)?;
        assert!(matches!(read, Response::Transferred(read) if read == answer));
    }
    Ok(())
}

/// Large single-frame `AppendEntries` uses `AppendWire::Vectored`, produces
/// bytes identical to `encode_request`, and round-trips via single-`Arc`
/// zero-copy `decode_request_owned`.
#[test]
fn vectored_append_matches_encode_request_and_decodes_owned() -> std::io::Result<()> {
    let entries: Vec<_> = (10..18)
        .map(|index| Entry {
            log_id: codec::log_id(id(4, index)),
            payload: EntryPayload::Normal(Proposal::new(&vec![
                u8::try_from(index).unwrap_or(0);
                1_024
            ])),
        })
        .collect();
    let append = AppendEntriesRequest {
        vote: Vote::new_committed(4, 2),
        prev_log_id: Some(codec::log_id(id(4, 9))),
        entries,
        leader_commit: Some(codec::log_id(id(4, 10))),
    };
    let mut headers = Vec::new();
    let wire = encode_append_wire(RECIPIENT, &append, 1 << 20, &mut headers)?;
    let AppendWire::Vectored {
        total_len,
        segments,
    } = wire
    else {
        return Err(std::io::Error::other("expected AppendWire::Vectored"));
    };
    let mut assembled = Vec::with_capacity(total_len);
    for ((start, end), payload) in segments {
        assembled.extend_from_slice(headers.get(start..end).unwrap_or_default());
        assembled.extend_from_slice(payload);
    }
    assert_eq!(assembled.len(), total_len);
    assert!(is_nonempty_append(&assembled));
    let expected = encode_request(RECIPIENT, &Request::Append(append.clone()))?;
    assert_eq!(assembled, expected);
    let (recipient, Request::Append(decoded)) = decode_request_owned(&Arc::new(assembled))? else {
        return Err(std::io::Error::other("expected Request::Append"));
    };
    assert_eq!(recipient, RECIPIENT);
    assert_eq!(format!("{decoded:?}"), format!("{append:?}"));
    if let (
        Some(Entry {
            payload: EntryPayload::Normal(first),
            ..
        }),
        Some(Entry {
            payload: EntryPayload::Normal(last),
            ..
        }),
    ) = (decoded.entries.first(), decoded.entries.last())
    {
        assert!(first.entry().ptr_eq(last.entry()));
    }
    Ok(())
}
