//! Requests a member sends outside `OpenRaft`'s replication: what another
//! member holds (ADR-019), once; a follower's newest snapshot, which a
//! leader that trims its log asks over a link it keeps (ADR-018 phase 3);
//! the leader's read index, which a follower asks before it answers
//! reads (ADR-018); whether a member may vote, which a leader asks before a
//! role change that counts on it (ADR-053); and a role change, which a member that does not lead
//! asks of the leader (ADR-020); the newest format level a member reads
//! (ADR-047); what a member has left of its memory and disk (ADR-060); and a
//! command that only the leader decides (ADR-064).

use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use openraft::Snapshot;
use openraft::raft::VoteRequest;
use openraft::type_config::alias::SnapshotOf;
use wf_ports::consensus::log::SnapshotStore;
use wf_ports::consensus::reserves::Left;

use super::super::Config;
use super::super::level::{OLDEST, Reads};
use super::super::passing::NOT_LED;
use super::super::roles::Role;
use super::super::snapshot::{self, Stored, aside};
use super::super::supplies::{Need, Supplies};
use super::super::transport::Transport;
use super::super::wire::{self, Held, Recipient, Request, Response};
use super::parted::{Mirror, PartedSink};
use super::{CONNECT_TIMEOUT, Link, MAX_FRAME_BYTES, SNAPSHOT_TIMEOUT};

impl<T: Transport> Link<T> {
    /// A link to `recipient` at `address` over `transport`, in frames of at
    /// most `limit` bytes; it connects on its first request and keeps the
    /// connection while requests succeed.
    pub(crate) const fn to(
        transport: T,
        address: String,
        recipient: Recipient,
        limit: u32,
    ) -> Self {
        Self {
            transport,
            address: Some(address),
            recipient,
            stream: None,
            read_buf: Vec::new(),
            write_buf: Vec::new(),
            limit,
        }
    }
}

/// Asks over `link` within `deadline`; a failed or late exchange drops the
/// link's connection.
async fn ask<T: Transport>(
    link: &mut Link<T>,
    request: &Request,
    deadline: Duration,
) -> io::Result<Response> {
    let body = wire::encode_request(link.recipient, request)?;
    match tokio::time::timeout(deadline, link.exchange(&body, None)).await {
        Ok(result) => result,
        Err(elapsed) => {
            link.close();
            Err(io::Error::other(elapsed))
        }
    }
}

fn mismatched_answer() -> io::Error {
    io::Error::other("mismatched peer response")
}

/// What `recipient`, at `address`, holds (ADR-019).
///
/// # Errors
/// The member cannot be reached, refuses the request or answers something
/// else.
pub(crate) async fn status<T: Transport>(
    transport: &T,
    address: &str,
    recipient: Recipient,
) -> io::Result<Held> {
    // The answer is a few bytes; the frame limit only bounds what is read.
    let mut link = Link::to(
        transport.clone(),
        address.to_owned(),
        recipient,
        MAX_FRAME_BYTES,
    );
    match ask(&mut link, &Request::Status, CONNECT_TIMEOUT).await? {
        Response::Status(held) => Ok(held),
        _ => Err(mismatched_answer()),
    }
}

/// The largest frame a probe accepts: a level, a vote or a refusal is a few
/// dozen bytes, so it never needs the snapshot frame limit.
const PROBE_FRAME_BYTES: u32 = 64 * 1024;

/// How a release that does not know a request refuses it.
const UNKNOWN: &str = "malformed peer message";

/// The format levels `recipient`, at `address`, reads (ADR-047). A member
/// that refuses the question as malformed runs a release that does not know
/// it; one that cannot be reached, refuses for another reason (such as a
/// wrong group or member), or answers something else, is unknown.
pub(crate) async fn level<T: Transport>(
    transport: &T,
    address: &str,
    recipient: Recipient,
) -> Reads {
    let mut link = Link::to(
        transport.clone(),
        address.to_owned(),
        recipient,
        PROBE_FRAME_BYTES,
    );
    match ask(&mut link, &Request::Level, CONNECT_TIMEOUT).await {
        Ok(Response::Level(newest)) if newest >= OLDEST => Reads::Upto(newest),
        Ok(Response::Failed(why)) if why == UNKNOWN => Reads::Upto(OLDEST),
        _ => Reads::Unknown,
    }
}

/// Whether `recipient`, at `address`, says it may vote: it answers `probe`, a
/// pre-vote that changes nothing there, however it would vote. One that is
/// catching up refuses it (ADR-019); one that cannot be reached says nothing.
pub(crate) async fn votes<T: Transport>(
    transport: &T,
    address: &str,
    recipient: Recipient,
    probe: &VoteRequest<Config>,
) -> bool {
    let mut link = Link::to(
        transport.clone(),
        address.to_owned(),
        recipient,
        PROBE_FRAME_BYTES,
    );
    let request = Request::PreVote(probe.clone());
    matches!(
        ask(&mut link, &request, CONNECT_TIMEOUT).await,
        Ok(Response::Vote(_))
    )
}

/// The index the member `link` reaches, which leads, has a follower apply
/// through before it answers a read.
///
/// # Errors
/// The member cannot be reached within `deadline`, does not lead, or
/// answers something else.
pub(crate) async fn read_index<T: Transport>(
    link: &mut Link<T>,
    deadline: Duration,
) -> io::Result<u64> {
    match ask(link, &Request::ReadIndex, deadline).await? {
        Response::ReadIndex(index) => Ok(index),
        Response::Failed(why) => Err(io::Error::other(why)),
        _ => Err(mismatched_answer()),
    }
}

/// What the member `link` reaches has left of its memory and disk, asked by
/// its leader, whose own disk has `need` (ADR-060). One that runs a release
/// that does not know the question does not look, as far as anyone knows.
///
/// # Errors
/// The member cannot be reached within `deadline`, refuses for another
/// reason, or answers something else.
pub(crate) async fn left<T: Transport>(
    link: &mut Link<T>,
    need: Need,
    deadline: Duration,
) -> io::Result<Left> {
    match ask(link, &Request::Left(need), deadline).await? {
        Response::Left(left) => Ok(left),
        Response::Failed(why) if why == UNKNOWN => Ok(Left::AMPLE),
        Response::Failed(why) => Err(io::Error::other(why)),
        _ => Err(mismatched_answer()),
    }
}

/// Asks the member `link` reaches, which leads, to give member `member`
/// `role`; the refusal's reply text when it refuses.
///
/// # Errors
/// The member cannot be reached within `deadline` or answers something
/// else.
pub(crate) async fn change<T: Transport>(
    link: &mut Link<T>,
    (member, role): (u64, Role),
    deadline: Duration,
) -> io::Result<Result<(), String>> {
    match ask(link, &Request::Change(member, role), deadline).await? {
        Response::Changed => Ok(Ok(())),
        Response::Failed(why) => Ok(Err(why)),
        _ => Err(mismatched_answer()),
    }
}

/// What came of a command passed on to a member.
pub(crate) enum Answer {
    /// It decided: its answer.
    Told(Vec<u8>),
    /// It was not reached, or does not lead: nothing was done.
    NotLed,
    /// It runs a release that does not know the question: nothing was done.
    Unknown,
    /// It was sent the command, and nobody can say what came of it.
    Lost,
}

/// Has member `to` of the group at `address` decide the command `question`,
/// within `deadline` once it is reached.
pub(crate) async fn pass<T: Transport>(
    (transport, address): (&T, &str),
    (recipient, limit): (Recipient, u32),
    question: &[u8],
    deadline: Duration,
) -> Answer {
    let mut link = Link::to(transport.clone(), address.to_owned(), recipient, limit);
    // Connected first: a member that cannot be reached was sent nothing.
    match link.connect().await {
        Ok(stream) => link.stream = Some(stream),
        Err(_) => return Answer::NotLed,
    }
    match ask(&mut link, &Request::Asked(question.to_vec()), deadline).await {
        Ok(Response::Told(answer)) => Answer::Told(answer),
        Ok(Response::Failed(why)) if why == NOT_LED => Answer::NotLed,
        Ok(Response::Failed(why)) if why == UNKNOWN => Answer::Unknown,
        _ => Answer::Lost,
    }
}

/// The newest snapshot of the member `link` reaches, if its last index is
/// past `after` and at most `upto`, received into `store` (finished, not
/// adopted) if `supplies` has room for it.
///
/// # Errors
/// The member cannot be reached, refuses the request or answers something
/// else, or the snapshot cannot be stored.
pub(crate) async fn newest<T: Transport>(
    link: &mut Link<T>,
    (after, upto): (u64, u64),
    (store, supplies): (&Arc<dyn SnapshotStore>, &Supplies),
    mirror: &mut Mirror,
) -> io::Result<Option<SnapshotOf<Config, Stored>>> {
    let request = Request::Newest {
        after,
        upto,
        held: mirror.keys().copied().collect(),
    };
    let named = Arc::new(Mutex::new(Mirror::new()));
    let held = mirror.clone();
    let naming = Arc::clone(&named);
    let fetched = async {
        let (meta, length) = match ask(link, &request, SNAPSHOT_TIMEOUT).await? {
            Response::Newest(Some(announced)) => announced,
            Response::Newest(None) => return Ok(None),
            _ => return Err(mismatched_answer()),
        };
        let Some(_turn) = supplies.receives(length) else {
            // Its bytes are on their way: they go with the connection.
            link.close();
            return Err(io::Error::other("no room for the snapshot on this disk"));
        };
        let id = snapshot::id_of(&meta);
        let opening = Arc::clone(store);
        let blocks = store.blocks();
        let sink = match aside(blocks, move || opening.create(id).map_err(io::Error::other)).await {
            Ok(sink) => sink,
            Err(error) => {
                // Unconsumed snapshot bytes remain on the peer stream; drop it
                // so the next request reconnects in step.
                link.close();
                return Err(error);
            }
        };
        let sink = Box::new(PartedSink::new(sink, held, naming, length));
        let length = link.receive_into(sink, length, blocks).await?;
        Ok(Some(Snapshot {
            meta,
            snapshot: Stored::new(Arc::clone(store), id, length),
        }))
    };
    let fetched = match tokio::time::timeout(SNAPSHOT_TIMEOUT, fetched).await {
        Ok(result) => result,
        Err(elapsed) => {
            link.close();
            Err(io::Error::other(elapsed))
        }
    };
    // The copies this snapshot names, for the next fetch; none after a
    // failure, so the next one is whole.
    *mirror = match &fetched {
        Ok(Some(_)) => std::mem::take(&mut *named.lock().unwrap_or_else(PoisonError::into_inner)),
        Ok(None) => std::mem::take(mirror),
        Err(_) => Mirror::new(),
    };
    fetched
}
