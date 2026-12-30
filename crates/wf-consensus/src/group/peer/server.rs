//! The peer server: a member answers each connection's requests in order.
//! A snapshot's bytes follow its request, so they are read (into the
//! member's snapshot store, or dropped when it is refused) before the
//! request is answered, and the connection stays in step.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{Either, select};
use openraft::raft::AppendEntriesRequest;
use openraft::storage::RaftStateMachine;
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, Snapshot};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::net::TcpListener;
use tokio::time::Instant;
use wf_ports::consensus::log::{ReplicatedMachine, SnapshotSource, SnapshotStore};

use super::super::ballot::Ballot;
use super::super::level::NEWEST;
use super::super::passing;
use super::super::reads::ReadIndexCoalescer;
use super::super::roles;
use super::super::snapshot::{self, Stored};
use super::super::supplies::Supplies;
use super::super::transport::{Tcp, Transport};
use super::super::wire::{self, Held, Leader, Recipient, Request, Response};
use super::super::{Config, snapshot::aside};
use super::{MAX_FRAME_BYTES, SNAPSHOT_TIMEOUT, frame};
use arrival::{decode_body, next_request, timed};
use newest::own_newest;

mod arrival;
mod newest;
#[cfg(test)]
pub(super) use newest::wanted;

/// What a member serves with: the largest frame and its snapshot store.
pub(in super::super) type Serving = (u32, Arc<dyn SnapshotStore>);

/// The member a server answers for: whether it may vote now, its own
/// address, whether it joins its group as a voter (ADR-020), how it reaches
/// the others, which it asks before a role change (ADR-053), what it has
/// left of its memory and disk (ADR-060), and its machine, which answers the
/// commands others pass on to it (ADR-064).
#[derive(Clone)]
pub(in super::super) struct Answering<T> {
    pub(in super::super) ballot: Arc<Ballot>,
    pub(in super::super) own: Recipient,
    pub(in super::super) voter: bool,
    pub(in super::super) read_index: ReadIndexCoalescer,
    pub(in super::super) peers: Arc<BTreeMap<u64, String>>,
    pub(in super::super) transport: T,
    pub(in super::super) supplies: Arc<Supplies>,
    pub(in super::super) machine: Option<Arc<dyn ReplicatedMachine>>,
}

impl<T> Answering<T> {
    /// How this member reaches the others.
    fn reach(&self) -> roles::Reach<'_, T> {
        roles::Reach {
            own: self.own,
            peers: &self.peers,
            transport: &self.transport,
        }
    }
}

/// The answer to a vote request while this member may not vote.
const NOT_VOTING: &str = "member catching up: no vote";
/// The answer to entries while this member's disk has no room for them: it
/// stays in its group, and the leader sends them again (ADR-060).
const NO_ROOM: &str = "no room on this member's disk";
/// How long a snapshot with no room waits before its connection ends: its
/// leader sends it again at once.
const NO_ROOM_PAUSE: Duration = Duration::from_secs(1);

/// How long the server waits after a connection it could not take before
/// it tries again, and the least time between two warnings of it.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);
const WARN_EVERY: Duration = Duration::from_secs(10);
/// Timeout writing a response frame to a peer before closing the connection.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Accepts the next incoming peer stream while reaping any completed
/// connection tasks so finished tasks do not accumulate between accepts.
async fn accept_or_reap<T: Transport>(
    listener: &mut T::Listener,
    connections: &mut tokio::task::JoinSet<()>,
) -> std::io::Result<T::Stream> {
    loop {
        if connections.is_empty() {
            return T::accept(listener).await;
        }
        if let Either::Left((accepted, _)) = select(
            Box::pin(T::accept(listener)),
            Box::pin(connections.join_next()),
        )
        .await
        {
            return accepted;
        }
    }
}

/// Serves Raft requests from other members to `raft`, member `id` of the
/// group `peers` lists and a member that votes, keeping the snapshots it
/// receives in `store`, for as long as its task runs.
pub async fn serve<SM>(
    listener: TcpListener,
    raft: Raft<Config, SM>,
    (peers, id): (BTreeMap<u64, String>, u64),
    store: Arc<dyn SnapshotStore>,
) where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    let own = Recipient {
        group: wire::group_id(&peers),
        member: id,
    };
    let answering = Answering {
        ballot: Arc::new(Ballot::new(false)),
        own,
        voter: true,
        read_index: ReadIndexCoalescer::for_raft(raft.clone()),
        peers: Arc::new(peers),
        transport: Tcp,
        supplies: Arc::default(),
        machine: None,
    };
    serving::<Tcp, SM>(listener, raft, answering, (MAX_FRAME_BYTES, store)).await;
}

/// Serves Raft requests for the member `answering` names to `raft`, which
/// votes as its ballot allows, in frames of at most the limit `serving`
/// names, keeping the snapshots it receives in its store; it takes the
/// connections `listener` holds over transport `T`.
pub(in super::super) async fn serving<T: Transport, SM>(
    mut listener: T::Listener,
    raft: Raft<Config, SM>,
    answering: Answering<T>,
    serving: Serving,
) where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    // The connections stop with the server, so a peer that still holds one
    // to a stopped member reconnects to the next.
    let mut connections = tokio::task::JoinSet::new();
    let mut warned: Option<Instant> = None;
    loop {
        // A peer it cannot take, as while the node may open no more files,
        // is waited out: the server used to end there, with every peer's
        // connection, and the member then heard from no other until it
        // was restarted (ADR-039).
        let stream = match accept_or_reap::<T>(&mut listener, &mut connections).await {
            Ok(stream) => stream,
            Err(error) => {
                if warned.is_none_or(|warned| warned.elapsed() >= WARN_EVERY) {
                    warned = Some(Instant::now());
                    tracing::warn!("cannot take a peer's connection: {error}; trying again");
                }
                tokio::time::sleep(ACCEPT_PAUSE).await;
                continue;
            }
        };
        while connections.try_join_next().is_some() {}
        let with = (serving.0, Arc::clone(&serving.1));
        connections.spawn(connection(stream, raft.clone(), answering.clone(), with));
    }
}

async fn connection<S, T: Transport, SM>(
    stream: S,
    raft: Raft<Config, SM>,
    answering: Answering<T>,
    (limit, store): Serving,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    let mut stream = BufReader::with_capacity(frame::READ_BUFFER_BYTES, stream);
    let (mut body, mut reply) = (Vec::new(), Vec::new());
    let own = answering.own;
    while next_request(&mut stream, limit, &mut body).await.is_some() {
        let (response, follows) = match decode_body(&mut body) {
            Ok((recipient, Request::Snapshot(vote, meta, length)))
                if recipient == own && answering.ballot.admits(&vote).is_ok() =>
            {
                let Some(_turn) = answering.supplies.receives(length) else {
                    tokio::time::sleep(NO_ROOM_PAUSE).await;
                    return;
                };
                let Some(stored) = timed(
                    SNAPSHOT_TIMEOUT,
                    receive(&mut stream, (&store, &meta, length), limit),
                )
                .await
                else {
                    return;
                };
                if let Some(position) = meta.last_log_id {
                    answering.ballot.starts(position);
                }
                (install(&raft, vote, meta, stored).await, None)
            }
            Ok((recipient, Request::Snapshot(vote, _, length))) => {
                if timed(SNAPSHOT_TIMEOUT, frame::skip(&mut stream, length, limit))
                    .await
                    .is_none()
                {
                    return;
                }
                let refusal = if recipient == own {
                    let refused = answering.ballot.admits(&vote).err();
                    refused.unwrap_or("member settled meanwhile").to_owned()
                } else {
                    misdirected(recipient, own)
                };
                (Response::Failed(refusal), None)
            }
            Ok((recipient, _)) if recipient != own => {
                (Response::Failed(misdirected(recipient, own)), None)
            }
            Ok((_, request)) => handle(&raft, &answering, request).await,
            Err(error) => (Response::Failed(error.to_string()), None),
        };
        if wire::encode_response_into(&response, &mut reply).is_err()
            || timed(WRITE_TIMEOUT, frame::write_frame(&mut stream, &reply))
                .await
                .is_none()
        {
            return;
        }
        if let Some(follows) = follows
            && timed(
                SNAPSHOT_TIMEOUT,
                frame::send_source(&mut stream, follows, limit, store.blocks()),
            )
            .await
            .is_none()
        {
            return;
        }
    }
}

/// The refusal of a request meant for another group or member.
fn misdirected(recipient: Recipient, own: Recipient) -> String {
    format!(
        "a request for member {} of group {:016x} reached member {} of group {:016x}",
        recipient.member, recipient.group, own.member, own.group
    )
}

/// Receives a snapshot with `meta` of `length` bytes into `store`.
async fn receive<R: AsyncRead + Unpin>(
    stream: &mut R,
    (store, meta, length): (&Arc<dyn SnapshotStore>, &SnapshotMetaOf<Config>, u64),
    limit: u32,
) -> std::io::Result<Stored> {
    let id = snapshot::id_of(meta);
    let opening = Arc::clone(store);
    let blocks = store.blocks();
    let sink = aside(blocks, move || {
        opening.create(id).map_err(std::io::Error::other)
    })
    .await?;
    let length = frame::receive_into(stream, sink, length, limit, blocks).await?;
    Ok(Stored::new(Arc::clone(store), id, length))
}

async fn install<SM>(
    raft: &Raft<Config, SM>,
    vote: VoteOf<Config>,
    meta: SnapshotMetaOf<Config>,
    stored: Stored,
) -> Response
where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    let snapshot = Snapshot {
        meta,
        snapshot: stored,
    };
    raft.install_full_snapshot(vote, snapshot)
        .await
        .map_or_else(
            |error| Response::Failed(error.to_string()),
            Response::Snapshot,
        )
}

/// The answer to `append`. Without room for its entries it is whether they
/// follow what this member holds, as one they do not needs others, or a
/// snapshot, which may have room (ADR-060).
async fn appended<T: Transport, SM>(
    raft: &Raft<Config, SM>,
    answering: &Answering<T>,
    mut append: AppendEntriesRequest<Config>,
) -> Response
where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    // A member that may have lost its log acknowledges no leader older than
    // a vote it may have lost, nor any before it knows (ADR-042).
    if let Err(refused) = answering.ballot.take(&append) {
        return Response::Failed(refused.to_owned());
    }
    let room = answering.supplies.take(&append.entries);
    if !room {
        append.entries.clear();
    }
    match raft.append_entries(append).await {
        Ok(Ok(_)) if !room => Response::Failed(NO_ROOM.to_owned()),
        Ok(answer) => Response::Append(answer),
        Err(error) => Response::Failed(error.to_string()),
    }
}

/// The answer to `request`, and the snapshot whose bytes follow it (a
/// fetched one).
pub(super) async fn handle<T: Transport, SM>(
    raft: &Raft<Config, SM>,
    answering: &Answering<T>,
    request: Request,
) -> (Response, Option<Box<dyn SnapshotSource>>)
where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    let ballot = &answering.ballot;
    let failed = |error: &dyn std::fmt::Display| Response::Failed(error.to_string());
    let response = match request {
        Request::Append(append) => appended(raft, answering, append).await,
        // A member that may have lost its log gives no vote (ADR-019): the
        // candidate counts it as unreachable. Nor does it take over
        // leadership, which needs its own vote (ADR-034).
        Request::Vote(_) | Request::PreVote(_) | Request::TransferLeader(_) if !ballot.votes() => {
            Response::Failed(NOT_VOTING.to_owned())
        }
        Request::TransferLeader(transfer) => raft
            .handle_transfer_leader(transfer)
            .await
            .map_or_else(|error| failed(&error), Response::Transferred),
        Request::Vote(vote) => raft
            .vote(vote)
            .await
            .map_or_else(|error| failed(&error), Response::Vote),
        Request::PreVote(vote) => raft
            .pre_vote(vote)
            .await
            .map_or_else(|error| failed(&error), Response::Vote),
        // The metrics say that the member holds nothing until its core first
        // reported what it started from, which it does before it answers.
        Request::Status => raft.with_raft_state(|_| ()).await.map_or_else(
            |error| failed(&error),
            |()| {
                let metrics = raft.metrics();
                let metrics = metrics.borrow_watched();
                Response::Status(Held {
                    last_log: metrics.last_log_index,
                    vote: Leader::of(&metrics.vote),
                    voter: answering.voter,
                })
            },
        ),
        Request::Level => Response::Level(NEWEST),
        Request::Left(need) => Response::Left(answering.supplies.answer(need)),
        // Read with its bytes by `connection`.
        Request::Snapshot(..) => failed(&"snapshot without its bytes"),
        Request::Newest { after, upto, held } => {
            return own_newest(raft, (after, upto), held).await;
        }
        // Asked of the leader by a member that does not lead (ADR-020).
        Request::Change(member, role) => roles::change(raft, &answering.reach(), (member, role))
            .await
            .map_or_else(Response::Failed, |()| Response::Changed),
        // The leader confirms with a quorum that it still leads; a member
        // that does not lead refuses. Concurrent asks share the next round.
        Request::ReadIndex => answering
            .read_index
            .read_index()
            .await
            .map_or_else(Response::Failed, Response::ReadIndex),
        Request::Asked(question) => passing::answered(answering.machine.as_ref(), question).await,
    };
    (response, None)
}
