//! The peer server: a member answers each connection's requests in order.
//! A snapshot's bytes follow its request, so they are read (into the
//! member's snapshot store, or dropped when it is refused) before the
//! request is answered, and the connection stays in step.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{Either, select};
use openraft::storage::RaftStateMachine;
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, Snapshot};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::net::TcpListener;
use tokio::time::Instant;
use wf_ports::consensus::log::{SnapshotSource, SnapshotStore};

use super::super::ballot::Ballot;
use super::super::level::NEWEST;
use super::super::reads::ReadIndexCoalescer;
use super::super::roles;
use super::super::snapshot::{self, Stored};
use super::super::transport::{Tcp, Transport};
use super::super::wire::{self, Held, Leader, Recipient, Request, Response};
use super::super::{Config, snapshot::aside};
use super::parted::InlineParted;
use super::{MAX_FRAME_BYTES, SNAPSHOT_TIMEOUT, frame};
use arrival::{decode_body, next_request, timed};

mod arrival;

/// What a member serves with: the largest frame and its snapshot store.
pub(in super::super) type Serving = (u32, Arc<dyn SnapshotStore>);

/// The member a server answers for: whether it may vote now, its own
/// address, whether it joins its group as a voter (ADR-020), and how it
/// reaches the others, which it asks before a role change (ADR-053).
#[derive(Clone)]
pub(in super::super) struct Answering<T> {
    pub(in super::super) ballot: Arc<Ballot>,
    pub(in super::super) own: Recipient,
    pub(in super::super) voter: bool,
    pub(in super::super) read_index: ReadIndexCoalescer,
    pub(in super::super) peers: Arc<BTreeMap<u64, String>>,
    pub(in super::super) transport: T,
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
        // A member that may have lost its log acknowledges no leader older
        // than a vote it may have lost, nor any before it knows (ADR-042).
        Request::Append(append) => match ballot.take(&append) {
            Err(refused) => failed(&refused),
            Ok(()) => raft
                .append_entries(append)
                .await
                .map_or_else(|error| failed(&error), Response::Append),
        },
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
    };
    (response, None)
}

/// Whether a snapshot whose last index is `index` answers a request for
/// one past `after` and at most `upto`.
pub(super) fn wanted(index: Option<u64>, after: u64, upto: u64) -> bool {
    index.is_some_and(|index| index > after && index <= upto)
}

/// This member's newest snapshot if its last index is past `after` and at
/// most `upto`: its metadata and length, then its bytes as stored, the
/// parts the asker holds copies of (`held`) named only (ADR-023); its index
/// is looked up first, so a request it declines copies nothing.
async fn own_newest<SM>(
    raft: &Raft<Config, SM>,
    (after, upto): (u64, u64),
    held: Vec<u64>,
) -> (Response, Option<Box<dyn SnapshotSource>>)
where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    let taken = raft.metrics().borrow_watched().snapshot;
    if !wanted(taken.map(|log_id| log_id.index), after, upto) {
        return (Response::Newest(None), None);
    }
    let snapshot = match raft.get_snapshot().await {
        Ok(snapshot) => snapshot.filter(|snapshot| {
            let index = snapshot.meta.last_log_id.map(|log_id| log_id.index);
            wanted(index, after, upto)
        }),
        Err(error) => return (Response::Failed(error.to_string()), None),
    };
    let Some(Snapshot { meta, snapshot }) = snapshot else {
        return (Response::Newest(None), None);
    };
    let blocks = snapshot.store().blocks();
    match aside(blocks, move || open_parted(&snapshot, &held)).await {
        Ok(source) => (
            Response::Newest(Some((meta, source.length()))),
            Some(source),
        ),
        Err(error) => (Response::Failed(error.to_string()), None),
    }
}

/// `stored` as stored, or as inline items when its store keeps no parts.
fn open_parted(stored: &Stored, held: &[u64]) -> std::io::Result<Box<dyn SnapshotSource>> {
    let parted = stored
        .store()
        .open_parted(stored.id(), held)
        .map_err(std::io::Error::other)?;
    match parted {
        Some(source) => Ok(source),
        None => Ok(Box::new(InlineParted::new(stored.open()?)?)),
    }
}
