//! One client's connection to a member. `OpenRaft` calls it one request at
//! a time, so it keeps one connection and waits for each answer; a failed
//! or late exchange drops the connection and the next reconnects. An
//! append whose entries do not fit one frame goes as several appends,
//! each following the one before; a snapshot's bytes stream from its file
//! in frames after its request.

use std::future::Future;
use std::io;
use std::time::Duration;

use futures_util::future::{Either, select};
use openraft::errors::{NetworkError, RPCError, ReplicationClosed, StreamingError, Timeout};
use openraft::network::{RPCOption, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::{OptionalSend, RPCTypes, Snapshot};
use tokio::io::BufReader;
use wf_ports::consensus::log::{SnapshotSink, SnapshotSource};

use super::super::Config;
use super::super::snapshot::{Stored, aside};
use super::super::transport::{Tcp, Transport};
use super::super::wire::{self, AppendWire, Recipient, Request, Response};
use super::{CONNECT_TIMEOUT, SNAPSHOT_TIMEOUT, frame, unreachable};

/// Minimum RPC deadline for non-empty `AppendEntries` batches so large log
/// frames do not livelock against `OpenRaft`'s 100 ms heartbeat `hard_ttl`.
const APPEND_MIN_DEADLINE: Duration = Duration::from_secs(2);

/// Separates connect failures from mid-stream I/O failures so transient resets
/// map to [`RPCError::Network`] instead of [`RPCError::Unreachable`].
enum ExchangeError {
    Connect(io::Error),
    Stream(io::Error),
}

impl ExchangeError {
    fn into_rpc(self) -> RPCError<Config> {
        match self {
            Self::Stream(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::UnexpectedEof
                ) =>
            {
                RPCError::Network(NetworkError::from_string(error.to_string()))
            }
            Self::Connect(error) | Self::Stream(error) => {
                RPCError::Unreachable(unreachable(&error))
            }
        }
    }
}

/// One client's connection to a member, over TCP unless given another
/// transport (ADR-041).
pub struct Link<T: Transport = Tcp> {
    pub(super) transport: T,
    pub(super) address: Option<String>,
    pub(super) recipient: Recipient,
    pub(super) stream: Option<BufReader<T::Stream>>,
    pub(super) read_buf: Vec<u8>,
    pub(super) write_buf: Vec<u8>,
    /// The largest frame either side sends.
    pub(super) limit: u32,
}

/// What a request sends after its frame: a snapshot's bytes, and whether
/// its store blocks (ADR-041).
type Follows = Option<(Box<dyn SnapshotSource>, bool)>;

impl<T: Transport> Link<T> {
    /// The member it reaches.
    pub(crate) const fn member(&self) -> u64 {
        self.recipient.member
    }

    /// Whether it holds a connection from an earlier exchange, which the
    /// member may have closed since.
    pub(crate) const fn connected(&self) -> bool {
        self.stream.is_some()
    }

    /// Drops any cached connection so the next exchange reconnects cleanly.
    pub(super) fn close(&mut self) {
        self.stream = None;
    }

    pub(super) async fn connect(&self) -> io::Result<BufReader<T::Stream>> {
        let addr = self
            .address
            .as_deref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown member"))?;
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, self.transport.connect(addr))
            .await
            .map_err(io::Error::other)??;
        Ok(BufReader::with_capacity(frame::READ_BUFFER_BYTES, stream))
    }

    async fn take_or_connect(&mut self) -> Result<BufReader<T::Stream>, ExchangeError> {
        if let Some(stream) = self.stream.take() {
            return Ok(stream);
        }
        self.connect().await.map_err(ExchangeError::Connect)
    }

    async fn read_answer(
        &mut self,
        mut stream: BufReader<T::Stream>,
    ) -> Result<Response, ExchangeError> {
        frame::read_frame_into(&mut stream, self.limit, &mut self.read_buf)
            .await
            .map_err(ExchangeError::Stream)?;
        self.stream = Some(stream);
        wire::decode_response(&self.read_buf).map_err(ExchangeError::Stream)
    }

    async fn exchange_checked(
        &mut self,
        body: &[u8],
        follows: Follows,
    ) -> Result<Response, ExchangeError> {
        let mut stream = self.take_or_connect().await?;
        frame::write_frame(&mut stream, body)
            .await
            .map_err(ExchangeError::Stream)?;
        if let Some((source, blocks)) = follows {
            frame::send_source(&mut stream, source, self.limit, blocks)
                .await
                .map_err(ExchangeError::Stream)?;
        }
        self.read_answer(stream).await
    }

    /// Sends the encoded request `body` and the snapshot bytes that follow it,
    /// and reads the answer.
    pub(super) async fn exchange(&mut self, body: &[u8], follows: Follows) -> io::Result<Response> {
        self.exchange_checked(body, follows)
            .await
            .map_err(|err| match err {
                ExchangeError::Connect(error) | ExchangeError::Stream(error) => error,
            })
    }

    /// Reads `length` snapshot bytes into `sink` and finishes it; a failure
    /// drops the connection.
    pub(super) async fn receive_into(
        &mut self,
        sink: Box<dyn SnapshotSink>,
        length: u64,
        blocks: bool,
    ) -> io::Result<u64> {
        let mut stream = self
            .stream
            .take()
            .ok_or_else(|| io::Error::other("no connection to read a snapshot from"))?;
        let length = frame::receive_into(&mut stream, sink, length, self.limit, blocks).await?;
        self.stream = Some(stream);
        Ok(length)
    }

    async fn exchange_vectored_checked(
        &mut self,
        total_len: usize,
        headers: &[u8],
        segments: &[((usize, usize), &[u8])],
    ) -> Result<Response, ExchangeError> {
        let mut stream = self.take_or_connect().await?;
        frame::write_vectored_segments(&mut stream, total_len, headers, segments)
            .await
            .map_err(ExchangeError::Stream)?;
        self.read_answer(stream).await
    }

    fn finish_call(
        &mut self,
        outcome: Result<Result<Response, ExchangeError>, tokio::time::error::Elapsed>,
        deadline: Duration,
        action: RPCTypes,
    ) -> Result<Response, RPCError<Config>> {
        match outcome {
            Ok(Ok(Response::Failed(text))) => Err(RPCError::Unreachable(unreachable(&text))),
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => {
                self.close();
                Err(error.into_rpc())
            }
            Err(_elapsed) => {
                self.close();
                Err(RPCError::Timeout(Timeout {
                    action,
                    id: 0,
                    target: self.recipient.member,
                    timeout: deadline,
                }))
            }
        }
    }

    async fn call(
        &mut self,
        body: &[u8],
        follows: Follows,
        deadline: Duration,
        action: RPCTypes,
    ) -> Result<Response, RPCError<Config>> {
        let outcome = tokio::time::timeout(deadline, self.exchange_checked(body, follows)).await;
        self.finish_call(outcome, deadline, action)
    }

    fn encode(&self, request: &Request) -> Result<Vec<u8>, RPCError<Config>> {
        wire::encode_request(self.recipient, request)
            .map_err(|error| RPCError::Unreachable(unreachable(&error)))
    }

    async fn send_vote(
        &mut self,
        request: Request,
        option: RPCOption,
        action: RPCTypes,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        let body = self.encode(&request)?;
        match self.call(&body, None, option.hard_ttl(), action).await? {
            Response::Vote(vote) => Ok(vote),
            _ => Err(mismatched()),
        }
    }

    async fn send_append_parts(
        &mut self,
        parts: Vec<Vec<u8>>,
        deadline: Duration,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        let mut result = Ok(None);
        for part in parts {
            match self
                .call(&part, None, deadline, RPCTypes::AppendEntries)
                .await?
            {
                Response::Append(Ok(matched)) => result = Ok(matched),
                // A part refused: the parts after it would not follow.
                Response::Append(Err(error)) => return Ok(Err(error)),
                _ => return Err(mismatched()),
            }
        }
        Ok(result)
    }
}

fn mismatched() -> RPCError<Config> {
    RPCError::Unreachable(unreachable(&"mismatched peer response"))
}

fn append_answer(
    result: Result<Response, RPCError<Config>>,
) -> Result<AppendResult<Config>, RPCError<Config>> {
    match result? {
        Response::Append(answer) => Ok(answer),
        _ => Err(mismatched()),
    }
}

impl<T: Transport> RaftNetworkV2<Config> for Link<T> {
    type SnapshotData = Stored;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Config>,
        option: RPCOption,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        const MAX_RETAINED_WRITE: usize = 4 * 1024 * 1024;
        let limit = usize::try_from(self.limit).unwrap_or(usize::MAX);
        let deadline = if rpc.entries.is_empty() {
            option.hard_ttl()
        } else {
            option.hard_ttl().max(APPEND_MIN_DEADLINE)
        };
        let mut single = std::mem::take(&mut self.write_buf);
        let encoded = wire::encode_append_wire(self.recipient, &rpc, limit, &mut single);
        let result = match encoded {
            Err(error) => Err(RPCError::Unreachable(unreachable(&error))),
            Ok(AppendWire::Buffered) => append_answer(
                self.call(&single, None, deadline, RPCTypes::AppendEntries)
                    .await,
            ),
            Ok(AppendWire::Vectored {
                total_len,
                segments,
            }) => {
                let outcome = tokio::time::timeout(
                    deadline,
                    self.exchange_vectored_checked(total_len, &single, &segments),
                )
                .await;
                append_answer(self.finish_call(outcome, deadline, RPCTypes::AppendEntries))
            }
            Ok(AppendWire::Parts(parts)) => self.send_append_parts(parts, deadline).await,
        };
        single.clear();
        if single.capacity() > MAX_RETAINED_WRITE {
            single.shrink_to(MAX_RETAINED_WRITE);
        }
        self.write_buf = single;
        result
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.send_vote(Request::Vote(rpc), option, RPCTypes::Vote)
            .await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.send_vote(Request::PreVote(rpc), option, RPCTypes::PreVote)
            .await
    }

    /// A leader handing on asks the member it chose, and tells the others
    /// (ADR-034).
    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<Config>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Config>, RPCError<Config>> {
        let body = self.encode(&Request::TransferLeader(rpc))?;
        match self
            .call(&body, None, option.hard_ttl(), RPCTypes::TransferLeader)
            .await?
        {
            Response::Transferred(transferred) => Ok(transferred),
            _ => Err(mismatched()),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Config>,
        snapshot: SnapshotOf<Config, Stored>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Config>, StreamingError<Config>> {
        let deadline = option.hard_ttl().max(SNAPSHOT_TIMEOUT);
        let Snapshot { meta, snapshot } = snapshot;
        let blocks = snapshot.store().blocks();
        let mut cancel = Box::pin(cancel);
        let source = match select(
            cancel.as_mut(),
            Box::pin(aside(blocks, move || snapshot.open())),
        )
        .await
        {
            Either::Left((closed, _)) => return Err(StreamingError::Closed(closed)),
            Either::Right((opened, _)) => {
                opened.map_err(|error| StreamingError::Unreachable(unreachable(&error)))?
            }
        };
        // The length of the file as opened: a later write of the same
        // snapshot may have replaced the one this holder finished.
        let body = self
            .encode(&Request::Snapshot(vote, meta, source.length()))
            .map_err(StreamingError::from)?;
        let outcome = match select(
            cancel.as_mut(),
            Box::pin(self.call(
                &body,
                Some((source, blocks)),
                deadline,
                RPCTypes::InstallSnapshot,
            )),
        )
        .await
        {
            Either::Left((closed, _)) => Err(StreamingError::Closed(closed)),
            Either::Right((Ok(Response::Snapshot(taken)), _)) => Ok(taken),
            Either::Right((Ok(_), _)) => Err(StreamingError::from(mismatched())),
            Either::Right((Err(error), _)) => Err(StreamingError::from(error)),
        };
        if matches!(outcome, Err(StreamingError::Closed(_))) {
            self.close();
        }
        outcome
    }
}
