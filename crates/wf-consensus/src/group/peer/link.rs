//! One client's connection to a member. `OpenRaft` calls it one request at
//! a time, so it keeps one connection and waits for each answer; a failed
//! or late exchange drops the connection and the next reconnects. An
//! append whose entries do not fit one frame goes as several appends,
//! each following the one before; a snapshot's bytes stream from its file
//! in frames after its request.

use std::future::Future;
use std::io;
use std::time::Duration;

use openraft::error::{RPCError, ReplicationClosed, StreamingError};
use openraft::network::{RPCOption, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::{OptionalSend, Snapshot};
use tokio::io::BufReader;
use wf_ports::consensus::log::{SnapshotSink, SnapshotSource};

use super::super::Config;
use super::super::snapshot::{Stored, aside};
use super::super::transport::{Tcp, Transport};
use super::super::wire::{self, AppendWire, Recipient, Request, Response};
use super::{CONNECT_TIMEOUT, SNAPSHOT_TIMEOUT, frame, unreachable};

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

    async fn connect(&self) -> io::Result<BufReader<T::Stream>> {
        let address = self
            .address
            .as_deref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown member"))?;
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, self.transport.connect(address))
            .await
            .map_err(io::Error::other)??;
        Ok(BufReader::with_capacity(frame::READ_BUFFER_BYTES, stream))
    }

    /// Sends the encoded request `body` and the snapshot bytes that follow
    /// it, and reads the answer.
    pub(super) async fn exchange(&mut self, body: &[u8], follows: Follows) -> io::Result<Response> {
        let mut stream = if let Some(stream) = self.stream.take() {
            stream
        } else {
            self.connect().await?
        };
        frame::write_frame(&mut stream, body).await?;
        if let Some((source, blocks)) = follows {
            frame::send_source(&mut stream, source, self.limit, blocks).await?;
        }
        frame::read_frame_into(&mut stream, self.limit, &mut self.read_buf).await?;
        self.stream = Some(stream);
        wire::decode_response(&self.read_buf)
    }

    /// Reads the `length` snapshot bytes an answer announced into `sink`,
    /// of a store that `blocks` or not, and finishes it; a failure drops
    /// the connection.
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

    /// Sends a vectored frame whose headers live in `headers` and whose
    /// payloads are borrowed via `segments`, and reads the answer.
    async fn exchange_vectored(
        &mut self,
        total_len: usize,
        headers: &[u8],
        segments: &[((usize, usize), &[u8])],
    ) -> io::Result<Response> {
        let mut stream = if let Some(stream) = self.stream.take() {
            stream
        } else {
            self.connect().await?
        };
        frame::write_vectored_segments(&mut stream, total_len, headers, segments).await?;
        frame::read_frame_into(&mut stream, self.limit, &mut self.read_buf).await?;
        self.stream = Some(stream);
        wire::decode_response(&self.read_buf)
    }

    async fn call_vectored(
        &mut self,
        total_len: usize,
        headers: &[u8],
        segments: &[((usize, usize), &[u8])],
        deadline: Duration,
    ) -> Result<Response, RPCError<Config>> {
        match tokio::time::timeout(
            deadline,
            self.exchange_vectored(total_len, headers, segments),
        )
        .await
        {
            Ok(Ok(Response::Failed(text))) => Err(RPCError::Unreachable(unreachable(&text))),
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => {
                self.stream = None;
                Err(RPCError::Unreachable(unreachable(&error)))
            }
            Err(elapsed) => {
                self.stream = None;
                Err(RPCError::Unreachable(unreachable(&elapsed)))
            }
        }
    }

    /// Sends the encoded request `body` (and `follows`) within `deadline`;
    /// a failed or late exchange drops the connection.
    async fn call(
        &mut self,
        body: &[u8],
        follows: Follows,
        deadline: Duration,
    ) -> Result<Response, RPCError<Config>> {
        match tokio::time::timeout(deadline, self.exchange(body, follows)).await {
            Ok(Ok(Response::Failed(text))) => Err(RPCError::Unreachable(unreachable(&text))),
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => {
                self.stream = None;
                Err(RPCError::Unreachable(unreachable(&error)))
            }
            Err(elapsed) => {
                self.stream = None;
                Err(RPCError::Unreachable(unreachable(&elapsed)))
            }
        }
    }

    fn encode(&self, request: &Request) -> Result<Vec<u8>, RPCError<Config>> {
        wire::encode_request(self.recipient, request)
            .map_err(|error| RPCError::Unreachable(unreachable(&error)))
    }

    async fn send_append_parts(
        &mut self,
        parts: Vec<Vec<u8>>,
        deadline: Duration,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        let mut result = Ok(None);
        for part in parts {
            match self.call(&part, None, deadline).await? {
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

impl<T: Transport> RaftNetworkV2<Config> for Link<T> {
    type SnapshotData = Stored;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Config>,
        option: RPCOption,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        const MAX_RETAINED_WRITE: usize = 4 * 1024 * 1024;
        let limit = usize::try_from(self.limit).unwrap_or(usize::MAX);
        let deadline = option.hard_ttl();
        let mut single = std::mem::take(&mut self.write_buf);
        let encoded = wire::encode_append_wire(self.recipient, &rpc, limit, &mut single);
        let result = match encoded {
            Err(error) => Err(RPCError::Unreachable(unreachable(&error))),
            Ok(AppendWire::Buffered) => match self.call(&single, None, deadline).await {
                Ok(Response::Append(answer)) => Ok(answer),
                Ok(_) => Err(mismatched()),
                Err(error) => Err(error),
            },
            Ok(AppendWire::Vectored {
                total_len,
                segments,
            }) => match self
                .call_vectored(total_len, &single, &segments, deadline)
                .await
            {
                Ok(Response::Append(answer)) => Ok(answer),
                Ok(_) => Err(mismatched()),
                Err(error) => Err(error),
            },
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
        let body = self.encode(&Request::Vote(rpc))?;
        match self.call(&body, None, option.hard_ttl()).await? {
            Response::Vote(vote) => Ok(vote),
            _ => Err(mismatched()),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        let body = self.encode(&Request::PreVote(rpc))?;
        match self.call(&body, None, option.hard_ttl()).await? {
            Response::Vote(vote) => Ok(vote),
            _ => Err(mismatched()),
        }
    }

    /// A leader handing on asks the member it chose, and tells the others
    /// (ADR-034).
    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<Config>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Config>, RPCError<Config>> {
        let body = self.encode(&Request::TransferLeader(rpc))?;
        match self.call(&body, None, option.hard_ttl()).await? {
            Response::Transferred(transferred) => Ok(transferred),
            _ => Err(mismatched()),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Config>,
        snapshot: SnapshotOf<Config, Stored>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Config>, StreamingError<Config>> {
        let deadline = option.hard_ttl().max(SNAPSHOT_TIMEOUT);
        let streaming = |error: RPCError<Config>| match error {
            RPCError::Unreachable(error) => StreamingError::Unreachable(error),
            error => StreamingError::Unreachable(unreachable(&error)),
        };
        let Snapshot { meta, snapshot } = snapshot;
        let blocks = snapshot.store().blocks();
        let source = aside(blocks, move || snapshot.open())
            .await
            .map_err(|error| StreamingError::Unreachable(unreachable(&error)))?;
        // The length of the file as opened: a later write of the same
        // snapshot may have replaced the one this holder finished.
        let body = self
            .encode(&Request::Snapshot(vote, meta, source.length()))
            .map_err(streaming)?;
        match self.call(&body, Some((source, blocks)), deadline).await {
            Ok(Response::Snapshot(taken)) => Ok(taken),
            Ok(_) => Err(streaming(mismatched())),
            Err(error) => Err(streaming(error)),
        }
    }
}
