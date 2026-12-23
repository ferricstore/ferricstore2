//! Frames on a peer connection: a `u32` length and a body of at most the
//! member's frame limit. A snapshot's bytes follow its request (or a
//! fetch's answer) as frames of at most [`SNAPSHOT_CHUNK`] bytes, streamed
//! between the snapshot's file and the connection: a blocking thread reads
//! or writes the file a few chunks ahead of the connection, so neither end
//! holds more of a snapshot than those chunks. A store that never blocks
//! (ADR-041) has its snapshot read or written a chunk at a time on the
//! task that moves it instead.

use std::io::{self, IoSlice, Read, Write as _};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use wf_ports::consensus::log::{SnapshotSink, SnapshotSource};

/// Read buffer capacity for peer TCP connections (64 KiB).
pub(super) const READ_BUFFER_BYTES: usize = 64 * 1024;
/// Largest retained per-connection frame scratch buffer (4 MiB).
const MAX_RETAINED_FRAME: usize = 4 * 1024 * 1024;
/// The most snapshot bytes one frame carries, below a smaller frame limit.
const SNAPSHOT_CHUNK: usize = 1024 * 1024;
/// Chunks between a snapshot's file and the connection.
const IN_FLIGHT: usize = 4;

fn invalid(problem: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, problem.to_owned())
}

/// Reads one frame of at most `limit` bytes into `body`, reusing its buffer.
pub(super) async fn read_frame_into<R: AsyncRead + Unpin>(
    stream: &mut R,
    limit: u32,
    body: &mut Vec<u8>,
) -> io::Result<()> {
    let length = stream.read_u32().await?;
    if length > limit {
        return Err(invalid("peer frame too large"));
    }
    let length = usize::try_from(length).map_err(io::Error::other)?;
    if body.capacity() > MAX_RETAINED_FRAME && length <= MAX_RETAINED_FRAME {
        body.clear();
        body.shrink_to(MAX_RETAINED_FRAME);
    }
    body.resize(length, 0);
    stream.read_exact(body).await?;
    Ok(())
}

/// Reads one frame of at most `limit` bytes.
pub(super) async fn read_frame<R: AsyncRead + Unpin>(
    stream: &mut R,
    limit: u32,
) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    read_frame_into(stream, limit, &mut body).await?;
    Ok(body)
}

/// Writes `slices` completely via vectored I/O in chunks up to `MAX_IOV`.
async fn write_all_vectored<W: AsyncWrite + Unpin>(
    stream: &mut W,
    slices: &mut [IoSlice<'_>],
) -> io::Result<()> {
    let mut rest = slices;
    while !rest.is_empty() {
        match stream.write_vectored(rest).await {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(wrote) => IoSlice::advance_slices(&mut rest, wrote),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Writes `body` as one length-prefixed frame using vectored I/O without
/// copying `body`.
pub(super) async fn write_frame<W: AsyncWrite + Unpin>(
    stream: &mut W,
    body: &[u8],
) -> io::Result<()> {
    let length = u32::try_from(body.len()).map_err(io::Error::other)?;
    let header = length.to_be_bytes();
    let mut slices = [IoSlice::new(&header), IoSlice::new(body)];
    write_all_vectored(stream, &mut slices).await
}

/// Writes a length-prefixed frame assembled from `(header_range, payload)`
/// segments via vectored I/O without copying payloads into a contiguous buffer.
pub(super) async fn write_vectored_segments<W: AsyncWrite + Unpin>(
    stream: &mut W,
    total_body_len: usize,
    headers: &[u8],
    segments: &[((usize, usize), &[u8])],
) -> io::Result<()> {
    const MAX_IOV: usize = 64;
    let length = u32::try_from(total_body_len).map_err(io::Error::other)?;
    let frame_len = length.to_be_bytes();
    let mut iovs = [IoSlice::new(&[]); MAX_IOV];
    let mut count = 0_usize;
    if let Some(slot) = iovs.get_mut(count) {
        *slot = IoSlice::new(&frame_len);
        count = count.saturating_add(1);
    }
    for &((start, end), payload) in segments {
        if count.saturating_add(2) > MAX_IOV
            && let Some(filled) = iovs.get_mut(..count)
        {
            write_all_vectored(stream, filled).await?;
            count = 0;
        }
        let header = headers.get(start..end).unwrap_or_default();
        if !header.is_empty()
            && let Some(slot) = iovs.get_mut(count)
        {
            *slot = IoSlice::new(header);
            count = count.saturating_add(1);
        }
        if !payload.is_empty()
            && let Some(slot) = iovs.get_mut(count)
        {
            *slot = IoSlice::new(payload);
            count = count.saturating_add(1);
        }
    }
    if count > 0
        && let Some(filled) = iovs.get_mut(..count)
    {
        write_all_vectored(stream, filled).await?;
    }
    Ok(())
}

/// The snapshot bytes one frame carries under frame limit `limit`.
pub(super) fn chunk(limit: u32) -> usize {
    usize::try_from(limit)
        .map_or(SNAPSHOT_CHUNK, |limit| limit.min(SNAPSHOT_CHUNK))
        .max(1)
}

/// Fills `buffer` from `source` unless it ends first; returns the bytes read.
fn fill(source: &mut dyn Read, buffer: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while let Some(rest) = buffer.get_mut(filled..)
        && !rest.is_empty()
    {
        match source.read(rest)? {
            0 => break,
            read => filled = filled.saturating_add(read),
        }
    }
    Ok(filled)
}

/// Reads `source` into `chunks` of `size` bytes until it ends or fails, or
/// nothing waits for them; a failure is passed on last.
fn read_chunks(
    mut source: Box<dyn SnapshotSource>,
    size: usize,
    chunks: &mpsc::Sender<io::Result<Vec<u8>>>,
) {
    loop {
        let mut buffer = vec![0; size];
        let chunk = match fill(&mut source, &mut buffer) {
            Ok(0) => return,
            Ok(read) => {
                buffer.truncate(read);
                Ok(buffer)
            }
            Err(error) => Err(error),
        };
        let failed = chunk.is_err();
        if chunks.blocking_send(chunk).is_err() || failed {
            return;
        }
    }
}

/// Writes `source`'s bytes as frames that fit frame limit `limit`, read on
/// a blocking thread unless its store never `blocks`. A read that fails
/// (the file's check included) ends the stream short, so the receiver
/// refuses it.
pub(super) async fn send_source<W: AsyncWrite + Unpin>(
    stream: &mut W,
    source: Box<dyn SnapshotSource>,
    limit: u32,
    blocks: bool,
) -> io::Result<()> {
    let size = chunk(limit);
    if !blocks {
        return send_here(stream, source, size).await;
    }
    let (chunks, mut arriving) = mpsc::channel::<io::Result<Vec<u8>>>(IN_FLIGHT);
    let reader = tokio::task::spawn_blocking(move || read_chunks(source, size, &chunks));
    while let Some(chunk) = arriving.recv().await {
        write_frame(stream, &chunk?).await?;
    }
    reader.await.map_err(io::Error::other)
}

/// Writes `source`'s bytes as frames of `size` bytes, each read on this
/// task as the one before it is sent.
async fn send_here<W: AsyncWrite + Unpin>(
    stream: &mut W,
    mut source: Box<dyn SnapshotSource>,
    size: usize,
) -> io::Result<()> {
    let mut buffer = vec![0; size];
    loop {
        let read = fill(&mut source, &mut buffer)?;
        match buffer.get(..read) {
            Some(chunk) if !chunk.is_empty() => write_frame(stream, chunk).await?,
            _ => return Ok(()),
        }
    }
}

/// Reads the `length` snapshot bytes that follow on `stream`, sent as
/// frames of at most `limit` bytes, into `sink`, and finishes it, written
/// on a blocking thread unless its store never `blocks`; a stream cut
/// short drops it. Returns its length.
pub(super) async fn receive_into<R: AsyncRead + Unpin>(
    stream: &mut R,
    sink: Box<dyn SnapshotSink>,
    length: u64,
    limit: u32,
    blocks: bool,
) -> io::Result<u64> {
    if !blocks {
        return receive_here(stream, sink, (length, limit)).await;
    }
    let (chunks, mut arriving) = mpsc::channel::<Vec<u8>>(IN_FLIGHT);
    let writer = tokio::task::spawn_blocking(move || -> io::Result<u64> {
        let mut sink = sink;
        let mut written: u64 = 0;
        while let Some(chunk) = arriving.blocking_recv() {
            sink.write_all(&chunk)?;
            let size = u64::try_from(chunk.len()).map_err(io::Error::other)?;
            written = written.saturating_add(size);
        }
        if written != length {
            return Err(invalid("snapshot cut short"));
        }
        sink.finish().map_err(io::Error::other)
    });
    let received = forward(stream, (length, limit), &chunks).await;
    drop(chunks);
    let finished = writer.await.map_err(io::Error::other)?;
    received?;
    finished
}

/// Reads the `length` snapshot bytes that follow on `stream` into `sink` on
/// this task, a frame at a time, and finishes it; a stream cut short drops
/// it. Returns its length.
async fn receive_here<R: AsyncRead + Unpin>(
    stream: &mut R,
    mut sink: Box<dyn SnapshotSink>,
    (length, limit): (u64, u32),
) -> io::Result<u64> {
    let mut left = length;
    while left > 0 {
        let part = read_frame(stream, limit).await?;
        left = left_after(left, &part)?;
        sink.write_all(&part)?;
    }
    sink.finish().map_err(io::Error::other)
}

/// The snapshot bytes still to come once `part` came with `left` to come;
/// an empty part, or one past them, does not fit the snapshot.
fn left_after(left: u64, part: &[u8]) -> io::Result<u64> {
    let size = u64::try_from(part.len()).map_err(io::Error::other)?;
    if size == 0 || size > left {
        return Err(invalid("snapshot chunk does not fit the snapshot"));
    }
    Ok(left.saturating_sub(size))
}

/// Reads the `length` snapshot bytes that follow on `stream` and passes
/// them on as they arrive.
async fn forward<R: AsyncRead + Unpin>(
    stream: &mut R,
    (length, limit): (u64, u32),
    chunks: &mpsc::Sender<Vec<u8>>,
) -> io::Result<()> {
    let mut left = length;
    while left > 0 {
        let part = read_frame(stream, limit).await?;
        left = left_after(left, &part)?;
        chunks
            .send(part)
            .await
            .map_err(|_| io::Error::other("snapshot writer stopped"))?;
    }
    Ok(())
}

/// Reads and drops the `length` snapshot bytes that follow on `stream`,
/// keeping the connection in step after a refused snapshot.
pub(super) async fn skip<R: AsyncRead + Unpin>(
    stream: &mut R,
    length: u64,
    limit: u32,
) -> io::Result<()> {
    let mut left = length;
    let mut scratch = Vec::new();
    while left > 0 {
        read_frame_into(stream, limit, &mut scratch).await?;
        left = left_after(left, &scratch)?;
    }
    Ok(())
}
