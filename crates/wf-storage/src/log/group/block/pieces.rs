//! One write's bytes as pieces (ADR-032): a buffer holding block headers,
//! record lengths and short records, and big records handed to the segment
//! where they are, so a big record waiting to be written is held once.

use std::io;

use super::super::storage::SegmentWriter;
use super::Placed;

/// A record at least this long goes to its segment from where it is, not
/// copied into its write's buffer (ADR-032); shorter ones are copied, so a
/// write of short records is still one append.
pub(in super::super) const IN_PLACE_BYTES: usize = 64 * 1024;

/// Largest retained scratch buffer capacity across flush rounds (4 MiB).
const MAX_RETAINED_BUFFER: usize = 4 * 1024 * 1024;

/// One planned block within a write: the range of batches it covers, total
/// record count, and payload bytes.
#[derive(Clone, Copy)]
pub(super) struct BlockPlan {
    pub(super) first_batch: usize,
    pub(super) end_batch: usize,
    pub(super) records: usize,
    pub(super) payload: usize,
}

/// Reusable scratch buffers held by the group log writer thread across rounds.
#[derive(Default)]
pub(in super::super) struct Scratch {
    pub(super) buffer: Vec<u8>,
    pub(super) blocks: Vec<BlockPlan>,
    pub(in super::super) placed: Vec<Placed>,
}

impl Scratch {
    /// Clears scratch buffers and trims oversized allocations after a spike.
    pub(in super::super) fn reset(&mut self) {
        self.buffer.clear();
        if self.buffer.capacity() > MAX_RETAINED_BUFFER {
            self.buffer.shrink_to(MAX_RETAINED_BUFFER);
        }
        self.blocks.clear();
        if self.blocks.capacity() > 1024 {
            self.blocks.shrink_to(1024);
        }
        self.placed.clear();
        if self.placed.capacity() > 4096 {
            self.placed.shrink_to(4096);
        }
    }
}

/// One write: its pieces in order, each a range of the scratch buffer or a
/// big record where it is (ADR-032), and its total byte length.
pub(in super::super) struct Encoded<'a> {
    buffer: &'a [u8],
    spans: Spans<'a>,
    total_len: usize,
}

enum Span<'a> {
    Buffer(usize, usize),
    Record(&'a [u8]),
}

/// Inline single-span representation so normal WAL flushes (all records below
/// [`IN_PLACE_BYTES`]) allocate zero heap vectors for spans.
enum Spans<'a> {
    Empty,
    One(Span<'a>),
    Many(Vec<Span<'a>>),
}

impl<'a> Spans<'a> {
    fn push(&mut self, span: Span<'a>) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(span),
            Self::One(first) => *self = Self::Many(vec![first, span]),
            Self::Many(mut list) => {
                list.push(span);
                *self = Self::Many(list);
            }
        }
    }
}

impl Encoded<'_> {
    /// Writes all pieces to `writer` without allocating for the common
    /// single-buffer case.
    pub(in super::super) fn write_to(&self, writer: &mut dyn SegmentWriter) -> io::Result<()> {
        match &self.spans {
            Spans::Empty => Ok(()),
            Spans::One(Span::Buffer(start, end)) => {
                let slice = self.buffer.get(*start..*end).unwrap_or_default();
                writer.append_all(&[slice])
            }
            Spans::One(Span::Record(record)) => writer.append_all(&[*record]),
            Spans::Many(spans) => {
                let pieces: Vec<&[u8]> = spans
                    .iter()
                    .map(|span| match span {
                        Span::Buffer(start, end) => {
                            self.buffer.get(*start..*end).unwrap_or_default()
                        }
                        Span::Record(record) => record,
                    })
                    .collect();
                writer.append_all(&pieces)
            }
        }
    }

    /// The write's total length in bytes.
    pub(in super::super) const fn len(&self) -> usize {
        self.total_len
    }
}

/// A write being encoded into a reusable buffer.
pub(super) struct Builder<'buf, 'rec> {
    pub(super) buffer: &'buf mut Vec<u8>,
    spans: Spans<'rec>,
    /// Where the buffer's bytes not yet in a span start.
    open: usize,
    /// The bytes of the records written where they are.
    in_place: usize,
}

impl<'buf, 'rec> Builder<'buf, 'rec> {
    /// Begins a write in `buffer`, reserving `copied` bytes.
    pub(super) fn new(buffer: &'buf mut Vec<u8>, copied: usize) -> Self {
        buffer.clear();
        buffer.reserve(copied);
        Self {
            buffer,
            spans: Spans::Empty,
            open: 0,
            in_place: 0,
        }
    }

    /// Finishes the write, borrowing `buffer` and big records for writing.
    pub(super) fn finish(mut self) -> Encoded<'rec>
    where
        'buf: 'rec,
    {
        self.close();
        let total_len = self.written();
        Encoded {
            buffer: self.buffer.as_slice(),
            spans: self.spans,
            total_len,
        }
    }

    /// The write's length so far.
    pub(super) fn written(&self) -> usize {
        self.buffer.len().saturating_add(self.in_place)
    }

    pub(super) fn in_place(&mut self, record: &'rec [u8]) {
        self.close();
        self.spans.push(Span::Record(record));
        self.in_place = self.in_place.saturating_add(record.len());
    }

    /// Ends the buffer's current piece.
    fn close(&mut self) {
        if self.open < self.buffer.len() {
            self.spans.push(Span::Buffer(self.open, self.buffer.len()));
            self.open = self.buffer.len();
        }
    }
}
