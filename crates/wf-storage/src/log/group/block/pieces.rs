//! One write's bytes as pieces (ADR-032): a buffer holding block headers,
//! record lengths and short records, and big records handed to the segment
//! where they are, so a big record waiting to be written is held once.

use super::Placed;

/// A record at least this long goes to its segment from where it is, not
/// copied into its write's buffer (ADR-032); shorter ones are copied, so a
/// write of short records is still one append.
pub(super) const IN_PLACE_BYTES: usize = 64 * 1024;

/// One write: its buffer (block headers, record lengths and short records)
/// and its pieces in order, each a range of the buffer or a big record
/// where it is (ADR-032), and where each batch went.
pub(in super::super) struct Encoded<'a> {
    buffer: Vec<u8>,
    spans: Vec<Span<'a>>,
    pub(in super::super) placed: Vec<Placed>,
}

enum Span<'a> {
    Buffer(usize, usize),
    Record(&'a [u8]),
}

impl Encoded<'_> {
    /// The write's bytes, piece by piece.
    pub(in super::super) fn pieces(&self) -> Vec<&[u8]> {
        self.spans
            .iter()
            .map(|span| match span {
                Span::Buffer(start, end) => self.buffer.get(*start..*end).unwrap_or_default(),
                Span::Record(record) => record,
            })
            .collect()
    }

    /// The write's length.
    pub(in super::super) fn len(&self) -> usize {
        self.pieces()
            .iter()
            .fold(0_usize, |total, piece| total.saturating_add(piece.len()))
    }
}

/// A write being encoded.
pub(super) struct Builder<'a> {
    pub(super) buffer: Vec<u8>,
    spans: Vec<Span<'a>>,
    /// Where the buffer's bytes not yet in a span start.
    open: usize,
    /// The bytes of the records written where they are.
    in_place: usize,
}

impl<'a> Builder<'a> {
    /// A write whose buffer takes `copied` bytes.
    pub(super) fn new(copied: usize) -> Self {
        Self {
            buffer: Vec::with_capacity(copied),
            spans: Vec::new(),
            open: 0,
            in_place: 0,
        }
    }

    /// The write, its batches placed.
    pub(super) fn finish(mut self, placed: Vec<Placed>) -> Encoded<'a> {
        self.close();
        Encoded {
            buffer: self.buffer,
            spans: self.spans,
            placed,
        }
    }

    /// The write's length so far.
    pub(super) fn written(&self) -> usize {
        self.buffer.len().saturating_add(self.in_place)
    }

    pub(super) fn in_place(&mut self, record: &'a [u8]) {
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
