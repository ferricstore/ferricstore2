//! An image written in blocks (ADR-054): a shard hands over each block as it
//! fills, so nothing holds an image whole. A block ends where an item ends: a
//! section's count, a record, a shared value, a stub.

/// What a block takes before the next one begins.
pub(crate) const BLOCK: usize = 1024 * 1024;
/// Room for the item a block ends with, so that most blocks never grow.
const LAST: usize = BLOCK / 4;

/// What the sections of an image are written to.
pub(crate) trait Cut {
    /// Where the item in hand goes.
    fn out(&mut self) -> &mut Vec<u8>;

    /// An item ended; `None` when nothing takes the image any more.
    fn cut(&mut self) -> Option<()>;
}

/// An image, or a part of one, in one piece.
impl Cut for Vec<u8> {
    fn out(&mut self) -> &mut Vec<u8> {
        self
    }

    fn cut(&mut self) -> Option<()> {
        Some(())
    }
}

/// An image cut into blocks, each sent as it fills.
pub(crate) struct Blocks<'a> {
    next: Vec<u8>,
    /// Takes a block; whether it did.
    send: &'a mut dyn FnMut(Vec<u8>) -> bool,
}

impl<'a> Blocks<'a> {
    /// Begins an image of about `expected` bytes.
    pub(crate) fn new(expected: usize, send: &'a mut dyn FnMut(Vec<u8>) -> bool) -> Self {
        Self {
            next: Vec::with_capacity(expected.min(BLOCK + LAST)),
            send,
        }
    }

    /// Sends the last block.
    pub(crate) fn end(mut self) -> Option<()> {
        self.next.is_empty().then_some(()).or_else(|| self.send(0))
    }

    /// Sends the block in hand and begins one with room for `capacity`.
    fn send(&mut self, capacity: usize) -> Option<()> {
        let mut block = std::mem::replace(&mut self.next, Vec::with_capacity(capacity));
        // It waits in memory: a big item left it up to twice its size.
        if block.capacity().saturating_sub(block.len()) > 2 * LAST {
            block.shrink_to_fit();
        }
        (self.send)(block).then_some(())
    }
}

impl Cut for Blocks<'_> {
    fn out(&mut self) -> &mut Vec<u8> {
        &mut self.next
    }

    fn cut(&mut self) -> Option<()> {
        if self.next.len() < BLOCK {
            return Some(());
        }
        self.send(BLOCK + LAST)
    }
}
