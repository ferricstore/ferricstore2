//! The images of a snapshot between their capture and its file (ADR-054):
//! what a snapshot's header says is known once every image is there.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use super::{SnapshotError, SnapshotFiles, unavailable};
use crate::unsynced::Unsynced;

/// The name the blocks past the room are written under, for as long as it
/// takes to remove it.
const SPOOL: &str = "gathered.tmp";

#[derive(Debug)]
enum Block {
    Held(Vec<u8>),
    Spooled { offset: u64, length: usize },
}

impl Block {
    const fn length(&self) -> usize {
        match self {
            Self::Held(bytes) => bytes.len(),
            Self::Spooled { length, .. } => *length,
        }
    }
}

/// The blocks not in memory, one after another.
#[derive(Debug)]
struct Spool {
    file: File,
    end: u64,
    unsynced: Unsynced,
}

/// Images gathered block by block: in memory while there is room, and past
/// it in a file without a name, which is gone however the process ends.
#[derive(Debug)]
pub struct Gathered {
    directory: PathBuf,
    unsynced: Unsynced,
    room: usize,
    held: usize,
    images: Vec<Vec<Block>>,
    spool: Option<Spool>,
}

impl SnapshotFiles {
    /// Begins to gather `images` images, at most `room` bytes of them in
    /// memory. As much of the others may wait for the disk: it is there for
    /// both (ADR-056).
    #[must_use]
    pub fn gather(&self, images: usize, room: usize) -> Gathered {
        Gathered {
            directory: self.directory.clone(),
            unsynced: self.unsynced.or_at_most(room),
            room,
            held: 0,
            images: (0..images).map(|_| Vec::new()).collect(),
            spool: None,
        }
    }
}

impl Gathered {
    /// Adds the next block of `image`.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when it cannot be kept, or there is no
    /// such image.
    pub fn push(&mut self, image: usize, block: Vec<u8>) -> Result<(), SnapshotError> {
        if image >= self.images.len() {
            return Err(SnapshotError::Unavailable);
        }
        let held = self.held.saturating_add(block.len());
        let block = if held <= self.room {
            self.held = held;
            Block::Held(block)
        } else {
            self.spool(&block)?
        };
        let blocks = self
            .images
            .get_mut(image)
            .ok_or(SnapshotError::Unavailable)?;
        blocks.push(block);
        Ok(())
    }

    fn spool(&mut self, block: &[u8]) -> Result<Block, SnapshotError> {
        let spool = match &mut self.spool {
            Some(spool) => spool,
            none => none.insert(Spool {
                file: nameless(self.directory.join(SPOOL)).map_err(unavailable)?,
                end: 0,
                unsynced: self.unsynced,
            }),
        };
        spool.file.write_all(block).map_err(unavailable)?;
        // Not to outlive a crash: what waits for the disk stays in memory.
        if spool.unsynced.due(block.len()) {
            spool.file.sync_data().map_err(unavailable)?;
        }
        let offset = spool.end;
        let length = u64::try_from(block.len()).map_err(|_| SnapshotError::Unavailable)?;
        spool.end = offset.saturating_add(length);
        Ok(Block::Spooled {
            offset,
            length: block.len(),
        })
    }

    /// The bytes held in memory.
    #[must_use]
    pub const fn held(&self) -> usize {
        self.held
    }

    /// The bytes of `image`.
    #[must_use]
    pub fn length(&self, image: usize) -> u64 {
        let blocks = self.images.get(image).into_iter().flatten();
        blocks.fold(0, |length, block| {
            length.saturating_add(u64::try_from(block.length()).unwrap_or(u64::MAX))
        })
    }

    /// Hands `each` the blocks of `image` in the order they came, each gone
    /// once it was handed over.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when one cannot be read back, and the
    /// first error of `each`.
    pub fn take<E: From<SnapshotError>>(
        &mut self,
        image: usize,
        mut each: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let blocks = self
            .images
            .get_mut(image)
            .ok_or(SnapshotError::Unavailable)?;
        let mut read = Vec::new();
        for block in std::mem::take(blocks) {
            match block {
                Block::Held(bytes) => {
                    each(&bytes)?;
                    self.held = self.held.saturating_sub(bytes.len());
                }
                Block::Spooled { offset, length } => {
                    read.resize(length, 0);
                    self.read(offset, &mut read)?;
                    each(&read)?;
                }
            }
        }
        Ok(())
    }

    fn read(&self, offset: u64, into: &mut [u8]) -> Result<(), SnapshotError> {
        let spool = self.spool.as_ref().ok_or(SnapshotError::Unavailable)?;
        spool.file.read_exact_at(into, offset).map_err(unavailable)
    }
}

/// A file with no name left, made at `path`.
fn nameless(path: PathBuf) -> std::io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)?;
    fs::remove_file(path)?;
    Ok(file)
}
