//! Going on with a backup: whose it is, and where the node's log follows it.

use std::path::Path;
use std::sync::Arc;

use ring::rand::{SecureRandom, SystemRandom};
use wf_storage::backup::{BackupDirectory, BackupError, BackupLog, Base, Tail, identify, identity};
use wf_storage::log::GroupLogError;

use crate::composition::schedule::wall_ms;

use super::copier::Copier;
use super::source::{Parts, Source};

/// Bytes of the last segment compared at once.
const PIECE_BYTES: u64 = 8 * 1024 * 1024;

/// A backup being written.
pub(super) struct Session {
    pub(super) id: String,
    pub(super) directory: BackupDirectory,
    pub(super) copier: Copier,
    /// The newest base.
    pub(super) last: Option<Base>,
    /// Whether the log reaches from that base to here without a gap.
    pub(super) unbroken: bool,
}

/// How the node's log stands to the one backed up.
enum Follows {
    /// It goes on from this segment and offset.
    From(u64, u64),
    /// It is the same, but what comes next is gone.
    Later,
    /// It is another log.
    Not,
}

/// A version 7 UUID: the time, then random bits.
fn version_7(ms: u64, random: [u8; 10]) -> String {
    let [r0, r1, r2, r3, r4, r5, r6, r7, r8, r9] = random.map(u64::from);
    let time = ms & 0xffff_ffff_ffff;
    let high = (r0 << 8 | r1) & 0x0fff;
    let variant = (r2 << 8 | r3) & 0x3fff | 0x8000;
    let low = [r4, r5, r6, r7, r8, r9]
        .into_iter()
        .fold(0_u64, |low, byte| low << 8 | byte);
    format!(
        "{:08x}-{:04x}-7{high:03x}-{variant:04x}-{low:012x}",
        time >> 16,
        time & 0xffff
    )
}

fn new_id(data: &Path) -> Result<String, BackupError> {
    let mut random = [0; 10];
    SystemRandom::new()
        .fill(&mut random)
        .map_err(|_| BackupError::Io("the system gave no random bytes".to_owned()))?;
    let id = version_7(wall_ms(), random);
    identify(data, &id)?;
    Ok(id)
}

fn unread(error: GroupLogError) -> BackupError {
    BackupError::Io(format!("the node's log: {error}"))
}

/// Compares `length` bytes of `segment` between `parts.log` and `backed_up`,
/// reusing two scratch buffers.
fn compare_segment(
    parts: &Parts,
    backed_up: &BackupLog,
    segment: u64,
    length: u64,
) -> Result<Follows, BackupError> {
    let cap = usize::try_from(length.min(PIECE_BYTES))
        .map_err(|_| BackupError::Io("a piece is too large".to_owned()))?;
    let mut ours = vec![0_u8; cap];
    let mut theirs = vec![0_u8; cap];
    let mut offset = 0;
    while offset < length {
        let piece = length.saturating_sub(offset).min(PIECE_BYTES);
        let size = usize::try_from(piece)
            .map_err(|_| BackupError::Io("a piece is too large".to_owned()))?;
        let (Some(our_buf), Some(their_buf)) = (ours.get_mut(..size), theirs.get_mut(..size))
        else {
            return Err(BackupError::Io("a piece is too large".to_owned()));
        };
        let present = parts
            .log
            .read_into(segment, offset, our_buf)
            .map_err(unread)?;
        if !present {
            return Ok(Follows::Later);
        }
        backed_up.read_into(segment, offset, their_buf)?;
        if our_buf != their_buf {
            return Ok(Follows::Not);
        }
        offset = offset.saturating_add(piece);
    }
    Ok(Follows::From(segment, length))
}

/// When `tail.length == 0`, compares `segment - 1` byte-for-byte so continuity
/// is never assumed without comparing real bytes.
fn verify_previous(
    parts: &Parts,
    backed_up: &BackupLog,
    segment: u64,
) -> Result<Option<Follows>, BackupError> {
    let Some(prev) = segment.checked_sub(1) else {
        return Ok(Some(Follows::Later));
    };
    let Some(backed_len) = backed_up.closed_length(prev)? else {
        return Ok(Some(Follows::Later));
    };
    let Some(prev_len) = parts.log.durable_length(prev).map_err(unread)? else {
        return Ok(Some(Follows::Later));
    };
    if backed_len != prev_len {
        return Ok(Some(Follows::Not));
    }
    if backed_len == 0 {
        return Ok(Some(Follows::Later));
    }
    match compare_segment(parts, backed_up, prev, prev_len)? {
        Follows::From(_, _) => Ok(None),
        other => Ok(Some(other)),
    }
}

/// Compares the last segment backed up with the node's.
fn follows(parts: &Parts, backed_up: &BackupLog, tail: Tail) -> Result<Follows, BackupError> {
    let Tail {
        segment,
        length,
        closed,
    } = tail;
    let (current, _) = parts.log.durable_end();
    if segment > current || (closed && segment == current) {
        return Ok(Follows::Not);
    }
    let Some(here) = parts.log.durable_length(segment).map_err(unread)? else {
        return Ok(Follows::Later);
    };
    if here < length || (closed && here != length) {
        return Ok(Follows::Not);
    }
    if length == 0 {
        if let Some(early) = verify_previous(parts, backed_up, segment)? {
            return Ok(early);
        }
    } else if let early @ (Follows::Later | Follows::Not) =
        compare_segment(parts, backed_up, segment, length)?
    {
        return Ok(early);
    }
    Ok(match (closed, segment.checked_add(1)) {
        (true, Some(next)) => Follows::From(next, 0),
        _ => Follows::From(segment, length),
    })
}

impl Session {
    /// Goes on with the backup of the node's data directory in `root`; one
    /// that is of another log, or damaged, is left as it is, and the data
    /// directory takes a new id.
    pub(super) fn resume(root: &Path, parts: &Parts) -> Result<Self, BackupError> {
        let id = match identity(&parts.data) {
            Ok(Some(id)) => id,
            Ok(None) | Err(BackupError::Damaged(_)) => new_id(&parts.data)?,
            Err(error) => return Err(error),
        };
        let why = match Self::with(root, parts, &id) {
            Ok(Some(session)) => return Ok(session),
            Ok(None) => "is of another log than this data directory's".to_owned(),
            Err(BackupError::Damaged(what)) => format!("is damaged ({what})"),
            Err(error) => return Err(error),
        };
        let new = new_id(&parts.data)?;
        tracing::warn!("the backup {id} {why}: it is left as it is, and {new} starts anew");
        Self::with(root, parts, &new)?
            .ok_or_else(|| BackupError::Io("a new backup is not empty".to_owned()))
    }

    /// The backup `id`; `None` when it is of another log.
    fn with(root: &Path, parts: &Parts, id: &str) -> Result<Option<Self>, BackupError> {
        let directory = BackupDirectory::open(root, id)?.with_unsynced(parts.unsynced);
        let mut log = directory.log();
        let last = directory.bases()?.pop();
        let member = matches!(parts.source, Source::Member(_));
        if last
            .as_ref()
            .is_some_and(|base| base.member.is_some() != member)
        {
            return Ok(None);
        }
        let (at, first) = match log.tail()? {
            None => (None, 0),
            Some(tail) => match follows(parts, &log, tail)? {
                Follows::From(segment, offset) => {
                    (Some((segment, offset)), log.unbroken_from(tail.segment)?)
                }
                Follows::Later => (None, 0),
                Follows::Not => return Ok(None),
            },
        };
        let _swept = directory.sweep_orphans();
        let from_entry = log.goes_on_from(last.as_ref().map_or(0, |base| base.segment))?;
        let unbroken = at.is_some() && last.as_ref().is_some_and(|base| base.segment >= first);
        let source = (Arc::clone(&parts.log), log);
        Ok(Some(Self {
            id: id.to_owned(),
            directory,
            copier: Copier::new(source, Arc::clone(&parts.keep), at, (first, from_entry)),
            last,
            unbroken,
        }))
    }

    /// The entry the last base holds, after which a member's log may skip none
    /// for that base to lead to what is copied; the last there can be for a
    /// lone node's log, which skips none. `None` when the log copied does not
    /// go on from that base, or there is none.
    pub(super) fn leads(&self) -> Option<u64> {
        let last = self.last.as_ref();
        let last = last.filter(|_| self.unbroken && self.copier.goes_on())?;
        Some(last.member.map_or(u64::MAX, |member| member.entry))
    }
}

#[cfg(test)]
mod tests {
    use super::version_7;

    #[test]
    fn an_id_is_a_version_7_uuid_of_its_time() {
        assert_eq!(
            version_7(0x0192_e1a0_1234, [0xff; 10]),
            "0192e1a0-1234-7fff-bfff-ffffffffffff"
        );
        assert_eq!(
            version_7(1, [0; 10]),
            "00000000-0001-7000-8000-000000000000"
        );
    }
}
