//! How far a segment was copied and when: a line for each sync that copied
//! something, `<time ms> <length> open|closed <crc32>`. The segment holds
//! that many bytes durably before its line is written. An open line of a
//! group's member says which entries count, `<time ms> <length> open <from>
//! <applied> <crc32>` (ADR-052).

use super::{BackupError, Base};

/// Which entries of a member's log count at a moment (ADR-052): its log also
/// holds entries that are not committed yet, or never were.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reach {
    /// The entry the log goes on from without a gap: only a snapshot that holds
    /// it leads to this moment.
    pub from: u64,
    /// The last entry the member had applied, so one that is committed.
    pub applied: u64,
}

/// One line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Synced {
    /// When, in milliseconds since 1970: every change durable by then is in
    /// the bytes copied.
    pub(super) time: u64,
    /// The segment's length in the backup.
    pub(super) length: u64,
    /// Whether the segment is whole, so that the next one follows it.
    pub(super) closed: bool,
    /// Which entries count, on an open line of a member's.
    pub(super) reach: Option<Reach>,
}

impl Synced {
    /// Whether this is a moment `base` leads to, so that its log up to here is
    /// a node as it was then: where a copy ended, and for a member's base one
    /// whose snapshot reaches the log and is no later.
    pub(super) fn is_moment_of(&self, base: &Base) -> bool {
        !self.closed
            && match (base.member, self.reach) {
                (None, None) => true,
                (Some(member), Some(reach)) => {
                    reach.from <= member.entry && member.entry <= reach.applied
                }
                _ => false,
            }
    }

    pub(super) fn encode(self) -> String {
        let state = if self.closed { "closed" } else { "open" };
        let reach = self.reach.map_or_else(String::new, |reach| {
            format!(" {} {}", reach.from, reach.applied)
        });
        let line = format!("{} {} {state}{reach}", self.time, self.length);
        let sum = crc32fast::hash(line.as_bytes());
        format!("{line} {sum:08x}\n")
    }

    fn parse(line: &[u8]) -> Option<Self> {
        let (body, sum) = std::str::from_utf8(line).ok()?.rsplit_once(' ')?;
        if sum.len() != 8
            || !sum
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            || u32::from_str_radix(sum, 16) != Ok(crc32fast::hash(body.as_bytes()))
        {
            return None;
        }
        let mut parts = body.split(' ');
        let time = parts.next()?.parse().ok()?;
        let length = parts.next()?.parse().ok()?;
        let closed = match parts.next()? {
            "open" => false,
            "closed" => true,
            _ => return None,
        };
        let reach = match parts.next() {
            Some(from) if !closed => Some(Reach {
                from: from.parse().ok()?,
                applied: parts.next()?.parse().ok()?,
            }),
            Some(_) => return None,
            None => None,
        };
        parts.next().is_none().then_some(Self {
            time,
            length,
            closed,
            reach,
        })
    }

    /// The whole lines of `bytes` and how many bytes they take; when
    /// `allow_torn_tail` is true and no line has closed the segment, a
    /// trailing line without a newline is ignored.
    ///
    /// # Errors
    /// [`BackupError::Damaged`] for any line that was not written so or
    /// breaks segment ordering invariants.
    pub(super) fn parse_all(
        bytes: &[u8],
        allow_torn_tail: bool,
    ) -> Result<(Vec<Self>, usize), BackupError> {
        let mut lines: Vec<Self> = Vec::new();
        let mut good = 0_usize;
        for written in bytes.split_inclusive(|byte| *byte == b'\n') {
            let end = good.saturating_add(written.len());
            let stripped = match written.strip_suffix(b"\n") {
                Some(stripped) => stripped,
                None if allow_torn_tail
                    && end == bytes.len()
                    && !lines.last().is_some_and(|prev| prev.closed) =>
                {
                    break;
                }
                None => {
                    return Err(BackupError::Damaged(format!(
                        "line {} is not whole",
                        lines.len().saturating_add(1)
                    )));
                }
            };
            let Some(line) = Self::parse(stripped) else {
                return Err(BackupError::Damaged(format!(
                    "line {} is not one a backup wrote",
                    lines.len().saturating_add(1)
                )));
            };
            if lines.last().is_some_and(|prev| prev.closed) {
                return Err(BackupError::Damaged(format!(
                    "line {} follows a closed segment",
                    lines.len().saturating_add(1)
                )));
            }
            if lines.last().is_some_and(|prev| line.length < prev.length) {
                return Err(BackupError::Damaged(format!(
                    "line {} is shorter than the one before it",
                    lines.len().saturating_add(1)
                )));
            }
            lines.push(line);
            good = end;
        }
        Ok((lines, good))
    }
}
