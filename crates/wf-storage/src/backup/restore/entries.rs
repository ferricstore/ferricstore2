//! The committed entries of a member's backup (ADR-052), found again in a copy
//! of its log, which also holds entries that were not committed yet, or lost.

use std::fs::File;
use std::io::{self, BufReader};

use crate::log::{Committed, GroupLogLimits, stream_records};

use super::super::{BackupError, at, damaged};
use super::{Backup, Moment};

/// Bytes read of a segment at once.
const READ_BYTES: usize = 256 * 1024;

impl Backup {
    /// Gives `each` the entries of `moment` after its base's snapshot, in
    /// order: those the member had applied, so none that was replaced. The log
    /// is read twice, checked each time.
    ///
    /// # Errors
    /// [`BackupError::Damaged`] when a block or an entry is not there,
    /// [`BackupError::Refused`] for a lone node's backup, which has none,
    /// [`BackupError::Io`], and what `each` refuses.
    pub fn entries(
        &self,
        moment: &Moment,
        limits: GroupLogLimits,
        each: &mut dyn FnMut(&[u8]) -> Result<(), BackupError>,
    ) -> Result<(), BackupError> {
        let (Some(member), Some(applied)) = (moment.base.member, moment.applied) else {
            return Err(BackupError::Refused(
                "a lone node's backup holds no entries of a group".to_owned(),
            ));
        };
        let mut committed = Committed::between(member.entry, applied);
        self.records(moment, limits, &mut |record| {
            if committed.note(record) {
                Ok(())
            } else {
                Err(BackupError::Damaged("a record no member writes".to_owned()))
            }
        })?;
        let mut places = committed.places().map_err(|entry| {
            BackupError::Damaged(format!(
                "{}: entry {entry} of the log is missing",
                self.directory.display()
            ))
        })?;
        self.records(moment, limits, &mut |record| match places.take(record) {
            Some(entry) => each(entry),
            None => Ok(()),
        })
    }

    /// Gives `each` every record of `moment`'s log.
    fn records(
        &self,
        moment: &Moment,
        limits: GroupLogLimits,
        each: &mut dyn FnMut(&[u8]) -> Result<(), BackupError>,
    ) -> Result<(), BackupError> {
        let mut buffer = Vec::new();
        for (_, source, length) in self.segments(moment)? {
            let file = File::open(&source).map_err(at(&source))?;
            let mut reader = BufReader::with_capacity(READ_BYTES, file);
            let mut refused = Ok(());
            let mut note = |record: &[u8]| {
                refused = each(record);
                match refused {
                    Ok(()) => Ok(()),
                    Err(_) => Err(io::Error::other("refused")),
                }
            };
            let largest = limits.max_block_bytes;
            let whole = stream_records(&mut reader, length, largest, &mut buffer, &mut note);
            refused?;
            if !whole.map_err(at(&source))? {
                return Err(damaged(&source, "its blocks are not whole"));
            }
        }
        Ok(())
    }
}
