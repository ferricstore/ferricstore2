//! Taking a base: a snapshot whose files are held while they are copied, the
//! log going on in between.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use wf_storage::backup::{BackupError, Base, BaseFile, Links};

use crate::composition::schedule::wall_ms;

use super::Backup;
use super::copier::{Copier, gone};
use super::session::Session;
use super::source::Source;

/// Log segments after a base at which the next is due, whatever its age: a
/// restore replays no more, 8 GiB at the default size.
const LONGEST_LOG: u64 = 64;

impl Backup {
    /// Whether the next base is due.
    pub(super) fn due(&self, session: &Session) -> Result<bool, BackupError> {
        let copied = session.copier.from();
        let leads = session.leads().is_some_and(|entry| copied <= entry);
        let Some(last) = session.last.as_ref().filter(|_| leads) else {
            return Ok(true);
        };
        let age = Duration::from_millis(wall_ms().saturating_sub(last.taken));
        let (segment, _) = self.parts.log.durable_end();
        let old =
            age >= self.config.base_every || segment.saturating_sub(last.segment) >= LONGEST_LOG;
        match (&self.parts.source, last.member) {
            // The same snapshot again would hold nothing new.
            (Source::Member(member), Some(base)) => Ok(old && member.has_newer(base.entry)?),
            _ => Ok(old),
        }
    }

    fn prune_cutoff(&self, now: u64) -> u64 {
        let keep = u64::try_from(self.config.keep.as_millis()).unwrap_or(u64::MAX);
        now.saturating_sub(keep)
    }

    fn prune_expired(&self, session: &Session) {
        if session.last.is_some() {
            let _pruned = session.directory.prune(self.prune_cutoff(wall_ms()));
        }
    }

    /// Takes a base: prunes expired bases first so space is freed before
    /// writing, and sweeps orphan files if the attempt fails partway through.
    pub(super) fn base(&self, session: &mut Session) -> Result<(), BackupError> {
        self.prune_expired(session);
        let result = self.take_base(session);
        if result.is_err() {
            let _swept = session.directory.sweep_orphans();
            self.prune_expired(session);
        }
        result
    }

    fn take_base(&self, session: &mut Session) -> Result<(), BackupError> {
        let started = Instant::now();
        let held = self
            .parts
            .hold(session.last.as_ref().map(|last| last.snapshot))?;
        let first = self.parts.mark(&self.stopping)?;
        session.copier.starts(held.segment);
        session.copier.copy(&first)?;
        session.copier.holds(held.segment, first.end)?;
        let files = self.store(session, &held.links)?;
        // What came meanwhile; the base is whole without it.
        if let Ok(mark) = self.parts.mark(&self.stopping) {
            session.copier.copy(&mark)?;
        }
        session.copier.holds(held.segment, first.end)?;
        let base = Base {
            id: session.id.clone(),
            release: env!("CARGO_PKG_VERSION").to_owned(),
            member: held.member,
            taken: first.time,
            shards: self.parts.shards,
            snapshot: held.number,
            segment: held.segment,
            ready: first.end,
            files,
        };
        session.directory.finish(&base)?;
        let bytes = base
            .files
            .iter()
            .fold(0_u64, |total, file| total.saturating_add(file.length));
        tracing::info!(
            "backed up a base: snapshot {}, {} files, {bytes} bytes, in {} ms",
            base.member.map_or(base.snapshot, |member| member.entry),
            base.files.len(),
            started.elapsed().as_millis()
        );
        let from = self.prune_cutoff(base.taken);
        session.last = Some(base);
        session.unbroken = true;
        session.directory.prune(from)
    }

    /// Copies the files `links` holds, but for those the last base has.
    fn store(&self, session: &mut Session, links: &Links) -> Result<Vec<BaseFile>, BackupError> {
        let known: HashMap<_, _> = session
            .last
            .iter()
            .flat_map(|base| &base.files)
            .map(|file| {
                (
                    (file.path.as_str(), file.length, file.modified),
                    &file.digest,
                )
            })
            .collect();
        let leads = session.leads();
        let Session {
            directory, copier, ..
        } = session;
        let mut buffer = Vec::new();
        let mut between = || self.between(copier, leads);
        let mut out = Vec::with_capacity(links.files().len());
        for file in links.files() {
            let same = known
                .get(&(file.path.as_str(), file.length, file.modified))
                .filter(|digest| directory.stores(digest));
            let digest = if let Some(digest) = same {
                (*digest).clone()
            } else {
                directory.store_into(&file.held, file.length, &mut buffer, &mut between)?
            };
            out.push(BaseFile {
                digest,
                length: file.length,
                modified: file.modified,
                path: file.path.clone(),
            });
        }
        Ok(out)
    }

    /// Between the pieces of a long copy the log goes on, and a stopping node
    /// gives the base up. The last base `leads` to what is copied meanwhile
    /// while the log skips no entry after that one.
    fn between(&self, copier: &mut Copier, leads: Option<u64>) -> Result<(), BackupError> {
        if self.stopped() {
            return Err(BackupError::Stopped);
        }
        if copier.since() < self.config.sync {
            return Ok(());
        }
        let Ok(mark) = self.parts.mark(&self.stopping) else {
            // The next turn says so; the base needs no more log.
            copier.passed();
            return Ok(());
        };
        copier.copy(&mark)?;
        if !copier.goes_on() {
            return Err(gone());
        }
        if leads.is_some_and(|entry| copier.from() <= entry) {
            self.standing().copied = Some(mark.time);
        }
        Ok(())
    }
}
