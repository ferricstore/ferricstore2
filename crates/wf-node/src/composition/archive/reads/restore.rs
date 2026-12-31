//! `FLOW.ARCHIVE.RESTORE`: a thread of the archive finds the Flow and the shard
//! it belongs to takes it back.

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::restore::Restore;
use wf_application::commands::queue::{Partition, Reply, ServiceError};

use crate::composition::admission::Class;
use crate::composition::router::Router;
use crate::supervision::shard::state::archive as aside;
use crate::supervision::shard::{ArchiveOp, Request};

use super::get::{Held, Wanted, nowhere, whole};
use super::{Passed, Search, Unreadable, ask};

/// Refuses to guess: the last Flow is meant, and `pack` had a later one or may
/// have one.
fn may_be_later(Passed { pack, why, deleted }: &Passed) -> ServiceError {
    let later = if *deleted {
        format!("a later Flow of the id was in {pack} and is deleted")
    } else {
        format!("a later Flow of the id may be in a pack that cannot be read, {pack}: {why}")
    };
    ServiceError::rejected(format!("ERR {later}; TO says which one is meant"))
}

impl Search<'_> {
    /// The Flow to bring back, and the packs that may have a later one.
    fn restorable(
        &self,
        restore: &Restore,
        partition: &Partition,
    ) -> Result<(Held, Unreadable), ServiceError> {
        let (found, unreadable) = self.find(&Wanted {
            id: &restore.id,
            partition: partition.name(),
            finished: restore.finished,
            reader: restore.reader.as_ref(),
        })?;
        let Some(held) = found else {
            nowhere(&unreadable)?;
            return Err(ServiceError::rejected("ERR flow not found".to_owned()));
        };
        match unreadable.first() {
            Some(passed) if restore.finished.to == u64::MAX => Err(may_be_later(passed)),
            _ => Ok((held, unreadable)),
        }
    }
}

/// Answers `FLOW.ARCHIVE.RESTORE`.
pub(in crate::composition) fn restore(router: &Arc<Router>, restore: Restore, reply: Reply<Term>) {
    let partition = Partition::for_new_flow(&restore.id, restore.partition_key.as_deref());
    let index = router.route(&partition);
    if let Err(error) = router.admit([index], Class::New) {
        return reply(Err(error));
    }
    // The archive is the router's, and what waits for its threads the archive's.
    let node = Arc::downgrade(router);
    ask(router, reply, move |search, _, reply| {
        let (held, unreadable) = match search.restorable(&restore, &partition) {
            Ok(found) => found,
            Err(error) => return reply(Err(error)),
        };
        let Some(router) = node.upgrade() else {
            return reply(Err(ServiceError::Unavailable));
        };
        // The search may have taken seconds.
        if let Err(error) = router.admit([index], Class::New) {
            return reply(Err(error));
        }
        let Held { pack, body, .. } = held;
        let restore = aside::Restore {
            key: (partition, restore.id),
            retention_ttl_ms: restore.retention_ttl_ms,
            pack: pack.0.clone().into_bytes(),
            body,
        };
        let done = Box::new(move |told: Result<Term, ServiceError>| {
            reply(told.map(|told| match told {
                Term::Map(fields) => whole(fields, &pack, unreadable),
                other => other,
            }));
        });
        let restore = Box::new(restore);
        router.send(
            index,
            Request::Archive(ArchiveOp::Restore { restore, done }),
        );
    });
}
