//! `FLOW.RETENTION_CLEANUP` across the shards (ADR-014 step 9): one shard
//! at a time from the continuation's shard, each given what is left of the
//! limit; when the limit runs out the reply names the shard to resume at.

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::cleanup::{self, Cleaned, RetentionCleanup};
use wf_application::commands::queue::{Reply, ServiceError};

use crate::supervision::shard::Request;

use super::router::Router;

/// The shard to ask next, or none when the limit ran out before `shard` was
/// done.
fn after(shard: u16, cleaned: Cleaned, left: u64) -> Option<u16> {
    if left == 0 && cleaned.more {
        return None;
    }
    // Those that wait for the archive (ADR-068) end its turn before the limit.
    let got_on = cleaned.taken().saturating_add(cleaned.aside) > 0;
    let same = cleaned.more && got_on;
    Some(if same { shard } else { shard.saturating_add(1) })
}

/// Runs a cleanup from `request.from_shard`.
pub(super) fn run(router: &Arc<Router>, request: &RetentionCleanup, reply: Reply<Term>) {
    step(
        router,
        (request.from_shard, request.limit),
        (request.now_ms, Cleaned::default()),
        reply,
    );
}

fn step(
    router: &Arc<Router>,
    (shard, left): (u16, u64),
    (now_ms, total): (Option<u64>, Cleaned),
    reply: Reply<Term>,
) {
    if usize::from(shard) >= router.shards.len() {
        return reply(Ok(cleanup::reply(total, None)));
    }
    let next = Arc::clone(router);
    router.send(
        usize::from(shard),
        Request::Cleanup {
            now_ms,
            limit: left,
            done: Box::new(move |result: Result<Cleaned, ServiceError>| match result {
                Ok(cleaned) => {
                    let total = total.plus(cleaned);
                    let left = left.saturating_sub(cleaned.taken());
                    match after(shard, cleaned, left) {
                        Some(shard) => step(&next, (shard, left), (now_ms, total), reply),
                        None => reply(Ok(cleanup::reply(total, Some(shard)))),
                    }
                }
                Err(error) => reply(Err(error)),
            }),
        },
    );
}

#[cfg(test)]
mod tests {
    use super::{Cleaned, after};

    #[test]
    fn a_shard_is_left_once_it_is_done_or_gets_nowhere() {
        let done = Cleaned::default();
        let more = Cleaned { more: true, ..done };
        assert_eq!(after(2, done, 5), Some(3));
        // With the limit used up, later shards are asked with none left: the
        // first with work due is where the continuation resumes.
        assert_eq!(after(2, done, 0), Some(3));
        assert_eq!(after(2, more, 0), None);
        // Those ahead that wait for the archive took all its turn.
        let aside = Cleaned { aside: 9, ..more };
        assert_eq!(after(2, aside, 5), Some(2));
        let gone = Cleaned { flows: 1, ..more };
        assert_eq!(after(2, gone, 5), Some(2));
        assert_eq!(after(2, aside, 0), None);
        assert_eq!(after(2, more, 5), Some(3));
    }
}
