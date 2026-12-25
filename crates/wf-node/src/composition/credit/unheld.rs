//! The places of running limits that no Flow holds when this node starts to
//! decide (ADR-014 step 15d). The one that decided before it, or this node
//! before it stopped, may have spent places it had not handed out: kept for
//! later claims, or for a claim it did not finish. It may also not have
//! delivered the release of a Flow that was done. All workers of a type share
//! one lease, which never ends on a busy type, so nothing else frees them.
//!
//! Which places are in use and which Flows hold one is read before any shard
//! serves, so no claim of this node is among them. Limits that clients name
//! stay as they are: a client may hold their credits itself.

use std::collections::HashSet;
use std::sync::Arc;

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::queue::ServiceError;

use crate::supervision::shard::state::ShardState;
use crate::supervision::shard::{Done, LimitOp, Request};

use super::super::gather::ItemGather;
use super::super::router::Router;

/// The limits these credits are of.
fn scopes(in_use: &[Credit]) -> HashSet<Vec<u8>> {
    in_use.iter().map(|credit| credit.scope.clone()).collect()
}

/// The credits in use that are not held.
fn unheld(mut in_use: Vec<Credit>, held: impl IntoIterator<Item = Vec<u8>>) -> Vec<Credit> {
    let held: HashSet<Vec<u8>> = held.into_iter().collect();
    in_use.retain(|credit| !held.contains(&credit.reservation_id));
    in_use
}

/// The places no Flow holds on a node outside a group, before its shards run.
pub(crate) fn among(states: &[ShardState]) -> Vec<Credit> {
    let in_use: Vec<Credit> = states
        .iter()
        .flat_map(ShardState::running_credits_in_use)
        .collect();
    if in_use.is_empty() {
        return in_use;
    }
    let scopes = scopes(&in_use);
    let held = states
        .iter()
        .flat_map(|state| state.running_credits_held(&scopes));
    unheld(in_use, held)
}

/// Asks every shard, and joins their answers.
fn ask<T: Send + 'static>(
    router: &Router,
    request: impl Fn(Done<Vec<T>>) -> LimitOp,
    then: impl FnOnce(Result<Vec<T>, ServiceError>) + Send + 'static,
) {
    let shards = router.shards.len();
    let joined = Box::new(move |parts: Result<Vec<Vec<T>>, ServiceError>| {
        then(parts.map(|parts| parts.into_iter().flatten().collect()));
    });
    let gather = Arc::new(ItemGather::new(shards, shards, joined));
    for index in 0..shards {
        let gather = Arc::clone(&gather);
        let done = Box::new(move |part: Result<Vec<T>, ServiceError>| {
            gather.part(part.map(|part| vec![(index, part)]));
        });
        router.send(index, Request::Limit(request(done)));
    }
}

/// Calls `then` with the places no Flow holds, on a member that takes over,
/// before its shards serve. A shard that does not answer frees nothing.
pub(crate) fn find(router: &Arc<Router>, then: impl FnOnce(Vec<Credit>) + Send + 'static) {
    let again = Arc::downgrade(router);
    ask(
        router,
        |done| LimitOp::InUse { done },
        move |in_use| {
            let (Ok(in_use), Some(router)) = (in_use, again.upgrade()) else {
                return then(Vec::new());
            };
            if in_use.is_empty() {
                return then(in_use);
            }
            let scopes = Arc::new(scopes(&in_use));
            ask(
                &router,
                |done| LimitOp::Held {
                    scopes: Arc::clone(&scopes),
                    done,
                },
                move |held| then(held.map_or_else(|_| Vec::new(), |held| unheld(in_use, held))),
            );
        },
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use wf_application::commands::flow::governance::Command;
    use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op};
    use wf_application::commands::flow::governance::policy::running_scope;
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::among;
    use crate::supervision::shard::command::{DeltaLogged, Logged, RoundLog};
    use crate::supervision::shard::state::ShardState;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn shard(tag: &str) -> TestResult<ShardState> {
        let name = format!("wf-unheld-{}-{tag}", std::process::id());
        let store = ColdStore::open(&std::env::temp_dir().join(name))
            .map_err(|error| format!("{error:?}"))?;
        let queue = ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?;
        let cold = (store, Arc::new(queue), (16 * 1024, Duration::ZERO));
        Ok(ShardState::new(60_000, cold))
    }

    /// Spends `amount` of the ten places of `scope` on `shard`.
    fn spend(shard: &mut ShardState, scope: &[u8], amount: u64) -> TestResult<Vec<Vec<u8>>> {
        let ten = Configuration {
            limit: Some(10),
            ..Configuration::default()
        };
        let command = |op, amount, configuration| {
            let fields = Fields {
                amount,
                ttl_ms: Some(60_000),
                now_ms: Some(1_000),
                configuration,
                ..Fields::default()
            };
            limit::Command::internal(op, scope.to_vec(), 0, fields, Configuration::default())
        };
        let mut log = RoundLog::default();
        shard.limit_lease_fast_into(1_000, &command(Op::Lease, 10, ten), &mut log)?;
        let taking = command(Op::Spend, amount, Configuration::default());
        Ok(shard.limit_spend_fast_into(1_000, &taking, &mut log)?.ids)
    }

    /// Makes a Flow `id` of type `jobs` that runs on `reservation`.
    fn run_on(shard: &mut ShardState, id: &[u8], reservation: &[u8]) -> TestResult {
        let partition = Partition::parse(b"p");
        let changes = [
            Logged::Create {
                now: 1_000,
                partition: partition.clone(),
                id: id.to_vec(),
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: None,
                priority: 0,
            },
            Logged::Delta(DeltaLogged::ClaimCredited {
                now: 1_000,
                partition,
                id: id.to_vec(),
                expected_state: b"queued".to_vec(),
                worker: b"w".to_vec(),
                token: b"token".to_vec(),
                lease_ms: 60_000,
                reclaim: false,
                scope: running_scope(b"jobs"),
                shard_id: 0,
                reservation_id: reservation.to_vec(),
            }),
        ];
        for change in &changes {
            shard.apply(change).map_err(|error| format!("{error:?}"))?;
        }
        Ok(())
    }

    /// Of four places in use, one is held by a Flow that runs, one by a Flow
    /// that is done and whose release was not delivered, and two by none. The
    /// limit a client named is its own affair.
    #[test]
    fn the_places_of_running_limits_that_no_flow_holds_are_found() -> TestResult {
        let (mut limits, mut flows) = (shard("limits")?, shard("flows")?);
        let ids = spend(&mut limits, &running_scope(b"jobs"), 4)?;
        let _client = spend(&mut limits, b"old-db", 2)?;
        let [runs, done, ..] = ids.as_slice() else {
            return Err("four reservations expected".into());
        };
        run_on(&mut flows, b"runs", runs)?;
        run_on(&mut flows, b"done", done)?;
        flows
            .apply(&Logged::Complete {
                now: 2_000,
                partition: Partition::parse(b"p"),
                id: b"done".to_vec(),
                token: b"token".to_vec(),
                fence: 1,
                result: None,
            })
            .map_err(|error| format!("{error:?}"))?;

        let found = |states: &[ShardState]| {
            let credits = among(states).into_iter();
            let mut found: Vec<Vec<u8>> = credits.map(|credit| credit.reservation_id).collect();
            found.sort();
            found
        };
        let expected = ids.get(1..).unwrap_or_default();
        let mut states = [limits, flows];
        assert_eq!(found(&states), expected);

        // The same from the stored form alone, as a node that opens reads it.
        let mut stored = shard("stored")?;
        let list = Command::LimitList(limit::List {
            limit: 16,
            scopes: None,
            now_ms: None,
        });
        let [limits, _] = &mut states;
        let _flushed = limits.governance_select(&list, 1_000);
        for (tag, name, value) in limits.governance_records() {
            let restored = stored.restore_governance(tag, name, Some(value.to_vec()));
            restored.map_err(|error| format!("{error:?}"))?;
        }
        *limits = stored;
        assert_eq!(found(&states), expected);
        Ok(())
    }
}
