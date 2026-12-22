//! `FLOW.RELEASE` (ADR-048): a worker that must stop hands its Flow back at
//! once, with no attempt spent, the fence raised and the release counted.

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{ClaimedFlow, QueueService, ServiceError};
use wf_domain::value::DomainError;
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn text(value: &str) -> Term {
    Term::text(value)
}

type Answer = Result<Term, ServiceError>;

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Answer> {
    match flow::parse(name, &map(entries)) {
        Ok(command) => call(|reply| node.execute(command, reply)),
        Err(error) => Ok(Err(error)),
    }
}

fn field(record: &Term, key: &str) -> Term {
    record.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
}

fn create(node: &QueueNode, ids: &[&str]) -> TestResult {
    for id in ids {
        run(
            node,
            "FLOW.CREATE",
            &[
                ("id", text(id)),
                ("type", text("t")),
                ("state", text("work")),
                ("partition_key", text("p")),
                ("payload", text("pay")),
                ("run_at_ms", Term::Int(1_000)),
                ("now_ms", Term::Int(1_000)),
            ],
        )??;
    }
    Ok(())
}

/// Claims every due Flow of partition `p` at `now` for `worker`.
fn claim(node: &QueueNode, worker: &str, now: i64) -> TestResult<Vec<ClaimedFlow>> {
    let claim = flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &map(&[
            ("type", text("t")),
            ("worker", text(worker)),
            ("lease_ms", Term::Int(600_000)),
            ("now_ms", Term::Int(now)),
            ("limit", Term::Int(10)),
            ("partition_key", text("p")),
        ]),
    )?;
    Ok(call(|reply| {
        QueueService::claim(node, claim.request, reply);
    })??)
}

/// The one Flow a claim at `now` answers.
fn claim_one(node: &QueueNode, worker: &str, now: i64) -> TestResult<ClaimedFlow> {
    let mut jobs = claim(node, worker, now)?;
    let job = jobs.pop().ok_or("nothing is due")?;
    assert!(jobs.is_empty(), "more than one is due");
    Ok(job)
}

/// The options that show `job`'s lease, at `now`.
fn held(job: &ClaimedFlow, now: i64) -> TestResult<Vec<(&'static str, Term)>> {
    Ok(vec![
        ("id", Term::Bin(job.id.clone())),
        ("partition_key", text("p")),
        ("lease_token", Term::Bin(job.lease_token.clone())),
        ("fencing_token", Term::Int(i64::try_from(job.fence)?)),
        ("now_ms", Term::Int(now)),
    ])
}

fn release(
    node: &QueueNode,
    job: &ClaimedFlow,
    now: i64,
    more: &[(&'static str, Term)],
) -> TestResult<Answer> {
    let mut entries = held(job, now)?;
    entries.extend_from_slice(more);
    run(node, "FLOW.RELEASE", &entries)
}

fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
    Ok(run(
        node,
        "FLOW.GET",
        &[("id", text(id)), ("partition_key", text("p"))],
    )??)
}

/// The fields of the Flow's history events, oldest first.
fn events(node: &QueueNode, id: &str) -> TestResult<Vec<Term>> {
    let Term::List(events) = run(
        node,
        "FLOW.HISTORY",
        &[("id", text(id)), ("partition_key", text("p"))],
    )??
    else {
        return Err("no list of events".into());
    };
    events
        .into_iter()
        .map(|event| match event {
            Term::List(mut pair) => pair.pop().ok_or_else(|| "an empty event".into()),
            other => Err(format!("not an event: {other:?}").into()),
        })
        .collect()
}

fn limit(node: &QueueNode, max: Term) -> TestResult<Answer> {
    run(
        node,
        "FLOW.POLICY.SET",
        &[("type", text("t")), ("max_releases", max)],
    )
}

const STALE: Answer = Err(ServiceError::Domain(DomainError::StaleLease));

#[test]
fn a_released_flow_is_due_at_once_with_no_attempt_and_a_raised_fence() -> TestResult {
    let path = directory("flow-release")?;
    let node = open(&path, 2)?;
    create(&node, &["a"])?;
    let job = claim_one(&node, "w1", 1_001)?;
    let before = get(&node, "a")?;
    let why = [("reason", text("preempted"))];
    assert_eq!(release(&node, &job, 1_002, &why)?, Ok(text("OK")));

    let after = get(&node, "a")?;
    assert_eq!(field(&after, "state"), text("work"));
    assert_eq!(field(&after, "attempts"), Term::Int(0));
    assert_eq!(field(&after, "next_run_at_ms"), Term::Int(1_002));
    assert_eq!(field(&after, "lease_token"), Term::Nil);
    assert_eq!(field(&after, "error_ref"), Term::Nil);
    assert_eq!(field(&after, "releases"), Term::Int(1));
    assert_eq!(field(&before, "releases"), Term::Nil);
    let fence = i64::try_from(job.fence)?;
    assert_eq!(field(&after, "fencing_token"), Term::Int(fence + 1));

    let events = events(&node, "a")?;
    let last = events.last().ok_or("no event")?;
    assert_eq!(field(last, "event"), text("released"));
    assert_eq!(field(last, "reason"), text("preempted"));
    assert_eq!(field(last, "state"), text("work"));

    // Another worker has it at the same moment, under a fence of its own.
    let next = claim_one(&node, "w2", 1_002)?;
    assert_eq!(next.fence, job.fence + 2);
    // Nothing the first worker still sends is accepted.
    for late in [
        ("FLOW.COMPLETE", vec![]),
        ("FLOW.RETRY", vec![]),
        ("FLOW.RELEASE", vec![]),
        (
            "FLOW.TRANSITION",
            vec![("from_state", text("running")), ("to_state", text("next"))],
        ),
    ] {
        let mut entries = held(&job, 1_003)?;
        entries.extend(late.1);
        assert_eq!(run(&node, late.0, &entries)?, STALE, "{}", late.0);
    }
    Ok(())
}

#[test]
fn a_release_sent_again_changes_nothing() -> TestResult {
    let path = directory("flow-release-again")?;
    let node = open(&path, 2)?;
    create(&node, &["a"])?;
    let job = claim_one(&node, "w1", 1_001)?;
    assert_eq!(release(&node, &job, 1_002, &[])?, Ok(text("OK")));
    let after = get(&node, "a")?;
    assert_eq!(release(&node, &job, 1_005, &[])?, Ok(text("OK")));
    assert_eq!(get(&node, "a")?, after);

    // A value written since is the latest event, so the same release is late.
    run(
        &node,
        "FLOW.SIGNAL",
        &[
            ("id", text("a")),
            ("partition_key", text("p")),
            ("signal", text("s")),
            ("now_ms", Term::Int(1_006)),
        ],
    )??;
    assert_eq!(release(&node, &job, 1_007, &[])?, STALE);
    Ok(())
}

#[test]
fn a_release_needs_the_lease_and_takes_a_time_and_a_short_reason() -> TestResult {
    let path = directory("flow-release-guards")?;
    let node = open(&path, 2)?;
    create(&node, &["a"])?;
    let job = claim_one(&node, "w1", 1_001)?;
    let before = get(&node, "a")?;
    let mut other = job.clone();
    other.lease_token = b"w9:1:1".to_vec();
    assert_eq!(release(&node, &other, 1_002, &[])?, STALE);
    let mut other = job.clone();
    other.fence = job.fence + 1;
    assert_eq!(release(&node, &other, 1_002, &[])?, STALE);
    for reason in [text(""), text(&"x".repeat(65)), Term::Int(4)] {
        let refused = release(&node, &job, 1_002, &[("reason", reason)])?;
        assert_eq!(
            refused.map_err(|error| error.to_string()),
            Err("ERR flow reason must be a string of 1 to 64 bytes".to_owned())
        );
    }
    let unknown = release(&node, &job, 1_002, &[("reasons", text("drain"))])?;
    assert_eq!(
        unknown.map_err(|error| error.to_string()),
        Err("ERR native unknown flow option reasons".to_owned())
    );
    assert_eq!(get(&node, "a")?, before);

    let later = [("run_at_ms", Term::Int(5_000))];
    assert_eq!(release(&node, &job, 1_002, &later)?, Ok(text("OK")));
    assert_eq!(claim(&node, "w2", 4_999)?.len(), 0);
    assert_eq!(claim_one(&node, "w2", 5_000)?.id, b"a");
    Ok(())
}

#[test]
fn a_release_past_the_limit_is_a_retry() -> TestResult {
    let path = directory("flow-release-limit")?;
    let node = open(&path, 2)?;
    limit(&node, Term::Int(1))??;
    create(&node, &["a"])?;
    let job = claim_one(&node, "w1", 1_001)?;
    assert_eq!(release(&node, &job, 1_002, &[])?, Ok(text("OK")));
    let job = claim_one(&node, "w1", 1_002)?;
    let why = [("reason", text("preempted"))];
    assert_eq!(release(&node, &job, 1_003, &why)?, Ok(text("OK")));

    let after = get(&node, "a")?;
    assert_eq!(field(&after, "state"), text("work"));
    assert_eq!(field(&after, "attempts"), Term::Int(1));
    assert_eq!(field(&after, "releases"), Term::Int(1));
    assert!(matches!(field(&after, "next_run_at_ms"), Term::Int(at) if at > 1_003));
    let last = events(&node, "a")?.pop().ok_or("no event")?;
    assert_eq!(field(&last, "event"), text("retry"));
    assert_eq!(field(&last, "reason"), text("max_releases"));
    let Term::Bin(error) = field(&after, "error_ref") else {
        return Err("a retry for the limit has no error".into());
    };
    let error = run(
        &node,
        "FLOW.VALUE.MGET",
        &[("refs", Term::List(vec![Term::Bin(error)]))],
    )??;
    assert_eq!(
        error,
        Term::List(vec![map(&[
            ("max_releases", Term::Int(1)),
            ("reason", text("max_releases")),
        ])])
    );
    // Sent again it is the same retry.
    assert_eq!(release(&node, &job, 1_004, &[])?, Ok(text("OK")));
    assert_eq!(get(&node, "a")?, after);
    Ok(())
}

#[test]
fn a_flow_that_stops_every_worker_ends_by_its_retry_policy() -> TestResult {
    let path = directory("flow-release-exhausted")?;
    let node = open(&path, 2)?;
    run(
        &node,
        "FLOW.POLICY.SET",
        &[
            ("type", text("t")),
            ("max_releases", Term::Int(0)),
            ("retry", map(&[("max_retries", Term::Int(0))])),
        ],
    )??;
    create(&node, &["a"])?;
    let job = claim_one(&node, "w1", 1_001)?;
    assert_eq!(release(&node, &job, 1_002, &[])?, Ok(text("OK")));
    assert_eq!(field(&get(&node, "a")?, "state"), text("failed"));
    Ok(())
}

/// Releases the Flow `times` times in a row, from `now` on; the time after.
fn release_times(node: &QueueNode, times: u32, now: i64) -> TestResult<i64> {
    let mut now = now;
    for _ in 0..times {
        let job = claim_one(node, "w1", now)?;
        assert_eq!(release(node, &job, now, &[])?, Ok(text("OK")));
        now += 1;
    }
    Ok(now)
}

#[test]
fn the_count_starts_again_once_the_flow_moves_on() -> TestResult {
    let path = directory("flow-release-count")?;
    let node = open(&path, 2)?;
    create(&node, &["a"])?;
    let releases =
        |node: &QueueNode| Ok::<_, Box<dyn std::error::Error>>(field(&get(node, "a")?, "releases"));

    // A claim, an extension, a retry and a passive signal keep the count.
    let now = release_times(&node, 2, 1_001)?;
    let job = claim_one(&node, "w1", now)?;
    let mut extend = held(&job, now)?;
    extend.push(("lease_ms", Term::Int(600_000)));
    run(&node, "FLOW.EXTEND_LEASE", &extend)??;
    let signal = |moves: Option<(&str, &str)>, now: i64| {
        let mut entries = vec![
            ("id", text("a")),
            ("partition_key", text("p")),
            ("signal", text("s")),
            ("now_ms", Term::Int(now)),
        ];
        if let Some((from, to)) = moves {
            entries.extend([("if_state", text(from)), ("transition_to", text(to))]);
        }
        entries
    };
    run(&node, "FLOW.SIGNAL", &signal(None, now))??;
    let mut retry = held(&job, now)?;
    retry.push(("run_at_ms", Term::Int(now)));
    run(&node, "FLOW.RETRY", &retry)??;
    assert_eq!(releases(&node)?, Term::Int(2));

    // A transition, a step and a signal that moves it set it back.
    let job = claim_one(&node, "w1", now)?;
    let mut moved = held(&job, now)?;
    moved.extend([("from_state", text("running")), ("to_state", text("work"))]);
    run(&node, "FLOW.TRANSITION", &moved)??;
    assert_eq!(releases(&node)?, Term::Nil);

    let now = release_times(&node, 1, now)?;
    assert_eq!(releases(&node)?, Term::Int(1));
    let job = claim_one(&node, "w1", now)?;
    let mut step = held(&job, now)?;
    step.extend([("from_state", text("work")), ("to_state", text("next"))]);
    run(&node, "FLOW.STEP_CONTINUE", &step)??;
    assert_eq!(releases(&node)?, Term::Nil);
    run(
        &node,
        "FLOW.SIGNAL",
        &signal(Some(("running", "work")), now),
    )??;

    let now = release_times(&node, 1, now)?;
    assert_eq!(releases(&node)?, Term::Int(1));
    run(&node, "FLOW.SIGNAL", &signal(Some(("work", "next")), now))??;
    assert_eq!(releases(&node)?, Term::Nil);

    // A rewind starts the count again too.
    let now = release_times(&node, 1, now + 1)?;
    let created = events(&node, "a")?.into_iter().next().ok_or("no event")?;
    let (Term::Bin(at), Term::Bin(version)) = (field(&created, "at"), field(&created, "version"))
    else {
        return Err("an event without a time".into());
    };
    let first = [at, b"-".to_vec(), version].concat();
    run(
        &node,
        "FLOW.REWIND",
        &[
            ("id", text("a")),
            ("partition_key", text("p")),
            ("to_event", Term::Bin(first)),
            ("now_ms", Term::Int(now)),
        ],
    )??;
    assert_eq!(releases(&node)?, Term::Nil);
    Ok(())
}

#[test]
fn a_parent_that_spawned_children_moved_on() -> TestResult {
    let path = directory("flow-release-spawn")?;
    let node = open(&path, 2)?;
    create(&node, &["a"])?;
    let now = release_times(&node, 1, 1_001)?;
    let job = claim_one(&node, "w1", now)?;
    let mut spawn = held(&job, now)?;
    spawn.extend([
        ("group_id", text("g")),
        ("from_state", text("running")),
        ("wait_state", text("waiting")),
        ("wait", text("all")),
        ("success", text("next")),
        ("failure", text("next")),
        (
            "children",
            Term::List(vec![map(&[("id", text("c")), ("type", text("child"))])]),
        ),
    ]);
    run(&node, "FLOW.SPAWN_CHILDREN", &spawn)??;
    let parent = get(&node, "a")?;
    assert_eq!(field(&parent, "state"), text("waiting"));
    assert_eq!(field(&parent, "releases"), Term::Nil);
    Ok(())
}

#[test]
fn a_node_started_again_knows_its_releases() -> TestResult {
    let path = directory("flow-release-replay")?;
    let node = open(&path, 2)?;
    limit(&node, Term::Int(2))??;
    create(&node, &["a"])?;
    let now = release_times(&node, 2, 1_001)?;
    let (record, history) = (get(&node, "a")?, events(&node, "a")?);
    drop(node);
    let node = open(&path, 2)?;
    assert_eq!(get(&node, "a")?, record);
    assert_eq!(events(&node, "a")?, history);
    // The limit still counts them.
    let job = claim_one(&node, "w1", now)?;
    release(&node, &job, now, &[])??;
    assert_eq!(field(&get(&node, "a")?, "attempts"), Term::Int(1));
    Ok(())
}

#[test]
fn a_batch_of_releases_answers_as_a_batch_of_retries_does() -> TestResult {
    let path = directory("flow-release-many")?;
    let node = open(&path, 2)?;
    create(&node, &["a", "b", "c"])?;
    let jobs = claim(&node, "w1", 1_001)?;
    let items = |stale: bool| -> TestResult<Term> {
        let mut items = Vec::new();
        for (at, job) in jobs.iter().enumerate() {
            let fence = i64::try_from(job.fence)? + i64::from(stale && at == 1);
            items.push(Term::List(vec![
                Term::Bin(job.id.clone()),
                Term::Bin(job.lease_token.clone()),
                Term::Int(fence),
            ]));
        }
        Ok(Term::List(items))
    };
    let batch = |stale: bool, independent: bool| -> TestResult<Answer> {
        run(
            &node,
            "FLOW.RELEASE_MANY",
            &[
                ("partition_key", text("p")),
                ("items", items(stale)?),
                ("independent", Term::Bool(independent)),
                ("reason", text("drain")),
                ("now_ms", Term::Int(1_002)),
            ],
        )
    };
    // All or nothing: one stale lease keeps every Flow.
    assert_eq!(batch(true, false)?, STALE);
    for id in ["a", "b", "c"] {
        assert_eq!(field(&get(&node, id)?, "state"), text("running"), "{id}");
    }
    // Each on its own: the other two go back.
    let Ok(Term::List(outcomes)) = batch(true, true)? else {
        return Err("no outcome per item".into());
    };
    assert_eq!(outcomes.iter().filter(|one| **one == text("ok")).count(), 2);
    // Sent again with the right fence, the two are repeats and the third goes.
    assert_eq!(batch(false, false)?, Ok(text("OK")));
    for id in ["a", "b", "c"] {
        let record = get(&node, id)?;
        assert_eq!(field(&record, "state"), text("work"), "{id}");
        assert_eq!(field(&record, "releases"), Term::Int(1), "{id}");
        let last = events(&node, id)?.pop().ok_or("no event")?;
        assert_eq!(field(&last, "reason"), text("drain"), "{id}");
    }
    assert_eq!(claim(&node, "w2", 1_002)?.len(), 3);
    Ok(())
}

#[test]
fn the_limit_is_the_type_s_and_shows_only_when_set() -> TestResult {
    let path = directory("flow-release-policy")?;
    let node = open(&path, 2)?;
    let shown = |node: &QueueNode| -> TestResult<Option<Term>> {
        let policy = run(node, "FLOW.POLICY.GET", &[("type", text("t"))])??;
        Ok(policy.get(b"max_releases").cloned())
    };
    assert_eq!(shown(&node)?, None);
    for wrong in [Term::Int(-1), Term::Int(1_000_001), text("many")] {
        assert_eq!(
            limit(&node, wrong)?.map_err(|error| error.to_string()),
            Err("ERR flow max_releases must be between 0 and 1000000".to_owned())
        );
    }
    let state = map(&[("work", map(&[("max_releases", Term::Int(3))]))]);
    let refused = run(
        &node,
        "FLOW.POLICY.SET",
        &[("type", text("t")), ("states", state)],
    )?;
    assert_eq!(
        refused.map_err(|error| error.to_string()),
        Err("ERR flow max_releases is type-level only".to_owned())
    );
    limit(&node, Term::Int(3))??;
    // Another set keeps it, and so does a start.
    run(
        &node,
        "FLOW.POLICY.SET",
        &[("type", text("t")), ("max_active_ms", Term::Int(60_000))],
    )??;
    assert_eq!(shown(&node)?, Some(Term::Int(3)));
    drop(node);
    let node = open(&path, 2)?;
    assert_eq!(shown(&node)?, Some(Term::Int(3)));
    // Nil goes back to the default of 100.
    limit(&node, Term::Nil)??;
    assert_eq!(shown(&node)?, None);
    create(&node, &["a"])?;
    let now = release_times(&node, 100, 1_001)?;
    assert_eq!(field(&get(&node, "a")?, "attempts"), Term::Int(0));
    let job = claim_one(&node, "w1", now)?;
    release(&node, &job, now, &[])??;
    let after = get(&node, "a")?;
    assert_eq!(field(&after, "attempts"), Term::Int(1));
    assert_eq!(field(&after, "releases"), Term::Int(100));
    Ok(())
}

#[test]
fn the_text_forms_read_as_the_typed_ones() -> TestResult {
    use flow::text::{Parsed, parse as as_text};
    let words = |args: &str| args.split(' ').map(text).collect::<Vec<_>>();
    let one = [
        ("id", text("a")),
        ("lease_token", text("tok")),
        ("fencing_token", Term::Int(4)),
    ];
    let mut single = one.to_vec();
    single.extend([
        ("run_at_ms", Term::Int(9)),
        ("reason", text("drain")),
        ("now_ms", Term::Int(8)),
        ("partition_key", text("p")),
    ]);
    let many = [
        ("partition_key", text("p")),
        ("reason", text("drain")),
        ("independent", Term::Bool(true)),
        ("items", Term::List(vec![map(&one)])),
    ];
    let policy = [("type", text("t")), ("max_releases", Term::Int(0))];
    for (name, args, typed) in [
        (
            "FLOW.RELEASE",
            "a tok FENCING 4 RUN_AT 9 REASON drain NOW 8 PARTITION p",
            &single[..],
        ),
        (
            "FLOW.RELEASE_MANY",
            "p REASON drain INDEPENDENT true ITEMS a tok 4",
            &many[..],
        ),
        ("FLOW.POLICY.SET", "t MAX_RELEASES 0", &policy[..]),
    ] {
        assert_eq!(
            as_text(name.as_bytes(), &words(args))?,
            Parsed::Command(flow::parse(name, &map(typed))?),
            "{name}"
        );
    }
    let state = as_text(b"FLOW.POLICY.SET", &words("t STATE work MAX_RELEASES 1"));
    assert_eq!(
        state.map_err(|error| error.to_string()),
        Err("ERR flow max_releases is type-level only".to_owned())
    );
    Ok(())
}
