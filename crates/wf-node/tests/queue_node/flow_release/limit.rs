//! A release past its type's limit (ADR-048): a retry, which still gives the
//! Flow back at a fence of its own, and the count starts again in the state a
//! retry that ran out moves the Flow to.

use wf_application::commands::flow::Term;
use wf_node::composition::QueueNode;

use super::super::{TestResult, directory, open};
use super::{
    STALE, claim_one, create, events, field, get, held, limit, map, release, release_times, run,
    text,
};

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

/// Sets the type's limit of releases, and how often `work` is retried and
/// where it goes once its retries ran out; `backup` has none and then fails.
fn policy(node: &QueueNode, max_releases: i64, (retries, then): (i64, &str)) -> TestResult {
    let retry = |max: i64, exhausted_to: &str| {
        let retry = map(&[
            ("max_retries", Term::Int(max)),
            ("exhausted_to", text(exhausted_to)),
        ]);
        map(&[("retry", retry)])
    };
    let states = map(&[
        ("work", retry(retries, then)),
        ("backup", retry(0, "failed")),
    ]);
    run(
        node,
        "FLOW.POLICY.SET",
        &[
            ("type", text("t")),
            ("max_releases", Term::Int(max_releases)),
            ("states", states),
        ],
    )??;
    Ok(())
}

/// Releases are counted since the Flow last moved on, and a retry that ran out
/// moves it on: the next state's first release is no attempt.
#[test]
fn a_retry_that_ran_out_starts_the_count_in_the_state_it_moves_to() -> TestResult {
    for by_release in [true, false] {
        let path = directory("flow-release-exhausted-to")?;
        let node = open(&path, 2)?;
        policy(&node, 1, (0, "backup"))?;
        create(&node, &["a"])?;
        let now = release_times(&node, 1, 1_001)?;
        let job = claim_one(&node, "w1", now)?;
        if by_release {
            // Past the limit, so a retry, and `work` has none.
            assert_eq!(release(&node, &job, now, &[])?, Ok(text("OK")));
        } else {
            run(&node, "FLOW.RETRY", &held(&job, now)?)??;
        }
        let moved = get(&node, "a")?;
        assert_eq!(field(&moved, "state"), text("backup"), "{by_release}");
        assert_eq!(field(&moved, "releases"), Term::Nil, "{by_release}");

        let attempts = field(&moved, "attempts");
        let now = now + 60_000;
        let job = claim_one(&node, "w1", now)?;
        assert_eq!(release(&node, &job, now, &[])?, Ok(text("OK")));
        let after = get(&node, "a")?;
        assert_eq!(field(&after, "state"), text("backup"), "{by_release}");
        assert_eq!(field(&after, "attempts"), attempts, "{by_release}");
        assert_eq!(field(&after, "releases"), Term::Int(1), "{by_release}");
        drop(node);
        assert_eq!(get(&open(&path, 2)?, "a")?, after, "{by_release}");
    }
    Ok(())
}

/// A retry in place, and one that ends the Flow, keep the count: neither
/// moves it on.
#[test]
fn a_retry_that_moves_the_flow_nowhere_keeps_the_count() -> TestResult {
    let path = directory("flow-release-kept-count")?;
    let node = open(&path, 2)?;
    policy(&node, 5, (3, "failed"))?;
    create(&node, &["a"])?;
    let now = release_times(&node, 2, 1_001)?;
    let job = claim_one(&node, "w1", now)?;
    run(&node, "FLOW.RETRY", &held(&job, now)?)??;
    assert_eq!(field(&get(&node, "a")?, "releases"), Term::Int(2));

    policy(&node, 5, (0, "failed"))?;
    let now = now + 60_000;
    let job = claim_one(&node, "w1", now)?;
    run(&node, "FLOW.RETRY", &held(&job, now)?)??;
    let ended = get(&node, "a")?;
    assert_eq!(field(&ended, "state"), text("failed"));
    assert_eq!(field(&ended, "releases"), Term::Int(2));
    Ok(())
}

/// The old holder of a Flow released past the limit is fenced off as after
/// any release, whether the retry leaves the Flow waiting or ends it.
#[test]
fn a_release_past_the_limit_raises_the_fence_too() -> TestResult {
    for (retries, state) in [(3, "work"), (0, "failed")] {
        let path = directory("flow-release-limit-fence")?;
        let node = open(&path, 2)?;
        policy(&node, 0, (retries, "failed"))?;
        create(&node, &["a"])?;
        let job = claim_one(&node, "w1", 1_001)?;
        assert_eq!(release(&node, &job, 1_002, &[])?, Ok(text("OK")));
        let after = get(&node, "a")?;
        assert_eq!(field(&after, "state"), text(state));
        let fence = Term::Int(i64::try_from(job.fence)? + 1);
        assert_eq!(field(&after, "fencing_token"), fence, "{state}");
        let last = events(&node, "a")?.pop().ok_or("no event")?;
        assert_eq!(field(&last, "reason"), text("max_releases"), "{state}");

        // Sent again it is answered as before, though the limit has room now.
        limit(&node, Term::Int(5))??;
        assert_eq!(release(&node, &job, 1_003, &[])?, Ok(text("OK")), "{state}");
        assert_eq!(get(&node, "a")?, after, "{state}");

        // A cancel shows no lease, only the fence, which is the old one.
        let cancel = [
            ("id", text("a")),
            ("partition_key", text("p")),
            ("fencing_token", Term::Int(i64::try_from(job.fence)?)),
            ("now_ms", Term::Int(1_004)),
        ];
        assert_eq!(run(&node, "FLOW.CANCEL", &cancel)?, STALE, "{state}");
        assert_eq!(get(&node, "a")?, after, "{state}");
        drop(node);
        assert_eq!(get(&open(&path, 2)?, "a")?, after, "{state}");
    }
    Ok(())
}
