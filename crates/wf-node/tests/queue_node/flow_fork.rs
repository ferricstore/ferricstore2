//! `FLOW.FORK`, `FLOW.FORK.GET` and `FLOW.FORK.CANCEL` (ADR-035), ported
//! from Elixir's `flow_fork_test.exs`: a run is copied as it stood at one of
//! its history events into isolated runs of their own type and partition,
//! which only a claim naming their group and arm sees.

use wf_application::commands::flow::text::{self, Parsed};
use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

/// The event that put the page in `lettering`, before its claim: the page
/// was created at 1000 (version 1), claimed (2), moved to `lettering` at
/// 1100 (3), claimed again (4) and failed (5).
const LETTERING: &str = "1100-3";
const PARTITION: &str = "realm-a";

fn options(entries: &[(&str, Term)]) -> Term {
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

fn run(
    node: &QueueNode,
    name: &str,
    entries: &[(&str, Term)],
) -> TestResult<Result<Term, ServiceError>> {
    // A refusal while reading is the command's outcome, as over the wire.
    let command = match flow::parse(name, &options(entries)) {
        Ok(command) => command,
        Err(error) => return Ok(Err(error)),
    };
    call(|reply| node.execute(command, reply))
}

/// Runs text command `name` with `args`.
fn exec(node: &QueueNode, name: &str, args: &[&str]) -> TestResult<Result<Term, ServiceError>> {
    let args: Vec<Term> = args.iter().map(|arg| text(arg)).collect();
    match text::parse(name.as_bytes(), &args) {
        Ok(Parsed::Command(command)) => Ok(call(|reply| node.execute(command, reply))?),
        Ok(Parsed::Claim(typed, map)) => {
            let parsed = flow::claim::parse(typed, &map)?;
            let shape = parsed.shape;
            let claimed = call(|reply| node.claim(parsed.request, reply))?;
            Ok(claimed.map(|claimed| flow::claim::reply(shape, claimed)))
        }
        Err(error) => Ok(Err(error)),
    }
}

fn field(term: &Term, path: &[&str]) -> Term {
    path.iter()
        .try_fold(term, |term, key| term.get(key.as_bytes()))
        .cloned()
        .unwrap_or(Term::Nil)
}

/// A claim of `flow_type` in `state`, with `extra` options.
fn claim(
    node: &QueueNode,
    flow_type: &str,
    (state, now): (&str, i64),
    extra: &[(&str, Term)],
) -> TestResult<Result<Vec<wf_application::commands::queue::ClaimedFlow>, ServiceError>> {
    let mut entries = vec![
        ("type", text(flow_type)),
        ("worker", text("live-worker")),
        ("state", text(state)),
        ("limit", Term::Int(10)),
        ("now_ms", Term::Int(now)),
    ];
    entries.extend(extra.iter().cloned());
    let parsed = match flow::claim::parse("FLOW.CLAIM_DUE", &options(&entries)) {
        Ok(parsed) => parsed,
        Err(error) => return Ok(Err(error)),
    };
    call(|reply| node.claim(parsed.request, reply))
}

/// A page that was drawn, then claimed for lettering and stopped: the
/// bench forks it at the event that put it in `lettering`.
fn drawn_page(node: &QueueNode, id: &str, flow_type: &str) -> TestResult<Term> {
    run(
        node,
        "FLOW.CREATE",
        &[
            ("id", text(id)),
            ("type", text(flow_type)),
            ("state", text("drawing")),
            ("partition_key", text(PARTITION)),
            ("payload", text("page-request-v1")),
            ("values", options(&[("layout", text("layout-bytes"))])),
            (
                "attributes",
                options(&[("chapter", text("ch5")), ("page", Term::Int(14))]),
            ),
            ("priority", Term::Int(2)),
            ("run_at_ms", Term::Int(1_000)),
            ("now_ms", Term::Int(1_000)),
        ],
    )??;
    let partition = [("partition_key", text(PARTITION))];
    let drawing = claim(node, flow_type, ("drawing", 1_000), &partition)??;
    let drawing = drawing.first().ok_or("nothing to draw")?;
    run(
        node,
        "FLOW.TRANSITION",
        &[
            ("id", text(id)),
            ("partition_key", text(PARTITION)),
            ("from_state", text("running")),
            ("to_state", text("lettering")),
            ("lease_token", Term::Bin(drawing.lease_token.clone())),
            ("fencing_token", Term::int(drawing.fence)),
            ("payload", text("page-request-v2")),
            ("state_meta", options(&[("drawn_by", text("artist-7"))])),
            ("run_at_ms", Term::Int(2_000)),
            ("now_ms", Term::Int(1_100)),
        ],
    )??;
    let lettering = claim(node, flow_type, ("lettering", 2_000), &partition)??;
    let lettering = lettering.first().ok_or("nothing to letter")?;
    run(
        node,
        "FLOW.FAIL",
        &[
            ("id", text(id)),
            ("partition_key", text(PARTITION)),
            ("lease_token", Term::Bin(lettering.lease_token.clone())),
            ("fencing_token", Term::int(lettering.fence)),
            ("error", text("lettering stopped")),
            ("now_ms", Term::Int(2_100)),
        ],
    )??;
    get(node, id, PARTITION, &[])
}

fn get(node: &QueueNode, id: &str, partition: &str, extra: &[(&str, Term)]) -> TestResult<Term> {
    let mut entries = vec![("id", text(id)), ("partition_key", text(partition))];
    entries.extend(extra.iter().cloned());
    Ok(run(node, "FLOW.GET", &entries)??)
}

/// Forks the page `id` at `event` into `group`'s `arm`.
fn fork(
    node: &QueueNode,
    id: &str,
    (event, group, arm): (&str, &str, &str),
    extra: &[(&str, Term)],
) -> TestResult<Result<Term, ServiceError>> {
    let mut entries = vec![
        ("id", text(id)),
        ("partition_key", text(PARTITION)),
        ("to_event", text(event)),
        ("group", text(group)),
        ("arm", text(arm)),
        ("now_ms", Term::Int(3_000)),
    ];
    entries.extend(extra.iter().cloned());
    run(node, "FLOW.FORK", &entries)
}

fn ids(reply: &Term) -> Vec<String> {
    match field(reply, &["ids"]) {
        Term::List(ids) => ids
            .iter()
            .filter_map(|id| match id {
                Term::Bin(id) => Some(String::from_utf8_lossy(id).into_owned()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn refusal(outcome: Result<Term, ServiceError>) -> String {
    outcome
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default()
}

#[test]
fn a_fork_copies_the_run_at_the_event_and_leaves_the_source_alone() -> TestResult {
    let path = directory("flow-fork-copy")?;
    let node = open(&path, 4)?;
    let source = drawn_page(&node, "page-1", "comic_page")?;
    let reply = fork(
        &node,
        "page-1",
        (LETTERING, "bench-lettering", "a"),
        &[
            ("count", Term::Int(2)),
            ("attributes", options(&[("code", text("v41"))])),
        ],
    )??;
    assert_eq!(
        field(&reply, &["type"]),
        text("comic_page#fork:bench-lettering:a")
    );
    assert_eq!(
        field(&reply, &["partition_key"]),
        text("__flow_fork__:bench-lettering")
    );
    assert_eq!(field(&reply, &["source_id"]), text("page-1"));
    assert_eq!(field(&reply, &["event_id"]), text(LETTERING));
    assert_eq!(
        ids(&reply),
        ["page-1~bench-lettering~a~0", "page-1~bench-lettering~a~1"]
    );
    for id in ids(&reply) {
        let run = get(
            &node,
            &id,
            "__flow_fork__:bench-lettering",
            &[
                ("payload", Term::Bool(true)),
                ("values", Term::List(vec![text("layout")])),
            ],
        )?;
        assert_eq!(
            field(&run, &["type"]),
            text("comic_page#fork:bench-lettering:a")
        );
        assert_eq!(field(&run, &["state"]), text("lettering"));
        assert_eq!(field(&run, &["priority"]), Term::Int(2));
        assert_eq!(field(&run, &["attempts"]), Term::Int(0));
        assert_eq!(field(&run, &["payload"]), text("page-request-v2"));
        assert_eq!(field(&run, &["values", "layout"]), text("layout-bytes"));
        assert_eq!(field(&run, &["correlation_id"]), text("bench-lettering"));
        assert_eq!(field(&run, &["attributes", "chapter"]), text("ch5"));
        assert_eq!(field(&run, &["attributes", "page"]), Term::Int(14));
        assert_eq!(field(&run, &["attributes", "code"]), text("v41"));
        assert_eq!(field(&run, &["attributes", "fork.source"]), text("page-1"));
        assert_eq!(field(&run, &["attributes", "fork.event"]), text(LETTERING));
        assert_eq!(field(&run, &["attributes", "fork.arm"]), text("a"));
        assert_eq!(
            field(&run, &["state_meta", "lettering", "drawn_by"]),
            text("artist-7")
        );
        assert_eq!(field(&run, &["lease_token"]), Term::Nil);
    }
    assert_eq!(get(&node, "page-1", PARTITION, &[])?, source);
    Ok(())
}

#[test]
fn live_claims_never_see_forks_and_a_fork_claim_sees_only_its_arm() -> TestResult {
    let path = directory("flow-fork-lanes")?;
    let node = open(&path, 4)?;
    drawn_page(&node, "page-2", "lane_page")?;
    for arm in ["a", "b"] {
        fork(
            &node,
            "page-2",
            (LETTERING, "lanes", arm),
            &[("count", Term::Int(2))],
        )??;
    }
    for partition in ["ANY", "AUTO", PARTITION] {
        let seen = claim(
            &node,
            "lane_page",
            ("lettering", 10_000),
            &[("partition_key", text(partition))],
        )??;
        assert!(seen.is_empty(), "{partition}: {seen:?}");
    }
    let claimed = claim(
        &node,
        "lane_page",
        ("lettering", 10_000),
        &[("fork_group", text("lanes")), ("fork_arm", text("b"))],
    )??;
    let mut claimed_ids: Vec<String> = claimed
        .iter()
        .map(|job| String::from_utf8_lossy(&job.id).into_owned())
        .collect();
    claimed_ids.sort();
    assert_eq!(claimed_ids, ["page-2~lanes~b~0", "page-2~lanes~b~1"]);
    let first = claimed.first().ok_or("nothing claimed")?;
    run(
        &node,
        "FLOW.COMPLETE",
        &[
            ("id", Term::Bin(first.id.clone())),
            ("partition_key", text("__flow_fork__:lanes")),
            ("lease_token", Term::Bin(first.lease_token.clone())),
            ("fencing_token", Term::int(first.fence)),
            ("result", text("lettered")),
            ("now_ms", Term::Int(10_100)),
        ],
    )??;
    let summary = run(&node, "FLOW.FORK.GET", &[("group", text("lanes"))])??;
    assert_eq!(
        field(&summary, &["arms", "a", "counts"]),
        options(&[("lettering", Term::Int(2))])
    );
    assert_eq!(
        field(&summary, &["arms", "b", "counts"]),
        options(&[("completed", Term::Int(1)), ("running", Term::Int(1))])
    );
    assert_eq!(
        field(&summary, &["arms", "b", "type"]),
        text("lane_page#fork:lanes:b")
    );
    // Both parts of a fork claim are needed, and it names no partition.
    let half = claim(
        &node,
        "lane_page",
        ("lettering", 10_000),
        &[("fork_group", text("lanes"))],
    )?;
    assert!(refusal(half.map(|_| Term::Nil)).contains("fork_group and fork_arm"));
    Ok(())
}

#[test]
fn a_fork_is_idempotent_grows_by_count_and_refuses_another_event() -> TestResult {
    let path = directory("flow-fork-retry")?;
    let node = open(&path, 4)?;
    drawn_page(&node, "page-3", "retry_page")?;
    let again = |count: i64, event: &str| {
        fork(
            &node,
            "page-3",
            (event, "retries", "a"),
            &[("count", Term::Int(count))],
        )
    };
    assert_eq!(ids(&again(1, LETTERING)??).len(), 1);
    assert_eq!(ids(&again(1, LETTERING)??).len(), 1);
    assert_eq!(ids(&again(3, LETTERING)??).len(), 3);
    let summary = run(&node, "FLOW.FORK.GET", &[("group", text("retries"))])??;
    let Term::List(runs) = field(&summary, &["arms", "a", "runs"]) else {
        return Err("no runs".into());
    };
    assert_eq!(runs.len(), 3);
    assert!(refusal(again(1, "1000-1")?).contains("another fork"));
    Ok(())
}

#[test]
fn a_fork_refuses_claims_terminal_and_missing_events_bad_names_and_stale_versions() -> TestResult {
    let path = directory("flow-fork-refused")?;
    let node = open(&path, 4)?;
    drawn_page(&node, "page-4", "refused_page")?;
    let refused = |event: &str, group: &str, extra: &[(&str, Term)]| -> TestResult<String> {
        Ok(refusal(fork(&node, "page-4", (event, group, "a"), extra)?))
    };
    assert!(refused("1000-2", "refusals", &[])?.contains("claim"));
    assert!(refused("2100-5", "refusals", &[])?.contains("terminal"));
    assert!(refused("1-999", "refusals", &[])?.contains("not found"));
    let stale = [("expected_version", Term::Int(1))];
    assert!(refused(LETTERING, "refusals", &stale)?.contains("version"));
    assert!(refused(LETTERING, "bad group", &[])?.contains("group"));
    let reserved = [("attributes", options(&[("fork.arm", text("z"))]))];
    assert!(refused(LETTERING, "refusals", &reserved)?.contains("reserved"));
    let many = [("count", Term::Int(101))];
    assert!(refused(LETTERING, "refusals", &many)?.contains("count"));
    let made = fork(&node, "page-4", (LETTERING, "refusals", "a"), &[])??;
    let fork_id = ids(&made).pop().ok_or("no fork")?;
    let nested = run(
        &node,
        "FLOW.FORK",
        &[
            ("id", text(&fork_id)),
            ("partition_key", text("__flow_fork__:refusals")),
            ("to_event", text("3000-1")),
            ("group", text("nested")),
            ("arm", text("a")),
        ],
    )?;
    assert!(refusal(nested).contains("itself a fork"));
    Ok(())
}

#[test]
fn the_text_commands_fork_claim_an_arm_summarize_and_cancel() -> TestResult {
    let path = directory("flow-fork-text")?;
    let node = open(&path, 4)?;
    drawn_page(&node, "page-5", "resp_page")?;
    let made = exec(
        &node,
        "FLOW.FORK",
        &[
            "page-5",
            "TO_EVENT",
            LETTERING,
            "GROUP",
            "resp",
            "ARM",
            "b",
            "PARTITION",
            PARTITION,
            "TTL_MS",
            "60000",
            "ATTRIBUTE",
            "code",
            "v42",
            "NOW",
            "3000",
        ],
    )??;
    assert_eq!(field(&made, &["partition_key"]), text("__flow_fork__:resp"));
    assert_eq!(field(&made, &["type"]), text("resp_page#fork:resp:b"));
    let fork_id = ids(&made).pop().ok_or("no fork")?;
    let claimed = exec(
        &node,
        "FLOW.CLAIM_DUE",
        &[
            "resp_page",
            "WORKER",
            "bench",
            "STATE",
            "lettering",
            "FORK_GROUP",
            "resp",
            "ARM",
            "b",
            "NOW",
            "10000",
        ],
    )??;
    let Term::List(claimed) = claimed else {
        return Err("claim did not answer a list".into());
    };
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        claimed.first().map(|job| field(job, &["id"])),
        Some(text(&fork_id))
    );
    let summary = exec(&node, "FLOW.FORK.GET", &["resp"])??;
    assert_eq!(
        field(&summary, &["arms", "b", "counts"]),
        options(&[("running", Term::Int(1))])
    );
    let cancelled = exec(&node, "FLOW.FORK.CANCEL", &["resp", "REASON", "done"])??;
    assert_eq!(
        field(&cancelled, &["cancelled"]),
        Term::List(vec![text(&fork_id)])
    );
    Ok(())
}

#[test]
fn users_cannot_create_runs_in_a_fork_lane() -> TestResult {
    let path = directory("flow-fork-reserved")?;
    let node = open(&path, 4)?;
    let partition = run(
        &node,
        "FLOW.CREATE",
        &[
            ("id", text("squatter-1")),
            ("type", text("page")),
            ("partition_key", text("__flow_fork__:lanes")),
        ],
    );
    assert!(refusal(partition?).contains("reserved for forks"));
    let flow_type = run(
        &node,
        "FLOW.CREATE",
        &[
            ("id", text("squatter-2")),
            ("type", text("page#fork:lanes:a")),
        ],
    );
    assert!(refusal(flow_type?).contains("reserved for forks"));
    Ok(())
}

#[test]
fn forks_expire_with_their_ttl_and_run_under_a_copy_of_the_source_policy() -> TestResult {
    let path = directory("flow-fork-policy")?;
    let node = open(&path, 4)?;
    run(
        &node,
        "FLOW.POLICY.SET",
        &[
            ("type", text("policy_page")),
            ("retry", options(&[("max_retries", Term::Int(7))])),
        ],
    )??;
    drawn_page(&node, "page-6", "policy_page")?;
    let made = fork(
        &node,
        "page-6",
        (LETTERING, "ttl", "a"),
        &[("ttl_ms", Term::Int(60_000))],
    )??;
    let fork_id = ids(&made).pop().ok_or("no fork")?;
    let run_term = get(&node, &fork_id, "__flow_fork__:ttl", &[])?;
    assert_eq!(field(&run_term, &["max_active_ms"]), Term::Int(60_000));
    assert_eq!(field(&run_term, &["retention_ttl_ms"]), Term::Int(60_000));
    let policy = run(
        &node,
        "FLOW.POLICY.GET",
        &[("type", text("policy_page#fork:ttl:a"))],
    )??;
    assert_eq!(field(&policy, &["retry", "max_retries"]), Term::Int(7));
    // The runs and the copied policy are durable.
    drop(node);
    let node = open(&path, 4)?;
    assert_eq!(get(&node, &fork_id, "__flow_fork__:ttl", &[])?, run_term);
    let again = run(
        &node,
        "FLOW.POLICY.GET",
        &[("type", text("policy_page#fork:ttl:a"))],
    )??;
    assert_eq!(again, policy);
    Ok(())
}

#[test]
fn cancel_closes_every_open_run_of_the_group() -> TestResult {
    let path = directory("flow-fork-cancel")?;
    let node = open(&path, 4)?;
    drawn_page(&node, "page-7", "cancel_page")?;
    let made = fork(
        &node,
        "page-7",
        (LETTERING, "cancels", "a"),
        &[("count", Term::Int(3))],
    )??;
    let cancelled = run(&node, "FLOW.FORK.CANCEL", &[("group", text("cancels"))])??;
    let mut closed = ids(&options(&[("ids", field(&cancelled, &["cancelled"]))]));
    closed.sort();
    assert_eq!(closed, ids(&made));
    assert_eq!(field(&cancelled, &["failed"]), Term::List(Vec::new()));
    let summary = run(&node, "FLOW.FORK.GET", &[("group", text("cancels"))])??;
    assert_eq!(
        field(&summary, &["arms", "a", "counts"]),
        options(&[("cancelled", Term::Int(3))])
    );
    let again = run(&node, "FLOW.FORK.CANCEL", &[("group", text("cancels"))])??;
    assert_eq!(field(&again, &["cancelled"]), Term::List(Vec::new()));
    assert_eq!(field(&again, &["already_terminal"]), Term::Int(3));
    Ok(())
}

#[test]
fn a_fork_worker_spawns_children_into_its_lane_but_never_names_it() -> TestResult {
    let path = directory("flow-fork-children")?;
    let node = open(&path, 4)?;
    drawn_page(&node, "page-8", "child_page")?;
    let made = fork(&node, "page-8", (LETTERING, "kids", "a"), &[])??;
    let fork_id = ids(&made).pop().ok_or("no fork")?;
    let lane = [("fork_group", text("kids")), ("fork_arm", text("a"))];
    let claimed = claim(&node, "child_page", ("lettering", 10_000), &lane)??;
    let job = claimed.first().ok_or("nothing claimed")?;
    let spawn = |named: Option<&str>| {
        let mut child = vec![("id", text("panel-1")), ("type", text("panel"))];
        child.extend(named.map(|partition| ("partition_key", text(partition))));
        run(
            &node,
            "FLOW.SPAWN_CHILDREN",
            &[
                ("id", text(&fork_id)),
                ("partition_key", text("__flow_fork__:kids")),
                ("lease_token", Term::Bin(job.lease_token.clone())),
                ("fencing_token", Term::int(job.fence)),
                ("group_id", text("panels")),
                ("wait", text("all")),
                ("wait_state", text("waiting")),
                ("success", text("done")),
                ("failure", text("broken")),
                ("now_ms", Term::Int(10_001)),
                ("children", Term::List(vec![options(&child)])),
            ],
        )
    };
    assert!(refusal(spawn(Some("__flow_fork__:kids"))?).contains("reserved for forks"));
    spawn(None)??;
    let child = get(&node, "panel-1", "__flow_fork__:kids", &[])?;
    assert_eq!(field(&child, &["parent_flow_id"]), text(&fork_id));
    Ok(())
}
