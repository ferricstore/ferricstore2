//! `value_max_bytes` of reads and claims: a named value over it stays out of
//! `values`, and the reply names it with its size, for the Flow's own values
//! and the shared ones it attaches.

use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::QueueService;

use super::flow_children::{field, options, run, text};
use super::{TestResult, call, directory, open};

/// Creates `f1` in partition `p` with the values `large` and `small` and the
/// shared value `shared`, stored apart.
fn create(node: &wf_node::composition::QueueNode) -> TestResult {
    let shared = run(
        node,
        "FLOW.VALUE.PUT",
        &[
            ("value", text(&"s".repeat(3_000))),
            ("partition_key", text("p")),
        ],
    )??;
    run(
        node,
        "FLOW.CREATE",
        &[
            ("id", text("f1")),
            ("type", text("tv")),
            ("now_ms", Term::Int(1_000)),
            ("run_at_ms", Term::Int(1_000)),
            ("partition_key", text("p")),
            (
                "values",
                options(&[("large", text(&"l".repeat(2_000))), ("small", text("s"))]),
            ),
            ("value_refs", options(&[("shared", field(&shared, "ref"))])),
        ],
    )??;
    Ok(())
}

fn names(values: &[&str]) -> Term {
    Term::List(values.iter().map(|name| text(name)).collect())
}

/// What a reply says about named values: those it has, those it left out and
/// the sizes of those.
fn values(record: &Term) -> (Term, Term, Term) {
    (
        field(record, "values"),
        field(record, "value_omitted"),
        field(record, "value_sizes"),
    )
}

#[test]
fn a_read_leaves_out_the_values_over_its_limit() -> TestResult {
    let node = open(&directory("flow-value-limit")?, 4)?;
    create(&node)?;
    let get = |entries: &[(&str, Term)]| {
        let mut all = vec![("id", text("f1")), ("partition_key", text("p"))];
        all.extend(entries.iter().cloned());
        run(&node, "FLOW.GET", &all)
    };
    let limit = |bytes| ("value_max_bytes", Term::Int(bytes));

    let all = get(&[("values", Term::Bool(true)), limit(1_000)])??;
    let left_out = options(&[("large", Term::Bool(true)), ("shared", Term::Bool(true))]);
    let sizes = options(&[("large", Term::Int(2_000)), ("shared", Term::Int(3_000))]);
    let small = options(&[("small", text("s"))]);
    assert_eq!(values(&all), (small, left_out, sizes));

    // A value as large as the limit is not over it.
    let named = get(&[("values", names(&["large", "shared"])), limit(2_000)])??;
    let (brought, left_out, _sizes) = values(&named);
    assert_eq!(brought, options(&[("large", text(&"l".repeat(2_000)))]));
    assert_eq!(left_out, options(&[("shared", Term::Bool(true))]));

    let bare = get(&[("values", names(&["large"])), limit(0)])??;
    assert_eq!(field(&bare, "values"), Term::Nil);
    assert_eq!(
        field(&bare, "value_omitted"),
        options(&[("large", Term::Bool(true))])
    );

    // Without a limit every value comes whole; a limit alone asks for none.
    let whole = get(&[("values", Term::Bool(true))])??;
    assert_eq!(
        field(&field(&whole, "values"), "shared"),
        text(&"s".repeat(3_000))
    );
    assert_eq!(field(&whole, "value_omitted"), Term::Nil);
    assert_eq!(
        values(&get(&[limit(1)])??),
        (Term::Nil, Term::Nil, Term::Nil)
    );
    Ok(())
}

#[test]
fn a_claim_leaves_out_the_values_over_its_limit() -> TestResult {
    let node = open(&directory("flow-value-limit-claim")?, 4)?;
    create(&node)?;
    let parsed = flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &options(&[
            ("type", text("tv")),
            ("worker", text("w")),
            ("partition_key", text("p")),
            ("now_ms", Term::Int(1_001)),
            ("values", names(&["large", "shared", "small"])),
            ("value_max_bytes", Term::Int(1_000)),
        ]),
    )?;
    let shape = parsed.shape;
    let claimed = call(|reply| node.claim(parsed.request, reply))??;
    let Term::List(records) = flow::claim::reply(shape, claimed) else {
        return Err("claim reply is not a list".into());
    };
    let record = records.first().ok_or("nothing claimed")?;
    assert_eq!(field(record, "values"), options(&[("small", text("s"))]));
    assert_eq!(
        field(record, "value_sizes"),
        options(&[("large", Term::Int(2_000)), ("shared", Term::Int(3_000))])
    );
    Ok(())
}
