//! What a node takes at the very end of its memory or its disk (ADR-057):
//! what a Flow may need before it ends one at a time, and all that finishes
//! Flows; and that schedules and rewinds start none on a node that is short.

use super::{
    Answer, Duration, Fields, Level, Opened, Resource, ServiceError, Term, TestResult, adds,
    approval, daily, map, reserve, text, with,
};

const BOTH: [Resource; 2] = [Resource::Memory, Resource::Disk];

fn move_on(lease: &Fields, more: &[(&'static str, Term)]) -> Fields {
    let mut fields = with(
        lease,
        &[
            ("from_state", text("running")),
            ("to_state", text("queued")),
        ],
    );
    fields.extend(more.iter().cloned());
    fields
}

fn paid(id: &str, more: &[(&'static str, Term)]) -> Fields {
    let mut fields = vec![
        ("id", text(id)),
        ("partition_key", text("p")),
        ("signal", text("paid")),
        ("if_state", text("queued")),
        ("transition_to", text("paid")),
    ];
    fields.extend(more.iter().cloned());
    fields
}

/// Every form of what brings something to a Flow that goes on, with `more`
/// where it takes bytes of the client's.
fn needs(lease: &Fields, more: &str) -> Vec<(&'static str, Fields)> {
    let values = ("values", map(&[("receipt", text(more))]));
    let payload = ("payload", text(more));
    let kid = [
        ("id", text("kid")),
        ("type", text("t")),
        ("payload", text(more)),
    ];
    let children = [
        ("group_id", text("g")),
        ("wait", text("none")),
        ("success", text("done")),
        ("failure", text("broken")),
        ("children", Term::List(vec![map(&kid)])),
    ];
    let item = map(&move_on(lease, std::slice::from_ref(&payload)));
    let step = [("lease_ms", Term::Int(60_000)), ("payload", text(more))];
    let mut asked = approval("asked now");
    asked.push(("reason", text(more)));
    let mut charge = reserve(lease, "charge");
    charge.retain(|(name, _)| *name != "operation_digest");
    charge.push(("operation_digest", text(more)));
    vec![
        ("FLOW.SIGNAL", paid("paying", std::slice::from_ref(&values))),
        ("FLOW.EFFECT.RESERVE", charge),
        ("FLOW.APPROVAL.REQUEST", asked),
        ("FLOW.SPAWN_CHILDREN", with(lease, &children)),
        ("FLOW.TRANSITION", move_on(lease, &[values])),
        ("FLOW.TRANSITION", move_on(lease, &[payload])),
        ("FLOW.STEP_CONTINUE", move_on(lease, &step)),
        (
            "FLOW.TRANSITION_MANY",
            vec![
                ("partition_key", text("p")),
                ("from_state", text("running")),
                ("to_state", text("queued")),
                ("items", Term::List(vec![item])),
            ],
        ),
    ]
}

/// The small ones, with those that take no bytes of the client's.
fn small(lease: &Fields) -> Vec<(&'static str, Fields)> {
    let budget = vec![
        ("scope", text("b")),
        ("amount", Term::Int(1)),
        ("limit", Term::Int(9)),
        ("window_ms", Term::Int(1_000)),
    ];
    let mut small = needs(lease, "R-1");
    small.push(("FLOW.SIGNAL", paid("paying", &[])));
    small.push(("FLOW.BUDGET.RESERVE", budget));
    small
}

fn large(lease: &Fields) -> Vec<(&'static str, Fields)> {
    needs(lease, &"x".repeat(1_100))
}

fn busy() -> Answer {
    Err(ServiceError::Busy)
}

/// Fails unless `answer` to `request` is `busy`, or is not where it is not `to_be`.
fn is_busy(to_be: bool, answer: &Answer, request: &(&'static str, Fields)) -> TestResult {
    if (*answer == busy()) == to_be {
        Ok(())
    } else {
        Err(format!("{request:?} is answered {answer:?}").into())
    }
}

/// None of `requests` is taken, though one could go ahead.
fn refused(opened: &Opened, requests: &[(&'static str, Fields)]) -> TestResult {
    for request in requests {
        let (name, fields) = request;
        opened.let_one()?;
        is_busy(true, &opened.run(name, fields)?, request)?;
        is_busy(true, &opened.run_in_batch(name, fields)?, request)?;
    }
    Ok(())
}

/// Each of `requests` is taken once it may go ahead, and not before. It may
/// be refused for what it is, as one before it moved its Flow on, and is not
/// for want of room.
fn one_at_a_time(opened: &Opened, requests: &[(&'static str, Fields)]) -> TestResult {
    let router = opened.node()?.router.as_ref().ok_or("no router")?;
    // Those that are left from before.
    let _left = [false, true].map(|large| router.pressure.takes_needed(large));
    for request in requests {
        let (name, fields) = request;
        is_busy(true, &opened.run(name, fields)?, request)?;
        opened.let_one()?;
        is_busy(false, &opened.run(name, fields)?, request)?;
        is_busy(true, &opened.run_in_batch(name, fields)?, request)?;
    }
    Ok(())
}

/// All of `requests` are.
fn taken(opened: &Opened, requests: &[(&'static str, Fields)]) -> TestResult {
    for request in requests {
        is_busy(false, &opened.run(request.0, &request.1)?, request)?;
    }
    Ok(())
}

#[test]
fn what_a_flow_needs_goes_one_at_a_time_and_the_small_later_than_the_large() -> TestResult {
    for resource in BOTH {
        let opened = Opened::new(&format!("needs-{resource:?}"))?;
        let lease = opened.held("held")?;
        opened.waits("paying")?;
        for level in [Level::End, Level::Spent] {
            opened.has_left(resource, Some(level))?;
            one_at_a_time(&opened, &small(&lease))?;
            one_at_a_time(&opened, &large(&lease))?;
        }
        opened.has_left(resource, Some(Level::Slow))?;
        one_at_a_time(&opened, &large(&lease))?;
        taken(&opened, &small(&lease))?;
        refused(&opened, &adds(&lease, "a"))?;
        opened.has_left(resource, Some(Level::Full))?;
        taken(&opened, &large(&lease))?;
        refused(&opened, &adds(&lease, "a"))?;
    }
    Ok(())
}

#[test]
fn an_order_that_waits_for_its_payment_gets_it_from_a_node_near_its_end() -> TestResult {
    let opened = Opened::new("payment")?;
    opened.waits("paying")?;
    opened.has_left(Resource::Memory, Some(Level::Spent))?;
    let receipt = [("values", map(&[("receipt", text("R-1"))]))];
    assert_eq!(
        opened.run("FLOW.SIGNAL", &paid("paying", &receipt))?,
        busy()
    );
    opened.let_one()?;
    opened.run("FLOW.SIGNAL", &paid("paying", &receipt))??;
    let lease = opened.claim()?;
    opened.run("FLOW.COMPLETE", &lease)??;
    Ok(())
}

#[test]
fn whatever_is_left_it_takes_all_that_finishes_flows() -> TestResult {
    for resource in BOTH {
        let opened = Opened::new(&format!("finishes-{resource:?}"))?;
        let first = opened.held("first")?;
        opened.run("FLOW.EFFECT.RESERVE", &reserve(&first, "sent"))??;
        opened.run("FLOW.APPROVAL.REQUEST", &approval("asked"))??;
        opened.run("FLOW.SCHEDULE.CREATE", &daily("daily"))??;
        opened.waits("second")?;
        opened.waits("third")?;
        opened.has_left(resource, Some(Level::End))?;
        let taken = |name: &str, fields: &Fields| -> TestResult {
            let done = opened.run(name, fields)?;
            assert!(done.is_ok(), "{resource:?} {name} {fields:?}: {done:?}");
            Ok(())
        };
        let sent = [
            ("effect_key", text("sent")),
            ("external_id", text("mail-1")),
        ];
        taken("FLOW.EFFECT.CONFIRM", &with(&first, &sent))?;
        let answer = [("id", text("asked")), ("approver", text("ann"))];
        taken("FLOW.APPROVAL.APPROVE", &answer.to_vec())?;
        taken("FLOW.SCHEDULE.DELETE", &vec![("id", text("daily"))])?;
        let longer = [("lease_ms", Term::Int(60_000))];
        taken("FLOW.EXTEND_LEASE", &with(&first, &longer))?;
        // A move that brings nothing.
        taken("FLOW.TRANSITION", &move_on(&first, &[]))?;
        let result = [("result", text("done"))];
        taken("FLOW.COMPLETE", &with(&opened.claim()?, &result))?;
        let error = [("error", text("later"))];
        taken("FLOW.RETRY", &with(&opened.claim()?, &error))?;
        taken("FLOW.FAIL", &with(&opened.claim()?, &error))?;
    }
    Ok(())
}

#[test]
fn a_node_whose_disk_is_full_takes_nothing_that_only_adds_to_a_flow() -> TestResult {
    let opened = Opened::new("disk-adds")?;
    let lease = opened.held("held")?;
    opened.has_left(Resource::Disk, Some(Level::Short))?;
    for (name, fields) in adds(&lease, "a") {
        let done = opened.run(name, &fields)?;
        assert!(done.is_ok(), "{name} {fields:?}: {done:?}");
    }
    opened.has_left(Resource::Disk, Some(Level::Full))?;
    for (name, fields) in adds(&lease, "b") {
        assert_eq!(opened.run(name, &fields)?, busy(), "{name} {fields:?}");
        assert_eq!(opened.run_in_batch(name, &fields)?, busy(), "{name}");
    }
    // What a Flow needs is taken as ever.
    let done = opened.run("FLOW.EFFECT.RESERVE", &reserve(&lease, "charge"))?;
    assert!(done.is_ok(), "{done:?}");
    Ok(())
}

#[test]
fn a_node_that_takes_no_new_flows_starts_none_by_a_rewind_or_a_schedule() -> TestResult {
    for resource in BOTH {
        let opened = Opened::new(&format!("starts-{resource:?}"))?;
        let lease = opened.held("done")?;
        opened.run("FLOW.COMPLETE", &lease)??;
        let due = |id: &str| {
            vec![
                ("id", text(id)),
                ("delay_ms", Term::Int(1)),
                (
                    "target",
                    map(&[("type", text("scheduled")), ("partition_key", text("p"))]),
                ),
            ]
        };
        opened.run("FLOW.SCHEDULE.CREATE", &due("by itself"))??;
        opened.run("FLOW.SCHEDULE.CREATE", &due("by hand"))??;
        std::thread::sleep(Duration::from_millis(5));
        opened.has_left(resource, Some(Level::Short))?;
        let again = vec![
            ("id", text("done")),
            ("partition_key", text("p")),
            ("to_event", text("1000-1")),
        ];
        assert_eq!(opened.run("FLOW.REWIND", &again)?, busy());
        let fire = vec![("id", text("by hand"))];
        assert_eq!(opened.run("FLOW.SCHEDULE.FIRE", &fire)?, busy());
        assert_eq!(opened.run("FLOW.SCHEDULE.FIRE_DUE", &Vec::new())?, busy());
        assert!(!opened.poll()?, "{resource:?}: a schedule fired");
        assert_eq!(opened.node()?.measure().busy_new, 3);

        // They are late, and not lost.
        opened.has_left(resource, None)?;
        assert_ne!(opened.run("FLOW.REWIND", &again)?, busy());
        opened.run("FLOW.SCHEDULE.FIRE", &fire)??;
        assert!(opened.poll()?, "{resource:?}: no schedule fired");
    }
    Ok(())
}
