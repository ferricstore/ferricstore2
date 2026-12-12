//! Approvals' stored form, ported from Elixir's governance store tests:
//! a record with trailing bytes or an invalid shape is refused as corrupt.

use super::approval::{Approval, Command, Status, Version};
use super::{Change, parse};
use crate::commands::flow::FlowError;
use crate::commands::flow::term::{Term, map};

fn approval() -> Approval {
    Approval {
        id: b"a1".to_vec(),
        flow_id: b"f1".to_vec(),
        scope: b"s".to_vec(),
        reason: Some(b"why".to_vec()),
        requested_by: None,
        requested_at_ms: 10,
        assignees: vec![b"ann".to_vec()],
        policy_hash: None,
        policy_version: Some(Version::Number(7)),
        expires_at_ms: Some(20),
        status: Status::Pending,
        decided_by: None,
        decided_at_ms: None,
        decision_reason: None,
    }
}

#[test]
fn stored_approvals_round_trip_and_refuse_damage() -> Result<(), &'static str> {
    let stored = approval();
    let bytes = stored.encode().ok_or("encode")?;
    assert_eq!(Approval::decode(&bytes), Some(stored));
    let mut trailing = bytes;
    trailing.push(0);
    assert_eq!(Approval::decode(&trailing), None);
    for (key, value) in [
        ("status", Term::text("bogus")),
        ("assignees", Term::List(vec![Term::Int(1)])),
        ("requested_at_ms", Term::Int(-1)),
    ] {
        let Term::Map(mut entries) = approval().view() else {
            return Err("view is not a map");
        };
        entries.retain(|(held, _)| held.as_slice() != key.as_bytes());
        entries.push((key.as_bytes().to_vec(), value));
        let mut damaged = Vec::new();
        Term::Map(entries).encode(&mut damaged).ok_or("encode")?;
        assert_eq!(Approval::decode(&damaged), None, "{key}");
    }
    Ok(())
}

#[test]
fn a_corrupt_record_is_refused_and_left_alone() -> Result<(), FlowError> {
    let command = parse("FLOW.APPROVAL.GET", &map(vec![("id", Term::text("a1"))]))?;
    let (reply, change) = command.decide(Some(b"\x00"), 0);
    assert_eq!(
        reply,
        Err(FlowError::rejected(
            "ERR flow approval record is corrupt".to_owned()
        ))
    );
    assert_eq!(change, None);
    let decide = parse(
        "FLOW.APPROVAL.APPROVE",
        &map(vec![
            ("id", Term::text("a1")),
            ("approver", Term::text("x")),
        ]),
    )?;
    let stored = approval().encode().ok_or(FlowError::Unavailable)?;
    let (reply, change) = decide.decide(Some(&stored), 15);
    assert_eq!(
        reply.map(|view| view.get(b"status").cloned()),
        Ok(Some(Term::text("approved")))
    );
    assert!(matches!(change, Some(Change::Put(_))));
    Ok(())
}

#[test]
fn the_id_is_checked_by_the_native_layer_then_the_store() {
    assert_eq!(
        parse("FLOW.APPROVAL.GET", &map(vec![("id", Term::Int(5))])).err(),
        Some(FlowError::BadRequest(
            "ERR native field id must be binary".to_owned()
        ))
    );
    assert_eq!(
        parse("FLOW.APPROVAL.GET", &map(vec![("id", Term::text(""))])).err(),
        Some(FlowError::rejected(
            "ERR flow approval id must be a non-empty string".to_owned()
        ))
    );
    assert!(matches!(
        parse("FLOW.APPROVAL.GET", &map(vec![("id", Term::text("a"))])),
        Ok(super::Command::Approval(Command::Get(_)))
    ));
}

#[test]
fn stored_circuits_round_trip_and_refuse_damage() -> Result<(), FlowError> {
    let command = parse(
        "FLOW.CIRCUIT.OPEN",
        &map(vec![
            ("scope", Term::text("c")),
            ("window_ms", Term::Int(10)),
            ("now_ms", Term::Int(5)),
        ]),
    )?;
    let (reply, change) = command.decide(None, 0);
    let Some(Change::Put(bytes)) = change else {
        return Err(FlowError::Unavailable);
    };
    let stored = super::circuit::Circuit::decode(&bytes).ok_or(FlowError::Unavailable)?;
    assert_eq!(Ok(stored.view()), reply);
    let mut trailing = bytes;
    trailing.push(0);
    assert_eq!(super::circuit::Circuit::decode(&trailing), None);
    let get = parse("FLOW.CIRCUIT.GET", &map(vec![("scope", Term::text("c"))]))?;
    assert_eq!(
        get.decide(Some(&trailing), 0).0,
        Err(FlowError::rejected(
            "ERR flow circuit record is corrupt".to_owned()
        ))
    );
    Ok(())
}

#[test]
fn policy_version_fingerprints_are_elixirs() {
    use crate::routing::base64url_nopad;
    // Captured from the Elixir server's `policy_version_hash`.
    for (version, expected) in [
        (
            Term::text("pv1"),
            "mvjJaFOrYFE14c6NPWj3-0MhidqTGTqRVR0_vDpP4vU",
        ),
        (Term::Int(7), "DkKNcZoMDC2l16Duf-rTdbJKU3ZmpNKz1IsFovkce6U"),
        (
            Term::Int(70_000),
            "hUEWlrXw7heLoCLP_Bg5Pr0zvPQXAi4jv0xf3s5zpi0",
        ),
        (
            Term::Int(9_000_000_000_000),
            "eL4JmqkiVptXy5qN8dDtkAIDoOX3Oi4MLQhshTOPtUg",
        ),
    ] {
        let digest = super::limit::fingerprint(&version).map(|digest| base64url_nopad(&digest));
        assert_eq!(digest.as_deref(), Some(expected), "{version:?}");
    }
}

#[test]
fn stored_limits_round_trip_and_refuse_damage() -> Result<(), &'static str> {
    let owner = super::limit::Owner::new(b"s", 5, 1, super::limit::fingerprint(&Term::Int(1)));
    let bytes = owner.encode().ok_or("encode")?;
    assert_eq!(super::limit::Owner::decode(&bytes), Some(owner));
    let mut trailing = bytes;
    trailing.push(0);
    assert_eq!(super::limit::Owner::decode(&trailing), None);
    Ok(())
}

#[test]
fn a_budget_holds_at_most_4096_active_reservations() -> Result<(), &'static str> {
    // Elixir's `flow_governance_exhaustive_review_test.exs`: "budget active
    // reservations are bounded without breaking idempotent retries".
    use super::budget::{Budget, Command as BudgetCommand, Reservation, Status as Held};
    let reservations = (1..=4_096_u64)
        .map(|index| {
            let id = format!("reservation-{index}").into_bytes();
            let held = Reservation {
                id: id.clone(),
                amount: 1,
                actual_amount: None,
                status: Held::Reserved,
                usage: None,
                overage_amount: 0,
                reserved_at_ms: 0,
                settled_at_ms: None,
                window_start_ms: 0,
            };
            (id, held)
        })
        .collect();
    let budget = Budget {
        scope: b"scope".to_vec(),
        limit: 4_097,
        window_ms: 1_000,
        window_start_ms: 0,
        used: 4_096,
        reservations,
        settled: Vec::new(),
        generated: 0,
    };
    let stored = budget.encode().ok_or("the budget does not encode")?;
    let reserve = |id: &str| BudgetCommand::Reserve {
        scope: b"scope".to_vec(),
        amount: 1,
        now_ms: Some(1),
        reservation_id: Some(id.as_bytes().to_vec()),
        shape: (None, None),
    };
    let (retried, _) = reserve("reservation-1").decide(Some(&stored), 1);
    let retried = retried.map_err(|_| "a retry was refused")?;
    assert_eq!(retried.get(b"used"), Some(&Term::Int(4_096)));
    let (overflow, _) = reserve("overflow").decide(Some(&stored), 1);
    assert_eq!(
        overflow.err().map(|error| error.to_string()),
        Some("ERR flow budget has too many active reservations".to_owned())
    );
    Ok(())
}

fn limit_test_cmd(
    op: super::limit::Op,
    scope: &[u8],
    shard_id: u64,
    fields: super::limit::Fields,
    late: super::limit::Configuration,
) -> super::limit::Command {
    super::limit::Command::internal(op, scope.to_vec(), shard_id, fields, late)
}

fn check_owner_bytes(
    ref_change: Option<Change>,
    fast_owner: Option<&super::limit::Owner>,
    changed: bool,
) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
    if ref_change.is_some() != changed {
        return Err("changed flag mismatch".into());
    }
    let Some(Change::Put(bytes)) = ref_change else {
        return Ok(None);
    };
    let fast_bytes = fast_owner
        .and_then(super::limit::Owner::encode)
        .ok_or("encode failed")?;
    if bytes != fast_bytes || super::limit::Owner::decode(&bytes).as_ref() != fast_owner {
        return Err("encoded bytes or decoded owner mismatch".into());
    }
    Ok(Some(bytes))
}

fn verify_batched_release(
    scope: &[u8],
    mut ref_bytes: Option<Vec<u8>>,
    fast_owner: &mut Option<super::limit::Owner>,
    spent: [Vec<Vec<u8>>; 2],
) -> Result<(), Box<dyn std::error::Error>> {
    use super::limit::{Configuration, Fields, Op, Owner, release_many_in_memory};
    let [spent_s0, spent_s1] = spent;
    for (shard_id, ids) in [(0_u64, &spent_s0), (1, &spent_s1)] {
        let fields = Fields {
            ids: ids.clone(),
            now_ms: Some(1_050),
            ..Fields::default()
        };
        let rel = limit_test_cmd(
            Op::Release,
            scope,
            shard_id,
            fields,
            Configuration::default(),
        );
        let (ref_reply, ref_change) = rel.decide(ref_bytes.as_deref(), 1_050);
        ref_reply?;
        if let Some(Change::Put(bytes)) = ref_change {
            ref_bytes = Some(bytes);
        }
    }
    let (free_after, changed) = release_many_in_memory(fast_owner, &[(0, spent_s0), (1, spent_s1)]);
    if free_after? != 3 || !changed {
        return Err("unexpected free_after or changed".into());
    }
    let fast_bytes = fast_owner
        .as_ref()
        .and_then(Owner::encode)
        .ok_or("encode failed")?;
    if Some(fast_bytes.as_slice()) != ref_bytes.as_deref() {
        return Err("batched release bytes mismatch".into());
    }
    Ok(())
}

#[test]
fn limit_fast_paths_and_streaming_encode_match_reference_decide()
-> Result<(), Box<dyn std::error::Error>> {
    use super::limit::{
        self, Configuration, Fields, Op, Owner, decide_lease_fast, decide_spend_fast,
    };

    let scope = b"flow-running:fast-check";
    let cfg = Configuration {
        limit: Some(12),
        config_version: Some(3),
        policy_version: limit::fingerprint(&Term::text("pv-fast")),
    };
    let mut ref_bytes: Option<Vec<u8>> = None;
    let mut fast_owner: Option<Owner> = None;

    for (shard_id, amount, now) in [(0_u64, 5_u64, 1_000_u64), (1, 4, 1_010)] {
        let fields = Fields {
            amount,
            ttl_ms: Some(30_000),
            now_ms: Some(now),
            configuration: cfg.clone(),
            ..Fields::default()
        };
        let cmd = limit_test_cmd(Op::Lease, scope, shard_id, fields, Configuration::default());
        let (ref_reply, ref_change) = cmd.decide(ref_bytes.as_deref(), now);
        let (fast_reply, changed) = decide_lease_fast(&mut fast_owner, &cmd, now);
        let ref_term = ref_reply?;
        let (avail, free) = fast_reply?;
        assert_eq!(
            ref_term.get(b"lease").and_then(|l| l.get(b"available")),
            Some(&Term::Int(i64::try_from(avail)?))
        );
        assert_eq!(
            ref_term.get(b"owner").and_then(|o| o.get(b"free")),
            Some(&Term::Int(i64::try_from(free)?))
        );
        if let Some(bytes) = check_owner_bytes(ref_change, fast_owner.as_ref(), changed)? {
            ref_bytes = Some(bytes);
        }
    }

    let mut spent = [Vec::new(), Vec::new()];
    for (idx, (shard_id, amount, now)) in [(0_u64, 3_u64, 1_020_u64), (1, 2, 1_030)]
        .into_iter()
        .enumerate()
    {
        let fields = Fields {
            amount,
            ttl_ms: Some(30_000),
            now_ms: Some(now),
            ..Fields::default()
        };
        let cmd = limit_test_cmd(Op::Spend, scope, shard_id, fields, cfg.clone());
        let (ref_reply, ref_change) = cmd.decide(ref_bytes.as_deref(), now);
        let (fast_reply, changed) = decide_spend_fast(&mut fast_owner, &cmd, now);
        let ref_term = ref_reply?;
        let fast = fast_reply?;
        assert_eq!(fast.ids.len(), usize::try_from(amount)?);
        assert_eq!(
            ref_term.get(b"lease").and_then(|l| l.get(b"available")),
            Some(&Term::Int(i64::try_from(fast.lease_available)?))
        );
        assert_eq!(
            ref_term.get(b"owner").and_then(|o| o.get(b"free")),
            Some(&Term::Int(i64::try_from(fast.owner_free)?))
        );
        if let Some(bytes) = check_owner_bytes(ref_change, fast_owner.as_ref(), changed)? {
            ref_bytes = Some(bytes);
        }
        if let Some(slot) = spent.get_mut(idx) {
            *slot = fast.ids;
        }
    }

    let denied = limit_test_cmd(
        Op::Spend,
        scope,
        1,
        Fields {
            amount: 5,
            ttl_ms: Some(30_000),
            now_ms: Some(1_040),
            ..Fields::default()
        },
        cfg,
    );
    let (ref_denied, ref_ch) = denied.decide(ref_bytes.as_deref(), 1_040);
    let (fast_denied, changed) = decide_spend_fast(&mut fast_owner, &denied, 1_040);
    assert_eq!(ref_denied.err(), fast_denied.err());
    assert_eq!(ref_ch.is_some(), changed);

    verify_batched_release(scope, ref_bytes, &mut fast_owner, spent)
}
