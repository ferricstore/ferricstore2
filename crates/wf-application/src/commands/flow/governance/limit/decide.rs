//! Deciding a limit command from an in-memory or stored [`Owner`]. Like Elixir,
//! the owner is stored again after a refusal that changed it (a reclaim,
//! a reclaim mark, a new owner).

use super::super::super::FlowError;
use super::super::super::term::{Term, map};
use super::super::{Change, Decided};
use super::request::{Configuration, Op};
use super::{Command, Lease, Owner};

/// Compact typed outcome of an internal `FLOW.LIMIT.SPEND` without building an
/// intermediate 16-lease `Term::Map`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpendFast {
    /// Reservation ids granted to the spend.
    pub ids: Vec<Vec<u8>>,
    /// Lease expiry timestamp in milliseconds.
    pub expires: u64,
    /// Remaining available credits on the spent shard lease.
    pub lease_available: u64,
    /// Remaining unleased credits on the owner.
    pub owner_free: u64,
}

fn rejected(text: &str) -> FlowError {
    FlowError::rejected(text.to_owned())
}

/// `flow_limit_apply_configuration/2`.
fn configure(owner: &mut Owner, configuration: &Configuration) -> Result<bool, FlowError> {
    let Some(limit) = configuration.limit else {
        return Ok(false);
    };
    match configuration.config_version {
        None if limit == owner.limit => Ok(false),
        None => Err(rejected(
            "ERR flow limit config_version is required to change limit",
        )),
        Some(version) => owner.reconfigure(limit, version, configuration.policy_version),
    }
}

fn ensure_owner<'a>(
    slot: &'a mut Option<Owner>,
    command: &Command,
    fields: &super::Fields,
) -> Result<(&'a mut Owner, bool), Result<Term, FlowError>> {
    if slot.is_some() {
        return slot
            .as_mut()
            .map(|owner| (owner, false))
            .ok_or(Err(FlowError::Unavailable));
    }
    let configuration = &fields.configuration;
    if command.op == Op::Lease
        && let Some(limit) = configuration.limit
    {
        let created = Owner::new(
            &command.scope,
            limit,
            configuration.config_version.unwrap_or(0),
            configuration.policy_version,
        );
        return Ok((slot.insert(created), true));
    }
    Err(match command.op {
        Op::Get => Ok(Term::Nil),
        Op::Lease => Err(rejected(
            "ERR flow limit limit must be a non-negative integer",
        )),
        Op::Spend | Op::Release | Op::Renew => Err(rejected("ERR flow limit not found")),
    })
}

fn spend_core(
    owner: &mut Owner,
    command: &Command,
    fields: &super::Fields,
    now: u64,
) -> Result<(Result<SpendFast, FlowError>, bool), FlowError> {
    let configuration = match &command.late {
        Ok(configuration) => configuration,
        Err(error) => return Err(error.clone()),
    };
    let shard = command.shard_id;
    // The generation the spend's ids name is read before the spend reclaims or
    // retires anything.
    let epoch = owner.leases.get(&shard).map_or(0, |lease| lease.epoch);
    // A retirement the generations cannot number refuses the spend and
    // discards its changes, so it is found before anything changes: the
    // cached owner stays equal to its stored form. The lease reclaim would
    // keep is one still running at `now`.
    let will_exhaust_retire = owner.leases.get(&shard).is_some_and(|lease| {
        lease.expires_at_ms > now
            && lease.in_use == 0
            && lease.recorded != 0
            && owner.epoch >= super::super::super::MAX_EXACT
    });
    if will_exhaust_retire {
        // A refused configuration is still reported first; it is checked
        // on a copy, on this path only.
        configure(&mut owner.clone(), configuration)?;
        return Err(rejected("ERR flow limit lease generation is exhausted"));
    }
    let mut changed = configure(owner, configuration)?;
    changed |= owner.reclaim(now);
    changed |= owner.retire(shard)?;
    match owner.spend(shard, fields.amount, (now, fields.ttl_ms, epoch)) {
        Ok(spent) => Ok((Ok(spent), true)),
        Err(error) => Ok((Err(error), changed)),
    }
}

/// Decides `command` directly against a cached in-memory [`Owner`] slot,
/// returning `(reply, changed)` with zero decode and zero `Owner::clone`.
pub fn decide_in_memory(
    slot: &mut Option<Owner>,
    command: &Command,
    wall: u64,
) -> (Result<Term, FlowError>, bool) {
    let fields = match &command.fields {
        Ok(fields) => fields,
        Err(error) => return (Err(error.clone()), false),
    };
    let now = fields.now_ms.unwrap_or(wall);
    let shard = command.shard_id;
    let (owner, created) = match ensure_owner(slot, command, fields) {
        Ok(pair) => pair,
        Err(reply) => return (reply, false),
    };
    match command.op {
        Op::Get => {
            let changed = created | owner.reclaim(now);
            (Ok(owner.view()), changed)
        }
        Op::Lease => {
            let configured = match configure(owner, &fields.configuration) {
                Ok(changed) => changed,
                Err(error) => return (Err(error), false),
            };
            let ttl = fields.ttl_ms.unwrap_or(0);
            let (reply, granted) = owner.grant_view(shard, fields.amount, (now, ttl));
            (reply, created | configured | granted)
        }
        Op::Spend => match spend_core(owner, command, fields, now) {
            Err(error) => (Err(error), false),
            Ok((Ok(spent), changed)) => {
                let lease_view = owner.leases.get(&shard).map_or(Term::Nil, Lease::view);
                let reply = map(vec![
                    ("owner", owner.view()),
                    ("lease", lease_view),
                    (
                        "reservation_ids",
                        Term::List(spent.ids.into_iter().map(Term::Bin).collect()),
                    ),
                ]);
                (Ok(reply), created | changed)
            }
            Ok((Err(error), changed)) => (Err(error), created | changed),
        },
        Op::Release => {
            let (released, changed) = owner.release(shard, &fields.ids);
            (released.map(|()| owner.view()), created | changed)
        }
        Op::Renew => {
            let until = now.saturating_add(fields.ttl_ms.unwrap_or(0));
            let (reply, changed) = renew(owner, shard, (now, until), &fields.ids);
            (reply, created | changed)
        }
    }
}

impl Owner {
    /// Frees what every lease but the one of `shard` has left over. Returns
    /// whether there was any.
    pub fn gather(&mut self, shard: u64) -> bool {
        let mut any = false;
        for lease in self.leases.values_mut() {
            if lease.shard_id != shard && lease.available > 0 {
                lease.available = 0;
                lease.pending_reclaim = 0;
                any = true;
            }
        }
        if any {
            let _ = self.rebalance();
        }
        any
    }
}

/// Fast-path internal `Op::Spend` mutating a cached [`Owner`] directly in place.
pub fn decide_spend_owner(
    owner: &mut Owner,
    command: &Command,
    wall: u64,
) -> (Result<SpendFast, FlowError>, bool) {
    let fields = match &command.fields {
        Ok(fields) => fields,
        Err(error) => return (Err(error.clone()), false),
    };
    let now = fields.now_ms.unwrap_or(wall);
    match spend_core(owner, command, fields, now) {
        Ok(pair) => pair,
        Err(error) => (Err(error), false),
    }
}

/// Fast-path internal `Op::Spend` returning [`SpendFast`] directly without
/// building a 16-lease `Term::Map`.
pub fn decide_spend_fast(
    slot: &mut Option<Owner>,
    command: &Command,
    wall: u64,
) -> (Result<SpendFast, FlowError>, bool) {
    if let Err(error) = &command.fields {
        return (Err(error.clone()), false);
    }
    let Some(owner) = slot.as_mut() else {
        return (Err(rejected("ERR flow limit not found")), false);
    };
    decide_spend_owner(owner, command, wall)
}

/// Fast-path internal `Op::Lease` returning `(lease_available, owner_free)`
/// directly without building a 16-lease `Term::Map`.
pub fn decide_lease_fast(
    slot: &mut Option<Owner>,
    command: &Command,
    wall: u64,
) -> (Result<(u64, u64), FlowError>, bool) {
    let fields = match &command.fields {
        Ok(fields) => fields,
        Err(error) => return (Err(error.clone()), false),
    };
    let now = fields.now_ms.unwrap_or(wall);
    let shard = command.shard_id;
    let (owner, created) = match ensure_owner(slot, command, fields) {
        Ok(pair) => pair,
        Err(Err(error)) => return (Err(error), false),
        Err(Ok(_)) => return (Err(FlowError::Unavailable), false),
    };
    let configured = match configure(owner, &fields.configuration) {
        Ok(changed) => changed,
        Err(error) => return (Err(error), false),
    };
    let ttl = fields.ttl_ms.unwrap_or(0);
    let (reply, granted) = owner.grant_core(shard, fields.amount, (now, ttl));
    (reply, created | configured | granted)
}

/// Batches releases across multiple `shard_id`s directly on an existing [`Owner`].
pub fn release_many_owner(
    owner: &mut Owner,
    batches: &[(u64, Vec<Vec<u8>>)],
) -> (Result<u64, FlowError>, bool) {
    let mut changed = false;
    let mut refused = None;
    for (shard_id, ids) in batches {
        let (released, did_change) = owner.release(*shard_id, ids);
        changed |= did_change;
        if let Err(error) = released {
            refused.get_or_insert(error);
        }
    }
    (refused.map_or(Ok(owner.free), Err), changed)
}

/// Releases one shard's borrowed reservation id slices on an existing [`Owner`]
/// with zero `Vec<u8>` allocations (used by zero-alloc delta WAL replay).
pub fn release_many_slices(
    owner: &mut Owner,
    shard_id: u64,
    ids: &[&[u8]],
) -> (Result<(), FlowError>, bool) {
    owner.release(shard_id, ids)
}

/// Batches releases across multiple `shard_id`s of one limit owner in a single
/// round, returning `(Ok(owner.free), changed)` without building `Term::Map`.
/// Each shard's release stands alone, as when each was its own command: one
/// refused does not keep the others from releasing, and the first refusal is
/// the reply.
pub fn release_many_in_memory(
    slot: &mut Option<Owner>,
    batches: &[(u64, Vec<Vec<u8>>)],
) -> (Result<u64, FlowError>, bool) {
    let Some(owner) = slot.as_mut() else {
        return (Err(rejected("ERR flow limit not found")), false);
    };
    release_many_owner(owner, batches)
}

impl Command {
    /// Decides the command from the limit's stored form.
    pub fn decide(&self, stored_form: Option<&[u8]>, wall: u64) -> Decided {
        let mut slot = match stored_form.map(Owner::decode) {
            None => None,
            Some(Some(owner)) => Some(owner),
            Some(None) => return (Err(rejected("ERR flow limit record is corrupt")), None),
        };
        let (reply, changed) = decide_in_memory(&mut slot, self, wall);
        if !changed {
            return (reply, None);
        }
        match slot.as_ref().and_then(Owner::encode) {
            Some(bytes) => (reply, Some(Change::Put(bytes))),
            None => (Err(FlowError::Unavailable), None),
        }
    }
}

/// Elixir's `CreditLease.renew/3`: the shard's lease lasts at least until
/// `until`; a lease already reclaimed is gone. The reservations `ids`, of Flows
/// whose own leases ended, may have been given back since: each takes a credit
/// again, of the lease's or a free one, and without one its place is gone, too.
fn renew(
    owner: &mut Owner,
    shard: u64,
    (now, until): (u64, u64),
    ids: &[Vec<u8>],
) -> (Result<Term, FlowError>, bool) {
    let mut changed = owner.reclaim(now);
    let Owner { leases, free, .. } = owner;
    let Some(lease) = leases.get_mut(&shard) else {
        return (Err(rejected("ERR flow limit lease expired")), changed);
    };
    for id in ids {
        if lease.active.contains(id) {
            continue;
        }
        if let Some(left) = lease.available.checked_sub(1) {
            lease.available = left;
            lease.pending_reclaim = lease.pending_reclaim.min(left);
        } else if let Some(left) = free.checked_sub(1) {
            *free = left;
        } else {
            return (Err(rejected("ERR flow limit lease expired")), changed);
        }
        lease.in_use = lease.in_use.saturating_add(1);
        lease.recorded = lease.recorded.saturating_add(1);
        lease.active.insert(id.clone());
        changed = true;
    }
    if until > lease.expires_at_ms {
        lease.expires_at_ms = until;
        changed = true;
    }
    (Ok(lease.view()), changed)
}
