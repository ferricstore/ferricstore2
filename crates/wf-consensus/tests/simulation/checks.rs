//! What every run must keep (ADR-041), checked once its group settled: no
//! task panicked; two members' logs hold the same entry at every index both
//! hold (each drops its log behind its snapshots), and every machine holds
//! the same writes; no write is applied twice, and every acknowledged write
//! is applied, in the order acknowledged. A read (step 3) answers only with
//! writes the group took, in the order it took them; with every write
//! acknowledged before it began; and with no fewer writes than a read that
//! ended before it began. Two members may lead one term (`OpenRaft`'s
//! `leader_id_adv`), so who leads is noted, not checked (step 4).

use std::collections::{BTreeMap, BTreeSet};

use super::world::{Read, Seen, World};

/// Whether `world` kept every promise; what it broke otherwise.
pub(crate) fn hold(world: &World) -> Result<(), String> {
    let mut broken: Vec<String> = World::panics()
        .into_iter()
        .map(|panic| format!("a task panicked: {panic}"))
        .collect();
    logs_agree(world, &mut broken);
    if let Some(applied) = applied(world, &mut broken) {
        writes_kept(world, &applied, &mut broken);
        reads_kept(world, &applied, &mut broken);
    }
    if broken.is_empty() {
        Ok(())
    } else {
        Err(broken.join("\n"))
    }
}

fn logs_agree(world: &World, broken: &mut Vec<String>) {
    let logs = world.logs();
    if logs.is_empty() {
        broken.push("no member keeps a log".to_owned());
    }
    for (place, (id, log)) in logs.iter().enumerate() {
        for (other, theirs) in logs.iter().skip(place.saturating_add(1)) {
            let differ = log
                .entries
                .iter()
                .filter(|(index, entry)| {
                    theirs
                        .entries
                        .get(index)
                        .is_some_and(|their| their != *entry)
                })
                .count();
            if differ > 0 {
                broken.push(format!(
                    "m{id}'s log and m{other}'s hold different entries at {differ} indexes"
                ));
            }
        }
    }
}

/// The writes every machine applied, in order; none when they differ.
fn applied(world: &World, broken: &mut Vec<String>) -> Option<Vec<u64>> {
    let mut machines = Vec::new();
    for (id, proposals) in world.machines() {
        let mut values = Vec::with_capacity(proposals.len());
        for proposal in proposals {
            let Ok(bytes) = <[u8; 8]>::try_from(proposal.as_slice()) else {
                broken.push(format!("m{id} applied a proposal no client wrote"));
                return None;
            };
            values.push(u64::from_be_bytes(bytes));
        }
        machines.push((id, values));
    }
    let Some((first, values)) = machines.first() else {
        broken.push("no member runs a machine".to_owned());
        return None;
    };
    let mut agree = true;
    for (id, other) in machines.iter().skip(1) {
        if other != values {
            agree = false;
            let at = other
                .iter()
                .zip(values)
                .position(|(theirs, ours)| theirs != ours)
                .unwrap_or_else(|| other.len().min(values.len()));
            broken.push(format!(
                "m{id} applied {} writes, m{first} {}; they part at the {}th: {:?} and {:?}",
                other.len(),
                values.len(),
                at.saturating_add(1),
                other.get(at),
                values.get(at)
            ));
        }
    }
    agree.then(|| values.clone())
}

fn writes_kept(world: &World, applied: &[u64], broken: &mut Vec<String>) {
    let mut seen = BTreeSet::new();
    for value in applied {
        if !seen.insert(*value) {
            broken.push(format!("write {value} was applied twice"));
        }
    }
    let at: BTreeMap<u64, usize> = applied
        .iter()
        .enumerate()
        .map(|(position, value)| (*value, position))
        .collect();
    let mut last: Option<usize> = None;
    for value in &world.acknowledged {
        let Some(position) = at.get(value).copied() else {
            broken.push(format!("acknowledged write {value} was lost"));
            continue;
        };
        if last.is_some_and(|last| last > position) {
            broken.push(format!(
                "acknowledged write {value} was applied before one acknowledged earlier"
            ));
        }
        last = Some(position);
    }
}

/// Each read that answered: it saw a prefix of what every machine applied,
/// holding each write acknowledged before it began; and no read saw fewer
/// writes than one that ended before it began.
fn reads_kept(world: &World, applied: &[u64], broken: &mut Vec<String>) {
    let at: BTreeMap<u64, usize> = applied
        .iter()
        .enumerate()
        .map(|(position, value)| (*value, position))
        .collect();
    let answered: Vec<(&Read, &[u64])> = world
        .reads
        .iter()
        .filter_map(|read| match &read.seen {
            Seen::Values(values) => Some((read, values.as_slice())),
            Seen::Refused | Seen::Down | Seen::Unanswered => None,
        })
        .collect();
    for (read, values) in &answered {
        let (member, began) = (read.member, read.began);
        if applied.get(..values.len()) != Some(*values) {
            broken.push(format!(
                "a read on m{member} (event {began}) saw {} writes, the last {:?}, \
                 which are not the first the group took",
                values.len(),
                values.last()
            ));
        }
        let missed = world.acknowledged.iter().take(read.after).find(|value| {
            at.get(value)
                .is_none_or(|position| *position >= values.len())
        });
        if let Some(value) = missed {
            broken.push(format!(
                "a read on m{member} (event {began}) missed write {value}, acknowledged before it began"
            ));
        }
    }
    for (earlier, seen) in &answered {
        let fewer = answered
            .iter()
            .find(|(later, values)| later.began > earlier.ended && values.len() < seen.len());
        if let Some((later, values)) = fewer {
            broken.push(format!(
                "a read on m{} (event {}) saw {} writes, fewer than the {} a read on m{} \
                 saw before it began (event {})",
                later.member,
                later.began,
                values.len(),
                seen.len(),
                earlier.member,
                earlier.ended
            ));
        }
    }
}
