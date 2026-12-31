//! The commands of a random run, with fields drawn anew each time.

use wf_application::commands::flow::{Term, keys};
use wf_application::commands::queue::Partition;

use super::super::pair::{PARTITION, TestResult, bin, list};
use super::{OWNER, Run, STATES, named};

impl Run {
    /// A value of the owner that may be there, or an old one of the Flow's own.
    fn reference(&mut self, name: &[u8]) -> Vec<u8> {
        let reference = self.some_reference(name);
        let now = self.pair.now;
        match self.pair.leader.state.value_bytes(now, &reference) {
            Some(_) => self.absent.remove(&reference),
            None => self.absent.insert(reference.clone()),
        };
        reference
    }

    fn some_reference(&mut self, name: &[u8]) -> Vec<u8> {
        let partition = Partition::parse(PARTITION);
        let version = self.dice.roll(9) + 1;
        let other = keys::named_value_ref(&partition, OWNER, name, version);
        let entry = self.pair.entry(&self.flow);
        let Some(meta) = entry.and_then(|entry| entry.meta.as_deref()) else {
            return other;
        };
        let kept = u64::try_from(meta.retained.len()).unwrap_or(0);
        if kept == 0 || version > 4 {
            return other;
        }
        let at = usize::try_from(self.dice.roll(kept)).unwrap_or(0);
        match meta.retained.keys().nth(at) {
            Some((b'n', name, version)) => {
                keys::named_value_ref(&partition, &self.flow, name, *version)
            }
            Some((kind, _, version)) => {
                keys::value_ref(&partition, char::from(*kind), &self.flow, *version)
            }
            None => other,
        }
    }

    pub(super) fn signal(&mut self) -> TestResult {
        let mut fields = vec![("signal", bin(b"tick"))];
        if self.dice.roll(3) == 0 {
            let key = named("key", self.dice.roll(500));
            fields.push(("idempotency_key", Term::Bin(key)));
        }
        if self.dice.roll(3) == 0 {
            let values = self.map(5, |run, _| Term::Bin(run.bytes(900)));
            if self.dice.roll(4) != 0
                && let Term::Map(entries) = &values
            {
                let names: Vec<&[u8]> = entries.iter().map(|(name, _)| name.as_slice()).collect();
                fields.push(("override_values", list(&names)));
            }
            fields.push(("values", values));
        }
        if self.dice.roll(6) == 0 {
            let refs = self.map(4, |run, name| Term::Bin(run.reference(name)));
            fields.push(("value_refs", refs));
        }
        if self.dice.roll(6) == 0 {
            let names = [self.dice.roll(60), self.dice.roll(60)].map(|n| named("n", n));
            fields.push(("drop_values", list(&names.each_ref().map(Vec::as_slice))));
        }
        if self.dice.roll(5) == 0 {
            fields.push(("if_state", list(&STATES)));
            let to = self.state();
            fields.push(("transition_to", Term::Bin(to)));
        }
        self.send("FLOW.SIGNAL", fields)
    }

    /// A command of the Flow's worker, with fields any of them takes.
    pub(super) fn work(&mut self) -> TestResult {
        let mut fields = self.lease();
        if self.dice.roll(3) == 0 {
            let labels = self.map(4, |run, _| Term::int(run.dice.roll(9)));
            fields.push(("attributes_merge", labels));
        }
        if self.dice.roll(5) == 0 {
            let name = named("n", self.dice.roll(60));
            fields.push(("attributes_delete", list(&[&name])));
        }
        if self.dice.roll(3) == 0 {
            let labels = self.map(3, |run, _| Term::int(run.dice.roll(9)));
            fields.push(("state_meta", labels));
        }
        let long = self.dice.roll(4) == 0;
        let value = Term::Bin(self.bytes(if long { 9_000 } else { 20 }));
        // A move says the state the Flow is in, a step the one its worker sees.
        let entry = self.pair.entry(&self.flow);
        let state = entry.map(|entry| entry.record.state().to_vec());
        let logical = entry.and_then(|entry| entry.record.run_state().map(<[u8]>::to_vec));
        let steps = self.dice.roll(3) == 0;
        let state = if steps { logical } else { state };
        let from = Term::Bin(state.unwrap_or_else(|| b"a".to_vec()));
        let to = Term::Bin(self.state());
        let name = match self.dice.roll(52) {
            0..=14 if !steps => {
                fields.extend([("from_state", from), ("to_state", to), ("payload", value)]);
                "FLOW.TRANSITION"
            }
            0..=14 => {
                fields.extend([
                    ("from_state", from),
                    ("to_state", to),
                    ("lease_ms", Term::int(300_000)),
                ]);
                "FLOW.STEP_CONTINUE"
            }
            15..=26 => {
                fields.extend([("error", value), ("run_at_ms", Term::int(self.pair.now))]);
                "FLOW.RETRY"
            }
            27..=36 => {
                fields.push(("lease_ms", Term::int(300_000)));
                "FLOW.EXTEND_LEASE"
            }
            37..=46 => {
                fields.push(("reason", bin(b"later")));
                "FLOW.RELEASE"
            }
            47 | 48 => {
                fields.push(("result", value));
                "FLOW.COMPLETE"
            }
            49 | 50 => {
                fields.push(("error", value));
                "FLOW.FAIL"
            }
            _ => {
                fields.push(("reason", bin(b"not needed")));
                "FLOW.CANCEL"
            }
        };
        self.send(name, fields)
    }

    pub(super) fn effect(&mut self) -> TestResult {
        let mut fields = self.lease();
        let key = named("e", self.dice.roll(25));
        fields.push(("effect_key", Term::Bin(key.clone())));
        let name = match self.dice.roll(6) {
            0 | 1 => {
                fields.push(("effect_type", bin(b"mail")));
                fields.push(("operation_digest", bin(b"digest")));
                fields.push(("idempotency_key", Term::Bin(key)));
                "FLOW.EFFECT.RESERVE"
            }
            2 | 3 => {
                fields.push(("external_id", bin(b"out-1")));
                "FLOW.EFFECT.CONFIRM"
            }
            4 => {
                fields.push(("error", Term::Bin(vec![b'e'; 30])));
                "FLOW.EFFECT.FAIL"
            }
            _ => {
                fields.push(("reason", bin(b"undone")));
                "FLOW.EFFECT.COMPENSATE"
            }
        };
        self.send(name, fields)
    }

    /// The Flow starts a few children, and they are claimed.
    pub(super) fn spawn(&mut self) -> TestResult {
        let count = usize::try_from(self.dice.roll(12)).unwrap_or(0) + 1;
        let first = self.spawned;
        self.spawned += count;
        let mut children = Vec::new();
        for n in first..self.spawned {
            let mut child = vec![
                (b"id".to_vec(), Term::Bin(format!("child-{n}").into_bytes())),
                (b"type".to_vec(), bin(b"child")),
            ];
            // It may be given a value that its parent forgets by this.
            if self.dice.roll(8) == 0 {
                let old = Term::Bin(self.reference(b"old"));
                child.push((
                    b"value_refs".to_vec(),
                    Term::Map(vec![(b"v".to_vec(), old)]),
                ));
            }
            children.push(Term::Map(child));
        }
        let mut fields = self.lease();
        fields.push(("children", Term::List(children)));
        fields.push(("group_id", Term::Bin(format!("g{first}").into_bytes())));
        fields.push(("wait_state", bin(b"a")));
        fields.push(("success", bin(b"b")));
        fields.push(("failure", bin(b"c")));
        if self.dice.roll(2) == 0 {
            fields.push(("wait", bin(b"any")));
        }
        self.send("FLOW.SPAWN_CHILDREN", fields)?;
        for child in self.pair.take_from(&[], b"child", count)? {
            let lease = vec![
                ("lease_token", bin(&child.lease_token)),
                ("fencing_token", Term::int(child.fence)),
            ];
            self.children.push((child.id.clone(), lease));
        }
        Ok(())
    }

    pub(super) fn end_child(&mut self) -> TestResult {
        let Some((id, mut fields)) = self.children.pop() else {
            return Ok(());
        };
        let name = if self.dice.roll(4) == 0 {
            fields.push(("error", bin(b"no")));
            "FLOW.FAIL"
        } else {
            fields.push(("result", bin(b"yes")));
            "FLOW.COMPLETE"
        };
        self.send_to(&id, name, fields)
    }

    /// Goes back to an event of the past, as only a finished Flow may that has
    /// no children; another takes the place of one that cannot.
    pub(super) fn rewind(&mut self) -> TestResult {
        let events = self
            .pair
            .entry(&self.flow)
            .map(|entry| entry.history.events());
        let events = events.unwrap_or_default();
        let count = u64::try_from(events.len())?.max(1);
        let at = usize::try_from(self.dice.roll(count))?;
        if let Some(event) = events.get(at) {
            let fields = vec![("to_event", Term::Bin(event.id().into_bytes()))];
            self.send("FLOW.REWIND", fields)?;
        }
        if self.finished() {
            self.begin()
        } else {
            Ok(())
        }
    }
}
