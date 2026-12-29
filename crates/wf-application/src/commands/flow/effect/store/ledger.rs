//! A Flow's governance ledger: its events in time order, the newest kept.
//!
//! Copies of a ledger share what they have in common, and what one has more
//! than another is told by an event count from the front and the events added
//! ([`Ledger::changes`]), which is what a log keeps of a change (ADR-059).

use super::super::super::pages::{Pages, Weigh};
use super::super::super::term::{Term, map};
use super::super::{LEDGER_MAX_BYTES, LEDGER_MAX_EVENTS, Status};
use super::{Owner, bin, integer, text};

/// What a ledger event records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// An effect reached a status.
    Effect(Status),
    /// A reservation the policy refused.
    EffectDenied,
}

impl Kind {
    fn name(self) -> String {
        match self {
            Self::Effect(status) => format!("effect_{}", status.name()),
            Self::EffectDenied => "effect_denied".to_owned(),
        }
    }

    fn parse(name: &[u8]) -> Option<Self> {
        if name == b"effect_denied" {
            return Some(Self::EffectDenied);
        }
        name.strip_prefix(b"effect_")
            .and_then(Status::parse)
            .map(Self::Effect)
    }
}

/// One governance ledger event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    /// Its id: deterministic for effect moves, numbered for refusals.
    pub id: Vec<u8>,
    /// What it records.
    pub kind: Kind,
    /// When.
    pub at_ms: u64,
    /// The effect's key.
    pub effect_key: Vec<u8>,
    /// The effect's type.
    pub effect_type: Vec<u8>,
    /// The policy hash in force.
    pub policy_hash: Vec<u8>,
    /// A refusal's code, message and policy.
    pub denial: Option<[Vec<u8>; 3]>,
}

/// A Flow's ledger events in time order; those of one time as they came.
///
/// ```
/// use wf_application::commands::flow::effect::store::Ledger;
/// let ledger = Ledger::default();
/// assert!(ledger.is_empty() && ledger.iter().next().is_none());
/// ```
#[derive(Clone, Debug, Default)]
pub struct Ledger(Pages<Place, Event>);

/// An event's time, and how many of that time came before it.
type Place = (u64, u64);

/// What a ledger has that an older copy of it had not.
///
/// ```
/// use wf_application::commands::flow::effect::store::Ledger;
/// let ledger = Ledger::default();
/// let same = ledger.clone();
/// let changes = same.changes(&ledger).unwrap_or_default();
/// assert_eq!((changes.dropped, changes.added.len()), (0, 0));
/// ```
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LedgerChanges<'a> {
    /// How many of the oldest events are gone.
    pub dropped: usize,
    /// The events added, in order.
    pub added: Vec<&'a Event>,
}

impl Weigh for Place {
    fn weight(&self) -> usize {
        0
    }
}

/// The bytes the event takes in a stored ledger.
impl Weigh for Event {
    fn weight(&self) -> usize {
        let mut out = Vec::new();
        match self.term().encode(&mut out) {
            Some(()) => out.len(),
            None => usize::MAX,
        }
    }
}

/// The same events in the same order.
impl PartialEq for Ledger {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len() && self.iter().eq(other.iter())
    }
}

impl Eq for Ledger {}

impl FromIterator<Event> for Ledger {
    fn from_iter<T: IntoIterator<Item = Event>>(events: T) -> Self {
        let mut ledger = Self::default();
        for event in events {
            ledger.push(event);
        }
        ledger
    }
}

/// A list's tag and count before its items.
const LIST_HEADER_BYTES: usize = 5;

impl Ledger {
    /// The events, oldest first.
    pub fn iter(&self) -> impl Iterator<Item = &Event> + Clone {
        self.0.values()
    }

    /// How many events it has.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether it has none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The bytes it takes in a stored Flow.
    #[must_use]
    pub fn encoded_bytes(&self) -> usize {
        LIST_HEADER_BYTES.saturating_add(self.0.weight().1)
    }

    /// Puts `event` behind those of its time and before those of a later one.
    pub fn push(&mut self, event: Event) {
        let last = self.0.up_to(&(event.at_ms, u64::MAX));
        let before = last.filter(|(place, _)| place.0 == event.at_ms);
        let nth = before.map_or(0, |(place, _)| place.1.saturating_add(1));
        self.0.insert((event.at_ms, nth), event);
    }

    /// Takes the oldest event away.
    pub fn drop_oldest(&mut self) -> Option<Event> {
        let place = *self.0.first()?.0;
        self.0.remove(&place)
    }

    /// `Ledger.put_event/3`: appends `event` in time order (an equal event
    /// already present is kept once), then keeps the newest
    /// [`LEDGER_MAX_EVENTS`] within [`LEDGER_MAX_BYTES`].
    ///
    /// # Errors
    /// Elixir's text when another event holds the id.
    pub fn append(&mut self, event: Event) -> Result<(), String> {
        if let Some(existing) = self.iter().find(|held| held.id == event.id) {
            return if *existing == event {
                Ok(())
            } else {
                Err("ERR flow governance ledger event id already exists".to_owned())
            };
        }
        self.push(event);
        while self.len() > LEDGER_MAX_EVENTS
            || (self.len() > 1 && self.encoded_bytes() > LEDGER_MAX_BYTES)
        {
            self.drop_oldest();
        }
        Ok(())
    }

    /// What it has more than `was`, an older copy of it, and what it has not
    /// any more. `None` when that is not events added and the oldest dropped.
    #[must_use]
    pub fn changes<'a>(&'a self, was: &'a Self) -> Option<LedgerChanges<'a>> {
        let mut changes = LedgerChanges::default();
        let mut oldest = was.0.keys();
        for (place, event) in self.0.changes(&was.0) {
            match event {
                Some(event) if !was.0.contains_key(place) => changes.added.push(event),
                None if oldest.next() == Some(place) => {
                    changes.dropped = changes.dropped.saturating_add(1);
                }
                _ => return None,
            }
        }
        Some(changes)
    }
}

impl Event {
    /// The event as `FLOW.GOVERNANCE.LEDGER` lists it.
    #[must_use]
    pub fn view(&self, owner: Owner<'_>) -> Term {
        let status = match self.kind {
            Kind::Effect(status) => status.name(),
            Kind::EffectDenied => "denied",
        };
        let mut entries = vec![
            ("id", bin(&self.id)),
            ("flow_id", bin(owner.id)),
            ("partition_key", bin(owner.partition_key)),
            ("kind", Term::text(&self.kind.name())),
            ("at_ms", Term::int(self.at_ms)),
            ("effect_key", bin(&self.effect_key)),
            ("effect_type", bin(&self.effect_type)),
            ("status", Term::text(status)),
            ("policy_hash", bin(&self.policy_hash)),
            ("policy_version", Term::Nil),
        ];
        if let Some([code, message, policy]) = &self.denial {
            entries.extend([
                ("code", bin(code)),
                ("message", bin(message)),
                ("policy", bin(policy)),
            ]);
        }
        map(entries)
    }

    pub(super) fn term(&self) -> Term {
        let mut entries = vec![
            ("id", bin(&self.id)),
            ("kind", Term::text(&self.kind.name())),
            ("at_ms", Term::int(self.at_ms)),
            ("effect_key", bin(&self.effect_key)),
            ("effect_type", bin(&self.effect_type)),
            ("policy_hash", bin(&self.policy_hash)),
        ];
        if let Some(denial) = &self.denial {
            entries.push((
                "denial",
                Term::List(denial.iter().map(|part| bin(part)).collect()),
            ));
        }
        map(entries)
    }

    pub(super) fn from_term(term: &Term) -> Option<Self> {
        let denial = match term.get(b"denial") {
            None => None,
            Some(Term::List(parts)) => match parts.as_slice() {
                [Term::Bin(code), Term::Bin(message), Term::Bin(policy)] => {
                    Some([code.clone(), message.clone(), policy.clone()])
                }
                _ => return None,
            },
            Some(_) => return None,
        };
        Some(Self {
            id: text(term, "id")?,
            kind: Kind::parse(&text(term, "kind")?)?,
            at_ms: integer(term, "at_ms")?,
            effect_key: text(term, "effect_key")?,
            effect_type: text(term, "effect_type")?,
            policy_hash: text(term, "policy_hash")?,
            denial,
        })
    }
}
