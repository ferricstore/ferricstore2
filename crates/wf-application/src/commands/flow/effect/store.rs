//! A Flow's effects and governance ledger as stored with the Flow, and the
//! reply maps Elixir builds from them (`public_effect/2`, ledger events).

use super::super::pages::{Pages, Weigh};
use super::super::term::{Term, map};
use super::Status;

mod credit;
mod ledger;

pub use credit::Credit;
pub use ledger::{Event, Kind, Ledger, LedgerChanges};

/// One effect of a Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effect {
    /// What kind of effect it is.
    pub effect_type: Vec<u8>,
    /// The Flow's type when it was reserved.
    pub flow_type: Vec<u8>,
    /// The Flow's state when it was reserved.
    pub state: Vec<u8>,
    /// Where it is in its lifecycle.
    pub status: Status,
    /// What it does, for replay and conflict checks.
    pub operation_digest: Vec<u8>,
    /// The key the reservation carried.
    pub idempotency_key: Option<Vec<u8>>,
    /// The hash of the policy it was reserved under.
    pub policy_hash: Vec<u8>,
    /// When it was reserved.
    pub created_at_ms: u64,
    /// When it last moved.
    pub updated_at_ms: u64,
    /// The provider's id for it.
    pub external_id: Option<Vec<u8>>,
    /// What went wrong.
    pub error: Option<Vec<u8>>,
    /// Why.
    pub reason: Option<Vec<u8>>,
    /// How long it took.
    pub latency_ms: Option<u64>,
}

/// A Flow's effects by key, its ledger in time order, how many refusals it
/// has recorded (numbering their event ids), and the limit credit it holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Governance {
    /// Effects by key.
    pub effects: Pages<Vec<u8>, Effect>,
    /// Ledger events, oldest first.
    pub ledger: Ledger,
    /// Refusals recorded so far.
    pub denials: u64,
    /// The limit credit of its last governed claim.
    pub credit: Option<Credit>,
}

impl Weigh for Effect {
    fn weight(&self) -> usize {
        let named = [
            &self.effect_type,
            &self.flow_type,
            &self.state,
            &self.operation_digest,
            &self.policy_hash,
        ];
        let set = [
            &self.idempotency_key,
            &self.external_id,
            &self.error,
            &self.reason,
        ];
        named
            .into_iter()
            .chain(set.into_iter().flatten())
            .fold(0, |sum, field| sum.saturating_add(field.len()))
    }
}

/// The Flow fields every view carries.
#[derive(Clone, Copy, Debug)]
pub struct Owner<'a> {
    /// The Flow id.
    pub id: &'a [u8],
    /// Its partition's name.
    pub partition_key: &'a [u8],
}

fn bin(value: &[u8]) -> Term {
    Term::Bin(value.to_vec())
}

fn optional(entries: &mut Vec<(&str, Term)>, key: &'static str, value: Option<&Vec<u8>>) {
    if let Some(value) = value {
        entries.push((key, bin(value)));
    }
}

impl Effect {
    /// The effect as Elixir replies with it, `decision` added to a
    /// command's reply.
    #[must_use]
    pub fn view(&self, owner: Owner<'_>, effect_key: &[u8], decision: Option<&str>) -> Term {
        let mut entries = vec![
            ("flow_id", bin(owner.id)),
            ("partition_key", bin(owner.partition_key)),
            ("type", bin(&self.flow_type)),
            ("state", bin(&self.state)),
            ("effect_key", bin(effect_key)),
            ("effect_type", bin(&self.effect_type)),
            ("status", Term::text(self.status.name())),
            ("operation_digest", bin(&self.operation_digest)),
            (
                "idempotency_key",
                Term::optional_bin(self.idempotency_key.as_deref()),
            ),
            ("policy_hash", bin(&self.policy_hash)),
            ("policy_version", Term::Nil),
            ("created_at_ms", Term::int(self.created_at_ms)),
            ("updated_at_ms", Term::int(self.updated_at_ms)),
        ];
        optional(&mut entries, "external_id", self.external_id.as_ref());
        optional(&mut entries, "error", self.error.as_ref());
        optional(&mut entries, "reason", self.reason.as_ref());
        if let Some(latency) = self.latency_ms {
            entries.push(("latency_ms", Term::int(latency)));
        }
        if let Some(decision) = decision {
            entries.push(("decision", Term::text(decision)));
        }
        map(entries)
    }
}

fn text(term: &Term, key: &str) -> Option<Vec<u8>> {
    match term.get(key.as_bytes()) {
        Some(Term::Bin(value)) => Some(value.clone()),
        _ => None,
    }
}

/// A stored field that is neither absent nor of its type.
struct Damaged;

fn optional_text(term: &Term, key: &str) -> Result<Option<Vec<u8>>, Damaged> {
    match term.get(key.as_bytes()) {
        None | Some(Term::Nil) => Ok(None),
        Some(Term::Bin(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Damaged),
    }
}

fn integer(term: &Term, key: &str) -> Option<u64> {
    match term.get(key.as_bytes()) {
        Some(Term::Int(value)) => u64::try_from(*value).ok(),
        _ => None,
    }
}

impl Effect {
    fn term(&self, effect_key: &[u8]) -> Term {
        let owner = Owner {
            id: b"",
            partition_key: b"",
        };
        self.view(owner, effect_key, None)
    }

    fn from_term(term: &Term) -> Option<(Vec<u8>, Self)> {
        let latency_ms = match term.get(b"latency_ms") {
            None => None,
            Some(_) => Some(integer(term, "latency_ms")?),
        };
        let effect = Self {
            effect_type: text(term, "effect_type")?,
            flow_type: text(term, "type")?,
            state: text(term, "state")?,
            status: Status::parse(&text(term, "status")?)?,
            operation_digest: text(term, "operation_digest")?,
            idempotency_key: optional_text(term, "idempotency_key").ok()?,
            policy_hash: text(term, "policy_hash")?,
            created_at_ms: integer(term, "created_at_ms")?,
            updated_at_ms: integer(term, "updated_at_ms")?,
            external_id: optional_text(term, "external_id").ok()?,
            error: optional_text(term, "error").ok()?,
            reason: optional_text(term, "reason").ok()?,
            latency_ms,
        };
        Some((text(term, "effect_key")?, effect))
    }
}

impl Governance {
    /// Whether there is nothing to keep.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.effects.is_empty()
            && self.ledger.is_empty()
            && self.denials == 0
            && self.credit.is_none()
    }

    /// The stored form, an encoded term.
    #[must_use]
    pub fn encode(&self) -> Option<Vec<u8>> {
        let term = Term::List(vec![
            Term::List(
                self.effects
                    .iter()
                    .map(|(key, effect)| effect.term(key))
                    .collect(),
            ),
            Term::List(self.ledger.iter().map(Event::term).collect()),
            Term::int(self.denials),
            credit::term(self.credit.as_ref()),
        ]);
        let mut out = Vec::new();
        term.encode(&mut out)?;
        Some(out)
    }

    /// Reads the stored form; `None` when it is not one.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let Some((Term::List(parts), [])) = Term::decode(bytes) else {
            return None;
        };
        let [
            Term::List(effects),
            Term::List(ledger),
            Term::Int(denials),
            credit,
        ] = parts.as_slice()
        else {
            return None;
        };
        let credit = credit::decode(credit).ok()?;
        Some(Self {
            effects: effects
                .iter()
                .map(Effect::from_term)
                .collect::<Option<_>>()?,
            ledger: ledger.iter().map(Event::from_term).collect::<Option<_>>()?,
            denials: u64::try_from(*denials).ok()?,
            credit,
        })
    }
}
