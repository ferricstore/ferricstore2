//! `FLOW.POLICY.SET` and `FLOW.POLICY.GET` (ADR-014 step 9), as
//! `Ferricstore.Flow.Policy`, `PolicyPatch` and `RetryPolicy` read, merge,
//! normalize and present a Flow type's policy.
//!
//! A policy is stored in its normalized form; a set merges its patch into
//! that form (or replaces it), normalizes the result again and raises the
//! type's generation. The typed protocol has no top-level `retention`,
//! `version`, `mode` or `governance`; the text form may set a type-level
//! retention. A state may carry a governance policy (ADR-014 step 15).

use std::collections::BTreeMap;

use wf_domain::policy::{Backoff, BackoffKind, InstalledRetryPolicy, RetryOverride};

use super::FlowError;
use super::opts::MAX_EXACT;
use super::term::Term;

mod merge;
mod normalize;
mod request;
mod resolve;

pub use merge::merge;
pub use normalize::normalize;
pub(crate) use normalize::retry_override;
pub use request::{PolicyGet, PolicySet, parse_get, parse_set, parse_set_text};
pub use resolve::{Lifecycle, lifecycle, reply};

/// Largest serialized policy, as Elixir's 256 KiB snapshot bound.
const MAX_SNAPSHOT_BYTES: usize = 262_144;
/// The keys of a set that belong to the policy itself.
const POLICY_KEYS: [&str; 5] = [
    "retry",
    "states",
    "max_active_ms",
    "indexed_attributes",
    "indexed_state_meta",
];

/// The policy keys a text set may also carry.
const TEXT_POLICY_KEYS: [&str; 7] = [
    "retry",
    "states",
    "max_active_ms",
    "indexed_attributes",
    "indexed_state_meta",
    "retention",
    "mode",
];

/// How Flows in one state are claimed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Any due Flow may run (the default).
    Parallel,
    /// One Flow at a time per partition, oldest first.
    Fifo,
}

impl Mode {
    /// The reply text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Parallel => "parallel",
            Self::Fifo => "fifo",
        }
    }
}

/// A retention override; absent fields inherit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Retention {
    /// How long a terminal Flow is kept.
    pub ttl_ms: Option<u64>,
    /// How many history events a Flow keeps.
    pub history_max_events: Option<u64>,
}

/// One state's policy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatePolicy {
    /// Claim mode.
    pub mode: Option<Mode>,
    /// Retry override for Flows retried from this state.
    pub retry: Option<RetryOverride>,
    /// Retention for Flows created in this state.
    pub retention: Option<Retention>,
    /// The state's normalized governance policy, encoded.
    pub governance: Option<Vec<u8>>,
}

impl StatePolicy {
    /// The state's governance policy as normalized.
    #[must_use]
    pub fn governance_term(&self) -> Option<Term> {
        match Term::decode(self.governance.as_deref()?) {
            Some((term, [])) => Some(term),
            _ => None,
        }
    }
}

/// A Flow type's normalized policy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FlowPolicy {
    /// Type-wide active-time limit.
    pub max_active_ms: Option<u64>,
    /// Type-wide retention, set only through the text form.
    pub retention: Option<Retention>,
    /// Type-wide retry override.
    pub retry: Option<RetryOverride>,
    /// Per-state policies.
    pub states: BTreeMap<Vec<u8>, StatePolicy>,
    /// Attribute names queries index.
    pub indexed_attributes: Option<Vec<String>>,
    /// The `state_meta` key queries index.
    pub indexed_state_meta: Option<String>,
}

impl FlowPolicy {
    /// The claim mode of `state`.
    #[must_use]
    pub fn mode(&self, state: &[u8]) -> Mode {
        self.states
            .get(state)
            .and_then(|policy| policy.mode)
            .unwrap_or(Mode::Parallel)
    }

    /// The stored form: the map a later set merges its patch into.
    #[must_use]
    pub fn term(&self) -> Term {
        let mut entries = Vec::new();
        if let Some(max) = self.max_active_ms {
            entries.push((b"max_active_ms".to_vec(), Term::int(max)));
        }
        if let Some(retry) = &self.retry {
            entries.push((b"retry".to_vec(), override_term(retry)));
        }
        if let Some(retention) = &self.retention {
            entries.push((b"retention".to_vec(), retention_term(retention)));
        }
        let states = self
            .states
            .iter()
            .map(|(state, policy)| (state.clone(), state_term(policy)))
            .collect();
        entries.push((b"states".to_vec(), Term::Map(states)));
        if let Some(names) = &self.indexed_attributes {
            let names = names.iter().map(|name| Term::text(name)).collect();
            entries.push((b"indexed_attributes".to_vec(), Term::List(names)));
        }
        if let Some(key) = &self.indexed_state_meta {
            entries.push((b"indexed_state_meta".to_vec(), Term::text(key)));
        }
        Term::Map(entries)
    }
}

/// A state's policy with only its given fields.
fn state_term(policy: &StatePolicy) -> Term {
    let mut fields = Vec::new();
    if let Some(mode) = policy.mode {
        fields.push((b"mode".to_vec(), Term::text(mode.as_str())));
    }
    if let Some(retry) = &policy.retry {
        fields.push((b"retry".to_vec(), override_term(retry)));
    }
    if let Some(retention) = &policy.retention {
        fields.push((b"retention".to_vec(), retention_term(retention)));
    }
    if let Some(governance) = policy.governance_term() {
        fields.push((b"governance".to_vec(), governance));
    }
    Term::Map(fields)
}

/// A retention override with only its given fields.
fn retention_term(retention: &Retention) -> Term {
    let mut kept = Vec::new();
    if let Some(ttl) = retention.ttl_ms {
        kept.push((b"ttl_ms".to_vec(), Term::int(ttl)));
    }
    if let Some(max) = retention.history_max_events {
        kept.push((b"history_max_events".to_vec(), Term::int(max)));
    }
    Term::Map(kept)
}

/// A full backoff as a map.
fn backoff_term(backoff: &Backoff) -> Term {
    Term::Map(vec![
        (b"kind".to_vec(), Term::text(backoff.kind.as_str())),
        (b"base_ms".to_vec(), Term::int(backoff.base_ms)),
        (b"max_ms".to_vec(), Term::int(backoff.max_ms)),
        (
            b"jitter_pct".to_vec(),
            Term::int(u64::from(backoff.jitter_pct)),
        ),
    ])
}

/// A retry override with only its given fields.
fn override_term(retry: &RetryOverride) -> Term {
    let mut entries = Vec::new();
    if let Some(max) = retry.max_retries {
        entries.push((b"max_retries".to_vec(), Term::int(u64::from(max))));
    }
    if let Some(backoff) = &retry.backoff {
        entries.push((b"backoff".to_vec(), backoff_term(backoff)));
    }
    if let Some(target) = &retry.exhausted_to {
        entries.push((b"exhausted_to".to_vec(), Term::Bin(target.clone())));
    }
    Term::Map(entries)
}

/// Precomputed capability bitmask on an [`Installed`] policy so shard hot paths
/// check O(1) flags instead of re-scanning states or falling back on unrelated
/// policies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PolicyFlags(u8);

impl PolicyFlags {
    const FIFO: u8 = 1 << 0;
    const INDEXED_ATTRS: u8 = 1 << 1;
    const RETRY_OVERRIDE: u8 = 1 << 2;
    const LIFECYCLE_OVERRIDE: u8 = 1 << 3;
    const STATE_GOVERNANCE: u8 = 1 << 4;

    #[must_use]
    fn from_policy(policy: &FlowPolicy) -> Self {
        let mut bits = 0_u8;
        if policy
            .states
            .values()
            .any(|state| state.mode == Some(Mode::Fifo))
        {
            bits |= Self::FIFO;
        }
        if policy
            .indexed_attributes
            .as_ref()
            .is_some_and(|names| !names.is_empty())
            || policy.indexed_state_meta.is_some()
        {
            bits |= Self::INDEXED_ATTRS;
        }
        if policy.retry.is_some() || policy.states.values().any(|state| state.retry.is_some()) {
            bits |= Self::RETRY_OVERRIDE;
        }
        if policy.max_active_ms.is_some()
            || policy.retention.is_some()
            || policy
                .states
                .values()
                .any(|state| state.retention.is_some())
        {
            bits |= Self::LIFECYCLE_OVERRIDE;
        }
        if policy
            .states
            .values()
            .any(|state| state.governance.is_some())
        {
            bits |= Self::STATE_GOVERNANCE;
        }
        Self(bits)
    }

    /// Whether any state configures `Mode::Fifo`.
    #[must_use]
    pub const fn has_fifo(self) -> bool {
        self.0 & Self::FIFO != 0
    }

    /// Whether the policy indexes attributes or `state_meta`.
    #[must_use]
    pub const fn has_indexed_attrs(self) -> bool {
        self.0 & Self::INDEXED_ATTRS != 0
    }

    /// Whether this policy forces terminal direct paths (`FAIL`/`CANCEL`) to fall back.
    #[must_use]
    pub const fn blocks_direct_terminal(self) -> bool {
        self.0 & (Self::FIFO | Self::INDEXED_ATTRS | Self::LIFECYCLE_OVERRIDE) != 0
    }

    /// Whether this policy forces state-changing direct paths to fall back.
    #[must_use]
    pub const fn blocks_direct_transition(self) -> bool {
        self.0
            & (Self::FIFO | Self::INDEXED_ATTRS | Self::LIFECYCLE_OVERRIDE | Self::STATE_GOVERNANCE)
            != 0
    }

    /// Whether this policy forces `RETRY` direct path to fall back.
    #[must_use]
    pub const fn blocks_direct_retry(self) -> bool {
        (self.0 & Self::RETRY_OVERRIDE != 0) || self.blocks_direct_transition()
    }
}

/// The policy a shard holds for one type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Installed {
    /// The type.
    pub flow_type: Vec<u8>,
    /// Raised by every set.
    pub generation: u64,
    /// The policy.
    pub policy: FlowPolicy,
    /// Its retry view, as the domain reducer reads it.
    pub retry: InstalledRetryPolicy,
    /// The hash effects of the type are decided under, computed here once.
    pub policy_hash: Vec<u8>,
    /// Precomputed fast-path capability flags.
    pub flags: PolicyFlags,
}

impl Installed {
    /// Builds the entry for a normalized policy.
    ///
    /// # Errors
    /// Refuses a retry the domain does not accept.
    pub fn new(flow_type: Vec<u8>, generation: u64, policy: FlowPolicy) -> Result<Self, FlowError> {
        let states = policy
            .states
            .iter()
            .filter_map(|(state, entry)| Some((state.clone(), entry.retry.clone()?)))
            .collect();
        let retry = InstalledRetryPolicy::new(
            flow_type.clone(),
            policy.retry.clone().unwrap_or_default(),
            states,
        )
        .map_err(FlowError::Domain)?;
        let policy_hash = super::effect::denial::policy_hash(&policy.term());
        let flags = PolicyFlags::from_policy(&policy);
        Ok(Self {
            flow_type,
            generation,
            policy,
            retry,
            policy_hash,
            flags,
        })
    }
}

fn rejected(text: &str) -> FlowError {
    FlowError::rejected(text.to_owned())
}

/// Refuses a policy larger than the snapshot bound.
///
/// # Errors
/// Elixir's snapshot-size refusal.
pub fn check_size(policy: &Term) -> Result<(), FlowError> {
    let mut encoded = Vec::new();
    let fits = policy.encode(&mut encoded).is_some() && encoded.len() <= MAX_SNAPSHOT_BYTES;
    if fits {
        Ok(())
    } else {
        Err(rejected(&format!(
            "ERR flow policy snapshot exceeds {MAX_SNAPSHOT_BYTES} bytes"
        )))
    }
}

/// The next generation after `stored`, as `PolicyMigration.next_generation/1`.
///
/// # Errors
/// Refuses a stale expected generation or an exhausted one.
pub fn next_generation(stored: u64, expected: Option<u64>) -> Result<u64, FlowError> {
    if expected.is_some_and(|expected| expected != stored) {
        return Err(rejected("ERR stale flow policy generation"));
    }
    stored
        .checked_add(1)
        .filter(|next| *next <= MAX_EXACT)
        .ok_or_else(|| rejected("ERR flow policy generation exhausted"))
}

/// The domain's backoff kind for a text.
pub(crate) fn backoff_kind(text: &[u8]) -> Option<BackoffKind> {
    match text {
        b"none" => Some(BackoffKind::None),
        b"fixed" => Some(BackoffKind::Fixed),
        b"linear" => Some(BackoffKind::Linear),
        b"exponential" => Some(BackoffKind::Exponential),
        _ => None,
    }
}
