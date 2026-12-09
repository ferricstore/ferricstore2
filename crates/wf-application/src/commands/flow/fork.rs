//! `FLOW.FORK`, `FLOW.FORK.GET` and `FLOW.FORK.CANCEL` (ADR-035), read and
//! answered as Elixir's `Ferricstore.Flow.Fork` does.
//!
//! A fork copies a Flow as it stood at one of its history events into new
//! runs of type `<type>#fork:<group>:<arm>` in the group's partition
//! `__flow_fork__:<group>`, so claims, stats and lists of the source type
//! never see them; a claim naming `fork_group` and `fork_arm` takes one arm
//! (`claim_lane`). The node reads the event on the source's shard
//! ([`Command::Fork`] answers a [`Seed`]), copies the source type's policy
//! to the fork type when the two differ, then creates the missing runs on
//! the group's shard ([`Command::Create`]). Every value is copied, so
//! neither side's retention reaches the other.

mod plan;
mod reply;
mod seed;

pub use plan::taken;
pub use reply::Run;
pub use seed::Seed;

use super::create::{self, CreateFlow};
use super::meta::{self, Attributes};
use super::opts::Opts;
use super::term::Term;
use super::{FlowError, MAX_FLOW_ID_BYTES};

const PARTITION_PREFIX: &[u8] = b"__flow_fork__:";
const TYPE_MARKER: &[u8] = b"#fork:";
const MAX_GROUP_BYTES: usize = 64;
const MAX_ARM_BYTES: usize = 32;
const MAX_COUNT: u64 = 100;
/// Most runs a group read or cancel visits, as in Elixir.
pub const MAX_GROUP_RUNS: usize = 1_000;
const DEFAULT_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
const MAX_TTL_MS: u64 = 365 * 24 * 60 * 60 * 1_000;
const DEFAULT_REASON: &[u8] = b"fork group cancelled";
/// The attribute naming a fork's source Flow.
pub const SOURCE: &str = "fork.source";
/// The attribute naming the history event a fork copies.
pub const EVENT: &str = "fork.event";
/// The attribute naming a fork's arm.
pub const ARM: &str = "fork.arm";

const FORK_OPTIONS: &[&str] = &[
    "id",
    "partition_key",
    "to_event",
    "group",
    "arm",
    "count",
    "expected_version",
    "run_at_ms",
    "ttl_ms",
    "attributes",
    "now_ms",
];

/// A fork command.
#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    /// `FLOW.FORK`; on the source's shard it reads the [`Seed`].
    Fork(Box<Fork>),
    /// The runs to create on the group's shard, made by the node.
    Create(Box<Create>),
    /// `FLOW.FORK.GET`.
    Get(Group),
    /// `FLOW.FORK.CANCEL`.
    Cancel(Cancel),
}

impl Command {
    /// Whether it only reads.
    #[must_use]
    pub const fn reads_only(&self) -> bool {
        matches!(self, Self::Get(_))
    }

    /// Whether it starts Flows, for admission.
    #[must_use]
    pub const fn starts_flows(&self) -> bool {
        matches!(self, Self::Fork(_) | Self::Create(_))
    }

    /// The Flow or group it addresses: a group's name, in its partition.
    #[must_use]
    pub fn target(&self) -> (&[u8], Option<&[u8]>) {
        match self {
            Self::Fork(fork) => (&fork.id, fork.partition_key.as_deref()),
            Self::Create(create) => (&create.group.name, Some(&create.group.partition)),
            Self::Get(group) | Self::Cancel(Cancel { group, .. }) => {
                (&group.name, Some(&group.partition))
            }
        }
    }
}

/// A fork group: its name and partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    /// The group's name.
    pub name: Vec<u8>,
    /// `__flow_fork__:<name>`.
    pub partition: Vec<u8>,
}

/// `FLOW.FORK`.
#[derive(Clone, Debug, PartialEq)]
pub struct Fork {
    /// The source Flow.
    pub id: Vec<u8>,
    /// The source's partition, if sent.
    pub partition_key: Option<Vec<u8>>,
    /// The history event to copy, `<ms>-<version>`.
    pub to_event: Vec<u8>,
    /// The group.
    pub group: Group,
    /// The arm.
    pub arm: Vec<u8>,
    /// How many runs the arm holds.
    pub count: u64,
    /// Each run's active life and its retention once terminal.
    pub ttl_ms: u64,
    /// The source's version, when the client checks it.
    pub expected_version: Option<u64>,
    /// Due time of the runs.
    pub run_at_ms: Option<u64>,
    /// Command time.
    pub now_ms: Option<u64>,
    /// Attributes merged over the event's.
    pub attributes: Attributes,
}

/// The runs of a fork to create on the group's shard.
#[derive(Clone, Debug, PartialEq)]
pub struct Create {
    /// The group.
    pub group: Group,
    /// The arm.
    pub arm: Vec<u8>,
    /// The source Flow.
    pub source_id: Vec<u8>,
    /// The copied event.
    pub event_id: Vec<u8>,
    /// Every run's id, in index order.
    pub ids: Vec<Vec<u8>>,
    /// Each run, but for its id.
    pub run: CreateFlow,
}

/// `FLOW.FORK.CANCEL`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cancel {
    /// The group.
    pub group: Group,
    /// Each cancelled run's reason.
    pub reason: Vec<u8>,
}

fn rejected(text: &str) -> FlowError {
    FlowError::rejected(text.to_owned())
}

/// Elixir's `name/3`: 1 to `max` bytes of letters, digits, `.`, `_` and
/// `-`, starting with a letter or digit.
fn name(value: Option<&Term>, key: &str, max: usize) -> Result<Vec<u8>, FlowError> {
    match value {
        None | Some(Term::Nil) => Err(rejected(&format!("ERR flow fork {key} is required"))),
        Some(Term::Bin(value)) if !value.is_empty() && value.len() <= max => {
            let allowed = |byte: &u8| byte.is_ascii_alphanumeric() || b"._-".contains(byte);
            if value.first().is_some_and(u8::is_ascii_alphanumeric) && value.iter().all(allowed) {
                Ok(value.clone())
            } else {
                Err(rejected(&format!(
                    "ERR flow fork {key} may hold only letters, digits, '.', '_' and '-'"
                )))
            }
        }
        Some(_) => Err(rejected(&format!(
            "ERR flow fork {key} must be 1 to {max} bytes"
        ))),
    }
}

fn group(value: Option<&Term>) -> Result<Group, FlowError> {
    let name = name(value, "group", MAX_GROUP_BYTES)?;
    Ok(Group {
        partition: [PARTITION_PREFIX, &name].concat(),
        name,
    })
}

/// The type of the forks of `flow_type` in `group`'s `arm`.
#[must_use]
pub fn fork_type(flow_type: &[u8], group: &[u8], arm: &[u8]) -> Vec<u8> {
    [flow_type, TYPE_MARKER, group, b":", arm].concat()
}

/// The base type, group and arm a fork lane's type names.
#[must_use]
pub fn lane(flow_type: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let at = flow_type
        .windows(TYPE_MARKER.len())
        .rposition(|window| window == TYPE_MARKER)?;
    let (base, rest) = flow_type.split_at_checked(at)?;
    let tail = rest.get(TYPE_MARKER.len()..)?;
    let split = tail.iter().position(|byte| *byte == b':')?;
    let (group, arm) = tail.split_at_checked(split)?;
    let arm = arm.get(1..)?;
    (!base.is_empty() && !group.is_empty() && !arm.is_empty()).then_some((base, group, arm))
}

/// Whether `flow_type` carries the `#fork:` lane marker.
#[must_use]
pub fn has_fork_marker(flow_type: &[u8]) -> bool {
    let mut rest = flow_type;
    while let Some(pos) = rest.iter().position(|byte| *byte == b'#') {
        let Some(candidate) = rest.get(pos..) else {
            break;
        };
        if candidate.starts_with(TYPE_MARKER) {
            return true;
        }
        let Some(next) = candidate.get(1..) else {
            break;
        };
        rest = next;
    }
    false
}

/// Refuses a client's create in a fork partition or of a fork type: only
/// `FLOW.FORK` makes fork lanes.
///
/// # Errors
/// Elixir's `reject_reserved/3` texts.
pub fn reject_reserved(flow_type: &[u8], partition_key: Option<&[u8]>) -> Result<(), FlowError> {
    if partition_key.is_some_and(|key| key.starts_with(PARTITION_PREFIX)) {
        return Err(rejected("ERR flow partition_key is reserved for forks"));
    }
    if has_fork_marker(flow_type) {
        return Err(rejected("ERR flow type is reserved for forks"));
    }
    Ok(())
}

/// Elixir's `claim_opts/2`: a claim naming `fork_group` and `fork_arm`
/// takes that arm's type in the group's partition and names no partition
/// itself. Returns the type to claim and the group's partition.
pub(super) fn claim_lane(
    opts: &Opts<'_>,
    flow_type: Vec<u8>,
) -> Result<(Vec<u8>, Option<Vec<u8>>), FlowError> {
    match (opts.get("fork_group"), opts.get("fork_arm")) {
        (None, None) => Ok((flow_type, None)),
        (Some(named), Some(arm)) => {
            let group = group(Some(named))?;
            let arm = name(Some(arm), "arm", MAX_ARM_BYTES)?;
            if opts.has("partition_key") || opts.has("partition_keys") {
                return Err(rejected(
                    "ERR flow fork claims take the group's partition; drop the partition",
                ));
            }
            Ok((
                fork_type(&flow_type, &group.name, &arm),
                Some(group.partition),
            ))
        }
        _ => Err(rejected(
            "ERR flow fork claims need both fork_group and fork_arm",
        )),
    }
}

fn bounded(opts: &Opts<'_>, key: &str, (default, max): (u64, u64)) -> Result<u64, FlowError> {
    match opts.get(key) {
        None => Ok(default),
        Some(Term::Int(value)) => u64::try_from(*value)
            .ok()
            .filter(|value| (1..=max).contains(value))
            .ok_or_else(|| rejected(&format!("ERR flow fork {key} must be between 1 and {max}"))),
        Some(_) => Err(rejected(&format!(
            "ERR flow fork {key} must be between 1 and {max}"
        ))),
    }
}

/// Reads `FLOW.FORK`.
///
/// # Errors
/// The Elixir server's refusal text for an invalid option.
pub fn parse(args: &Term) -> Result<Fork, FlowError> {
    let opts = Opts::new("FLOW.FORK", args, FORK_OPTIONS)?;
    let id = match opts.get("id") {
        Some(Term::Bin(id)) if !id.is_empty() => id.clone(),
        _ => return Err(rejected("ERR flow id must be a non-empty string")),
    };
    if id.len() > MAX_FLOW_ID_BYTES {
        return Err(FlowError::flow(
            "id",
            &format!("is longer than {MAX_FLOW_ID_BYTES} bytes"),
        ));
    }
    let to_event = opts.required_binary("to_event")?;
    let group = group(opts.get("group"))?;
    let arm = name(opts.get("arm"), "arm", MAX_ARM_BYTES)?;
    let count = bounded(&opts, "count", (1, MAX_COUNT))?;
    let ttl_ms = bounded(&opts, "ttl_ms", (DEFAULT_TTL_MS, MAX_TTL_MS))?;
    let expected_version = opts.non_neg_integer("expected_version")?;
    let run_at_ms = opts.non_neg_integer("run_at_ms")?;
    let now_ms = opts.non_neg_integer("now_ms")?;
    let attributes = meta::attributes(opts.get("attributes"))?;
    if attributes.keys().any(|name| name.starts_with("fork.")) {
        return Err(rejected(
            "ERR flow attribute names starting with fork. are reserved for forks",
        ));
    }
    Ok(Fork {
        partition_key: create::partition_key(&opts)?,
        id,
        to_event,
        group,
        arm,
        count,
        ttl_ms,
        expected_version,
        run_at_ms,
        now_ms,
        attributes,
    })
}

/// Reads `FLOW.FORK.GET`.
///
/// # Errors
/// The Elixir server's refusal text for an invalid group.
pub fn parse_get(args: &Term) -> Result<Group, FlowError> {
    let opts = Opts::new("FLOW.FORK.GET", args, &["group"])?;
    group(opts.get("group"))
}

/// Reads `FLOW.FORK.CANCEL`.
///
/// # Errors
/// The Elixir server's refusal text for an invalid option.
pub fn parse_cancel(args: &Term) -> Result<Cancel, FlowError> {
    let opts = Opts::new("FLOW.FORK.CANCEL", args, &["group", "reason"])?;
    let group = group(opts.get("group"))?;
    let reason = match opts.get("reason") {
        None => DEFAULT_REASON.to_vec(),
        Some(Term::Bin(reason)) if !reason.is_empty() => reason.clone(),
        Some(_) => return Err(rejected("ERR flow reason must be a non-empty string")),
    };
    Ok(Cancel { group, reason })
}

impl From<Command> for super::FlowCommand {
    fn from(command: Command) -> Self {
        Self::Fork(Box::new(command))
    }
}
