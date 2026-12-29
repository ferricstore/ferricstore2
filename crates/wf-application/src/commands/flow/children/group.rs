//! A parent's child group: its policies, its children's statuses and
//! results, Elixir's resolution rules and the reply form.

mod changes;
mod counts;
mod encode;

use super::super::pages::Pages;
use super::super::term::{Term, map};

use counts::StatusCounts;

/// How many children a group waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// Every child.
    All,
    /// The first child.
    Any,
    /// None: the group is resolved when spawned.
    None,
}

impl Wait {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Any => "any",
            Self::None => "none",
        }
    }
}

/// A finished child's status and its result and error references.
pub type ChildResult = (Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

/// One child group of a parent Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildGroup {
    /// What the group waits for.
    pub wait: Wait,
    /// A failed child fails the group (`fail_parent`) or is counted
    /// (`ignore`).
    pub fail_parent: bool,
    /// Closing the parent cancels running children (`cancel_children`) or
    /// leaves them (`abandon_children`).
    pub cancel_children: bool,
    /// Parent states on success and failure.
    pub success: Vec<u8>,
    /// Parent state on failure.
    pub failure: Vec<u8>,
    /// Hash of the spawn request, for idempotent retries.
    pub request_hash: Vec<u8>,
    /// Child id to status: `running`, then a terminal state.
    pub children: Pages<Vec<u8>, Vec<u8>>,
    /// Child id to partition.
    pub child_partitions: Pages<Vec<u8>, Vec<u8>>,
    /// Finished children: status and result and error references.
    pub results: Pages<Vec<u8>, ChildResult>,
    /// `success` or `failure` once resolved.
    pub resolved: Option<Vec<u8>>,
    counts: StatusCounts,
}

impl ChildGroup {
    /// Creates an empty child group with its resolution policy initialized.
    #[must_use]
    pub fn new(
        wait: Wait,
        fail_parent: bool,
        cancel_children: bool,
        success: Vec<u8>,
        failure: Vec<u8>,
    ) -> Self {
        Self {
            wait,
            fail_parent,
            cancel_children,
            success,
            failure,
            request_hash: Vec::new(),
            children: Pages::new(),
            child_partitions: Pages::new(),
            results: Pages::new(),
            resolved: (wait == Wait::None).then(|| b"success".to_vec()),
            counts: StatusCounts::default(),
        }
    }

    /// Registers one newly spawned running child and its partition in O(1)
    /// status-counter time.
    pub fn add_running(&mut self, id: &[u8], partition: Vec<u8>) {
        self.count_out(id);
        self.children.insert(id.to_vec(), b"running".to_vec());
        self.child_partitions.insert(id.to_vec(), partition);
        self.count_in(id);
    }

    /// Recomputes cached status counts from `self.children` after direct map
    /// edits in tests.
    pub fn sync_counts(&mut self) {
        self.counts = StatusCounts::of(&self.children, &self.child_partitions);
    }

    /// Cached `(completed, failed, cancelled)` counts in O(1).
    pub(super) const fn status_counts(&self) -> (u64, u64, u64) {
        (
            self.counts.completed,
            self.counts.failed,
            self.counts.cancelled,
        )
    }

    /// Whether `child` is a running member of this unresolved group.
    #[must_use]
    pub fn waits_for(&self, child: &[u8]) -> bool {
        self.resolved.is_none()
            && self
                .children
                .get(child)
                .is_some_and(|status| status == b"running")
    }

    /// Whether finishing one more currently-running child with `status` will
    /// resolve this group (checked in O(1) without mutating).
    #[must_use]
    pub fn would_resolve_after(&self, status: &[u8], extra_terminal: u64) -> bool {
        let total = u64::try_from(self.children.len()).unwrap_or(u64::MAX);
        let terminal = self.counts.terminal().saturating_add(extra_terminal);
        let failed = status != b"completed";
        match (self.wait, failed) {
            (Wait::Any, false) => true,
            (_, true) if self.fail_parent => true,
            _ => terminal >= total,
        }
    }

    /// Whether closing the parent cancels children of this group now: it
    /// asks for that and has running children.
    #[must_use]
    pub const fn cancels_children(&self) -> bool {
        self.cancel_children && self.counts.running > 0
    }

    /// Marks the running children cancelled, as Elixir's
    /// `flow_group_mark_children_cancelled`: an unresolved group resolves as
    /// a failure. Returns each child's id and partition, `parent_partition`
    /// when the group holds none.
    pub fn cancel_running(&mut self, parent_partition: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let running: Vec<Vec<u8>> = self
            .children
            .iter()
            .filter(|(_, status)| status.as_slice() == b"running")
            .map(|(id, _)| id.clone())
            .collect();
        if running.is_empty() {
            return Vec::new();
        }
        for id in &running {
            self.end(id, b"cancelled", (None, None));
        }
        self.resolved.get_or_insert_with(|| b"failure".to_vec());
        running
            .into_iter()
            .map(|id| {
                let partition = self
                    .child_partitions
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| parent_partition.to_vec());
                (id, partition)
            })
            .collect()
    }

    /// Gives `child` the status it ended with and its result.
    fn end(
        &mut self,
        child: &[u8],
        status: &[u8],
        (result, error): (Option<Vec<u8>>, Option<Vec<u8>>),
    ) {
        self.count_out(child);
        self.children.insert(child.to_vec(), status.to_vec());
        self.results
            .insert(child.to_vec(), (status.to_vec(), result, error));
        self.count_in(child);
    }

    /// Records a finished child and resolves the group when it is done.
    pub fn finish(
        &mut self,
        child: &[u8],
        status: &[u8],
        refs: (Option<Vec<u8>>, Option<Vec<u8>>),
    ) {
        self.end(child, status, refs);
        let total = u64::try_from(self.children.len()).unwrap_or(u64::MAX);
        let terminal = self.counts.terminal();
        let failed = status != b"completed";
        self.resolved = match (self.wait, failed) {
            (Wait::Any, false) => Some(b"success".to_vec()),
            (_, true) if self.fail_parent => Some(b"failure".to_vec()),
            (Wait::Any, true) if terminal >= total => Some(b"failure".to_vec()),
            (Wait::Any, true) => None,
            _ if terminal >= total => Some(b"success".to_vec()),
            _ => None,
        };
    }

    /// The parent state the resolution leads to, if resolved.
    #[must_use]
    pub fn target(&self) -> Option<&[u8]> {
        match self.resolved.as_deref() {
            Some(b"success") => Some(&self.success),
            Some(b"failure") => Some(&self.failure),
            _ => None,
        }
    }

    /// The group as the record reply shows it.
    #[must_use]
    pub fn term(&self) -> Term {
        let texts = |entries: &Pages<Vec<u8>, Vec<u8>>| {
            Term::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), Term::Bin(value.clone())))
                    .collect(),
            )
        };
        let results = self
            .results
            .iter()
            .map(|(id, (status, result, error))| {
                let mut entries = Vec::new();
                if let Some(error) = error {
                    entries.push(("error_ref", Term::Bin(error.clone())));
                }
                if let Some(result) = result {
                    entries.push(("result_ref", Term::Bin(result.clone())));
                }
                entries.push(("status", Term::Bin(status.clone())));
                (id.clone(), map(entries))
            })
            .collect();
        let (completed, failed, cancelled) = self.status_counts();
        map(vec![
            ("child_partitions", texts(&self.child_partitions)),
            ("children", texts(&self.children)),
            (
                "exhaust_to",
                map(vec![
                    ("failure", Term::Bin(self.failure.clone())),
                    ("success", Term::Bin(self.success.clone())),
                ]),
            ),
            (
                "on_child_failed",
                Term::text(if self.fail_parent {
                    "fail_parent"
                } else {
                    "ignore"
                }),
            ),
            (
                "on_parent_closed",
                Term::text(if self.cancel_children {
                    "cancel_children"
                } else {
                    "abandon_children"
                }),
            ),
            ("request_hash", Term::Bin(self.request_hash.clone())),
            ("resolved", Term::optional_bin(self.resolved.as_deref())),
            ("results", Term::Map(results)),
            (
                "summary",
                map(vec![
                    ("cancelled", Term::int(cancelled)),
                    ("completed", Term::int(completed)),
                    ("failed", Term::int(failed)),
                    (
                        "total",
                        Term::int(u64::try_from(self.children.len()).unwrap_or(u64::MAX)),
                    ),
                ]),
            ),
            ("wait", Term::text(self.wait.as_str())),
        ])
    }
}

fn texts_of(term: Option<&Term>) -> Option<Pages<Vec<u8>, Vec<u8>>> {
    match term? {
        Term::Map(entries) => entries
            .iter()
            .map(|(key, value)| match value {
                Term::Bin(bytes) => Some((key.clone(), bytes.clone())),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn bin_of(term: Option<&Term>) -> Option<Vec<u8>> {
    match term? {
        Term::Bin(bytes) => Some(bytes.clone()),
        _ => None,
    }
}

impl ChildGroup {
    /// Reads a group back from [`ChildGroup::term`].
    #[must_use]
    pub fn from_term(term: &Term) -> Option<Self> {
        let wait = match bin_of(term.get(b"wait"))?.as_slice() {
            b"any" => Wait::Any,
            b"none" => Wait::None,
            _ => Wait::All,
        };
        let exhaust = term.get(b"exhaust_to")?;
        let results = match term.get(b"results")? {
            Term::Map(entries) => entries
                .iter()
                .map(|(id, result)| {
                    Some((
                        id.clone(),
                        (
                            bin_of(result.get(b"status"))?,
                            bin_of(result.get(b"result_ref")),
                            bin_of(result.get(b"error_ref")),
                        ),
                    ))
                })
                .collect::<Option<Pages<_, _>>>()?,
            _ => return None,
        };
        let children = texts_of(term.get(b"children"))?;
        let child_partitions = texts_of(term.get(b"child_partitions"))?;
        let counts = StatusCounts::of(&children, &child_partitions);
        Some(Self {
            wait,
            fail_parent: bin_of(term.get(b"on_child_failed"))?.as_slice() == b"fail_parent",
            cancel_children: bin_of(term.get(b"on_parent_closed"))?.as_slice()
                == b"cancel_children",
            success: bin_of(exhaust.get(b"success"))?,
            failure: bin_of(exhaust.get(b"failure"))?,
            request_hash: bin_of(term.get(b"request_hash"))?,
            children,
            child_partitions,
            results,
            resolved: bin_of(term.get(b"resolved")),
            counts,
        })
    }
}
