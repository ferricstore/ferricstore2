//! A parent's child group: its policies, its children's statuses and
//! results, Elixir's resolution rules and the reply form.

use std::collections::BTreeMap;

use super::super::term::{Term, map};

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
    pub children: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Child id to partition.
    pub child_partitions: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Finished children: status and result and error references.
    pub results: BTreeMap<Vec<u8>, ChildResult>,
    /// `success` or `failure` once resolved.
    pub resolved: Option<Vec<u8>>,
}

impl ChildGroup {
    /// Counts `(completed, failed, cancelled)` children in one pass.
    fn status_counts(&self) -> (u64, u64, u64) {
        let (mut completed, mut failed, mut cancelled) = (0_u64, 0_u64, 0_u64);
        for value in self.children.values() {
            match value.as_slice() {
                b"completed" => completed = completed.saturating_add(1),
                b"failed" => failed = failed.saturating_add(1),
                b"cancelled" => cancelled = cancelled.saturating_add(1),
                _ => {}
            }
        }
        (completed, failed, cancelled)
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

    /// Whether closing the parent cancels children of this group now: it
    /// asks for that and has running children.
    #[must_use]
    pub fn cancels_children(&self) -> bool {
        self.cancel_children && self.children.values().any(|status| status == b"running")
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
            self.children.insert(id.clone(), b"cancelled".to_vec());
            self.results
                .insert(id.clone(), (b"cancelled".to_vec(), None, None));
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

    /// Records a finished child and resolves the group when it is done.
    pub fn finish(
        &mut self,
        child: &[u8],
        status: &[u8],
        refs: (Option<Vec<u8>>, Option<Vec<u8>>),
    ) {
        self.children.insert(child.to_vec(), status.to_vec());
        self.results
            .insert(child.to_vec(), (status.to_vec(), refs.0, refs.1));
        let total = u64::try_from(self.children.len()).unwrap_or(u64::MAX);
        let (completed, failed_count, cancelled) = self.status_counts();
        let terminal = completed
            .saturating_add(failed_count)
            .saturating_add(cancelled);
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
        let texts = |entries: &BTreeMap<Vec<u8>, Vec<u8>>| {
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

    /// Encodes the exact FSNP typed-map bytes of [`Self::term`] directly into
    /// `out` without allocating intermediate [`Term`] trees.
    pub fn encode_term_into(&self, out: &mut Vec<u8>) -> Option<()> {
        fn put_key(out: &mut Vec<u8>, key: &[u8]) -> Option<()> {
            out.extend_from_slice(&u32::try_from(key.len()).ok()?.to_be_bytes());
            out.extend_from_slice(key);
            Some(())
        }
        fn put_bin_val(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
            out.push(4);
            put_key(out, bytes)
        }
        fn put_u64_entry(out: &mut Vec<u8>, key: &[u8], val: u64) -> Option<()> {
            put_key(out, key)?;
            out.push(3);
            out.extend_from_slice(&i64::try_from(val).unwrap_or(i64::MAX).to_be_bytes());
            Some(())
        }
        fn put_text_map(out: &mut Vec<u8>, entries: &BTreeMap<Vec<u8>, Vec<u8>>) -> Option<()> {
            out.push(6);
            out.extend_from_slice(&u32::try_from(entries.len()).ok()?.to_be_bytes());
            for (k, v) in entries {
                put_key(out, k)?;
                put_bin_val(out, v)?;
            }
            Some(())
        }

        out.push(6);
        out.extend_from_slice(&10_u32.to_be_bytes());
        put_key(out, b"child_partitions")?;
        put_text_map(out, &self.child_partitions)?;
        put_key(out, b"children")?;
        put_text_map(out, &self.children)?;
        put_key(out, b"exhaust_to")?;
        out.push(6);
        out.extend_from_slice(&2_u32.to_be_bytes());
        put_key(out, b"failure")?;
        put_bin_val(out, &self.failure)?;
        put_key(out, b"success")?;
        put_bin_val(out, &self.success)?;
        put_key(out, b"on_child_failed")?;
        put_bin_val(
            out,
            if self.fail_parent {
                b"fail_parent"
            } else {
                b"ignore"
            },
        )?;
        put_key(out, b"on_parent_closed")?;
        put_bin_val(
            out,
            if self.cancel_children {
                b"cancel_children"
            } else {
                b"abandon_children"
            },
        )?;
        put_key(out, b"request_hash")?;
        put_bin_val(out, &self.request_hash)?;
        put_key(out, b"resolved")?;
        match self.resolved.as_deref() {
            Some(bytes) => put_bin_val(out, bytes)?,
            None => out.push(0),
        }
        put_key(out, b"results")?;
        out.push(6);
        out.extend_from_slice(&u32::try_from(self.results.len()).ok()?.to_be_bytes());
        for (id, (status, result, error)) in &self.results {
            put_key(out, id)?;
            let count = 1_u32
                .saturating_add(u32::from(error.is_some()))
                .saturating_add(u32::from(result.is_some()));
            out.push(6);
            out.extend_from_slice(&count.to_be_bytes());
            if let Some(error) = error {
                put_key(out, b"error_ref")?;
                put_bin_val(out, error)?;
            }
            if let Some(result) = result {
                put_key(out, b"result_ref")?;
                put_bin_val(out, result)?;
            }
            put_key(out, b"status")?;
            put_bin_val(out, status)?;
        }
        let (completed, failed, cancelled) = self.status_counts();
        put_key(out, b"summary")?;
        out.push(6);
        out.extend_from_slice(&4_u32.to_be_bytes());
        put_u64_entry(out, b"cancelled", cancelled)?;
        put_u64_entry(out, b"completed", completed)?;
        put_u64_entry(out, b"failed", failed)?;
        put_u64_entry(
            out,
            b"total",
            u64::try_from(self.children.len()).unwrap_or(u64::MAX),
        )?;
        put_key(out, b"wait")?;
        put_bin_val(out, self.wait.as_str().as_bytes())
    }
}

fn texts_of(term: Option<&Term>) -> Option<BTreeMap<Vec<u8>, Vec<u8>>> {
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
                .collect::<Option<BTreeMap<_, _>>>()?,
            _ => return None,
        };
        Some(Self {
            wait,
            fail_parent: bin_of(term.get(b"on_child_failed"))?.as_slice() == b"fail_parent",
            cancel_children: bin_of(term.get(b"on_parent_closed"))?.as_slice()
                == b"cancel_children",
            success: bin_of(exhaust.get(b"success"))?,
            failure: bin_of(exhaust.get(b"failure"))?,
            request_hash: bin_of(term.get(b"request_hash"))?,
            children: texts_of(term.get(b"children"))?,
            child_partitions: texts_of(term.get(b"child_partitions"))?,
            results,
            resolved: bin_of(term.get(b"resolved")),
        })
    }
}
