//! A shard that decides and one that only applies what the first logged, as a
//! group's leader and one of its members.

use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::{self, Term, policy};
use wf_application::commands::queue::{ClaimFlows, ClaimGovernance, ClaimedFlow, Partition};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::super::Part;
use super::super::super::super::command::{Logged, RoundLog, take_records};
use super::super::super::super::image::Kept;
use super::super::super::super::level::Active;
use super::super::super::capture::encode_record_with_history;
use super::super::super::export::tests::suite::parts_of;
use super::super::super::{Entry, Key, ShardState, flow_key};
use directory::Directory;

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The one partition of the tests.
pub(super) const PARTITION: &[u8] = b"p";
/// The Flow most tests change.
const FLOW: &[u8] = b"f";

pub(super) fn bin(bytes: &[u8]) -> Term {
    Term::Bin(bytes.to_vec())
}

pub(super) fn list(items: &[&[u8]]) -> Term {
    Term::List(items.iter().map(|item| bin(item)).collect())
}

/// The records of `log`, as the log takes them.
pub(super) fn records(log: RoundLog) -> TestResult<Vec<Vec<u8>>> {
    let mut records: Vec<Vec<u8>> = log.raw_slices().map(<[u8]>::to_vec).collect();
    records.extend(take_records(log.other, usize::MAX).ok_or("not encoded")?);
    Ok(records)
}

/// A shard and its files, which go with it.
pub(super) struct Shard {
    pub(super) state: ShardState,
    _files: Directory,
}

impl Shard {
    pub(super) fn new() -> TestResult<Self> {
        let files = Directory::fresh();
        let store = ColdStore::open(&files.0).map_err(|why| format!("{why:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|why| format!("{why:?}"))?);
        let kept_on_disk = (u64::MAX, Duration::MAX);
        let state = ShardState::new(600_000, (store, queue, kept_on_disk));
        Ok(Self {
            state,
            _files: files,
        })
    }

    /// Every Flow in memory as a snapshot has it, by key.
    pub(super) fn flows(&self) -> TestResult<Vec<(Key, Vec<u8>)>> {
        let mut flows = Vec::new();
        for (key, entry) in self.state.records.in_memory() {
            let mut image = Vec::new();
            let form = (Kept::All(self.state.cold_store()), 1);
            encode_record_with_history(&mut image, key, entry, form).ok_or("no image")?;
            flows.push((key.clone(), image));
        }
        flows.sort();
        Ok(flows)
    }
}

/// A leader and a member that follows it by the log alone.
pub(super) struct Pair {
    pub(super) leader: Shard,
    pub(super) member: Shard,
    pub(super) now: u64,
    /// The lease the Flow is under.
    lease: Option<ClaimedFlow>,
    children: Vec<ClaimedFlow>,
}

impl Pair {
    /// Both with nothing.
    pub(super) fn new() -> TestResult<Self> {
        let mut leader = Shard::new()?;
        leader.state.go_live();
        Ok(Self {
            leader,
            member: Shard::new()?,
            now: 1_000,
            lease: None,
            children: Vec::new(),
        })
    }

    /// Both, as members of a group that writes format level `level`.
    pub(super) fn grouped(level: u16) -> TestResult<Self> {
        let mut pair = Self::new()?;
        let active = Active::grouped();
        active.raise(level);
        pair.leader.state.share_level(active.clone());
        pair.member.state.share_level(active);
        Ok(pair)
    }

    /// The member forgets all it has and takes a snapshot of the leader.
    pub(super) fn rejoin(&mut self) -> TestResult {
        let mut parts = parts_of(&mut self.leader.state)?;
        parts.push(Part::Commit);
        let mut parts = parts.into_iter();
        let level = self.member.state.level.active.clone();
        self.member = Shard::new()?;
        self.member.state.share_level(level);
        let installed = self.member.state.install_from(&mut || parts.next());
        installed.ok_or("no snapshot")?;
        self.same()
    }

    /// The Flow `id` as the leader has it.
    pub(super) fn entry(&self, id: &[u8]) -> Option<&Entry> {
        let key = flow_key(Partition::parse(PARTITION), id.to_vec());
        self.leader.state.hot(&key)
    }

    /// Both with the Flow `f`.
    pub(super) fn with_flow() -> TestResult<Self> {
        Self::with_payload(10)
    }

    /// Both with the Flow `f` and its payload of `length` bytes.
    pub(super) fn with_payload(length: usize) -> TestResult<Self> {
        let mut pair = Self::new()?;
        let attributes = Term::Map(vec![(b"team".to_vec(), bin(b"blue"))]);
        let fields = vec![
            ("type", bin(b"jobs")),
            ("payload", Term::Bin(vec![b'p'; length])),
            ("attributes", attributes),
        ];
        pair.run("FLOW.CREATE", fields)?;
        Ok(pair)
    }

    /// Runs `name` on the Flow; the bytes it logged.
    pub(super) fn run(&mut self, name: &str, fields: Vec<(&str, Term)>) -> TestResult<usize> {
        self.run_on(Some(FLOW), name, fields)
    }

    /// Runs `name` on the leader, on the Flow `id` if any, and has the member
    /// apply what it logged; how many bytes that was.
    pub(super) fn run_on(
        &mut self,
        id: Option<&[u8]>,
        name: &str,
        fields: Vec<(&str, Term)>,
    ) -> TestResult<usize> {
        let (bytes, refused) = self.attempt(id, name, fields)?;
        refused.map_or(Ok(bytes), |why| Err(format!("{name}: {why}").into()))
    }

    /// As [`Self::run_on`], with the leader's refusal if it refused.
    pub(super) fn attempt(
        &mut self,
        id: Option<&[u8]>,
        name: &str,
        fields: Vec<(&str, Term)>,
    ) -> TestResult<(usize, Option<String>)> {
        let (log, refused) = self.lead(id, name, fields)?;
        Ok((self.follow(log)?, refused))
    }

    /// Runs `name` on the leader alone; what it logged, and its refusal.
    pub(super) fn lead(
        &mut self,
        id: Option<&[u8]>,
        name: &str,
        mut fields: Vec<(&str, Term)>,
    ) -> TestResult<(RoundLog, Option<String>)> {
        self.now += 10;
        if let Some(id) = id {
            fields.push(("id", bin(id)));
        }
        fields.push(("partition_key", bin(PARTITION)));
        let command = flow::parse(name, &flow::term::map(fields)).map_err(|why| why.to_string())?;
        let mut log = RoundLog::default();
        let partition = Partition::parse(PARTITION);
        let state = &mut self.leader.state;
        let reply = state.execute_into(self.now, command, partition, &mut log);
        log.extend(state.settle_children(self.now));
        state.free_old_values(Some(&mut log));
        Ok((log, reply.err().map(|why| why.to_string())))
    }

    /// Has the member apply `log`; how many bytes its records take.
    pub(super) fn follow(&mut self, log: RoundLog) -> TestResult<usize> {
        let mut bytes = 0;
        for record in records(log)? {
            bytes += record.len();
            let logged = Logged::decode(&record).ok_or("not decoded")?;
            let applied = self.member.state.apply(&logged);
            applied.map_err(|why| format!("the member: {why}"))?;
        }
        Ok(bytes)
    }

    /// Has both index these attributes of the Flows of `flow_type`.
    pub(super) fn index_attributes(&mut self, flow_type: &[u8], names: &[&[u8]]) -> TestResult {
        let policy = policy::normalize(&[(b"indexed_attributes".to_vec(), list(names))]);
        let mut encoded = Vec::new();
        let term = policy.map_err(|why| why.to_string())?.term();
        term.encode(&mut encoded).ok_or("no policy")?;
        let logged = Logged::Policy {
            flow_type: flow_type.to_vec(),
            generation: 1,
            policy: encoded,
        };
        self.leader.state.apply(&logged)?;
        self.member.state.apply(&logged)?;
        Ok(())
    }

    /// Claims up to `limit` Flows of `flow_type`.
    fn take(&mut self, flow_type: &[u8], limit: usize) -> TestResult<Vec<ClaimedFlow>> {
        self.take_from(&[], flow_type, limit)
    }

    /// Claims up to `limit` Flows of `flow_type` in one of `states`.
    pub(super) fn take_from(
        &mut self,
        states: &[&[u8]],
        flow_type: &[u8],
        limit: usize,
    ) -> TestResult<Vec<ClaimedFlow>> {
        self.now += 10;
        let request = ClaimFlows {
            flow_type: flow_type.to_vec(),
            states: states.iter().map(|state| state.to_vec()).collect(),
            worker: b"w".to_vec(),
            lease_ms: 300_000,
            limit,
            priority: None,
            partitions: Some(vec![PARTITION.to_vec()]),
            any_partition: false,
            prefer: None,
            reclaim: None,
            block_ms: None,
            cancellation: None,
            now_ms: None,
            records: None,
            governance: ClaimGovernance::default(),
        };
        let partitions = [Partition::parse(PARTITION)];
        let state = &mut self.leader.state;
        let taken = state.claim(self.now, &request, (limit, None), Some(&partitions));
        let mut log = RoundLog::default();
        log.extend(taken.logged);
        state.free_old_values(Some(&mut log));
        self.follow(log)?;
        Ok(taken.claimed)
    }

    /// Claims the Flow.
    pub(super) fn claim(&mut self) -> TestResult {
        let taken = self.take(b"jobs", 1)?;
        self.lease = Some(taken.into_iter().next().ok_or("nothing to claim")?);
        Ok(())
    }

    /// The fields that name the Flow's lease.
    pub(super) fn leased(&self) -> TestResult<Vec<(&'static str, Term)>> {
        let lease = self.lease.as_ref().ok_or("no lease")?;
        Ok(vec![
            ("lease_token", bin(&lease.lease_token)),
            ("fencing_token", Term::int(lease.fence)),
        ])
    }

    /// Reserves the effect `key`; the bytes it logged.
    pub(super) fn reserve(&mut self, key: &[u8]) -> TestResult<usize> {
        let mut fields = self.leased()?;
        fields.push(("effect_key", bin(key)));
        fields.push(("effect_type", bin(b"mail")));
        fields.push(("operation_digest", bin(b"digest")));
        fields.push(("idempotency_key", bin(key)));
        self.run("FLOW.EFFECT.RESERVE", fields)
    }

    /// Confirms the effect `key`; the bytes it logged.
    pub(super) fn confirm(&mut self, key: &[u8]) -> TestResult<usize> {
        let mut fields = self.leased()?;
        fields.push(("effect_key", bin(key)));
        self.run("FLOW.EFFECT.CONFIRM", fields)
    }

    /// Has the leased Flow start `count` children, and claims them.
    pub(super) fn spawn(&mut self, count: usize) -> TestResult {
        let child = |n: usize| {
            flow::term::map(vec![
                ("id", Term::Bin(format!("c{n:04}").into_bytes())),
                ("type", bin(b"child")),
            ])
        };
        let mut fields = self.leased()?;
        fields.push(("children", Term::List((0..count).map(child).collect())));
        fields.push(("group_id", bin(b"g")));
        fields.push(("wait_state", bin(b"waits")));
        fields.push(("success", bin(b"done_all")));
        fields.push(("failure", bin(b"not_all")));
        self.run("FLOW.SPAWN_CHILDREN", fields)?;
        self.children = self.take(b"child", count)?;
        Ok(())
    }

    /// Completes the child claimed as number `n`; the bytes it logged.
    pub(super) fn end_child(&mut self, n: usize) -> TestResult<usize> {
        let child = self.children.get(n).ok_or("no such child")?;
        let id = child.id.clone();
        let fields = vec![
            ("lease_token", bin(&child.lease_token)),
            ("fencing_token", Term::int(child.fence)),
            ("result", bin(b"ok")),
        ];
        self.run_on(Some(&id), "FLOW.COMPLETE", fields)
    }

    /// Whether the member has every Flow as the leader has it.
    pub(super) fn same(&self) -> TestResult {
        let (leader, member) = (self.leader.flows()?, self.member.flows()?);
        if leader == member {
            return Ok(());
        }
        let other = leader.iter().zip(&member).find(|(one, two)| one != two);
        let named = other.map(|((key, _), _)| String::from_utf8_lossy(&key.1).into_owned());
        Err(format!(
            "the member has {} Flows and the leader {}; {named:?} is another",
            member.len(),
            leader.len()
        )
        .into())
    }
}

/// Where the files of one test are.
#[cfg(test)]
mod directory {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// A directory of one test, removed with it.
    pub(super) struct Directory(pub(super) PathBuf);

    impl Directory {
        pub(super) fn fresh() -> Self {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("wf-changed-{}-{next}", std::process::id());
            Self(std::env::temp_dir().join(name))
        }
    }

    impl Drop for Directory {
        fn drop(&mut self) {
            let _removed = std::fs::remove_dir_all(&self.0);
        }
    }
}
