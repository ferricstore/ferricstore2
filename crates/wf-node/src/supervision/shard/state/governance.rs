//! Governance records on the shard their name routes to (ADR-014 step 15):
//! a command on one record is decided from its stored form (or cached in-memory
//! `limit::Owner` for [`Kind::Limit`]), which is stored or removed and logged
//! as is; a listing reads one kind.

use wf_application::commands::flow::governance::limit::{
    self, Owner, SpendFast, decide_in_memory, decide_lease_fast, decide_spend_fast,
    release_many_in_memory,
};
use wf_application::commands::flow::governance::{Change, Command, Kind, Listed};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow::Outcome;

use super::super::command::Logged;
use super::ShardState;
use super::flow::Executed;

impl ShardState {
    /// Ensures the cached [`Owner`] slot for `scope` is populated from
    /// `self.governance`, returning `Err` if stored bytes are corrupt.
    fn load_limit_slot(&mut self, scope: &[u8]) -> Result<Option<Owner>, ServiceError> {
        if let Some(cached) = self.limit_owners.remove(scope) {
            return Ok(Some(cached));
        }
        let key = (Kind::Limit, scope.to_vec());
        match self.governance.get(&key) {
            None => Ok(None),
            Some(bytes) => Owner::decode(bytes).map(Some).ok_or_else(|| {
                ServiceError::rejected("ERR flow limit record is corrupt".to_owned())
            }),
        }
    }

    fn commit_limit_slot(
        &mut self,
        scope: &[u8],
        slot: Option<Owner>,
        changed: bool,
    ) -> Result<Option<Logged>, ServiceError> {
        let Some(owner) = slot else {
            return Ok(None);
        };
        let encoded = if changed {
            Some(owner.encode().ok_or(ServiceError::Unavailable)?)
        } else {
            None
        };
        self.limit_owners.insert(scope.to_vec(), owner);
        let Some(bytes) = encoded else {
            return Ok(None);
        };
        let key = (Kind::Limit, scope.to_vec());
        let logged = Logged::Governance {
            partition: Partition::parse(scope),
            kind: Kind::Limit.tag(),
            name: scope.to_vec(),
            value: Some(bytes.clone()),
        };
        self.governance.insert(key, bytes);
        Ok(Some(logged))
    }

    /// Decides a command on one governance record.
    pub(crate) fn governance(&mut self, wall: u64, command: &Command) -> Executed {
        if let Command::Limit(limit_cmd) = command {
            let mut slot = match self.load_limit_slot(&limit_cmd.scope) {
                Ok(slot) => slot,
                Err(error) => return (Err(error), None),
            };
            let (reply, changed) = decide_in_memory(&mut slot, limit_cmd, wall);
            let logged = match self.commit_limit_slot(&limit_cmd.scope, slot, changed) {
                Ok(logged) => logged,
                Err(error) => return (Err(error), None),
            };
            return (reply, logged);
        }
        let Some((kind, name)) = command.record() else {
            return (Err(ServiceError::Unavailable), None);
        };
        let key = (kind, name.to_vec());
        let (reply, change) = command.decide(self.governance.get(&key).map(Vec::as_slice), wall);
        let Some(change) = change else {
            return (reply, None);
        };
        let value = match change {
            Change::Put(bytes) => Some(bytes),
            Change::Remove => None,
        };
        let logged = Logged::Governance {
            partition: Partition::parse(&key.1),
            kind: kind.tag(),
            name: key.1.clone(),
            value: value.clone(),
        };
        self.store_governance(key, value);
        (reply, Some(logged))
    }

    /// Fast internal `FLOW.LIMIT.SPEND` returning [`SpendFast`] directly
    /// against the cached [`Owner`] with zero decode and zero `Term::Map`.
    pub(crate) fn limit_spend_fast(
        &mut self,
        wall: u64,
        command: &limit::Command,
    ) -> (Result<SpendFast, ServiceError>, Option<Logged>) {
        let mut slot = match self.load_limit_slot(&command.scope) {
            Ok(slot) => slot,
            Err(error) => return (Err(error), None),
        };
        let (reply, changed) = decide_spend_fast(&mut slot, command, wall);
        let logged = match self.commit_limit_slot(&command.scope, slot, changed) {
            Ok(logged) => logged,
            Err(error) => return (Err(error), None),
        };
        (reply, logged)
    }

    /// Fast internal `FLOW.LIMIT.LEASE` returning `(lease_available, owner_free)`
    /// directly against the cached [`Owner`] with zero decode and zero `Term::Map`.
    pub(crate) fn limit_lease_fast(
        &mut self,
        wall: u64,
        command: &limit::Command,
    ) -> (Result<(u64, u64), ServiceError>, Option<Logged>) {
        let mut slot = match self.load_limit_slot(&command.scope) {
            Ok(slot) => slot,
            Err(error) => return (Err(error), None),
        };
        let (reply, changed) = decide_lease_fast(&mut slot, command, wall);
        let logged = match self.commit_limit_slot(&command.scope, slot, changed) {
            Ok(logged) => logged,
            Err(error) => return (Err(error), None),
        };
        (reply, logged)
    }

    /// Fast internal multi-shard batched `FLOW.LIMIT.RELEASE` returning
    /// `owner.free` in a single shard round and single WAL record.
    pub(crate) fn limit_release_batch(
        &mut self,
        scope: &[u8],
        batches: &[(u64, Vec<Vec<u8>>)],
    ) -> (Result<u64, ServiceError>, Option<Logged>) {
        let mut slot = match self.load_limit_slot(scope) {
            Ok(slot) => slot,
            Err(error) => return (Err(error), None),
        };
        let (reply, changed) = release_many_in_memory(&mut slot, batches);
        let logged = match self.commit_limit_slot(scope, slot, changed) {
            Ok(logged) => logged,
            Err(error) => return (Err(error), None),
        };
        (reply, logged)
    }

    /// This shard's part of a listing.
    pub(crate) fn governance_select(&self, command: &Command, wall: u64) -> Listed {
        let kinds = command.listed();
        let records: Vec<(Kind, &[u8])> = self
            .governance
            .iter()
            .filter(|((kind, _), _)| kinds.contains(kind))
            .map(|((kind, _), value)| (*kind, value.as_slice()))
            .collect();
        command.select(&records, wall)
    }

    pub(super) fn store_governance(&mut self, key: (Kind, Vec<u8>), value: Option<Vec<u8>>) {
        if key.0 == Kind::User {
            self.show_user(&key.1, value.as_deref());
        } else if key.0 == Kind::Limit {
            self.limit_owners.remove(&key.1);
        }
        match value {
            Some(bytes) => {
                self.governance.insert(key, bytes);
            }
            None => {
                self.governance.remove(&key);
            }
        }
    }

    /// Restores a logged or imaged governance record.
    pub(crate) fn restore_governance(
        &mut self,
        tag: u8,
        name: &[u8],
        value: Option<Vec<u8>>,
    ) -> Result<Outcome, ServiceError> {
        let kind = Kind::from_tag(tag).ok_or(ServiceError::Unavailable)?;
        self.store_governance((kind, name.to_vec()), value);
        Ok(Outcome::Changed)
    }

    /// Every governance record, for a snapshot image: tag, name, form.
    pub(crate) fn governance_records(&self) -> impl Iterator<Item = (u8, &[u8], &[u8])> {
        self.governance
            .iter()
            .map(|((kind, name), value)| (kind.tag(), name.as_slice(), value.as_slice()))
    }
}
