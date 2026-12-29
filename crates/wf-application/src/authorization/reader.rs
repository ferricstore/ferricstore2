//! What a caller may touch where only the shard knows what is touched
//! (ADR-062): a value's reference tells a hash of its partition, and
//! `FLOW.GET` and a named `FLOW.VALUE.PUT` do not tell the Flow's type. A caller limited to some keys or
//! types sends its rights along, and the shard asks them.

use std::sync::Arc;

use super::compiled::CompiledUser;
use super::keys;
use super::rights::Rights;
use crate::commands::flow::FlowCommand;
use crate::commands::queue::ServiceError;
use crate::routing::Partition;

/// The rights of a limited caller, as they were when it sent the command.
#[derive(Clone, Debug)]
pub struct Reader(Arc<Who>);

/// A user and, for a temporary login, its issuer.
#[derive(Debug)]
struct Who {
    own: Arc<CompiledUser>,
    issuer: Option<Arc<CompiledUser>>,
}

/// Whether both are of the same user as it stood then.
impl PartialEq for Reader {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0.own, &other.0.own)
    }
}

impl Eq for Reader {}

fn refused(what: &str) -> ServiceError {
    ServiceError::NoPerm(format!("NOPERM this user may not {what}"))
}

impl Reader {
    /// The rights to send along; none for a caller who reads every key and
    /// every type, about whom there is nothing to ask.
    pub(super) fn of(rights: Rights<'_>) -> Option<Self> {
        let limited = rights.each().any(CompiledUser::limits_reads);
        limited.then(|| {
            Self(Arc::new(Who {
                own: Arc::clone(rights.own),
                issuer: rights.issuer.map(Arc::clone),
            }))
        })
    }

    fn reads(&self, key: &[u8]) -> bool {
        let users = std::iter::once(&self.0.own).chain(&self.0.issuer);
        users
            .map(|user| user.user().keys_ref())
            .all(|rules| rules.check("FLOW.VALUE.MGET", &[key]).is_ok())
    }

    /// Whether it may act on Flows of `flow_type`.
    ///
    /// # Errors
    /// `NOPERM` for a type that is not one of the login's.
    pub fn check_type(&self, flow_type: &[u8]) -> Result<(), ServiceError> {
        let types = self.0.own.user().types();
        if types.is_empty() || types.iter().any(|own| own == flow_type) {
            return Ok(());
        }
        let shown = String::from_utf8_lossy(flow_type);
        Err(refused(&format!("act on Flows of type '{shown}'")))
    }

    /// Whether it may read a value kept in `partition`, `None` when the
    /// shard knows none by the reference; `owner` is the Flow it is of, none
    /// for a shared value.
    ///
    /// # Errors
    /// `NOPERM`, in the same words for a partition that is another's and for
    /// one that is not there, so that nobody finds out which there are.
    pub fn check_value(
        &self,
        partition: Option<&Partition>,
        owner: Option<&[u8]>,
    ) -> Result<(), ServiceError> {
        let key = match partition {
            Some(Partition::Named(name)) => Some(keys::partition(name)),
            Some(Partition::Auto(_)) => Some(owner.unwrap_or(keys::GLOBAL)),
            None => None,
        };
        if key.is_some_and(|key| self.reads(key)) {
            return Ok(());
        }
        Err(refused("read what one of the references names"))
    }

    /// Gives `command` the rights of its caller, when it is one that the
    /// shard checks.
    pub fn carry(command: &mut FlowCommand, reader: impl FnOnce() -> Option<Self>) {
        match command {
            FlowCommand::Get(get) => get.reader = reader(),
            FlowCommand::ValueMget(read) => read.reader = reader(),
            FlowCommand::ValuePut(put) if put.named.is_some() => put.reader = reader(),
            _ => {}
        }
    }
}
