//! Finished Flows kept in an object store after their retention (ADR-068): the
//! shards set them aside, and the leader's archiver, a thread of its own, puts
//! them into packs and has the shards remove those a stored pack has.

mod archiver;
mod cache;
mod job;
mod names;
mod readers;
mod reads;
mod status;
mod turns;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::{Command, Waiting};
use wf_application::commands::flow::policy::{PolicySet, archive_class};
use wf_application::commands::queue::{Reply, ServiceError};
use wf_ports::archive::PackStore;

use super::router::Router;
use super::{NodeError, QueueNode};

pub(super) use archiver::Running;
pub use status::ArchiveStanding;
pub(super) use status::measured;

use cache::Cache;
use readers::Readers;
use turns::Turns;

/// Answers a `FLOW.ARCHIVE` command. Each asks the group first whether what this
/// member knows is current, also one that leads (ADR-018): cut off from the others
/// it may still think so while they have another leader and other packs.
pub(super) fn run(router: &Arc<Router>, command: Command, reply: Reply<Term>) {
    if !command.reads_only()
        && let Err(error) = router.serving()
    {
        return reply(Err(error));
    }
    match command {
        Command::Status { objects } => status::status(router, objects, reply),
        Command::Get(get) => reads::get(router, *get, reply),
        Command::List(list) => reads::list(router, *list, reply),
        Command::Restore(restore) => reads::restore(router, *restore, reply),
        Command::Erase(erase) => reads::erase(router, *erase, reply),
    }
}

/// Where a node keeps finished Flows, and how.
#[derive(Clone)]
pub struct ArchiveConfig {
    /// The store packs are kept in.
    pub store: Arc<dyn PackStore>,
    /// What the name of every object begins with.
    pub prefix: String,
    /// The classes a type's policy may name.
    pub classes: Vec<String>,
    /// How long a Flow whose retention ended waits for others at most.
    pub max_wait: Duration,
    /// How long after it was begun a pack that is not stored was given up by
    /// whoever wrote it, so that what there is of it is deleted.
    pub abandoned_after: Duration,
}

impl ArchiveConfig {
    /// How long a pack may take whoever began it: its two writes to the store
    /// are given up after ten minutes each.
    pub const ABANDONED_AFTER: Duration = Duration::from_mins(30);
}

/// Flows of a class that could not be read when their turn came.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Unread {
    flows: u64,
    /// What they take on disk.
    bytes: u64,
}

/// How the archiver stands.
#[derive(Debug, Default)]
struct Standing {
    /// What went wrong in the last try, and when.
    failed: Option<(u64, String)>,
    /// By class; one of which all could be read is not here.
    unread: BTreeMap<String, Unread>,
    /// What waited when it looked last, of every class; since when is of those
    /// that can be read.
    waiting: Waiting,
}

impl Standing {
    /// Notes what waits for each class.
    fn look(&mut self, classes: &[(String, Waiting)]) {
        let waits = |class: &String| classes.iter().any(|(name, _)| name == class);
        self.unread.retain(|class, _| waits(class));
        self.waiting = Waiting::default();
        for (class, waiting) in classes {
            let unread = self.unread.get(class).map_or(0, |unread| unread.flows);
            let since = waiting.since.filter(|_| waiting.flows > unread);
            self.waiting = Waiting {
                flows: self.waiting.flows.saturating_add(waiting.flows),
                bytes: self.waiting.bytes.saturating_add(waiting.bytes),
                since: self.waiting.since.into_iter().chain(since).min(),
            };
        }
    }
}

/// A node's archive.
pub(crate) struct Archive {
    config: ArchiveConfig,
    standing: Mutex<Standing>,
    /// The threads that read it for clients.
    readers: Readers,
    /// What they read before.
    cache: Mutex<Cache>,
    /// Whose turn it is to write packs.
    turns: Turns,
}

impl Archive {
    fn standing(&self) -> MutexGuard<'_, Standing> {
        self.standing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn has(&self, class: &[u8]) -> bool {
        let mut classes = self.config.classes.iter();
        classes.any(|name| name.as_bytes() == class)
    }
}

/// How often what an operator has to see to is said in the log.
const REMIND: Duration = Duration::from_hours(1);

/// When something was last said in the log.
#[derive(Default)]
pub(super) struct Reminder(Option<Instant>);

impl Reminder {
    /// Whether it is to be said now, for the first time or again.
    fn due(&mut self) -> bool {
        let due = self.0.is_none_or(|said| said.elapsed() >= REMIND);
        if due {
            self.0 = Some(Instant::now());
        }
        due
    }
}

/// Says in the log that finished Flows wait on a node that has no archive for
/// them.
pub(super) fn remind(router: &Router, reminder: &mut Reminder) {
    let waits = router.packs.wanted() && router.archive.get().is_none();
    if waits && router.serving().is_ok() && reminder.due() {
        tracing::warn!(
            "the policy of a type names a class of the archive and this node has no archive: \
             the type's finished Flows stay past their retention until FERRICSTORE_ARCHIVE_URL \
             is set or FLOW.POLICY.SET takes the class away"
        );
    }
}

/// Refuses a set of a class the node does not have: its Flows would wait for
/// ever. One that is no class at all is refused where policies are read.
pub(super) fn check(router: &Router, set: &PolicySet) -> Result<(), ServiceError> {
    let given = set.patch.iter().filter(|(key, _)| key == b"archive");
    // Every one it says: which of two is taken is up to the policy there is.
    for (_, class) in given {
        if let Term::Bin(class) = class
            && archive_class(class)
        {
            has(router, class)?;
        }
    }
    Ok(())
}

fn no_archive() -> ServiceError {
    ServiceError::rejected(
        "ERR this node has no archive: FERRICSTORE_ARCHIVE_URL and \
         FERRICSTORE_ARCHIVE_CLASSES set one"
            .to_owned(),
    )
}

/// Refuses `class` when this node does not have it.
fn has(router: &Router, class: &[u8]) -> Result<(), ServiceError> {
    let Some(archive) = router.archive.get() else {
        return Err(no_archive());
    };
    if archive.has(class) {
        return Ok(());
    }
    Err(ServiceError::rejected(format!(
        "ERR this node has no archive class '{}'; it has: {}",
        String::from_utf8_lossy(class),
        archive.config.classes.join(", ")
    )))
}

impl QueueNode {
    /// Keeps finished Flows as `config` says, those whose type's policy
    /// names a class, and answers `FLOW.ARCHIVE.GET` and `FLOW.ARCHIVE.LIST`.
    ///
    /// # Errors
    /// Refuses a second archive, and when one of its threads does not start.
    pub fn archive_to(&mut self, config: ArchiveConfig) -> Result<(), NodeError> {
        let router = self.router.as_ref().ok_or(NodeError::Stopped)?;
        if self.archiver.is_some() {
            return Err(NodeError::Archive("the node has one already".to_owned()));
        }
        let (readers, threads) = Readers::start().ok_or(NodeError::Thread)?;
        let archive = Arc::new(Archive {
            config,
            standing: Mutex::default(),
            readers,
            cache: Mutex::default(),
            turns: Turns::default(),
        });
        // Last: one whose threads do not all run is none, and nobody waits for it.
        self.archiver = Some(Running::start(router, Arc::clone(&archive), threads)?);
        router.archive.get_or_init(|| archive);
        Ok(())
    }
}
