//! Starting the threads both node modes share (ADR-011, ADR-018): the
//! waiter thread, one thread per shard and the router over them.

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock, mpsc};
use std::thread::JoinHandle;

use wf_storage::log::LogGauge;

use crate::supervision;
use crate::supervision::pressure::{Watch, Whose};
use crate::supervision::shard::level::Active;
use crate::supervision::shard::role::Role;
use crate::supervision::shard::sink::Sink;
use crate::supervision::shard::state::ShardState;
use crate::supervision::shard::state::tally::Counted;
use crate::supervision::shard::{self, Links, ShardInbox, ShardSender, ShardSummary};
use crate::supervision::waiters::{Message, Waiters};

use super::router::{Router, ShardLink, auto_shard_table, new_turn_stripes};
use super::{NodeError, QueueNodeConfig, credit};

/// The threads and router both node modes start: the waiter thread, one
/// thread per shard sending its rounds to `sink`, the one that looks at the
/// memory and the disk (ADR-054), and the router.
pub(crate) struct Started {
    pub(crate) router: Arc<Router>,
    pub(crate) waiters: Waiters,
    pub(crate) waiter: JoinHandle<()>,
    pub(crate) shards: Vec<JoinHandle<()>>,
    pub(crate) watch: Watch,
}

impl Started {
    pub(crate) fn new(
        mut states: Vec<ShardState>,
        (config, directory): (&QueueNodeConfig, &Path),
        (sink, log): (Sink, LogGauge),
        (role, level): (Role, Active),
    ) -> Result<Self, NodeError> {
        let first = states.first().ok_or(NodeError::InvalidShards)?;
        let (pressure, cold) = (first.pressure(), first.value_files());
        // It does not keep the log open.
        let waiting = sink.waiting(move || log.queued_bytes());
        let written = (directory, Arc::clone(&cold), waiting);
        let whose = Whose {
            role: role.clone(),
            member: matches!(sink, Sink::Group { .. }),
        };
        let watch =
            Watch::start(&config.guard, written, &pressure, &whose).ok_or(NodeError::Thread)?;
        for state in &mut states {
            state.share_level(level.clone());
            if config.held {
                state.put_on_hold();
            }
        }
        let (waiter_sender, waiter_receiver) = mpsc::channel();
        let waiters = Waiters::new(waiter_sender, states.len());
        let inboxes: Vec<Arc<ShardInbox>> = (0..states.len()).map(|_| ShardInbox::new()).collect();
        let waiter = start_waiters(waiters.clone(), waiter_receiver, inboxes.clone())?;
        // Shard 0 keeps both; the views start from what it restored.
        let users = Arc::new(wf_application::authorization::Users::default());
        let packs = Arc::<supervision::packs::Packs>::default();
        if let Some(first) = states.first_mut() {
            first.keep_users(Arc::clone(&users));
            first.keep_packs(Arc::clone(&packs));
        }
        let passwords = supervision::auth::start().ok_or(NodeError::Thread)?;
        let release_router = Arc::new(OnceLock::new());
        let running = credit::running::opened(states.first());
        let unheld = if role.serves() && !config.held {
            credit::unheld::among(&states)
        } else {
            Vec::new()
        };
        let poisoned = match &sink {
            Sink::Group { poisoned, .. } => Arc::clone(poisoned),
            Sink::Local { .. } => Arc::new(AtomicBool::new(false)),
        };
        let (links, shards) = start_shards(
            states,
            inboxes,
            &Links {
                index: 0,
                sink,
                round_bytes: config.round_bytes(),
                pressure: Arc::clone(&pressure),
                role: role.clone(),
                summary: Arc::new(ShardSummary::new(
                    0,
                    0,
                    u64::MAX,
                    [0; 3],
                    ([[0; 4]; 3], [0; 4]),
                )),
                counted: Arc::default(),
                waiters: waiters.clone(),
                release: credit::releaser(Arc::clone(&release_router)),
                wake: super::schedule::waker(Arc::clone(&release_router)),
                renew: credit::renew_first(Arc::clone(&release_router)),
            },
        )?;
        let router = Arc::new(Router {
            shards: links,
            shard_count: config.shards,
            turn_stripes: new_turn_stripes(),
            auto_shard: auto_shard_table(config.shards),
            waiters: waiters.clone(),
            running,
            admission: config.admission,
            busy: Default::default(),
            pressure,
            role,
            level,
            poisoned,
            claim_turn: std::sync::atomic::AtomicUsize::new(0),
            reader: OnceLock::new(),
            passing: OnceLock::new(),
            held: config.held,
            workers: supervision::workers::Workers::new(),
            archive: OnceLock::new(),
            cold,
            packs,
            access: super::access::Access::new(users, passwords, directory.to_path_buf()),
        });
        if config.acl_auto_save {
            router.access.save_on_change();
        }
        let _set = release_router.set(Arc::downgrade(&router));
        credit::release_all(&router, unheld);
        Ok(Self {
            router,
            waiters,
            waiter,
            shards,
            watch,
        })
    }
}

/// Starts the waiter thread.
fn start_waiters(
    waiters: Waiters,
    told: mpsc::Receiver<Message>,
    inboxes: Vec<Arc<ShardInbox>>,
) -> Result<JoinHandle<()>, NodeError> {
    let run = move || waiters.run(&told, &inboxes);
    supervision::spawn("wf-waiters".into(), run).ok_or(NodeError::Thread)
}

/// Starts one thread per shard; each gets `shared`'s log, completions,
/// waiters, append size and releases, and its own index and counters.
fn start_shards(
    states: Vec<ShardState>,
    inboxes: Vec<Arc<ShardInbox>>,
    shared: &Links,
) -> Result<(Vec<ShardLink>, Vec<JoinHandle<()>>), NodeError> {
    let mut links = Vec::with_capacity(states.len());
    let mut threads = Vec::with_capacity(states.len());
    for (index, (state, inbox)) in states.into_iter().zip(inboxes).enumerate() {
        let sender = ShardSender::new(Arc::clone(&inbox));
        let summary = Arc::new(ShardSummary::new(
            state.ready(),
            state.leased(),
            state.earliest_lease(),
            state.ready_by_priority(),
            state.type_bucket_masks(),
        ));
        let counted = Arc::new(Counted::default());
        let shard_links = Links {
            index: u16::try_from(index).map_err(|_| NodeError::InvalidShards)?,
            sink: shared.sink.clone(),
            round_bytes: shared.round_bytes,
            pressure: Arc::clone(&shared.pressure),
            role: shared.role.clone(),
            summary: Arc::clone(&summary),
            counted: Arc::clone(&counted),
            waiters: shared.waiters.clone(),
            release: Arc::clone(&shared.release),
            wake: Arc::clone(&shared.wake),
            renew: Arc::clone(&shared.renew),
        };
        threads.push(
            supervision::spawn(format!("wf-shard-{index}"), move || {
                shard::run(state, &inbox, &shard_links);
            })
            .ok_or(NodeError::Thread)?,
        );
        links.push(ShardLink {
            requests: sender,
            summary,
            counted,
        });
    }
    Ok((links, threads))
}
