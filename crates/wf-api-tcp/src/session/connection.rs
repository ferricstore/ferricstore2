//! One connection: shared lane ordering, dispatch helpers, and the
//! single-task duplex driver ([`tls::run_plain`] / [`tls::run_tls`]).
//!
//! Every request gets the next order number on its lane. Replies arrive at
//! the outbound driver in any order; it holds each one until the replies before
//! it on the same lane have gone, then writes everything ready in one call. A
//! bad frame header closes the connection, since the stream cannot be resynced.
//! Each request holds permits for itself and its body's bytes, on its
//! connection and on the node, until its reply is written; with none left,
//! the reader waits (ADR-017). A frame must finish within the frame deadline
//! once it started (audit gap G66). As Elixir's listener does, a connection
//! with nothing in flight that sends nothing for the idle timeout is closed,
//! as is one whose client does not take a write within the send timeout, or
//! whose replies waiting would pass its outbound limit or the node's
//! (`budget`); a reply over the response limit is answered with a bad
//! request.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant as TokioInstant;
use wf_application::authorization::Session;
use wf_application::commands::queue::ServiceError;

use crate::frame::{Header, Opcode};

use super::budget::ConnBudget;
use super::deadline;
use super::dispatch::{self, Context, Negotiated, Next};

mod coalesce;
pub(super) mod outbox;
mod reader;
mod reply;
#[cfg(test)]
mod tests;
mod tls;
mod writer;

use reader::{FrameBuf, Login};
pub(super) use reply::{INLINE_BODY_CAP, Outgoing, ReplyFrame, ReplyTo, send_push_frame};
pub(super) use tls::{run_plain, run_tls};

/// The most of a body read ahead of its bytes arriving.
const BODY_CHUNK: usize = 64 * 1024;
/// Most consecutive buffered write-batch frames coalesced into one shard wake.
const MAX_COALESCED_FRAMES: usize = 16;
/// Most consecutive buffered `FLOW.GET` / `FLOW.QUERY` frames coalesced into one shard wake.
const MAX_COALESCED_GETS: usize = 32;
/// Most consecutive buffered plain typed-map `Flow` frames coalesced into one `execute_batch`.
const MAX_COALESCED_FLOWS: usize = 32;
/// How often a connection waiting for its next frame checks that its
/// session still holds (ADR-030): a session whose user's credentials
/// changed, or whose user was removed, closes within this, idle or with a
/// claim waiting, as Elixir pushes the close.
const SESSION_CHECK: Duration = Duration::from_secs(1);

/// Inline lane slots covering the 16 default shard lanes `1..=16`.
const EXTRA_INLINE_LANES: usize = 16;

/// The counters of lanes past 0. A connection keeps it from its first
/// request on such a lane to its end, so it fits the allocator's 160-byte
/// class (ADR-039): the map for lanes past the table takes three words
/// and no memory of its own until one is used.
#[derive(Default)]
struct ExtraOrders {
    inline: [u64; EXTRA_INLINE_LANES],
    other: BTreeMap<u32, u64>,
}

/// Per-lane sequence counter: lane 0 stays inline; lanes `1..=16` use a
/// lazily-boxed hash-free table and lanes `> 16` spill to a map.
#[derive(Default)]
struct Orders {
    lane0: u64,
    extra: Option<Box<ExtraOrders>>,
}

impl Orders {
    fn next(&mut self, lane: u32) -> u64 {
        let next = if lane == 0 {
            &mut self.lane0
        } else {
            let extra = self.extra.get_or_insert_with(Box::default);
            usize::try_from(lane.saturating_sub(1))
                .ok()
                .and_then(|slot| extra.inline.get_mut(slot))
                .unwrap_or_else(|| extra.other.entry(lane).or_insert(0))
        };
        let order = *next;
        *next = next.saturating_add(1);
        order
    }

    /// Reclaims a spilled lane (`lane > 16`) once every order issued on it has
    /// been delivered (`next == delivered_next`), returning `true` when the
    /// lane is idle so the writer can drop its matching counter too.
    fn reclaim_if_idle(&mut self, lane: u32, delivered_next: u64) -> bool {
        let Some(extra) = self.extra.as_mut() else {
            return false;
        };
        let Entry::Occupied(entry) = extra.other.entry(lane) else {
            return false;
        };
        if *entry.get() == delivered_next {
            entry.remove();
            return true;
        }
        false
    }

    #[cfg(test)]
    fn spilled_len(&self) -> usize {
        self.extra.as_ref().map_or(0, |extra| extra.other.len())
    }

    #[cfg(test)]
    fn has_extra(&self) -> bool {
        self.extra.is_some()
    }

    /// The bytes of the table a connection keeps from its first request
    /// on a lane past 0.
    #[cfg(test)]
    const fn extra_bytes() -> usize {
        size_of::<ExtraOrders>()
    }
}

fn session_allows(context: &mut Context, length: usize) -> bool {
    context.service.current(&mut context.session)
        && !(context.session.auth_pending()
            && length > super::auth::UNAUTHENTICATED_MAX_FRAME_BYTES)
}

/// Looks at the session: whether it still holds, and until when.
fn login(context: &mut Context) -> Login {
    if context.service.current(&mut context.session) {
        Login::Holds(session_ends(&context.session))
    } else {
        Login::Over
    }
}

/// When the session's login ends (ADR-062), on the runtime's clock: the
/// connection is closed then, also while it waits.
fn session_ends(session: &Session) -> Option<TokioInstant> {
    let left = session.left(|| u64::try_from(deadline::now_ms()).unwrap_or(0))?;
    TokioInstant::now().checked_add(left)
}

enum FrameAction {
    Continue,
    Quit,
    Auth(Result<(Vec<u8>, Vec<u8>), ServiceError>, ReplyTo),
}

fn dispatch_frame(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameBuf,
    push_target: (&outbox::Sender, &Arc<ConnBudget>),
    (header, body_ref, reply): (&Header, reader::BodyRef, ReplyTo),
) -> FrameAction {
    if header.opcode == Opcode::Auth.code() || header.opcode == Opcode::CommandExec.code() {
        match super::auth::inspect(header, frames.body_slice(&body_ref)) {
            super::auth::Inspected::Auth(credentials) => {
                frames.release_body(body_ref);
                return FrameAction::Auth(credentials, reply);
            }
            super::auth::Inspected::Exec(payload) => {
                frames.release_body(body_ref);
                super::exec::exec_payload(context, &payload, reply);
                return FrameAction::Continue;
            }
            super::auth::Inspected::Other => {}
        }
    }
    let next = dispatch::handle(
        context,
        negotiated,
        push_target,
        header,
        frames.body_slice(&body_ref),
        reply,
    );
    frames.release_body(body_ref);
    match next {
        Next::Continue => FrameAction::Continue,
        Next::Quit => FrameAction::Quit,
    }
}
