//! Node-wide inbound/outbound byte pools, separated onto distinct 64-byte
//! cache lines so concurrent connections do not false-share inbound permits
//! with outbound accounting.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use tokio::sync::Semaphore;

use super::super::Connections;

/// Maximum per-connection cached reserve from the node's global byte pool.
const MAX_RESERVE_CHUNK: usize = 64 * 1024;
/// Minimum chunk size worth caching; smaller limits stay in exact direct mode.
const MIN_RESERVE_CHUNK: usize = 1024;

/// Computes the per-connection cached reserve chunk from a node-wide byte limit
/// (`node_inbound_bytes` or `node_outbound_bytes`, ADR-017).
///
/// Bounding each chunk to at most `limit / (2 * max(max_connections, 64))`
/// (and `64 KiB`) guarantees that active per-connection local reserves can hold
/// at most `max/2` across the entire node, placing the effective global
/// outbound ceiling in `[max/2, max]` without ever exceeding `max`. Smaller
/// limits (chunk `< 1 KiB`) return `0` for exact direct accounting; cached
/// reserves are returned immediately on idle, `close()`, and `Drop`.
pub(super) fn reserve_chunk(limit: u64, max_connections: u32) -> usize {
    let divisor = u64::from(max_connections.max(64)).saturating_mul(2);
    let share = limit.checked_div(divisor).unwrap_or(0);
    let chunk = usize::try_from(share)
        .unwrap_or(MAX_RESERVE_CHUNK)
        .min(MAX_RESERVE_CHUNK);
    if chunk < MIN_RESERVE_CHUNK {
        0
    } else {
        chunk & !1023
    }
}

/// Global inbound byte pool isolated on its own 64-byte cache line.
///
/// Many connections contend for it, so it stays a FIFO [`Semaphore`]: a
/// frame waiting for bytes takes each released byte before any frame read
/// after it, so a large frame cannot starve behind a stream of small ones.
/// Connections touch it once per cached chunk, not once per frame.
#[repr(align(64))]
pub(super) struct InboundPool {
    pub(super) semaphore: Semaphore,
    pub(super) max: u32,
    pub(super) chunk: usize,
}

/// Global outbound byte counter isolated on its own 64-byte cache line.
#[repr(align(64))]
pub(super) struct OutboundPool {
    pub(super) used: AtomicU64,
    pub(super) max: u64,
    pub(super) chunk: u64,
}

/// What every connection shares: the request bytes they hold, as permits,
/// and the reply bytes they have waiting, padded onto separate cache lines.
pub(in super::super) struct Node {
    pub(super) inbound: InboundPool,
    pub(super) outbound: OutboundPool,
}

impl Node {
    pub(in super::super) fn new(limits: &Connections) -> Arc<Self> {
        let max_inbound = limits.node_inbound_bytes.max(1);
        let inbound_chunk = reserve_chunk(u64::from(max_inbound), limits.max);
        let outbound_chunk = u64::try_from(reserve_chunk(limits.node_outbound_bytes, limits.max))
            .unwrap_or(u64::MAX);
        Arc::new(Self {
            inbound: InboundPool {
                semaphore: Semaphore::new(usize::try_from(max_inbound).unwrap_or(usize::MAX)),
                max: max_inbound,
                chunk: inbound_chunk,
            },
            outbound: OutboundPool {
                used: AtomicU64::new(0),
                max: limits.node_outbound_bytes,
                chunk: outbound_chunk,
            },
        })
    }
}
