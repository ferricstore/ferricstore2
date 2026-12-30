//! To which worker a partition goes: rendezvous hashing (ADR-067, decision 2).
//! Every member of a group must rank alike, whatever its release, so this
//! never changes.

/// How `worker` ranks for `partition`: of those that named it, the one with
/// the highest rank has it, and of two alike the one with the greater name.
///
/// ```
/// use wf_application::commands::flow::workers::rank::{name, rank};
///
/// assert_eq!(rank(name(b"w1"), name(b"model-a")), 0xe207_3485_3443_3914);
/// ```
#[must_use]
pub const fn rank(worker: u64, partition: u64) -> u64 {
    mix(worker.wrapping_add(mix(partition)))
}

/// The hash of a worker's or a partition's name: FNV-1a.
#[must_use]
pub fn name(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// The finalizer of `SplitMix64`: names that differ in one letter come out
/// far apart.
const fn mix(mut hash: u64) -> u64 {
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}
