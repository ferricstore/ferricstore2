//! Extracts touched epoch buckets (zero-allocation) and counted [`Arrival`]
//! batches from a shard round's [`RoundLog`] and freed FIFO lanes.

use super::super::shard::command::{self, Logged, RoundLog};
use super::super::shard::image;
use super::{Arrival, ArrivalCoalescer, ArrivalPartition, BucketMask, Waiters};

/// WAL record tag for a fast-path `Create` (mirrors `command::CREATE`).
const RAW_CREATE_TAG: u8 = 1;

fn read_bin<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (prefix, rest) = bytes.split_first_chunk::<4>()?;
    let len = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
    let (slice, tail) = rest.split_at_checked(len)?;
    *bytes = tail;
    Some(slice)
}

/// Borrows `(partition, flow_type)` from a raw `Create` record header without
/// allocating.
pub(super) fn raw_create_header(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (&tag, rest) = bytes.split_first()?;
    if tag != RAW_CREATE_TAG {
        return None;
    }
    let (_, mut cursor) = rest.split_first_chunk::<8>()?;
    let partition = read_bin(&mut cursor)?;
    let _id = read_bin(&mut cursor)?;
    let flow_type = read_bin(&mut cursor)?;
    Some((partition, flow_type))
}

/// Borrows `flow_type` from a `Put` after-image header without allocating.
pub(super) fn put_image_flow_type(bytes: &[u8]) -> Option<&[u8]> {
    let mut cursor = bytes;
    let _partition = read_bin(&mut cursor)?;
    let _id = read_bin(&mut cursor)?;
    let (_, rest) = cursor.split_first()?;
    cursor = rest;
    read_bin(&mut cursor)
}

/// Zero-allocation bitmask of epoch buckets touched by created or freed Flows.
pub(crate) fn arrival_buckets(log: &RoundLog, freed: &[Arrival]) -> BucketMask {
    let mut mask = BucketMask::default();
    for arrival in freed {
        mask.insert(Waiters::bucket_for(&arrival.flow_type));
    }
    for raw in log.raw_slices() {
        if let Some((_, flow_type)) = raw_create_header(raw) {
            mask.insert(Waiters::bucket_for(flow_type));
        }
    }
    for change in &log.other {
        insert_change_bucket(&mut mask, change);
    }
    mask
}

/// Marks the bucket of the Flow `change` creates or puts; a group marks
/// those of its changes (a spawn logs its parent and children as one).
fn insert_change_bucket(mask: &mut BucketMask, change: &Logged) {
    let flow_type = match change {
        Logged::Create { flow_type, .. } => flow_type.as_slice(),
        Logged::Raw(bytes) => match raw_create_header(bytes) {
            Some((_, flow_type)) => flow_type,
            None => return,
        },
        Logged::Put { image: bytes, .. } => match put_image_flow_type(bytes) {
            Some(flow_type) => flow_type,
            None => return,
        },
        Logged::Group(changes) => {
            for change in changes {
                insert_change_bucket(mask, change);
            }
            return;
        }
        _ => return,
    };
    mask.insert(Waiters::bucket_for(flow_type));
}

fn push_raw_arrival(arrivals: &mut ArrivalCoalescer, bytes: &[u8], parked: BucketMask) {
    let Some((part, flow_type)) = raw_create_header(bytes) else {
        return;
    };
    if !parked.contains(Waiters::bucket_for(flow_type)) {
        return;
    }
    let Some((flow_type, state, priority)) = command::raw_create_arrival(bytes) else {
        return;
    };
    arrivals.push(Arrival {
        flow_type,
        state,
        priority,
        partition: ArrivalPartition::from_bytes(part),
        count: 1,
        lost: false,
    });
}

fn push_put_arrival(
    arrivals: &mut ArrivalCoalescer,
    partition: &wf_application::commands::queue::Partition,
    bytes: &[u8],
    parked: BucketMask,
) {
    let Some(flow_type) = put_image_flow_type(bytes) else {
        return;
    };
    if !parked.contains(Waiters::bucket_for(flow_type)) {
        return;
    }
    let Some((flow_type, state, priority)) = image::peek_arrival(bytes) else {
        return;
    };
    arrivals.push(Arrival {
        flow_type,
        state,
        priority,
        partition: ArrivalPartition::from_partition(partition),
        count: 1,
        lost: false,
    });
}

/// Coalesces counted queues that gained Flows in `parked` buckets into `out`.
pub(crate) fn arrivals_into(
    log: &RoundLog,
    freed: Vec<Arrival>,
    parked: BucketMask,
    out: &mut ArrivalCoalescer,
) {
    for arrival in freed {
        if parked.contains(Waiters::bucket_for(&arrival.flow_type)) {
            out.push(arrival);
        }
    }
    for raw in log.raw_slices() {
        push_raw_arrival(out, raw, parked);
    }
    for change in &log.other {
        push_change_arrival(out, change, parked);
    }
}

/// Pushes the arrival of the Flow `change` creates or puts when its bucket
/// is parked; a group pushes those of its changes.
fn push_change_arrival(out: &mut ArrivalCoalescer, change: &Logged, parked: BucketMask) {
    match change {
        Logged::Create {
            partition,
            flow_type,
            state,
            priority,
            ..
        } if parked.contains(Waiters::bucket_for(flow_type)) => {
            out.push(Arrival {
                flow_type: flow_type.clone(),
                state: state.clone(),
                priority: *priority,
                partition: ArrivalPartition::from_partition(partition),
                count: 1,
                lost: false,
            });
        }
        Logged::Raw(bytes) => push_raw_arrival(out, bytes, parked),
        // Only its type, state, priority and partition matter (ADR-029).
        Logged::Put {
            partition,
            image: bytes,
        } => push_put_arrival(out, partition, bytes, parked),
        Logged::Group(changes) => {
            for change in changes {
                push_change_arrival(out, change, parked);
            }
        }
        _ => {}
    }
}

/// Counted queues that gained Flows in `parked` buckets during a round.
#[cfg(test)]
pub(crate) fn arrivals_for(
    log: &RoundLog,
    freed: Vec<Arrival>,
    parked: BucketMask,
) -> Vec<Arrival> {
    let mut out = ArrivalCoalescer::default();
    arrivals_into(log, freed, parked, &mut out);
    out.into_vec()
}
