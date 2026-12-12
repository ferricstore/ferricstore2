//! Single-pass shard partitioning for batch items, keeping single-shard batches
//! in one `Vec` without allocating an outer `shards`-length bucket table.

use wf_application::commands::queue::Partition;

use super::super::router::Router;

/// Items partitioned by shard with a zero-table fast path for single-shard batches.
pub(in crate::composition) enum RoutedItems<T> {
    Empty,
    Single(usize, Vec<(usize, T, Partition)>),
    Multi(Vec<Vec<(usize, T, Partition)>>),
}

fn spill_buckets<T>(
    shards: usize,
    first_shard: usize,
    single: &mut Vec<(usize, T, Partition)>,
    shard: usize,
    entry: (usize, T, Partition),
) -> Vec<Vec<(usize, T, Partition)>> {
    let mut buckets: Vec<Vec<(usize, T, Partition)>> = (0..shards).map(|_| Vec::new()).collect();
    if let Some(slot) = buckets.get_mut(first_shard) {
        *slot = std::mem::take(single);
    }
    if let Some(slot) = buckets.get_mut(shard) {
        slot.push(entry);
    }
    buckets
}

/// Routes `items` by shard in one pass without allocating a per-shard bucket
/// table when every item lands on the same shard.
pub(in crate::composition) fn route_items_by<T>(
    router: &Router,
    total: usize,
    items: impl IntoIterator<Item = T>,
    partition_of: impl Fn(&T) -> Partition,
) -> RoutedItems<T> {
    let mut iter = items.into_iter().enumerate();
    let Some((first_pos, first_item)) = iter.next() else {
        return RoutedItems::Empty;
    };
    let first_part = partition_of(&first_item);
    let first_shard = router.route(&first_part);
    let mut single = Vec::with_capacity(total.min(64));
    single.push((first_pos, first_item, first_part));
    let mut multi: Option<Vec<Vec<(usize, T, Partition)>>> = None;
    for (position, item) in iter {
        let partition = partition_of(&item);
        let shard = router.route(&partition);
        if let Some(bucket) = multi.as_mut().and_then(|buckets| buckets.get_mut(shard)) {
            bucket.push((position, item, partition));
            continue;
        }
        if multi.is_some() {
            continue;
        }
        if shard == first_shard {
            single.push((position, item, partition));
            continue;
        }
        multi = Some(spill_buckets(
            router.shards.len(),
            first_shard,
            &mut single,
            shard,
            (position, item, partition),
        ));
    }
    match multi {
        Some(buckets) => RoutedItems::Multi(buckets),
        None => RoutedItems::Single(first_shard, single),
    }
}
