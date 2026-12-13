//! Weighted and shard-sticky claim share selection (ADR-013).

/// Splits `limit` over weighted shards: one each first (when the limit
/// reaches that far, from the shard `turn` names on, so small claims take
/// turns), then the rest by weight, proportional floors and then one at a
/// time from `turn` on. Shards with a zero share are left out.
pub(crate) fn split(limit: usize, weights: &[(usize, u64)], turn: usize) -> Vec<(usize, usize)> {
    let count = weights.len();
    if count == 0 || limit == 0 {
        return Vec::new();
    }
    let start = turn.checked_rem(count).unwrap_or(0);
    let ordered = weights.iter().skip(start).chain(weights.iter().take(start));
    if limit <= count {
        return ordered.take(limit).map(|(index, _)| (*index, 1)).collect();
    }
    let rest = u128::try_from(limit.saturating_sub(count)).unwrap_or(0);
    let total: u128 = weights.iter().map(|(_, weight)| u128::from(*weight)).sum();
    let mut shares: Vec<(usize, usize)> = Vec::with_capacity(count);
    let mut assigned = 0_u128;
    for &(index, weight) in ordered {
        let extra = rest
            .checked_mul(u128::from(weight))
            .and_then(|scaled| scaled.checked_div(total))
            .unwrap_or(0);
        assigned = assigned.saturating_add(extra);
        let share = usize::try_from(extra.saturating_add(1)).unwrap_or(usize::MAX);
        shares.push((index, share));
    }
    let mut left = usize::try_from(rest.saturating_sub(assigned)).unwrap_or(0);
    for (_, share) in &mut shares {
        if left == 0 {
            break;
        }
        *share = share.saturating_add(1);
        left = left.saturating_sub(1);
    }
    shares
}

/// Assigns `limit` greedily across weighted shards starting from `preferred`
/// or from `turn % count`, packing every batch size onto the fewest shards.
///
/// `preferred` keeps `FLOW.COMPLETE_AND_CLAIM` on its completion shard,
/// except on every `count`-th turn, which hops to the next shard in a cycle
/// (`turn / count`) so a preferring worker visits every shard; a hop to a
/// fixed shard would gather every such worker there and leave the other
/// shards' Flows waiting for as long as a backlog lasts.
pub(crate) fn split_sticky(
    limit: usize,
    weights: &[(usize, u64)],
    turn: usize,
    preferred: Option<usize>,
) -> Vec<(usize, usize)> {
    let count = weights.len();
    if count == 0 || limit == 0 {
        return Vec::new();
    }
    let rotating = turn.checked_rem(count).unwrap_or(0);
    let start = match preferred {
        Some(pref) if rotating != 0 => weights
            .iter()
            .position(|(index, _)| *index == pref)
            .unwrap_or(rotating),
        Some(_) => turn
            .checked_div(count)
            .and_then(|hops| hops.checked_rem(count))
            .unwrap_or(0),
        None => rotating,
    };
    let ordered = weights.iter().skip(start).chain(weights.iter().take(start));
    let mut remaining = limit;
    let mut shares = Vec::with_capacity(count);
    for &(index, weight) in ordered {
        if remaining == 0 {
            break;
        }
        let cap = usize::try_from(weight).unwrap_or(usize::MAX);
        let take = remaining.min(cap);
        if take > 0 {
            shares.push((index, take));
            remaining = remaining.saturating_sub(take);
        }
    }
    if remaining > 0
        && let Some((_, first_share)) = shares.first_mut()
    {
        *first_share = first_share.saturating_add(remaining);
    }
    shares
}

/// Selects first-round claim shares: named-partition filters keep proportional
/// [`split`], unpreferred small-limit `any_partition` claims keep one-per-shard
/// skew fairness, and auto-partitioned or preferred (`COMPLETE_AND_CLAIM`)
/// claims use [`split_sticky`] for every batch size (`1..=usize::MAX`).
pub(crate) fn first_round_shares(
    limit: usize,
    weights: &[(usize, u64)],
    turn: usize,
    (named_partitions, any_partition): (bool, bool),
    preferred: Option<usize>,
) -> Vec<(usize, usize)> {
    if named_partitions || (any_partition && preferred.is_none() && limit <= weights.len()) {
        split(limit, weights, turn)
    } else {
        split_sticky(limit, weights, turn, preferred)
    }
}

/// Selects follow-up claim shares from exact peeked counts, clamping each share
/// to what that shard reported available.
pub(crate) fn peek_shares(
    limit: usize,
    counts: &[(usize, u64)],
    turn: usize,
) -> Vec<(usize, usize)> {
    split_sticky(limit, counts, turn, None)
        .into_iter()
        .map(|(index, share)| {
            let available = counts
                .iter()
                .find(|(counted, _)| *counted == index)
                .and_then(|(_, count)| usize::try_from(*count).ok())
                .unwrap_or(0);
            (index, share.min(available))
        })
        .filter(|(_, share)| *share > 0)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{first_round_shares, split_sticky};

    #[test]
    fn split_sticky_keeps_batched_claims_on_one_shard_and_rotates() {
        let weights = [(0, 100), (1, 100), (2, 100), (3, 100)];
        for limit in [1, 4, 8, 32] {
            assert_eq!(split_sticky(limit, &weights, 0, None), vec![(0, limit)]);
            assert_eq!(split_sticky(limit, &weights, 1, None), vec![(1, limit)]);
            assert_eq!(split_sticky(limit, &weights, 2, None), vec![(2, limit)]);
            assert_eq!(split_sticky(limit, &weights, 3, None), vec![(3, limit)]);
        }
    }

    #[test]
    fn split_sticky_spills_only_when_shard_weight_is_smaller_than_limit() {
        let weights = [(0, 10), (1, 100), (2, 100)];
        assert_eq!(split_sticky(32, &weights, 0, None), vec![(0, 10), (1, 22)]);
    }

    #[test]
    fn split_sticky_honors_preferred_shard_and_rotates_periodically() {
        let weights = [(0, 100), (1, 100), (2, 100), (3, 100)];
        for limit in [1, 4, 8, 32] {
            assert_eq!(split_sticky(limit, &weights, 1, Some(2)), vec![(2, limit)]);
            assert_eq!(split_sticky(limit, &weights, 3, Some(2)), vec![(2, limit)]);
            assert_eq!(split_sticky(limit, &weights, 4, Some(2)), vec![(1, limit)]);
            assert_eq!(split_sticky(limit, &weights, 8, Some(2)), vec![(2, limit)]);
            assert_eq!(split_sticky(limit, &weights, 16, Some(2)), vec![(0, limit)]);
        }
    }

    #[test]
    fn first_round_shares_preserves_any_partition_small_limit_skew_spread() {
        let weights = [(0, 100), (1, 1)];
        assert_eq!(
            first_round_shares(2, &weights, 0, (false, true), None),
            vec![(0, 1), (1, 1)]
        );
        assert_eq!(
            first_round_shares(1, &weights, 0, (false, true), None),
            vec![(0, 1)]
        );
        assert_eq!(
            first_round_shares(1, &weights, 1, (false, true), None),
            vec![(1, 1)]
        );
        // Auto-partitioned small limits stay shard-local instead of fanning out.
        let wide = [(0, 100), (1, 100), (2, 100), (3, 100)];
        assert_eq!(
            first_round_shares(4, &wide, 1, (false, false), None),
            vec![(1, 4)]
        );
        // Preferred small limits (COMPLETE_AND_CLAIM) stay on the completion shard.
        assert_eq!(
            first_round_shares(4, &wide, 1, (false, true), Some(2)),
            vec![(2, 4)]
        );
    }

    /// A `FLOW.COMPLETE_AND_CLAIM` worker prefers the shard it just
    /// completed on, which is the shard it claimed from. Under a backlog
    /// every shard keeps more than a batch, so only the periodic hop moves
    /// it; the hop must visit every shard, or Flows on the others wait for
    /// as long as the backlog lasts.
    fn trace_preferring_worker(limit: usize, weights: &[(usize, u64)]) -> Option<[usize; 4]> {
        let mut preferred = None;
        let mut claimed_from = [0_usize; 4];
        for turn in 0..64 {
            let shares = split_sticky(limit, weights, turn, preferred);
            let &[(shard, got)] = shares.as_slice() else {
                return None;
            };
            if got != limit {
                return None;
            }
            if let Some(claims) = claimed_from.get_mut(shard) {
                *claims = claims.saturating_add(1);
            }
            preferred = Some(shard);
        }
        Some(claimed_from)
    }

    #[test]
    fn split_sticky_hops_a_preferring_worker_over_every_shard() {
        let weights = [(0, 1_000), (1, 1_000), (2, 1_000), (3, 1_000)];
        for limit in [1, 8, 32] {
            let claimed_from = trace_preferring_worker(limit, &weights);
            assert!(
                claimed_from.is_some_and(|counts| counts.iter().all(|claims| *claims > 0)),
                "claims per shard (limit={limit}): {claimed_from:?}"
            );
        }
    }
}
