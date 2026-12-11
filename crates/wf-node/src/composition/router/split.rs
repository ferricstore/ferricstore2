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
/// (when present and `turn % count != 0`, keeping `FLOW.COMPLETE_AND_CLAIM`
/// single-shard while rotating periodically to prevent starvation) or from
/// `turn % count` otherwise. Small limits (`limit <= count`) retain the
/// one-per-shard rotation in [`split`] to preserve skew fairness.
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
    if limit <= count {
        return split(limit, weights, turn);
    }
    let start = match preferred {
        Some(pref) if turn.checked_rem(count) != Some(0) => weights
            .iter()
            .position(|(index, _)| *index == pref)
            .unwrap_or_else(|| turn.checked_rem(count).unwrap_or(0)),
        _ => turn.checked_rem(count).unwrap_or(0),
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
/// [`split`], while type-wide claims use [`split_sticky`] to stay shard-local.
pub(crate) fn first_round_shares(
    limit: usize,
    weights: &[(usize, u64)],
    turn: usize,
    named_partitions: bool,
    preferred: Option<usize>,
) -> Vec<(usize, usize)> {
    if named_partitions {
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
    use super::split_sticky;

    #[test]
    fn split_sticky_keeps_batched_claims_on_one_shard_and_rotates() {
        let weights = [(0, 100), (1, 100), (2, 100), (3, 100)];
        assert_eq!(split_sticky(32, &weights, 0, None), vec![(0, 32)]);
        assert_eq!(split_sticky(32, &weights, 1, None), vec![(1, 32)]);
        assert_eq!(split_sticky(32, &weights, 2, None), vec![(2, 32)]);
        assert_eq!(split_sticky(32, &weights, 3, None), vec![(3, 32)]);
    }

    #[test]
    fn split_sticky_spills_only_when_shard_weight_is_smaller_than_limit() {
        let weights = [(0, 10), (1, 100), (2, 100)];
        assert_eq!(split_sticky(32, &weights, 0, None), vec![(0, 10), (1, 22)]);
    }

    #[test]
    fn split_sticky_honors_preferred_shard_and_rotates_periodically() {
        let weights = [(0, 100), (1, 100), (2, 100), (3, 100)];
        assert_eq!(split_sticky(32, &weights, 1, Some(2)), vec![(2, 32)]);
        assert_eq!(split_sticky(32, &weights, 3, Some(2)), vec![(2, 32)]);
        assert_eq!(split_sticky(32, &weights, 4, Some(2)), vec![(0, 32)]);
    }

    #[test]
    fn split_sticky_preserves_small_limit_skew_spread() {
        let weights = [(0, 100), (1, 1)];
        assert_eq!(split_sticky(2, &weights, 0, None), vec![(0, 1), (1, 1)]);
        assert_eq!(split_sticky(1, &weights, 0, None), vec![(0, 1)]);
        assert_eq!(split_sticky(1, &weights, 1, None), vec![(1, 1)]);
    }
}
