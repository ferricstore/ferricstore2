//! Version 7 UUIDs: the time, then random bits.

use ring::rand::{SecureRandom, SystemRandom};

/// How many random bits one has: those before the variant and those after it.
const HIGH: u32 = 12;
const LOW: u32 = 62;

/// One of the time `ms`, with the last 74 of these bits as its random ones.
fn of(ms: u64, random: u128) -> String {
    let high = random >> LOW & ((1 << HIGH) - 1);
    let low = random & ((1 << LOW) - 1);
    let time = u128::from(ms & 0xffff_ffff_ffff);
    let all = time << 80 | 7 << 76 | high << 64 | 2 << LOW | low;
    let all = format!("{all:032x}");
    let mut text = String::with_capacity(36);
    for (at, digit) in all.char_indices() {
        if matches!(at, 8 | 12 | 16 | 20) {
            text.push('-');
        }
        text.push(digit);
    }
    text
}

fn random<const N: usize>() -> Option<[u8; N]> {
    let mut random = [0; N];
    SystemRandom::new().fill(&mut random).ok()?;
    Some(random)
}

/// A new one of the time `ms`; `None` when the system gives no random bytes.
pub(super) fn new(ms: u64) -> Option<String> {
    random().map(|random| of(ms, u128::from_be_bytes(random)))
}

/// The time of one, in milliseconds since 1970; `None` for what is none.
pub(super) fn time_of(uuid: &str) -> Option<u64> {
    let (high, rest) = uuid.split_once('-')?;
    let (low, _) = rest.split_once('-')?;
    let long = (high.len(), low.len()) == (8, 4);
    let high = u64::from_str_radix(high, 16).ok()?;
    let low = u64::from_str_radix(low, 16).ok()?;
    long.then_some(high << 16 | low)
}

/// The time for one that comes after `last`, whatever the clock says.
pub(super) fn after(now: u64, last: Option<&str>) -> u64 {
    let last = last.and_then(time_of);
    last.map_or(now, |last| now.max(last.saturating_add(1)))
}

/// One just before `uuid`, of the same time, so that no other is between them;
/// `None` when there is none, or the system gives no random bytes.
pub(super) fn before(uuid: &str) -> Option<String> {
    let digits: String = uuid.split('-').collect();
    let all = u128::from_str_radix(&digits, 16).ok()?;
    let high = all >> 64 & ((1 << HIGH) - 1);
    let bits = high << LOW | all & ((1 << LOW) - 1);
    // Far enough that no two are likely to be the same, and near enough that
    // there is room for thousands of millions of them.
    let step = u64::from_be_bytes(random()?) >> 24;
    let bits = bits
        .checked_sub(u128::from(step))
        .and_then(|bits| bits.checked_sub(1))
        .or_else(|| bits.checked_sub(1))?;
    Some(of(time_of(uuid)?, bits))
}

#[cfg(test)]
mod tests {
    use super::{after, before, new, of, time_of};

    /// A pack that is written again many times: each new name is before the one
    /// it had, and after that of any earlier pack.
    #[test]
    fn one_comes_just_before_another_of_its_time() -> Result<(), &'static str> {
        let first = new(1_798_675_200_123).ok_or("no random bytes")?;
        let mut last = first.clone();
        for _ in 0..1_000 {
            let next = before(&last).ok_or("none before it")?;
            assert!(next < last, "{next} {last}");
            assert_eq!((time_of(&next), next.len()), (time_of(&first), 36));
            assert_eq!(next.get(14..15), Some("7"));
            assert!(next.get(19..20).is_some_and(|at| "89ab".contains(at)));
            last = next;
        }
        // Whoever fails half way takes another name than the one after.
        assert_ne!(before(&first), before(&first));
        assert!(of(1_798_675_200_122, u128::MAX) < last);
        Ok(())
    }

    #[test]
    fn the_first_of_a_time_has_none_before_it() {
        let second = "0192e1a0-1234-7000-8000-000000000001";
        let first = "0192e1a0-1234-7000-8000-000000000000";
        assert_eq!(before(second).as_deref(), Some(first));
        for none in [first, "", "0192e1a0-1234", "x"] {
            assert_eq!(before(none), None, "{none}");
        }
        // The bits that say what it is are not borrowed from.
        let borrows = "0192e1a0-1234-7001-8000-000000000000";
        let before = before(borrows);
        assert!(before.is_some_and(|before| before.starts_with("0192e1a0-1234-7000-bfff-f")));
    }

    #[test]
    fn a_clock_that_goes_back_makes_no_id_that_comes_before_the_last() {
        let last = "0192e1a0-1234-7fff-bfff-ffffffffffff";
        assert_eq!(after(7, None), 7);
        assert_eq!(after(7, Some("none")), 7);
        assert_eq!(after(7, Some(last)), 0x0192_e1a0_1235);
        assert_eq!(after(0x0192_e1a0_1234, Some(last)), 0x0192_e1a0_1235);
        assert_eq!(after(0x0192_e1a0_9999, Some(last)), 0x0192_e1a0_9999);
    }

    #[test]
    fn an_id_is_a_version_7_uuid_of_its_time() {
        assert_eq!(
            of(0x0192_e1a0_1234, u128::MAX),
            "0192e1a0-1234-7fff-bfff-ffffffffffff"
        );
        assert_eq!(of(1, 0), "00000000-0001-7000-8000-000000000000");
    }

    #[test]
    fn an_id_tells_its_time() {
        assert_eq!(
            time_of("0192e1a0-1234-7fff-bfff-ffffffffffff"),
            Some(0x0192_e1a0_1234)
        );
        let now = 1_798_675_200_123;
        assert_eq!(new(now).as_deref().and_then(time_of), Some(now));
        for wrong in ["", "0192e1a0", "0192e1a0-12345-7", "0192e1ag-1234-7fff"] {
            assert_eq!(time_of(wrong), None, "{wrong}");
        }
    }
}
