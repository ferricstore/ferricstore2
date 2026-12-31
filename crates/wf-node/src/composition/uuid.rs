//! Version 7 UUIDs: the time, then random bits.

use ring::rand::{SecureRandom, SystemRandom};

/// One of the time `ms`, with these random bits.
fn version_7(ms: u64, random: [u8; 10]) -> String {
    let [r0, r1, r2, r3, r4, r5, r6, r7, r8, r9] = random.map(u64::from);
    let time = ms & 0xffff_ffff_ffff;
    let high = (r0 << 8 | r1) & 0x0fff;
    let variant = (r2 << 8 | r3) & 0x3fff | 0x8000;
    let low = [r4, r5, r6, r7, r8, r9]
        .into_iter()
        .fold(0_u64, |low, byte| low << 8 | byte);
    format!(
        "{:08x}-{:04x}-7{high:03x}-{variant:04x}-{low:012x}",
        time >> 16,
        time & 0xffff
    )
}

/// A new one of the time `ms`; `None` when the system gives no random bytes.
pub(super) fn new(ms: u64) -> Option<String> {
    let mut random = [0; 10];
    SystemRandom::new().fill(&mut random).ok()?;
    Some(version_7(ms, random))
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

#[cfg(test)]
mod tests {
    use super::{after, new, time_of, version_7};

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
            version_7(0x0192_e1a0_1234, [0xff; 10]),
            "0192e1a0-1234-7fff-bfff-ffffffffffff"
        );
        assert_eq!(
            version_7(1, [0; 10]),
            "00000000-0001-7000-8000-000000000000"
        );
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
