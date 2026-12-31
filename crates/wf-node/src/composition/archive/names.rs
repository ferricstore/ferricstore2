//! What the two objects of a pack are called (ADR-068, decision 6): by class
//! and day, so that a person finds them and a rule of the bucket can say what
//! becomes of a class. Flows and indexes are apart below it, so that another
//! rule can move the Flows to where they must be thawed and leave what a search
//! reads.

use crate::composition::uuid;

const DAY_MS: u64 = 86_400_000;

/// The year, the month and the day of `ms` since 1970 in UTC, in the calendar
/// from March on, whose leap day is the last of its year (Hinnant's
/// `civil_from_days`).
const fn date(ms: u64) -> (u64, u64, u64) {
    let day = (ms / DAY_MS).saturating_add(719_468);
    let (era, day) = (day / 146_097, day % 146_097);
    let leaps = (day / 1_460)
        .saturating_sub(day / 36_524)
        .saturating_add(day / 146_096);
    let year = day.saturating_sub(leaps) / 365;
    let before = year
        .saturating_mul(365)
        .saturating_add(year / 4)
        .saturating_sub(year / 100);
    let day = day.saturating_sub(before);
    let month = day.saturating_mul(5).saturating_add(2) / 153;
    let before = month.saturating_mul(153).saturating_add(2) / 5;
    let day = day.saturating_sub(before).saturating_add(1);
    let year = year.saturating_add(era.saturating_mul(400));
    match month {
        0..10 => (year, month.saturating_add(3), day),
        _ => (year.saturating_add(1), month.saturating_sub(9), day),
    }
}

/// The names of the object with the Flows and of the one with the index of the
/// pack `uuid` in `class`, below `prefix`.
pub(super) fn of(prefix: &str, class: &str, uuid: &str) -> [String; 2] {
    let (year, month, day) = date(uuid::time_of(uuid).unwrap_or(0));
    let below = if prefix.is_empty() { "" } else { "/" };
    let class = format!("{prefix}{below}{class}");
    let name = format!("{year:04}/{month:02}/{day:02}/{uuid}");
    [
        format!("{class}/flows/{name}.fpk"),
        format!("{class}/index/{name}.fpi"),
    ]
}

#[cfg(test)]
mod tests {
    use super::{date, of};

    #[test]
    fn a_time_has_its_day() {
        for (ms, day) in [
            (0, (1970, 1, 1)),
            (86_399_999, (1970, 1, 1)),
            (86_400_000, (1970, 1, 2)),
            (951_782_400_000, (2000, 2, 29)),
            (951_868_800_000, (2000, 3, 1)),
            (1_798_675_200_000, (2026, 12, 31)),
            (1_798_761_600_000, (2027, 1, 1)),
            (1_835_395_200_000, (2028, 2, 29)),
            (4_107_542_400_000, (2100, 3, 1)),
        ] {
            assert_eq!(date(ms), day, "{ms}");
        }
    }

    #[test]
    fn a_pack_is_below_its_prefix_its_class_and_its_day() {
        let uuid = "01a2c965-7800-7000-8000-000000000000";
        assert_eq!(
            of("prod/a", "audit", uuid),
            [
                format!("prod/a/audit/flows/2026/12/31/{uuid}.fpk"),
                format!("prod/a/audit/index/2026/12/31/{uuid}.fpi"),
            ]
        );
        let [data, _] = of("", "cold", uuid);
        assert_eq!(data, format!("cold/flows/2026/12/31/{uuid}.fpk"));
    }
}
