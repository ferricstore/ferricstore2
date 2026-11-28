//! The history event id the domain writes without `format!`.

use super::event_id;

/// A history event's id is its time and version as `format!` would write
/// them, `<time>-<version>`, written without it (ADR-015: `format!` was
/// 1.5% of a shard's busy CPU here).
#[test]
fn an_event_id_is_its_time_and_version() {
    for (time, version) in [
        (0, 0),
        (1, 9),
        (10, 100),
        (1_764_331_200_123, 42),
        (u64::MAX, u64::MAX),
    ] {
        assert_eq!(event_id(time, version), format!("{time}-{version}"));
    }
}
