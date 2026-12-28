use wf_storage::usage::Space;

use super::{Levels, MIB};

const GIB: u64 = 1024 * MIB;

fn stops_at(limit: u64) -> u64 {
    limit - Levels::memory(limit).room(0)
}

#[test]
fn memory_keeps_a_part_for_what_is_under_way() {
    // An eighth or so of a big machine, more of a small one, never most.
    assert_eq!(stops_at(100 * GIB) / GIB, 12);
    assert_eq!(stops_at(GIB) / MIB, 160);
    assert_eq!(stops_at(512 * MIB) / MIB, 153);
    assert_eq!(stops_at(100 * MIB) / MIB, 30);
}

#[test]
fn a_short_node_stays_short_until_it_has_room_again() {
    let levels = Levels::memory(100 * GIB);
    assert!(!levels.short(87 * GIB, false));
    assert!(levels.short(89 * GIB, false));
    assert!(levels.short(87 * GIB, true));
    assert!(!levels.short(83 * GIB, true));
}

#[test]
fn memory_is_full_between_the_first_level_and_the_limit() {
    let full_at = |limit| limit - Levels::full(limit).room(0);
    for limit in [100 * MIB, 256 * MIB, 512 * MIB, GIB, 4 * GIB, 100 * GIB] {
        let (short, full) = (stops_at(limit), full_at(limit));
        // Room for what finishes Flows before it, and for what is under way
        // when it is reached.
        assert!(full > 0 && full < short, "{limit}: {full} left, {short}");
        assert!(short - full >= limit / 50, "{limit}: {full} left, {short}");
        assert!(full >= limit / 25, "{limit}: only {full} left");
    }
    // What is under way does not shrink with the machine.
    assert_eq!(full_at(100 * GIB).div_ceil(GIB), 6);
    assert_eq!(full_at(2 * GIB) / MIB, 128);
    assert_eq!(full_at(GIB) / MIB, 107);
    assert_eq!(full_at(256 * MIB) / MIB, 51);
}

#[test]
fn a_full_node_stays_full_until_it_has_room_again() {
    let (levels, limit) = (Levels::full(100 * GIB), 100 * GIB);
    let stop = levels.room(0);
    assert!(!levels.short(stop - MIB, false));
    assert!(levels.short(stop, false));
    assert!(levels.short(stop - MIB, true));
    // It is no longer full before new Flows are taken again.
    let back = Levels::memory(limit).room(0) - MIB;
    assert!(!levels.short(back, true));
}

#[test]
fn a_disk_has_room_until_only_the_log_s_part_is_free() {
    let roomy = |free, size| super::roomy(Space { free, size });
    assert!(roomy(513 * MIB, 100 * GIB));
    assert!(!roomy(512 * MIB, 100 * GIB));
    assert!(roomy(301 * MIB, 1000 * MIB));
    assert!(!roomy(299 * MIB, 1000 * MIB));
}

#[test]
fn big_values_on_their_way_take_a_part_of_a_small_machine() {
    // What a snapshot or a backup may leave for the disk: little of the memory,
    // and enough at once that the disk's own waits do not add up.
    let unsynced = |limit| super::unsynced(limit) / MIB;
    assert_eq!(unsynced(Some(256 * MIB)), 4);
    assert_eq!(unsynced(Some(16 * GIB)), 256);
    assert_eq!(unsynced(Some(64 * MIB)), 4);
    assert_eq!(super::unsynced(None), u64::MAX);

    let sending = |limit, shards| super::sending(limit, shards) as u64 / MIB;
    assert_eq!(sending(None, 16), 64);
    assert_eq!(sending(Some(64 * GIB), 16), 64);
    assert_eq!(sending(Some(512 * MIB), 4), 8);
    // One at a time goes whatever the limit is, or what waits never would.
    assert_eq!(super::sending(Some(100), 16), 1);
}
