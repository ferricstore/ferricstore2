use wf_storage::usage::Space;

use super::{KeepFree, Level, Levels, MIB};

const GIB: u64 = 1024 * MIB;

fn left_at(level: Level, limit: u64) -> u64 {
    Levels::memory(limit).left_at(level, limit)
}

#[test]
fn memory_keeps_a_part_for_what_is_under_way() {
    let short_at = |limit| left_at(Level::Short, limit);
    // An eighth or so of a big machine, more of a small one, never most.
    assert_eq!(short_at(100 * GIB) / GIB, 12);
    assert_eq!(short_at(GIB) / MIB, 160);
    assert_eq!(short_at(512 * MIB) / MIB, 153);
    assert_eq!(short_at(100 * MIB) / MIB, 30);
    // What is under way does not shrink with the machine.
    let full_at = |limit| left_at(Level::Full, limit);
    assert_eq!(full_at(100 * GIB).div_ceil(GIB), 6);
    assert_eq!(full_at(2 * GIB) / MIB, 128);
    assert_eq!(full_at(GIB) / MIB, 107);
    assert_eq!(full_at(256 * MIB) / MIB, 51);
}

#[test]
fn every_level_begins_with_less_left_than_the_one_before() {
    for limit in [100 * MIB, 256 * MIB, 512 * MIB, GIB, 4 * GIB, 100 * GIB] {
        let left = Level::ALL.map(|level| left_at(level, limit));
        let [short, full, slow, spent, end] = left;
        // Room for what finishes Flows before the second, and for what is
        // under way when it is reached.
        assert!(short - full >= limit / 50, "{limit}: {left:?}");
        assert!(full >= limit / 25, "{limit}: {left:?}");
        assert!(
            slow < full && spent < slow && end < spent,
            "{limit}: {left:?}"
        );
        // What is under way when it is reached takes some of it at once, and
        // does not take less because little is left.
        assert!(end >= full / 100 * 66, "{limit}: {left:?}");
    }
    // A sixteenth of a small machine may wait for the log, and as much for the
    // cold files.
    for limit in [256 * MIB, 512 * MIB] {
        assert!(left_at(Level::End, limit) >= limit / 8, "{limit}");
    }
}

#[test]
fn a_node_stays_at_a_level_until_it_has_room_again() {
    let limit = 100 * GIB;
    let levels = Levels::memory(limit);
    for level in Level::ALL {
        let from = limit - left_at(level, limit);
        let before = levels.reached(from - MIB, None);
        assert!(before < Some(level), "{level:?}: {before:?}");
        assert_eq!(levels.reached(from, None), Some(level));
        assert_eq!(levels.reached(from - MIB, Some(level)), Some(level));
        assert_eq!(levels.until_next(from - MIB, before), MIB);
    }
    // From the last at once to none, and it is no longer full before new Flows
    // are taken again.
    assert_eq!(levels.reached(GIB, Some(Level::End)), None);
    assert_eq!(
        levels.reached(87 * GIB, Some(Level::Full)),
        Some(Level::Short)
    );
    assert_eq!(levels.reached(83 * GIB, Some(Level::Short)), None);
    assert_eq!(levels.until_next(limit, Some(Level::End)), u64::MAX);
}

#[test]
fn a_disk_keeps_the_next_snapshot_s_part_at_every_level() -> Result<(), &'static str> {
    let (size, owed) = (100 * GIB, 7 * GIB);
    let levels = Levels::disk(KeepFree::AsNeeded, size, owed).ok_or("none")?;
    let left = Level::ALL.map(|level| (levels.left_at(level, size) - owed) / MIB);
    assert_eq!(left, [512, 256, 128, 64, 32]);
    Ok(())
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
