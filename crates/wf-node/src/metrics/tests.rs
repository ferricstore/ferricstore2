//! The page's parts that a node on its own never shows.

use std::time::Duration;

use wf_consensus::group::{Other, Status};
use wf_ports::consensus::reserves::Left;

use super::{Page, group};

/// A member's page, but for the lines that say what a family is.
fn told(status: &Status) -> String {
    let mut page = Page::default();
    group(&mut page, status);
    let text = page.text();
    let samples = text.lines().filter(|line| !line.starts_with('#'));
    samples.collect::<Vec<_>>().join("\n")
}

#[test]
fn a_leader_tells_of_the_others_and_a_new_member_of_no_entry() {
    let other = |member, behind, silent, left| Other {
        member,
        behind,
        silent,
        left,
    };
    let short = Left {
        disk: 4,
        ..Left::AMPLE
    };
    let leader = Status {
        leads: true,
        leader: Some(2),
        votes: true,
        term: 7,
        last_log: Some(41),
        applied: Some(40),
        snapshot: Some(30),
        others: vec![
            other(1, 0, Some(Duration::from_millis(1_500)), Some(short)),
            other(3, 42, None, None),
        ],
    };
    assert_eq!(
        told(&leader),
        "ferricstore_group_leads 1\nferricstore_group_has_leader 1\n\
         ferricstore_group_votes 1\nferricstore_group_term 7\n\
         ferricstore_group_last_log_index 41\nferricstore_group_applied_index 40\n\
         ferricstore_group_snapshot_index 30\n\
         ferricstore_group_member_lag_entries{member=\"1\"} 0\n\
         ferricstore_group_member_lag_entries{member=\"3\"} 42\n\
         ferricstore_group_member_silence_seconds{member=\"1\"} 1.5\n\
         ferricstore_group_member_silence_seconds{member=\"3\"} +Inf\n\
         ferricstore_group_member_memory_level{member=\"1\"} 0\n\
         ferricstore_group_member_disk_level{member=\"1\"} 4"
    );
    let new = Status {
        leads: false,
        leader: None,
        votes: false,
        term: 0,
        last_log: None,
        applied: None,
        snapshot: None,
        others: Vec::new(),
    };
    assert_eq!(
        told(&new),
        "ferricstore_group_leads 0\nferricstore_group_has_leader 0\n\
         ferricstore_group_votes 0\nferricstore_group_term 0"
    );
}
