//! What the metrics page tells of the archive of finished Flows (ADR-068).

use std::time::Duration;

use crate::composition::ArchiveStanding;

use super::{Page, Seconds};

/// The node's archive of finished Flows.
pub(super) fn archive(page: &mut Page, standing: &ArchiveStanding) {
    page.gauge(
        "ferricstore_archive_failing",
        "Whether the archive's last try to store a pack failed.",
    )
    .is(u8::from(standing.failing));
    page.gauge(
        "ferricstore_archive_waiting_flows",
        "On the leader: finished Flows past their retention that wait for a pack.",
    )
    .is(standing.waiting);
    if let Some(at) = standing.waiting_since {
        let since = Duration::from_millis(at);
        page.gauge(
            "ferricstore_archive_waiting_since_timestamp_seconds",
            "On the leader: when the retention of the first of them ended.",
        )
        .is(Seconds(Some(since)));
    }
    for (name, help, count) in [
        (
            "ferricstore_archive_unreadable_flows",
            "On the leader: how many of them could not be read, and are in no pack.",
            standing.unreadable,
        ),
        (
            "ferricstore_archive_packs",
            "The packs in the store.",
            standing.packs,
        ),
        (
            "ferricstore_archive_flows",
            "The Flows in them.",
            standing.flows,
        ),
        (
            "ferricstore_archive_bytes",
            "What they take there.",
            standing.bytes,
        ),
    ] {
        page.gauge(name, help).is(count);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_archive_tells_what_waits_and_what_is_in_packs() {
        let standing = ArchiveStanding {
            failing: true,
            waiting: 12,
            waiting_since: Some(1_798_675_200_500),
            unreadable: 1,
            packs: 3,
            flows: 90,
            bytes: 4_096,
        };
        let told = |standing: &ArchiveStanding| {
            let mut page = Page::default();
            archive(&mut page, standing);
            let text = page.text();
            let samples = text.lines().filter(|line| !line.starts_with('#'));
            samples.collect::<Vec<_>>().join("\n")
        };
        assert_eq!(
            told(&standing),
            "ferricstore_archive_failing 1\nferricstore_archive_waiting_flows 12\n\
             ferricstore_archive_waiting_since_timestamp_seconds 1798675200.5\n\
             ferricstore_archive_unreadable_flows 1\nferricstore_archive_packs 3\n\
             ferricstore_archive_flows 90\nferricstore_archive_bytes 4096"
        );
        // Nothing waits: there is no time to tell.
        let told = told(&ArchiveStanding::default());
        assert!(!told.contains("since"), "{told}");
        assert!(told.contains("ferricstore_archive_waiting_flows 0"));
    }
}
