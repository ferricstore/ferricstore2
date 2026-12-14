//! The room the stubs that left take is given back once their stub file is
//! deleted (ADR-021).

#[cfg(test)]
mod cases {
    use wf_application::commands::queue::Partition;

    use super::super::suite::{HOUR, Node, TestResult};

    /// A burst of expiries lists as many stubs as gone, and the room they
    /// took goes with their stub file.
    #[test]
    fn the_room_of_the_stubs_that_left_goes_with_their_stub_file() -> TestResult {
        let mut node = Node::start()?;
        for n in 0..600 {
            node.create(Partition::Auto(1), &format!("s{n:03}"), HOUR + 100_000)?;
        }
        node.state.cool();
        node.state.settle_cold(std::time::Duration::from_secs(30));
        node.snapshot(HOUR + 120_000)?;
        assert!(node.state.sweep(HOUR + 200_000, 10_000).is_some());
        assert_eq!(node.state.gone_count(), 600, "they left");
        // No stub is live: the next snapshot names no file, and deletes theirs.
        node.snapshot(HOUR + 210_000)?;
        assert_eq!(node.state.gone_count(), 600, "their file existed then");
        assert!(node.state.gone_room() >= 600);
        node.snapshot(HOUR + 220_000)?;
        assert_eq!(node.state.gone_count(), 0, "their file is gone");
        assert!(
            node.state.gone_room() < 600,
            "the room goes too: {}",
            node.state.gone_room()
        );
        Ok(())
    }
}
