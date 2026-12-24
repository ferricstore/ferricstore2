//! What loading a snapshot holds in memory (ADR-054): the big values in it go
//! to disk while it is read, not once the log after it is.

#[cfg(test)]
mod cases {
    use wf_application::commands::queue::Partition;

    use super::super::suite::{Node, TestResult};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::state::cold::pace::{COOL_EVERY, SETTLE_EVERY};

    /// Above the largest value a read returns inline (64 KiB).
    const VALUE: usize = 100_000;
    /// Several times what a load may hold.
    const FLOWS: usize = 600;

    #[test]
    fn a_load_moves_big_values_to_disk_as_it_goes() -> TestResult {
        let mut node = Node::start()?;
        for number in 0..FLOWS {
            node.state.apply(&Logged::Create {
                now: 1,
                partition: Partition::Auto(1),
                id: format!("f-{number}").into_bytes(),
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: Some(vec![u8::try_from(number % 251)?; VALUE]),
                priority: 0,
            })?;
        }
        assert_eq!(node.state.payloads_held(), FLOWS * VALUE);
        let (id, body) = node.snapshot(2)?;
        let restored = node.restart((id, &body))?;
        let held = restored.state.payloads_held();
        assert!(
            held <= 2 * COOL_EVERY + SETTLE_EVERY,
            "{held} bytes were in memory"
        );
        Ok(())
    }
}
