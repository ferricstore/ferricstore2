use std::sync::Arc;

use super::shards;
use crate::composition::{Guard, QueueNodeConfig};
use crate::supervision::shard::state::ShardState;

/// The shards of a node know its memory before they have a Flow (ADR-054):
/// loading its snapshot and its log sends their big values to disk in shares
/// of it.
#[test]
fn the_shards_of_an_opening_node_know_its_memory() -> Result<(), Box<dyn std::error::Error>> {
    let directory = std::env::temp_dir().join(format!("wf-cold-shards-{}", std::process::id()));
    let limit = Some(512 * 1024 * 1024);
    let config = QueueNodeConfig {
        shards: 4,
        guard: Guard {
            memory: limit,
            ..Guard::default()
        },
        ..QueueNodeConfig::default()
    };
    let opened = shards(&directory, &config);
    drop(std::fs::remove_dir_all(&directory));
    let (_, states) = opened?;
    let known: Vec<_> = states.iter().map(ShardState::pressure).collect();
    assert_eq!(known.len(), 4);
    for pressure in &known {
        assert_eq!(pressure.limit(), limit);
        assert_eq!(pressure.sending(), 8 * 1024 * 1024);
        assert!(known.iter().all(|other| Arc::ptr_eq(other, pressure)));
    }
    Ok(())
}
