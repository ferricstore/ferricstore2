//! Who may run the commands (ADR-067, decision 9).

use super::*;
use crate::authorization::keys::{Access, access, flow};
use crate::authorization::touched::{Acts, Touched};

fn of(command: &str, options: &[Entry]) -> Result<FlowCommand, String> {
    let command = run(command, options)?;
    Ok(FlowCommand::Workers(Box::new(command)))
}

#[test]
fn the_pool_and_each_partition_are_keys() -> Result<(), String> {
    let who = [("pool", bin("acme:gpu")), ("worker", bin("w1"))];
    let [pool, worker] = who.clone();
    let keys = ("partition_keys", list(&["acme:a", "b", "__flow_auto__:7"]));
    let beat = of("FLOW.WORKER_HEARTBEAT", &[pool.clone(), worker, keys])?;
    // As in a claim, the bucket of a Flow without a partition is no name.
    assert_eq!(
        flow(&beat),
        [&b"acme:gpu"[..], b"acme:a", b"b", b"*"].to_vec()
    );
    let leave = of("FLOW.WORKER_LEAVE", &who)?;
    assert_eq!(flow(&leave), [b"acme:gpu"].to_vec());
    let list = of("FLOW.WORKERS", &[pool])?;
    assert_eq!(flow(&list), [b"acme:gpu"].to_vec());
    for command in [&beat, &leave, &list] {
        let mut visited = Vec::new();
        let seen = command.keys(&mut |key| {
            visited.push(key.to_vec());
            Ok(())
        });
        assert_eq!(seen, Ok(()));
        assert_eq!(visited, flow(command));
    }
    Ok(())
}

/// A worker's own act on no Flow, so a login of some types may send them. Who
/// else works is not for such a login, as a pool says no type.
#[test]
fn a_login_of_some_types_heartbeats_and_does_not_list() -> Result<(), String> {
    let who = [("pool", bin("gpu")), ("worker", bin("w1"))];
    let [pool, worker] = who.clone();
    let keys = ("partition_keys", list(&["a"]));
    let beat = of("FLOW.WORKER_HEARTBEAT", &[pool.clone(), worker, keys])?;
    let leave = of("FLOW.WORKER_LEAVE", &who)?;
    let workers = of("FLOW.WORKERS", &[pool])?;
    for (command, expected) in [
        (beat, Acts::UnderLease),
        (leave, Acts::UnderLease),
        (workers, Acts::Freely),
    ] {
        let mut acts = Vec::new();
        let told = command.acts(&mut |act| {
            acts.push(format!("{act:?}"));
            Ok(())
        });
        assert_eq!(told, Ok(()));
        assert_eq!(acts, [format!("{expected:?}")], "{command:?}");
    }
    Ok(())
}

#[test]
fn only_the_list_reads() {
    assert_eq!(access("FLOW.WORKER_HEARTBEAT"), Access::Write);
    assert_eq!(access("FLOW.WORKER_LEAVE"), Access::Write);
    assert_eq!(access("FLOW.WORKERS"), Access::Read);
}
