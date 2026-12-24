use std::collections::BTreeMap;

use super::super::options;
use super::{Guard, KeepFree, Machine, guard};

const MIB: u64 = 1024 * 1024;

fn given(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let named = [("FERRICSTORE_DATA_DIR", "/tmp/unused")];
    let pairs = named.iter().chain(pairs);
    pairs
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn machine(memory: u64) -> Machine {
    Machine {
        cpus: Some(4),
        memory: Some(memory),
    }
}

#[test]
fn a_node_stays_within_what_its_machine_gives_unless_told() -> Result<(), String> {
    let machine = machine(1_000);
    let (memory, disk) = ("FERRICSTORE_MAX_MEMORY", "FERRICSTORE_MIN_FREE_DISK");
    for (value, held, kept) in [
        ("auto", Some(1_000), KeepFree::AsNeeded),
        ("", Some(1_000), KeepFree::AsNeeded),
        (" 700 ", Some(700), KeepFree::Bytes(700)),
        ("0", None, KeepFree::Nothing),
        // As Elixir's node reads it.
        ("-1", None, KeepFree::Nothing),
    ] {
        let read = guard(&given(&[(memory, value), (disk, value)]), machine)?;
        let expected = Guard {
            memory: held,
            disk: kept,
        };
        assert_eq!(read, expected, "{value:?}");
    }
    let unasked = Guard {
        memory: Some(1_000),
        disk: KeepFree::AsNeeded,
    };
    assert_eq!(guard(&given(&[]), machine)?, unasked);
    // A system that does not tell.
    assert_eq!(guard(&given(&[]), Machine::default())?.memory, None);
    for refused in ["2gb", "much", "1.5"] {
        assert_eq!(
            guard(&given(&[(memory, refused)]), machine),
            Err(format!(
                "{memory} needs a number of bytes, auto or 0, not {refused:?}"
            ))
        );
    }
    Ok(())
}

#[test]
fn queues_and_buffers_take_a_part_of_a_small_machine() -> Result<(), String> {
    let shares = |pairs: &[(&str, &str)], machine| {
        let read = options(&given(pairs), machine)?;
        let (guards, _) = read.limits;
        Ok::<_, String>((
            u64::from(guards.node_inbound_bytes) / MIB,
            guards.node_outbound_bytes / MIB,
            read.config.log.max_queued_bytes as u64 / MIB,
        ))
    };
    assert_eq!(shares(&[], Machine::default())?, (256, 512, 64));
    assert_eq!(shares(&[], machine(64 * 1024 * MIB))?, (256, 512, 64));
    assert_eq!(shares(&[], machine(1024 * MIB))?, (64, 256, 64));
    assert_eq!(shares(&[], machine(512 * MIB))?, (32, 128, 32));
    assert_eq!(shares(&[], machine(128 * MIB))?, (8, 128, 8));
    // The setting says what the machine has, and a buffer's own setting
    // what the buffer takes.
    let told = [("FERRICSTORE_MAX_MEMORY", "536870912")];
    assert_eq!(shares(&told, machine(64 * 1024 * MIB))?, (32, 128, 32));
    let own = [(
        "FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES",
        "104857600",
    )];
    assert_eq!(shares(&own, machine(512 * MIB))?, (100, 128, 32));
    Ok(())
}
