//! A big value on its way to disk is placed only if the Flow still holds
//! exactly those bytes when the writer answers. A CRC32 of the bytes told
//! them apart before: a value changed meanwhile to other bytes of the same
//! length and CRC32 was placed, and the Flow read back the old bytes.

use wf_application::commands::queue::Partition;
use wf_domain::workflow::{FlowValue, Outcome, ValueSlot};
use wf_storage::cold::checksum;

use super::super::super::super::command::Logged;
use super::super::super::super::image::{self, Kept};
use super::super::super::{ShardState, flow_key};
use super::{BIG, SETTLE, TestResult, shard};

/// CRC-32 (IEEE, reflected), the checksum `checksum` computes.
fn table() -> [u32; 256] {
    let mut table = [0_u32; 256];
    for (entry, index) in table.iter_mut().zip(0_u32..) {
        let mut crc = index;
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
        }
        *entry = crc;
    }
    table
}

/// The CRC register after `data`, before the final inversion.
fn register(table: &[u32; 256], data: &[u8]) -> u32 {
    data.iter().fold(u32::MAX, |crc, byte| {
        let index = usize::from(u8::try_from((crc ^ u32::from(*byte)) & 0xFF).unwrap_or(0));
        table.get(index).copied().unwrap_or(0) ^ (crc >> 8)
    })
}

/// `bytes` with its first byte changed and its last four set so its
/// CRC32 is unchanged: other bytes, same length, same checksum.
fn collision(bytes: &[u8]) -> TestResult<Vec<u8>> {
    let table = table();
    let mut inverse = [0_u8; 256];
    for (index, entry) in (0_u8..=255).zip(table.iter()) {
        if let Some(slot) = inverse.get_mut(usize::try_from(entry >> 24)?) {
            *slot = index;
        }
    }
    let mut forged = bytes.to_vec();
    let first = forged.first_mut().ok_or("empty")?;
    *first ^= 0xFF;
    let cut = forged.len().checked_sub(4).ok_or("too short")?;
    let (head, tail) = forged.split_at_mut(cut);
    let before = register(&table, head);
    // Walk back from the register the old bytes end with, over four bytes.
    let mut wanted = !checksum(bytes);
    for _ in 0..4 {
        let top = inverse
            .get(usize::try_from(wanted >> 24)?)
            .copied()
            .ok_or("index")?;
        let entry = table.get(usize::from(top)).copied().ok_or("index")?;
        wanted = ((wanted ^ entry) << 8) | u32::from(top);
    }
    tail.copy_from_slice(&(wanted ^ before).to_le_bytes());
    Ok(forged)
}

/// A running Flow `id` with `payload`.
fn running(shard: &mut ShardState, partition: &Partition, id: &[u8], payload: &[u8]) -> TestResult {
    let create = Logged::Create {
        now: 1,
        partition: partition.clone(),
        id: id.to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: Some(payload.to_vec()),
        priority: 0,
    };
    if shard.apply(&create) != Ok(Outcome::Changed) {
        return Err("not created".into());
    }
    let claim = Logged::Claim {
        now: 2,
        partition: partition.clone(),
        id: id.to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"t".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    };
    if shard.apply(&claim) != Ok(Outcome::Changed) {
        return Err("not claimed".into());
    }
    Ok(())
}

#[test]
fn a_value_changed_on_its_way_to_disk_is_not_placed_even_with_its_old_checksum() -> TestResult {
    let mut shard = shard()?;
    let partition = Partition::parse(b"p");
    let old = b"payload:".repeat(BIG / 8 + 1);
    let new = collision(&old)?;
    assert!(new != old && new.len() == old.len() && checksum(&new) == checksum(&old));
    running(&mut shard, &partition, b"f", &old)?;
    // Another running Flow holds the new bytes; its record, logged as
    // Flow f's after-image, gives f the new payload.
    running(&mut shard, &partition, b"g", &new)?;
    let donor = shard
        .hot(&flow_key(partition.clone(), b"g".to_vec()))
        .ok_or("no Flow g")?;
    let image = image::encode_one(
        &partition,
        b"f",
        donor.priority,
        (&donor.record, donor.meta.as_deref(), None),
        Kept::Unlogged(shard.cold_store(), None),
    )
    .ok_or("not encoded")?;
    // f's old payload goes to the writer; f changes before the answer.
    shard.cool();
    let put = Logged::Put {
        partition: partition.clone(),
        image,
    };
    assert_eq!(shard.apply(&put), Ok(Outcome::Changed));
    shard.settle_cold(SETTLE);
    // Not placed: the old bytes went to disk, and f holds the new ones.
    let held = shard.current_value((&partition, b"f"), ValueSlot::Payload);
    assert!(
        matches!(&held, Some(FlowValue::Bytes(bytes)) if *bytes == new),
        "Flow f still holds the bytes it was given, not the old ones on disk: {}",
        match &held {
            Some(FlowValue::OnDisk(_)) => "on disk",
            Some(FlowValue::Bytes(_)) => "other bytes",
            _ => "none",
        }
    );
    Ok(())
}
