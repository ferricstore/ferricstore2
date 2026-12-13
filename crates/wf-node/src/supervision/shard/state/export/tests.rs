use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::{Exported, Part, ShardState};
use crate::supervision::shard::command::Logged;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn shard() -> Result<ShardState, Box<dyn std::error::Error>> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "wf-export-chunk-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

fn unpack_framed(mut rest: &[u8], parts: &mut Vec<Part>) -> bool {
    while let Some((head, tail)) = rest.split_first_chunk::<4>() {
        let Some((body, after)) = usize::try_from(u32::from_be_bytes(*head))
            .ok()
            .and_then(|n| tail.split_at_checked(n))
        else {
            return false;
        };
        parts.push(Part::Block(body.to_vec()));
        rest = after;
    }
    rest.is_empty()
}

#[test]
fn export_hot_chunks_batches_frames_identically_and_round_trips()
-> Result<(), Box<dyn std::error::Error>> {
    let mut live = shard()?;
    let part = Partition::Auto(1);
    let payload = vec![b'x'; 2048];
    for idx in 0_u32..350 {
        live.apply(&Logged::Create {
            now: u64::from(idx).saturating_add(1),
            partition: part.clone(),
            id: format!("flow-{idx:04}").into_bytes(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(payload.clone()),
            priority: 0,
        })?;
    }
    let (mut framed_chunks, mut parts) = (0_usize, Vec::new());
    live.export_to(1000, &mut |item| match item {
        Exported::Block(bytes) => {
            parts.push(Part::Block(bytes));
            true
        }
        Exported::Framed(bytes) => {
            framed_chunks = framed_chunks.saturating_add(1);
            unpack_framed(&bytes, &mut parts)
        }
        Exported::Part(_, reply) => reply.send(None).is_ok(),
        Exported::Reuse(_, reply) => reply.send(true).is_ok(),
    })
    .ok_or("export_to returned None")?;
    assert!((2..20).contains(&framed_chunks));
    parts.push(Part::Commit);
    let (mut restored, mut iter) = (shard()?, parts.into_iter());
    restored
        .install_from(&mut || iter.next())
        .ok_or("install_from")?;
    assert_eq!(restored.ready, live.ready);
    assert_eq!(restored.records.in_memory().count(), 350);
    Ok(())
}
