#[cfg(test)]
pub(in super::super) mod suite {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore, Location};

    use super::super::{Exported, Part, ShardState};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::image::StubImage;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    pub(in super::super::super) fn shard() -> Result<ShardState, Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "wf-export-chunk-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        shard_in(&dir)
    }

    fn shard_in(dir: &std::path::Path) -> Result<ShardState, Box<dyn std::error::Error>> {
        let store = ColdStore::open(dir).map_err(|e| format!("{e:?}"))?;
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

    /// How many framed chunks `live` exports, and all it does as the parts of
    /// a store that keeps none apart.
    fn chunks_of(live: &mut ShardState) -> Result<(usize, Vec<Part>), Box<dyn std::error::Error>> {
        let (mut chunks, mut parts) = (0_usize, Vec::new());
        live.export_to(1000, &mut |item| match item {
            Exported::Block(bytes) => {
                parts.push(Part::Block(bytes));
                true
            }
            Exported::Framed(bytes) => {
                chunks = chunks.saturating_add(1);
                unpack_framed(&bytes, &mut parts)
            }
            Exported::Part(bytes, reply) => {
                unpack_framed(&bytes, &mut parts) && reply.send(None).is_ok()
            }
            Exported::Reuse(_, reply) => reply.send(true).is_ok(),
        })
        .ok_or("export_to returned None")?;
        Ok((chunks, parts))
    }

    /// All of [`chunks_of`].
    pub(in super::super::super) fn parts_of(
        live: &mut ShardState,
    ) -> Result<Vec<Part>, Box<dyn std::error::Error>> {
        chunks_of(live).map(|(_, parts)| parts)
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
        let (framed_chunks, mut parts) = chunks_of(&mut live)?;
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

    pub(in super::super::super) fn stub_image(file: u64, offset: u64) -> StubImage {
        StubImage {
            partition: Partition::Auto(3),
            id: b"edge".to_vec(),
            location: Location {
                file,
                offset,
                length: 40,
            },
            flow_type: b"jobs".to_vec(),
            state: b"completed".to_vec(),
            updated_at: 5,
            priority: 0,
            removal: 100,
            history: 2,
            values: 1,
        }
    }

    /// A stub keeps its file and offset in 32 bits (ADR-026); a location
    /// beyond them is refused, never cut, and leaves nothing behind.
    #[test]
    fn a_location_past_u32_leaves_the_flow_in_memory() -> Result<(), Box<dyn std::error::Error>> {
        let max = u64::from(u32::MAX);
        let past = max.saturating_add(1);
        let mut state = shard()?;
        for (file, offset) in [(past, 0), (0, past), (past, past), (u64::MAX, u64::MAX)] {
            assert!(state.restore_stub(stub_image(file, offset)).is_none());
            assert_eq!(state.records.len(), 0);
            assert_eq!(state.removals.len(), 0);
            assert!(state.cold_store().held().is_empty());
            let location = Location {
                file,
                offset,
                length: 40,
            };
            let named = (&b"jobs"[..], &b"completed"[..]);
            assert!(
                state
                    .stub(location, named, (5, 9, 0, 100), (2, 1))
                    .is_none()
            );
        }
        let edge = Location {
            file: max,
            offset: max,
            length: 40,
        };
        let stub = state
            .stub(edge, (b"jobs", b"completed"), (5, 9, 0, 100), (2, 1))
            .ok_or("an edge location fits")?;
        assert_eq!((stub.location(), stub.file()), (edge, max));
        assert!(state.restore_stub(stub_image(max, max)).is_some());
        let restored: Vec<Location> = state.records.stubs().map(|(_, s)| s.location()).collect();
        assert_eq!(restored, vec![edge]);
        assert_eq!(state.removals.len(), 1);
        assert!(state.cold_store().held().contains(&max));
        Ok(())
    }

    /// A finished Flow whose image lands in a cold file with an id past 32
    /// bits cannot take a stub: it stays in memory, whole, rather than name
    /// the wrong file (ADR-026). The files of a store count up from its
    /// highest, so one file named past `u32::MAX` makes every new one so.
    #[test]
    fn a_finished_flow_in_a_file_past_u32_stays_in_memory() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = std::env::temp_dir().join(format!(
            "wf-export-past-u32-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir)?;
        let past = u64::from(u32::MAX).saturating_add(1);
        std::fs::File::create(dir.join(format!("{past:020}.cold")))?;
        let mut state = shard_in(&dir)?;
        state.apply(&Logged::Create {
            now: 10,
            partition: Partition::Auto(4),
            id: b"done".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"completed".to_vec(),
            run_at: None,
            payload: Some(vec![9; 256]),
            priority: 0,
        })?;
        state.cool();
        state.settle_cold(Duration::from_secs(5));
        assert_eq!(state.records.stubs().count(), 0);
        assert_eq!(state.records.in_memory().count(), 1);
        assert!(state.cold_store().held().is_empty());
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    fn collect_finished_locs(blocks: &[Part], locs: &mut Vec<wf_storage::cold::Location>) {
        for block in blocks {
            if let Part::Block(raw) = block
                && let Some((_, loc, _)) =
                    crate::supervision::shard::image::listed::decode_finished(raw)
            {
                locs.push(loc);
            }
        }
    }

    fn export_with_parts(
        live: &mut ShardState,
        now: u64,
    ) -> Option<(Vec<Part>, Vec<wf_storage::cold::Location>)> {
        let (mut parts, mut locs, mut next_id) = (Vec::new(), Vec::new(), 1_u64);
        live.export_to(now, &mut |item| match item {
            Exported::Block(bytes) => {
                parts.push(Part::Block(bytes));
                true
            }
            Exported::Framed(bytes) => unpack_framed(&bytes, &mut parts),
            Exported::Part(bytes, reply) => {
                let before = parts.len();
                let ok = unpack_framed(&bytes, &mut parts);
                collect_finished_locs(parts.get(before..).unwrap_or_default(), &mut locs);
                let id = next_id;
                next_id = next_id.saturating_add(1);
                ok && reply.send(Some(id)).is_ok()
            }
            Exported::Reuse(_, reply) => reply.send(true).is_ok(),
        })?;
        parts.push(Part::Commit);
        Some((parts, locs))
    }

    #[test]
    fn export_cold_stubs_sorts_by_file_offset_round_trips_and_forgets_parts_on_corrupt()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::fs::OpenOptions;
        use std::io::{Seek, SeekFrom, Write};

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "wf-export-cold-sort-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
        let mut live = ShardState::new(
            60_000,
            (Arc::clone(&store), queue, (16 * 1024, Duration::ZERO)),
        );
        live.list_stubs();
        let part = Partition::Auto(2);

        for idx in 0_u32..120 {
            live.apply(&Logged::Create {
                now: u64::from(idx).saturating_add(10),
                partition: part.clone(),
                id: format!("done-{idx:04}").into_bytes(),
                flow_type: b"jobs".to_vec(),
                state: b"completed".to_vec(),
                run_at: None,
                payload: Some(vec![u8::try_from(idx % 251)?; 256]),
                priority: 0,
            })?;
            if idx == 59 {
                live.cool();
                live.settle_cold(Duration::from_secs(5));
            }
        }
        live.cool();
        live.settle_cold(Duration::from_secs(5));
        assert_eq!(live.records.stubs().count(), 120);

        let (parts, emitted_locs) =
            export_with_parts(&mut live, 1_000).ok_or("export_to failed")?;
        assert_eq!(emitted_locs.len(), 120);
        assert!(emitted_locs.windows(2).all(|w| {
            matches!(w, [a, b] if (a.file, a.offset, a.length) <= (b.file, b.offset, b.length))
        }));

        let (mut restored, mut iter) = (shard()?, parts.into_iter());
        restored
            .install_from(&mut || iter.next())
            .ok_or("install_from failed")?;
        assert_eq!(restored.records.len(), 120);

        live.forget_parts();
        let victim = emitted_locs.first().copied().ok_or("missing loc")?;
        let cold_path = dir.join(format!("{:020}.cold", victim.file));
        let mut file = OpenOptions::new().write(true).open(&cold_path)?;
        file.seek(SeekFrom::Start(victim.offset.saturating_add(10)))?;
        file.write_all(&[0xFF])?;
        drop(file);
        assert!(export_with_parts(&mut live, 2_000).is_none());
        assert!(live.records.stubs().all(|(_, stub)| !stub.mark.listed()));
        Ok(())
    }
}
