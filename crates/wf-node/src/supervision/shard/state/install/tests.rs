//! What an install holds in memory (ADR-054): big values go to the shard's
//! cold files as they arrive.

#[cfg(test)]
mod suite {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::flow::value::ValuePut;
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::cold::pace::{COOL_EVERY, SETTLE_EVERY};
    use super::super::super::export::Exported;
    use super::super::{Part, ShardState};
    use crate::supervision::shard::command::Logged;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// Above the largest value a read returns inline (64 KiB).
    const VALUE: usize = 100_000;
    /// Several times what an install may hold.
    const FLOWS: usize = 600;
    /// The versions a Flow of [`replaced`] had of its value.
    const PUTS: usize = 100;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct Dir(PathBuf);

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// A shard whose big values would wait an hour in memory.
    fn shard() -> TestResult<(ShardState, Dir)> {
        let directory = std::env::temp_dir().join(format!(
            "wf-install-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
        let delay = Duration::from_hours(1);
        let state = ShardState::new(60_000, (store, queue, (16 * 1024, delay)));
        Ok((state, Dir(directory)))
    }

    /// The bytes of the files in `directory`.
    fn on_disk(directory: &Path) -> std::io::Result<usize> {
        let mut total = 0_u64;
        for file in std::fs::read_dir(directory)? {
            total = total.saturating_add(file?.metadata()?.len());
        }
        Ok(usize::try_from(total).unwrap_or(usize::MAX))
    }

    /// The blocks of a shard of [`FLOWS`] queued Flows with a big payload each.
    fn blocks() -> TestResult<Vec<Part>> {
        let (mut source, _dir) = shard()?;
        for number in 0..FLOWS {
            source.apply(&Logged::Create {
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
        exported(source)
    }

    /// The blocks of a shard of a few queued Flows with one small value each,
    /// put [`PUTS`] times: a Flow keeps the versions it replaced (ADR-016).
    fn replaced() -> TestResult<Vec<Part>> {
        let (mut source, _dir) = shard()?;
        let partition = Partition::Auto(1);
        for number in 0..FLOWS / 10 {
            let id = format!("f-{number}").into_bytes();
            source.apply(&Logged::Create {
                now: 1,
                partition: partition.clone(),
                id: id.clone(),
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: None,
                priority: 0,
            })?;
            for put in 0..PUTS {
                let put = ValuePut {
                    value: vec![u8::try_from(put)?; VALUE / 10],
                    partition_key: None,
                    named: Some((id.clone(), b"last".to_vec())),
                    override_value: true,
                    now_ms: Some(2),
                    ttl_ms: None,
                    shared_ref: None,
                    shared_owner: None,
                    reader: None,
                };
                source.value_put(2, &put, partition.clone()).0?;
            }
        }
        exported(source)
    }

    /// What `source` sends of itself.
    fn exported(mut source: ShardState) -> TestResult<Vec<Part>> {
        let mut parts = Vec::new();
        source
            .export_to(1, &mut |item| match item {
                Exported::Block(block) => {
                    parts.push(Part::Block(block));
                    true
                }
                Exported::Framed(mut framed) => {
                    while let Some(length) = framed.first_chunk::<4>() {
                        let length = u32::from_be_bytes(*length) as usize;
                        let rest = framed.split_off(4 + length);
                        parts.push(Part::Block(framed.split_off(4)));
                        framed = rest;
                    }
                    true
                }
                Exported::Part(..) | Exported::Reuse(..) => false,
            })
            .ok_or("the shard does not export")?;
        parts.push(Part::Commit);
        Ok(parts)
    }

    /// Installs `parts`: the bytes that came, and the most of them that were
    /// not on disk at a time.
    fn installed(parts: Vec<Part>) -> TestResult<(usize, usize)> {
        let mut parts = parts.into_iter();
        let (mut state, dir) = shard()?;
        let (mut taken, mut most) = (0, 0);
        state
            .install_from(&mut || {
                let part = parts.next()?;
                most = most.max(taken - on_disk(&dir.0).unwrap_or(0).min(taken));
                if let Part::Block(block) = &part {
                    taken += block.len();
                }
                Some(part)
            })
            .ok_or("the image does not install")?;
        Ok((taken, most))
    }

    #[test]
    fn an_install_moves_big_values_to_disk_as_they_arrive() -> TestResult {
        let (taken, most) = installed(blocks()?)?;
        assert!(taken >= FLOWS * VALUE);
        assert!(
            most <= 2 * COOL_EVERY + SETTLE_EVERY,
            "{most} bytes were in memory"
        );
        Ok(())
    }

    /// Only the next change of its Flow moved them: a member that was sent a
    /// snapshot held three times the memory of the one that took it.
    #[test]
    fn an_install_moves_the_versions_a_flow_replaced_to_disk_too() -> TestResult {
        let (taken, most) = installed(replaced()?)?;
        assert!(taken >= FLOWS / 10 * PUTS * VALUE / 10, "{taken}");
        assert!(
            most <= 2 * COOL_EVERY + SETTLE_EVERY,
            "{most} bytes of {taken} were in memory"
        );
        Ok(())
    }
}
