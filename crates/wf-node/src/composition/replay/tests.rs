//! What replay holds in memory (ADR-054): finished Flows and big values go
//! to disk while the log is read, not after it.

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::flow::governance::Kind;
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::{Cut, Replay, shard_index};
    use crate::supervision::pressure::{Guard, Pressure};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::state::ShardState;
    use crate::supervision::shard::state::cold::pace::{COOL_EVERY, SETTLE_EVERY};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// Above the largest value a read returns inline (64 KiB).
    const VALUE: usize = 100_000;
    /// Several times what replay may hold.
    const FLOWS: usize = 600;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct Dir(PathBuf);

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// Two shards on one cold store, as a node opens them, whose big values
    /// would wait an hour in memory.
    fn shards() -> TestResult<(Vec<ShardState>, Dir)> {
        let directory = std::env::temp_dir().join(format!(
            "wf-replay-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
        let states = (0..2)
            .map(|_| {
                ShardState::new(
                    60_000,
                    (
                        Arc::clone(&store),
                        Arc::clone(&queue),
                        (16 * 1024, Duration::from_hours(1)),
                    ),
                )
            })
            .collect();
        Ok((states, Dir(directory)))
    }

    fn create(number: usize, state: &[u8]) -> TestResult<Vec<u8>> {
        Logged::Create {
            now: 1,
            partition: Partition::Auto(u8::try_from(number % 256)?),
            id: format!("f-{number}").into_bytes(),
            flow_type: b"jobs".to_vec(),
            state: state.to_vec(),
            run_at: None,
            payload: Some(vec![u8::try_from(number % 251)?; VALUE]),
            priority: 0,
        }
        .encode()
        .ok_or_else(|| "the change does not encode".into())
    }

    /// The most value bytes the shards hold at any point of a replay of
    /// [`FLOWS`] Flows created in `state`, on a node with `memory` bytes.
    fn most_held(state: &[u8], memory: Option<u64>) -> TestResult<usize> {
        let (mut states, _dir) = shards()?;
        let guard = Guard {
            memory,
            ..Guard::default()
        };
        let pressure = Arc::new(Pressure::new(&guard, 2));
        for state in &mut states {
            state.share_pressure(Arc::clone(&pressure));
        }
        let mut most = 0;
        let mut replay = Replay::new(&mut states, 2, None);
        for number in 0..FLOWS {
            replay
                .apply(&create(number, state)?)
                .map_err(|error| format!("{error:?}"))?;
            most = most.max(replay.states.iter().map(ShardState::payloads_held).sum());
        }
        replay.finish().map_err(|error| format!("{error:?}"))?;
        Ok(most)
    }

    #[test]
    fn replay_moves_finished_flows_to_disk_as_it_goes() -> TestResult {
        let most = most_held(b"completed", None)?;
        assert!(
            most <= COOL_EVERY + SETTLE_EVERY,
            "{most} bytes were in memory"
        );
        Ok(())
    }

    #[test]
    fn replay_moves_big_values_to_disk_as_it_goes() -> TestResult {
        let most = most_held(b"queued", None)?;
        assert!(
            most <= 2 * COOL_EVERY + SETTLE_EVERY,
            "{most} bytes were in memory"
        );
        Ok(())
    }

    /// On a small machine few bytes may be on their way to disk at once: the rest
    /// wait for those, and not in memory for the end of the log.
    #[test]
    fn replay_moves_big_values_to_disk_through_a_small_share() -> TestResult {
        let most = most_held(b"queued", Some(64 * 1024 * 1024))?;
        assert!(
            most <= 2 * COOL_EVERY + SETTLE_EVERY,
            "{most} bytes were in memory"
        );
        Ok(())
    }

    /// The record of this kind under `name` is now `value`.
    fn kept(kind: Kind, name: &str, value: &str) -> Logged {
        Logged::Governance {
            partition: Partition::parse(name.as_bytes()),
            kind: kind.tag(),
            name: name.as_bytes().to_vec(),
            value: Some(value.as_bytes().to_vec()),
        }
    }

    /// Users and packs are shard 0's, so its marker tells whether a snapshot has
    /// a change of one, not the marker of the shard the name hashes to.
    #[test]
    fn a_change_of_what_the_first_shard_keeps_is_replayed_after_its_marker() -> TestResult {
        let names = ["ann", "bob", "cy", "dee", "eve", "fay"];
        let elsewhere = |name: &&str| shard_index(&Partition::parse(name.as_bytes()), 2) == Some(1);
        assert!(names.iter().any(elsewhere), "no name of the second shard");
        for kind in [Kind::User, Kind::Pack] {
            let (mut states, _dir) = shards()?;
            let mut cut = Cut::new(7, 0, 2);
            let mut replay = Replay::new(&mut states, 2, Some(&mut cut));
            let mut apply = |change: Logged| -> TestResult {
                let record = change.encode().ok_or("the change does not encode")?;
                Ok(replay
                    .apply(&record)
                    .map_err(|error| format!("{error:?}"))?)
            };
            let marker = |shard| Logged::Marker { snapshot: 7, shard };
            for name in names {
                apply(kept(kind, name, "on nopass ~* +@all"))?;
            }
            apply(marker(0))?;
            apply(kept(kind, "ann", "on nopass ~* +ping"))?;
            let others = names.iter().skip(1);
            let off = others.map(|name| kept(kind, name, "off nopass ~* +ping"));
            apply(Logged::Group(off.collect()))?;
            apply(marker(1))?;
            let found: Vec<(String, String)> = states[0]
                .governance_records()
                .map(|(_, name, value)| (lossy(name), lossy(value)))
                .collect();
            let on = |name| ["off", "on"][usize::from(name == "ann")];
            let expected = names.iter().map(|name| {
                let value = format!("{} nopass ~* +ping", on(*name));
                ((*name).to_owned(), value)
            });
            let expected: Vec<(String, String)> = expected.collect();
            assert_eq!(found, expected, "{kind:?}");
        }
        Ok(())
    }

    fn lossy(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }
}
