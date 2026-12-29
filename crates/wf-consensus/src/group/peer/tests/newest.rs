//! A member's newest snapshot, asked for by its leader.

use super::*;

/// A member answers a request for its newest snapshot with the snapshot,
/// its metadata and then its bytes, only when its last index lies past the
/// asker's own and at most what the asker applied; otherwise, and before
/// it has one, it answers that it has none.
#[test]
fn a_member_sends_its_newest_snapshot_only_between_the_bounds() -> TestResult {
    let root = Root::new();
    let fetched = store(&root, "fetched")?;
    let ample = Supplies::default();
    runtime()?.block_on(async {
        let served = served(&root).await?;
        let mut link = Link::to(Tcp, served.address.clone(), served.own, LIMIT);
        let mut held = Mirror::new();
        assert!(
            newest(&mut link, (0, 100), (&fetched, &ample), &mut held)
                .await?
                .is_none()
        );
        let index = served.snapshot().await?;
        let snapshot = newest(&mut link, (0, index), (&fetched, &ample), &mut held)
            .await?
            .ok_or("no snapshot")?;
        assert_eq!(
            snapshot.meta.last_log_id.map(|log_id| log_id.index),
            Some(index)
        );
        let mut source = snapshot.snapshot.open()?;
        assert_eq!(snapshot::read_head(&mut source)?, snapshot.meta);
        let mut rest = Vec::new();
        source.read_to_end(&mut rest)?;
        assert_eq!(rest, b"captured");
        assert!(
            newest(&mut link, (index, 100), (&fetched, &ample), &mut held)
                .await?
                .is_none()
        );
        assert!(
            newest(
                &mut link,
                (0, index.saturating_sub(1)),
                (&fetched, &ample),
                &mut held
            )
            .await?
            .is_none()
        );
        served.stop().await
    })
}

/// A leader asks a follower for its snapshots over one kept connection,
/// and minutes pass between two of them. A connection the follower closed
/// meanwhile is opened again, and the leader still holds the copies of the
/// follower's parts it named before: dropping them would send the whole
/// machine each time (ADR-023).
#[test]
fn a_kept_connection_idle_for_minutes_still_asks_with_the_parts_held() -> TestResult {
    let root = Root::new();
    let fetched = store(&root, "fetched")?;
    let ample = Supplies::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let served = served(&root).await?;
        let index = served.snapshot().await?;
        let mut link = Link::to(Tcp, served.address.clone(), served.own, LIMIT);
        let mut held = Mirror::new();
        newest(&mut link, (0, index), (&fetched, &ample), &mut held)
            .await?
            .ok_or("no snapshot")?;
        let parts = Mirror::from([(5, 9)]);
        held.clone_from(&parts);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(300)).await;
        tokio::time::resume();
        // What the server does about the time that passed.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let newer = newest(&mut link, (index, 100), (&fetched, &ample), &mut held).await?;
        assert!(newer.is_none());
        assert_eq!(held, parts);
        served.stop().await
    })
}

/// A snapshot the asker has no room for is not taken, and the connection its
/// bytes come on ends: the next request asks on a new one (ADR-060).
#[test]
fn a_snapshot_with_no_room_is_not_taken() -> TestResult {
    let root = Root::new();
    let fetched = store(&root, "fetched")?;
    let full = Supplies::of(Arc::new(super::left::Full));
    let ample = Supplies::default();
    runtime()?.block_on(async {
        let served = served(&root).await?;
        let index = served.snapshot().await?;
        let mut link = Link::to(Tcp, served.address.clone(), served.own, LIMIT);
        let mut held = Mirror::new();
        let none = newest(&mut link, (0, index), (&fetched, &full), &mut held).await;
        assert!(none.is_err_and(|error| error.to_string().contains("no room")));
        assert!(fetched.open(index).is_err(), "nothing was written");
        let taken = newest(&mut link, (0, index), (&fetched, &ample), &mut held).await?;
        assert!(taken.is_some());
        served.stop().await
    })
}
