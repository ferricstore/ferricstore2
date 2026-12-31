//! What others do while a pack is written again: they read it, take a Flow of
//! it back, make another, erase too, or lead.

use wf_application::commands::queue::ServiceError;

use super::super::packs::group::Group;
use super::*;

type Asked<'a> = Box<dyn FnOnce() -> TestResult<Term> + Send + 'a>;

/// What `asked` answers whose next read of `store` waits until `then` is done.
fn held(store: &Store, asked: Asked<'_>, then: impl FnOnce() -> TestResult) -> TestResult<Term> {
    store.hold_next(true);
    std::thread::scope(|scope| {
        let asked = scope.spawn(|| asked().map_err(|error| error.to_string()));
        assert!(store.reads(1));
        let done = then().map_err(|error| error.to_string());
        store.hold_next(false);
        let answer = asked.join().map_err(|_| "it panicked")?;
        done?;
        Ok(answer?)
    })
}

/// Erases Flow `id`, which is in one pack.
fn out(node: &QueueNode, id: &str) -> TestResult {
    assert_eq!(erase(node, id, &[])??, erased(1, 1, Term::Nil));
    Ok(())
}

/// It read which pack has the Flow, or the list of packs, and that one is gone
/// when it wants more of it.
#[test]
fn who_reads_a_pack_finds_what_it_is_now() -> TestResult {
    let store = Arc::new(Store::default());
    let (path, node) = three("archive-erase-read", &store)?;
    let before = archived(&node, "b", &[])?;
    let read = held(&store, Box::new(|| archived(&node, "b", &[])), || {
        out(&node, "a")
    })?;
    assert_ne!(pack(&read), pack(&before));
    assert_eq!(fields(&read, &["archive"])?, fields(&before, &["archive"])?);
    let archive = field(&read, "archive");
    assert_eq!(field(&archive, "unreadable"), Term::List(Vec::new()));

    // It read nothing yet but which packs there are.
    drop(node);
    let node = at_once(&path, &store)?;
    let told = held(&store, Box::new(|| list(&node, &[])), || out(&node, "c"))?;
    assert_eq!(ids(&told)?, ["f", "e", "d", "b"]);
    // One that is nowhere is nowhere, and one that a rule deleted too.
    let nowhere = held(&store, Box::new(|| archived(&node, "none", &[])), || {
        out(&node, "e")
    });
    assert_eq!(nowhere.unwrap_or(Term::Nil), Term::Nil);
    Ok(())
}

/// The time is over when it finds that a rule deleted the index: the Flows of
/// that pack are there and nobody looked at them.
#[test]
fn time_that_is_over_is_never_told_as_done() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-late")?;
    let node = packed(&path, &store, &["a", "b"])?;
    // The filter is in memory from now on, and the index is not.
    assert_eq!(archived(&node, "none", &[])?, Term::Nil);
    store.turn(".fpi", |_| None);
    let answer = held(
        &store,
        Box::new(|| Ok(text(&says(erase(&node, "a", &[])?)))),
        || {
            std::thread::sleep(Duration::from_millis(20_100));
            Ok(())
        },
    );
    let said = "ERR not all is erased: there are packs it did not look into in 20 seconds; ask \
                again";
    assert_eq!(answer?, text(said));
    assert_eq!(erase(&node, "a", &[])??, erased(1, 1, Term::Nil));
    Ok(())
}

/// The shard asks whether the pack is still there: it would be back for good
/// otherwise, and nobody was told.
#[test]
fn a_flow_that_is_erased_does_not_come_back_meanwhile() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-restore")?;
    let node = packed(&path, &store, &["a", "b"])?;
    archived(&node, "a", &[])?;
    // The old pack can be read a while longer.
    store.keep(true);
    let stays = [("retention_ttl_ms", Term::Int(3_600_000))];
    let restored = held(
        &store,
        Box::new(|| {
            assert_eq!(restore(&node, "a", &stays)?, Err(ServiceError::Busy));
            Ok(Term::Nil)
        }),
        || {
            let said = says(erase(&node, "a", &[])?);
            assert!(said.contains("the store cannot be reached"), "{said}");
            Ok(())
        },
    )?;
    assert_eq!(restored, Term::Nil);
    assert!(!has(&node, "a")?);
    // The other is back from the pack as it is now.
    restore(&node, "b", &stays)??;
    assert_eq!(says(restore(&node, "a", &stays)?), "ERR flow not found");
    Ok(())
}

/// The pack that is being made has no part of a Flow that is being erased, or it
/// has it and is written again.
#[test]
fn the_archiver_and_an_erase_take_turns() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-turns")?;
    let node = packed(&path, &store, &["a", "b", "c"])?;
    store.hold(Some(".fpi"));
    finish(&node, "t", "a", 1)?;
    assert!(store.holds());
    std::thread::scope(|scope| -> TestResult {
        let asked = scope.spawn(|| erase(&node, "a", &[]).map_err(|error| error.to_string()));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!asked.is_finished());
        store.hold(None);
        let answer = asked.join().map_err(|_| "it panicked")??;
        assert_eq!(field(&answer?, "flows"), Term::Int(2));
        Ok(())
    })?;
    // It may be there still, if it went to disk while it was packed.
    until_gone(&node, "a")?;
    assert_eq!(archived(&node, "a", &[])?, Term::Nil);
    assert_eq!(store.names().len(), 2);

    // And the other way round.
    store.hold(Some(".fpi"));
    std::thread::scope(|scope| -> TestResult {
        let asked = scope.spawn(|| erase(&node, "b", &[]).map_err(|error| error.to_string()));
        assert!(store.holds());
        finish(&node, "t", "d", 1)?;
        std::thread::sleep(Duration::from_millis(100));
        let told = status(&node)?;
        let of = |what: &str| count(&told, "audit", what);
        assert_eq!((of("begun")?, of("waiting")?), (1, 1));
        store.hold(None);
        let answer = asked.join().map_err(|_| "it panicked")??;
        assert_eq!(answer?, erased(1, 1, Term::Nil));
        Ok(())
    })?;
    until_gone(&node, "d")?;
    let mut left = ids(&list(&node, &[])?)?;
    left.dedup();
    assert_eq!(left, ["d", "c"]);
    Ok(())
}

#[test]
fn two_do_not_erase_at_once() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-two")?;
    let node = packed(&path, &store, &["a", "b", "c"])?;
    store.hold(Some(".fpi"));
    std::thread::scope(|scope| -> TestResult {
        let asked = scope.spawn(|| erase(&node, "a", &[]).map_err(|error| error.to_string()));
        assert!(store.holds());
        assert_eq!(erase(&node, "b", &[])?, Err(ServiceError::Busy));
        store.hold(None);
        let answer = asked.join().map_err(|_| "it panicked")??;
        assert_eq!(answer?, erased(1, 1, Term::Nil));
        Ok(())
    })?;
    assert_eq!(erase(&node, "b", &[])??, erased(1, 1, Term::Nil));
    assert_eq!(ids(&list(&node, &[])?)?, ["c"]);
    Ok(())
}

#[test]
fn the_leader_erases_and_every_member_sees_it() -> TestResult {
    let mut group = Group::new("archive-erase-group")?;
    let (led, leader, client) = group.leader("probe-2")?;
    // While the first is packed the others go to disk, and then into one pack.
    client.hold(Some(".fpk"));
    finish(leader, "t", "first", 1)?;
    assert!(client.holds());
    for id in ["a", "b", "c"] {
        finish(leader, "t", id, 1)?;
    }
    until_on_disk(leader, 4)?;
    client.hold(None);
    until_packed(leader, "audit", 4)?;
    for (id, node) in &group.nodes {
        assert_eq!(field(&archived(node, "b", &[])?, "id"), text("b"));
        if *id == led {
            continue;
        }
        assert_eq!(erase(node, "a", &[])?, Err(ServiceError::Reroute));
        // A member that is about to read the pack that is written again.
        let own = group.clients.get(id).ok_or("no client")?;
        let of = if group.nodes.keys().find(|other| **other != led) == Some(id) {
            "a"
        } else {
            "none"
        };
        let read = held(own, Box::new(|| archived(node, "b", &[])), || {
            erase(leader, of, &[])??;
            Ok(())
        })?;
        assert_eq!(field(&read, "id"), text("b"));
    }
    for (id, node) in &group.nodes {
        assert_eq!(archived(node, "a", &[])?, Term::Nil, "member {id}");
        assert_eq!(
            field(&archived(node, "b", &[])?, "id"),
            text("b"),
            "member {id}"
        );
    }

    // It ends in the middle of the next one.
    client.hold(Some(".fpi"));
    let node = group.nodes.remove(&led).ok_or("no leader")?;
    let client = Arc::clone(group.clients.get(&led).ok_or("no client")?);
    std::thread::scope(|scope| -> TestResult {
        let asked = scope.spawn(|| erase(&node, "b", &[]).map_err(|error| error.to_string()));
        assert!(client.holds());
        node.hand_over(Duration::from_secs(10))
            .ok_or("nobody leads")?;
        client.hold(None);
        let answer = asked.join().map_err(|_| "it panicked")??;
        assert!(answer.is_err(), "{answer:?}");
        Ok(())
    })?;
    drop(node);
    let (_, leader, _) = group.leader("probe-3")?;
    assert_eq!(field(&archived(leader, "b", &[])?, "id"), text("b"));
    until(leader, |told| Ok(count(told, "audit", "begun")? == 0))?;
    assert_eq!(erase(leader, "b", &[])??, erased(1, 1, Term::Nil));
    for (id, node) in &group.nodes {
        assert_eq!(archived(node, "b", &[])?, Term::Nil, "member {id}");
        assert_eq!(
            field(&archived(node, "c", &[])?, "id"),
            text("c"),
            "member {id}"
        );
    }
    Ok(())
}

/// What a member misses may be in a pack that it does not know yet. One that
/// cannot ask the others does not say that the Flow is nowhere.
#[test]
fn a_member_on_its_own_does_not_say_that_there_is_none() -> TestResult {
    let mut group = Group::new("archive-erase-alone")?;
    let (led, leader, _) = group.leader("probe-2")?;
    finish(leader, "t", "a", 1)?;
    until_packed(leader, "audit", 1)?;
    let id = group.nodes.keys().copied().find(|id| *id != led);
    let id = id.ok_or("no member")?;
    let node = group.nodes.remove(&id).ok_or("no node")?;
    let own = Arc::clone(group.clients.get(&id).ok_or("no client")?);
    assert_eq!(field(&archived(&node, "a", &[])?, "id"), text("a"));
    let read = held(&own, Box::new(|| archived(&node, "a", &[])), || {
        group.nodes.clear();
        group.bucket.turn("", |_| None);
        Ok(())
    });
    assert!(read.is_err(), "{read:?}");
    Ok(())
}

/// Without the others a leader does not know what they did since: they may have
/// another, which packed the Flow. So it does not say that nothing is left, also
/// when it lost them while it looked, nor what waits or what is nowhere.
#[test]
fn a_leader_without_its_group_does_not_say_that_all_is_erased() -> TestResult {
    let mut group = Group::new("archive-erase-cut-off")?;
    let (led, leader, _) = group.leader("probe-2")?;
    finish(leader, "t", "a", 1)?;
    until_packed(leader, "audit", 1)?;
    let node = group.nodes.remove(&led).ok_or("no leader")?;
    let own = Arc::clone(group.clients.get(&led).ok_or("no client")?);
    let nothing = || erase(&node, "none", &[]);
    let asked = held(&own, Box::new(|| Ok(nothing()??)), || {
        group.nodes.clear();
        Ok(())
    });
    assert!(asked.is_err(), "{asked:?}");
    let of = [("id", text("none")), ("partition_key", text("p"))];
    let asked: [(&str, &[_]); 3] = [
        ("FLOW.ARCHIVE.ERASE", &of),
        ("FLOW.ARCHIVE.RESTORE", &of),
        ("FLOW.ARCHIVE.STATUS", &[]),
    ];
    // At once: each waits for the others for a while.
    std::thread::scope(|scope| {
        let node = &node;
        let asked = asked.map(|(name, options)| {
            let answer = move || run(node, name, options).map_err(|error| error.to_string());
            (name, scope.spawn(answer))
        });
        for (name, answer) in asked {
            let answer = answer.join().map_err(|_| "it panicked")??;
            assert_eq!(answer, Err(ServiceError::Reroute), "{name}");
        }
        Ok(())
    })
}
