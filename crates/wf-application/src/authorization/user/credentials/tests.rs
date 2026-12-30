//! What tells two users apart by how they sign in (ADR-064).

use crate::authorization::{Credential, Renewals, Rule, Session, SignedIn, User, Users};

fn user(rules: &[Rule]) -> Result<User, String> {
    let mut user = User::new();
    user.apply(rules)?;
    Ok(user)
}

fn hash(text: &str) -> Rule {
    Rule::Hash(text.to_owned())
}

fn renews(ttl_ms: u64, until_ms: u64) -> Rule {
    Rule::Renews(Renewals { ttl_ms, until_ms })
}

/// Users that sign in differently, each with one that signs in as it does.
fn users() -> Result<Vec<[User; 2]>, String> {
    let login = |rules: Vec<Rule>| {
        let mut all = vec![Rule::On, hash("a"), Rule::IssuedBy(b"scaler".to_vec())];
        all.extend(rules);
        user(&all)
    };
    Ok(vec![
        [user(&[])?, user(&[Rule::AllCommands])?],
        [user(&[Rule::On])?, User::default_user()],
        [
            user(&[Rule::On, hash("a")])?,
            user(&[Rule::On, hash("a"), Rule::AllKeys, Rule::Issue(true)])?,
        ],
        [
            user(&[Rule::On, hash("b")])?,
            user(&[Rule::On, hash("b"), Rule::AllChannels])?,
        ],
        [
            user(&[Rule::On, hash("a"), Rule::ExpireAt(5)])?,
            user(&[Rule::ExpireAt(5), hash("a"), Rule::On])?,
        ],
        [
            user(&[Rule::On, hash("a"), Rule::ExpireAt(6)])?,
            user(&[Rule::On, hash("a"), Rule::ExpireAt(6)])?,
        ],
        // A login that was renewed is the same.
        [
            login(vec![Rule::ExpireAt(5)])?,
            login(vec![Rule::ExpireAt(6)])?,
        ],
        [
            login(vec![Rule::Type(b"mail".to_vec())])?,
            login(vec![Rule::Type(b"mail".to_vec()), Rule::ExpireAt(6)])?,
        ],
        [
            login(vec![renews(1, 9)])?,
            login(vec![renews(1, 9), Rule::ExpireAt(6)])?,
        ],
        [
            login(vec![renews(1, 8)])?,
            login(vec![renews(1, 8), Rule::ExpireAt(6)])?,
        ],
    ])
}

#[test]
fn a_caller_holds_for_exactly_who_signs_in_as_it_did() -> Result<(), String> {
    let users = users()?;
    for (at, [then, _]) in users.iter().enumerate() {
        let caller = SignedIn::of(b"any", then);
        let told = SignedIn::told(b"any".to_vec(), caller.credentials().to_vec());
        assert_eq!(told, caller);
        for (other, pair) in users.iter().enumerate() {
            for now in pair {
                assert_eq!(then.same_credentials(now), at == other, "{at} {other}");
                assert_eq!(caller.holds(now), at == other, "{at} {other}");
            }
        }
    }
    Ok(())
}

/// Members of two releases compare these while a group is upgraded: another
/// digest here refuses callers who are signed in.
#[test]
fn the_digest_stays_as_it_is() -> Result<(), String> {
    let login = user(&[
        Rule::On,
        hash("a"),
        Rule::IssuedBy(b"scaler".to_vec()),
        Rule::Type(b"mail".to_vec()),
        renews(1, 9),
        Rule::ExpireAt(6),
    ])?;
    for (user, digest) in [
        (
            User::default_user(),
            "sha256$e0Xg_Fp5le9aOUovQCvtoZ5_I9OqmSeOS3UY9APSh8k",
        ),
        (
            user(&[Rule::On, hash("a"), Rule::ExpireAt(5)])?,
            "sha256$XuRXFTsGrtZWcgNpljo1vU6PmB58LjpQMPrfWltYmPs",
        ),
        (login, "sha256$O9314vXmH8KPwIJz6wf5s9MKFIs0R-ADcGUTlfhcwM8"),
    ] {
        let made = user.credentials().unwrap_or_default();
        assert_eq!(made, digest, "{}", user.describe(b"any"));
    }
    Ok(())
}

/// A session that ended, and what is no digest.
#[test]
fn a_caller_without_credentials_holds_for_no_one() {
    let none = SignedIn::told(b"default".to_vec(), Vec::new());
    assert_eq!(none.credentials(), b"");
    let odd = SignedIn::told(b"default".to_vec(), vec![0xFF]);
    for caller in [none, odd] {
        for user in [User::new(), User::default_user()] {
            assert!(!caller.holds(&user));
        }
    }
}

/// Not what its user is by now: a member that is behind finds out later.
#[test]
fn a_session_tells_how_its_user_signed_in() -> Result<(), String> {
    let users = Users::default();
    for open in [users.open(), Session::default()] {
        assert!(open.signed_in().holds(&User::default_user()));
    }
    let then = user(&[Rule::On, hash("a")])?;
    users.put(b"scaler", Some(then.clone()));
    let Credential::Hash(_, mut session) = users.credential(b"scaler", 1) else {
        return Err("the user has no password".to_owned());
    };
    let now = user(&[Rule::On, hash("b")])?;
    users.put(b"scaler", Some(now.clone()));
    assert_eq!(session.signed_in(), SignedIn::of(b"scaler", &then));
    assert!(!session.signed_in().holds(&now));
    // Once the session is told that it ended, it holds for no one.
    assert!(!users.current(&mut session));
    assert_eq!(session.signed_in().name(), b"scaler");
    assert!(!session.signed_in().holds(&then));
    Ok(())
}
