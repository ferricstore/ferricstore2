use super::base64url::{decode, encode};
use super::{Credential, KeyRules, Refusal, Rule, Session, User, Users, file, parse_rule};

const HASH: &str = "pbkdf2-sha256$100000$c2FsdA$ZGlnZXN0";
const OTHER: &str = "pbkdf2-sha256$100000$c2FsdA$b3RoZXI";

fn rules(texts: &[&str]) -> Result<Vec<Rule>, String> {
    texts
        .iter()
        .map(|text| parse_rule(text.as_bytes()))
        .collect()
}

/// A user made by `SETUSER` starts as Elixir's new user: off, no password,
/// no commands, no keys.
#[test]
fn a_new_user_may_run_nothing() {
    let user = User::new();
    assert!(!user.enabled());
    assert!(!user.allows("FLOW.CREATE"));
    assert_eq!(user.key_rules(), KeyRules::none());
    let default = User::default_user();
    assert!(default.enabled() && default.allows("FLOW.CREATE"));
    assert_eq!(default.key_rules(), KeyRules::All);
    assert!(default.password().is_none());
}

/// Rules apply in order, as Elixir's: categories and commands add and
/// take away, and denials hold under `+@all`.
#[test]
fn rules_grant_and_deny_by_category_and_command() -> Result<(), String> {
    let mut user = User::new();
    user.apply(&rules(&[
        "on",
        &format!("#{HASH}"),
        "~*",
        "+@flow",
        "-flow.policy.set",
    ])?)?;
    assert!(user.enabled());
    assert_eq!(user.key_rules(), KeyRules::All);
    assert_eq!(user.password(), Some(HASH));
    assert!(user.allows("FLOW.CREATE") && user.allows("FLOW.QUERY"));
    assert!(!user.allows("FLOW.POLICY.SET"), "taken away by name");
    assert!(!user.allows("ACL.SETUSER"), "not in @flow");
    user.apply(&rules(&["+@all", "-@admin"])?)?;
    assert!(user.allows("FLOW.POLICY.SET"), "+@all clears the denials");
    assert!(!user.allows("ACL.SETUSER") && !user.allows("CLUSTER.PROMOTE"));
    assert!(user.allows("FLOW.CREATE"));
    user.apply(&rules(&["+acl|whoami", "nopass", "resetkeys", "off"])?)?;
    assert!(user.allows("ACL.WHOAMI"), "`|` names a subcommand");
    assert!(user.password().is_none() && !user.enabled());
    assert_eq!(user.key_rules(), KeyRules::none());
    user.apply(&rules(&["reset"])?)?;
    assert!(!user.allows("FLOW.CREATE"));
    Ok(())
}

/// What the node cannot enforce or does not know is refused, in Elixir's
/// words where it has them: a channel pattern but `*`, an unknown category
/// or command, a plaintext password that reached a shard unhashed.
#[test]
fn rules_the_node_cannot_keep_are_refused() {
    for (rule, refusal) in [
        (
            "&news",
            "ERR Error in ACL SETUSER modifier '&news': channel patterns other than '*' are not supported by this node",
        ),
        (
            "+@nosuch",
            "ERR Error in ACL SETUSER modifier '+@nosuch': Unknown command category 'nosuch'",
        ),
        (
            "+nosuch",
            "ERR Error in ACL SETUSER modifier '+nosuch': Unknown command 'nosuch'",
        ),
        (
            "#notahash",
            "ERR Error in ACL SETUSER modifier '#notahash': The password hash must be pbkdf2-sha256",
        ),
        (
            "bogus",
            "ERR Error in ACL SETUSER modifier 'bogus': Syntax error",
        ),
    ] {
        assert_eq!(
            parse_rule(rule.as_bytes()),
            Err(refusal.to_owned()),
            "{rule}"
        );
    }
    let mut user = User::new();
    let plaintext = parse_rule(b">secret");
    assert_eq!(plaintext, Ok(Rule::Password(b"secret".to_vec())));
    assert!(user.apply(&[Rule::Password(b"secret".to_vec())]).is_err());
}

/// A user is kept as its canonical rules, read back as the same user; the
/// same line answers `ACL LIST`, as Elixir's formatter writes it (an `ACL`
/// subcommand as `acl|whoami`).
#[test]
fn a_user_reads_back_from_its_rules() -> Result<(), String> {
    let mut user = User::new();
    user.apply(&rules(&[
        "on",
        &format!("#{HASH}"),
        "allkeys",
        "+@all",
        "-@dangerous",
        "expireat:4102444800000",
    ])?)?;
    let stored = user.encode();
    let read = User::decode(&stored)?;
    assert_eq!(read, user);
    let line = read.describe(b"alice");
    // Elixir's formatter's order: on or off, expiry, password, keys,
    // channels, commands.
    assert!(
        line.starts_with(&format!(
            "user alice on expireat:4102444800000 #{HASH} ~* resetchannels +@all "
        )),
        "{line}"
    );
    assert!(
        line.contains(" -cluster.promote ") && line.contains(" -flushall "),
        "{line}"
    );
    assert_eq!(
        User::decode(
            line.strip_prefix("user alice ")
                .unwrap_or_default()
                .as_bytes()
        )?,
        user
    );
    assert_eq!(
        User::decode(&User::default_user().encode())?,
        User::default_user()
    );
    let mut whoami = User::new();
    whoami.apply(&rules(&["+acl|whoami"])?)?;
    assert!(
        whoami.describe(b"w").ends_with(" +acl|whoami"),
        "{}",
        whoami.describe(b"w")
    );
    assert_eq!(User::decode(&whoami.encode())?, whoami);
    Ok(())
}

/// An expired user is off, as Elixir's `expireat:` makes it.
#[test]
fn an_expired_user_is_off() -> Result<(), String> {
    let mut user = User::new();
    user.apply(&rules(&["on", "nopass", "+@all", "expireat:1000"])?)?;
    assert!(user.active(999));
    assert!(!user.active(1000));
    user.apply(&rules(&["persist"])?)?;
    assert!(user.active(u64::MAX));
    Ok(())
}

/// The node-wide view: `default` is the default user until changed, and
/// connections opening must authenticate once an enabled user has a
/// password.
#[test]
fn the_view_asks_for_authentication_once_a_user_has_a_password() -> Result<(), String> {
    let users = Users::default();
    assert!(!users.open().auth_pending());
    assert_eq!(users.get(b"default"), Some(User::default_user()));
    assert_eq!(users.names(), [b"default".to_vec()]);
    let mut alice = User::new();
    alice.apply(&rules(&["on", &format!("#{HASH}"), "+@all", "~*"])?)?;
    users.put(b"alice", Some(alice.clone()));
    assert!(users.open().auth_pending());
    assert_eq!(users.get(b"alice"), Some(alice));
    alice_off(&users)?;
    assert!(!users.open().auth_pending(), "a disabled user asks nothing");
    users.put(b"alice", None);
    assert_eq!(users.get(b"alice"), None);
    Ok(())
}

fn alice_off(users: &Users) -> Result<(), String> {
    let mut alice = users.get(b"alice").ok_or("no alice")?;
    alice.apply(&[Rule::Off])?;
    users.put(b"alice", Some(alice));
    Ok(())
}

/// The session signing in as `name` makes, whatever its password.
fn signed_in(users: &Users, name: &[u8]) -> Result<Session, String> {
    match users.credential(name, 0) {
        Credential::Open(session) | Credential::Hash(_, session) => Ok(session),
        Credential::Refused => Err(format!("{} refused", String::from_utf8_lossy(name))),
    }
}

/// A user's `rules` applied to what it is.
fn change(users: &Users, name: &[u8], texts: &[&str]) -> Result<(), String> {
    let mut user = users.get(name).unwrap_or_default();
    user.apply(&rules(texts)?)?;
    users.put(name, Some(user));
    Ok(())
}

/// A command is checked as Elixir checks it: nothing to check without
/// users; `NOAUTH` before authentication when the connection opened after
/// a password; `NOPERM` for a user unknown, off, without the command, or
/// without the keys a Flow command touches.
#[test]
fn commands_are_checked_against_the_user() -> Result<(), String> {
    let users = Users::default();
    let early = users.open();
    assert_eq!(users.check(&early, "FLOW.CREATE", 0), Ok(()));
    change(
        &users,
        b"alice",
        &[
            "on",
            &format!("#{HASH}"),
            "+@flow",
            "-flow.policy.set",
            "~*",
        ],
    )?;
    assert_eq!(
        users.check(&users.open(), "FLOW.CREATE", 0),
        Err(Refusal::NoAuth)
    );
    assert_eq!(
        users.check(&early, "FLOW.CREATE", 0),
        Ok(()),
        "opened before"
    );
    let alice = signed_in(&users, b"alice")?;
    assert_eq!(users.check(&alice, "FLOW.CREATE", 0), Ok(()));
    assert_eq!(
        users.check(&alice, "FLOW.POLICY.SET", 0),
        Err(Refusal::NoPerm(
            "NOPERM this user has no permissions to run the 'flow.policy.set' command".to_owned()
        ))
    );
    assert_eq!(users.credential(b"bob", 0), Credential::Refused);
    change(&users, b"keyless", &["on", "nopass", "+@all"])?;
    let keyless = signed_in(&users, b"keyless")?;
    assert_eq!(users.check(&keyless, "CLUSTER.ROLE", 0), Ok(()));
    // Its keys are checked once the command is read: none.
    assert_eq!(users.check(&keyless, "FLOW.GET", 0), Ok(()));
    assert_eq!(
        users.key_rules(&keyless).check("FLOW.GET", &[b"p:1"]),
        Err(Refusal::NoPerm(
            "NOPERM this user has no permissions to access one of the keys mentioned in the command"
                .to_owned()
        ))
    );
    change(
        &users,
        b"gone",
        &["on", "nopass", "+@all", "~*", "expireat:10"],
    )?;
    let gone = signed_in(&users, b"gone")?;
    assert_eq!(
        users.check(&gone, "FLOW.GET", 10),
        Err(Refusal::NoPerm(
            "NOPERM user 'gone' is disabled or expired".to_owned()
        ))
    );
    assert_eq!(users.credential(b"gone", 10), Credential::Refused);
    Ok(())
}

/// A session holds while its user's credentials stay: a permission change
/// applies to its next command, while a new password, turning the user off
/// (even on again), a new expiry or removing it ends the session. A
/// snapshot install that leaves the credentials keeps the sessions.
#[test]
fn a_session_holds_while_its_user_s_credentials_stay() -> Result<(), String> {
    let users = Users::default();
    change(
        &users,
        b"alice",
        &["on", &format!("#{HASH}"), "+@all", "~*"],
    )?;
    let mut alice = signed_in(&users, b"alice")?;
    assert!(users.current(&mut alice));
    change(&users, b"alice", &["-flow.get"])?;
    assert!(users.current(&mut alice), "a permission change");
    assert!(users.check(&alice, "FLOW.GET", 0).is_err());
    let stored = users.get(b"alice").ok_or("no alice")?;
    users.replace([(b"alice".to_vec(), stored)]);
    assert!(users.current(&mut alice), "the same credentials installed");
    let other = format!("#{OTHER}");
    for texts in [&[other.as_str()][..], &["off", "on"], &["expireat:99"]] {
        let mut session = signed_in(&users, b"alice")?;
        for text in texts {
            change(&users, b"alice", &[text])?;
        }
        assert!(!users.current(&mut session), "{texts:?}");
        assert_eq!(users.check(&session, "PING", 0), Err(Refusal::NoAuth));
    }
    let mut session = signed_in(&users, b"alice")?;
    users.put(b"alice", None);
    assert!(!users.current(&mut session), "removed");
    // `default` changed the same way ends the sessions running as it.
    let mut anonymous = users.open();
    change(&users, b"default", &["-@admin"])?;
    assert!(users.current(&mut anonymous), "default's permissions");
    change(&users, b"default", &[&format!("#{OTHER}")])?;
    assert!(!users.current(&mut anonymous), "default's password");
    Ok(())
}

/// Signing in: a user without a password (`nopass`) takes any; an unknown,
/// off or expired user none.
#[test]
fn signing_in_takes_the_user_s_credential() -> Result<(), String> {
    let users = Users::default();
    assert!(matches!(
        users.credential(b"default", 0),
        Credential::Open(_)
    ));
    change(&users, b"alice", &["on", &format!("#{HASH}")])?;
    let Credential::Hash(hash, session) = users.credential(b"alice", 0) else {
        return Err("alice has a password".to_owned());
    };
    assert_eq!(hash, HASH);
    assert_eq!(session.user(), b"alice");
    assert!(!session.auth_pending());
    change(&users, b"alice", &["off"])?;
    assert_eq!(users.credential(b"alice", 0), Credential::Refused);
    assert_eq!(users.credential(b"nobody", 0), Credential::Refused);
    Ok(())
}

/// `acl.conf` as Elixir writes and reads it: a header of comments, then a
/// user a line as `ACL LIST` shows it, by name; a name that is not one
/// plain token is written `user64 b<base64url>`. It reads back as written.
#[test]
fn the_users_file_reads_back_as_written() -> Result<(), String> {
    let mut alice = User::new();
    alice.apply(&rules(&[
        "on",
        &format!("#{HASH}"),
        "+@flow",
        "-flow.policy.set",
        "~*",
    ])?)?;
    let mut spaced = User::new();
    spaced.apply(&rules(&["on", "nopass", "+@all", "~*", "expireat:99"])?)?;
    let users = vec![
        (b"alice".to_vec(), alice),
        (b"default".to_vec(), User::default_user()),
        (b"has space".to_vec(), spaced),
    ];
    let text = file::render(&users, "2026-12-04T00:00:00Z");
    assert!(
        text.starts_with(
            "# FerricStore ACL configuration\n# Generated by ACL SAVE at 2026-12-04T00:00:00Z\n"
        ),
        "{text}"
    );
    assert!(
        text.contains("\nuser default on nopass ~* &* +@all\n"),
        "{text}"
    );
    assert!(text.contains("\nuser64 baGFzIHNwYWNl on "), "{text}");
    assert_eq!(file::parse(&text)?, users);
    Ok(())
}

/// The view's users, `default` among them, by name.
#[test]
fn the_view_lists_every_user_with_default() -> Result<(), String> {
    let users = Users::default();
    change(&users, b"zed", &["on", "nopass"])?;
    let all = users.all();
    let names: Vec<&[u8]> = all.iter().map(|(name, _)| name.as_slice()).collect();
    assert_eq!(names, [&b"default"[..], b"zed"]);
    Ok(())
}

#[test]
fn base64url_reads_back_as_written() {
    for bytes in [
        &b""[..],
        b"f",
        b"fo",
        b"foo",
        b"foob",
        b"fooba",
        b"foobar",
        &[0xFB, 0xFF, 0xFE],
    ] {
        assert_eq!(decode(&encode(bytes)).as_deref(), Some(bytes));
    }
    assert_eq!(encode(&[0xFB, 0xFF]), "-_8");
}
