//! Temporary logins on shard 0 (ADR-062): how many there may be, how long
//! they last and are kept, and what another member makes of the changes.

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::authorization::issued::{Issue, MAX_LOGINS, MAX_OF_ISSUER};
    use wf_application::authorization::{Rule, User, Users, parse_rule, secret};
    use wf_application::commands::flow::Term;
    use wf_application::commands::flow::governance::Kind;
    use wf_application::commands::queue::ServiceError;
    use wf_consensus::group::{LOGINS, OLDEST};
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::ShardState;
    use super::super::{LoginChange, Revoked, UserChange};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::level::Active;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// A time ahead of every clock these tests run on, so that a login of
    /// then has not ended for the view, which reads the clock.
    const NOW: u64 = 4_000_000_000_000;
    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct Dir(PathBuf);

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// Shard 0 of a member, and what its connections see.
    struct Member {
        state: ShardState,
        users: Arc<Users>,
        _dir: Dir,
    }

    fn member() -> TestResult<Member> {
        let directory = std::env::temp_dir().join(format!(
            "wf-logins-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
        let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
        let users = Arc::new(Users::default());
        state.keep_users(Arc::clone(&users));
        Ok(Member {
            state,
            users,
            _dir: Dir(directory),
        })
    }

    impl Member {
        fn change(&mut self, change: UserChange) -> TestResult<(Term, Option<Logged>)> {
            let (reply, logged) = self.state.user_command(change);
            Ok((reply?, logged))
        }

        fn set(&mut self, name: &str, rules: &str) -> TestResult<Option<Logged>> {
            let rules: Vec<Rule> = rules
                .split(' ')
                .map(|rule| parse_rule(rule.as_bytes()))
                .collect::<Result<_, _>>()?;
            let change = UserChange::Set(name.as_bytes().to_vec(), rules);
            Ok(self.change(change)?.1)
        }

        fn login(
            &mut self,
            caller: &str,
            change: LoginChange,
            now_ms: u64,
        ) -> (Result<Term, ServiceError>, Option<Logged>) {
            self.state.user_command(UserChange::Login {
                caller: caller.as_bytes().to_vec(),
                change: Box::new(change),
                now_ms,
            })
        }

        fn issue(&mut self, caller: &str, name: &str) -> Result<Option<Logged>, String> {
            self.issue_at(caller, name, NOW)
        }

        fn issue_at(
            &mut self,
            caller: &str,
            name: &str,
            now_ms: u64,
        ) -> Result<Option<Logged>, String> {
            let words = ["TTL", "60", "~acme:*", "+ping"].map(|word| word.as_bytes().to_vec());
            let change = LoginChange::Issue {
                name: name.as_bytes().to_vec(),
                issue: Issue::read(&words)?,
                digest: secret::digest(b"random"),
            };
            let (reply, logged) = self.login(caller, change, now_ms);
            reply.map(|_| logged).map_err(|error| error.to_string())
        }

        fn stored(&self) -> Vec<Vec<u8>> {
            self.state
                .governance_records()
                .map(|(_, name, _)| name.to_vec())
                .collect()
        }
    }

    fn renew(name: &str, ttl_ms: u64) -> LoginChange {
        LoginChange::Renew {
            name: name.as_bytes().to_vec(),
            ttl_ms,
        }
    }

    #[test]
    fn a_login_is_renewed_until_it_ends_and_never_past_its_issuer() -> TestResult {
        let mut member = member()?;
        let until = NOW + 100_000;
        member.set("scaler", &format!("on nopass ~* +@all expireat:{until}"))?;
        member.issue("scaler", "m.1")?;
        let ends = |member: &Member| {
            member
                .users
                .get(b"m.1")
                .and_then(|user| user.expires_at_ms())
        };
        assert_eq!(ends(&member), Some(NOW + 60_000));
        let last = NOW + 59_999;
        member.login("scaler", renew("m.1", 60_000), last).0?;
        assert_eq!(ends(&member), Some(until), "as its issuer");
        // Once it ended, it is over.
        let (reply, logged) = member.login("default", renew("m.1", 60_000), until);
        assert!(reply.is_err() && logged.is_none());
        // Nor is a user renewed as a login is.
        for name in ["scaler", "default", "nobody"] {
            let (reply, _) = member.login("default", renew(name, 60_000), NOW);
            assert!(reply.is_err(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn a_name_that_is_taken_is_not_issued() -> TestResult {
        let mut member = member()?;
        member.set("taken", "on nopass ~* +@all")?;
        assert!(member.issue("default", "taken").is_err());
        member.issue("default", "m.1")?;
        assert!(member.issue("default", "m.1").is_err());
        Ok(())
    }

    /// Deleting the issuer deletes its logins, and logs them before it.
    #[test]
    fn an_issuer_goes_after_its_logins() -> TestResult {
        let mut member = member()?;
        member.set("scaler", "on nopass ~* +@all")?;
        member.issue("scaler", "m.1")?;
        member.issue("scaler", "z.1")?;
        member.issue("default", "other.1")?;
        let change = UserChange::Delete(b"scaler".to_vec());
        let Some(Logged::Group(changes)) = member.change(change)?.1 else {
            return Err("not one group".into());
        };
        let names: Vec<Vec<u8>> = changes
            .iter()
            .map(|change| match change {
                Logged::Governance { name, value, .. } if value.is_none() => name.clone(),
                _ => Vec::new(),
            })
            .collect();
        assert_eq!(
            names,
            [b"m.1".to_vec(), b"z.1".to_vec(), b"scaler".to_vec()]
        );
        assert_eq!(member.stored(), [b"other.1".to_vec()]);
        Ok(())
    }

    /// The sweep takes what ended a minute ago, so many at a time.
    #[test]
    fn logins_that_ended_are_swept_a_minute_later() -> TestResult {
        let mut member = member()?;
        for at in 0..300 {
            member.issue("default", &format!("m.{at:03}"))?;
        }
        let end = NOW + 60_000;
        let swept = |member: &mut Member, now_ms: u64| -> TestResult<(Term, bool)> {
            let (count, logged) = member.change(UserChange::Sweep { now_ms })?;
            Ok((count, logged.is_some()))
        };
        assert_eq!(swept(&mut member, end + 59_999)?, (Term::int(0), false));
        member
            .login("default", renew("m.007", 120_000), NOW + 1)
            .0?;
        assert_eq!(swept(&mut member, end + 60_000)?, (Term::int(256), true));
        assert_eq!(swept(&mut member, end + 60_000)?, (Term::int(43), true));
        assert_eq!(member.stored(), [b"m.007".to_vec()]);
        Ok(())
    }

    #[test]
    fn there_are_only_so_many_logins() -> TestResult {
        let mut member = member()?;
        for issuer in ["one", "two", "three"] {
            member.set(issuer, "on nopass ~* +ping +acl|issue")?;
        }
        for at in 0..MAX_OF_ISSUER {
            member.issue("one", &format!("one.{at}"))?;
        }
        assert!(member.issue("one", "one.more").is_err());
        for at in 0..(MAX_LOGINS - MAX_OF_ISSUER) {
            member.issue("two", &format!("two.{at}"))?;
        }
        assert!(member.issue("three", "three.1").is_err());
        // One that is revoked makes room.
        let revoke = LoginChange::Revoke(Revoked::Named(vec![b"one.5".to_vec()]));
        assert_eq!(member.login("one", revoke, NOW).0?, Term::int(1));
        member.issue("three", "three.1")?;
        let all = LoginChange::Revoke(Revoked::Of(b"two".to_vec()));
        let count = u64::try_from(MAX_LOGINS - MAX_OF_ISSUER)?;
        assert_eq!(member.login("two", all, NOW).0?, Term::int(count));
        Ok(())
    }

    /// Logins that ended make room for new ones before they are swept, and
    /// another member removes them with the log.
    #[test]
    fn logins_that_ended_make_room() -> TestResult {
        let (mut member, mut follower) = (member()?, member()?);
        let set = member.set("one", "on nopass ~* +ping +acl|issue")?;
        let mut logs = vec![set];
        for at in 0..MAX_OF_ISSUER {
            logs.push(member.issue("one", &format!("one.{at}"))?);
        }
        let ended = NOW + 60_000;
        assert!(member.issue_at("one", "early", ended - 1).is_err());
        logs.push(member.issue_at("one", "one.more", ended)?);
        for logged in logs.into_iter().flatten() {
            follower.state.apply(&logged)?;
        }
        assert_eq!(follower.stored(), member.stored());
        let (own, _) = member.users.issued_count(b"one");
        assert!(own < MAX_OF_ISSUER, "{own}");
        assert!(member.users.get(b"one.more").is_some());
        Ok(())
    }

    /// The change is logged in parts when it is large: a login goes before
    /// its issuer, so that no part leaves one to a later user of that name.
    #[test]
    fn a_load_removes_logins_before_their_issuers() -> TestResult {
        let mut member = member()?;
        for (issuer, login) in [("ann", "m.1"), ("zed", "a.1")] {
            member.set(issuer, "on nopass ~* +ping +acl|issue")?;
            member.issue(issuer, login)?;
        }
        let file = vec![(b"default".to_vec(), User::default_user())];
        let Some(Logged::Group(parts)) = member.change(UserChange::Load(file))?.1 else {
            return Err("not logged as one change".into());
        };
        let names: Vec<String> = parts
            .iter()
            .filter_map(|part| match part {
                Logged::Governance { name, .. } => Some(String::from_utf8_lossy(name).into()),
                _ => None,
            })
            .collect();
        assert_eq!(names, ["a.1", "m.1", "ann", "zed", "default"]);
        Ok(())
    }

    /// Another member that applies the log has the same users and logins, and
    /// so has one that starts from what is stored.
    #[test]
    fn a_follower_sees_the_same_logins() -> TestResult {
        let mut leader = member()?;
        let mut follower = member()?;
        let mut logs = vec![leader.set("scaler", "on nopass ~* +@all")?];
        logs.push(leader.issue("scaler", "m.1")?);
        logs.push(leader.issue("scaler", "m.2")?);
        logs.push(leader.login("scaler", renew("m.1", 600_000), NOW).1);
        let revoke = LoginChange::Revoke(Revoked::Named(vec![b"m.2".to_vec()]));
        logs.push(leader.login("scaler", revoke, NOW).1);
        for logged in logs.into_iter().flatten() {
            follower.state.apply(&logged)?;
        }
        for name in [b"scaler".as_slice(), b"m.1", b"m.2"] {
            assert_eq!(follower.users.get(name), leader.users.get(name));
        }
        assert!(follower.users.get(b"m.1").is_some());
        assert_eq!(follower.users.issued_count(b"scaler"), (1, 1));
        let again = Arc::new(Users::default());
        follower.state.keep_users(Arc::clone(&again));
        assert_eq!(again.get(b"m.1"), leader.users.get(b"m.1"));
        assert_eq!(again.names(), leader.users.names());
        Ok(())
    }

    /// A user of a later release this one cannot read has no rights here;
    /// `default` has none either, where it would be open to all if left out.
    #[test]
    fn a_user_that_cannot_be_read_has_no_rights() -> TestResult {
        let mut member = member()?;
        let unknown = b"on nopass ~* &* +@all +some|later".to_vec();
        for name in [b"default".as_slice(), b"ann"] {
            member
                .state
                .restore_governance(Kind::User.tag(), name, Some(unknown.clone()))?;
        }
        let again = Arc::new(Users::default());
        member.state.keep_users(Arc::clone(&again));
        for users in [&member.users, &again] {
            assert_eq!(users.get(b"ann"), None);
            assert_eq!(users.get(b"default"), Some(User::new()));
            assert!(users.check(&users.open(), "FLOW.GET", NOW).is_err());
        }
        Ok(())
    }

    /// A release before format level 4 cannot read a user who is named the
    /// right to issue, nor a login: it leaves them out, and a node all of
    /// whose users with a password are left out is open to all. So a group
    /// takes neither before every member reads them (ADR-047).
    #[test]
    fn a_group_takes_no_login_before_every_member_reads_it() -> TestResult {
        let mut member = member()?;
        member.state.share_level(Active::grouped());
        member.set("root", "on nopass ~* +@all")?;
        let told = |refused: String| {
            assert!(
                refused.contains("needs format level 4") && refused.contains("FINALIZE"),
                "{refused}"
            );
        };
        for rules in ["on nopass ~* +@worker +acl|issue", "-acl|issue"] {
            let asked = member
                .set("scaler", rules)
                .map_err(|error| error.to_string());
            told(asked.err().ok_or("taken")?);
        }
        told(member.issue("root", "m.1").err().ok_or("issued")?);
        let mut user = User::new();
        user.apply(&[Rule::Issue(true)])?;
        let load = UserChange::Load(vec![
            (b"default".to_vec(), User::default_user()),
            (b"scaler".to_vec(), user),
        ]);
        let asked = member.change(load).map_err(|error| error.to_string());
        told(asked.err().ok_or("loaded")?);
        assert_eq!(member.stored(), [b"root".to_vec()]);

        member.state.take_level(LOGINS)?;
        member.set("scaler", "on nopass ~* +ping +acl|issue")?;
        member.issue("scaler", "m.1")?;
        Ok(())
    }

    /// A node of its own takes them at once, and says so in its log before
    /// the first, so that an earlier release does not start on it.
    #[test]
    fn a_node_alone_says_the_level_before_its_first_login() -> TestResult {
        let mut member = member()?;
        member.set("ann", "on nopass ~* +@all")?;
        assert_eq!(member.state.take_level_note(), None);
        assert_eq!(member.state.stored_level(), OLDEST);
        member.issue("ann", "m.1")?;
        let note = member.state.take_level_note();
        assert_eq!(note, Some(Logged::Level(LOGINS)));
        assert_eq!(member.state.stored_level(), LOGINS);
        member.set("ann", "-acl|issue")?;
        assert_eq!(member.state.take_level_note(), None, "said once");

        // Its next snapshot says it too, whatever the log still has.
        let mut again = self::member()?;
        let records: Vec<(u8, Vec<u8>, Vec<u8>)> = member
            .state
            .governance_records()
            .map(|(kind, name, value)| (kind, name.to_vec(), value.to_vec()))
            .collect();
        again.state.users = None;
        for (kind, name, value) in records {
            again.state.restore_governance(kind, &name, Some(value))?;
        }
        again.state.keep_users(Arc::default());
        assert_eq!(again.state.stored_level(), LOGINS);
        Ok(())
    }
}
