//! What a command tells of the Flows it acts on (ADR-062).

use super::super::Refusal;
use super::super::compiled::CompiledUser;
use super::super::{Rule, User, categories, rules};
use super::{Acts, ActsEmit, KeyEmit, TELL_TYPES, Touched, tells_types, under};

/// A request that touches these keys and no Flow of a type.
pub(in super::super) struct Keys<'a>(pub(in super::super) &'a [&'a [u8]]);

impl Touched for Keys<'_> {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        self.0.iter().try_for_each(|key| emit(key))
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        emit(Acts::Freely)
    }
}

struct Request(&'static [Acts<'static>]);

impl Touched for Request {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        emit(b"acme:1")
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        self.0.iter().try_for_each(|acts| emit(*acts))
    }
}

fn login(types: &[&str]) -> Result<CompiledUser, String> {
    let mut user = User::new();
    user.apply(&[Rule::AllKeys, Rule::AddCategory("FLOW")])?;
    let types: Vec<Vec<u8>> = types.iter().map(|name| name.as_bytes().to_vec()).collect();
    Ok(CompiledUser::new(
        1,
        1,
        user.issued(b"a", &types, String::new(), (9, None)),
    ))
}

#[test]
fn a_login_of_some_types_acts_on_these_or_under_a_lease() -> Result<(), String> {
    let mail = login(&["mail", "sms"])?;
    let every = login(&[])?;
    for (acts, may) in [
        (&[Acts::OnType(b"mail")][..], true),
        (&[Acts::OnType(b"sms"), Acts::UnderLease][..], true),
        (&[Acts::UnderLease][..], true),
        (&[Acts::OnType(b"pay")][..], false),
        (&[Acts::OnType(b"MAIL")][..], false),
        (&[Acts::OnType(b"")][..], false),
        // One item of a batch is enough.
        (&[Acts::OnType(b"mail"), Acts::OnType(b"pay")][..], false),
        (&[Acts::UnderLease, Acts::Freely][..], false),
        (&[Acts::Freely][..], false),
    ] {
        let asked = mail.check_touched("FLOW.CREATE_MANY", &Request(acts));
        assert_eq!(asked.is_ok(), may, "{acts:?}");
        assert_eq!(
            every.check_touched("FLOW.CREATE_MANY", &Request(acts)),
            Ok(()),
            "{acts:?}"
        );
    }
    Ok(())
}

/// A lease that is not there is no lease.
#[test]
fn an_empty_lease_token_is_none() {
    assert_eq!(under(Some(b"token")), Acts::UnderLease);
    assert_eq!(under(Some(b"")), Acts::Freely);
    assert_eq!(under(None), Acts::Freely);
}

/// The list is of commands there are, and a Flow command that is not in it is
/// refused.
#[test]
fn a_flow_command_that_tells_no_type_is_not_for_a_login_of_some() {
    let known = rules::all_commands();
    for command in TELL_TYPES {
        assert!(
            known.contains(command)
                || command.starts_with("FLOW.RELEASE")
                || command.starts_with("FLOW.WORKER")
                || command.starts_with("FLOW.ARCHIVE"),
            "{command}"
        );
    }
    for command in [
        "FLOW.HISTORY",
        "FLOW.QUERY",
        "FLOW.REWIND",
        "FLOW.SIGNAL",
        "FLOW.NEW",
    ] {
        assert!(!tells_types(command), "{command}");
    }
    assert!(tells_types("HELLO") && tells_types("PING"));
    for command in categories::WORKER.1.split_ascii_whitespace() {
        assert!(known.contains(command), "{command}");
    }
}
