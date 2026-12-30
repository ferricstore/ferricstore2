//! A command on the temporary logins and its answer between members
//! (ADR-064).

use wf_application::authorization::User;
use wf_application::commands::flow::term::map;

use super::*;

fn asked(command: Command, words: &[&str]) -> Asked {
    Asked {
        caller: SignedIn::of(b"scaler", &User::default_user()),
        command,
        words: words.iter().map(|word| word.as_bytes().to_vec()).collect(),
    }
}

#[test]
fn a_command_reads_back_as_it_was_passed_on() {
    let commands = [
        asked(
            Command::Issue,
            &["mailer.x", "digest", "TTL", "60", "~acme:*", "+@worker"],
        ),
        asked(Command::Renew, &["mailer.x", "ttl", "60"]),
        asked(Command::Revoke, &["ALL", "BY", ""]),
        asked(Command::Revoke, &[]),
    ];
    for command in commands {
        let question = command.encode().unwrap_or_default();
        assert_eq!(Asked::decode(&question), Some(command));
    }
}

/// A later release may pass on what this one does not know.
#[test]
fn a_command_it_does_not_know_is_not_read() {
    let encode = |words: Vec<Term>| {
        let mut out = Vec::new();
        let _fits = Term::List(words).encode(&mut out);
        out
    };
    let word = Term::text;
    let known = encode(vec![word("scaler"), word("digest"), word("RENEW")]);
    assert!(Asked::decode(&known).is_some());
    for question in [
        encode(vec![word("scaler"), word("digest"), word("EXTEND")]),
        encode(vec![
            word("scaler"),
            word("digest"),
            word("RENEW"),
            Term::Nil,
        ]),
        encode(vec![word("scaler"), word("digest")]),
        [known.as_slice(), &[0]].concat(),
        Vec::new(),
    ] {
        assert_eq!(Asked::decode(&question), None);
    }
}

#[test]
fn words_that_are_not_the_command_s_are_told_its_form() {
    for (command, words, form) in [
        (
            Command::Renew,
            vec!["mailer.x"],
            "ERR use ACL RENEW <username> TTL <seconds>",
        ),
        (Command::Revoke, vec![], "ERR use ACL REVOKE <username>..."),
        (
            Command::Revoke,
            vec!["ALL", "scaler"],
            "ERR use ACL REVOKE <username>...",
        ),
    ] {
        let refused = asked(command, &words).change().err();
        let told = refused.map(|error| error.to_string()).unwrap_or_default();
        assert!(told.starts_with(form), "{told}");
    }
}

/// A client is told what the member that leads decided, in its words.
#[test]
fn an_outcome_reads_back_as_the_leader_told_it() {
    let login = map(vec![
        ("username", Term::text("mailer.x")),
        ("expires_at_ms", Term::int(1)),
        ("max_expires_at_ms", Term::Nil),
    ]);
    for told in [
        Ok(login),
        Ok(Term::int(3)),
        Err(ServiceError::rejected("ERR no temporary login".to_owned())),
        Err(ServiceError::NoPerm("NOPERM no".to_owned())),
        Err(ServiceError::NoAuth("NOAUTH changed".to_owned())),
        Err(ServiceError::Busy),
        Err(ServiceError::Unavailable),
        Err(ServiceError::Reroute),
    ] {
        assert_eq!(outcome(&encoded(&told)), told);
    }
    for unread in [vec![], vec![0], vec![9, 0], vec![0, 0, 0]] {
        assert_eq!(outcome(&unread), Err(ServiceError::Unavailable));
    }
}
