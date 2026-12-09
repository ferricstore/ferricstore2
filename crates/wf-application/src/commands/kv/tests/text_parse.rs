//! What `COMMAND_EXEC` text reads into: arguments of every term kind
//! Elixir's `native_arg` takes, and the commands named.

use super::super::text::{self, COMMANDS, is_kv};
use super::super::{Condition, KvCommand, SetExpiry, SetReply, When};
use super::{Answer, bin, refused};
use crate::commands::flow::Term;

#[test]
fn arguments_may_be_numbers_and_atoms() {
    let parsed = text::parse("SET", &[bin("k"), Term::Int(-5), bin("PX"), Term::Int(100)]);
    let Ok(KvCommand::Set(set)) = parsed else {
        return assert!(parsed.is_ok(), "{parsed:?}");
    };
    assert_eq!(set.value.bytes, b"-5");
    assert_eq!(set.expiry, SetExpiry::Set(When::After(100)));
    assert_eq!(set.condition, Condition::Always);
    assert_eq!(set.reply, SetReply::Text);
    let parsed = text::parse("APPEND", &[bin("k"), Term::Float(1.5)]);
    assert_eq!(
        parsed,
        Ok(KvCommand::Append {
            key: b"k".to_vec(),
            value: b"1.5".to_vec()
        })
    );
    let parsed = text::parse("APPEND", &[bin("k"), Term::Bool(true)]);
    assert!(matches!(parsed, Ok(KvCommand::Append { value, .. }) if value == b"true"));
    assert_eq!(
        Answer::from(text::parse("GET", &[Term::List(Vec::new())]).map(|_| Term::Nil)),
        refused("ERR native field args contains an unsupported value")
    );
}

#[test]
fn every_listed_command_is_read_and_others_are_refused() {
    for name in COMMANDS {
        assert!(is_kv(name), "{name}");
        let refusal = text::parse(name, &[]).err().map(|error| error.to_string());
        let arity = format!(
            "ERR wrong number of arguments for '{}' command",
            name.to_ascii_lowercase()
        );
        assert_eq!(refusal.as_deref(), Some(arity.as_str()), "{name}");
    }
    assert!(!is_kv("HSET"));
    assert_eq!(
        Answer::from(text::parse("HSET", &[bin("h")]).map(|_| Term::Nil)),
        refused("ERR command HSET is not supported by this server")
    );
}

#[test]
fn decr_by_negates_its_delta() {
    assert_eq!(
        text::parse("DECRBY", &[bin("k"), bin("7")]),
        Ok(KvCommand::IncrBy {
            key: b"k".to_vec(),
            delta: -7
        })
    );
    assert_eq!(
        text::parse("DECR", &[bin("k")]),
        Ok(KvCommand::IncrBy {
            key: b"k".to_vec(),
            delta: -1
        })
    );
}
