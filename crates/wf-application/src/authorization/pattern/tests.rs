//! Key patterns as Elixir's `Acl.Patterns` and `Acl.Rules` read them.

use super::super::{Refusal, Rule, User, parse_rule};
use super::{Grant, KeyPattern, KeyRules, decode};

type TestResult<T = ()> = Result<T, String>;

fn glob(text: &str) -> KeyPattern {
    KeyPattern::new(text.to_owned(), Grant::ReadWrite)
}

#[test]
fn a_glob_takes_keys_as_elixir_s_compiled_expression_does() {
    let cases: &[(&str, &[&str], &[&str])] = &[
        ("p:*", &["p:", "p:1", "p:1:2"], &["q:1", "xp:1", "p"]),
        ("*", &["", "anything", "*"], &[]),
        ("a?c", &["abc", "a-c"], &["ac", "abbc"]),
        ("a**b", &["ab", "axxb"], &["a"]),
        ("[ab]x", &["ax", "bx"], &["cx", "x"]),
        ("[^ab]x", &["cx"], &["ax", "bx"]),
        ("[a-c]1", &["a1", "b1", "c1"], &["d1"]),
        ("[a-]", &["a", "-"], &["b"]),
        // `\]` escapes the class's end, so the class never closes.
        ("[\\]]", &["[\\]]"], &["]"]),
        // An empty class is itself; an unclosed one is the rest as written.
        ("x[]", &["x[]"], &["x"]),
        ("x*[ab", &["x1[ab", "x[ab"], &["x1a"]),
        // A backslash is itself outside a class, as in Elixir's expression.
        ("a\\*", &["a\\", "a\\zz"], &["a*"]),
        // A range backwards does not compile: the glob is matched as written.
        ("[c-a]", &["[c-a]"], &["b"]),
        ("[^]", &["[^]"], &["x"]),
        // As a Redis glob, `*` takes a newline.
        ("p:*", &["p:a\nb"], &[]),
    ];
    for (text, taken, refused) in cases {
        let pattern = glob(text);
        for key in *taken {
            assert!(pattern.matches(key.as_bytes()), "{text} takes {key:?}");
        }
        for key in *refused {
            assert!(!pattern.matches(key.as_bytes()), "{text} refuses {key:?}");
        }
    }
}

#[test]
fn a_command_needs_a_pattern_granting_what_it_does_with_each_key() {
    let rules = KeyRules::Patterns(std::sync::Arc::new(vec![
        KeyPattern::new("p:*".to_owned(), Grant::ReadWrite),
        KeyPattern::new("r:*".to_owned(), Grant::Read),
        KeyPattern::new("w:*".to_owned(), Grant::Write),
    ]));
    let refused = |command: &str, keys: &[&[u8]]| rules.check(command, keys).is_err();
    assert!(!refused("FLOW.GET", &[b"p:1"]));
    assert!(!refused("FLOW.CREATE", &[b"p:1"]));
    assert!(!refused("FLOW.GET", &[b"r:1"]));
    assert!(refused("FLOW.CREATE", &[b"r:1"]));
    assert!(!refused("FLOW.CREATE", &[b"w:1"]));
    assert!(refused("FLOW.GET", &[b"w:1"]));
    // A command Elixir does not list reads and writes.
    assert!(refused("FLOW.QUERY.INDEXES", &[b"r:1"]));
    assert!(!refused("FLOW.QUERY.INDEXES", &[b"p:1"]));
    // Every key, and `*` only by a pattern taking it.
    assert!(refused("FLOW.CREATE_MANY", &[b"p:1", b"q:1"]));
    assert!(refused("FLOW.GET", &[b"*"]));
    assert!(!refused("FLOW.GET", &[]));
    assert_eq!(
        rules.check("FLOW.CREATE", &[b"q:1"]),
        Err(Refusal::NoPerm(
            "NOPERM this user has no permissions to access one of the keys mentioned in the command"
                .to_owned()
        ))
    );
    // A schedule whose target names no partition, as Elixir refuses it.
    assert_eq!(
        rules.check("FLOW.SCHEDULE.CREATE", &[b"p:s", b"*"]),
        Err(Refusal::NoPerm(
            "NOPERM generated schedule targets require an authorized partition_key for scoped users"
                .to_owned()
        ))
    );
    assert_eq!(KeyRules::All.check("FLOW.GET", &[b"*"]), Ok(()));
}

fn user(rules: &[&str]) -> TestResult<User> {
    let rules = rules
        .iter()
        .map(|rule| parse_rule(rule.as_bytes()))
        .collect::<Result<Vec<Rule>, _>>()?;
    let mut user = User::new();
    user.apply(&rules)?;
    Ok(user)
}

#[test]
fn key_rules_apply_in_order_as_elixir_s() -> TestResult {
    let keys = |rules: &[&str]| -> TestResult<String> { Ok(user(rules)?.key_rules().describe()) };
    assert_eq!(keys(&["~p:*", "%R~r:*", "%W~w:*"])?, "~p:* %R~r:* %W~w:*");
    assert_eq!(keys(&["~p:*", "allkeys"])?, "~*");
    assert_eq!(keys(&["~p:*", "resetkeys", "~q:*"])?, "~q:*");
    // A pattern after every key narrows to the pattern.
    assert_eq!(keys(&["allkeys", "~p:*"])?, "~p:*");
    let mut default = User::default_user();
    default.apply(&[parse_rule(b"~p:*")?])?;
    assert_eq!(default.key_rules().describe(), "~p:*");
    assert_eq!(keys(&[])?, "");
    Ok(())
}

#[test]
fn key_rules_keep_elixir_s_limits() -> TestResult {
    let long = format!("~{}", "a".repeat(4_097));
    assert_eq!(
        parse_rule(long.as_bytes()),
        Err("ERR ACL key pattern exceeds 4096 bytes".to_owned())
    );
    assert_eq!(
        parse_rule(b"~p:\xff"),
        Err("ERR ACL key pattern must be valid UTF-8".to_owned())
    );
    assert!(parse_rule(b"%X~p:*").is_err(), "only %R~ and %W~");
    assert!(
        parse_rule(b"&news").is_err(),
        "channel patterns stay refused"
    );
    let many: Vec<Rule> = (0..=4_096)
        .map(|at| parse_rule(format!("~k{at}").as_bytes()))
        .collect::<Result<_, _>>()?;
    let mut held = User::new();
    assert_eq!(
        held.apply(&many),
        Err("ERR ACL rules contain more than 4096 key patterns".to_owned())
    );
    Ok(())
}

#[test]
fn a_user_with_patterns_is_kept_and_read_back_whole() -> TestResult {
    let kept = user(&["on", "~p:*", "%R~with space", "%W~w:*", "+@flow"])?;
    let line = String::from_utf8(kept.encode()).map_err(|error| error.to_string())?;
    assert!(
        line.contains(" ~p:* key64:read:bd2l0aCBzcGFjZQ %W~w:* "),
        "{line}"
    );
    assert_eq!(User::decode(line.as_bytes())?, kept);
    assert_eq!(decode("key64:write:bdzoq"), Some(Ok("%W~w:*".to_owned())));
    assert!(matches!(decode("key64:other:bAA"), Some(Err(_))));
    assert_eq!(decode("~p:*"), None);
    Ok(())
}
