use super::*;

fn verify_glob(glob: &str, keys: &[&str]) -> Result<(), String> {
    let matcher = Matcher::compile(glob.as_bytes());
    let pieces = compile_pieces(glob.as_bytes());
    for key in keys {
        let expected = pieces.as_ref().map_or_else(
            || key.as_bytes() == glob.as_bytes(),
            |p| takes_all(p, key.as_bytes()),
        );
        if matcher.matches(key.as_bytes()) != expected {
            return Err(format!(
                "mismatch for glob={glob:?} key={key:?}: matcher={matcher:?}"
            ));
        }
    }
    Ok(())
}

#[test]
fn fast_matcher_matches_general_glob_walker_on_all_shapes() -> Result<(), String> {
    let globs = [
        "*",
        "***",
        "",
        "exact",
        "tenant:*",
        "*:prod",
        "tenant:*:prod",
        "tenant:*:mid:*",
        "a?c",
        "a[0-9]b",
        "a[^0-9]b",
        "a[z-a]b",
        "unclosed[abc",
        "empty[]class",
        "ab*ab",
    ];
    let keys = [
        "",
        "*",
        "exact",
        "exact1",
        "tenant:",
        "tenant:acme",
        "tenant:acme:prod",
        "tenant::prod",
        "tenant:a:mid:z",
        ":prod",
        "prod",
        "abc",
        "a5b",
        "azb",
        "a[z-a]b",
        "unclosed[abc",
        "empty[]class",
        "ab",
        "abab",
        "abxab",
    ];
    for glob in globs {
        verify_glob(glob, &keys)?;
    }
    Ok(())
}

/// Every glob of up to `most` of these pieces.
fn globs(most: usize) -> Vec<String> {
    let mut all = vec![String::new()];
    let mut last = all.clone();
    for _ in 0..most {
        last = last
            .iter()
            .flat_map(|glob| {
                ["a", "b", "*", "?", "[ab]", "[^a]"].map(|piece| format!("{glob}{piece}"))
            })
            .collect();
        all.extend(last.iter().cloned());
    }
    all
}

/// Whether `inner` lies within `outer`, with nothing else to compare.
fn within(inner: &str, outer: &str) -> bool {
    Inner::of(inner.as_bytes()).within(&Matcher::compile(outer.as_bytes()), &mut Work::of_a_login())
}

/// Which of `keys` a glob takes, a bit each.
fn taken(glob: &str, keys: &[Vec<u8>]) -> Vec<bool> {
    let matcher = Matcher::compile(glob.as_bytes());
    keys.iter().map(|key| matcher.matches(key)).collect()
}

/// A temporary login's keys lie within its issuer's (ADR-062). Each pair
/// of short globs against every short key: `within` never says yes where
/// some key is taken by the inner one only.
#[test]
fn a_glob_within_another_takes_no_key_the_other_does_not() -> Result<(), String> {
    let mut keys = vec![Vec::new()];
    let mut last = keys.clone();
    for _ in 0..5 {
        last = last
            .iter()
            .flat_map(|key: &Vec<u8>| b"abc".map(|byte| [key.as_slice(), &[byte]].concat()))
            .collect();
        keys.extend(last.iter().cloned());
    }
    let all: Vec<_> = globs(3)
        .into_iter()
        .map(|glob| (taken(&glob, &keys), glob))
        .collect();
    let (mut yes, mut missed) = (0_u32, 0_u32);
    let pairs = all
        .iter()
        .flat_map(|inner| all.iter().map(move |outer| (inner, outer)));
    for ((inner_takes, inner), (outer_takes, outer)) in pairs {
        let mut both = inner_takes.iter().zip(outer_takes);
        let subset = both.all(|(inner, outer)| *outer || !*inner);
        match (within(inner, outer), subset) {
            (true, false) => return Err(format!("{inner:?} is not within {outer:?}")),
            (true, true) => yes = yes.saturating_add(1),
            (false, true) => missed = missed.saturating_add(1),
            (false, false) => {}
        }
    }
    // It is of use too: few pairs that do lie within are not seen to.
    if yes < 5_000 || missed.saturating_mul(4) > yes {
        return Err(format!("{yes} within, {missed} missed"));
    }
    Ok(())
}

#[test]
fn a_glob_lies_within_the_ones_an_issuer_would_have() {
    for (inner, outer, lies) in [
        ("acme:*", "*", true),
        ("acme:*", "acme:*", true),
        ("acme:mail:*", "acme:*", true),
        ("acme:1", "acme:*", true),
        ("acme:[0-3]*", "acme:[0-9]*", true),
        ("acme:?", "acme:*", true),
        ("acme:?", "acme:[a-z]", false),
        ("acme:[0-9]", "acme:[0-3]", false),
        ("acme:[^x]", "acme:[^xy]", false),
        ("*", "acme:*", false),
        ("acme*", "acme:*", false),
        ("*:acme", "acme:*", false),
        ("?cme:*", "acme:*", false),
        ("ACME:*", "acme:*", false),
        ("acme:*", "acme:", false),
        // A glob that does not compile is the key it is written as.
        ("[c-a]", "*", true),
        ("[c-a]", "[c-a]", true),
        ("[a-c]", "[c-a]", false),
        // A star written as a key is no star, and the other way.
        ("acme:[*]", "acme:*", true),
        ("acme:*", "acme:[*]", false),
        // A newline is a byte as another.
        ("a\n*", "a*", true),
        ("a?", "a[^\n]", false),
    ] {
        assert_eq!(within(inner, outer), lies, "{inner:?} within {outer:?}");
    }
}
