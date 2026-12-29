use super::*;
use crate::commands::flow;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn text(value: &str) -> Term {
    Term::Bin(value.as_bytes().to_vec())
}

fn options(entries: &[(&str, Term)]) -> Term {
    let named = |(name, value): &(&str, Term)| (name.as_bytes().to_vec(), value.clone());
    Term::Map(entries.iter().map(named).collect())
}

fn keys(name: &str, entries: &[(&str, Term)]) -> TestResult<Vec<String>> {
    let command = flow::parse(name, &options(entries))?;
    let mut keys = Vec::new();
    visit_attached(&command, &mut |key| {
        keys.push(String::from_utf8_lossy(key).into_owned());
        Ok(())
    })
    .map_err(|refusal| format!("{refusal:?}"))?;
    Ok(keys)
}

const OTHER: &str = "* of another partition";

/// A value of the Flow's own partition adds no key, one of a Flow without a
/// partition that Flow's id, and any other every key.
#[test]
fn an_attached_value_adds_the_key_it_lies_under() -> TestResult {
    let own = format!(
        "f:{{{}}}:v:p:f1:1",
        Partition::Named(b"acme:1".to_vec()).tag()
    );
    let other = format!(
        "f:{{{}}}:v:p:f1:1",
        Partition::Named(b"beta:1".to_vec()).tag()
    );
    for (reference, partition, expected) in [
        (own.as_str(), Some("acme:1"), vec![]),
        (own.as_str(), None, vec![OTHER]),
        (other.as_str(), Some("acme:1"), vec![OTHER]),
        ("f:{fa:7}:v:p:beta-1:1", Some("acme:1"), vec!["beta-1"]),
        ("f:{fa:7}:v:n:YmV0YS0x:bmFtZQ:1", None, vec!["beta-1"]),
        ("f:{fa:7}:v:s:c2hhcmVk:1", None, vec![OTHER]),
        ("no reference", None, vec![]),
    ] {
        let mut flow = vec![("id", text("new")), ("type", text("t"))];
        flow.extend(partition.map(|name| ("partition_key", text(name))));
        for attached in [
            ("payload_ref", text(reference)),
            ("value_refs", options(&[("doc", text(reference))])),
        ] {
            flow.push(attached);
            let seen = keys("FLOW.CREATE", &flow)?;
            assert_eq!(seen, expected, "{reference} from {partition:?}");
            flow.pop();
        }
    }
    Ok(())
}
