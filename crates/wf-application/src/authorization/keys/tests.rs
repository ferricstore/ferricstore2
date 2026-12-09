//! The keys each command touches, as Elixir's ACL checks them.

use crate::commands::flow::claim;
use crate::commands::flow::term::map;
use crate::commands::flow::{self, Term};
use crate::commands::kv::text as kv_text;
use crate::commands::queue::{CompleteFlow, CreateFlows, NewFlow};

use super::{Access, access, claimed, completed, created, flow as flow_keys};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn text(value: &str) -> Term {
    Term::text(value)
}

/// The keys `name` with these options touches.
fn keys(name: &str, entries: Vec<(&str, Term)>) -> TestResult<Vec<String>> {
    let command = flow::parse(name, &map(entries))?;
    Ok(flow_keys(&command)
        .into_iter()
        .map(|key| String::from_utf8_lossy(key).into_owned())
        .collect())
}

fn create(id: &str, partition: Option<&str>) -> Vec<(&'static str, Term)> {
    let mut entries = vec![
        ("id", text(id)),
        ("type", text("jobs")),
        ("state", text("queued")),
    ];
    if let Some(partition) = partition {
        entries.push(("partition_key", text(partition)));
    }
    entries
}

#[test]
fn a_flow_s_key_is_its_partition_or_its_id() -> TestResult {
    assert_eq!(keys("FLOW.CREATE", create("f1", Some("p:1")))?, ["p:1"]);
    assert_eq!(keys("FLOW.CREATE", create("f1", None))?, ["f1"]);
    assert_eq!(
        keys("FLOW.CREATE", create("f1", Some("global")))?,
        ["*"],
        "GLOBAL is every partition"
    );
    // A read without a partition touches `*`, as Elixir's.
    assert_eq!(keys("FLOW.GET", vec![("id", text("f1"))])?, ["*"]);
    assert_eq!(
        keys(
            "FLOW.GET",
            vec![("id", text("f1")), ("partition_key", text("p:1"))]
        )?,
        ["p:1"]
    );
    assert_eq!(
        keys("FLOW.POLICY.GET", vec![("type", text("jobs"))])?,
        ["jobs"],
        "a policy by its type"
    );
    Ok(())
}

#[test]
fn a_batch_touches_where_each_flow_lands() -> TestResult {
    let item = |id: &str, partition: Option<&str>| {
        let mut entries = vec![("id", text(id))];
        if let Some(partition) = partition {
            entries.push(("partition_key", text(partition)));
        }
        map(entries)
    };
    let batch = vec![
        ("type", text("jobs")),
        ("state", text("queued")),
        ("partition_key", text("p:1")),
        (
            "items",
            Term::List(vec![item("a", None), item("b", Some("q:1"))]),
        ),
    ];
    assert_eq!(keys("FLOW.CREATE_MANY", batch)?, ["p:1", "q:1"]);
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows: vec![
            NewFlow {
                id: b"a".to_vec(),
                partition: None,
                payload: None,
            },
            NewFlow {
                id: b"b".to_vec(),
                partition: Some(b"p:1".to_vec()),
                payload: None,
            },
        ],
    };
    assert_eq!(created(&request), [b"a".as_slice(), b"p:1"]);
    let completion = CompleteFlow {
        id: b"a".to_vec(),
        partition: Some(b"p:2".to_vec()),
        lease_token: b"t".to_vec(),
        fence: 1,
        result: None,
    };
    assert_eq!(completed(&[completion]), [b"p:2".as_slice()]);
    Ok(())
}

#[test]
fn a_claim_query_or_count_touches_the_partitions_it_names_or_every_one() -> TestResult {
    let claim_keys = |partition: Option<&str>| -> TestResult<Vec<Vec<u8>>> {
        let mut entries = vec![
            ("type", text("jobs")),
            ("worker", text("w")),
            ("lease_ms", Term::Int(1_000)),
            ("limit", Term::Int(1)),
        ];
        if let Some(partition) = partition {
            entries.push(("partition_key", text(partition)));
        }
        let parsed = claim::parse("FLOW.CLAIM_DUE", &map(entries))?;
        Ok(claimed(&parsed.request)
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect())
    };
    assert_eq!(claim_keys(Some("p:1"))?, [b"p:1".to_vec()]);
    assert_eq!(claim_keys(None)?, [b"*".to_vec()]);
    assert_eq!(claim_keys(Some("ANY"))?, [b"*".to_vec()]);
    let query = |params: Vec<(&str, Term)>| {
        let text_query = "FROM runs WHERE partition_key = @partition AND type = @type \
            AND state = @state ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS";
        // A point read by run id alone touches `*`, as a get without a
        // partition does (Elixir checks the id's auto bucket).
        let unpinned = "FROM runs WHERE run_id = 'a' RETURN RECORD";
        let pinned = params.iter().any(|(name, _)| *name == "partition");
        keys(
            "FLOW.QUERY",
            vec![
                ("version", text("FQL1")),
                ("query", text(if pinned { text_query } else { unpinned })),
                ("params", map(params)),
            ],
        )
    };
    assert_eq!(
        query(vec![
            ("partition", text("p:1")),
            ("type", text("jobs")),
            ("state", text("ready"))
        ])?,
        ["p:1"]
    );
    assert_eq!(query(Vec::new())?, ["*"]);
    assert_eq!(keys("FLOW.INFO", vec![("type", text("jobs"))])?, ["*"]);
    assert_eq!(
        keys(
            "FLOW.INFO",
            vec![("type", text("jobs")), ("partition_key", text("p:1"))]
        )?,
        ["p:1"]
    );
    Ok(())
}

#[test]
fn commands_read_or_write_their_keys_as_elixir_lists_them() {
    assert_eq!(access("FLOW.GET"), Access::Read);
    assert_eq!(access("FLOW.QUERY"), Access::Read);
    assert_eq!(access("FLOW.CREATE"), Access::Write);
    assert_eq!(access("FLOW.CLAIM_DUE"), Access::Write);
    assert_eq!(access("FLOW.QUERY.INDEXES"), Access::ReadWrite);
}

#[test]
fn key_value_commands_read_or_write_as_elixir_lists_them() -> TestResult {
    let kv = |line: &str| -> TestResult<Access> {
        let mut words = line.split(' ');
        let name = words.next().unwrap_or_default().to_ascii_uppercase();
        let args: Vec<Term> = words.map(text).collect();
        Ok(super::kv(&kv_text::parse(&name, &args)?))
    };
    for read in [
        "GET k",
        "MGET a b",
        "EXISTS k",
        "STRLEN k",
        "GETRANGE k 0 1",
        "TTL k",
        "PEXPIRETIME k",
        "TYPE k",
    ] {
        assert_eq!(kv(read)?, Access::Read, "{read}");
    }
    for write in [
        "SET k v",
        "SET k v EX 10",
        "SETEX k 10 v",
        "PSETEX k 10 v",
        "MSET a 1 b 2",
        "DEL a b",
        "UNLINK a",
    ] {
        assert_eq!(kv(write)?, Access::Write, "{write}");
    }
    for both in [
        "SET k v NX",
        "SET k v XX",
        "SET k v GET",
        "SET k v KEEPTTL",
        "SET k v IFEQ old",
        "SETNX k v",
        "GETSET k v",
        "MSETNX a 1",
        "INCR k",
        "APPEND k v",
        "GETDEL k",
        "GETEX k",
        "EXPIRE k 10",
        "PERSIST k",
    ] {
        assert_eq!(kv(both)?, Access::ReadWrite, "{both}");
    }
    Ok(())
}
