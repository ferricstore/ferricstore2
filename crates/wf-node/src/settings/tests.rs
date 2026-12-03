use std::collections::BTreeMap;

use super::{advertised_port, ignored, read};

fn given(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

/// An Elixir node's names for the settings the node shares are read as the
/// node's own.
#[test]
fn elixir_names_are_read_as_the_node_s() -> Result<(), String> {
    let carried = read(given(&[
        ("FERRICSTORE_SHARD_COUNT", "8"),
        ("FERRICSTORE_MAXCLIENTS", "500"),
        ("FERRICSTORE_NATIVE_ADVERTISE_HOST", "node-a.example"),
    ]))?;
    assert_eq!(
        carried,
        given(&[
            ("FERRICSTORE_ADVERTISE_HOST", "node-a.example"),
            ("FERRICSTORE_MAX_CONNECTIONS", "500"),
            ("FERRICSTORE_SHARDS", "8"),
        ])
    );
    // Both names with one value are one setting.
    let same = read(given(&[
        ("FERRICSTORE_SHARD_COUNT", "8"),
        ("FERRICSTORE_SHARDS", "8"),
    ]))?;
    assert_eq!(same, given(&[("FERRICSTORE_SHARDS", "8")]));
    Ok(())
}

/// Both names of one setting with different values: which one meant is
/// not guessed.
#[test]
fn both_names_of_a_setting_disagreeing_are_refused() {
    let refused = read(given(&[
        ("FERRICSTORE_SHARD_COUNT", "8"),
        ("FERRICSTORE_SHARDS", "16"),
    ]));
    assert_eq!(
        refused,
        Err(
            "FERRICSTORE_SHARD_COUNT (8) and FERRICSTORE_SHARDS (16) name one setting; give one"
                .to_owned()
        )
    );
}

/// An Elixir node's settings the node has no use for (its engines' tuning,
/// the KV store's) are named, so a carried-over configuration does not
/// silently lose what it set.
#[test]
fn settings_the_node_does_not_read_are_named() -> Result<(), String> {
    let settings = read(given(&[
        ("FERRICSTORE_SHARD_COUNT", "8"),
        ("FERRICSTORE_FLOW_LMDB_MAP_SIZE", "1073741824"),
        ("FERRICSTORE_MAX_MEMORY", "1gb"),
        ("FERRICSTORE_RETENTION_MS", "1000"),
        ("HOSTNAME", "node-a"),
    ]))?;
    assert_eq!(
        ignored(&settings),
        ["FERRICSTORE_FLOW_LMDB_MAP_SIZE", "FERRICSTORE_MAX_MEMORY"]
    );
    Ok(())
}

/// Clients are told the advertised port when one is set (behind a NAT or a
/// Kubernetes node port), else the port the node listens on.
#[test]
fn clients_are_told_the_advertised_port() {
    assert_eq!(advertised_port(&given(&[]), 6388), Ok(6388));
    let advertised = given(&[("FERRICSTORE_NATIVE_ADVERTISE_PORT", "30388")]);
    assert_eq!(advertised_port(&advertised, 6388), Ok(30388));
    let malformed = given(&[("FERRICSTORE_NATIVE_ADVERTISE_PORT", "70000")]);
    assert_eq!(
        advertised_port(&malformed, 6388),
        Err("FERRICSTORE_NATIVE_ADVERTISE_PORT needs a port number, not \"70000\"".to_owned())
    );
}
