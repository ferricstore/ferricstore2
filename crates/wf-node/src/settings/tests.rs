use std::collections::BTreeMap;
use std::time::Duration;

use wf_api_tcp::session::{Connections, InFlight};

use std::path::PathBuf;

use super::{
    AccessSettings, FLAGS, Level, TlsSettings, access, advertised_port, connections, ignored,
    log_level, read, stop_with_stdin, tls,
};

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
        ("FERRICSTORE_MEMORY_GUARD_INTERVAL_MS", "1gb"),
        ("FERRICSTORE_RETENTION_MS", "1000"),
        ("HOSTNAME", "node-a"),
    ]))?;
    assert_eq!(
        ignored(&settings),
        [
            "FERRICSTORE_FLOW_LMDB_MAP_SIZE",
            "FERRICSTORE_MEMORY_GUARD_INTERVAL_MS"
        ]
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

/// The connection limits are read under Elixir's names, each a positive
/// number; absent, Elixir's defaults hold.
#[test]
fn connection_limits_are_read_under_elixir_s_names() -> Result<(), String> {
    assert_eq!(
        connections(&given(&[]), Connections::default())?,
        (Connections::default(), InFlight::default())
    );
    let (guards, in_flight) = connections(
        &given(&[
            ("FERRICSTORE_MAX_CONNECTIONS", "500"),
            ("FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS", "1000"),
            ("FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS", "2000"),
            ("FERRICSTORE_NATIVE_SEND_TIMEOUT_MS", "3000"),
            ("FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES", "4096"),
            (
                "FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION",
                "8192",
            ),
            (
                "FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES",
                "16384",
            ),
            ("FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES", "32768"),
            ("FERRICSTORE_NATIVE_MAX_INFLIGHT_PER_CONNECTION", "64"),
            (
                "FERRICSTORE_NATIVE_MAX_QUEUED_REQUEST_BYTES_PER_CONNECTION",
                "65536",
            ),
        ]),
        Connections::default(),
    )?;
    assert_eq!(
        guards,
        Connections {
            max: 500,
            frame_timeout: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(2),
            send_timeout: Duration::from_secs(3),
            max_response_bytes: 4096,
            max_outbound_bytes: 8192,
            node_inbound_bytes: 16_384,
            node_outbound_bytes: 32_768,
        }
    );
    assert_eq!(
        in_flight,
        InFlight {
            requests: 64,
            bytes: 65_536,
        }
    );
    for refused in ["0", "-5", "ten"] {
        assert_eq!(
            connections(
                &given(&[("FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS", refused)]),
                Connections::default()
            ),
            Err(format!(
                "FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS needs a positive number, not {refused:?}"
            ))
        );
    }
    Ok(())
}

/// TLS is read under Elixir's names: a port with a certificate and key,
/// optionally a CA, an advertised port and TLS required.
#[test]
fn tls_is_read_under_elixir_s_names() -> Result<(), String> {
    assert_eq!(tls(&given(&[]))?, None);
    let read = tls(&given(&[
        ("FERRICSTORE_NATIVE_TLS_PORT", "6389"),
        ("FERRICSTORE_NATIVE_TLS_CERT_FILE", "/tls/server.crt"),
        ("FERRICSTORE_NATIVE_TLS_KEY_FILE", "/tls/server.key"),
        ("FERRICSTORE_NATIVE_TLS_CA_CERT_FILE", "/tls/ca.crt"),
        ("FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT", "56421"),
        ("FERRICSTORE_REQUIRE_TLS", "true"),
    ]))?;
    assert_eq!(
        read,
        Some(TlsSettings {
            port: 6389,
            cert: PathBuf::from("/tls/server.crt"),
            key: PathBuf::from("/tls/server.key"),
            ca: Some(PathBuf::from("/tls/ca.crt")),
            advertise_port: Some(56421),
            required: true,
        })
    );
    Ok(())
}

/// TLS asked for in part refuses to start: a node never serves plaintext
/// where TLS was meant.
#[test]
fn tls_asked_for_in_part_is_refused() {
    let port = ("FERRICSTORE_NATIVE_TLS_PORT", "6389");
    let cert = ("FERRICSTORE_NATIVE_TLS_CERT_FILE", "/tls/server.crt");
    let key = ("FERRICSTORE_NATIVE_TLS_KEY_FILE", "/tls/server.key");
    for (settings, refusal) in [
        (
            vec![port, cert],
            "FERRICSTORE_NATIVE_TLS_PORT needs FERRICSTORE_NATIVE_TLS_CERT_FILE and FERRICSTORE_NATIVE_TLS_KEY_FILE",
        ),
        (
            vec![cert, key],
            "FERRICSTORE_NATIVE_TLS_CERT_FILE needs FERRICSTORE_NATIVE_TLS_PORT",
        ),
        (
            vec![("FERRICSTORE_REQUIRE_TLS", "true")],
            "FERRICSTORE_REQUIRE_TLS needs FERRICSTORE_NATIVE_TLS_PORT",
        ),
        (
            vec![port, cert, key, ("FERRICSTORE_REQUIRE_TLS", "maybe")],
            "FERRICSTORE_REQUIRE_TLS must be a boolean: true/false, 1/0, yes/no, or on/off",
        ),
    ] {
        assert_eq!(
            tls(&given(&settings)),
            Err(refusal.to_owned()),
            "{settings:?}"
        );
    }
}

/// Protected mode and saving the users after each change, under Elixir's
/// names, both off unless asked for (the user's choice for protected mode,
/// on in Elixir).
#[test]
fn access_switches_are_read_under_elixir_s_names() -> Result<(), String> {
    assert_eq!(
        access(&given(&[]))?,
        AccessSettings {
            protected_mode: false,
            acl_auto_save: false,
        }
    );
    let read = access(&given(&[
        ("FERRICSTORE_PROTECTED_MODE", "true"),
        ("FERRICSTORE_ACL_AUTO_SAVE", "yes"),
    ]))?;
    assert_eq!(
        read,
        AccessSettings {
            protected_mode: true,
            acl_auto_save: true,
        }
    );
    assert!(access(&given(&[("FERRICSTORE_PROTECTED_MODE", "maybe")])).is_err());
    Ok(())
}

/// A switch takes Elixir's spellings: 1, true, yes, y, on and 0, false, no,
/// n, off, in any case, with spaces around.
#[test]
fn a_switch_takes_elixir_s_spellings() -> Result<(), String> {
    for (text, on) in [
        ("1", true),
        ("TRUE", true),
        (" yes ", true),
        ("y", true),
        ("On", true),
        ("0", false),
        ("False", false),
        ("no", false),
        ("N", false),
        ("off", false),
    ] {
        let read = access(&given(&[("FERRICSTORE_PROTECTED_MODE", text)]))?;
        assert_eq!(read.protected_mode, on, "{text:?}");
    }
    let tls_on = tls(&given(&[
        ("FERRICSTORE_NATIVE_TLS_PORT", "6389"),
        ("FERRICSTORE_NATIVE_TLS_CERT_FILE", "/tls/server.crt"),
        ("FERRICSTORE_NATIVE_TLS_KEY_FILE", "/tls/server.key"),
        ("FERRICSTORE_REQUIRE_TLS", "1"),
    ]))?;
    assert!(
        tls_on.is_some_and(|tls| tls.required),
        "REQUIRE_TLS as Elixir reads it"
    );
    Ok(())
}

/// The log's level under Elixir's name and spellings, `info` unless given;
/// a level Elixir would take as `info` is refused here.
#[test]
fn the_log_level_is_read_under_elixir_s_name() -> Result<(), String> {
    assert_eq!(log_level(&given(&[]))?, Level::Info);
    assert_eq!(
        log_level(&given(&[("FERRICSTORE_LOG_LEVEL", "warn")]))?,
        Level::Warning
    );
    assert!(log_level(&given(&[("FERRICSTORE_LOG_LEVEL", "loud")])).is_err());
    assert!(
        FLAGS.contains(&("--log-level", "FERRICSTORE_LOG_LEVEL")),
        "a flag over it"
    );
    Ok(())
}

/// Stopping with standard input is a switch like the others, under the
/// spellings Elixir's switches take.
#[test]
fn stop_with_stdin_is_a_switch() -> Result<(), String> {
    assert!(!stop_with_stdin(&given(&[]))?);
    for (text, on) in [("true", true), ("yes", true), ("1", true), ("off", false)] {
        assert_eq!(
            stop_with_stdin(&given(&[("FERRICSTORE_STOP_WITH_STDIN", text)]))?,
            on,
            "{text}"
        );
    }
    assert!(stop_with_stdin(&given(&[("FERRICSTORE_STOP_WITH_STDIN", "maybe")])).is_err());
    Ok(())
}

#[test]
fn the_command_line_sets_settings_or_asks_for_the_version_or_usage() {
    use super::{Asked, command_line};
    let line = |arguments: &[&str]| {
        command_line(&arguments.iter().map(|&a| a.to_owned()).collect::<Vec<_>>())
    };
    assert_eq!(
        line(&["--port", "0"]),
        Ok(Asked::Run(vec![("FERRICSTORE_NATIVE_PORT", "0".into())]))
    );
    assert_eq!(line(&["--port"]), Err("--port needs a value".into()));
    assert_eq!(line(&["--bogus", "1"]), Err("unknown flag --bogus".into()));
    let version = format!("ferricstore2 {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(line(&["--bogus", "-V"]), Ok(Asked::Print(version)));
    assert!(
        matches!(line(&["--port", "-h"]), Ok(Asked::Print(usage)) if usage.contains("--peer-port"))
    );
}

#[test]
fn default_shards_scales_with_cpus_within_bounds() {
    use super::default_shards_for;
    assert_eq!(default_shards_for(None), 4);
    assert_eq!(default_shards_for(Some(0)), 1);
    assert_eq!(default_shards_for(Some(1)), 1);
    assert_eq!(default_shards_for(Some(2)), 2);
    assert_eq!(default_shards_for(Some(4)), 4);
    assert_eq!(default_shards_for(Some(8)), 8);
    assert_eq!(default_shards_for(Some(16)), 16);
    assert_eq!(default_shards_for(Some(64)), 16);
}

/// A node on its own runs a shard a CPU, up to 16; a group's member runs
/// 16 whatever its host's CPUs, as the members share the shard count (an
/// entry is one shard's round, and a snapshot installs only on the count
/// it was taken with, ADR-018); `--shards` sets either.
#[test]
fn a_node_alone_runs_a_shard_a_cpu_and_a_member_sixteen() -> Result<(), String> {
    use super::shards;
    let unset = BTreeMap::new();
    assert_eq!(shards(&unset, false, Some(4))?, 4);
    assert_eq!(shards(&unset, true, Some(4))?, 16);
    let given = BTreeMap::from([("FERRICSTORE_SHARDS".to_owned(), "8".to_owned())]);
    assert_eq!(shards(&given, false, Some(4))?, 8);
    assert_eq!(shards(&given, true, Some(4))?, 8);
    Ok(())
}
