use std::collections::BTreeMap;
use std::time::Duration;

use wf_api_http::server::{ClientRules, Settings};

use crate::composition::BackupConfig;

use super::super::ArchiveSettings;
use super::{Machine, options};

fn settings(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn the_listener_takes_the_connection_limit_and_health_port_given() -> Result<(), String> {
    let base = [("FERRICSTORE_DATA_DIR", "/tmp/unused")];
    let plain = options(&settings(&base), Machine::default())?;
    let info = plain.server_info((6388, None));
    assert_eq!((info.connections.max, info.health), (10_000, false));
    let mut given = base.to_vec();
    given.extend([
        ("FERRICSTORE_MAX_CONNECTIONS", "7"),
        ("FERRICSTORE_HEALTH_PORT", "6389"),
    ]);
    let info = options(&settings(&given), Machine::default())?.server_info((6388, None));
    assert_eq!((info.connections.max, info.health), (7, true));
    Ok(())
}

#[test]
fn the_http_listener_takes_the_node_s_answer_limit_client_rules_and_health() -> Result<(), String> {
    let given = [
        ("FERRICSTORE_DATA_DIR", "/tmp/unused"),
        ("FERRICSTORE_HTTP_ENABLED", "true"),
        ("FERRICSTORE_HTTP_MAX_BATCH_COMMANDS", "7"),
        ("FERRICSTORE_HTTP_ALLOWED_HOSTS", "db.example.com"),
        ("FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES", "4096"),
        ("FERRICSTORE_NATIVE_TLS_PORT", "6390"),
        ("FERRICSTORE_NATIVE_TLS_CERT_FILE", "/tmp/unused/cert.pem"),
        ("FERRICSTORE_NATIVE_TLS_KEY_FILE", "/tmp/unused/key.pem"),
        ("FERRICSTORE_REQUIRE_TLS", "true"),
        ("FERRICSTORE_PROTECTED_MODE", "true"),
        ("FERRICSTORE_CLIENT_CLOCK", "true"),
        ("FERRICSTORE_HEALTH_PORT", "6389"),
    ];
    let asked = options(&settings(&given), Machine::default())?;
    let http = asked.http.as_ref().ok_or("no HTTP settings")?;
    let limits = asked.http_limits(http);
    assert_eq!(
        (limits.max_batch_commands, limits.max_response_bytes),
        (7, 4_096)
    );
    assert_eq!(limits.allowed_hosts, ["db.example.com"]);
    let clients = ClientRules {
        require_tls: true,
        protected_mode: true,
    };
    assert_eq!(
        (limits.clients, limits.client_clock, limits.health),
        (clients, true, true)
    );
    // Left alone, the node's own defaults.
    let base = [
        ("FERRICSTORE_DATA_DIR", "/tmp/unused"),
        ("FERRICSTORE_HTTP_ENABLED", "true"),
    ];
    let plain = options(&settings(&base), Machine::default())?;
    let http = plain.http.as_ref().ok_or("no HTTP settings")?;
    assert_eq!(plain.http_limits(http), Settings::default());
    Ok(())
}

const HOUR: u64 = 60 * 60;

fn backed_up(pairs: &[(&str, &str)]) -> Result<super::Options, String> {
    let mut given = vec![("FERRICSTORE_DATA_DIR", "/srv/data")];
    given.extend_from_slice(pairs);
    options(&settings(&given), Machine::default())
}

#[test]
fn a_node_backs_itself_up_where_it_is_told_and_only_then() -> Result<(), String> {
    assert_eq!(backed_up(&[])?.backup, None);
    let plain = backed_up(&[("FERRICSTORE_BACKUP_DIR", "/mnt/backup")])?;
    let config = BackupConfig {
        directory: "/mnt/backup".into(),
        sync: Duration::from_secs(5),
        base_every: Duration::from_secs(24 * HOUR),
        keep: Duration::from_secs(7 * 24 * HOUR),
    };
    assert_eq!(plain.backup, Some(config.clone()));
    let asked = backed_up(&[
        ("FERRICSTORE_BACKUP_DIR", "/mnt/backup"),
        ("FERRICSTORE_BACKUP_SYNC_MS", "250"),
        ("FERRICSTORE_BACKUP_BASE_HOURS", "6"),
        ("FERRICSTORE_BACKUP_KEEP_DAYS", "30"),
    ])?;
    let config = BackupConfig {
        sync: Duration::from_millis(250),
        base_every: Duration::from_secs(6 * HOUR),
        keep: Duration::from_secs(30 * 24 * HOUR),
        ..config
    };
    assert_eq!(asked.backup, Some(config));
    Ok(())
}

#[test]
fn a_backup_that_could_not_be_what_was_meant_is_refused() {
    let to = ("FERRICSTORE_BACKUP_DIR", "/mnt/backup");
    for (given, why) in [
        // Asked how, but not where.
        (vec![("FERRICSTORE_BACKUP_SYNC_MS", "250")], "BACKUP_DIR"),
        (vec![("FERRICSTORE_BACKUP_KEEP_DAYS", "30")], "BACKUP_DIR"),
        (vec![to, ("FERRICSTORE_BACKUP_SYNC_MS", "0")], "SYNC_MS"),
        (
            vec![to, ("FERRICSTORE_BACKUP_BASE_HOURS", "0")],
            "BASE_HOURS",
        ),
        (
            vec![to, ("FERRICSTORE_BACKUP_KEEP_DAYS", "week")],
            "KEEP_DAYS",
        ),
        (
            vec![to, ("FERRICSTORE_BACKUP_KEEP_DAYS", "18446744073709551615")],
            "KEEP_DAYS",
        ),
        // It would go with the data, and back itself up.
        (
            vec![("FERRICSTORE_BACKUP_DIR", "/srv/data")],
            "data directory",
        ),
        (
            vec![("FERRICSTORE_BACKUP_DIR", "/srv/data/b")],
            "data directory",
        ),
    ] {
        let refused = backed_up(&given).err().unwrap_or_default();
        assert!(refused.contains(why), "{given:?}: {refused:?}");
    }
}

#[test]
fn a_node_is_on_hold_when_told_to() -> Result<(), String> {
    assert!(!backed_up(&[])?.config.held);
    assert!(backed_up(&[("FERRICSTORE_HOLD", "true")])?.config.held);
    assert!(backed_up(&[("FERRICSTORE_HOLD", "perhaps")]).is_err());
    Ok(())
}

#[test]
fn a_member_backs_itself_up_and_takes_no_hold() -> Result<(), String> {
    let member = [
        ("FERRICSTORE_DISCOVERY", "static"),
        (
            "FERRICSTORE_CLUSTER_NODES",
            "a:6388:7388,b:6388:7388,c:6388:7388",
        ),
        ("FERRICSTORE_NODE_ID", "1"),
    ];
    assert_eq!(backed_up(&member)?.backup, None);
    let with = |name, value| [&member[..], &[(name, value)]].concat();
    let asked = backed_up(&with("FERRICSTORE_BACKUP_DIR", "/mnt/backup"))?;
    let directory = asked.backup.map(|backup| backup.directory);
    assert_eq!(directory, Some("/mnt/backup".into()));
    let refused = backed_up(&with("FERRICSTORE_HOLD", "true")).err();
    let refused = refused.unwrap_or_default();
    assert!(refused.contains("FERRICSTORE_HOLD"), "{refused:?}");
    Ok(())
}

const STORE: (&str, &str) = ("FERRICSTORE_ARCHIVE_URL", "s3://flows/prod/a");
const CLASSES: (&str, &str) = ("FERRICSTORE_ARCHIVE_CLASSES", "audit, short-term");

#[test]
fn a_node_archives_where_it_is_told_and_only_then() -> Result<(), String> {
    assert_eq!(backed_up(&[])?.archive, None);
    let plain = backed_up(&[STORE, CLASSES])?;
    let archive = ArchiveSettings {
        bucket: "flows".to_owned(),
        prefix: "prod/a".to_owned(),
        classes: vec!["audit".to_owned(), "short-term".to_owned()],
        max_wait: Duration::from_secs(HOUR),
    };
    assert_eq!(plain.archive, Some(archive.clone()));
    let asked = backed_up(&[STORE, CLASSES, ("FERRICSTORE_ARCHIVE_MAX_WAIT_MS", "250")])?;
    let archive = ArchiveSettings {
        max_wait: Duration::from_millis(250),
        ..archive
    };
    assert_eq!(asked.archive, Some(archive));
    Ok(())
}

#[test]
fn an_archive_that_could_not_be_what_was_meant_is_refused() {
    let wait = |ms| ("FERRICSTORE_ARCHIVE_MAX_WAIT_MS", ms);
    let named = |classes| ("FERRICSTORE_ARCHIVE_CLASSES", classes);
    for (given, why) in [
        // One without the other.
        (vec![STORE], "ARCHIVE_URL needs FERRICSTORE_ARCHIVE_CLASSES"),
        (
            vec![CLASSES],
            "ARCHIVE_CLASSES needs FERRICSTORE_ARCHIVE_URL",
        ),
        (vec![wait("250")], "MAX_WAIT_MS needs"),
        (vec![STORE, named(" , ")], "ARCHIVE_URL needs"),
        (vec![STORE, CLASSES, wait("0")], "MAX_WAIT_MS"),
        (vec![STORE, named("audit,Cold")], "'Cold'"),
        (vec![STORE, named("none")], "'none'"),
        (
            vec![("FERRICSTORE_ARCHIVE_URL", "https://flows"), CLASSES],
            "s3://",
        ),
    ] {
        let refused = backed_up(&given).map(|options| options.archive);
        assert!(
            matches!(&refused, Err(error) if error.contains(why)),
            "{given:?}: {refused:?}"
        );
    }
}
