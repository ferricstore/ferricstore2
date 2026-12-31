//! Where a node keeps finished Flows after their retention (ADR-068).

use std::collections::BTreeMap;
use std::time::Duration;

use wf_application::commands::flow::policy::archive_class;

use super::positive;

const URL: &str = "FERRICSTORE_ARCHIVE_URL";
const CLASSES: &str = "FERRICSTORE_ARCHIVE_CLASSES";
const MAX_WAIT: &str = "FERRICSTORE_ARCHIVE_MAX_WAIT_MS";

/// The archive the settings ask for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveSettings {
    /// The bucket.
    pub bucket: String,
    /// What the name of every object begins with; nothing for the bucket's top.
    pub prefix: String,
    /// The classes a type's policy may name.
    pub classes: Vec<String>,
    /// How long a finished Flow waits for others at most.
    pub max_wait: Duration,
}

/// The classes `list` names between commas.
fn classes(list: &str) -> Result<Vec<String>, String> {
    let mut classes: Vec<String> = Vec::new();
    for name in list.split(',').map(str::trim) {
        if name.is_empty() || classes.iter().any(|class| class == name) {
            continue;
        }
        if !archive_class(name.as_bytes()) {
            return Err(format!(
                "{CLASSES} has '{name}': a class is 1 to 32 of a-z, 0-9 and -, and not none"
            ));
        }
        classes.push(name.to_owned());
    }
    Ok(classes)
}

/// The archive the settings ask for; `None` for none.
///
/// # Errors
/// Classes without a place, a place without classes, or a malformed value.
pub fn archive(settings: &BTreeMap<String, String>) -> Result<Option<ArchiveSettings>, String> {
    let given = |name: &str| settings.get(name).filter(|value| !value.trim().is_empty());
    let classes = classes(given(CLASSES).map_or("", String::as_str))?;
    let max_wait = positive(settings, MAX_WAIT)?.map(Duration::from_millis);
    match given(URL) {
        None if !classes.is_empty() => Err(format!("{CLASSES} needs {URL}")),
        None if max_wait.is_some() => Err(format!("{MAX_WAIT} needs {URL}")),
        None => Ok(None),
        Some(_) if classes.is_empty() => Err(format!("{URL} needs {CLASSES}")),
        Some(url) => {
            let (bucket, prefix) = wf_archive::store::address(url.trim())
                .map_err(|error| format!("{URL}: {error}"))?;
            Ok(Some(ArchiveSettings {
                bucket: bucket.to_owned(),
                prefix: prefix.to_owned(),
                classes,
                max_wait: max_wait.unwrap_or(Duration::from_secs(3_600)),
            }))
        }
    }
}
