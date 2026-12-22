//! What the binary is asked to do with a backup instead of running a node
//! (ADR-049).

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use jiff::Timestamp;

/// The commands, as the usage prints them.
pub(super) const USAGE: &str = "\
Usage: ferricstore2 restore --from <backups> --data-dir <new> [--at <time>] [--node <id>]
       ferricstore2 backup list --from <backups>
       ferricstore2 backup verify --from <backups> --scratch <new> [--at <time>] [--node <id>]

Works on what a node wrote to its --backup-dir. <time> is like
2026-01-31T09:30:00Z, or in milliseconds since 1970; without it, the newest
moment. <id> says which data directory, when several are backed up there.
";

/// What to do with a backup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verb {
    /// Write the data directory as it was.
    Restore {
        /// The directory the backups are in.
        from: PathBuf,
        /// The data directory to write, new or empty.
        data_dir: PathBuf,
        /// The moment; the newest without one.
        at: Option<At>,
        /// Which data directory's backup, by its id.
        node: Option<String>,
    },
    /// Say what can be restored.
    List {
        /// The directory the backups are in.
        from: PathBuf,
    },
    /// Restore, open what was restored, and remove it again.
    Verify {
        /// The directory the backups are in.
        from: PathBuf,
        /// Where to restore to, new or empty.
        scratch: PathBuf,
        /// The moment; the newest without one.
        at: Option<At>,
        /// Which data directory's backup, by its id.
        node: Option<String>,
    },
}

/// A moment, in milliseconds since 1970: read and printed as RFC 3339.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct At(pub u64);

impl FromStr for At {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let ms = text.parse::<u64>().ok().or_else(|| {
            let time: Timestamp = text.parse().ok()?;
            u64::try_from(time.as_millisecond()).ok()
        });
        ms.map(Self).ok_or_else(|| {
            format!("--at needs a time with its offset, like 2026-01-31T09:30:00Z, not {text:?}")
        })
    }
}

impl fmt::Display for At {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let time = i64::try_from(self.0)
            .ok()
            .and_then(|ms| Timestamp::from_millisecond(ms).ok());
        match time {
            Some(time) => write!(formatter, "{time}"),
            None => write!(formatter, "{}", self.0),
        }
    }
}

/// The flags after a command, each once.
struct Flags(BTreeMap<String, String>);

impl Flags {
    fn read(arguments: &[String], known: &[&str]) -> Result<Self, String> {
        let mut flags = BTreeMap::new();
        for pair in arguments.chunks(2) {
            let [flag, value] = pair else {
                return Err(format!("{} needs a value", pair.concat()));
            };
            if !known.contains(&flag.as_str()) {
                return Err(format!(
                    "unknown flag {flag}: this takes {}",
                    known.join(", ")
                ));
            }
            if flags.insert(flag.clone(), value.clone()).is_some() {
                return Err(format!("{flag} is given twice"));
            }
        }
        Ok(Self(flags))
    }

    fn path(&mut self, flag: &str) -> Result<PathBuf, String> {
        self.0
            .remove(flag)
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .ok_or_else(|| format!("{flag} is required"))
    }

    fn at(&mut self) -> Result<Option<At>, String> {
        self.0.remove("--at").map(|time| time.parse()).transpose()
    }

    fn node(&mut self) -> Option<String> {
        self.0.remove("--node")
    }
}

/// The command `arguments` begin with; `None` when they are a node's flags.
///
/// # Errors
/// No such command, or one that lacks a flag or has one it does not take.
pub(super) fn verb(arguments: &[String]) -> Result<Option<Verb>, String> {
    let Some((first, rest)) = arguments
        .split_first()
        .filter(|(first, _)| !first.starts_with('-'))
    else {
        return Ok(None);
    };
    match (first.as_str(), rest.split_first()) {
        ("restore", _) => {
            let mut flags = Flags::read(rest, &["--from", "--data-dir", "--at", "--node"])?;
            Ok(Some(Verb::Restore {
                from: flags.path("--from")?,
                data_dir: flags.path("--data-dir")?,
                at: flags.at()?,
                node: flags.node(),
            }))
        }
        ("backup", Some((second, rest))) if second == "list" => {
            let mut flags = Flags::read(rest, &["--from"])?;
            Ok(Some(Verb::List {
                from: flags.path("--from")?,
            }))
        }
        ("backup", Some((second, rest))) if second == "verify" => {
            let mut flags = Flags::read(rest, &["--from", "--scratch", "--at", "--node"])?;
            Ok(Some(Verb::Verify {
                from: flags.path("--from")?,
                scratch: flags.path("--scratch")?,
                at: flags.at()?,
                node: flags.node(),
            }))
        }
        ("backup", _) => Err("backup needs list or verify; --help shows both".to_owned()),
        _ => Err(format!("unknown command {first}; --help lists them")),
    }
}

#[cfg(test)]
mod tests;
