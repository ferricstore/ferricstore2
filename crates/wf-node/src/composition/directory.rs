//! Whose data directory a node opens (ADR-052): a lone node's or a group
//! member's. Neither starts empty on what the other left there.

use std::path::Path;

use wf_storage::backup::{Kind, founding, kind};

use super::NodeError;

/// What a member does with its data directory before it opens it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Takes {
    /// It is the member's, or nobody's yet.
    Its,
    /// It holds a lone node's data, which founds the member's group.
    Lone,
}

fn whose(directory: &Path) -> Result<Kind, NodeError> {
    kind(directory).map_err(|error| NodeError::Directory(error.to_string()))
}

/// That a node on its own may open `directory`.
pub(super) fn alone(directory: &Path) -> Result<(), NodeError> {
    let shown = directory.display();
    if founding(directory) {
        return Err(NodeError::Directory(format!(
            "a group is being founded with the data directory {shown}: start it as the same \
             member again"
        )));
    }
    match whose(directory)? {
        Kind::Empty | Kind::Alone => Ok(()),
        Kind::Member => Err(NodeError::Directory(format!(
            "the data directory {shown} is a group member's: start it as that member, or restore \
             a backup of it to go on without the group"
        ))),
        Kind::Both => {
            tracing::warn!(
                "{shown} also holds a group member's data (group/, group-snapshots/), which a node \
                 on its own does not read"
            );
            Ok(())
        }
    }
}

/// What a member does with `directory` before it opens it.
pub(super) fn member(directory: &Path) -> Result<Takes, NodeError> {
    let kind = whose(directory)?;
    if founding(directory) || kind == Kind::Alone {
        return Ok(Takes::Lone);
    }
    if kind == Kind::Both {
        tracing::warn!(
            "{} also holds a lone node's data (log/, snapshots/), which a group's member does not \
             read",
            directory.display()
        );
    }
    Ok(Takes::Its)
}
