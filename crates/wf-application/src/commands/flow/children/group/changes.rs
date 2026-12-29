//! What of a group a log keeps when only children ended in it (ADR-059).

use super::{ChildGroup, ChildResult};

/// The children that ended in a group since an older copy of it, each with
/// its result, in the order of their ids.
type Ended<'a> = Vec<(&'a Vec<u8>, &'a ChildResult)>;

impl ChildGroup {
    /// The children that ended since `was`, when nothing else about the group
    /// is another than that and what it resolved to; `None` when more is.
    ///
    /// ```
    /// use wf_application::commands::flow::children::{ChildGroup, Wait};
    /// let mut group = ChildGroup::new(Wait::All, true, true, b"done".to_vec(), b"bad".to_vec());
    /// group.add_running(b"c1", b"p".to_vec());
    /// let was = group.clone();
    /// group.finish(b"c1", b"completed", (None, None));
    /// assert_eq!(group.ended_since(&was).map(|ended| ended.len()), Some(1));
    /// ```
    #[must_use]
    pub fn ended_since<'a>(&'a self, was: &'a Self) -> Option<Ended<'a>> {
        let settings = |group: &'a Self| {
            let states = (&group.success, &group.failure, &group.request_hash);
            (group.wait, group.fail_parent, group.cancel_children, states)
        };
        if settings(self) != settings(was) || self.child_partitions != was.child_partitions {
            return None;
        }
        let results = self.results.changes(&was.results).into_iter();
        let ended: Ended<'a> = results
            .map(|(id, result)| result.map(|result| (id, result)))
            .collect::<Option<_>>()?;
        let moved = self.children.changes(&was.children);
        let told = moved.len() == ended.len()
            && moved
                .iter()
                .zip(&ended)
                .all(|((child, status), (id, result))| child == id && *status == Some(&result.0));
        told.then_some(ended)
    }

    /// Records that `child` ended with `result`, as [`Self::ended_since`]
    /// tells it.
    pub fn record_end(&mut self, child: &[u8], (status, result, error): ChildResult) {
        self.end(child, &status, (result, error));
    }
}
