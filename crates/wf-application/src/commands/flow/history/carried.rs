//! What an event says of all its Flow carries.
//!
//! The list of a Flow's values takes some 250 bytes for each, and most changes
//! leave the values as they are. So who makes events keeps the last lists it
//! made, and gives one again while the values it was made from are still the
//! same map.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::Arc;

use super::super::json;
use super::super::pages::Seen;
use super::super::record::{FlowMeta, NamedValue};
use super::Text;
use crate::routing::Partition;

#[cfg(test)]
mod tests;

/// The JSON of a Flow's value references, its attributes and its state
/// metadata, each when there are any: the first three of
/// [`super::HistoryEvent::extras`].
///
/// ```
/// use wf_application::commands::flow::history::Lists;
/// let nothing: Lists = [None, None, None];
/// assert!(nothing.iter().all(Option::is_none));
/// ```
pub type Lists = [Option<Text>; 3];

/// The fewest values whose list is worth keeping.
const MANY: usize = 16;
/// The most bytes of lists that are kept, but for the newest one.
const MOST_BYTES: usize = 1 << 20;
/// The most lists that are kept.
const MOST_LISTS: usize = 8;

/// A list that was made, and what of.
#[derive(Debug)]
struct Made {
    values: Seen<Vec<u8>, NamedValue>,
    value_refs: Seen<Vec<u8>, Vec<u8>>,
    partition: Partition,
    id: Vec<u8>,
    list: Arc<[u8]>,
}

/// The lists made last, for who makes many events of the same Flows.
///
/// ```
/// use wf_application::commands::flow::{history::LastLists, record::FlowMeta};
/// use wf_application::commands::queue::Partition;
/// let lists = LastLists::default();
/// let carried = lists.carried(&FlowMeta::default(), &Partition::parse(b"p"), b"flow-1");
/// assert_eq!(carried, [None, None, None]);
/// ```
#[derive(Debug, Default)]
pub struct LastLists(
    /// The newest at the end.
    RefCell<VecDeque<Made>>,
);

impl Made {
    fn is_of(&self, meta: &FlowMeta, partition: &Partition, id: &[u8]) -> bool {
        self.values.is(&meta.values)
            && self.value_refs.is(&meta.value_refs)
            && self.id == id
            && self.partition == *partition
    }
}

impl LastLists {
    /// The list of a Flow's values and references.
    fn value_refs(&self, meta: &FlowMeta, partition: &Partition, id: &[u8]) -> Text {
        let make = || json::encode_value_refs(&meta.values, &meta.value_refs, partition, id);
        if meta.values.len().saturating_add(meta.value_refs.len()) < MANY {
            return make().into();
        }
        let mut kept = self.0.borrow_mut();
        let known = kept
            .iter()
            .rev()
            .find(|made| made.is_of(meta, partition, id));
        if let Some(made) = known {
            return Text::Shared(Arc::clone(&made.list));
        }
        let list: Arc<[u8]> = make().into();
        kept.push_back(Made {
            values: meta.values.seen(),
            value_refs: meta.value_refs.seen(),
            partition: partition.clone(),
            id: id.to_vec(),
            list: Arc::clone(&list),
        });
        let mut bytes = kept.iter().map(|made| made.list.len()).sum::<usize>();
        while kept.len() > 1 && (bytes > MOST_BYTES || kept.len() > MOST_LISTS) {
            bytes = bytes.saturating_sub(kept.pop_front().map_or(0, |made| made.list.len()));
        }
        Text::Shared(list)
    }

    /// What an event says of all its Flow carries: that of `id` in
    /// `partition`, with the fields `meta`.
    ///
    /// ```
    /// use wf_application::commands::flow::{history::LastLists, record::FlowMeta};
    /// use wf_application::commands::queue::Partition;
    /// let mut meta = FlowMeta::default();
    /// meta.value_refs.insert(b"photo".to_vec(), b"ref-1".to_vec());
    /// let partition = Partition::parse(b"p");
    /// let [list, attributes, state_meta] = LastLists::default().carried(&meta, &partition, b"f");
    /// assert!(list.is_some_and(|list| list.starts_with(b"{\"photo\":")));
    /// assert_eq!((attributes, state_meta), (None, None));
    /// ```
    #[must_use]
    pub fn carried(&self, meta: &FlowMeta, partition: &Partition, id: &[u8]) -> Lists {
        let value_refs = (!meta.values.is_empty() || !meta.value_refs.is_empty())
            .then(|| self.value_refs(meta, partition, id));
        let attributes =
            (!meta.attributes.is_empty()).then(|| json::encode_attributes(&meta.attributes).into());
        let state_meta =
            (!meta.state_meta.is_empty()).then(|| json::encode_state_meta(&meta.state_meta).into());
        [value_refs, attributes, state_meta]
    }
}
