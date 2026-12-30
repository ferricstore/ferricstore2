//! What a typed claim prefers, in the fast reader (ADR-050, ADR-066).

use wf_application::commands::flow::FlowError;
use wf_application::commands::flow::claim::{
    Asked, MAX_RAW_PREFER_PARTITIONS, MAX_RAW_PREFER_STATES, Scope, preference,
};
use wf_application::commands::queue::Preference;

use crate::codec::Reader;
use crate::request::typed_fast_mutate::read_pos_u64_exact;

const BIT_PARTITIONS: u32 = 1 << 14;
const BIT_WINDOW: u32 = 1 << 15;
const BIT_STATES: u32 = 1 << 16;

/// The options of a claim that say what it prefers, as sent.
#[derive(Default)]
pub(super) struct Prefers {
    partitions: Vec<Vec<u8>>,
    states: Vec<Vec<u8>>,
    window_ms: Option<u64>,
}

/// A list of names, or nil for none; `None` when it is neither, or names more
/// than `most`, or an empty one.
fn names(reader: &mut Reader<'_>, most: usize) -> Option<Vec<Vec<u8>>> {
    match reader.u8()? {
        0 => return Some(Vec::new()),
        5 => {}
        _ => return None,
    }
    let count = reader.count(5)?;
    if count > most {
        return None;
    }
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        if reader.u8()? != 4 {
            return None;
        }
        let name = reader.bin()?;
        if name.is_empty() {
            return None;
        }
        names.push(name.to_vec());
    }
    Some(names)
}

impl Prefers {
    /// Reads the value of option `key` and gives its bit; `None` when it is
    /// another option or its value needs the general reader.
    pub(super) fn read(&mut self, key: &[u8], reader: &mut Reader<'_>) -> Option<u32> {
        Some(match key {
            b"prefer_partitions" => {
                self.partitions = names(reader, MAX_RAW_PREFER_PARTITIONS)?;
                BIT_PARTITIONS
            }
            b"prefer_states" => {
                self.states = names(reader, MAX_RAW_PREFER_STATES)?;
                BIT_STATES
            }
            b"prefer_window_ms" => {
                self.window_ms = Some(
                    read_pos_u64_exact(reader)
                        .filter(|value| *value <= Preference::MAX_WINDOW_MS)?,
                );
                BIT_WINDOW
            }
            _ => return None,
        })
    }

    /// The preference of a claim over `scope` and `states`, if it asks for one.
    ///
    /// # Errors
    /// Its refusal, which the general reader words as well.
    pub(super) fn preference(
        &self,
        scope: &Scope,
        states: &[Vec<u8>],
    ) -> Result<Option<Box<Preference>>, FlowError> {
        if self.partitions.is_empty() && self.states.is_empty() {
            return Ok(None);
        }
        let asked = Asked {
            partitions: &self.partitions,
            states: &self.states,
            window_ms: self.window_ms,
        };
        preference(&asked, scope, states)
    }
}
