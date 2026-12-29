//! The list of a Flow's values is made once while they stay as they are, and
//! is always the one its values make.

use super::super::super::json;
use super::super::super::record::{FlowMeta, NamedValue};
use super::super::Text;
use super::LastLists;
use crate::commands::queue::Partition;

fn name(at: usize) -> Vec<u8> {
    format!("value-{at:03}").into_bytes()
}

fn wide(count: usize) -> FlowMeta {
    let mut meta = FlowMeta::default();
    for at in 0..count {
        meta.values
            .insert(name(at), NamedValue::new(1, b"some".to_vec()));
    }
    meta
}

fn list(lists: &LastLists, meta: &FlowMeta, (partition, id): (&Partition, &[u8])) -> Text {
    let [list, _, _] = lists.carried(meta, partition, id);
    list.unwrap_or_else(|| Vec::new().into())
}

fn made(meta: &FlowMeta, (partition, id): (&Partition, &[u8])) -> Text {
    json::encode_value_refs(&meta.values, &meta.value_refs, partition, id).into()
}

#[test]
fn the_list_is_made_once_while_the_values_stay() {
    let lists = LastLists::default();
    let partition = Partition::parse(b"p");
    let flow = (&partition, b"flow".as_slice());
    let mut meta = wide(100);
    let first = list(&lists, &meta, flow);
    // A change of something else, on a copy as commands make it.
    let mut next = meta.clone();
    next.signal_keys.insert(b"key".to_vec(), Vec::new());
    assert!(list(&lists, &next, flow).shares(&first));
    // A value set again, in place and with no other copy of the map.
    drop(next);
    meta.values
        .insert(name(7), NamedValue::new(2, b"other".to_vec()));
    let second = list(&lists, &meta, flow);
    assert!(!second.shares(&first));
    assert_eq!(second, made(&meta, flow));
    assert_ne!(second, first);
}

#[test]
fn a_copy_of_a_flow_has_a_list_of_its_own() {
    let lists = LastLists::default();
    let partitions = [Partition::parse(b"p"), Partition::parse(b"q")];
    let meta = wide(40);
    for partition in &partitions {
        for id in [b"one".as_slice(), b"two"] {
            let flow = (partition, id);
            assert_eq!(list(&lists, &meta, flow), made(&meta, flow));
        }
    }
}

#[test]
fn whatever_changes_the_list_is_the_one_the_values_make() {
    let lists = LastLists::default();
    let partition = Partition::parse(b"p");
    let mut flows: Vec<FlowMeta> = (0..12).map(|at| wide(at * 9)).collect();
    let mut seed = 7_usize;
    let mut roll = |sides: usize| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963);
        (seed >> 33) % sides
    };
    for version in 2..3_000 {
        let at = roll(12);
        let id = name(at);
        let before = (roll(3) == 0).then(|| flows[at].clone());
        let meta = &mut flows[at];
        match roll(6) {
            0 => {
                meta.values
                    .insert(name(roll(120)), NamedValue::new(version, b"x".to_vec()));
            }
            1 => {
                meta.values.remove(&name(roll(120)));
            }
            2 => {
                meta.value_refs.insert(name(roll(120)), name(roll(9)));
            }
            3 => {
                meta.value_refs.remove(&name(roll(120)));
            }
            4 => {
                let _ = meta
                    .values
                    .update(&name(roll(120)), |value| value.version = version);
            }
            _ => {}
        }
        let flow = (&partition, id.as_slice());
        let expected = if meta.values.is_empty() && meta.value_refs.is_empty() {
            Vec::new().into()
        } else {
            made(meta, flow)
        };
        assert_eq!(
            list(&lists, meta, flow),
            expected,
            "Flow {at}, change {version}"
        );
        if let Some(before) = before.filter(|before| !before.values.is_empty()) {
            assert_eq!(
                list(&lists, &before, flow),
                made(&before, flow),
                "Flow {at} before"
            );
        }
    }
}
