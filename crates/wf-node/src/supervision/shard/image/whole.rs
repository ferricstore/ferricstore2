//! An image decoded whole, for the tests that compare what one holds.

use super::read::{Items, Unread, record_limits};
use super::{Policy, Restored, listed};

/// What tests look at in a decoded shard image: its records, the Flow type
/// policies it held and what it says of stubs.
pub(crate) struct Image {
    pub(crate) records: Vec<Restored>,
    pub(crate) policies: Vec<Policy>,
    pub(crate) listed: listed::Listed,
}

fn section<'a, T>(
    items: &mut Items<'a>,
    mut item: impl FnMut(&mut Items<'a>) -> Result<T, Unread>,
) -> Result<Vec<T>, Unread> {
    (0..items.number()?).map(|_| item(items)).collect()
}

fn image(items: &mut Items<'_>) -> Result<Image, Unread> {
    let limits = record_limits()?;
    let records = section(items, |items| items.record(limits))?;
    section(items, Items::shared)?;
    let policies = section(items, Items::policy)?;
    section(items, Items::governed)?;
    let listed = listed::Listed {
        low: items.number()?,
        gone: section(items, Items::gone)?,
    };
    section(items, Items::holding)?;
    section(items, Items::stored)?;
    Ok(Image {
        records,
        policies,
        listed,
    })
}

/// The image `bytes` are; `None` unless they are exactly one.
pub(crate) fn decode(mut bytes: &[u8]) -> Option<Image> {
    let mut items = Items::of(&mut bytes);
    let image = image(&mut items).ok()?;
    items.at_end().is_ok_and(|end| end).then_some(image)
}
