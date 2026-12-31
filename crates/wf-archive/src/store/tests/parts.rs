//! Parts of objects that are not what was asked for.

use super::*;

/// One object that is not what was written says nothing of the store.
#[test]
fn an_object_that_ends_before_the_part_is_short() -> TestResult {
    let (address, _) = bucket()?;
    let store = store(address)?;
    store.put("ten", b"0123456789".to_vec())?;
    store.put("empty", Vec::new())?;
    let part = |name: &str, range| Part {
        name: name.to_owned(),
        range: Some(range),
    };
    let parts = [part("ten", 8..12), part("ten", 10..12), part("empty", 0..5)];
    let expected = [
        Ok(b"89".to_vec()),
        Err(StoreError::Short),
        Err(StoreError::Short),
    ];
    assert_eq!(store.read(&parts, SOON), expected);
    Ok(())
}

/// The time to read is the caller's; what came within it is told.
#[test]
fn a_part_that_takes_too_long_does_not_cost_the_others() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    store.put("a", b"1".to_vec())?;
    held(&bucket).silent = Some("/b");
    let started = Instant::now();
    let read = store.read(&[whole("b"), whole("a")], Duration::from_millis(500));
    let late = StoreError::Failed("the store did not answer in time".to_owned());
    assert_eq!(read, [Err(late), Ok(b"1".to_vec())]);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "after {took:?}");
    Ok(())
}
