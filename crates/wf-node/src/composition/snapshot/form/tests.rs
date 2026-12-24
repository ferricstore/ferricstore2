//! The level a body names: none while every shard stored the oldest forms
//! only, and the newest any of them stored otherwise.

#[cfg(test)]
mod suite {
    use wf_consensus::group::{NEWEST, OLDEST, RELEASES};

    use super::super::{
        Captured, FILE_MAGIC, Items, LEVELLED, PrefixCheck, Unread, VERSION, check_file_prefix,
        encode_header, head,
    };

    /// The body of a snapshot whose shards stored forms of `levels`.
    fn body(levels: &[u16]) -> Option<Vec<u8>> {
        let captured: Vec<Captured> = levels
            .iter()
            .map(|&level| Captured { low_hour: 0, level })
            .collect();
        encode_header(5, &[(1, 2)], &captured).ok()
    }

    /// The level `body` names, read back with everything else in place.
    fn level(mut body: &[u8]) -> Result<u16, Unread> {
        let mut items = Items::of(&mut body);
        let read = head(&mut items)?;
        assert_eq!((read.base, read.count), (5, 2));
        assert_eq!(read.named, [(1, 2)]);
        assert!(items.at_end()?, "nothing else is in it");
        Ok(read.level)
    }

    #[test]
    fn a_body_names_the_newest_level_a_shard_stored() {
        for (levels, version, newest) in [
            ([OLDEST, OLDEST], VERSION, OLDEST),
            ([OLDEST, RELEASES], LEVELLED, RELEASES),
            ([RELEASES, OLDEST], LEVELLED, RELEASES),
        ] {
            let body = body(&levels).unwrap_or_default();
            assert_eq!(body.first(), Some(&version), "{levels:?}");
            assert_eq!(level(&body), Ok(newest), "{levels:?}");
        }
    }

    #[test]
    fn a_body_of_a_level_or_version_this_release_does_not_read_is_refused() {
        let newer = body(&[NEWEST.saturating_add(1); 2]).unwrap_or_default();
        assert_eq!(newer.first(), Some(&LEVELLED));
        assert_eq!(level(&newer), Err(Unread::Malformed));
        let mut unknown = body(&[RELEASES; 2]).unwrap_or_default();
        if let Some(version) = unknown.first_mut() {
            *version = LEVELLED.saturating_add(1);
        }
        assert_eq!(level(&unknown), Err(Unread::Malformed));
    }

    #[test]
    fn a_levelled_body_at_zero_or_oldest_is_refused() {
        for invalid in [0_u16, OLDEST] {
            let mut bytes = body(&[RELEASES; 2]).unwrap_or_default();
            assert_eq!(bytes.first(), Some(&LEVELLED));
            if let Some(slot) = bytes.get_mut(1..3) {
                slot.copy_from_slice(&invalid.to_be_bytes());
            }
            assert_eq!(level(&bytes), Err(Unread::Malformed), "level {invalid}");
        }
    }

    /// Builds a `SnapshotFiles` prefix (`magic + id + body_len + body`).
    fn file_prefix(magic: [u8; 8], body: &[u8]) -> Vec<u8> {
        let mut prefix = Vec::with_capacity(24 + body.len());
        prefix.extend_from_slice(&magic);
        prefix.extend_from_slice(&1_u64.to_be_bytes());
        let len = u64::try_from(body.len()).unwrap_or(0);
        prefix.extend_from_slice(&len.to_be_bytes());
        prefix.extend_from_slice(body);
        prefix
    }

    #[test]
    fn check_file_prefix_classifies_readable_newer_and_invalid() {
        let v18 = file_prefix(*FILE_MAGIC, &[VERSION]);
        assert_eq!(check_file_prefix(&v18), PrefixCheck::Readable);

        let [high, low] = NEWEST.to_be_bytes();
        let v19_newest = file_prefix(*FILE_MAGIC, &[LEVELLED, high, low]);
        assert_eq!(check_file_prefix(&v19_newest), PrefixCheck::Readable);

        let [high, low] = NEWEST.saturating_add(1).to_be_bytes();
        let v19_future = file_prefix(*FILE_MAGIC, &[LEVELLED, high, low]);
        assert_eq!(check_file_prefix(&v19_future), PrefixCheck::NewerFormat);

        let future_ver = file_prefix(*FILE_MAGIC, &[LEVELLED.saturating_add(1)]);
        assert_eq!(check_file_prefix(&future_ver), PrefixCheck::NewerFormat);

        let [high, low] = OLDEST.to_be_bytes();
        let v19_oldest = file_prefix(*FILE_MAGIC, &[LEVELLED, high, low]);
        assert_eq!(check_file_prefix(&v19_oldest), PrefixCheck::Invalid);

        let v19_zero = file_prefix(*FILE_MAGIC, &[LEVELLED, 0, 0]);
        assert_eq!(check_file_prefix(&v19_zero), PrefixCheck::Invalid);

        let old_ver = file_prefix(*FILE_MAGIC, &[VERSION.saturating_sub(1)]);
        assert_eq!(check_file_prefix(&old_ver), PrefixCheck::Invalid);

        let zero_ver = file_prefix(*FILE_MAGIC, &[0]);
        assert_eq!(check_file_prefix(&zero_ver), PrefixCheck::Invalid);

        let bad_magic = file_prefix(*b"WFSNAP99", &[VERSION]);
        assert_eq!(check_file_prefix(&bad_magic), PrefixCheck::Invalid);

        assert_eq!(check_file_prefix(b"WFSNAP01"), PrefixCheck::Invalid);
        assert_eq!(
            check_file_prefix(&file_prefix(*FILE_MAGIC, &[])),
            PrefixCheck::Invalid
        );
        assert_eq!(
            check_file_prefix(&file_prefix(*FILE_MAGIC, &[LEVELLED, 0])),
            PrefixCheck::Invalid
        );
    }
}
