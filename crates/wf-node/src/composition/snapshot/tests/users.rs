//! Users are shard 0's, whichever shard's image held them: releases up to
//! 0.2.16 loaded them where their names hash to.

#[cfg(test)]
mod cases {
    use std::time::Duration;

    use wf_application::commands::flow::governance::Kind;

    use super::super::suite::{HOUR, Node, TestResult, shard, stage};
    use crate::composition::snapshot::encode_header;
    use crate::composition::snapshot::load::load;

    /// A user of these rules in the shard of `node`.
    fn put(node: &mut Node, name: &str, rules: &str) -> TestResult {
        let kind = Kind::User.tag();
        let rules = Some(rules.as_bytes().to_vec());
        node.state
            .restore_governance(kind, name.as_bytes(), rules)?;
        Ok(())
    }

    #[test]
    fn users_a_snapshot_has_in_another_shard_come_back_to_the_first() -> TestResult {
        let mut nodes = [Node::start()?, Node::start()?];
        put(&mut nodes[0], "ann", "on nopass ~* +ping")?;
        put(&mut nodes[1], "ann", "on nopass ~* +@all")?;
        put(&mut nodes[1], "bob", "on nopass ~* +@all")?;
        let (mut images, mut parts) = (Vec::new(), Vec::new());
        for node in &mut nodes {
            let image = node.state.image(HOUR, (1, None), u64::MAX);
            let (image, _, captured) = image.ok_or("the shard could not capture")?;
            images.push(image);
            parts.push(captured);
        }
        let named = stage(&mut nodes[0].stubs, &[], &parts)?;
        let mut body = encode_header(0, &named, &parts)?;
        for image in &images {
            body.extend_from_slice(&u64::try_from(image.len())?.to_be_bytes());
            body.extend_from_slice(image);
        }
        let (first, _one) = shard()?;
        let (second, _two) = shard()?;
        let mut states = vec![first, second];
        load(
            (&mut states, &|| true),
            (1, &mut body.as_slice()),
            2,
            &mut nodes[0].stubs,
        )?;
        for state in &mut states {
            state.settle_cold(Duration::from_secs(5));
        }
        let kept: Vec<Vec<(String, String)>> = states
            .iter()
            .map(|state| {
                state
                    .governance_records()
                    .map(|(_, name, rules)| (lossy(name), lossy(rules)))
                    .collect()
            })
            .collect();
        // What shard 0 has of a user is newer than what was left elsewhere.
        let expected = [("ann", "on nopass ~* +ping"), ("bob", "on nopass ~* +@all")]
            .map(|(name, rules)| (name.to_owned(), rules.to_owned()));
        assert_eq!(kept, [expected.to_vec(), Vec::new()]);
        Ok(())
    }

    fn lossy(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }
}
