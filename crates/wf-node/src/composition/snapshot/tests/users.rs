//! Users are shard 0's, whichever shard's image held them: releases up to
//! 0.2.16 loaded them where their names hash to. So are the packs of the
//! archive.

#[cfg(test)]
mod cases {
    use std::time::Duration;

    use wf_application::commands::flow::governance::Kind;
    use wf_application::commands::queue::Partition;

    use super::super::suite::{HOUR, Node, TestResult, shard, stage};
    use crate::composition::router::shard_index;
    use crate::composition::snapshot::encode_header;
    use crate::composition::snapshot::load::load;
    use crate::supervision::shard::state::ShardState;

    /// A user of these rules in the shard of `node`.
    fn put(node: &mut Node, name: &str, rules: &str) -> TestResult {
        let kind = Kind::User.tag();
        let rules = Some(rules.as_bytes().to_vec());
        node.state
            .restore_governance(kind, name.as_bytes(), rules)?;
        Ok(())
    }

    /// What the shards of `nodes` hold of users once a node of as many
    /// shards loaded their snapshot.
    fn loaded(mut nodes: [Node; 2]) -> TestResult<Vec<Vec<(String, String)>>> {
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
        let users = |state: &ShardState| {
            state
                .governance_records()
                .map(|(_, name, rules)| (lossy(name), lossy(rules)))
                .collect()
        };
        Ok(states.iter().map(users).collect())
    }

    fn expected(users: &[(&str, &str)]) -> Vec<Vec<(String, String)>> {
        let owned = |(name, rules): &(&str, &str)| ((*name).to_owned(), (*rules).to_owned());
        vec![users.iter().map(owned).collect(), Vec::new()]
    }

    /// A user only another shard has was lost to the node, which said so to
    /// who deleted it, and may have been deleted before that: it comes back
    /// off, for an administrator to decide.
    #[test]
    fn users_a_snapshot_has_in_another_shard_come_back_to_the_first_off() -> TestResult {
        let mut nodes = [Node::start()?, Node::start()?];
        put(&mut nodes[0], "ann", "on nopass ~* &* -@all +ping")?;
        put(&mut nodes[1], "ann", "on nopass ~* &* +@all")?;
        put(&mut nodes[1], "bob", "on nopass ~* &* +@all")?;
        // What shard 0 has of a user is newer than what was left elsewhere.
        let kept = [
            ("ann", "on nopass ~* &* -@all +ping"),
            ("bob", "off nopass ~* &* +@all"),
        ];
        assert_eq!(loaded(nodes)?, expected(&kept));
        Ok(())
    }

    /// Without its `default` a node is open to all, and `default` cannot be
    /// deleted: it comes back as it was.
    #[test]
    fn a_default_user_in_another_shard_comes_back_as_it_was() -> TestResult {
        let mut nodes = [Node::start()?, Node::start()?];
        let rules = "on #pbkdf2-sha256$1$a$b ~* &* +@all";
        put(&mut nodes[1], "default", rules)?;
        let kept = [("default", rules)];
        assert_eq!(loaded(nodes)?, expected(&kept));
        Ok(())
    }

    #[test]
    fn packs_come_back_to_the_first_shard_wherever_their_names_hash_to() -> TestResult {
        let mut nodes = [Node::start()?, Node::start()?];
        let names = ["0192e1a0", "0192e1a1", "0192e1a2", "0192e1a3"];
        let elsewhere = |name: &&str| shard_index(&Partition::parse(name.as_bytes()), 2) == Some(1);
        assert!(names.iter().any(elsewhere), "no name of the second shard");
        for name in names {
            let kept = Some(b"a pack".to_vec());
            nodes[0]
                .state
                .restore_governance(Kind::Pack.tag(), name.as_bytes(), kept)?;
        }
        let kept = names.map(|name| (name, "a pack"));
        assert_eq!(loaded(nodes)?, expected(&kept));
        Ok(())
    }

    fn lossy(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }
}
