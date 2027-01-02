//! What a member takes on when it leads (ADR-014 step 15d): the running
//! limits of the policies as they stand then, also of ones it set itself
//! when it led before.

#[cfg(test)]
mod suite {
    use std::sync::{Arc, mpsc};
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::{self, FlowCommand, Term};
    use wf_application::commands::queue::ClaimFlows;
    use wf_ports::consensus::log::ReplicatedMachine;

    use super::super::Replicas;
    use crate::composition::credit::running;
    use crate::composition::router::Router;
    use crate::composition::{QueueNode, QueueNodeConfig};
    use crate::supervision::shard::Request;
    use crate::supervision::shard::role::Role;
    use crate::supervision::shard::state::PolicyCommand;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const WAIT: Duration = Duration::from_secs(20);

    fn map(key: &str, value: Term) -> Term {
        Term::Map(vec![(key.as_bytes().to_vec(), value)])
    }

    /// Shard 0 takes a policy of type `t` whose state `queued` has
    /// `governance`, as it does when another member set it.
    fn set(router: &Router, governance: Term) -> TestResult {
        let options = Term::Map(vec![
            (b"type".to_vec(), Term::text("t")),
            (
                b"states".to_vec(),
                map("queued", map("governance", governance)),
            ),
        ]);
        let FlowCommand::PolicySet(set) = flow::parse("FLOW.POLICY.SET", &options)? else {
            return Err("not a policy set".into());
        };
        let (told, answer) = mpsc::channel();
        router.send(
            0,
            Request::Policy {
                command: PolicyCommand::Set(set),
                done: Box::new(move |outcome| {
                    let _told = told.send(outcome.map(drop));
                }),
            },
        );
        Ok(answer.recv_timeout(WAIT)??)
    }

    fn lead(member: &Replicas) -> TestResult {
        let (told, answer) = mpsc::channel();
        member.promote(Box::new(move |outcome| {
            let _told = told.send(outcome);
        }));
        Ok(answer.recv_timeout(WAIT)??)
    }

    fn limited(router: &Router) -> TestResult<bool> {
        let claim: ClaimFlows = flow::claim::parse(
            "FLOW.CLAIM_DUE",
            &Term::Map(vec![
                (b"type".to_vec(), Term::text("t")),
                (b"worker".to_vec(), Term::text("w")),
            ]),
        )?
        .request;
        Ok(running::is_governed(&router.running, &claim))
    }

    #[test]
    fn a_member_that_leads_holds_claims_to_the_limits_set_until_then() -> TestResult {
        let path = std::env::temp_dir().join(format!("wf-promoted-{}", std::process::id()));
        let node = QueueNode::open(
            &path,
            QueueNodeConfig {
                shards: 2,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            },
        )?;
        let router = node.router.as_ref().ok_or("running node router")?;
        let member = Replicas::new(Arc::downgrade(router), Role::follower());
        let one = map("limits", map("running", map("limit", Term::Int(1))));
        set(router, one)?;
        lead(&member)?;
        assert!(limited(router)?, "another member set the limit");
        // Another member leads and lifts the limit; then this one again.
        member.demote();
        set(router, Term::Nil)?;
        lead(&member)?;
        assert!(!limited(router)?, "another member lifted the limit");
        drop(node);
        std::fs::remove_dir_all(path)?;
        Ok(())
    }

    fn workers(router: &Router, name: &str, options: Vec<(&str, Term)>) -> TestResult<Term> {
        let options = options.into_iter();
        let options = options.map(|(key, value)| (key.as_bytes().to_vec(), value));
        let FlowCommand::Workers(command) = flow::parse(name, &Term::Map(options.collect()))?
        else {
            return Err("not a command of the workers".into());
        };
        Ok(router.workers.run(&command)?)
    }

    /// Who left while another member led is not there when this one leads
    /// again, and it says that others may be missing (ADR-067).
    #[test]
    fn a_member_that_leads_has_heard_of_no_worker() -> TestResult {
        let path = std::env::temp_dir().join(format!("wf-workers-{}", std::process::id()));
        let config = QueueNodeConfig {
            shards: 2,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&path, config)?;
        let router = node.router.as_ref().ok_or("running node router")?;
        let member = Replicas::new(Arc::downgrade(router), Role::follower());
        lead(&member)?;
        for worker in ["w1", "w2"] {
            let options = vec![
                ("pool", Term::text("gpu")),
                ("worker", Term::text(worker)),
                ("partition_keys", Term::List(vec![Term::text("a")])),
            ];
            workers(router, "FLOW.WORKER_HEARTBEAT", options)?;
        }
        let list = || workers(router, "FLOW.WORKERS", vec![("pool", Term::text("gpu"))]);
        assert_eq!(list()?.get(b"count"), Some(&Term::Int(2)));
        member.demote();
        let kept = list()?.get(b"count").cloned();
        assert_eq!(kept, Some(Term::Int(0)), "it follows and keeps none");
        lead(&member)?;
        assert_eq!(list()?.get(b"count"), Some(&Term::Int(0)));
        assert_eq!(list()?.get(b"settling"), Some(&Term::Bool(true)));
        drop(node);
        std::fs::remove_dir_all(path)?;
        Ok(())
    }

    /// Leading takes the shards' answers, and another member may take over
    /// meanwhile: a round decided after that is never committed.
    #[test]
    fn a_member_that_stops_leading_before_its_shards_serve_does_not_serve() -> TestResult {
        let path = std::env::temp_dir().join(format!("wf-demoted-{}", std::process::id()));
        let config = QueueNodeConfig {
            shards: 2,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&path, config)?;
        let router = node.router.as_ref().ok_or("running node router")?;
        let member = Replicas::new(Arc::downgrade(router), Role::follower());
        // Shard 0 waits here, so the promotion cannot end before the demotion.
        let (open, gate) = mpsc::channel::<()>();
        let done = Box::new(move |_oldest| {
            let _opened = gate.recv_timeout(WAIT);
        });
        router.send(0, Request::OldestDue { done });
        let (told, answer) = mpsc::channel();
        member.promote(Box::new(move |outcome| {
            let _told = told.send(outcome);
        }));
        member.demote();
        open.send(())?;
        answer.recv_timeout(WAIT)??;
        assert!(!member.serves(), "another member leads");

        lead(&member)?;
        assert!(member.serves(), "it leads again later");
        member.demote();
        assert!(!member.serves());
        drop(node);
        std::fs::remove_dir_all(path)?;
        Ok(())
    }

    /// A shard that gets no processor for a while may still decide the round
    /// it is at, so a node that was told to follow, or that it is to stop, says
    /// that it is quiet only once every shard heard it (ADR-020).
    #[test]
    fn a_member_is_quiet_once_every_shard_heard_that_it_follows() -> TestResult {
        let path = std::env::temp_dir().join(format!("wf-quiet-{}", std::process::id()));
        let config = QueueNodeConfig {
            shards: 2,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&path, config)?;
        let router = node.router.as_ref().ok_or("running node router")?;
        let member = Replicas::new(Arc::downgrade(router), Role::follower());
        assert!(member.quiet(), "it never led");
        for stops in [false, true] {
            lead(&member)?;
            assert!(!member.quiet(), "its shards decide");
            // Shard 1 is at a round when the member is told.
            let (open, gate) = mpsc::channel::<()>();
            let done = Box::new(move |_oldest| {
                let _opened = gate.recv_timeout(WAIT);
            });
            router.send(1, Request::OldestDue { done });
            if stops {
                member.stop_serving();
            } else {
                member.demote();
            }
            std::thread::sleep(Duration::from_millis(50));
            assert!(!member.quiet(), "shard 1 has not heard it");
            open.send(())?;
            let until = Instant::now() + WAIT;
            while !member.quiet() {
                assert!(Instant::now() < until, "it never is");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(node);
        std::fs::remove_dir_all(path)?;
        Ok(())
    }
}
