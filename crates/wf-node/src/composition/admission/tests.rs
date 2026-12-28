//! What a node whose memory is almost all used refuses (ADR-056): what only
//! adds to Flows, and never what moves one on to its end.

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::Duration;

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{QueueService, Reply, ServiceError};

    use crate::composition::{QueueNode, QueueNodeConfig, schedule};
    use crate::supervision::pressure::{Level, Resource};

    mod last;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    type Answer = Result<Term, ServiceError>;
    type Fields = Vec<(&'static str, Term)>;

    /// A node in a directory of its own, gone with it.
    struct Opened {
        node: Option<QueueNode>,
        path: PathBuf,
    }

    impl Drop for Opened {
        fn drop(&mut self) {
            self.node = None;
            let _removed = std::fs::remove_dir_all(&self.path);
        }
    }

    impl Opened {
        fn new(name: &str) -> TestResult<Self> {
            let name = format!("wf-admission-{name}-{}", std::process::id());
            let path = std::env::temp_dir().join(name);
            let config = QueueNodeConfig {
                shards: 2,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            };
            let node = Some(QueueNode::open(&path, config)?);
            Ok(Self { node, path })
        }

        fn node(&self) -> TestResult<&QueueNode> {
            Ok(self.node.as_ref().ok_or("closed")?)
        }

        /// Marks how little it has left of `resource`.
        fn has_left(&self, resource: Resource, level: Option<Level>) -> TestResult {
            let router = self.node()?.router.as_ref().ok_or("no router")?;
            router.pressure.mark(resource, level);
            Ok(())
        }

        /// Lets one request of each size that brings a Flow something go
        /// ahead.
        fn let_one(&self) -> TestResult {
            let router = self.node()?.router.as_ref().ok_or("no router")?;
            for resource in [Resource::Memory, Resource::Disk] {
                router.pressure.let_one(resource, [true; 2]);
            }
            Ok(())
        }

        /// Fires what is due, as the schedule thread does; whether any was.
        fn poll(&self) -> TestResult<bool> {
            let router = self.node()?.router.as_ref().ok_or("no router")?;
            Ok(schedule::poll(router))
        }

        fn run(&self, name: &str, fields: &[(&str, Term)]) -> TestResult<Answer> {
            let node = self.node()?;
            let command = flow::parse(name, &map(fields))?;
            answer(|reply| node.execute(command, reply))
        }

        /// The same as one of two requests a client sent together.
        fn run_in_batch(&self, name: &str, fields: &[(&str, Term)]) -> TestResult<Answer> {
            let node = self.node()?;
            let other = flow::parse("FLOW.GET", &map(&[("id", text("none"))]))?;
            let command = flow::parse(name, &map(fields))?;
            answer(|reply| {
                node.execute_batch(vec![(other, Box::new(|_| ())), (command, reply)]);
            })
        }

        /// A new Flow that waits.
        fn waits(&self, id: &str) -> TestResult {
            let fields = [
                ("id", text(id)),
                ("type", text("t")),
                ("partition_key", text("p")),
            ];
            self.run("FLOW.CREATE", &fields)??;
            Ok(())
        }

        /// A new Flow a worker holds: what names it and its lease.
        fn held(&self, id: &str) -> TestResult<Fields> {
            self.waits(id)?;
            self.claim()
        }

        /// Claims one Flow.
        fn claim(&self) -> TestResult<Fields> {
            let fields = [
                ("type", text("t")),
                ("worker", text("w")),
                ("partition_key", text("p")),
            ];
            let claim = flow::claim::parse("FLOW.CLAIM_DUE", &map(&fields))?;
            let node = self.node()?;
            let jobs = answer(|reply| QueueService::claim(node, claim.request, reply))??;
            let job = jobs.into_iter().next().ok_or("nothing claimed")?;
            Ok(vec![
                ("id", Term::Bin(job.id)),
                ("partition_key", text("p")),
                ("lease_token", Term::Bin(job.lease_token)),
                ("fencing_token", Term::Int(i64::try_from(job.fence)?)),
            ])
        }
    }

    fn text(value: &str) -> Term {
        Term::text(value)
    }

    fn map(fields: &[(&str, Term)]) -> Term {
        let entry = |(name, value): &(&str, Term)| (name.as_bytes().to_vec(), value.clone());
        Term::Map(fields.iter().map(entry).collect())
    }

    fn with(base: &Fields, more: &[(&'static str, Term)]) -> Fields {
        base.iter().cloned().chain(more.iter().cloned()).collect()
    }

    fn answer<T: Send + 'static>(
        send: impl FnOnce(Reply<T>),
    ) -> TestResult<Result<T, ServiceError>> {
        let (told, tells) = mpsc::channel();
        send(Box::new(move |result| {
            let _sent = told.send(result);
        }));
        Ok(tells.recv_timeout(Duration::from_secs(10))?)
    }

    /// Every form of what only adds: to the Flow whose lease is `lease`, or to
    /// the node.
    fn adds(lease: &Fields, turn: &str) -> Vec<(&'static str, Fields)> {
        let flow: Fields = lease.iter().take(2).cloned().collect();
        let owner = [
            ("owner_flow_id", text("held")),
            ("partition_key", text("p")),
            ("name", text(turn)),
            ("value", text("v")),
        ];
        let note = [("signal", text("note")), ("idempotency_key", text(turn))];
        let left = [
            ("signal", text("note")),
            ("values", map(&[(&format!("s{turn}"), text("v"))])),
        ];
        vec![
            ("FLOW.VALUE.PUT", owner.to_vec()),
            ("FLOW.VALUE.PUT", vec![("value", text("shared"))]),
            ("FLOW.SIGNAL", with(&flow, &[("signal", text("note"))])),
            ("FLOW.SIGNAL", with(&flow, &note)),
            ("FLOW.SIGNAL", with(&flow, &left)),
            ("FLOW.SCHEDULE.CREATE", daily(turn)),
        ]
    }

    fn approval(id: &str) -> Fields {
        vec![
            ("id", text(id)),
            ("scope", text("refunds")),
            ("flow_id", text("held")),
        ]
    }

    fn daily(id: &str) -> Fields {
        vec![
            ("id", text(id)),
            ("delay_ms", Term::Int(86_400_000)),
            ("target", map(&[("type", text("t"))])),
        ]
    }

    fn reserve(lease: &Fields, key: &str) -> Fields {
        with(
            lease,
            &[
                ("effect_key", text(key)),
                ("effect_type", text("email.send")),
                ("operation_digest", text("digest")),
                ("idempotency_key", text(key)),
            ],
        )
    }

    #[test]
    fn a_node_whose_memory_is_full_takes_nothing_that_only_adds_to_a_flow() -> TestResult {
        let opened = Opened::new("adds")?;
        let lease = opened.held("held")?;
        // Short of memory, it goes on with all but new Flows.
        opened.has_left(Resource::Memory, Some(Level::Short))?;
        for (name, fields) in adds(&lease, "a") {
            let done = opened.run(name, &fields)?;
            assert!(done.is_ok(), "{name} {fields:?}: {done:?}");
        }
        let other = || opened.node().map(|node| node.measure().busy_other);
        assert_eq!(other()?, 0);

        opened.has_left(Resource::Memory, Some(Level::Full))?;
        assert_eq!(
            opened.node()?.measure().full,
            [("memory", true), ("disk", false)]
        );
        for (name, fields) in adds(&lease, "b") {
            let busy = Err(ServiceError::Busy);
            assert_eq!(opened.run(name, &fields)?, busy, "{name} {fields:?}");
            assert_eq!(opened.run_in_batch(name, &fields)?, busy, "{name}");
        }
        assert_eq!(other()?, 12);

        opened.has_left(Resource::Memory, Some(Level::Short))?;
        assert_eq!(
            opened.node()?.measure().full,
            [("memory", false), ("disk", false)]
        );
        for (name, fields) in adds(&lease, "b") {
            let done = opened.run_in_batch(name, &fields)?;
            assert!(done.is_ok(), "{name} {fields:?}: {done:?}");
        }
        Ok(())
    }

    #[test]
    fn a_node_whose_memory_is_full_takes_all_that_moves_a_flow_on() -> TestResult {
        let opened = Opened::new("moves")?;
        let held = opened.held("held")?;
        opened.run("FLOW.EFFECT.RESERVE", &reserve(&held, "sent"))??;
        opened.run("FLOW.APPROVAL.REQUEST", &approval("asked"))??;
        opened.run("FLOW.SCHEDULE.CREATE", &daily("daily"))??;
        opened.waits("other")?;
        opened.waits("paying")?;
        opened.has_left(Resource::Memory, Some(Level::Full))?;
        let taken = |name: &str, fields: &Fields| -> TestResult {
            let done = opened.run(name, fields)?;
            assert!(done.is_ok(), "{name} {fields:?}: {done:?}");
            Ok(())
        };
        // The order that waits for its payment, or it would wait for ever and
        // what it holds would never come free.
        let paid = vec![
            ("id", text("paying")),
            ("partition_key", text("p")),
            ("signal", text("paid")),
            ("if_state", text("queued")),
            ("transition_to", text("paid")),
            ("values", map(&[("receipt", text("R-1"))])),
        ];
        taken("FLOW.SIGNAL", &paid)?;
        // A worker that may not write down what it is about to do does not do
        // it, and its Flow never ends.
        taken("FLOW.EFFECT.RESERVE", &reserve(&held, "charge"))?;
        // What was done outside is noted: it cannot be done again.
        let sent = [
            ("effect_key", text("sent")),
            ("external_id", text("mail-1")),
        ];
        taken("FLOW.EFFECT.CONFIRM", &with(&held, &sent))?;
        // A Flow that has to ask a person cannot end before, nor without the
        // answer.
        taken("FLOW.APPROVAL.REQUEST", &approval("asked now"))?;
        let answer = [("id", text("asked")), ("approver", text("ann"))];
        taken("FLOW.APPROVAL.APPROVE", &answer.to_vec())?;
        // The way to have fewer schedules.
        taken("FLOW.SCHEDULE.DELETE", &vec![("id", text("daily"))])?;
        let longer = [("lease_ms", Term::Int(60_000))];
        taken("FLOW.EXTEND_LEASE", &with(&held, &longer))?;
        let result = [("result", text("done"))];
        taken("FLOW.COMPLETE", &with(&held, &result))?;
        let next = opened.claim()?;
        taken("FLOW.RETRY", &with(&next, &[("error", text("later"))]))?;
        Ok(())
    }
}
