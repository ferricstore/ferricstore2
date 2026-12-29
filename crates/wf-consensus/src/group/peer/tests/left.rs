//! What a member has left (ADR-060): it says so when asked, and takes no
//! entries and no snapshot its disk has no room for.

use openraft::EntryPayload;
use openraft::impls::{Entry, Vote};
use openraft::raft::{AppendEntriesRequest, AppendError};
use openraft::type_config::alias::EntryOf;
use wf_ports::consensus::reserves::{Left, Reserves};

use super::super::super::proposal::Proposal;
use super::super::super::supplies::Need;
use super::super::super::wire::encode_response;
use super::super::left;
use super::*;

const WAIT: Duration = Duration::from_secs(5);

/// A node whose disk is full.
pub(super) struct Full;

impl Reserves for Full {
    fn left(&self) -> Left {
        Left::NONE
    }

    fn take(&self, _bytes: u64) -> bool {
        false
    }

    fn fits(&self, _others: u64, _own: bool) -> bool {
        false
    }
}

/// An append by the leader of a term after every other: `entries` after none.
fn append(entries: Vec<EntryOf<Config>>) -> AppendEntriesRequest<Config> {
    AppendEntriesRequest {
        vote: Vote::new_committed(9, 2),
        prev_log_id: None,
        entries,
        leader_commit: None,
    }
}

#[test]
fn a_member_says_what_it_has_left_and_is_told_what_its_leader_needs() -> TestResult {
    let root = Root::new();
    let supplies = Arc::new(Supplies::of(Arc::new(Full)));
    runtime()?.block_on(async {
        let ballot = Arc::new(Ballot::new(false));
        let served = served_from(&root, (ballot, Arc::clone(&supplies))).await?;
        let mut link = Link::to(Tcp, served.address.clone(), served.own, LIMIT);
        assert_eq!(left(&mut link, Need::None, WAIT).await?, Left::NONE);
        assert_eq!(supplies.needed(), Need::None);
        assert_eq!(left(&mut link, Need::Now, WAIT).await?, Left::NONE);
        assert_eq!(supplies.needed(), Need::Now);
        served.stop().await
    })
}

#[test]
fn a_member_with_a_full_disk_refuses_entries_and_hears_its_leader() -> TestResult {
    let root = Root::new();
    let supplies = Arc::new(Supplies::of(Arc::new(Full)));
    runtime()?.block_on(async {
        let ballot = Arc::new(Ballot::new(false));
        let served = served_from(&root, (ballot, supplies)).await?;
        let mut link = Link::to(Tcp, served.address.clone(), served.own, LIMIT);
        let id = |index| EntryId {
            term: 9,
            node: 2,
            index,
        };
        let entry_at = |index| Entry {
            log_id: codec::log_id(id(index)),
            payload: EntryPayload::Normal(Proposal::of(&[b"change"])),
        };
        let option = || RPCOption::new(WAIT);
        let refused = link
            .append_entries(append(vec![entry_at(0)]), option())
            .await;
        let why = refused.err().ok_or("it took them")?.to_string();
        assert!(why.contains("no room on this member's disk"), "{why}");
        // Entries it has no place for either way: its leader finds out that it
        // is to send a snapshot, which may have room.
        let mut later = append(vec![entry_at(9)]);
        later.prev_log_id = Some(codec::log_id(id(8)));
        let answer = link.append_entries(later, option()).await?;
        let conflicts = matches!(answer, Err(AppendError::Conflict { .. }));
        assert!(conflicts, "{answer:?}");
        let heard = link.append_entries(append(Vec::new()), option()).await?;
        assert!(heard.is_ok(), "{heard:?}");
        let leader = served.raft.current_leader();
        assert_eq!(leader.await, Some(2), "it follows whoever leads");
        served.stop().await
    })
}

/// A release before ADR-060 does not know the question.
#[test]
fn a_member_that_does_not_know_the_question_has_room() -> TestResult {
    runtime()?.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let answers = tokio::spawn(async move {
            for why in ["malformed peer message", "another refusal"] {
                let (mut stream, _) = listener.accept().await?;
                let mut asked = Vec::new();
                frame::read_frame_into(&mut stream, LIMIT, &mut asked).await?;
                let answer = encode_response(&Response::Failed(why.to_owned()))?;
                frame::write_frame(&mut stream, &answer).await?;
            }
            Ok::<_, std::io::Error>(())
        });
        let own = Recipient {
            group: 7,
            member: 2,
        };
        let ask = || Link::to(Tcp, address.clone(), own, LIMIT);
        assert_eq!(left(&mut ask(), Need::Soon, WAIT).await?, Left::AMPLE);
        assert!(left(&mut ask(), Need::Soon, WAIT).await.is_err());
        answers.await??;
        Ok(())
    })
}
