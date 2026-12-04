/*
 * Black-box property tests for `musyawarah::raft::Node`.
 *
 * Every test drives real nodes through the harness in `common/`, whose checker
 * re-verifies after each node step: election safety, at most one granted vote
 * per (voter, term), log matching, leader append-only, leader completeness,
 * state machine safety, in-order applies that never pass the commit index,
 * monotonic terms (across crashes too) and commit indices, and that every
 * message a node sends is consistent with its own state.
 *
 * Scripted tests replay the classic scenarios from the paper (Figure 8, §5.4)
 * and the known implementation mistakes, each once with Bugs::none() and once
 * with the matching bug switched on, to show the scenario really bites.
 *
 * Reproduce one chaos seed:   RAFT_PROPS_SEED=123 cargo test --release --test raft_props chaos
 * Change the number of seeds: RAFT_PROPS_SEEDS=2000 ...
 */
mod common;

use common::*;
use musyawarah::raft::{ELECTION_MAX_MS, HEARTBEAT_MS};
use musyawarah::{Bugs, Command, Entry, Index, Message, Op, Persistent, Role};

fn bug(name: &str) -> Bugs {
    Bugs::from_name(name).expect("known bug name")
}

fn put(term: u64, value: u64) -> Entry {
    Entry { term, cmd: Some(Command { client: 9, seq: value, op: Op::Put { key: 0, value } }) }
}

fn contains_cmd(log: &[Entry], cmd: &Command) -> bool {
    log.iter().any(|e| e.cmd.as_ref() == Some(cmd))
}

// ---- Figure 8 (§5.4.2) -------------------------------------------------------

/// Term-2 entries S1 gets onto S2 only. Far more than any reasonable batch cap,
/// so S1's first catch-up batch to an empty follower holds only term-2 entries.
const OLD_ENTRIES: usize = 200;

/*
 * Figure 8 steps (a) to (c), five nodes. Indices are shifted by the no-op every
 * new leader appends. Ends right after S3 acknowledged S1's first catch-up
 * batch in term 4: entries of term 2 are then stored on S1, S2 and S3 (a
 * majority) while S1's own term-4 no-op is only on S1 and S2.
 */
fn figure8_until_c(bugs: Bugs) -> Cluster {
    let mut c = Cluster::new(5, bugs, 8);
    c.elect(1);
    c.heartbeat(1);

    // (a) S1 leads term 2; its entries reach S2 only.
    c.crash_restart(1);
    c.timeout(1);
    c.deliver_matching(Envelope::is_vote);
    assert_eq!((c.node(1).role(), c.node(1).term()), (Role::Leader, 2), "{}", c.report());
    for _ in 1..OLD_ENTRIES {
        c.propose(1).unwrap();
    }
    c.deliver_matching(|e| e.link(1, 2));
    c.drop_matching(|e| e.from == 1);
    assert_eq!(c.log_of(2), c.log_of(1));
    assert_eq!(c.log_of(3).len(), 1);

    // (b) S1 crashes; S5 wins term 3 with S3 and S4, appends an entry, crashes.
    c.crash(1);
    c.timeout(5);
    c.deliver_matching(Envelope::is_vote);
    assert_eq!((c.node(5).role(), c.node(5).term()), (Role::Leader, 3), "{}", c.report());
    c.propose(5).unwrap();
    c.drop_matching(|e| e.from == 5);
    c.crash(5);

    // (c) S1 restarts. S3 and S4 already voted in term 3, so it wins term 4.
    c.restart(1);
    c.timeout(1);
    c.deliver_matching(Envelope::is_vote);
    assert_eq!(c.node(1).role(), Role::Candidate, "S3 and S4 voted for S5 in term 3\n{}", c.report());
    c.timeout(1);
    c.deliver_matching(Envelope::is_vote);
    assert_eq!((c.node(1).role(), c.node(1).term()), (Role::Leader, 4), "{}", c.report());

    // S2 gets everything; S3 gets exactly the first catch-up batch.
    c.deliver_matching(|e| e.link(1, 2));
    while c.log_of(3).len() == 1 {
        assert!(c.deliver_first(|e| e.link(1, 3)), "S1 stopped talking to S3\n{}", c.report());
    }
    c.deliver_matching(|e| e.is(3, 1));
    c.drop_matching(|e| e.from == 1);

    let s3 = c.log_of(3);
    assert!(
        s3.len() < c.log_of(1).len() && s3.last().map(|e| e.term) == Some(2),
        "precondition: S1's first batch to S3 must carry only term-2 entries (needs a batch cap below {OLD_ENTRIES})\n{}",
        c.report()
    );
    c
}

/// (d): S1 crashes, S5 restarts and runs until it wins (S3 and S4 vote for it).
fn figure8_d_elect_s5(c: &mut Cluster) {
    c.crash(1);
    c.restart(5);
    for _ in 0..2 {
        c.timeout(5);
        c.deliver_matching(Envelope::is_vote);
    }
    assert_eq!(c.node(5).role(), Role::Leader, "S3 (last term 2) and S4 vote for S5 (last term 3)\n{}", c.report());
    c.deliver_all();
    c.heartbeat(5);
}

#[test]
fn figure8_leader_does_not_commit_old_term_entries_by_counting_replicas() {
    let mut c = figure8_until_c(Bugs::none());
    assert_eq!(
        c.node(1).commit_index(),
        0,
        "term-2 entries sit on a majority, but only S1's own term-4 entry may commit them\n{}",
        c.report()
    );
    c.assert_safe();

    // (d) S5 wins and overwrites the term-2 entries: legal, they never committed.
    figure8_d_elect_s5(&mut c);
    assert_eq!(term_at(c.log_of(3), 2), Some(3), "{}", c.report());
    assert_eq!(c.log_of(2), c.log_of(5));
    assert!(c.node(5).commit_index() >= 4, "{}", c.report());
    c.assert_safe();
}

#[test]
fn figure8_bug_commit_old_term_commits_by_counting_then_loses_the_entries() {
    let mut c = figure8_until_c(bug("commit-old-term"));
    let batch = c.log_of(3).len() as Index;
    assert_eq!(c.node(1).commit_index(), batch, "the bug counts S1+S2+S3 for term-2 entries\n{}", c.report());
    assert_eq!(c.applied_indices(1).len() as Index, batch);
    assert_eq!(c.kinds(), vec![Kind::CommitOldTerm], "the rule check sees it at once\n{}", c.report());

    figure8_d_elect_s5(&mut c);
    assert!(c.has_violation(Kind::LeaderCompleteness), "{}", c.report());
    assert!(
        c.has_violation(Kind::StateMachine),
        "S5 applies a term-3 entry where S1 applied a term-2 one\n{}",
        c.report()
    );
}

#[test]
fn figure8_e_current_term_entry_on_a_majority_protects_the_old_ones() {
    let mut c = figure8_until_c(Bugs::none());
    // (e) S1 finishes catching S3 up, so its term-4 no-op is on S1, S2 and S3.
    c.fire(1);
    c.deliver_matching(|e| e.link(1, 2) || e.link(1, 3));
    c.drop_matching(|e| e.from == 1);
    let last = c.log_of(1).len() as Index;
    assert_eq!(c.node(1).commit_index(), last, "{}", c.report());
    c.fire(1);
    c.deliver_matching(|e| e.link(1, 2) || e.link(1, 3));
    c.drop_matching(|e| e.from == 1);

    c.crash(1);
    c.restart(5);
    for _ in 0..4 {
        c.timeout(5);
        c.deliver_matching(Envelope::is_vote);
        assert_ne!(c.node(5).role(), Role::Leader, "S2 and S3 hold a later last term than S5\n{}", c.report());
    }
    c.elect(2);
    c.heartbeat(2);
    for id in [2, 3, 4, 5] {
        assert_eq!(&c.log_of(id)[..last as usize], &c.log_of(2)[..last as usize]);
        assert_eq!(term_at(c.log_of(id), 2), Some(2), "n{id}\n{}", c.report());
    }
    c.assert_safe();
}

// ---- votes: forget_vote and skip_log_check -----------------------------------

/*
 * S2 votes for S1 in term 1, crashes and restarts before the vote reaches S1.
 * S3 then campaigns in the same term 1 and asks S2 again.
 */
fn double_vote_scenario(bugs: Bugs) -> Cluster {
    let mut c = Cluster::new(3, bugs, 4);
    c.timeout(1);
    assert!(c.deliver_first(|e| e.is_vote_req() && e.is(1, 2)));
    assert_eq!(c.queued_vote(2, 1), Some(true));
    c.drop_matching(|e| e.is(1, 3));
    c.crash_restart(2);

    c.timeout(3);
    assert_eq!((c.node(3).role(), c.node(3).term()), (Role::Candidate, 1));
    assert!(c.deliver_first(|e| e.is_vote_req() && e.is(3, 2)));
    assert!(c.deliver_first(|e| e.is(2, 3)));
    assert!(c.deliver_first(|e| e.is(2, 1)));
    c
}

#[test]
fn restarted_voter_does_not_vote_twice_in_one_term() {
    let mut c = double_vote_scenario(Bugs::none());
    assert_eq!(c.node(3).role(), Role::Candidate, "{}", c.report());
    assert_eq!(c.node(1).role(), Role::Leader, "{}", c.report());
    c.deliver_all();
    // The candidate of the same term steps aside once it hears from the leader.
    assert_eq!((c.node(3).role(), c.node(3).leader_hint()), (Role::Follower, Some(1)));
    c.assert_safe();
}

#[test]
fn bug_forget_vote_gives_two_leaders_in_one_term() {
    let c = double_vote_scenario(bug("forget-vote"));
    assert!(c.has_violation(Kind::DoubleVote), "{}", c.report());
    assert!(c.has_violation(Kind::TwoLeaders), "{}", c.report());
}

/*
 * S1 commits an entry with S2 while S3 is cut off with an empty log. S1 then
 * crashes and S3, back on the network, keeps campaigning against S2.
 */
fn stale_candidate_scenario(bugs: Bugs) -> Cluster {
    let mut c = Cluster::new(3, bugs, 5);
    c.isolate(&[3]);
    c.elect(1);
    c.propose(1).unwrap();
    c.deliver_all();
    c.heartbeat(1);
    assert_eq!((c.node(1).commit_index(), c.node(2).commit_index()), (2, 2), "{}", c.report());
    c.crash(1);
    c.heal();
    for _ in 0..3 {
        if c.node(3).role() == Role::Leader {
            break;
        }
        c.timeout(3);
        c.deliver_all();
    }
    c
}

#[test]
fn stale_candidate_cannot_win_against_an_up_to_date_voter() {
    let c = stale_candidate_scenario(Bugs::none());
    assert_ne!(c.node(3).role(), Role::Leader, "{}", c.report());
    assert_eq!(c.log_of(2).len(), 2);
    c.assert_safe();
}

#[test]
fn bug_skip_log_check_lets_a_stale_candidate_erase_committed_entries() {
    let c = stale_candidate_scenario(bug("skip-log-check"));
    assert_eq!(c.node(3).role(), Role::Leader, "{}", c.report());
    assert!(c.has_violation(Kind::LeaderCompleteness), "{}", c.report());
    assert!(c.has_violation(Kind::StateMachine), "{}", c.report());
}

#[test]
fn vote_goes_by_last_term_first_then_by_length() {
    let disk = |log: Vec<Entry>| Persistent { term: 3, voted_for: None, log };
    let mut c = Cluster::with_disks(
        vec![
            disk(vec![put(1, 1), put(1, 2), put(1, 3), put(1, 4)]), // longest, but oldest last term
            disk(vec![put(1, 1), put(3, 5)]),
            disk(vec![put(1, 1), put(3, 5), put(3, 6)]), // same last term as S2, longer
        ],
        Bugs::none(),
        15,
    );

    c.timeout(1);
    c.deliver_matching(Envelope::is_vote_req);
    assert_eq!(c.queued_vote(2, 1), Some(false), "S1's last term 1 is older than S2's 3");
    assert_eq!(c.queued_vote(3, 1), Some(false));
    c.deliver_all();

    c.timeout(2);
    c.deliver_matching(Envelope::is_vote_req);
    assert_eq!(c.queued_vote(1, 2), Some(true), "a later last term beats a longer log");
    assert_eq!(c.queued_vote(3, 2), Some(false), "same last term, shorter log");
    c.deliver_all();
    assert_eq!(c.node(2).role(), Role::Leader, "{}", c.report());
    c.heartbeat(2);
    assert_eq!(c.log_of(1), c.log_of(2));
    assert_eq!(c.log_of(3), c.log_of(2), "S3's uncommitted 3:v6 is replaced");
    c.assert_safe();
}

#[test]
fn duplicated_vote_is_counted_once() {
    let mut c = Cluster::new(5, Bugs::none(), 10);
    c.timeout(1);
    assert!(c.deliver_first(|e| e.is(1, 2)));
    c.duplicate_matching(|e| e.is(2, 1));
    c.duplicate_matching(|e| e.is(2, 1));
    assert_eq!(c.deliver_matching(|e| e.is(2, 1)), 4);
    assert_eq!(c.node(1).role(), Role::Candidate, "one voter plus itself is 2 of 5\n{}", c.report());
    assert!(c.deliver_first(|e| e.is(1, 3)));
    assert!(c.deliver_first(|e| e.is(3, 1)));
    assert_eq!(c.node(1).role(), Role::Leader, "{}", c.report());
    c.assert_safe();
}

#[test]
fn vote_from_an_earlier_candidacy_does_not_count() {
    let mut c = Cluster::new(3, Bugs::none(), 16);
    c.timeout(1);
    assert!(c.deliver_first(|e| e.is(1, 2)));
    assert_eq!(c.queued_vote(2, 1), Some(true));
    c.drop_matching(|e| e.from == 1);
    // S1 times out again before the term-1 vote arrives.
    c.timeout(1);
    assert_eq!(c.node(1).term(), 2);
    c.drop_matching(|e| e.from == 1);
    assert!(c.deliver_first(|e| e.is(2, 1)));
    assert_eq!(c.node(1).role(), Role::Candidate, "a term-1 vote must not elect a term-2 candidate\n{}", c.report());
    c.assert_safe();
}

// ---- replication: stale, reordered and duplicated messages --------------------

#[test]
fn late_success_response_does_not_move_match_index_backwards() {
    let mut c = Cluster::new(5, Bugs::none(), 3);
    c.elect(1);
    c.heartbeat(1);
    c.propose(1).unwrap(); // index 2
    assert!(c.deliver_first(|e| e.is(1, 2) && e.covers(2)));
    c.propose(1).unwrap(); // index 3
    assert!(c.deliver_first(|e| e.is(1, 2) && e.covers(3)), "{}", c.report());

    // S2's acks arrive newest first.
    assert!(c.deliver_first(|e| e.is(2, 1) && e.acks(3)));
    assert!(c.deliver_first(|e| e.is(2, 1) && e.acks(2)));
    assert_eq!(c.node(1).commit_index(), 1);

    // S3 catches up; S1, S2 and S3 now hold index 3.
    c.deliver_matching(|e| e.is(1, 3) && e.is_append());
    assert_eq!(c.log_of(3), c.log_of(1));
    assert!(c.deliver_first(|e| e.is(3, 1) && e.acks(3)));
    assert_eq!(c.node(1).commit_index(), 3, "S2's late ack for 2 must not undo its ack for 3\n{}", c.report());
    c.assert_safe();
}

#[test]
fn duplicated_success_response_is_counted_once() {
    let mut c = Cluster::new(5, Bugs::none(), 9);
    c.elect(1);
    c.heartbeat(1);
    c.propose(1).unwrap();
    assert!(c.deliver_first(|e| e.is(1, 2) && e.is_append()));
    c.duplicate_matching(|e| e.is(2, 1));
    c.duplicate_matching(|e| e.is(2, 1));
    assert_eq!(c.deliver_matching(|e| e.is(2, 1)), 4);
    assert_eq!(c.node(1).commit_index(), 1, "S1 and S2 are 2 of 5, however often S2 says so\n{}", c.report());
    assert!(c.deliver_first(|e| e.is(1, 3) && e.is_append()));
    assert!(c.deliver_first(|e| e.is(3, 1)));
    assert_eq!(c.node(1).commit_index(), 2);
    c.assert_safe();
}

#[test]
fn reordered_and_duplicated_appends_never_truncate_the_follower() {
    let mut c = Cluster::new(3, Bugs::none(), 11);
    c.elect(1);
    c.heartbeat(1);
    for _ in 0..3 {
        c.propose(1).unwrap(); // indices 2, 3, 4
    }
    c.drop_matching(|e| e.is(1, 3));
    let oldest = c.queue.iter().find(|e| e.is(1, 2) && e.covers(2)).cloned().expect("append for index 2");
    c.duplicate_matching(|e| e.is(1, 2));

    for i in 2..=4 {
        assert!(c.deliver_first(|e| e.is(1, 2) && e.covers(i)), "{}", c.report());
    }
    assert_eq!(c.log_of(2), c.log_of(1));
    for i in (2..=4).rev() {
        assert!(c.deliver_first(|e| e.is(1, 2) && e.covers(i)));
        assert_eq!(c.log_of(2), c.log_of(1), "a duplicate of the append for {i} cut the log\n{}", c.report());
    }
    for i in (2..=4).rev() {
        while c.deliver_first(|e| e.is(2, 1) && e.acks(i)) {}
    }
    assert_eq!(c.node(1).commit_index(), 4, "{}", c.report());
    c.heartbeat(1);
    assert_eq!(c.node(2).commit_index(), 4);

    // A very old copy of the first append (leader_commit 1) shows up again.
    c.inject(oldest.from, oldest.to, oldest.msg);
    c.deliver_all();
    assert_eq!(c.log_of(2), c.log_of(1));
    assert_eq!(c.node(2).commit_index(), 4);
    c.assert_safe();
}

#[test]
fn append_from_a_deposed_leader_is_rejected_and_truncates_nothing() {
    let mut c = Cluster::new(3, Bugs::none(), 12);
    c.elect(1);
    c.heartbeat(1);
    let x = c.propose(1).unwrap(); // its appends stay in flight

    c.timeout(2);
    assert!(c.deliver_first(|e| e.is_vote_req() && e.is(2, 3)));
    assert!(c.deliver_first(|e| e.is(3, 2)));
    assert_eq!((c.node(2).role(), c.node(2).term()), (Role::Leader, 2), "{}", c.report());
    c.propose(2).unwrap();
    c.deliver_matching(|e| e.link(2, 3));
    c.fire(2);
    c.deliver_matching(|e| e.link(2, 3));
    assert_eq!(c.node(3).commit_index(), 3, "{}", c.report());

    let before = c.log_of(3).to_vec();
    assert!(c.deliver_first(|e| e.is(1, 3) && e.is_append()));
    assert_eq!(c.log_of(3), &before[..], "a term-1 append reached a term-2 follower\n{}", c.report());
    assert!(c.deliver_first(|e| e.is(3, 1)));
    assert_eq!((c.node(1).role(), c.node(1).term()), (Role::Follower, 2), "the rejection carries term 2");

    c.deliver_all();
    c.heartbeat(2);
    for id in 1..=3 {
        assert_eq!(c.log_of(id), c.log_of(2));
        assert!(!contains_cmd(c.log_of(id), &x), "S1's uncommitted entry is gone");
    }
    c.assert_safe();
}

#[test]
fn minority_side_of_a_partition_never_commits() {
    let mut c = Cluster::new(5, Bugs::none(), 13);
    c.elect(1);
    c.heartbeat(1);
    c.isolate(&[1, 2]);
    let x = c.propose(1).unwrap();
    c.propose(1).unwrap();
    c.deliver_all();
    c.heartbeat(1);
    assert_eq!(c.node(1).commit_index(), 1, "{}", c.report());

    c.elect(3);
    let z = c.propose(3).unwrap();
    c.deliver_all();
    c.heartbeat(3);
    assert!(!c.committed_everywhere(&z), "S1 and S2 are cut off");
    assert_eq!(c.node(3).commit_index(), 3);

    c.heal();
    c.heartbeat(3);
    c.heartbeat(3);
    assert!(c.committed_everywhere(&z), "{}", c.report());
    for id in 1..=5 {
        assert_eq!(c.log_of(id), c.log_of(3));
        assert!(!contains_cmd(c.log_of(id), &x));
    }
    c.assert_safe();
}

/*
 * A follower holds a stale, uncommitted entry at index 3. The leader's index 3
 * differs and is committed. A Figure 2 leader whose nextIndex for that
 * follower is 3 sends an empty heartbeat with prev_log_index 2. This leader
 * pipelines and never sends one, so the message is crafted; any correct
 * follower must handle it.
 */
fn unchecked_tail_scenario(bugs: Bugs) -> Cluster {
    let mut c = Cluster::new(5, bugs, 6);
    c.elect(1);
    c.propose(1).unwrap();
    c.deliver_all();
    c.heartbeat(1);
    c.propose(1).unwrap(); // index 3, reaches S3 only
    c.deliver_matching(|e| e.link(1, 3));
    c.drop_matching(|e| e.from == 1);
    c.crash(1);

    c.isolate(&[3]);
    c.elect(2);
    c.heartbeat(2);
    assert_eq!(c.node(2).commit_index(), 3, "{}", c.report());
    assert_eq!(term_at(c.log_of(2), 3), Some(2));
    c.heal();
    let leader_commit = c.node(2).commit_index();
    c.inject(
        2,
        3,
        Message::AppendEntries {
            term: 2,
            leader: 2,
            prev_log_index: 2,
            prev_log_term: 1,
            entries: vec![],
            leader_commit,
        },
    );
    assert!(c.deliver_first(|e| e.is(2, 3)));
    c
}

#[test]
fn follower_commits_only_the_prefix_the_append_checked() {
    let mut c = unchecked_tail_scenario(Bugs::none());
    assert_eq!(c.node(3).commit_index(), 2, "index 3 on S3 was not checked by that append\n{}", c.report());
    c.assert_safe();
    c.deliver_all();
    c.heartbeat(2);
    assert_eq!(c.log_of(3), c.log_of(2));
    assert_eq!(c.node(3).commit_index(), 3);
    c.assert_safe();
}

#[test]
fn bug_trust_leader_commit_applies_an_unchecked_stale_entry() {
    let c = unchecked_tail_scenario(bug("trust-leader-commit"));
    assert_eq!(c.node(3).commit_index(), 3, "{}", c.report());
    assert!(c.has_violation(Kind::StateMachine), "{}", c.report());
}

/*
 * The same mistake, reached with no crafted message. S3 holds 200 term-2
 * entries (indices 11..=210), the next leader S5 only the first 190. S5
 * commits its term-3 no-op at 201 with S2 and S4, then meets S3: S3's
 * rejection hint skips its whole term-2 run, so S5's first batch starts inside
 * that run and, capped in size, ends before S3's 10 stale entries. Only the
 * batch was checked, so only the batch may be committed.
 */
fn capped_batch_scenario(bugs: Bugs) -> Cluster {
    let mut c = Cluster::new(5, bugs, 17);
    c.elect(1);
    for _ in 0..9 {
        c.propose(1).unwrap();
    }
    c.deliver_all();
    c.heartbeat(1);

    c.crash_restart(1);
    c.timeout(1);
    c.deliver_matching(Envelope::is_vote);
    assert_eq!((c.node(1).role(), c.node(1).term()), (Role::Leader, 2), "{}", c.report());
    for _ in 1..200 {
        c.propose(1).unwrap();
    }
    c.deliver_matching(|e| e.link(1, 3));
    while c.log_of(5).len() < 200 {
        assert!(c.deliver_first(|e| e.is(1, 5) && e.is_append()), "{}", c.report());
    }
    c.drop_matching(|e| e.from == 1 || e.to == 1);
    c.crash(1);

    c.isolate(&[3]);
    c.timeout(5);
    c.deliver_all();
    c.heartbeat(5);
    assert_eq!((c.node(5).term(), c.node(5).commit_index()), (3, 201), "{}", c.report());

    c.heal();
    c.fire(5);
    c.drop_matching(|e| !e.is(5, 3));
    for _ in 0..3 {
        assert!(c.deliver_first(|e| e.link(5, 3)), "{}", c.report());
    }
    assert_eq!(
        c.log_of(3).len(),
        210,
        "precondition: S5's first batch to S3 must end inside the shared term-2 run (needs a batch cap below 190)\n{}",
        c.report()
    );
    c
}

#[test]
fn follower_does_not_commit_stale_entries_past_a_capped_batch() {
    let mut c = capped_batch_scenario(Bugs::none());
    assert!(c.node(3).commit_index() < 201, "{}", c.report());
    c.assert_safe();
    c.deliver_all();
    c.heartbeat(5);
    assert_eq!(c.log_of(3), c.log_of(5));
    assert_eq!(c.node(3).commit_index(), 201);
    c.assert_safe();
}

#[test]
fn bug_trust_leader_commit_commits_stale_entries_past_a_capped_batch() {
    let c = capped_batch_scenario(bug("trust-leader-commit"));
    assert!(c.has_violation(Kind::StateMachine), "{}", c.report());
}

// ---- crashes ------------------------------------------------------------------

#[test]
fn whole_cluster_restart_keeps_disk_state_and_reapplies_the_same_entries() {
    let mut c = Cluster::new(3, Bugs::none(), 14);
    c.elect(2);
    for _ in 0..3 {
        c.propose(2).unwrap();
    }
    c.deliver_all();
    c.heartbeat(2);
    let disks: Vec<Persistent> = (1..=3).map(|id| c.node(id).persistent()).collect();
    for id in 1..=3 {
        assert_eq!((disks[id as usize - 1].term, disks[id as usize - 1].voted_for), (1, Some(2)), "n{id}");
    }
    let applied_before = c.applied.clone();
    assert!(applied_before.iter().all(|a| a.len() == 4), "{}", c.report());

    for id in 1..=3 {
        c.crash(id);
    }
    for id in 1..=3 {
        c.restart(id);
        let n = c.node(id);
        assert_eq!(n.persistent(), disks[id as usize - 1]);
        assert_eq!((n.role(), n.commit_index()), (Role::Follower, 0));
    }

    // The term-1 vote for S2 survived: S3 cannot get S1's vote in term 1.
    c.inject(3, 1, Message::RequestVote { term: 1, candidate: 3, last_log_index: 99, last_log_term: 1 });
    assert!(c.deliver_first(|e| e.is(3, 1)));
    assert_eq!(c.queued_vote(1, 3), Some(false));
    c.drop_matching(|_| true);

    c.elect(1);
    c.heartbeat(1);
    for (id, before) in applied_before.iter().enumerate() {
        assert_eq!(&c.applied[id][..before.len()], &before[..], "n{} re-applied different entries", id + 1);
    }
    c.assert_safe();
}

// ---- liveness on a reliable network --------------------------------------------

fn reliable(n: u8, seed: u64) -> Cluster {
    let mut c = Cluster::new(n, Bugs::none(), seed);
    c.latency = (1, 10);
    c
}

#[test]
fn reliable_network_elects_a_leader_within_a_few_timeouts() {
    let (mut worst, mut total, mut runs) = (0, 0, 0);
    for n in [3, 5] {
        for seed in 0..100 {
            let mut c = reliable(n, seed);
            let took = c
                .run_until(10 * ELECTION_MAX_MS, Cluster::settled)
                .unwrap_or_else(|| panic!("no settled leader in {} ms\n{}", 10 * ELECTION_MAX_MS, c.report()));
            c.assert_safe();
            worst = worst.max(took);
            total += took;
            runs += 1;
        }
    }
    eprintln!("leader settled: mean {} ms, worst {worst} ms over {runs} runs", total / runs);
    assert!(total / runs <= 2 * ELECTION_MAX_MS, "mean time to a leader {} ms", total / runs);
}

#[test]
fn leader_keeps_its_term_on_a_reliable_network() {
    for n in [3, 5] {
        for seed in 0..20 {
            let mut c = reliable(n, seed);
            c.run_until(10 * ELECTION_MAX_MS, Cluster::settled).expect("a leader");
            let leader = c.leader().unwrap();
            let term = c.node(leader).term();
            c.run_until(10_000, |_| false);
            for id in 1..=n {
                assert_eq!(c.node(id).term(), term, "spurious election on a healthy network\n{}", c.report());
            }
            assert_eq!(c.leader(), Some(leader));
            c.assert_safe();
        }
    }
}

#[test]
fn proposals_commit_and_apply_in_the_same_order_everywhere() {
    for n in [3, 5] {
        for seed in 0..30 {
            let mut c = reliable(n, 100 + seed);
            c.run_until(10 * ELECTION_MAX_MS, Cluster::settled).expect("a leader");
            let leader = c.leader().unwrap();
            let cmds: Vec<Command> = (0..5).map(|_| c.propose(leader).unwrap()).collect();
            let took = c.run_until(6 * HEARTBEAT_MS, |c| cmds.iter().all(|cmd| c.committed_everywhere(cmd)));
            assert!(took.is_some(), "five proposals not applied everywhere in {} ms\n{}", 6 * HEARTBEAT_MS, c.report());
            for id in 2..=n {
                let (a, b) = (&c.applied[0], &c.applied[id as usize - 1]);
                let k = a.len().min(b.len());
                assert_eq!(a[..k], b[..k]);
            }
            c.assert_safe();
        }
    }
}

#[test]
fn new_leader_takes_over_after_the_leader_crashes() {
    for n in [3, 5] {
        for seed in 0..30 {
            let mut c = reliable(n, 200 + seed);
            c.run_until(10 * ELECTION_MAX_MS, Cluster::settled).expect("a leader");
            let old = c.leader().unwrap();
            let first = c.propose(old).unwrap();
            c.run_until(6 * HEARTBEAT_MS, |c| c.committed_everywhere(&first)).expect("first command commits");

            c.crash(old);
            let took = c.run_until(10 * ELECTION_MAX_MS, |c| c.settled());
            assert!(took.is_some(), "no new leader\n{}", c.report());
            let new = c.leader().unwrap();
            assert!(contains_cmd(c.node(new).log(), &first));
            let second = c.propose(new).unwrap();
            c.run_until(6 * HEARTBEAT_MS, |c| c.committed_everywhere(&second)).expect("second command commits");

            c.restart(old);
            let caught_up = c.run_until(2 * ELECTION_MAX_MS, |c| c.committed_everywhere(&second));
            assert!(caught_up.is_some(), "restarted n{old} did not catch up\n{}", c.report());
            c.assert_safe();
        }
    }
}

// ---- chaos --------------------------------------------------------------------

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

fn chaos_seeds() -> std::ops::Range<u64> {
    match env_u64("RAFT_PROPS_SEED") {
        Some(seed) => seed..seed + 1,
        None => 0..env_u64("RAFT_PROPS_SEEDS").unwrap_or(500),
    }
}

/// Runs every seed with Bugs::none(), panics on the first failure, and
/// returns (terms led, committed indices, runs with >= 3 leaders and >= 2 crashes).
fn chaos_suite(profile: Profile, name: &str) -> (usize, usize, usize) {
    let seeds = chaos_seeds();
    let (mut terms, mut committed, mut busy) = (0, 0, 0);
    for seed in seeds.clone() {
        let o = chaos(seed, Bugs::none(), profile, true);
        if let Some(report) = o.failure {
            panic!("{name} chaos seed {seed} failed (rerun with RAFT_PROPS_SEED={seed})\n{report}");
        }
        terms += o.terms_led;
        committed += o.committed;
        busy += usize::from(o.terms_led >= 3 && o.crashes >= 2);
    }
    let runs = (seeds.end - seeds.start) as usize;
    eprintln!("{name} chaos: {runs} runs, {terms} terms with a leader, {committed} committed indices, {busy} runs with >=3 leaders and >=2 crashes");
    (terms / runs, committed / runs, busy * 100 / runs)
}

#[test]
fn chaos_harsh_faults_keep_every_safety_property_and_recover() {
    let (terms, committed, busy_pct) = chaos_suite(Profile::HARSH, "harsh");
    // Guard against a vacuous run: the schedules must actually churn.
    if env_u64("RAFT_PROPS_SEED").is_none() {
        assert!(terms >= 2 && committed >= 10 && busy_pct >= 25, "harsh chaos is too tame");
    }
}

#[test]
fn chaos_long_logs_keep_every_safety_property_and_recover() {
    let (terms, committed, _) = chaos_suite(Profile::LONG_LOGS, "long-logs");
    if env_u64("RAFT_PROPS_SEED").is_none() {
        assert!(terms >= 3 && committed >= 100, "long-logs chaos is too tame");
    }
}

#[test]
fn chaos_runs_replay_exactly_from_their_seed() {
    let run = |seed| chaos(seed, Bugs::none(), Profile::HARSH, true).digest;
    for seed in [1, 42, 777] {
        assert_eq!(run(seed), run(seed), "seed {seed} ran differently twice");
    }
    assert_ne!(run(1), run(2));
}

/*
 * The checker is only worth something if it notices real mistakes: with each
 * bug switched on, some seed within the budget must fail. Vote bugs show under
 * harsh faults; the commit bugs need logs longer than one batch.
 */
#[test]
fn chaos_checker_catches_every_switched_on_bug() {
    let seeds = 0..env_u64("RAFT_PROPS_SEEDS").unwrap_or(500);
    let cases = [
        ("forget-vote", Profile::HARSH),
        ("skip-log-check", Profile::HARSH),
        ("commit-old-term", Profile::LONG_LOGS),
        ("trust-leader-commit", Profile::LONG_LOGS),
    ];
    for (name, profile) in cases {
        let caught = seeds.clone().map(|s| chaos(s, bug(name), profile, false)).find(|o| o.failure.is_some());
        match caught {
            Some(o) => eprintln!("{name}: caught at seed {} as {:?}", o.seed, o.kinds),
            None => panic!("{name} slipped through {} chaos seeds", seeds.end - seeds.start),
        }
    }
}

// ---- robustness ------------------------------------------------------------------

/*
 * No correct leader sends this (prev_log_index 0 always carries term 0), so it
 * is not a Raft safety matter, but a node should survive it. An earlier
 * version underflowed computing the rejection hint.
 */
#[test]
fn malformed_append_with_prev_index_zero_does_not_panic() {
    let mut c = Cluster::new(3, Bugs::none(), 18);
    c.inject(
        1,
        2,
        Message::AppendEntries {
            term: 1,
            leader: 1,
            prev_log_index: 0,
            prev_log_term: 5,
            entries: vec![],
            leader_commit: 0,
        },
    );
    c.deliver_all();
    assert_eq!(c.log_of(2).len(), 0);
}
