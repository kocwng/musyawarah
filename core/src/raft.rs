/*
 * One Raft node as a pure, deterministic state machine, built on Figure 2 of
 * "In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout).
 *
 * The node never touches IO, a clock or threads. Time arrives through `now`,
 * randomness comes from the node's own `Rng`, and every effect leaves as an
 * `Output` for the simulator to carry out. Same inputs, same outputs, always.
 *
 * Where it goes beyond the bare Figure 2 rules, on purpose:
 *   - A new leader appends a no-op entry of its term (§8), so entries left
 *     by earlier terms commit without waiting for a client.
 *   - A rejecting follower sends a hint: the index just before its first
 *     entry of the conflicting term, or its last index (end of §5.3),
 *     never below its own commit index. The leader skips back by that much
 *     instead of one entry per round trip.
 *   - The leader pipelines optimistically, advancing next_index as it sends.
 *     After a rejection it probes instead: one batch at a time from the
 *     retry point, resent by the heartbeat, until a success confirms it.
 *   - AppendEntries carries at most `max_batch` entries (configurable).
 *   - A candidate resends RequestVote every heartbeat interval to peers that
 *     have not answered, since §5.1 retries RPCs that get no response.
 *
 * Not implemented: PreVote, CheckQuorum (leader leases), log compaction and
 * snapshots (§7), and membership changes (§6). The cluster is fixed.
 */
use std::collections::BTreeMap;

use crate::rng::Rng;
use crate::types::*;

pub const HEARTBEAT_MS: Time = 50;
pub const ELECTION_MIN_MS: Time = 150;
pub const ELECTION_MAX_MS: Time = 300;

/*
 * Default for the most entries one AppendEntries carries, so catching up a
 * far-behind follower is a stream of modest messages rather than one huge
 * one. Real systems cap batches by bytes, so with large entries a batch can
 * be a single entry; the simulator varies it per seed for that reason.
 */
pub const DEFAULT_MAX_BATCH: Index = 64;

/// The leader's view of one follower (§5.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Progress {
    /// Next index to send. Advanced optimistically on send while pipelining,
    /// pulled back when the follower rejects.
    next_index: Index,
    /// Highest index known to be replicated there. Never decreases in a term.
    match_index: Index,
    /*
     * Set by a rejection, cleared once a success confirms the entry before
     * next_index. While probing, sends don't advance next_index: the same
     * batch goes out again (the heartbeat resends it) until it is answered,
     * so a duplicate rejection names the retry point we already hold.
     */
    probing: bool,
}

#[derive(Clone, Debug)]
pub struct Node {
    id: NodeId,
    /// Every other member of the cluster, sorted.
    others: Vec<NodeId>,
    rng: Rng,
    bugs: Bugs,

    // Persistent state.
    term: Term,
    voted_for: Option<NodeId>,
    log: Vec<Entry>,

    // Volatile state.
    role: Role,
    commit_index: Index,
    last_applied: Index,
    leader_hint: Option<NodeId>,
    election_deadline: Time,
    heartbeat_deadline: Time,
    /// Candidate only: who granted us their vote this term, self included.
    votes: Vec<NodeId>,
    /// Candidate only: peers that answered our RequestVote this term, either
    /// way. The rest get it again every HEARTBEAT_MS.
    answered: Vec<NodeId>,
    /// Leader only: replication progress per follower.
    progress: BTreeMap<NodeId, Progress>,

    /// Effects of the step in progress, handed out when the step returns.
    out: Vec<Output>,
    max_batch: Index,
}

impl Node {
    /// `peers` holds every node id in the cluster, including `id`.
    pub fn new(id: NodeId, peers: Vec<NodeId>, disk: Persistent, now: Time, rng: Rng, bugs: Bugs) -> Node {
        let mut others: Vec<NodeId> = peers.into_iter().filter(|&p| p != id).collect();
        others.sort_unstable();
        others.dedup();

        let mut node = Node {
            id,
            others,
            rng,
            bugs,
            term: disk.term,
            voted_for: disk.voted_for,
            log: disk.log,
            role: Role::Follower,
            commit_index: 0,
            last_applied: 0,
            leader_hint: None,
            election_deadline: now,
            heartbeat_deadline: now,
            votes: Vec::new(),
            answered: Vec::new(),
            progress: BTreeMap::new(),
            out: Vec::new(),
            max_batch: DEFAULT_MAX_BATCH,
        };
        node.reset_election_timer(now);
        node
    }

    /// Cap on entries per AppendEntries (at least 1). Configuration, not
    /// state: it isn't persisted and must be set again after a restart.
    pub fn set_max_batch(&mut self, max_batch: Index) {
        self.max_batch = max_batch.max(1);
    }

    pub fn handle_message(&mut self, now: Time, from: NodeId, msg: Message) -> Vec<Output> {
        // §5.1: a higher term means our view is stale, a lower one the sender's.
        if msg.term() > self.term {
            self.adopt_term(now, msg.term());
        }
        if msg.term() < self.term {
            self.reject_stale(from, &msg);
            return self.take_output();
        }

        match msg {
            Message::RequestVote { candidate, last_log_index, last_log_term, .. } => {
                self.on_request_vote(now, candidate, last_log_index, last_log_term)
            }
            Message::RequestVoteResp { granted, .. } => self.on_vote_response(now, from, granted),
            Message::AppendEntries { leader, prev_log_index, prev_log_term, entries, leader_commit, .. } => {
                self.on_append_entries(now, leader, prev_log_index, prev_log_term, entries, leader_commit)
            }
            Message::AppendEntriesResp { success, match_index, .. } => {
                self.on_append_response(from, success, match_index)
            }
        }
        self.take_output()
    }

    /// Called by the simulator once `now >= self.next_deadline()`.
    pub fn handle_timer(&mut self, now: Time) -> Vec<Output> {
        match self.role {
            Role::Leader if now >= self.heartbeat_deadline => self.broadcast_append(now),
            Role::Follower | Role::Candidate if now >= self.election_deadline => self.start_election(now),
            Role::Candidate if now >= self.heartbeat_deadline => self.request_votes(now),
            _ => {}
        }
        self.take_output()
    }

    pub fn next_deadline(&self) -> Time {
        match self.role {
            Role::Leader => self.heartbeat_deadline,
            // A candidate also wakes up to resend unanswered vote requests.
            Role::Candidate => self.election_deadline.min(self.heartbeat_deadline),
            Role::Follower => self.election_deadline,
        }
    }

    /// Leader appends the command and starts replicating it.
    /// Not leader: `Err(leader_hint)`.
    pub fn propose(&mut self, now: Time, cmd: Command) -> Result<Vec<Output>, Option<NodeId>> {
        if self.role != Role::Leader {
            return Err(self.leader_hint);
        }
        self.log.push(Entry { term: self.term, cmd: Some(cmd) });
        // Ship it now instead of waiting for the heartbeat; this send doubles as one.
        self.broadcast_append(now);
        // A single-node cluster is its own majority.
        self.advance_commit();
        Ok(self.take_output())
    }

    /// Gives back the buffer a step returned, drained, so the next step's
    /// outputs reuse its allocation. Optional: a pure optimization for
    /// callers that run millions of steps.
    pub fn recycle_output(&mut self, mut buf: Vec<Output>) {
        if self.out.is_empty() {
            buf.clear();
            self.out = buf;
        }
    }

    /// What would be on disk if the node crashed right now (bug-aware: with
    /// `forget_vote`, voted_for is reported as None).
    pub fn persistent(&self) -> Persistent {
        Persistent {
            term: self.term,
            voted_for: if self.bugs.forget_vote { None } else { self.voted_for },
            log: self.log.clone(),
        }
    }

    /// `persistent()` for a node that is going away: the log moves instead
    /// of being copied.
    pub fn into_persistent(self) -> Persistent {
        Persistent {
            term: self.term,
            voted_for: if self.bugs.forget_vote { None } else { self.voted_for },
            log: self.log,
        }
    }

    /*
     * Feeds `h` every field that can change what this node does next, for the
     * explorer's visited table (explore.rs): nodes that feed the same bytes
     * behave the same under its abstract timers. Numbers go in as 8 bytes
     * each and lists with their length first, so two different states never
     * feed the same bytes. The destructuring names every field, so a field
     * added to `Node` later fails to compile here until someone decides
     * whether it belongs in the fingerprint.
     *
     * Left out on purpose:
     *   - election_deadline, heartbeat_deadline: the explorer fires timers as
     *     explicit choices rather than at these times; the header of
     *     explore.rs says what that model does and does not cover.
     *   - rng: it only draws election deadlines.
     *   - leader_hint: read only by `propose` on a non-leader, to redirect a
     *     client. The explorer proposes to leaders only.
     *   - out: always empty between steps, since every public call drains it.
     * id, others, bugs and max_batch never change after setup; they go in
     * anyway so the bytes describe the node on their own.
     */
    pub(crate) fn hash_state(&self, h: &mut impl FnMut(&[u8])) {
        let Node {
            id,
            others,
            rng: _,
            bugs,
            term,
            voted_for,
            log,
            role,
            commit_index,
            last_applied,
            leader_hint: _,
            election_deadline: _,
            heartbeat_deadline: _,
            votes,
            answered,
            progress,
            out: _,
            max_batch,
        } = self;
        let Bugs { forget_vote, skip_log_check, commit_old_term, trust_leader_commit, local_reads } = *bugs;
        fn put_ids(put: &mut impl FnMut(u64), ids: &[NodeId]) {
            put(ids.len() as u64);
            ids.iter().for_each(|&id| put(u64::from(id)));
        }
        let mut put = |value: u64| h(&value.to_le_bytes());

        put(u64::from(*id));
        put_ids(&mut put, others);
        for flag in [forget_vote, skip_log_check, commit_old_term, trust_leader_commit, local_reads] {
            put(u64::from(flag));
        }
        put(*term);
        put(voted_for.map_or(0, |v| 1 + u64::from(v)));
        put(log.len() as u64);
        for Entry { term, cmd } in log {
            put(*term);
            match cmd {
                None => put(0),
                Some(Command { client, seq, op }) => {
                    put(1);
                    put(u64::from(*client));
                    put(*seq);
                    match op {
                        Op::Get { key } => {
                            put(0);
                            put(u64::from(*key));
                        }
                        Op::Put { key, value } => {
                            put(1);
                            put(u64::from(*key));
                            put(*value);
                        }
                    }
                }
            }
        }
        put(*role as u64);
        put(*commit_index);
        put(*last_applied);
        put_ids(&mut put, votes);
        put_ids(&mut put, answered);
        put(progress.len() as u64);
        for (&peer, &Progress { next_index, match_index, probing }) in progress {
            put(u64::from(peer));
            put(next_index);
            put(match_index);
            put(u64::from(probing));
        }
        put(*max_batch);
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> Term {
        self.term
    }

    pub fn commit_index(&self) -> Index {
        self.commit_index
    }

    pub fn log(&self) -> &[Entry] {
        &self.log
    }

    pub fn leader_hint(&self) -> Option<NodeId> {
        self.leader_hint
    }

    // ---- role transitions -------------------------------------------------

    /// Move to a newer term as a follower with no vote cast in it yet.
    fn adopt_term(&mut self, now: Time, term: Term) {
        self.term = term;
        self.voted_for = None;
        self.leader_hint = None;
        self.become_follower(now);
    }

    fn become_follower(&mut self, now: Time) {
        // A leader keeps no election timer, so it needs a fresh one.
        if self.role == Role::Leader {
            self.reset_election_timer(now);
        }
        self.role = Role::Follower;
        self.votes.clear();
        self.answered.clear();
        self.progress.clear();
    }

    /// §5.2: new term, vote for ourselves, ask everyone else.
    fn start_election(&mut self, now: Time) {
        self.term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.leader_hint = None;
        self.votes = vec![self.id];
        self.answered.clear();
        self.reset_election_timer(now);
        self.request_votes(now);
        if self.has_quorum(self.votes.len()) {
            self.become_leader(now);
        }
    }

    /*
     * Ask every peer that hasn't answered yet. Without the resend, one lost
     * request would cost a whole election timeout and a new term. A peer
     * that said no keeps saying no in this term, so it isn't asked again.
     */
    fn request_votes(&mut self, now: Time) {
        let request = Message::RequestVote {
            term: self.term,
            candidate: self.id,
            last_log_index: self.last_index(),
            last_log_term: self.last_term(),
        };
        let waiting: Vec<NodeId> = self.others.iter().copied().filter(|p| !self.answered.contains(p)).collect();
        for peer in waiting {
            self.send(peer, request.clone());
        }
        self.heartbeat_deadline = now + HEARTBEAT_MS;
    }

    fn become_leader(&mut self, now: Time) {
        self.role = Role::Leader;
        self.leader_hint = Some(self.id);
        self.votes.clear();
        self.answered.clear();

        let next_index = self.last_index() + 1;
        let start = Progress { next_index, match_index: 0, probing: false };
        self.progress = self.others.iter().map(|&peer| (peer, start)).collect();

        /*
         * §5.4.2 and §8: a leader may only commit by counting replicas of an
         * entry from its own term. Appending a no-op right away lets it commit
         * whatever earlier terms left behind without waiting for a client.
         */
        self.log.push(Entry { term: self.term, cmd: None });
        self.broadcast_append(now);
        self.advance_commit();
    }

    fn reset_election_timer(&mut self, now: Time) {
        self.election_deadline = now + self.rng.range(ELECTION_MIN_MS, ELECTION_MAX_MS);
    }

    // ---- elections --------------------------------------------------------

    fn on_request_vote(&mut self, now: Time, candidate: NodeId, last_log_index: Index, last_log_term: Term) {
        let vote_free = self.voted_for.is_none() || self.voted_for == Some(candidate);
        let log_ok = self.bugs.skip_log_check || self.is_up_to_date(last_log_index, last_log_term);
        let granted = vote_free && log_ok;
        if granted {
            self.voted_for = Some(candidate);
            // §5.2: only a granted vote holds off our own candidacy.
            self.reset_election_timer(now);
        }
        self.send(candidate, Message::RequestVoteResp { term: self.term, granted });
    }

    /// §5.4.1: the later last term wins; with equal last terms, the longer log.
    fn is_up_to_date(&self, last_log_index: Index, last_log_term: Term) -> bool {
        (last_log_term, last_log_index) >= (self.last_term(), self.last_index())
    }

    fn on_vote_response(&mut self, now: Time, from: NodeId, granted: bool) {
        if self.role != Role::Candidate || !self.others.contains(&from) {
            return;
        }
        if !self.answered.contains(&from) {
            self.answered.push(from);
        }
        if granted && !self.votes.contains(&from) {
            self.votes.push(from);
        }
        if self.has_quorum(self.votes.len()) {
            self.become_leader(now);
        }
    }

    // ---- replication, follower side --------------------------------------

    fn on_append_entries(
        &mut self,
        now: Time,
        leader: NodeId,
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
    ) {
        if self.role == Role::Leader {
            /*
             * Another leader in our own term: election safety is already gone,
             * which only a switched-on bug can cause. Refuse rather than let it
             * overwrite our log, so the checkers see the damage as it is.
             */
            self.reply_append(leader, false, 0);
            return;
        }
        // §5.2: a candidate that hears from this term's leader steps aside.
        self.become_follower(now);
        self.leader_hint = Some(leader);
        self.reset_election_timer(now);

        if self.term_at(prev_log_index) != Some(prev_log_term) {
            let hint = self.retry_hint(prev_log_index);
            self.reply_append(leader, false, hint);
            return;
        }
        let last_new = self.merge_entries(prev_log_index, entries);
        self.follow_commit(leader_commit, last_new);
        self.reply_append(leader, true, last_new);
    }

    /// Where the leader should look next after we rejected `prev_log_index`:
    /// an index at which our logs may agree.
    fn retry_hint(&self, prev_log_index: Index) -> Index {
        let hint = match self.term_at(prev_log_index) {
            // Our log ends before prev_log_index: start from our end.
            None => self.last_index(),
            Some(conflict_term) => {
                // §5.3, end: skip the whole conflicting term in one round trip.
                let mut first = prev_log_index;
                while first > 1 && self.term_at(first - 1) == Some(conflict_term) {
                    first -= 1;
                }
                /*
                 * Saturating: index 0 has term 0 in every log, so a mismatch
                 * there only comes from a malformed message. Answer 0.
                 */
                first.saturating_sub(1)
            }
        };
        /*
         * Our committed prefix is in every later leader's log (§5.4), so the
         * leader need not look below our commit index; without this a stale
         * tail could send a long-committed log back over the wire. The
         * clamp stays below prev_log_index, so every rejection still moves
         * the leader strictly back: if a switched-on bug made our commit
         * index wrong, the leader slows down but still finds the match.
         */
        hint.max(self.commit_index.min(prev_log_index.saturating_sub(1)))
    }

    /// Append what we lack and return the index of the last entry the message
    /// covered.
    fn merge_entries(&mut self, prev_log_index: Index, entries: Vec<Entry>) -> Index {
        /*
         * §5.3: truncate only on an actual conflict. A delayed or duplicated
         * message whose entries we already hold must not cut off entries that
         * a later message appended after them.
         */
        let mut index = prev_log_index;
        for entry in entries {
            index += 1;
            match self.term_at(index) {
                Some(term) if term == entry.term => {}
                Some(_) => {
                    self.log.truncate(to_usize(index - 1));
                    self.log.push(entry);
                }
                None => self.log.push(entry),
            }
        }
        index
    }

    fn follow_commit(&mut self, leader_commit: Index, last_new: Index) {
        /*
         * Entries past `last_new` were not checked against the leader by this
         * message and may be stale leftovers, so they are not ours to commit.
         */
        let checked = if self.bugs.trust_leader_commit { self.last_index() } else { last_new };
        let target = leader_commit.min(checked);
        if target > self.commit_index {
            self.commit_index = target;
            self.apply_committed();
        }
    }

    fn reply_append(&mut self, leader: NodeId, success: bool, match_index: Index) {
        self.send(leader, Message::AppendEntriesResp { term: self.term, success, match_index });
    }

    // ---- replication, leader side -----------------------------------------

    /// AppendEntries to every follower; also serves as the heartbeat.
    fn broadcast_append(&mut self, now: Time) {
        for i in 0..self.others.len() {
            self.send_append(self.others[i]);
        }
        self.heartbeat_deadline = now + HEARTBEAT_MS;
    }

    fn send_append(&mut self, peer: NodeId) {
        let Some(progress) = self.progress.get(&peer) else { return };
        let prev_log_index = progress.next_index.min(self.last_index() + 1) - 1;
        let last = self.last_index().min(prev_log_index + self.max_batch);
        let prev_log_term = self.term_at(prev_log_index).expect("prev_log_index is clamped to the log");
        let entries = self.log[to_usize(prev_log_index)..to_usize(last)].to_vec();

        /*
         * Optimistic pipelining: assume the batch arrives. If it is lost, the
         * next message fails its prev_log_index check and pulls next_index
         * back, so nothing waits on a round trip in the common case. A probe
         * leaves next_index where it is until the follower answers.
         */
        if let Some(progress) = self.progress.get_mut(&peer) {
            if !progress.probing {
                progress.next_index = last + 1;
            }
        }
        let msg = Message::AppendEntries {
            term: self.term,
            leader: self.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        };
        self.send(peer, msg);
    }

    fn on_append_response(&mut self, from: NodeId, success: bool, match_index: Index) {
        if self.role != Role::Leader {
            return;
        }
        let last_index = self.last_index();
        let Some(progress) = self.progress.get_mut(&from) else { return };

        if success {
            // Responses can arrive out of order: knowledge only grows.
            progress.match_index = progress.match_index.max(match_index.min(last_index));
            progress.next_index = progress.next_index.max(progress.match_index + 1);
            /*
             * A probe is over once the follower holds everything before
             * next_index. A late success from before the rejection confirms
             * less; the probe itself is still out, so don't send another.
             */
            if progress.next_index == progress.match_index + 1 {
                progress.probing = false;
            }
            let send_more = !progress.probing && progress.next_index <= last_index;
            self.advance_commit();
            if send_more {
                self.send_append(from);
            }
        } else {
            /*
             * The follower's hint marks where our logs may agree. Never retry
             * below what is known to match. A hint that would not move us
             * back is stale or a duplicate: while probing, next_index is the
             * retry point of the probe already out, so the rejections of
             * other messages sent before it ask for nothing new.
             */
            let retry = (match_index + 1).max(progress.match_index + 1);
            if retry < progress.next_index {
                progress.next_index = retry;
                progress.probing = true;
                self.send_append(from);
            }
        }
    }

    fn advance_commit(&mut self) {
        /*
         * §5.3 and §5.4.2: commit the highest N stored on a majority, but count
         * replicas only for entries of the current term. Older entries then
         * commit indirectly; counting them directly is the Figure 8 bug.
         */
        for n in (self.commit_index + 1..=self.last_index()).rev() {
            if self.term_at(n) != Some(self.term) && !self.bugs.commit_old_term {
                // Terms never decrease along the log, so nothing lower qualifies.
                break;
            }
            if self.has_quorum(self.replicas_of(n)) {
                self.commit_index = n;
                self.apply_committed();
                return;
            }
        }
    }

    /// How many nodes, the leader included, are known to store index `n`.
    fn replicas_of(&self, n: Index) -> usize {
        1 + self.progress.values().filter(|p| p.match_index >= n).count()
    }

    // ---- shared helpers ---------------------------------------------------

    fn apply_committed(&mut self) {
        // A restarted node re-applies its whole log in one step; size once.
        self.out.reserve(to_usize(self.commit_index.saturating_sub(self.last_applied)));
        while self.last_applied < self.commit_index {
            let index = self.last_applied + 1;
            /*
             * Only reachable with a bug on: a committed entry was truncated
             * away. Stop here and let the checkers report the divergence.
             */
            let Some(entry) = self.log.get(to_usize(index - 1)).cloned() else { break };
            self.out.push(Output::Apply { index, entry });
            self.last_applied = index;
        }
    }

    fn reject_stale(&mut self, from: NodeId, msg: &Message) {
        match msg {
            Message::RequestVote { .. } => {
                self.send(from, Message::RequestVoteResp { term: self.term, granted: false })
            }
            Message::AppendEntries { .. } => self.reply_append(from, false, 0),
            // A response from an older term answers a question we no longer ask.
            Message::RequestVoteResp { .. } | Message::AppendEntriesResp { .. } => {}
        }
    }

    fn has_quorum(&self, count: usize) -> bool {
        let cluster = self.others.len() + 1;
        count * 2 > cluster
    }

    /// Term of the entry at `index`; index 0 is the empty prefix, term 0.
    fn term_at(&self, index: Index) -> Option<Term> {
        match index {
            0 => Some(0),
            i => self.log.get(to_usize(i - 1)).map(|e| e.term),
        }
    }

    fn last_index(&self) -> Index {
        self.log.len() as Index
    }

    fn last_term(&self) -> Term {
        self.log.last().map_or(0, |e| e.term)
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.out.push(Output::Send { to, msg });
    }

    fn take_output(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.out)
    }
}

fn to_usize(index: Index) -> usize {
    usize::try_from(index).expect("log index fits in memory")
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    /// A hand-driven cluster: nothing happens until a test fires a timer or
    /// delivers messages, so every scenario is spelled out step by step.
    struct Cluster {
        nodes: Vec<Node>,
        queue: VecDeque<(NodeId, NodeId, Message)>,
        applied: Vec<Vec<(Index, Entry)>>,
        /// Nodes cut off from the network: traffic to or from them is dropped.
        isolated: Vec<NodeId>,
        now: Time,
    }

    impl Cluster {
        fn new(size: u8) -> Cluster {
            Cluster::with_bugs(size, Bugs::none())
        }

        fn with_bugs(size: u8, bugs: Bugs) -> Cluster {
            let ids: Vec<NodeId> = (1..=size).collect();
            let nodes = ids
                .iter()
                .map(|&id| Node::new(id, ids.clone(), Persistent::default(), 0, Rng::new(u64::from(id)), bugs))
                .collect();
            Cluster {
                nodes,
                queue: VecDeque::new(),
                applied: vec![Vec::new(); usize::from(size)],
                isolated: Vec::new(),
                now: 0,
            }
        }

        fn node(&self, id: NodeId) -> &Node {
            &self.nodes[usize::from(id - 1)]
        }

        fn node_mut(&mut self, id: NodeId) -> &mut Node {
            &mut self.nodes[usize::from(id - 1)]
        }

        fn absorb(&mut self, from: NodeId, outputs: Vec<Output>) {
            for output in outputs {
                match output {
                    Output::Send { to, msg } => self.queue.push_back((from, to, msg)),
                    Output::Apply { index, entry } => {
                        let applied = &mut self.applied[usize::from(from - 1)];
                        let expected = applied.last().map_or(1, |(i, _)| i + 1);
                        assert_eq!(index, expected, "node {from} applied out of order");
                        applied.push((index, entry));
                    }
                }
            }
        }

        /// Jump to `id`'s deadline and fire its timer (election or heartbeat).
        fn fire(&mut self, id: NodeId) {
            self.now = self.now.max(self.node(id).next_deadline());
            let now = self.now;
            let outputs = self.node_mut(id).handle_timer(now);
            self.absorb(id, outputs);
        }

        fn deliver_all(&mut self) {
            let mut steps = 0;
            while let Some((from, to, msg)) = self.queue.pop_front() {
                steps += 1;
                assert!(steps < 100_000, "message storm");
                if self.isolated.contains(&from) || self.isolated.contains(&to) {
                    continue;
                }
                let now = self.now;
                let outputs = self.node_mut(to).handle_message(now, from, msg);
                self.absorb(to, outputs);
            }
        }

        fn elect(&mut self, id: NodeId) {
            self.fire(id);
            self.deliver_all();
            assert_eq!(self.node(id).role(), Role::Leader);
        }

        fn propose(&mut self, id: NodeId, seq: u64) {
            let now = self.now;
            let outputs = self.node_mut(id).propose(now, cmd(seq)).expect("proposing on the leader");
            self.absorb(id, outputs);
        }

        fn restart(&mut self, id: NodeId, bugs: Bugs) {
            let disk = self.node(id).persistent();
            let ids: Vec<NodeId> = (1..=self.nodes.len() as NodeId).collect();
            let rng = Rng::new(1000 + u64::from(id));
            *self.node_mut(id) = Node::new(id, ids, disk, self.now, rng, bugs);
            self.applied[usize::from(id - 1)].clear();
        }
    }

    fn cmd(seq: u64) -> Command {
        Command { client: 1, seq, op: Op::Put { key: 0, value: seq } }
    }

    fn entries(terms: &[Term]) -> Vec<Entry> {
        terms.iter().enumerate().map(|(i, &term)| Entry { term, cmd: Some(cmd(i as u64)) }).collect()
    }

    /// Node 2 of a 3-node cluster, restored from a disk holding `log_terms`.
    fn restored(term: Term, log_terms: &[Term], bugs: Bugs) -> Node {
        let disk = Persistent { term, voted_for: None, log: entries(log_terms) };
        Node::new(2, vec![1, 2, 3], disk, 0, Rng::new(7), bugs)
    }

    fn append(term: Term, prev: (Index, Term), new: &[Term], leader_commit: Index) -> Message {
        Message::AppendEntries {
            term,
            leader: 1,
            prev_log_index: prev.0,
            prev_log_term: prev.1,
            entries: new.iter().map(|&t| Entry { term: t, cmd: None }).collect(),
            leader_commit,
        }
    }

    fn vote_request(term: Term, candidate: NodeId, last: (Index, Term)) -> Message {
        Message::RequestVote { term, candidate, last_log_index: last.0, last_log_term: last.1 }
    }

    fn sent(outputs: &[Output]) -> Vec<&Message> {
        outputs
            .iter()
            .filter_map(|o| match o {
                Output::Send { msg, .. } => Some(msg),
                Output::Apply { .. } => None,
            })
            .collect()
    }

    fn vote_granted(outputs: &[Output]) -> bool {
        matches!(sent(outputs)[..], [Message::RequestVoteResp { granted: true, .. }])
    }

    fn log_terms(node: &Node) -> Vec<Term> {
        node.log().iter().map(|e| e.term).collect()
    }

    /// Node 1 of a 3-node cluster, made leader of term `disk_term + 1`.
    fn leader_over(disk_term: Term, log_terms: &[Term], bugs: Bugs) -> Node {
        let disk = Persistent { term: disk_term, voted_for: None, log: entries(log_terms) };
        let mut node = Node::new(1, vec![1, 2, 3], disk, 0, Rng::new(1), bugs);
        node.handle_timer(node.next_deadline());
        node.handle_message(0, 2, Message::RequestVoteResp { term: disk_term + 1, granted: true });
        assert_eq!(node.role(), Role::Leader);
        node
    }

    #[test]
    fn election_timeout_is_drawn_from_the_configured_range() {
        for seed in 0..50 {
            let node = Node::new(1, vec![1, 2, 3], Persistent::default(), 1_000, Rng::new(seed), Bugs::none());
            let delay = node.next_deadline() - 1_000;
            assert!((ELECTION_MIN_MS..=ELECTION_MAX_MS).contains(&delay));
        }
    }

    #[test]
    fn single_node_elects_itself_and_commits_alone() {
        let mut c = Cluster::new(1);
        c.elect(1);
        assert_eq!(c.node(1).commit_index(), 1, "the no-op commits at once");
        c.propose(1, 7);
        assert_eq!(c.node(1).commit_index(), 2);
        assert_eq!(c.applied[0].len(), 2);
        assert_eq!(c.applied[0][1].1.cmd, Some(cmd(7)));
    }

    #[test]
    fn three_node_cluster_elects_a_leader() {
        let mut c = Cluster::new(3);
        c.elect(2);
        for id in [1, 3] {
            assert_eq!(c.node(id).role(), Role::Follower);
            assert_eq!(c.node(id).term(), 1);
            assert_eq!(c.node(id).leader_hint(), Some(2));
            assert_eq!(c.node(id).persistent().voted_for, Some(2));
        }
        assert_eq!(c.node(2).log(), &[Entry { term: 1, cmd: None }], "new leader appends a no-op");
        assert_eq!(c.node(2).commit_index(), 1);
    }

    #[test]
    fn five_node_cluster_elects_with_two_nodes_down() {
        let mut c = Cluster::new(5);
        c.isolated = vec![4, 5];
        c.elect(3);
        assert_eq!(c.node(3).commit_index(), 1, "three of five is a majority");
        assert_eq!(c.node(4).term(), 0);
    }

    #[test]
    fn candidate_without_majority_retries_in_a_new_term() {
        let mut c = Cluster::new(3);
        c.isolated = vec![2, 3];
        c.fire(1);
        c.deliver_all();
        assert_eq!((c.node(1).role(), c.node(1).term()), (Role::Candidate, 1));
        // Vote resends come first; the election timer still runs out.
        while c.node(1).term() == 1 {
            c.fire(1);
            c.deliver_all();
        }
        assert_eq!((c.node(1).role(), c.node(1).term()), (Role::Candidate, 2));
    }

    #[test]
    fn candidate_resends_vote_requests_to_peers_that_have_not_answered() {
        let mut node = restored(0, &[], Bugs::none());
        let out = node.handle_timer(node.next_deadline());
        assert_eq!(sent(&out).len(), 2, "asks both peers");
        let started = node.next_deadline() - HEARTBEAT_MS;

        // Node 1 says no; node 3's request (or its answer) got lost.
        node.handle_message(started, 1, Message::RequestVoteResp { term: 1, granted: false });
        assert_eq!(node.next_deadline(), started + HEARTBEAT_MS, "wakes before the election timeout");
        for round in 1..=2 {
            let now = node.next_deadline();
            let out = node.handle_timer(now);
            let to: Vec<NodeId> = out
                .iter()
                .filter_map(|o| match o {
                    Output::Send { to, msg: Message::RequestVote { term: 1, .. } } => Some(*to),
                    _ => None,
                })
                .collect();
            assert_eq!((to, out.len()), (vec![3], 1), "round {round}: only the silent peer, same term");
            assert_eq!(node.term(), 1);
        }

        // A late grant from the resend still wins the election.
        node.handle_message(0, 3, Message::RequestVoteResp { term: 1, granted: true });
        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn replicates_commits_and_applies_in_order() {
        let mut c = Cluster::new(3);
        c.elect(1);
        for seq in 1..=3 {
            c.propose(1, seq);
        }
        c.deliver_all();
        assert_eq!(c.node(1).commit_index(), 4);

        // Followers learn the new commit index from the next heartbeat.
        c.fire(1);
        c.deliver_all();
        for id in 1..=3 {
            assert_eq!(c.node(id).log(), c.node(1).log());
            assert_eq!(c.node(id).commit_index(), 4);
            let applied: Vec<Index> = c.applied[usize::from(id - 1)].iter().map(|(i, _)| *i).collect();
            assert_eq!(applied, vec![1, 2, 3, 4]);
        }
    }

    #[test]
    fn propose_on_a_follower_points_at_the_leader() {
        let mut c = Cluster::new(3);
        c.elect(1);
        assert_eq!(c.node_mut(2).propose(0, cmd(1)), Err(Some(1)));
        let mut fresh = restored(0, &[], Bugs::none());
        assert_eq!(fresh.propose(0, cmd(1)), Err(None));
    }

    #[test]
    fn lagging_follower_catches_up_in_batches() {
        let mut c = Cluster::new(3);
        c.elect(1);
        c.fire(1);
        c.deliver_all();

        c.isolated = vec![3];
        for seq in 1..=150 {
            c.propose(1, seq);
        }
        c.deliver_all();
        assert_eq!(c.node(1).commit_index(), 151, "two of three still commit");
        assert_eq!(c.node(3).log().len(), 1);

        c.isolated.clear();
        c.fire(1);
        c.deliver_all();
        assert_eq!(c.node(3).log(), c.node(1).log());
        c.fire(1);
        c.deliver_all();
        assert_eq!(c.node(3).commit_index(), 151);
        assert_eq!(c.applied[2].len(), 151);
    }

    #[test]
    fn rejection_hint_skips_a_whole_conflicting_term() {
        let mut follower = restored(2, &[1, 2, 2, 2], Bugs::none());
        let out = follower.handle_message(0, 1, append(3, (4, 3), &[], 0));
        assert_eq!(sent(&out), [&Message::AppendEntriesResp { term: 3, success: false, match_index: 1 }]);

        let out = follower.handle_message(0, 1, append(3, (9, 3), &[], 0));
        assert_eq!(sent(&out), [&Message::AppendEntriesResp { term: 3, success: false, match_index: 4 }]);
    }

    #[test]
    fn rejection_hint_with_malformed_prev_zero_is_zero() {
        /*
         * term_at(0) is 0 in every log, so this can only be a malformed
         * message; it used to underflow computing `first - 1`.
         */
        let mut follower = restored(1, &[1, 1], Bugs::none());
        let out = follower.handle_message(0, 1, append(1, (0, 5), &[], 0));
        assert_eq!(sent(&out), [&Message::AppendEntriesResp { term: 1, success: false, match_index: 0 }]);
    }

    #[test]
    fn rejection_hint_never_drops_below_the_commit_index() {
        let mut follower = restored(2, &[2; 8], Bugs::none());
        follower.handle_message(0, 1, append(3, (5, 2), &[], 5));
        assert_eq!(follower.commit_index(), 5);
        let reject = |hint| Message::AppendEntriesResp { term: 3, success: false, match_index: hint };

        // The whole log is one term, so the plain §5.3 hint would be 0.
        let out = follower.handle_message(0, 1, append(3, (8, 3), &[], 5));
        assert_eq!(sent(&out), [&reject(5)]);
        // Past our end, our last index is already above the commit index.
        let out = follower.handle_message(0, 1, append(3, (20, 3), &[], 5));
        assert_eq!(sent(&out), [&reject(8)]);
        // The clamp stays below prev_log_index, so the leader always moves back.
        let out = follower.handle_message(0, 1, append(3, (5, 9), &[], 5));
        assert_eq!(sent(&out), [&reject(4)]);
    }

    #[test]
    fn conflicting_entries_are_truncated() {
        let mut follower = restored(2, &[1, 1, 2, 2], Bugs::none());
        let out = follower.handle_message(0, 1, append(3, (2, 1), &[3], 0));
        assert_eq!(log_terms(&follower), vec![1, 1, 3]);
        assert_eq!(sent(&out), [&Message::AppendEntriesResp { term: 3, success: true, match_index: 3 }]);
    }

    #[test]
    fn stale_duplicate_append_does_not_truncate() {
        let mut follower = restored(1, &[1, 1, 1], Bugs::none());
        let out = follower.handle_message(0, 1, append(1, (0, 0), &[1], 3));
        assert_eq!(log_terms(&follower), vec![1, 1, 1]);
        assert_eq!(sent(&out), [&Message::AppendEntriesResp { term: 1, success: true, match_index: 1 }]);
        assert_eq!(follower.commit_index(), 1, "commit stops at the last entry the message covered");
    }

    #[test]
    fn append_from_an_older_term_is_rejected() {
        let mut follower = restored(5, &[1], Bugs::none());
        let out = follower.handle_message(0, 1, append(4, (0, 0), &[4], 1));
        assert_eq!(log_terms(&follower), vec![1]);
        assert_eq!(sent(&out), [&Message::AppendEntriesResp { term: 5, success: false, match_index: 0 }]);
    }

    #[test]
    fn restart_keeps_term_vote_and_log_but_reapplies_from_one() {
        let mut c = Cluster::new(3);
        c.elect(1);
        c.propose(1, 1);
        c.deliver_all();
        c.fire(1);
        c.deliver_all();
        let before = c.node(2).persistent();

        c.restart(2, Bugs::none());
        assert_eq!(c.node(2).persistent(), before);
        assert_eq!(c.node(2).commit_index(), 0, "commit index is volatile");
        let out = c.node_mut(2).handle_message(0, 3, vote_request(1, 3, (9, 1)));
        assert!(!vote_granted(&out), "already voted for 1 in term 1");

        c.fire(1);
        c.deliver_all();
        let applied: Vec<Index> = c.applied[1].iter().map(|(i, _)| *i).collect();
        assert_eq!(applied, vec![1, 2]);
    }

    #[test]
    fn leader_steps_down_on_a_higher_term() {
        let mut c = Cluster::new(3);
        c.elect(1);
        let now = c.now;
        let higher = Message::AppendEntriesResp { term: 5, success: false, match_index: 0 };
        let out = c.node_mut(1).handle_message(now, 2, higher);
        assert!(out.is_empty());
        let node = c.node(1);
        assert_eq!((node.role(), node.term(), node.leader_hint()), (Role::Follower, 5, None));
        assert_eq!(node.persistent().voted_for, None);
        assert!(node.next_deadline() >= now + ELECTION_MIN_MS, "a fresh election timer");
    }

    #[test]
    fn candidate_yields_to_a_leader_of_its_term() {
        let mut node = restored(0, &[], Bugs::none());
        node.handle_timer(node.next_deadline());
        assert_eq!((node.role(), node.term()), (Role::Candidate, 1));
        node.handle_message(0, 1, append(1, (0, 0), &[1], 0));
        assert_eq!((node.role(), node.leader_hint()), (Role::Follower, Some(1)));
    }

    #[test]
    fn stale_responses_never_move_progress_backwards() {
        let mut leader = leader_over(0, &[], Bugs::none());
        for _ in 0..3 {
            leader.propose(0, cmd(1)).expect("leader");
        }
        let ok = |match_index| Message::AppendEntriesResp { term: 1, success: true, match_index };
        leader.handle_message(0, 2, ok(3));
        leader.handle_message(0, 2, ok(1));
        assert_eq!(leader.progress[&2].match_index, 3);
        assert_eq!(leader.commit_index(), 3);

        let old_term = Message::AppendEntriesResp { term: 0, success: true, match_index: 4 };
        assert!(leader.handle_message(0, 2, old_term).is_empty());
        assert_eq!(leader.progress[&2].match_index, 3);

        let old_reject = Message::AppendEntriesResp { term: 1, success: false, match_index: 0 };
        let out = leader.handle_message(0, 2, old_reject);
        assert!(
            matches!(sent(&out)[..], [Message::AppendEntries { prev_log_index: 3, .. }]),
            "never retries below a known match"
        );
    }

    #[test]
    fn duplicate_rejections_while_probing_send_nothing() {
        let mut leader = leader_over(0, &[], Bugs::none());
        for seq in 1..=3 {
            leader.propose(0, cmd(seq)).expect("leader");
        }
        assert_eq!(leader.progress[&2], Progress { next_index: 5, match_index: 0, probing: false });

        // Three pipelined messages to node 2 all fail at the same point.
        let reject = Message::AppendEntriesResp { term: 1, success: false, match_index: 1 };
        let out = leader.handle_message(0, 2, reject.clone());
        assert!(
            matches!(sent(&out)[..], [Message::AppendEntries { prev_log_index: 1, entries, .. }] if entries.len() == 3)
        );
        assert_eq!(leader.progress[&2], Progress { next_index: 2, match_index: 0, probing: true });
        for _ in 0..2 {
            assert!(leader.handle_message(0, 2, reject.clone()).is_empty(), "the probe is already out");
        }

        // The heartbeat resends the probe rather than skipping ahead.
        let out = leader.handle_timer(leader.next_deadline());
        let to_two: Vec<&Message> = out
            .iter()
            .filter_map(|o| match o {
                Output::Send { to: 2, msg } => Some(msg),
                _ => None,
            })
            .collect();
        assert!(
            matches!(to_two[..], [Message::AppendEntries { prev_log_index: 1, entries, .. }] if entries.len() == 3)
        );
        assert_eq!(leader.progress[&2].next_index, 2);

        // Success ends the probe and pipelining resumes.
        leader.handle_message(0, 2, Message::AppendEntriesResp { term: 1, success: true, match_index: 4 });
        assert_eq!(leader.progress[&2], Progress { next_index: 5, match_index: 4, probing: false });
        let out = leader.propose(0, cmd(4)).expect("leader");
        assert!(out
            .iter()
            .any(|o| matches!(o, Output::Send { to: 2, msg: Message::AppendEntries { prev_log_index: 4, .. } })));
        assert_eq!(leader.progress[&2].next_index, 6);
    }

    #[test]
    fn vote_needs_an_up_to_date_log() {
        let mut voter = restored(1, &[1, 1], Bugs::none());
        assert!(!vote_granted(&voter.handle_message(0, 3, vote_request(2, 3, (1, 1)))), "shorter log");
        assert!(!vote_granted(&voter.handle_message(0, 3, vote_request(2, 3, (5, 0)))), "older last term");
        assert!(vote_granted(&voter.handle_message(0, 3, vote_request(2, 3, (1, 2)))), "newer last term");
    }

    #[test]
    fn bug_skip_log_check_grants_stale_candidates() {
        let mut voter = restored(1, &[1, 1], Bugs { skip_log_check: true, ..Bugs::none() });
        assert!(vote_granted(&voter.handle_message(0, 3, vote_request(2, 3, (0, 0)))));
        // Term and voted_for are still respected.
        assert!(!vote_granted(&voter.handle_message(0, 1, vote_request(2, 1, (9, 9)))));
        assert!(!vote_granted(&voter.handle_message(0, 1, vote_request(1, 1, (9, 9)))));
    }

    #[test]
    fn bug_forget_vote_loses_the_vote_across_a_crash() {
        let bugs = Bugs { forget_vote: true, ..Bugs::none() };
        let mut c = Cluster::with_bugs(3, bugs);
        c.elect(1);
        assert_eq!(c.node(2).persistent().voted_for, None);
        let out = c.node_mut(2).handle_message(0, 3, vote_request(1, 3, (1, 1)));
        assert!(!vote_granted(&out), "the in-memory vote still holds");

        c.restart(2, bugs);
        let out = c.node_mut(2).handle_message(0, 3, vote_request(1, 3, (1, 1)));
        assert!(vote_granted(&out), "second vote in term 1");
    }

    #[test]
    fn leader_does_not_commit_old_terms_by_counting() {
        let mut leader = leader_over(2, &[2], Bugs::none());
        assert_eq!(log_terms(&leader), vec![2, 3]);
        leader.handle_message(0, 2, Message::AppendEntriesResp { term: 3, success: true, match_index: 1 });
        assert_eq!(leader.commit_index(), 0);
        leader.handle_message(0, 2, Message::AppendEntriesResp { term: 3, success: true, match_index: 2 });
        assert_eq!(leader.commit_index(), 2, "the no-op carries the old entry with it");
    }

    #[test]
    fn bug_commit_old_term_counts_old_replicas() {
        let mut leader = leader_over(2, &[2], Bugs { commit_old_term: true, ..Bugs::none() });
        let out = leader.handle_message(0, 2, Message::AppendEntriesResp { term: 3, success: true, match_index: 1 });
        assert_eq!(leader.commit_index(), 1);
        assert!(out.iter().any(|o| matches!(o, Output::Apply { index: 1, .. })));
    }

    #[test]
    fn bug_trust_leader_commit_commits_unchecked_entries() {
        let heartbeat = append(2, (1, 1), &[], 3);

        let mut correct = restored(1, &[1, 1, 1], Bugs::none());
        correct.handle_message(0, 1, heartbeat.clone());
        assert_eq!(correct.commit_index(), 1);

        let mut buggy = restored(1, &[1, 1, 1], Bugs { trust_leader_commit: true, ..Bugs::none() });
        buggy.handle_message(0, 1, heartbeat);
        assert_eq!(buggy.commit_index(), 3);
    }

    #[test]
    fn same_seed_same_run() {
        let run = || {
            let mut c = Cluster::new(5);
            c.elect(4);
            c.propose(4, 1);
            c.deliver_all();
            c.fire(4);
            c.deliver_all();
            c.nodes.iter().map(|n| (n.next_deadline(), n.commit_index(), n.persistent())).collect::<Vec<_>>()
        };
        assert_eq!(run(), run());
    }
}
