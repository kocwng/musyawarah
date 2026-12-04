/*
 * Black-box harness for the Raft property tests: a hand-driven cluster plus a
 * checker that re-verifies the Raft safety properties after every single node
 * step. Only the public API of `musyawarah::raft::Node` is used.
 *
 * The network is a plain Vec of envelopes. Scripted tests pick exactly which
 * message arrives next; the chaos driver at the bottom picks at random (seeded
 * by the crate's own Rng, so every failure replays from its seed).
 */
#![allow(dead_code)]

use std::collections::{BTreeMap, VecDeque};

use musyawarah::raft::Node;
use musyawarah::rng::Rng;
use musyawarah::{Bugs, Command, Entry, Index, Message, NodeId, Op, Output, Persistent, Role, Term, Time};

// ---- network ------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
    /// Earliest virtual time the message arrives in the natural schedule.
    pub at: Time,
}

impl Envelope {
    pub fn link(&self, a: NodeId, b: NodeId) -> bool {
        (self.from == a && self.to == b) || (self.from == b && self.to == a)
    }
    pub fn is(&self, from: NodeId, to: NodeId) -> bool {
        self.from == from && self.to == to
    }
    pub fn is_vote_req(&self) -> bool {
        matches!(self.msg, Message::RequestVote { .. })
    }
    pub fn is_vote_resp(&self) -> bool {
        matches!(self.msg, Message::RequestVoteResp { .. })
    }
    pub fn is_vote(&self) -> bool {
        self.is_vote_req() || self.is_vote_resp()
    }
    pub fn is_append(&self) -> bool {
        matches!(self.msg, Message::AppendEntries { .. })
    }
    pub fn is_append_resp(&self) -> bool {
        matches!(self.msg, Message::AppendEntriesResp { .. })
    }
    /// AppendEntries whose first carried entry sits at `index`.
    pub fn appends_from(&self, index: Index) -> bool {
        matches!(&self.msg, Message::AppendEntries { prev_log_index, entries, .. }
            if *prev_log_index + 1 == index && !entries.is_empty())
    }
    /// Non-empty AppendEntries whose last carried entry sits at `index`.
    pub fn covers(&self, index: Index) -> bool {
        matches!(&self.msg, Message::AppendEntries { prev_log_index, entries, .. }
            if !entries.is_empty() && *prev_log_index + entries.len() as Index == index)
    }
    pub fn acks(&self, index: Index) -> bool {
        matches!(self.msg, Message::AppendEntriesResp { success: true, match_index, .. } if match_index == index)
    }
}

// ---- violations ---------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    TwoLeaders,
    DoubleVote,
    LogMatching,
    LogShape,
    StateMachine,
    LeaderCompleteness,
    LeaderAppendOnly,
    ApplyOrder,
    ApplyNotInLog,
    ApplyBeyondCommit,
    TermRegressed,
    CommitRegressed,
    CommitBeyondLog,
    CommitWithoutMajority,
    CommitOldTerm,
    DiskMismatch,
    BadMessage,
    NoProgress,
}

#[derive(Clone, Debug)]
pub struct Violation {
    pub kind: Kind,
    pub detail: String,
}

fn violation(kind: Kind, detail: String) -> Violation {
    Violation { kind, detail }
}

// ---- checker ------------------------------------------------------------------

/// What the checker remembers about the current incarnation of one node.
#[derive(Clone, Default)]
struct Incarnation {
    /// Survives crashes on purpose: the term must never go down, even across one.
    term: Term,
    commit: Index,
    applied: Index,
    /// Log as last seen while leading `term`, for leader append-only.
    leading: Option<(Term, Vec<Entry>)>,
}

pub struct Checker {
    /// Term -> the one node that led it (over the whole history).
    pub leaders: BTreeMap<Term, NodeId>,
    /// (voter, term) -> candidate the vote was granted to.
    votes: BTreeMap<(NodeId, Term), NodeId>,
    /*
     * Index -> committed entry and the lowest term at which any node was seen
     * holding it as committed. The entry was committed in that term or before,
     * so every leader of a strictly later term must hold it (leader
     * completeness, §5.4).
     */
    pub committed: BTreeMap<Index, (Entry, Term)>,
    inc: Vec<Incarnation>,
}

impl Checker {
    fn new(n: usize) -> Checker {
        Checker {
            leaders: BTreeMap::new(),
            votes: BTreeMap::new(),
            committed: BTreeMap::new(),
            inc: vec![Incarnation::default(); n],
        }
    }

    fn restarted(&mut self, id: NodeId) {
        let inc = &mut self.inc[usize::from(id - 1)];
        inc.commit = 0;
        inc.applied = 0;
        inc.leading = None;
    }

    fn record_committed(&mut self, index: Index, entry: &Entry, term: Term, who: NodeId, out: &mut Vec<Violation>) {
        match self.committed.get_mut(&index) {
            Some((known, seen)) => {
                if known != entry {
                    out.push(violation(
                        Kind::StateMachine,
                        format!(
                            "n{who} treats {} as committed at {index}, but {} was committed there",
                            show_entry(entry),
                            show_entry(known)
                        ),
                    ));
                } else {
                    *seen = (*seen).min(term);
                }
            }
            None => {
                self.committed.insert(index, (entry.clone(), term));
            }
        }
    }

    /// Everything that can be checked about one node right after it stepped.
    fn observe(&mut self, node: &Node, outputs: &[Output], ids: &[NodeId], out: &mut Vec<Violation>) {
        let id = node.id();
        let log = node.log();
        let term = node.term();
        let slot = usize::from(id - 1);

        if term < self.inc[slot].term {
            out.push(violation(Kind::TermRegressed, format!("n{id} went from term {} to {term}", self.inc[slot].term)));
        }
        self.inc[slot].term = term;

        // Raft logs have non-decreasing terms, none above the node's own term.
        if log.windows(2).any(|w| w[0].term > w[1].term) || log.last().is_some_and(|e| e.term > term) {
            out.push(violation(Kind::LogShape, format!("n{id} (term {term}) has log {}", show_log(log))));
        }

        if node.role() == Role::Leader {
            match self.leaders.get(&term) {
                Some(&other) if other != id => {
                    out.push(violation(Kind::TwoLeaders, format!("n{other} and n{id} both lead term {term}")));
                }
                Some(_) => {}
                None => {
                    self.leaders.insert(term, id);
                }
            }
            if let Some((t, before)) = &self.inc[slot].leading {
                if *t == term && (log.len() < before.len() || log[..before.len()] != before[..]) {
                    out.push(violation(
                        Kind::LeaderAppendOnly,
                        format!(
                            "leader n{id} of term {term} changed its log from {} to {}",
                            show_log(before),
                            show_log(log)
                        ),
                    ));
                }
            }
            self.inc[slot].leading = Some((term, log.to_vec()));
        } else {
            self.inc[slot].leading = None;
        }

        for output in outputs {
            match output {
                Output::Send { to, msg } => self.check_sent(node, *to, msg, ids, out),
                Output::Apply { index, entry } => {
                    let expected = self.inc[slot].applied + 1;
                    if *index != expected {
                        out.push(violation(
                            Kind::ApplyOrder,
                            format!("n{id} applied index {index}, expected {expected}"),
                        ));
                    }
                    self.inc[slot].applied = *index;
                    if log.get(to_usize(*index).wrapping_sub(1)) != Some(entry) {
                        out.push(violation(
                            Kind::ApplyNotInLog,
                            format!("n{id} applied {} at {index}, not what its log holds", show_entry(entry)),
                        ));
                    }
                    self.record_committed(*index, entry, term, id, out);
                }
            }
        }

        let commit = node.commit_index();
        /*
         * Figure 2: a leader moves its commit index only onto an entry of its
         * own term; older entries commit indirectly (§5.4.2, Figure 8).
         */
        if node.role() == Role::Leader && commit > self.inc[slot].commit && term_at(log, commit) != Some(term) {
            out.push(violation(
                Kind::CommitOldTerm,
                format!(
                    "leader n{id} of term {term} advanced its commit index to {commit}, an entry of term {:?}",
                    term_at(log, commit)
                ),
            ));
        }
        if self.inc[slot].applied > commit {
            out.push(violation(
                Kind::ApplyBeyondCommit,
                format!("n{id} applied up to {} with commit index {commit}", self.inc[slot].applied),
            ));
        }
        if commit < self.inc[slot].commit {
            out.push(violation(
                Kind::CommitRegressed,
                format!("n{id} commit index went from {} to {commit}", self.inc[slot].commit),
            ));
        }
        self.inc[slot].commit = commit;
        if commit > log.len() as Index {
            out.push(violation(
                Kind::CommitBeyondLog,
                format!("n{id} commit index {commit} past log length {}", log.len()),
            ));
        }
        for (i, entry) in log.iter().enumerate().take(to_usize(commit)) {
            self.record_committed(i as Index + 1, entry, term, id, out);
        }
    }

    fn check_sent(&mut self, node: &Node, to: NodeId, msg: &Message, ids: &[NodeId], out: &mut Vec<Violation>) {
        let id = node.id();
        let log = node.log();
        let bad = |what: String| violation(Kind::BadMessage, format!("n{id} sent n{to} {}: {what}", show_message(msg)));
        if to == id || !ids.contains(&to) {
            out.push(bad("bad recipient".into()));
        }
        if msg.term() > node.term() {
            out.push(bad(format!("stamped above its own term {}", node.term())));
        }
        match msg {
            Message::RequestVoteResp { term, granted: true } => match self.votes.get(&(id, *term)) {
                Some(&first) if first != to => out.push(violation(
                    Kind::DoubleVote,
                    format!("n{id} voted for n{first} and then for n{to} in term {term}"),
                )),
                Some(_) => {}
                None => {
                    self.votes.insert((id, *term), to);
                }
            },
            Message::RequestVote { term, candidate, last_log_index, last_log_term } => {
                if *candidate != id {
                    out.push(bad("candidate field is not the sender".into()));
                }
                let current = node.role() == Role::Candidate && node.term() == *term;
                let last = (log.len() as Index, log.last().map_or(0, |e| e.term));
                if current && (*last_log_index, *last_log_term) != last {
                    out.push(bad(format!("misreports its last entry, really {}@t{}", last.0, last.1)));
                }
            }
            Message::AppendEntries { term, leader, prev_log_index, prev_log_term, entries, leader_commit } => {
                if *leader != id || self.leaders.get(term) != Some(&id) {
                    out.push(bad(format!("sender does not lead term {term}")));
                }
                let p = to_usize(*prev_log_index);
                let prev_ok = term_at(log, *prev_log_index) == Some(*prev_log_term);
                let body_ok = log.len() >= p + entries.len() && log[p..p + entries.len()] == entries[..];
                if !prev_ok || !body_ok {
                    out.push(bad(format!("content is not from its own log {}", show_log(log))));
                }
                if *leader_commit > node.commit_index() {
                    out.push(bad(format!("leader_commit above its commit index {}", node.commit_index())));
                }
            }
            _ => {}
        }
    }

    /// Leader completeness for one node, if it leads.
    fn completeness(&self, node: &Node, out: &mut Vec<Violation>) {
        if node.role() != Role::Leader {
            return;
        }
        for (&index, (entry, seen)) in &self.committed {
            if *seen < node.term() && node.log().get(to_usize(index) - 1) != Some(entry) {
                out.push(violation(
                    Kind::LeaderCompleteness,
                    format!(
                        "n{} leads term {} without {} at {index}, committed by term {seen}",
                        node.id(),
                        node.term(),
                        show_entry(entry)
                    ),
                ));
                return;
            }
        }
    }
}

/// Log matching (§5.3) between two logs, as the inductive local rule: equal
/// terms at an index mean equal entries there and equal terms just before.
pub fn log_matching(a: &[Entry], b: &[Entry]) -> Result<(), Index> {
    for i in 0..a.len().min(b.len()) {
        if a[i].term == b[i].term && (a[i] != b[i] || (i > 0 && a[i - 1].term != b[i - 1].term)) {
            return Err(i as Index + 1);
        }
    }
    Ok(())
}

pub fn term_at(log: &[Entry], index: Index) -> Option<Term> {
    match index {
        0 => Some(0),
        i => log.get(to_usize(i) - 1).map(|e| e.term),
    }
}

fn to_usize(i: Index) -> usize {
    usize::try_from(i).expect("index fits")
}

// ---- cluster ------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub delivered: u64,
    pub lost: u64,
    pub crashes: u32,
    pub proposals: u32,
}

pub struct Cluster {
    pub ids: Vec<NodeId>,
    nodes: Vec<Option<Node>>,
    /// What a crashed node left on disk (only meaningful while it is down).
    disks: Vec<Persistent>,
    pub queue: Vec<Envelope>,
    pub now: Time,
    pub bugs: Bugs,
    /// Partition group per node; messages between groups are lost on arrival.
    groups: Vec<u8>,
    node_rng: Rng,
    net_rng: Rng,
    /// Delivery latency range for the natural schedule.
    pub latency: (Time, Time),
    next_seq: u64,
    pub checker: Checker,
    pub violations: Vec<Violation>,
    /// Applied (index, entry) per node, current incarnation.
    pub applied: Vec<Vec<(Index, Entry)>>,
    history: VecDeque<String>,
    /// FNV digest of every event, to compare two runs of the same seed.
    pub digest: u64,
    pub stats: Stats,
    pub label: String,
}

const HISTORY: usize = 48;

impl Cluster {
    pub fn new(n: u8, bugs: Bugs, seed: u64) -> Cluster {
        Cluster::with_disks(vec![Persistent::default(); usize::from(n)], bugs, seed)
    }

    /// A cluster restarted from the given disks (node i+1 gets disks[i]).
    pub fn with_disks(disks: Vec<Persistent>, bugs: Bugs, seed: u64) -> Cluster {
        let n = disks.len();
        let ids: Vec<NodeId> = (1..=n as NodeId).collect();
        let mut rng = Rng::new(seed);
        let mut c = Cluster {
            ids: ids.clone(),
            nodes: vec![None; n],
            disks,
            queue: Vec::new(),
            now: 0,
            bugs,
            groups: vec![0; n],
            node_rng: rng.fork(),
            net_rng: rng.fork(),
            latency: (0, 0),
            next_seq: 0,
            checker: Checker::new(n),
            violations: Vec::new(),
            applied: vec![Vec::new(); n],
            history: VecDeque::new(),
            digest: 0xcbf2_9ce4_8422_2325,
            stats: Stats::default(),
            label: format!("seed {seed}, {n} nodes, bugs {}", bugs.name()),
        };
        for id in ids {
            c.boot(id);
        }
        c
    }

    // ---- inspection ----

    pub fn node(&self, id: NodeId) -> &Node {
        self.nodes[usize::from(id - 1)].as_ref().unwrap_or_else(|| panic!("n{id} is down\n{}", self.report()))
    }

    pub fn up(&self, id: NodeId) -> bool {
        self.nodes[usize::from(id - 1)].is_some()
    }

    pub fn live(&self) -> Vec<NodeId> {
        self.ids.iter().copied().filter(|&id| self.up(id)).collect()
    }

    pub fn down(&self) -> Vec<NodeId> {
        self.ids.iter().copied().filter(|&id| !self.up(id)).collect()
    }

    /// Log of a live node, or what a crashed node has on disk.
    pub fn log_of(&self, id: NodeId) -> &[Entry] {
        match &self.nodes[usize::from(id - 1)] {
            Some(node) => node.log(),
            None => &self.disks[usize::from(id - 1)].log,
        }
    }

    pub fn leaders(&self) -> Vec<NodeId> {
        self.live().into_iter().filter(|&id| self.node(id).role() == Role::Leader).collect()
    }

    /// The live leader with the highest term, if any.
    pub fn leader(&self) -> Option<NodeId> {
        self.leaders().into_iter().max_by_key(|&id| self.node(id).term())
    }

    pub fn applied_indices(&self, id: NodeId) -> Vec<Index> {
        self.applied[usize::from(id - 1)].iter().map(|(i, _)| *i).collect()
    }

    pub fn has_violation(&self, kind: Kind) -> bool {
        self.violations.iter().any(|v| v.kind == kind)
    }

    pub fn kinds(&self) -> Vec<Kind> {
        let mut kinds: Vec<Kind> = self.violations.iter().map(|v| v.kind).collect();
        kinds.sort();
        kinds.dedup();
        kinds
    }

    #[track_caller]
    pub fn assert_safe(&self) {
        assert!(self.violations.is_empty(), "safety violated\n{}", self.report());
    }

    pub fn report(&self) -> String {
        let mut s = format!("== {} at t={}\n", self.label, self.now);
        for v in self.violations.iter().take(4) {
            s += &format!("VIOLATION {:?}: {}\n", v.kind, v.detail);
        }
        for &id in &self.ids {
            s += &match &self.nodes[usize::from(id - 1)] {
                Some(n) => format!(
                    "  n{id} {:<9} t{:<3} commit {:<4} log {}\n",
                    n.role().as_str(),
                    n.term(),
                    n.commit_index(),
                    show_log_short(n.log())
                ),
                None => {
                    let d = &self.disks[usize::from(id - 1)];
                    format!("  n{id} DOWN      t{:<3}             log {}\n", d.term, show_log_short(&d.log))
                }
            };
        }
        s += &format!("  {} in flight; last {} events:\n", self.queue.len(), self.history.len());
        for line in &self.history {
            s += "    ";
            s += line;
            s += "\n";
        }
        s
    }

    fn note(&mut self, line: String) {
        for b in line.bytes().chain(*b"\n") {
            self.digest ^= u64::from(b);
            self.digest = self.digest.wrapping_mul(0x0000_0100_0000_01b3);
        }
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        self.history.push_back(format!("t={:<6} {line}", self.now));
    }

    // ---- driving nodes ----

    fn boot(&mut self, id: NodeId) {
        let slot = usize::from(id - 1);
        let disk = self.disks[slot].clone();
        let node = Node::new(id, self.ids.clone(), disk.clone(), self.now, self.node_rng.fork(), self.bugs);
        // A restored node must report exactly what it was restored from.
        if !self.bugs.forget_vote && node.persistent() != disk {
            self.violations.push(violation(
                Kind::DiskMismatch,
                format!("n{id} restored from {disk:?} but reports {:?}", node.persistent()),
            ));
        }
        self.nodes[slot] = Some(node);
        self.checker.restarted(id);
        self.applied[slot].clear();
        self.after_step(id, &[]);
    }

    pub fn crash(&mut self, id: NodeId) {
        let slot = usize::from(id - 1);
        let node = self.nodes[slot].take().unwrap_or_else(|| panic!("n{id} is already down"));
        self.disks[slot] = node.persistent();
        self.stats.crashes += 1;
        self.note(format!("n{id} crashes (t{}, log {})", node.term(), show_log_short(node.log())));
    }

    pub fn restart(&mut self, id: NodeId) {
        assert!(!self.up(id), "n{id} is not down");
        self.note(format!("n{id} restarts"));
        self.boot(id);
    }

    pub fn crash_restart(&mut self, id: NodeId) {
        self.crash(id);
        self.restart(id);
    }

    /// Jump the clock to `id`'s deadline and fire its timer.
    pub fn fire(&mut self, id: NodeId) {
        let deadline = self.node(id).next_deadline();
        self.now = self.now.max(deadline);
        let now = self.now;
        let slot = usize::from(id - 1);
        let outputs = self.nodes[slot].as_mut().expect("up").handle_timer(now);
        let n = self.node(id);
        self.note(format!("n{id} timer -> {} t{}", n.role().as_str(), n.term()));
        self.absorb(id, outputs);
    }

    /// Let `id`'s election timer run out: fire until its term moves on. Vote
    /// requests a candidate resends while waiting are lost on the way.
    #[track_caller]
    pub fn timeout(&mut self, id: NodeId) {
        assert_ne!(self.node(id).role(), Role::Leader, "a leader has no election timer");
        let term = self.node(id).term();
        for _ in 0..100 {
            let queued = self.queue.len();
            self.fire(id);
            if self.node(id).term() != term {
                return;
            }
            self.queue.truncate(queued);
            self.note(format!("n{id}'s resent vote requests are lost"));
        }
        panic!("n{id} never timed out\n{}", self.report());
    }

    pub fn propose(&mut self, id: NodeId) -> Result<Command, Option<NodeId>> {
        self.next_seq += 1;
        let seq = self.next_seq;
        let cmd = Command { client: 1, seq, op: Op::Put { key: (seq % 3) as u8, value: seq } };
        let now = self.now;
        let slot = usize::from(id - 1);
        let result = self.nodes[slot].as_mut().expect("up").propose(now, cmd.clone());
        match result {
            Ok(outputs) => {
                self.stats.proposals += 1;
                self.note(format!("n{id} accepts proposal v{seq}"));
                self.absorb(id, outputs);
                Ok(cmd)
            }
            Err(hint) => Err(hint),
        }
    }

    fn absorb(&mut self, id: NodeId, outputs: Vec<Output>) {
        let slot = usize::from(id - 1);
        for output in &outputs {
            match output {
                Output::Send { to, msg } => {
                    let at = self.now + self.net_rng.range(self.latency.0, self.latency.1);
                    self.queue.push(Envelope { from: id, to: *to, msg: msg.clone(), at });
                }
                Output::Apply { index, entry } => self.applied[slot].push((*index, entry.clone())),
            }
        }
        self.after_step(id, &outputs);
    }

    fn after_step(&mut self, id: NodeId, outputs: &[Output]) {
        let mut found = Vec::new();
        let node = self.nodes[usize::from(id - 1)].as_ref().expect("up");
        self.checker.observe(node, outputs, &self.ids, &mut found);
        // Only this node's log changed, so only its pairs need checking.
        for &other in &self.ids {
            if other != id {
                if let Err(index) = log_matching(node.log(), self.log_of(other)) {
                    found.push(violation(
                        Kind::LogMatching,
                        format!(
                            "n{id} {} and n{other} {} agree on the term at {index} but not on what precedes it",
                            show_log_short(node.log()),
                            show_log_short(self.log_of(other))
                        ),
                    ));
                }
            }
        }
        for leader in self.leaders() {
            self.checker.completeness(self.node(leader), &mut found);
        }
        /*
         * A leader's commit index must point at an entry a majority stores right
         * now (live logs and crashed disks). Once a current-term entry is on a
         * majority no later leader can remove it, so this holds at every step.
         */
        let node = self.node(id);
        let commit = node.commit_index();
        if node.role() == Role::Leader && commit > 0 && commit <= node.log().len() as Index {
            let entry = &node.log()[to_usize(commit) - 1];
            let holders = self.ids.iter().filter(|&&o| self.log_of(o).get(to_usize(commit) - 1) == Some(entry)).count();
            if holders * 2 <= self.ids.len() {
                found.push(violation(
                    Kind::CommitWithoutMajority,
                    format!("leader n{id} committed {} at {commit}, held by only {holders} nodes", show_entry(entry)),
                ));
            }
        }
        for v in &found {
            self.note(format!("!! {:?}: {}", v.kind, v.detail));
        }
        self.violations.extend(found);
    }

    // ---- network ----

    pub fn connected(&self, a: NodeId, b: NodeId) -> bool {
        self.groups[usize::from(a - 1)] == self.groups[usize::from(b - 1)]
    }

    /// Cut `side` off from everyone else.
    pub fn isolate(&mut self, side: &[NodeId]) {
        for &id in &self.ids {
            self.groups[usize::from(id - 1)] = u8::from(side.contains(&id));
        }
        self.note(format!("partition {side:?} | rest"));
    }

    pub fn set_groups(&mut self, groups: Vec<u8>) {
        self.note(format!("partition groups {groups:?}"));
        self.groups = groups;
    }

    pub fn heal(&mut self) {
        self.groups.iter_mut().for_each(|g| *g = 0);
        self.note("heal".into());
    }

    /// Put a hand-made message on the wire.
    pub fn inject(&mut self, from: NodeId, to: NodeId, msg: Message) {
        self.note(format!("inject n{from}->n{to} {}", show_message(&msg)));
        self.queue.push(Envelope { from, to, msg, at: self.now });
    }

    /// Take message `i` off the wire and hand it to its recipient.
    pub fn deliver_index(&mut self, i: usize) {
        let env = self.queue.remove(i);
        self.now = self.now.max(env.at);
        let what = format!("n{}->n{} {}", env.from, env.to, show_message(&env.msg));
        let slot = usize::from(env.to - 1);
        if self.nodes[slot].is_none() || !self.connected(env.from, env.to) {
            self.stats.lost += 1;
            self.note(format!("lost {what}"));
            return;
        }
        self.stats.delivered += 1;
        let now = self.now;
        let outputs = self.nodes[slot].as_mut().expect("up").handle_message(now, env.from, env.msg);
        let n = self.node(env.to);
        self.note(format!("{what} => n{} {} t{} c{}", env.to, n.role().as_str(), n.term(), n.commit_index()));
        self.absorb(env.to, outputs);
    }

    /// Deliver the oldest queued message matching `pred`. False if none.
    pub fn deliver_first(&mut self, pred: impl Fn(&Envelope) -> bool) -> bool {
        match self.queue.iter().position(pred) {
            Some(i) => {
                self.deliver_index(i);
                true
            }
            None => false,
        }
    }

    /// Deliver matching messages in FIFO order, including the ones the
    /// deliveries themselves produce, until none matches. Returns the count.
    pub fn deliver_matching(&mut self, pred: impl Fn(&Envelope) -> bool) -> usize {
        let mut n = 0;
        while self.deliver_first(&pred) {
            n += 1;
            assert!(n < 200_000, "message storm\n{}", self.report());
        }
        n
    }

    pub fn deliver_all(&mut self) -> usize {
        self.deliver_matching(|_| true)
    }

    pub fn drop_matching(&mut self, pred: impl Fn(&Envelope) -> bool) -> usize {
        let before = self.queue.len();
        self.queue.retain(|e| !pred(e));
        let n = before - self.queue.len();
        if n > 0 {
            self.note(format!("dropped {n} messages"));
        }
        n
    }

    /// Queue a second copy of every matching message.
    pub fn duplicate_matching(&mut self, pred: impl Fn(&Envelope) -> bool) -> usize {
        let copies: Vec<Envelope> = self.queue.iter().filter(|e| pred(e)).cloned().collect();
        let n = copies.len();
        self.queue.extend(copies);
        n
    }

    /// Fire `id`'s timer and deliver everything: with nothing else going on,
    /// it wins the election.
    #[track_caller]
    pub fn elect(&mut self, id: NodeId) {
        self.timeout(id);
        self.deliver_all();
        assert_eq!(self.node(id).role(), Role::Leader, "n{id} should have won\n{}", self.report());
    }

    /// One heartbeat round from the leader, fully delivered.
    pub fn heartbeat(&mut self, leader: NodeId) {
        self.fire(leader);
        self.deliver_all();
    }

    // ---- natural, time-ordered schedule ----

    /// Run the next event in time order: the earliest message or timer.
    pub fn step_natural(&mut self) {
        let msg = self.queue.iter().enumerate().min_by_key(|(_, e)| e.at).map(|(i, e)| (i, e.at));
        let timer = self.live().into_iter().map(|id| (id, self.node(id).next_deadline())).min_by_key(|&(_, t)| t);
        match (msg, timer) {
            (Some((i, at)), Some((_, deadline))) if at <= deadline => self.deliver_index(i),
            (Some((i, _)), None) => self.deliver_index(i),
            (_, Some((id, _))) => self.fire(id),
            (None, None) => {}
        }
    }

    /// Run natural events until `done` holds or `budget` virtual ms pass.
    /// Returns the time it took, if it got there.
    pub fn run_until(&mut self, budget: Time, done: impl Fn(&Cluster) -> bool) -> Option<Time> {
        let start = self.now;
        while self.now <= start + budget {
            if done(self) {
                return Some(self.now - start);
            }
            if !self.violations.is_empty() {
                return None;
            }
            self.step_natural();
        }
        None
    }

    /// True once every live node has applied `cmd`.
    pub fn committed_everywhere(&self, cmd: &Command) -> bool {
        let live = self.live();
        !live.is_empty()
            && live.iter().all(|&id| self.applied[usize::from(id - 1)].iter().any(|(_, e)| e.cmd.as_ref() == Some(cmd)))
    }

    /// Whether the queued vote reply from `from` to `to` says yes.
    pub fn queued_vote(&self, from: NodeId, to: NodeId) -> Option<bool> {
        self.queue.iter().find(|e| e.is(from, to)).and_then(|e| match e.msg {
            Message::RequestVoteResp { granted, .. } => Some(granted),
            _ => None,
        })
    }

    /// One leader everybody agrees on, all in the same term.
    pub fn settled(&self) -> bool {
        let Some(leader) = self.leader() else { return false };
        let term = self.node(leader).term();
        self.live()
            .iter()
            .all(|&id| self.node(id).term() == term && (id == leader || self.node(id).leader_hint() == Some(leader)))
    }
}

// ---- chaos --------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct ChaosOutcome {
    pub seed: u64,
    pub failure: Option<String>,
    pub kinds: Vec<Kind>,
    pub terms_led: usize,
    pub committed: usize,
    pub crashes: u32,
    pub digest: u64,
}

/// Relative weights of the random events in a chaos run; the rest of each
/// 1000 is a natural, time-ordered event.
#[derive(Clone, Copy, Debug)]
pub struct Profile {
    pub steps: usize,
    pub reorder: u64,
    pub drop: u64,
    pub duplicate: u64,
    /// A burst of 20..90 proposals at the leader. Logs longer than one
    /// AppendEntries batch are what the Figure 8 and leader-commit mistakes
    /// need before they can show.
    pub burst: u64,
    pub propose: u64,
    pub crash: u64,
    pub restart: u64,
    pub partition: u64,
    /// Fire a random node's timer now, out of time order.
    pub early_timer: u64,
}

impl Profile {
    /// Many short-lived faults of every kind.
    pub const HARSH: Profile = Profile {
        steps: 300,
        reorder: 90,
        drop: 50,
        duplicate: 40,
        burst: 10,
        propose: 80,
        crash: 30,
        restart: 40,
        partition: 30,
        early_timer: 50,
    };
    /// Fewer, longer faults and more client load: long logs, long divergent tails.
    pub const LONG_LOGS: Profile = Profile {
        steps: 1500,
        reorder: 60,
        drop: 30,
        duplicate: 20,
        burst: 8,
        propose: 40,
        crash: 6,
        restart: 10,
        partition: 6,
        early_timer: 10,
    };
}

/*
 * One randomized run. A cluster of 3 or 5 nodes goes through random events
 * drawn from `profile`: time-ordered deliveries and timers, mixed with
 * out-of-order deliveries, drops, duplicates, client proposals, crashes,
 * restarts, partitions and early timer firings. With `heal`, every fault then
 * stops and the cluster must commit a fresh command on every node within 20 s
 * of virtual time. Every node step is checked by the Checker.
 */
pub fn chaos(seed: u64, bugs: Bugs, profile: Profile, heal: bool) -> ChaosOutcome {
    let mut rng = Rng::new(seed);
    let n = if rng.chance(0.5) { 3 } else { 5 };
    let mut c = Cluster::new(n, bugs, rng.next_u64());
    c.latency = (1, 20);
    c.label = format!("chaos seed {seed}, {n} nodes, bugs {}", bugs.name());
    let p = profile;
    let bands = [p.reorder, p.drop, p.duplicate, p.burst, p.propose, p.crash, p.restart, p.partition, p.early_timer];
    assert!(bands.iter().sum::<u64>() < 1000);

    for _ in 0..p.steps {
        if !c.violations.is_empty() {
            break;
        }
        let pick = |rng: &mut Rng, len: usize| rng.range(0, len as u64 - 1) as usize;
        let mut roll = rng.range(0, 999);
        let mut event = bands.len();
        for (i, &w) in bands.iter().enumerate() {
            if roll < w {
                event = i;
                break;
            }
            roll -= w;
        }
        match event {
            0 if !c.queue.is_empty() => {
                let i = pick(&mut rng, c.queue.len());
                c.deliver_index(i);
            }
            1 if !c.queue.is_empty() => {
                let i = pick(&mut rng, c.queue.len());
                let e = c.queue.remove(i);
                c.note(format!("drop n{}->n{} {}", e.from, e.to, show_message(&e.msg)));
            }
            2 if !c.queue.is_empty() => {
                let i = pick(&mut rng, c.queue.len());
                let mut e = c.queue[i].clone();
                e.at = c.now + rng.range(1, 60);
                c.note(format!("dup n{}->n{} {}", e.from, e.to, show_message(&e.msg)));
                c.queue.push(e);
            }
            3 => {
                if let Some(l) = c.leader() {
                    for _ in 0..rng.range(20, 90) {
                        let _ = c.propose(l);
                    }
                }
            }
            4 => {
                let live = c.live();
                let target = match c.leader() {
                    Some(l) if rng.chance(0.8) => Some(l),
                    _ if !live.is_empty() => Some(live[pick(&mut rng, live.len())]),
                    _ => None,
                };
                if let Some(id) = target {
                    let _ = c.propose(id);
                }
            }
            5 => {
                let live = c.live();
                if !live.is_empty() {
                    c.crash(live[pick(&mut rng, live.len())]);
                }
            }
            6 => {
                let down = c.down();
                if !down.is_empty() {
                    c.restart(down[pick(&mut rng, down.len())]);
                }
            }
            7 => {
                if rng.chance(0.35) {
                    c.heal();
                } else {
                    let groups = (0..n).map(|_| rng.range(0, 1) as u8).collect();
                    c.set_groups(groups);
                }
            }
            8 => {
                let live = c.live();
                if !live.is_empty() {
                    c.fire(live[pick(&mut rng, live.len())]);
                }
            }
            _ => c.step_natural(),
        }
    }

    if heal && c.violations.is_empty() {
        for id in c.down() {
            c.restart(id);
        }
        c.heal();
        c.note("---- faults stop ----".into());
        let start = c.now;
        let mut target: Option<Command> = None;
        let mut proposed_at = 0;
        while c.violations.is_empty() && c.now < start + 20_000 {
            if target.as_ref().is_some_and(|cmd| c.committed_everywhere(cmd)) {
                break;
            }
            if target.is_none() || c.now >= proposed_at + 500 {
                if let Some(l) = c.leader() {
                    if let Ok(cmd) = c.propose(l) {
                        target = Some(cmd);
                        proposed_at = c.now;
                    }
                }
            }
            c.step_natural();
        }
        if c.violations.is_empty() && !target.as_ref().is_some_and(|cmd| c.committed_everywhere(cmd)) {
            c.violations.push(violation(
                Kind::NoProgress,
                format!("nothing committed everywhere 20 s after faults stopped (target {target:?})"),
            ));
        }
    }

    ChaosOutcome {
        seed,
        failure: (!c.violations.is_empty()).then(|| c.report()),
        kinds: c.kinds(),
        terms_led: c.checker.leaders.len(),
        committed: c.checker.committed.len(),
        crashes: c.stats.crashes,
        digest: c.digest,
    }
}

// ---- display ------------------------------------------------------------------

pub fn show_entry(e: &Entry) -> String {
    match &e.cmd {
        None => format!("{}:noop", e.term),
        Some(Command { op: Op::Put { value, .. }, .. }) => format!("{}:v{value}", e.term),
        Some(Command { op: Op::Get { key }, .. }) => format!("{}:get{key}", e.term),
    }
}

pub fn show_log(log: &[Entry]) -> String {
    format!("[{}]", log.iter().map(show_entry).collect::<Vec<_>>().join(" "))
}

/// Run-length view of the terms: `[1 2x200 4]`.
pub fn show_log_short(log: &[Entry]) -> String {
    let mut parts = Vec::new();
    let mut i = 0;
    while i < log.len() {
        let t = log[i].term;
        let run = log[i..].iter().take_while(|e| e.term == t).count();
        parts.push(if run == 1 { t.to_string() } else { format!("{t}x{run}") });
        i += run;
    }
    format!("[{}]", parts.join(" "))
}

pub fn show_message(msg: &Message) -> String {
    match msg {
        Message::RequestVote { term, last_log_index, last_log_term, .. } => {
            format!("RV(t{term} last {last_log_index}@{last_log_term})")
        }
        Message::RequestVoteResp { term, granted } => format!("RVR(t{term} {})", if *granted { "yes" } else { "no" }),
        Message::AppendEntries { term, prev_log_index, prev_log_term, entries, leader_commit, .. } => {
            format!("AE(t{term} prev {prev_log_index}@{prev_log_term} +{} c{leader_commit})", entries.len())
        }
        Message::AppendEntriesResp { term, success, match_index } => {
            format!("AER(t{term} {} m{match_index})", if *success { "ok" } else { "no" })
        }
    }
}
