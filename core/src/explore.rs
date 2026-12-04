/*!
 * Bounded exhaustive exploration: bounded explicit-state model checking for a
 * tiny cluster.
 *
 * The simulator samples schedules at random; this module enumerates every one
 * of them up to a bound, in the spirit of dslabs and of TLC running the TLA+
 * Raft spec. A step is one choice: deliver an in-flight message, drop one, let
 * a node's election timer run out, fire its short timer (a leader's heartbeat,
 * a candidate's vote resend), crash a node, restart it, or hand the leader a
 * client command. Depth, crashes, drops and proposals are each bounded. The
 * search is a DFS over copy-on-write worlds that stores a fingerprint of every
 * state it reaches, so schedules that reach the same state are explored
 * onward only once.
 *
 * Timers are abstract: any node that is not leading may time out at any step,
 * whatever its clock says. An election timeout jumps the shared clock a full
 * ELECTION_MAX_MS ahead, past any election deadline a node can hold, so it
 * always starts an election. The short timer is a separate choice that moves
 * the clock up to the node's `next_deadline`; on a leader it always sends
 * heartbeats. The fingerprint leaves out the clock, the deadlines and the
 * per-node RNG (which only draws deadlines), on the claim that they do not
 * change which behaviours are reachable. Only `Node::handle_timer` reads a
 * deadline, and the two choices reach every branch of it, with one
 * exception. A candidate's short timer resends its vote requests only while
 * its heartbeat deadline comes before its election deadline and the clock has
 * not passed the latter. Afterwards (a few resends later, or as soon as any
 * node's election timeout jumps the clock) the same choice starts an
 * election, exactly as the election timeout would. So the model can lose a
 * resend that real timing would allow, both on that clock jump and when the
 * fingerprint merges a candidate that may still resend with one that may not.
 * A resend repeats, unchanged, the RequestVote the candidate sent when its
 * term began (its term and log cannot change while it stays candidate), to
 * peers whose answer has not arrived, so the schedules left out are those
 * where a peer receives the same vote request twice. I have not proven that
 * harmless. I checked it once instead, with a throwaway variant in which a
 * candidate's short timer always resends, so no deadline matters anywhere:
 * the default bound grew from 2,951,870 to 2,969,741 states and every bug
 * got the same verdict.
 */
use std::fmt::{self, Write as _};
use std::rc::Rc;

use crate::raft::{Node, ELECTION_MAX_MS};
use crate::rng::Rng;
use crate::types::*;

#[derive(Clone, Debug)]
pub struct ExploreConfig {
    pub nodes: u8,
    /// Longest choice sequence explored.
    pub depth: u32,
    pub max_crashes: u32,
    pub max_drops: u32,
    pub max_proposals: u32,
    /// Most entries per AppendEntries (`Node::set_max_batch`).
    pub max_batch: Index,
    pub bugs: Bugs,
}

impl ExploreConfig {
    /*
     * The bound the README quotes: 3 nodes, every schedule of 9 steps with up
     * to one crash and one client command. Drops are off because they cannot
     * expose a safety bug: on an asynchronous network a lost message looks
     * exactly like one still in flight that is never delivered, and that
     * schedule is explored anyway. They only add states.
     *
     * Batches are one entry: a short batch lets a follower's log trail what
     * the leader's message vouches for, which two of the known bugs need.
     */
    pub fn new(bugs: Bugs) -> ExploreConfig {
        ExploreConfig { nodes: 3, depth: 9, max_crashes: 1, max_drops: 0, max_proposals: 1, max_batch: 1, bugs }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExploreReport {
    /// Distinct states reached (after deduplication).
    pub states: u64,
    /// Steps executed, including those that landed on an already seen state.
    pub transitions: u64,
    pub max_depth_reached: u32,
    /// What went wrong, and the numbered steps from the initial state to it.
    pub violation: Option<(String, Vec<String>)>,
    /// True when every schedule within the bound was checked.
    pub exhausted: bool,
}

pub fn explore(cfg: &ExploreConfig) -> ExploreReport {
    assert!(cfg.nodes >= 1, "a cluster needs at least one node");
    let world = World::initial(cfg);
    let mut explorer = Explorer {
        cfg,
        visited: Visited::new(),
        path: Vec::new(),
        report: ExploreReport { states: 1, transitions: 0, max_depth_reached: 0, violation: None, exhausted: false },
    };
    explorer.visited.should_visit(world.fingerprint(), cfg.depth);

    match explorer.dfs(&world, 0) {
        Ok(()) => explorer.report.exhausted = true,
        Err(description) => {
            let trace = replay(cfg, &explorer.path);
            explorer.report.violation = Some((description, trace));
        }
    }
    explorer.report
}

struct Explorer<'a> {
    cfg: &'a ExploreConfig,
    visited: Visited,
    /// Choices from the initial state to the world being expanded.
    path: Vec<Choice>,
    report: ExploreReport,
}

impl Explorer<'_> {
    /// Expands `world`. On a violation the offending choice is left on
    /// `self.path`, so the path is the counterexample.
    fn dfs(&mut self, world: &World, depth: u32) -> Result<(), String> {
        self.report.max_depth_reached = self.report.max_depth_reached.max(depth);
        if depth == self.cfg.depth {
            return Ok(());
        }
        let remaining = self.cfg.depth - depth - 1;
        for choice in world.choices() {
            let mut next = world.clone();
            self.report.transitions += 1;
            self.path.push(choice);
            next.step(choice)?;

            match self.visited.should_visit(next.fingerprint(), remaining) {
                Visit::New => {
                    self.report.states += 1;
                    self.dfs(&next, depth + 1)?;
                }
                Visit::Again => self.dfs(&next, depth + 1)?,
                Visit::Skip => {}
            }
            self.path.pop();
        }
        Ok(())
    }
}

/// Re-runs a choice sequence from the initial state, narrating each step.
fn replay(cfg: &ExploreConfig, path: &[Choice]) -> Vec<String> {
    let mut world = World::initial(cfg);
    let mut lines = Vec::with_capacity(path.len());
    for (i, &choice) in path.iter().enumerate() {
        let mut what = world.describe(choice);
        let term = |world: &World, id| world.up(id).map(Node::term);
        let before = if let Choice::Tick(id) = choice { term(&world, id) } else { None };
        // The last step is the one that fails; its effects are still shown.
        let _ = world.step(choice);
        if let Choice::Tick(id) = choice {
            // A candidate's next deadline may be the election itself.
            if term(&world, id) != before {
                what = format!("n{id} election timer fires");
            }
        }
        lines.push(format!("{:>2}. {what:<52} => {}", i + 1, world.summary()));
    }
    lines
}

// ---- the world --------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
struct Envelope {
    /// Fingerprint of the rest, computed once when the message is sent.
    hash: u64,
    from: NodeId,
    to: NodeId,
    msg: Message,
}

impl Envelope {
    fn new(from: NodeId, to: NodeId, msg: Message) -> Envelope {
        let mut h = Fnv::new();
        write!(h, "{from} {to} {msg:?}").expect("hashing never fails");
        Envelope { hash: h.finish(), from, to, msg }
    }
}

/*
 * Nodes, disks and messages sit behind `Rc` so that cloning a world for the
 * next branch copies pointers; a step then deep-copies only the one node it
 * touches (`Rc::make_mut`).
 */
#[derive(Clone, Debug)]
enum Slot {
    Up(Rc<Node>),
    /// Crashed: only what the node had on disk survives.
    Down(Rc<Persistent>),
}

#[derive(Clone, Copy, Debug)]
enum Choice {
    /// Index into `World::in_flight`.
    Deliver(usize),
    Drop(usize),
    /// The election timer runs out: a follower or candidate starts a new term.
    Timeout(NodeId),
    /// The short timer: a leader's heartbeat or a candidate's vote resend.
    Tick(NodeId),
    Crash(NodeId),
    Restart(NodeId),
    Propose(NodeId),
}

#[derive(Clone, Debug)]
struct World {
    peers: Vec<NodeId>,
    bugs: Bugs,
    max_batch: Index,
    slots: Vec<Slot>,
    /// Fingerprint of each slot, refreshed whenever a step touches it.
    slot_hashes: Vec<u64>,
    /// A multiset: order carries no meaning, any message may arrive next.
    in_flight: Vec<Rc<Envelope>>,
    now: Time,
    crashes_left: u32,
    drops_left: u32,
    proposals_left: u32,
    /// Sequence number, and value, of the next client command.
    next_seq: u64,
    /// Every (term, leader) seen so far, sorted, for election safety.
    leaders: Vec<(Term, NodeId)>,
    /// Entry applied at each index by whichever node applied it first.
    applied: Vec<Entry>,
    applied_hash: u64,
}

impl World {
    fn initial(cfg: &ExploreConfig) -> World {
        let peers: Vec<NodeId> = (1..=cfg.nodes).collect();
        let slots: Vec<Slot> = peers
            .iter()
            .map(|&id| Slot::Up(Rc::new(fresh_node(id, &peers, Persistent::default(), 0, cfg.bugs, cfg.max_batch))))
            .collect();
        World {
            slot_hashes: slots.iter().map(hash_slot).collect(),
            peers,
            bugs: cfg.bugs,
            max_batch: cfg.max_batch,
            slots,
            in_flight: Vec::new(),
            now: 0,
            crashes_left: cfg.max_crashes,
            drops_left: cfg.max_drops,
            proposals_left: cfg.max_proposals,
            next_seq: 1,
            leaders: Vec::new(),
            applied: Vec::new(),
            applied_hash: 0,
        }
    }

    fn slot(&self, id: NodeId) -> &Slot {
        &self.slots[usize::from(id - 1)]
    }

    fn up(&self, id: NodeId) -> Option<&Node> {
        match self.slot(id) {
            Slot::Up(node) => Some(node),
            Slot::Down(_) => None,
        }
    }

    fn up_mut(&mut self, id: NodeId) -> &mut Node {
        match &mut self.slots[usize::from(id - 1)] {
            Slot::Up(node) => Rc::make_mut(node),
            Slot::Down(_) => panic!("n{id} is down"),
        }
    }

    fn live_nodes(&self) -> impl Iterator<Item = &Node> {
        self.slots.iter().filter_map(|slot| match slot {
            Slot::Up(node) => Some(&**node),
            Slot::Down(_) => None,
        })
    }

    /// Every enabled choice, in a fixed order so the search is deterministic.
    fn choices(&self) -> Vec<Choice> {
        let mut choices = Vec::new();
        // Identical copies of a message lead to identical states: branch once.
        let distinct = |i: usize| !self.in_flight[..i].contains(&self.in_flight[i]);

        for (i, env) in self.in_flight.iter().enumerate() {
            // A message to a crashed node waits; it may still arrive after a restart.
            if self.up(env.to).is_some() && distinct(i) {
                choices.push(Choice::Deliver(i));
            }
        }
        for &id in &self.peers {
            match self.slot(id) {
                Slot::Up(node) => {
                    if node.role() != Role::Leader {
                        choices.push(Choice::Timeout(id));
                    }
                    if node.role() != Role::Follower {
                        choices.push(Choice::Tick(id));
                    }
                    if node.role() == Role::Leader && self.proposals_left > 0 {
                        choices.push(Choice::Propose(id));
                    }
                    if self.crashes_left > 0 {
                        choices.push(Choice::Crash(id));
                    }
                }
                Slot::Down(_) => choices.push(Choice::Restart(id)),
            }
        }
        if self.drops_left > 0 {
            choices.extend((0..self.in_flight.len()).filter(|&i| distinct(i)).map(Choice::Drop));
        }
        choices
    }

    /// Applies one choice, then checks every invariant.
    fn step(&mut self, choice: Choice) -> Result<(), String> {
        let touched = match choice {
            Choice::Deliver(i) => {
                let env = self.in_flight.remove(i);
                let now = self.now;
                let outputs = self.up_mut(env.to).handle_message(now, env.from, env.msg.clone());
                self.absorb(env.to, outputs)?;
                Some(env.to)
            }
            Choice::Drop(i) => {
                self.in_flight.remove(i);
                self.drops_left -= 1;
                None
            }
            Choice::Timeout(id) => {
                self.now += ELECTION_MAX_MS;
                let now = self.now;
                let outputs = self.up_mut(id).handle_timer(now);
                self.absorb(id, outputs)?;
                Some(id)
            }
            Choice::Tick(id) => {
                self.now = self.now.max(self.up_mut(id).next_deadline());
                let now = self.now;
                let outputs = self.up_mut(id).handle_timer(now);
                self.absorb(id, outputs)?;
                Some(id)
            }
            Choice::Crash(id) => {
                let disk = self.up_mut(id).persistent();
                self.slots[usize::from(id - 1)] = Slot::Down(Rc::new(disk));
                self.crashes_left -= 1;
                Some(id)
            }
            Choice::Restart(id) => {
                let Slot::Down(disk) = self.slot(id) else { panic!("n{id} is not down") };
                let node = fresh_node(id, &self.peers, Persistent::clone(disk), self.now, self.bugs, self.max_batch);
                self.slots[usize::from(id - 1)] = Slot::Up(Rc::new(node));
                Some(id)
            }
            Choice::Propose(id) => {
                let cmd = Command { client: 1, seq: self.next_seq, op: Op::Put { key: 0, value: self.next_seq } };
                self.next_seq += 1;
                self.proposals_left -= 1;
                let now = self.now;
                let outputs = self.up_mut(id).propose(now, cmd).expect("only leaders are offered proposals");
                self.absorb(id, outputs)?;
                Some(id)
            }
        };
        if let Some(id) = touched {
            let i = usize::from(id - 1);
            self.slot_hashes[i] = hash_slot(&self.slots[i]);
        }
        self.discard_ignored_responses();
        self.check()
    }

    fn absorb(&mut self, from: NodeId, outputs: Vec<Output>) -> Result<(), String> {
        for output in outputs {
            match output {
                Output::Send { to, msg } => self.in_flight.push(Rc::new(Envelope::new(from, to, msg))),
                Output::Apply { index, entry } => self.record_apply(from, index, entry)?,
            }
        }
        Ok(())
    }

    /// State machine safety: no two nodes apply different entries at an index.
    fn record_apply(&mut self, node: NodeId, index: Index, entry: Entry) -> Result<(), String> {
        match self.applied.get(to_usize(index) - 1) {
            Some(first) if *first != entry => Err(format!(
                "state machine safety: n{node} applied {} at index {index}, where {} was applied before",
                name_entry(&entry),
                name_entry(first)
            )),
            Some(_) => Ok(()),
            // Nodes apply 1, 2, 3, ... in order, so a new index extends the record.
            None => {
                let mut h = Fnv(self.applied_hash);
                write!(h, "{entry:?}").expect("hashing never fails");
                self.applied_hash = h.0;
                self.applied.push(entry);
                Ok(())
            }
        }
    }

    /*
     * A response from an older term than its receiver's is ignored on arrival,
     * and terms never go down (they survive crashes), so it will be ignored
     * whenever it arrives. Removing it now merges states that differ only in
     * such dead messages, without hiding any behaviour.
     */
    fn discard_ignored_responses(&mut self) {
        let slots = &self.slots;
        let term_of = |id: NodeId| match &slots[usize::from(id - 1)] {
            Slot::Up(node) => node.term(),
            Slot::Down(disk) => disk.term,
        };
        self.in_flight.retain(|env| match env.msg {
            Message::RequestVoteResp { term, .. } | Message::AppendEntriesResp { term, .. } => term >= term_of(env.to),
            Message::RequestVote { .. } | Message::AppendEntries { .. } => true,
        });
    }

    fn check(&mut self) -> Result<(), String> {
        // Election safety: at most one leader per term, over the whole history.
        let mut new_leaders = Vec::new();
        for node in self.live_nodes().filter(|node| node.role() == Role::Leader) {
            let (term, id) = (node.term(), node.id());
            match self.leaders.iter().find(|&&(t, _)| t == term) {
                Some(&(_, first)) if first != id => {
                    return Err(format!("election safety: n{first} and n{id} are both leader of term {term}"));
                }
                Some(_) => {}
                None => new_leaders.push((term, id)),
            }
        }
        self.leaders.extend(new_leaders);
        self.leaders.sort_unstable();

        for node in self.live_nodes() {
            let (id, commit, log) = (node.id(), node.commit_index(), node.log());
            if commit > log.len() as Index {
                return Err(format!("n{id} has commit index {commit} past its last entry {}", log.len()));
            }
            /*
             * Everything up to the commit index has been applied (by this node,
             * at the latest), so it must still read exactly as applied. This
             * catches a committed entry being overwritten before anyone else
             * gets to apply the replacement.
             */
            let committed = to_usize(commit).min(self.applied.len());
            if let Some(i) = (0..committed).find(|&i| log[i] != self.applied[i]) {
                return Err(format!(
                    "state machine safety: n{id} overwrote committed index {} ({}) with {}",
                    i + 1,
                    name_entry(&self.applied[i]),
                    name_entry(&log[i])
                ));
            }
        }

        // Log matching, over crashed nodes' disks too.
        for (a, b) in pairs(&self.peers) {
            let (log_a, log_b) = (self.log_of(a), self.log_of(b));
            let shared = log_a.len().min(log_b.len());
            // At the highest index where the terms agree, the prefixes must be identical.
            if let Some(i) = (0..shared).rev().find(|&i| log_a[i].term == log_b[i].term) {
                if log_a[..=i] != log_b[..=i] {
                    return Err(format!(
                        "log matching: n{a} and n{b} hold the same term at index {} but differ up to it",
                        i + 1
                    ));
                }
            }
        }
        Ok(())
    }

    fn log_of(&self, id: NodeId) -> &[Entry] {
        match self.slot(id) {
            Slot::Up(node) => node.log(),
            Slot::Down(disk) => &disk.log,
        }
    }

    /*
     * A 64-bit digest of everything that can influence the future: nodes,
     * in-flight messages (as a multiset), remaining fault budgets, and the
     * history the checks compare against. A collision could prune an unseen
     * state; at 64 bits and a few million states the odds are about 1e-6.
     */
    fn fingerprint(&self) -> u64 {
        let mut h = Fnv::new();
        for &slot in &self.slot_hashes {
            h.write_u64(slot);
        }
        let mut messages: Vec<u64> = self.in_flight.iter().map(|env| env.hash).collect();
        messages.sort_unstable();
        h.write_u64(messages.len() as u64);
        for m in messages {
            h.write_u64(m);
        }
        for budget in [self.crashes_left, self.drops_left, self.proposals_left] {
            h.write_u64(u64::from(budget));
        }
        for &(term, id) in &self.leaders {
            h.write_u64(term);
            h.write_u64(u64::from(id));
        }
        h.write_u64(self.applied_hash);
        h.finish()
    }

    // ---- narration, only used to print a counterexample --------------------

    fn describe(&self, choice: Choice) -> String {
        match choice {
            Choice::Deliver(i) => {
                let env = &self.in_flight[i];
                format!("deliver n{}->n{} {}", env.from, env.to, show_message(&env.msg))
            }
            Choice::Drop(i) => {
                let env = &self.in_flight[i];
                format!("drop    n{}->n{} {}", env.from, env.to, show_message(&env.msg))
            }
            Choice::Timeout(id) => format!("n{id} election timer fires"),
            Choice::Tick(id) => match self.up(id).map(Node::role) {
                Some(Role::Leader) => format!("n{id} heartbeat timer fires"),
                _ => format!("n{id} resends vote requests"),
            },
            Choice::Crash(id) => format!("n{id} crashes"),
            Choice::Restart(id) => format!("n{id} restarts from disk"),
            Choice::Propose(id) => format!("client proposes v{} to n{id}", self.next_seq),
        }
    }

    fn summary(&self) -> String {
        let mut parts: Vec<String> = self
            .slots
            .iter()
            .zip(&self.peers)
            .map(|(slot, id)| match slot {
                Slot::Up(node) => format!(
                    "n{id} {} t{} {} c{}",
                    role_letter(node.role()),
                    node.term(),
                    show_log(node.log()),
                    node.commit_index()
                ),
                Slot::Down(disk) => format!("n{id} DOWN t{} {}", disk.term, show_log(&disk.log)),
            })
            .collect();
        parts.push(format!("{} in flight", self.in_flight.len()));
        parts.join(" | ")
    }
}

fn fresh_node(id: NodeId, peers: &[NodeId], disk: Persistent, now: Time, bugs: Bugs, max_batch: Index) -> Node {
    // The seed is irrelevant under abstract timers; fixed so runs repeat exactly.
    let mut node = Node::new(id, peers.to_vec(), disk, now, Rng::new(u64::from(id)), bugs);
    node.set_max_batch(max_batch);
    node
}

fn pairs(ids: &[NodeId]) -> impl Iterator<Item = (NodeId, NodeId)> + '_ {
    ids.iter().enumerate().flat_map(move |(i, &a)| ids[i + 1..].iter().map(move |&b| (a, b)))
}

fn to_usize(index: Index) -> usize {
    usize::try_from(index).expect("log index fits in memory")
}

fn role_letter(role: Role) -> char {
    match role {
        Role::Follower => 'F',
        Role::Candidate => 'C',
        Role::Leader => 'L',
    }
}

/// `1` is a term-1 no-op, `2:v1` a term-2 client write of value 1.
fn show_entry(entry: &Entry) -> String {
    match &entry.cmd {
        None => entry.term.to_string(),
        Some(Command { op: Op::Put { value, .. }, .. }) => format!("{}:v{value}", entry.term),
        Some(Command { op: Op::Get { key }, .. }) => format!("{}:get{key}", entry.term),
    }
}

/// The long form, for violation messages: "the term-1 no-op", "term-2 write v1".
fn name_entry(entry: &Entry) -> String {
    match &entry.cmd {
        None => format!("the term-{} no-op", entry.term),
        Some(Command { op: Op::Put { value, .. }, .. }) => format!("term-{} write v{value}", entry.term),
        Some(Command { op: Op::Get { key }, .. }) => format!("term-{} read of key {key}", entry.term),
    }
}

fn show_log(log: &[Entry]) -> String {
    let entries: Vec<String> = log.iter().map(show_entry).collect();
    format!("[{}]", entries.join(" "))
}

fn show_message(msg: &Message) -> String {
    match msg {
        Message::RequestVote { term, last_log_index, last_log_term, .. } => {
            format!("RequestVote(t{term}, last {last_log_index}@t{last_log_term})")
        }
        Message::RequestVoteResp { term, granted } => {
            format!("Vote(t{term}, {})", if *granted { "yes" } else { "no" })
        }
        Message::AppendEntries { term, prev_log_index, prev_log_term, entries, leader_commit, .. } => format!(
            "Append(t{term}, prev {prev_log_index}@t{prev_log_term}, {}, commit {leader_commit})",
            show_log(entries)
        ),
        Message::AppendEntriesResp { term, success, match_index } => {
            format!("AppendResp(t{term}, {}, match {match_index})", if *success { "ok" } else { "fail" })
        }
    }
}

// ---- fingerprinting -----------------------------------------------------------

/*
 * A live node hashes itself (`Node::hash_state`), because its votes and
 * replication progress are private and some of its fields must be left out.
 * Disks, messages and applied entries are plain data from types.rs whose
 * derived Debug prints every field, so their Debug text is hashed whole.
 */
fn hash_slot(slot: &Slot) -> u64 {
    let mut h = Fnv::new();
    match slot {
        Slot::Up(node) => {
            h.write(b"up ");
            node.hash_state(&mut |bytes| h.write(bytes));
        }
        Slot::Down(disk) => write!(h, "down {disk:?}").expect("hashing never fails"),
    }
    h.finish()
}

/// FNV-1a with a final mix: tiny, dependency-free and the same everywhere.
struct Fnv(u64);

impl Fnv {
    fn new() -> Fnv {
        Fnv(0xcbf2_9ce4_8422_2325)
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.write(&value.to_le_bytes());
    }

    /// FNV's low bits are weak; a SplitMix finalizer spreads them for probing.
    fn finish(&self) -> u64 {
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

impl fmt::Write for Fnv {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.write(s.as_bytes());
        Ok(())
    }
}

// ---- visited table ------------------------------------------------------------

enum Visit {
    New,
    /// Seen before, but with less depth left to explore below it.
    Again,
    Skip,
}

/*
 * Open-addressing map from fingerprint to the most depth budget the state has
 * been explored with. A depth-bounded DFS must remember that: a state first
 * reached deep in the tree and cut off by the bound has to be expanded again
 * when a shorter path reaches it. Linear probing; fingerprint 0 marks a free
 * slot, so a real 0 is nudged to 1.
 */
struct Visited {
    slots: Vec<(u64, u32)>,
    len: usize,
}

impl Visited {
    fn new() -> Visited {
        Visited { slots: vec![(0, 0); 1 << 16], len: 0 }
    }

    fn should_visit(&mut self, fingerprint: u64, remaining: u32) -> Visit {
        if 2 * (self.len + 1) > self.slots.len() {
            self.grow();
        }
        let key = fingerprint.max(1);
        let i = self.probe(key);
        let (stored, budget) = &mut self.slots[i];
        if *stored == 0 {
            *stored = key;
            *budget = remaining;
            self.len += 1;
            Visit::New
        } else if remaining > *budget {
            *budget = remaining;
            Visit::Again
        } else {
            Visit::Skip
        }
    }

    /// Slot holding `key`, or the free slot where it belongs.
    fn probe(&self, key: u64) -> usize {
        let mask = self.slots.len() - 1;
        let mut i = key as usize & mask;
        while self.slots[i].0 != 0 && self.slots[i].0 != key {
            i = (i + 1) & mask;
        }
        i
    }

    fn grow(&mut self) {
        let bigger = vec![(0, 0); self.slots.len() * 2];
        let old = std::mem::replace(&mut self.slots, bigger);
        for (key, budget) in old.into_iter().filter(|&(key, _)| key != 0) {
            let i = self.probe(key);
            self.slots[i] = (key, budget);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bound(depth: u32, max_crashes: u32, bugs: Bugs) -> ExploreConfig {
        ExploreConfig { nodes: 3, depth, max_crashes, max_drops: 0, max_proposals: 1, max_batch: 1, bugs }
    }

    fn bug(name: &str) -> Bugs {
        Bugs::from_name(name).expect("known bug name")
    }

    fn node(now: Time, seed: u64) -> Node {
        Node::new(1, vec![1, 2, 3, 4, 5], Persistent::default(), now, Rng::new(seed), Bugs::none())
    }

    fn slot_hash(node: &Node) -> u64 {
        hash_slot(&Slot::Up(Rc::new(node.clone())))
    }

    /// Drives a world by hand, naming each message by how a trace prints it.
    struct Script {
        world: World,
        steps: usize,
    }

    impl Script {
        fn new(bugs: Bugs) -> Script {
            Script { world: World::initial(&bound(0, 0, bugs)), steps: 0 }
        }

        fn step(&mut self, choice: Choice) -> Result<(), String> {
            self.steps += 1;
            self.world.step(choice)
        }

        fn timeout(&mut self, id: NodeId) -> Result<(), String> {
            self.step(Choice::Timeout(id))
        }

        fn propose(&mut self, id: NodeId) -> Result<(), String> {
            self.step(Choice::Propose(id))
        }

        /// Delivers the first message from `from` to `to` whose printed form starts with `what`.
        fn deliver(&mut self, from: NodeId, to: NodeId, what: &str) -> Result<(), String> {
            let found = self
                .world
                .in_flight
                .iter()
                .position(|env| env.from == from && env.to == to && show_message(&env.msg).starts_with(what));
            let i = found.unwrap_or_else(|| {
                panic!("step {}: no n{from}->n{to} {what} in flight; {}", self.steps + 1, self.world.summary())
            });
            self.step(Choice::Deliver(i))
        }
    }

    /*
     * Figure 8 of the Raft paper, squeezed into three nodes. n1 leads term 1
     * with a no-op nobody else gets. n3 hears of term 1, then leads term 2
     * with its own no-op at the same index. n1 wins term 3, and its one-entry
     * batches carry only the old term-1 entry to n2: counting that replica
     * commits it, which is the commit-old-term bug. n3 then wins term 4 with
     * n2's vote (its last term is newer) and overwrites index 1 on n1.
     */
    fn figure_8(s: &mut Script) -> Result<(), String> {
        s.timeout(1)?;
        s.deliver(1, 2, "RequestVote")?;
        s.deliver(2, 1, "Vote(t1, yes")?;
        s.deliver(1, 3, "RequestVote(t1")?;
        s.timeout(3)?;
        s.deliver(3, 2, "RequestVote")?;
        s.deliver(2, 3, "Vote(t2, yes")?;
        s.deliver(3, 1, "RequestVote(t2")?;
        s.timeout(1)?;
        s.deliver(1, 2, "RequestVote(t3")?;
        s.deliver(2, 1, "Vote(t3, yes")?;
        s.deliver(1, 2, "Append(t3, prev 1")?;
        s.deliver(2, 1, "AppendResp(t3, fail")?;
        s.deliver(1, 2, "Append(t3, prev 0")?;
        s.deliver(2, 1, "AppendResp(t3, ok, match 1")?;
        s.deliver(1, 3, "RequestVote(t3")?;
        s.timeout(3)?;
        s.deliver(3, 2, "RequestVote(t4")?;
        s.deliver(2, 3, "Vote(t4, yes")?;
        s.deliver(3, 1, "Append(t4, prev 1")?;
        s.deliver(1, 3, "AppendResp(t4, fail")?;
        s.deliver(3, 1, "Append(t4, prev 0")
    }

    /*
     * n1 leads term 1 and writes v1 at index 2 that only it holds. n3 leads
     * term 2 (a no-op at index 2, copied to n2), n2 leads term 3 and commits
     * through index 3. n1 rejects n2's first append, so n2 retries from the
     * start with a one-entry batch and leader_commit 3. That message vouches
     * for index 1 only, yet trust-leader-commit commits n1's stale index 2.
     */
    fn stale_tail(s: &mut Script) -> Result<(), String> {
        s.timeout(1)?;
        s.deliver(1, 2, "RequestVote")?;
        s.deliver(2, 1, "Vote(t1, yes")?;
        s.deliver(1, 2, "Append(t1, prev 0")?;
        s.deliver(1, 3, "Append(t1, prev 0")?;
        s.propose(1)?;
        s.timeout(3)?;
        s.deliver(3, 2, "RequestVote(t2")?;
        s.deliver(2, 3, "Vote(t2, yes")?;
        s.deliver(3, 1, "RequestVote(t2")?;
        s.deliver(3, 2, "Append(t2, prev 1")?;
        s.timeout(2)?;
        s.deliver(2, 3, "RequestVote(t3")?;
        s.deliver(3, 2, "Vote(t3, yes")?;
        s.deliver(2, 3, "Append(t3, prev 2")?;
        s.deliver(3, 2, "AppendResp(t3, ok, match 3")?;
        s.deliver(2, 1, "Append(t3, prev 2")?;
        s.deliver(1, 2, "AppendResp(t3, fail")?;
        s.deliver(2, 1, "Append(t3, prev 0")
    }

    #[test]
    fn correct_raft_survives_every_schedule_within_the_bound() {
        let report = explore(&bound(8, 1, Bugs::none()));
        assert_eq!(report.violation, None);
        assert!(report.exhausted);
        assert_eq!(report.max_depth_reached, 8);
        assert!(report.states > 500_000, "explored only {} states", report.states);
    }

    #[test]
    fn finds_skip_log_check_without_any_fault() {
        let report = explore(&bound(9, 0, bug("skip-log-check")));
        let (what, trace) = report.violation.expect("the bug is reachable in 9 steps");
        assert!(what.starts_with("state machine safety"), "{what}");
        assert!(trace.len() <= 9);
        assert!(trace[0].starts_with(" 1. "), "{}", trace[0]);
        assert!(!report.exhausted);
    }

    /*
     * Depth 8 is the shortest bound that reaches forget-vote: depth 7 with a
     * crash finds nothing. At the README's depth of 9 the DFS meets a 9-step
     * trace first (it is not shortest-first), with a heartbeat that changes
     * nothing; this test pins down the minimum instead.
     */
    #[test]
    fn finds_forget_vote_through_a_crash_at_minimal_depth() {
        let report = explore(&bound(8, 1, bug("forget-vote")));
        let (what, trace) = report.violation.expect("the bug is reachable in 8 steps");
        assert!(what.starts_with("election safety"), "{what}");
        assert!(trace.iter().any(|step| step.contains("crashes")));
        assert!(trace.iter().any(|step| step.contains("restarts from disk")));
    }

    #[test]
    fn forget_vote_is_harmless_without_crashes() {
        let report = explore(&bound(7, 0, bug("forget-vote")));
        assert_eq!(report.violation, None);
        assert!(report.exhausted);
    }

    #[test]
    fn commit_old_term_breaks_figure_8() {
        let mut s = Script::new(bug("commit-old-term"));
        let err = figure_8(&mut s).expect_err("the old entry was committed, then overwritten");
        assert!(err.contains("overwrote committed index 1"), "{err}");
        assert_eq!(s.steps, 22);

        let mut s = Script::new(Bugs::none());
        assert_eq!(figure_8(&mut s), Ok(()), "correct Raft never committed the old entry");
    }

    #[test]
    fn trust_leader_commit_commits_a_stale_tail() {
        let mut s = Script::new(bug("trust-leader-commit"));
        let err = stale_tail(&mut s).expect_err("n1 applies its stale v1");
        assert!(err.starts_with("state machine safety: n1 applied term-1 write v1 at index 2"), "{err}");
        assert_eq!(s.steps, 19);

        let mut s = Script::new(Bugs::none());
        assert_eq!(stale_tail(&mut s), Ok(()));
    }

    #[test]
    fn exploration_is_deterministic() {
        let cfg = ExploreConfig {
            nodes: 3,
            depth: 6,
            max_crashes: 1,
            max_drops: 1,
            max_proposals: 1,
            max_batch: 1,
            bugs: Bugs::none(),
        };
        let first = explore(&cfg);
        assert_eq!(first, explore(&cfg));
        assert!(first.states > 10_000);
    }

    #[test]
    fn fingerprint_leaves_out_clock_rng_and_leader_hint() {
        // Different deadlines and RNG state.
        assert_eq!(slot_hash(&node(0, 1)), slot_hash(&node(5_000, 99)));

        // Followers of term 1 that differ only in which leader they last heard.
        let heartbeat = |leader| Message::AppendEntries {
            term: 1,
            leader,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            leader_commit: 0,
        };
        let (mut a, mut b) = (node(0, 1), node(0, 1));
        a.handle_message(0, 2, heartbeat(2));
        b.handle_message(0, 3, heartbeat(3));
        assert_eq!((a.leader_hint(), b.leader_hint()), (Some(2), Some(3)));
        assert_eq!(slot_hash(&a), slot_hash(&b));
    }

    #[test]
    fn fingerprint_sees_private_vote_state() {
        // Candidates of term 1 that differ only in who granted or answered.
        let mut alone = node(0, 1);
        alone.handle_timer(alone.next_deadline());
        let mut backed = alone.clone();
        backed.handle_message(0, 2, Message::RequestVoteResp { term: 1, granted: true });
        let mut refused = alone.clone();
        refused.handle_message(0, 2, Message::RequestVoteResp { term: 1, granted: false });
        for other in [&backed, &refused] {
            assert_eq!((other.role(), other.term()), (alone.role(), alone.term()));
            assert_ne!(slot_hash(&alone), slot_hash(other));
        }
        assert_ne!(slot_hash(&backed), slot_hash(&refused));
    }

    /// The bound quoted in the README; about 7 s in release mode.
    #[test]
    #[ignore]
    fn readme_bound_is_exhausted() {
        let report = explore(&ExploreConfig::new(Bugs::none()));
        assert_eq!(report.violation, None);
        assert!(report.exhausted);
        println!("{} states, {} transitions", report.states, report.transitions);
    }
}
