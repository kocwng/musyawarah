/*
 * Deterministic cluster simulator, in the spirit of FoundationDB and
 * TigerBeetle simulation testing.
 *
 * A whole Raft cluster, its network and its clients live in one thread and
 * one virtual clock. Every step is an event popped from a priority queue
 * ordered by (time, insertion order), and every random choice comes from an
 * Rng derived from the seed. Nothing else is consulted: no wall clock, no
 * hash iteration order, no threads. A failing seed therefore replays
 * bit-for-bit, which is what makes a one-in-ten-thousand bug debuggable.
 *
 * While faults are on, nodes crash and restart from their persisted state,
 * the network delays, reorders, drops, duplicates and partitions messages.
 * Invariants are checked as the run goes (one leader per term, applied
 * entries never diverge), the client history is checked for
 * linearizability at the end, and after `fault_until` the cluster must
 * recover and serve clients again.
 */
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use crate::linearize;
use crate::raft::{Node, DEFAULT_MAX_BATCH};
use crate::rng::Rng;
use crate::trace::{Endpoint, SentMessage, Trace};
use crate::types::*;

#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: u8,
    pub clients: u32,
    pub keys: u8,
    /// Faults (crash, partition, drop, delay spikes) only happen before this.
    pub fault_until: Time,
    /// Then everything heals and the cluster must make progress until `end`.
    pub end: Time,
    pub bugs: Bugs,
    pub record_trace: bool,
}

impl SimConfig {
    pub fn new(seed: u64, bugs: Bugs) -> SimConfig {
        SimConfig { seed, nodes: 5, clients: 3, keys: 3, fault_until: 10_000, end: 13_000, bugs, record_trace: false }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub messages: u64,
    pub dropped: u64,
    pub crashes: u32,
    pub partitions: u32,
    pub leaders_elected: u32,
    pub ops_ok: u32,
    pub ops_unknown: u32,
    pub max_commit: Index,
    pub events: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Violation {
    TwoLeaders {
        term: Term,
        first: NodeId,
        second: NodeId,
        at: Time,
    },
    /// State machine safety: `second` applied `second_entry` at `index`
    /// after `first` had applied `first_entry` there.
    Diverged {
        index: Index,
        first: NodeId,
        first_entry: Entry,
        second: NodeId,
        second_entry: Entry,
        at: Time,
    },
    /// Leader completeness: `node` became leader of `term` without the entry
    /// at `index`, which some node had applied by `commit_term` < `term`.
    LostCommit {
        index: Index,
        node: NodeId,
        term: Term,
        commit_term: Term,
        at: Time,
    },
    /// The Apply contract (types.rs): each incarnation of a node applies
    /// 1, 2, 3, ... with no gap and no repeat. `node` applied `index`
    /// where `expected` was next.
    ApplyOrder {
        node: NodeId,
        index: Index,
        expected: Index,
        at: Time,
    },
    NotLinearizable {
        key: u8,
        detail: String,
    },
    NoProgress {
        at: Time,
    },
}

impl Violation {
    pub fn kind(&self) -> &'static str {
        match self {
            Violation::TwoLeaders { .. } => "two-leaders",
            Violation::Diverged { .. } => "diverged",
            Violation::LostCommit { .. } => "lost-commit",
            Violation::ApplyOrder { .. } => "apply-order",
            Violation::NotLinearizable { .. } => "not-linearizable",
            Violation::NoProgress { .. } => "no-progress",
        }
    }

    /*
     * One line. The replay (web/js/model.js) reads node ids from the text
     * ("node 3"), and for diverged it takes the first "node N" as the node
     * that applied the conflicting entry and the last "index N" as the index.
     */
    pub fn describe(&self) -> String {
        match self {
            Violation::TwoLeaders { term, first, second, at } => {
                format!("two leaders in term {term}: node {first} and node {second} (t={at} ms)")
            }
            Violation::Diverged { index, first, first_entry, second, second_entry, at } => format!(
                "node {second} applied {} but node {first} had already applied {} at index {index} (t={at} ms)",
                entry_text(second_entry),
                entry_text(first_entry),
            ),
            Violation::LostCommit { index, node, term, commit_term, at } => format!(
                "node {node} became leader of term {term} without the entry at index {index}, \
                 which was committed by term {commit_term} (t={at} ms)"
            ),
            Violation::ApplyOrder { node, index, expected, at } => {
                format!("node {node} applied index {index} when index {expected} was next (t={at} ms)")
            }
            Violation::NotLinearizable { key, detail } => {
                format!("history of key k{key} is not linearizable: {detail}")
            }
            Violation::NoProgress { at } => {
                format!("no leader or no completed client operation after faults stopped (checked at t={at} ms)")
            }
        }
    }

    /// When the violation was detected; `None` for a history-wide verdict.
    pub fn at(&self) -> Option<Time> {
        match self {
            Violation::TwoLeaders { at, .. }
            | Violation::Diverged { at, .. }
            | Violation::LostCommit { at, .. }
            | Violation::ApplyOrder { at, .. }
            | Violation::NoProgress { at } => Some(*at),
            Violation::NotLinearizable { .. } => None,
        }
    }
}

/// "a term 4 entry (put k1 = 17 by c2)", or "(no-op)" for a leader's no-op.
fn entry_text(entry: &Entry) -> String {
    match &entry.cmd {
        Some(cmd) => format!("a term {} entry ({} by c{})", entry.term, crate::trace::op_text(&cmd.op), cmd.client),
        None => format!("a term {} entry (no-op)", entry.term),
    }
}

pub struct SimResult {
    pub seed: u64,
    pub bugs: Bugs,
    pub violation: Option<Violation>,
    pub stats: Stats,
    pub history: Vec<OpRecord>,
    /// Present when `record_trace` was set. Format: docs/trace-format.md.
    pub trace_json: Option<String>,
}

pub fn run(cfg: &SimConfig) -> SimResult {
    let mut sim = Sim::new(cfg);
    sim.run();
    sim.finish()
}

/* ---------- tuning ---------- */

const NORMAL_DELAY: (Time, Time) = (1, 10);
const SPIKE_DELAY: (Time, Time) = (10, 150);
const RESTART_AFTER: (Time, Time) = (200, 2_000);
/// A process that dies and is restarted by its supervisor right away.
const QUICK_RESTART: (Time, Time) = (5, 50);
const PARTITION_LASTS: (Time, Time) = (300, 3_000);
/// Extra delay for a vote request that gets stuck in a slow queue.
const VOTE_LAG: (Time, Time) = (20, 150);
const THINK_TIME: (Time, Time) = (5, 60);
/// Back-off before asking again when a node says "not leader, no idea who is".
const NO_LEADER_BACKOFF: (Time, Time) = (20, 40);
const CLIENT_TIMEOUT: Time = 300;
/// Timeouts on one op before the client gives up and records it as Unknown.
const MAX_TIMEOUTS: u32 = 5;

/// How hostile this seed's world is. Drawn once per run, so a sweep covers
/// calm seeds (mostly testing the happy path) as well as brutal ones.
struct FaultPlan {
    drop: f64,
    dup: f64,
    spike: f64,
    /// Gap between crashes; `None` = this seed never crashes nodes.
    crash_gap: Option<(Time, Time)>,
    partition_gap: Option<(Time, Time)>,
    /*
     * "Buggify" knobs, after FoundationDB: uniform random faults almost never
     * land in the few milliseconds where a protocol is fragile, so some
     * seeds also fail on purpose at those moments. Every one of these is a
     * failure a real deployment can see; they only make it likely.
     */
    /// Share of crashes followed by a fast supervisor restart.
    quick_restart: f64,
    /// Chance a node crashes right after it granted a vote.
    crash_after_vote: f64,
    /// Chance a leader crashes right after shipping new entries, before it
    /// can learn they are stored on a majority.
    crash_after_replicate: f64,
    /// Chance a vote request is held up long enough for elections to collide.
    vote_lag: f64,
    /// Partitions cut the current leader off instead of a random group.
    isolate_leader: bool,
    /*
     * Entries per AppendEntries. Not a fault, but configuration is part of
     * the search space too: with the default batch of 64 every ack that
     * covers old-term entries also covers the new leader's no-op, which
     * hides the Figure 8 bug completely. Small batches (big entries, byte
     * caps) are a real deployment shape, so some seeds use them.
     */
    max_batch: Index,
}

impl FaultPlan {
    fn draw(rng: &mut Rng) -> FaultPlan {
        fn frac(rng: &mut Rng, lo: f64, hi: f64) -> f64 {
            lo + (hi - lo) * rng.range(0, 1_000) as f64 / 1_000.0
        }
        let level = rng.range(0, 2);
        let mut plan = match level {
            0 => FaultPlan {
                drop: frac(rng, 0.0, 0.01),
                dup: frac(rng, 0.0, 0.005),
                spike: 0.005,
                crash_gap: Some((2_000, 6_000)),
                partition_gap: Some((3_000, 8_000)),
                ..FaultPlan::CALM
            },
            1 => FaultPlan {
                drop: frac(rng, 0.0, 0.03),
                dup: frac(rng, 0.0, 0.01),
                spike: 0.02,
                crash_gap: Some((800, 3_000)),
                partition_gap: Some((1_500, 5_000)),
                ..FaultPlan::CALM
            },
            _ => FaultPlan {
                drop: frac(rng, 0.02, 0.05),
                dup: frac(rng, 0.01, 0.02),
                spike: 0.05,
                crash_gap: Some((200, 1_200)),
                partition_gap: Some((500, 2_500)),
                ..FaultPlan::CALM
            },
        };
        // Some seeds get only one kind of fault, which isolates its effects.
        match rng.range(0, 5) {
            0 => plan.crash_gap = None,
            1 => plan.partition_gap = None,
            _ => {}
        }
        // Calm seeds stay calm; the others are buggified most of the time.
        if level > 0 && rng.chance(0.7) {
            plan.quick_restart = frac(rng, 0.2, 0.8);
            plan.crash_after_vote = frac(rng, 0.0, 0.5);
            // Leader churn: some seeds kill leaders mid-replication a lot.
            plan.crash_after_replicate = if rng.chance(0.3) { frac(rng, 0.05, 0.3) } else { frac(rng, 0.0, 0.05) };
            plan.vote_lag = frac(rng, 0.0, 0.3);
            plan.isolate_leader = rng.chance(0.5);
        }
        plan.max_batch = *rng.pick(&[1, 2, 8, DEFAULT_MAX_BATCH, DEFAULT_MAX_BATCH, DEFAULT_MAX_BATCH]);
        plan
    }

    const CALM: FaultPlan = FaultPlan {
        drop: 0.0,
        dup: 0.0,
        spike: 0.0,
        crash_gap: None,
        partition_gap: None,
        quick_restart: 0.0,
        crash_after_vote: 0.0,
        crash_after_replicate: 0.0,
        vote_lag: 0.0,
        isolate_leader: false,
        max_batch: DEFAULT_MAX_BATCH,
    };
}

/* ---------- events ---------- */

#[derive(Debug)]
enum Reply {
    Ok(Option<u64>),
    NotLeader(Option<NodeId>),
}

/// Anything that travels over the simulated network.
#[derive(Debug)]
enum Packet {
    Raft { from: NodeId, to: NodeId, msg: Message },
    Request { client: u32, to: NodeId, attempt: u32, cmd: Command },
    Reply { from: NodeId, client: u32, seq: u64, attempt: u32, reply: Reply },
}

impl Packet {
    fn endpoints(&self) -> (Endpoint, Endpoint) {
        match self {
            Packet::Raft { from, to, .. } => (Endpoint::Node(*from), Endpoint::Node(*to)),
            Packet::Request { client, to, .. } => (Endpoint::Client(*client), Endpoint::Node(*to)),
            Packet::Reply { from, client, .. } => (Endpoint::Node(*from), Endpoint::Client(*client)),
        }
    }

    fn dest_node(&self) -> Option<NodeId> {
        match self {
            Packet::Raft { to, .. } | Packet::Request { to, .. } => Some(*to),
            Packet::Reply { .. } => None,
        }
    }

    /// Duplicates are rare, so cloning here (including AppendEntries
    /// payloads) is cheaper than making every packet reference-counted.
    fn duplicate(&self) -> Packet {
        match self {
            Packet::Raft { from, to, msg } => Packet::Raft { from: *from, to: *to, msg: msg.clone() },
            Packet::Request { client, to, attempt, cmd } => {
                Packet::Request { client: *client, to: *to, attempt: *attempt, cmd: cmd.clone() }
            }
            Packet::Reply { from, client, seq, attempt, reply } => Packet::Reply {
                from: *from,
                client: *client,
                seq: *seq,
                attempt: *attempt,
                reply: match reply {
                    Reply::Ok(v) => Reply::Ok(*v),
                    Reply::NotLeader(h) => Reply::NotLeader(*h),
                },
            },
        }
    }

    /// (`type`, `label`) for the trace.
    fn describe(&self) -> (&'static str, String) {
        match self {
            Packet::Raft { msg, .. } => match msg {
                Message::RequestVote { term, .. } => ("vote", format!("RV t{term}")),
                Message::RequestVoteResp { granted, .. } => ("vote-resp", yes_no(*granted)),
                Message::AppendEntries { term, entries, .. } => ("append", format!("AE t{term} +{}", entries.len())),
                Message::AppendEntriesResp { success, .. } => ("append-resp", yes_no(*success)),
            },
            Packet::Request { cmd, .. } => ("client", crate::trace::op_text(&cmd.op)),
            Packet::Reply { reply, .. } => (
                "client-resp",
                match reply {
                    Reply::Ok(Some(v)) => format!("ok = {v}"),
                    Reply::Ok(None) => "ok".to_string(),
                    Reply::NotLeader(Some(n)) => format!("redirect n{n}"),
                    Reply::NotLeader(None) => "no leader".to_string(),
                },
            ),
        }
    }
}

fn yes_no(ok: bool) -> String {
    if ok { "ok" } else { "no" }.to_string()
}

#[derive(Debug)]
enum Event {
    /// `id` is the message id the trace gave this packet when it was sent.
    Deliver {
        id: u64,
        packet: Packet,
    },
    /// Stale unless `generation` matches the node's current timer generation.
    Timer {
        node: NodeId,
        generation: u64,
    },
    ClientWake {
        client: u32,
    },
    ClientTimeout {
        client: u32,
        attempt: u32,
    },
    ClientResend {
        client: u32,
        attempt: u32,
    },
    Crash,
    Restart {
        node: NodeId,
    },
    Partition,
    Heal,
    FaultsEnd,
}

/// Where in a step a buggified node dies.
#[derive(Clone, Copy)]
enum CrashPoint {
    /// After its replies left: the vote is out, then the node forgets.
    AfterSend,
    /// Partway through a broadcast: only some peers get the entries.
    MidSend,
}

/// Far-queue entry. Ties on time are broken by insertion order, never by the
/// event's contents, so the schedule is fully determined by the seed.
struct Scheduled {
    at: Time,
    seq: u64,
    event: Event,
}

impl PartialEq for Scheduled {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}
impl Eq for Scheduled {}
impl PartialOrd for Scheduled {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Scheduled {
    // Reversed: BinaryHeap is a max-heap and we want the earliest event.
    fn cmp(&self, other: &Self) -> Ordering {
        (other.at, other.seq).cmp(&(self.at, self.seq))
    }
}

/// Milliseconds the calendar ring covers; a power of two.
const RING_MS: u64 = 1024;
const NONE: u32 = u32::MAX;

/// An event waiting in a ring bucket, linked to the next one in that bucket
/// (or, once popped, to the next free entry).
struct Queued {
    at: Time,
    seq: u64,
    next: u32,
    event: Option<Event>,
}

/*
 * Events in (time, insertion order) order. Nearly everything is scheduled
 * less than a second ahead (message delays, timers, client timeouts), and a
 * binary heap of about a hundred pending events spent half of the run
 * sifting. This is a calendar queue instead: a ring of one-millisecond
 * buckets, each a FIFO list threaded through a slab of reusable entries.
 * Within a bucket insertion order is seq order, so the head of the earliest
 * non-empty bucket is exactly the event the heap would have popped. The few
 * events further out than the ring spans (restarts, partitions, the end of
 * faults) wait in a small heap, and every pop takes whichever of the two
 * comes first by (time, seq): the same total order as a single heap.
 */
struct EventQueue {
    /// (head, tail) slab index per bucket, `NONE` when empty.
    buckets: Vec<(u32, u32)>,
    slab: Vec<Queued>,
    /// Head of the free list threaded through `slab`.
    free: u32,
    /// Time of the last pop. Every ring event lies in [cursor, cursor + RING_MS).
    cursor: Time,
    in_ring: usize,
    far: BinaryHeap<Scheduled>,
    next_seq: u64,
}

impl EventQueue {
    fn new() -> EventQueue {
        EventQueue {
            buckets: vec![(NONE, NONE); RING_MS as usize],
            slab: Vec::new(),
            free: NONE,
            cursor: 0,
            in_ring: 0,
            far: BinaryHeap::new(),
            next_seq: 0,
        }
    }

    fn bucket(at: Time) -> usize {
        (at % RING_MS) as usize
    }

    /// `at` is never before the last popped event: time only moves forward.
    fn push(&mut self, at: Time, event: Event) {
        let seq = self.next_seq;
        self.next_seq += 1;
        debug_assert!(at >= self.cursor);
        if at - self.cursor >= RING_MS {
            self.far.push(Scheduled { at, seq, event });
            return;
        }
        let entry = Queued { at, seq, next: NONE, event: Some(event) };
        let i = if self.free == NONE {
            self.slab.push(entry);
            (self.slab.len() - 1) as u32
        } else {
            let i = self.free;
            self.free = self.slab[i as usize].next;
            self.slab[i as usize] = entry;
            i
        };
        let bucket = &mut self.buckets[Self::bucket(at)];
        if bucket.0 == NONE {
            bucket.0 = i;
        } else {
            self.slab[bucket.1 as usize].next = i;
        }
        bucket.1 = i;
        self.in_ring += 1;
    }

    fn pop(&mut self) -> Option<(Time, Event)> {
        // Earliest ring bucket, scanning forward from the last pop.
        let mut ring = None;
        if self.in_ring > 0 {
            let mut t = self.cursor;
            while self.buckets[Self::bucket(t)].0 == NONE {
                t += 1;
            }
            let head = self.buckets[Self::bucket(t)].0;
            debug_assert_eq!(self.slab[head as usize].at, t);
            ring = Some((t, self.slab[head as usize].seq, head));
        }
        let far_first = match (ring, self.far.peek()) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some((t, seq, _)), Some(far)) => (far.at, far.seq) < (t, seq),
        };
        if far_first {
            let far = self.far.pop().expect("peeked above");
            self.cursor = far.at;
            return Some((far.at, far.event));
        }
        let (t, _, head) = ring?;
        let entry = &mut self.slab[head as usize];
        let event = entry.event.take().expect("listed entries hold an event");
        let next = entry.next;
        entry.next = self.free;
        self.free = head;
        let bucket = &mut self.buckets[Self::bucket(t)];
        bucket.0 = next;
        if next == NONE {
            bucket.1 = NONE;
        }
        self.in_ring -= 1;
        self.cursor = t;
        Some((t, event))
    }
}

/* ---------- nodes and their state machine ---------- */

#[derive(Clone, Copy, Default)]
struct Session {
    last_seq: u64,
    last_result: Option<u64>,
}

/// The replicated key-value store. Sessions make retried commands
/// idempotent: a (client, seq) that already ran returns its cached result.
struct Kv {
    values: Vec<Option<u64>>,
    sessions: Vec<Session>,
}

impl Kv {
    fn new(keys: u8, clients: u32) -> Kv {
        Kv { values: vec![None; keys as usize + 1], sessions: vec![Session::default(); clients as usize + 1] }
    }

    fn apply(&mut self, cmd: &Command) -> Option<u64> {
        let session = &mut self.sessions[cmd.client as usize];
        if cmd.seq <= session.last_seq {
            return session.last_result;
        }
        let result = match cmd.op {
            Op::Get { key } => self.values[key as usize],
            Op::Put { key, value } => {
                self.values[key as usize] = Some(value);
                None
            }
        };
        *session = Session { last_seq: cmd.seq, last_result: result };
        result
    }

    /// Current value of `key`, without going through the log. Only the
    /// stale-read bug uses this: a correct server reads by applying a Get.
    fn read(&self, key: u8) -> Option<u64> {
        self.values[key as usize]
    }
}

struct Slot {
    id: NodeId,
    /// `None` while crashed.
    node: Option<Node>,
    /*
     * What the node last persisted. The contract is that a node fsyncs
     * before it answers, i.e. after every call. Nothing can happen to a node
     * between two calls except a crash, so taking its persistent state at
     * crash time yields exactly the same disk without copying the log on
     * every step. While the node is up the disk lives inside it, and this is
     * empty.
     */
    disk: Persistent,
    kv: Kv,
    /// Source of a fresh Rng for each incarnation of the node.
    rng: Rng,
    timer_generation: u64,
    timer_at: Option<Time>,
    // Last observed values, to detect changes after each step.
    seen_role: Option<(Role, Term)>,
    seen_commit: Index,
    /// Term of every entry in the log as last reported to the trace.
    seen_log: Vec<Term>,
    /// Last index this incarnation applied; the next Apply must be one more.
    applied_upto: Index,
}

/* ---------- clients ---------- */

struct InFlight {
    cmd: Command,
    /// Index into `history`.
    record: usize,
    attempt: u32,
    timeouts: u32,
    target: NodeId,
}

struct Client {
    id: u32,
    rng: Rng,
    seq: u64,
    /// Node the client believes is the leader.
    leader: NodeId,
    op: Option<InFlight>,
}

/// A leader accepted (client, seq); it answers when it applies that command.
struct Pending {
    node: NodeId,
    client: u32,
    seq: u64,
    attempt: u32,
}

/* ---------- the simulator ---------- */

/// The first time any node applied a given index.
struct FirstApply {
    entry: Entry,
    node: NodeId,
    /*
     * The applying node's term at that moment. A node only learns a commit
     * index from itself as leader or from a leader of its current term, and
     * terms never go down, so the entry was committed in this term or an
     * earlier one: every leader of a later term must hold it.
     */
    commit_term: Term,
}

struct Network {
    rng: Rng,
    drop: f64,
    dup: f64,
    spike: f64,
    vote_lag: f64,
    /// Side (0 or 1) of each node id while partitioned; index 0 unused.
    partition: Option<Vec<u8>>,
}

struct Sim<'a> {
    cfg: &'a SimConfig,
    now: Time,
    queue: EventQueue,
    next_msg_id: u64,
    peers: Vec<NodeId>,
    slots: Vec<Slot>,
    clients: Vec<Client>,
    net: Network,
    fault_rng: Rng,
    plan: FaultPlan,
    faults_on: bool,
    pending: Vec<Pending>,
    /// Election safety: the one leader each term ever had.
    leaders: BTreeMap<Term, NodeId>,
    /// State machine safety and leader completeness: the first entry applied
    /// at each index (position index - 1), anywhere.
    applied: Vec<Option<FirstApply>>,
    history: Vec<OpRecord>,
    ok_after_faults: bool,
    stats: Stats,
    violation: Option<Violation>,
    trace: Option<Trace>,
}

impl<'a> Sim<'a> {
    fn new(cfg: &'a SimConfig) -> Sim<'a> {
        let mut root = Rng::new(cfg.seed);
        // Fork order is part of the determinism contract: don't reorder.
        let mut fault_rng = root.fork();
        let net_rng = root.fork();
        let plan = FaultPlan::draw(&mut fault_rng);
        let peers: Vec<NodeId> = (1..=cfg.nodes).collect();

        let slots = peers
            .iter()
            .map(|&id| Slot {
                id,
                node: None,
                disk: Persistent::default(),
                kv: Kv::new(cfg.keys, cfg.clients),
                rng: root.fork(),
                timer_generation: 0,
                timer_at: None,
                seen_role: None,
                seen_commit: 0,
                seen_log: Vec::new(),
                applied_upto: 0,
            })
            .collect();
        let clients = (1..=cfg.clients)
            .map(|id| {
                let mut rng = root.fork();
                let leader = rng.range(1, cfg.nodes.into()) as NodeId;
                Client { id, rng, seq: 0, leader, op: None }
            })
            .collect();

        Sim {
            cfg,
            now: 0,
            queue: EventQueue::new(),
            next_msg_id: 0,
            peers,
            slots,
            clients,
            net: Network {
                rng: net_rng,
                drop: plan.drop,
                dup: plan.dup,
                spike: plan.spike,
                vote_lag: plan.vote_lag,
                partition: None,
            },
            fault_rng,
            plan,
            faults_on: true,
            pending: Vec::new(),
            leaders: BTreeMap::new(),
            applied: Vec::new(),
            history: Vec::new(),
            ok_after_faults: false,
            stats: Stats::default(),
            violation: None,
            trace: cfg.record_trace.then(Trace::new),
        }
    }

    fn schedule(&mut self, at: Time, event: Event) {
        self.queue.push(at, event);
    }

    fn slot(&mut self, id: NodeId) -> &mut Slot {
        &mut self.slots[id as usize - 1]
    }

    fn fail(&mut self, v: Violation) {
        if self.violation.is_none() {
            self.violation = Some(v);
        }
    }

    fn run(&mut self) {
        for i in 0..self.slots.len() {
            self.start_node(self.slots[i].id);
        }
        for c in 1..=self.cfg.clients {
            let at = self.clients[c as usize - 1].rng.range(THINK_TIME.0, THINK_TIME.1);
            self.schedule(at, Event::ClientWake { client: c });
        }
        if let Some(gap) = self.plan.crash_gap {
            let at = self.fault_rng.range(gap.0, gap.1);
            self.schedule(at, Event::Crash);
        }
        if let Some(gap) = self.plan.partition_gap {
            let at = self.fault_rng.range(gap.0, gap.1);
            self.schedule(at, Event::Partition);
        }
        self.schedule(self.cfg.fault_until, Event::FaultsEnd);

        while let Some((at, event)) = self.queue.pop() {
            if at > self.cfg.end {
                break;
            }
            self.now = at;
            self.stats.events += 1;
            self.handle(event);
            if self.violation.is_some() {
                break;
            }
        }
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Deliver { id, packet } => self.deliver(id, packet),
            Event::Timer { node, generation } => self.on_timer(node, generation),
            Event::ClientWake { client } => self.client_wake(client),
            Event::ClientTimeout { client, attempt } => self.client_timeout(client, attempt),
            Event::ClientResend { client, attempt } => {
                if self.client(client).op.as_ref().is_some_and(|op| op.attempt == attempt) {
                    self.send_request(client);
                }
            }
            Event::Crash => self.on_crash(),
            Event::Restart { node } => self.restart(node),
            Event::Partition => self.on_partition(),
            Event::Heal => self.on_heal(),
            Event::FaultsEnd => self.on_faults_end(),
        }
    }

    /* ----- node lifecycle and steps ----- */

    fn start_node(&mut self, id: NodeId) {
        let now = self.now;
        let bugs = self.cfg.bugs;
        let peers = self.peers.clone();
        let keys = self.cfg.keys;
        let clients = self.cfg.clients;
        let max_batch = self.plan.max_batch;
        let slot = self.slot(id);
        let rng = slot.rng.fork();
        let mut node = Node::new(id, peers, std::mem::take(&mut slot.disk), now, rng, bugs);
        node.set_max_batch(max_batch);
        slot.node = Some(node);
        slot.kv = Kv::new(keys, clients);
        // last_applied is volatile: a new incarnation applies from index 1.
        slot.applied_upto = 0;
        // A restarted node always announces its role, even if unchanged.
        slot.seen_role = None;
        self.after_step(id, Vec::new(), false);
    }

    /// Brings a crashed node back from its disk; no-op if it is already up.
    fn restart(&mut self, id: NodeId) {
        if self.is_up(id) {
            return;
        }
        if let Some(trace) = &mut self.trace {
            trace.restart(self.now, id);
        }
        self.start_node(id);
    }

    fn crash(&mut self, id: NodeId) {
        let slot = self.slot(id);
        let Some(node) = slot.node.take() else { return };
        slot.disk = node.into_persistent();
        slot.timer_generation += 1;
        slot.timer_at = None;
        self.pending.retain(|p| p.node != id);
        self.stats.crashes += 1;
        if let Some(trace) = &mut self.trace {
            trace.crash(self.now, id);
        }
    }

    fn on_timer(&mut self, id: NodeId, generation: u64) {
        let now = self.now;
        let slot = self.slot(id);
        if slot.timer_generation != generation {
            return;
        }
        slot.timer_at = None;
        let Some(node) = slot.node.as_mut() else { return };
        if now >= node.next_deadline() {
            let out = node.handle_timer(now);
            self.after_step(id, out, true);
        } else {
            self.schedule_timer(id, false);
        }
    }

    /// Bookkeeping after every call into a node: invariants, trace diffs,
    /// outputs, and the node's next timer.
    fn after_step(&mut self, id: NodeId, mut outputs: Vec<Output>, fired_timer: bool) {
        self.observe(id);
        if let Some(crash) = self.buggify(&outputs) {
            /*
             * The node persisted this step (the contract: fsync before
             * replying) and then died while writing to its sockets: only a
             * prefix of its messages leaves and no client hears back. What it
             * applied still counts for state machine safety, which covers
             * every entry any server ever applied.
             */
            let sends = outputs.iter().filter(|o| matches!(o, Output::Send { .. })).count();
            let mut keep = match crash {
                CrashPoint::AfterSend => sends,
                CrashPoint::MidSend => self.fault_rng.range(0, sends as u64) as usize,
            };
            for out in outputs.drain(..) {
                match out {
                    Output::Send { to, msg } if keep > 0 => {
                        keep -= 1;
                        self.send(Packet::Raft { from: id, to, msg });
                    }
                    Output::Send { .. } => {}
                    Output::Apply { index, entry } => {
                        self.check_applied(id, index, &entry);
                    }
                }
            }
            self.crash(id);
            let back = self.now + self.fault_rng.range(QUICK_RESTART.0, QUICK_RESTART.1);
            self.schedule(back, Event::Restart { node: id });
            return;
        }
        for out in outputs.drain(..) {
            if self.violation.is_some() {
                return;
            }
            match out {
                Output::Send { to, msg } => self.send(Packet::Raft { from: id, to, msg }),
                Output::Apply { index, entry } => self.apply(id, index, entry),
            }
        }
        if self.violation.is_none() {
            if let Some(node) = self.slot(id).node.as_mut() {
                node.recycle_output(outputs);
            }
            self.schedule_timer(id, fired_timer);
        }
    }

    /// Whether the node should crash at this fragile moment: right after it
    /// granted a vote, or while it ships new log entries.
    fn buggify(&mut self, outputs: &[Output]) -> Option<CrashPoint> {
        if !self.faults_on {
            return None;
        }
        let mut voted = false;
        let mut replicated = false;
        for out in outputs {
            match out {
                Output::Send { msg: Message::RequestVoteResp { granted: true, .. }, .. } => voted = true,
                Output::Send { msg: Message::AppendEntries { entries, .. }, .. } => replicated |= !entries.is_empty(),
                _ => {}
            }
        }
        if voted && self.fault_rng.chance(self.plan.crash_after_vote) {
            Some(CrashPoint::AfterSend)
        } else if replicated && self.fault_rng.chance(self.plan.crash_after_replicate) {
            Some(CrashPoint::MidSend)
        } else {
            None
        }
    }

    fn schedule_timer(&mut self, id: NodeId, fired_timer: bool) {
        let now = self.now;
        let slot = self.slot(id);
        let Some(node) = &slot.node else { return };
        let deadline = node.next_deadline();
        // A deadline that is already due fires right away, but never twice
        // at the same instant: that would loop forever without moving time.
        let at = deadline.max(if fired_timer { now + 1 } else { now });
        if slot.timer_at == Some(at) {
            return;
        }
        slot.timer_generation += 1;
        slot.timer_at = Some(at);
        let generation = slot.timer_generation;
        self.schedule(at, Event::Timer { node: id, generation });
    }

    /// Compares the node with what we saw last time: checks election safety
    /// and records role, log and commit changes for the trace.
    fn observe(&mut self, id: NodeId) {
        let now = self.now;
        let idx = id as usize - 1;
        let slot = &mut self.slots[idx];
        let Some(node) = &slot.node else { return };
        let (role, term, commit) = (node.role(), node.term(), node.commit_index());
        self.stats.max_commit = self.stats.max_commit.max(commit);

        let role_changed = slot.seen_role != Some((role, term));
        slot.seen_role = Some((role, term));
        let commit_changed = slot.seen_commit != commit;
        slot.seen_commit = commit;

        if let Some(trace) = &mut self.trace {
            if role_changed {
                trace.role(now, id, role, term);
            }
            let log = node.log();
            let seen = &mut slot.seen_log;
            let same = seen.iter().zip(log).take_while(|(t, e)| **t == e.term).count();
            if same < seen.len() || same < log.len() {
                let appended: Vec<Term> = log[same..].iter().map(|e| e.term).collect();
                trace.log(now, id, same as Index + 1, &appended);
                seen.truncate(same);
                seen.extend_from_slice(&appended);
            }
            if commit_changed {
                trace.commit(now, id, commit);
            }
        }

        // A leader that stays leader of the same term was checked already.
        if role == Role::Leader && role_changed {
            /*
             * Leader completeness (§5.4): an entry committed in some term
             * is in the log of every leader of a later term. Without this
             * check a leader that lost a committed entry is only caught if
             * some node later applies a different entry at that index,
             * which needs the lost index to be reached again before the
             * run ends.
             */
            let log = node.log();
            let lost = self.applied.iter().enumerate().find_map(|(i, first)| {
                let first = first.as_ref()?;
                (first.commit_term < term && log.get(i) != Some(&first.entry)).then_some((i, first.commit_term))
            });
            if let Some((i, commit_term)) = lost {
                self.fail(Violation::LostCommit { index: i as Index + 1, node: id, term, commit_term, at: now });
            }
            match self.leaders.get(&term) {
                Some(&first) if first != id => {
                    self.fail(Violation::TwoLeaders { term, first, second: id, at: now });
                }
                Some(_) => {}
                None => {
                    self.leaders.insert(term, id);
                    self.stats.leaders_elected += 1;
                }
            }
        }
    }

    /// Checks one Apply: the per-incarnation order contract, then state
    /// machine safety (no two servers ever apply different entries at the
    /// same index). Returns false on a violation.
    fn check_applied(&mut self, id: NodeId, index: Index, entry: &Entry) -> bool {
        let now = self.now;
        let slot = &mut self.slots[id as usize - 1];
        let expected = slot.applied_upto + 1;
        if index != expected {
            self.fail(Violation::ApplyOrder { node: id, index, expected, at: now });
            return false;
        }
        slot.applied_upto = index;
        let commit_term = slot.node.as_ref().map_or(0, Node::term);

        let i = index as usize - 1;
        if self.applied.len() <= i {
            self.applied.resize_with(i + 1, || None);
        }
        match &self.applied[i] {
            Some(first) if first.entry != *entry => {
                let v = Violation::Diverged {
                    index,
                    first: first.node,
                    first_entry: first.entry.clone(),
                    second: id,
                    second_entry: entry.clone(),
                    at: now,
                };
                self.fail(v);
                false
            }
            Some(_) => true,
            None => {
                self.applied[i] = Some(FirstApply { entry: entry.clone(), node: id, commit_term });
                true
            }
        }
    }

    fn apply(&mut self, id: NodeId, index: Index, entry: Entry) {
        if !self.check_applied(id, index, &entry) {
            return;
        }

        let Some(cmd) = &entry.cmd else { return };
        let result = self.slot(id).kv.apply(cmd);
        let (client, seq) = (cmd.client, cmd.seq);
        if let Some(pos) = self.pending.iter().position(|p| p.node == id && p.client == client && p.seq == seq) {
            let p = self.pending.remove(pos);
            self.pending.retain(|q| !(q.node == id && q.client == client && q.seq == seq));
            self.send(Packet::Reply { from: id, client, seq, attempt: p.attempt, reply: Reply::Ok(result) });
        }
    }

    /* ----- network ----- */

    fn delay(&mut self) -> Time {
        let (lo, hi) = if self.net.rng.chance(self.net.spike) { SPIKE_DELAY } else { NORMAL_DELAY };
        self.net.rng.range(lo, hi)
    }

    fn leads(&self, id: NodeId) -> bool {
        self.slots[id as usize - 1].node.as_ref().is_some_and(|n| n.role() == Role::Leader)
    }

    fn is_up(&self, id: NodeId) -> bool {
        self.slots[id as usize - 1].node.is_some()
    }

    fn send(&mut self, packet: Packet) {
        let mut delay = self.delay();
        if let Packet::Raft { msg: Message::RequestVote { .. }, .. } = packet {
            if self.net.rng.chance(self.net.vote_lag) {
                delay += self.net.rng.range(VOTE_LAG.0, VOTE_LAG.1);
            }
        }
        let random_drop = self.net.rng.chance(self.net.drop);
        let cut = match (&packet, &self.net.partition) {
            // Clients sit outside the partition and can reach every node.
            (Packet::Raft { from, to, .. }, Some(side)) => side[*from as usize] != side[*to as usize],
            _ => false,
        };
        let dest_down = packet.dest_node().is_some_and(|n| !self.is_up(n));
        let dropped = random_drop || cut || dest_down;
        let duplicate = !dropped && self.net.rng.chance(self.net.dup);

        let id = self.emit_send(&packet, delay, dropped);
        if dropped {
            self.stats.dropped += 1;
            return;
        }
        if duplicate {
            let copy = packet.duplicate();
            let delay = self.delay();
            let id = self.emit_send(&copy, delay, false);
            self.schedule(self.now + delay, Event::Deliver { id, packet: copy });
        }
        self.schedule(self.now + delay, Event::Deliver { id, packet });
    }

    /// Numbers the message and traces its `send`; returns the id.
    fn emit_send(&mut self, packet: &Packet, delay: Time, dropped: bool) -> u64 {
        let id = self.next_msg_id;
        self.next_msg_id += 1;
        self.stats.messages += 1;
        if let Some(trace) = &mut self.trace {
            let (from, to) = packet.endpoints();
            let (kind, label) = packet.describe();
            let m = SentMessage { id, from, to, kind, label: &label, deliver: self.now + delay, dropped };
            trace.send(self.now, &m);
        }
        id
    }

    fn deliver(&mut self, id: u64, packet: Packet) {
        if let Some(n) = packet.dest_node() {
            if !self.is_up(n) {
                // Sent while the node was up; it crashed before arrival.
                self.stats.dropped += 1;
                if let Some(trace) = &mut self.trace {
                    trace.lost(self.now, id);
                }
                return;
            }
        }
        let now = self.now;
        match packet {
            Packet::Raft { from, to, msg } => {
                let node = self.slot(to).node.as_mut().expect("checked above");
                let out = node.handle_message(now, from, msg);
                self.after_step(to, out, false);
            }
            Packet::Request { client, to, attempt, cmd } => {
                let seq = cmd.seq;
                /*
                 * The stale-read bug: a node that thinks it leads answers a
                 * Get straight from its own state machine. Correct Raft
                 * (§8) must first confirm it is still leader, by putting the
                 * read through the log, by a ReadIndex heartbeat round, or
                 * by a lease. A leader cut off in a minority keeps thinking
                 * it leads until it hears a higher term, so clients that
                 * still point at it read whatever it last applied while the
                 * majority moves on. A freshly elected leader is no safer:
                 * until its no-op commits it may not have applied writes its
                 * predecessor already acknowledged.
                 */
                if self.cfg.bugs.local_reads && self.leads(to) {
                    if let Op::Get { key } = cmd.op {
                        let read = self.slot(to).kv.read(key);
                        self.send(Packet::Reply { from: to, client, seq, attempt, reply: Reply::Ok(read) });
                        return;
                    }
                }
                let node = self.slot(to).node.as_mut().expect("checked above");
                match node.propose(now, cmd) {
                    Ok(out) => {
                        self.pending.push(Pending { node: to, client, seq, attempt });
                        self.after_step(to, out, false);
                    }
                    Err(hint) => {
                        self.after_step(to, Vec::new(), false);
                        let reply = Reply::NotLeader(hint.filter(|&h| h != to));
                        self.send(Packet::Reply { from: to, client, seq, attempt, reply });
                    }
                }
            }
            Packet::Reply { from, client, seq, attempt, reply } => self.client_reply(client, from, seq, attempt, reply),
        }
    }

    /* ----- faults ----- */

    fn on_crash(&mut self) {
        if !self.faults_on {
            return;
        }
        let up: Vec<NodeId> = self.peers.iter().copied().filter(|&n| self.is_up(n)).collect();
        if !up.is_empty() {
            let victim = *self.fault_rng.pick(&up);
            self.crash(victim);
            let (lo, hi) = if self.fault_rng.chance(self.plan.quick_restart) { QUICK_RESTART } else { RESTART_AFTER };
            let back = self.now + self.fault_rng.range(lo, hi);
            self.schedule(back, Event::Restart { node: victim });
        }
        if let Some(gap) = self.plan.crash_gap {
            let next = self.now + self.fault_rng.range(gap.0, gap.1);
            self.schedule(next, Event::Crash);
        }
    }

    fn on_partition(&mut self) {
        let n = self.cfg.nodes as usize;
        if !self.faults_on || n < 2 {
            return;
        }
        let mut order = self.peers.clone();
        for i in (1..n).rev() {
            let j = self.fault_rng.range(0, i as u64) as usize;
            order.swap(i, j);
        }
        // Put the leader (if any) into the minority, cutting it off.
        if self.plan.isolate_leader {
            if let Some(pos) = order.iter().position(|&id| self.leads(id)) {
                order.swap(0, pos);
            }
        }
        let minority = self.fault_rng.range(1, (n / 2) as u64) as usize;
        let mut a = order[..minority].to_vec();
        let mut b = order[minority..].to_vec();
        a.sort_unstable();
        b.sort_unstable();

        let mut side = vec![0u8; n + 1];
        for &id in &b {
            side[id as usize] = 1;
        }
        self.net.partition = Some(side);
        self.stats.partitions += 1;
        if let Some(trace) = &mut self.trace {
            trace.partition(self.now, &[a, b]);
        }
        let heal = self.now + self.fault_rng.range(PARTITION_LASTS.0, PARTITION_LASTS.1);
        self.schedule(heal, Event::Heal);
    }

    fn on_heal(&mut self) {
        if self.net.partition.take().is_none() {
            return;
        }
        if let Some(trace) = &mut self.trace {
            trace.heal(self.now);
        }
        if let (true, Some(gap)) = (self.faults_on, self.plan.partition_gap) {
            let next = self.now + self.fault_rng.range(gap.0, gap.1);
            self.schedule(next, Event::Partition);
        }
    }

    fn on_faults_end(&mut self) {
        self.faults_on = false;
        self.on_heal();
        self.net.drop = 0.0;
        self.net.dup = 0.0;
        self.net.spike = 0.0;
        self.net.vote_lag = 0.0;
        for id in self.peers.clone() {
            self.restart(id);
        }
    }

    /* ----- clients ----- */

    fn client(&mut self, id: u32) -> &mut Client {
        &mut self.clients[id as usize - 1]
    }

    fn other_node(&mut self, client: u32, not: NodeId) -> NodeId {
        let n = self.cfg.nodes as u64;
        if n < 2 {
            return 1;
        }
        let k = self.client(client).rng.range(1, n - 1) as NodeId;
        if k >= not {
            k + 1
        } else {
            k
        }
    }

    fn client_wake(&mut self, id: u32) {
        let now = self.now;
        let keys = self.cfg.keys.max(1) as u64;
        let record = self.history.len();
        let c = self.client(id);
        if c.op.is_some() {
            return;
        }
        c.seq += 1;
        let key = c.rng.range(1, keys) as u8;
        let op =
            if c.rng.chance(0.5) { Op::Get { key } } else { Op::Put { key, value: u64::from(id) * 1_000_000 + c.seq } };
        let cmd = Command { client: id, seq: c.seq, op: op.clone() };
        let target = c.leader;
        c.op = Some(InFlight { cmd, record, attempt: 0, timeouts: 0, target });
        self.history.push(OpRecord { client: id, op: op.clone(), invoke: now, outcome: Outcome::Unknown });
        if let Some(trace) = &mut self.trace {
            trace.op(now, id, "invoke", &op, Some(target), None);
        }
        self.send_request(id);
    }

    /// (Re)sends the client's current op to the node it believes leads.
    fn send_request(&mut self, id: u32) {
        let now = self.now;
        let c = self.client(id);
        let to = c.leader;
        let Some(op) = c.op.as_mut() else { return };
        op.attempt += 1;
        op.target = to;
        let (attempt, cmd) = (op.attempt, op.cmd.clone());
        self.schedule(now + CLIENT_TIMEOUT, Event::ClientTimeout { client: id, attempt });
        self.send(Packet::Request { client: id, to, attempt, cmd });
    }

    fn client_timeout(&mut self, id: u32, attempt: u32) {
        let now = self.now;
        let c = self.client(id);
        let Some(op) = c.op.as_mut() else { return };
        if op.attempt != attempt {
            return;
        }
        op.timeouts += 1;
        let target = op.target;
        if op.timeouts > MAX_TIMEOUTS {
            self.give_up(id);
            return;
        }
        let next = self.other_node(id, target);
        let c = self.client(id);
        c.leader = next;
        let op = c.op.as_ref().map(|op| op.cmd.op.clone()).expect("op in flight");
        if let Some(trace) = &mut self.trace {
            trace.op(now, id, "retry", &op, Some(next), None);
        }
        self.send_request(id);
    }

    fn client_reply(&mut self, id: u32, from: NodeId, seq: u64, attempt: u32, reply: Reply) {
        let now = self.now;
        let c = self.client(id);
        let Some(op) = c.op.as_ref() else { return };
        if op.cmd.seq != seq {
            return; // late answer to an op the client already finished
        }
        match reply {
            // Any attempt's answer is valid: all of them carry the same (client, seq).
            Reply::Ok(read) => {
                let op = c.op.take().expect("op in flight");
                c.leader = from;
                let think = c.rng.range(THINK_TIME.0, THINK_TIME.1);
                let read = match op.cmd.op {
                    Op::Get { .. } => read,
                    Op::Put { .. } => None,
                };
                self.history[op.record].outcome = Outcome::Ok { at: now, read };
                self.stats.ops_ok += 1;
                if now >= self.cfg.fault_until {
                    self.ok_after_faults = true;
                }
                if let Some(trace) = &mut self.trace {
                    let result = matches!(op.cmd.op, Op::Get { .. }).then_some(read);
                    trace.op(now, id, "ok", &op.cmd.op, Some(from), result);
                }
                self.schedule(now + think, Event::ClientWake { client: id });
            }
            // Only redirects for the current attempt count; older ones are stale.
            Reply::NotLeader(_) if op.attempt != attempt => {}
            Reply::NotLeader(Some(hint)) => {
                c.leader = hint;
                self.send_request(id);
            }
            Reply::NotLeader(None) => {
                let attempt = op.attempt;
                let next = self.other_node(id, from);
                let c = self.client(id);
                c.leader = next;
                let at = now + c.rng.range(NO_LEADER_BACKOFF.0, NO_LEADER_BACKOFF.1);
                self.schedule(at, Event::ClientResend { client: id, attempt });
            }
        }
    }

    fn give_up(&mut self, id: u32) {
        let now = self.now;
        let c = self.client(id);
        let Some(op) = c.op.take() else { return };
        let think = c.rng.range(THINK_TIME.0, THINK_TIME.1);
        self.stats.ops_unknown += 1;
        if let Some(trace) = &mut self.trace {
            trace.op(now, id, "unknown", &op.cmd.op, None, None);
        }
        self.schedule(now + think, Event::ClientWake { client: id });
    }

    /* ----- end of run ----- */

    fn finish(mut self) -> SimResult {
        let stopped_early = self.violation.is_some();
        if !stopped_early {
            self.now = self.cfg.end;
        }
        // Whatever is still in flight may or may not have happened.
        for i in 0..self.clients.len() {
            if let Some(op) = self.clients[i].op.take() {
                self.stats.ops_unknown += 1;
                if let Some(trace) = &mut self.trace {
                    trace.op(self.now, self.clients[i].id, "unknown", &op.cmd.op, None, None);
                }
            }
        }

        if !stopped_early {
            if let Err(e) = linearize::check(&self.history) {
                self.fail(Violation::NotLinearizable { key: e.key, detail: e.detail });
            }
        }
        if self.violation.is_none() && self.cfg.fault_until < self.cfg.end {
            let has_leader = self.peers.iter().any(|&id| self.leads(id));
            // Without clients there is nothing to serve, only a leader to elect.
            let served = self.ok_after_faults || self.cfg.clients == 0;
            if !served || !has_leader {
                self.fail(Violation::NoProgress { at: self.cfg.end });
            }
        }

        let trace_json = self.trace.take().map(|mut trace| {
            if let Some(v) = &self.violation {
                trace.violation(v.at().unwrap_or(self.now), v);
            }
            trace.finish(self.cfg, &self.stats, self.violation.as_ref())
        });
        SimResult {
            seed: self.cfg.seed,
            bugs: self.cfg.bugs,
            violation: self.violation,
            stats: self.stats,
            history: self.history,
            trace_json,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn traced(seed: u64) -> SimResult {
        run(&SimConfig { record_trace: true, ..SimConfig::new(seed, Bugs::none()) })
    }

    #[test]
    fn same_seed_same_run() {
        for seed in [1, 7, 4242] {
            let a = traced(seed);
            let b = traced(seed);
            assert_eq!(a.trace_json, b.trace_json, "seed {seed}");
            assert_eq!(format!("{:?}", a.stats), format!("{:?}", b.stats), "seed {seed}");
            assert_eq!(a.history, b.history, "seed {seed}");
        }
    }

    #[test]
    fn tracing_does_not_change_the_run() {
        let plain = run(&SimConfig::new(99, Bugs::none()));
        let with_trace = traced(99);
        assert_eq!(format!("{:?}", plain.stats), format!("{:?}", with_trace.stats));
        assert_eq!(plain.violation, with_trace.violation);
    }

    #[test]
    fn correct_raft_survives_many_seeds() {
        for seed in 0..300 {
            let r = run(&SimConfig::new(seed, Bugs::none()));
            if let Some(v) = r.violation {
                panic!("seed {seed}: {}", v.describe());
            }
            assert!(r.stats.ops_ok > 0, "seed {seed}: no op completed");
        }
    }

    #[test]
    fn trace_is_well_formed_json() {
        let json = traced(3).trace_json.expect("trace requested");
        assert!(json.starts_with("{\"seed\":3,"));
        assert!(json.contains("\"events\":[{\"t\":0,\"k\":\"role\""));
        assert!(json.ends_with("]}"));

        // Brackets balance outside string literals.
        let (mut depth, mut in_str, mut escaped) = (0i64, false, false);
        for ch in json.chars() {
            if in_str {
                match (escaped, ch) {
                    (true, _) => escaped = false,
                    (false, '\\') => escaped = true,
                    (false, '"') => in_str = false,
                    _ => {}
                }
                continue;
            }
            match ch {
                '"' => in_str = true,
                '{' | '[' => depth += 1,
                '}' | ']' => {
                    depth -= 1;
                    assert!(depth >= 0, "unbalanced");
                }
                _ => {}
            }
        }
        assert_eq!(depth, 0);
        assert!(!in_str);
    }

    /*
     * The stale-read bug never touches the log, so the in-flight invariants
     * (one leader per term, no divergence) stay green. Only the client
     * history can show it, which makes this the test that proves the
     * linearizability checker is wired in and able to fail.
     */
    #[test]
    fn stale_reads_are_caught_by_linearizability() {
        let bugs = Bugs::from_name("stale-read").expect("known bug");
        let caught = (0..50).find_map(|seed| run(&SimConfig::new(seed, bugs)).violation);
        match caught {
            Some(v @ Violation::NotLinearizable { .. }) => {
                assert!(v.describe().contains("get k"), "{}", v.describe());
            }
            Some(v) => panic!("stale-read caught as {} instead: {}", v.kind(), v.describe()),
            None => panic!("stale-read not caught in 50 seeds"),
        }
    }

    /*
     * Voting without the log check elects leaders that lack committed
     * entries. Leader completeness sees that at the election, before any
     * node gets around to applying something else at that index.
     */
    #[test]
    fn leaders_missing_committed_entries_are_caught() {
        let bugs = Bugs::from_name("skip-log-check").expect("known bug");
        let caught = (0..20).find_map(|seed| match run(&SimConfig::new(seed, bugs)).violation {
            Some(v @ Violation::LostCommit { .. }) => Some(v),
            _ => None,
        });
        let v = caught.expect("skip-log-check never caught as lost-commit in 20 seeds");
        assert!(v.describe().contains("became leader of term"), "{}", v.describe());
    }

    #[test]
    fn apply_must_go_one_index_at_a_time() {
        let cfg = SimConfig::new(1, Bugs::none());
        let mut sim = Sim::new(&cfg);
        let entry = Entry { term: 1, cmd: None };
        assert!(sim.check_applied(1, 1, &entry));
        assert!(sim.check_applied(2, 1, &entry), "another node applying the same entry is fine");
        assert!(!sim.check_applied(1, 1, &entry), "node 1 applied index 1 twice");
        assert_eq!(sim.violation, Some(Violation::ApplyOrder { node: 1, index: 1, expected: 2, at: 0 }));

        let mut sim = Sim::new(&cfg);
        assert!(!sim.check_applied(3, 2, &entry), "node 3 skipped index 1");
        assert_eq!(sim.violation.as_ref().map(Violation::kind), Some("apply-order"));
    }

    #[test]
    fn diverged_names_both_nodes_and_entries() {
        let cfg = SimConfig::new(1, Bugs::none());
        let mut sim = Sim::new(&cfg);
        let put = Command { client: 2, seq: 1, op: Op::Put { key: 1, value: 17 } };
        assert!(sim.check_applied(4, 1, &Entry { term: 3, cmd: Some(put) }));
        assert!(!sim.check_applied(2, 1, &Entry { term: 2, cmd: None }));
        let text = sim.violation.as_ref().expect("diverged").describe();
        assert_eq!(
            text,
            "node 2 applied a term 2 entry (no-op) but node 4 had already applied \
             a term 3 entry (put k1 = 17 by c2) at index 1 (t=0 ms)"
        );
    }

    /// Every `lost` event names a message that was traced as delivered
    /// (`drop: false`) at exactly that time.
    #[test]
    fn messages_to_crashed_nodes_are_traced_as_lost() {
        let mut checked = 0;
        for seed in 0..40 {
            let json = traced(seed).trace_json.expect("trace requested");
            let mut rest = json.as_str();
            while let Some(pos) = rest.find("\"k\":\"lost\",\"id\":") {
                let start = rest[..pos].rfind("{\"t\":").expect("event start") + 5;
                let t: u64 = rest[start..pos - 1].parse().expect("t");
                let after = &rest[pos + 16..];
                let id: u64 = after[..after.find('}').expect("event end")].parse().expect("id");
                let send = format!("\"k\":\"send\",\"id\":{id},");
                let at = json.find(&send).unwrap_or_else(|| panic!("seed {seed}: no send for lost {id}"));
                let send_ev = &json[at..at + json[at..].find('}').expect("send end")];
                assert!(send_ev.ends_with(&format!("\"deliver\":{t},\"drop\":false")), "seed {seed}: {send_ev}");
                checked += 1;
                rest = after;
            }
        }
        assert!(checked > 0, "no message reached a crashed node in 40 seeds");
    }

    #[test]
    fn no_clients_needs_only_a_leader() {
        let cfg = SimConfig { clients: 0, ..SimConfig::new(5, Bugs::none()) };
        let r = run(&cfg);
        assert_eq!(r.violation, None);
    }

    #[test]
    fn faults_vary_by_seed() {
        let crashes: Vec<u32> = (0..20).map(|s| run(&SimConfig::new(s, Bugs::none())).stats.crashes).collect();
        assert!(crashes.iter().min() != crashes.iter().max(), "every seed equally hostile: {crashes:?}");
    }
}
