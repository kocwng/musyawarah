/*
 * Shared contract between the Raft node, the simulator, the checkers and the
 * browser replay. Everything here is plain data. Nothing in this crate may use
 * HashMap/HashSet (iteration order is randomized per process), wall-clock time,
 * threads or any other source of nondeterminism: same seed, same run, always.
 */

pub type NodeId = u8; // 1..=n
pub type Term = u64;
pub type Index = u64; // log index, 1-based; 0 means "nothing"
pub type Time = u64; // virtual milliseconds since the start of a run

/// Key-value operation a client asks the cluster to run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Get { key: u8 },
    Put { key: u8, value: u64 },
}

/// A client operation as it travels through the log. `(client, seq)` lets the
/// state machine drop a retried command that already ran.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    pub client: u32,
    pub seq: u64,
    pub op: Op,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    /// `None` is the no-op entry a new leader appends at the start of its term.
    pub cmd: Option<Command>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    RequestVote {
        term: Term,
        candidate: NodeId,
        last_log_index: Index,
        last_log_term: Term,
    },
    RequestVoteResp {
        term: Term,
        granted: bool,
    },
    AppendEntries {
        term: Term,
        leader: NodeId,
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
    },
    AppendEntriesResp {
        term: Term,
        success: bool,
        /// On success: index of the last entry known to match the leader
        /// (prev_log_index + entries.len()). On failure: a hint, an index the
        /// leader's and follower's logs may agree at, so the leader retries
        /// from hint + 1. It is the follower's last index when its log ends
        /// before prev_log_index, otherwise the index just before its first
        /// entry of the conflicting term; either way raised to the follower's
        /// commit index when that is lower than prev_log_index. 0 when a
        /// stale-term or leader-to-leader rejection carries no hint.
        match_index: Index,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Message::RequestVote { term, .. }
            | Message::RequestVoteResp { term, .. }
            | Message::AppendEntries { term, .. }
            | Message::AppendEntriesResp { term, .. } => *term,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

/// What survives a crash. The simulator keeps this "on disk" and hands it back
/// to `Node::new` on restart. Volatile state (commit index, role, leader
/// bookkeeping) is lost.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Persistent {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<Entry>,
}

/// Things a node asks the outside world to do after a step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Send {
        to: NodeId,
        msg: Message,
    },
    /// Entry at `index` is committed and must be applied to the state machine.
    /// Emitted strictly in order 1, 2, 3, ... After a restart the node starts
    /// again from index 1 (last_applied is volatile).
    Apply {
        index: Index,
        entry: Entry,
    },
}

/// Classic Raft mistakes that can be switched on to prove the simulator finds
/// them. All false = correct Raft.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bugs {
    /// voted_for is not written to disk, so after a crash a node can vote a
    /// second time in the same term.
    pub forget_vote: bool,
    /// Grant votes without the "candidate's log is at least as up-to-date"
    /// check (§5.4.1).
    pub skip_log_check: bool,
    /// Leader advances commit_index by counting replicas of an entry from an
    /// older term (the Figure 8 bug, §5.4.2).
    pub commit_old_term: bool,
    /// Follower sets commit_index = min(leader_commit, last log index) instead
    /// of min(leader_commit, index of last new entry), so it may commit stale
    /// entries that sit past what the leader actually checked.
    pub trust_leader_commit: bool,
    /// A node that believes it leads answers Gets from its own state machine
    /// without first checking that it has not been deposed (§8). Lives in the
    /// simulator's server layer, not in the Raft node.
    pub local_reads: bool,
}

impl Bugs {
    pub const NAMES: [&'static str; 5] =
        ["forget-vote", "skip-log-check", "commit-old-term", "trust-leader-commit", "stale-read"];

    pub fn none() -> Bugs {
        Bugs::default()
    }

    /// Parse one name from `NAMES` (or "none").
    pub fn from_name(name: &str) -> Option<Bugs> {
        let mut b = Bugs::default();
        match name {
            "none" | "" => {}
            "forget-vote" => b.forget_vote = true,
            "skip-log-check" => b.skip_log_check = true,
            "commit-old-term" => b.commit_old_term = true,
            "trust-leader-commit" => b.trust_leader_commit = true,
            "stale-read" => b.local_reads = true,
            _ => return None,
        }
        Some(b)
    }

    pub fn name(&self) -> &'static str {
        if self.forget_vote {
            "forget-vote"
        } else if self.skip_log_check {
            "skip-log-check"
        } else if self.commit_old_term {
            "commit-old-term"
        } else if self.trust_leader_commit {
            "trust-leader-commit"
        } else if self.local_reads {
            "stale-read"
        } else {
            "none"
        }
    }
}

/// One client operation in the history the linearizability checker reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpRecord {
    pub client: u32,
    pub op: Op,
    pub invoke: Time,
    pub outcome: Outcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The cluster answered. For Get, `read` is the value seen (None = key
    /// never written). For Put, `read` is always None.
    Ok { at: Time, read: Option<u64> },
    /// The client gave up or the run ended first. The op may or may not have
    /// taken effect.
    Unknown,
}
