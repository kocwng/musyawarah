/*
 * Linearizability checker for the key-value history the simulator records.
 *
 * The model is a map of independent registers (initial value None), so the
 * history is split per key and each key is checked on its own. Linearizability
 * is compositional (Herlihy & Wing; "P-compositionality" in Porcupine), which
 * turns one large search into a few small ones.
 *
 * Per key we run the Wing & Gong search (1993) with Lowe's memoization
 * ("Testing for linearizability", 2017), in the shape Porcupine uses (Athalye,
 * 2017): call and return events sit in a doubly linked list sorted by time. The
 * search walks from the front; at a call it tentatively linearizes that op if
 * the register allows it, lifts both of the op's events out of the list and
 * starts again from the front. Meeting the return of an op that is still not
 * linearized means the current prefix is a dead end, so it backtracks. A cache
 * of (set of linearized ops, register value) skips configurations that were
 * already explored.
 *
 * Unknown outcomes. A Get the client never heard back from observes nothing
 * and is dropped. A Put with no reply may take effect any time after its
 * invoke, or never; it gets a return time of +infinity. Writing the register
 * at the very end is indistinguishable from never writing it, so the search
 * stops as soon as every op with a known outcome is placed. Unknown Puts whose
 * value no Get ever read are dropped up front: leaving them out never turns a
 * valid order into an invalid one, and they are the main source of blow-up,
 * since each one overlaps everything after its invoke.
 *
 * There is no state budget. With closed-loop clients only a handful of ops
 * overlap at any time and the cache keeps the search close to linear; the
 * timing test below prints the numbers.
 */
use std::collections::{BTreeMap, BTreeSet};

use crate::rng::Rng;
use crate::types::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinError {
    pub key: u8,
    /// Number of ops on that key.
    pub ops: usize,
    /// Human-readable explanation, one or two lines.
    pub detail: String,
}

/// Single-register-per-key model, initial value None. Unknown Gets are
/// ignored; Unknown Puts may take effect at any point after `invoke`, or never.
/// Keys are checked in ascending order and the first violation is reported.
pub fn check(history: &[OpRecord]) -> Result<(), LinError> {
    let mut by_key: BTreeMap<u8, Vec<&OpRecord>> = BTreeMap::new();
    for rec in history {
        by_key.entry(key_of(&rec.op)).or_default().push(rec);
    }
    for (key, recs) in by_key {
        let ops = prepare(&recs);
        if let Err(stuck) = Search::new(&ops).run() {
            return Err(LinError { key, ops: recs.len(), detail: explain(key, &ops, &stuck) });
        }
    }
    Ok(())
}

fn key_of(op: &Op) -> u8 {
    match op {
        Op::Get { key } | Op::Put { key, .. } => *key,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Put(u64),
    Get(Option<u64>),
}

/// One op on a single key, reduced to what the search needs.
#[derive(Clone, Copy, Debug)]
struct KeyOp {
    client: u32,
    kind: Kind,
    invoke: Time,
    /// None: no reply, the op may still take effect at any later time.
    ret: Option<Time>,
}

impl KeyOp {
    fn put_value(&self) -> Option<u64> {
        match self.kind {
            Kind::Put(v) => Some(v),
            Kind::Get(_) => None,
        }
    }

    /// Strictly before `other` in real time. Equal timestamps overlap.
    fn precedes(&self, other: &KeyOp) -> bool {
        matches!(self.ret, Some(at) if at < other.invoke)
    }
}

fn prepare(recs: &[&OpRecord]) -> Vec<KeyOp> {
    let read: BTreeSet<u64> = recs
        .iter()
        .filter_map(|r| match (&r.op, &r.outcome) {
            (Op::Get { .. }, Outcome::Ok { read: Some(v), .. }) => Some(*v),
            _ => None,
        })
        .collect();

    recs.iter()
        .filter_map(|r| {
            let kind = match (&r.op, &r.outcome) {
                (Op::Get { .. }, Outcome::Unknown) => return None,
                (Op::Put { value, .. }, Outcome::Unknown) if !read.contains(value) => return None,
                (Op::Get { .. }, Outcome::Ok { read, .. }) => Kind::Get(*read),
                (Op::Put { value, .. }, _) => Kind::Put(*value),
            };
            let ret = match r.outcome {
                // A reply can't precede its own request; clamp rather than trust it.
                Outcome::Ok { at, .. } => Some(at.max(r.invoke)),
                Outcome::Unknown => None,
            };
            Some(KeyOp { client: r.client, kind, invoke: r.invoke, ret })
        })
        .collect()
}

/// The register after applying `kind` to `state`, or None if the op can't
/// happen in that state.
fn step(state: Option<u64>, kind: Kind) -> Option<Option<u64>> {
    match kind {
        Kind::Put(v) => Some(Some(v)),
        Kind::Get(read) => (read == state).then_some(state),
    }
}

/// Where the search got furthest before every branch died.
#[derive(Clone, Debug)]
struct Stuck {
    /// The op whose return was reached before it could be linearized.
    op: usize,
    /// Ops placed in that prefix.
    placed: usize,
    state: Option<u64>,
    /// The Put that set `state` in that prefix, if any.
    writer: Option<usize>,
}

const HEAD: usize = 0;

struct Search<'a> {
    ops: &'a [KeyOp],
    /* Doubly linked event list. Node 0 is the head sentinel and the last node
     * the tail sentinel; node i in between is the call or return of op_of[i]. */
    next: Vec<usize>,
    prev: Vec<usize>,
    op_of: Vec<usize>,
    is_call: Vec<bool>,
    partner: Vec<usize>,
    tail: usize,
    /// Per-op random words; the hash of a set of ops is the xor of its members.
    zobrist: Vec<u64>,
    seen: Seen,
    explored: usize,
}

impl<'a> Search<'a> {
    fn new(ops: &'a [KeyOp]) -> Search<'a> {
        let n = ops.len();
        /* Sort key (time, is_return): at equal timestamps calls come first, so
         * an op that returns at t overlaps one invoked at t. */
        let mut events: Vec<(Time, bool, usize)> = Vec::with_capacity(2 * n);
        for (i, op) in ops.iter().enumerate() {
            events.push((op.invoke, false, i));
            events.push((op.ret.unwrap_or(Time::MAX), true, i));
        }
        events.sort_unstable();

        let tail = 2 * n + 1;
        let mut op_of = vec![usize::MAX; tail + 1];
        let mut is_call = vec![false; tail + 1];
        let mut call_node = vec![0; n];
        let mut ret_node = vec![0; n];
        for (pos, &(_, is_ret, i)) in events.iter().enumerate() {
            let node = pos + 1;
            op_of[node] = i;
            is_call[node] = !is_ret;
            if is_ret {
                ret_node[i] = node;
            } else {
                call_node[i] = node;
            }
        }
        let mut partner = vec![0; tail + 1];
        for i in 0..n {
            partner[call_node[i]] = ret_node[i];
            partner[ret_node[i]] = call_node[i];
        }

        let mut rng = Rng::new(0x6c69_6e65_6172);
        Search {
            ops,
            next: (0..=tail).map(|i| (i + 1).min(tail)).collect(),
            prev: (0..=tail).map(|i| i.saturating_sub(1)).collect(),
            op_of,
            is_call,
            partner,
            tail,
            zobrist: (0..n).map(|_| rng.next_u64()).collect(),
            seen: Seen::new(n.div_ceil(64)),
            explored: 0,
        }
    }

    /* Dancing-links removal: the node keeps its own pointers, so relinking
     * in reverse order of removal restores the list exactly. */
    fn lift(&mut self, call: usize) {
        self.unlink(call);
        self.unlink(self.partner[call]);
    }

    fn unlift(&mut self, call: usize) {
        self.relink(self.partner[call]);
        self.relink(call);
    }

    fn unlink(&mut self, node: usize) {
        let (p, n) = (self.prev[node], self.next[node]);
        self.next[p] = n;
        self.prev[n] = p;
    }

    fn relink(&mut self, node: usize) {
        let (p, n) = (self.prev[node], self.next[node]);
        self.next[p] = node;
        self.prev[n] = node;
    }

    fn run(&mut self) -> Result<(), Stuck> {
        let ops = self.ops;
        let mut remaining = ops.iter().filter(|op| op.ret.is_some()).count();
        let mut linearized = vec![0u64; ops.len().div_ceil(64)];
        let mut hash = 0u64;
        let mut state: Option<u64> = None;
        // (call node, register before that op)
        let mut stack: Vec<(usize, Option<u64>)> = Vec::new();
        let mut best: Option<Stuck> = None;
        let mut node = self.next[HEAD];

        while remaining > 0 {
            debug_assert!(node != self.tail, "a known op's return is always still listed");
            let i = self.op_of[node];

            if self.is_call[node] {
                if let Some(after) = step(state, ops[i].kind) {
                    set_bit(&mut linearized, i, true);
                    hash ^= self.zobrist[i];
                    if self.seen.insert(hash ^ mix(after), &linearized, after) {
                        self.explored += 1;
                        stack.push((node, state));
                        state = after;
                        self.lift(node);
                        remaining -= ops[i].ret.is_some() as usize;
                        node = self.next[HEAD];
                        continue;
                    }
                    set_bit(&mut linearized, i, false);
                    hash ^= self.zobrist[i];
                }
                node = self.next[node];
                continue;
            }

            // The return of op i, which no extension of this prefix could place.
            if best.as_ref().is_none_or(|b| stack.len() > b.placed) {
                let writer =
                    stack.iter().rev().map(|&(call, _)| self.op_of[call]).find(|&j| ops[j].put_value().is_some());
                best = Some(Stuck { op: i, placed: stack.len(), state, writer });
            }
            let Some((call, before)) = stack.pop() else {
                return Err(best.expect("recorded just above"));
            };
            let j = self.op_of[call];
            self.unlift(call);
            set_bit(&mut linearized, j, false);
            hash ^= self.zobrist[j];
            state = before;
            remaining += ops[j].ret.is_some() as usize;
            node = self.next[call];
        }
        Ok(())
    }
}

fn set_bit(bits: &mut [u64], i: usize, on: bool) {
    let mask = 1u64 << (i % 64);
    if on {
        bits[i / 64] |= mask;
    } else {
        bits[i / 64] &= !mask;
    }
}

/// SplitMix64 finalizer: spreads the register value over the whole word.
fn mix(state: Option<u64>) -> u64 {
    let mut z = match state {
        None => 0x5bd1_e995_0000_0001,
        Some(v) => v.wrapping_add(0x9e37_79b9_7f4a_7c15),
    };
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/* Open-addressing set of (bitset, register) configurations, with linear
 * probing. Bitsets live back to back in one flat Vec so the cache stays a few
 * allocations no matter how many states it holds. std's HashSet is off limits
 * in this crate (randomized hashing), and lookups only need a fixed hash. */
struct Seen {
    words: usize,
    /// 0 = empty, otherwise index + 1 into the entry vectors.
    slots: Vec<u32>,
    hashes: Vec<u64>,
    states: Vec<Option<u64>>,
    bits: Vec<u64>,
}

impl Seen {
    fn new(words: usize) -> Seen {
        Seen { words, slots: vec![0; 1024], hashes: Vec::new(), states: Vec::new(), bits: Vec::new() }
    }

    /// Returns false if the configuration was already present.
    fn insert(&mut self, hash: u64, bits: &[u64], state: Option<u64>) -> bool {
        if 2 * (self.hashes.len() + 1) > self.slots.len() {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut slot = hash as usize & mask;
        loop {
            match self.slots[slot] {
                0 => break,
                s => {
                    let e = s as usize - 1;
                    if self.hashes[e] == hash
                        && self.states[e] == state
                        && self.bits[e * self.words..(e + 1) * self.words] == *bits
                    {
                        return false;
                    }
                    slot = (slot + 1) & mask;
                }
            }
        }
        self.hashes.push(hash);
        self.states.push(state);
        self.bits.extend_from_slice(bits);
        self.slots[slot] = self.hashes.len() as u32;
        true
    }

    fn grow(&mut self) {
        let mut slots = vec![0u32; self.slots.len() * 2];
        let mask = slots.len() - 1;
        for (e, &hash) in self.hashes.iter().enumerate() {
            let mut slot = hash as usize & mask;
            while slots[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            slots[slot] = e as u32 + 1;
        }
        self.slots = slots;
    }
}

/* Explaining a failure. First look for a contradiction a human can verify
 * from timestamps alone (stale read, read from the future, value never
 * written); every such pattern is a violation by itself. If none exists the
 * violation comes from a combination of choices, and we describe where the
 * deepest search branch got stuck. */
fn explain(key: u8, ops: &[KeyOp], stuck: &Stuck) -> String {
    obvious_violation(key, ops).unwrap_or_else(|| {
        let register = match (stuck.state, stuck.writer) {
            (Some(v), Some(w)) => format!("{v}, written by {}", describe(key, &ops[w])),
            _ => "empty".to_string(),
        };
        format!(
            "{} cannot be ordered: the longest valid ordering found places {} of {} ops and leaves the register at {}",
            describe(key, &ops[stuck.op]),
            stuck.placed,
            ops.len(),
            register,
        )
    })
}

fn obvious_violation(key: u8, ops: &[KeyOp]) -> Option<String> {
    let mut gets: Vec<&KeyOp> = ops.iter().filter(|op| matches!(op.kind, Kind::Get(_)) && op.ret.is_some()).collect();
    gets.sort_by_key(|op| (op.invoke, op.ret));
    let puts = || ops.iter().filter(|op| op.put_value().is_some());

    for get in gets {
        let Kind::Get(read) = get.kind else { unreachable!() };
        let get_at = get.ret.expect("filtered to known gets");
        let what = format!("get k{key} by c{} at [{}, {get_at}]", get.client, get.invoke);

        let Some(v) = read else {
            if let Some(q) = puts().filter(|q| q.precedes(get)).min_by_key(|q| q.ret) {
                return Some(format!(
                    "{what} returned nothing, but {} had already finished before the get started",
                    describe(key, q)
                ));
            }
            continue;
        };

        let writers: Vec<&KeyOp> = puts().filter(|p| p.put_value() == Some(v)).collect();
        if writers.is_empty() {
            return Some(format!("{what} returned {v}, but no put on k{key} ever wrote {v}"));
        }
        if writers.iter().all(|p| p.invoke > get_at) {
            return Some(format!("{what} returned {v} before {} was even invoked", describe(key, writers[0])));
        }
        let overwriter = |p: &KeyOp| {
            puts()
                .filter(|q| q.put_value() != Some(v) && p.precedes(q) && q.precedes(get))
                .max_by_key(|q| q.ret)
                .copied()
        };
        let overwritten: Option<Vec<KeyOp>> = writers.iter().map(|p| overwriter(p)).collect();
        if let Some(qs) = overwritten {
            let (p, q) = (writers[0], qs[0]);
            return Some(format!(
                "{what} returned {v}, but {v} was overwritten by put k{key} = {} (c{}, done at {}) before the get started ({v} was written by c{} at [{}, {}])",
                q.put_value().unwrap(),
                q.client,
                q.ret.unwrap(),
                p.client,
                p.invoke,
                p.ret.unwrap(),
            ));
        }
    }
    None
}

fn describe(key: u8, op: &KeyOp) -> String {
    let span = match op.ret {
        Some(at) => format!("at [{}, {at}]", op.invoke),
        None => format!("(invoked at {}, no reply)", op.invoke),
    };
    match op.kind {
        Kind::Put(v) => format!("put k{key} = {v} by c{} {span}", op.client),
        Kind::Get(Some(v)) => format!("get k{key} by c{} {span} returning {v}", op.client),
        Kind::Get(None) => format!("get k{key} by c{} {span} returning nothing", op.client),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(client: u32, key: u8, value: u64, invoke: Time, at: Time) -> OpRecord {
        OpRecord { client, op: Op::Put { key, value }, invoke, outcome: Outcome::Ok { at, read: None } }
    }

    fn get(client: u32, key: u8, read: Option<u64>, invoke: Time, at: Time) -> OpRecord {
        OpRecord { client, op: Op::Get { key }, invoke, outcome: Outcome::Ok { at, read } }
    }

    fn unknown(client: u32, op: Op, invoke: Time) -> OpRecord {
        OpRecord { client, op, invoke, outcome: Outcome::Unknown }
    }

    #[test]
    fn empty_history() {
        assert_eq!(check(&[]), Ok(()));
    }

    #[test]
    fn sequential_put_get() {
        let h = [
            get(1, 0, None, 0, 5),
            put(1, 0, 7, 10, 20),
            get(2, 0, Some(7), 30, 40),
            put(2, 0, 8, 50, 60),
            get(1, 0, Some(8), 70, 80),
        ];
        assert_eq!(check(&h), Ok(()));
    }

    #[test]
    fn overlapping_ops_allow_either_order() {
        // The get overlaps the put, so it may see the old or the new value.
        for read in [None, Some(1)] {
            let h = [put(1, 0, 1, 10, 30), get(2, 0, read, 20, 40)];
            assert_eq!(check(&h), Ok(()), "read {read:?}");
        }
        // Two overlapping puts, later reads agree on either winner.
        for winner in [1, 2] {
            let h = [
                put(1, 0, 1, 10, 30),
                put(2, 0, 2, 15, 25),
                get(3, 0, Some(winner), 40, 50),
                get(1, 0, Some(winner), 60, 70),
            ];
            assert_eq!(check(&h), Ok(()), "winner {winner}");
        }
    }

    #[test]
    fn equal_timestamps_overlap() {
        let h = [put(1, 0, 1, 10, 20), get(2, 0, None, 20, 30)];
        assert_eq!(check(&h), Ok(()));
    }

    #[test]
    fn stale_read_after_completed_write() {
        let h = [put(2, 2, 17, 3900, 3950), put(3, 2, 21, 4100, 4190), get(1, 2, Some(17), 4210, 4233)];
        let err = check(&h).unwrap_err();
        assert_eq!((err.key, err.ops), (2, 3));
        assert_eq!(
            err.detail,
            "get k2 by c1 at [4210, 4233] returned 17, but 17 was overwritten by put k2 = 21 \
             (c3, done at 4190) before the get started (17 was written by c2 at [3900, 3950])"
        );
    }

    #[test]
    fn read_of_value_never_written() {
        let h = [put(1, 0, 1, 0, 10), get(2, 0, Some(99), 20, 30)];
        let err = check(&h).unwrap_err();
        assert!(err.detail.contains("ever wrote 99"), "{}", err.detail);
    }

    #[test]
    fn empty_read_after_completed_write() {
        let h = [put(1, 0, 1, 0, 10), get(2, 0, None, 20, 30)];
        let err = check(&h).unwrap_err();
        assert!(err.detail.contains("returned nothing"), "{}", err.detail);
    }

    #[test]
    fn non_obvious_violation_reports_search_frontier() {
        /* No single read is wrong on timestamps alone, but c3 and c4 see the
         * two concurrent puts land in opposite orders. */
        let h = [
            put(1, 0, 1, 0, 100),
            put(2, 0, 2, 0, 100),
            get(3, 0, Some(1), 10, 20),
            get(3, 0, Some(2), 30, 40),
            get(4, 0, Some(2), 10, 20),
            get(4, 0, Some(1), 30, 40),
        ];
        let err = check(&h).unwrap_err();
        assert!(err.detail.contains("cannot be ordered"), "{}", err.detail);
        eprintln!("linearize: {}", err.detail);
    }

    #[test]
    fn unknown_put_may_or_may_not_happen() {
        for read in [None, Some(5)] {
            let h = [unknown(1, Op::Put { key: 0, value: 5 }, 10), get(2, 0, read, 50, 60), get(2, 0, read, 70, 80)];
            assert_eq!(check(&h), Ok(()), "read {read:?}");
        }
        // But once seen, it can't be unseen.
        let h = [unknown(1, Op::Put { key: 0, value: 5 }, 10), get(2, 0, Some(5), 50, 60), get(2, 0, None, 70, 80)];
        assert!(check(&h).is_err());
        // And it can't take effect before it was invoked.
        let h = [get(2, 0, Some(5), 0, 5), unknown(1, Op::Put { key: 0, value: 5 }, 10)];
        assert!(check(&h).is_err());
    }

    #[test]
    fn unknown_get_is_ignored() {
        let h = [put(1, 0, 1, 0, 10), unknown(2, Op::Get { key: 0 }, 20), get(3, 0, Some(1), 30, 40)];
        assert_eq!(check(&h), Ok(()));
    }

    #[test]
    fn keys_are_independent() {
        let h = [
            put(1, 0, 1, 0, 10),
            put(2, 1, 2, 0, 10),
            get(3, 0, Some(1), 20, 30),
            get(3, 1, Some(2), 40, 50),
            get(1, 2, None, 40, 50),
        ];
        assert_eq!(check(&h), Ok(()));

        let mut bad = h.to_vec();
        bad.push(get(2, 1, Some(1), 60, 70));
        let err = check(&bad).unwrap_err();
        assert_eq!((err.key, err.ops), (1, 3));
    }

    /* Random valid histories: closed-loop clients with random intervals, a
     * linearization point drawn inside each interval, and reads filled in by
     * replaying the ops in point order. Some ops time out (Unknown); an
     * unknown put takes effect at its point or not at all. */
    fn random_history(rng: &mut Rng, clients: u32, keys: u8, per_client: usize, lost_p: f64) -> Vec<OpRecord> {
        let mut planned = Vec::new(); // (point, record, takes effect)
        let mut next_value = 1;
        for client in 1..=clients {
            let mut t = rng.range(0, 20);
            for _ in 0..per_client {
                let key = rng.range(0, keys as u64 - 1) as u8;
                let op = if rng.chance(0.5) {
                    next_value += 1;
                    Op::Put { key, value: next_value }
                } else {
                    Op::Get { key }
                };
                let invoke = t;
                let at = invoke + rng.range(1, 40);
                let point = rng.range(invoke, at);
                let lost = rng.chance(lost_p);
                let effect = !lost || rng.chance(0.5);
                let outcome = if lost { Outcome::Unknown } else { Outcome::Ok { at, read: None } };
                planned.push((point, OpRecord { client, op, invoke, outcome }, effect));
                t = if lost { invoke + 100 } else { at + rng.range(1, 15) };
            }
        }
        planned.sort_by_key(|(point, rec, _)| (*point, rec.client));

        let mut register = vec![None; keys as usize];
        planned
            .into_iter()
            .map(|(_, mut rec, effect)| {
                match (&rec.op, &mut rec.outcome) {
                    (Op::Put { key, value }, _) if effect => register[*key as usize] = Some(*value),
                    (Op::Get { key }, Outcome::Ok { read, .. }) => *read = register[*key as usize],
                    _ => {}
                }
                rec
            })
            .collect()
    }

    fn at(rec: &OpRecord) -> Option<Time> {
        match rec.outcome {
            Outcome::Ok { at, .. } => Some(at),
            Outcome::Unknown => None,
        }
    }

    fn set_read(rec: &mut OpRecord, value: u64) {
        if let Outcome::Ok { read, .. } = &mut rec.outcome {
            *read = Some(value);
        }
    }

    /// Indices of known gets, in a random order.
    fn shuffled_gets(rng: &mut Rng, h: &[OpRecord]) -> Vec<usize> {
        let mut idx: Vec<usize> =
            (0..h.len()).filter(|&i| matches!(h[i].op, Op::Get { .. }) && at(&h[i]).is_some()).collect();
        for i in (1..idx.len()).rev() {
            idx.swap(i, rng.range(0, i as u64) as usize);
        }
        idx
    }

    #[test]
    fn random_histories_and_corruptions() {
        for seed in 0..40 {
            let mut rng = Rng::new(seed);
            let h = random_history(&mut rng, 3, 3, 60, 0.03);
            assert_eq!(check(&h), Ok(()), "seed {seed}");

            // Read of a value nobody wrote.
            let g = shuffled_gets(&mut rng, &h)[0];
            let mut bad = h.clone();
            set_read(&mut bad[g], 1_000_000);
            assert!(check(&bad).is_err(), "seed {seed}: phantom read");

            // Read from the future: a put invoked after the get returned.
            let future = shuffled_gets(&mut rng, &h).into_iter().find_map(|g| {
                let Op::Get { key } = h[g].op else { unreachable!() };
                h.iter().find_map(|p| match p.op {
                    Op::Put { key: k, value } if k == key && p.invoke > at(&h[g]).unwrap() => Some((g, value)),
                    _ => None,
                })
            });
            if let Some((g, value)) = future {
                let mut bad = h.clone();
                set_read(&mut bad[g], value);
                assert!(check(&bad).is_err(), "seed {seed}: future read");
            }

            // Stale read: the value of a put that a later put overwrote before the get began.
            let stale = shuffled_gets(&mut rng, &h).into_iter().find_map(|g| {
                let Op::Get { key } = h[g].op else { unreachable!() };
                let get_invoke = h[g].invoke;
                let done_puts = || {
                    h.iter().filter_map(move |p| match (p.op.clone(), at(p)) {
                        (Op::Put { key: k, value }, Some(done)) if k == key => Some((p.invoke, done, value)),
                        _ => None,
                    })
                };
                done_puts().find_map(|(_, p_done, p_value)| {
                    done_puts().any(|(q_inv, q_done, _)| p_done < q_inv && q_done < get_invoke).then_some((g, p_value))
                })
            });
            if let Some((g, value)) = stale {
                let mut bad = h.clone();
                set_read(&mut bad[g], value);
                let err = check(&bad).unwrap_err();
                assert!(err.detail.contains("overwritten"), "seed {seed}: {}", err.detail);
            }
        }
    }

    #[test]
    #[allow(clippy::disallowed_types)] // times the checker; the result never depends on it
    fn six_hundred_ops_on_one_key_is_fast() {
        let mut rng = Rng::new(42);
        let h = random_history(&mut rng, 3, 1, 200, 0.03);
        let ops = prepare(&h.iter().collect::<Vec<_>>());

        let start = std::time::Instant::now();
        let mut search = Search::new(&ops);
        assert!(search.run().is_ok());
        let took = start.elapsed();
        eprintln!(
            "linearize: {} ops ({} checked) on one key in {:?}, {} states explored",
            h.len(),
            ops.len(),
            took,
            search.explored
        );
        assert!(took.as_secs() < 2, "took {took:?}");

        let g = shuffled_gets(&mut rng, &h)[0];
        let mut bad = h.clone();
        set_read(&mut bad[g], 1_000_000);
        let start = std::time::Instant::now();
        assert!(check(&bad).is_err());
        eprintln!("linearize: corrupted copy rejected in {:?}", start.elapsed());
    }
}
