/*
 * Shrinking: turn a failing run into the smallest run that still fails the
 * same way, the way a property-testing library shrinks a counterexample.
 *
 * The first seed that catches a bug is usually a long, noisy run: five nodes,
 * three clients, thirteen simulated seconds and thousands of messages. The
 * search here walks downhill from it: fewer nodes, clients and keys, a shorter
 * fault phase, an earlier end. A step is kept only if the run still shows the
 * same kind of violation and is smaller by `Repro::score`.
 *
 * Changing nodes or clients changes how the seed's random stream is split, so
 * an old seed means little in a new shape. Every candidate shape is tried with
 * the current seed first and then with a range of seeds on all threads. The
 * answer never depends on thread timing: for a shape we always look at the
 * same lowest failing seeds and charge the budget as if they ran one by one.
 *
 * A smaller run is only worth keeping if the bug is what makes it fail, so an
 * accepted case is replayed once with the bug switched off and must come out
 * clean. With bug none there is nothing to switch off: the failure belongs to
 * the real implementation (a nightly sweep found it), so that check is skipped
 * and any smaller run that fails the same way is kept. The recovery phase is never shortened either (only dropped), since a
 * correct cluster also "makes no progress" if it gets no time to recover.
 */

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use musyawarah::sim::{self, SimConfig, Violation};
use musyawarah::{Bugs, Time};

/// Seeds tried per candidate shape, at most.
const SEEDS_PER_SHAPE: u64 = 5_000;
/// Failing seeds collected per shape before picking the smallest of them.
const KEEP_PER_SHAPE: usize = 4;
/// Shortest fault phase worth trying, in virtual ms.
const MIN_FAULT_UNTIL: Time = 50;

/// Everything about a run except the seed and the bug.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Shape {
    pub nodes: u8,
    pub clients: u32,
    pub keys: u8,
    pub fault_until: Time,
    pub end: Time,
}

impl Default for Shape {
    fn default() -> Shape {
        let c = SimConfig::new(0, Bugs::none());
        Shape { nodes: c.nodes, clients: c.clients, keys: c.keys, fault_until: c.fault_until, end: c.end }
    }
}

impl Shape {
    pub fn config(&self, seed: u64, bugs: Bugs) -> SimConfig {
        SimConfig {
            nodes: self.nodes,
            clients: self.clients,
            keys: self.keys,
            fault_until: self.fault_until,
            end: self.end,
            ..SimConfig::new(seed, bugs)
        }
    }

    /// The flags that make `replay` run this shape.
    pub fn flags(&self) -> String {
        format!(
            "--nodes {} --clients {} --keys {} --fault-until {} --end {}",
            self.nodes, self.clients, self.keys, self.fault_until, self.end
        )
    }
}

/// A seed and shape that fail.
#[derive(Clone, Debug)]
pub struct Repro {
    pub seed: u64,
    pub shape: Shape,
    pub violation: Violation,
    pub events: u64,
    pub messages: u64,
}

impl Repro {
    /// Smaller is better: simulated work first, then length, then cluster size.
    fn score(&self) -> impl Ord {
        let s = &self.shape;
        (self.events, self.messages, s.end, s.nodes, s.clients, s.keys, s.fault_until, self.seed)
    }
}

/// Runs one seed; `Some` if it fails at all.
pub fn run(seed: u64, shape: Shape, bugs: Bugs) -> Option<Repro> {
    let r = sim::run(&shape.config(seed, bugs));
    r.violation.map(|violation| Repro { seed, shape, violation, events: r.stats.events, messages: r.stats.messages })
}

/*
 * Runs seeds 0..limit of one shape on `jobs` threads and returns the `want`
 * lowest seeds whose violation passes `accept`, in seed order, plus how many
 * seeds that takes when run in order. Workers stop taking seeds above the
 * want-th lowest failure found so far, but every seed below it still runs, so
 * the result is the same for any number of threads.
 */
pub fn scan(
    shape: Shape,
    bugs: Bugs,
    limit: u64,
    want: usize,
    jobs: usize,
    accept: &(dyn Fn(&Violation) -> bool + Sync),
) -> (Vec<Repro>, u64) {
    let next = AtomicU64::new(0);
    let cutoff = AtomicU64::new(u64::MAX);
    let found = Mutex::new(Vec::<Repro>::new());

    std::thread::scope(|s| {
        for _ in 0..jobs {
            s.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= limit || seed > cutoff.load(Ordering::Relaxed) {
                    break;
                }
                let Some(r) = run(seed, shape, bugs).filter(|r| accept(&r.violation)) else { continue };
                let mut found = found.lock().unwrap();
                found.push(r);
                found.sort_by_key(|r| r.seed);
                if found.len() >= want {
                    cutoff.fetch_min(found[want - 1].seed, Ordering::Relaxed);
                }
            });
        }
    });

    let mut found = found.into_inner().unwrap();
    found.truncate(want);
    let ran = if found.len() == want { found[want - 1].seed + 1 } else { limit };
    (found, ran)
}

pub struct Outcome {
    pub best: Repro,
    /// Simulator runs charged to the budget.
    pub runs: u64,
}

/// Greedy descent from `start` until no step helps or `budget` runs are spent.
pub fn shrink(start: Repro, bugs: Bugs, jobs: usize, budget: u64, on_step: impl FnMut(&str, &Repro)) -> Outcome {
    descend(start, bugs, bugs != Bugs::none(), jobs, budget, on_step)
}

/// `shrink` with the bug-off check chosen by the caller (tests turn it off for an injected bug).
fn descend(
    start: Repro,
    bugs: Bugs,
    check_clean: bool,
    jobs: usize,
    budget: u64,
    mut on_step: impl FnMut(&str, &Repro),
) -> Outcome {
    let kind = start.violation.kind();
    let mut sh = Shrinker { bugs, kind, check_clean, jobs, budget, runs: 0, tried: BTreeSet::new() };
    sh.tried.insert(start.shape);
    let mut best = start;
    'descent: loop {
        for (what, shape) in steps(&best) {
            if sh.left() == 0 {
                break 'descent;
            }
            if let Some(r) = sh.try_shape(shape, &best) {
                on_step(what, &r);
                best = r;
                continue 'descent;
            }
        }
        break;
    }
    Outcome { best, runs: sh.runs }
}

/// Candidate shapes one step smaller than `best`, cheapest and most useful first.
fn steps(best: &Repro) -> Vec<(&'static str, Shape)> {
    let s = best.shape;
    let mut out = Vec::new();
    // Nothing after the violation matters, so this run replays identically.
    if let Some(t) = best.violation.at() {
        if t + 1 < s.end {
            out.push(("stop at violation", Shape { end: t + 1, fault_until: s.fault_until.min(t + 1), ..s }));
        }
    }
    if s.nodes >= 5 {
        out.push(("fewer nodes", Shape { nodes: s.nodes - 2, ..s }));
    }
    if s.clients > 0 {
        out.push(("fewer clients", Shape { clients: s.clients - 1, ..s }));
    }
    if s.keys > 1 {
        out.push(("fewer keys", Shape { keys: s.keys - 1, ..s }));
    }
    for (num, den) in [(1, 2), (3, 4), (7, 8)] {
        let f = s.fault_until * num / den;
        if f < MIN_FAULT_UNTIL || f >= s.fault_until {
            continue;
        }
        // Keep the recovery phase as long as it was.
        let end = if s.end > s.fault_until { s.end - (s.fault_until - f) } else { s.end.min(f) };
        out.push(("shorter faults", Shape { fault_until: f, end, ..s }));
    }
    if s.end > s.fault_until {
        out.push(("no recovery phase", Shape { end: s.fault_until, ..s }));
    }
    out
}

struct Shrinker {
    bugs: Bugs,
    kind: &'static str,
    /// Replay accepted cases with the bug off; false when there is no bug to switch off.
    check_clean: bool,
    jobs: usize,
    budget: u64,
    runs: u64,
    tried: BTreeSet<Shape>,
}

impl Shrinker {
    fn left(&self) -> u64 {
        self.budget.saturating_sub(self.runs)
    }

    fn run_one(&mut self, seed: u64, shape: Shape) -> Option<Repro> {
        self.runs += 1;
        run(seed, shape, self.bugs).filter(|r| r.violation.kind() == self.kind)
    }

    /// The same run without the bug must pass, or the bug is not the cause.
    fn clean_without_bug(&mut self, r: &Repro) -> bool {
        if !self.check_clean {
            return true;
        }
        self.runs += 1;
        run(r.seed, r.shape, Bugs::none()).is_none()
    }

    /// The smallest clean reproduction in `shape` that beats `best`, if any.
    fn try_shape(&mut self, shape: Shape, best: &Repro) -> Option<Repro> {
        if !self.tried.insert(shape) {
            return None;
        }
        if let Some(r) = self.run_one(best.seed, shape) {
            if r.score() < best.score() && self.clean_without_bug(&r) {
                return Some(r);
            }
        }
        let kind = self.kind;
        let limit = SEEDS_PER_SHAPE.min(self.left());
        let (mut found, ran) = scan(shape, self.bugs, limit, KEEP_PER_SHAPE, self.jobs, &|v| v.kind() == kind);
        self.runs += ran;
        found.sort_by_key(|r| r.score());
        for r in found {
            if r.score() >= best.score() {
                break;
            }
            if r.seed != best.seed && self.clean_without_bug(&r) {
                return Some(r);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn first_failure(bugs: Bugs) -> Repro {
        let (found, _) = scan(Shape::default(), bugs, 20_000, 1, 2, &|_| true);
        found.into_iter().next().expect("the injected bug fails within 20,000 seeds")
    }

    #[test]
    fn bug_none_skips_the_bug_off_check() {
        let r = first_failure(Bugs::from_name("forget-vote").unwrap());
        let mut sh = Shrinker {
            bugs: Bugs::none(),
            kind: r.violation.kind(),
            check_clean: false,
            jobs: 1,
            budget: 10,
            runs: 0,
            tried: BTreeSet::new(),
        };
        assert!(sh.clean_without_bug(&r));
        assert_eq!(sh.runs, 0, "nothing to replay without a bug");
    }

    /*
     * Real Raft has no known failing seed, so stand in for one: shrink an
     * injected bug's failure with the bug-off check turned off, which is the
     * path `shrink --bug none` takes. It must still walk downhill and keep the
     * same kind of violation.
     */
    #[test]
    fn shrinks_without_the_bug_off_check() {
        let bugs = Bugs::from_name("forget-vote").unwrap();
        let start = first_failure(bugs);
        let out = descend(start.clone(), bugs, false, 2, 3_000, |_, _| {});
        assert_eq!(out.best.violation.kind(), start.violation.kind());
        assert!(out.best.score() < start.score(), "no step was kept");
        assert!(run(out.best.seed, out.best.shape, bugs).is_some(), "the result must still fail");
    }
}
