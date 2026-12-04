// The CLI times runs with Instant and sweeps seeds on threads; clippy.toml bans both for the simulator.
#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

/*
 * musyawarah: command line for the simulator.
 *
 *   musyawarah sweep  [--start S] [--seeds N] [--bug NAME] [--jobs J] [SHAPE]
 *   musyawarah replay --seed S [--bug NAME] [--trace FILE] [SHAPE]
 *   musyawarah hunt   [--seeds N] [--jobs J] [SHAPE]
 *   musyawarah rates  [--start S] [--seeds N] [--jobs J] [SHAPE]
 *   musyawarah shrink [--bug NAME] [--seed S] [--budget N] [--jobs J] [--trace FILE] [SHAPE]
 *   musyawarah explore [--bug NAME] [--nodes N] [--depth D] [--crashes C] [--drops X] [--proposals P] [--batch B]
 *
 *   SHAPE: [--nodes N] [--clients C] [--keys K] [--fault-until MS] [--end MS]
 *
 * sweep runs many seeds and reports every failure; with --nodes it sweeps
 * another cluster size (1, 3 and 4 catch quorum bugs 5 nodes cannot show). replay runs one seed and
 * explains it (optionally writing the JSON trace for the browser). hunt
 * switches each known Raft bug on in turn and measures how many seeds the
 * simulator needs to catch it. rates sweeps every seed with each bug on and
 * reports how often it fails, so "a clean sweep of N seeds" can be read as a
 * probability. shrink takes a failing seed (or finds the first one) and
 * searches for the smallest run that fails the same way; with bug none it
 * shrinks a failure of the real implementation.
 * explore checks every schedule of a tiny cluster up to a bound instead of
 * sampling them.
 */

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use musyawarah::explore::{self, ExploreConfig};
use musyawarah::sim::{self, Stats, Violation};
use musyawarah::{Bugs, Time};

mod shrink;
use shrink::Shape;

struct Args {
    cmd: String,
    start: u64,
    seeds: u64,
    seed: Option<u64>,
    bug: Bugs,
    jobs: usize,
    trace: Option<String>,
    budget: u64,
    shape: Shape,
    custom_shape: bool,
    /// explore's bound; its `nodes` and `bugs` come from `shape` and `bug`.
    bound: ExploreConfig,
    explore_nodes: Option<u8>,
}

fn usage() -> ExitCode {
    eprintln!(
        "usage:\n  musyawarah sweep  [--start S] [--seeds N] [--bug NAME] [--jobs J] [SHAPE]\n  \
         musyawarah replay --seed S [--bug NAME] [--trace FILE] [SHAPE]\n  \
         musyawarah hunt   [--seeds N] [--jobs J] [SHAPE]\n  \
         musyawarah rates  [--start S] [--seeds N] [--jobs J] [SHAPE]\n  \
         musyawarah shrink [--bug NAME] [--seed S] [--budget N] [--jobs J] [--trace FILE] [SHAPE]\n  \
         musyawarah explore [--bug NAME] [--nodes N] [--depth D] [--crashes C] [--drops X] [--proposals P] [--batch B]\n\n\
         SHAPE: [--nodes N] [--clients C] [--keys K] [--fault-until MS] [--end MS]\n  \
         with clients, the recovery phase (end - fault-until) is 0 or at least {MIN_RECOVERY} ms\n\n\
         bugs: none, {}",
        Bugs::NAMES.join(", ")
    );
    ExitCode::from(2)
}

fn parse() -> Option<Args> {
    let mut it = std::env::args().skip(1);
    let cmd = it.next()?;
    let default_jobs = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut args = Args {
        cmd,
        start: 0,
        seeds: 10_000,
        seed: None,
        bug: Bugs::none(),
        jobs: default_jobs,
        trace: None,
        budget: 50_000,
        shape: Shape::default(),
        custom_shape: false,
        bound: ExploreConfig::new(Bugs::none()),
        explore_nodes: None,
    };
    while let Some(flag) = it.next() {
        let value = it.next()?;
        match flag.as_str() {
            "--start" => args.start = value.parse().ok()?,
            "--seeds" => args.seeds = value.parse().ok()?,
            "--seed" => args.seed = Some(value.parse().ok()?),
            "--bug" => args.bug = Bugs::from_name(&value)?,
            "--jobs" => args.jobs = value.parse::<usize>().ok()?.max(1),
            "--trace" => args.trace = Some(value),
            "--budget" => args.budget = value.parse().ok()?,
            "--nodes" => {
                args.shape.nodes = value.parse().ok().filter(|&n| n > 0)?;
                args.explore_nodes = Some(args.shape.nodes);
            }
            "--clients" => args.shape.clients = value.parse().ok()?,
            "--keys" => args.shape.keys = value.parse().ok().filter(|&k| k > 0)?,
            "--fault-until" => args.shape.fault_until = value.parse().ok()?,
            "--end" => args.shape.end = value.parse().ok()?,
            "--depth" => args.bound.depth = value.parse().ok()?,
            "--crashes" => args.bound.max_crashes = value.parse().ok()?,
            "--drops" => args.bound.max_drops = value.parse().ok()?,
            "--proposals" => args.bound.max_proposals = value.parse().ok()?,
            "--batch" => args.bound.max_batch = value.parse().ok().filter(|&b| b > 0)?,
            _ => return None,
        }
        args.custom_shape |= matches!(flag.as_str(), "--nodes" | "--clients" | "--keys" | "--fault-until" | "--end");
    }
    Some(args)
}

/*
 * Shortest recovery phase (end - fault_until) a run with clients may have.
 * Liveness is judged only after faults stop, and only when there is a
 * recovery phase at all: a leader must be elected and some client operation
 * must finish in it. Give a correct cluster less than this and it fails
 * `no-progress` for lack of time, not for a bug. With no recovery phase
 * (end == fault_until, which shrink produces) or no clients (only a leader
 * is required then) there is nothing to rule out. The stricter checks
 * (stuck-op, commit-lag) switch themselves on only from 3,000 ms, the
 * default, so a phase in between gets the plain check.
 */
const MIN_RECOVERY: Time = 1_000;

fn recovery_too_short(shape: &Shape) -> bool {
    shape.clients > 0 && shape.end > shape.fault_until && shape.end - shape.fault_until < MIN_RECOVERY
}

fn main() -> ExitCode {
    let Some(args) = parse() else { return usage() };
    if recovery_too_short(&args.shape) {
        eprintln!(
            "recovery phase too short: --end {} is {} ms after --fault-until {}. With clients it must be \
             at least {MIN_RECOVERY} ms, or 0 (--end equal to --fault-until), otherwise a correct cluster \
             fails no-progress for lack of time.",
            args.shape.end,
            args.shape.end - args.shape.fault_until,
            args.shape.fault_until
        );
        return ExitCode::from(2);
    }
    match args.cmd.as_str() {
        "sweep" => sweep_cmd(&args),
        "replay" => replay_cmd(&args),
        "hunt" => hunt_cmd(&args),
        "rates" => rates_cmd(&args),
        "shrink" => shrink_cmd(&args),
        "explore" => explore_cmd(&args),
        _ => usage(),
    }
}

struct Failure {
    seed: u64,
    violation: Violation,
}

struct SweepReport {
    checked: u64,
    failures: Vec<Failure>,
    totals: Stats,
    secs: f64,
}

/*
 * Runs seeds start..start+count on `jobs` threads. Each seed is independent
 * and deterministic, so threads only share a counter and the result list;
 * failures are sorted by seed afterwards so the output never depends on
 * scheduling. With `stop_at_first`, workers stop picking new seeds once any
 * failure is found, and the report keeps only the lowest failing seed.
 */
fn sweep(start: u64, count: u64, shape: Shape, bugs: Bugs, jobs: usize, stop_at_first: bool) -> SweepReport {
    let next = AtomicU64::new(start);
    let end = start + count;
    let stop = AtomicU64::new(u64::MAX);
    let failures = Mutex::new(Vec::new());
    let totals = Mutex::new((0u64, Stats::default()));
    let began = Instant::now();

    std::thread::scope(|s| {
        for _ in 0..jobs {
            s.spawn(|| {
                let mut local = Stats::default();
                let mut checked = 0;
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= end || seed > stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let result = sim::run(&shape.config(seed, bugs));
                    checked += 1;
                    add_stats(&mut local, &result.stats);
                    if let Some(violation) = result.violation {
                        stop.fetch_min(if stop_at_first { seed } else { u64::MAX }, Ordering::Relaxed);
                        failures.lock().unwrap().push(Failure { seed, violation });
                    }
                }
                let mut t = totals.lock().unwrap();
                t.0 += checked;
                add_stats(&mut t.1, &local);
            });
        }
    });

    let mut failures = failures.into_inner().unwrap();
    failures.sort_by_key(|f| f.seed);
    if stop_at_first {
        failures.truncate(1);
    }
    let (checked, totals) = totals.into_inner().unwrap();
    SweepReport { checked, failures, totals, secs: began.elapsed().as_secs_f64() }
}

fn add_stats(into: &mut Stats, s: &Stats) {
    into.messages += s.messages;
    into.dropped += s.dropped;
    into.crashes += s.crashes;
    into.partitions += s.partitions;
    into.leaders_elected += s.leaders_elected;
    into.ops_ok += s.ops_ok;
    into.ops_unknown += s.ops_unknown;
    into.max_commit = into.max_commit.max(s.max_commit);
    into.events += s.events;
}

fn sweep_cmd(args: &Args) -> ExitCode {
    println!(
        "sweeping seeds {}..{} with bug={} on {} threads{}",
        args.start,
        args.start + args.seeds,
        args.bug.name(),
        args.jobs,
        shape_note(args)
    );
    let r = sweep(args.start, args.seeds, args.shape, args.bug, args.jobs, false);
    let t = &r.totals;
    println!(
        "\n{} seeds in {:.2}s ({:.0} seeds/s, {:.1}M simulated events/s)",
        r.checked,
        r.secs,
        r.checked as f64 / r.secs,
        t.events as f64 / r.secs / 1e6
    );
    println!(
        "simulated: {} messages ({} dropped), {} crashes, {} partitions, {} leaders elected",
        t.messages, t.dropped, t.crashes, t.partitions, t.leaders_elected
    );
    println!("client ops: {} ok, {} unknown outcome", t.ops_ok, t.ops_unknown);

    if r.failures.is_empty() {
        println!("\nno violations");
        return ExitCode::SUCCESS;
    }
    let mut by_kind: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
    for f in &r.failures {
        by_kind.entry(f.violation.kind()).or_default().push(f.seed);
    }
    println!("\n{} failing seeds", r.failures.len());
    for (kind, seeds) in &by_kind {
        let shown: Vec<String> = seeds.iter().take(8).map(u64::to_string).collect();
        let more = if seeds.len() > 8 { ", ..." } else { "" };
        println!("  {kind:<17} {:>6}   seeds {}{more}", seeds.len(), shown.join(", "));
    }
    let first = &r.failures[0];
    println!("\nfirst: seed {}: {}", first.seed, first.violation.describe());
    println!("replay: musyawarah replay --seed {} --bug {}{}", first.seed, args.bug.name(), shape_flags(args));
    ExitCode::FAILURE
}

/// ", 4 nodes, ..." after a heading when the shape is not the default.
fn shape_note(args: &Args) -> String {
    let s = &args.shape;
    if !args.custom_shape {
        return String::new();
    }
    format!(
        ", {} nodes, {} clients, {} keys, faults until {} ms, end {} ms",
        s.nodes, s.clients, s.keys, s.fault_until, s.end
    )
}

/// The flags that replay this shape: only those that differ from the default.
fn shape_flags(args: &Args) -> String {
    let (s, d) = (&args.shape, Shape::default());
    let flags: [(&str, u64, u64); 5] = [
        ("nodes", s.nodes.into(), d.nodes.into()),
        ("clients", s.clients.into(), d.clients.into()),
        ("keys", s.keys.into(), d.keys.into()),
        ("fault-until", s.fault_until, d.fault_until),
        ("end", s.end, d.end),
    ];
    flags.iter().filter(|(_, v, dv)| v != dv).map(|(name, v, _)| format!(" --{name} {v}")).collect()
}

fn replay_cmd(args: &Args) -> ExitCode {
    let Some(seed) = args.seed else { return usage() };
    let mut cfg = args.shape.config(seed, args.bug);
    cfg.record_trace = args.trace.is_some();
    let began = Instant::now();
    let r = sim::run(&cfg);
    let ms = began.elapsed().as_secs_f64() * 1000.0;
    let s = &r.stats;
    println!("seed {seed}, bug={}, {:.1} ms", args.bug.name(), ms);
    if args.custom_shape {
        println!(
            "  {} nodes, {} clients, {} keys, faults until {} ms, end {} ms",
            cfg.nodes, cfg.clients, cfg.keys, cfg.fault_until, cfg.end
        );
    }
    println!(
        "  {} messages ({} dropped), {} crashes, {} partitions, {} leaders, commit index {}",
        s.messages, s.dropped, s.crashes, s.partitions, s.leaders_elected, s.max_commit
    );
    println!("  client ops: {} ok, {} unknown outcome", s.ops_ok, s.ops_unknown);
    if let (Some(path), Some(json)) = (&args.trace, &r.trace_json) {
        if !write_trace(path, json) {
            return ExitCode::FAILURE;
        }
    }
    match r.violation {
        None => {
            println!("  ok: no violation");
            ExitCode::SUCCESS
        }
        Some(v) => {
            println!("  VIOLATION {}: {}", v.kind(), v.describe());
            ExitCode::FAILURE
        }
    }
}

fn hunt_cmd(args: &Args) -> ExitCode {
    println!(
        "how many seeds until each bug is caught (limit {} seeds, {} threads{})\n",
        args.seeds,
        args.jobs,
        shape_note(args)
    );
    println!("{:<21} {:>10} {:>10}  caught as", "bug", "first seed", "time");
    let mut all_caught = true;
    for name in Bugs::NAMES {
        let bugs = Bugs::from_name(name).expect("known bug name");
        let r = sweep(0, args.seeds, args.shape, bugs, args.jobs, true);
        match r.failures.first() {
            Some(f) => println!(
                "{name:<21} {:>10} {:>9.2}s  {:<17} {}",
                f.seed,
                r.secs,
                f.violation.kind(),
                f.violation.describe()
            ),
            None => {
                all_caught = false;
                println!("{name:<21} {:>10} {:>9.2}s  not caught", "-", r.secs);
            }
        }
    }
    if all_caught {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Seed counts the miss probability is shown for: the CI sweep and one nightly block.
const MISS_AT: [(u64, &str); 2] = [(10_000, "10k"), (2_000_000, "2M")];

/*
 * Sweeps every seed in the range with each known bug on (no early stop) and
 * prints how often it fails. p = failing / checked is the chance one random
 * seed catches a bug that narrow, so a clean sweep of N seeds misses it with
 * probability (1 - p)^N. Exits non-zero if some bug never fails.
 */
fn rates_cmd(args: &Args) -> ExitCode {
    println!(
        "detection rate per bug, seeds {}..{} on {} threads{}\n",
        args.start,
        args.start + args.seeds,
        args.jobs,
        shape_note(args)
    );
    let miss_cols: Vec<String> = MISS_AT.iter().map(|(_, label)| format!("miss in {label}")).collect();
    println!(
        "{:<21} {:>15} {:>9} {:>10} {:>12} {:>12} {:>8}",
        "bug", "failing", "rate", "first seed", miss_cols[0], miss_cols[1], "time"
    );
    let mut all_caught = true;
    for name in Bugs::NAMES {
        let bugs = Bugs::from_name(name).expect("known bug name");
        let r = sweep(args.start, args.seeds, args.shape, bugs, args.jobs, false);
        let failing = r.failures.len() as u64;
        let p = if r.checked == 0 { 0.0 } else { failing as f64 / r.checked as f64 };
        let first = r.failures.first().map_or("-".to_string(), |f| f.seed.to_string());
        let miss: Vec<String> = MISS_AT.iter().map(|&(n, _)| probability((1.0 - p).powf(n as f64))).collect();
        all_caught &= failing > 0;
        println!(
            "{name:<21} {:>15} {:>8.3}% {first:>10} {:>12} {:>12} {:>7.2}s",
            format!("{failing}/{}", r.checked),
            p * 100.0,
            miss[0],
            miss[1],
            r.secs
        );
    }
    println!("\nmiss in N = (1 - rate)^N, the chance a clean sweep of N seeds misses a bug that rare");
    if all_caught {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// A probability as a percentage, switching to scientific notation when tiny.
fn probability(p: f64) -> String {
    if p >= 1e-4 {
        format!("{:.2}%", p * 100.0)
    } else if p > 0.0 {
        format!("{p:.1e}")
    } else {
        "0".to_string()
    }
}

fn write_trace(path: &str, json: &str) -> bool {
    if let Err(e) = std::fs::write(path, json) {
        eprintln!("cannot write {path}: {e}");
        return false;
    }
    println!("  trace written to {path} ({} KB)", json.len() / 1024);
    true
}

fn shrink_cmd(args: &Args) -> ExitCode {
    let bug = args.bug.name();
    let began = Instant::now();
    let start = match args.seed {
        Some(seed) => match shrink::run(seed, args.shape, args.bug) {
            Some(r) => r,
            None => {
                println!("seed {seed} passes with bug={bug}; nothing to shrink");
                return ExitCode::FAILURE;
            }
        },
        None => {
            let (found, ran) = shrink::scan(args.shape, args.bug, args.seeds, 1, args.jobs, &|_| true);
            let Some(r) = found.into_iter().next() else {
                println!("no failing seed with bug={bug} in {ran} seeds; nothing to shrink");
                return ExitCode::FAILURE;
            };
            println!("first failing seed: {} ({ran} seeds tried)", r.seed);
            r
        }
    };

    println!(
        "shrinking seed {} (bug={bug}, {}) on {} threads, budget {} runs\n",
        start.seed,
        start.violation.kind(),
        args.jobs,
        args.budget
    );
    let out = shrink::shrink(start.clone(), args.bug, args.jobs, args.budget, |what, r| {
        let s = &r.shape;
        println!(
            "  {what:<18} seed {:>5}  {} nodes {} clients {} keys  faults {:>5} end {:>5}  {:>6} events",
            r.seed, s.nodes, s.clients, s.keys, s.fault_until, s.end, r.events
        );
    });
    let secs = began.elapsed().as_secs_f64();
    let best = &out.best;

    let at = |r: &shrink::Repro| r.violation.at().map_or("end".to_string(), |t| format!("{t} ms"));
    let rows: [(&str, String, String); 10] = [
        ("seed", start.seed.to_string(), best.seed.to_string()),
        ("nodes", start.shape.nodes.to_string(), best.shape.nodes.to_string()),
        ("clients", start.shape.clients.to_string(), best.shape.clients.to_string()),
        ("keys", start.shape.keys.to_string(), best.shape.keys.to_string()),
        ("fault_until", format!("{} ms", start.shape.fault_until), format!("{} ms", best.shape.fault_until)),
        ("end", format!("{} ms", start.shape.end), format!("{} ms", best.shape.end)),
        ("messages", start.messages.to_string(), best.messages.to_string()),
        ("events", start.events.to_string(), best.events.to_string()),
        ("violation at", at(&start), at(best)),
        ("violation", start.violation.kind().to_string(), best.violation.kind().to_string()),
    ];
    println!("\n{:<14} {:>16} {:>16}", "", "before", "after");
    for (name, before, after) in &rows {
        println!("{name:<14} {before:>16} {after:>16}");
    }
    println!("\n{} simulator runs in {secs:.2}s", out.runs);
    println!("minimal: {}", best.violation.describe());
    /*
     * "stop at violation" can leave a short recovery phase when the violation
     * came after faults stopped, and replay rejects that shape. `end` only
     * cuts the run off, so a later end replays the same run up to the same
     * violation, which still stops it.
     */
    let mut shown = best.shape;
    if recovery_too_short(&shown) && best.violation.at().is_some_and(|t| t < shown.end) {
        shown.end = shown.fault_until + MIN_RECOVERY;
    }
    println!("replay: musyawarah replay --seed {} --bug {bug} {}", best.seed, shown.flags());

    if let Some(path) = &args.trace {
        let mut cfg = best.shape.config(best.seed, args.bug);
        cfg.record_trace = true;
        match sim::run(&cfg).trace_json {
            Some(json) if write_trace(path, &json) => {}
            _ => return ExitCode::FAILURE,
        }
    }
    ExitCode::SUCCESS
}

fn explore_cmd(args: &Args) -> ExitCode {
    let cfg =
        ExploreConfig { nodes: args.explore_nodes.unwrap_or(args.bound.nodes), bugs: args.bug, ..args.bound.clone() };
    println!(
        "every schedule of {} nodes up to {} steps, at most {} crashes, {} drops and {} client writes; batches of {}; bug={}",
        cfg.nodes,
        cfg.depth,
        cfg.max_crashes,
        cfg.max_drops,
        cfg.max_proposals,
        cfg.max_batch,
        cfg.bugs.name()
    );
    let began = Instant::now();
    let r = explore::explore(&cfg);
    let secs = began.elapsed().as_secs_f64();
    println!(
        "  {} states, {} transitions, deepest {}, {:.2}s ({:.0} states/s)",
        r.states,
        r.transitions,
        r.max_depth_reached,
        secs,
        r.states as f64 / secs.max(1e-9)
    );
    match r.violation {
        None => {
            println!("  ok: no violation, {}", if r.exhausted { "bound exhausted" } else { "bound NOT exhausted" });
            ExitCode::SUCCESS
        }
        Some((what, trace)) => {
            println!("  VIOLATION after {} steps: {what}", trace.len());
            for step in trace {
                println!("  {step}");
            }
            ExitCode::FAILURE
        }
    }
}
