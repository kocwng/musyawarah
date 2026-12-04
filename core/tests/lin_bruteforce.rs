/*
 * Cross-checks linearize::check against the dumbest correct checker there
 * is: try every order of the operations. Histories are tiny (up to 8 ops on
 * one key, 2 clients, overlapping a lot), so brute force is instant, and
 * random ones hit the corners a hand-written test forgets: unknown puts that
 * may or may not have happened, reads of a value nobody wrote, reads that
 * only fit if a slow put lands late.
 */
use musyawarah::linearize;
use musyawarah::rng::Rng;
use musyawarah::*;

fn ret(r: &OpRecord) -> Option<Time> {
    match r.outcome {
        Outcome::Ok { at, .. } => Some(at),
        Outcome::Unknown => None,
    }
}

/*
 * Is there an order of the ops that respects real time (an op that returned
 * before another was invoked comes first) in which every completed Get reads
 * the latest Put before it? Unknown Puts may be left out or placed anywhere
 * after their invoke; unknown Gets say nothing and are ignored.
 */
fn linearizable_by_brute_force(history: &[OpRecord]) -> bool {
    let ops: Vec<&OpRecord> =
        history.iter().filter(|r| !(matches!(r.op, Op::Get { .. }) && r.outcome == Outcome::Unknown)).collect();
    let mut placed = vec![false; ops.len()];
    search(&ops, &mut placed, None)
}

fn search(ops: &[&OpRecord], placed: &mut [bool], value: Option<u64>) -> bool {
    // Done once every op that returned is placed; unknown ones may never happen.
    if ops.iter().zip(placed.iter()).all(|(r, &p)| p || ret(r).is_none()) {
        return true;
    }
    for x in 0..ops.len() {
        if placed[x] {
            continue;
        }
        let must_come_first =
            ops.iter().enumerate().any(|(y, r)| y != x && !placed[y] && ret(r).is_some_and(|t| t < ops[x].invoke));
        if must_come_first {
            continue;
        }
        let next = match (&ops[x].op, &ops[x].outcome) {
            (Op::Put { value, .. }, _) => Some(*value),
            (Op::Get { .. }, Outcome::Ok { read, .. }) if *read == value => value,
            (Op::Get { .. }, _) => continue,
        };
        placed[x] = true;
        let found = search(ops, placed, next);
        placed[x] = false;
        if found {
            return true;
        }
    }
    false
}

fn random_history(rng: &mut Rng) -> Vec<OpRecord> {
    let n = rng.range(1, 8);
    let mut history: Vec<OpRecord> = (0..n)
        .map(|i| {
            let client = rng.range(1, 2) as u32;
            let invoke = rng.range(0, 30);
            let at = invoke + rng.range(0, 15);
            let outcome = if rng.chance(0.25) { Outcome::Unknown } else { Outcome::Ok { at, read: None } };
            let op = if rng.chance(0.5) { Op::Put { key: 1, value: 100 + i } } else { Op::Get { key: 1 } };
            OpRecord { client, op, invoke, outcome }
        })
        .collect();
    // Reads see a written value, nothing, or now and then a value nobody wrote.
    let written: Vec<u64> =
        history.iter().filter_map(|r| if let Op::Put { value, .. } = r.op { Some(value) } else { None }).collect();
    for r in &mut history {
        if let (Op::Get { .. }, Outcome::Ok { read, .. }) = (&r.op, &mut r.outcome) {
            *read = if rng.chance(0.05) {
                Some(999)
            } else if written.is_empty() || rng.chance(0.3) {
                None
            } else {
                Some(*rng.pick(&written))
            };
        }
    }
    history
}

#[test]
fn checker_agrees_with_brute_force() {
    let (mut yes, mut no) = (0, 0);
    for seed in 0..20_000u64 {
        let history = random_history(&mut Rng::new(seed));
        let expected = linearizable_by_brute_force(&history);
        let got = linearize::check(&history).is_ok();
        assert_eq!(got, expected, "seed {seed}: checker says {got}, brute force {expected}\n{history:#?}");
        if expected {
            yes += 1;
        } else {
            no += 1;
        }
    }
    // Both verdicts must be well represented, or the comparison proves little.
    assert!(yes > 2_000 && no > 2_000, "{yes} linearizable, {no} not");
}
