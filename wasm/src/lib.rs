/*
 * WebAssembly entry points for the browser replay. Raw exports, no
 * wasm-bindgen: the page calls a function, gets back a byte length, and reads
 * UTF-8 JSON from linear memory at `out_ptr()`. The buffer lives until the
 * next call. The browser is single-threaded, so a static is enough.
 *
 * Bug index: 0 = none, then Bugs::NAMES in order (1 = forget-vote,
 * 2 = skip-log-check, 3 = commit-old-term, 4 = trust-leader-commit,
 * 5 = stale-read). The page and scripts/check-determinism.mjs mirror it.
 */

use std::cell::RefCell;

use musyawarah::sim::{self, SimConfig};
use musyawarah::Bugs;

thread_local! {
    static OUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn bugs_from_index(bug: u32) -> Bugs {
    match bug {
        0 => Bugs::none(),
        n => Bugs::NAMES.get(n as usize - 1).and_then(|name| Bugs::from_name(name)).unwrap_or_default(),
    }
}

fn publish(json: String) -> u32 {
    OUT.with(|out| {
        let mut out = out.borrow_mut();
        *out = json.into_bytes();
        out.len() as u32
    })
}

#[no_mangle]
pub extern "C" fn out_ptr() -> u32 {
    OUT.with(|out| out.borrow().as_ptr() as u32)
}

/// Run one seed with the trace on; returns the length of the trace JSON.
/// Kept for seeds below 2^32 (scripts/check-determinism.mjs calls it);
/// the page uses `run64`.
#[no_mangle]
pub extern "C" fn run(seed: u32, bug: u32) -> u32 {
    run_seed(seed.into(), bug)
}

/// `run` for any u64 seed, passed as two u32 halves: wasm32 exports take
/// i32 cleanly from JS numbers, while an i64 parameter would need a BigInt.
#[no_mangle]
pub extern "C" fn run64(seed_lo: u32, seed_hi: u32, bug: u32) -> u32 {
    run_seed(join(seed_lo, seed_hi), bug)
}

/// Run `count` seeds without trace; returns the length of a JSON summary:
/// {"checked":N,"failed":F,"first":{"seed":S,"kind":"...","text":"..."}|null}
#[no_mangle]
pub extern "C" fn sweep(start: u32, count: u32, bug: u32) -> u32 {
    sweep_seeds(start.into(), count, bug)
}

/// `sweep` from any u64 start, passed as two u32 halves.
#[no_mangle]
pub extern "C" fn sweep64(start_lo: u32, start_hi: u32, count: u32, bug: u32) -> u32 {
    sweep_seeds(join(start_lo, start_hi), count, bug)
}

fn join(lo: u32, hi: u32) -> u64 {
    u64::from(hi) << 32 | u64::from(lo)
}

fn run_seed(seed: u64, bug: u32) -> u32 {
    let mut cfg = SimConfig::new(seed, bugs_from_index(bug));
    cfg.record_trace = true;
    let result = sim::run(&cfg);
    publish(result.trace_json.unwrap_or_else(|| "{}".to_string()))
}

/// Seeds past u64::MAX are not run; `checked` says how many were.
fn sweep_seeds(start: u64, count: u32, bug: u32) -> u32 {
    let bugs = bugs_from_index(bug);
    let end = start.saturating_add(count.into());
    let mut failed = 0u32;
    let mut first = String::from("null");
    for seed in start..end {
        if let Some(v) = sim::run(&SimConfig::new(seed, bugs)).violation {
            if failed == 0 {
                first =
                    format!("{{\"seed\":{seed},\"kind\":\"{}\",\"text\":{}}}", v.kind(), json_string(&v.describe()));
            }
            failed += 1;
        }
    }
    publish(format!("{{\"checked\":{},\"failed\":{failed},\"first\":{first}}}", end - start))
}

fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
