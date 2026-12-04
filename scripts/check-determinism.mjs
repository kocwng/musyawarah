#!/usr/bin/env node
/*
 * One seed, one universe: the same seed must give byte-identical traces from
 * the native CLI and from the wasm build the browser loads.
 *
 * Loads web/musyawarah.wasm (built by `make wasm`), calls run(seed, bug) for
 * a set of seeds, and compares the JSON byte for byte with
 * `musyawarah replay --seed S --bug NAME --trace FILE`. The CLI is spawned
 * once per seed through a small pool of child processes, so nothing in cli/
 * needs to change. Then it compares sweep(start, count, bug) summaries with
 * `musyawarah sweep` (failed count and first failing seed).
 *
 *   node scripts/check-determinism.mjs [--cli PATH] [--wasm PATH]
 *
 * The README's hunt seeds (README_SEEDS below) are always traced as well, on
 * top of the ranges, so they stay covered whatever the knobs are set to.
 *
 * Environment knobs (all optional):
 *   TRACE_SEEDS_NONE   seeds 0..N traced with bug none        (default 200)
 *   TRACE_SEEDS_BUG    seeds 0..N traced with each known bug  (default 50)
 *   SWEEP_SEEDS        seeds 0..N swept per bug, both sides   (default 300)
 *   JOBS               concurrent CLI processes               (default min(cpus, 4))
 *
 * Exits 1 on the first mismatch, printing seed, bug, the first differing
 * byte offset and ~80 bytes of context from each side.
 */

import { execFile } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// Index matches wasm/src/lib.rs: 0 = none, then Bugs::NAMES in order.
const BUGS = ["none", "forget-vote", "skip-log-check", "commit-old-term", "trust-leader-commit", "stale-read"];

// First failing seed per bug in the README's hunt table. Only traced here (no
// expected verdict): the seeds can move when the simulator's checks change.
const README_SEEDS = [
  { seed: 87, bug: "forget-vote" },
  { seed: 0, bug: "skip-log-check" },
  { seed: 647, bug: "commit-old-term" },
  { seed: 4, bug: "trust-leader-commit" },
  { seed: 4, bug: "stale-read" },
];

function arg(name, fallback) {
  const i = process.argv.indexOf(name);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
}

function envInt(name, fallback) {
  const v = Number.parseInt(process.env[name] ?? "", 10);
  return Number.isFinite(v) && v >= 0 ? v : fallback;
}

const targetDir = process.env.CARGO_TARGET_DIR || path.join(root, "target");
const cliPath = path.resolve(arg("--cli", path.join(targetDir, "release", "musyawarah")));
const wasmPath = path.resolve(arg("--wasm", path.join(root, "web", "musyawarah.wasm")));
const traceNone = envInt("TRACE_SEEDS_NONE", 200);
const traceBug = envInt("TRACE_SEEDS_BUG", 50);
const sweepSeeds = envInt("SWEEP_SEEDS", 300);
const jobs = Math.max(1, envInt("JOBS", Math.min(os.availableParallelism?.() ?? os.cpus().length, 4)));

const NATIVE_ARCH = { arm64: "aarch64", x64: "x86_64", ia32: "x86", riscv64: "riscv64" }[process.arch] ?? process.arch;

function die(msg) {
  console.error(`determinism: ${msg}`);
  process.exit(1);
}

for (const [what, p, hint] of [
  ["CLI", cliPath, "make cli"],
  ["wasm", wasmPath, "make wasm"],
]) {
  if (!fs.existsSync(p)) die(`${what} not found at ${p} (run \`${hint}\` first)`);
}

// ---- wasm side ------------------------------------------------------------

const { instance } = await WebAssembly.instantiate(fs.readFileSync(wasmPath), {});
const wasm = instance.exports;

// Copy out of linear memory: the buffer is reused by the next call, and a
// memory.grow detaches old views, so always build a fresh view after the call.
function wasmBytes(len) {
  return Buffer.from(new Uint8Array(wasm.memory.buffer, wasm.out_ptr(), len));
}

const wasmTrace = (seed, bug) => wasmBytes(wasm.run(seed, bug));
const wasmSweep = (start, count, bug) => JSON.parse(wasmBytes(wasm.sweep(start, count, bug)).toString("utf8"));

// ---- native side ----------------------------------------------------------

function runCli(args) {
  return new Promise((resolve, reject) => {
    execFile(cliPath, args, { maxBuffer: 64 << 20 }, (err, stdout, stderr) => {
      // replay and sweep exit 1 when a seed hits a violation; that is data here.
      // Anything else (usage error 2, signal, spawn failure) is a real failure.
      if (err && !(typeof err.code === "number" && err.code === 1)) {
        reject(new Error(`${path.basename(cliPath)} ${args.join(" ")} failed: ${err.message}\n${stderr}`));
      } else {
        resolve(stdout);
      }
    });
  });
}

async function nativeTrace(tmp, seed, bugName) {
  const file = path.join(tmp, `${bugName}-${seed}.json`);
  await runCli(["replay", "--seed", String(seed), "--bug", bugName, "--trace", file]);
  const bytes = fs.readFileSync(file);
  fs.rmSync(file);
  return bytes;
}

// Parses the human output of `musyawarah sweep` (cli/src/main.rs sweep_cmd).
function parseNativeSweep(stdout) {
  const checked = Number(/^(\d+) seeds in /m.exec(stdout)?.[1]);
  if (/^no violations$/m.test(stdout)) return { checked, failed: 0, firstSeed: null, firstText: null };
  const failed = Number(/^(\d+) failing seeds$/m.exec(stdout)?.[1]);
  const first = /^first: seed (\d+): (.*)$/m.exec(stdout);
  if (!Number.isFinite(checked) || !Number.isFinite(failed) || !first) {
    throw new Error(`cannot parse sweep output:\n${stdout}`);
  }
  return { checked, failed, firstSeed: Number(first[1]), firstText: first[2] };
}

// ---- comparison -----------------------------------------------------------

function firstDiff(a, b) {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) if (a[i] !== b[i]) return i;
  return a.length === b.length ? -1 : n;
}

function context(buf, at) {
  const from = Math.max(0, at - 40);
  const text = buf.subarray(from, Math.min(buf.length, at + 40)).toString("utf8");
  return `${from > 0 ? "..." : ""}${JSON.stringify(text)}`;
}

const cliShown = path.relative(root, cliPath).startsWith("..") ? cliPath : path.relative(root, cliPath);

function traceMismatch(seed, bugName, native, web) {
  const at = firstDiff(native, web);
  return new Error(
    [
      `MISMATCH seed ${seed}, bug=${bugName}`,
      `  native ${native.length} bytes, wasm ${web.length} bytes, first difference at byte ${at}`,
      `  native: ${context(native, at)}`,
      `  wasm:   ${context(web, at)}`,
      `  replay: ${cliShown} replay --seed ${seed} --bug ${bugName} --trace FILE`,
    ].join("\n"),
  );
}

/*
 * Runs `task` over `items` with at most `limit` in flight. After the first
 * error no new items start; in-flight ones are awaited so nothing still
 * writes into the temp dir when it is removed. Rethrows the first error.
 */
async function pool(items, limit, task) {
  let next = 0;
  let failure = null;
  const worker = async () => {
    while (!failure && next < items.length) {
      try {
        await task(items[next++]);
      } catch (e) {
        failure ??= e;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  if (failure) throw failure;
}

const began = performance.now();
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "musyawarah-determinism-"));
let traces = 0;

try {
  const cases = [];
  for (let bug = 0; bug < BUGS.length; bug++) {
    const n = bug === 0 ? traceNone : traceBug;
    for (let seed = 0; seed < n; seed++) cases.push({ seed, bug });
  }
  for (const { seed, bug: name } of README_SEEDS) {
    const bug = BUGS.indexOf(name);
    if (bug < 0) throw new Error(`README_SEEDS names unknown bug ${name}`);
    if (!cases.some((c) => c.seed === seed && c.bug === bug)) cases.push({ seed, bug });
  }

  // Native processes run in the pool; the wasm call for the same seed runs
  // on the main thread while other processes are still busy.
  await pool(cases, jobs, async ({ seed, bug }) => {
    const native = await nativeTrace(tmp, seed, BUGS[bug]);
    const web = wasmTrace(seed, bug);
    if (!native.equals(web)) throw traceMismatch(seed, BUGS[bug], native, web);
    traces++;
  });

  let sweeps = 0;
  if (sweepSeeds > 0) {
    for (let bug = 0; bug < BUGS.length; bug++) {
      const native = parseNativeSweep(
        await runCli(["sweep", "--start", "0", "--seeds", String(sweepSeeds), "--bug", BUGS[bug], "--jobs", String(jobs)]),
      );
      const web = wasmSweep(0, sweepSeeds, bug);
      const same =
        native.checked === web.checked &&
        native.failed === web.failed &&
        native.firstSeed === (web.first?.seed ?? null) &&
        native.firstText === (web.first?.text ?? null);
      if (!same) {
        throw new Error(
          `SWEEP MISMATCH seeds 0..${sweepSeeds}, bug=${BUGS[bug]}\n` +
            `  native: ${JSON.stringify(native)}\n` +
            `  wasm:   ${JSON.stringify(web)}`,
        );
      }
      sweeps++;
    }
  }

  const secs = ((performance.now() - began) / 1000).toFixed(1);
  const sweepNote = sweeps ? `, ${sweeps} sweeps of ${sweepSeeds} seeds agree` : "";
  console.log(`determinism: ${traces} traces identical${sweepNote} (native ${NATIVE_ARCH} vs wasm32) in ${secs}s`);
} catch (e) {
  console.error(`determinism: ${e.message}`);
  process.exitCode = 1;
} finally {
  fs.rmSync(tmp, { recursive: true, force: true });
}
