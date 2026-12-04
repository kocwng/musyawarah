# Musyawarah

[![ci](https://github.com/kocwng/musyawarah/actions/workflows/ci.yml/badge.svg)](https://github.com/kocwng/musyawarah/actions/workflows/ci.yml)

Raft written from scratch in Rust, and a deterministic simulator that spends all its time trying to break it. Every failure it finds is a seed number, and that seed replays exactly, in a terminal or in a browser.

Musyawarah is how an Indonesian village meeting decides things. People keep deliberating until everyone agrees, and that agreement is called mufakat. Five Raft nodes have the same job, with crashes and a lossy network in the way.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/replay-dark.png">
  <img alt="The replay page with five nodes, messages in flight and a timeline, stopped at a stale read" src="docs/replay.png">
</picture>

The screenshot is [stale-read, seed 36](https://kocwng.github.io/musyawarah/#seed=36&bug=stale-read&t=6673), frozen at 6,673 ms. A partition has cut node 1 off together with node 5, and node 1 still believes it leads term 8, although node 2 has led term 9 since 6,004 ms. At 6,668 ms node 1 answers client 1's read of k1 with 3000064. Client 3's `put k1 = 3000068` had already finished at 6,103 ms, before the read began at 6,254 ms. <!-- measured: ./target/release/musyawarah replay --seed 36 --bug stale-read --trace, 2026-12-04 13:25 -->

The replay page at [kocwng.github.io/musyawarah](https://kocwng.github.io/musyawarah/) runs the real simulator compiled to WebAssembly. Each link below opens the first seed that catches one of the planted bugs, and playback stops at the violation.

<!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4, 2026-12-04 13:18; each seed confirmed with replay --seed N --bug NAME -->
- [forget-vote, seed 5](https://kocwng.github.io/musyawarah/#seed=5&bug=forget-vote)
- [skip-log-check, seed 1](https://kocwng.github.io/musyawarah/#seed=1&bug=skip-log-check)
- [commit-old-term, seed 0](https://kocwng.github.io/musyawarah/#seed=0&bug=commit-old-term)
- [trust-leader-commit, seed 0](https://kocwng.github.io/musyawarah/#seed=0&bug=trust-leader-commit)
- [stale-read, seed 7](https://kocwng.github.io/musyawarah/#seed=7&bug=stale-read)

## Why I built this

Raft fits on one page of the paper. A first version elects leaders, replicates logs and passes every test I think to write. Whether it is correct is a different question.

Each rule in Figure 2 guards against an interleaving where a crash, a late message and an election land within a few milliseconds of each other. A unit test only checks the scenario I already imagined. A test on real machines explores whatever the scheduler happens to do, and when it fails I cannot get the same failure twice.

So I borrowed the approach of FoundationDB and TigerBeetle. The whole cluster runs in one thread on a virtual clock, and every random decision comes from one seeded generator. Message delays, drops, duplicates, partitions, crashes, election timeouts and client requests all follow from the seed. One seed is one universe. When it breaks an invariant, the bug report is a number.

The Raft node uses only the standard library, with no crates anywhere in the workspace. It does no IO and reads no clock, so the simulator drives the actual node, not a model of it.

## What the simulator catches

A checker that never fails might simply be broken. To prove mine can fail, the node has switches for five classic Raft mistakes. `musyawarah hunt` turns each one on, runs seeds 0, 1, 2 and upward, and stops at the first seed that breaks an invariant. All five turn up within the first eight seeds, and the whole hunt takes about 10 ms.

<!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4 and rates --seeds 10000 --jobs 4, 2026-12-04 13:18, Apple M2 (8 cores) with other work running, load average about 4 -->

| bug | what it breaks | first failing seed | failing seeds per 10,000 | caught as |
|---|---|---:|---:|---|
| `forget-vote` | `voted_for` is not persisted, so a restarted node can vote twice in one term (§5.2) | 5 | 269 | `two-leaders` |
| `skip-log-check` | votes are granted without the "log at least as up to date" check (§5.4.1) | 1 | 7,536 | `lost-commit` |
| `commit-old-term` | a leader commits an older-term entry by counting replicas, the Figure 8 bug (§5.4.2) | 0 | 2,395 | `old-term-commit` |
| `trust-leader-commit` | a follower commits past the entries the current AppendEntries actually checked | 0 | 1,080 | `diverged` |
| `stale-read` | a node that believes it leads answers a Get from local state without confirming leadership (§8) | 7 | 1,991 | `not-linearizable` |

The failing-seeds column is a rough measure of how narrow a bug's window is. A forgotten vote only matters if a node crashes right after voting and a second candidate of the same term reaches it after the restart. Uniform random faults almost never line that up, so about half the seeds also fail on purpose at fragile moments, the way FoundationDB's buggify does. Even so, only 269 of 10,000 seeds catch it. `commit-old-term` used to be far rarer, about 5 seeds in 10,000, because the simulator could only see it through the damage it does, a committed entry that a later leader loses. That needs a far-behind follower, uncommitted old-term entries and a competing newer log all at once. Now a check watches the Figure 8 rule itself, and about one seed in four breaks it. [docs/bugs.md](docs/bugs.md) walks through each bug by hand, and [docs/article.md](docs/article.md) tells the story of the hunt.

The failing-seeds column also says how much a clean sweep proves. The rarest of the five is now `forget-vote`, at 2.69% of seeds. A clean sweep of 10,000 seeds, the size CI runs on every push, would miss a bug that common with probability (1 - 0.0269)^10000, about 4 × 10^-119. So the planted bugs are not what the long sweeps are for. Turned around, a clean run of N seeds means that any bug the fault model can reach fails fewer than about 3 seeds in N, at 95% confidence. That is 3 in 10,000 for CI and 3 in a million for the nightly's five-node shards. `musyawarah rates` prints the rate and the miss odds for every bug.

An outside review of the simulator found two blind spots. It only noticed a lost committed entry once some node applied something different at that index, and it never checked that each node applies entries in order, without gaps or repeats. I added both checks, `lost-commit` and `apply-order`. Mutation testing, further down, found more. The simulator never looked at the Figure 8 rule directly, never ran a cluster of any size but five, and its liveness check passed as soon as one client operation completed. Each of those is now a check or a sweep shape.

Five nodes is the default and the shape the replay page loads, but some bugs cannot show there. A one-node cluster has to elect itself with no votes from anyone. Four is the smallest size where a quorum rule that counts half the cluster as a majority elects two leaders, and with that mistake planted 64% of four-node seeds fail. Three is the smallest real majority. `sweep`, `hunt` and `rates` take `--nodes`, `make sweep-shapes` runs 1, 3, 4 and 5 in turn, and CI sweeps 10,000 seeds at each of those sizes on every push. The rates shift with the shape. `commit-old-term` fails on 26.52% of three-node seeds and 35.06% of four-node seeds. <!-- measured: ./target/release/musyawarah rates --seeds 10000 --jobs 4 --nodes 3 and --nodes 4, 2026-12-04 13:16 -->

With every switch off, correct Raft went through 300,000 seeds at each of 1, 3, 4 and 5 nodes with no violation. <!-- measured: ./target/release/musyawarah sweep --seeds 300000 --jobs 4 --nodes N for N in 1 3 4 5, 2026-12-04 --> A sweep of 20,000 seeds in the default shape simulates 400,909 crashes, 38,024 partitions, 203,811 elected leaders and about 7.4 million completed client operations. It took 2.9 seconds, or 6,900 seeds/s and 55 million simulated events/s, on 4 threads of an M2 that had other work running (load average 4 to 7 on 8 cores), so a quiet machine should do a little better. One thread manages about 1,850 seeds/s. <!-- measured: ./target/release/musyawarah sweep --seeds 20000 --jobs 4, 2026-12-04 13:16, 2.89 s, 6,917 seeds/s, 55.1M events/s; --jobs 1, 1,847 seeds/s -->

A nightly workflow sweeps a fresh block of seeds in five shards of 500,000, two in the default five-node shape and one each at 4, 3 and 1 nodes, and runs the exhaustive explorer. If anything fails, it opens an issue, or comments on the open one, with the failing seed, a shrunk reproduction when shrink finds one, and a trace. <!-- from .github/workflows/nightly.yml and scripts/nightly.sh: 5 shards x 500,000 seeds at 5, 5, 4, 3 and 1 nodes -->

## A minimal reproduction

The first failing seed is usually a long, noisy run. `musyawarah shrink` walks it downhill the way a property-testing library shrinks a counterexample. It tries fewer nodes, clients and keys, a shorter fault phase and an earlier end, and keeps a step only if the run still fails the same way. The final case is replayed once with the bug switched off and must come out clean, so the bug is what makes it fail.

Here is `forget-vote`, starting from seed 5.

<!-- measured: ./target/release/musyawarah shrink --bug forget-vote --jobs 4, 2026-12-04 13:19 -->

```
$ musyawarah shrink --bug forget-vote
first failing seed: 5 (6 seeds tried)
...
                         before            after
seed                          5             1482
nodes                         5                3
clients                       3                0
keys                          3                1
fault_until            10000 ms           209 ms
end                    13000 ms           209 ms
messages                   1840                7
events                     2388                9
violation at            7616 ms           208 ms
violation           two-leaders      two-leaders

29492 simulator runs in 0.07s
minimal: two leaders in term 1: node 1 and node 3 (t=208 ms)
replay: musyawarah replay --seed 1482 --bug forget-vote --nodes 3 --clients 0 --keys 1 --fault-until 209 --end 209
```

Seven messages and no clients are enough. <!-- measured: ./target/release/musyawarah replay --seed 1482 --bug forget-vote --nodes 3 --clients 0 --keys 1 --fault-until 209 --end 209 --trace fv.json, 2026-12-04 13:19 --> Nodes 1 and 3 both run for term 1, and node 3's vote request to node 2 is slow. Node 2 votes for node 1 at 168 ms and crashes in the same millisecond. Node 1 wins at 170 ms and crashes right away too, which does not matter, because election safety is about terms, not about two leaders being up at once. Node 2 restarts at 197 ms with term 1 on disk and no record of its vote. Node 3's request arrives two milliseconds later, node 2 grants it, and at 208 ms node 3 is the second leader of term 1.

Shrunk runs use a non-default shape, so they replay in the CLI. The browser page runs the default five-node shape.

## How it works

```
                          seed
                           |
                   +-------v--------+   handle_message, handle_timer, propose
   3 clients ----> |   simulator    | --------------------------------------> +-----------+
   (retries,       | virtual clock  |                                         | Raft node | x5
    session dedup) | event queue    | <-------------------------------------- | no IO,    |
                   | network, faults|        Vec<Output>: Send, Apply         | no clock  |
                   +-------+--------+                                         +-----------+
                           |
          after every step | leaders per term, entry applied at each index, commit moves
            after the run  | client history, the quiet tail
                   +-------v--------+
                   |    checkers    |  election safety, state machine safety,
                   |                |  leader completeness, apply order,
                   |                |  the Figure 8 commit rule,
                   |                |  linearizability, liveness
                   +----------------+
```

A node is a pure state machine. Time and messages come in as arguments, and messages to send and entries to apply come out as return values. A crash is the simulator dropping the struct and later building a new one from what `persistent()` returned, which is the term, the vote and the log. The commit index, the role and the node's key-value store are gone.

The simulator pops events from one queue ordered by virtual time and insertion order. Each seed first draws how hostile its world is, from calm to brutal. Messages are delayed, reordered, dropped and duplicated. Partitions split off a minority, and some cut off the current leader on purpose. Nodes crash right after voting or mid-replication, and some come back within a few milliseconds. Each seed also picks how many entries fit in one AppendEntries, since small batches are where `commit-old-term` shows. After the faults stop, some seeds keep a minority of followers crashed or cut off until the end, and others crash the leader once more just as the clients go quiet.

Three clients send gets and puts, follow leader hints and retry on timeout. Every command carries `(client, seq)`, so a retry that lands in the log twice runs once. Without that, retries alone break linearizability on a correct cluster.

A run can fail in nine ways. Election safety allows one leader per term, ever (`two-leaders`). State machine safety requires every node to apply the same entry at each index, restarted nodes included (`diverged`). Leader completeness requires every new leader to hold every entry already applied in an earlier term (`lost-commit`). Apply order requires each node to apply 1, 2, 3 and so on, with no gap and no repeat (`apply-order`). The Figure 8 rule says a leader may only move its commit index onto an entry of its own term (`old-term-commit`). Linearizability is checked on the client history with the Wing and Gong search and Lowe's memoization, in the shape Porcupine uses, split per key (`not-linearizable`).

The last three are about liveness. Faults stop at 10 seconds of virtual time, and the cluster gets one second to settle. Every client operation invoked after that must complete (`stuck-op`). Clients stop sending new operations 1.5 seconds before the end, and in that quiet tail the leader must commit everything it held 300 ms before the end, while every node it can reach catches up or is still climbing (`commit-lag`). The older and weaker check still runs as well, and asks only for a leader and at least one completed operation after the faults (`no-progress`). The strict checks need a recovery phase of at least 3 seconds, which the default shape has.

Determinism is a rule of the core crate. It has no `HashMap`, no threads and no `Instant::now()`, and all randomness comes from one SplitMix64 forked into independent streams. `clippy.toml` enforces the rule, so `HashMap`, `HashSet`, `Instant`, `SystemTime` or `thread::spawn` in the simulator fails the lint in CI. CI builds the core for `wasm32-unknown-unknown` and checks that the same seed gives a byte-identical JSON trace natively and in WebAssembly. The first time I compared the two, an `as usize` cast was truncating random numbers on wasm32, and the browser crashed a different node than the CLI did for the same seed. Today the check compares 450 traces and 6 sweeps of 300 seeds, and they all agree. The module is 165.6 KB, or 60.4 KB gzipped, without wasm-opt. <!-- measured: make determinism and make wasm (no wasm-opt installed), 2026-12-04 13:16 -->

Random seeds sample schedules. `musyawarah explore` enumerates them instead, for a cluster small enough to finish. At its default bound it checks every schedule of 3 nodes up to 9 steps, with at most one crash and one client write. Correct Raft passes all 2,951,870 distinct states in about 6 seconds. The explorer finds `skip-log-check` and `forget-vote` within that bound and prints the 9 numbered steps that lead there. `commit-old-term` and `trust-leader-commit` need longer schedules than the bound allows, which is what the random search is for. `stale-read` lives in the simulator's client-facing server layer, which the explorer does not model. <!-- measured: ./target/release/musyawarah explore, 5.86 s, 2026-12-04 13:16; explore --bug NAME for each bug, 2026-12-04 13:21 -->

The whole thing is about 5,300 lines of Rust outside test modules. The Raft node is 719 of them. The simulator that tries to break it is 1,839. <!-- measured: per file, lines before the first #[cfg(test)] in core/src, cli/src and wasm/src, 2026-12-04 13:21 -->

[docs/design.md](docs/design.md) covers all of this in depth. [docs/trace-format.md](docs/trace-format.md) describes the JSON the replay page reads. [docs/mutation.md](docs/mutation.md) measures the harness itself. I broke `raft.rs` 67 times, and the first round caught 47 of the 52 mutants that change behavior. The ones it missed pointed at what the harness lacked: cluster sizes other than five, the Figure 8 rule as a check, a liveness check stricter than one completed operation, a minority held down while the cluster recovers, and a few scripted tests. With those added, all 52 are caught. The 9 mutants that still survive are ones I had classified as equivalent, defensive guards that correct code never trips and retry choices that only change how many messages a run sends.

## Run it yourself

You need stable Rust. The replay page also needs the `wasm32-unknown-unknown` target, and the determinism check needs Node.

```sh
make test                         # 112 unit and scenario tests
make sweep SEEDS=100000           # correct Raft, many seeds
make sweep BUG=forget-vote        # the same with one bug switched on
make sweep NODES=4                # another cluster size
make sweep-shapes                 # 1, 3, 4 and 5 nodes in turn
make hunt                         # fails unless every bug is caught within SEEDS seeds
make rates                        # how often each bug fails, and the odds a sweep misses it
make wasm && make serve           # replay page on http://localhost:3390
make determinism                  # native and wasm traces, byte for byte
make ci                           # what CI runs
```

<!-- measured: cargo test --release --workspace, 112 passed and 1 ignored, 2026-12-04 13:16 -->

The CLI lives at `target/release/musyawarah` after `make cli`.

```
musyawarah sweep  [--start S] [--seeds N] [--bug NAME] [--jobs J] [SHAPE]
musyawarah replay --seed S [--bug NAME] [--trace FILE] [SHAPE]
musyawarah hunt   [--seeds N] [--jobs J] [SHAPE]
musyawarah rates  [--start S] [--seeds N] [--jobs J] [SHAPE]
musyawarah shrink [--bug NAME] [--seed S] [--budget N] [--jobs J] [--trace FILE] [SHAPE]
musyawarah explore [--bug NAME] [--nodes N] [--depth D] [--crashes C] [--drops X] [--proposals P] [--batch B]

SHAPE: [--nodes N] [--clients C] [--keys K] [--fault-until MS] [--end MS]
bugs:  none, forget-vote, skip-log-check, commit-old-term, trust-leader-commit, stale-read
```

`replay` exits non-zero when the seed hits a violation, and `--trace` writes the JSON the replay page draws. `shrink --bug none` shrinks a failure of the real implementation, which is what the nightly job does with anything it finds. With clients, the recovery phase between `--fault-until` and `--end` has to be zero or at least 1,000 ms. Anything shorter would fail the liveness check on a correct cluster just for lack of time, so the CLI refuses it. From 3,000 ms up, the run also gets the strict liveness checks, `stuck-op` and `commit-lag`.

## What it does not do

There are no snapshots and no log compaction, so `InstallSnapshot` does not exist and logs grow for the whole run. Membership is fixed for a run, with no configuration changes. There is no Pre-Vote or CheckQuorum, so an isolated node keeps raising its term and disrupts the cluster when it returns.

The disk is perfect. A crashed node keeps exactly what `persistent()` returned at that instant, so fsync ordering, torn writes and corruption are not simulated. Clocks never drift. Faults are crash faults only, with no Byzantine behaviour. The node has never talked over a real socket, because the repo has no network transport.

The biggest limit is that the simulator only finds failures its fault model can produce. A clean sweep means no failure in the worlds I know how to build. [docs/design.md](docs/design.md) lists what is not modeled.

## Layout

```
core/src/raft.rs        one Raft node as a pure state machine
core/src/sim.rs         virtual cluster, network, fault plan, clients, safety and liveness checks
core/src/linearize.rs   linearizability checker for the client history
core/src/explore.rs     bounded exhaustive explorer
core/src/rng.rs         SplitMix64, the only source of randomness
core/src/trace.rs       JSON trace for the replay page
core/src/types.rs       messages, log entries, bug switches, history records
core/tests/             scenario tests (Figure 8, double votes, stale candidates) and chaos runs
cli/src/main.rs         sweep, replay, hunt, rates, explore
cli/src/shrink.rs       shrinking a failing seed to a minimal run
wasm/src/lib.rs         raw extern "C" exports for the browser, no wasm-bindgen
web/                    replay page, plain JavaScript
scripts/                native vs wasm determinism check, nightly runner
docs/                   design, bugs, article, trace format, mutation testing
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
