<!--
  Every number below has a "measured" comment next to it with the command that produced it.
  "today's build" means the sources as of 11:31 on 2026-12-04 (raft.rs with vote resend,
  sim.rs with buggify, per-seed max_batch, the lost-commit and apply-order checks and the
  calendar event queue). Measured on an M2 laptop that was also running other builds and
  tests (load average 4.6 to 6.0 during the throughput runs), so treat throughput as a floor. Experiments marked "scratch" ran on a copy of the sources with an
  environment switch added; the repo itself was not changed for them.
-->

# I wrote Raft from scratch and built a simulator to break it

Musyawarah is an Indonesian word for deliberating as a group until everyone agrees. The agreement at the end has its own name, mufakat. A village meeting does not vote and move on. It keeps talking until the decision belongs to everyone.

Raft does something similar for computers. Five machines have to agree on one sequence of commands while some of them crash and the network loses messages. This post is about writing Raft in Rust with only the standard library, and about the deterministic simulator I built to find out whether it is correct. Most of what I learned came from the places where the simulator failed to find things.

The architecture is in [design.md](design.md), the five planted bugs in [bugs.md](bugs.md), and the trace format in [trace-format.md](trace-format.md). This post is the lab notebook around them.

## Consensus is easy to get almost right

The Raft paper fits the protocol into one figure. A first version is not much code, and it will elect leaders, replicate logs and pass every test I think to write. The trouble is in the rules I misread. Each line in Figure 2 protects against a sequence of events where a crash, a late message and an election line up within a few milliseconds. If I get a line slightly wrong, nothing happens on a normal day.

A unit test checks the scenario I already imagined. A test on real machines cannot give me the same failure twice. I wanted something that tries schedules I did not imagine and hands back every failure in a form I can rerun.

## One seed, one universe

The idea comes from FoundationDB and TigerBeetle. The whole cluster runs inside one thread on a virtual clock, and every random decision, from message delays to crashes to client requests, comes from one seeded generator. A run is a pure function of its seed, so a failure report is one number.

The generator is SplitMix64, a few dozen lines in `rng.rs`. At startup the simulator forks it into independent streams, so the network and the fault schedule do not steal numbers from each other.

```rust
let mut root = Rng::new(cfg.seed);
// Fork order is part of the determinism contract: don't reorder.
let mut fault_rng = root.fork();
let net_rng = root.fork();
let plan = FaultPlan::draw(&mut fault_rng);
```

Determinism also means banning a few things. The core crate never uses `HashMap` or `HashSet`, because Rust seeds their hasher per process. There are no threads, no `Instant::now()` and no file system, and events with the same timestamp leave the queue in the order they were scheduled.

The Raft node itself is a pure state machine with no socket and no clock. Time arrives as an argument, and every effect leaves as a returned `Send` or `Apply`. A crash is the simulator dropping the struct and later calling `Node::new` with whatever `persistent()` returned, which is the term, the vote and the log. The simulator therefore tests the code I would ship rather than a model of it.

## What "correct" means

The simulator checks four properties. Election safety allows at most one leader per term, ever. State machine safety says no two nodes apply different entries at the same index, restarted nodes included. Linearizability is checked after the run on the history of three clients doing gets and puts, with the Wing and Gong search plus Lowe's memoization, split per key. Liveness only asks that once faults stop at 10 seconds of virtual time, there is a leader and some client operation completes by 13 seconds. Two more checks came later, after a review showed me what these four missed.

A checker that never fails might be unable to fail. So the node has switches for classic Raft mistakes, and `musyawarah hunt` turns each one on and runs seeds 0, 1, 2 and upward until something breaks. There were four switches at first. `forget-vote` does not persist `voted_for`. `skip-log-check` grants votes without the "at least as up to date" check. `commit-old-term` lets a leader commit an old-term entry by counting replicas, which is the Figure 8 bug. `trust-leader-commit` lets a follower commit past what the current message verified. Each switch is one condition in the real code path.

```rust
pub fn persistent(&self) -> Persistent {
    Persistent {
        term: self.term,
        voted_for: if self.bugs.forget_vote { None } else { self.voted_for },
        log: self.log.clone(),
    }
}
```

The first hunt over ten thousand seeds caught two of the four. `skip-log-check` and `trust-leader-commit` fell within the first few seeds. `forget-vote` and `commit-old-term` survived all ten thousand. <!-- measured: musyawarah hunt --seeds 10000 --jobs 2, 2026-12-04, build before the buggify knobs were added to sim.rs --> The rest of this post is mostly about those two misses.

## The vote nobody asked for twice

The miss on `forget-vote` bothered me most, because it is the bug everyone warns you about. I expected it to be the first one caught.

The reason was in my own code and constants. To exploit a forgotten vote, a node has to grant a vote, crash, come back, and then receive a vote request from a second candidate in the same term. My Raft did not resend RequestVote within a term, so that second request had to be another candidate's first one, still in flight. A crashed node stayed down for at least 200 ms. No message was delayed by more than 150 ms. By the time the voter came back, the election it forgot about was over. The window existed on paper and my fault model never opened it.

The fix is what FoundationDB calls buggify. Uniform random faults almost never land in the few milliseconds where a protocol is fragile, so on some seeds the simulator now fails on purpose at those moments.

```rust
if voted && self.fault_rng.chance(self.plan.crash_after_vote) {
    Some(CrashPoint::AfterSend)
} else if replicated && self.fault_rng.chance(self.plan.crash_after_replicate) {
    Some(CrashPoint::MidSend)
} else {
    None
}
```

A node may crash right after it grants a vote, or while a leader ships new entries, and then only a prefix of that step's messages leaves. Some crashes are followed by a supervisor restart within 5 to 50 ms. Some vote requests sit in a slow queue for an extra 20 to 150 ms, so elections collide. Some partitions cut off the current leader instead of a random group. Each of these can happen in a real deployment, and buggify only makes them likely. Calm seeds stay calm, so the happy path is still covered.

On today's build the hunt catches `forget-vote` at seed 87, and a sweep breaks it on 560 of 20,000 seeds. <!-- measured: musyawarah hunt --seeds 10000 --jobs 4 and musyawarah sweep --seeds 20000 --jobs 4 --bug forget-vote, today's build --> To check that the knobs are what made the difference, I switched them off again in a scratch build of the same code. The same 20,000 seeds broke it on zero. <!-- measured: scratch copy with the buggify block in FaultPlan::draw skipped, musyawarah sweep --seeds 20000 --jobs 4 --bug forget-vote, today's build; correct Raft also 0 failures there --> Running more seeds would not have helped. Changing what a seed can do did.

## Seed 1482, shrunk to nine events

The first failing seed for `forget-vote` is a five-node run that breaks at 4,444 ms after 1,577 messages. The shrinker, which I describe further down, turned it into a three-node run with no clients, seven messages and nine simulator events. <!-- measured: musyawarah shrink --bug forget-vote --jobs 4 --trace fv.json, today's build: seed 87 -> seed 1482 --nodes 3 --clients 0 --keys 1 --fault-until 209 --end 209 --> These are the lines of its trace that matter.

```json
{"t":163,"k":"send","id":1,"from":1,"to":3,"type":"vote","label":"RV t1","deliver":269,"drop":false}
{"t":166,"k":"send","id":3,"from":3,"to":2,"type":"vote","label":"RV t1","deliver":199,"drop":false}
{"t":168,"k":"send","id":4,"from":2,"to":1,"type":"vote-resp","label":"ok","deliver":170,"drop":false}
{"t":168,"k":"crash","n":2}
{"t":170,"k":"role","n":1,"role":"leader","term":1}
{"t":170,"k":"crash","n":1}
{"t":197,"k":"restart","n":2}
{"t":199,"k":"send","id":6,"from":2,"to":3,"type":"vote-resp","label":"ok","deliver":208,"drop":false}
{"t":208,"k":"role","n":3,"role":"leader","term":1}
{"t":208,"k":"violation","kind":"two-leaders","text":"two leaders in term 1: node 1 and node 3 (t=208 ms)"}
```

At 163 ms node 1 times out and runs for term 1. Three milliseconds later node 3 does the same. Node 1's request to node 3 is slow, and node 3's request to node 2 will take 33 ms instead of a few.

At 168 node 2 grants its vote to node 1 and crashes in the same millisecond. At 170 node 1 has two votes of three, becomes leader of term 1, appends its no-op and crashes while shipping it. Its append to node 2 is dropped, because node 2 is down.

At 197 node 2 restarts, 29 ms after it crashed. Its disk says term 1. With the bug on, its disk does not say who it voted for. At 199 node 3's slow request finally arrives, and node 2 grants a second vote in term 1. At 208 node 3 becomes leader of term 1, and the run stops.

Node 1 is not even running at that moment. The check still fires, because election safety is about terms, not about two leaders overlapping in time. A crash after a vote, a crash mid-replication, a quick restart and a delayed vote request all fit inside 45 ms. I would not have written that test by hand.

## Figure 8 needed a different batch size

Buggify did nothing for `commit-old-term`. It survived ten thousand seeds with knobs that kill leaders in the middle of replication, which is exactly the choreography Figure 8 draws. <!-- measured: musyawarah hunt --seeds 10000 --jobs 2, 2026-12-04, 10:35 build with buggify -->

My first guess was the no-op. A new leader appends an empty entry of its own term at once, as §8 of the paper suggests, so counting replicas of an old entry usually counts the new one too. I removed the no-op in a scratch build and swept again. Zero failures in 10,000 seeds. <!-- measured: scratch copy of the 10:31 sources with the no-op skipped when commit_old_term is on, musyawarah sweep --seeds 10000 --jobs 2 --bug commit-old-term, 2026-12-04 --> So the no-op was not the whole story.

The rest of the story was the batch size. AppendEntries carried up to 64 entries, and a follower was almost never more than 64 entries behind. For the bug to matter, a follower has to acknowledge a prefix that stops before the leader's current-term entries, and with big batches that never happened.

Real systems cap batches by bytes, so with large entries a batch can be a single entry. That is a legitimate deployment shape, so the simulator now draws the batch size per seed.

```rust
plan.max_batch = *rng.pick(&[1, 2, 8, DEFAULT_MAX_BATCH, DEFAULT_MAX_BATCH, DEFAULT_MAX_BATCH]);
```

On today's build a 20,000-seed sweep catches `commit-old-term` on ten seeds. Five of them drew a batch of 1 and five a batch of 2. None drew 8 or 64. <!-- measured: musyawarah sweep --seeds 20000 --jobs 4 --bug commit-old-term, today's build; batch per seed printed from FaultPlan::draw in a scratch copy --> Forcing one batch size for every seed shows the shape more clearly. With batches of 1, 68 of 20,000 seeds fail. With 2, twelve fail. With 8, one fails. With 64, none do. <!-- measured: scratch copy with max_batch forced per run, musyawarah sweep --seeds 20000 --jobs 4 --bug commit-old-term for 1, 2, 8 and 64, today's build -->

I expected that the second half of my no-op experiment would hold up as well, and on today's build it does not. With the no-op removed and batches fixed at 64, eight of 20,000 seeds now fail. <!-- measured: scratch copy, no-op skipped under commit-old-term and max_batch forced to 64, musyawarah sweep --seeds 20000 --jobs 4 --bug commit-old-term, today's build --> Something changed between those builds, probably the vote resend or the stricter check I describe below, and I have not worked out exactly how it opens that path. I am leaving it here as an open question.

The lesson I did take away is about the search space. I had been thinking of it as the set of fault schedules. Configuration is part of it too. A knob I set once and forgot about hid a whole class of bug, and no number of seeds would have found it.

## The browser disagreed with the terminal

The core crate also compiles to `wasm32-unknown-unknown`, and a replay page runs the same simulator in the browser. Once it worked, I compared it against the native CLI on 80 runs, 40 seeds each with no bug and with `forget-vote`. The JSON traces differed on 68 of them. <!-- measured: scratch copy, node script comparing wasm run(seed, bug) output against musyawarah replay --trace for seeds 0..40, bugs none and forget-vote, 2026-12-04, build before the fix --> The cause was one line in the generator.

```rust
pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
    &items[self.next_u64() as usize % items.len()]
}
```

On a 64-bit machine `usize` holds the whole random number. On wasm32 it is 32 bits wide, so the cast threw away the top half before the modulo, and the browser crashed a different node than the terminal for the same seed. The fix reduces in `u64` first.

```rust
pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
    &items[(self.next_u64() % items.len() as u64) as usize]
}
```

Putting the old line back into a scratch copy of today's code makes 74 of the same 80 traces differ. The real build has none. <!-- measured: scratch copy with the old pick, cargo build for the CLI and wasm32, then a node script comparing traces for seeds 0..40 with bugs none and forget-vote; same script against target/release/musyawarah and web/musyawarah.wasm, today's build --> My design doc already said the core must not depend on the platform's word size. This line did, and only a side-by-side comparison showed it. Now `make determinism` runs in CI. It compares 452 traces byte for byte between the native build and the wasm build, plus a sweep of 300 seeds per bug on each side. <!-- measured: make determinism, today's build: "452 traces identical, 6 sweeps of 300 seeds agree (native aarch64 vs wasm32) in 5.5s" -->

## A fifth bug the invariants cannot see

The four original bugs all damage the log, so the linearizability checker never had to speak. I wanted a bug that only it could catch. The fifth switch, `stale-read`, lets a node that believes it leads answer a Get straight from its own state machine, without going through the log. It lives in the simulator's server layer, and `raft.rs` never sees the read.

```rust
if self.cfg.bugs.local_reads && self.leads(to) {
    if let Op::Get { key } = cmd.op {
        let read = self.slot(to).kv.read(key);
        self.send(Packet::Reply { from: to, client, seq, attempt, reply: Reply::Ok(read) });
        return;
    }
}
```

Section 8 of the paper allows a leader to skip the log for reads only under two conditions. It must know which entries are committed, and it must check that it has not been deposed. Checking the role covers neither.

I expected the deposed leader, and the hunt found it at seed 4. Node 2 led term 8 and was partitioned off alone at 6,917 ms. Node 3 won term 9 on the majority side. Node 2 never heard about it, still believed it led, and at 7,712 ms answered a get from its own stale state. The checker reported this. <!-- measured: musyawarah hunt --seeds 10000 --jobs 4 and musyawarah replay --seed 4 --bug stale-read --trace s4.json, today's build -->

```
history of key k2 is not linearizable: get k2 by c3 at [7683, 7720] returned 2000092,
but 2000092 was overwritten by put k2 = 1000089 (c1, done at 7657) before the get started
(2000092 was written by c2 at [6474, 6496])
```

No node applied a wrong entry and no term had two leaders. Only the client history showed the bug, which is what I wanted from it.

The second shape surprised me. Of the first 400 seeds, 101 fail, and in 48 of them the stale answer comes from a leader of the newest term, with no newer term anywhere in the cluster. <!-- measured: musyawarah replay --seed S --bug stale-read --trace for S in 0..400, a script classifying each failing get by whether any other node held a higher term when the answer was sent; 53 deposed, 48 newest-term leader; today's build --> A freshly elected leader is not deposed. It just does not yet know what is committed, because it has not committed an entry of its own term.

## Shrinking

The first failing seed is usually a long, noisy run. `musyawarah shrink` walks it downhill the way a property-testing library shrinks a counterexample. It tries fewer nodes, clients and keys, a shorter fault phase and an earlier end, each with a range of seeds, and keeps a step only if the run still fails the same way. The final case must pass with the bug switched off, so the bug is what makes it fail.

For `stale-read` it starts at seed 4 with 5 nodes, 3 clients, 6,093 messages and 9,701 events. It ends at seed 46 with 3 nodes, 1 client, 1 key, 536 messages and 951 events. That took its full budget of 50,000 simulator runs, in 0.92 seconds. For `forget-vote` it went from 1,577 messages to the seven shown above, in 26,921 runs and 0.11 seconds. <!-- measured: musyawarah shrink --bug stale-read --jobs 4 --trace sr.json and musyawarah shrink --bug forget-vote --jobs 4 --trace fv.json, today's build -->

The shrinker always lands on the second shape of `stale-read`. A partition is a heavy event, and the smallest failing run has none. In seed 46, node 3 leads term 1. It commits `put k1 = 1000003` at index 4, answers the client, and crashes at 322 ms before the followers learn the new commit index. The client receives its answer a millisecond later. Node 2 wins term 2 at 549 ms. Its log holds index 4, but it has only applied up to index 3. The client's next `get k1` reaches node 2 at 566 ms, and node 2 answers 1000002. Its no-op commits two milliseconds later.

```
history of key k1 is not linearizable: get k1 by c1 at [371, 573] returned 1000002,
but 1000002 was overwritten by put k1 = 1000003 (c1, done at 323) before the get started
(1000002 was written by c1 at [239, 257])
```

## Every schedule, up to a bound

Random search samples schedules. For a tiny cluster I can enumerate all of them. `explore.rs` is a bounded model checker over the real `Node`. A step is one choice. It can deliver any message in flight, fire a node's election timer or its shorter heartbeat timer, crash a node, restart it, or hand the leader a client command. Depth, crashes and proposals are bounded, and a visited table means two schedules that reach the same state are explored onward only once.

The default bound is 3 nodes and every schedule of 9 steps, with at most one crash, one client write and batches of 1. Correct Raft passes it, exhausting 2,951,870 distinct states in 6 to 8 seconds. `forget-vote` fails it after 9 steps through one crash and restart. `skip-log-check` fails after 9 steps with no crash at all, because a node that has not seen the leader's first entry can still win the next term. `commit-old-term` and `trust-leader-commit` pass the whole bound. <!-- measured: musyawarah explore --bug NAME for none and the four log bugs, today's build and again on the 11:38 build (same states and verdicts; 6.17 s and 7.51 s for none) --> Their counterexamples need more than nine steps, and each extra step multiplies the cost. `stale-read` lives in the server layer, which the explorer does not model. The explorer settles the shallow cases and leaves the deep ones to seeds.

The explorer also pushed back on a change to the node. Section 5.1 retries RPCs that get no answer, and my candidates did not. My first attempt resent RequestVote every heartbeat interval. The explorer modeled a timer as "jump to the next deadline", so starting a new term now took several steps, and within the same depth it covered about 158k states instead of about 250k. <!-- from the comment in start_election on the 10:54 build of raft.rs, not re-measured --> The same change made `commit-old-term` harder for the simulator to catch. I reverted it.

The second attempt changed the explorer first, making an election timeout its own choice separate from the shorter timer, and the resend is back in `raft.rs`. It still costs the simulator something. Without the resend, a 20,000-seed sweep caught `commit-old-term` on 7 seeds, the first at seed 81. With it, the same sweep caught 3, the first at seed 3293. <!-- measured: musyawarah sweep --seeds 20000 --jobs 4 --bug commit-old-term on the 10:54 build (no resend) and the 11:03 build (resend, before the lost-commit check); both builds are gone now, and the next section changes these numbers again --> A more faithful Raft made one of my bugs harder to find, and I do not have a full explanation for that.

## Reviews of the node and of the checks

Before trusting a clean sweep I asked for an independent review of `raft.rs`, and wrote a black-box property suite in `core/tests/raft_props.rs` that rechecks a list of invariants after every node step and replays the paper's scenarios, Figure 8 included.

Neither found a safety bug in correct mode. They found two smaller things. The retry hint subtracted one from an index that a malformed AppendEntries could set to zero, which panics in a debug build, and is now a saturating subtraction with a test. And a comment claimed more about rejections than the code delivered. Several pipelined messages can fail at the same point, and each rejection could start another resend. The leader now probes after a rejection, the way etcd does, and leaves `next_index` alone until a success confirms it.

The review of the simulator was less comfortable, because it found two places where my checks were weaker than I had assumed. Leader completeness, the rule that every leader holds every entry committed in an earlier term, was only checked indirectly. A leader missing a committed entry went unreported unless some node applied a different entry at that index before the run ended. `commit-old-term` at seed 647 lost a committed entry that way and passed. <!-- measured: musyawarah replay --seed 647 --bug commit-old-term on the 11:03 build ("ok: no violation") and on today's build (lost-commit) --> Now every node that becomes leader is compared against every entry already applied anywhere, and a gap is reported as `lost-commit`.

The second gap was the order of applies. The node promises to emit applies strictly in index order, and nothing enforced it. Session deduplication in the key-value store quietly absorbs an entry applied twice. In a scratch build where the node applies every entry twice, 0 of 5,000 seeds failed with the new `apply-order` check switched off, and all 5,000 failed with it on. <!-- measured: scratch copy with a duplicate Apply emitted in apply_committed, musyawarah sweep --seeds 5000 --jobs 4 --bug none with and without the order check, today's build -->

With leader completeness checked directly, `commit-old-term` fails on 10 of 20,000 seeds and the first is seed 647, so 3293 is history. `skip-log-check` is now caught as `lost-commit` on 15,323 of its 15,328 failing seeds, before the damage reaches any apply. <!-- measured: musyawarah hunt --seeds 10000 --jobs 4 and musyawarah sweep --seeds 20000 --jobs 4 --bug skip-log-check, today's build --> The linearizability checker got its review as a test. It compares `linearize.rs` against a brute-force checker that tries every order, on 20,000 small random histories each time the suite runs, and the two agree. <!-- measured: cargo test --release --test lin_bruteforce, today's build -->

## Mutation testing

A clean sweep only means something if the harness goes red when Raft is wrong. So I broke `raft.rs` on purpose, 67 times, with the kind of edits a tired person makes: a flipped comparison, an off-by-one, a forgotten timer reset, a dropped term check. Then I ran each mutant through the sweep, the property suite and the explorer.

Fifteen of the mutants turned out to be equivalent. They change speed or message counts, never what a client can observe. Of the other 52, the harness killed 47, about 90%. <!-- measured: python3 scripts/mutate.py --scratch DIR --fresh, snapshot of 2026-12-04 10:49 WIB, before the lost-commit and apply-order checks existed; see docs/mutation.md --> The property suite killed the most, 46. The sweep killed 35, and 14 of those only through the liveness check, which surprised me. The explorer killed 9, none that the others missed.

The five survivors taught me more than the kills. One changes the majority rule to `count * 2 >= cluster`, so half the cluster counts as a quorum. That is split brain at any even size, and nothing noticed, because every sweep runs five nodes. `replay --nodes 4` finds two leaders at seed 5. Another breaks a single-node cluster, which nothing runs either. The remaining three only hurt liveness: a voter refusing a resent request, and two ways of resetting the election timer at the wrong moment. Elections went up 15% under one of them and every check still passed.

I also broke the checkers. Switching off linearizability lets `stale-read` through all 2,000 seeds, since no invariant sees it. Two checker mutants fired on correct Raft with no bug switched on, which is the reassuring direction: the clean baseline comes from checks that are awake. The full tables and the commands to rerun them are in [docs/mutation.md](mutation.md). The snapshot predates the two checks from the simulator review, so the sweep column there is a floor.

## What it costs

On one thread, correct Raft ran 2,000 seeds in 1.7 seconds, about 1,200 seeds per second. On four threads, 20,000 seeds took 5.7 seconds. <!-- measured: musyawarah sweep --seeds 2000 --jobs 1 --bug none (1.66 s, 1207 seeds/s) and musyawarah sweep --seeds 20000 --jobs 4 --bug none (5.71 s, 3504 seeds/s), today's build, load average 4.6 to 6.0 --> Each seed simulates 13 seconds of a five-node cluster with three clients, about 7,500 messages. The last speedup replaced the binary heap of events with a calendar queue of one-millisecond buckets. It did not change a single run. A 20,000-seed sweep of correct Raft sent 149,553,738 messages before the change and after it. <!-- measured: musyawarah sweep --seeds 20000 --jobs 4 --bug none on the 11:03 build and on today's build -->

`raft.rs` is 719 lines before its unit tests start, comments included. `sim.rs` is 1,499, the linearizability checker 456, and the explorer 746. <!-- measured: line number of the first #[cfg(test)] minus one in each file, today's build --> The simulator is twice the size of the thing it tests. Raft is a page of rules, and the world those rules have to survive takes more code to describe.

## Limits

The disk is perfect, so fsync ordering, torn writes and corruption are not simulated. Membership is fixed, there are no snapshots, clocks do not drift, and there is no Pre-Vote or CheckQuorum. The node has never talked over a real socket.

The biggest limit is the one this notebook keeps running into. The simulator only finds failures its fault model and its configuration space can produce. Two of my four original bugs were invisible for that reason alone, and the search looked thorough the whole time. A clean sweep means "no failure in the worlds I know how to build", and I now read it that way. `musyawarah rates` puts a number on the rest. `commit-old-term` fails on 0.05% of seeds, so a clean sweep of 10,000 seeds would still miss a bug that rare 0.67% of the time. <!-- measured: musyawarah rates --seeds 20000 --jobs 4, today's build -->

## The replay in the browser

There is no JavaScript port of the simulator. The page calls an exported `run(seed, bug)`, which runs the same Rust code and returns a JSON trace in linear memory. The module is 146 KB, 53.8 KB gzipped. <!-- measured: wc -c and gzip -9c | wc -c on web/musyawarah.wasm from make determinism, today's build: 149,689 and 55,062 bytes --> The page draws the nodes, the messages in flight and the logs on a timeline I can scrub, and playback stops at the violation.

The Raft node is the smaller half of this repo. The paper gave me the rules. The simulator showed me which of them my code followed, and which ones I had only believed it followed.
