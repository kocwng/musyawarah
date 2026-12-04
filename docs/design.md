# Design

Musyawarah is a Raft implementation and a simulator that tries to break it. Most of the work went into the arrangement around the Raft code, which lets me run thousands of clusters through crashes, partitions and lossy networks, then rerun any one of them exactly. This document covers how that works and why. The five injectable bugs are in [bugs.md](bugs.md), the trace format in [trace-format.md](trace-format.md).

## The node is a pure state machine

A node in `raft.rs` does no IO and has no clock. It never opens a socket, writes a file, sleeps, or asks what time it is. Time and messages come in as arguments, and messages to send and entries to apply go out as return values.

The interface is small. `handle_message(now, from, msg)` delivers one message, and `handle_timer(now)` says the node's deadline has passed. `propose(now, cmd)` hands a command to the leader, or returns a hint about who the leader is. `next_deadline()` tells the caller when to wake the node next, for an election timeout or a heartbeat. `persistent()` returns what would be on disk if the node crashed right now.

Every call returns a `Vec<Output>` of `Send { to, msg }` and `Apply { index, entry }`, with applies strictly in index order. The node's own `Rng` is used only to pick election timeouts between 150 and 300 ms.

This makes the node deterministic by construction. The same sequence of calls produces the same outputs. A crash is the caller dropping the struct and later calling `Node::new` with the saved `Persistent`. The node cannot tell a simulated network from a real one, so the simulator tests the code that would ship, not a model of it. The price is that the node never acts on its own, and every heartbeat is driven from outside through `next_deadline`. I think that is worth it.

## The simulator

`sim::run` builds the configured cluster, five nodes and three clients by default, and drives everything from one event queue. An event is a message delivery, a node timer, a client wake-up or timeout, or a fault. The queue is ordered by virtual time and then by a sequence number assigned on insert, so two events at the same millisecond always pop in the order they were created. Nearly every event lands less than a second ahead, so the queue is a calendar of one-millisecond buckets with a small heap for the rare events further out, which pops in exactly the order a binary heap would without the sifting that used to take half of a run.

```
        +------------------------------------------+
        |  event queue, ordered by (time, seq)     |
        +------------------------------------------+
                 | pop the earliest
                 v
        now = event.time
        Deliver   -> node.handle_message / node.propose
        Timer     -> node.handle_timer  (stale generations ignored)
        Client    -> new op, timeout, retry
        Fault     -> crash, restart, partition, heal
                 |
                 v  Vec<Output>
        Send      -> network: drop? delay? duplicate?  -> push Deliver
        Apply     -> compare with the first entry applied at that index,
                     run on this node's key-value store, answer the client
                 |
                 v
        one leader per term?   push Timer at node.next_deadline()
```

Virtual time only moves when an event is popped. Nothing waits, so a 13-second run, about 8,000 events, finishes in about half a millisecond of real time on one core. <!-- measured: ./target/release/musyawarah sweep --seeds 3000 --jobs 1, 1,799 seeds/s and 14.4M events/s, 2026-12-04 13:18, load average about 3.5 -->

All randomness comes from one SplitMix64 generator seeded with the run's seed. At startup it is forked into independent streams in a fixed order, one for faults, one for the network, one per node and one per client. Each node incarnation forks a fresh stream from its node's stream, so a restarted node does not replay its old timeouts. Forking keeps consumers from stealing numbers from each other. If a node draws one extra timeout, the network's next delay is still the same draw.

The faults of the quiet phase, described below, came later and draw from a stream of their own. It is not forked from the root but seeded directly with the run's seed XORed with a fixed constant, so adding it left every older stream exactly as it was. Faults, network delays, election timeouts and client choices draw the same numbers as before, and a run is unchanged up to `fault_until`. Only what happens after that point is new.

The crate never uses `HashMap` or `HashSet`. Rust's default hasher is seeded randomly per process, so iterating a map of peers can visit them in a different order on every run, and the same seed would quietly produce a different trace. Everything iterated is a `Vec` or a `BTreeMap`. Threads and `Instant::now()` are out for the same reason. I don't rely on remembering this. `clippy.toml` disallows `HashMap`, `HashSet`, `Instant`, `SystemTime` and `thread::spawn`, and CI runs clippy with warnings as errors. Only the CLI opts out, since it times runs and spreads seeds over threads.

## The fault model

Each seed first draws how hostile its world is, from calm to brutal. Some seeds get only crashes or only partitions, which makes their failures easier to read.

The network delays every message by 1 to 10 ms, with occasional spikes of 10 to 150 ms, so messages between the same two nodes overtake each other. Depending on the seed it drops up to 5% of messages and duplicates up to 2%, delivering the copy at a different time. Raft treats every RPC as idempotent and every reply as possibly stale, and this tests that assumption constantly.

A partition splits the nodes into a minority of one or two and a majority, for 0.3 to 3 seconds, and drops every message that crosses the split. Clients sit outside the partition and can reach every node. That matters, because a leader stranded on the minority side keeps accepting commands it can never commit.

A crash picks a random live node and throws its object away. Only `Persistent` survives, meaning the term, `voted_for` and the log. The commit index, the applied index, the role and all leader bookkeeping are gone, and so is the node's key-value store. The node restarts 0.2 to 2 seconds later and rebuilds its store by applying from index 1 once it learns the commit index again.

Uniformly random faults almost never land in the few milliseconds where a protocol is fragile, so I borrowed FoundationDB's buggify idea. Each seed draws one of three hostility levels, and on 70% of the seeds above the mildest level, about half of all seeds, a node sometimes crashes right after granting a vote, and a leader sometimes crashes right after shipping new entries, with only a prefix of its messages getting out. Some crashes are followed by a supervisor-style restart within 5 to 50 ms. Some vote requests sit in a slow queue for an extra 20 to 150 ms, so elections collide, and some partitions cut off the current leader instead of a random group. Each of these is a failure a real deployment can see. Buggify only makes them likely.

Configuration is part of the search space too. Each seed draws how many entries fit in one AppendEntries, from 1, 2, 8 and 64, with 64 half the time. Real systems cap batches by bytes, so with large entries a batch can be a single entry, and a short batch is what lets a follower acknowledge old entries without the new leader's no-op.

Faults stop at `fault_until`, 10 seconds by default. The simulator then heals the partition, restarts the crashed nodes and turns off drops, duplicates and spikes, and the cluster runs quietly until `end` at 13 seconds. Safety must hold under any fault schedule, so it is checked for the whole run. Liveness cannot, since a cluster kept split into minorities never elects anyone, so I only demand progress once the network behaves.

At first the quiet phase gave every seed a whole, healthy cluster, and mutation testing showed what that hides. A quorum rule that asks for one node too many, or a leader that forgets to count itself, works fine with all five nodes up, and only stalls when nothing but a bare majority is left. So the quiet phase now makes trouble of its own, drawn from the separate stream above. On 30% of seeds, as many followers as the cluster can lose, (n - 1) / 2 of them, stay away until the end, crashed on half of those seeds and partitioned off on the other half. The ones held away are the least up-to-date logs. A bare majority commits only when every member acknowledges, and a member hundreds of entries behind would hold the cluster up while it catches up one small batch at a time, which is slow but not stuck. Only followers are held, because a leader cut off on its own keeps leading its side forever without CheckQuorum. On 30% of the other seeds with at least three nodes, the leader crashes 0 to 100 ms after the clients go quiet and restarts 5 to 50 ms later. Whoever leads next may hold entries it does not know are committed, and no client proposal is coming to carry them, only its own no-op.

## Clients and session dedup

Each client runs one operation at a time, a `Get` or a `Put` on one of three keys, and every put writes a value no other op writes. It sends the op to the node it believes leads and follows redirects. After 300 ms without an answer it retries on a random other node. It retries five times, and when the sixth attempt also times out it gives up and records the op's outcome as unknown. Gets go through the log like puts, so a read takes effect at the point its entry is applied. The `stale-read` bug skips exactly that step.

Once the cluster has had a second to settle after the faults, a client retries on the next node in order instead of a random one. With a minority down for good, a random pick can bounce between dead nodes until the client gives up, and the strict liveness check would blame that on the cluster. Going round in order reaches a live node within a minority plus one tries. During the faults the random pick stays, because it spreads requests over deposed leaders, stale followers and freshly restarted nodes, which is where stale reads and redirect loops show up.

The clients had a bug of their own. Every request schedules a timeout, and a node that answers "not leader, no idea who is" schedules a resend after a short back-off. I matched those timers to the request in flight by attempt number alone. When an op finished early, its leftover timer stayed in the queue, and if the next op had reached the same attempt number by the time it fired, the timer acted on the wrong op. That meant spurious retries and, now and then, an op given up early. Correct Raft still passed every sweep, but an op given up early looks exactly like a stuck one, so it had to go before the strict liveness checks could mean anything. Timers now match on `(seq, attempt)`. The fix changed the run of every seed, so every seed number quoted in these documents was measured again.

Every command carries `(client, seq)`, and a retry reuses the same pair. Each node's key-value store remembers the last `seq` it applied per client and the result. When a retried command appears in the log a second time, the store skips it and returns the saved result.

Without this, retries break linearizability even when Raft itself is correct. Suppose client 1 sends `put k1 = 5`, and the leader commits and applies it, but the reply is lost. Client 2 then writes `put k1 = 9`. Client 1 times out and retries on another node, which appends the put again. The log now holds 5, then 9, then 5. A reader can observe 5, then 9, then 5, but client 1's put is one operation that takes effect at one point. No ordering of one put of 5 and one put of 9 explains that.

## The checks

Election safety means at most one leader per term. The simulator keeps a `BTreeMap` from term to the first node that led it and inspects every node after every step. A second leader in a known term stops the run with `two-leaders`, even if the first one is long gone, because the Raft property is about terms, not about overlap in time.

State machine safety means no two nodes apply different entries at the same index. The simulator records the first entry applied at each index by any node and compares every later `Apply` against it, term included. A mismatch stops the run with `diverged`. Restarted nodes reapply from index 1, so this also catches a node that changes its mind about history after a crash.

Each `Apply` is also checked against the contract in `types.rs`: one incarnation of a node applies 1, 2, 3 and so on, with no gap and no repeat. A node that skips an index or applies one twice stops the run with `apply-order`.

Leader completeness is checked at the moment a node becomes leader. Every entry some node has already applied in an earlier term must be in the new leader's log, or the run stops with `lost-commit`. Before this check existed, a leader that had lost a committed entry was only caught if some node later applied a different entry at that index, which needs the run to last long enough to get there.

Both checks came out of an outside review of the simulator, which found these two blind spots. With the new checks, `skip-log-check` is almost always caught as `lost-commit` instead of `diverged` (7,535 of its 7,536 failing seeds among the first 10,000), and at the time the first seed that catches `commit-old-term` moved from 3,293 to 647. <!-- measured: ./target/release/musyawarah sweep --seeds 10000 --bug skip-log-check --jobs 4, 2026-12-04 13:19 -->

The Figure 8 rule (§5.4.2) gets a check of its own. After every step, a node that is leader and whose commit index went up must have moved it onto an entry of its current term, or the run stops with `old-term-commit`. A rise on a leader always comes from counting replicas, since a leader refuses AppendEntries and never takes a commit index from anyone else, and a restart starts from 0, so it never looks like a rise. Before this, the simulator could only see the `commit-old-term` bug through its damage, a committed entry that a later leader loses, and only about one seed in 2,000 got that far. Mutation testing made the gap plain: removing the term condition from `raft.rs` passed 2,000 sweep seeds, while the property tests, whose checker already knew the rule, caught it at once. With the rule checked directly, 2,395 of the first 10,000 seeds catch the bug, most of them at a moment when nothing has been lost yet. [bugs.md](bugs.md) walks through one.

Linearizability is checked on the client history after the run. Each `OpRecord` has an invoke time and either a response time with the value read, or an unknown outcome. `linearize.rs` uses the Wing and Gong search with Lowe's memoization, in the shape Porcupine uses. It tries to place operations one at a time, each inside its own interval, against a simulated register. A cache of (set of placed ops, register value) means no dead end is explored twice.

The history is split by key first. Linearizability is a local property (Herlihy and Wing, 1990), so a history is linearizable exactly when each key's sub-history is. Three small searches are much cheaper than one large one, and the search is exponential in the worst case. A get with an unknown outcome observed nothing and is dropped. A put with an unknown outcome may take effect at any point after its invoke, or never, so it gets a return time of infinity. If no get ever read its value, it is dropped up front, since leaving it out can never make a valid order invalid.

Liveness comes last, in three checks. The oldest is coarse. The run fails with `no-progress` unless at least one client op completed after `fault_until` and some node is leader at `end`. Mutation testing showed how little that proves. A leader that leaves its newest entry uncommitted until the next proposal arrives, or that appends no no-op, looks healthy as long as clients keep proposing, and the sweep passed both. So the default shape now ends with two stricter checks.

The cluster first gets `SETTLE`, one second after `fault_until`, to elect a leader and let clients find it. Every op invoked after that must complete, or the run fails with `stuck-op`. With a majority up and connected, a correct cluster answers within a few round trips, so an op still open at the end is stuck. Then clients stop invoking new ops 1.5 seconds before `end`, and the simulator takes a checkpoint 300 ms before `end`. If the same leader is still in charge at `end`, it must by then have committed every entry it held at the checkpoint. Each node it can reach must have caught up to the leader's commit index at the checkpoint, or still be climbing towards it, since a follower that fell far behind during the faults can take the whole tail to catch up one small batch at a time. Anything else fails with `commit-lag`. A leader elected inside that last window is not judged, because its entries are too fresh.

The strict checks need room, so they only run when `end - fault_until` is at least 3 seconds, as in the default shape. Shorter recovery phases keep only `no-progress`. A run without clients only needs the leader, and a run with no recovery phase, where `end` equals `fault_until`, has no liveness check at all. Shrinking produces such runs. The CLI refuses a recovery phase shorter than one second when there are clients, since a correct cluster can fail `no-progress` just for lack of time.

That makes nine kinds of violation: `two-leaders`, `diverged`, `lost-commit`, `apply-order` and `old-term-commit` during the run, `not-linearizable` on the history afterwards, and `no-progress`, `stuck-op` and `commit-lag` at the end.

## Cluster sizes

Five nodes is the default and the only shape the replay page loads, but some mistakes cannot show there. A quorum rule written as `count * 2 >= cluster` treats half the cluster as a majority. For three and five nodes that is the same as the correct rule, and at four it elects two leaders, on 64% of seeds. A single node must elect itself with no votes from anyone, and a node that forgets to check whether it already has a quorum never does. Three is the smallest real majority, where every vote matters.

So `sweep`, `hunt` and `rates` take `--nodes` along with the rest of the shape, and `make sweep-shapes` runs 1, 3, 4 and 5 nodes in turn. CI sweeps 10,000 seeds at each of those sizes on every push, and two of the nightly's five shards of 500,000 seeds keep the default shape while the others run 4, 3 and 1 nodes. Correct Raft is clean on 300,000 seeds at each size. A seed means a different run in each shape, since the number of nodes changes how the random stream is split, so a failing seed is only useful together with its shape. <!-- measured: ./target/release/musyawarah sweep --seeds 300000 --jobs 4 --nodes N for N in 1 3 4 5, 2026-12-04 -->

## Bounded exploration

Random seeds sample schedules, and a rare interleaving can hide between samples. `explore.rs` enumerates them instead, for a cluster small enough to finish. It drives the same `Node` as the simulator, without the simulator around it. A step is one choice: deliver an in-flight message, drop one, let a node's election timer run out, fire its short timer (a leader's heartbeat or a candidate's vote resend), crash a node, restart it, or hand the leader a client write. The default bound is 3 nodes and 9 steps, with at most one crash, one client write and no drops, and batches of one entry. Drops are off because on an asynchronous network a lost message looks exactly like one that is never delivered, and that schedule is explored anyway.

The search is a depth-first walk over copy-on-write worlds. Each state is reduced to a 64-bit fingerprint of the nodes, the in-flight messages as a multiset, the remaining fault budget and the history the checks compare against, so schedules that reach the same state are explored onward once. A state first reached deep in the tree is expanded again if a shorter path reaches it later, since the bound cut it off the first time. Timers are abstract, so any node that is not leading may time out at any step. That leaves one known gap. The model can skip a candidate's vote resend that real timing would allow, so schedules where a peer receives the same vote request twice are not covered. I accept that gap without having proven it harmless.

After every step it checks election safety, that no commit index runs past its log, that no node overwrites an entry at or below its commit index that was already applied, and log matching across every pair of nodes, crashed disks included. A violation prints the numbered steps from the start. Correct Raft passes every state at the default bound. `forget-vote` and `skip-log-check` fail within it, while `commit-old-term` and `trust-leader-commit` need longer schedules. `stale-read` lives in the simulator's server layer, which the explorer does not model.

## Shrinking

The first seed that catches a bug is usually a long, noisy run. `cli/src/shrink.rs` walks it downhill the way a property-testing library shrinks a counterexample. The candidate steps, in order, are stopping right after the violation, two fewer nodes, one fewer client, one fewer key, a fault phase cut to a half, three quarters or seven eighths, and dropping the recovery phase. A step is kept only if the run still fails with the same kind of violation and scores smaller, by simulated events first, then messages, then length and cluster size.

Changing the number of nodes or clients changes how the seed's random stream is split, so the old seed means little in the new shape. Each candidate shape is tried with the current seed first and then with the lowest failing seeds of that shape, scanned on all threads. The result never depends on thread timing, because the same lowest seeds are always considered and the budget is charged as if they ran in order.

A smaller failing run only counts if the bug causes it, so every accepted step is replayed once with the bug switched off and must pass. With `--bug none` there is nothing to switch off, since the failure belongs to the real implementation, so that check is skipped. Shortening the fault phase keeps the recovery phase as long as it was, because a correct cluster also fails `no-progress` when it gets no time to recover. The recovery phase is only ever dropped whole.

## Reproducibility

A run is a pure function of `SimConfig`, which in practice means the seed, the shape and the bug switch. The same seed gives the same event order, the same history and the same JSON trace, byte for byte, and a test asserts it. That is what makes a failing seed worth having. `musyawarah sweep` prints seed numbers, and `musyawarah replay --seed S --trace out.json` reruns exactly that run with the trace on.

The CLI spreads seeds across threads, but each run is single-threaded and owns all its state, and failures are sorted by seed afterwards.

The browser replay runs the same `core` crate compiled to `wasm32-unknown-unknown`. There is no JavaScript port of the simulator. The page calls the exported `run(seed, bug)` and draws the trace it gets back. For that to hold, no decision in the core may depend on the platform's word size. SplitMix64 is plain wrapping `u64` arithmetic, identical on both targets. The first time I compared traces, they were not. `Rng::pick` computed `next_u64() as usize % len`, and on wasm32 a `usize` is 32 bits, so the cast threw away the top half of the random number before the modulo. The browser crashed a different node than the CLI for the same seed. It now reduces in `u64` first, `(next_u64() % len as u64) as usize`, and `make determinism` compares the two byte for byte so a cast like that cannot slip back in. The page passes the seed to WebAssembly as two 32-bit halves, so it replays any seed up to 2^53 - 1, the largest integer a JavaScript number holds exactly.

## What is not modeled

The disk is perfect. The simulator snapshots `persistent()` at the moment of a crash, so every step is effectively fsynced before its messages leave. A real system has to order that fsync before the reply itself, and getting it wrong is how votes get lost. Disk corruption, torn writes and lost writes are not simulated.

Membership is fixed for a run (five nodes by default), with no configuration changes. There are no snapshots and no log compaction, so `InstallSnapshot` does not exist.

Clocks do not drift. Every node reads the same virtual time, and timing only varies through randomized timeouts and message delays. That would matter for any future lease-based read.

Faults are crash faults only. Byzantine behaviour, such as lying about a log or forging messages, is outside Raft and outside this simulator.

There is also no Pre-Vote or CheckQuorum, the two disruption guards from Ongaro's PhD thesis. A node isolated on the minority side keeps raising its term and disrupts the cluster when it returns. Correct Raft survives that, and it is exactly the pressure that exposes the skip-log-check bug.
