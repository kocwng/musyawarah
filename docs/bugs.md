# The five bugs

Each switch in `Bugs` turns on one classic Raft mistake. They prove the checkers can fail at all, since a checker that never fails might simply be broken. For each bug I worked out by hand how it should break the cluster, then let `musyawarah hunt` look for a seed that does. Section numbers refer to Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm" (USENIX ATC 2014).

In the timelines, S1 to S5 are nodes and `(i, t)` is the log entry at index `i` with term `t`. Every new leader first appends a no-op in its own term, as §8 suggests.

## forget-vote

A node grants at most one vote per term (§5.2). Figure 2 lists `votedFor` as persistent state, written to stable storage before the node answers. The promise has to survive a crash, otherwise one node's vote can be counted toward two different majorities.

With the bug, `persistent()` returns `voted_for: None`. The term and the log still reach the disk, and only the vote is lost.

Three nodes, all in term 1 with identical logs.

1. S1 and S2 time out at almost the same moment and both run for term 2. S2's RequestVote to S3 gets stuck in a slow queue.
2. S3 grants S1's request and crashes right after replying. S1 has two of three votes and leads term 2. Its no-op never reaches S3, which is down.
3. S3 restarts a few milliseconds later. Its disk says term 2 and no vote.
4. S2's delayed RequestVote arrives. S3 has no vote on record for term 2, and its log is no newer than S2's, so it grants.
5. S1's AppendEntries to S2 have been dropped so far, so S2 is still a candidate. With S3's vote it has two of three and becomes the second leader of term 2. The simulator reports `two-leaders`.

The persisted struct is often written by hand, and the vote looks like a detail of an election in progress rather than durable state. A close variant writes the vote to disk after replying. Unit tests rarely crash a voter between voting and the end of that term, and uniformly random crashes rarely land there either. That is why the simulator sometimes crashes a node right after it votes on purpose, as described in [design.md](design.md). Before I added that, the first seed to catch this bug was 10,660.

Seed 5, the first that catches it today, follows the timeline above with five nodes. Node 5 runs for term 41 at 7,440 ms. Nodes 3 and 2 grant it and each crashes right after voting, and with their votes and its own node 5 leads term 41 at 7,451 ms. (It crashes in the same millisecond, which changes nothing, since election safety is about terms.) Both voters are back within about 20 ms, with term 41 on disk and no record of their votes. Node 4's request for the same term then reaches them. Node 2 grants at 7,507 ms, node 3 grants after one more crash at 7,608 ms, and at 7,616 ms node 4 is the second leader of term 41. Node 1 never crashed, so it remembers its vote for node 5 and refuses. <!-- measured: ./target/release/musyawarah replay --seed 5 --bug forget-vote --trace, 2026-12-04 13:20 -->

Caught at seed: 5, as `two-leaders` <!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4, 2026-12-04 13:18 -->

## skip-log-check

A voter must refuse a candidate whose log is less up to date than its own (§5.4.1). The later last term wins, and with equal last terms the longer log wins. This election restriction is what guarantees that every leader already holds every committed entry.

With the bug, `granted = vote_free` instead of `vote_free && is_up_to_date(last_log_index, last_log_term)`.

Three nodes.

1. S1 leads term 1, and indexes 1 to 10 are committed everywhere.
2. A partition isolates S3. S1 and S2 keep committing client puts at indexes 11 to 40, still in term 1, and apply them.
3. Alone, S3 hears no leader. Its election timer fires again and again, and each time it starts a new term. By the time the partition heals it is in term 8.
4. S3's next RequestVote carries term 9 and last entry `(10, 1)`. S1 and S2 adopt term 9, and S1 steps down. Correct Raft refuses here, because their logs end at `(40, 1)`. With the bug both grant.
5. S3 leads term 9 and appends its no-op at `(11, 9)`. Its AppendEntries matches at index 10 and conflicts at 11, so S1 and S2 truncate indexes 11 to 40, committed entries included.
6. S3 sees its no-op on a majority and commits it. Index 11 is a put on S1 and S2 but a no-op on S3, so the nodes now disagree about an applied entry.

The simulator stops this run at step 5. When a node becomes leader, it checks that the new leader's log holds every entry already applied in an earlier term, and S3 lacks indexes 11 to 40. It reports `lost-commit`. Without that check it would report `diverged` at index 11 in step 6.

Without the check, elections still work and every test that asks whether the cluster elects a leader passes. A stale node only wins when it holds the highest term, and step 3 hands it exactly that. Correct Raft goes through the same term inflation, which Pre-Vote would prevent and this project does not implement, but there the log check makes it a short disruption instead of lost data.

Caught at seed: 1, as `lost-commit` <!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4, 2026-12-04 13:18 -->

## commit-old-term

A leader may only commit an entry by counting replicas if the entry is from its current term (§5.4.2). Entries from older terms become committed indirectly, when a current-term entry after them commits. As Figure 8 shows, an old-term entry stored on a majority can still be overwritten by a later leader whose last entry has a newer term.

With the bug, `advance_commit` drops the `term_at(n) == self.term` condition and commits any index stored on a majority.

The no-op makes this window small. An AppendEntries from a new leader normally runs to the end of its log, no-op included, so any acknowledgement that counts toward an old entry also counts toward the no-op, which the correct rule may commit anyway. The bug only shows when a follower acknowledges old entries without the no-op, which means it is more than one AppendEntries batch behind. The simulator draws each seed's batch size from 1, 2, 8 and 64 entries, with 64 half the time, so on many seeds one batch is short. The timeline below uses 64.

Five nodes. Indexes 1 to 20 are committed everywhere.

1. S1 wins term 2, and a partition cuts S1 and S2 off from the rest before the no-op gets further. Clients keep sending S1 commands, so S1 and S2 end up holding entries 21 to 100, all from term 2 and none committed.
2. On the majority side, S5 wins term 3 with votes from S3 and S4, appends its no-op `(21, 3)`, and crashes before the no-op leaves.
3. The partition heals. S1 wins term 4 with votes from S2 and S3, whose log ends at `(20, 1)`, and appends its no-op at `(101, 4)`. S2 receives it. (In a real run S3 and S4 raise their terms while they wait, which shifts the numbers but not the shape.)
4. S3 rejects S1's first AppendEntries because its log ends at 20. S1 retries from index 21, the batch limit cuts the message at 84, and S3 acknowledges 84.
5. Correct Raft does not count index 84, because it is from term 2. With the bug, S1 sees index 84 on S1, S2 and S3, commits 21 to 84, applies them and answers the clients whose puts sit there.
6. S1's next batch to S3 is dropped, and S1 crashes before it retries. S4 never heard from S1 at all.
7. S5 restarts and eventually runs for term 5. Its last entry `(21, 3)` is newer than S3's `(84, 2)` and S4's `(20, 1)`, so both grant, and S5 leads term 5.
8. S5 replicates `(21, 3)` and its new no-op `(22, 5)`. S3 truncates from index 21 and S4 simply appends. S5 commits 22 and applies `(21, 3)`, where S1 already applied `(21, 2)`.

The simulator stops this run at step 5 and reports `old-term-commit`, the moment S1's commit index lands on index 84, an entry of term 2. Without that check it would go on to step 7 and report `lost-commit`, when S5 leads term 5 without the entry S1 applied at index 21. Before that check existed too, the run had to reach step 8 and report `diverged` at index 21, and a run that ended first passed.

"Replicated on a majority means committed" is the sentence everyone remembers about Raft, and the term condition looks redundant next to it. The no-op then hides the mistake in almost every test. The random search had the same trouble while it could only judge outcomes, because the damage needs a far-behind follower, uncommitted old-term entries and a competing newer log all at once. With a fixed batch of 64 it missed this bug in 20,000 seeds. The per-seed batch size made it reachable and the `lost-commit` check made it visible sooner, but it stayed the rarest of the five bugs, about one seed in 2,000.

### Checking the rule instead of the damage

Mutation testing showed how weak that was. Dropping the term condition from `raft.rs` by hand, the same mistake as this switch, passed 2,000 sweep seeds, while the property tests caught it right away, because their checker runs after every node step and knows the rule. So the simulator now checks the rule too, and calls a violation `old-term-commit`.

After every step, if a node is leader and its commit index went up, the entry at the new commit index must be from the leader's current term. A rise on a leader always comes from counting replicas, since a leader refuses AppendEntries and never learns a commit index from anyone else. A restart resets the commit index to 0, so it never looks like a rise.

The check fires on the broken rule, not on its damage, and most of the time there is no damage yet. Seed 0, the first that catches it today, shows this. Node 5 wins term 4 not long after a restart, so it starts from commit index 0, and this seed draws AppendEntries batches of two entries. Node 4, also recently restarted, is catching up two entries at a time. At 3,408 ms node 4 acknowledges index 59, which makes 59 the highest index stored on three of the five nodes, and node 5 commits it although it is a term-1 entry. Index 59 had been committed long before, so nothing is lost on this seed. Correct Raft would have waited for its term-4 no-op at index 76 to reach a majority, and the same entries would have committed underneath it. <!-- measured: ./target/release/musyawarah replay --seed 0 --bug commit-old-term --trace, 2026-12-04 13:20 -->

Judging outcomes needs the whole of Figure 8, an old-term entry committed this way that a newer leader then overwrites. The rule check needs only its first half, which is why the rate went from about 5 seeds in 10,000 to 2,395. The shape matters as well: 26.52% of three-node seeds fail and 35.06% of four-node seeds. <!-- measured: ./target/release/musyawarah rates --seeds 10000 --jobs 4, at 5, 3 and 4 nodes, 2026-12-04 13:16 -->

Caught at seed: 0, as `old-term-commit` <!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4, 2026-12-04 13:18 -->

## trust-leader-commit

When an AppendEntries succeeds, the follower sets its commit index to the minimum of `leaderCommit` and the index of the last new entry (Figure 2, AppendEntries receiver, step 5). The last new entry is the last one this message covered, `prev_log_index + entries.len()`. Anything past it in the follower's log was never checked against the leader and may be a leftover from an old term.

With the bug, `leader_commit.min(self.last_index())` replaces `leader_commit.min(last_new)`.

Three nodes. S1 has led term 1 for a long time, and indexes 1 to 300 are committed everywhere.

1. A partition isolates S1. Clients still reach it, so S1 appends commands at 301 to 310 in term 1 and cannot commit them.
2. S2 wins term 2 with S3, appends its no-op `(301, 2)` and commands at 302 to 320, and commits through 320.
3. S1 crashes and restarts while it is still cut off. Its log is on disk, but the commit index is volatile and comes back as 0. (Alone, S1 also keeps starting elections and raising its term, so after the partition heals it forces one more election, which S2 wins again with S3's vote because S1's log ends in term 1. That shifts the numbers but not the shape.)
4. The partition heals. S2's heartbeat expects `(320, 2)`, and S1 rejects it because its log ends at 310. S2 retries at 310, where S1 has a term-1 entry. S1 rejects again with the term-skipping hint from the end of §5.3, which points just before S1's first term-1 entry. Here that is index 0.
5. `raft.rs` never lets the hint drop below the follower's own commit index, and this is why step 3 matters. Had S1 not restarted, it would still know that 300 is committed, the hint would be 300, and S2's next message would start at 301 and truncate the stale entries. With a commit index of 0 the hint stays 0, and S2 resends from the start with `leader_commit = 320`. A batch of 64 stops the message at index 64, and all 64 entries match S1's log, so nothing is truncated.
6. Correct Raft sets the commit index to `min(320, 64) = 64`, which is safe, since this message just checked entries 1 to 64. With the bug it becomes `min(320, 310) = 310`, and S1 applies its stale entries 301 to 310. Index 301 is S2's no-op everywhere else, and the simulator reports `diverged` at index 301.

On the happy path both formulas give the same number, because a message usually covers the follower's whole log, and that is what unit tests send. They differ only when a matching message checks a prefix, and ordinary optimizations and failures produce exactly that. The term-skipping hint jumps the leader back to the start of a long term, a restart wipes the commit index that would otherwise stop that jump, and the batch limit ends the message well before the follower's end. Crashes and stranded leaders are everyday events in the simulator, so this bug is one of the easier ones to catch. 1,080 of the first 10,000 seeds fail with it, about one in nine. <!-- measured: ./target/release/musyawarah rates --seeds 10000 --jobs 4, 2026-12-04 13:17 -->

Caught at seed: 0, as `diverged` <!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4, 2026-12-04 13:18 -->

## stale-read

A read-only operation must not return stale data (§8). Sending every Get through the log guarantees that, and §8 allows a leader to skip the log only under two conditions. It must know which entries are committed, which it learns when the no-op at the start of its term commits. And before it answers it must check that it has not been deposed, by exchanging heartbeats with a majority (what etcd calls ReadIndex) or by holding a lease.

With the bug, a Get that reaches a node whose `role()` is Leader is answered at once from that node's key-value store. The change lives in the simulator's server layer, and `raft.rs` never sees the read.

Three nodes, two clients. Clients sit outside the partition and can reach every node.

1. S1 leads term 1. Client C1 writes `k1 = 10` through S1, the entry commits on all three nodes, and all of them apply it.
2. A partition isolates S1. Nothing tells S1 it has lost its majority, because a Raft leader only steps down when it sees a higher term, and every message that would carry one is cut.
3. S2 times out, wins term 2 with S3's vote and commits its no-op.
4. Client C2 retries away from S1, lands on S2 and writes `k1 = 20`. S2 commits it with S3 and answers, so the write has finished.
5. C1 still believes S1 leads, since its last answer came from there, and sends `get k1` to S1.
6. S1's role still says Leader, so it answers 10 from its own state. Correct Raft would append the Get to S1's log, where it could never commit, and C1 would time out and try another node.
7. Nothing in the logs is wrong. There is one leader per term and no node applies a different entry, so the checks that run during the simulation stay quiet. At the end, the linearizability checker sees `get k1` return 10 after `put k1 = 20` had finished, and reports `not-linearizable`.

Reads usually outnumber writes, so the log round trip for a Get is the first thing people optimize away, and checking the role looks like enough of a guard. Every test without a partition passes, and so does every test that partitions a follower. A deposed leader only learns its fate when the partition heals. Jepsen's 2014 analyses of etcd and Consul both found stale reads of this kind.

Seed 36, the run in the README's screenshot, follows that timeline in a five-node cluster. Node 1 wins term 8 at 5,638 ms, and at 5,762 ms a partition cuts it off together with node 5. Node 2 leads term 9 on the majority side from 6,004 ms, and client 3's `put k1 = 3000068` finishes there at 6,103 ms. Client 1's `get k1` starts at 6,254 ms. The request to node 2 is lost, so the client retries on node 5, and node 5, on node 1's side of the split, redirects it to node 1, which still thinks it leads term 8. At 6,668 ms node 1 answers with 3000064, the value from before the put. <!-- measured: ./target/release/musyawarah replay --seed 36 --bug stale-read --trace, 2026-12-04 13:25 -->

The first seed that catches the bug takes the other path, with no partition at all. In seed 7, node 2 crashes again and again during the fault phase. Its last restart before the violation, at 5,759 ms, leaves it with an empty key-value store and a commit index of 0. It wins term 37 at 6,206 ms, and ten milliseconds later a client's `get k2` reaches it. Its role says Leader, so it answers from the empty store with no value at all, although the same client had finished `put k2 = 3000003` at 1,936 ms. That is the first condition of §8 failing rather than the second. A fresh leader is not deposed, but it does not yet know what is committed, and here it has not applied anything. <!-- measured: ./target/release/musyawarah replay --seed 7 --bug stale-read --trace, 2026-12-04 13:20 -->

`musyawarah shrink --bug stale-read` lands on the same path. It used its whole budget of 50,000 runs and stopped at seed 2827 with three nodes, one client, one key and a fault phase of 1,250 ms. Node 3, leader of term 2, commits the client's `put k1 = 1000008` and answers at 1,090 ms, crashes 12 ms later and comes back with nothing applied. It wins term 5 at 1,376 ms. At 1,432 ms the client's `get k1` reaches it, and it answers with no value, three milliseconds before its no-op commits and it applies indexes 1 to 8. <!-- measured: ./target/release/musyawarah shrink --bug stale-read --jobs 4 --trace, then replay --seed 2827 --bug stale-read --nodes 3 --clients 1 --keys 1 --fault-until 1250 --end 4250, 2026-12-04 13:21 -->

Caught at seed: 7, as `not-linearizable` <!-- measured: ./target/release/musyawarah hunt --seeds 30000 --jobs 4, 2026-12-04 13:18 -->
