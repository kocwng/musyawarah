# Who tests the tester?

The simulator says "no violations" for thousands of seeds, and the property suite is green. That only means something if the harness would go red when the Raft code is wrong. So I broke `core/src/raft.rs` on purpose, 67 times, and counted how often the harness noticed. I also broke the checkers themselves, to see which of them actually carry weight.

This page has two parts. Everything up to [After closing the gaps](#after-closing-the-gaps) is the first run, against a snapshot taken at 10:49 on 2026-12-04, and I have left it as it was, apart from a few headings: it is the record of what the harness missed then. The last part is where things stand now.

## Setup

Each mutant is one small edit that a tired human could plausibly make: a flipped comparison, an off-by-one, a forgotten timer reset, a dropped term check, a min that should be a max. Renames and other no-ops are not in the list. The patches live in `scripts/mutate.py`, which copies the repo into a scratch directory, applies one mutant at a time, rebuilds, and runs three layers:

- The sweep, `musyawarah sweep --seeds 2000 --jobs 2` (5 nodes, crashes, partitions, drops, clients; checks election safety, state machine safety, linearizability, liveness). A run over 60 s would count as a hang. None did.
- The property suite, `cargo test --release --test raft_props` (the black-box suite, with its own per-step checker and chaos driver). Killed at 180 s.
- The exhaustive explorer at the README bound (3 nodes, depth 9, one crash, one proposal), run through the ignored test `explore::tests::readme_bound_is_exhausted`.

The code under test is a snapshot of the repo taken on 2026-12-04 at 10:49:05 WIB. Other work was landing in `raft.rs` and `sim.rs` at the same time, so the line numbers below refer to that snapshot, not to whatever is in the tree now. The snapshot also predates the `lost-commit` and `apply-order` checks that came out of the simulator review, so the sweep column was already a floor for the harness that followed. A few anchors (R58, C02, C05, C09, C10) no longer match the current code, and the script reports them as `anchor-missing` rather than patching the wrong place.

## Raft mutants

"seed X, kind (n/2000)" is the first failing seed, the violation it hit, and how many of the 2000 seeds failed. Props shows the number of failing tests. Explore names the property the explorer reported. I marked survivors as **[equivalent]** or **[gap]** after the analysis further down.

| id | mutant | sweep | props | explore |
|---|---|---|---|---|
| R01 | adopt_term on an equal term too (> to >=), clearing voted_for every message (`raft.rs:132`) | seed 0, no-progress (2000/2000) | 25 failed | survived |
| R02 | reject same-term messages as stale (< to <=) (`raft.rs:135`) | seed 0, no-progress (2000/2000) | 27 failed | survived |
| R03 | adopt_term forgets to clear voted_for (`raft.rs:228`) | seed 0, no-progress (1839/2000) | 19 failed | survived |
| R04 | adopt_term does not step down to follower (`raft.rs:230`) | seed 1, two-leaders (613/2000) | 4 failed | election safety |
| R05 | drop the stale-term check in handle_message (`raft.rs:135`) | seed 347, diverged (3/2000) | 4 failed | survived |
| R06 | candidate does not record its vote for itself (`raft.rs:248`) | seed 5, two-leaders (197/2000) | 7 failed | election safety |
| R07 | start_election bumps the term by 2 (`raft.rs:246`) | survived | 12 failed | survived |
| R08 | start_election forgets to reset the election timer (`raft.rs:252`) | seed 0, no-progress (2000/2000) | hang (killed at 180 s) | survived |
| R09 | start_election skips the self-quorum check (single-node cluster) (`raft.rs:254`) **[gap]** | survived | survived | survived |
| R10 | request_votes asks only peers that already answered (`raft.rs:271`) | seed 0, no-progress (2000/2000) | 27 failed | survived |
| R11 | vote_free uses `&&` instead of `\|\|` (`raft.rs:305`) | seed 0, no-progress (2000/2000) | 27 failed | survived |
| R12 | vote_free refuses a repeated request from the candidate we voted for (`raft.rs:305`) **[gap]** | survived | survived | survived |
| R13 | granting a vote does not reset the election timer (`raft.rs:310`) **[gap]** | survived | survived | survived |
| R14 | every vote request resets the election timer, granted or not (`raft.rs:308`) **[gap]** | survived | survived | survived |
| R15 | is_up_to_date uses > (an equal log is not up to date) (`raft.rs:318`) | seed 0, no-progress (2000/2000) | 25 failed | survived |
| R16 | is_up_to_date compares length before last term (`raft.rs:318`) | seed 23, diverged (21/2000) | 5 failed | survived |
| R17 | is_up_to_date compares only the last term, ignores length (`raft.rs:318`) | seed 0, diverged (958/2000) | 3 failed | survived |
| R18 | vote responses are counted in any role (`raft.rs:322`) **[equivalent]** | survived | survived | survived |
| R19 | a duplicated vote is counted twice (`raft.rs:328`) | seed 9, diverged (237/2000) | 3 failed | survived |
| R20 | vote tally off by one (counts self twice) (`raft.rs:331`) | seed 0, two-leaders (1090/2000) | 14 failed | election safety |
| R21 | has_quorum uses >= (half is a majority) (`raft.rs:573`) **[gap]** | survived | survived | survived |
| R22 | has_quorum needs more than n/2+1 (`raft.rs:573`) | survived | 20 failed | survived |
| R23 | has_quorum needs only n/2 (integer division) (`raft.rs:573`) | seed 1, two-leaders (1426/2000) | 24 failed | state machine safety |
| R24 | drop the same-term-leader guard in on_append_entries (`raft.rs:347`) **[equivalent]** | survived | survived | survived |
| R25 | a candidate does not step down on AppendEntries of its term (`raft.rs:357`) | survived | 1 failed: `restarted_voter_does_not_vote_twice_in_one_term` | survived |
| R26 | AppendEntries does not reset the election timer (`raft.rs:359`) | seed 0, no-progress (243/2000) | 1 failed: `leader_keeps_its_term_on_a_reliable_network` | survived |
| R27 | consistency check only tests that prev_log_index exists, not its term (`raft.rs:361`) | seed 2, diverged (1005/2000) | 9 failed | log matching |
| R28 | hint past our end is last_index + 1 (`raft.rs:376`) | seed 2, no-progress (1532/2000) | 8 failed | survived |
| R29 | hint is the first index of the conflicting term, not the one before (`raft.rs:387`) | seed 7, no-progress (63/2000) | 5 failed | survived |
| R30 | drop the commit-index clamp on the hint (`raft.rs:398`) **[equivalent]** | survived | survived | survived |
| R31 | always truncate after prev_log_index, even without a conflict (`raft.rs:409`) | seed 0, diverged (1385/2000) | 7 failed | survived |
| R32 | on conflict overwrite in place, keep the stale tail (`raft.rs:415`) | seed 30, diverged (20/2000) | 5 failed | survived |
| R33 | on conflict truncate one entry too late (`raft.rs:415`) | seed 0, diverged (1246/2000) | 9 failed | log matching |
| R34 | merge_entries reports our last index instead of the last entry the message covered (`raft.rs:421`) | seed 9, diverged (258/2000) | 3 failed | survived |
| R35 | follower commits up to leader_commit, past what it holds (`raft.rs:430`) | seed 0, diverged (255/2000) | 5 failed | survived |
| R36 | follow_commit uses max instead of min (`raft.rs:430`) | seed 0, diverged (992/2000) | 9 failed | survived |
| R37 | follow_commit uses >= (re-applies nothing new) (`raft.rs:431`) **[equivalent]** | survived | survived | survived |
| R38 | send_append does not clamp next_index to the log (`raft.rs:453`) **[equivalent]** | survived | survived | survived |
| R39 | batch end off by one (max_batch - 1 entries) (`raft.rs:454`) | seed 7, no-progress (323/2000) | survived | survived |
| R40 | pipelining advances next_index to last, not last + 1 (`raft.rs:466`) | survived | 2 failed | survived |
| R41 | probing still advances next_index on send (`raft.rs:465`) **[equivalent]** | survived | survived | survived |
| R42 | leader sends its last index as leader_commit (`raft.rs:475`) | seed 2, diverged (889/2000) | 22 failed | survived |
| R43 | match_index can move backwards on a late response (`raft.rs:489`) | survived | 1 failed: `late_success_response_does_not_move_match_index_backwards` | survived |
| R44 | match_index not clamped to the leader's log (`raft.rs:489`) **[equivalent]** | survived | survived | survived |
| R45 | after a success, send more only if two or more entries wait (`raft.rs:499`) **[equivalent]** | survived | survived | survived |
| R46 | a rejection may retry below the known match (`raft.rs:512`) **[equivalent]** | survived | survived | survived |
| R47 | retry point is the hint itself (off by one) (`raft.rs:512`) **[equivalent]** | survived | survived | survived |
| R48 | a rejection that does not move next_index still resends (`raft.rs:513`) **[equivalent]** | survived | survived | survived |
| R49 | a rejection does not enter probing (`raft.rs:515`) **[equivalent]** | survived | survived | survived |
| R50 | advance_commit skips the last index (exclusive range) (`raft.rs:527`) | survived | 18 failed | survived |
| R51 | advance_commit counts replicas of old-term entries (Figure 8) (`raft.rs:528`) | survived | 5 failed | survived |
| R52 | advance_commit continues instead of breaking at an old-term entry (`raft.rs:530`) **[equivalent]** | survived | survived | survived |
| R53 | advance_commit scans upwards (commits lowest N, stops at first old term) (`raft.rs:527`) | seed 0, no-progress (1894/2000) | 10 failed | survived |
| R54 | replicas_of uses > (off by one) (`raft.rs:542`) | survived | 19 failed | survived |
| R55 | replicas_of forgets to count the leader (`raft.rs:542`) | survived | 15 failed | survived |
| R56 | replicas_of counts the leader twice (`raft.rs:542`) | seed 5, diverged (640/2000) | 20 failed | state machine safety |
| R57 | apply one entry past the commit index (`raft.rs:548`) | seed 0, diverged (668/2000) | 12 failed | survived |
| R58 | the term is not persisted (`raft.rs:193`) | seed 5, two-leaders (107/2000) | 11 failed | election safety |
| R59 | the newest log entry is not persisted (ack before fsync) (`raft.rs:195`) | seed 7, diverged (250/2000) | 10 failed | survived |
| R60 | a deposed leader keeps its stale election deadline (`raft.rs:235`) **[equivalent]** | survived | survived | survived |
| R61 | new leader assumes every follower holds its whole log (`raft.rs:285`) | seed 0, no-progress (1022/2000) | 9 failed | survived |
| R62 | new leader appends no no-op (`raft.rs:293`) | survived | 16 failed | survived |
| R63 | propose waits for the heartbeat instead of sending at once (`raft.rs:183`) | survived | 10 failed | survived |
| R64 | candidate wakes at the later deadline (vote resends never happen) (`raft.rs:170`) **[equivalent]** | survived | survived | survived |
| R65 | election timeout is not randomized (`raft.rs:299`) | seed 1, no-progress (1346/2000) | 6 failed | survived |
| R66 | a success response does not advance the commit index (`raft.rs:500`) | survived | 19 failed | survived |
| R67 | a stale RequestVote is answered granted: true (`raft.rs:563`) | seed 54, diverged (51/2000) | 2 failed | election safety |

## Score at 10:49

All 67 raft mutants compiled. 47 were killed by at least one layer, 20 survived. After going through the survivors one by one, 15 of them are equivalent: on a correct cluster they behave the same, or differ only in speed or message count. That leaves 52 mutants that are real bugs.

**Score: 47 / 52 = 90.4% killed.** (Raw, counting the equivalent ones as misses: 47 / 67 = 70.1%.)

Per layer, out of the 52:

| layer | killed | alone |
|---|---|---|
| sweep | 35 (67.3%) | 1 (R39) |
| props | 46 (88.5%) | 12 (R07, R22, R25, R40, R43, R50, R51, R54, R55, R62, R63, R66) |
| explore | 9 (17.3%) | 0 |

The two layers are complementary rather than redundant. Props carries most of the weight: its checker runs after every node step and knows rules like "a leader only commits onto an entry of its own term", while the sweep only sees what a client or an applied entry can show. The one mutant only the sweep caught (R39, a batch of `max_batch - 1` entries) needs `max_batch = 1`, which the sweep draws per seed and props never uses. R07 (term bumped by 2) is harmless for safety; props kill it only because scripted tests assert exact term numbers, so I count it as killed but would not lean on it. The explorer never caught anything the other two missed; its bound (9 steps, one proposal) is too small to build the multi-term logs most of these bugs need.

Of the 35 sweep kills, 14 came only from the liveness check (`no-progress`): R01, R02, R03, R08, R10, R11, R15, R26, R28, R29, R39, R53, R61, R65. Most are elections that never finish or a follower that can never catch up.

The built-in `commit-old-term` bug and its twin R51 (drop the Figure 8 term check) both pass 2000 sweep seeds. I ran the unmutated tree with `--bug commit-old-term --seeds 20000`: the first failing seed is 3293, and only 3 of 20000 fail. Props catch R51 in 5 tests right away.

## Do the checks carry weight?

Two experiments.

First, for every raft mutant the sweep killed on safety, I switched off the checks that fired (with the checker mutants below stacked on top) and swept again. 20 of the 21 were still caught, every one by linearizability. The margins got thin, though. Failing seeds before and after, with the new first seed: R35 255 to 3 (seed 913), R42 889 to 2 (seed 874), R36 992 to 4 (seed 1368), R34 258 to 6 (seed 643), R16 21 to 3 (seed 313), R05 3 to 2 (seed 667). R32 (overwrite a conflicting entry in place and keep the stale tail) was caught only by state machine safety; without it, 2000 seeds pass.

Second, I mutated the checkers themselves and ran the sweep against each built-in bug, plus once with no bug to look for false alarms. Cells show first seed, kind, and failing seeds out of 2000.

| id | checker mutant | none | forget-vote | skip-log-check | commit-old-term | trust-leader-commit | stale-read |
|---|---|---|---|---|---|---|---|
| baseline | unmutated | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C01 | disable election safety (TwoLeaders) (`sim.rs:831`) | clean | 87, diverged (7) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C02 | disable state machine safety (Diverged) (`sim.rs:850`) | clean | 87, two-leaders (45) | 1, not-linearizable (1233) | missed | 1425, not-linearizable (2) | 4, not-linearizable (522) |
| C03 | disable the linearizability check (`sim.rs:1221`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | missed |
| C04 | disable the liveness check (NoProgress) (`sim.rs:1225`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C05 | state machine safety compares only entry terms (`sim.rs:850`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C06 | linearizability model accepts any read (`linearize.rs:131`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | missed |
| C07 | real-time order treats equal timestamps as ordered (`linearize.rs:95`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C08 | unknown-outcome puts are assumed never to happen (`linearize.rs:112`) | 5, not-linearizable (300) | 5, not-linearizable (327) | 0, diverged (1530) | 5, not-linearizable (302) | 4, diverged (495) | 4, not-linearizable (720) |
| C09 | liveness needs only a leader at the end, no client op after faults (`sim.rs:1227`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C10 | liveness needs a client op after faults, not a leader at the end (`sim.rs:1227`) | clean | 87, two-leaders (45) | 0, diverged (1500) | missed | 4, diverged (248) | 4, not-linearizable (522) |
| C11 | state machine re-executes a retried command (no exactly-once) (`sim.rs:407`) | 2, not-linearizable (350) | 2, not-linearizable (392) | 0, diverged (1578) | 2, not-linearizable (346) | 2, not-linearizable (546) | 0, not-linearizable (984) |

What I read from this:

- Election safety (C01) is not the only thing standing between `forget-vote` and a green run, but it does most of the work: without it, 7 seeds fail on divergence instead of 45 on two leaders.
- State machine safety (C02) is load-bearing for `trust-leader-commit`: without it only 2 seeds fail, the first at 1425.
- Linearizability (C03, C06) is the only check that sees `stale-read`. Either mutant makes it pass all 2000 seeds.
- The liveness check (C04, C09, C10) catches none of the built-in bugs, since they are all safety bugs, but it is the only thing that killed 14 of the raft mutants above.
- C05 (compare only the term of applied entries) changed nothing. Two different entries with the same term at the same index need two leaders in one term, and that is caught first.
- C07 (equal timestamps count as ordered) changed nothing in 2000 seeds and raised no false alarm. The sweep never seems to produce a return and an invoke at the same millisecond on one key where it matters. `linearize.rs` has a unit test for exactly that case.
- C08 and C11 make the checker too strict or the state machine wrong, and both fire with no bug at all (300 and 350 seeds). That is the result I wanted: the clean baseline is not clean because the checker is asleep. Unknown-outcome writes really do get read, and retried commands really do arrive twice.

## Survivors

I reran every survivor's sweep and compared the totals for the 2000 seeds with the unmutated tree (15,102,659 messages, 20,024 leaders elected, 958,971 client ops ok). I also ran the unit tests in `raft.rs`, which are not one of the three layers, to see whether they cover the hole.

### Equivalent (15)

For R09, R21, R24, R37, R38, R44 and R52 the totals were identical to the baseline, digit for digit. R09 and R21 are not equivalent in general, see the gaps below.

- R24: the guard against a second leader in the same term is only reachable with a bug switched on.
- R37: `>=` instead of `>` before applying; `apply_committed` has nothing new to do on equality.
- R38: `next_index` never exceeds `last_index + 1`: sends set it to `last + 1`, successes raise it to `match + 1 <= last + 1`, rejections only lower it. The clamp is defensive.
- R44: a follower's success index comes from a message of the leader's current term, and the leader's log only grows within a term, so it is never past the leader's end.
- R52: terms never decrease along the log, so `continue` past an old-term entry finds nothing `break` would have missed.
- R18: a leader that gets a late vote reruns `become_leader` and appends a second no-op. A follower cannot collect a majority of late grants because the real leader already holds a majority of the votes of that term. Safe, slightly wasteful (20,067 leaders).
- R30: the commit-index clamp on the rejection hint only saves round trips (15,162,573 messages). A unit test pins it.
- R41, R45, R46, R47, R48, R49: retry and pipelining choices on the leader. All converge, they just send more or less (R48: 15,435,634 messages; R45: 958,971 ops ok became 938,966). Unit tests catch five of these six; only R45 is invisible to every test.
- R60: a deposed leader keeps its old election deadline and campaigns right away. Not a Figure 2 rule; in this workload it slightly increased throughput (972,351 ops ok).
- R64: a candidate never resends RequestVote, so a lost request costs a full election timeout. That resend is an optimization of this implementation; the unit test `candidate_resends_vote_requests_to_peers_that_have_not_answered` pins it.

### Real gaps (5)

- R09: single-node cluster never elects itself. The sweep, props and explorer never run a 1-node cluster. `musyawarah replay --nodes 1` fails on seed 0 (no-progress); the unmutated tree is clean on seeds 0 to 49. The unit test `single_node_elects_itself_and_commits_alone` catches it.
- R21: `count * 2 >= cluster`: half the cluster counts as a majority. Identical to correct code for 3 and 5 nodes, split brain for even sizes, and nothing in the harness uses an even size. `musyawarah replay --nodes 4` finds two leaders in term 4 on seed 5; the unmutated tree is clean on seeds 0 to 299. No unit test catches it.
- R12: a voter refuses a repeated RequestVote from the candidate it already voted for. If the grant is lost, the resend is refused and the candidate loses the vote. Liveness only; totals are almost flat (19,948 leaders) because the sweep's liveness check is "one op completes after faults stop".
- R13: granting a vote does not reset the election timer (Figure 2 says it must). Elections went from 20,024 to 23,066 (+15%) and ops ok from 958,971 to 948,540, yet every check passed.
- R14: every RequestVote of the current term resets the timer, granted or not. Ops ok dropped to 935,084 and unknown outcomes rose from 5,132 to 5,513. Again only liveness, again invisible.

All five gaps are either about cluster sizes the harness never tries or about liveness, which the harness measures very coarsely. No surviving mutant breaks safety on the 5-node configuration the sweep runs.

## What I would add

This was the plan after the first run. The last section says what came of each item.

1. Run other cluster sizes. A sweep shape with `--nodes 4` and one with `--nodes 1` (or 3) kills R21 and R09; I measured both with `replay`.
2. Check the Figure 8 rule inside the simulator, the way the props checker already does: a leader may move its commit index only onto an entry of its own term. Props kill R51 with this rule; the sweep needs about 3300 seeds to stumble on the same bug through divergence.
3. A stricter liveness window. Stop issuing new client ops about a second before the end, then require every op invoked after faults stop to complete and every live node's commit index to reach the leader's last index. R50, R54, R62 and R66 all leave the newest entry uncommitted until another proposal arrives; props kill them, the sweep cannot.
4. Keep a minority down through the liveness window on some seeds. With all five nodes back up, R22 (needs 4 of 5) and R55 (leader does not count itself) look healthy; props kill both.
5. An efficiency budget. Store the 2000-seed totals (leaders elected, client ops ok, messages) and fail on a drift beyond a few percent. That would turn R13 (+15% elections) and R14 (-2.5% ops) into failures, and flag the performance-only mutants without calling them safety bugs.
6. A scripted props test for the lost-grant resend (R12): drop the first granted RequestVoteResp, deliver the resent RequestVote, and expect a second grant and a leader in the same term.

## Reproduce

From the repo root, with the toolchain on PATH:

```sh
export PATH="/opt/homebrew/opt/rustup/bin:$PATH"
python3 scripts/mutate.py --scratch /tmp/musyawarah-mutants --fresh
python3 scripts/mutate.py --scratch /tmp/musyawarah-mutants --cross
```

The script never writes to the repo. It copies it (without `target/`) into `<scratch>/src`, builds into `<scratch>/target` with `CARGO_BUILD_JOBS=2`, sweeps with `--jobs 2`, and writes `results.jsonl`, `cross.jsonl` and `results.md` in the scratch directory. A rerun resumes where it stopped; `--only R13,R14` reruns single mutants and `--no-explore` skips the slowest layer.

On my laptop the main run (baseline plus 78 mutants) took 2944 s. A raft mutant averaged 41 s (R08 alone took 242 s because its props run hung), a checker mutant 14 s for its six sweeps. The cross run took 282 s.

Each mutant is anchored to an exact snippet of the source. When the code moves on, a mutant whose snippet no longer matches is reported as `anchor-missing` instead of being applied somewhere else. Against the tree as it was when I finished, R58, C02, C05, C09 and C10 already no longer match, because `persistent()`, `check_applied` and the liveness check have changed since the snapshot.

## After closing the gaps

Everything in this section is measured on the tree as of 13:16 on 2026-12-04, not on the 10:49 snapshot. The sweep it talks about is the one CI runs now: the default 5-node shape plus `make sweep-shapes` at 1, 3 and 4 nodes, with the `old-term-commit`, `stuck-op` and `commit-lag` checks on top of `lost-commit` and `apply-order`.

Five of the six items on the list above got built. Every gap mutant from the first run is now killed, and every mutant that only the property suite caught on a liveness or Figure 8 rule is now caught by the sweep as well. Sweep cells are first failing seed, kind, and failing seeds out of 2000, as before.

| id | mutant | what closed it | caught now by | sweep now |
|---|---|---|---|---|
| R09 | single-node cluster never elects itself | sweep at 1 node; props test `single_node_cluster_elects_itself_and_commits_alone` | sweep at 1 node, props | seed 0, no-progress (2000/2000) at 1 node; survives at 5 |
| R21 | `count * 2 >= cluster`, half is a majority | sweep at 4 nodes; props test `even_sized_clusters_need_more_than_half` | sweep at 4 nodes, props | seed 5, two-leaders (1281/2000: 983 lost-commit, 236 two-leaders, 62 diverged) at 4 nodes; survives at 5 |
| R51 | advance_commit counts replicas of old-term entries (Figure 8) | the `old-term-commit` check: a leader may move its commit index only onto an entry of its own term | sweep, props | seed 0, old-term-commit (440/2000) |
| R50 | advance_commit skips the last index | strict liveness: clients stop 1,500 ms before the end; `stuck-op` and `commit-lag` | sweep, props | seed 0, commit-lag (2000/2000) |
| R54 | replicas_of uses > | strict liveness | sweep, props | seed 0, commit-lag (2000/2000) |
| R62 | new leader appends no no-op | strict liveness, with the leader crash in the quiet tail | sweep, props | seed 6, commit-lag (165/2000) |
| R66 | a success response does not advance the commit index | strict liveness | sweep, props | seed 0, commit-lag (1999/2000) |
| R22 | has_quorum needs more than n/2+1 | quiet-phase faults: on 30% of seeds the (n-1)/2 least up-to-date followers stay crashed or cut off through the recovery | sweep, props | seed 0, no-progress (589/2000: 449 no-progress, 132 commit-lag, 8 stuck-op) |
| R55 | replicas_of forgets to count the leader | quiet-phase faults | sweep, props | seed 0, no-progress (589/2000: 429 no-progress, 148 commit-lag, 12 stuck-op) |
| R12 | vote_free refuses a repeated request from the candidate we voted for | props test `lost_grant_is_granted_again_on_the_resent_request` | props | survived |
| R13 | granting a vote does not reset the election timer | props test `granting_a_vote_restarts_the_voters_election_timer` | props | survived |
| R14 | every vote request resets the election timer, granted or not | props tests `rejecting_a_stale_candidate_leaves_the_voters_election_timer_alone` and `rejecting_a_second_candidate_leaves_the_voters_election_timer_alone` | props (and the sweep, barely) | seed 594, no-progress (1/2000) |

The quiet-phase faults draw from their own random stream, seeded from the seed alone, so adding them left the fault, network, node and client streams exactly as they were. They hold followers only. A held leader would keep leading its side forever, since there is no CheckQuorum, and so would a candidate, which can still win with votes already in flight when the cut comes; clients that follow redirects to it never get through. The first version could hold an isolated candidate, and seed 35681 failed correct Raft exactly that way. Of the other seeds with 3 nodes or more, 30% crash the leader within 100 ms of the clients stopping and restart it 5 to 50 ms later, so whoever leads next has entries only its own no-op can commit. That is most likely where R62's 165 seeds come from: without its no-op, the new leader has no entry of its own term to commit, and no client proposal is coming to give it one.

The new scripted tests in `raft_props.rs` also fail six mutants I had called equivalent: R18 (`late_grants_do_not_make_a_leader_start_over`), R41, R45 and R49 (all three `success_that_ends_a_probe_sends_the_one_entry_still_waiting`), R60 (`deposed_leader_gets_a_fresh_election_timer`) and R64 (`lost_grant_is_granted_again_on_the_resent_request` and `rejecting_a_second_candidate_leaves_the_voters_election_timer_alone`). I still count them as equivalent. They are safe and live either way, and the tests pin choices of this implementation, the same way exact term numbers pin R07. R26, killed in the first run already, now also fails `heartbeats_keep_restarting_the_followers_election_timers`.

### Score now

All 52 non-equivalent mutants are killed by at least one layer: 52 / 52. Counting the equivalent ones as misses, 58 / 67 = 86.6%, with R18, R41, R45, R49, R60 and R64 now among the kills.

Nine mutants survive every layer, all of them from the equivalent list: R24, R30, R37, R38, R44, R46, R47, R48 and R52. The reasons in [Survivors](#survivors) still hold for each. In the first run, unit tests in `raft.rs` (not one of the three layers) already pinned R30, R46, R47 and R48.

The sweep at 5 nodes now kills R22, R50, R51, R54, R55, R62 and R66 by itself, which props had to do alone before. R14 trips it on a single seed, which I would not lean on. R39 is still the one mutant only the sweep catches, and R07, R25, R40, R43 and R63 are still caught by props alone.

### How I checked

I did not rerun the whole table. In a scratch copy of the 13:16 tree, `scripts/mutate.py --only ... --no-explore` reran the 34 mutants whose status could have changed: the five gaps, the seven the sweep missed but props caught on a liveness or Figure 8 rule, all fifteen equivalents, the other props-only and sweep-only kills (R07, R25, R39, R40, R43, R63), and R26. Each of R12, R13 and R14 fails exactly the test written for it, listed in the table. The script sweeps only the default 5-node shape, so for R09 and R21 I applied the patch to the same scratch copy by hand and ran `musyawarah sweep --seeds 2000 --jobs 2 --nodes 1` and `--nodes 4`. The control runs of the unmutated copy at 1 and 4 nodes were clean. The other 33 raft mutants were killed by both the sweep and props in the first run; both layers have only grown stricter since, but I have not rerun them, nor the explorer column, nor the checker mutants. R58 is among those 33 and can no longer be applied: it, C02, C05, C09 and C10 still report `anchor-missing` against today's code.

### The tester had a bug

Closing the gaps found a bug in the simulator, not in Raft. Every op numbers its attempts from 1, and the client's timeout and resend timers matched on the attempt number alone. A timer an earlier op left in the queue could fire during a later op at the same attempt number and count as that op's timeout, so clients retried for no reason and sometimes gave up early. Seed 224 showed it once the stricter liveness checks were in. The timers now match on `(seq, attempt)`.

That fix changed every seed's run, with the first difference at a median of about 348 ms of virtual time, so every seed number quoted on this page and elsewhere moved. On 20,000 seeds of correct Raft, ops with an unknown outcome fell from 29,355 to 20,629. `stale-read` dropped from about 27% of seeds to about 20%: part of what the linearizability check had been catching was clients the bug sent wandering to deposed leaders. The first run's survivor totals above (15,102,659 messages and so on) come from the old client model and cannot be compared with today's.

`commit-old-term` changed the most, for a different reason. It used to fail only through its damage, on 0.05% of seeds with the first at 647; with the direct `old-term-commit` check it fails on 23.95% of seeds, the first at seed 0.

Correct Raft passes 300,000 seeds at each of 1, 3, 4 and 5 nodes. Over 30,000 seeds the hunt catches every built-in bug: `forget-vote` at seed 5 (two-leaders), `skip-log-check` at 1 (lost-commit), `commit-old-term` at 0 (old-term-commit), `trust-leader-commit` at 0 (diverged) and `stale-read` at 7 (not-linearizable). Over 10,000 seeds at 5 nodes they fail on 2.69%, 75.36%, 23.95%, 10.80% and 19.91% of seeds.

### Not built: a drift check

Item 5, an efficiency budget, I left out on purpose. It would store per-shape totals for 2000 seeds (leaders elected, ops completed, messages) and fail on a drift of a few percent, which would have flagged R13 and R14 as numbers. The client timer fix is the argument against it: a simulator change that fixes a real bug moves every one of those totals, and so does any new fault or any change to a stream. A baseline that has to be re-recorded after each such change stops telling me anything. R13 and R14 are caught instead by tests that check the rule directly, and the remaining equivalents differ only in speed, which is not something I want CI to fail on.
