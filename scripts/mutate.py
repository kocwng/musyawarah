#!/usr/bin/env python3
"""
Mutation testing for Musyawarah: who tests the tester?

Copies the repo (without target/) into a scratch directory, then for each
hand-written mutant patches one file in that copy, rebuilds, and runs the
three test layers against it:

  sweep    musyawarah sweep --seeds N --jobs J (the simulator and its checks)
  props    cargo test --release --test raft_props (black-box property suite)
  explore  the README bound of the exhaustive explorer (ignored unit test)

Raft mutants (core/src/raft.rs) run all three layers. Checker mutants
(core/src/sim.rs, core/src/linearize.rs) only matter to the sweep, so they
run the sweep once per built-in bug, plus once with no bug to see whether
the weakened or stricter checker raises false alarms.

With --cross (after a full run), every raft mutant the sweep killed is
re-swept with the checks that caught it switched off (C01..C04 on top), to
see whether another check still catches it.

The real repo is never written to. Run from the repo root:

  python3 scripts/mutate.py --scratch /tmp/musyawarah-mutants
  python3 scripts/mutate.py --scratch DIR --only R01,R02 --no-explore
  python3 scripts/mutate.py --scratch DIR --cross     # after a full run

Results go to DIR/results.jsonl (one line per mutant, resumable: mutants
already in the file are skipped unless --fresh) and DIR/results.md.
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time

RAFT = "core/src/raft.rs"
SIM = "core/src/sim.rs"
LIN = "core/src/linearize.rs"

BUGS = ["none", "forget-vote", "skip-log-check", "commit-old-term", "trust-leader-commit", "stale-read"]

# (id, file, find, replace, description, nth occurrence of `find`)
MUTANTS = [
    # ---- terms -------------------------------------------------------------
    ("R01", RAFT, "if msg.term() > self.term {", "if msg.term() >= self.term {",
     "adopt_term on an equal term too (> to >=), clearing voted_for every message"),
    ("R02", RAFT, "if msg.term() < self.term {", "if msg.term() <= self.term {",
     "reject same-term messages as stale (< to <=)"),
    ("R03", RAFT, "        self.term = term;\n        self.voted_for = None;\n", "        self.term = term;\n",
     "adopt_term forgets to clear voted_for"),
    ("R04", RAFT, "        self.leader_hint = None;\n        self.become_follower(now);\n    }",
     "        self.leader_hint = None;\n    }",
     "adopt_term does not step down to follower"),
    ("R05", RAFT,
     "        if msg.term() < self.term {\n            self.reject_stale(from, &msg);\n            return self.take_output();\n        }\n",
     "", "drop the stale-term check in handle_message"),
    ("R06", RAFT, "        self.voted_for = Some(self.id);\n", "",
     "candidate does not record its vote for itself"),
    ("R07", RAFT, "        self.term += 1;", "        self.term += 2;",
     "start_election bumps the term by 2"),
    ("R08", RAFT, "        self.answered.clear();\n        self.reset_election_timer(now);\n        self.request_votes(now);",
     "        self.answered.clear();\n        self.request_votes(now);",
     "start_election forgets to reset the election timer"),
    ("R09", RAFT,
     "        self.request_votes(now);\n        if self.has_quorum(self.votes.len()) {\n            self.become_leader(now);\n        }\n    }",
     "        self.request_votes(now);\n    }",
     "start_election skips the self-quorum check (single-node cluster)"),
    ("R10", RAFT, ".filter(|p| !self.answered.contains(p))", ".filter(|p| self.answered.contains(p))",
     "request_votes asks only peers that already answered"),
    # ---- voting ------------------------------------------------------------
    ("R11", RAFT, "self.voted_for.is_none() || self.voted_for == Some(candidate)",
     "self.voted_for.is_none() && self.voted_for == Some(candidate)",
     "vote_free uses && instead of ||"),
    ("R12", RAFT, "self.voted_for.is_none() || self.voted_for == Some(candidate)", "self.voted_for.is_none()",
     "vote_free refuses a repeated request from the candidate we voted for"),
    ("R13", RAFT,
     "            self.voted_for = Some(candidate);\n            // §5.2: only a granted vote holds off our own candidacy.\n            self.reset_election_timer(now);\n",
     "            self.voted_for = Some(candidate);\n",
     "granting a vote does not reset the election timer"),
    ("R14", RAFT,
     "        let granted = vote_free && log_ok;\n        if granted {\n            self.voted_for = Some(candidate);\n            // §5.2: only a granted vote holds off our own candidacy.\n            self.reset_election_timer(now);\n        }",
     "        let granted = vote_free && log_ok;\n        self.reset_election_timer(now);\n        if granted {\n            self.voted_for = Some(candidate);\n        }",
     "every vote request resets the election timer, granted or not"),
    ("R15", RAFT, "(last_log_term, last_log_index) >= (self.last_term(), self.last_index())",
     "(last_log_term, last_log_index) > (self.last_term(), self.last_index())",
     "is_up_to_date uses > (an equal log is not up to date)"),
    ("R16", RAFT, "(last_log_term, last_log_index) >= (self.last_term(), self.last_index())",
     "(last_log_index, last_log_term) >= (self.last_index(), self.last_term())",
     "is_up_to_date compares length before last term"),
    ("R17", RAFT, "(last_log_term, last_log_index) >= (self.last_term(), self.last_index())",
     "last_log_term >= self.last_term()",
     "is_up_to_date compares only the last term, ignores length"),
    ("R18", RAFT, "if self.role != Role::Candidate || !self.others.contains(&from) {",
     "if !self.others.contains(&from) {",
     "vote responses are counted in any role"),
    ("R19", RAFT, "if granted && !self.votes.contains(&from) {", "if granted {",
     "a duplicated vote is counted twice"),
    ("R20", RAFT, "if self.has_quorum(self.votes.len()) {", "if self.has_quorum(self.votes.len() + 1) {",
     "vote tally off by one (counts self twice)", 2),
    ("R21", RAFT, "count * 2 > cluster", "count * 2 >= cluster",
     "has_quorum uses >= (half is a majority)"),
    ("R22", RAFT, "count * 2 > cluster", "count > cluster / 2 + 1",
     "has_quorum needs more than n/2+1"),
    ("R23", RAFT, "count * 2 > cluster", "count >= cluster / 2",
     "has_quorum needs only n/2 (integer division)"),
    # ---- follower side -----------------------------------------------------
    ("R24", RAFT, "        if self.role == Role::Leader {\n            /*\n             * Another leader",
     "        if false {\n            /*\n             * Another leader",
     "drop the same-term-leader guard in on_append_entries"),
    ("R25", RAFT, "        self.become_follower(now);\n        self.leader_hint = Some(leader);",
     "        self.leader_hint = Some(leader);",
     "a candidate does not step down on AppendEntries of its term"),
    ("R26", RAFT, "        self.leader_hint = Some(leader);\n        self.reset_election_timer(now);\n",
     "        self.leader_hint = Some(leader);\n",
     "AppendEntries does not reset the election timer"),
    ("R27", RAFT, "if self.term_at(prev_log_index) != Some(prev_log_term) {",
     "if self.term_at(prev_log_index).is_none() {",
     "consistency check only tests that prev_log_index exists, not its term"),
    ("R28", RAFT, "None => self.last_index(),", "None => self.last_index() + 1,",
     "hint past our end is last_index + 1"),
    ("R29", RAFT, "                first.saturating_sub(1)\n", "                first\n",
     "hint is the first index of the conflicting term, not the one before"),
    ("R30", RAFT, "hint.max(self.commit_index.min(prev_log_index.saturating_sub(1)))", "hint",
     "drop the commit-index clamp on the hint"),
    ("R31", RAFT, "        let mut index = prev_log_index;\n        for entry in entries {",
     "        self.log.truncate(to_usize(prev_log_index));\n        let mut index = prev_log_index;\n        for entry in entries {",
     "always truncate after prev_log_index, even without a conflict"),
    ("R32", RAFT,
     "                Some(_) => {\n                    self.log.truncate(to_usize(index - 1));\n                    self.log.push(entry);\n                }",
     "                Some(_) => {\n                    self.log[to_usize(index - 1)] = entry;\n                }",
     "on conflict overwrite in place, keep the stale tail"),
    ("R33", RAFT, "self.log.truncate(to_usize(index - 1));", "self.log.truncate(to_usize(index));",
     "on conflict truncate one entry too late"),
    ("R34", RAFT, "        index\n    }\n\n    fn follow_commit", "        self.last_index()\n    }\n\n    fn follow_commit",
     "merge_entries reports our last index instead of the last entry the message covered"),
    ("R35", RAFT, "let target = leader_commit.min(checked);", "let target = leader_commit;",
     "follower commits up to leader_commit, past what it holds"),
    ("R36", RAFT, "let target = leader_commit.min(checked);", "let target = leader_commit.max(checked);",
     "follow_commit uses max instead of min"),
    ("R37", RAFT, "if target > self.commit_index {", "if target >= self.commit_index {",
     "follow_commit uses >= (re-applies nothing new)"),
    # ---- leader side -------------------------------------------------------
    ("R38", RAFT, "progress.next_index.min(self.last_index() + 1) - 1", "progress.next_index - 1",
     "send_append does not clamp next_index to the log"),
    ("R39", RAFT, "self.last_index().min(prev_log_index + self.max_batch)",
     "self.last_index().min(prev_log_index + self.max_batch - 1)",
     "batch end off by one (max_batch - 1 entries)"),
    ("R40", RAFT, "progress.next_index = last + 1;", "progress.next_index = last;",
     "pipelining advances next_index to last, not last + 1"),
    ("R41", RAFT, "            if !progress.probing {\n                progress.next_index = last + 1;\n            }",
     "            progress.next_index = last + 1;",
     "probing still advances next_index on send"),
    ("R42", RAFT, "            leader_commit: self.commit_index,\n", "            leader_commit: self.last_index(),\n",
     "leader sends its last index as leader_commit"),
    ("R43", RAFT, "progress.match_index = progress.match_index.max(match_index.min(last_index));",
     "progress.match_index = match_index.min(last_index);",
     "match_index can move backwards on a late response"),
    ("R44", RAFT, "progress.match_index = progress.match_index.max(match_index.min(last_index));",
     "progress.match_index = progress.match_index.max(match_index);",
     "match_index not clamped to the leader's log"),
    ("R45", RAFT, "progress.next_index <= last_index;", "progress.next_index < last_index;",
     "after a success, send more only if two or more entries wait"),
    ("R46", RAFT, "let retry = (match_index + 1).max(progress.match_index + 1);", "let retry = match_index + 1;",
     "a rejection may retry below the known match"),
    ("R47", RAFT, "let retry = (match_index + 1).max(progress.match_index + 1);",
     "let retry = match_index.max(progress.match_index + 1);",
     "retry point is the hint itself (off by one)"),
    ("R48", RAFT, "if retry < progress.next_index {", "if retry <= progress.next_index {",
     "a rejection that does not move next_index still resends"),
    ("R49", RAFT, "                progress.probing = true;\n", "",
     "a rejection does not enter probing"),
    ("R50", RAFT, "(self.commit_index + 1..=self.last_index()).rev()", "(self.commit_index + 1..self.last_index()).rev()",
     "advance_commit skips the last index (exclusive range)"),
    ("R51", RAFT,
     "            if self.term_at(n) != Some(self.term) && !self.bugs.commit_old_term {\n                // Terms never decrease along the log, so nothing lower qualifies.\n                break;\n            }\n",
     "", "advance_commit counts replicas of old-term entries (Figure 8)"),
    ("R52", RAFT, "                break;\n            }\n            if self.has_quorum(self.replicas_of(n))",
     "                continue;\n            }\n            if self.has_quorum(self.replicas_of(n))",
     "advance_commit continues instead of breaking at an old-term entry"),
    ("R53", RAFT, "(self.commit_index + 1..=self.last_index()).rev()", "(self.commit_index + 1..=self.last_index())",
     "advance_commit scans upwards (commits lowest N, stops at first old term)"),
    ("R54", RAFT, "p.match_index >= n", "p.match_index > n",
     "replicas_of uses > (off by one)"),
    ("R55", RAFT, "1 + self.progress.values()", "self.progress.values()",
     "replicas_of forgets to count the leader"),
    ("R56", RAFT, "1 + self.progress.values()", "2 + self.progress.values()",
     "replicas_of counts the leader twice"),
    ("R57", RAFT, "while self.last_applied < self.commit_index {", "while self.last_applied <= self.commit_index {",
     "apply one entry past the commit index"),
    ("R58", RAFT, "            term: self.term,\n            voted_for: if self.bugs.forget_vote",
     "            term: 0,\n            voted_for: if self.bugs.forget_vote",
     "the term is not persisted"),
    ("R59", RAFT, "            log: self.log.clone(),\n", "            log: self.log[..self.log.len().saturating_sub(1)].to_vec(),\n",
     "the newest log entry is not persisted (ack before fsync)"),
    ("R60", RAFT, "        if self.role == Role::Leader {\n            self.reset_election_timer(now);\n        }\n        self.role = Role::Follower;",
     "        self.role = Role::Follower;",
     "a deposed leader keeps its stale election deadline"),
    ("R61", RAFT, "let start = Progress { next_index, match_index: 0, probing: false };",
     "let start = Progress { next_index, match_index: next_index - 1, probing: false };",
     "new leader assumes every follower holds its whole log"),
    ("R62", RAFT, "        self.log.push(Entry { term: self.term, cmd: None });\n", "",
     "new leader appends no no-op"),
    ("R63", RAFT, "        self.broadcast_append(now);\n        // A single-node cluster is its own majority.",
     "        // A single-node cluster is its own majority.",
     "propose waits for the heartbeat instead of sending at once"),
    ("R64", RAFT, "self.election_deadline.min(self.heartbeat_deadline)", "self.election_deadline.max(self.heartbeat_deadline)",
     "candidate wakes at the later deadline (vote resends never happen)"),
    ("R65", RAFT, "self.rng.range(ELECTION_MIN_MS, ELECTION_MAX_MS)", "self.rng.range(ELECTION_MIN_MS, ELECTION_MIN_MS)",
     "election timeout is not randomized"),
    ("R66", RAFT, "            self.advance_commit();\n            if send_more {", "            if send_more {",
     "a success response does not advance the commit index"),
    ("R67", RAFT, "                self.send(from, Message::RequestVoteResp { term: self.term, granted: false })",
     "                self.send(from, Message::RequestVoteResp { term: self.term, granted: true })",
     "a stale RequestVote is answered granted: true"),
    # ---- checkers and the simulated state machine ---------------------------
    ("C01", SIM, "                    self.fail(Violation::TwoLeaders { term, first, second: id, at: now });\n",
     "                    let _ = (term, first);\n",
     "disable election safety (TwoLeaders)"),
    ("C02", SIM, "            Some(first) if first != entry => {", "            Some(first) if first != entry && false => {",
     "disable state machine safety (Diverged)"),
    ("C03", SIM, "            if let Err(e) = linearize::check(&self.history) {",
     "            if let Err(e) = linearize::check(&self.history[..0]) {",
     "disable the linearizability check"),
    ("C04", SIM, "        if self.violation.is_none() && self.cfg.fault_until < self.cfg.end {",
     "        if false && self.violation.is_none() && self.cfg.fault_until < self.cfg.end {",
     "disable the liveness check (NoProgress)"),
    ("C05", SIM, "            Some(first) if first != entry => {", "            Some(first) if first.term != entry.term => {",
     "state machine safety compares only entry terms"),
    ("C06", LIN, "Kind::Get(read) => (read == state).then_some(state),", "Kind::Get(_) => Some(state),",
     "linearizability model accepts any read"),
    ("C07", LIN, "matches!(self.ret, Some(at) if at < other.invoke)", "matches!(self.ret, Some(at) if at <= other.invoke)",
     "real-time order treats equal timestamps as ordered"),
    ("C08", LIN, "(Op::Put { value, .. }, Outcome::Unknown) if !read.contains(value) => return None,",
     "(Op::Put { .. }, Outcome::Unknown) => return None,",
     "unknown-outcome puts are assumed never to happen"),
    ("C09", SIM, "if !self.ok_after_faults || !has_leader {", "if !has_leader {",
     "liveness needs only a leader at the end, no client op after faults"),
    ("C10", SIM, "if !self.ok_after_faults || !has_leader {", "if !self.ok_after_faults {",
     "liveness needs a client op after faults, not a leader at the end"),
    ("C11", SIM, "if cmd.seq <= session.last_seq {", "if cmd.seq < session.last_seq {",
     "state machine re-executes a retried command (no exactly-once)"),
]
# The checker mutant that switches off each violation kind.
KIND_CHECK = {"two-leaders": "C01", "diverged": "C02", "not-linearizable": "C03", "no-progress": "C04"}


def sh(cmd, cwd, env, timeout):
    """Run cmd in its own process group; kill the group on timeout."""
    began = time.time()
    p = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, start_new_session=True)
    try:
        out, _ = p.communicate(timeout=timeout)
        return p.returncode, out, time.time() - began, False
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        out, _ = p.communicate()
        return None, out, time.time() - began, True


def locate(text, find, nth):
    pos = -1
    for _ in range(nth):
        pos = text.find(find, pos + 1)
        if pos < 0:
            return None
    return pos


def changed_line(text, find, repl, nth=1):
    """1-based line of the first line the patch actually changes."""
    line = text[:locate(text, find, nth)].count("\n") + 1
    for a, b in zip(find.split("\n"), repl.split("\n")):
        if a != b:
            break
        line += 1
    return line


class Runner:
    def __init__(self, args):
        self.a = args
        self.src = os.path.join(args.scratch, "src")
        self.env = dict(os.environ)
        self.env["CARGO_TARGET_DIR"] = os.path.join(args.scratch, "target")
        self.env["CARGO_BUILD_JOBS"] = str(args.jobs)
        self.env.pop("RUSTFLAGS", None)
        self.cli = os.path.join(args.scratch, "target", "release", "musyawarah")
        self.pristine = {}

    def snapshot(self):
        if os.path.exists(self.src) and not self.a.fresh:
            print(f"reusing snapshot {self.src}")
        else:
            shutil.rmtree(self.src, ignore_errors=True)
            shutil.copytree(self.a.repo, self.src,
                            ignore=shutil.ignore_patterns("target", "node_modules", ".git"))
            with open(os.path.join(self.a.scratch, "SNAPSHOT_TIME"), "w") as f:
                f.write(time.strftime("%Y-%m-%d %H:%M:%S %Z") + "\n")
        for rel in (RAFT, SIM, LIN):
            path = os.path.join(self.src, rel)
            with open(path) as f:
                self.pristine[rel] = f.read()
            # copytree keeps old mtimes; make cargo rebuild over a stale target.
            os.utime(path)

    def restore(self):
        for rel, text in self.pristine.items():
            path = os.path.join(self.src, rel)
            with open(path) as f:
                if f.read() == text:
                    continue
            with open(path, "w") as f:
                f.write(text)

    def apply(self, patches):
        """patches: list of mutant tuples. Returns {id: line} or raises."""
        self.restore()
        lines = {}
        texts = {}
        for m in patches:
            mid, rel, find, repl = m[0], m[1], m[2], m[3]
            nth = m[5] if len(m) > 5 else 1
            text = texts.get(rel, self.pristine[rel])
            pos = locate(text, find, nth)
            if pos is None or (nth == 1 and text.find(find, pos + 1) >= 0):
                raise ValueError(f"{mid}: anchor not found or not unique in {rel}")
            lines[mid] = changed_line(self.pristine[rel], find, repl, nth)
            texts[rel] = text[:pos] + repl + text[pos + len(find):]
        for rel, text in texts.items():
            with open(os.path.join(self.src, rel), "w") as f:
                f.write(text)
        return lines

    def cargo(self, *args):
        return sh(["cargo", *args], self.src, self.env, 900)

    def build_cli(self):
        rc, out, secs, _ = self.cargo("build", "--release", "-p", "musyawarah-cli")
        return rc == 0, secs, out

    def sweep(self, bug="none"):
        cmd = [self.cli, "sweep", "--seeds", str(self.a.seeds), "--jobs", str(self.a.jobs), "--bug", bug]
        rc, out, secs, hung = sh(cmd, self.src, self.env, self.a.timeout)
        r = {"secs": round(secs, 1)}
        if hung:
            r.update(result="hang", detail=f"killed after {self.a.timeout}s")
            return r
        if rc == 0 and "no violations" in out:
            r["result"] = "survived"
            return r
        m = re.search(r"^first: seed (\d+): (.*)$", out, re.M)
        if rc == 1 and m:
            kinds = {k: int(n) for k, n in re.findall(r"^  (\S+)\s+(\d+)\s+seeds ", out, re.M)}
            seed = int(m.group(1))
            first_kind = None
            for k, seeds in re.findall(r"^  (\S+)\s+\d+\s+seeds (.*)$", out, re.M):
                if str(seed) in [s.strip() for s in seeds.replace("...", "").split(",")]:
                    first_kind = k
            r.update(result="caught", seed=seed, kind=first_kind, kinds=kinds, failing=sum(kinds.values()),
                     detail=m.group(2)[:160])
            return r
        tail = [l for l in out.strip().splitlines() if l.strip()][-3:]
        r.update(result="crash", rc=rc, detail=" | ".join(tail)[:200])
        return r

    def props(self):
        rc, out, _, _ = self.cargo("test", "--release", "-p", "musyawarah", "--test", "raft_props", "--no-run")
        if rc != 0:
            return {"result": "no-compile", "detail": out[-300:]}
        rc, out, secs, hung = self.cargo_timed(["test", "--release", "-p", "musyawarah", "--test", "raft_props",
                                                "--", "--test-threads", str(self.a.jobs)])
        r = {"secs": round(secs, 1)}
        if hung:
            r.update(result="hang", detail=f"killed after {self.a.test_timeout}s")
            return r
        failed = re.findall(r"^test (\S+) \.\.\. FAILED$", out, re.M)
        if rc == 0:
            r["result"] = "survived"
        elif failed:
            r.update(result="caught", failed=failed)
        else:
            tail = [l for l in out.strip().splitlines() if l.strip()][-3:]
            r.update(result="crash", rc=rc, detail=" | ".join(tail)[:200])
        return r

    def explore(self):
        rc, out, _, _ = self.cargo("test", "--release", "-p", "musyawarah", "--lib", "--no-run")
        if rc != 0:
            return {"result": "no-compile", "detail": out[-300:]}
        rc, out, secs, hung = self.cargo_timed(["test", "--release", "-p", "musyawarah", "--lib",
                                                "explore::tests::readme_bound_is_exhausted", "--",
                                                "--ignored", "--exact"])
        r = {"secs": round(secs, 1)}
        if hung:
            r.update(result="timeout", detail=f"killed after {self.a.test_timeout}s")
        elif rc == 0:
            r["result"] = "survived"
        else:
            m = re.search(r'left: Some\(\(\s*"([^"]+)"', out)
            if m:
                r.update(result="caught", detail=m.group(1)[:160])
            else:
                m = re.search(r"panicked at [^\n]*\n([^\n]*)", out)
                r.update(result="caught", detail=("panic: " + m.group(1)) if m else "failed: " + out[-200:])
        return r

    def cargo_timed(self, args):
        return sh(["cargo", *args], self.src, self.env, self.a.test_timeout)


def load(path):
    done = {}
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                if line.strip():
                    rec = json.loads(line)
                    done[rec["id"]] = rec
    return done


def append(path, rec):
    with open(path, "a") as f:
        f.write(json.dumps(rec) + "\n")


def cell_sweep(s):
    if not s:
        return "-"
    if s["result"] == "caught":
        return f"seed {s['seed']}, {s['kind']} ({s['failing']} failing)"
    if s["result"] in ("hang", "crash"):
        return f"{s['result']}: {s.get('detail', '')}"
    return s["result"]


def cell_props(p):
    if not p:
        return "-"
    if p["result"] == "caught":
        return f"{len(p['failed'])} failed: " + ", ".join(p["failed"][:3]) + (", ..." if len(p["failed"]) > 3 else "")
    return p["result"] if p["result"] == "survived" else f"{p['result']}: {p.get('detail', '')}"


def cell_explore(e):
    if not e:
        return "-"
    if e["result"] == "caught":
        return "caught: " + e.get("detail", "")
    return e["result"]


def write_md(scratch, recs, cross):
    lines = ["| id | mutant | sweep | props | explore |", "|---|---|---|---|---|"]
    for r in recs.values():
        if r["id"].startswith("C") or r["id"] == "baseline":
            continue
        if r.get("build") == "no-compile":
            lines.append(f"| {r['id']} | {r['desc']} ({r['file']}:{r['line']}) | did not compile | | |")
            continue
        lines.append(f"| {r['id']} | {r['desc']} ({r['file']}:{r['line']}) | {cell_sweep(r.get('sweep'))} | "
                     f"{cell_props(r.get('props'))} | {cell_explore(r.get('explore'))} |")
    lines += ["", "| id | checker mutant | " + " | ".join(BUGS) + " |", "|---|---|" + "---|" * len(BUGS)]
    for r in recs.values():
        if not (r["id"].startswith("C") or r["id"] == "baseline") or "bugs" not in r:
            continue
        where = f"{r['desc']} ({r['file']}:{r['line']})" if r["id"] != "baseline" else "unmutated"
        cells = []
        for b in BUGS:
            s = r["bugs"].get(b)
            cells.append("-" if not s else (f"seed {s['seed']} {s['kind']}" if s["result"] == "caught" else s["result"]))
        lines.append(f"| {r['id']} | {where} | " + " | ".join(cells) + " |")
    if cross:
        lines += ["", "| raft mutant | checks switched off | sweep without them |", "|---|---|---|"]
        for c in cross.values():
            lines.append(f"| {c['raft']} | {', '.join(c['disabled'])} | {cell_sweep(c['sweep'])} |")
    with open(os.path.join(scratch, "results.md"), "w") as f:
        f.write("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scratch", required=True, help="working directory for the copy, target dir and results")
    ap.add_argument("--repo", default=".", help="repo root to copy (default: current directory)")
    ap.add_argument("--seeds", type=int, default=2000)
    ap.add_argument("--jobs", type=int, default=2, help="sweep threads, test threads and CARGO_BUILD_JOBS")
    ap.add_argument("--timeout", type=int, default=60, help="sweep wall-clock limit; over it counts as a hang")
    ap.add_argument("--test-timeout", type=int, default=180, help="limit for one props or explore run")
    ap.add_argument("--only", default="", help="comma-separated mutant ids")
    ap.add_argument("--no-explore", action="store_true")
    ap.add_argument("--cross", action="store_true", help="re-sweep killed raft mutants with the checks that caught them switched off")
    ap.add_argument("--fresh", action="store_true", help="recopy the repo and discard earlier results")
    a = ap.parse_args()
    a.scratch = os.path.abspath(a.scratch)
    a.repo = os.path.abspath(a.repo)
    if a.scratch.startswith(a.repo + os.sep) or a.scratch == a.repo:
        sys.exit("--scratch must be outside the repo")
    os.makedirs(a.scratch, exist_ok=True)
    results = os.path.join(a.scratch, "results.jsonl")
    cross_path = os.path.join(a.scratch, "cross.jsonl")
    if a.fresh:
        for p in (results, cross_path):
            if os.path.exists(p):
                os.remove(p)

    run = Runner(a)
    run.snapshot()
    done = load(results)
    began = time.time()
    by_id = {m[0]: m for m in MUTANTS}
    only = [x for x in a.only.split(",") if x]

    try:
        if "baseline" not in done and not only:
            run.restore()
            ok, secs, out = run.build_cli()
            if not ok:
                sys.exit("unmutated tree does not build:\n" + out[-2000:])
            rec = {"id": "baseline", "build_secs": round(secs, 1), "bugs": {b: run.sweep(b) for b in BUGS},
                   "props": run.props(), "explore": None if a.no_explore else run.explore()}
            print("baseline", json.dumps(rec))
            if rec["bugs"]["none"]["result"] != "survived" or rec["props"]["result"] != "survived":
                sys.exit("the unmutated tree already fails; fix that first")
            append(results, rec)
            done["baseline"] = rec

        if not a.cross:
            for m in MUTANTS:
                mid, rel, desc = m[0], m[1], m[4]
                if (only and mid not in only) or (mid in done and not only):
                    continue
                t0 = time.time()
                rec = {"id": mid, "file": rel, "desc": desc}
                try:
                    rec["line"] = run.apply([m])[mid]
                except ValueError as e:
                    rec.update(build="anchor-missing", detail=str(e))
                    print(mid, "anchor missing")
                    append(results, rec)
                    continue
                ok, secs, out = run.build_cli()
                if not ok:
                    rec["build"] = "no-compile"
                    print(mid, "no-compile")
                else:
                    rec["build"] = "ok"
                    if rel == RAFT:
                        rec["sweep"] = run.sweep()
                        rec["props"] = run.props()
                        rec["explore"] = None if a.no_explore else run.explore()
                    else:
                        rec["bugs"] = {b: run.sweep(b) for b in BUGS}
                rec["secs"] = round(time.time() - t0, 1)
                print(mid, json.dumps({k: v for k, v in rec.items() if k not in ("desc",)}), flush=True)
                append(results, rec)
                done[mid] = rec
        else:
            cross = load(cross_path)
            killed = [r for r in done.values() if r.get("file") == RAFT and r.get("sweep", {}).get("result") == "caught"]
            for r in killed:
                # Switch off every check that fired for this mutant: does anything else still catch it?
                cids = [KIND_CHECK[k] for k in r["sweep"]["kinds"]]
                key = r["id"] + "+" + "+".join(cids)
                if key in cross or (only and r["id"] not in only):
                    continue
                run.apply([by_id[r["id"]]] + [by_id[c] for c in cids])
                ok, _, _ = run.build_cli()
                rec = {"id": key, "raft": r["id"], "disabled": cids,
                       "sweep": run.sweep() if ok else {"result": "no-compile"}}
                print(key, json.dumps(rec["sweep"]), flush=True)
                append(cross_path, rec)
                cross[key] = rec
    finally:
        run.restore()
        write_md(a.scratch, load(results), load(cross_path))
        print(f"done in {time.time() - began:.0f}s; results in {results}")


if __name__ == "__main__":
    main()
