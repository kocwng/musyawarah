/*
 * Turns a trace (docs/trace-format.md) into something cheap to query by time.
 *
 * State at time t = every event with ev.t <= t applied in order. We keep a
 * full snapshot every SNAP virtual ms, so seeking anywhere means cloning the
 * nearest snapshot and replaying at most SNAP ms of events. Playing forward
 * just keeps applying events to the same state object.
 */

import { t, fmtSec, plainViolation, violationText } from './i18n.js';

export { plainViolation };

export const SNAP = 100;

function initState(trace) {
  const nodes = [null];
  for (let i = 1; i <= trace.nodes; i++) {
    nodes.push({ role: 'follower', term: 0, crashed: false, log: [], commit: 0, roleT: -1e9 });
  }
  const clients = [null];
  for (let c = 1; c <= trace.clients; c++) {
    clients.push({ op: null, phase: null, node: null, result: undefined, t: -1e9, prev: null });
  }
  return { idx: 0, nodes, clients, partition: null, violation: null, maxCommit: 0 };
}

function cloneState(s) {
  return {
    idx: s.idx,
    nodes: s.nodes.map((n) => (n ? { ...n, log: n.log.slice() } : null)),
    clients: s.clients.map((c) => (c ? { ...c } : null)),
    partition: s.partition,
    violation: s.violation,
    maxCommit: s.maxCommit,
  };
}

function applyEvent(s, ev) {
  const n = ev.n != null ? s.nodes[ev.n] : null;
  switch (ev.k) {
    case 'role':
      if (n) {
        if (n.role !== ev.role) n.roleT = ev.t;
        n.role = ev.role;
        n.term = ev.term;
      }
      break;
    case 'log':
      if (n) {
        n.log.length = Math.max(0, ev.from - 1);
        for (const term of ev.terms) n.log.push(term);
        if (n.commit > n.log.length) n.commit = n.log.length;
      }
      break;
    case 'commit':
      if (n) {
        n.commit = ev.index;
        if (ev.index > s.maxCommit) s.maxCommit = ev.index;
      }
      break;
    case 'crash':
      if (n) { n.crashed = true; n.roleT = ev.t; }
      break;
    case 'restart':
      if (n) { n.crashed = false; n.commit = 0; n.role = 'follower'; n.roleT = ev.t; }
      break;
    case 'partition':
      s.partition = ev.groups;
      break;
    case 'heal':
      s.partition = null;
      break;
    case 'op': {
      const c = s.clients[ev.c];
      if (c) {
        if (ev.phase === 'invoke' && c.op && (c.phase === 'ok' || c.phase === 'unknown')) {
          c.prev = { op: c.op, phase: c.phase, result: c.result, node: c.node };
        }
        c.op = ev.op;
        c.phase = ev.phase;
        if (ev.node != null) c.node = ev.node;
        c.result = ev.result;
        c.t = ev.t;
      }
      break;
    }
    case 'violation':
      s.violation = ev;
      break;
  }
}

/* index of the first element with key(el) > t */
function upper(arr, t, key) {
  let lo = 0, hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (key(arr[mid]) <= t) lo = mid + 1; else hi = mid;
  }
  return lo;
}

const fmtGroups = (groups) => groups.map((g) => '{' + g.join(',') + '}').join(' | ');

/* Plain-words line for the event log, or null if the event is noise. The
   line keeps a message key and its params, not text, so the log follows a
   language switch without rebuilding the model. */
function describe(ev, s) {
  switch (ev.k) {
    case 'role': {
      if (ev.t === 0) return null;
      const n = s.nodes[ev.n];
      if (ev.role === 'leader') return { msg: ['ev.leader', { n: ev.n, term: ev.term }], cls: 'leader' };
      if (ev.role === 'candidate') return { msg: ['ev.candidate', { n: ev.n, term: ev.term }] };
      if (n && (n.role === 'leader' || n.role === 'candidate') && !n.crashed) {
        return { msg: ['ev.stepDown', { n: ev.n, term: ev.term }] };
      }
      return null;
    }
    case 'log': {
      const n = s.nodes[ev.n];
      const keep = ev.from - 1;
      if (n && keep < n.log.length) {
        const lost = n.log.length - keep;
        return { msg: ['ev.discard', { n: ev.n, count: lost, keep }] };
      }
      return null;
    }
    case 'commit':
      if (ev.index > s.maxCommit) return { msg: ['ev.commit', { index: ev.index, n: ev.n }], cls: 'minor' };
      return null;
    case 'crash':
      return { msg: ['ev.crash', { n: ev.n }], cls: 'fault' };
    case 'restart':
      return { msg: ['ev.restart', { n: ev.n }], cls: 'fault' };
    case 'partition':
      return { msg: ['ev.split', { groups: fmtGroups(ev.groups) }], cls: 'fault' };
    case 'heal':
      return { msg: ['ev.heal', {}], cls: 'fault' };
    case 'op': {
      const c = `c${ev.c}`;
      if (ev.phase === 'invoke') return { msg: ['ev.send', { c, op: ev.op, node: ev.node }], cls: 'minor' };
      if (ev.phase === 'retry') return { msg: ['ev.retry', { c, op: ev.op, node: ev.node }], cls: 'minor' };
      if (ev.phase === 'ok') {
        const isGet = ev.op.startsWith('get');
        const res = isGet ? ` = ${ev.result == null ? 'nil' : ev.result}` : ' ok';
        return { msg: ['ev.ok', { c, op: ev.op, res, node: ev.node }] };
      }
      if (ev.phase === 'unknown') return { msg: ['ev.unknown', { c, op: ev.op }] };
      return null;
    }
    case 'violation':
      return { msg: ['ev.violation', { raw: ev.text }], cls: 'violation' };
  }
  return null;
}

export function buildModel(trace) {
  const events = trace.events || [];
  const sends = [];
  const sendById = new Map();
  let maxFlight = 0;
  const markers = { elections: [], crashes: [], restarts: [], partitions: [], violation: null };
  const lines = [];
  /* First entry applied at each index (what the simulator's state machine
     safety check compares against), and the first apply that disagreed. */
  const applied = [];
  let conflict = null;

  const v = trace.violation;
  const lastT = events.length ? events[events.length - 1].t : 0;
  /* A history-wide verdict (not-linearizable) has no moment of its own; the
     replay freezes when the read it could not place got its answer. */
  const stale = v && v.kind === 'not-linearizable' ? staleRead(trace) : null;
  const vAt = v ? (v.at != null ? v.at : stale ? stale.get.ret : null) : null;
  const duration = Math.max(1, vAt != null ? vAt : Math.max(trace.end || 0, lastT));

  const s = initState(trace);
  const snaps = [];
  let openPartition = null;
  lines.push({ t: 0, msg: ['ev.start', { n: trace.nodes }], cls: 'minor', idx: 0 });

  for (let i = 0; i < events.length; i++) {
    const ev = events[i];
    while (snaps.length * SNAP < ev.t && snaps.length * SNAP <= duration) {
      snaps.push(cloneState(s));
    }
    if (ev.t > duration) break;
    if (ev.k === 'send') {
      sends.push(ev);
      sendById.set(ev.id, ev);
      const f = ev.deliver - ev.t;
      if (f > maxFlight) maxFlight = f;
    } else if (ev.k === 'lost') {
      /* Arrived at a node that crashed after it was sent: drawn like a drop,
         except that it travels all the way to the dead node. */
      const m = sendById.get(ev.id);
      if (m) m.lost = true;
    } else {
      const line = ev.k === 'violation' && ev.t !== vAt ? null : describe(ev, s);
      if (line) lines.push({ t: ev.t, msg: line.msg, cls: line.cls || '', idx: i });
      if (ev.k === 'role' && ev.role === 'leader') markers.elections.push({ t: ev.t, n: ev.n, term: ev.term });
      else if (ev.k === 'crash') markers.crashes.push({ t: ev.t, n: ev.n });
      else if (ev.k === 'restart') markers.restarts.push({ t: ev.t, n: ev.n });
      else if (ev.k === 'partition') {
        if (openPartition) openPartition.end = ev.t;
        openPartition = { t: ev.t, end: null, groups: ev.groups };
        markers.partitions.push(openPartition);
      } else if (ev.k === 'heal' && openPartition) {
        openPartition.end = ev.t;
        openPartition = null;
      }
    }
    if (ev.k === 'commit' && s.nodes[ev.n]) {
      const n = s.nodes[ev.n];
      for (let idx = n.commit + 1; idx <= Math.min(ev.index, n.log.length); idx++) {
        const term = n.log[idx - 1];
        const first = applied[idx];
        if (!first) applied[idx] = { term, n: ev.n, t: ev.t };
        else if (first.term !== term && !conflict) conflict = { idx, term, n: ev.n, t: ev.t, first };
      }
    }
    applyEvent(s, ev);
    s.idx = i + 1;
  }
  while (snaps.length * SNAP <= duration) snaps.push(cloneState(s));
  for (const p of markers.partitions) if (p.end == null) p.end = duration;
  if (v) {
    markers.violation = { t: vAt != null ? vAt : duration, kind: v.kind, text: v.text };
    if (!lines.some((l) => l.cls === 'violation')) {
      lines.push({ t: markers.violation.t, msg: ['ev.violation', { raw: v.text }], cls: 'violation', idx: events.length });
    }
  }

  /* Ledger shade alternates by term rank among the terms that ever reach a
     log, so neighbouring runs differ even when both terms are odd, and one
     term has one shade on every row. */
  const logTerms = new Set();
  for (const ev of events) if (ev.k === 'log') for (const term of ev.terms) logTerms.add(term);
  const termRank = new Map([...logTerms].sort((a, b) => a - b).map((term, k) => [term, k]));

  const model = { trace, events, sends, maxFlight, duration, snaps, markers, lines, conflict, termRank, stale };
  model.story = v ? story(model) : null;
  return model;
}

/* Rebuild the violation story in the current language (after a switch). */
export function retell(model) {
  if (model && model.trace.violation) model.story = story(model);
}

const sec = (ms) => fmtSec(ms) + '\u00a0s';

/*
 * not-linearizable, read back out of the trace. The checker's text names the
 * get it could not place ("get k2 by c3 at [10064, 10070] returning 3000070");
 * the trace says which node answered it and what else happened to that key:
 * the put that wrote the value, a put that finished after it and before the
 * read began (the overwrite), or an earlier read that already saw a newer
 * value. Returns null when the text names something other than a get.
 */
export function staleRead(trace) {
  const v = trace.violation;
  const m = /get k(\d+) by c(\d+) at \[(\d+), (\d+)\] (?:returned|returning) (nothing|\d+)/.exec(v.text || '');
  if (!m) return null;
  const key = +m[1], client = +m[2], invoke = +m[3], ret = +m[4];
  const value = m[5] === 'nothing' ? null : +m[5];
  const events = trace.events || [];

  /* Every finished op on this key: who, what, [invoke, ret], answering node. */
  const ops = [];
  const open = new Map();
  for (const ev of events) {
    if (ev.k !== 'op') continue;
    const om = /^(get|put) k(\d+)(?: = (\d+))?$/.exec(ev.op);
    if (!om || +om[2] !== key) continue;
    if (ev.phase === 'invoke') open.set(ev.c, { c: ev.c, put: om[1] === 'put', value: om[3] != null ? +om[3] : null, op: ev.op, invoke: ev.t, ret: null, node: null });
    else if (ev.phase === 'ok' || ev.phase === 'unknown') {
      const o = open.get(ev.c) || { c: ev.c, put: om[1] === 'put', value: om[3] != null ? +om[3] : null, op: ev.op, invoke: ev.t };
      open.delete(ev.c);
      if (ev.phase === 'ok') {
        o.ret = ev.t;
        o.node = ev.node;
        if (!o.put) o.value = ev.result == null ? null : ev.result;
      }
      ops.push(o);
    }
  }
  for (const o of open.values()) ops.push(o);

  const get = ops.find((o) => !o.put && o.c === client && o.invoke === invoke && o.ret === ret)
    || { c: client, put: false, value, op: `get k${key}`, invoke, ret, node: null };
  /* The answer on the wire: the client-resp the client acted on. */
  let reply = null;
  for (const ev of events) {
    if (ev.k === 'send' && ev.type === 'client-resp' && ev.to === `c${client}` && ev.deliver === ret && !ev.drop) {
      reply = ev;
      if (ev.from === get.node) break;
    }
  }
  const node = reply ? reply.from : get.node;
  const answeredAt = reply ? reply.t : ret;

  const done = (o) => o.ret != null;
  const precedes = (a, b) => done(a) && a.ret < b.invoke;
  const latest = (list) => list.reduce((a, b) => (!a || b.ret > a.ret ? b : a), null);
  const writer = value == null ? null : ops.find((o) => o.put && o.value === value) || null;

  let over = null, earlier = null;
  if (value == null) {
    over = latest(ops.filter((o) => o.put && precedes(o, get)));
  } else if (writer) {
    over = latest(ops.filter((o) => o.put && o.value !== value && precedes(writer, o) && precedes(o, get)));
    if (!over) {
      earlier = latest(ops.filter((o) => !o.put && o !== get && o.value !== value && precedes(o, get) && precedes(writer, o)));
    }
  }
  const newer = earlier && earlier.value != null ? ops.find((o) => o.put && o.value === earlier.value) || null : null;
  return { key, client, value, get, node, answeredAt, reply, writer, over, earlier, newer, ops: ops.length };
}


/*
 * The violation in plain words, from the trace itself: what broke, which
 * nodes, when it started. `nodes` are the ones to ring in red; `from` is
 * where the story begins, so playback can start a little before it.
 */
function story(model) {
  const { trace, markers, conflict } = model;
  const v = trace.violation;
  const out = { nodes: new Set(), from: null, text: '', invariant: '', index: null };
  if (v.kind === 'two-leaders') {
    const m = /term (\d+)/.exec(v.text);
    const term = m ? +m[1] : null;
    const wins = [];
    for (const e of markers.elections) {
      if (e.term === term && !wins.some((w) => w.n === e.n)) wins.push(e);
    }
    if (wins.length >= 2) {
      const [a, b] = wins;
      out.nodes.add(a.n).add(b.n);
      out.from = a.t;
      out.text = t('st.twoLeaders', { a: a.n, b: b.n, term, ta: sec(a.t), tb: sec(b.t) });
    } else {
      out.text = t('st.twoLeadersOnly', { term });
    }
    out.invariant = t('inv.two-leaders');
  } else if (v.kind === 'diverged') {
    const m = /node (\d+) .*index (\d+)/.exec(v.text);
    if (conflict && (!m || (+m[1] === conflict.n && +m[2] === conflict.idx))) {
      const f = conflict.first;
      out.nodes.add(f.n).add(conflict.n);
      out.from = f.t;
      out.index = conflict.idx;
      out.text = t('st.diverged', {
        a: f.n, termA: f.term, idx: conflict.idx, ta: sec(f.t),
        b: conflict.n, termB: conflict.term, tb: sec(conflict.t),
      });
    } else {
      out.text = violationText(v.text) + '.';
    }
    out.invariant = t('inv.diverged');
  } else if (v.kind === 'lost-commit') {
    out.from = v.at;
    out.text = violationText(v.text) + '.';
    out.invariant = t('inv.lost-commit');
  } else if (v.kind === 'apply-order') {
    out.text = violationText(v.text) + '.';
    out.invariant = t('inv.apply-order');
  } else if (v.kind === 'old-term-commit') {
    out.from = v.at;
    out.text = violationText(v.text) + '.';
    out.invariant = t('inv.old-term-commit');
  } else if (v.kind === 'not-linearizable') {
    const sr = model.stale;
    if (sr) staleStory(model, sr, out);
    else {
      const x = violationText(v.text);
      out.text = x.charAt(0).toUpperCase() + x.slice(1) + '.';
    }
    out.invariant = t('inv.not-linearizable');
  } else if (v.kind === 'no-progress') {
    out.from = trace.faultUntil != null ? trace.faultUntil : null;
    out.text = t('st.noProgress', { from: sec(trace.faultUntil ?? 10000), end: sec(trace.end ?? model.duration) });
    out.invariant = t('inv.no-progress');
  } else if (v.kind === 'stuck-op') {
    out.from = trace.faultUntil != null ? trace.faultUntil : null;
    const x = violationText(v.text);
    out.text = x.charAt(0).toUpperCase() + x.slice(1) + '.';
    out.invariant = t('inv.stuck-op');
  } else if (v.kind === 'commit-lag') {
    out.from = trace.end != null ? trace.end - 1500 : null;
    out.text = violationText(v.text) + '.';
    out.invariant = t('inv.commit-lag');
  } else {
    out.text = violationText(v.text);
  }
  for (const m of (v.text || '').matchAll(/\b(?:n|node )(\d+)\b/g)) {
    const id = +m[1];
    if (id >= 1 && id <= trace.nodes) out.nodes.add(id);
  }
  return out;
}

/* Why a node that answered a read at time t was behind, in one sentence. */
function nodeContext(model, id, at) {
  const st = new Replayer(model).at(at);
  const n = st.nodes[id];
  if (!n || n.role !== 'leader') return '';
  const since = (who, term) => {
    let when = null;
    for (const e of model.markers.elections) if (e.n === who && e.term === term && e.t <= at) when = e.t;
    return when;
  };
  let newest = 0;
  for (let i = 1; i < st.nodes.length; i++) {
    const o = st.nodes[i];
    if (i !== id && !o.crashed && o.role === 'leader' && o.term > n.term && (!newest || o.term > st.nodes[newest].term)) newest = i;
  }
  let maxTerm = n.term;
  for (let i = 1; i < st.nodes.length; i++) maxTerm = Math.max(maxTerm, st.nodes[i].term);
  const group = st.partition && st.partition.find((g) => g.includes(id));
  /* null: not cut off; [] alone; [ids] cut off together with those nodes */
  const cut = group && group.length <= (st.nodes.length - 1) / 2 ? group.filter((x) => x !== id) : null;
  if (newest) {
    const o = st.nodes[newest];
    const when = since(newest, o.term);
    return t('ctx.newer', { id, cut, term: n.term, newest, term2: o.term, since: when != null ? sec(when) : null });
  }
  if (maxTerm > n.term) {
    return t('ctx.moved', { id, cut, term: n.term, maxTerm });
  }
  const first = n.log.indexOf(n.term) + 1;
  if (first > 0 && n.commit < first) {
    const when = since(id, n.term);
    return t('ctx.fresh', { id, term: n.term, at: when != null ? sec(when) : null, first });
  }
  if (n.commit < st.maxCommit) {
    return t('ctx.behind', { id, commit: n.commit, max: st.maxCommit });
  }
  return '';
}

/* Fill `out` for a stale read: who read what from whom, and what it missed. */
function staleStory(model, sr, out) {
  const { get, key, value } = sr;
  const val = (x) => (x == null ? t('sr.nothing') : String(x));
  const who = sr.node != null ? `n${sr.node}` : t('sr.cluster');
  if (sr.node != null) out.nodes.add(sr.node);
  out.stale = sr;
  const parts = [];
  const rows = [];
  const row = (o, extra) => rows.push({
    c: o.c, text: o.put ? o.op : `get k${key} = ${val(o.value)}`, node: o.node,
    t0: o.invoke, t1: o.ret, ...extra,
  });

  const wrote = sr.writer
    ? (sr.writer.ret != null
      ? t('sr.wrote', { c: sr.writer.c, at: sec(sr.writer.ret) })
      : t('sr.triedWrite', { c: sr.writer.c, at: sec(sr.writer.invoke) }))
    : '';
  const answered = (tail) => t('sr.answered', { at: sec(sr.answeredAt), who, c: get.c, key, val: val(value), empty: value == null, tail });
  if (sr.over) {
    parts.push(answered(value == null ? t('sr.neverWritten', { key }) : wrote));
    parts.push(t('sr.over', { key, v: sr.over.value, c: sr.over.c, done: sec(sr.over.ret), began: sec(get.invoke) }));
    out.from = sr.writer && sr.writer.invoke != null ? sr.writer.invoke : sr.over.invoke;
    if (sr.writer) row(sr.writer, { role: 'old' });
    row(sr.over, { role: 'new' });
  } else if (sr.earlier) {
    const e = sr.earlier;
    parts.push(t('sr.earlier', {
      at: sec(e.ret), c: e.c, key, node: e.node, got: val(e.value), value,
      wc: sr.writer ? sr.writer.c : null, wdone: sr.writer ? sec(sr.writer.ret) : null,
    }));
    parts.push(t('sr.backTo', { at: sec(sr.answeredAt), who, later: e.c === get.c, c: get.c, value }));
    out.from = sr.writer ? sr.writer.invoke : e.invoke;
    if (sr.writer) row(sr.writer, { role: 'old' });
    if (sr.newer && sr.newer !== sr.writer) row(sr.newer, { role: 'new' });
    row(e, { role: 'read' });
    if (e.node != null) {
      const ctx = nodeContext(model, e.node, e.ret - 1);
      if (ctx) parts.push(t('ctx.atFirst', { ctx }));
    }
  } else {
    parts.push(answered(wrote));
    parts.push(t('sr.noOrder', { n: sr.ops, key }));
    out.from = sr.writer ? sr.writer.invoke : get.invoke;
    if (sr.writer) row(sr.writer, { role: 'old' });
  }
  if (sr.node != null) {
    const ctx = nodeContext(model, sr.node, sr.answeredAt);
    if (ctx && !parts.some((p) => p.endsWith(ctx))) parts.push(ctx);
  }
  row(get, { role: 'stale', node: sr.node });
  out.text = parts.join(' ');
  out.hist = rows;
}

/* Stateful cursor: cheap when time moves forward, snapshot-based on seeks. */
export class Replayer {
  constructor(model) {
    this.m = model;
    this.cur = null;
    this.curT = -1;
  }

  at(t) {
    const { snaps, events } = this.m;
    const k = Math.max(0, Math.min(snaps.length - 1, Math.floor(t / SNAP)));
    if (!this.cur || t < this.curT || snaps[k].idx > this.cur.idx) {
      this.cur = cloneState(snaps[k]);
    }
    const s = this.cur;
    while (s.idx < events.length && events[s.idx].t <= t) {
      applyEvent(s, events[s.idx]);
      s.idx++;
    }
    this.curT = t;
    return s;
  }
}

/*
 * Messages to draw at time t: {ev, p (0..1 progress), fade (1 in flight,
 * then down to 0 over `persist` ms after arrival or, for drops, halfway).
 */
export function inFlight(model, t, persist = 0) {
  const { sends, maxFlight } = model;
  const out = [];
  const hi = upper(sends, t, (e) => e.t);
  for (let i = hi - 1; i >= 0; i--) {
    const e = sends[i];
    if (e.t < t - maxFlight - persist) break;
    const span = Math.max(1, e.deliver - e.t);
    const p = Math.max(0, (t - e.t) / span);
    const stop = e.drop ? e.t + span / 2 : e.t + span;
    if (t <= stop) out.push({ ev: e, p, fade: 1 });
    else if (persist > 0 && t < stop + persist) out.push({ ev: e, p, fade: 1 - (t - stop) / persist });
  }
  return out;
}

/* Number of log lines with t <= time. */
export function lineCount(model, t) {
  return upper(model.lines, t, (l) => l.t);
}

/*
 * Nodes to point at when a violation shows. Two leaders: every leader sharing
 * a term. Diverged: nodes whose committed entries disagree with the majority.
 * Plus, always, any node named in the text ("n3" or "node 3").
 */
export function offenders(state, violation) {
  const bad = new Set();
  if (!violation) return bad;
  const nodes = state.nodes;
  if (violation.kind === 'two-leaders') {
    const byTerm = new Map();
    for (let i = 1; i < nodes.length; i++) {
      const n = nodes[i];
      if (n.role === 'leader' && !n.crashed) {
        if (!byTerm.has(n.term)) byTerm.set(n.term, []);
        byTerm.get(n.term).push(i);
      }
    }
    for (const ids of byTerm.values()) if (ids.length > 1) ids.forEach((id) => bad.add(id));
  } else if (violation.kind === 'diverged') {
    let maxIdx = 0;
    for (let i = 1; i < nodes.length; i++) maxIdx = Math.max(maxIdx, nodes[i].commit);
    for (let idx = 1; idx <= maxIdx; idx++) {
      const votes = new Map();
      for (let i = 1; i < nodes.length; i++) {
        const n = nodes[i];
        if (n.commit >= idx && n.log.length >= idx) {
          const term = n.log[idx - 1];
          if (!votes.has(term)) votes.set(term, []);
          votes.get(term).push(i);
        }
      }
      if (votes.size > 1) {
        const groups = [...votes.values()].sort((a, b) => b.length - a.length);
        groups.slice(1).forEach((g) => g.forEach((id) => bad.add(id)));
      }
    }
  }
  if (violation.text) {
    for (const m of violation.text.matchAll(/\b(?:n|node )(\d+)\b/g)) {
      const id = +m[1];
      if (id >= 1 && id < nodes.length) bad.add(id);
    }
  }
  return bad;
}

/* Log indexes whose committed terms disagree across nodes (for diverged). */
export function divergedIndexes(state) {
  const out = new Set();
  const nodes = state.nodes;
  let maxIdx = 0;
  for (let i = 1; i < nodes.length; i++) maxIdx = Math.max(maxIdx, nodes[i].commit);
  for (let idx = 1; idx <= maxIdx; idx++) {
    let seen = null;
    for (let i = 1; i < nodes.length; i++) {
      const n = nodes[i];
      if (n.commit >= idx && n.log.length >= idx) {
        if (seen === null) seen = n.log[idx - 1];
        else if (seen !== n.log[idx - 1]) { out.add(idx); break; }
      }
    }
  }
  return out;
}
