/*
 * Page glue: playback loop, controls, sweep, violation freeze.
 * Trace source lives in engine.js, time queries in model.js, drawing in
 * cluster.js / timeline.js, the text log in eventlog.js.
 */

import { loadEngine, loadTraceUrl, BUGS, MAX_SEED } from './engine.js';
import { buildModel, Replayer, retell } from './model.js';
import { ClusterView, readColors } from './cluster.js';
import { Timeline } from './timeline.js';
import { EventLog } from './eventlog.js';
import { t, fmtInt, fmtSec, fmtNum, switchLang, applyStatic, violationText } from './i18n.js';

const $ = (id) => document.getElementById(id);

const SPEEDS = [0.25, 0.5, 1, 2, 4, 8];
const SWEEP_COUNT = 1000;
const SWEEP_CHUNK = 25;
const DEFAULT_SEED = 48213;

const app = {
  engine: null,
  model: null,
  rep: null,
  t: 0,
  playing: false,
  speed: 0.25,
  dirty: true,
  last: performance.now(),
  sweeping: false,
  stopHunt: false,
  startAt: null,
  /* What the text around the replay says, kept as data so a language switch
     can redraw it: status line messages, the lead note, sweep and search
     progress. */
  status: [],
  lead: null,
  sw: null,
  hunt: null,
};

const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
const cluster = new ClusterView($('cluster'));
const timeline = new Timeline($('timeline'), (t) => seek(t, true));
const eventLog = new EventLog($('log'), (t) => seek(t, false));

const fmtS = (ms) => fmtSec(ms);
const NONE = new Set();

/* ---------- playback ---------- */

function stopTime() {
  return app.model ? app.model.duration : 0;
}

function seek(t, scrubbing) {
  if (!app.model) return;
  app.t = Math.min(Math.max(0, t), stopTime());
  if (scrubbing) setPlaying(false);
  app.dirty = true;
}

function setPlaying(on) {
  if (on && app.model && app.t >= stopTime()) app.t = 0;
  app.playing = !!on && !!app.model;
  $('play').classList.toggle('is-playing', app.playing);
  renderPlay();
  app.dirty = true;
}

function renderPlay() {
  const btn = $('play');
  const word = t(app.playing ? 'pause' : 'play');
  btn.setAttribute('aria-label', word);
  btn.querySelector('.label').textContent = word;
}

function setSpeed(s) {
  app.speed = s;
  for (const b of document.querySelectorAll('#speed button')) {
    b.setAttribute('aria-pressed', String(+b.dataset.speed === s));
  }
}

function renderSpeeds() {
  for (const b of document.querySelectorAll('#speed button')) {
    b.textContent = fmtNum(+b.dataset.speed, 0, 2) + '\u00d7';
  }
}

function frame(now) {
  const dt = Math.min(100, now - app.last);
  app.last = now;
  if (app.playing && app.model) {
    app.t += dt * app.speed;
    if (app.t >= stopTime()) {
      app.t = stopTime();
      setPlaying(false);
    }
    app.dirty = true;
  }
  if (app.dirty) render();
  requestAnimationFrame(frame);
}

function render() {
  app.dirty = false;
  const m = app.model;
  if (!m) return;
  const state = app.rep.at(app.t);
  const v = m.markers.violation;
  const vActive = !!v && app.t >= v.t;
  const bad = vActive && m.story ? m.story.nodes : NONE;
  cluster.draw(m, state, app.t, {
    violationActive: vActive,
    offenders: bad,
    divergedAt: m.story && m.story.index,
    stale: m.story && m.story.stale,
    persist: Math.min(120, 220 * app.speed),
  });
  timeline.draw(app.t);
  eventLog.sync(app.t);
  $('now').textContent = fmtS(app.t);
  const tl = $('timeline');
  tl.setAttribute('aria-valuenow', String(Math.round(app.t)));
  tl.setAttribute('aria-valuetext', t('aria.seconds', { s: fmtS(app.t) }));

  // The note keeps its space from the start so nothing jumps when it appears.
  const panel = $('violation');
  if (vActive === panel.classList.contains('is-pending')) {
    panel.classList.toggle('is-pending', !vActive);
    document.body.classList.toggle('has-violation', vActive);
  }
}

/* ---------- loading traces ---------- */

function showTrace(trace, autoplay = true) {
  const model = buildModel(trace);
  app.model = model;
  app.rep = new Replayer(model);
  app.t = 0;
  cluster.layout(trace.nodes, trace.clients);
  timeline.model = model;
  timeline.resize();
  eventLog.setModel(model);

  $('timeline').setAttribute('aria-valuemax', String(Math.round(model.duration)));
  $('run-seed').textContent = trace.seed;
  $('run-bug').textContent = trace.bug;
  renderTraceText();

  const v = trace.violation;
  $('violation').hidden = !v;
  $('violation').classList.add('is-pending');
  document.body.classList.remove('has-violation');
  placeViolation();

  /* A failing seed starts shortly before the story of its violation, so the
     moment arrives within seconds instead of a minute of steady state. */
  let lead = 0;
  if (v) {
    const end = model.duration;
    const from = model.story.from != null ? model.story.from - 1000 : end - 3000;
    lead = Math.max(0, Math.min(Math.max(from, end - 3000), end - 1500));
    if (reducedMotion) lead = end;
  }
  /* #...&t=10070 opens paused at that moment (a link to one frame). */
  const at = app.startAt;
  app.startAt = null;
  if (at != null) lead = Math.min(Math.max(0, at), model.duration);
  app.t = lead;
  app.lead = at == null && lead > 0 && lead < model.duration ? lead : null;
  renderLead();
  setPlaying(autoplay && at == null && !reducedMotion);
  app.dirty = true;
}

/* Every piece of text that belongs to the loaded trace. */
function renderTraceText() {
  const model = app.model;
  if (!model) return;
  const trace = model.trace;
  $('dur').textContent = fmtS(model.duration);
  $('cluster').setAttribute('aria-label', t('aria.cluster', {
    seed: trace.seed, bug: trace.bug, nodes: trace.nodes, clients: trace.clients,
    kind: trace.violation ? trace.violation.kind : null,
  }));
  renderViolation();
  renderStats(trace);
}

function renderViolation() {
  const model = app.model;
  const trace = model.trace;
  const v = trace.violation;
  if (!v) {
    renderHistory(null);
    return;
  }
  const st = model.story;
  $('v-kind').textContent = v.kind;
  $('v-at').textContent = v.at != null ? t('v.at', { s: fmtS(v.at) })
    : st.stale ? t('v.atStale', { s: fmtS(model.markers.violation.t) })
      : t('v.atHistory');
  $('v-text').textContent = st.text;
  renderHistory(st.hist, st.stale);
  $('v-inv').textContent = st.invariant;
  const vc = $('v-cause');
  vc.textContent = '';
  if (trace.bug !== 'none' && BUGS.includes(trace.bug)) {
    const b = document.createElement('b');
    b.textContent = trace.bug;
    vc.append(b, '. ' + t('cause.' + trace.bug));
  }
}

function renderLead() {
  const note = $('run-lead');
  note.hidden = app.lead == null;
  note.textContent = app.lead == null ? '' : t('lead', { s: fmtS(app.lead) });
}

/*
 * The ops on the disputed key as bars on one time axis: each spans from the
 * client's call to its answer. The stale read is red; the write it missed is
 * solid ink; the value it returned was written by the grey one.
 */
function renderHistory(rows, stale) {
  const box = $('v-hist');
  box.textContent = '';
  box.hidden = !rows || !rows.length;
  if (box.hidden) return;
  const known = rows.filter((r) => r.t1 != null);
  const t0 = Math.min(...rows.map((r) => r.t0));
  const t1 = Math.max(...known.map((r) => r.t1), t0 + 1);
  /* Order matters more than duration, and a read can come seconds after the
     write it returned. Each gap between two call or answer times gets a
     width that grows with its square root, so a 20 ms op stays visible next
     to a 2 s wait without changing the order of anything. */
  const ticks = [...new Set([t0, t1, ...rows.flatMap((r) => [r.t0, r.t1 != null ? r.t1 : t1])])].sort((a, b) => a - b);
  const at = new Map([[ticks[0], 0]]);
  let acc = 0;
  for (let i = 1; i < ticks.length; i++) {
    acc += Math.sqrt(ticks[i] - ticks[i - 1]);
    at.set(ticks[i], acc);
  }
  const pct = (t) => (at.get(t) / (acc || 1)) * 100;
  const title = document.createElement('p');
  title.className = 'h-title';
  title.textContent = t('hist.title', { key: stale.key });
  box.append(title);
  for (const r of rows) {
    const row = document.createElement('div');
    row.className = 'h-row h-' + r.role;
    const label = document.createElement('span');
    label.className = 'h-op';
    const who = document.createElement('b');
    who.textContent = 'c' + r.c;
    label.append(who, ' ' + r.text + (r.role !== 'old' && r.role !== 'new' && r.node != null ? t('hist.from', { n: r.node }) : ''));
    const track = document.createElement('span');
    track.className = 'h-track';
    const bar = document.createElement('i');
    const end = r.t1 != null ? r.t1 : t1;
    bar.style.left = pct(r.t0) + '%';
    bar.style.width = `max(3px, ${pct(end) - pct(r.t0)}%)`;
    if (r.t1 == null) bar.className = 'open';
    track.append(bar);
    row.title = t('hist.span', { a: fmtS(r.t0), b: r.t1 != null ? fmtS(r.t1) : null });
    row.append(label, track);
    box.append(row);
  }
  const axisRow = document.createElement('div');
  axisRow.className = 'h-row';
  const axis = document.createElement('span');
  axis.className = 'h-axis';
  const a = document.createElement('span');
  a.textContent = fmtS(t0) + ' s';
  const b = document.createElement('span');
  b.textContent = fmtS(t1) + ' s';
  axis.append(a, b);
  axisRow.append(document.createElement('span'), axis);
  box.append(axisRow);
}

/* Wide layout: the violation note sits in the empty space under the ledger. */
function placeViolation() {
  const el = $('violation');
  const L = cluster.L;
  const over = !!L && !L.narrow;
  el.classList.toggle('is-over', over);
  el.style.left = over ? L.ledger.x0 + 'px' : '';
  el.style.right = over ? '0' : '';
  el.style.top = over ? Math.round(L.ledger.bottom + 24) + 'px' : '';
  fitViolation();
}

/* Grow the stage when the note runs past the bottom of the canvas. */
function fitViolation() {
  const el = $('violation');
  const box = el.parentElement;
  const need = el.classList.contains('is-over') && !el.hidden ? el.offsetTop + el.offsetHeight + 16 : 0;
  box.style.minHeight = need ? need + 'px' : '';
}

function renderStats(trace) {
  const s = trace.stats || {};
  const rows = [
    ['stat.messages', s.messages],
    ['stat.dropped', s.dropped],
    ['stat.crashes', s.crashes],
    ['stat.partitions', s.partitions],
    ['stat.leaders', s.leadersElected],
    ['stat.opsOk', s.opsOk],
    ['stat.opsUnknown', s.opsUnknown],
    ['stat.maxCommit', s.maxCommit],
  ];
  const dl = $('stats');
  dl.textContent = '';
  for (const [k, val] of rows) {
    const div = document.createElement('div');
    const dt = document.createElement('dt');
    dt.textContent = t(k);
    const dd = document.createElement('dd');
    dd.textContent = val == null ? '–' : fmtInt(val);
    div.append(dd, dt);
    dl.append(div);
  }
}

function readSeed() {
  const n = Math.floor(Number($('seed').value));
  return Number.isFinite(n) ? Math.min(Math.max(0, n), MAX_SEED) : 1;
}

function writeHash(seed, bug) {
  const h = `#seed=${seed}&bug=${BUGS[bug]}`;
  if (location.hash !== h) history.replaceState(null, '', h);
}

function setStatus(...msgs) {
  app.status = msgs;
  renderStatus();
}

function renderStatus() {
  $('run-status').textContent = app.status.map(([k, p]) => t(k, p)).join(' ');
}

async function runSeed(seed, bug) {
  if (app.engine.mode === 'wasm') setStatus(['st.running', { seed }]);
  else setStatus();
  await new Promise((r) => setTimeout(r, 0));
  try {
    const t0 = performance.now();
    const trace = await app.engine.run(seed, bug);
    const ms = performance.now() - t0;
    showTrace(trace);
    if (app.engine.mode === 'wasm') {
      const v = trace.violation;
      const simulated = v && v.at != null ? v.at : trace.end;
      setStatus(['st.simulated', { s: () => fmtS(simulated), ms: () => fmtInt(Math.round(ms)) }]);
      writeHash(seed, bug);
    } else {
      $('seed').value = trace.seed;
      setStatus(bug && trace.bug !== BUGS[bug] ? ['st.sampleOther', { bug: trace.bug }] : ['st.sample', {}]);
    }
  } catch (err) {
    console.error(err);
    setStatus(['st.couldNot', { msg: err.message }]);
  }
}

/* ---------- sweep ---------- */

async function sweep() {
  if (app.sweeping || !app.engine.canSweep) return;
  app.sweeping = true;
  const bug = +$('bug').value;
  const start = Math.min(readSeed(), MAX_SEED - SWEEP_COUNT + 1);
  const btn = $('sweep');
  btn.disabled = true;
  $('sweep-out').hidden = false;
  const w = { start, bug, checked: 0, failed: 0, first: null, ms: 0, done: false, error: null };
  app.sw = w;
  const t0 = performance.now();
  const paint = (done) => {
    w.ms = performance.now() - t0;
    w.done = done;
    renderSweep();
  };
  try {
    for (let s = start; s < start + SWEEP_COUNT; s += SWEEP_CHUNK) {
      const n = Math.min(SWEEP_CHUNK, start + SWEEP_COUNT - s);
      const r = app.engine.sweep(s, n, bug);
      w.checked += r.checked;
      w.failed += r.failed;
      if (r.first && (!w.first || r.first.seed < w.first.seed)) w.first = r.first;
      paint(false);
      await new Promise((res) => setTimeout(res, 0));
    }
    paint(true);
  } catch (err) {
    console.error(err);
    w.error = err.message;
    renderSweep();
  } finally {
    btn.disabled = false;
    app.sweeping = false;
  }
}

/* The sweep result, from app.sw. */
function renderSweep() {
  const w = app.sw;
  if (!w) return;
  const { start, bug, first, done } = w;
  $('sw-checked').textContent = fmtInt(w.checked);
  $('sw-failed').textContent = fmtInt(w.failed);
  $('sw-time').textContent = fmtNum(w.ms / 1000, 2);
  $('sw-range').textContent = w.error != null
    ? t('sw.stopped', { msg: w.error })
    : t('sw.range', { a: fmtInt(start), b: fmtInt(start + SWEEP_COUNT - 1), bug: BUGS[bug] });
  $('sw-failed-wrap').classList.toggle('is-bad', w.failed > 0);
  const f = $('sw-first');
  if (first) {
    f.hidden = false;
    $('sw-first-line').innerHTML = t('sw.first', { seed: Number(first.seed), after: fmtInt(first.seed - start + 1) });
    $('sw-first-kind').textContent = first.kind;
    $('sw-first-text').textContent = violationText(first.text);
    $('sw-replay').dataset.seed = first.seed;
    $('sw-replay').dataset.bug = bug;
    $('sw-replay').textContent = t('sw.replay', { seed: first.seed });
  } else {
    f.hidden = true;
  }
  $('sw-clean').hidden = !(done && !first);
  if (done && !first) {
    $('sw-clean-text').textContent = BUGS[bug] === 'none'
      ? t('sw.allHeld')
      : t('sw.someHeld', { bug: BUGS[bug] });
    $('sw-next').hidden = BUGS[bug] === 'none' || start + SWEEP_COUNT > MAX_SEED;
    $('sw-next').dataset.start = start + SWEEP_COUNT;
  }
}

/* Sweep from seed 0 until the first failure, then replay it. Seeds move
   whenever the Raft code changes, so the page finds them instead of
   hardcoding them. Some bugs need a rare schedule (commit-old-term can take
   thousands of seeds), so the search runs in chunks sized to stay near one
   frame budget, shows how far it got, and can be stopped. */
const HUNT_LIMIT = 200000;
const HUNT_SLICE_MS = 40;

async function hunt(name) {
  const bug = BUGS.indexOf(name);
  if (bug < 1 || app.sweeping || !app.engine.canSweep) return;
  app.sweeping = true;
  app.stopHunt = false;
  const tryBox = $('try');
  tryBox.classList.add('is-hunting');
  $('try-stop').hidden = false;
  $('sweep').disabled = true;
  app.hunt = { name, s: 0 };
  let found = null, s = 0, chunk = 10;
  const t0 = performance.now();
  try {
    while (s < HUNT_LIMIT && !found && !app.stopHunt) {
      app.hunt.s = s;
      renderTry();
      const n = Math.min(chunk, HUNT_LIMIT - s);
      const c0 = performance.now();
      found = app.engine.sweep(s, n, bug).first;
      const took = Math.max(1, performance.now() - c0);
      s += n;
      chunk = Math.max(2, Math.min(400, Math.round(n * (HUNT_SLICE_MS / took))));
      await new Promise((res) => setTimeout(res, 0));
    }
  } catch (err) {
    console.error(err);
    setStatus(['st.searchStopped', { msg: err.message }]);
  } finally {
    app.sweeping = false;
    tryBox.classList.remove('is-hunting');
    $('try-stop').hidden = true;
    $('sweep').disabled = false;
    app.hunt = null;
    renderTry();
  }
  const took = (performance.now() - t0) / 1000;
  const secs = () => fmtNum(took, 1);
  if (!found) {
    setStatus(app.stopHunt
      ? ['st.huntStopped', { n: () => fmtInt(s), name, secs }]
      : ['st.huntNone', { name, max: () => fmtInt(HUNT_LIMIT - 1) }]);
    return;
  }
  $('seed').value = found.seed;
  $('bug').value = String(bug);
  $('bug').dispatchEvent(new Event('change'));
  await runSeed(found.seed, bug);
  setStatus(['st.huntFound', { name, seed: () => fmtInt(found.seed), count: found.seed + 1, n: () => fmtInt(found.seed + 1), secs }], ...app.status);
}

function renderTry() {
  $('try-label').textContent = app.hunt
    ? t('hunt.searching', { name: app.hunt.name, n: fmtInt(app.hunt.s) })
    : t('try.label');
}

/* ---------- wiring ---------- */

function fillBugSelect() {
  const sel = $('bug');
  BUGS.forEach((name, i) => {
    const o = document.createElement('option');
    o.value = String(i);
    o.textContent = name;
    sel.append(o);
  });
  sel.addEventListener('change', renderBugDesc);
  renderBugDesc();
}

function renderBugDesc() {
  $('bug-desc').textContent = t('bug.short.' + BUGS[+$('bug').value]);
}

function renderMode() {
  $('mode-note').textContent = t(!app.engine ? 'mode.loading' : app.engine.mode === 'wasm' ? 'mode.wasm' : 'mode.sample');
}

/*
 * Language switch: everything is redrawn from state, so the replay keeps its
 * time, play state and speed, and a running sweep or search keeps going.
 */
function renderText() {
  applyStatic();
  renderPlay();
  renderSpeeds();
  renderMode();
  renderTry();
  renderBugDesc();
  $('sweep').textContent = t('sweep.btn', { n: fmtInt(SWEEP_COUNT) });
  $('sw-next').textContent = t('sw.next', { n: fmtInt(SWEEP_COUNT) });
  renderStatus();
  renderSweep();
}

function changeLang(l) {
  if (!switchLang(l)) return;
  renderText();
  if (app.model) {
    retell(app.model);
    renderTraceText();
    renderLead();
    placeViolation();
    eventLog.refresh(app.t);
  }
  app.dirty = true;
}

function wire() {
  $('play').addEventListener('click', () => setPlaying(!app.playing));
  for (const b of document.querySelectorAll('.lang button')) {
    b.addEventListener('click', () => changeLang(b.dataset.lang));
  }
  for (const b of document.querySelectorAll('#speed button')) {
    b.addEventListener('click', () => setSpeed(+b.dataset.speed));
  }
  $('run-form').addEventListener('submit', (e) => {
    e.preventDefault();
    runSeed(readSeed(), +$('bug').value);
  });
  $('sweep').addEventListener('click', sweep);
  for (const b of document.querySelectorAll('#try button[data-bug]')) {
    b.addEventListener('click', () => hunt(b.dataset.bug));
  }
  $('try-stop').addEventListener('click', () => { app.stopHunt = true; });
  $('sw-next').addEventListener('click', (e) => {
    $('seed').value = e.currentTarget.dataset.start;
    sweep();
  });
  $('sw-replay').addEventListener('click', (e) => {
    const seed = +e.currentTarget.dataset.seed;
    const bug = +e.currentTarget.dataset.bug;
    $('seed').value = seed;
    $('bug').value = String(bug);
    $('bug').dispatchEvent(new Event('change'));
    runSeed(seed, bug).then(() => $('stage').scrollIntoView({ behavior: reducedMotion ? 'auto' : 'smooth', block: 'start' }));
  });

  /* Space plays and pauses, arrows step 100 ms (1 s with Shift), anywhere
     on the page except form fields. Home and End only on the timeline, so
     they still scroll the page elsewhere. */
  document.addEventListener('keydown', (e) => {
    if (!app.model || e.metaKey || e.ctrlKey || e.altKey) return;
    if (e.target.closest('input, select, textarea')) return;
    const step = e.shiftKey ? 1000 : 100;
    if (e.key === ' ') {
      if (e.target.closest('button, a')) return;
      setPlaying(!app.playing);
    } else if (e.key === 'ArrowRight') seek(app.t + step, true);
    else if (e.key === 'ArrowLeft') seek(app.t - step, true);
    else if (e.key === 'Home' && e.target.id === 'timeline') seek(0, true);
    else if (e.key === 'End' && e.target.id === 'timeline') seek(stopTime(), true);
    else return;
    e.preventDefault();
  });

  new ResizeObserver(() => {
    if (!app.model) return;
    cluster.layout(app.model.trace.nodes, app.model.trace.clients);
    placeViolation();
    timeline.resize();
    app.dirty = true;
  }).observe($('stage'));

  window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', () => {
    cluster.colors = readColors();
    timeline.colors = readColors();
    app.dirty = true;
  });
  document.fonts.ready.then(() => { fitViolation(); app.dirty = true; });
}

/* #seed=204&bug=forget-vote: fill the form from the URL, return the bug index. */
function applyHash() {
  const params = new URLSearchParams(location.hash.slice(1));
  const hashSeed = params.has('seed') ? Math.floor(Number(params.get('seed'))) : NaN;
  const hashBug = Math.max(0, BUGS.indexOf(params.get('bug') || 'none'));
  const hashT = params.has('t') ? Number(params.get('t')) : NaN;
  app.startAt = Number.isFinite(hashT) ? hashT : null;
  $('seed').value = Number.isFinite(hashSeed) && hashSeed >= 0 ? Math.min(hashSeed, MAX_SEED) : DEFAULT_SEED;
  $('bug').value = String(hashBug);
  $('bug').dispatchEvent(new Event('change'));
  return hashBug;
}

async function main() {
  renderText();
  fillBugSelect();
  wire();
  setSpeed(app.speed);

  const hashBug = applyHash();

  app.engine = await loadEngine({ forceSample: new URLSearchParams(location.search).has('samples') });
  const wasm = app.engine.mode === 'wasm';
  document.body.dataset.mode = app.engine.mode;
  renderMode();
  $('sweep').disabled = !wasm;
  $('sweep-note').hidden = wasm;
  $('try').hidden = !wasm;

  const traceUrl = new URLSearchParams(location.search).get('trace');
  if (traceUrl) {
    try {
      showTrace(await loadTraceUrl(traceUrl));
      setStatus(['st.loaded', { url: traceUrl }]);
    } catch (err) {
      console.error(err);
      await runSeed(readSeed(), hashBug);
    }
  } else {
    await runSeed(readSeed(), hashBug);
  }
  // A link to another seed on this page (README, or edited by hand).
  window.addEventListener('hashchange', () => {
    if (app.engine.mode !== 'wasm') return;
    const bug = applyHash();
    runSeed(readSeed(), bug).then(() => $('stage').scrollIntoView({ block: 'start' }));
  });
  requestAnimationFrame(frame);
}

/* Debug handle for poking at a replay from the console. */
window.__musyawarah = { app, seek, render };
main();
