/*
 * Every word the page shows, in Indonesian and English, plus the number
 * formats that go with each language.
 *
 * The language comes from ?lang= in the URL, then the visitor's last choice
 * (localStorage), then the browser language. t(key, params) looks a key up
 * in the current table and falls back to English. A value is a string with
 * {name} placeholders, a { one, other } pair picked by params.count, or a
 * function of params when the sentence needs real logic. A param that is
 * itself a function is called at lookup time (see t()).
 *
 * Technical terms stay as they are in both languages (leader, term, commit,
 * seed, ...). Values in params are already formatted by the caller.
 */

export const LANGS = ['id', 'en'];
const STORE_KEY = 'mw-lang';

function initialLang() {
  const q = new URLSearchParams(location.search).get('lang');
  if (LANGS.includes(q)) return q;
  try {
    const s = localStorage.getItem(STORE_KEY);
    if (LANGS.includes(s)) return s;
  } catch (_) { /* storage blocked: fall through */ }
  return (navigator.language || '').toLowerCase().startsWith('id') ? 'id' : 'en';
}

let LANG = initialLang();

export const lang = () => LANG;
const locale = () => (LANG === 'id' ? 'id-ID' : 'en-US');

/* Switch language, remember it, and put it in the URL. The hash
   (#seed=...&bug=...&t=...) stays as it is. Returns false if nothing changed. */
export function switchLang(l) {
  if (!LANGS.includes(l) || l === LANG) return false;
  LANG = l;
  try { localStorage.setItem(STORE_KEY, l); } catch (_) { /* ignore */ }
  try {
    const u = new URL(location.href);
    u.searchParams.set('lang', l);
    history.replaceState(history.state, '', u);
  } catch (_) { /* ignore */ }
  return true;
}

/* ---------- numbers ---------- */

const formats = new Map();
function nf(min, max) {
  const k = `${LANG}:${min}:${max}`;
  if (!formats.has(k)) {
    formats.set(k, new Intl.NumberFormat(locale(), { minimumFractionDigits: min, maximumFractionDigits: max }));
  }
  return formats.get(k);
}
/* 1,000 / 1.000 */
export const fmtInt = (n) => nf(0, 0).format(Number(n));
/* virtual ms as seconds with three decimals: 6.673 / 6,673 */
export const fmtSec = (ms) => nf(3, 3).format(ms / 1000);
export const fmtNum = (x, min = 0, max = min) => nf(min, max).format(x);

const plurals = new Map();
function plural(n) {
  if (!plurals.has(LANG)) plurals.set(LANG, new Intl.PluralRules(locale()));
  return plurals.get(LANG).select(n);
}

/* ---------- lookup ---------- */

export function t(key, params = {}) {
  /* A param may be a function, called now: text kept for later redraws
     (the status line) formats its numbers in whatever language is current. */
  const p = {};
  for (const k in params) p[k] = typeof params[k] === 'function' ? params[k]() : params[k];
  let v = STR[LANG][key];
  if (v === undefined) v = STR.en[key];
  if (v === undefined) return key;
  if (typeof v === 'function') return v(p);
  if (typeof v === 'object') v = v[plural(p.count)] ?? v.other;
  return v.replace(/\{(\w+)\}/g, (m, k) => (p[k] != null ? String(p[k]) : m));
}

/* Static copy in index.html: data-i18n (innerHTML), data-i18n-aria,
   data-i18n-title. The English in the markup is the no-script fallback. */
export function applyStatic() {
  for (const el of document.querySelectorAll('[data-i18n]')) el.innerHTML = t(el.dataset.i18n);
  for (const el of document.querySelectorAll('[data-i18n-aria]')) el.setAttribute('aria-label', t(el.dataset.i18nAria));
  for (const el of document.querySelectorAll('[data-i18n-title]')) el.title = t(el.dataset.i18nTitle);
  document.documentElement.lang = LANG;
  const desc = document.querySelector('meta[name="description"]');
  if (desc) desc.content = t('meta.desc');
  for (const b of document.querySelectorAll('.lang button')) {
    b.setAttribute('aria-pressed', String(b.dataset.lang === LANG));
  }
}

/* ---------- simulator text ---------- */

/* Simulator wording to page wording: "node 3" reads as n3, and the time
   suffix is dropped because the page shows the time next to it. */
export function plainViolation(text) {
  return String(text || '')
    .replace(/\s*\((?:checked at )?t=\d+ ms\)/, '')
    .replace(/\bnode (\d+)/g, 'n$1');
}

/*
 * The simulator always reports in English (core/src/sim.rs describe() and
 * core/src/linearize.rs). For Indonesian, each known sentence shape is
 * rewritten; anything unrecognised stays in English rather than half
 * translated.
 */
const entryID = (s) => s
  .replace(/a term (\d+) entry \((.+?) by (c\d+)\)/g, 'entry term $1 ($2 dari $3)')
  .replace(/a term (\d+) entry \(no-op\)/g, 'entry term $1 (no-op)');

const DETAIL_ID = [
  [/ returned nothing, but (.+) had already finished before the get started$/,
    ' tidak mengembalikan apa-apa, padahal $1 sudah selesai sebelum get dimulai'],
  [/ returned (\d+), but no put on (k\d+) ever wrote \d+$/,
    ' mengembalikan $1, padahal tidak pernah ada put ke $2 yang menulis $1'],
  [/ returned (\d+) before (.+) was even invoked$/,
    ' mengembalikan $1, padahal $2 bahkan belum dipanggil'],
  [/ returned (\d+), but \d+ was overwritten by (put k\d+ = \d+) \((c\d+), done at (\d+)\) before the get started \(\d+ was written by (c\d+) at \[(\d+), (\d+)\]\)$/,
    ' mengembalikan $1, padahal $1 sudah ditimpa $2 ($3, selesai pada $4) sebelum get dimulai ($1 ditulis oleh $5 pada [$6, $7])'],
  [/ cannot be ordered: the longest valid ordering found places (\d+) of (\d+) ops and leaves the register at (.+)$/,
    (m, placed, n, reg) => ` tidak bisa diurutkan: urutan valid terpanjang yang ditemukan hanya menempatkan ${placed} dari ${n} op, ` +
      (reg === 'empty' ? 'dengan register masih kosong' : `dengan register berakhir di ${reg.replace(/^(\d+), written by /, '$1, ditulis oleh ')}`)],
];

function detailID(d) {
  const rule = DETAIL_ID.find(([re]) => re.test(d));
  if (!rule) return null;
  return d.replace(rule[0], rule[1])
    .replace(/\(invoked at (\d+), no reply\)/g, '(dipanggil pada $1, tanpa jawaban)')
    .replace(/ returning nothing/g, ' yang tidak mengembalikan apa-apa')
    .replace(/ returning (\d+)/g, ' yang mengembalikan $1')
    .replace(/ by (c\d+)/g, ' oleh $1')
    .replace(/ at \[/g, ' pada [');
}

const VIOLATION_ID = [
  [/^two leaders in term (\d+): n(\d+) and n(\d+)$/, 'dua leader di term $1: n$2 dan n$3'],
  [/^n(\d+) applied (.+) but n(\d+) had already applied (.+) at index (\d+)$/,
    (m, b, e2, a, e1, i) => `n${b} meng-apply ${entryID(e2)}, padahal n${a} sudah lebih dulu meng-apply ${entryID(e1)} di index ${i}`],
  [/^n(\d+) became leader of term (\d+) without the entry at index (\d+), which was committed by term (\d+)$/,
    'n$1 jadi leader term $2 tanpa punya entry di index $3, padahal entry itu sudah di-commit sejak term $4'],
  [/^n(\d+) applied index (\d+) when index (\d+) was next$/,
    'n$1 meng-apply index $2, padahal yang berikutnya seharusnya index $3'],
  [/^n(\d+), leader of term (\d+), moved its commit index to (\d+), an entry of term (\d+); a leader may only commit an entry of its own term$/,
    'n$1, leader term $2, menaikkan commit index-nya ke $3, yaitu entry dari term $4; leader hanya boleh meng-commit entry dari term-nya sendiri'],
  [/^history of key k(\d+) is not linearizable: (.+)$/,
    (m, k, d) => { const x = detailID(d); return x == null ? null : `riwayat key k${k} tidak linearizable: ${x}`; }],
  [/^no leader or no completed client operation after faults stopped$/,
    'tidak ada leader atau tidak ada operasi client yang selesai setelah gangguan berhenti'],
  [/^(.+) by c(\d+), invoked at t=(\d+) ms, after the cluster had settled, never completed$/,
    '$1 dari c$2, dipanggil pada t=$3 ms setelah cluster tenang, tapi tidak pernah selesai'],
  [/^leader n(\d+) of term (\d+) held index (\d+) (\d+) ms before the end of a quiet tail but had committed only up to index (\d+)$/,
    'leader n$1 term $2 sudah memegang index $3 sejak $4 ms sebelum periode sepi berakhir, tapi baru meng-commit sampai index $5'],
  [/^n(\d+) stopped at commit index (\d+), short of index (\d+) that leader n(\d+) of term (\d+) had committed (\d+) ms before the end$/,
    'n$1 berhenti di commit index $2, belum sampai index $3 yang sudah di-commit leader n$4 term $5 sejak $6 ms sebelum akhir'],
];

/* A simulator violation line in the current language (plain words, no time). */
export function violationText(raw) {
  const plain = plainViolation(raw);
  if (LANG !== 'id') return plain;
  for (const [re, out] of VIOLATION_ID) {
    const m = re.exec(plain);
    if (!m) continue;
    const s = typeof out === 'function' ? out(...m) : plain.replace(re, out);
    return s == null ? plain : s;
  }
  return plain;
}

/* ---------- the tables ---------- */

const nodeList = (ids, and) => ids.map((x) => 'n' + x).join(and);

const STR = {
  en: {
    'meta.desc': 'Raft consensus written from scratch in Rust, tested in a deterministic simulator. Replay any seed in the browser.',
    'pitch': 'Raft consensus written from scratch in Rust, tested in a deterministic simulator where every crash, partition and lost message replays exactly from its seed.',
    'mode.loading': 'Loading the simulator.',
    'mode.wasm': 'Running the real simulator in this tab, compiled to WebAssembly.',
    'mode.sample': 'Showing a recorded sample run. The WebAssembly build is not here yet.',

    'aria.stage': 'Cluster replay',
    'aria.cluster': (p) => `Replay of seed ${p.seed} with bug ${p.bug}: ${p.nodes} nodes, ${p.clients} clients` +
      (p.kind ? `, ends in ${p.kind}` : ''),
    'aria.playback': 'Playback',
    'aria.speed': 'Playback speed, virtual time',
    'aria.timeline': 'Timeline',
    'aria.seconds': '{s} seconds',
    'aria.log': 'Event log',
    'aria.stats': 'Run statistics',

    'try.label': 'Find a failing seed for',
    'try.stop': 'Stop',
    'hunt.searching': 'Searching {name}: {n} seeds checked',
    'lead': 'starting at {s} s, before the violation',

    'play': 'Play',
    'pause': 'Pause',

    'key.elect': 'leader elected, with term',
    'key.crash': 'crash',
    'key.restart': 'restart',
    'key.part': 'partition',
    'key.viol': 'violation',

    'v.at': 'at {s} s',
    'v.atStale': 'read answered at {s} s, found in the client history',
    'v.atHistory': 'found in the full client history',
    'hist.title': 'Operations on k{key}, from call to answer. Long gaps drawn shorter.',
    'hist.from': ' from n{n}',
    'hist.span': (p) => `${p.a} to ${p.b != null ? p.b + ' s' : 'no answer'}`,

    'run.h': 'Run a seed',
    'run.btn': 'Run',
    'sweep.btn': 'Sweep {n} seeds',
    'sweep.note': 'Sweeping runs the real simulator, so it needs the WebAssembly build. This page is showing recorded samples for now.',
    'sw.checked': 'checked',
    'sw.failed': 'failed',
    'sw.time': 'seconds, in this tab',
    'sw.range': 'seeds {a} to {b}, bug {bug}',
    'sw.first': 'First failure at seed <b>{seed}</b>, caught after {after} seeds.',
    'sw.replay': 'Replay seed {seed}',
    'sw.allHeld': 'Every invariant held on every seed.',
    'sw.someHeld': 'Every invariant held on these seeds. {bug} needs a rarer schedule; try the next range.',
    'sw.next': 'Sweep the next {n}',
    'sw.stopped': 'Sweep stopped: {msg}',

    'st.running': 'Running seed {seed}…',
    'st.simulated': 'Simulated {s} s of virtual time in {ms} ms.',
    'st.sampleOther': 'Recorded sample uses {bug}; other bugs need the WebAssembly build.',
    'st.sample': 'Recorded sample.',
    'st.couldNot': 'Could not run: {msg}',
    'st.loaded': 'Loaded {url}.',
    'st.searchStopped': 'Search stopped: {msg}',
    'st.huntStopped': 'Stopped after {n} seeds of {name} with no failure ({secs} s).',
    'st.huntNone': 'No failure for {name} in seeds 0 to {max}.',
    'st.huntFound': {
      one: 'First failing seed for {name} is {seed}, found after {n} seed in {secs} s.',
      other: 'First failing seed for {name} is {seed}, found after {n} seeds in {secs} s.',
    },

    'events.h': 'Events',
    'stats.h': 'This run',
    'stat.messages': 'messages',
    'stat.dropped': 'dropped',
    'stat.crashes': 'crashes',
    'stat.partitions': 'partitions',
    'stat.leaders': 'leaders elected',
    'stat.opsOk': 'ops ok',
    'stat.opsUnknown': 'ops unknown',
    'stat.maxCommit': 'highest commit',

    'read.h': 'Reading the picture',
    'legend.leader': '<b>Leader.</b> Solid. The number inside every node is its current term.',
    'legend.candidate': '<b>Candidate.</b> Dashed ring, asking for votes.',
    'legend.follower': '<b>Follower.</b> Plain ring.',
    'legend.crashed': '<b>Crashed.</b> Broken ring. Comes back with only what it wrote to disk.',
    'legend.messages': '<b>Messages.</b> Dot: AppendEntries. Open dot: RequestVote. Square: client request.',
    'legend.dropped': '<b>Dropped.</b> Grey, fades out halfway. It never arrives.',
    'legend.partition': '<b>Partition.</b> A cut edge. Nothing crosses it until the network heals.',
    'legend.logs': '<b>Logs.</b> One block per entry, lined up by index. Solid is committed, outline is not yet. Shade flips with the term.',

    'tested.h': 'How it is tested',
    'tested.p1': 'The nodes never touch a real clock or socket. One seed drives the random number generator that picks every message delay, drop, crash and partition, and the cluster runs in virtual time. Same seed, same run, every time. So a failure is never a flaky test: you can watch it here, fix it, and run that exact seed again.',
    'tested.p2': 'Four checks decide whether a run passed. The first two run after every step, the last two over the whole run.',
    'inv.1': '<b>Election safety.</b> At most one leader per term, ever.',
    'inv.2': '<b>State machine safety.</b> No two nodes apply different entries at the same index, restarted nodes included.',
    'inv.3': '<b>Linearizability.</b> The client history fits one sequential order that respects real time.',
    'inv.4': '<b>Progress.</b> Faults stop at 10 s. By 13 s there must be a leader, and a client operation must have completed since.',
    'bugs.h': 'Five bugs, on purpose',
    'bugs.p': 'Each one is a mistake real Raft implementations have made, switched on by a flag. Pick one above and sweep 1,000 seeds to see how often the simulator finds a schedule that breaks an invariant.',
    'bug.long.forget-vote': 'The vote is not written to disk. After a crash, a node can vote again in the same term.',
    'bug.long.skip-log-check': 'Votes are granted without checking that the candidate\'s log is at least as up to date (§5.4.1).',
    'bug.long.commit-old-term': 'A leader commits an entry from an earlier term just by counting replicas. The Figure 8 bug (§5.4.2).',
    'bug.long.trust-leader-commit': 'A follower moves its commit index to the leader\'s, even past entries the leader never checked against its log.',
    'bug.long.stale-read': 'A leader serves reads from its own state machine without confirming it still leads, so a deposed leader keeps returning old values (§8).',
    'name.h': 'The name',
    'name.p': 'Musyawarah is the Indonesian way of deciding together: people deliberate until everyone can agree, and that agreement is called mufakat. Raft does the same between machines. A group of equals settles on one ordered log, even when some members crash or can\'t hear each other.',
    'foot.tech': 'Rust core, compiled to WebAssembly. No framework.',

    /* Bug picker, one line each. */
    'bug.short.none': 'Correct Raft. A sweep should come back clean.',
    'bug.short.forget-vote': 'A node forgets its vote when it crashes, so it can vote twice in one term.',
    'bug.short.skip-log-check': 'Votes are granted without checking that the candidate’s log is up to date.',
    'bug.short.commit-old-term': 'A leader commits an entry from an older term by counting replicas (Figure 8).',
    'bug.short.trust-leader-commit': 'A follower trusts the leader’s commit index past what it actually checked.',
    'bug.short.stale-read': 'A leader answers reads from its own state without checking it is still leader (§8).',

    /* Why the bug lets the invariant break, for the violation note. */
    'cause.forget-vote': 'A node that crashes after voting comes back without its vote, so it can vote twice in one term.',
    'cause.skip-log-check': 'Votes are granted without comparing logs, so a candidate missing committed entries can win and overwrite them.',
    'cause.commit-old-term': 'A leader marks an entry from an older term committed by counting replicas. A later leader can still overwrite it (Figure 8).',
    'cause.trust-leader-commit': 'A follower moves its commit index up to the leader’s, past entries it never checked, and applies one that does not match.',
    'cause.stale-read': 'A node that believes it leads answers reads from its own state machine without checking that it still does, so a deposed or freshly elected leader can hand out a value the cluster has already replaced.',

    /* Event log. */
    'ev.start': '{n} nodes start as followers, term 0',
    'ev.leader': 'n{n} becomes leader, term {term}',
    'ev.candidate': 'n{n} times out and asks for votes, term {term}',
    'ev.stepDown': 'n{n} steps down to follower, term {term}',
    'ev.discard': {
      one: 'n{n} discards {count} conflicting entry after index {keep}',
      other: 'n{n} discards {count} conflicting entries after index {keep}',
    },
    'ev.commit': 'entries up to {index} committed (n{n})',
    'ev.crash': 'n{n} crashes',
    'ev.restart': 'n{n} restarts from its disk state',
    'ev.split': 'network splits {groups}',
    'ev.heal': 'partition heals',
    'ev.send': (p) => `${p.c} sends ${p.op}${p.node != null ? ' to n' + p.node : ''}`,
    'ev.retry': (p) => `${p.c} retries ${p.op}${p.node != null ? ' at n' + p.node : ''}`,
    'ev.ok': (p) => `${p.c} ${p.op}${p.res}${p.node != null ? ' (n' + p.node + ')' : ''}`,
    'ev.unknown': '{c} gives up on {op}, outcome unknown',
    'ev.violation': (p) => violationText(p.raw),

    /* Canvas labels. */
    'role.leader': 'leader',
    'role.candidate': 'candidate',
    'role.follower': 'follower',
    'role.crashed': 'crashed',
    'cv.term': 'term',
    'cv.partition': 'partition',
    'cv.broken': 'invariant broken',
    'cv.agreed': 'entries agreed',
    'cv.leader': 'leader n{n}, term {term}',
    'cv.noLeader': 'no leader',
    'cl.waitingOn': 'waiting on n{n}',
    'cl.waiting': 'waiting',
    'cl.retryingAt': 'retrying at n{n}',
    'cl.retrying': 'retrying',
    'cl.okFrom': 'ok from n{n}',
    'cl.ok': 'ok',
    'cl.unknown': 'gave up, outcome unknown',
    'cl.stale': 'from n{n}, stale',
    'cl.before': 'before: ',
    'lg.logs': 'logs',
    'lg.commit': 'commit',
    'lg.endsAt': '… ends at {n}',

    /* The violation in plain words (model.js story()). */
    'st.twoLeaders': 'n{a} won the election for term {term} at {ta}. At {tb}, n{b} won the same term.',
    'st.twoLeadersOnly': 'Two nodes led term {term}.',
    'st.diverged': 'n{a} applied a term {termA} entry at index {idx} at {ta}. At {tb}, n{b} applied a term {termB} entry at the same index.',
    'st.noProgress': 'Faults stopped at {from}. At {end} the cluster still had no leader or no completed client operation.',
    'inv.two-leaders': 'Election safety allows one leader per term, ever. Two leaders in one term can each commit a different entry at the same index.',
    'inv.diverged': 'State machine safety: every node applies the same entry at each index. These replicas now hold different data, so a read depends on which node answers.',
    'inv.lost-commit': 'Leader completeness: an entry committed in one term is in the log of every later leader. A leader without it will overwrite it on its followers, undoing a write the cluster already confirmed.',
    'inv.apply-order': 'A node applies its log in order, each index once, starting from 1 after every restart.',
    'inv.old-term-commit': 'Figure 8: a leader commits only an entry of its own term by counting copies; older entries commit underneath it. An old entry stored on a majority can still be overwritten by a later leader.',
    'inv.not-linearizable': 'Linearizability: each operation must look like it took effect at one instant between its call and its reply. No such order explains what this client saw.',
    'inv.no-progress': 'Progress: once the faults stop, the cluster must elect a leader and serve clients again.',
    'inv.stuck-op': 'Progress: once the faults stop and the cluster has had a second to settle, every operation a client sends must complete.',
    'inv.commit-lag': 'Progress: when clients go quiet, the leader commits everything it holds and every node it can reach catches up.',

    /* Why the node that answered a read was behind (model.js nodeContext()). */
    'ctx.newer': (p) => `${cutEN(p)}still thought it led term ${p.term}, but n${p.newest} had been leader of term ${p.term2}` +
      (p.since != null ? ` since ${p.since}.` : '.'),
    'ctx.moved': (p) => `${cutEN(p)}still thought it led term ${p.term}, but the rest of the cluster had already moved on to term ${p.maxTerm}.`,
    'ctx.fresh': (p) => `n${p.id} had become leader of term ${p.term}${p.at != null ? ' at ' + p.at : ''} and its first entry (index ${p.first}) ` +
      'had not committed yet, so it had not applied every write its predecessor acknowledged.',
    'ctx.behind': 'n{id} had applied entries up to index {commit}; the cluster had committed up to {max}.',
    'ctx.atFirst': 'At that first read, {ctx}',

    /* The stale read story (model.js staleStory()). */
    'sr.nothing': 'nothing',
    'sr.cluster': 'the cluster',
    'sr.wrote': ', the value c{c} wrote at {at}',
    'sr.triedWrite': ', the value c{c} tried to write at {at}',
    'sr.neverWritten': ', as if k{key} had never been written',
    'sr.answered': 'At {at} {who} answered c{c}\'s read of k{key} with {val}{tail}.',
    'sr.over': 'But put k{key} = {v} by c{c} had already finished at {done}, before that read began at {began}.',
    'sr.earlier': (p) => `At ${p.at} c${p.c} read k${p.key} from n${p.node} and got ${p.got}, although put k${p.key} = ${p.value}` +
      `${p.wc != null ? ' by c' + p.wc + ' had finished at ' + p.wdone : ' had finished'}, before that read began. From then on ${p.got} is the newer value.`,
    'sr.backTo': (p) => `At ${p.at} ${p.who} answered ${p.later ? 'a later read by c' + p.c : 'a read by c' + p.c} with ${p.value}, going back to the older value.`,
    'sr.noOrder': 'No order of the {n} operations on k{key} fits that answer together with the others.',
  },

  id: {
    'meta.desc': 'Raft consensus yang ditulis dari nol di Rust dan diuji di simulator deterministik. Replay seed mana pun langsung di browser.',
    'pitch': 'Raft consensus yang ditulis dari nol di Rust dan diuji di simulator deterministik. Setiap crash, partition, dan message yang hilang bisa di-replay persis dari seed-nya.',
    'mode.loading': 'Memuat simulator.',
    'mode.wasm': 'Simulator aslinya jalan di tab ini, di-compile ke WebAssembly.',
    'mode.sample': 'Ini contoh run yang sudah direkam. Build WebAssembly-nya belum ada di sini.',

    'aria.stage': 'Replay cluster',
    'aria.cluster': (p) => `Replay seed ${p.seed} dengan bug ${p.bug}: ${p.nodes} node, ${p.clients} client` +
      (p.kind ? `, berakhir dengan ${p.kind}` : ''),
    'aria.playback': 'Pemutaran',
    'aria.speed': 'Kecepatan putar, dalam waktu virtual',
    'aria.timeline': 'Linimasa',
    'aria.seconds': '{s} detik',
    'aria.log': 'Log kejadian',
    'aria.stats': 'Statistik run',

    'try.label': 'Cari seed yang gagal untuk',
    'try.stop': 'Berhenti',
    'hunt.searching': 'Mencari {name}: {n} seed sudah dicek',
    'lead': 'mulai dari {s} s, sebelum pelanggarannya',

    'play': 'Putar',
    'pause': 'Jeda',

    'key.elect': 'leader terpilih, beserta term-nya',
    'key.crash': 'crash',
    'key.restart': 'restart',
    'key.part': 'partition',
    'key.viol': 'pelanggaran',

    'v.at': 'pada {s} s',
    'v.atStale': 'read dijawab pada {s} s, ketahuan dari riwayat client',
    'v.atHistory': 'ketahuan dari riwayat lengkap client',
    'hist.title': 'Operasi pada k{key}, dari dipanggil sampai dijawab. Jeda yang panjang digambar lebih pendek.',
    'hist.from': ' dari n{n}',
    'hist.span': (p) => `${p.a} sampai ${p.b != null ? p.b + ' s' : 'tidak dijawab'}`,

    'run.h': 'Jalankan seed',
    'run.btn': 'Jalankan',
    'sweep.btn': 'Sweep {n} seed',
    'sweep.note': 'Sweep menjalankan simulator aslinya, jadi butuh build WebAssembly. Untuk sementara halaman ini menampilkan contoh yang sudah direkam.',
    'sw.checked': 'dicek',
    'sw.failed': 'gagal',
    'sw.time': 'detik, di tab ini',
    'sw.range': 'seed {a} sampai {b}, bug {bug}',
    'sw.first': 'Gagal pertama di seed <b>{seed}</b>, ketahuan setelah {after} seed.',
    'sw.replay': 'Replay seed {seed}',
    'sw.allHeld': 'Semua invariant aman di semua seed.',
    'sw.someHeld': 'Semua invariant aman di seed-seed ini. {bug} butuh jadwal yang lebih langka, coba rentang berikutnya.',
    'sw.next': 'Sweep {n} berikutnya',
    'sw.stopped': 'Sweep berhenti: {msg}',

    'st.running': 'Menjalankan seed {seed}…',
    'st.simulated': 'Mensimulasikan {s} s waktu virtual dalam {ms} ms.',
    'st.sampleOther': 'Contoh rekaman ini memakai {bug}; bug lain butuh build WebAssembly.',
    'st.sample': 'Contoh rekaman.',
    'st.couldNot': 'Gagal menjalankan: {msg}',
    'st.loaded': '{url} sudah dimuat.',
    'st.searchStopped': 'Pencarian berhenti: {msg}',
    'st.huntStopped': 'Dihentikan setelah {n} seed {name} tanpa ada yang gagal ({secs} s).',
    'st.huntNone': 'Tidak ada yang gagal untuk {name} di seed 0 sampai {max}.',
    'st.huntFound': 'Seed gagal pertama untuk {name} adalah {seed}, ketemu setelah {n} seed dalam {secs} s.',

    'events.h': 'Kejadian',
    'stats.h': 'Run ini',
    'stat.messages': 'message',
    'stat.dropped': 'hilang',
    'stat.crashes': 'crash',
    'stat.partitions': 'partition',
    'stat.leaders': 'leader terpilih',
    'stat.opsOk': 'op ok',
    'stat.opsUnknown': 'op tak jelas hasilnya',
    'stat.maxCommit': 'commit tertinggi',

    'read.h': 'Cara membaca gambarnya',
    'legend.leader': '<b>Leader.</b> Lingkaran penuh. Angka di dalam tiap node adalah term-nya saat ini.',
    'legend.candidate': '<b>Candidate.</b> Cincin putus-putus, sedang minta suara.',
    'legend.follower': '<b>Follower.</b> Cincin polos.',
    'legend.crashed': '<b>Crash.</b> Cincin patah. Saat hidup lagi, yang tersisa cuma apa yang sudah ditulis ke disk.',
    'legend.messages': '<b>Message.</b> Titik: AppendEntries. Titik berlubang: RequestVote. Kotak: request dari client.',
    'legend.dropped': '<b>Hilang.</b> Abu-abu, memudar di tengah jalan. Tidak pernah sampai.',
    'legend.partition': '<b>Partition.</b> Garis yang terputus. Tidak ada yang bisa lewat sampai jaringan pulih.',
    'legend.logs': '<b>Log.</b> Satu blok per entry, dijajarkan menurut index. Blok penuh sudah di-commit, yang cuma bergaris tepi belum. Warnanya berganti setiap ganti term.',

    'tested.h': 'Cara pengujiannya',
    'tested.p1': 'Node-nya tidak pernah menyentuh jam atau socket sungguhan. Satu seed menggerakkan random number generator yang menentukan setiap delay message, drop, crash, dan partition, dan cluster-nya berjalan di waktu virtual. Seed yang sama selalu menghasilkan run yang sama. Jadi kegagalan tidak pernah berupa flaky test: bisa ditonton di sini, diperbaiki, lalu seed yang persis sama dijalankan lagi.',
    'tested.p2': 'Ada empat pengecekan yang menentukan sebuah run lolos atau tidak. Dua yang pertama jalan setelah setiap langkah, dua yang terakhir atas keseluruhan run.',
    'inv.1': '<b>Election safety.</b> Paling banyak satu leader per term, kapan pun.',
    'inv.2': '<b>State machine safety.</b> Tidak boleh ada dua node yang meng-apply entry berbeda di index yang sama, termasuk node yang habis restart.',
    'inv.3': '<b>Linearizability.</b> Riwayat operasi client cocok dengan satu urutan tunggal yang tetap sesuai dengan waktu nyata.',
    'inv.4': '<b>Progress.</b> Gangguan berhenti di 10 s. Paling lambat di 13 s harus sudah ada leader, dan setelah itu harus ada operasi client yang selesai.',
    'bugs.h': 'Lima bug yang sengaja ditanam',
    'bugs.p': 'Masing-masing adalah kesalahan yang pernah dibuat implementasi Raft sungguhan, dan bisa dinyalakan lewat flag. Pilih salah satu di atas, lalu sweep 1.000 seed untuk melihat seberapa sering simulator menemukan jadwal yang melanggar invariant.',
    'bug.long.forget-vote': 'Suara yang sudah diberikan tidak ditulis ke disk. Setelah crash, node bisa memberi suara lagi di term yang sama.',
    'bug.long.skip-log-check': 'Suara diberikan tanpa mengecek apakah log candidate paling tidak sama barunya dengan log sendiri (§5.4.1).',
    'bug.long.commit-old-term': 'Leader meng-commit entry dari term sebelumnya hanya dengan menghitung replika. Ini bug Figure 8 (§5.4.2).',
    'bug.long.trust-leader-commit': 'Follower menaikkan commit index-nya mengikuti leader, bahkan melewati entry yang belum pernah dicocokkan leader dengan log-nya.',
    'bug.long.stale-read': 'Leader melayani read dari state machine-nya sendiri tanpa memastikan dirinya masih leader, jadi leader yang sudah lengser terus mengembalikan nilai lama (§8).',
    'name.h': 'Soal nama',
    'name.p': 'Musyawarah adalah cara orang Indonesia memutuskan sesuatu bersama: semua pihak berembuk sampai bisa sepakat, dan kesepakatan itu disebut mufakat. Raft melakukan hal yang sama antar mesin. Sekelompok node yang setara menyepakati satu log yang berurutan, walaupun sebagian anggotanya crash atau tidak bisa saling mendengar.',
    'foot.tech': 'Core-nya Rust, di-compile ke WebAssembly. Tanpa framework.',

    'bug.short.none': 'Raft yang benar. Hasil sweep seharusnya bersih.',
    'bug.short.forget-vote': 'Node lupa suaranya begitu crash, jadi bisa memberi suara dua kali di satu term.',
    'bug.short.skip-log-check': 'Suara diberikan tanpa mengecek apakah log candidate ketinggalan.',
    'bug.short.commit-old-term': 'Leader meng-commit entry dari term lama cukup dengan menghitung replika (Figure 8).',
    'bug.short.trust-leader-commit': 'Follower percaya commit index leader melebihi apa yang benar-benar sudah ia cek.',
    'bug.short.stale-read': 'Leader menjawab read dari state-nya sendiri tanpa mengecek apakah ia masih leader (§8).',

    'cause.forget-vote': 'Node yang crash setelah memberi suara hidup lagi tanpa ingat suaranya, jadi bisa memberi suara dua kali di satu term.',
    'cause.skip-log-check': 'Suara diberikan tanpa membandingkan log, jadi candidate yang tidak punya entry yang sudah di-commit bisa menang lalu menimpanya.',
    'cause.commit-old-term': 'Leader menganggap entry dari term lama sudah di-commit hanya dengan menghitung replika. Leader berikutnya masih bisa menimpanya (Figure 8).',
    'cause.trust-leader-commit': 'Follower menaikkan commit index-nya sampai setara leader, melewati entry yang belum pernah ia cek, lalu meng-apply entry yang ternyata tidak cocok.',
    'cause.stale-read': 'Node yang merasa dirinya leader menjawab read dari state machine-nya sendiri tanpa mengecek apakah ia masih leader. Akibatnya leader yang sudah lengser, atau yang baru saja terpilih, bisa memberikan nilai yang sudah diganti oleh cluster.',

    'ev.start': '{n} node mulai sebagai follower, term 0',
    'ev.leader': 'n{n} jadi leader, term {term}',
    'ev.candidate': 'n{n} timeout dan minta suara, term {term}',
    'ev.stepDown': 'n{n} turun jadi follower, term {term}',
    'ev.discard': 'n{n} membuang {count} entry yang bentrok setelah index {keep}',
    'ev.commit': 'entry sampai {index} sudah di-commit (n{n})',
    'ev.crash': 'n{n} crash',
    'ev.restart': 'n{n} restart dari state di disk-nya',
    'ev.split': 'jaringan terbelah {groups}',
    'ev.heal': 'partition pulih',
    'ev.send': (p) => `${p.c} mengirim ${p.op}${p.node != null ? ' ke n' + p.node : ''}`,
    'ev.retry': (p) => `${p.c} retry ${p.op}${p.node != null ? ' ke n' + p.node : ''}`,
    'ev.unknown': '{c} menyerah pada {op}, hasilnya tidak diketahui',

    'role.crashed': 'crash',
    'cv.broken': 'invariant dilanggar',
    'cv.agreed': 'entry disepakati',
    'cv.noLeader': 'belum ada leader',
    'cl.waitingOn': 'menunggu n{n}',
    'cl.waiting': 'menunggu',
    'cl.retryingAt': 'retry ke n{n}',
    'cl.retrying': 'retry',
    'cl.okFrom': 'ok dari n{n}',
    'cl.unknown': 'menyerah, hasil tak jelas',
    'cl.stale': 'dari n{n}, basi',
    'cl.before': 'sebelumnya: ',
    'lg.logs': 'log',
    'lg.endsAt': '… sampai {n}',

    'st.twoLeaders': 'n{a} memenangkan pemilihan untuk term {term} pada {ta}. Pada {tb}, n{b} juga menang di term yang sama.',
    'st.twoLeadersOnly': 'Ada dua node yang sama-sama jadi leader di term {term}.',
    'st.diverged': 'n{a} meng-apply entry term {termA} di index {idx} pada {ta}. Pada {tb}, n{b} meng-apply entry term {termB} di index yang sama.',
    'st.noProgress': 'Gangguan berhenti pada {from}. Pada {end}, cluster masih belum punya leader atau belum ada operasi client yang selesai.',
    'inv.two-leaders': 'Election safety hanya mengizinkan satu leader per term, selamanya. Dua leader di satu term bisa masing-masing meng-commit entry yang berbeda di index yang sama.',
    'inv.diverged': 'State machine safety: setiap node meng-apply entry yang sama di setiap index. Sekarang replika-replika ini menyimpan data yang berbeda, jadi hasil read tergantung node mana yang menjawab.',
    'inv.lost-commit': 'Leader completeness: entry yang sudah di-commit di satu term pasti ada di log setiap leader sesudahnya. Leader yang tidak punya entry itu akan menimpanya di follower-nya, sehingga write yang sudah dikonfirmasi cluster jadi batal.',
    'inv.apply-order': 'Node meng-apply log-nya secara berurutan, tiap index sekali, dan mulai lagi dari 1 setiap habis restart.',
    'inv.old-term-commit': 'Figure 8: leader hanya boleh meng-commit entry dari term-nya sendiri dengan menghitung salinan; entry yang lebih lama ikut ter-commit di bawahnya. Entry lama yang sudah tersimpan di mayoritas node masih bisa ditimpa leader berikutnya.',
    'inv.not-linearizable': 'Linearizability: setiap operasi harus terlihat seperti berlaku di satu titik waktu antara saat dipanggil dan saat dijawab. Tidak ada urutan seperti itu yang bisa menjelaskan apa yang dilihat client ini.',
    'inv.no-progress': 'Progress: begitu gangguan berhenti, cluster harus memilih leader dan melayani client lagi.',
    'inv.stuck-op': 'Progress: begitu gangguan berhenti dan cluster sudah diberi waktu sedetik untuk tenang, setiap operasi yang dikirim client harus selesai.',
    'inv.commit-lag': 'Progress: saat client sudah diam, leader meng-commit semua yang ia pegang dan setiap node yang bisa dijangkaunya ikut menyusul.',

    'ctx.newer': (p) => `${cutID(p)} jadi leader term ${p.term}, padahal n${p.newest} sudah jadi leader term ${p.term2}` +
      (p.since != null ? ` sejak ${p.since}.` : '.'),
    'ctx.moved': (p) => `${cutID(p)} jadi leader term ${p.term}, padahal node lain di cluster sudah pindah ke term ${p.maxTerm}.`,
    'ctx.fresh': (p) => `n${p.id} baru jadi leader term ${p.term}${p.at != null ? ' pada ' + p.at : ''} dan entry pertamanya (index ${p.first}) ` +
      'belum di-commit, jadi ia belum meng-apply semua write yang sudah dikonfirmasi leader sebelumnya.',
    'ctx.behind': 'n{id} baru meng-apply entry sampai index {commit}, padahal cluster sudah meng-commit sampai {max}.',
    'ctx.atFirst': 'Saat read pertama itu, {ctx}',

    'sr.nothing': 'kosong',
    'sr.cluster': 'cluster',
    'sr.wrote': ', nilai yang ditulis c{c} pada {at}',
    'sr.triedWrite': ', nilai yang coba ditulis c{c} pada {at}',
    'sr.neverWritten': ', seolah-olah k{key} belum pernah ditulis',
    'sr.answered': (p) => `Pada ${p.at}, ${p.who} menjawab read dari c${p.c} untuk k${p.key} dengan ${p.empty ? 'jawaban kosong' : p.val}${p.tail}.`,
    'sr.over': 'Padahal put k{key} = {v} dari c{c} sudah selesai pada {done}, sebelum read itu dimulai pada {began}.',
    'sr.earlier': (p) => `Pada ${p.at}, c${p.c} membaca k${p.key} dari n${p.node} dan mendapat ${p.got}, padahal put k${p.key} = ${p.value}` +
      `${p.wc != null ? ' dari c' + p.wc + ' sudah selesai pada ' + p.wdone : ' sudah selesai'}, sebelum read itu dimulai. Sejak itu, ${p.got} adalah nilai yang lebih baru.`,
    'sr.backTo': (p) => `Pada ${p.at}, ${p.who} menjawab ${p.later ? 'read berikutnya dari c' + p.c : 'read dari c' + p.c} dengan ${p.value}, kembali ke nilai yang lebih lama.`,
    'sr.noOrder': 'Tidak ada urutan dari {n} operasi pada k{key} yang cocok dengan jawaban itu sekaligus dengan operasi lainnya.',
  },
};

/* "n1 was cut off with n2 and n3 and " / "n1 " (English nodeContext prefix). */
function cutEN(p) {
  if (p.cut == null) return `n${p.id} `;
  return `n${p.id} was cut off${p.cut.length ? ' with ' + nodeList(p.cut, ' and ') : ' on its own'} and `;
}
/* "n1 masih merasa" / "n1 terputus dari cluster bersama n2, tapi masih merasa" */
function cutID(p) {
  if (p.cut == null) return `n${p.id} masih merasa`;
  return p.cut.length
    ? `n${p.id} terputus dari cluster bersama ${nodeList(p.cut, ' dan ')}, tapi masih merasa`
    : `n${p.id} terputus sendirian dari cluster, tapi masih merasa`;
}
