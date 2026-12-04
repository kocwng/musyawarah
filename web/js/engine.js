/*
 * The only module that knows where traces come from.
 *
 * With web/musyawarah.wasm present it runs the real simulator (raw exports:
 * memory, run64, sweep64, out_ptr). Without it, it serves the two recorded
 * sample traces and reports that sweeping is unavailable. Everything else in
 * the page talks to the object returned by loadEngine() and nothing more.
 */

/* Largest seed the page can name: Number.MAX_SAFE_INTEGER (2^53 - 1). The CLI
   takes any u64; seeds past this one would need BigInt all through the page. */
export const MAX_SEED = Number.MAX_SAFE_INTEGER;

export const BUGS = ['none', 'forget-vote', 'skip-log-check', 'commit-old-term', 'trust-leader-commit', 'stale-read'];

const decoder = new TextDecoder();

async function instantiate(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`${url}: HTTP ${res.status}`);
  try {
    const { instance } = await WebAssembly.instantiateStreaming(res.clone(), {});
    return instance;
  } catch (_) {
    // Wrong MIME type from the server, or no streaming support.
    const { instance } = await WebAssembly.instantiate(await res.arrayBuffer(), {});
    return instance;
  }
}

function wasmEngine(instance) {
  const ex = instance.exports;
  const readJson = (len) => {
    // Read memory.buffer after the call: the module may have grown its memory.
    const bytes = new Uint8Array(ex.memory.buffer, ex.out_ptr(), len);
    return JSON.parse(decoder.decode(bytes));
  };
  /* Seeds are u64 in the simulator. A JS number holds every integer up to
     MAX_SEED exactly, and the module takes them as two u32 halves. */
  const halves = (seed) => [seed % 2 ** 32, Math.floor(seed / 2 ** 32)];
  return {
    mode: 'wasm',
    canSweep: true,
    async run(seed, bug) {
      const [lo, hi] = halves(seed);
      return readJson(ex.run64(lo, hi, bug | 0));
    },
    sweep(start, count, bug) {
      const [lo, hi] = halves(start);
      return readJson(ex.sweep64(lo, hi, count >>> 0, bug | 0));
    },
  };
}

function sampleEngine() {
  const cache = new Map();
  const get = async (file) => {
    if (!cache.has(file)) cache.set(file, fetch(file).then((r) => r.json()));
    return structuredClone(await cache.get(file));
  };
  return {
    mode: 'sample',
    canSweep: false,
    async run(_seed, bug) {
      return get(bug ? 'sample-trace-bug.json' : 'sample-trace.json');
    },
    sweep() {
      throw new Error('sweep needs musyawarah.wasm');
    },
  };
}

export async function loadEngine({ forceSample = false } = {}) {
  if (forceSample) return sampleEngine();
  try {
    return wasmEngine(await instantiate('musyawarah.wasm'));
  } catch (err) {
    console.info('musyawarah.wasm not available, using recorded samples:', err.message);
    return sampleEngine();
  }
}

/* Load any trace JSON by URL (?trace=... in the page URL). Handy for testing. */
export async function loadTraceUrl(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url}: HTTP ${r.status}`);
  return r.json();
}
