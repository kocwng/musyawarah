/*
 * Canvas drawing of the cluster: five nodes on a circle, messages on the
 * wire, the partition cut, clients at the edge, and every node's log as an
 * index-aligned ledger so divergence reads as a column that doesn't match.
 */

import { inFlight, divergedIndexes } from './model.js';
import { t as tr } from './i18n.js';

const TAU = Math.PI * 2;

export function readColors() {
  const cs = getComputedStyle(document.documentElement);
  const v = (name) => cs.getPropertyValue(name).trim();
  return { bg: v('--bg'), ink: v('--ink'), mute: v('--mute'), faint: v('--faint'), red: v('--red') };
}

function font(ctx, weight, size, stretch = 'normal') {
  ctx.font = `${weight} ${stretch} ${size}px Archivo, "Helvetica Neue", Arial, sans-serif`;
  if ('fontStretch' in ctx) ctx.fontStretch = stretch;
}

export class ClusterView {
  constructor(canvas) {
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d');
    this.colors = readColors();
    this.L = null;
  }

  layout(nodes, clients) {
    const w = this.canvas.parentElement.clientWidth;
    const narrow = w < 720;
    const L = { w, narrow, nodes, clients, pos: [], cpos: [] };
    if (!narrow) {
      const h = Math.round(Math.min(520, Math.max(420, w * 0.39)));
      const left = Math.min(170, w * 0.15);
      const right = w * 0.57;
      L.h = h;
      L.cx = (left + right) / 2;
      L.cy = h / 2;
      L.R = Math.min((right - left) / 2 - 64, h / 2 - 88);
      L.cy = h / 2 + 8;
      L.nr = Math.max(22, Math.min(32, L.R * 0.18));
      // Messages leave a client at the right end of its column, clear of its text.
      const edge = Math.max(150, left - 6);
      for (let c = 1; c <= clients; c++) {
        const y = L.cy - 22 + (c - (clients + 1) / 2) * 86;
        L.cpos[c] = { x: 7, y, textX: 22, below: true, ex: edge, ey: y + 5 };
      }
      // Top-aligned with n1, so the violation note has room underneath.
      const y0 = Math.max(12, L.cy - L.R - L.nr - 30);
      L.ledger = { x0: Math.round(w * 0.62), x1: w, y0, rowH: 30, stride: 11, bw: 9, bh: 12 };
      L.ledger.bottom = y0 + 36 + nodes * 30;
    } else {
      const top = 70;
      L.R = w * 0.26;
      L.nr = Math.max(17, Math.min(24, L.R * 0.2));
      L.cx = w / 2;
      L.cy = top + L.R + 52;
      const colW = w / clients;
      for (let c = 1; c <= clients; c++) {
        const x = (c - 1) * colW + 1;
        L.cpos[c] = { x, y: 12, textX: x + 14, below: true, ex: x + 5, ey: 12 + 50 };
      }
      const ly = L.cy + L.R + 88;
      L.ledger = { x0: 0, x1: w, y0: ly, rowH: 26, stride: 9, bw: 7, bh: 11 };
      L.ledger.bottom = ly + 34 + nodes * 26;
      L.h = Math.round(ly + 34 + nodes * 26 + 8);
    }
    for (let i = 1; i <= nodes; i++) {
      const a = -Math.PI / 2 + ((i - 1) * TAU) / nodes;
      L.pos[i] = { x: L.cx + L.R * Math.cos(a), y: L.cy + L.R * Math.sin(a), a };
    }
    this.L = L;
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    this.canvas.style.height = L.h + 'px';
    this.canvas.width = Math.round(w * dpr);
    this.canvas.height = Math.round(L.h * dpr);
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return L;
  }

  endpoint(id) {
    const L = this.L;
    if (typeof id === 'string' && id[0] === 'c') {
      const c = L.cpos[+id.slice(1)];
      return c ? { x: c.ex, y: c.ey, r: 0 } : null;
    }
    const p = L.pos[id];
    return p ? { x: p.x, y: p.y, r: L.nr } : null;
  }

  draw(model, state, t, view) {
    const { ctx, colors: C } = this;
    const L = this.L;
    if (!L) return;
    ctx.clearRect(0, 0, L.w, L.h);
    const N = model.trace.nodes;
    const vActive = view.violationActive;
    const bad = view.offenders;

    const stale = vActive && view.stale ? view.stale : null;
    this.drawEdges(state, N);
    this.drawClientGuides(state);
    // under the centre label, so the verdict stays readable where they cross
    if (stale) this.drawStaleReply(stale);
    this.drawCenter(state, vActive, model);
    this.drawClients(model, state, t, stale);
    this.drawMessages(model, t, view.persist || 0);
    for (let i = 1; i <= N; i++) this.drawNode(i, state.nodes[i], t, vActive && bad.has(i));
    this.drawLedger(state, vActive, bad, model, view.divergedAt);
    if (state.partition) {
      ctx.fillStyle = C.ink;
      font(ctx, 600, 12, 'semi-expanded');
      ctx.textAlign = 'left';
      ctx.textBaseline = 'alphabetic';
      const txt = tr('cv.partition') + '  ' + state.partition.map((g) => g.map((x) => 'n' + x).join(' ')).join('  /  ');
      if (L.narrow) {
        ctx.textAlign = 'center';
        ctx.fillText(txt, L.cx, L.cy + L.R + L.nr + 40);
      } else {
        ctx.fillText(txt, L.cx - L.R, L.h - 14);
      }
    }
  }

  sameSide(state, a, b) {
    if (!state.partition) return true;
    return state.partition.some((g) => g.includes(a) && g.includes(b));
  }

  drawEdges(state, N) {
    const { ctx, colors: C, L } = this;
    ctx.lineWidth = 1;
    for (let a = 1; a <= N; a++) {
      for (let b = a + 1; b <= N; b++) {
        const p = L.pos[a], q = L.pos[b];
        const cut = !this.sameSide(state, a, b);
        if (!cut) {
          ctx.strokeStyle = C.faint;
          ctx.setLineDash([]);
          ctx.beginPath();
          ctx.moveTo(p.x, p.y);
          ctx.lineTo(q.x, q.y);
          ctx.stroke();
          continue;
        }
        // Severed edge: two stubs with a gap and a double bar across the cut.
        const dx = q.x - p.x, dy = q.y - p.y;
        const len = Math.hypot(dx, dy);
        const ux = dx / len, uy = dy / len;
        // Diagonals pass close to the centre text, so cut them nearer a node.
        const side = b - a === 1 || (a === 1 && b === N);
        const f = side ? 0.5 : 0.26;
        const mx = p.x + dx * f, my = p.y + dy * f;
        const gap = 9;
        ctx.strokeStyle = C.faint;
        ctx.setLineDash([2, 4]);
        ctx.beginPath();
        ctx.moveTo(p.x, p.y);
        ctx.lineTo(mx - ux * gap, my - uy * gap);
        ctx.moveTo(mx + ux * gap, my + uy * gap);
        ctx.lineTo(q.x, q.y);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.strokeStyle = C.ink;
        ctx.lineWidth = 1.5;
        const nx = -uy * 6, ny = ux * 6;
        for (const off of [-3.5, 3.5]) {
          ctx.beginPath();
          ctx.moveTo(mx + ux * off - nx, my + uy * off - ny);
          ctx.lineTo(mx + ux * off + nx, my + uy * off + ny);
          ctx.stroke();
        }
        ctx.lineWidth = 1;
      }
    }
  }

  /*
   * A message is a dot moving from sender to receiver with a streak behind it
   * that brightens toward the head. Most messages are in flight for a few
   * virtual ms, so the streak lingers for `persist` ms after arrival (or after
   * the drop point, halfway) and fades; otherwise traffic would be invisible
   * at any speed a person can follow.
   */
  drawMessages(model, t, persist) {
    const { ctx, colors: C } = this;
    const list = inFlight(model, t, persist);
    for (const { ev, p, fade } of list) {
      const a = this.endpoint(ev.from), b = this.endpoint(ev.to);
      if (!a || !b) continue;
      const dx = b.x - a.x, dy = b.y - a.y;
      const len = Math.hypot(dx, dy) || 1;
      const ux = dx / len, uy = dy / len;
      const ox = -uy * 3.5, oy = ux * 3.5; // keep the two directions apart
      const sx = a.x + ux * (a.r + 3) + ox, sy = a.y + uy * (a.r + 3) + oy;
      const ex = b.x - ux * (b.r + 3) + ox, ey = b.y - uy * (b.r + 3) + oy;
      const h = Math.min(p, ev.drop ? 0.5 : 1);
      const x = sx + (ex - sx) * h, y = sy + (ey - sy) * h;
      const col = ev.drop || ev.lost ? C.mute : C.ink;

      // streak from the sender (transparent) to the head (solid)
      const tx = sx + (ex - sx) * Math.max(0, h - 0.7), ty = sy + (ey - sy) * Math.max(0, h - 0.7);
      const grad = ctx.createLinearGradient(tx, ty, x, y);
      grad.addColorStop(0, /^#[0-9a-f]{6}$/i.test(col) ? col + '00' : 'transparent');
      grad.addColorStop(1, col);
      ctx.globalAlpha = 0.55 * fade;
      ctx.strokeStyle = grad;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(tx, ty);
      ctx.lineTo(x, y);
      ctx.stroke();

      ctx.globalAlpha = fade;
      const isResp = ev.type.endsWith('-resp');
      if (ev.type === 'client' || ev.type === 'client-resp') {
        ctx.fillStyle = col;
        ctx.fillRect(x - 3, y - 3, 6, 6);
      } else if (ev.type.startsWith('vote')) {
        ctx.strokeStyle = col;
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.arc(x, y, isResp ? 2.6 : 3.6, 0, TAU);
        ctx.fillStyle = C.bg;
        ctx.fill();
        ctx.stroke();
      } else {
        ctx.fillStyle = col;
        ctx.beginPath();
        ctx.arc(x, y, isResp ? 2.2 : 3.2, 0, TAU);
        ctx.fill();
      }
      ctx.globalAlpha = 1;
      ctx.lineWidth = 1;
    }
  }

  drawNode(i, n, t, isBad) {
    const { ctx, colors: C, L } = this;
    const p = L.pos[i];
    const r = L.nr;
    const sinceRole = t - n.roleT;

    if (!n.crashed && n.role === 'leader' && sinceRole >= 0 && sinceRole < 450) {
      const k = sinceRole / 450;
      ctx.globalAlpha = 1 - k;
      ctx.strokeStyle = C.ink;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.arc(p.x, p.y, r + 6 + k * 26, 0, TAU);
      ctx.stroke();
      ctx.globalAlpha = 1;
    }

    ctx.setLineDash([]);
    if (n.crashed) {
      ctx.fillStyle = C.bg;
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, 0, TAU);
      ctx.fill();
      ctx.strokeStyle = C.mute;
      ctx.lineWidth = 1.5;
      // broken ring: two arcs with gaps, plus a slash
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, -0.5, 1.9);
      ctx.stroke();
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, 2.4, 5.4);
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(p.x - r * 0.55, p.y + r * 0.55);
      ctx.lineTo(p.x + r * 0.55, p.y - r * 0.55);
      ctx.stroke();
    } else if (n.role === 'leader') {
      ctx.fillStyle = C.ink;
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, 0, TAU);
      ctx.fill();
      ctx.strokeStyle = C.ink;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.arc(p.x, p.y, r + 5, 0, TAU);
      ctx.stroke();
    } else {
      ctx.fillStyle = C.bg;
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, 0, TAU);
      ctx.fill();
      ctx.strokeStyle = C.ink;
      if (n.role === 'candidate') {
        ctx.lineWidth = 2;
        ctx.setLineDash([4, 3.5]);
        ctx.lineDashOffset = -t * 0.02;
      } else {
        ctx.lineWidth = 1.5;
      }
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, 0, TAU);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.lineDashOffset = 0;
    }

    if (isBad) {
      ctx.strokeStyle = C.red;
      ctx.lineWidth = 2.5;
      ctx.beginPath();
      ctx.arc(p.x, p.y, r + 10, 0, TAU);
      ctx.stroke();
    }
    ctx.lineWidth = 1;

    // term inside
    const fg = n.crashed ? C.mute : n.role === 'leader' ? C.bg : C.ink;
    ctx.fillStyle = fg;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'alphabetic';
    font(ctx, 700, Math.round(r * 0.72), 'expanded');
    ctx.fillText(String(n.term), p.x, p.y + r * 0.2);
    font(ctx, 500, Math.max(8, Math.round(r * 0.3)), 'normal');
    ctx.fillText(tr('cv.term'), p.x, p.y + r * 0.58);

    // name + role, outside the circle along the radius
    const d = r + (L.narrow ? 16 : 22);
    const lx = p.x + Math.cos(p.a) * d;
    const ly = p.y + Math.sin(p.a) * d;
    const cos = Math.cos(p.a);
    ctx.textAlign = Math.abs(cos) < 0.3 ? 'center' : cos > 0 ? 'left' : 'right';
    const above = Math.sin(p.a) < -0.3;
    const roleWord = tr(n.crashed ? 'role.crashed' : 'role.' + n.role);
    ctx.fillStyle = isBad ? C.red : n.crashed ? C.mute : C.ink;
    font(ctx, 800, L.narrow ? 13 : 15, 'expanded');
    const nameY = above ? ly - (L.narrow ? 12 : 14) : ly + 4;
    ctx.fillText('n' + i, lx, nameY);
    font(ctx, 500, L.narrow ? 10 : 12, 'normal');
    ctx.fillStyle = isBad ? C.red : n.role === 'follower' || n.crashed ? C.mute : C.ink;
    ctx.fillText(roleWord, lx, nameY + (L.narrow ? 12 : 15));
  }

  drawCenter(state, vActive, model) {
    const { ctx, colors: C, L } = this;
    // Clear the edges behind the centre text (background colour, no outline).
    ctx.fillStyle = C.bg;
    let cw = L.narrow ? 54 : 70;
    const ch = L.narrow ? 30 : 40;
    if (vActive) {
      font(ctx, 800, L.narrow ? 15 : 20, 'expanded');
      cw = Math.max(cw, ctx.measureText(model.trace.violation.kind).width / 2 + 6);
    }
    ctx.fillStyle = C.bg;
    ctx.fillRect(L.cx - cw, L.cy - ch, cw * 2, ch * 1.95);
    ctx.textAlign = 'center';
    ctx.textBaseline = 'alphabetic';
    if (vActive) {
      ctx.fillStyle = C.red;
      font(ctx, 800, L.narrow ? 15 : 20, 'expanded');
      ctx.fillText(model.trace.violation.kind, L.cx, L.cy + 2);
      font(ctx, 500, L.narrow ? 10 : 12, 'normal');
      ctx.fillText(tr('cv.broken'), L.cx, L.cy + (L.narrow ? 16 : 22));
      return;
    }
    ctx.fillStyle = C.ink;
    font(ctx, 300, L.narrow ? 30 : 46, 'expanded');
    ctx.fillText(String(state.maxCommit), L.cx, L.cy + (L.narrow ? 4 : 8));
    font(ctx, 500, L.narrow ? 10 : 12, 'normal');
    ctx.fillStyle = C.mute;
    ctx.fillText(tr('cv.agreed'), L.cx, L.cy + (L.narrow ? 19 : 28));
    let leader = 0;
    for (let i = 1; i < state.nodes.length; i++) {
      const n = state.nodes[i];
      if (!n.crashed && n.role === 'leader' && (!leader || n.term > state.nodes[leader].term)) leader = i;
    }
    ctx.fillStyle = leader ? C.ink : C.mute;
    font(ctx, 600, L.narrow ? 10 : 12, 'semi-expanded');
    ctx.fillText(leader ? tr('cv.leader', { n: leader, term: state.nodes[leader].term }) : tr('cv.noLeader'), L.cx, L.cy + (L.narrow ? 33 : 46));
  }

  /* Faint dotted line from a waiting client to the node it asked. */
  drawClientGuides(state) {
    const { ctx, colors: C, L } = this;
    ctx.strokeStyle = C.faint;
    ctx.lineWidth = 1;
    ctx.setLineDash([1, 4]);
    for (let c = 1; c < state.clients.length; c++) {
      const cl = state.clients[c];
      const p = L.cpos[c];
      const pending = cl.phase === 'invoke' || cl.phase === 'retry';
      if (!p || !pending || cl.node == null || !L.pos[cl.node]) continue;
      const q = L.pos[cl.node];
      ctx.beginPath();
      ctx.moveTo(p.ex, p.ey);
      ctx.lineTo(q.x, q.y);
      ctx.stroke();
    }
    ctx.setLineDash([]);
  }

  /*
   * Each client: its id, the op it is on (or last finished) with the answer,
   * where that op stands, and on wide screens the op before it, so a read
   * that goes back in time shows next to the one before.
   */
  drawClients(model, state, t, stale) {
    const { ctx, colors: C, L } = this;
    const status = (cl) => {
      if (cl.phase === 'invoke') return cl.node != null ? tr('cl.waitingOn', { n: cl.node }) : tr('cl.waiting');
      if (cl.phase === 'retry') return cl.node != null ? tr('cl.retryingAt', { n: cl.node }) : tr('cl.retrying');
      if (cl.phase === 'ok') return cl.node != null ? tr('cl.okFrom', { n: cl.node }) : tr('cl.ok');
      if (cl.phase === 'unknown') return tr('cl.unknown');
      return '';
    };
    const opText = (op, phase, result) =>
      phase === 'ok' && op.startsWith('get') ? `${op} = ${result == null ? 'nil' : result}` : op;
    for (let c = 1; c < state.clients.length; c++) {
      const cl = state.clients[c];
      const p = L.cpos[c];
      if (!p) continue;
      const pending = cl.phase === 'invoke' || cl.phase === 'retry';
      const isStale = !!stale && stale.client === c;
      ctx.lineWidth = 1.5;
      ctx.strokeStyle = isStale ? C.red : C.ink;
      ctx.fillStyle = isStale ? C.red : pending ? C.ink : C.bg;
      ctx.fillRect(p.x, p.y, 10, 10);
      ctx.strokeRect(p.x + 0.75, p.y + 0.75, 8.5, 8.5);
      ctx.lineWidth = 1;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'alphabetic';
      ctx.fillStyle = isStale ? C.red : C.ink;
      font(ctx, 800, L.narrow ? 12 : 13, 'expanded');
      ctx.fillText('c' + c, p.x + 16, p.y + 10);
      if (!cl.op) continue;
      const fresh = pending || t - cl.t < 600;
      const x = p.x;
      ctx.fillStyle = isStale ? C.red : fresh ? C.ink : C.mute;
      font(ctx, 600, L.narrow ? 10 : 12, 'normal');
      ctx.fillText(opText(cl.op, cl.phase, cl.result), x, p.y + (L.narrow ? 27 : 30));
      ctx.fillStyle = isStale ? C.red : pending ? C.ink : C.mute;
      font(ctx, 500, L.narrow ? 10 : 11, 'normal');
      ctx.fillText(isStale ? tr('cl.stale', { n: stale.node }) : status(cl), x, p.y + (L.narrow ? 40 : 45));
      if (!L.narrow && cl.prev) {
        ctx.fillStyle = C.mute;
        ctx.globalAlpha = 0.75;
        ctx.fillText(tr('cl.before') + opText(cl.prev.op, cl.prev.phase, cl.prev.result) +
          (cl.prev.phase === 'unknown' ? ' ?' : ''), x, p.y + 61);
        ctx.globalAlpha = 1;
      }
    }
  }

  /* At the freeze of a stale read: the answer that should not have been given. */
  drawStaleReply(stale) {
    const { ctx, colors: C } = this;
    const a = this.endpoint(stale.node), b = this.endpoint('c' + stale.client);
    if (!a || !b) return;
    const dx = b.x - a.x, dy = b.y - a.y;
    const len = Math.hypot(dx, dy) || 1;
    const ux = dx / len, uy = dy / len;
    const ox = -uy * 3.5, oy = ux * 3.5;
    const sx = a.x + ux * (a.r + 3) + ox, sy = a.y + uy * (a.r + 3) + oy;
    const ex = b.x - ux * 4 + ox, ey = b.y - uy * 4 + oy;
    ctx.strokeStyle = C.red;
    ctx.fillStyle = C.red;
    ctx.lineWidth = 2;
    ctx.beginPath();
    ctx.moveTo(sx, sy);
    ctx.lineTo(ex, ey);
    ctx.stroke();
    ctx.fillRect(ex - 4, ey - 4, 8, 8);
    // the value it carried, just short of the client
    const back = Math.min(len * 0.4, this.L.narrow ? 46 : 64);
    const mx = ex - ux * back, my = ey - uy * back;
    const label = stale.value == null ? 'nil' : String(stale.value);
    font(ctx, 700, this.L.narrow ? 11 : 12, 'normal');
    ctx.textAlign = 'center';
    ctx.textBaseline = 'bottom';
    const tw = ctx.measureText(label).width;
    ctx.fillStyle = C.bg;
    ctx.fillRect(mx - tw / 2 - 4, my - 18, tw + 8, 15);
    ctx.fillStyle = C.red;
    ctx.fillText(label, mx, my - 4);
    ctx.textBaseline = 'alphabetic';
    ctx.lineWidth = 1;
  }

  drawLedger(state, vActive, bad, model, divergedAt) {
    const { ctx, colors: C, L } = this;
    const g = L.ledger;
    const N = model.trace.nodes;
    const labelW = L.narrow ? 30 : 38;
    const numW = L.narrow ? 34 : 44;
    const ax0 = g.x0 + labelW, ax1 = g.x1 - numW;
    const count = Math.max(4, Math.floor((ax1 - ax0) / g.stride));
    let maxLen = 0;
    for (let i = 1; i <= N; i++) maxLen = Math.max(maxLen, state.nodes[i].log.length);
    let start = Math.max(1, maxLen - count + 1);
    /* The disputed index the simulator flagged, or (without one) every index
       where committed entries disagree right now. Outlined on the offending
       rows only, so the red stays on what is wrong. */
    const diverged = vActive && model.trace.violation.kind === 'diverged'
      ? (divergedAt ? new Set([divergedAt]) : divergedIndexes(state)) : null;
    if (diverged && divergedAt) {
      // keep the disputed index in view, a third of the way in
      if (divergedAt < start) start = Math.max(1, divergedAt - Math.floor(count / 3));
    }
    const end = Math.max(start, Math.min(maxLen, start + count - 1));

    const shadeOf = (term) => (model.termRank.get(term) % 2 === 0 ? C.ink : C.mute);

    // header
    ctx.textBaseline = 'alphabetic';
    ctx.textAlign = 'left';
    ctx.fillStyle = C.ink;
    font(ctx, 800, L.narrow ? 12 : 13, 'expanded');
    ctx.fillText(tr('lg.logs'), g.x0, g.y0 + 10);
    ctx.textAlign = 'right';
    font(ctx, 500, L.narrow ? 10 : 11, 'normal');
    ctx.fillStyle = C.mute;
    ctx.fillText(tr('lg.commit'), g.x1, g.y0 + 10);
    // index ruler
    const rulerY = g.y0 + 26;
    const every = g.stride * 5 > 40 ? 5 : 10;
    ctx.textAlign = 'center';
    const mark = diverged && divergedAt >= start && divergedAt < start + count ? divergedAt : 0;
    for (let idx = start; idx <= start + count - 1; idx++) {
      if (idx % every !== 0 && idx !== 1) continue;
      if (mark && Math.abs(idx - mark) < 3) continue;
      const x = ax0 + (idx - start) * g.stride + g.bw / 2;
      ctx.fillStyle = C.mute;
      ctx.fillText(String(idx), x, rulerY);
    }
    if (mark) {
      ctx.fillStyle = C.red;
      font(ctx, 700, L.narrow ? 10 : 11, 'normal');
      ctx.fillText(String(mark), ax0 + (mark - start) * g.stride + g.bw / 2, rulerY);
      font(ctx, 500, L.narrow ? 10 : 11, 'normal');
      ctx.fillStyle = C.mute;
    }
    if (start > 1) {
      ctx.textAlign = 'left';
      ctx.fillText('…', ax0 - 12, rulerY);
    }
    ctx.strokeStyle = C.faint;
    ctx.beginPath();
    ctx.moveTo(g.x0, rulerY + 5.5);
    ctx.lineTo(g.x1, rulerY + 5.5);
    ctx.stroke();

    for (let i = 1; i <= N; i++) {
      const n = state.nodes[i];
      const y = rulerY + 10 + (i - 1) * g.rowH;
      const by = y + (g.rowH - g.bh) / 2 + 2;
      const isBad = vActive && bad.has(i);
      ctx.globalAlpha = n.crashed ? 0.4 : 1;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillStyle = isBad ? C.red : C.ink;
      font(ctx, n.role === 'leader' && !n.crashed ? 800 : 500, L.narrow ? 11 : 13, 'expanded');
      ctx.fillText('n' + i, g.x0, by + g.bh / 2);
      if (n.role === 'leader' && !n.crashed) {
        ctx.beginPath();
        ctx.arc(g.x0 + labelW - 9, by + g.bh / 2, 2.5, 0, TAU);
        ctx.fill();
      }

      if (n.log.length && n.log.length < start) {
        // the whole log sits left of the window: say how far behind it is
        ctx.fillStyle = C.mute;
        ctx.textAlign = 'left';
        font(ctx, 500, L.narrow ? 10 : 11, 'normal');
        ctx.fillText(tr('lg.endsAt', { n: n.log.length }), ax0, by + g.bh / 2);
      }
      let prevTerm; // label the first visible run too
      for (let idx = start; idx <= Math.min(end, n.log.length); idx++) {
        const term = n.log[idx - 1];
        const x = ax0 + (idx - start) * g.stride;
        const shade = shadeOf(term);
        const committed = idx <= n.commit;
        if (committed) {
          ctx.fillStyle = shade;
          ctx.fillRect(x, by, g.bw, g.bh);
        } else {
          ctx.strokeStyle = shade;
          ctx.lineWidth = 1;
          ctx.strokeRect(x + 0.5, by + 0.5, g.bw - 1, g.bh - 1);
        }
        if (term !== prevTerm) {
          // term boundary: small tick and the term number above the run
          ctx.fillStyle = C.mute;
          ctx.fillRect(x - 1, by - 4, 1, 3);
          let runLen = 1;
          while (idx - 1 + runLen < n.log.length && n.log[idx - 1 + runLen] === term && idx + runLen <= end) runLen++;
          if (runLen * g.stride >= 14 || idx === Math.min(end, n.log.length)) {
            ctx.textAlign = 'left';
            ctx.textBaseline = 'alphabetic';
            font(ctx, 500, L.narrow ? 8 : 9, 'normal');
            ctx.fillText('t' + term, x, by - 3);
          }
        }
        if (diverged && diverged.has(idx) && (isBad || !bad.size)) {
          ctx.strokeStyle = C.red;
          ctx.lineWidth = 1.5;
          ctx.strokeRect(x - 1.5, by - 1.5, g.bw + 3, g.bh + 3);
          ctx.lineWidth = 1;
        }
        prevTerm = term;
      }
      // commit number
      ctx.textAlign = 'right';
      ctx.textBaseline = 'middle';
      ctx.fillStyle = isBad ? C.red : C.ink;
      font(ctx, 600, L.narrow ? 11 : 13, 'semi-expanded');
      ctx.fillText(String(n.commit), g.x1, by + g.bh / 2);
      ctx.globalAlpha = 1;
    }
    ctx.textBaseline = 'alphabetic';
  }
}
