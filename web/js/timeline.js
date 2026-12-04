/*
 * The scrubber: a time axis with marks for elections, crashes, partitions and
 * the violation. Pointer drag and arrow keys both seek.
 */

import { readColors } from './cluster.js';
import { fmtNum } from './i18n.js';

function font(ctx, weight, size, stretch = 'normal') {
  ctx.font = `${weight} ${stretch} ${size}px Archivo, "Helvetica Neue", Arial, sans-serif`;
  if ('fontStretch' in ctx) ctx.fontStretch = stretch;
}

export class Timeline {
  constructor(canvas, onSeek) {
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d');
    this.onSeek = onSeek;
    this.colors = readColors();
    this.model = null;
    this.w = 0;
    this.h = 64;
    this.pad = 8;

    const seekAt = (e) => {
      if (!this.model) return;
      const rect = canvas.getBoundingClientRect();
      const x = Math.min(Math.max(e.clientX - rect.left, this.pad), this.w - this.pad);
      this.onSeek(((x - this.pad) / (this.w - 2 * this.pad)) * this.model.duration, true);
    };
    canvas.addEventListener('pointerdown', (e) => {
      canvas.setPointerCapture(e.pointerId);
      this.dragging = true;
      seekAt(e);
    });
    canvas.addEventListener('pointermove', (e) => { if (this.dragging) seekAt(e); });
    const stop = () => { this.dragging = false; };
    canvas.addEventListener('pointerup', stop);
    canvas.addEventListener('pointercancel', stop);
  }

  resize() {
    const w = this.canvas.parentElement.clientWidth;
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    this.w = w;
    this.canvas.style.height = this.h + 'px';
    this.canvas.width = Math.round(w * dpr);
    this.canvas.height = Math.round(this.h * dpr);
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  }

  x(t) {
    return this.pad + (t / this.model.duration) * (this.w - 2 * this.pad);
  }

  draw(t) {
    const { ctx, colors: C, model } = this;
    if (!model || !this.w) return;
    const w = this.w, h = this.h;
    ctx.clearRect(0, 0, w, h);
    const base = 34;
    const mk = model.markers;

    // partitions: a hatched band over the axis
    for (const p of mk.partitions) {
      const x0 = this.x(p.t), x1 = this.x(p.end);
      ctx.fillStyle = C.faint;
      ctx.fillRect(x0, base - 7, Math.max(1, x1 - x0), 14);
      ctx.save();
      ctx.beginPath();
      ctx.rect(x0, base - 7, Math.max(1, x1 - x0), 14);
      ctx.clip();
      ctx.strokeStyle = C.mute;
      ctx.lineWidth = 1;
      ctx.beginPath();
      for (let x = x0 - 14; x < x1; x += 5) {
        ctx.moveTo(x, base + 7);
        ctx.lineTo(x + 14, base - 7);
      }
      ctx.stroke();
      ctx.restore();
    }

    // axis: full span thin, played part thick
    ctx.fillStyle = C.faint;
    ctx.fillRect(this.pad, base - 0.5, w - 2 * this.pad, 1);
    ctx.fillStyle = C.ink;
    ctx.fillRect(this.pad, base - 1.5, this.x(t) - this.pad, 3);

    // seconds
    font(ctx, 500, 10);
    ctx.fillStyle = C.mute;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'alphabetic';
    const dur = model.duration;
    const pxPerSec = (w - 2 * this.pad) / (dur / 1000);
    const step = pxPerSec > 70 ? 1000 : pxPerSec > 30 ? 2000 : 5000;
    for (let s = 0; s <= dur; s += step) {
      const x = this.x(s);
      ctx.fillRect(x - 0.5, base + 8, 1, 4);
      ctx.fillText(fmtNum(s / 1000, 0, 3) + 's', Math.min(Math.max(x, 10), w - 10), h - 4);
    }

    // elections: ticks above the axis with the term
    ctx.fillStyle = C.ink;
    let lastLabelX = -1e9;
    for (const e of mk.elections) {
      const x = this.x(e.t);
      ctx.fillRect(x - 0.5, base - 16, 1, 12);
      if (x - lastLabelX > 22) {
        font(ctx, 700, 9, 'expanded');
        ctx.textAlign = 'center';
        ctx.fillText('t' + e.term, x, base - 19);
        lastLabelX = x;
      }
    }

    // crashes (x) and restarts (small ring) below the axis
    ctx.strokeStyle = C.ink;
    ctx.lineWidth = 1.5;
    for (const c of mk.crashes) {
      const x = this.x(c.t), y = base + 13;
      ctx.beginPath();
      ctx.moveTo(x - 3, y - 3); ctx.lineTo(x + 3, y + 3);
      ctx.moveTo(x + 3, y - 3); ctx.lineTo(x - 3, y + 3);
      ctx.stroke();
    }
    ctx.lineWidth = 1;
    for (const r of mk.restarts) {
      const x = this.x(r.t);
      ctx.beginPath();
      ctx.arc(x, base + 13, 3, 0, Math.PI * 2);
      ctx.stroke();
    }

    if (mk.violation) {
      const x = this.x(mk.violation.t);
      ctx.fillStyle = C.red;
      ctx.fillRect(x - 1, 4, 2, base + 4);
      ctx.beginPath();
      ctx.moveTo(x - 5, 4); ctx.lineTo(x + 5, 4); ctx.lineTo(x, 10);
      ctx.fill();
    }

    // playhead
    const px = this.x(t);
    ctx.fillStyle = C.ink;
    ctx.fillRect(px - 0.75, 6, 1.5, base + 2);
    ctx.fillRect(px - 4, base - 4, 8, 8);
  }
}
