/*
 * Event log in plain words, following the playhead. Only a window of lines
 * around the current moment is in the DOM (a 13 s run has a few thousand
 * lines; restyling all of them on every scrub costs whole frames). Lines that
 * haven't happened yet are greyed. Clicking a line seeks there. If the reader
 * scrolls the list by hand, following backs off for a few seconds.
 */

import { lineCount } from './model.js';
import { t, fmtSec } from './i18n.js';

const BEFORE = 80;
const AFTER = 24;

const fmt = (ms) => fmtSec(ms) + 's';

export class EventLog {
  constructor(el, onSeek) {
    this.el = el;
    this.onSeek = onSeek;
    this.shown = -1;
    this.userScrollUntil = 0;
    const holdOff = () => { this.userScrollUntil = performance.now() + 4000; };
    el.addEventListener('wheel', holdOff, { passive: true });
    el.addEventListener('touchmove', holdOff, { passive: true });
    el.addEventListener('click', (e) => {
      const li = e.target.closest('li');
      if (li) {
        this.userScrollUntil = 0;
        this.onSeek(+li.dataset.t, false);
      }
    });
  }

  setModel(model) {
    this.model = model;
    this.shown = -1;
    this.userScrollUntil = 0;
    this.sync(0);
  }

  /* Redraw the visible lines in the current language, scroll left alone. */
  refresh(at) {
    if (!this.model) return;
    const top = this.el.scrollTop;
    const hold = this.userScrollUntil;
    this.shown = -1;
    this.userScrollUntil = 0;
    this.sync(at);
    if (performance.now() < hold) {
      this.el.scrollTop = top;
      this.userScrollUntil = hold;
    }
  }

  sync(at) {
    if (!this.model) return;
    const n = lineCount(this.model, at);
    if (n === this.shown || performance.now() < this.userScrollUntil) return;
    this.shown = n;
    const lines = this.model.lines;
    const lo = Math.max(0, n - BEFORE), hi = Math.min(lines.length, n + AFTER);
    const frag = document.createDocumentFragment();
    let nowLi = null;
    for (let i = lo; i < hi; i++) {
      const l = lines[i];
      const li = document.createElement('li');
      li.dataset.t = l.t;
      li.className = l.cls + (i >= n ? ' future' : '');
      if (i === n - 1) { li.classList.add('now'); nowLi = li; }
      const time = document.createElement('span');
      time.className = 't';
      time.textContent = fmt(l.t);
      const txt = document.createElement('span');
      txt.className = 'x';
      txt.textContent = t(...l.msg);
      li.append(time, txt);
      frag.append(li);
    }
    this.el.replaceChildren(frag);
    if (nowLi) {
      const target = nowLi.offsetTop - this.el.clientHeight + nowLi.offsetHeight * 3;
      this.el.scrollTop = Math.max(0, target);
    } else {
      this.el.scrollTop = 0;
    }
  }
}
