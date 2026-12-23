// The record view: one node, edge or the job's meta as a tree of its values, each marked with the transaction that wrote it and
// colored by the adapter behind that transaction. It fills the graph stage (inspect-app.js owns the stage, the selection and the
// time control and tells this view what to show); record.js builds the tree from the provenance answer.

import { h } from './dom.js';
import { assignColors } from './colors.js';
import { fmtDateTime } from './clock.js';
import { buildRecord, valueText, WRITTEN_DIRECTLY, NOT_RECORDED } from './record.js';

const OPEN_DEPTH = 2;     // properties and the level below them are open to begin with, unless they are large
const OPEN_COUNT = 300;
const PAGE = 100;         // children shown at a time under one node
const WAIT_MS = 100;      // answers for a record already on show wait this long, so a run of changes asks once

const plural = (n, word) => n + ' ' + word + (n === 1 ? '' : 's');

// env: fetch(record, at) the provenance answer with every atom, theme() 'light' or 'dark', pin(txn) moves the time control,
// audit(txn) the audit page's address for a txn, describe(error) the words for a failure.
export class RecordView {
  constructor(el, env) {
    this.el = el;
    this.env = env;
    this.subject = null;
    this.fetched = '';
    this.data = null;
    this.state = 'idle';
    this.error = '';
    this.focus = new Set();
    this.open = new Map();
    this.more = new Map();
    this.rows = [];
    this.seq = 0;
    this.timer = 0;
    el.addEventListener('mouseover', (ev) => { const r = ev.target.closest && ev.target.closest('.rec-row'); this.light(r && r.dataset.txn ? Number(r.dataset.txn) : 0); });
    el.addEventListener('mouseleave', () => this.light(0));
  }

  // What to show: {key (which record), record (its id, 0 for the job's meta), title, sub, at (the txn asked about, null = now),
  // version (changes when the record does), shown (the txn the time control shows)}. The answer is asked for again only when the
  // record, `at` or `version` differ from the last ask; otherwise the tree is drawn again from what it has.
  show(s) {
    const same = this.subject && this.subject.key === s.key;
    this.subject = s;
    if (!same) {
      this.data = null;
      this.focus.clear();
      this.open.clear();
      this.more.clear();
      this.fetched = '';
    }
    const want = s.record + '|' + s.at + '|' + s.version;
    if (want !== this.fetched) this.load(want, s);
    this.render();
  }

  // Nothing to show yet (no record selected): says why instead.
  none(text) {
    this.subject = null;
    this.stop();
    this.el.replaceChildren(h('p', { class: 'hint rec-none' }, text));
  }

  hide() { this.stop(); }

  // Draws again from what it has (the time zone or the color scheme changed).
  refresh() { if (this.subject) this.render(); }

  stop() {
    this.seq++;
    clearTimeout(this.timer);
    this.fetched = '';
    this.data = null;
  }

  load(want, s) {
    this.fetched = want;
    const seq = ++this.seq;
    clearTimeout(this.timer);
    this.state = 'loading';
    this.timer = setTimeout(async () => {
      try {
        const answer = await this.env.fetch(s.record, s.at);
        if (seq !== this.seq) return;
        this.data = buildRecord(answer);
        this.state = 'ok';
      } catch (e) {
        if (seq !== this.seq) return;
        this.state = 'err';
        this.error = this.env.describe(e);
        this.fetched = '';
      }
      this.render();
    }, this.data ? WAIT_MS : 0);
  }

  // Marks every row that holds a value the txn wrote (0 = none).
  light(txn) {
    for (const r of this.rows) r.el.classList.toggle('rec-hit', txn !== 0 && r.txns.has(txn));
  }

  render() {
    const s = this.subject;
    if (!s) return;
    const top = this.el.scrollTop;
    this.rows = [];
    const kids = [h('div', { class: 'rec-title' }, s.title, s.sub ? h('span', { class: 'hint' }, ' ' + s.sub) : null)];
    const rec = this.data;
    if (!rec) {
      kids.push(this.state === 'err' ? h('p', { class: 'msg err' }, this.error) : h('p', { class: 'hint' }, 'Reading the log…'));
    } else {
      const colors = this.palette(rec);
      const ctx = { rec, colors, shown: s.shown, at: s.at };
      if (this.state === 'err') kids.push(h('p', { class: 'msg err' }, this.error));
      kids.push(...this.header(ctx));
      const tree = h('ul', { class: 'rec-tree', role: 'tree' });
      for (const p of rec.props) tree.append(this.property(ctx, p));
      kids.push(rec.props.length ? tree : h('p', { class: 'hint' }, 'No values.'));
    }
    const box = h('div', { class: 'rec' + (this.state === 'loading' && rec ? ' loading' : '') }, ...kids);
    this.el.replaceChildren(box);
    this.el.scrollTop = top;
  }

  palette(rec) {
    const names = rec.writers.map((w) => w.who).filter((w) => w !== WRITTEN_DIRECTLY && w !== NOT_RECORDED);
    const colors = assignColors(names, this.env.theme());
    colors.set(WRITTEN_DIRECTLY, 'var(--muted)');
    colors.set(NOT_RECORDED, 'var(--muted)');
    return colors;
  }

  header({ rec, colors, shown, at }) {
    const out = [];
    if (rec.created) out.push(h('p', { class: 'rec-created' }, 'Created by ', this.chip(rec.txns.get(rec.created.txn), colors)));
    const fresh = this.freshCount(rec, shown);
    out.push(h('p', { class: 'rec-sum' },
      plural(rec.values, 'value') + ' from ' + plural(rec.txns.size, 'transaction') + (at === null ? '' : ' as of txn ' + at),
      fresh ? h('span', { class: 'rec-now', title: 'Values the transaction shown on the time control wrote' }, ' · ' + plural(fresh, 'value') + ' written at txn ' + shown) : null));
    if (rec.truncated) out.push(h('p', { class: 'msg warn' }, 'Some values are older than the part of the log read; they are credited to its oldest transaction.'));
    if (rec.partial) out.push(h('p', { class: 'msg warn' }, 'The server listed only some of the values.'));
    const legend = h('div', { class: 'rec-legend', role: 'group', 'aria-label': 'Writers: click to show only what one wrote' });
    for (const w of rec.writers) {
      const on = this.focus.has(w.who);
      legend.append(h('button', {
        type: 'button', class: 'rec-who-btn', 'aria-pressed': String(on), style: '--c:' + colors.get(w.who),
        title: 'Click to show only what ' + w.who + ' wrote',
        onclick: () => { if (on) this.focus.delete(w.who); else this.focus.add(w.who); this.render(); },
      }, h('span', { class: 'rec-swatch' }), w.who, h('span', { class: 'hint' }, ' ' + plural(w.values, 'value') + ', ' + plural(w.txns.size, 'txn'))));
    }
    if (this.focus.size) legend.append(h('button', { type: 'button', class: 'linkbtn', onclick: () => { this.focus.clear(); this.render(); } }, 'Show all'));
    out.push(legend);
    return out;
  }

  freshCount(rec, shown) {
    let n = 0;
    for (const p of rec.props) if (p.root) n += p.root.sum.get(shown) || 0;
    return n;
  }

  // A txn as the views name it: linked to the task result that logged it (when one did), a button that pins the time control to it,
  // when it was written and by whom.
  chip(t, colors) {
    const label = 'txn ' + t.txn;
    const who = t.who + (t.instance ? ' (' + t.instance + ')' : '');
    return h('span', { class: 'rec-chip', style: '--c:' + colors.get(t.who) },
      t.logged ? h('a', { href: this.env.audit(t.txn), title: 'The task result that logged this transaction' }, label) : h('span', { title: t.who === NOT_RECORDED ? 'The job keeps no audit trail, so who wrote it is not recorded' : 'Written directly, not by a task result' }, label),
      h('button', { type: 'button', class: 'linkbtn rec-pin', title: 'Show the job as of txn ' + t.txn, onclick: () => this.env.pin(t.txn) }, 'pin'),
      h('span', { class: 'rec-time', title: t.stamp }, fmtDateTime(t.stamp)),
      h('span', { class: 'rec-by', title: t.task ? 'task ' + t.task : '' }, who));
  }

  isOpen(key, depth, count) {
    return this.open.has(key) ? this.open.get(key) : depth < OPEN_DEPTH && count <= OPEN_COUNT;
  }

  // What a row stands for: the txns it holds values of, for lighting and dimming.
  note(el, txns, ctx) {
    this.rows.push({ el, txns });
    const writers = new Set([...txns].map((t) => ctx.rec.txns.get(t).who));
    if (this.focus.size && ![...writers].some((w) => this.focus.has(w))) el.classList.add('rec-dim');
    if (txns.has(ctx.shown)) el.classList.add('rec-fresh');
  }

  property(ctx, p) {
    if (!p.root) {
      const gone = ctx.at === null ? 'not there now' : 'not there at txn ' + ctx.at;
      return h('li', { role: 'treeitem' }, h('div', { class: 'rec-row' }, h('span', { class: 'rec-gap' }), h('span', { class: 'rec-key' }, p.name), h('span', { class: 'hint' }, ' ' + gone + (p.ended ? ' · taken away by txn ' + p.ended : ''))));
    }
    return this.node(ctx, p.root, 0, p.name);
  }

  node(ctx, n, depth, label) {
    const container = (n.list && n.list.length) || (n.members && n.members.length);
    const key = JSON.stringify(n.path);
    const li = h('li', { role: 'treeitem' });
    const txns = new Set(n.sum.keys());
    const el = h('div', { class: 'rec-row' + (container ? ' rec-container' : '') });
    li.append(el);
    const open = container && this.isOpen(key, depth, n.count);
    if (container) {
      el.append(h('button', {
        type: 'button', class: 'linkbtn rec-toggle', 'aria-expanded': String(open), title: open ? 'Collapse' : 'Show what is inside',
        onclick: () => { this.open.set(key, !open); this.render(); },
      }, open ? '▾' : '▸'));
    } else el.append(h('span', { class: 'rec-gap' }));
    el.append(h('span', { class: 'rec-key' }, label));
    if (container) {
      el.append(h('span', { class: 'rec-val hint' }, n.list && n.list.length ? '{' + n.list.length + '}' : '[' + n.members.length + ']'),
        this.bar(ctx, n), h('span', { class: 'rec-meta hint' }, plural(n.count, 'value') + ', ' + plural(txns.size, 'txn')));
    } else {
      const t = ctx.rec.txns.get(n.txn);
      const text = n.kind === 'scalar' ? valueText(n.value) : n.kind === 'set' ? '[]' : '{}';
      el.append(h('span', { class: 'rec-val mono', title: n.kind === 'scalar' ? JSON.stringify(n.value) : '' }, text), this.chip(t, ctx.colors));
      el.dataset.txn = String(n.txn);
      el.style.setProperty('--c', ctx.colors.get(t.who));
      el.classList.add('rec-leaf');
    }
    this.note(el, txns, ctx);
    if (open) li.append(this.children(ctx, n, depth, key));
    return li;
  }

  member(ctx, m) {
    const t = ctx.rec.txns.get(m.txn);
    const el = h('div', { class: 'rec-row rec-leaf', 'data-txn': String(m.txn), style: '--c:' + ctx.colors.get(t.who) },
      h('span', { class: 'rec-gap' }), h('span', { class: 'rec-key hint' }, '∋'), h('span', { class: 'rec-val mono', title: JSON.stringify(m.value) }, valueText(m.value)), this.chip(t, ctx.colors));
    this.note(el, new Set([m.txn]), ctx);
    return h('li', { role: 'treeitem' }, el);
  }

  children(ctx, n, depth, key) {
    const items = n.list ? n.list.map((k) => () => this.node(ctx, k, depth + 1, k.label)) : n.members.map((m) => () => this.member(ctx, m));
    const limit = PAGE * (1 + (this.more.get(key) || 0));
    const ul = h('ul', { class: 'rec-tree', role: 'group' });
    for (const f of items.slice(0, limit)) ul.append(f());
    if (items.length > limit) {
      ul.append(h('li', {}, h('button', { type: 'button', class: 'linkbtn', onclick: () => { this.more.set(key, (this.more.get(key) || 0) + 1); this.render(); } },
        'Show ' + Math.min(PAGE, items.length - limit) + ' more (' + (items.length - limit) + ' not shown)')));
    }
    return ul;
  }

  // A container's values by writer, as a bar in the writers' colors.
  bar(ctx, n) {
    const by = new Map();
    for (const [t, c] of n.sum) { const w = ctx.rec.txns.get(t).who; by.set(w, (by.get(w) || 0) + c); }
    let at = 0;
    const stops = [];
    for (const [w, c] of by) { const to = at + c / n.count * 100; stops.push(ctx.colors.get(w) + ' ' + at.toFixed(2) + '% ' + to.toFixed(2) + '%'); at = to; }
    return h('span', { class: 'rec-bar', style: 'background:linear-gradient(to right,' + stops.join(',') + ')', title: [...by].map(([w, c]) => plural(c, 'value') + ' by ' + w).join('\n') });
  }
}
