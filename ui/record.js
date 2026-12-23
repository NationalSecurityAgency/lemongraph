// The values of one record (or the job's meta) with the transaction that wrote each, built from a provenance answer that lists
// every atom (GET /lg/job/{id}/provenance with sample=50000). Pure: the record view (record-view.js) draws it.
//
// An atom is a scalar under an object member ({path, value}), a member of a set ({path, member}) or an empty object or set
// ({path, empty}); `path` is the object members down from the target. Every atom came from one txn, so the whole value, as of
// the txn asked about, can be rebuilt from the atoms alone.

export const WRITTEN_DIRECTLY = 'written directly';
// who wrote a txn of a job that keeps no audit trail (config.audit false): no result is on record, so nobody can be named
export const NOT_RECORDED = 'not recorded';

// Most atoms the server lists (the same bound it refuses larger values at), asked for so that none is left out.
export const ALL_ATOMS = 50000;

const node = (label, path) => ({ label, path, kind: null, txn: 0, kids: null, members: null, sum: null, count: 0 });

// Puts an atom at its place under `root`, written by `txn`.
function put(root, atom, txn) {
  let at = root;
  for (const step of atom.path) {
    at.kind = 'object';
    if (!at.kids) at.kids = new Map();
    let next = at.kids.get(step);
    if (!next) at.kids.set(step, next = node(step, at.path.concat(step)));
    at = next;
  }
  if ('value' in atom) {
    at.kind = 'scalar';
    at.value = atom.value;
    at.txn = txn;
  } else if ('member' in atom) {
    at.kind = 'set';
    if (!at.members) at.members = [];
    at.members.push({ value: atom.member, txn });
  } else {
    at.kind = atom.empty === 'set' ? 'set' : 'object';
    if (atom.empty === 'set' && !at.members) at.members = [];
    at.txn = txn;
  }
}

const textOf = (v) => JSON.stringify(v);

// Orders what is below a node and adds up how many atoms each txn wrote in it (`sum`: txn to atoms, `count`: all of them).
function settle(n) {
  n.sum = new Map();
  const add = (t, k) => n.sum.set(t, (n.sum.get(t) || 0) + k);
  if (n.kind === 'scalar' || (!n.kids && !(n.members && n.members.length))) { add(n.txn, 1); n.count = 1; }
  if (n.kids) {
    n.list = [...n.kids.values()].sort((a, b) => (a.label < b.label ? -1 : a.label > b.label ? 1 : 0));
    for (const k of n.list) { settle(k); for (const [t, c] of k.sum) add(t, c); n.count += k.count; }
  }
  if (n.members) {
    n.members.sort((a, b) => { const x = textOf(a.value), y = textOf(b.value); return x < y ? -1 : x > y ? 1 : 0; });
    for (const m of n.members) add(m.txn, 1);
    n.count += n.members.length;
  }
}

// One property's tree from its target in the answer; the target's txns carry the atoms.
export function buildProperty(target) {
  const root = node(target.path[0], target.path);
  let listed = 0, atoms = 0;
  for (const t of target.txns) {
    for (const a of t.sample) put(root, a, t.txn);
    listed += t.sample.length;
    atoms += t.atoms;
  }
  if (root.kind) settle(root);
  return { name: target.path[0], root: root.kind ? root : null, exists: target.exists, ended: target.ended || 0, truncated: !!target.truncated, partial: listed < atoms, atoms: target.atoms };
}

// The txns of an answer by number, each with who wrote it: the adapter (and instance) of its report, or WRITTEN_DIRECTLY
// (NOT_RECORDED in a job without an audit trail, where an adapter's write has no report either).
export function writers(answer) {
  const txns = new Map();
  const note = (t) => {
    if (!t || txns.has(t.txn)) return;
    const r = t.report;
    txns.set(t.txn, { txn: t.txn, stamp: t.stamp, who: r ? r.adapter : answer.audit === false ? NOT_RECORDED : WRITTEN_DIRECTLY, instance: r && r.instance ? r.instance : '', task: r ? r.task : '', logged: !!r });
  };
  note(answer.created);
  for (const t of answer.targets) for (const x of t.txns) note(x);
  return txns;
}

// Everything the record view shows: the properties, the txns with their writers, and what each writer wrote.
export function buildRecord(answer) {
  const props = answer.targets.map(buildProperty);
  const txns = writers(answer);
  const byWho = new Map();
  for (const p of props) {
    if (!p.root) continue;
    for (const [t, c] of p.root.sum) {
      const w = txns.get(t).who;
      const e = byWho.get(w) || { who: w, values: 0, txns: new Set() };
      e.values += c;
      e.txns.add(t);
      byWho.set(w, e);
    }
  }
  const unnamed = (w) => w.who === WRITTEN_DIRECTLY || w.who === NOT_RECORDED;
  const writersList = [...byWho.values()].sort((a, b) => unnamed(a) - unnamed(b) || b.values - a.values || (a.who < b.who ? -1 : 1));
  return {
    owner: answer.owner, record: answer.record, created: answer.created || null, props, txns, writers: writersList,
    values: props.reduce((n, p) => n + (p.root ? p.root.count : 0), 0),
    truncated: props.some((p) => p.truncated), partial: props.some((p) => p.partial),
  };
}

// What a leaf's value looks like in a row: JSON text, cut to `max` characters.
export function valueText(v, max = 200) {
  const s = JSON.stringify(v);
  return s.length > max ? s.slice(0, max - 1) + '…' : s;
}
