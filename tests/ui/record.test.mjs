import test from 'node:test';
import assert from 'node:assert/strict';
import { buildProperty, buildRecord, writers, valueText, WRITTEN_DIRECTLY, NOT_RECORDED } from '../../ui/record.js';

const rep = (adapter, extra = {}) => ({ adapter, task: 't-' + adapter, ...extra });
const txn = (n, atoms, sample, report) => ({ txn: n, stamp: 1000 + n, atoms, sample, ...(report ? { report } : {}) });

test('a scalar property is one leaf written by one txn', () => {
  const p = buildProperty({ path: ['size'], exists: true, atoms: 1, txns: [txn(7, 1, [{ path: [], value: 42 }])] });
  assert.equal(p.root.kind, 'scalar');
  assert.equal(p.root.value, 42);
  assert.equal(p.root.txn, 7);
  assert.equal(p.root.count, 1);
  assert.deepEqual([...p.root.sum], [[7, 1]]);
  assert.equal(p.partial, false);
});

test('atoms under object members rebuild the nested value, sorted, with each leaf\'s txn', () => {
  const p = buildProperty({ path: ['info'], exists: true, atoms: 3, txns: [
    txn(3, 2, [{ path: ['b', 'y'], value: 'two' }, { path: ['a'], value: 1 }]),
    txn(5, 1, [{ path: ['b', 'x'], value: true }]),
  ] });
  const r = p.root;
  assert.equal(r.kind, 'object');
  assert.deepEqual(r.list.map((k) => k.label), ['a', 'b']);
  const b = r.list[1];
  assert.deepEqual(b.list.map((k) => [k.label, k.txn]), [['x', 5], ['y', 3]]);
  assert.deepEqual([...r.sum].sort(), [[3, 2], [5, 1]]);
  assert.equal(r.count, 3);
  assert.deepEqual([...b.sum].sort(), [[3, 1], [5, 1]]);
});

test('set members carry their own txns and an empty set or object is a leaf', () => {
  const p = buildProperty({ path: ['tags'], exists: true, atoms: 3, txns: [
    txn(2, 2, [{ path: [], member: 'b' }, { path: [], member: 'a' }]),
    txn(4, 1, [{ path: ['deep'], empty: 'set' }]),
  ] });
  const r = p.root;
  assert.equal(r.kind, 'object');
  const [deep] = r.list;
  assert.equal(deep.kind, 'set');
  assert.equal(deep.count, 1);
  assert.equal(deep.txn, 4);

  const s = buildProperty({ path: ['tags'], exists: true, atoms: 2, txns: [txn(2, 2, [{ path: [], member: 'b' }, { path: [], member: 'a' }])] });
  assert.equal(s.root.kind, 'set');
  assert.deepEqual(s.root.members.map((m) => m.value), ['a', 'b']);
  assert.equal(s.root.count, 2);

  const e = buildProperty({ path: ['o'], exists: true, atoms: 1, txns: [txn(9, 1, [{ path: [], empty: 'object' }])] });
  assert.equal(e.root.kind, 'object');
  assert.equal(e.root.count, 1);
  assert.equal(e.root.list, undefined);
});

test('a sample shorter than the atoms is flagged partial, and truncated and ended are passed on', () => {
  const p = buildProperty({ path: ['x'], exists: true, truncated: true, atoms: 5, txns: [txn(1, 5, [{ path: ['a'], value: 1 }])] });
  assert.equal(p.partial, true);
  assert.equal(p.truncated, true);
  const gone = buildProperty({ path: ['x'], exists: false, ended: 12, atoms: 0, txns: [] });
  assert.equal(gone.root, null);
  assert.equal(gone.ended, 12);
  assert.equal(gone.exists, false);
});

test('writers come from the reports; a txn with none was written directly', () => {
  const ans = {
    created: txn(1, 0, [], rep('seed', { instance: 'i1' })),
    targets: [{ path: ['a'], txns: [txn(1, 1, [{ path: [], value: 1 }], rep('seed', { instance: 'i1' })), txn(2, 1, [{ path: [], value: 2 }])] }],
  };
  const w = writers(ans);
  assert.equal(w.get(1).who, 'seed');
  assert.equal(w.get(1).instance, 'i1');
  assert.equal(w.get(1).logged, true);
  assert.equal(w.get(2).who, WRITTEN_DIRECTLY);
  assert.equal(w.get(2).logged, false);
  // a job without an audit trail cannot tell a task's write from a direct one: neither is named
  const off = writers({ ...ans, audit: false });
  assert.equal(off.get(2).who, NOT_RECORDED);
  assert.equal(off.get(1).who, 'seed');
});

test('a record adds up what each writer wrote, most values first, direct writes last', () => {
  const ans = {
    owner: 'node', record: 5,
    targets: [
      { path: ['a'], exists: true, atoms: 1, txns: [txn(2, 1, [{ path: [], value: 1 }])] },
      { path: ['b'], exists: true, atoms: 3, txns: [
        txn(3, 2, [{ path: ['x'], value: 1 }, { path: ['y'], value: 2 }], rep('enrich')),
        txn(4, 1, [{ path: ['z'], value: 3 }], rep('geo')),
      ] },
    ],
  };
  const r = buildRecord(ans);
  assert.equal(r.values, 4);
  assert.deepEqual(r.writers.map((w) => [w.who, w.values, [...w.txns]]), [['enrich', 2, [3]], ['geo', 1, [4]], [WRITTEN_DIRECTLY, 1, [2]]]);
  assert.equal(r.partial, false);
  assert.equal(r.truncated, false);
});

test('values are shown as JSON, cut to a length', () => {
  assert.equal(valueText('a'), '"a"');
  assert.equal(valueText(null), 'null');
  const t = valueText('x'.repeat(300), 20);
  assert.equal(t.length, 20);
  assert.ok(t.endsWith('…'));
});
