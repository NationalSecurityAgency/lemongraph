import test from 'node:test';
import assert from 'node:assert/strict';
import { GraphStore, syncAll, syncTo, buildView } from '../../ui/graphstore.js';
import { chainIds, isEdge } from '../../ui/lgql.js';

const node = (ID, type, value, properties) => [1, { $ID: ID, type, value, properties, $last_modified: 1 }];
const edge = (ID, type, srcID, tgtID) => [2, { $ID: ID, type, value: '', $srcID: srcID, $tgtID: tgtID }];
const gone = (item) => [item[0] | 4, item[1]];
const hdr = (o) => Object.assign({ pos: 1, size: 0 }, o);

test('apply upserts nodes and edges and counts types', () => {
  const s = new GraphStore();
  const r = s.apply([hdr({ pos: 3 }), node('a', 'domain', 'origin'), node('b', 'address', 'relay'), edge('e', 'address', 'a', 'b')]);
  assert.deepEqual(r, { changed: true, more: false });
  assert.equal(s.nodes.size, 2);
  assert.equal(s.edges.size, 1);
  assert.equal(s.pos, 3);
  assert.deepEqual([...s.nodeTypes], [['domain', 1], ['address', 1]]);
  s.apply([hdr({ pos: 4 }), node('a', 'domain', 'origin2')]);
  assert.equal(s.nodes.get('a').value, 'origin2');
  assert.equal(s.nodeTypes.get('domain'), 1);
});

test('deleted entities are removed, unknown deletions ignored', () => {
  const s = new GraphStore();
  s.apply([hdr(), node('a', 'domain', 'x'), node('b', 'domain', 'y')]);
  const v = s.version;
  s.apply([hdr({ pos: 2 }), gone(node('a', 'domain', 'x')), gone(node('zz', 'domain', 'q'))]);
  assert.equal(s.nodes.size, 1);
  assert.equal(s.nodeTypes.get('domain'), 1);
  assert.ok(s.version > v);
  const v2 = s.version;
  s.apply([hdr({ pos: 3 }), gone(node('zz', 'domain', 'q'))]);
  assert.equal(s.version, v2);
});

test('meta and config items and malformed entries are skipped', () => {
  const s = new GraphStore();
  s.apply([hdr(), [0, { meta: { a: 1 } }], [0, { config: { b: 2 } }], 'junk', [1], [1, {}], node('a', 'domain', 'x')]);
  assert.equal(s.nodes.size, 1);
  assert.throws(() => s.apply({}), /not a delta/);
  assert.throws(() => s.apply([]), /not a delta/);
  assert.throws(() => s.apply([[1]]), /not a delta/);
  assert.throws(() => s.apply([null]), /not a delta/);
});

test('adjacency and neighbors, an unloaded far end kept without its node, rebuilt after change', () => {
  const s = new GraphStore();
  s.apply([hdr(), node('a', 'domain', 'x'), node('b', 'address', 'y'), edge('e1', 'r', 'a', 'b'), edge('e2', 'r', 'a', 'gone'), edge('loop', 'r', 'a', 'a')]);
  const n = s.neighbors('a');
  assert.deepEqual(n.map((x) => [x.edge.$ID, x.id, x.node && x.node.$ID, x.out]).sort(), [['e1', 'b', 'b', true], ['e2', 'gone', undefined, true], ['loop', 'a', 'a', true]]);
  assert.deepEqual(s.neighbors('b').map((x) => [x.node.$ID, x.out]), [['a', false]]);
  s.apply([hdr({ pos: 9 }), node('c', 'address', 'z'), edge('e3', 'r', 'c', 'b')]);
  assert.equal(s.neighbors('b').length, 2);
});

test('neighborGroups: one entry per far node, edges in order, capped by edge count', () => {
  const s = new GraphStore();
  s.apply([hdr(), node('a', 'domain', 'x'), node('b', 'address', 'y'), node('c', 'address', 'z'), edge('e1', 'r', 'a', 'b'), edge('e2', 's', 'b', 'a'), edge('e3', 'r', 'a', 'c'), edge('e4', 'r', 'a', 'gone')]);
  const g = s.neighborGroups('a');
  assert.deepEqual(g.map((x) => [x.id, x.node && x.node.$ID, x.links.map((l) => [l.edge.$ID, l.out])]), [['b', 'b', [['e1', true], ['e2', false]]], ['c', 'c', [['e3', true]]], ['gone', undefined, [['e4', true]]]]);
  assert.deepEqual(s.neighborGroups('a', 2).map((x) => x.links.length), [2]);
  assert.deepEqual(s.neighborGroups('nope'), []);
});

test('searchText is lowercase and covers type, value and properties', () => {
  const s = new GraphStore();
  s.apply([hdr(), node('a', 'Domain', 'Origin', { Note: 'Hello' })]);
  const t = s.searchText(s.nodes.get('a'));
  assert.ok(t.includes('domain') && t.includes('origin') && t.includes('hello'));
  s.apply([hdr({ pos: 2 }), node('a', 'Domain', 'Backup')]);
  assert.ok(s.searchText(s.nodes.get('a')).includes('backup'));
});

test('syncAll pages until more is false and passes the cursor on', async () => {
  const s = new GraphStore();
  const calls = [];
  const pages = [
    [hdr({ pos: 2, more: true }), node('a', 'domain', 'x'), node('b', 'domain', 'y')],
    [hdr({ pos: 3 }), node('c', 'domain', 'z')],
  ];
  const r = await syncAll(s, async (q) => { calls.push(q); return pages[calls.length - 1]; }, { limit: 2 });
  assert.equal(s.nodes.size, 3);
  assert.equal(r.changed, true);
  assert.equal(calls.length, 2);
  assert.equal(calls[0].pos, undefined);
  assert.equal(calls[1].pos, 2);
  assert.equal(calls[0].limit, 2);
});

test('syncAll stops on a stuck cursor and on oversized jobs', async () => {
  await assert.rejects(syncAll(new GraphStore(), async () => [hdr({ pos: 5, more: true })]), /did not advance/);
  await assert.rejects(syncAll(new GraphStore(), async () => [hdr({ pos: 5, more: true }), node('a', 'h', 'x'), node('b', 'h', 'y')], { maxEntities: 1 }), /larger than/);
});

test('syncTo moves forward to a txn, then back past it, and never clears the copy', async () => {
  const s = new GraphStore();
  const calls = [];
  const answers = [
    [hdr({ pos: 3 }), node('a', 'domain', 'x'), node('b', 'domain', 'y')],                  // 0 -> as of txn 2
    [hdr({ pos: 2 }), gone(node('b', 'domain', 'y')), node('a', 'domain', 'x0')],           // rewind to as of txn 1
  ];
  const pos = (n) => { const r = syncTo(s, async (q) => { calls.push(q); return answers[calls.length - 1]; }, () => n); return r; };
  assert.deepEqual(await pos(2), { changed: true });
  assert.equal(s.pos, 3);
  const a = s.nodes.get('a');
  assert.deepEqual(await pos(1), { changed: true });
  assert.equal(s.pos, 2);
  assert.deepEqual([...s.nodes.keys()], ['a']);
  assert.notEqual(s.nodes.get('a'), a);
  assert.deepEqual(calls.map((q) => [q.pos, q.stop]), [[undefined, 2], [3, 1]]);
  assert.deepEqual(await syncTo(s, async () => { throw new Error('no request'); }, () => 1), { changed: false });
});

test('syncTo pages in either direction and follows a target that moves between pages', async () => {
  const s = new GraphStore();
  let want = 9;
  const calls = [];
  const pages = [[hdr({ pos: 4, more: true }), node('a', 'h', 'x')], [hdr({ pos: 6, more: true }), node('b', 'h', 'y')], [hdr({ pos: 3, more: true }), gone(node('b', 'h', 'y'))], [hdr({ pos: 2 }), gone(node('a', 'h', 'x'))]];
  await syncTo(s, async (q) => {
    calls.push(q);
    if (calls.length === 2) want = 1;   // the user moved the slider while page 2 was in flight
    return pages[calls.length - 1];
  }, () => want);
  assert.deepEqual(calls.map((q) => [q.pos, q.stop]), [[undefined, 9], [4, 9], [6, 1], [3, 1]]);
  assert.equal(s.pos, 2);
  assert.equal(s.nodes.size, 0);
});

test('syncTo ends on a page that does not move pos, and refuses one that promises more without moving', async () => {
  const s = new GraphStore();
  s.apply([hdr({ pos: 4 }), node('a', 'h', 'x')]);
  assert.deepEqual(await syncTo(s, async () => [hdr({ pos: 4 })], () => 9), { changed: false });
  assert.equal(s.pos, 4);
  await assert.rejects(syncTo(s, async () => [hdr({ pos: 4, more: true })], () => 9), /did not advance/);
});

function sample() {
  const s = new GraphStore();
  const items = [hdr()];
  for (let i = 0; i < 10; i++) items.push(node('h' + i, 'domain', 's' + i + '-host'));
  for (let i = 0; i < 5; i++) items.push(node('p' + i, 'address', 'mail' + i));
  for (let i = 0; i < 10; i++) items.push(edge('e' + i, i % 2 ? 'ns' : 'cname', 'h' + i, 'p' + (i % 5)));
  s.apply(items);
  return s;
}

test('buildView filters by type, text and neighbors', () => {
  const s = sample();
  assert.equal(buildView(s, {}, 0).nodes.length, 15);
  const noAddress = buildView(s, { hiddenNodeTypes: new Set(['address']) }, 0);
  assert.equal(noAddress.nodes.length, 10);
  assert.equal(noAddress.edges.length, 0);
  const noCname = buildView(s, { hiddenEdgeTypes: new Set(['cname']) }, 0);
  assert.equal(noCname.edges.length, 5);
  const t = buildView(s, { text: ' S3-HOST ' }, 0);
  assert.deepEqual(t.nodes.map((n) => n.$ID), ['h3']);
  const nb = buildView(s, { text: 's3-host', keepNeighbors: true }, 0);
  assert.deepEqual(nb.nodes.map((n) => n.$ID).sort(), ['h3', 'p3']);
  assert.equal(nb.edges.length, 1);
  const byEdge = buildView(s, { text: 'ns' }, 0);
  assert.equal(byEdge.nodes.length, 10);
});

test('buildView caps by degree, keeps pinned nodes, reports truncation', () => {
  const s = sample();
  const v = buildView(s, {}, 4, ['h9']);
  assert.equal(v.nodes.length, 4);
  assert.equal(v.total, 15);
  assert.equal(v.truncated, true);
  assert.ok(v.nodes.some((n) => n.$ID === 'h9'));
  assert.ok(v.nodes.some((n) => n.type === 'address'));
  const ids = new Set(v.nodes.map((n) => n.$ID));
  for (const e of v.edges) assert.ok(ids.has(e.$srcID) && ids.has(e.$tgtID));
  assert.deepEqual(buildView(s, {}, 4, ['h9']).nodes.map((n) => n.$ID), v.nodes.map((n) => n.$ID));
  assert.equal(buildView(s, {}, 15).truncated, false);
});

test('chainIds collects nodes and edges and tolerates junk', () => {
  const a = { $ID: 'a' }, b = { $ID: 'b' }, e = { $ID: 'e', $srcID: 'a', $tgtID: 'b' };
  const r = chainIds([[a, e, b], [null, {}, a]]);
  assert.deepEqual([...r.nodes].sort(), ['a', 'b']);
  assert.deepEqual([...r.edges], ['e']);
  assert.equal(isEdge(e), true);
  assert.equal(isEdge(a), false);
  assert.deepEqual(chainIds([]), { nodes: new Set(), edges: new Set() });
});
