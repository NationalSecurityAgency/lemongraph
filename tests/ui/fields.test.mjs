import test from 'node:test';
import assert from 'node:assert/strict';
import { GraphStore } from '../../ui/graphstore.js';
import { DEFAULT_KEYS, keyNames, defaultChoice, fieldText, groupKey, keyText, nodeList, legendTypes, exampleQuery, propertyNames, systemFields, sanitizeChoice, loadChoice, saveChoice } from '../../ui/fields.js';

const KEYS = { nodes: [{ name: 'kind', type: 'string', nullable: false }, { name: 'id', type: 'number', nullable: false }], edges: [{ name: 'rel', type: 'string', nullable: false }] };
const mem = () => { const m = new Map(); return { getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)), m }; };

test('default choice follows the schema', () => {
  assert.deepEqual(defaultChoice(DEFAULT_KEYS), { nodeGroup: 'type', nodeLabel: 'value', edgeGroup: 'type', edgeLabel: 'value' });
  assert.deepEqual(defaultChoice(KEYS), { nodeGroup: 'kind', nodeLabel: 'id', edgeGroup: 'rel', edgeLabel: 'rel' });
  assert.deepEqual(keyNames(undefined, 'node'), ['type', 'value']);
});

test('null and non-string values render safely', () => {
  assert.equal(fieldText(null), '');
  assert.equal(fieldText('a'), 'a');
  assert.equal(fieldText(5), '5');
  assert.equal(groupKey({}, 'x'), '(null)');
  assert.equal(groupKey({ x: 3 }, 'x'), '3');
  assert.equal(groupKey({ x: 'h' }, 'x'), 'h');
});

test('property names skip generated and key fields', () => {
  const ents = [{ $ID: 1, kind: 'a', id: 1, asn: 5, $depth: 0 }, { $ID: 2, kind: 'b', id: 2, zip: 'x' }];
  assert.deepEqual(propertyNames(ents, ['kind', 'id']), ['asn', 'zip']);
});

test('sanitize keeps labels on key fields', () => {
  const c = sanitizeChoice({ nodeGroup: 'asn', nodeLabel: 'asn', edgeGroup: 'nope$', edgeLabel: 'zzz' }, KEYS);
  assert.equal(c.nodeGroup, 'asn');
  assert.equal(c.nodeLabel, 'id');
  assert.equal(c.edgeLabel, 'rel');
});

test('choice persists per job only when non-default', () => {
  const st = mem();
  saveChoice(st, 'j1', defaultChoice(KEYS), KEYS);
  assert.equal(st.m.size, 0);
  saveChoice(st, 'j1', { ...defaultChoice(KEYS), nodeGroup: 'asn' }, KEYS);
  assert.equal(loadChoice(st, 'j1', KEYS).nodeGroup, 'asn');
  assert.deepEqual(loadChoice(st, 'j2', KEYS), defaultChoice(KEYS));
  assert.deepEqual(loadChoice(null, 'j1', KEYS), defaultChoice(KEYS));
});

test('store regroups by a property and counts nulls', () => {
  const s = new GraphStore();
  s.clear();
  s.apply([{ pos: 1 }, [1, { $ID: 1, kind: 'a', id: 1, asn: 5 }], [1, { $ID: 2, kind: 'b', id: 2 }]]);
  s.setGroupBy('asn', 'type');
  assert.equal(s.nodeTypes.get('5'), 1);
  assert.equal(s.nodeTypes.get('(null)'), 1);
});

test('system fields show only what is present', () => {
  assert.deepEqual(systemFields({ $ID: 1, type: 'a' }), []);
  const rows = systemFields({ $ID: 1, $updateID: 7, $last_modified: '2026-11-30T18:32:14.208465Z', $depth: 0, $cost: 2.5 });
  assert.deepEqual(rows.map((r) => r[0]), ['Changed', 'Update txn', 'Depth', 'Cost']);
  assert.equal(rows[0][2], '2026-11-30T18:32:14.208465Z');
  assert.deepEqual(rows.slice(1).map((r) => r[1]), ['7', '0', '2.5']);
  assert.deepEqual(systemFields({ $last_modified: 'not a time' })[0], ['Changed', 'not a time', 'not a time']);
});

test('legendTypes keeps the most populous groups, in name order, and says how many it left out', () => {
  const counts = new Map([['c', 5], ['a', 1], ['b', 5], ['d', 2]]);
  assert.deepEqual(legendTypes(counts, 10), { names: ['a', 'b', 'c', 'd'], more: 0 });
  assert.deepEqual(legendTypes(counts, 3), { names: ['b', 'c', 'd'], more: 1 });
  assert.deepEqual(legendTypes(counts, 2), { names: ['b', 'c'], more: 2 });
  assert.deepEqual(legendTypes(new Map(), 5), { names: [], more: 0 });
});

test('exampleQuery needs a bareword field and a real string value, and ignores the (null) pseudo-group', () => {
  const nodes = [{ type: 'address' }, { type: 'domain' }, { type: 'a\'b' }, { type: 5 }, {}];
  assert.equal(exampleQuery(nodes, 'type'), "n(type='address')");
  assert.equal(exampleQuery([{ type: null }, {}], 'type'), null);
  assert.equal(exampleQuery([{ type: 7 }], 'type'), null);
  assert.equal(exampleQuery([{ type: "it's" }, { type: 'back\\slash' }], 'type'), null);
  assert.equal(exampleQuery(nodes, "x'y"), null);
  assert.equal(exampleQuery([{ 'a.b': 'v' }], 'a.b'), null);
  assert.equal(exampleQuery([{ 'a b': 'v' }], 'a b'), null);
  assert.equal(exampleQuery([], 'type'), null);
});

test('keyText: first key field, then the other key values, nulls left out', () => {
  assert.equal(keyText({ type: 'domain', value: 'Login' }, ['type', 'value']), 'domain: Login');
  assert.equal(keyText({ type: 'cname', value: null }, ['type', 'value']), 'cname');
  assert.equal(keyText({ type: 'cname' }, ['type', 'value']), 'cname');
  assert.equal(keyText({ a: 'x', b: 7, c: 'z' }, ['a', 'b', 'c']), 'x: 7 / z');
  assert.equal(keyText({ a: 'x', b: null, c: 'z' }, ['a', 'b', 'c']), 'x: z');
  assert.equal(keyText({}, ['a']), '(null)');
});

test('nodeList: loaded nodes of the ids by key text, capped, with the full count', () => {
  const nodes = new Map([[1, { $ID: 1, type: 'b', value: 'x' }], [2, { $ID: 2, type: 'a', value: 'y' }], [3, { $ID: 3, type: 'a', value: 'x' }], [4, { $ID: 4, type: 'a', value: 'x' }]]);
  assert.deepEqual(nodeList(nodes, [1, 2, 3, 4, 99], ['type', 'value'], 10),
    { items: [{ id: 3, text: 'a: x' }, { id: 4, text: 'a: x' }, { id: 2, text: 'a: y' }, { id: 1, text: 'b: x' }], total: 4 });
  assert.deepEqual(nodeList(nodes, new Set([1, 2, 3]), ['type', 'value'], 2), { items: [{ id: 3, text: 'a: x' }, { id: 2, text: 'a: y' }], total: 3 });
  assert.deepEqual(nodeList(nodes, [], ['type'], 5), { items: [], total: 0 });
});
