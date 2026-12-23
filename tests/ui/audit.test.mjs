import test from 'node:test';
import assert from 'node:assert/strict';
import { auditQuery, filtersFromHash, hashFor, txnText, tookSeconds, changesOf, changeText, settingLines, settingText, STATES } from '../../ui/audit.js';
import { fmtDuration } from '../../ui/stats.js';
import { hashParams } from '../../ui/api.js';

test('an empty form asks for everything; every state ticked is no state filter', () => {
  assert.deepEqual(auditQuery({}), { query: {} });
  assert.deepEqual(auditQuery({ states: STATES.slice(), adapter: ' ', task: '' }), { query: {} });
});

test('filters become the API query: lists split on commas and spaces, states repeated, times in epoch seconds', () => {
  const r = auditQuery({ adapter: 'FOO, BAR  baz', task: 't1', states: ['error', 'retry'], since: '2026-12-03T10:00', until: '2026-12-03T11:30:15', txn: ' 42 ', record: '7' });
  assert.deepEqual(r.query.adapter, ['FOO', 'BAR', 'baz']);
  assert.deepEqual(r.query.task, ['t1']);
  assert.deepEqual(r.query.state, ['error', 'retry']);
  assert.equal(r.query.after, new Date('2026-12-03T10:00').getTime() / 1000);
  assert.equal(r.query.before - r.query.after, 5415);
  assert.equal(r.query.txn, '42');
  assert.equal(r.query.record, '7');
});

test('From and Until are read in the zone shown', () => {
  const f = { since: '2026-12-03T10:00' };
  assert.equal(auditQuery(f, 'utc').query.after, Date.UTC(2026, 11, 3, 10) / 1000);
  assert.equal(auditQuery(f, 'local').query.after, new Date(2026, 11, 3, 10).getTime() / 1000);
});

test('a bad time, txn or record is an error, not a request', () => {
  for (const f of [{ since: 'yesterday' }, { until: 'x' }, { txn: '0' }, { txn: '-1' }, { txn: '1x' }, { record: '1.5' }, { record: 'abc' }]) {
    assert.ok(auditQuery(f).error, JSON.stringify(f));
    assert.equal(auditQuery(f).query, undefined);
  }
});

test('the hash carries the job and the filters a link can set; the form round-trips through it', () => {
  assert.equal(hashFor('j 1', {}), '#job=j%201');
  assert.equal(hashFor('j', { adapter: 'A B', txn: ' 5 ', record: '', since: '2026-01-01T00:00' }), '#job=j&adapter=A%20B&txn=5');
  assert.deepEqual(filtersFromHash(hashParams('#job=j&adapter=A%20B&txn=5&task=t&x=1&record=9')), { adapter: 'A B', task: 't', txn: '5', record: '9' });
  assert.deepEqual(filtersFromHash(hashParams('#job=j')), {});
});

test('a result that logged nothing says so; one that logged a range shows it inclusive', () => {
  assert.equal(txnText({ pos_before: 5, pos_after: 5 }), 'none');
  assert.equal(txnText({ pos_before: 5, pos_after: 6 }), '5');
  assert.equal(txnText({ pos_before: 5, pos_after: 8 }), '5–7');
});

test('claim to result, unknown when the task was never claimed', () => {
  assert.equal(tookSeconds({ claimed: 100, timestamp: 103.5 }), 3.5);
  assert.equal(tookSeconds({ claimed: 0, timestamp: 103.5 }), null);
  assert.equal(tookSeconds({ claimed: 200, timestamp: 100 }), null);
});

test('durations in the two units that matter', () => {
  assert.equal(fmtDuration(0.25), '250 ms');
  assert.equal(fmtDuration(4.24), '4.2 s');
  assert.equal(fmtDuration(42), '42 s');
  assert.equal(fmtDuration(185), '3 min 5 s');
  assert.equal(fmtDuration(180), '3 min');
  assert.equal(fmtDuration(7800), '2 h 10 min');
  assert.equal(fmtDuration(3 * 86400 + 7200), '3 d 2 h');
  assert.equal(fmtDuration(-1), '');
  assert.equal(fmtDuration(NaN), '');
});

const w = (e) => Object.assign({ $txn: 4 }, e);

test('a writes answer becomes list items: adds, sets and deletions, each told apart', () => {
  const data = [{ pos: 6 },
    w({ $op: 'add', $kind: 'node', $ID: 5, type: 'a', value: 'new' }),
    w({ $op: 'add', $kind: 'edge', $ID: 6, $srcID: 5, $tgtID: 2, type: 'e', value: null }),
    w({ $op: 'set', $kind: 'prop', $ID: 5, $on: 'node', $path: ['p', 'q'], $value: { n: 1 } }),
    w({ $op: 'delete', $kind: 'prop', $ID: 2, $on: 'node', $path: ['old'], $value: 'v' }),
    w({ $op: 'delete', $kind: 'node', $ID: 4, type: 'a', value: 'gone' }),
    w({ $op: 'delete', $kind: 'edge', $ID: 7, $srcID: 4, $tgtID: 2, $cascade: 4, type: 'e', value: null })];
  const c = changesOf(data);
  assert.equal(c.complete, true);
  assert.equal(c.pos, 6);
  assert.deepEqual(c.items.map((x) => [x.op, x.kind, x.id, x.txn]),
    [['add', 'node', 5, 4], ['add', 'edge', 6, 4], ['set', 'prop', 5, 4], ['delete', 'prop', 2, 4], ['delete', 'node', 4, 4], ['delete', 'edge', 7, 4]]);
  assert.deepEqual(c.items[0].fields, { type: 'a', value: 'new' });
  assert.deepEqual(c.items.map(changeText), [
    'added node 5  {"type":"a","value":"new"}',
    'added edge 6 5 → 2  {"type":"e","value":null}',
    'set node 5 p.q = {"n":1}',
    'removed node 2 old (was "v")',
    'deleted node 4  {"type":"a","value":"gone"}',
    'deleted edge 7 4 → 2 (went with node 4)  {"type":"e","value":null}']);
});

test('a writes page that stops short of the range is not complete', () => {
  const rec = w({ $op: 'add', $kind: 'node', $ID: 2, type: 'a' });
  assert.deepEqual([changesOf([{ pos: 5, more: true }, rec]).complete, changesOf([{ pos: 5, more: true }, rec]).pos], [false, 5]);
  assert.equal(changesOf([{ pos: 9 }, rec]).complete, true);
  assert.deepEqual(changesOf([{ pos: 9 }]).items, []);
});

test('a long record is cut for the list', () => {
  const t = changeText({ op: 'add', kind: 'node', id: 1, fields: { value: 'x'.repeat(500) } });
  assert.ok(t.length < 200 && t.endsWith('…'));
});

test('a settings change row becomes one line per value that changed, down to a flow setting', () => {
  const changes = {
    roles: { carl: { new: ['viewer'] }, ann: { old: ['owner'] } },
    priority: { old: 10, new: 20 },
    paused: { new: true },
    config: { old: { old: 1, new: 2 } },   // a config key named "old" is a key, not a value
    adapters: {
      A: { query: { old: 'n()', new: 'n(t)' }, flows: { 'n()': { autotask: { old: true, new: false } }, 'n(t)': { limit: { new: 5 } } } },
      B: { query: { old: 'e()' }, flows: { old: {} } },   // removed whole: listed member by member; {} is a value
    },
  };
  assert.deepEqual(settingLines(changes).map(settingText), [
    'roles · carl: (unset) → ["viewer"]',
    'roles · ann: ["owner"] → (unset)',
    'priority: 10 → 20',
    'paused: (unset) → true',
    'config · old: 1 → 2',
    'adapters · A · query: "n()" → "n(t)"',
    'adapters · A · flows · n() · autotask: true → false',
    'adapters · A · flows · n(t) · limit: (unset) → 5',
    'adapters · B · query: "e()" → (unset)',
    'adapters · B · flows: {} → (unset)',
  ]);
  // adapters named old and new are members, not a value: each member of a member-by-member listing is a non-empty object
  assert.deepEqual(settingLines({ adapters: { old: { query: { new: 'n()' } }, new: { query: { old: 'e()' } } } }).map(settingText), [
    'adapters · old · query: (unset) → "n()"',
    'adapters · new · query: "e()" → (unset)',
  ]);
  // a pair whose side is not an object stays a pair, even when the other side is one
  assert.deepEqual(settingLines({ adapters: { A: { flows: { old: { a: 1 }, new: 2 } } } }).map(settingText), [
    'adapters · A · flows: {"a":1} → 2',
  ]);
  assert.deepEqual(settingLines({}), []);
  assert.deepEqual(settingLines(undefined), []);
});
