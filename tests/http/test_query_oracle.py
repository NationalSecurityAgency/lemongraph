"""LGQL answers against a brute-force model: random small graphs built over several writes (creates, property updates and
deletes, node and edge deletes, loops, parallel edges) and random one- and two-hop chains (n/N/e/E, hidden elements, all
three links, type, property and $edge_count tests). Each query is checked ad hoc, as of an earlier transaction (stop), and
as a stream over a random window, transaction by transaction. Seeded, so a failure names a case that reproduces.

The model's rules, from LGQL.md: an edge between two nodes takes them as its endpoints, one at each end (a loop's ends are
both its node, so every arrow holds for it); a lower-case entity appears once among the match's lower-case elements; an
answer holds each kept projection once; a stream's transaction reports the projections of the matches that hold at its end
and did not at its start (no "=*" tests here)."""
import itertools
import os
import random

from lgserver import ServerCase

SEEDS = range(int(os.environ.get('LG_ORACLE_SEEDS', '15')))
JOBS = 12          # per seed
QUERIES = 5        # per job
NODE_TYPES, EDGE_TYPES = 'ab', 'xy'
NODE_TESTS = ['', "type='a'", "type='b'", 'p=1', 'p>0', "type='a',p=0", '$edge_count=1', '$edge_count>1']
EDGE_TESTS = ['', "type='x'", 'p=1', 'p>=1']


class Graph:
    def __init__(self):
        self.nodes = {}   # (type, value) -> props
        self.edges = {}   # (type, value) -> (src, tgt, props)

    def copy(self):
        g = Graph()
        g.nodes = {k: dict(p) for k, p in self.nodes.items()}
        g.edges = {k: (s, t, dict(p)) for k, (s, t, p) in self.edges.items()}
        return g

    def apply(self, body):
        for n in body.get('nodes', ()):
            k = (n['type'], n['value'])
            if n.get('$delete') is True:
                del self.nodes[k]
                self.edges = {ek: v for ek, v in self.edges.items() if k not in v[:2]}
            elif '$delete' in n:
                self.nodes[k].pop('p', None)
            else:
                self.nodes.setdefault(k, {}).update({'p': n['p']} if 'p' in n else {})
        for e in body.get('edges', ()):
            k = (e['type'], e['value'])
            if e.get('$delete') is True:
                del self.edges[k]
                continue
            s, t = (ref(e['$src']), ref(e['$tgt']))
            self.nodes.setdefault(s, {})
            self.nodes.setdefault(t, {})
            self.edges.setdefault(k, (s, t, {}))[2].update({'p': e['p']} if 'p' in e else {})


def node(k, **more):
    return dict({'type': k[0], 'value': k[1]}, **more)


def ref(n):
    return (n['type'], n['value'])


def edge(k, s, t, **more):
    return dict({'type': k[0], 'value': k[1], '$src': node(s), '$tgt': node(t)}, **more)


def random_write(rnd, g, serial):
    """one write: a single deletion, or one to three creates and updates"""
    r = rnd.random()
    if r < 0.08 and g.nodes:
        return {'nodes': [node(rnd.choice(sorted(g.nodes)), **{'$delete': True})]}
    if r < 0.16 and g.edges:
        k = rnd.choice(sorted(g.edges))
        return {'edges': [edge(k, *g.edges[k][:2], **{'$delete': True})]}
    if r < 0.22 and any('p' in p for p in g.nodes.values()):
        return {'nodes': [node(rnd.choice(sorted(k for k, p in g.nodes.items() if 'p' in p)), **{'$delete': ['p']})]}
    body = {'nodes': [], 'edges': []}
    key = lambda: (rnd.choice(NODE_TYPES), str(rnd.randint(0, 3)))
    for _ in range(rnd.randint(1, 3)):
        r = rnd.random()
        if r < 0.45:
            body['nodes'].append(node(key(), **({'p': rnd.randint(0, 2)} if rnd.random() < 0.6 else {})))
        elif r < 0.85 or not g.edges:
            s = key()
            t = s if rnd.random() < 0.1 else key()
            serial[0] += 1
            body['edges'].append(edge((rnd.choice(EDGE_TYPES), 'e%d' % serial[0]), s, t, **({'p': rnd.randint(0, 2)} if rnd.random() < 0.5 else {})))
        else:
            k = rnd.choice(sorted(g.edges))
            body['edges'].append(edge(k, *g.edges[k][:2], p=rnd.randint(0, 2)))
    return body


def random_query(rnd):
    """(text, elements, links): elements alternate node, edge, node...; links[i] joins elements i and i+1"""
    els = []
    for i in range(2 * rnd.randint(1, 2) + 1):
        is_node = i % 2 == 0
        els.append({'node': is_node, 'uniq': rnd.random() < 0.5, 'hide': rnd.random() < 0.3,
                    'test': rnd.choice(NODE_TESTS if is_node else EDGE_TESTS)})
    if all(e['hide'] for e in els):
        els[0]['hide'] = False
    links = [rnd.choice(['->', '<-', '-']) for _ in els[1:]]
    text = ''
    for i, e in enumerate(els):
        letter = 'n' if e['node'] else 'e'
        text += (links[i - 1] if i else '') + ('@' if e['hide'] else '') + (letter if e['uniq'] else letter.upper()) + '(' + e['test'] + ')'
    return text, els, links


def holds(test, g, key, props):
    for t in filter(None, test.split(',')):
        p = props.get('p')
        if t.startswith('$edge_count'):
            n = sum(1 for s, d, _ in g.edges.values() if key in (s, d))
            ok = n == 1 if t.endswith('=1') else n > 1
        elif t.startswith('type='):
            ok = key[0] == t[6:-1]
        elif t.startswith('p>='):
            ok = isinstance(p, int) and p >= int(t[3:])
        elif t.startswith('p>'):
            ok = isinstance(p, int) and p > int(t[2:])
        else:
            ok = p == int(t[2:])
        if not ok:
            return False
    return True


def joins(s, t, left, right, lnk, rnk):
    """does an edge s->t join left and right, one at each end, as the links say ("->" points from source to target)"""
    if s == t:
        return left == right == s
    if (left, right) == (s, t):
        return lnk in ('-', '->') and rnk in ('-', '->')
    return (left, right) == (t, s) and lnk in ('-', '<-') and rnk in ('-', '<-')


def matches(g, els, links):
    """every full match, as a tuple of ('n' | 'e', key)"""
    hops = len(els) // 2
    nodes = sorted(g.nodes)
    out = set()
    for ns in itertools.product(nodes, repeat=hops + 1):
        if not all(holds(els[2 * i]['test'], g, ns[i], g.nodes[ns[i]]) for i in range(hops + 1)):
            continue
        cands = []
        for j in range(hops):
            cands.append([k for k, (s, t, p) in sorted(g.edges.items())
                          if holds(els[2 * j + 1]['test'], g, k, p) and joins(s, t, ns[j], ns[j + 1], links[2 * j], links[2 * j + 1])])
        for es in itertools.product(*cands):
            full = tuple(('n', ns[i // 2]) if i % 2 == 0 else ('e', es[i // 2]) for i in range(len(els)))
            uniq = [full[i] for i, e in enumerate(els) if e['uniq']]
            if len(set(uniq)) == len(uniq):
                out.add(full)
    return out


def answer(matches, els):
    return {tuple(m[i] for i, e in enumerate(els) if not e['hide']) for m in matches}


def chain(rec, els):
    kept = [e for e in els if not e['hide']]
    return tuple(('n' if e['node'] else 'e', (x['type'], x['value'])) for x, e in zip(rec, kept))


class Test_QueryOracle(ServerCase):
    def query(self, job, case, **params):
        code, _, ans = self.client.get(self.job_url(job, 'query'), params=params)
        self.assertEqual(code, 200, (case, ans))
        return ans

    def check(self, got, want, case):
        self.assertEqual(len(got), len(set(got)), ('a chain repeated', case))
        self.assertEqual(set(got), want, case)

    def test_answers_match_the_model(self):
        for seed in SEEDS:
            rnd = random.Random(seed)
            serial = [0]
            for jn in range(JOBS):
                job = self.make_job()
                g, after = Graph(), {}       # after[t]: the graph at the end of txn t
                for _ in range(rnd.randint(2, 7)):
                    body = random_write(rnd, g, serial)
                    code, _, data = self.client.post('/lg/manage/job/%s/data' % job, json_body=body)
                    self.assertEqual(code, 200, (seed, jn, body, data))
                    g.apply(body)
                    after[data['pos'] - 1] = g.copy()
                txns = sorted(after)
                for qn in range(QUERIES):
                    text, els, links = random_query(rnd)
                    case = 'seed %d job %d query %d: %s' % (seed, jn, qn, text)
                    ans = self.query(job, case, query=text)
                    self.check([chain(r, els) for r in ans if isinstance(r, list)], answer(matches(g, els, links), els), case)
                    stop = rnd.choice(txns)
                    ans = self.query(job, case, query=text, stop=stop)
                    self.assertEqual(ans[0]['pos'], stop + 1, case)
                    self.check([chain(r, els) for r in ans if isinstance(r, list)], answer(matches(after[stop], els, links), els), case + ' stop %d' % stop)
                    start = rnd.randint(txns[0], txns[-1] + 1)
                    end = rnd.randint(start, txns[-1] + 1)
                    ans = self.query(job, case, query=text, start=start, end=end)
                    self.assertEqual(ans[0]['pos'], end, case)
                    per, cur = {}, []
                    for r in ans[1:-1]:
                        if isinstance(r, list):
                            cur.append(chain(r, els))
                        else:
                            per[r['pos'] - 1], cur = cur, []
                    self.assertEqual(sorted(per), list(range(start, end)), (case, 'a checkpoint per txn'))
                    for t in range(start, end):
                        before = matches(after.get(t - 1, Graph()), els, links)
                        self.check(per[t], answer(matches(after[t], els, links) - before, els), case + ' stream txn %d' % t)
