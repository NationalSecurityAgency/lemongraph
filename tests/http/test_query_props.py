"""Ad hoc queries on plain properties: equality and ranges over mixed types, long values and numeric spellings."""
import os

from lgclient import chains
from lgserver import ServerCase


class Test_QueryProps(ServerCase):
    VALS = [1, 1.0, 100, -2, 3.5, '1', 'a', 'b', '', True, None, 'q' * 700]

    def setUp(self):
        super().setUp()
        nodes = [{'type': 't', 'value': 'n%02d' % i, 'v': v} for i, v in enumerate(self.VALS)]
        nodes += [{'type': 'u', 'value': 'other', 'v': 1}, {'type': 'u', 'value': 'bare'}]
        self.job = self.make_job({'nodes': nodes})

    def q(self, query):
        code, _, got = self.query(self.job, query)
        self.assertEqual(code, 200, got)
        return sorted(c[0]['value'] for c in chains(got))

    def want(self, pred):
        names = ['n%02d' % i for i, v in enumerate(self.VALS) if pred(v)]
        return sorted(names + (['other'] if pred(1) else []))

    @staticmethod
    def same(a, b):
        return type(a) is type(b) or (isinstance(a, (int, float)) and isinstance(b, (int, float))
                                      and not isinstance(a, bool) and not isinstance(b, bool))

    def test_equality_by_type_and_numeric_value(self):
        for lit, text in ((1, '1'), (1.0, '1.0'), (3.5, '3.5'), (-2, '-2'), (100, '1e2'), ('1', "'1'"), ('a', "'a'"),
                          ('', "''"), (True, 'true'), (None, 'null'), ('zzz', "'zzz'"), (7, '7')):
            self.assertEqual(self.q('n(v=%s)' % text), self.want(lambda v: self.same(v, lit) and v == lit), text)

    def test_long_values_and_literals(self):
        lit = 'q' * 700
        self.assertEqual(self.q("n(v='%s')" % lit), ['n11'])
        self.assertEqual(self.q("n(v='%s')" % ('q' * 600)), [])

    def test_combined_with_type_and_other_tests(self):
        self.assertEqual(self.q("n(type='u', v=1)"), ['other'])
        self.assertEqual(self.q("n(type='t', v=1)"), ['n00', 'n01'])
        self.assertEqual(self.q("n(v=1, value='n01')"), ['n01'])
        self.assertEqual(self.q("n(v=[1,'a'])"), ['n00', 'n01', 'n06', 'other'])
        self.assertEqual(self.q("n(v>1, v<200)"), ['n02', 'n04'])

    def test_after_an_update(self):
        code, _, _ = self.client.post('/lg/manage/job/%s' % self.job, json_body={'nodes': [{'type': 't', 'value': 'n00', 'v': 'moved'}]})
        self.assertEqual(code, 200)
        self.assertEqual(self.q('n(v=1)'), ['n01', 'other'])
        self.assertEqual(self.q("n(v='moved')"), ['n00'])

    def test_last_modified_compares_as_a_string(self):
        """$last_modified is the time of the last change, fixed-width UTC, so string order is time order."""
        code, _, got = self.query(self.job, "n(value='n00')")
        first = chains(got)[0][0]['$last_modified']
        first_id = chains(got)[0][0]['$updateID']
        self.assertRegex(first, r'^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$')
        self.assertEqual(len(self.q("n($last_modified<='%s')" % first)), len(self.VALS) + 2)
        self.assertEqual(self.q("n($last_modified>'%s')" % first), [])
        code, _, _ = self.client.post('/lg/manage/job/%s' % self.job, json_body={'nodes': [{'type': 't', 'value': 'n00', 'v': 'moved'}]})
        self.assertEqual(code, 200)
        later = self.q("n($last_modified>'%s')" % first)
        self.assertEqual(later, ['n00'])
        # $updateID is the txn id of that change: it moved only for the node that was updated
        code, _, got = self.query(self.job, "n(value='n00')")
        uid = chains(got)[0][0]['$updateID']
        self.assertEqual((first_id, uid), (1, 2))
        self.assertEqual(self.q('n($updateID>=%d)' % uid), ['n00'])
        self.assertEqual(len(self.q("n($last_modified<='%s')" % first)), len(self.VALS) + 1)

    def test_update_id_is_a_txn_id_shared_within_it(self):
        everyone = sorted(['n%02d' % i for i in range(len(self.VALS))] + ['other', 'bare'])
        self.assertEqual(self.q('n($updateID=1)'), everyone)      # fourteen records from one request tie on txn 1
        self.assertEqual(self.q('n($updateID=2)'), [])
        nodes = lambda *vals: {'nodes': [{'type': 't', 'value': v, 'v': 'x'} for v in vals]}
        self.assertEqual(self.client.post('/lg/manage/job/%s' % self.job, json_body=nodes('n00'))[0], 200)
        self.assertEqual(self.client.post('/lg/manage/job/%s' % self.job, json_body=nodes('n01', 'n02', 'late'))[0], 200)
        self.assertEqual(self.q('n($updateID=2)'), ['n00'])
        self.assertEqual(self.q('n($updateID=3)'), ['late', 'n01', 'n02'])    # the new node ties with the two it was written with
        self.assertEqual(self.q('n($updateID<2)'), sorted(set(everyone) - {'n00', 'n01', 'n02'}))
        self.assertEqual(self.q('n($updateID>3)'), [])
        self.assertEqual(self.q('n($updateID>=2)'), ['late', 'n00', 'n01', 'n02'])


class Test_QueryPropsLong(ServerCase):
    """Stored values of any length, long numeric spellings, ranges, and a dump/restore copy: every answer must
    equal a plain scan."""
    JSON = {'Content-Type': 'application/json'}
    ZEROS = '0' * 600
    PRE = 'http://example.com/a/very/long/shared/prefix/'
    BIG = 'x' * 600

    def setUp(self):
        super().setUp()
        z = self.ZEROS
        # raw JSON text: the spelling of a number is part of the test, a python float would lose it
        self.nums = {'s1': '1', 's1f': '1.0', 'l1': '1.' + z, 'l1e': '1.%se0' % z, 'l1hi': '1.%s1' % z, 'two': '2',
                     'tiny': '0.%s1e600' % z, 'neg': '-1', 'huge': '1e%s' % ('9' * 40)}
        self.strs = {'u1': self.PRE + '1', 'u2': self.PRE + '2', 'u10': self.PRE + '10', 'ua': self.PRE + 'a',
                     'x': self.BIG, 'xa': self.BIG + 'a', 'xb': self.BIG + 'b'}
        nodes = ['{"type":"t","value":"%s","v":%s}' % (k, v) for k, v in self.nums.items()]
        nodes += ['{"type":"t","value":"%s","v":"%s"}' % (k, v) for k, v in self.strs.items()]
        nodes.append('{"type":"t","value":"bare"}')
        code, _, data = self.client.request('POST', '/lg/manage/job', body='{"nodes":[%s]}' % ','.join(nodes), headers=self.JSON)
        self.assertEqual(code, 201, data)
        self.job = data['job']

    def q(self, query, job=None, **params):
        code, _, got = self.query(job or self.job, query, **params)
        self.assertEqual(code, 200, got)
        return sorted(c[0]['value'] for c in chains(got))

    def check(self, job=None):
        for lit in ('1', '1.0', '1e0', '10e-1'):
            self.assertEqual(self.q('n(v=%s)' % lit, job), ['l1', 'l1e', 's1', 's1f'], lit)
        self.assertEqual(self.q('n(v=%s)' % ('1.' + '0' * 90 + '1'), job), [])
        self.assertEqual(self.q('n(v=2)', job), ['two'])
        self.assertEqual(self.q('n(v=0)', job), [])
        self.assertEqual(self.q('n(v=[2,1])', job), ['l1', 'l1e', 's1', 's1f', 'two'])
        self.assertEqual(self.q('n(v=-1)', job), ['neg'])
        self.assertEqual(self.q("n(v='%s')" % self.strs['xa'], job), ['xa'])
        self.assertEqual(self.q("n(v='%s')" % self.BIG, job), ['x'])
        self.assertEqual(self.q("n(v='%s')" % self.strs['u2'], job), ['u2'])
        self.assertEqual(self.q("n(v='%s3')" % self.PRE, job), [])
        self.assertEqual(self.q('n(v>1)', job), ['huge', 'l1hi', 'two'])
        self.assertEqual(self.q('n(v>=1)', job), ['huge', 'l1', 'l1e', 'l1hi', 's1', 's1f', 'two'])
        self.assertEqual(self.q('n(v<1)', job), ['neg', 'tiny'])
        self.assertEqual(self.q('n(v<=1)', job), ['l1', 'l1e', 'neg', 's1', 's1f', 'tiny'])
        self.assertEqual(self.q('n(v>1, v<2)', job), ['l1hi'])
        self.assertEqual(self.q("n(v>'%s1')" % self.PRE, job), ['u10', 'u2', 'ua', 'x', 'xa', 'xb'])
        self.assertEqual(self.q("n(v>='%s1', v<='%s2')" % (self.PRE, self.PRE), job), ['u1', 'u10', 'u2'])
        self.assertEqual(self.q("n(v<'%s')" % self.strs['xb'], job), ['u1', 'u10', 'u2', 'ua', 'x', 'xa'])
        self.assertEqual(self.q("n(v>'%s')" % self.BIG, job), ['xa', 'xb'])

    def test_answers(self):
        self.check()

    def test_update_and_null(self):
        code, _, _ = self.client.request('POST', '/lg/manage/job/%s' % self.job, headers=self.JSON,
                                         body='{"nodes":[{"type":"t","value":"l1","v":3},{"type":"t","value":"xa","v":"%sq"}]}' % self.BIG)
        self.assertEqual(code, 200)
        self.assertEqual(self.q('n(v=1)'), ['l1e', 's1', 's1f'])
        self.assertEqual(self.q('n(v=3)'), ['l1'])
        self.assertEqual(self.q('n(v>1)'), ['huge', 'l1', 'l1hi', 'two'])
        self.assertEqual(self.q("n(v='%s')" % (self.BIG + 'a')), [])
        self.assertEqual(self.q("n(v='%sq')" % self.BIG), ['xa'])
        self.assertEqual(self.q("n(v>'%s')" % self.BIG), ['xa', 'xb'])
        code, _, _ = self.client.request('POST', '/lg/manage/job/%s' % self.job, headers=self.JSON,
                                         body='{"nodes":[{"type":"t","value":"l1e","v":null}]}')
        self.assertEqual(code, 200)
        self.assertEqual(self.q('n(v=1)'), ['s1', 's1f'])

    def test_dump_restore_copy(self):
        code, _, raw = self.client.get('/lg/manage/job/%s/dump' % self.job, raw=True)
        self.assertEqual(code, 200)
        import uuid
        new = str(uuid.uuid4())
        code, _, data = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw, headers=self.JSON)
        self.assertEqual(code, 201, data)
        self.check(new)


class Test_QuerySetMarkers(ServerCase):
    """? (some member passes) and ! (no member passes) on array properties; a non-array property matches nothing."""
    PROPS = {'a1': ['red', 'green'], 'a2': ['red'], 'a3': [], 'a4': ['blue', 1], 'a5': 'red', 'a6': {'red': 1},
             'a7': [1, 2, 3], 'a8': [None, False]}

    def setUp(self):
        super().setUp()
        nodes = [{'type': 't', 'value': k, 'v': v} for k, v in self.PROPS.items()] + [{'type': 't', 'value': 'bare'}]
        self.job = self.make_job({'nodes': nodes})

    def q(self, query):
        code, _, got = self.query(self.job, query)
        self.assertEqual(code, 200, got)
        return sorted(c[0]['value'] for c in chains(got))

    def test_bare_markers(self):
        self.assertEqual(self.q('n(?v)'), ['a1', 'a2', 'a4', 'a7', 'a8'])
        self.assertEqual(self.q('n(!v)'), ['bare'])                   # no v at all, the negation of n(v)
        self.assertEqual(self.q('n(@v=[])'), ['a3'])                  # the empty array
        self.assertEqual(self.q('n(!nosuch)'), sorted(list(self.PROPS) + ['bare']))   # a name never stored is absent everywhere
        self.assertEqual(self.q("n(!v.x)"), sorted(list(self.PROPS) + ['bare']))      # only a6's v is an object, and it has no x
        self.assertEqual(self.q('n(v)'), sorted(self.PROPS))

    def test_member_tests(self):
        self.assertEqual(self.q("n(?v='red')"), ['a1', 'a2'])
        self.assertEqual(self.q("n(!v='red')"), ['a3', 'a4', 'a7', 'a8'])
        self.assertEqual(self.q("n(?v!='red')"), ['a1', 'a4', 'a7', 'a8'])
        self.assertEqual(self.q("n(!v!='red')"), ['a2', 'a3'])
        self.assertEqual(self.q("n(?v=['green',3])"), ['a1', 'a7'])
        self.assertEqual(self.q("n(?v>1)"), ['a7'])
        self.assertEqual(self.q("n(!v>1)"), ['a1', 'a2', 'a3', 'a4', 'a8'])
        self.assertEqual(self.q("n(?v:string)"), ['a1', 'a2', 'a4'])
        self.assertEqual(self.q("n(!v:[string,number])"), ['a3', 'a8'])
        self.assertEqual(self.q("n(?v~/^r/)"), ['a1', 'a2'])
        self.assertEqual(self.q("n(?v=null)"), ['a8'])

    def test_scalar_literal_is_a_one_member_list(self):
        self.assertEqual(self.q("n(?v='red')"), self.q("n(?v=['red'])"))
        self.assertEqual(self.q("n(!v=1)"), self.q("n(!v=[1])"))

    def test_unmarked_is_unchanged(self):
        self.assertEqual(self.q("n(v='red')"), ['a5'])
        self.assertEqual(self.q("n(v=[])"), [])
        self.assertEqual(self.q("n(v=*, type='t')"), sorted(self.PROPS))

    def test_combined(self):
        self.assertEqual(self.q("n(?v='red', !v='green')"), ['a2'])
        self.assertEqual(self.q("n(?v, v:array, !v>1)"), ['a1', 'a2', 'a4', 'a8'])

    def test_after_an_update(self):
        for new in (['red'], 'red', [], {'x': 1}):
            code, _, _ = self.client.post('/lg/manage/job/%s' % self.job, json_body={'nodes': [{'type': 't', 'value': 'a7', 'v': new}]})
            self.assertEqual(code, 200)
            self.assertEqual(self.q("n(?v='red')"), sorted(['a1', 'a2'] + (['a7'] if new == ['red'] else [])), new)
            self.assertEqual(self.q('n(@v=[])'), sorted(['a3'] + (['a7'] if new == [] else [])), new)
            self.assertEqual(self.q('n(!v)'), ['bare'], new)

    def test_all_of_is_repeated_tests(self):
        # tests on one element all hold, so "has a member for each of these" is one ? test per item, or @ >= for literals
        self.assertEqual(self.q("n(?v='red', ?v='green')"), ['a1'])
        self.assertEqual(self.q("n(@v>=['red','green'])"), ['a1'])
        self.assertEqual(self.q("n(?v='blue', ?v=1)"), self.q("n(@v>=['blue',1])"))
        self.assertEqual(self.q("n(?v:string, ?v:number)"), ['a4'])
        self.assertEqual(self.q("n(?v~/^r/, ?v~/^g/)"), ['a1'])
        self.assertEqual(self.q("n(?v='red', ?v='nope')"), [])
        code, _, err = self.query(self.job, "n(*v=['red','green'])")
        self.assertEqual((code, err['error']), (400, 'PARSE'))
        self.assertIn('repeat ?', err['message'])

    def test_whole_set(self):
        self.assertEqual(self.q("n(@v=['green','red'])"), ['a1'])
        self.assertEqual(self.q("n(@v=['red','green','red'])"), ['a1'])
        self.assertEqual(self.q("n(@v='red')"), ['a2'])
        self.assertEqual(self.q("n(@v=[3,1,2])"), ['a7'])
        self.assertEqual(self.q("n(@v=[null,false])"), ['a8'])
        self.assertEqual(self.q("n(@v!='red')"), ['a1', 'a3', 'a4', 'a7', 'a8'])
        self.assertEqual(self.q("n(?v='red', @v!=['red'])"), ['a1'])

    def test_the_empty_set(self):
        arrays = ['a1', 'a2', 'a3', 'a4', 'a7', 'a8']
        self.assertEqual(self.q('n(@v=[])'), ['a3'])
        self.assertEqual(self.q('n(@v<=[])'), ['a3'])
        self.assertEqual(self.q('n(@v!=[])'), [a for a in arrays if a != 'a3'])
        self.assertEqual(self.q('n(@v>[])'), [a for a in arrays if a != 'a3'])
        self.assertEqual(self.q('n(@v>=[])'), arrays)
        self.assertEqual(self.q('n(@v<[])'), [])

    def test_subset_and_superset(self):
        self.assertEqual(self.q("n(@v<=['red','green'])"), ['a1', 'a2', 'a3'])
        self.assertEqual(self.q("n(@v<['red','green'])"), ['a2', 'a3'])
        self.assertEqual(self.q("n(@v>=['red'])"), ['a1', 'a2'])
        self.assertEqual(self.q("n(@v>'red')"), ['a1'])
        self.assertEqual(self.q("n(@v<=[3,1,2])"), ['a3', 'a7'])
        self.assertEqual(self.q("n(@v<=[1.0,'blue','blue'])"), ['a3', 'a4'])
        self.assertEqual(self.q("n(@v>=1.0)"), ['a4', 'a7'])
        self.assertEqual(self.q("n(@v>=[null])"), ['a8'])
        self.assertEqual(self.q("n(@v<=[null,false,true])"), ['a3', 'a8'])
        self.assertEqual(self.q("n(@v<=['red','green'], @v>=['red'])"), ['a1', 'a2'])
        # the readable forms of !v!=L and of one ?v test per member of L, for arrays
        self.assertEqual(self.q("n(@v<=['red','green'])"), sorted(set(self.q("n(!v!=['red','green'])")) | set(self.q('n(@v=[])'))))
        self.assertEqual(self.q("n(@v>=['red','green'])"), self.q("n(?v='red', ?v='green')"))

    def test_subset_after_an_update(self):
        # arrays merge as sets, so the stored set only grows: a member added can break a subset, never repair it
        for new, want in (([], True), (['red'], True), (['green', 'red'], True), (['blue'], False), ([], False)):
            code, _, _ = self.client.post('/lg/manage/job/%s' % self.job, json_body={'nodes': [{'type': 't', 'value': 'u', 'v': new}]})
            self.assertEqual(code, 200)
            self.assertEqual('u' in self.q("n(@v<=['red','green'])"), want, new)
            self.assertEqual(self.q("n(@v>=['red','green'])"), self.q("n(?v='red', ?v='green')"), new)

    def test_compile_errors(self):
        for query in ('n(*v)', 'n(@v)', 'n(@v>)', 'n(!type)', 'n(!$ID)', 'n(!value, type)', 'n(*v=1)', 'n(@v~/x/)', 'n(@v!:string)', 'n(?v>[1])', 'n(&v)', 'n(?v=[])', 'n(!v!~[])', 'n(? v)', 'n(?)', 'n(?type)', 'n(!$ID=1)'):
            code, _, err = self.query(self.job, query)
            self.assertEqual((code, err['error']), (400, 'PARSE'), query)
