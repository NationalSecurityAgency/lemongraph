# LGQL

> If you only read this: a query is a chain of elements, `n(type='domain')->e()->n(type='ip')`, where `n` is a node, `e` an edge, and the tests in the parentheses narrow what matches; the answer is the matching chains. The first examples below are enough for most flows. The rest of the page is the full grammar and the operators, for when you need them. For why it exists and how it compares with Cypher, see [Why LGQL](#why-lgql-and-what-we-might-borrow).

LGQL finds **chains**: paths of nodes and edges in one job's graph. It is the query language of
`GET|POST /lg/job/{job}/query` and the language of adapter flows ([ADAPTERS.md](ADAPTERS.md)). It reads; it never
writes, and it has no aggregation or joins across jobs (`GET|POST /lg/job/query` runs one query over many jobs, optionally gated on each job's `meta` by `meta()`; see [Querying many jobs](#querying-many-jobs)). Property and virtual-field names are as in [GRAPH.md](GRAPH.md).

The examples below were run against `build/lgd` on this graph (three `domain` nodes, two `ip` nodes and three `resolves_to`
edges):

```json
{"chains": [
  [{"type":"domain","value":"www.example.com","ttl":3600,"tags":["web","cdn"]}, {"type":"resolves_to","value":"1","count":5}, {"type":"ip","value":"192.0.2.10"}],
  [{"type":"domain","value":"mail.example.com","ttl":300}, {"type":"resolves_to","value":"2"}, {"type":"ip","value":"192.0.2.10"}],
  [{"type":"domain","value":"example.org","ttl":60}, {"type":"resolves_to","value":"3"}, {"type":"ip","value":"198.51.100.7"}]]}
```

## Syntax

```
query   := [ gate ":" ] chain | gate                   (a job query; a flow takes a chain only)
gate    := ["@"] "meta" "(" [ tests ] ")"
chain   := element ( link element )* [ "," trailer ]
element := "@"* ("n"|"N"|"e"|"E") [":" alias ("," alias)*] "(" [ tests ] ")"
link    := "->" | "<-" | "-"
tests   := test ("," test)*
test    := ["!" | "?"] key | [mark] key op value    (!key: absent; mark: ? ! @, see Set markers)
trailer := item ("," item)*
item    := (alias | position) "(" [ tests ] ")"
```

- **`n` / `e`** match a node / an edge. Lower case means *unique*: an entity appears at most once in a match. Upper case
  (`N`, `E`) may repeat.
- **`@`** in front of an element matches it but leaves it out of the answer. A chain keeps at least one element: one that hides them all is a parse error, since every chain it returned would be the same empty one (to ask whether something matches, use `limit=1`, or a gate for the meta).
- **Links.** `->` follows an edge from source to target, `<-` the reverse, `-` either way. Two like elements in a row
  get an anonymous element of the other kind between them: `n()->n()` means `n()->@e()->n()`. The anonymous element is
  unique if either neighbor is lower case, so `N()->n()` and `n()->N()` both mean `@e()` (lower case). An edge element
  between two nodes takes them as its endpoints, one at each end, so `N()-e()-N()` pairs a node with itself only
  through a loop.
- A query has at most 64 elements, and an answer is a header record, the chains and a trailer, one per line (see [Answers](#answers)); each chain holds one entity per kept element, in
  chain order, as `{$ID, type, value, <properties>}` (edges add `$srcID` and `$tgtID`).
- **`meta(...)`** tests the job's meta, which is not an entity of the graph; see [The meta gate](#the-meta-gate-meta). It may begin a job query, and nothing else may carry it.
- **Aliases** (`n:s(...)`) name an element so a trailer can add tests to it. One alias may name several elements, and an element may have several aliases.
- **Trailer.** After a comma, `alias(tests...)` or `1(tests...)` (an element's 1-based position) adds tests to an element
  already written. Positions count the elements written in the query, not the anonymous ones: in `n()->n()`, `2` is the
  second node. The HTTP `filter` parameter is appended to the query as further trailer items.

```
n:d(type='domain')->e()->n:i(type='ip'),i(value='198.51.100.7')
n(type='domain')->e()->n(type='ip')    filter=1(ttl>1000)
```

**Alias rules.** Aliases are case-folded (`h` and `H` are the same alias), and the case of the spelling decides how forgiving the query is. This is deliberate and carried over from lemongraph:

| Written | Result |
| --- | --- |
| `n:blah()` | fine; the alias is never used |
| `n(), blah()` | fine; no element has that alias, so the trailer's tests are parsed and **dropped** |
| `n:blah(), blah()` | the tests apply to the aliased element |
| `n:Blah(), BLAH()` | the same; the case may differ between the two spellings |
| `n:Blah()` | `PARSE`: `missing required alias` |
| `n(), Blah()` | `PARSE`: `missing required alias` |
| `n(), 2()` | `PARSE`: `missing required alias`; a numeric position must name an element that exists |

If either the alias or the trailer name has an upper-case letter, the other must be present, and a position number always must. A lower-case typo in a trailer therefore drops its tests without an error and matches more than you meant; spell the alias with a capital (or use the element's position) when a missing one should fail the query. This matters most for the `filter` parameter, which is appended as trailer items.

## Worked examples

All run against the graph above; results are by node value. The operators and `$` fields are explained under [Tests](#tests).

| Query | Result |
| --- | --- |
| `n(type='domain',ttl>=1000,ttl<86400)` | `www.example.com` |
| `n(type='domain',ttl=[3600,300])` | `www.example.com`, `mail.example.com` |
| `n(type='domain',ttl!=[3600,300])` | `example.org` |
| `n(type='domain',tags:array)` | `www.example.com` |
| `n(type='domain',value~/EXAMPLE\.ORG/i)` | `example.org` |
| `n(type='domain',value!~/example\.com$/)` | `example.org` |
| `n(type='domain',value~[/^www/,/org$/])` | `www.example.com`, `example.org` |
| `n(type='ip',$neighbors.type.domain=2)` | `192.0.2.10` |
| `n(type='ip',$inbound_count=2)` | `192.0.2.10` |
| `e(count>2)` | the edge `1` (www.example.com to 192.0.2.10) |
| `n(type='domain')-e()-n(type='ip')-e()-n(type='domain')` | `www.example.com`-`mail.example.com` and `mail.example.com`-`www.example.com` (via `192.0.2.10`) |
| `N(type='domain')-E()-n(type='ip')-E()-N(type='domain')` | adds the repeats: `www.example.com`-`www.example.com`, `mail.example.com`-`mail.example.com`, `example.org`-`example.org` |
| `n(type='ip')<-e()<-n(type='domain')` | three chains, ip first |
| `n(domain)` | nothing (no node has a property named `domain`) |

## Tests

A test is a key, or a key, an operator and a value.

| Form | Meaning |
| --- | --- |
| `key` | the property exists (it resolves). `n(domain)` asks for a property *named* `domain`, not a type |
| `!key` | the property is absent (it does not resolve): exactly where `key` does not hold. A missing dotted path is absent too, so `!o.k` holds when `o` is missing, not an object, or has no `k`. Only properties: `!` on a key field or a `$` field is a compile error |
| `key = value` | equal (numbers by numeric value, so `190` equals `190.0`; a number never equals a string or boolean) |
| `key != value` | present and not equal |
| `< <= > >=` | ordering, only between two numbers or two strings |
| `key = [v1, v2]` | equal to any of the list. `!= [v1, v2]` is present and none of them |
| `key = *` | any value; in a streaming query it counts as changed when the value changed |
| `key : type` / `key !: type` | is / is present and is not of the type: `string`, `number`, `boolean`, `array`, `object` |
| `key ~ /re/flags` | a string value that a regex matches anywhere in it; `~` also takes a list of regexes (any matches) |
| `key !~ /re/` | a present value that is not a string or matches none |

An array or object value compares as a whole: `=`, `~` and the range operators never match it (and `!=` and `!~` do). To test the members of an array property, mark the key with `?` or `!` (below).

Every operator behaves the same on a node or an edge, at the top of a property or down a dotted path, with the same value-kind rules (`tests/core/lgqlops.c` checks the whole matrix against an independent oracle, ad hoc and streamed). A dotted path into anything but an object, or to a missing key, is "not found": no test holds, `!=`, `!~` and `!:` included. The rules worth knowing:

- Ordering (`<`, `<=`, `>`, `>=`) between values of different types, or on booleans, null, arrays and objects, does not hold.
- `true` and `false` never equal a number, and `1`, `1.0` and `1e0` are one value.
- A list test does not need its elements sorted or of one type.
- Type lists (`: [string, number]`) work.
- Equality on fractional numbers is exact and index-independent.
- `?` and `!` set markers test a member of an array property.

**Keys** are barewords (with one optional leading `$`) or quoted strings. A dotted key (`o.k.z`) reaches into object
properties. A key naming one of the job's **key fields** (nodes and edges have separate schemas, so a name can mean
different fields, or none, on `n` and `e`) tests that field; under the default schema they are `type` and `value`. Any
other plain key names a stored property; keys starting with `$` are **virtual fields**:

- key fields are typed (string, number, boolean; nullable or not). A comparison that cannot hold for the field's type
  (`name=1` on a string field, `ok>true`, `~` on a number, `=null` on a non-nullable field, a dotted path into a
  field) matches nothing, without error. Numbers compare by exact value (`1`, `1.0` and `1e0` are equal); `=null` tests
  a nullable field for null, and `!=` treats null like any other value. `=` on the leading fields seeds from
  their index (a list of values on several fields seeds the cross product); a test on a later field with the earlier ones
  unconstrained is a scan ([Choosing a key schema](OPERATIONS.md#choosing-a-key-schema)).
  Walking from a node along an edge is fast when the edge element has `=` on the first edge key field (`n(...)->e(type='x')->n()`): only those edges are read, so a hub with many edges of other kinds costs nothing extra. Any other edge test filters the node's edges ([GRAPH.md](GRAPH.md#adjacency)).

- identity: `$ID`; for edges `$srcID`, `$tgtID`. Under the default schema an edge with no value has a null `value`.
- counts: `$edge_count`, `$inbound_count`, `$outbound_count`, `$neighbor_count`
- id lists: `$edgeIDs`, `$inboundIDs`, `$outboundIDs`, `$neighborIDs`
- A self-loop is one edge in `$edge_count` and `$edgeIDs` and is in both the inbound and the outbound fields; a node is never its own neighbor, so a loop adds nothing to `$neighbor_count`, `$neighborIDs` or `$neighbors`.
- `$neighbors.<field>.<value>`: how many neighbors have that value in the node key field `<field>` (`$neighbors.type.domain=2`; quote a numeric value, `$neighbors.ver.'2'`; booleans are `true` and `false`; null is skipped). Computed only when a query names it.

Stored `$` properties (`$depth`, `$cost`) can be tested by name like any property. `$updateID` is the id of the transaction that last changed the node or edge (a number; `n($updateID>1000)` is "changed after transaction 1000"; entities changed in one transaction share it, so break ties on `$ID`), and `$last_modified` is virtual: the time of the transaction that last changed the node or edge, a string like `2026-11-30T18:32:14.208465Z`. It is fixed-width UTC, so string comparison is time order (`n($last_modified>'2026-11-30T18:00:00Z')`); both follow the query's as-of position. Reading either costs one seek per entity (the owner index, [FORMAT.md](FORMAT.md#tables)). Neither is indexed by value, but a lower bound on either (`>`, `>=` or `=`) tells an ad hoc search which part of the log can hold a match: only entities some record in that range touched can pass, so the matcher reads those instead of every entity when the range is small (see [Choosing the seed](#choosing-the-seed)). An upper bound (`<`, `<=`) never narrows the search. Other `$` names are virtual or reserved: a client cannot store a property whose key starts with `$`, apart from those it may write (see [GRAPH.md](GRAPH.md)).

**Values** are JSON: strings in single or double quotes (only `\\ \' \"` escapes), decimal numbers, `true`, `false`,
`null`, and lists of those. Hex, octal and leading-zero numbers are rejected.

## Set markers: testing array members

A property that holds an array (a set, in lg's merge rules) is tested member by member by putting a marker in front of the key, with no space:

| Form | Holds when the property is an array and... |
| --- | --- |
| `?key` | it has at least one member |
| `?key op value` | at least one member passes the test `op value` |
| `!key op value` | no member passes the test (an empty array holds) |
| `@key = value` | the array is exactly the set of literals on the right; `@key = []` is the empty array |
| `@key != value` | the array is not exactly that set (a non-array still never matches) |
| `@key <= value` | the array is a subset of the literals (the empty array is) |
| `@key < value` | a proper subset: inside the literals, and not all of them |
| `@key >= value` | the array is a superset: it has every literal (and may hold more) |
| `@key > value` | a proper superset: every literal, and at least one more member |

`op` is any of the ordinary operators, applied to each member as if it were the whole value: `?tag = 'red'`, `?port > 1024`, `?tag : string`, `?tag ~ /^r/`, `!tag != 'red'` (every member is red). A list on the right is still "any of": `?tag = ['red', 'green']` holds when some member is red or green. A scalar on the right is a one-member list under every marker, so `?tag = 'red'` and `?tag = ['red']` are the same test. `?key = *` is `?key`. Bare `!key`, with no operator, is not a marker: it tests that the property is absent ([Tests](#tests)); the empty array is `@key = []`.

**All of.** There is no all-of marker: the tests on an element all hold, so "a member for each of these" is one `?` test per item. `?tag = 'red', ?tag = 'green'` holds when the array has a red member and a green one (other members are fine), `?tag ~ /^a/, ?tag ~ /^b/` when one member starts with `a` and one with `b`, and `?v : string, ?v : number` when it has a string and a number. For literals, `@tag >= ['red', 'green']` says the same in one test. A `*` in front of a key is a compile error that says so.

**Whole set (`@`).** `@tag = ['green', 'red']` holds when the array has exactly those members: order and duplicates on either side are ignored (the stored arrays are sorted sets already, and the literals are sorted and deduplicated). `@tag != [...]` is the negation, still only for arrays. Under `@` the ordering operators are set relations against the literals (sorted and deduplicated; members compare by value, so `1` and `1.0` are the same member): `@tag <= ['a','b','c']` holds when every member of the array is one of those (so `[]` and `['a']` do), `@tag >= ['a','b']` when the array has both, and `<` and `>` additionally require the sets to differ. `@k <= L` is the readable form of `!k != L` (no member outside L), and `@k >= L` of one `?k = x` test for each literal `x` in L. Like `= !=` they apply only to arrays, and a scalar on the right is a one-member list. `@` does not take `~ !~ : !:` or `= *`; those are compile errors, and so is a bare `@key`. An empty list is the empty set: `@k = []` (and `@k <= []`) is the empty array, `@k != []` (and `@k > []`) an array with members, `@k >= []` any array, and `@k < []` nothing.

**The array precondition.** A marker only applies to an array. If the property is a scalar, an object, or missing (or a dotted path does not resolve), the test matches nothing, `!k op value` included: `!tag='red'` finds arrays with no red member, not properties that are absent or scalars. Add bare `!tag` (absent) as a separate query when you want those too, or leave the marker off to test a scalar as before.

| property value | `?k` | `@k=[]` | `?k='red'` | `!k='red'` | `!k!='red'` |
| --- | --- | --- | --- | --- | --- |
| `['red','green']` | yes | no | yes | no | no |
| `['red']` | yes | no | yes | no | yes |
| `['blue']` | yes | no | no | yes | no |
| `[]` | no | yes | no | yes | yes |
| `'red'` (scalar) | no | no | no | no | no |
| `{'red':1}` (object) | no | no | no | no | no |
| missing | no | no | no | no | no |

Only the property's own members are tested, one level: a member that is itself an array or an object is a whole value to the per-member test, as in an unmarked test. A marker needs a property: a key field (`type`, `value`) or a `$` field with a marker is a compile error. An empty literal list under a marker (`?k = []`) is a compile error too (it would be vacuous or contradictory, depending on the operator; under `@` an empty list is the empty set, above). Marked tests never seed a search, so pair them with an unmarked `type` or `=` test to narrow it. In a streaming query a transition is picked up like any other change: a member added or removed, a scalar becoming an array (or the reverse), or the property being created each change whether the test holds.

`&` is not a marker (it splits URL query parameters) and stays an invalid key, and neither is `*`, which only means "any value" in value position (`key = *`).

## Regular expressions

`/body/flags` with flags `i m s x`. They run on a **Pike VM**: linear time, no backtracking, no captures, so a hostile
pattern such as `(a+)+$` cannot blow up. The dialect is a subset of Python `re`: classes, `.`, anchors, `\b`, groups
(non-capturing), alternation, `* + ? {n,m}`. Backreferences, lookaround, named groups, inline flags and possessive
quantifiers are rejected as unsupported (`n(type~/(a)\1/)` is a PARSE error). Classes and case folding are
ASCII-only. A subject must be valid UTF-8. Literals and subjects are compared as stored, with no Unicode normalization (see [GRAPH.md](GRAPH.md#text-is-stored-as-received)): a query matches the spelling it is written in. The complete dialect is in [`core/regex.h`](../core/regex.h).

## Limits and the step budget

Query text, element count, list length, tests per element, path depth, number length and compiled regex size are capped
(defaults: 16384 bytes, 64 elements, 1024 values, 256 tests, 16 keys, 100 bytes, 16384 regex instructions). Breaking
one is `LIMIT` with the byte offset, as in `{"error":"LIMIT","message":"too many elements","offset":160}` (422).
A syntax error is `PARSE` (400) with an offset: `n(type='domain',x` gives `expected an operator, ',' or ')'` at 17.

Running is bounded too:

- **Chain limit.** There is none by default: an answer holds every match. `limit=N` stops an ad hoc answer after N
  chains, and a streaming one at the first checkpoint at or past N; the trailer then says `"more":true` ([Answers](#answers)).
- **Work budget.** Every entity the matcher examines is a step, and every regex step counts too; so does every log
  record a stream reads to find what each transaction touched. After 100,000,000 steps over the whole answer the
  query stops with `LIMIT`. Change it with `lgd --query-budget`.
- **Deadline.** A query also stops with `LIMIT` after 5 minutes of matcher time over the whole answer (`lgd --query-deadline MS`). The clock is read about every 16384 steps, not per row; the deadline only catches a runaway query, so it can overrun by that much work.
  Time spent blocked on a slow reader is not counted: the step budget and deadline bound the work the server does.
- **Open time.** An answer stays open at most an hour, waits on a slow reader included (`lgd --query-max-time MS`): the
  server holds the job's read snapshot for as long as the answer is open, which keeps writers from reusing the pages it
  pins ([KNOWN_GAPS.md](KNOWN_GAPS.md)). Time that runs out between pieces of the answer ends it with an error trailer;
  time that runs out while the server waits for the reader to take a piece cuts the connection, with no trailer.

A limit that trips before the first byte is sent is an HTTP error, 422 `LIMIT`, so no partial answer follows it. Once the
answer has begun, it ends with an error trailer instead, and the chains before it stand.

## Answers

An answer is streamed whole, as one JSON array with a fixed layout, the same as export's: `[` alone on the first line,
one record per line, each followed by a comma except the last, and `]` alone on the last line. A client can parse the
body as JSON, or read it a line at a time (trim the trailing comma) and act on each record as it arrives, and it can
stop reading whenever it likes: closing the connection ends the query. The records:

```
[
{"pos":9},
[{"$ID":5,"type":"domain","value":"example.com",...},{"$ID":7,"type":"ip","value":"192.0.2.10",...}],
[{"$ID":6,"type":"domain","value":"example.org",...},{"$ID":7,"type":"ip","value":"192.0.2.10",...}],
{"end":{"chains":2}}
]
```

- **The header**, first: `pos`, which state the answer reflects, the first transaction it does not include (`stop`+1
  for an as-of query; for a streaming query, where its window ends). A write can send it back as `if_pos` to apply only
  if nothing has committed since ([GRAPH.md](GRAPH.md#conditional-updates)). It also carries `meta` when the query
  begins with `meta(...)` ([the gate](#the-meta-gate-meta)).
- **The chains**, each an array, in the order the search finds them. A chain that leaves out an element telling two
  matches apart (`n()->n()` over two parallel edges) is found once per such element and returned once: the server
  remembers the kept ids of recent chains, about a million ids, forgetting the least recently repeated first, so a
  repeat that turns up far from its first copy in a very large answer can slip through.
- **Checkpoints**, in a streaming query only: `{"pos":T}` after each transaction read, the first transaction not yet
  read ([Reading a stream](#reading-a-stream)).
- **The trailer**, last: `{"end":{"chains":N}}`, with `"more":true` when `limit` ended the answer, or
  `"error":"LIMIT","message":"..."` (or another code) when something stopped it after the first byte. An answer
  without its trailer was cut off.

`X-LG-Pos` mirrors the header's `pos` for a gateway that cannot parse the body, but a client never needs it. Why the
header is in the body: a client that must read headers to learn where its read stands will eventually drop them (a
proxy, an HTTP library that hides them). The job summary list (`GET /lg/job?summary=true`, header
`{"total":N[,"more":true,"cursor":"<job id>"]}`) and the task list (`GET /lg/job/{job}/tasks`, header
`{["more":true,"cursor":"<task id>"]}`) lead with a header the same way, and page with a cursor; a plain `GET /lg/job`
is a bare array of ids, because nothing pages it.

The server holds one read transaction while an answer streams, so a whole answer reflects one state of the job however
long it takes; that also keeps writers from reusing the pages the job had when it began, so the job file can grow
while a slow client drains a large answer. Ask for what you need (`limit`, a narrower query) rather than reading a
large answer slowly.

### Reading a stream

A streaming query (`start`) reads the transactions from `start` up to `end` (or the next transaction to come) one at a
time, and writes a checkpoint after each. To follow a job, keep the last checkpoint and send it as the next `start`:

```sh
start=0
while :; do
  curl -s -G "$LG/lg/job/$JOB/query" --data-urlencode "query=n(type='domain')" --data-urlencode "start=$start" >answer.txt
  grep '^\[{' answer.txt | sed 's/,$//'          # the chains, one per line: handle them
  tail -n 2 answer.txt | head -n 1                # the trailer: chains, and more or error
  # resume from the last checkpoint (the header's pos when the window was empty), even if the answer was cut off
  start=$(grep '^{"pos":' answer.txt | tail -n 1 | sed 's/^{"pos":\([0-9]*\).*/\1/')
  sleep 5
done
```

- The window is read one transaction at a time, as of each one's end, the way a flow reads ([JOBS.md](JOBS.md#flows-and-tasks)): what an answer says does not depend on how often you poll. A match that held only for a while is reported, as it was then, and a chain comes again with each later transaction that changes what the query tests (`=*`). A streaming query is the flow's stream, so a consumer can do its own tasking from it.
- A checkpoint is the resume point. A client that stops reading, or is cut off, sends the last checkpoint it saw as `start` and reads on; at worst it reads again the chains of the one transaction it was in the middle of, so delivery is at least once, as for flows. The header's `pos` is where the window ends: once the answer has ended whole, it is the next `start` too.
- `start`, `end` and the checkpoints are transaction ids: a checkpoint is the first transaction not yet read, so a `start` equal to the newest checkpoint has nothing new. An `end` below `start` is a 400; an `end` past the newest transaction reads as far as there is, and the header's `pos` says how far.
- `limit` ends the answer at the first checkpoint at or past that many chains, so a transaction is never split; the trailer says `more`, and the last checkpoint is where to go on.

## The meta gate: `meta()`

A job's `meta`, the free-form object set when the job is created and through the meta route, is not a node or an edge. `meta(tests)` tests it, and returns it in the answer header. It is the only thing in the language that looks at a job's own properties, and it takes two forms, nothing else:

- `meta(tests):chain` is a gate: the chain runs only if the tests hold. If they fail the answer is just the header, as for a chain with no matches.
- `meta(tests)` alone asks about the meta and returns it: the answer has the header and no chains.
- `@meta(tests):chain` gates but leaves the meta out, as `@` does for an element. `@meta(...)` alone would return nothing at all, so it is a parse error.

The tests see the meta as `GET /lg/job/{job}/meta` serves it: its own keys, unprefixed (`meta(owner='ann')`, or a dotted path into a nested object, `meta(review.stage='done')`), plus `$updateID`, the transaction of the last change to the meta, and `$last_modified`, that transaction's time. While the meta was never written it is `{"$updateID":0}`; a config change or a node or edge write moves neither. The job's `config` (roles, `enabled`, `priority` and the middleware's settings) is not part of it and cannot be tested or read here; it stays behind the config routes, and selecting jobs by user, role or `enabled` is what the `user`, `role` and `enabled` parameters of [`GET|POST /lg/job/query`](#querying-many-jobs) are for. The tests are the usual ones, with the same operators, markers and lists; `$updateID` and `$last_modified` are the only `$` names. Quote a key that needs it, as anywhere.

```
meta(owner='ann')                             # does this job belong to ann? the header carries its meta
meta(stage='review', owner):n(type='host')->e()->n()
@meta(team='blue'):n(type='host')             # gate on the meta, no meta in the answer
```

The meta is one object in the header, `{"pos":9,"meta":{"$updateID":4,"$last_modified":"...","owner":"ann"}}`, never repeated per chain. With `stop` it is read as of that transaction like the chains. It is not available in a streaming query (`start`): that reads a window of changes, and the meta is not one. A flow query is a chain only (`meta(...)` there is a parse error).

`$updateID` is the same number a write uses as its precondition. The meta in the header can be changed and posted back whole as the body of `POST /lg/manage/job/{job}/meta` (or as `meta` in a job post), and the write applies only if the meta is still as you read it ([Conditional updates](GRAPH.md#conditional-updates)), so a client can read, change and write the meta without a lock.

## Querying many jobs

`GET|POST /lg/job/query` runs one ad hoc query over every job the list would show: the same `user`, `role`, `enabled`, `created_*` and `modified_*` selection as `GET /lg/job`, in ID order. Each job is searched on its own, so a chain never spans jobs. The answer is a header, then a marker and the chains for each job that has a match: `[{"jobs":40,"more":true,"cursor":"<job id>"}, {"job":"<id>","pos":9}, [chain], [chain], {"job":"<id>","pos":3}, [chain], ...]`. `jobs` is how many jobs the page searched, and a job with no match leaves no marker. A marker's `pos` is the one a query of that job alone returns, so it works as `if_pos`.

- `limit` (default 1000) caps the chains of the whole answer, not each job's. The request has one work budget and one deadline, not one per job.
- A page ends before a job whose matches would not fit in what is left of `limit`, and when the budget or deadline runs out after at least one job was searched. The header says `more` and `cursor` is the last job searched: send it back as `cursor` to continue. A job is never split across pages, so a page stopped by `limit` alone can be followed by an empty one.
- The first job of a page is never held back. If it alone has more matches than `limit` its chains are cut and its marker says `"more":true`; read that job with `GET /lg/job/{job}/query`, which streams every match.
- A job deleted or no longer openable mid-request is skipped. Any other failure fails the request: a query that does not parse is a 400, and a query that alone exceeds the budget is a 422 `LIMIT`.
- Selection uses the job index (time windows, and the caller's access when `user` is given); each candidate is still opened to confirm. There is no streaming (`start`) or `stop` mode, and the answer is one JSON document, not a record per line.
- A [`meta()` gate](#the-meta-gate-meta) selects by job meta: each job's gate is tested before its chain, and a job whose gate holds gets a marker `{"job","pos","meta":{...}}` (no `meta` for `@meta`) even when it has no chain. `meta(tests)` alone lists the jobs that match, one marker each, with no chains; each such job counts one toward `limit`. The gate reads each candidate job, so on a large collection narrow it first with `user`, `role` and the time windows.

## How it runs

Every search runs against one snapshot: the latest state, or, with `stop`, the state as of a transaction (inclusive), and the chains it returns show their nodes and edges in that state (a stream's, each in the state at the end of the transaction it was read in). An ad hoc
search picks one **root element**, finds its candidates (the **seed**), and extends each candidate outward along edges,
to the right of the root first and then to the left. Streaming (`start`) uses the same matcher with a different seed.
A query that can never match compiles but finds nothing.

### Choosing the seed

Each element is ranked by what it lets the matcher read, and the best-ranked one is the root; the ranking is fixed
when the query compiles, from its text and the job's key schema, never from the data.

| Rank | Element has | Reads |
|---|---|---|
| 1 | `$ID =` | those ids, no index |
| 2 | `=` on every key field | an exact lookup in `node_idx` or `edge_idx` for each combination of the listed values |
| 3 | `=` on the leading key fields only | a prefix seek on `node_idx` or `edge_idx`, so the cost is the entities under the prefix |
| 4 | nothing indexed | every node, or every edge |

At the same rank a node beats an edge (except for `$ID =`, where the edge does), then the element with fewer seed combinations
wins, then the earlier one. A list on several fields seeds the cross product, capped at about a million lookups; past the cap the later fields are filtered instead of
seeded. There is no index over property values (see [GRAPH.md](GRAPH.md#value-ordering) for why), so a test on a plain
property only ever filters what the seed returned. A `=` or `!=` test on a key field, which is filtering too when it is not the seed, compares string ids: key fields are
stored interned (numbers in canonical spelling), so each literal is looked up once when the query opens and an entity's
value is never read back as text. A property name is looked up once when the query opens (read-only: nothing
is stored), and a name the job has never stored cannot hold for any entity, so a query with such a test is answered empty
before any entity is read. A stream looks names up afresh each time it opens, so a name first stored by a later transaction is found then.

A lower bound on `$updateID` or `$last_modified` is another way to seed: the log is the index of change. `$updateID >= X`
holds exactly when a record of transaction `X` or later (up to the query's as-of) touched the entity, and `$last_modified > T` can only hold for entities touched at or
after the first transaction stamped later than `T`. Stamps need not rise with transaction id, so the txnlog is read in order for
that transaction rather than searched; it costs the number of transactions, a few hundred nanoseconds each. Only `>`, `>=` and `=`
bound the range; `<` and `<=` stay filters.

This seed is chosen when the query opens, because its cost depends on the data:
it replaces a prefix or full scan (never an id or full-key seed) when the range is under a third of the entities that scan would
read. Reading a log record costs about 1.6 times visiting an entity, so the break-even is near half for a full scan and
a little more for a prefix scan; a third leaves room for the estimate being rough. On a graph of 200,000 nodes
(`make release`), a range of about a thousand records answered in a few ms against about 200 ms for the scan, and a range of about 60,000 in about 100 ms. The
element carrying the bound becomes the root, whichever element the ranking above would have picked.

Whatever the seed, every candidate still passes all of its element's tests and every other element's tests as the walk
reaches it, so the answer does not depend on the seed. Only the order of matches can: ad hoc results are in seed order,
which is not promised.

### Testing and extending

Tests on an element run cheapest first (`ANY`, existence, type, equality, ordering, regex last) and stop at the first that fails.
When the walk steps from a node along an edge element, it reads only the edges whose first key field equals the element's `=`
literals if it has them (the adjacency seek, [GRAPH.md](GRAPH.md#adjacency); up to 16 values that exist in the job, else it filters),
and every edge of the node if it has not. This is why the first edge key field is worth choosing carefully.

The work budget counts each entity examined, so a seed that reads fewer entities also spends less of it. Reading the log
range for a stamp seed is not charged, which the one-third limit bounds. A stream's reading of the log, to find what
each transaction touched, is charged a step per record, so a long window of transactions that touch nothing the query
tests still meets the budget and the deadline.

### Streaming

A streaming search is not seeded by the query's tests at all. Its candidates are everything the transactions
`[from, to)` touched (read from the log range they cover, O(records in the range)), scanned as of `to` at every element position that can hold them.
Only a change to a property some test of the query names can change whether a match holds, so a record of any other property
(a value or its deletion) touches nothing and its owner is not even looked up: a flow is not slowed by writes to properties it
never tests, such as another adapter's. Creating or deleting a node or edge always counts. A test on `$updateID` or
`$last_modified` anywhere in the query turns this off, since every change moves them. Each match found is kept, as the
search finds it (nothing is gathered or sorted first, so the answer streams as it goes), when it did not hold at `from`, or
when a change-aware (`=*`) test resolves to a different value at `to` than at `from`. A match containing several touched
entities is found once from each, and kept only from the first element position that holds one, so it is decided on
once. A chain that leaves out what tells two matches apart (an edge between two
nodes) is still two matches; the answer remembers the kept ids it returned in a transaction and returns such a chain once. Both are positions between transactions, so a transaction is never half seen. So its cost follows the amount of change, not the size of the graph, and
the answer is the difference between two ad hoc searches, which `tests/core/stream.c` checks against random mutation
histories. `$updateID =*` and `$last_modified =*` are change-aware like any other property: they hold when the entity was touched
in any way in the range. A literal test on those fields is an ordinary filter evaluated as of `to`.

## Source and tests

[`core/lgql.h`](../core/lgql.h) (grammar and API), [`lgql.c`](../core/lgql.c) (parser),
[`lgql_match.c`](../core/lgql_match.c) (matcher); tests in [`tests/core/lgql.c`](../tests/core/lgql.c) (parse errors
with offsets, every limit, snapshots, deletes, the budget, streaming, and a malformed-input fuzz) and
`tests/core/stream.c` (streaming against random mutation histories).

## Why LGQL, and what we might borrow

lg has its own small query language. This section records why, what other graph query languages offer, and what is worth borrowing later. The comparisons below describe those languages in general terms and are not a survey of any particular product.

### What LGQL is for

LGQL does two jobs: it finds matches in a job's graph, and it is a *standing* query. Flows and watchers run it incrementally, so every new match becomes a task or a delta entry. Everything in the language follows from the second job:

- A query is a chain of node and edge elements. Each element has tests, and all tests on an element are ANDed.
- Every test looks at one entity (its keys, its properties, its lazy counts). So when an entity changes, lg re-matches that entity and its neighbors and does not recompute the whole answer.
- There is no aggregation, ordering, `OPTIONAL` matching or join across jobs (`GET /lg/job/query` runs one query over many jobs, each searched on its own). A change can therefore never alter an answer that was already emitted, and the answer is a stream of chains rather than a table.
- The parser and matcher are a small amount of C inside `liblg`, with no planner and no runtime dependencies, which keeps the core small and testable on its own ([INTERNALS.md](INTERNALS.md)).

### Alternatives

**Cypher / openCypher / GQL (ISO 39075).** The closest fit in shape: `(a)-[e]->(b)` patterns with a `WHERE` clause, real `AND`/`OR`/`NOT`, `IN`, and list predicates (`ANY`, `ALL`, `NONE`). Adopting it whole would bring aggregation, `OPTIONAL MATCH`, `WITH`, sorting, expressions and a planner. That is a large dependency for an embeddable core, and several of those features make a result depend on other results, which breaks the per-entity incremental model. Products that offer continuous queries over a Cypher dialect either restrict the language or recompute.

**Gremlin.** An imperative traversal language. It describes a walk, not a pattern, so it is hard to evaluate incrementally and hard to index. Poor fit.

**SPARQL / Datalog-style languages.** Declarative and incremental-friendly (Datalog especially), but built around triples or relations rather than property graphs with job-defined key schemas. Mapping lg's model onto them costs more than it gives.

**SQL over tables.** Possible for a fixed export, but the graph's chain structure and the standing-query behavior do not map cleanly.

### Why not just adopt one

1. Streaming needs the restrictions above. A language that allows aggregation or ordering cannot re-match one touched entity.
2. lg ships as a small C library and a single server. A full query engine is out of scale.
3. Nodes and edges have job-defined key fields, not labels, and values are jsb. A borrowed language would need translating anyway.
4. Queries are written by hand, often as a short string in a flow definition or a URL parameter, so the language is built to be compact and pleasant to write: the arrow chain reads like the graph it matches, a typical query is one line, and the syntax avoids characters that need escaping in a URL. The established languages are designed for longer, multi-clause statements and are wordier for this use.
5. lg is for automation, not for people to write ad hoc analytics in. The expected users are adapters and flows, whose queries are short.

### What we borrow, and what we might

- **Already borrowed in spirit:** the chain-with-arrows pattern shape, which reads like Cypher.
- **A job-level gate.** `meta(tests):chain` tests the job's own `meta` before the chain runs and returns it with the answer, which is how Cypher would say a `MATCH` on the graph's properties; lg has one graph per job, so it is a prefix and not a pattern element ([above](#the-meta-gate-meta)).
- **Property-set markers** (`?`, `!`, `@`; see [Set markers](#set-markers-testing-array-members)) are a compact form of the any/none list predicates and set comparison; all-of is several `?` tests. We use prefix markers rather than a general expression so a test stays one entity-local check.
- **Possible later:**
  - A Cypher-subset front end that compiles to the same matcher, if people want to bring existing queries. Only the conjunctive, non-aggregating subset would be accepted.
  - General `OR`/`NOT` between tests on one element, if real flows need it. This is the one extension that keeps the streaming property (the tests are still per-entity), so it is the likeliest.
  - GQL vocabulary in the docs, so the markers read as familiar.
- **Not planned:** aggregation, ordering, `OPTIONAL` matching and joins across jobs. Do these client-side on query results (for example with networkx).
