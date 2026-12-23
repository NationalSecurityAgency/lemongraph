/* Force layout in a Web Worker so the page stays responsive while a large graph settles. A classic worker script
 * (not a module) because module workers and import maps in workers arrive later than the browsers we target, and
 * importScripts works everywhere. The physics is force.js.
 *
 * Messages in:  {type:'set', seq, ids:[...], links:[s0,t0,s1,t1,...]}  replace the graph; nodes already present keep
 *                                                                      their positions (indices refer to ids)
 *               {type:'drag', id, x, y} / {type:'release', id}         pin / unpin one node
 *               {type:'reheat', alpha}                                 wake the layout
 * Messages out: {type:'tick', seq, pos:Float32Array(2n), alpha, settled} positions in the order of `ids`
 *               {type:'error', message}
 */
importScripts('force.js');

(function () {
  var sim = null, ids = [], byId = new Map(), seq = 0, timer = null, dragging = 0, warmUntil = 0;
  var TICK_HZ = 60, TICK_MS = 1000 / TICK_HZ; // ticks run at a fixed rate, d3's own, so motion looks the same on a graph of 100 nodes and of 5,000; a graph too big for the rate simply runs as fast as it can
  var FRAME_MS = 14; // most one loop spends ticking before it posts
  var MAX_BEHIND = 4; // ticks owed beyond this many are dropped rather than caught up
  var last = 0; // when the tick clock was last advanced
  var WARM_HEAT = 0.1, WARM_MS = 2500; // after growth or a release the layout is held warm for a stretch of wall time, because the layout cools in a few hundred ticks and would otherwise stop at once after a change
  var DRAG_HEAT = 0.3; // alphaTarget while a node is held: hot enough that neighbors follow briskly; the kernel's spin removal keeps the charge force from turning the graph about a pinned hub
  var GRAB_HEAT = 0.6; // alpha at the moment a node is grabbed: alpha only eases toward its target, so from a settled layout the neighbors would take a second to start following; this starts them at once and it falls to DRAG_HEAT

  function schedule() {
    if (timer === null) timer = setTimeout(loop, 0);
  }

  function post(settled) {
    var n = ids.length, pos = new Float32Array(2 * n);
    if (sim) for (var i = 0; i < n; i++) { pos[2 * i] = sim.x[i]; pos[2 * i + 1] = sim.y[i]; }
    self.postMessage({ type: 'tick', seq: seq, pos: pos, alpha: sim ? sim.alpha : 0, settled: settled }, [pos.buffer]);
  }

  function loop() {
    timer = null;
    if (!sim) return;
    var t0 = Date.now();
    if (t0 - last > MAX_BEHIND * TICK_MS) last = t0 - TICK_MS; // idle, or too slow to keep up: start afresh with one tick due
    var due = Math.floor((t0 - last) / TICK_MS), done = 0;
    do { sim.tick(); done++; } while (done < due && Date.now() - t0 < FRAME_MS && sim.alpha > sim.alphaMin);
    last += done * TICK_MS;
    if (warmUntil) {
      // the target eases down to zero over the warm period, so the motion fades out instead of stopping at a step
      var left = (warmUntil - Date.now()) / WARM_MS;
      if (left <= 0) warmUntil = 0;
      if (!dragging) sim.alphaTarget = left > 0 ? WARM_HEAT * left * left : 0;
    }
    var active = sim.alpha > sim.alphaMin || dragging > 0 || warmUntil > 0;
    post(!active);
    if (active) timer = setTimeout(loop, Math.max(0, last + TICK_MS - Date.now()));
  }

  function build(msg) {
    var nid = msg.ids, ln = msg.links, n = nid.length, m = ln.length >> 1, i;
    if (ln.length !== 2 * m) throw new Error('links must be pairs of node indices');
    // typed arrays do not throw on a bad index, so check them here
    for (i = 0; i < ln.length; i++) if (!(ln[i] >= 0 && ln[i] < n && ln[i] % 1 === 0)) throw new Error('link endpoint ' + ln[i] + ' is not a node index');

    var old = byId, oldSim = sim, prev = new Int32Array(n);
    var x = new Float64Array(n), y = new Float64Array(n), vx = new Float64Array(n), vy = new Float64Array(n);
    var fx = new Float64Array(n).fill(NaN), fy = new Float64Array(n).fill(NaN);
    var fresh = new Map(), anchor = new Int32Array(n).fill(-1), grew = old.size !== n;
    for (i = 0; i < n; i++) { var p = old.get(nid[i]); prev[i] = p === undefined ? -1 : p; if (p === undefined) grew = true; }
    // a new node starts next to an already placed neighbor, so growth looks like growth rather than a reshuffle
    for (i = 0; i < ln.length; i += 2) {
      var a = ln[i], b = ln[i + 1];
      if (prev[b] >= 0 && anchor[a] < 0 && prev[a] < 0) anchor[a] = b;
      if (prev[a] >= 0 && anchor[b] < 0 && prev[b] < 0) anchor[b] = a;
    }
    dragging = 0;
    for (i = 0; i < n; i++) {
      var q = prev[i];
      if (q >= 0) {
        x[i] = oldSim.x[q]; y[i] = oldSim.y[q]; vx[i] = oldSim.vx[q]; vy[i] = oldSim.vy[q];
        fx[i] = oldSim.fx[q]; fy[i] = oldSim.fy[q];
        if (fx[i] === fx[i]) dragging++;
      } else if (anchor[i] >= 0) {
        x[i] = oldSim.x[prev[anchor[i]]] + (Math.random() - 0.5) * 20;
        y[i] = oldSim.y[prev[anchor[i]]] + (Math.random() - 0.5) * 20;
      } else {
        var r = 10 * Math.sqrt(0.5 + i), th = i * 2.399963229728653;
        x[i] = r * Math.cos(th);
        y[i] = r * Math.sin(th);
      }
      fresh.set(nid[i], i);
    }
    ids = nid;
    byId = fresh;
    var big = n > 20000;
    sim = new LgForce.Sim(n, Int32Array.from(ln), {
      x: x, y: y, vx: vx, vy: vy, fx: fx, fy: fy,
      charge: n > 3000 ? -18 : -40, distanceMax: 600, theta: 0.9,
      linkDistance: 30, linkStrength: 0.5, gravity: 0.02,
      alphaDecay: big ? 0.06 : 0.0228, velocityDecay: 0.4, // 0.0228 is d3's default: about 300 ticks, 5 s at the tick rate
      alpha: old.size ? (grew ? 0.4 : 0.05) : 1
    });
    warmUntil = old.size && grew ? Date.now() + WARM_MS : 0;
    if (warmUntil) sim.alphaTarget = WARM_HEAT;
  }

  self.onmessage = function (ev) {
    var m = ev.data;
    try {
      if (m.type === 'set') {
        seq = m.seq;
        build(m);
        post(false);
        schedule();
      } else if (m.type === 'drag') {
        var i = byId.get(m.id);
        if (i !== undefined) {
          if (sim.fx[i] !== sim.fx[i]) { dragging++; if (sim.alpha < GRAB_HEAT) sim.alpha = GRAB_HEAT; }
          sim.fx[i] = m.x; sim.fy[i] = m.y;
          sim.alphaTarget = DRAG_HEAT;
          schedule();
        }
      } else if (m.type === 'release') {
        var j = byId.get(m.id);
        if (j !== undefined && sim.fx[j] === sim.fx[j]) {
          dragging = Math.max(0, dragging - 1);
          sim.fx[j] = NaN; sim.fy[j] = NaN;
          if (!dragging) { sim.alphaTarget = WARM_HEAT; warmUntil = Date.now() + WARM_MS; }
          schedule();
        }
      } else if (m.type === 'reheat') {
        if (sim) { sim.alpha = m.alpha || 0.5; schedule(); }
      }
    } catch (e) {
      self.postMessage({ type: 'error', message: String(e && e.message || e) });
    }
  };
})();
