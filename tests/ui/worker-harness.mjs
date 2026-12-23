import fs from 'node:fs';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../../', import.meta.url));

// Run the classic worker script in a sandbox with a fake `self` and an importScripts that loads the scripts beside it.
export function boot() {
  const out = [];
  const sandbox = {
    postMessage: (m) => out.push(m), setTimeout, clearTimeout, setInterval, clearInterval, performance, Date, Math, Map, Float32Array, Float64Array, Int32Array, Array, String, Error, NaN, Infinity,
    importScripts: (...names) => {
      for (const n of names) vm.runInContext(fs.readFileSync(root + 'ui/' + n, 'utf8'), sandbox, { filename: n });
    },
  };
  sandbox.self = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(fs.readFileSync(root + 'ui/layout-worker.js', 'utf8'), sandbox, { filename: 'layout-worker.js' });
  return { self: sandbox, out };
}

export const until = async (f, ms) => { const t = Date.now(); while (!f()) { if (Date.now() - t > (ms || 15000)) throw new Error('timeout'); await new Promise((r) => setTimeout(r, 5)); } };
