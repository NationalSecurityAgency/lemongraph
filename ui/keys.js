// The inspect view's keyboard shortcuts: the list the Keys panel shows, the page-wide history keys, and the switch that turns
// those off. DOM-free apart from reading an event's target, so the node tests cover it.
//
// `[` and `]` step the time control from anywhere on the page, `{` and `}` (Shift with the same keys) ten at a time. A
// single-character shortcut that works page-wide must be one the user can turn off (WCAG 2.1.4), hence the switch; the
// other shortcuts work only while their control has focus. Keys are matched by the character typed, not the key's place,
// so a layout that types brackets with AltGr works too.

import { BIG_STEP } from './timebar.js';

// What the Keys panel lists: [keys, what they do, where they work].
export const SHORTCUTS = Object.freeze([
  ['[  ]', 'One transaction back or forward', 'anywhere, unless turned off'],
  ['{  }', BIG_STEP + ' transactions back or forward (Shift with [ ])', 'anywhere, unless turned off'],
  ['←  →', 'One transaction back or forward (' + BIG_STEP + ' with Shift)', 'the time slider'],
  ['Arrow keys', 'Pan', 'the graph'],
  ['+  −', 'Zoom in or out', 'the graph'],
  ['F', 'Fit the graph again', 'the graph'],
  ['Escape', 'Clear the selection', 'the graph'],
  ['Ctrl+Enter', 'Run the query', 'the query box'],
]);

const STEPS = Object.freeze({ '[': -1, ']': 1, '{': -BIG_STEP, '}': BIG_STEP });

// Whether keys typed at `el` belong to it: text entry, a select, anything editable.
export function editable(el) {
  if (!el || !el.tagName) return false;
  const tag = el.tagName.toLowerCase();
  if (tag === 'textarea' || tag === 'select' || el.isContentEditable) return true;
  if (tag !== 'input') return false;
  return !['checkbox', 'radio', 'button', 'submit', 'reset', 'range', 'color', 'file', 'image'].includes((el.type || 'text').toLowerCase());
}

// The history step a key event asks for (-10, -1, 1 or 10), or 0 when it is not a history key or belongs to something else:
// a field being typed into, or a combination with Ctrl, Cmd or Alt (AltGr, which some systems report as Ctrl+Alt, still counts).
export function historyStep(ev) {
  const by = STEPS[ev.key];
  if (!by || ev.defaultPrevented) return 0;
  const altGr = ev.ctrlKey && ev.altKey;
  if (ev.metaKey || (!altGr && (ev.ctrlKey || ev.altKey))) return 0;
  return editable(ev.target) ? 0 : by;
}

const KEY = 'lg-ui-history-keys';

// Whether the page-wide history keys are on (the default). Storage may be blocked; the switch then lasts for the page only.
export function loadHistoryKeys(storage) {
  try { return !(storage && storage.getItem(KEY) === 'off'); } catch (e) { return true; }
}

export function saveHistoryKeys(storage, on) {
  try {
    if (!storage) return false;
    if (on) storage.removeItem(KEY); else storage.setItem(KEY, 'off');
    return true;
  } catch (e) { return false; }
}
