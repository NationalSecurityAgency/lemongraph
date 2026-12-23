// Adjustable side panes of the inspect view. The widths are kept in localStorage (the page works without it) and applied as
// CSS variables on the layout; a splitter between a pane and the graph is dragged, moved with the arrow keys, stepped by the
// arrow buttons beside it (a big step each, as Shift and an arrow key), or reset with a double click.

const KEY = 'lg-ui-panes';
export const PANE_DEFAULT = { left: 280, right: 340 };
export const PANE_MIN = 160;
export const STAGE_MIN = 200;
const STEP = 16;

// The widest a pane may be, given the other pane and the width of the whole layout (both splitters included).
export function paneMax(total, other, splitters = 10) { return Math.max(PANE_MIN, total - other - splitters - STAGE_MIN); }

export function clampPane(w, other, total) {
  if (Number.isNaN(w)) return PANE_MIN;
  return Math.round(Math.min(Math.max(w, PANE_MIN), paneMax(total, other)));
}

export function loadPanes(storage) {
  try {
    const v = JSON.parse(storage && storage.getItem(KEY));
    const ok = (n) => Number.isFinite(n) && n >= PANE_MIN && n <= 4000;
    return { left: ok(v.left) ? v.left : PANE_DEFAULT.left, right: ok(v.right) ? v.right : PANE_DEFAULT.right };
  } catch (e) { return { ...PANE_DEFAULT }; }
}

export function savePanes(storage, panes) {
  try {
    if (!storage) return false;
    if (panes.left === PANE_DEFAULT.left && panes.right === PANE_DEFAULT.right) storage.removeItem(KEY);
    else storage.setItem(KEY, JSON.stringify({ left: panes.left, right: panes.right }));
    return true;
  } catch (e) { return false; }
}

// The key's effect on a pane width: `dir` is the pane's growth direction for ArrowRight (+1 for the left pane, -1 for the right).
export function keyWidth(key, w, dir, shift) {
  const step = shift ? STEP * 4 : STEP;
  if (key === 'ArrowRight') return w + dir * step;
  if (key === 'ArrowLeft') return w - dir * step;
  if (key === 'Home') return PANE_MIN;
  if (key === 'End') return Infinity;
  return null;
}

export function wirePanes(layout, storage) {
  const panes = loadPanes(storage);
  const sides = {
    left: { el: layout.querySelector('.panel.left'), bar: layout.querySelector('.splitter.left'), dir: 1 },
    right: { el: layout.querySelector('.panel.right'), bar: layout.querySelector('.splitter.right'), dir: -1 },
  };
  const other = (side) => (side === 'left' ? 'right' : 'left');
  const total = () => layout.getBoundingClientRect().width;

  function apply(side) {
    const w = clampPane(panes[side], panes[other(side)], total());
    layout.style.setProperty('--' + side + '-w', w + 'px');
    const bar = sides[side].bar;
    bar.setAttribute('aria-valuenow', String(w));
    bar.setAttribute('aria-valuemin', String(PANE_MIN));
    bar.setAttribute('aria-valuemax', String(paneMax(total(), panes[other(side)])));
  }
  function set(side, w, save = true) {
    panes[side] = clampPane(w, panes[other(side)], total());
    apply(side);
    if (save) savePanes(storage, panes);
  }

  for (const side of ['left', 'right']) {
    const { bar, dir } = sides[side];
    let drag = null;
    bar.addEventListener('pointerdown', (e) => {
      if (e.button !== 0) return;
      drag = { x: e.clientX, w: sides[side].el.getBoundingClientRect().width };
      bar.setPointerCapture(e.pointerId);
      bar.classList.add('dragging');
      e.preventDefault();
    });
    bar.addEventListener('pointermove', (e) => { if (drag) set(side, drag.w + dir * (e.clientX - drag.x), false); });
    const end = () => {
      if (!drag) return;
      drag = null;
      bar.classList.remove('dragging');
      savePanes(storage, panes);
    };
    bar.addEventListener('pointerup', end);
    bar.addEventListener('pointercancel', end);
    bar.addEventListener('dblclick', () => set(side, PANE_DEFAULT[side]));
    for (const b of bar.parentElement.querySelectorAll('.nudge button')) {
      b.addEventListener('click', () => set(side, keyWidth(b.dataset.key, panes[side], dir, true)));
    }
    bar.addEventListener('keydown', (e) => {
      const w = keyWidth(e.key, panes[side], dir, e.shiftKey);
      if (w === null) return;
      e.preventDefault();
      set(side, w);
    });
    apply(side);
  }
  window.addEventListener('resize', () => { apply('left'); apply('right'); });
}
