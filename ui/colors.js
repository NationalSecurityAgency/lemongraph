// Stable colors per entity type. The same type gets the same hue in every session; light and dark themes
// differ only in saturation and lightness so that both keep enough contrast against their background.
//
// A color is used for graph marks (WCAG 1.4.11 asks 3:1) and for text, such as an adapter's name in the record view
// (1.4.3 asks 4.5:1), so every hue gets the lightness that gives it 4.5:1 against the theme's panel color, the background
// nearest to it in lightness. The lightness starts from the theme's base and moves away from the background only as far
// as that takes, so a hue that passes keeps the base.

export function hashString(s) {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

export function typeHue(type) {
  return (hashString(String(type)) * 137.508 % 360 + 360) % 360;
}

// --panel in style.css for each theme, as [r, g, b]; small.test.mjs checks they match
export const PANEL = Object.freeze({ light: Object.freeze([0xf5, 0xf6, 0xf8]), dark: Object.freeze([0x1b, 0x1c, 0x1f]) });
export const MIN_CONTRAST = 4.5;
const TONE = Object.freeze({ light: Object.freeze({ s: 68, l: 40, step: -1 }), dark: Object.freeze({ s: 72, l: 64, step: 1 }) });

// sRGB [r, g, b] (0-255) of hsl(h, s%, l%)
export function hslToRgb(h, s, l) {
  s /= 100; l /= 100;
  const k = (n) => (n + h / 30) % 12, a = s * Math.min(l, 1 - l);
  return [0, 8, 4].map((n) => Math.round(255 * (l - a * Math.max(-1, Math.min(k(n) - 3, 9 - k(n), 1)))));
}

// WCAG contrast ratio of two sRGB colors
export function contrast(x, y) {
  const lum = (c) => {
    const [r, g, b] = c.map((v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; });
    return 0.2126 * r + 0.7152 * g + 0.0722 * b;
  };
  const a = lum(x), b = lum(y);
  return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
}

// the lightness of every whole hue, per theme, worked out once
const LIGHTNESS = Object.freeze(Object.fromEntries(Object.entries(TONE).map(([theme, t]) => [theme, Object.freeze(Array.from({ length: 360 }, (_, h) => {
  let l = t.l;
  while (l > 0 && l < 100 && contrast(hslToRgb(h, t.s, l), PANEL[theme]) < MIN_CONTRAST) l += t.step;
  return l;
}))])));

// the color of a whole hue (0-359) in a theme
export const hueColor = (h, theme) => {
  const t = theme === 'dark' ? 'dark' : 'light';
  return 'hsl(' + h + ',' + TONE[t].s + '%,' + LIGHTNESS[t][h] + '%)';
};

export function typeColor(type, theme) {
  return hueColor(Math.round(typeHue(type)) % 360, theme);
}

// Hues that stay put. A group keeps the hue it was first given, so stepping through a job's history, where groups come
// and go, never recolors one that stays (the inspector keeps one set per open job and grouping field, in memory). A new group starts from its hash hue and is nudged away only from hues already
// given out, the minimum gap shrinking as the number of groups grows; groups first seen together are taken in sorted
// order, so a set seen all at once gets the same hues whatever order it came in. Hues are whole degrees, so "is this
// hue clear" looks only at the degrees within the gap and the cost per group does not grow with the group count.
export class StickyHues {
  constructor() { this.hues = new Map(); }

  // Gives a hue to every group that has none yet; true when there was one.
  add(groups) {
    const fresh = [...new Set(groups)].filter((g) => !this.hues.has(g)).sort();
    if (!fresh.length) return false;
    const taken = new Uint8Array(360);
    let distinct = 0;
    for (const h of this.hues.values()) if (!taken[h]) { taken[h] = 1; distinct++; }
    const gap = Math.min(40, 300 / (this.hues.size + fresh.length + 1));
    const clear = (c) => {
      for (let d = 0; d < gap; d++) if (taken[(c + d) % 360] || taken[(c - d + 360) % 360]) return false;
      return true;
    };
    // circular distance from c to the nearest taken hue; callers ensure at least one hue is taken
    const nearest = (c) => {
      for (let d = 0; d < 180; d++) if (taken[(c + d) % 360] || taken[(c - d + 360) % 360]) return d;
      return 180;
    };
    for (const g of fresh) {
      const h0 = Math.round(typeHue(g)) % 360;
      let h = h0, tries = 0;
      while (tries < 12 && !clear(h)) h = (h0 + 29 * ++tries) % 360;
      if (!clear(h)) {
        // no hue is clear of the gap: take the one farthest from every used hue (any, when every degree is used)
        let best = -1;
        if (distinct === 360) h = h0;
        else for (let d = 0; d < 360; d++) {
          const c = (h0 + d) % 360, m = nearest(c);
          if (m > best) { best = m; h = c; }
        }
      }
      if (!taken[h]) { taken[h] = 1; distinct++; }
      this.hues.set(g, h);
    }
    return true;
  }

  // group -> CSS color for the given groups, in sorted order (each must have been added)
  colors(groups, theme) {
    const out = new Map();
    for (const g of [...groups].sort()) out.set(g, hueColor(this.hues.get(g), theme));
    return out;
  }

  toJSON() { return Object.fromEntries(this.hues); }
}

// Colors for one set of groups on its own: the hues StickyHues gives them all seen at once.
export function assignColors(types, theme) {
  const list = [...types], s = new StickyHues();
  s.add(list);
  return s.colors(new Set(list), theme);
}
