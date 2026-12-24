// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The current in the hero (DESIGN.md, "Picture"): a river on a nautical chart, its depth in
// steps of blue drawn as SVG on the server from riverPath(), and its soundings drawn on a canvas
// in the log's own material, offsets and dots, flowing down into the log window under the hero.
// "Deras" is Indonesian for a swift current. Nothing is loaded: the field is computed. It runs
// at ten steps a second, pauses when it is off screen, when the tab is hidden or when the
// visitor presses Pause, and draws one still frame with reduced motion.

/** Glyphs from faint to bright. Digits are offsets; the dots are the water between them. */
const GLYPHS = ['·', '·', ':', ':', '1', '7', '4', '0', '8'];
/** Soundings are printed in the water's own blues, from the faintest to the ink. */
const TINTS = ['#7fb2d6', '#5f97c2', '#3f78a6', '#2a5d88', '#1a4469', '#0d2236'];
const STEPS_PER_SECOND = 10;

/** The river's centre across the field, and its half width, at height `v` (0 top, 1 bottom). */
export function riverAt(v: number): { u: number; half: number } {
  return {
    u: 0.72 - 0.22 * v + 0.13 * Math.sin(v * 6.2 + 0.4),
    half: 0.09 + 0.1 * v,
  };
}

/**
 * The outline of the water at `depth` (1 is the bank, smaller is deeper), as an SVG path in a
 * 1000 by 1000 box: down the left bank, back up the right one.
 */
export function riverPath(depth: number, steps = 48): string {
  const left: string[] = [];
  const right: string[] = [];
  for (let i = 0; i <= steps; i += 1) {
    // Run a little past both edges, so the water leaves the picture at the top and the bottom.
    const v = -0.05 + (i / steps) * 1.1;
    const river = riverAt(Math.min(1, Math.max(0, v)));
    const y = (v * 1000).toFixed(1);
    left.push(`${((river.u - river.half * depth) * 1000).toFixed(1)} ${y}`);
    right.unshift(`${((river.u + river.half * depth) * 1000).toFixed(1)} ${y}`);
  }
  return `M${left.join(' L')} L${right.join(' L')} Z`;
}

/** One bank of the water at `depth`, as an open SVG path, for the contour lines. */
export function bankPath(depth: number, side: -1 | 1, steps = 48): string {
  const points: string[] = [];
  for (let i = 0; i <= steps; i += 1) {
    const v = -0.05 + (i / steps) * 1.1;
    const river = riverAt(Math.min(1, Math.max(0, v)));
    points.push(`${((river.u + side * river.half * depth) * 1000).toFixed(1)} ${(v * 1000).toFixed(1)}`);
  }
  return `M${points.join(' L')}`;
}

/** A repeatable hash of a grid point, between 0 and 1. */
function hash(x: number, y: number): number {
  let h = Math.imul(x, 374761393) ^ Math.imul(y, 668265263);
  h = Math.imul(h ^ (h >>> 13), 1274126177);
  return ((h ^ (h >>> 16)) >>> 0) / 4294967295;
}

/** Smooth value noise. */
function noise(x: number, y: number): number {
  const xi = Math.floor(x);
  const yi = Math.floor(y);
  const xf = x - xi;
  const yf = y - yi;
  const sx = xf * xf * (3 - 2 * xf);
  const sy = yf * yf * (3 - 2 * yf);
  const a = hash(xi, yi);
  const b = hash(xi + 1, yi);
  const c = hash(xi, yi + 1);
  const d = hash(xi + 1, yi + 1);
  return a + (b - a) * sx + (c - a) * sy + (a - b - c + d) * sx * sy;
}

/** The brightness of the field at (u, v) at time `t`, between 0 and 1. */
export function brightness(u: number, v: number, t: number, aspect: number): number {
  const river = riverAt(v);
  const across = (u - river.u) / river.half;
  const band = Math.exp(-across * across * 1.3);
  // Streaks run along the flow: noise stretched along the river that moves downstream.
  const flow = noise(across * 1.8, v * 9 - t * 0.7) * 0.6 + noise(across * 4.5 + 17, v * 22 - t * 1.6) * 0.4;
  // Most of the water is dots; only the fastest streaks, near the middle, surface as offsets.
  const water = band * (0.4 + 0.6 * flow * flow) + band ** 4 * flow * 0.35;
  // Outside the water there are no soundings: the land is the chart's buff.
  return Math.min(1, Math.abs(across) > 1 ? 0 : water);
}

class Current {
  private readonly ctx: CanvasRenderingContext2D;
  private readonly atlas = document.createElement('canvas');
  private readonly reduce = matchMedia('(prefers-reduced-motion: reduce)');
  private cell = 10;
  private columns = 0;
  private rows = 0;
  private scale = 1;
  private step = 0;
  private frame = 0;
  private last = 0;
  private visible = true;
  private paused = false;
  private readonly canvas: HTMLCanvasElement;

  constructor(canvas: HTMLCanvasElement) {
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d')!;
    new ResizeObserver(() => this.resize()).observe(canvas);
    new IntersectionObserver(([entry]) => {
      this.visible = entry.isIntersecting;
      this.schedule();
    }).observe(canvas);
    document.addEventListener('visibilitychange', () => this.schedule());
    this.reduce.addEventListener('change', () => this.schedule());
  }

  private resize() {
    const box = this.canvas.getBoundingClientRect();
    if (box.width === 0 || box.height === 0) return;
    this.scale = Math.min(2, window.devicePixelRatio || 1);
    this.cell = box.width < 560 ? 9 : 11;
    this.canvas.width = Math.round(box.width * this.scale);
    this.canvas.height = Math.round(box.height * this.scale);
    this.columns = Math.ceil(box.width / this.cell);
    this.rows = Math.ceil(box.height / this.cell);
    this.bake();
    this.draw();
    this.schedule();
  }

  /** Every glyph in every tint, drawn once, so a step only copies pixels. */
  private bake() {
    const size = this.cell * this.scale;
    this.atlas.width = size * GLYPHS.length;
    this.atlas.height = size * TINTS.length;
    const pen = this.atlas.getContext('2d')!;
    pen.font = `500 ${size + this.scale}px 'JetBrains Mono Variable', ui-monospace, monospace`;
    pen.textAlign = 'center';
    pen.textBaseline = 'middle';
    TINTS.forEach((tint, row) => {
      pen.fillStyle = tint;
      GLYPHS.forEach((glyph, column) => pen.fillText(glyph, column * size + size / 2, row * size + size / 2));
    });
  }

  private draw() {
    const size = this.cell * this.scale;
    const t = this.step / STEPS_PER_SECOND;
    const aspect = this.columns / Math.max(1, this.rows);
    this.ctx.clearRect(0, 0, this.canvas.width, this.canvas.height);
    for (let y = 0; y < this.rows; y += 1) {
      const v = (y + 0.5) / this.rows;
      for (let x = 0; x < this.columns; x += 1) {
        const light = brightness((x + 0.5) / this.columns, v, t, aspect);
        if (light < 0.09) continue;
        const glyph = Math.min(GLYPHS.length - 1, Math.floor(light * light * GLYPHS.length * 1.1));
        const tint = Math.min(TINTS.length - 1, Math.floor(Math.sqrt(light) * TINTS.length * 0.95));
        this.ctx.drawImage(this.atlas, glyph * size, tint * size, size, size, x * size, y * size, size, size);
      }
    }
  }

  private schedule() {
    const run = this.visible && !this.paused && !document.hidden && !this.reduce.matches && this.columns > 0;
    if (run && !this.frame) {
      this.frame = requestAnimationFrame((now) => this.tick(now));
    } else if (!run && this.frame) {
      cancelAnimationFrame(this.frame);
      this.frame = 0;
    }
  }

  /** Stops or starts the current; returns whether it now runs. */
  toggle(): boolean {
    this.paused = !this.paused;
    this.schedule();
    return !this.paused;
  }

  private tick(now: number) {
    this.frame = 0;
    if (now - this.last >= 1000 / STEPS_PER_SECOND) {
      this.last = now;
      this.step += 1;
      this.draw();
    }
    this.schedule();
  }
}

export function mountCurrent() {
  const canvas = document.querySelector<HTMLCanvasElement>('[data-current]');
  if (!canvas) return;
  // The font has to be ready before the glyphs are baked.
  void document.fonts.ready.then(() => {
    const current = new Current(canvas);
    // Anything that moves on its own for more than five seconds can be paused (WCAG 2.2.2).
    const button = document.querySelector<HTMLButtonElement>('[data-current-toggle]');
    if (!button || matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    button.hidden = false;
    button.addEventListener('click', () => {
      const running = current.toggle();
      button.textContent = running ? 'Pause the current' : 'Play the current';
      button.setAttribute('aria-pressed', String(!running));
    });
  });
}
