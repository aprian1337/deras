// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Draws the model in sim.ts as a river gauge (DESIGN.md, "Picture"). One E-mark on the yellow
// board is one record, numbered from the bottom. The water line is the head of the log: each
// record that lands raises it by one mark, and the board slides down so the surface stays in
// view. The stream reader marks the left of the board, the share group's workers hang tags on
// the right, and the live tail sits at the surface.
//
// The canvas is for sighted readers; the steps, the legend and the controls around it are HTML
// that says the same things, and nothing moves until the reader's settings allow it.

import { LogSim, STEP_MS, type LogRecord } from './sim.ts';

/** Height of one record's E-mark: five bands of a fifth each (bar, gap, bar, gap, bar). */
const ROW = 30;
/** Where the water line sits, as a share of the canvas height from the top. */
const SURFACE = 0.3;
/** How long a landed record's mark stays orange before the water dulls it. */
const FRESH_MS = 900;
/** Time constant of the water rising one mark, about 260ms to settle. */
const RISE_MS = 85;

/** The part of the picture each step of the caption is about. */
type Focus = 'head' | 'reader' | 'group' | 'dead';
const FOCUS: Focus[] = ['head', 'reader', 'group', 'group', 'dead'];

interface Palette {
  gauge: string;
  ink: string;
  water: string;
  deep: string;
  surface: string;
  foam: string;
  foam2: string;
  spark: string;
  mark: string;
}

const css = (name: string) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

function palette(): Palette {
  return {
    gauge: css('--gauge'),
    ink: css('--ink'),
    water: css('--water'),
    deep: css('--water-deep'),
    surface: css('--surface'),
    foam: css('--foam'),
    foam2: css('--foam-2'),
    spark: css('--spark'),
    mark: css('--water-mark'),
  };
}

const FIGURE = '700 28px "Barlow Condensed", "Arial Narrow", sans-serif';
const HEAD_FIGURE = '800 52px "Barlow Condensed", "Arial Narrow", sans-serif';
const LABEL = '600 13px Barlow, ui-sans-serif, system-ui, sans-serif';

export class Gauge {
  private sim: LogSim;
  private readonly g: CanvasRenderingContext2D;
  private readonly c = palette();
  private width = 0;
  private height = 0;
  private visualHead = 0;
  private playing = false;
  private visible = true;
  private frame = 0;
  private last = 0;
  private carry = 0;
  private lastText = 0;
  private wave = 0;
  private step = 0;
  private readonly reduceMotion = matchMedia('(prefers-reduced-motion: reduce)');

  constructor(
    private readonly root: HTMLElement,
    private readonly canvas: HTMLCanvasElement,
  ) {
    const context = canvas.getContext('2d');
    if (!context) throw new Error('canvas 2d is not available');
    this.g = context;
    this.sim = this.fresh(Number(root.dataset.seed ?? 7));
    new ResizeObserver(() => this.resize()).observe(canvas);
    new IntersectionObserver(([entry]) => {
      this.visible = entry.isIntersecting;
      this.schedule();
    }).observe(root);
    document.addEventListener('visibilitychange', () => this.schedule());
    this.wire();
    this.resize();
    this.showStep(0);
    this.setPlaying(!this.reduceMotion.matches);
    // The canvas draws text in the page's fonts; draw again once they have arrived.
    document.fonts?.ready.then(() => this.draw());
  }

  private fresh(seed: number): LogSim {
    const sim = new LogSim(seed);
    for (let t = 0; t < 4000; t += STEP_MS) sim.step();
    this.visualHead = sim.head;
    const label = this.root.querySelector('[data-seed-text]');
    if (label) label.textContent = `0x${seed.toString(16).padStart(4, '0')}`;
    return sim;
  }

  private wire() {
    const on = (selector: string, handler: () => void) =>
      this.root.querySelector(selector)?.addEventListener('click', handler);
    on('[data-action="play"]', () => this.setPlaying(!this.playing));
    on('[data-action="replay"]', () => this.reset(this.sim.seed));
    on('[data-action="seed"]', () => this.reset((Math.imul(this.sim.seed ^ 0x9e37, 0x85eb) + this.sim.head) & 0xffff));
    on('[data-action="back"]', () => this.showStep(this.step - 1));
    on('[data-action="next"]', () => this.showStep(this.step + 1));
    this.root.querySelectorAll<HTMLButtonElement>('[data-worker]').forEach((button) => {
      button.addEventListener('click', () => {
        this.sim.crash(Number(button.dataset.worker));
        this.text(true);
        if (!this.playing) this.draw();
      });
    });
  }

  private reset(seed: number) {
    this.sim = this.fresh(seed);
    this.draw();
    this.text(true);
  }

  private showStep(step: number) {
    const steps = [...this.root.querySelectorAll<HTMLElement>('[data-step-text]')];
    this.step = Math.max(0, Math.min(steps.length - 1, step));
    steps.forEach((item, i) => {
      item.hidden = i !== this.step;
    });
    this.root.dataset.step = String(this.step);
    const counter = this.root.querySelector('[data-step-count]');
    if (counter) counter.textContent = `${this.step + 1} / ${steps.length}`;
    const back = this.root.querySelector<HTMLButtonElement>('[data-action="back"]');
    const next = this.root.querySelector<HTMLButtonElement>('[data-action="next"]');
    if (back) back.disabled = this.step === 0;
    if (next) next.disabled = this.step === steps.length - 1;
    this.draw();
  }

  private setPlaying(on: boolean) {
    this.playing = on;
    const play = this.root.querySelector<HTMLButtonElement>('[data-action="play"]');
    if (play) play.textContent = on ? 'Pause' : 'Play';
    this.root.dataset.playing = String(on);
    this.schedule();
    this.draw();
    this.text(true);
  }

  private schedule() {
    const run = this.playing && this.visible && document.visibilityState === 'visible';
    if (run && this.frame === 0) {
      this.last = performance.now();
      this.frame = requestAnimationFrame((now) => this.tick(now));
    } else if (!run && this.frame !== 0) {
      cancelAnimationFrame(this.frame);
      this.frame = 0;
    }
  }

  private tick(now: number) {
    const elapsed = Math.min(now - this.last, 250);
    this.last = now;
    this.carry += elapsed;
    while (this.carry >= STEP_MS) {
      this.carry -= STEP_MS;
      this.sim.step();
    }
    this.visualHead += (this.sim.head - this.visualHead) * (1 - Math.exp(-elapsed / RISE_MS));
    if (Math.abs(this.sim.head - this.visualHead) < 0.002) this.visualHead = this.sim.head;
    this.wave += elapsed;
    this.draw();
    if (now - this.lastText > 200) {
      this.text(false);
      this.lastText = now;
    }
    this.frame = requestAnimationFrame((t) => this.tick(t));
  }

  private resize() {
    const rect = this.canvas.getBoundingClientRect();
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    this.width = rect.width;
    this.height = rect.height;
    this.canvas.width = Math.round(rect.width * dpr);
    this.canvas.height = Math.round(rect.height * dpr);
    this.g.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.draw();
  }

  // Layout: a lane for the reader on the left, the board, and a lane for the workers.
  private get boardX() {
    return Math.round(Math.max(92, this.width * 0.38));
  }
  private get boardW() {
    return Math.round(Math.min(240, Math.max(132, this.width * 0.34)));
  }
  private get surfaceY() {
    const below = Math.floor((this.height * (1 - SURFACE)) / ROW);
    return this.height - below * ROW;
  }
  /** Top of the row for `offset`. The record just under the head sits right below the water line. */
  private rowTop(offset: number) {
    return this.surfaceY + (this.visualHead - 1 - offset) * ROW;
  }

  private alpha(focus: Focus) {
    return FOCUS[this.step] === focus ? 1 : 0.42;
  }

  private draw() {
    const { g, c, sim } = this;
    if (this.width === 0) return;
    const w = this.width;
    const h = this.height;
    const bx = this.boardX;
    const bw = this.boardW;
    const surface = this.surfaceY;

    g.clearRect(0, 0, w, h);
    g.fillStyle = c.gauge;
    g.fillRect(0, 0, w, h);

    // The board: its edges and the scale, read from the bottom.
    g.fillStyle = c.ink;
    g.fillRect(bx - 2, 0, 2, h);
    g.fillRect(bx + bw, 0, 2, h);
    const lowest = Math.max(0, Math.floor(this.visualHead - 1 - (h - surface) / ROW) - 1);
    const highest = Math.ceil(this.visualHead + surface / ROW) + 1;
    for (let offset = lowest; offset <= highest; offset += 1) this.mark(offset, c.ink);
    g.font = FIGURE;
    g.textBaseline = 'middle';
    for (let offset = lowest - (lowest % 5); offset <= highest; offset += 5) this.figure(offset, c.ink);

    // The water, from the head down, with a moving line at the surface. Under it, every
    // landed record's mark shows faintly, the way a board looks through river water.
    g.fillStyle = c.water;
    g.fillRect(0, surface, w, h - surface);
    for (let offset = lowest; offset < this.visualHead - 0.5; offset += 1) this.mark(offset, c.mark);
    g.strokeStyle = c.surface;
    g.lineWidth = 3;
    g.beginPath();
    for (let x = 0; x <= w; x += 8) {
      const y = surface + Math.sin(x / 26 + this.wave / 700) * 1.6;
      if (x === 0) g.moveTo(x, y);
      else g.lineTo(x, y);
    }
    g.stroke();

    // Under the water, the records that need someone: waiting, held by a worker, dead, or new.
    const now = sim.now;
    for (const record of sim.records) {
      if (record.offset < lowest || record.offset >= this.visualHead) continue;
      this.submerged(record, now);
    }
    g.font = FIGURE;
    for (let offset = lowest - (lowest % 5); offset < this.visualHead - 0.5; offset += 5) {
      if (offset >= lowest) this.figure(offset, c.foam2);
    }

    this.reader();
    this.workers();
    this.head();
  }

  /** One record's E-mark: three bars and a spine, on alternating sides of the board. */
  private mark(offset: number, color: string, outline = false) {
    const { g } = this;
    const top = this.rowTop(offset);
    if (top > this.height || top + ROW < 0) return;
    const band = ROW / 5;
    const length = Math.round(this.boardW * 0.5);
    const left = offset % 2 === 0;
    const x = left ? this.boardX + 10 : this.boardX + this.boardW - 10 - length;
    const spine = left ? x : x + length - band;
    g.beginPath();
    g.rect(spine, top, band, ROW);
    for (const bar of [0, 2, 4]) g.rect(x, top + bar * band, length, band);
    if (outline) {
      g.strokeStyle = color;
      g.lineWidth = 1.5;
      g.stroke();
    } else {
      g.fillStyle = color;
      g.fill();
    }
  }

  /** The offset printed on the empty half of every fifth row. */
  private figure(offset: number, color: string) {
    if (offset < 0) return;
    const { g } = this;
    const top = this.rowTop(offset);
    if (top > this.height || top + ROW < 0) return;
    const left = offset % 2 === 0;
    g.fillStyle = color;
    g.textAlign = left ? 'right' : 'left';
    const x = left ? this.boardX + this.boardW - 12 : this.boardX + 12;
    g.fillText(String(offset), x, top + ROW / 2 + 1);
  }

  private submerged(record: LogRecord, now: number) {
    const { g, c } = this;
    const age = now - record.landedAt;
    switch (record.state) {
      case 'ready':
        g.save();
        g.globalAlpha = this.alpha('group');
        this.mark(record.offset, c.foam2, true);
        g.restore();
        break;
      case 'inflight':
        g.save();
        g.globalAlpha = this.alpha('group');
        this.mark(record.offset, c.foam);
        g.restore();
        break;
      case 'dead':
        g.save();
        g.globalAlpha = this.alpha('dead') === 1 ? 1 : 0.75;
        this.mark(record.offset, c.spark);
        g.restore();
        break;
      default:
        break;
    }
    if (age >= 0 && age < FRESH_MS) {
      g.save();
      g.globalAlpha = 1 - age / FRESH_MS;
      this.mark(record.offset, c.spark);
      g.restore();
    }
  }

  /** A tag: text on a small metal plate. */
  private tag(x: number, y: number, text: string, fill: string, ink: string, align: 'left' | 'right' = 'left') {
    const { g } = this;
    g.font = LABEL;
    const width = Math.ceil(g.measureText(text).width) + 14;
    const left = align === 'left' ? x : x - width;
    g.fillStyle = fill;
    g.fillRect(left, y - 11, width, 22);
    g.fillStyle = ink;
    g.textAlign = 'left';
    g.textBaseline = 'middle';
    g.fillText(text, left + 7, y + 1);
    return width;
  }

  private reader() {
    const { g, c, sim } = this;
    const read = sim.reader - 1;
    if (read < 0) return;
    g.save();
    g.globalAlpha = this.alpha('reader');
    // The reader can catch the head before the water has risen to it; keep its mark below the surface.
    let y = Math.max(this.rowTop(read) + ROW / 2, this.surfaceY + ROW / 2);
    let text = `stream · ${read}`;
    if (y > this.height - 16) {
      y = this.height - 16;
      text = `\u2193 stream at ${read}`;
    }
    const under = y > this.surfaceY;
    g.fillStyle = under ? c.foam : c.ink;
    g.fillRect(10, y - 1, this.boardX - 12, 2);
    this.tag(10, y, text, under ? c.foam : c.ink, under ? c.deep : c.gauge);
    g.restore();
  }

  private workers() {
    const { g, c, sim } = this;
    g.save();
    g.globalAlpha = this.alpha('group');
    const x = this.boardX + this.boardW + 2;
    for (const record of sim.records) {
      if (record.state !== 'inflight' || record.worker === null) continue;
      const y = this.rowTop(record.offset) + ROW / 2;
      if (y < this.surfaceY || y > this.height) continue;
      const down = sim.workers[record.worker]?.state === 'down';
      g.fillStyle = down ? c.spark : c.foam;
      g.fillRect(x, y - 1, 16, 2);
      this.tag(x + 16, y, down ? `w${record.worker + 1} stopped` : `w${record.worker + 1}`, down ? c.spark : c.foam, c.ink);
    }
    g.restore();
  }

  private head() {
    const { g, c, sim } = this;
    const top = this.surfaceY;
    g.save();
    g.globalAlpha = this.alpha('head');
    // The level, in the one large figure on the board's left.
    g.font = HEAD_FIGURE;
    g.fillStyle = c.ink;
    g.textAlign = 'left';
    g.textBaseline = 'alphabetic';
    g.fillText(String(Math.max(0, sim.head - 1)), 10, top - 14);
    g.font = LABEL;
    g.fillText('head', 12, top - 66);
    // The live tail rides at the surface on the right.
    const x = this.boardX + this.boardW + 2;
    g.fillStyle = c.spark;
    g.beginPath();
    g.moveTo(x, top);
    g.lineTo(x + 12, top - 7);
    g.lineTo(x + 12, top + 7);
    g.closePath();
    g.fill();
    this.tag(x + 16, top - 18, 'live tail', c.ink, c.gauge);
    g.restore();
  }

  private text(force: boolean) {
    const { sim, root } = this;
    const set = (key: string, value: string) => {
      const node = root.querySelector(`[data-text="${key}"]`);
      if (node && (force || node.textContent !== value)) node.textContent = value;
    };
    const behind = sim.head - sim.reader;
    set('head', `${Math.max(0, sim.head - 1)}`);
    set('reader', behind === 0 ? `caught up at ${sim.reader - 1}` : `at ${sim.reader - 1}, ${behind} behind`);
    set('group', `${sim.totals.acked} acked · ${sim.totals.redelivered} redelivered · ${sim.totals.dead} dead`);
    for (const worker of sim.workers) {
      const button = root.querySelector<HTMLButtonElement>(`[data-worker="${worker.id}"]`);
      if (!button) continue;
      const status = worker.state === 'down' ? 'stopped' : worker.state === 'busy' ? `holds ${worker.offset}` : 'idle';
      const label = button.querySelector('[data-status]');
      if (label && label.textContent !== status) label.textContent = status;
      button.disabled = worker.state === 'down';
      button.dataset.state = worker.state;
    }
    const dead = sim.deadLetters[0];
    set('dead', dead ? `Last dead letter: offset ${dead.offset}, ${dead.reason}.` : 'No dead letters yet.');
  }
}

export function mountGauges() {
  document.querySelectorAll<HTMLElement>('[data-gauge]').forEach((root) => {
    const canvas = root.querySelector('canvas');
    if (!canvas) return;
    root.dataset.ready = 'true';
    new Gauge(root, canvas);
  });
}
