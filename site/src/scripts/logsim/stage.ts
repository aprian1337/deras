// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Draws the model in sim.ts on the landing page: every drop of rain is a record. It falls
// onto the log, runs along it to the head, and lands at the next offset. Under the log, the
// stream reader, the share group's workers, and the live tail each mark what they read.
//
// The canvas is decoration for sighted readers; the legend and the controls around it are
// ordinary HTML, so the same facts are in text, and nothing moves until the reader allows it.

import { LogSim, STEP_MS, type LogRecord } from './sim.ts';

const CELL = 34;
const GAP = 6;
const STRIDE = CELL + GAP;
/** Time a landed drop takes to run along the log to the head. */
const RUN_MS = 260;
const FRESH_MS = 900;

interface Palette {
  ground: string;
  surface: string;
  raised: string;
  divider: string;
  control: string;
  text: string;
  text2: string;
  text3: string;
  accent: string;
  link: string;
}

interface Splash {
  x: number;
  at: number;
}

const css = (name: string) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

function palette(): Palette {
  return {
    ground: css('--ground'),
    surface: css('--surface'),
    raised: css('--raised'),
    divider: css('--divider'),
    control: css('--control'),
    text: css('--text'),
    text2: css('--text-2'),
    text3: css('--text-3'),
    accent: css('--accent'),
    link: css('--link'),
  };
}

function roundRect(g: CanvasRenderingContext2D, x: number, y: number, w: number, h: number, r: number) {
  g.beginPath();
  g.roundRect(x, y, w, h, r);
}

export class Stage {
  private sim: LogSim;
  private readonly g: CanvasRenderingContext2D;
  private readonly colors = palette();
  private width = 0;
  private height = 0;
  private visualHead = 0;
  private splashes: Splash[] = [];
  private playing = false;
  private visible = true;
  private frame = 0;
  private last = 0;
  private carry = 0;
  private lastText = 0;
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
    this.setPlaying(!this.reduceMotion.matches);
  }

  private fresh(seed: number): LogSim {
    const sim = new LogSim(seed);
    // Start a few seconds in, so the first frame already shows all three readers at work.
    for (let t = 0; t < 4000; t += STEP_MS) sim.step();
    this.visualHead = sim.head;
    this.splashes = [];
    this.root.querySelector('[data-seed-text]')!.textContent = `0x${seed.toString(16).padStart(4, '0')}`;
    return sim;
  }

  private wire() {
    const play = this.root.querySelector<HTMLButtonElement>('[data-action="play"]')!;
    play.addEventListener('click', () => this.setPlaying(!this.playing));
    this.root.querySelector('[data-action="replay"]')!.addEventListener('click', () => {
      this.sim = this.fresh(this.sim.seed);
      this.draw();
      this.text(true);
    });
    this.root.querySelector('[data-action="seed"]')!.addEventListener('click', () => {
      const seed = (Math.imul(this.sim.seed ^ 0x9e37, 0x85eb) + this.sim.head) & 0xffff;
      this.sim = this.fresh(seed);
      this.draw();
      this.text(true);
    });
    this.root.querySelectorAll<HTMLButtonElement>('[data-worker]').forEach((button) => {
      button.addEventListener('click', () => {
        this.sim.crash(Number(button.dataset.worker));
        this.text(true);
        if (!this.playing) this.draw();
      });
    });
  }

  private setPlaying(on: boolean) {
    this.playing = on;
    const play = this.root.querySelector<HTMLButtonElement>('[data-action="play"]')!;
    play.textContent = on ? 'Pause' : 'Play';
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
    // At most a quarter second per frame, so a slow frame never fast-forwards the model.
    this.carry += Math.min(now - this.last, 250);
    this.last = now;
    while (this.carry >= STEP_MS) {
      this.carry -= STEP_MS;
      for (const event of this.sim.step()) {
        if (event.kind === 'land') this.splashes.push({ x: this.dropX(event.lane), at: this.sim.now });
      }
    }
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

  // Geometry. The log runs along the bottom of the canvas; the rain falls above it.
  private get logY() {
    return this.height - 86;
  }
  private get surfaceY() {
    return this.logY - 14;
  }
  private get headX() {
    return this.width - 16 - CELL;
  }
  private dropX(lane: number) {
    const left = Math.min(this.width * 0.08, 48);
    return left + lane * (this.headX - left);
  }
  private cellX(offset: number) {
    return this.headX - (this.visualHead - 1 - offset) * STRIDE;
  }

  private draw() {
    const { g, colors: c, sim } = this;
    if (this.width === 0) return;
    g.clearRect(0, 0, this.width, this.height);
    const now = sim.now;

    // The log follows the head smoothly instead of jumping a cell at a time.
    const shown = sim.records.filter((r) => r.landedAt + RUN_MS <= now || r.landedAt < 0);
    const target = shown.length > 0 ? shown[shown.length - 1].offset + 1 : sim.head;
    this.visualHead += (target - this.visualHead) * (this.playing ? 0.18 : 1);
    if (Math.abs(target - this.visualHead) < 0.001) this.visualHead = target;

    // The surface the rain lands on.
    g.strokeStyle = c.divider;
    g.lineWidth = 1;
    g.beginPath();
    g.moveTo(0, this.surfaceY + 0.5);
    g.lineTo(this.width, this.surfaceY + 0.5);
    g.stroke();

    // Falling drops: streaks that brighten toward their head, falling faster as they go.
    for (const drop of sim.drops) {
      const p = Math.min(1, Math.max(0, (now - drop.bornAt) / (drop.landsAt - drop.bornAt)));
      const length = 48 + ((drop.id * 37) % 40);
      const x = this.dropX(drop.lane);
      const y = -length + (this.surfaceY + length) * p ** 1.7;
      const gradient = g.createLinearGradient(x, y - length, x, y);
      gradient.addColorStop(0, 'rgb(255 205 160 / 0)');
      gradient.addColorStop(1, 'rgb(255 170 100 / 0.9)');
      g.strokeStyle = gradient;
      g.lineWidth = 2;
      g.lineCap = 'round';
      g.beginPath();
      g.moveTo(x, y - length);
      g.lineTo(x, y);
      g.stroke();
    }

    // Each landed drop splashes, then runs along the surface to the head.
    this.splashes = this.splashes.filter((s) => now - s.at < RUN_MS + 200);
    for (const splash of this.splashes) {
      const age = now - splash.at;
      const ring = Math.min(1, age / 320);
      g.strokeStyle = `rgb(255 170 100 / ${0.55 * (1 - ring)})`;
      g.lineWidth = 1;
      g.beginPath();
      g.ellipse(splash.x, this.surfaceY, 3 + ring * 12, 1.5 + ring * 3, 0, 0, Math.PI * 2);
      g.stroke();
      if (age < RUN_MS) {
        const t = age / RUN_MS;
        const ease = 1 - (1 - t) ** 3;
        const x = splash.x + (this.headX + CELL / 2 - splash.x) * ease;
        g.fillStyle = c.link;
        g.beginPath();
        g.arc(x, this.surfaceY, 2.5, 0, Math.PI * 2);
        g.fill();
      }
    }

    g.font = '600 11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace';
    g.textAlign = 'center';
    g.textBaseline = 'middle';
    for (const record of shown) this.cell(record, now);

    // The log is longer than the canvas: older records fade out to the left.
    const fade = g.createLinearGradient(0, 0, Math.min(140, this.width * 0.25), 0);
    fade.addColorStop(0, c.ground);
    fade.addColorStop(1, 'rgb(0 0 0 / 0)');
    g.fillStyle = fade;
    g.globalCompositeOperation = 'destination-out';
    g.fillRect(0, this.surfaceY + 1, Math.min(140, this.width * 0.25), this.height);
    g.globalCompositeOperation = 'source-over';

    // Markers under the log: where the stream reader is, and the head the live tail follows.
    const markY = this.logY + CELL + 30;
    const read = sim.reader - 1;
    if (read >= 0) {
      // A reader far behind the head is off the left edge: pin its marker there with the offset.
      const x = this.cellX(read) + CELL / 2;
      const edge = Math.min(140, this.width * 0.25);
      if (x < edge) this.marker(edge, markY, c.text, `\u2190 stream at ${read}`);
      else this.marker(x, markY, c.text, 'stream');
    }
    this.marker(this.cellX(this.visualHead - 1) + CELL / 2, markY, c.link, 'tail');
  }

  private cell(record: LogRecord, now: number) {
    const { g, colors: c } = this;
    const x = this.cellX(record.offset);
    if (x < -CELL || x > this.width) return;
    const y = this.logY;
    const age = now - record.landedAt - RUN_MS;
    roundRect(g, x, y, CELL, CELL, 6);
    g.setLineDash([]);
    switch (record.state) {
      case 'acked':
        g.fillStyle = c.raised;
        g.fill();
        g.fillStyle = c.text3;
        break;
      case 'dead':
        g.strokeStyle = c.text3;
        g.lineWidth = 1;
        g.setLineDash([3, 3]);
        g.stroke();
        g.setLineDash([]);
        g.beginPath();
        g.moveTo(x + 6, y + CELL - 6);
        g.lineTo(x + CELL - 6, y + 6);
        g.stroke();
        g.fillStyle = c.text3;
        break;
      case 'inflight':
        g.fillStyle = c.surface;
        g.fill();
        g.strokeStyle = c.accent;
        g.lineWidth = 1.5;
        g.stroke();
        g.fillStyle = c.text;
        break;
      default:
        g.fillStyle = c.surface;
        g.fill();
        g.strokeStyle = c.control;
        g.lineWidth = 1;
        g.stroke();
        g.fillStyle = c.text;
    }
    if (age >= 0 && age < FRESH_MS) {
      const glow = 1 - age / FRESH_MS;
      roundRect(g, x, y, CELL, CELL, 6);
      g.save();
      g.globalAlpha = glow * 0.85;
      g.fillStyle = c.accent;
      g.fill();
      g.restore();
    }
    g.fillText(String(record.offset), x + CELL / 2, y + CELL / 2 + 0.5);
    if (record.state === 'inflight' && record.worker !== null) {
      g.fillStyle = c.link;
      g.fillText(`w${record.worker + 1}`, x + CELL / 2, y + CELL + 11);
    }
  }

  private marker(x: number, y: number, color: string, label: string) {
    const { g } = this;
    g.fillStyle = color;
    g.beginPath();
    g.moveTo(x, y - 9);
    g.lineTo(x - 5, y - 1);
    g.lineTo(x + 5, y - 1);
    g.closePath();
    g.fill();
    g.font = '500 11px ui-sans-serif, system-ui, sans-serif';
    g.fillText(label, x, y + 9);
    g.font = '600 11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace';
  }

  // The legend in HTML: the same state, in words.
  private text(force: boolean) {
    const { sim, root } = this;
    const set = (key: string, value: string) => {
      const node = root.querySelector(`[data-text="${key}"]`);
      if (node && (force || node.textContent !== value)) node.textContent = value;
    };
    const behind = sim.head - sim.reader;
    set('reader', behind === 0 ? `Caught up at offset ${sim.reader - 1}` : `Read offset ${sim.reader - 1}, ${behind} behind the head`);
    set('tail', `At the head, offset ${sim.head - 1}`);
    set(
      'group',
      `${sim.totals.acked} acknowledged · ${sim.totals.redelivered} redelivered · ${sim.totals.dead} dead-lettered`,
    );
    for (const worker of sim.workers) {
      const button = root.querySelector<HTMLButtonElement>(`[data-worker="${worker.id}"]`);
      if (!button) continue;
      const status =
        worker.state === 'down'
          ? 'stopped'
          : worker.state === 'busy'
            ? `offset ${worker.offset}`
            : 'idle';
      const label = button.querySelector('[data-status]');
      if (label && label.textContent !== status) label.textContent = status;
      button.disabled = worker.state === 'down';
      button.dataset.state = worker.state;
    }
    const dead = sim.deadLetters[0];
    set('dead', dead ? `Last dead letter: offset ${dead.offset}, ${dead.reason}.` : 'No dead letters yet.');
  }
}

export function mountStages() {
  document.querySelectorAll<HTMLElement>('[data-log-stage]').forEach((root) => {
    const canvas = root.querySelector('canvas');
    if (!canvas || !('roundRect' in CanvasRenderingContext2D.prototype)) return;
    root.dataset.ready = 'true';
    new Stage(root, canvas);
  });
}
