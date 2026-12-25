// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Plays the live diagram (LogStage.astro) on from its first frame. The model in sim.ts moves in
// fixed steps from one seed; this file only draws it: drops fall into the head, the row slides
// one record to the left as each lands, and the workers' lines follow the records they hold.
// With reduced motion the diagram still updates, but nothing falls or slides.

import { LogSim, STEP_MS, type SimEvent } from './sim.ts';
import { CELLS, PITCH, SEED, WARMUP_STEPS, cellMid, dropPath, pad, readerTagAt, scene, workerRoute, workerTags } from './flat.ts';

/** How long the row takes to slide one record along after a landing. */
const SLIDE_MS = 380;
/** Events kept in the list under the diagram. */
const LOG_LINES = 5;
const DROPS = 10;
const SVG = 'http://www.w3.org/2000/svg';

/** One line of the event list, or null for events too frequent to list. */
function describe(e: SimEvent): { kind: string; text: string } | null {
  switch (e.kind) {
    case 'land':
      return null;
    case 'deliver':
      return e.delivery > 1 ? { kind: 'again', text: `${pad(e.offset)} to worker ${e.worker + 1}, try ${e.delivery}` } : null;
    case 'ack':
      return null;
    case 'fail':
      return { kind: 'failed', text: `${pad(e.offset)} on worker ${e.worker + 1}${e.wait === null ? '' : `, again in ${e.wait / 1000} s`}` };
    case 'expire':
      return { kind: 'lock', text: `${pad(e.offset)} ran out${e.worker >= 0 ? ` on worker ${e.worker + 1}` : ''}, handed back` };
    case 'crash':
      return { kind: 'stopped', text: `worker ${e.worker + 1}` };
    case 'recover':
      return { kind: 'back', text: `worker ${e.worker + 1}` };
    case 'dead':
      return { kind: 'dead', text: `${pad(e.offset)}: ${e.reason}` };
    case 'seek':
      return { kind: 'replay', text: `stream reader back to ${pad(e.offset)}` };
    case 'read':
      return null;
  }
}

class Stage {
  private readonly sim = new LogSim(SEED);
  private readonly reduce = matchMedia('(prefers-reduced-motion: reduce)');
  private readonly cells: SVGGElement[];
  private readonly numbers: SVGTextElement[];
  private readonly row: SVGGElement;
  private readonly drops: SVGCircleElement[] = [];
  private readonly list: HTMLOListElement;
  private playing = true;
  private visible = true;
  private frame = 0;
  private last = 0;
  private carry = 0;
  private slideFrom = 0;
  private slideAt = -Infinity;

  constructor(private readonly root: HTMLElement) {
    this.list = root.querySelector('[data-log]')!;
    // Play the warm-up the server drew, keeping its last events for the list.
    const seen: { kind: string; text: string }[] = [];
    for (let i = 0; i < WARMUP_STEPS; i += 1) {
      for (const e of this.sim.step()) {
        const line = describe(e);
        if (line) seen.push(line);
      }
    }
    for (const line of seen.slice(-LOG_LINES)) this.log(line.kind, line.text);
    this.row = root.querySelector('[data-row]')!;
    this.cells = [...root.querySelectorAll<SVGGElement>('[data-slot]')];
    this.numbers = this.cells.map((g) => g.querySelector('text')!);
    const layer = root.querySelector('[data-drops]')!;
    for (let i = 0; i < DROPS; i += 1) {
      const c = document.createElementNS(SVG, 'circle');
      c.setAttribute('r', '4');
      c.setAttribute('class', 'drop');
      c.setAttribute('visibility', 'hidden');
      layer.append(c);
      this.drops.push(c);
    }

    root.querySelectorAll<HTMLButtonElement>('[data-worker]').forEach((button) => {
      button.addEventListener('click', () => {
        this.apply(this.sim.crash(Number(button.dataset.worker)), performance.now());
        this.draw(performance.now());
      });
    });
    const play = root.querySelector<HTMLButtonElement>('[data-action="play"]')!;
    play.addEventListener('click', () => {
      this.playing = !this.playing;
      play.textContent = this.playing ? 'Pause' : 'Play';
      this.schedule();
    });

    new IntersectionObserver(([entry]) => {
      this.visible = entry.isIntersecting;
      this.schedule();
    }).observe(root);
    document.addEventListener('visibilitychange', () => this.schedule());
    this.draw(performance.now());
    this.schedule();
  }

  private schedule() {
    const run = this.playing && this.visible && !document.hidden;
    if (run && !this.frame) {
      this.last = performance.now();
      this.frame = requestAnimationFrame((t) => this.tick(t));
    } else if (!run && this.frame) {
      cancelAnimationFrame(this.frame);
      this.frame = 0;
    }
  }

  private tick(t: number) {
    this.frame = 0;
    // Never catch up more than a second, so a tab that slept does not fast-forward.
    this.carry = Math.min(this.carry + (t - this.last), 1000);
    this.last = t;
    while (this.carry >= STEP_MS) {
      this.carry -= STEP_MS;
      this.apply(this.sim.step(), t);
    }
    this.draw(t);
    this.schedule();
  }

  private apply(events: SimEvent[], t: number) {
    for (const e of events) {
      if (e.kind === 'land' && !this.reduce.matches) {
        // The row moves one record to the left; carry over any slide still running.
        this.slideFrom = this.offset(t) + PITCH;
        this.slideAt = t;
      }
      const line = describe(e);
      if (line) this.log(line.kind, line.text);
    }
  }

  /** How far the row is still displaced to the right, in diagram units. */
  private offset(t: number) {
    const k = Math.min(1, (t - this.slideAt) / SLIDE_MS);
    const eased = 1 - (1 - k) ** 3;
    return this.slideFrom * (1 - eased);
  }

  private draw(t: number) {
    const now = scene(this.sim);
    const dx = this.offset(t);
    now.slots.forEach((slot, i) => {
      const cls = `cell cell--${slot.state}${i === CELLS - 1 && dx > PITCH * 0.5 ? ' is-landing' : ''}`;
      if (this.cells[i].getAttribute('class') !== cls) this.cells[i].setAttribute('class', cls);
      const n = pad(slot.offset);
      if (this.numbers[i].textContent !== n) this.numbers[i].textContent = n;
    });
    this.row.setAttribute('transform', `translate(${dx.toFixed(1)} 0)`);

    const reader = this.root.querySelector('[data-reader]')!;
    reader.setAttribute('transform', `translate(${(cellMid(now.readerSlot) + dx).toFixed(1)} 0)`);
    const tag = this.root.querySelector('[data-text="reader-tag"]')!;
    const at = readerTagAt(now.readerSlot);
    tag.setAttribute('x', String(at.x));
    tag.setAttribute('text-anchor', at.anchor);
    this.text('reader-tag', `stream reader · ${pad(now.reader)}`);

    now.workers.forEach((w, i) => {
      const line = this.root.querySelector(`[data-worker-route="${i}"]`)!;
      line.setAttribute('class', `route${w.slot === null ? ' is-off' : ''}`);
      if (w.slot !== null) line.setAttribute('d', workerRoute(i, w.slot, dx));
      this.root.querySelector(`[data-worker-node="${i}"]`)!.setAttribute('class', `worker is-${w.state}`);
      const labels = workerTags(w.state, w.offset, i);
      const long = this.root.querySelector(`[data-worker-tag="${i}"]`)!;
      const short = this.root.querySelector(`[data-worker-short="${i}"]`)!;
      if (long.textContent !== labels.long) long.textContent = labels.long;
      if (short.textContent !== labels.short) short.textContent = labels.short;
      const button = this.root.querySelector<HTMLButtonElement>(`[data-worker="${i}"]`)!;
      button.disabled = w.state === 'down';
    });

    this.text('dead', String(now.dead));
    this.text('acked', String(now.acked));
    this.text('redelivered', String(now.redelivered));
    this.drawDrops();
  }

  /** Records still falling toward the head: they speed up as they fall, like rain. */
  private drawDrops() {
    const drops = this.reduce.matches ? [] : this.sim.drops.slice(0, DROPS);
    this.drops.forEach((c, i) => {
      const drop = drops[i];
      if (!drop) {
        c.setAttribute('visibility', 'hidden');
        return;
      }
      const k = Math.min(1, Math.max(0, (this.sim.now - drop.bornAt) / (drop.landsAt - drop.bornAt)));
      const path = dropPath(drop.lane);
      const fall = k * k;
      c.setAttribute('cx', (path.x0 + (path.x1 - path.x0) * k).toFixed(1));
      c.setAttribute('cy', (path.y0 + (path.y1 - path.y0) * fall).toFixed(1));
      c.setAttribute('visibility', 'visible');
    });
  }

  private log(kind: string, text: string) {
    const li = document.createElement('li');
    li.className = `stage__line stage__line--${kind}`;
    const tag = document.createElement('b');
    tag.textContent = kind;
    li.append(tag, ` ${text}`);
    this.list.prepend(li);
    while (this.list.children.length > LOG_LINES) this.list.lastElementChild!.remove();
  }

  private text(name: string, value: string) {
    this.root.querySelectorAll(`[data-text="${name}"]`).forEach((el) => {
      if (el.textContent !== value) el.textContent = value;
    });
  }
}

export function mountStage() {
  document.querySelectorAll<HTMLElement>('[data-stage]').forEach((root) => new Stage(root));
}
