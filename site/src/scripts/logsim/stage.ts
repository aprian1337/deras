// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Plays the hero's picture (IsoStage.astro) on from its first frame. The model in sim.ts moves
// in fixed steps from one seed; this file only draws it: records slide along the slab as new
// ones land, packets travel from the producers to the head, and the readers' lines follow the
// records they hold. With reduced motion the picture still updates, but nothing slides.

import { LogSim, STEP_MS, type SimEvent } from './sim.ts';
import { PITCH, SEED, TILES, WARMUP_STEPS, along, readerRoute, scene, slotX, tile, workerRoute } from './iso.ts';

/** How long the slab takes to slide one record along after a landing. */
const SLIDE_MS = 420;
/** Events kept in the list beside the picture. */
const LOG_LINES = 7;
const PACKETS = 10;
const SVG = 'http://www.w3.org/2000/svg';

const pad = (n: number) => n.toString().padStart(3, '0');

/** One line of the event list, or null for events too frequent to list. */
function describe(e: SimEvent): { kind: string; text: string } | null {
  switch (e.kind) {
    case 'land':
      return { kind: 'append', text: `offset ${pad(e.offset)}` };
    case 'deliver':
      return { kind: 'deliver', text: `${pad(e.offset)} to w${e.worker + 1}${e.delivery > 1 ? `, try ${e.delivery}` : ''}` };
    case 'ack':
      return { kind: 'ack', text: `${pad(e.offset)} by w${e.worker + 1}` };
    case 'fail':
      return { kind: 'fail', text: `${pad(e.offset)} on w${e.worker + 1}` };
    case 'expire':
      return { kind: 'lease', text: `${pad(e.offset)} ran out${e.worker >= 0 ? ` on w${e.worker + 1}` : ''}` };
    case 'crash':
      return { kind: 'stop', text: `w${e.worker + 1} stopped` };
    case 'recover':
      return { kind: 'start', text: `w${e.worker + 1} back` };
    case 'dead':
      return { kind: 'dead', text: `${pad(e.offset)} ${e.reason}` };
    case 'seek':
      return { kind: 'seek', text: `reader to ${pad(e.offset)}` };
    case 'read':
      return null;
  }
}

class Stage {
  private readonly sim = new LogSim(SEED);
  private readonly reduce = matchMedia('(prefers-reduced-motion: reduce)');
  private readonly tiles: SVGGElement[];
  private readonly faces: SVGPolygonElement[][];
  private readonly routes: SVGPathElement[];
  private readonly packets: SVGCircleElement[] = [];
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
    let lastDead = '';
    for (let i = 0; i < WARMUP_STEPS; i += 1) {
      for (const e of this.sim.step()) {
        const line = describe(e);
        if (line) seen.push(line);
        if (e.kind === 'dead') lastDead = `Offset ${pad(e.offset)} moved to the dead letters: ${e.reason}.`;
      }
    }
    for (const line of seen.slice(-LOG_LINES)) this.log(line.kind, line.text, false);
    if (lastDead) this.text('last-dead', lastDead);
    this.tiles = [...root.querySelectorAll<SVGGElement>('[data-slot]')];
    this.faces = this.tiles.map((g) => [...g.querySelectorAll('polygon')]);
    this.routes = [...root.querySelectorAll<SVGPathElement>('[data-producer-route]')];
    const layer = root.querySelector('[data-packets]')!;
    for (let i = 0; i < PACKETS; i += 1) {
      const c = document.createElementNS(SVG, 'circle');
      c.setAttribute('r', '3.5');
      c.setAttribute('class', 'packet');
      c.setAttribute('visibility', 'hidden');
      layer.append(c);
      this.packets.push(c);
    }

    root.querySelectorAll<HTMLButtonElement>('[data-worker]').forEach((button) => {
      button.addEventListener('click', () => {
        const events = this.sim.crash(Number(button.dataset.worker));
        this.apply(events, performance.now());
        this.draw(performance.now());
      });
    });
    const play = root.querySelector<HTMLButtonElement>('[data-action="play"]')!;
    play.addEventListener('click', () => {
      this.playing = !this.playing;
      play.textContent = this.playing ? 'Pause' : 'Play';
      this.text('state-text', this.playing ? 'live' : 'paused');
      root.dataset.paused = String(!this.playing);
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
        // The slab moves one record along; carry over any slide still running.
        this.slideFrom = this.offset(t) + PITCH;
        this.slideAt = t;
      }
      const line = describe(e);
      if (line) this.log(line.kind, line.text);
      if (e.kind === 'dead') this.text('last-dead', `Offset ${pad(e.offset)} moved to the dead letters: ${e.reason}.`);
    }
  }

  /** How far the slab is still displaced toward the head, in world units. */
  private offset(t: number) {
    const k = Math.min(1, (t - this.slideAt) / SLIDE_MS);
    const eased = 1 - (1 - k) ** 3;
    return this.slideFrom * (1 - eased);
  }

  private draw(t: number) {
    const now = scene(this.sim);
    const dx = this.offset(t);
    now.slots.forEach((slot, i) => {
      const g = this.tiles[i];
      const cls = `tile tile--${slot.state}${i === TILES - 1 && dx > PITCH * 0.4 ? ' is-landing' : ''}`;
      if (g.getAttribute('class') !== cls) g.setAttribute('class', cls);
      const lift = i === TILES - 1 ? Math.max(0, dx - PITCH * 0.25) * 0.9 : 0;
      const b = tile(i, lift);
      const [top, left, right] = this.faces[i];
      top.setAttribute('points', b.top);
      left.setAttribute('points', b.left);
      right.setAttribute('points', b.right);
      g.setAttribute('transform', translate(dx));
    });

    const reader = this.root.querySelector('[data-reader-node]')!;
    reader.setAttribute('transform', translate(slotX(now.readerSlot) + dx));
    const readerLine = this.root.querySelector('[data-reader-route]')!;
    readerLine.setAttribute('d', readerRoute(now.readerSlot));
    readerLine.setAttribute('transform', translate(dx));

    now.workers.forEach((w, i) => {
      const line = this.root.querySelector(`[data-worker-route="${i}"]`)!;
      line.setAttribute('class', `route route--worker${w.slot === null ? ' is-off' : ''}`);
      if (w.slot !== null) line.setAttribute('d', workerRoute(i, w.slot, dx));
      const nodeEl = this.root.querySelector(`[data-worker-node="${i}"]`)!;
      nodeEl.setAttribute('class', `node node--worker is-${w.state}`);
      const tag = this.root.querySelector(`[data-worker-tag="${i}"]`)!;
      tag.textContent = w.state === 'down' ? `w${i + 1} stopped` : w.offset === null ? `w${i + 1}` : `w${i + 1} · ${pad(w.offset)}`;
      const button = this.root.querySelector<HTMLButtonElement>(`[data-worker="${i}"]`)!;
      button.disabled = w.state === 'down';
      button.dataset.state = w.state;
    });

    this.root.querySelectorAll<SVGGElement>('[data-dead-slab]').forEach((slab, i) => {
      slab.classList.toggle('is-on', i < Math.min(3, now.dead));
    });

    this.text('head', pad(now.head));
    this.text('reader', pad(now.reader));
    this.text('dead', String(now.dead));
    this.text('acked', String(now.acked));
    this.text('redelivered', String(now.redelivered));
    this.drawPackets();
  }

  /** Records still on their way from a producer to the head. */
  private drawPackets() {
    const drops = this.reduce.matches ? [] : this.sim.drops.slice(0, PACKETS);
    this.packets.forEach((c, i) => {
      const drop = drops[i];
      if (!drop) {
        c.setAttribute('visibility', 'hidden');
        return;
      }
      const route = this.routes[Math.min(this.routes.length - 1, Math.floor(drop.lane * this.routes.length))];
      const k = Math.min(1, Math.max(0, (this.sim.now - drop.bornAt) / (drop.landsAt - drop.bornAt)));
      const p = route.getPointAtLength(route.getTotalLength() * k);
      c.setAttribute('cx', p.x.toFixed(1));
      c.setAttribute('cy', p.y.toFixed(1));
      c.setAttribute('visibility', 'visible');
    });
  }

  private log(kind: string, text: string, fresh = true) {
    const li = document.createElement('li');
    li.className = `log__line log__line--${kind}${fresh ? ' is-fresh' : ''}`;
    const tag = document.createElement('span');
    tag.className = 'log__kind';
    tag.textContent = kind;
    const body = document.createElement('span');
    body.textContent = text;
    li.append(tag, body);
    this.list.prepend(li);
    while (this.list.children.length > LOG_LINES) this.list.lastElementChild!.remove();
  }

  private text(name: string, value: string) {
    this.root.querySelectorAll(`[data-text="${name}"], [data-${name}]`).forEach((el) => {
      if (el.textContent !== value) el.textContent = value;
    });
  }
}

function translate(dx: number) {
  const [x, y] = along(dx);
  return `translate(${x.toFixed(1)} ${y.toFixed(1)})`;
}

export function mountStage() {
  document.querySelectorAll<HTMLElement>('[data-stage]').forEach((root) => new Stage(root));
}
