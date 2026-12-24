// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The geometry of the hero's isometric picture (DESIGN.md, "Picture"). Pure functions only:
// the page builds the first frame from them on the server, and the script in stage.ts moves
// the same shapes in the browser, so both always agree.
//
// World units are pixels before projection. x runs along the log from the oldest record to
// the head, y runs from behind the log to the readers in front of it, z is height.

import type { LogSim, RecordState, WorkerState } from './sim.ts';

const COS = Math.cos(Math.PI / 6);
const SIN = 0.5;

export const VIEW = { width: 960, height: 540 } as const;
const ORIGIN = { x: 300, y: 150 } as const;

/** Records on the slab: the newest TILES offsets of the log. */
export const TILES = 14;
/** Distance between two records along the log. */
export const PITCH = 34;
const TILE = { w: 28, d: 44, h: 12 } as const;
const PLATE = { z: 10 } as const;

export type Point = readonly [number, number];

export function project(x: number, y: number, z = 0): Point {
  return [ORIGIN.x + (x - y) * COS, ORIGIN.y + (x + y) * SIN - z];
}

const pts = (corners: readonly Point[]) => corners.map(([a, b]) => `${a.toFixed(1)},${b.toFixed(1)}`).join(' ');

export interface Box {
  readonly top: string;
  readonly left: string;
  readonly right: string;
}

/** The three faces a viewer sees of a box that spans x..x+w, y..y+d and z..z+h. */
export function box(x: number, y: number, z: number, w: number, d: number, h: number): Box {
  const t = z + h;
  return {
    top: pts([project(x, y, t), project(x + w, y, t), project(x + w, y + d, t), project(x, y + d, t)]),
    left: pts([project(x, y + d, t), project(x + w, y + d, t), project(x + w, y + d, z), project(x, y + d, z)]),
    right: pts([project(x + w, y, t), project(x + w, y + d, t), project(x + w, y + d, z), project(x + w, y, z)]),
  };
}

/** A path through world points at one height, for the dashed routes and the moving packets. */
export function route(points: readonly (readonly [number, number])[], z: number): string {
  return points
    .map(([x, y], i) => {
      const [a, b] = project(x, y, z);
      return `${i === 0 ? 'M' : 'L'}${a.toFixed(1)} ${b.toFixed(1)}`;
    })
    .join(' ');
}

/** The x of the middle of slot `i` on the slab (0 is the oldest shown, TILES - 1 the head). */
export const slotX = (i: number) => i * PITCH + TILE.w / 2;

export const plate = box(-22, -36, 0, TILES * PITCH + 18, 72, PLATE.z);

/** Slot `i`'s record as a box on the plate; `lift` raises it, for a record that just landed. */
export function tile(i: number, lift = 0): Box {
  return box(i * PITCH, -TILE.d / 2, PLATE.z + lift, TILE.w, TILE.d, TILE.h);
}

/** The top of the record in slot `i`, where a reader's line meets it. */
export const tileTop = PLATE.z + TILE.h;

export const PRODUCERS = [
  { x: TILES * PITCH + 150, y: -150 },
  { x: TILES * PITCH + 150, y: -70 },
  { x: TILES * PITCH + 150, y: 10 },
] as const;
const NODE = 30;

export function node(x: number, y: number, size = NODE, height = NODE): Box {
  return box(x - size / 2, y - size / 2, 0, size, size, height);
}

/** Where a node's top face is centred on screen, for its label. */
export function nodeTop(x: number, y: number, height = NODE): Point {
  return project(x, y, height);
}

/** Each producer's route into the head of the log. */
export const producerRoutes = PRODUCERS.map((p) =>
  route(
    [
      [p.x - NODE / 2, p.y],
      [TILES * PITCH + 60, p.y],
      [TILES * PITCH + 60, 0],
      [slotX(TILES - 1), 0],
    ],
    tileTop,
  ),
);

/** The share group's workers, in front of the oldest part of the slab. */
export const WORKERS = [
  { x: 40, y: 190 },
  { x: 120, y: 190 },
  { x: 200, y: 190 },
] as const;

/** The stream reader sits in front of the slab and moves along it with its position. */
export const READER_Y = 108;
/** The dead letters, to the left of the slab. */
export const DEAD = { x: -110, y: 150 } as const;

/** A worker's line to the record it holds in slot `i`. */
export function workerRoute(worker: number, i: number, dx = 0): string {
  const w = WORKERS[worker];
  const lane = 70 + worker * 8;
  const x = slotX(i) + dx;
  return route(
    [
      [w.x, w.y - NODE / 2],
      [w.x, lane],
      [x, lane],
      [x, TILE.d / 2],
    ],
    tileTop,
  );
}

/** The stream reader's line to the record it reads next, in slot `i`. */
export function readerRoute(i: number): string {
  return route(
    [
      [slotX(i), READER_Y - NODE / 2],
      [slotX(i), TILE.d / 2],
    ],
    tileTop,
  );
}

/** The plate's grid: lines across the top between the slots, drawn faintly. */
export const plateGrid = Array.from({ length: TILES + 1 }, (_, i) =>
  route(
    [
      [i * PITCH - 3, -36],
      [i * PITCH - 3, 36],
    ],
    PLATE.z,
  ),
).join(' ');

/** Moving `dx` along the log, on screen. */
export const along = (dx: number): Point => [dx * COS, dx * SIN];



/** The seed the hero plays, and how far it runs before the first frame. */
export const SEED = 7;
export const WARMUP_STEPS = 260;

export interface Slot {
  readonly offset: number;
  readonly state: RecordState | 'gone';
}

export interface Scene {
  readonly head: number;
  readonly reader: number;
  /** The reader's slot, clamped to the slab. */
  readonly readerSlot: number;
  readonly slots: readonly Slot[];
  readonly workers: readonly { state: WorkerState; offset: number | null; slot: number | null }[];
  readonly dead: number;
  readonly acked: number;
  readonly redelivered: number;
}

/** What the picture shows for the model as it is now. */
export function scene(sim: LogSim): Scene {
  const first = sim.head - TILES;
  const slotOf = (offset: number) => {
    const i = offset - first;
    return i >= 0 && i < TILES ? i : null;
  };
  return {
    head: sim.head - 1,
    reader: sim.reader,
    readerSlot: Math.max(0, Math.min(TILES - 1, sim.reader - first)),
    slots: Array.from({ length: TILES }, (_, i) => {
      const offset = first + i;
      return { offset, state: sim.record(offset)?.state ?? 'gone' };
    }),
    workers: sim.workers.map((w) => ({
      state: w.state,
      offset: w.offset,
      slot: w.offset === null ? null : slotOf(w.offset),
    })),
    dead: sim.totals.dead,
    acked: sim.totals.acked,
    redelivered: sim.totals.redelivered,
  };
}
