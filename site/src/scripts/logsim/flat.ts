// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The geometry of the live diagram (DESIGN.md, "Picture"). Pure functions only: the page draws
// the first frame from them on the server, and stage.ts moves the same shapes in the browser,
// so both always agree.
//
// One partition is a row of records, oldest on the left and the head on the right. Rain falls
// into the head; the stream reader's marker sits under the record it reads next; the share
// group's workers sit below and hold one record each; the dead letters sit in the corner.

import type { LogSim, RecordState, WorkerState } from './sim.ts';

/** An offset as the diagram prints it. */
export const pad = (n: number) => n.toString().padStart(3, '0');

export const VIEW = { width: 720, height: 380 } as const;

/** Records shown in the row: the newest CELLS offsets of the log. */
export const CELLS = 12;
/** Distance between two records along the row. */
export const PITCH = 52;
export const CELL = { w: 44, h: 56, radius: 6 } as const;
const LEFT = 44;
export const ROW_Y = 104;

/** The left edge of slot `i` (0 is the oldest shown, CELLS - 1 the head). */
export const cellX = (i: number) => LEFT + i * PITCH;
/** The middle of slot `i`. */
export const cellMid = (i: number) => cellX(i) + CELL.w / 2;
/** Where the offset number under each record sits. */
export const NUMBER_Y = ROW_Y + CELL.h + 20;
/** The stream reader's marker, under the offsets. */
export const READER_Y = NUMBER_Y + 22;

/** The reader's label sits to the right of its marker, or to the left once it is past the middle. */
export function readerTagAt(slot: number): { x: number; anchor: 'start' | 'end' } {
  return slot < CELLS / 2 ? { x: 12, anchor: 'start' } : { x: -12, anchor: 'end' };
}

/** A worker's label, long for wide screens and short for phones. */
export function workerTags(state: WorkerState, offset: number | null, i: number): { long: string; short: string } {
  if (state === 'down') return { long: `worker ${i + 1} stopped`, short: `w${i + 1} off` };
  if (offset === null) return { long: `worker ${i + 1}`, short: `w${i + 1}` };
  return { long: `worker ${i + 1} · ${pad(offset)}`, short: `w${i + 1} ${pad(offset)}` };
}

/** The share group's workers. */
export const WORKER = { w: 112, h: 40, y: 300 } as const;
export const WORKERS = [56, 188, 320] as const;

/** The dead letters, in the bottom right corner. */
export const DEAD = { x: 500, y: 292, w: 176, h: 56 } as const;

/** Where a raindrop starts, from its lane between 0 and 1, and where it lands. */
export function dropPath(lane: number): { x0: number; y0: number; x1: number; y1: number } {
  const head = cellMid(CELLS - 1);
  return { x0: head - 150 + lane * 190, y0: 6, x1: head + (lane - 0.5) * 18, y1: ROW_Y - 4 };
}

/** A worker's line up to the record it holds in slot `i`, shifted `dx` while the row slides. */
export function workerRoute(worker: number, i: number, dx = 0): string {
  const x0 = WORKERS[worker] + WORKER.w / 2;
  const lane = READER_Y + 30 + worker * 8;
  const x1 = cellMid(i) + dx;
  return `M${x0} ${WORKER.y} V${lane} H${x1.toFixed(1)} V${ROW_Y + CELL.h}`;
}

/** The seed the diagram plays, and how far it runs before the first frame. */
export const SEED = 7;
export const WARMUP_STEPS = 260;

export interface Slot {
  readonly offset: number;
  readonly state: RecordState | 'gone';
}

export interface Scene {
  readonly head: number;
  readonly reader: number;
  /** The reader's slot, clamped to the row. */
  readonly readerSlot: number;
  readonly slots: readonly Slot[];
  readonly workers: readonly { state: WorkerState; offset: number | null; slot: number | null }[];
  readonly dead: number;
  readonly acked: number;
  readonly redelivered: number;
}

/** What the diagram shows for the model as it is now. */
export function scene(sim: LogSim): Scene {
  const first = sim.head - CELLS;
  const slotOf = (offset: number) => {
    const i = offset - first;
    return i >= 0 && i < CELLS ? i : null;
  };
  return {
    head: sim.head - 1,
    reader: sim.reader,
    readerSlot: Math.max(0, Math.min(CELLS - 1, sim.reader - first)),
    slots: Array.from({ length: CELLS }, (_, i) => {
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

