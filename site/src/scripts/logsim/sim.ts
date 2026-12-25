// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// A small, deterministic model of one Deras partition, for the landing page. Producers append
// records to the log; three subscriptions read the same records:
//
// - a stream reader that replays in order from an offset and keeps its own position,
// - a share group whose workers each take one record and acknowledge it or fail. A record that
//   failed waits, twice as long each time, while the ones behind it go on. The lock on a crashed
//   worker's record runs out and hands it to another at once. A record that was delivered as
//   often as the limit allows moves to the dead letters, with the reason,
// - a live tail that follows the head.
//
// Like the project's own simulator, every random choice comes from one seeded generator and
// time only moves in fixed steps, so a seed always plays the same way. Nothing here reads a
// clock: the page calls `step()` from its animation loop.
//
// The model follows the engine in crates/deras-core/src/share, with shorter times and a lower
// limit so that a visitor sees them happen.

/** Milliseconds of simulated time per step. */
export const STEP_MS = 50;
/** How long a record is locked for its worker before the group hands it to someone else. */
export const LOCK_MS = 1600;
/** How long a record waits after its first failure; twice as long after each further one. */
export const RETRY_MS = 1000;
/** Deliveries before a record moves to the dead letters. */
export const DELIVERY_LIMIT = 4;
/** Records the model keeps; older ones that are settled are dropped from memory. */
export const WINDOW = 96;

export type RecordState = 'ready' | 'inflight' | 'waiting' | 'acked' | 'dead';

export interface LogRecord {
  readonly offset: number;
  readonly landedAt: number;
  /** A record whose processing always fails, so it shows the path to the dead letters. */
  readonly poison: boolean;
  state: RecordState;
  /** Deliveries so far. */
  deliveries: number;
  /** The worker holding it, while in flight. */
  worker: number | null;
  /** When the lock runs out, while in flight. */
  lockedUntil: number;
  /** When it can go out again, while waiting. */
  readyAt: number;
}

export interface Drop {
  readonly id: number;
  readonly bornAt: number;
  readonly landsAt: number;
  /** Where across the rain the drop falls, from 0 to 1; only drawing uses it. */
  readonly lane: number;
}

export type WorkerState = 'idle' | 'busy' | 'down';

export interface Worker {
  readonly id: number;
  state: WorkerState;
  offset: number | null;
  doneAt: number;
  downUntil: number;
}

export type SimEvent =
  | { kind: 'land'; at: number; offset: number; lane: number }
  | { kind: 'deliver'; at: number; offset: number; worker: number; delivery: number }
  | { kind: 'ack'; at: number; offset: number; worker: number }
  | { kind: 'fail'; at: number; offset: number; worker: number; wait: number | null }
  | { kind: 'crash'; at: number; worker: number }
  | { kind: 'recover'; at: number; worker: number }
  | { kind: 'expire'; at: number; offset: number; worker: number }
  | { kind: 'dead'; at: number; offset: number; reason: string }
  | { kind: 'read'; at: number; offset: number }
  | { kind: 'seek'; at: number; offset: number };

export interface Totals {
  produced: number;
  acked: number;
  redelivered: number;
  dead: number;
}

/** mulberry32: small, fast, and good enough to pick drops and outcomes. */
export function generator(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export interface SimOptions {
  /** Records already in the log when the model starts, so the stream reader has history. */
  history?: number;
  /** Workers in the share group. */
  workers?: number;
  /** Crash a worker by itself now and then, for visitors who never press the button. */
  autoCrash?: boolean;
}

export class LogSim {
  readonly seed: number;
  now = 0;
  /** The next offset to be written. */
  head = 0;
  readonly records: LogRecord[] = [];
  readonly drops: Drop[] = [];
  readonly workers: Worker[];
  /** The next offset the stream reader reads. */
  reader = 0;
  readonly totals: Totals = { produced: 0, acked: 0, redelivered: 0, dead: 0 };
  /** The newest dead letters, newest first, with their reason. */
  readonly deadLetters: { offset: number; reason: string }[] = [];

  private readonly random: () => number;
  private nextDrop = 0;
  private readAt = 0;
  private caughtUpSince: number | null = null;
  private nextAutoCrash: number;
  private readonly autoCrash: boolean;

  constructor(seed: number, options: SimOptions = {}) {
    this.seed = seed >>> 0;
    this.random = generator(this.seed);
    this.autoCrash = options.autoCrash ?? true;
    this.nextAutoCrash = 9000;
    this.workers = Array.from({ length: options.workers ?? 3 }, (_, id) => ({
      id,
      state: 'idle' as WorkerState,
      offset: null,
      doneAt: 0,
      downUntil: 0,
    }));
    const history = options.history ?? 16;
    for (let i = 0; i < history; i += 1) {
      const record = this.append(-((history - i) * 400));
      record.state = 'acked';
      record.deliveries = 1;
    }
  }

  /** The record at `offset`, if the model still holds it. */
  record(offset: number): LogRecord | undefined {
    const first = this.records[0];
    if (!first) return undefined;
    return this.records[offset - first.offset];
  }

  /** Stops a worker for a few seconds. Its record stays locked until the lock runs out. */
  crash(worker: number): SimEvent[] {
    const target = this.workers[worker];
    if (!target || target.state === 'down') return [];
    target.state = 'down';
    target.downUntil = this.now + 4200;
    return [{ kind: 'crash', at: this.now, worker }];
  }

  /** Advances the model by one step and returns what happened in it. */
  step(): SimEvent[] {
    this.now += STEP_MS;
    const events: SimEvent[] = [];
    this.produce(events);
    this.readStream(events);
    this.runGroup(events);
    this.trim();
    return events;
  }

  private append(at: number): LogRecord {
    const record: LogRecord = {
      offset: this.head,
      landedAt: at,
      poison: this.random() < 0.035,
      state: 'ready',
      deliveries: 0,
      worker: null,
      lockedUntil: 0,
      readyAt: 0,
    };
    this.head += 1;
    this.records.push(record);
    return record;
  }

  private produce(events: SimEvent[]): void {
    // Producers come in waves: a slow swell with bursts on top, so the log is never steady.
    const swell = 0.5 + 0.5 * Math.sin(this.now / 5200 + this.seed);
    const chance = 0.07 + 0.12 * swell;
    if (this.random() < chance) {
      const fall = 650 + this.random() * 450;
      this.drops.push({ id: this.nextDrop, bornAt: this.now, landsAt: this.now + fall, lane: this.random() });
      this.nextDrop += 1;
    }
    // Drops land in the order they reach the log; that order is the offset order.
    this.drops.sort((a, b) => a.landsAt - b.landsAt);
    while (this.drops.length > 0 && this.drops[0].landsAt <= this.now) {
      const drop = this.drops.shift()!;
      const record = this.append(this.now);
      this.totals.produced += 1;
      events.push({ kind: 'land', at: this.now, offset: record.offset, lane: drop.lane });
    }
  }

  private readStream(events: SimEvent[]): void {
    if (this.reader < this.head) {
      this.caughtUpSince = null;
      if (this.now >= this.readAt) {
        events.push({ kind: 'read', at: this.now, offset: this.reader });
        this.reader += 1;
        this.readAt = this.now + 260;
      }
      return;
    }
    // Caught up: after a while, replay recent history from an older offset, as a stream
    // reader can at any time.
    this.caughtUpSince ??= this.now;
    if (this.now - this.caughtUpSince > 7000) {
      const first = this.records[0]?.offset ?? 0;
      this.reader = Math.max(first, this.head - 12);
      this.caughtUpSince = null;
      events.push({ kind: 'seek', at: this.now, offset: this.reader });
    }
  }

  private runGroup(events: SimEvent[]): void {
    if (this.autoCrash && this.now >= this.nextAutoCrash) {
      const candidates = this.workers.filter((w) => w.state === 'busy');
      if (candidates.length > 0) {
        const pick = candidates[Math.floor(this.random() * candidates.length)];
        events.push(...this.crash(pick.id));
      }
      this.nextAutoCrash = this.now + 16000 + this.random() * 8000;
    }

    for (const worker of this.workers) {
      if (worker.state === 'down' && this.now >= worker.downUntil) {
        worker.state = 'idle';
        worker.offset = null;
        events.push({ kind: 'recover', at: this.now, worker: worker.id });
      }
      if (worker.state === 'busy' && worker.offset !== null && this.now >= worker.doneAt) {
        const record = this.record(worker.offset);
        worker.state = 'idle';
        worker.offset = null;
        if (record && record.state === 'inflight' && record.worker === worker.id) {
          record.worker = null;
          if (record.poison || this.random() < 0.06) {
            const wait = record.deliveries < DELIVERY_LIMIT ? RETRY_MS * 2 ** (record.deliveries - 1) : null;
            events.push({ kind: 'fail', at: this.now, offset: record.offset, worker: worker.id, wait });
            if (wait === null) {
              this.bury(record, 'failed', events);
            } else {
              record.state = 'waiting';
              record.readyAt = this.now + wait;
            }
          } else {
            record.state = 'acked';
            this.totals.acked += 1;
            events.push({ kind: 'ack', at: this.now, offset: record.offset, worker: worker.id });
          }
        }
      }
    }

    for (const record of this.records) {
      if (record.state === 'waiting' && this.now >= record.readyAt) record.state = 'ready';
      // A lock runs out when its worker stopped before acknowledging. The group does not know
      // what went wrong, so the record goes to someone else without a wait.
      if (record.state === 'inflight' && this.now >= record.lockedUntil) {
        const worker = record.worker ?? -1;
        record.worker = null;
        events.push({ kind: 'expire', at: this.now, offset: record.offset, worker });
        if (record.deliveries < DELIVERY_LIMIT) record.state = 'ready';
        else this.bury(record, 'lock ran out', events);
      }
    }

    for (const worker of this.workers) {
      if (worker.state !== 'idle') continue;
      const record = this.records.find((r) => r.state === 'ready');
      if (!record) break;
      record.state = 'inflight';
      record.worker = worker.id;
      record.deliveries += 1;
      record.lockedUntil = this.now + LOCK_MS;
      if (record.deliveries > 1) this.totals.redelivered += 1;
      worker.state = 'busy';
      worker.offset = record.offset;
      worker.doneAt = this.now + 450 + this.random() * 900;
      events.push({ kind: 'deliver', at: this.now, offset: record.offset, worker: worker.id, delivery: record.deliveries });
    }
  }

  private bury(record: LogRecord, why: string, events: SimEvent[]): void {
    record.state = 'dead';
    this.totals.dead += 1;
    const reason = `delivered ${record.deliveries} times, last ${why}`;
    this.deadLetters.unshift({ offset: record.offset, reason });
    this.deadLetters.length = Math.min(this.deadLetters.length, 3);
    events.push({ kind: 'dead', at: this.now, offset: record.offset, reason });
  }

  private trim(): void {
    while (this.records.length > WINDOW) {
      const oldest = this.records[0];
      if (oldest.state !== 'acked' && oldest.state !== 'dead') break;
      this.records.shift();
    }
    const first = this.records[0]?.offset ?? this.head;
    if (this.reader < first) this.reader = first;
  }
}

/** A short fingerprint of everything that happened, to show that a seed replays exactly. */
export function trace(seed: number, steps: number): string {
  const sim = new LogSim(seed);
  let hash = 0x811c9dc5;
  for (let i = 0; i < steps; i += 1) {
    for (const event of sim.step()) {
      const text = JSON.stringify(event);
      for (let c = 0; c < text.length; c += 1) {
        hash ^= text.charCodeAt(c);
        hash = Math.imul(hash, 0x01000193);
      }
    }
  }
  return (hash >>> 0).toString(16).padStart(8, '0');
}
