// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The landing page's model: run with `npm test` (Node's test runner strips the types).

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DELIVERY_LIMIT, LogSim, STEP_MS, trace } from '../src/scripts/logsim/sim.ts';

const run = (sim: LogSim, ms: number) => {
  const events = [];
  for (let t = 0; t < ms; t += STEP_MS) events.push(...sim.step());
  return events;
};

test('a seed always plays the same way', () => {
  assert.equal(trace(7, 4000), trace(7, 4000));
  assert.notEqual(trace(7, 4000), trace(8, 4000));
});

test('offsets are dense and in landing order', () => {
  const sim = new LogSim(1);
  const landed = run(sim, 60_000).filter((e) => e.kind === 'land').map((e) => e.offset);
  assert.ok(landed.length > 50, `only ${landed.length} records landed`);
  landed.forEach((offset, i) => assert.equal(offset, landed[0] + i));
  assert.equal(sim.head, landed.at(-1)! + 1);
});

test('the stream reader reads every offset in order and never passes the head', () => {
  const sim = new LogSim(2, { history: 0 });
  let expected = 0;
  for (let t = 0; t < 90_000; t += STEP_MS) {
    for (const event of sim.step()) {
      if (event.kind === 'seek') expected = event.offset;
      if (event.kind === 'read') {
        assert.equal(event.offset, expected);
        expected += 1;
      }
    }
    assert.ok(sim.reader <= sim.head);
  }
});

test('every record is settled exactly once: acknowledged or dead-lettered with a reason', () => {
  const sim = new LogSim(3, { history: 0 });
  const settled = new Map<number, string>();
  for (const event of run(sim, 120_000)) {
    if (event.kind === 'ack' || event.kind === 'dead') {
      assert.ok(!settled.has(event.offset), `offset ${event.offset} settled twice`);
      settled.set(event.offset, event.kind);
    }
    if (event.kind === 'dead') assert.match(event.reason, /^delivered \d+ times, last /);
  }
  assert.ok([...settled.values()].includes('dead'), 'no record reached the dead letters');
  for (const record of sim.records) {
    if (record.state === 'acked' || record.state === 'dead') assert.ok(settled.has(record.offset));
  }
});

test('a record is delivered at most the delivery limit, and only to one worker at a time', () => {
  const sim = new LogSim(4, { history: 0 });
  const holder = new Map<number, number>();
  for (const event of run(sim, 120_000)) {
    if (event.kind === 'deliver') {
      assert.ok(event.delivery <= DELIVERY_LIMIT);
      assert.ok(!holder.has(event.offset), `offset ${event.offset} delivered while held`);
      holder.set(event.offset, event.worker);
    }
    if (event.kind === 'ack' || event.kind === 'fail' || event.kind === 'expire') holder.delete(event.offset);
  }
});

test("a crashed worker's record goes to another worker once its lease runs out", () => {
  const sim = new LogSim(5, { history: 0, autoCrash: false });
  run(sim, 3000);
  const busy = sim.workers.find((w) => w.state === 'busy');
  assert.ok(busy && busy.offset !== null);
  const offset = busy.offset;
  sim.crash(busy.id);
  const events = run(sim, 4000);
  assert.ok(events.some((e) => e.kind === 'expire' && e.offset === offset));
  assert.ok(events.some((e) => e.kind === 'deliver' && e.offset === offset && e.worker !== busy.id));
});

test('memory stays bounded over a long run', () => {
  const sim = new LogSim(6);
  run(sim, 30 * 60_000);
  assert.ok(sim.records.length < 200, `${sim.records.length} records held`);
  assert.ok(sim.drops.length < 20);
});
