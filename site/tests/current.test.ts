// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The hero's current: run with `npm test`. Only its pure functions are tested here; the canvas
// drawing is checked by eye and by the page checks.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { brightness, riverAt } from '../src/scripts/current.ts';

/** A small seeded generator, so a failure names the values that broke it. */
function* points(seed: number, count: number) {
  let s = seed >>> 0;
  const next = () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 4294967296;
  };
  for (let i = 0; i < count; i += 1) yield { u: next(), v: next(), t: next() * 600, aspect: 0.5 + next() * 2 };
}

test('the river stays inside the field and widens downstream', () => {
  let half = 0;
  for (let v = 0; v <= 1; v += 0.01) {
    const river = riverAt(v);
    assert.ok(river.u - river.half > 0 && river.u + river.half < 1, `river leaves the field at v=${v}`);
    assert.ok(river.half >= half, `river narrows at v=${v}`);
    half = river.half;
  }
});

test('brightness is between 0 and 1 everywhere, at any time', () => {
  for (const p of points(7, 20000)) {
    const light = brightness(p.u, p.v, p.t, p.aspect);
    assert.ok(light >= 0 && light <= 1, `brightness ${light} at ${JSON.stringify(p)}`);
  }
});

test('the same place at the same time is drawn the same way', () => {
  for (const p of points(11, 2000)) {
    assert.equal(brightness(p.u, p.v, p.t, p.aspect), brightness(p.u, p.v, p.t, p.aspect));
  }
});

test('the water is brighter than the banks', () => {
  let water = 0;
  let bank = 0;
  for (let i = 0; i < 400; i += 1) {
    const v = 0.05 + (i / 400) * 0.9;
    const river = riverAt(v);
    water += brightness(river.u, v, i, 1.2);
    bank += brightness(Math.max(0, river.u - river.half * 3), v, i, 1.2);
  }
  assert.ok(water > bank * 2, `water ${water} against banks ${bank}`);
});
