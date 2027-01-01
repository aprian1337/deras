// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The diagrams of the docs: run with `npm test`. How they look is checked by eye.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { diagramHtml, diagramName } from '../src/plugins/diagrams.mjs';
import { readmeDiagram } from '../scripts/readme-diagram.mjs';

const site = new URL('../', import.meta.url);
const read = (path: string) => readFileSync(new URL(path, site), 'utf8');
const names = readdirSync(new URL('src/diagrams/', site)).map((file) => file.replace(/\.svg$/, ''));
const pages = readdirSync(new URL('content/docs/', site), { recursive: true, encoding: 'utf8' })
  .filter((path) => path.endsWith('.md'))
  .map((path) => read(`content/docs/${path}`));
const shown = new Set(
  pages.flatMap((page) => [...page.matchAll(/^!\[.+\]\((.+)\)$/gm)].map((match) => diagramName(match[1]))),
);

test('every diagram is on a page, and every one on a page exists', () => {
  const wanted = names.filter((name) => !name.endsWith('-narrow'));
  assert.deepEqual([...shown].filter((name) => name !== null).sort(), wanted.sort());
});

test('a diagram has only classes that the styles know, and no style of its own', () => {
  const known = new Set([...read('src/styles/diagrams.css').matchAll(/\.([a-z][a-z0-9-]*)/g)].map((match) => match[1]));
  for (const name of names) {
    const svg = read(`src/diagrams/${name}.svg`);
    for (const [, classes] of svg.matchAll(/class="([^"]*)"/g)) {
      for (const one of classes.split(' ')) assert.ok(known.has(one), `${name} has the class ${one}`);
    }
    // The page's policy refuses style attributes, and the same id twice on a page breaks links.
    assert.doesNotMatch(svg, / (style|fill|stroke|id)=/, name);
  }
});

test('a diagram says in words what it shows', () => {
  const html = diagramHtml('queue-message', 'A "message" & its way');
  assert.match(html, /^<figure class="diagram" data-pagefind-ignore><svg class="dg" role="img" aria-label="A &quot;message&quot; &amp; its way" /);
  assert.doesNotMatch(html, /\n/);
});

test('phones get the narrow drawing where there is one', () => {
  const html = diagramHtml('architecture', 'The architecture');
  assert.match(html, /class="dg on-wide wide"/);
  assert.match(html, /class="dg on-narrow"/);
});

test('the picture in the README is the one on the site', () => {
  for (const theme of ['light', 'dark'] as const) {
    const fix = 'run `node scripts/readme-diagram.mjs` in site/';
    assert.equal(read(`../assets/architecture-${theme}.svg`), readmeDiagram(theme), fix);
  }
});
