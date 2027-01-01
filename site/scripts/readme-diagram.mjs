// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Writes the architecture picture of the README, assets/architecture-light.svg and -dark.svg,
// from the one on the site. GitHub shows a picture without the page's styles, so each of the
// two carries its own: src/styles/diagrams.css with the colors of one theme filled in.
//
// Usage: node scripts/readme-diagram.mjs

import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const site = new URL('../', import.meta.url);
const read = (/** @type {string} */ path) => readFileSync(new URL(path, site), 'utf8');

/** What the README's picture says, for those who do not see it. */
const label =
  'The architecture of Deras: clients, a cluster of nodes with one thread per core, object storage, and one log read as a stream and as a queue';

/** @param {string} css @param {string} selector @returns {Record<string, string>} */
function variables(css, selector) {
  const start = css.indexOf(`${selector} {`);
  if (start < 0) throw new Error(`no ${selector} in the styles`);
  const block = css.slice(start, css.indexOf('}', start));
  return Object.fromEntries([...block.matchAll(/(--[\w-]+):\s*([^;]+);/g)].map((m) => [m[1], m[2]]));
}

/** @param {'light' | 'dark'} theme @returns {string} */
export function readmeDiagram(theme) {
  const css = read('src/styles/diagrams.css');
  const values = { ...variables(read('src/styles/tokens.css'), ':root'), ...variables(css, ':root') };
  if (theme === 'dark') Object.assign(values, variables(css, ":root[data-theme='dark']"));
  /** @param {string} text @returns {string} */
  const fill = (text) =>
    text.replace(/var\((--[\w-]+)\)/g, (_, name) => {
      if (!(name in values)) throw new Error(`${name} has no value`);
      return fill(values[name]);
    });

  const rules = css.split('\n').filter((line) => line.startsWith('.dg '));
  const style = fill(rules.map((line) => `    ${line.slice(4)}`).join('\n'));
  const svg = read('src/diagrams/architecture.svg');
  const [, width, height] = /viewBox="0 0 (\d+) (\d+)"/.exec(svg)?.map(Number) ?? [];
  const body = svg.slice(svg.indexOf('>') + 1);
  const [w, h] = [width + 48, height + 48];
  return (
    `<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="-24 -24 ${w} ${h}" role="img" aria-label="${label}">\n` +
    `  <style>\n${style}\n  </style>\n` +
    `  <rect x="-24" y="-24" width="${w}" height="${h}" rx="16" fill="${fill('var(--dg-panel)')}"/>${body}`
  );
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  for (const theme of /** @type {const} */ (['light', 'dark'])) {
    writeFileSync(new URL(`../assets/architecture-${theme}.svg`, site), readmeDiagram(theme));
  }
}
