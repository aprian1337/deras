// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Puts the diagrams in src/diagrams/ into the pages that show them. A page names one as an
// image in a paragraph of its own:
//
//     ![What the picture says, in words](@/diagrams/queue-message.svg)
//
// The SVG goes into the page itself, so its classes (src/styles/diagrams.css) take the page's
// fonts and follow its theme, which a picture in an <img> could not. If there is a second
// drawing named `<name>-narrow.svg`, phones get that one.

import { existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const folder = new URL('../diagrams/', import.meta.url);

/** @param {string} target @returns {string | null} The diagram's name. */
export function diagramName(target) {
  return /^@\/diagrams\/([a-z][a-z-]*)\.svg$/.exec(target)?.[1] ?? null;
}

/** @param {string} text */
const escape = (text) => text.replaceAll('&', '&amp;').replaceAll('"', '&quot;').replaceAll('<', '&lt;');

/** @param {string} name @param {string} alt @param {string} className */
function drawing(name, alt, className) {
  const svg = readFileSync(new URL(`${name}.svg`, folder), 'utf8');
  const width = /viewBox="0 0 (\d+) /.exec(svg)?.[1];
  const open = `<svg class="${className}${Number(width) > 400 ? ' wide' : ''}" role="img" aria-label="${escape(alt)}"`;
  return svg.replace('<svg xmlns="http://www.w3.org/2000/svg"', open).replace(/\n\s*/g, '');
}

/** @param {string} name @param {string} alt @returns {string} The HTML of a diagram. */
export function diagramHtml(name, alt) {
  const narrow = `${name}-narrow`;
  if (!existsSync(fileURLToPath(new URL(`${narrow}.svg`, folder)))) {
    return `<figure class="diagram" data-pagefind-ignore>${drawing(name, alt, 'dg')}</figure>`;
  }
  const both = drawing(name, alt, 'dg on-wide') + drawing(narrow, alt, 'dg on-narrow');
  return `<figure class="diagram" data-pagefind-ignore>${both}</figure>`;
}

/** A Sätteri mdast plugin. */
export const diagrams = {
  name: 'deras-diagrams',
  /** @param {{ url: string, alt?: string | null }} node @param {any} ctx */
  image(node, ctx) {
    const name = diagramName(node.url);
    if (!name) return;
    if (!node.alt) throw new Error(`the diagram ${name} has no text that says what it shows`);
    const paragraph = ctx.parent(node);
    if (paragraph?.type !== 'paragraph' || paragraph.children.length !== 1) {
      throw new Error(`the diagram ${name} needs a paragraph of its own`);
    }
    ctx.replaceNode(paragraph, { rawHtml: diagramHtml(name, node.alt) });
  },
};
