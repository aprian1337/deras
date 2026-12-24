// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Builds the docs sidebar from the pages on disk: one group per section in the order of the
// section's `weight`, and its pages in the order of theirs. Reading the front matter here
// keeps the order where the pages already state it.

import { readdirSync, readFileSync } from 'node:fs';

/** @param {string} text @param {string} key */
function field(text, key) {
  const front = /^\+\+\+\n([\s\S]*?)\n\+\+\+/.exec(text);
  if (!front) throw new Error('a docs page has no TOML front matter');
  const line = new RegExp(`^${key}\\s*=\\s*(.+)$`, 'm').exec(front[1]);
  if (!line) return undefined;
  const value = line[1].trim();
  return value.startsWith('"') ? JSON.parse(value) : Number(value);
}

/** @param {URL} dir */
export function docsSidebar(dir) {
  const sections = readdirSync(dir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => {
      const base = new URL(`${entry.name}/`, dir);
      const index = readFileSync(new URL('_index.md', base), 'utf8');
      const pages = readdirSync(base)
        .filter((name) => name.endsWith('.md') && name !== '_index.md')
        .map((name) => {
          const text = readFileSync(new URL(name, base), 'utf8');
          return { slug: `docs/${entry.name}/${name.slice(0, -3)}`, weight: field(text, 'weight') ?? 0 };
        })
        .sort((a, b) => a.weight - b.weight || a.slug.localeCompare(b.slug));
      const label = String(field(index, 'title'));
      return {
        label,
        weight: Number(field(index, 'weight') ?? 0),
        // The section's own page, under the section's name, so "Next" and "Previous" say
        // where they lead.
        items: [{ slug: `docs/${entry.name}`, label }, ...pages.map(({ slug }) => ({ slug }))],
      };
    })
    .sort((a, b) => a.weight - b.weight);
  return [{ slug: 'docs', label: 'Introduction' }, ...sections.map(({ label, items }) => ({ label, items }))];
}
