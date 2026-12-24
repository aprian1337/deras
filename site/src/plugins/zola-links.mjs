// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Rewrites links between pages, written `@/docs/how-it-works/overview.md#the-log` as the
// reference generators in crates/ write them, to the page's URL. A link that names anything
// else is left alone, so the link validator reports it when it is broken.

/** @param {string} target @returns {string | null} */
export function zolaTarget(target) {
  const match = /^@\/(docs(?:\/[^#?]*?)?)\/?(?:_index)?\.md(#.*)?$/.exec(target);
  if (!match) return null;
  return `/${match[1]}/${match[2] ?? ''}`;
}

/** A Sätteri mdast plugin. */
export const zolaLinks = {
  name: 'deras-zola-links',
  /** @param {{ url: string }} node @param {any} ctx */
  link(node, ctx) {
    const url = zolaTarget(node.url);
    if (url) ctx.setProperty(node, 'url', url);
  },
  /** @param {{ url: string }} node @param {any} ctx */
  definition(node, ctx) {
    const url = zolaTarget(node.url);
    if (url) ctx.setProperty(node, 'url', url);
  },
};
