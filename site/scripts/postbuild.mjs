// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Runs after `astro build` on the output in dist/:
//
// 1. Moves the colors of highlighted code from style attributes to a stylesheet, because
//    each different one would be a hash in the policy, and Cloudflare takes 2,000
//    characters in a line of _headers.
// 2. Writes the Content-Security-Policy into dist/_headers. Inline scripts, inline style
//    blocks, and style attributes are allowed by their SHA-256 hash only, so nothing a page
//    did not ship can run.
// 3. Checks every internal link and anchor, and that no page loads anything from another
//    origin. A failure lists every problem and exits 1.
//
// Usage: node scripts/postbuild.mjs [--check-only]

import { createHash } from 'node:crypto';
import { readdirSync, readFileSync, writeFileSync, existsSync, statSync } from 'node:fs';
import { join, relative, dirname, posix } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseDocument, DomUtils } from 'htmlparser2';

const dist = join(dirname(fileURLToPath(import.meta.url)), '..', 'dist');
const checkOnly = process.argv.includes('--check-only');

/** @param {string} dir @returns {string[]} */
function files(dir) {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    return entry.isDirectory() ? files(path) : [path];
  });
}

/**
 * Gives each pair of colors that Expressive Code sets on a token a class instead. The
 * selectors are those of its own stylesheet: the first color is for the dark theme, the
 * second for the light one.
 */
function colorsToStylesheet() {
  const token = /<span style="--0:#([0-9a-f]{6});--1:#([0-9a-f]{6})">/gi;
  /** @type {Map<string, string>} */
  const rules = new Map();
  const colored = new Map();
  for (const path of pages) {
    const before = readFileSync(path, 'utf8');
    const after = before.replace(token, (_, dark, light) => {
      const name = `tk-${dark}-${light}`.toLowerCase();
      const [night, day] = [`{color:#${dark}}`, `{color:#${light}}`];
      rules.set(
        name,
        `.expressive-code .ec-line .${name}${night}` +
          `@media (prefers-color-scheme:light){:root:not([data-theme]) .expressive-code:not([data-theme]) .ec-line .${name}${day}}` +
          `:root[data-theme='light'] .expressive-code:not([data-theme='dark']) .ec-line .${name},` +
          `.expressive-code[data-theme='light'] .ec-line .${name}${day}`,
      );
      return `<span class="${name}">`;
    });
    if (after !== before) colored.set(path, after);
  }
  const css = [...rules.keys()].sort().map((name) => rules.get(name)).join('\n');
  const file = `/_astro/tokens.${createHash('sha256').update(css).digest('hex').slice(0, 8)}.css`;
  if (colored.size > 0) writeFileSync(join(dist, file), css);
  for (const [path, html] of colored) {
    const link = /<link rel="stylesheet" href="\/_astro\/ec\.[^>]*>/;
    if (!link.test(html)) {
      console.error(`${path}: highlighted code without the stylesheet of Expressive Code`);
      process.exit(1);
    }
    writeFileSync(path, html.replace(link, (found) => `${found}<link rel="stylesheet" href="${file}"/>`));
  }
}

const sha256 = (/** @type {string} */ text) => `'sha256-${createHash('sha256').update(text, 'utf8').digest('base64')}'`;

const pages = files(dist).filter((path) => path.endsWith('.html'));
if (!checkOnly) colorsToStylesheet();
const scriptHashes = new Set();
const styleHashes = new Set();
const attributeHashes = new Set();
/** @type {Map<string, Set<string>>} ids per page, keyed by URL path */
const anchors = new Map();
/** @type {{ from: string, href: string }[]} */
const links = [];
const problems = [];

for (const path of pages) {
  const url = `/${relative(dist, path).split('\\').join('/')}`.replace(/index\.html$/, '');
  const document = parseDocument(readFileSync(path, 'utf8'));
  const ids = new Set();
  for (const element of DomUtils.findAll(() => true, document.children)) {
    const { name, attribs } = element;
    if (attribs.id) ids.add(attribs.id);
    if (name === 'a' && attribs.name) ids.add(attribs.name);
    if (attribs.style !== undefined) attributeHashes.add(sha256(attribs.style));
    const handlers = Object.keys(attribs).filter((key) => key.startsWith('on'));
    if (handlers.length > 0) problems.push(`${url}: <${name}> has an inline event handler (${handlers.join(', ')})`);
    if (name === 'script') {
      if (attribs.src) {
        if (/^(https?:)?\/\//.test(attribs.src)) problems.push(`${url}: script from another origin: ${attribs.src}`);
      } else if (!attribs.type || attribs.type === 'module' || attribs.type === 'text/javascript') {
        scriptHashes.add(sha256(DomUtils.textContent(element)));
      }
    }
    if (name === 'style') styleHashes.add(sha256(DomUtils.textContent(element)));
    if (name === 'link' && /^(https?:)?\/\//.test(attribs.href ?? '') && attribs.rel !== 'canonical' && attribs.rel !== 'sitemap') {
      problems.push(`${url}: <link rel="${attribs.rel}"> to another origin: ${attribs.href}`);
    }
    if ((name === 'img' || name === 'source') && /^(https?:)?\/\//.test(attribs.src ?? '')) {
      problems.push(`${url}: image from another origin: ${attribs.src}`);
    }
    if (name === 'a' && attribs.href) links.push({ from: url, href: attribs.href });
  }
  anchors.set(url, ids);
}

// Internal links: the target page exists, and so does the anchor on it.
for (const { from, href } of links) {
  if (/^[a-z][a-z0-9+.-]*:/i.test(href) || href.startsWith('//')) continue;
  const [rawPath, hash] = href.split('#', 2);
  const path = rawPath.split('?')[0];
  const target = path === '' ? from : path.startsWith('/') ? path : posix.join(posix.dirname(`${from}x`), path);
  let page = target;
  if (!anchors.has(page)) {
    const file = join(dist, decodeURIComponent(target));
    if (existsSync(file) && statSync(file).isFile()) {
      if (hash) problems.push(`${from}: link to ${href}: anchors only work on pages`);
      continue;
    }
    if (!target.endsWith('/') && anchors.has(`${target}/`)) {
      problems.push(`${from}: link to ${href} is missing its trailing slash`);
      continue;
    }
    problems.push(`${from}: link to ${href}: no such page`);
    continue;
  }
  if (hash && !anchors.get(page)?.has(decodeURIComponent(hash))) {
    problems.push(`${from}: link to ${href}: no element with id "${hash}" on ${page}`);
  }
}

if (problems.length > 0) {
  console.error(`${problems.length} problem(s) in the built site:\n${problems.map((p) => `  ${p}`).join('\n')}`);
  process.exit(1);
}

const policy = [
  "default-src 'none'",
  `script-src 'self' 'wasm-unsafe-eval' ${[...scriptHashes].sort().join(' ')}`,
  `style-src 'self' ${[...styleHashes].sort().join(' ')}`,
  `style-src-attr 'unsafe-hashes' ${[...attributeHashes].sort().join(' ')}`,
  "img-src 'self' data:",
  "font-src 'self'",
  "connect-src 'self'",
  "base-uri 'none'",
  "form-action 'self'",
  "frame-ancestors 'none'",
  'upgrade-insecure-requests',
].join('; ');

// What Cloudflare refuses a deployment for.
const longest = 2000 - '  Content-Security-Policy: '.length;
if (policy.length > longest) {
  console.error(`the Content-Security-Policy has ${policy.length} characters; Cloudflare takes ${longest}`);
  process.exit(1);
}

if (!checkOnly) {
  const headersPath = join(dist, '_headers');
  const headers = readFileSync(headersPath, 'utf8');
  if (!headers.includes('{{content-security-policy}}')) {
    console.error('dist/_headers has no {{content-security-policy}} placeholder');
    process.exit(1);
  }
  writeFileSync(headersPath, headers.replace('{{content-security-policy}}', policy));
}
console.log(
  `checked ${pages.length} pages and ${links.length} links; CSP allows ${scriptHashes.size} inline scripts, ` +
    `${styleHashes.size} style blocks, and ${attributeHashes.size} style attributes by hash`,
);
