#!/usr/bin/env node
// Reads the code and DESIGN.md without running anything.
//
//   node scan-source.mjs src [more paths] [--design DESIGN.md] [--json]
//
// Exit code: 0 pass, 1 findings to fix, 2 could not run.
import { existsSync, readFileSync, readdirSync, statSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "./browser.mjs";
import { Findings, readConfig } from "./report.mjs";

const { options, positional } = parseArgs(process.argv.slice(2), { values: ["design"], flags: ["json"] });
if (!positional.length) {
  console.error("Usage: node scan-source.mjs <file or folder> [more] [--design DESIGN.md] [--json]");
  process.exit(2);
}
const config = readConfig();
const findings = new Findings();
const EXTENSIONS = /\.(css|scss|less|html|jsx|tsx|js|ts|vue|svelte|astro|mdx|php|erb|blade\.php)$/i;
const SKIP = /(^|[\\/])(node_modules|dist|build|out|coverage|vendor|\.[^\\/.][^\\/]*)([\\/]|$)|\.(min|test|spec|stories|d)\.[a-z]+$/i;

function collect(target, files = []) {
  if (!existsSync(target)) {
    console.error(`No such file or folder: ${target}`);
    process.exit(2);
  }
  if (statSync(target).isDirectory()) {
    for (const entry of readdirSync(target)) {
      const next = path.join(target, entry);
      if (!SKIP.test(entry)) collect(next, files);
    }
  } else if (EXTENSIONS.test(target) && !config.ignore.some((part) => target.includes(part))) {
    files.push(target);
  }
  return files;
}
const files = positional.flatMap((target) => collect(target));
if (!files.length) {
  console.error("Nothing to scan: no style or component files under the given paths.");
  process.exit(2);
}

/** Blanks comments but keeps line numbers. */
const strip = (text) =>
  text
    .replace(/\/\*[\s\S]*?\*\/|<!--[\s\S]*?-->/g, (m) => m.replace(/[^\n]/g, " "))
    .replace(/(^|\s)\/\/.*$/gm, "$1");

const hexOf = (raw) => {
  const h = raw.slice(1).toLowerCase();
  return `#${h.length < 6 ? [...h.slice(0, 3)].map((c) => c + c).join("") : h.slice(0, 6)}`;
};
const colors = new Map();
const radii = new Map();
const durations = new Map();
const sizes = new Map();
const count = (map, key, where) => {
  if (!map.has(key)) map.set(key, []);
  map.get(key).push(where);
};
let animates = false;
let respectsMotion = false;
let focusStyles = false;
const outlineOff = [];

const LINE_RULES = [
  ["tell", "transition-all", "`transition: all` animates layout by accident. Name the properties.", /transition(-property)?:\s*all\b|\btransition-all\b/],
  ["broken", "click-on-div", "A click handler on a plain element. Use a button or a link.", /<(div|span|li|p|img)\b(?![^>]*\brole=)[^>]*\bon(C|c)lick=/],
  ["broken", "image-without-alt", "An image has no alt. Use alt=\"\" when it is decoration.", /<img\b(?!(?:\$\{[^}]*\}|[^>])*\balt\b)(?![^>]*\{\.\.\.)[^>]*>/i],
  ["note", "phone-height", "100vh hides content under phone browser bars. Use 100dvh or 100svh.", /(?<!calc\([^)]*)\b(min-)?height:\s*100vh|\b(min-)?h-screen\b/],
  ["tell", "stock-gradient", "Tailwind's own purple, violet or indigo gradient stops. Mix your own colors, or keep them if they won the comparison.", /\b(from|via|to)-(purple|violet|indigo|fuchsia)-\d{2,3}\b/],
  ["broken", "zoom-blocked", "The viewport tag stops people from zooming in.", /user-scalable\s*=\s*(no|0)|maximum-scale\s*=\s*1\b/i],
];

for (const file of files) {
  const text = strip(readFileSync(file, "utf8"));
  // Attributes are often on their own lines, so tag rules read the whole file.
  for (const [level, rule, message, pattern] of LINE_RULES) {
    for (const match of text.matchAll(new RegExp(pattern.source, `${pattern.flags}g`))) {
      findings.add(level, rule, message, `${file}:${text.slice(0, match.index).split("\n").length}`);
    }
  }
  if (/@keyframes|\banimate-|framer-motion|motion\/react|gsap|\.animate\(/.test(text)) animates = true;
  if (/prefers-reduced-motion|motion-(safe|reduce):|useReducedMotion|MotionConfig/.test(text)) respectsMotion = true;
  if (/:focus-visible|focus-visible:|:focus\b[^{]*\{|focus:ring|focus:outline/.test(text)) focusStyles = true;

  const isStyle = /\.(css|scss|less)$/i.test(file);
  text.split("\n").forEach((line, i) => {
    const where = `${file}:${i + 1}`;
    if (/outline:\s*(none|0)\b|\boutline-none\b/.test(line)) outlineOff.push(where);
    for (const raw of line.match(/(?<![\w&/#-])#(?:[0-9a-f]{8}|[0-9a-f]{6}|[0-9a-f]{3,4})\b(?![\w-])/gi) ?? []) {
      // Outside CSS, "#123" is often an id or an issue number.
      const looksLikeId = raw.length < 7 && !/\d/.test(raw);
      if (isStyle || (!looksLikeId && /["'`\[:(]\s*#[0-9a-f]+/i.test(line))) count(colors, hexOf(raw), where);
    }
    for (const m of line.matchAll(/border-radius:\s*([\d.]+)px|\brounded(?:-[a-z]{1,2})?-\[([\d.]+)px\]/g)) count(radii, +(m[1] ?? m[2]), where);
    for (const m of line.matchAll(/(?:transition|animation)[^;:]*:[^;]*?\b(\d*\.?\d+)(ms|s)\b/g)) count(durations, +m[1] * (m[2] === "s" ? 1000 : 1), where);
    for (const m of line.matchAll(/font-size:\s*([\d.]+)px|\btext-\[([\d.]+)px\]/g)) count(sizes, +(m[1] ?? m[2]), where);
  });
}

if (animates && !respectsMotion) findings.add("broken", "no-reduced-motion", "The code animates but never checks prefers-reduced-motion.", files[0]);
if (outlineOff.length && !focusStyles) outlineOff.forEach((w) => findings.add("broken", "outline-removed", "The focus outline is removed and nothing replaces it.", w));

const smallRadii = [...radii.keys()].filter((r) => r > 0 && r < 100);
if (smallRadii.length > 6) findings.add("tell", "radius-sprawl", "Too many different radii. Pick a scale of 3 to 5.", smallRadii.sort((a, b) => a - b).join(", "));
if (sizes.size > 14) findings.add("note", "type-sprawl", "Many different font sizes. Check them against the type scale.", [...sizes.keys()].sort((a, b) => a - b).join(", "));
const realTimes = [...durations.keys()].filter((d) => d >= 60 && d < 1000);
if (realTimes.length > 7) findings.add("note", "duration-sprawl", "Many different durations. Pick 3 or 4.", realTimes.sort((a, b) => a - b).join(", "));

// The design record.
const designFile = options.design ?? ["DESIGN.md", ".ui/DESIGN.md"].find(existsSync) ?? "DESIGN.md";
if (!existsSync(designFile)) {
  findings.add("tell", "no-design-record", "There is no DESIGN.md, so nobody can tell what was chosen and why.", designFile);
} else {
  const design = readFileSync(designFile, "utf8");
  const start = design.search(/^#+ .*\breferences?\b/im);
  const rest = start < 0 ? "" : design.slice(start);
  const body = rest.slice(rest.indexOf("\n") + 1);
  const next = body.search(/^#{1,2} /m);
  const section = next < 0 ? body : body.slice(0, next);
  const links = new Set((section.match(/https?:\/\/[^\s)|>]+/g) ?? []).map((u) => new URL(u).hostname.replace(/^www\./, "")));
  if (links.size < 2) {
    findings.add("note", "no-references", "DESIGN.md links fewer than two references. Fine if the direction is your own and DESIGN.md says why; otherwise link what you followed and what came from it.", designFile);
  }
  const blanks = design.match(/\bTODO\b|<[a-z][a-z ,']{3,}>/gi) ?? [];
  if (blanks.length) findings.add("tell", "design-record-unfinished", "DESIGN.md still has blanks from the template.", [...new Set(blanks)].slice(0, 4).join(", "));
  const declared = new Set((design.match(/#(?:[0-9a-f]{6}|[0-9a-f]{3})\b/gi) ?? []).map(hexOf));
  if (declared.size >= 3) {
    const stray = [...colors].filter(([hex]) => !declared.has(hex) && !["#ffffff", "#000000"].includes(hex));
    for (const [hex, places] of stray) findings.add("note", "undeclared-color", "Colors in the code that DESIGN.md does not list. Illustrations are fine; interface colors are not.", `${hex} at ${places[0]}${places.length > 1 ? ` and ${places.length - 1} more` : ""}`);
  }
}

if (!options.json) {
  console.log(`Scanned ${files.length} files: ${colors.size} colors, ${radii.size} radii, ${sizes.size} font sizes, ${durations.size} durations`);
}
process.exit(findings.print(config, options.json));
