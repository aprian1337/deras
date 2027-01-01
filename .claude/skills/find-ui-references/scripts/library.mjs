#!/usr/bin/env node
// A searchable library of references, and a way to combine them into directions nobody has used yet.
//
//   node library.mjs brief "booking app for a barbershop"
//   node library.mjs search "ticket queue" --in worlds,products
//   node library.mjs show flight-strips
//
// No packages and no network. Node 20 or newer.

import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const folder = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../library");
const sets = ["kinds", "worlds", "products", "compositions", "fonts", "twists", "galleries", "wild"];
const lib = Object.fromEntries(sets.map((name) => [name, JSON.parse(readFileSync(path.join(folder, `${name}.json`), "utf8"))]));

const help = `Usage:
  library.mjs brief "<product, in English>" [--directions 3] [--seed text] [--log file|none] [--json]
  library.mjs search "<words>" [--in ${sets.slice(0, 5).join(",")}] [--limit 4] [--json]
  library.mjs show <id>

brief    What everybody does for this kind of product, and directions that differ in world, layout, color and type.
         Run it again for new ones: what you have seen is kept in .ui/library-log.json and not repeated.
search   Find references by meaning: a mood, an object, an industry, a problem.
         Add --in wild for thousands of further things known by name, kind and link only.
show     Everything about one reference, with its source.`;

function fail(message) {
  console.error(message);
  process.exit(2);
}

// ---------- search ----------

const stop = new Set("a an and app application at by for from in into is it its like make my new of on or our page site software system that the their this to tool web website with want your need online modern beautiful nice good simple landing build design ui ux small online someone who runs people customer customers user users their them they when where one see know follow turn turns show shows".split(" "));
const stem = (word) => word.length > 4 ? word.replace(/ies$/, "y").replace(/(ss|sh|ch|x)es$/, "$1").replace(/([^s])s$/, "$1").replace(/ing$/, "") : word.replace(/([^s])s$/, "$1");
const words = (text) => (text.toLowerCase().match(/[a-z0-9]+/g) ?? []).filter((w) => !stop.has(w)).map(stem);
const flat = (value) => typeof value === "string" ? value : value && typeof value === "object" ? Object.entries(value).map(([k, v]) => (Array.isArray(value) ? flat(v) : `${k} ${flat(v)}`)).join(" ") : "";

// BM25. Names and tags count more than running text.
function indexOf(items) {
  const docs = items.map((item) => {
    const { source, url, ...rest } = item;
    return [...words(flat(rest)), ...words(`${item.name} ${flat(item.tags ?? [])}`).flatMap((w) => [w, w, w])];
  });
  const mean = docs.reduce((sum, d) => sum + d.length, 0) / docs.length;
  const seen = new Map();
  for (const doc of docs) for (const word of new Set(doc)) seen.set(word, (seen.get(word) ?? 0) + 1);
  return (query) => {
    const terms = [...new Set(words(query))];
    return items.map((item, i) => {
      let score = 0;
      for (const term of terms) {
        const count = docs[i].filter((w) => w === term).length;
        if (!count) continue;
        const rarity = Math.log(1 + (items.length - seen.get(term) + 0.5) / (seen.get(term) + 0.5));
        score += (rarity * count * 2.2) / (count + 1.2 * (0.25 + (0.75 * docs[i].length) / mean));
      }
      return { item, score };
    }).filter((hit) => hit.score > 0).sort((a, b) => b.score - a.score);
  };
}

// ---------- color ----------

const rgb = (hex) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16));
function hsl(hex) {
  const [r, g, b] = rgb(hex).map((v) => v / 255);
  const max = Math.max(r, g, b), min = Math.min(r, g, b), d = max - min, l = (max + min) / 2;
  if (!d) return { h: 0, s: 0, l, c: 0 };
  const h = max === r ? ((g - b) / d + 6) % 6 : max === g ? (b - r) / d + 2 : (r - g) / d + 4;
  return { h: h * 60, s: d / (1 - Math.abs(2 * l - 1)), l, c: d };
}
const light = (hex) => {
  const [r, g, b] = rgb(hex).map((v) => v / 255).map((v) => (v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};
const contrast = (a, b) => {
  const [hi, lo] = [light(a), light(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
};
const hueGap = (a, b) => { const d = Math.abs(a - b) % 360; return d > 180 ? 360 - d : d; };
// Royal blue is where generated pages already end up, so it may appear but not lead.
const stockBlue = ({ h, s, l }) => h >= 215 && h <= 262 && s > 0.45 && l > 0.25 && l < 0.7;
// So does cream paper.
const cream = ({ h, l, c }) => h >= 20 && h <= 65 && l > 0.68 && c < 0.4;
const canLead = (color) => color.c > 0.18 && color.l > 0.12 && color.l < 0.88 && !stockBlue(color) && !cream(color);

// Who leads, who answers, who sparks. Rotating the lead gives one world several different pages.
function palette(world, random, taken) {
  const all = Object.entries(world.colors).map(([name, hex]) => ({ name, hex, ...hsl(hex) }));
  const strong = all.filter(canLead);
  const free = strong.filter((c) => taken.every((t) => t === null || hueGap(t, c.h) >= 40));
  const lead = pick(free, random) ?? (taken.includes(null) ? pick(strong, random) : undefined) ?? [...all].sort((a, b) => a.l - b.l)[0];
  const rest = all.filter((c) => c !== lead);
  const partner = [...rest].sort((a, b) => Math.abs(b.l - lead.l) - Math.abs(a.l - lead.l))[0];
  const spark = rest.filter((c) => c !== partner).sort((a, b) => b.c - a.c)[0];
  const best = [...all.map((c) => c.hex), "#ffffff", "#000000"].map((hex) => ({ hex, ratio: contrast(hex, lead.hex) }));
  const own = best.slice(0, -2).filter((c) => c.ratio >= 4.5).sort((a, b) => b.ratio - a.ratio)[0];
  const text = own ?? best.slice(-2).sort((a, b) => b.ratio - a.ratio)[0];
  return { hue: lead.c > 0.18 ? lead.h : null, lead, partner, spark, text: text.hex, ratio: text.ratio, others: rest.filter((c) => c !== partner && c !== spark) };
}

// ---------- chance, with a memory ----------

function randomFrom(seed) {
  let state = 2166136261;
  for (const char of seed) state = Math.imul(state ^ char.charCodeAt(0), 16777619);
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const pick = (list, random) => list[Math.floor(random() * list.length)];
const readLog = (file) => { try { return JSON.parse(readFileSync(file, "utf8")); } catch { return []; } };

// ---------- brief ----------

function brief(request, { directions = 3, seed = `${Date.now()}${Math.random()}`, logFile = ".ui/library-log.json" } = {}) {
  // The request is part of the seed, so two products never draw the same leads from one seed.
  const random = randomFrom(`${seed} ${request}`);
  // "Plant shop" is about plants first. Kinds that fit any trade only win when nothing more exact does.
  const hits = indexOf(lib.kinds.map(({ id, name, tags, things }) => ({ id, name, tags, things })))(request).map((hit) => ({ ...hit, item: lib.kinds.find((k) => k.id === hit.item.id) })).map((hit) => ({ ...hit, score: hit.item.general ? hit.score * 0.5 : hit.score })).sort((a, b) => b.score - a.score);
  const kind = hits[0]?.item;
  // Matching only in the description, or on one of several topics, is a guess.
  const asked = [...new Set(words(request))];
  const own = new Set(kind ? words(`${kind.name} ${kind.tags.join(" ")}`) : []);
  const loose = kind !== undefined && asked.filter((w) => own.has(w)).length / asked.length < 0.3;
  const second = hits[1]?.score > hits[0]?.score * 0.6 && !hits[1].item.general ? hits[1].item : undefined;
  const log = logFile === "none" ? [] : readLog(logFile);
  const used = new Set(log.flatMap((entry) => entry.ids));
  // Something unseen, or anything once everything has been seen.
  const fresh = (list) => { const left = list.filter((item) => !used.has(item.id)); return left.length ? left : list; };
  const take = (list) => { const item = pick(fresh(list), random); if (item) used.add(item.id); return item; };

  const topic = `${request} ${kind?.tags.join(" ") ?? ""}`;
  const byId = (set, ids) => ids.map((id) => lib[set].find((item) => item.id === id)).filter(Boolean);
  const related = indexOf(lib.worlds)(topic).slice(0, 24).map((hit) => hit.item);
  const relatedIds = new Set(related.map((w) => w.id));
  const homeIds = [...(kind?.worlds ?? []), ...(second?.worlds ?? [])];
  const home = homeIds.length ? byId("worlds", homeIds) : related;
  const products = byId("products", [...(kind?.products ?? []), ...(second?.products ?? [])]);
  const layouts = indexOf(lib.compositions)(topic).map((hit) => hit.item);
  const kin = [...new Set([...products, ...indexOf(lib.products)(topic).map((hit) => hit.item)])].slice(0, 8);

  const sources = [
    { distance: "close", why: "A world that fits this product, though few competitors use it.", list: home },
    { distance: "next door", why: "A world that solved the same problem in another trade.", list: related.filter((w) => !homeIds.includes(w.id)) },
    { distance: "far away", why: "Nothing to do with this product. Find the one point where the two really match, or roll again.", list: lib.worlds.filter((w) => !relatedIds.has(w.id) && !homeIds.includes(w.id)) },
  ];

  const families = [], hues = [], ids = [], result = [];
  for (let i = 0; i < directions; i++) {
    const { distance, why, list } = sources[i % 3];
    // Different family and different leading hue from the directions before it, as far as the list allows.
    const fits = (w) => !families.includes(w.family);
    const canDiffer = (w) => Object.values(w.colors).map(hsl).some((c) => canLead(c) && hues.every((h) => h === null || hueGap(h, c.h) >= 40));
    const pool = list.length ? list : lib.worlds;
    const unseen = pool.filter((w) => !used.has(w.id));
    const anywhere = lib.worlds.filter((w) => !used.has(w.id));
    const world = take([
      unseen.filter((w) => fits(w) && canDiffer(w)),
      anywhere.filter((w) => fits(w) && canDiffer(w)), // Being different matters more than being close.
      anywhere.filter(canDiffer),
      anywhere,
      pool,
    ].find((l) => l.length));
    const colors = palette(world, random, hues);
    families.push(world.family);
    hues.push(colors.hue);

    // The first two directions get a layout known to suit such a task. The third may be anything.
    const suited = layouts.filter((l) => !used.has(l.id)).slice(0, 6);
    const layout = take(i % 3 < 2 && suited.length ? suited : lib.compositions);
    const twist = take(lib.twists);
    const product = take(kin.length ? kin : lib.products);
    ids.push(world.id, layout.id, twist.id, product.id);
    result.push({ distance, why, world, layout, twist, product, colors });
  }

  // A few leads nobody has described, so the agent has to go and look for itself.
  const sparks = [];
  for (let i = 0; i < 3; i++) {
    const spark = take(lib.wild.filter((w) => !sparks.some((s) => s.kind === w.kind)));
    sparks.push(spark);
    ids.push(spark.id);
  }

  if (logFile !== "none") {
    mkdirSync(path.dirname(path.resolve(logFile)), { recursive: true });
    writeFileSync(logFile, JSON.stringify([...log, { request, seed, ids }], null, 1) + "\n");
  }
  return { request, seed, kind, loose, second, directions: result, sparks, galleries: lib.galleries.filter((g) => g.url.includes("{q}")).map((g) => ({ ...g, url: g.url.replace("{q}", encodeURIComponent(kind?.name.split(",")[0].toLowerCase() ?? request)) })) };
}

function briefText(b) {
  const out = [`# ${b.request}`, ""];
  if (b.kind) {
    if (b.loose) out.push(`**Loose match:** the closest kind in the library is "${b.kind.name}", and that may not be this product. If the lines below miss what it is really for, ignore them and the directions, and start from what only this product can show.`);
    out.push(`**What everybody does. Do it much better, or do something else:** ${b.kind.usual}.`);
    if (b.second) out.push(`**And for ${b.second.name.toLowerCase()}:** ${b.second.usual}.`);
    out.push(`**Things from its real world:** ${[...new Set([...b.kind.things, ...(b.second?.things ?? [])])].join(", ")}.`);
    out.push(`**A first screen only this product could have:** ${b.kind.hero}.${b.second ? ` Or: ${b.second.hero}.` : ""}`);
  } else out.push("No kind of product in the library matches these words, so the first direction is not a close one. Try plainer English, or write down yourself what everybody does for this product, five real things from its world, and a first screen only it could have.");
  b.directions.forEach((d, i) => {
      out.push("", `## ${i + 1}. ${d.world.name} (${d.distance}, \`${d.world.id}\`)`, "", d.why, "",
      `- **World:** ${d.world.look}.`,
      `- **As an interface:** ${d.world.build}.`,
      `- **Layout, ${d.layout.name.toLowerCase()}:** ${d.layout.how}. ${d.layout.detail}.`,
      `- **Twist, ${d.twist.name.toLowerCase()}:** ${d.twist.how}.`,
      `- **Motion:** ${d.world.motion}.`,
      `- **Behave like ${d.product.name}:** ${d.product.lesson}.`,
      `- **Look at the real one:** ${d.world.source}`);
  });
  out.push("", "## Wild leads", "",
    "Only a name and a link. Open one before using it, and look for what it could teach about layout, marks, color or movement.", "",
    ...b.sparks.map((s) => `- ${s.name} (${s.kind}): ${s.source}`));
  out.push("", "## Before you choose", "",
    "This is a shelf of extra references, not a style to follow. The style is yours: color, fonts, material and pictures come from what you found on the internet and chose by looking. Nothing here names a palette or a font for this page, on purpose. Using none of it is fine.", "",
    "1. For each direction, finish this sentence with facts from the product: \"In this world the ___ is our ___.\" If you cannot fill it twice, drop the direction.",
    "2. Mix freely. Keep the world of one and the layout of another. Leave out a twist that costs clarity.",
    "3. Compare them with the plain subject done very well. Pick what a first-time user understands in five seconds and what makes the main task easier. If the plain subject wins, use that.",
    "4. Open the real thing before you use it. A world described in one line is not a reference yet.",
    "", `See what others did: ${b.galleries.map((g) => `[${g.name}](${g.url})`).join(", ")}. Roll again for new directions, or repeat these with \`--seed ${b.seed}\`.`);
  return out.join("\n");
}

// ---------- show ----------

function entryText(item, set) {
  const lines = [`## ${item.name}${item.id ? ` (\`${item.id}\`, ${set})` : ` (${set})`}`];
  for (const [key, value] of Object.entries(item)) {
    if (["id", "name", "tags", "general"].includes(key)) continue;
    const text = key === "colors" ? Object.entries(value).map(([name, hex]) => `${name} \`${hex}\``).join(", ") : Array.isArray(value) ? value.join(", ") : value;
    if (text) lines.push(`- **${key}:** ${text}`);
  }
  if (set === "worlds") lines.push("- Colors are approximate.");
  if (set === "wild") lines.push("- Only a name and a link. Open it before you use it.");
  if (set === "products") lines.push(`- Colors are exact, from that version of the package: https://www.npmjs.com/package/${item.source.replace(/@([^@]+)$/, "/v/$1")}`);
  return lines.join("\n");
}

// ---------- command line ----------

const [command, ...rest] = process.argv.slice(2);
const flags = {}, plain = [];
for (let i = 0; i < rest.length; i++) {
  if (rest[i] === "--json") flags.json = true;
  else if (/^--(in|limit|seed|directions|log)$/.test(rest[i])) {
    if (rest[i + 1] === undefined) fail(`${rest[i]} needs a value\n\n${help}`);
    flags[rest[i].slice(2)] = rest[++i];
  } else if (rest[i].startsWith("--")) fail(`Unknown option ${rest[i]}\n\n${help}`);
  else plain.push(rest[i]);
}
const query = plain.join(" ");
const whole = (name, otherwise, max) => {
  if (flags[name] === undefined) return otherwise;
  const n = Number(flags[name]);
  if (!Number.isInteger(n) || n < 1 || n > max) fail(`--${name} must be a whole number from 1 to ${max}`);
  return n;
};

if (!command || command === "--help" || command === "help") console.log(help);
else if (!query) fail(help);
else if (command === "brief") {
  const b = brief(query, { directions: whole("directions", 3, 6), seed: flags.seed, logFile: flags.log });
  console.log(flags.json ? JSON.stringify(b, null, 2) : briefText(b));
} else if (command === "search") {
  const chosen = flags.in?.split(",") ?? ["worlds", "products", "compositions", "fonts"];
  const wrong = chosen.find((name) => !sets.includes(name));
  if (wrong) fail(`No set called ${wrong}. Sets: ${sets.join(", ")}`);
  const limit = whole("limit", 4, 200);
  const found = chosen.flatMap((set) => indexOf(lib[set])(query).slice(0, limit).map(({ item, score }) => ({ set, score: Number(score.toFixed(2)), ...item })));
  if (flags.json) console.log(JSON.stringify(found, null, 2));
  else if (!found.length) console.log("Nothing found. Describe it with an object, a material, a trade or a feeling.");
  else console.log(found.map(({ set, score, ...item }) => entryText(item, set)).join("\n\n"));
} else if (command === "show") {
  const found = sets.flatMap((set) => lib[set].filter((item) => item.id === query).map((item) => entryText(item, set)));
  if (!found.length) fail(`Nothing with the id ${query}. Use search first.`);
  console.log(found.join("\n\n"));
} else fail(`Unknown command ${command}\n\n${help}`);
