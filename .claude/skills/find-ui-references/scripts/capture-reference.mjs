#!/usr/bin/env node
// Opens real sites and measures how they are built: type, color, shape, spacing and motion.
//
//   node capture-reference.mjs https://example.com [more urls] [--out .ui/references]
//
// Writes screenshots, measurements.json and measurements.md for each one.
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { launchBrowser, open, parseArgs, toUrl } from "./browser.mjs";

const { options, positional } = parseArgs(process.argv.slice(2), { values: ["out", "screens"] });
if (!positional.length) {
  console.error("Usage: node capture-reference.mjs <url> [more urls] [--out dir] [--screens 6]");
  process.exit(2);
}
const outRoot = options.out ?? ".ui/references";
const maxScreens = Number(options.screens ?? 6);

const slug = (url) => {
  const { hostname, pathname } = new URL(url);
  const name = `${hostname.replace(/^www\./, "")}${pathname}`.replace(/\.html?$/, "");
  return name.replace(/[^a-z0-9]+/gi, "-").replace(/^-|-$/g, "").slice(-60) || "page";
};

/** Runs in the page. Everything is read from computed styles, so it works on any framework. */
function measure() {
  const canvas = document.createElement("canvas").getContext("2d", { willReadFrequently: true });
  canvas.canvas.width = canvas.canvas.height = 1;
  const seen = new Map();
  const hex = (color) => {
    if (!seen.has(color)) {
      canvas.clearRect(0, 0, 1, 1);
      canvas.fillStyle = color;
      canvas.fillRect(0, 0, 1, 1);
      const [r, g, b, a] = canvas.getImageData(0, 0, 1, 1).data;
      const text = `#${[r, g, b].map((v) => v.toString(16).padStart(2, "0")).join("")}`;
      seen.set(color, a < 13 ? null : a < 250 ? `${text} at ${Math.round((a / 255) * 100)}%` : text);
    }
    return seen.get(color);
  };
  const add = (map, key, amount) => key && map.set(key, (map.get(key) ?? 0) + amount);
  const top = (map, n) => {
    const total = [...map.values()].reduce((a, b) => a + b, 0) || 1;
    return [...map]
      .sort((a, b) => b[1] - a[1])
      .slice(0, n)
      .map(([value, amount]) => ({ value, share: Math.round((amount / total) * 100) }));
  };
  const em = (value, size) =>
    value === "normal" ? "0" : `${(parseFloat(value) / size).toFixed(3).replace(/\.?0+$/, "")}em`;
  const typeOf = (el) => {
    const s = getComputedStyle(el);
    const size = parseFloat(s.fontSize);
    return {
      family: s.fontFamily.split(",")[0].replace(/["']/g, "").trim(),
      size: Math.round(size * 10) / 10,
      weight: s.fontWeight,
      lineHeight: s.lineHeight === "normal" ? "normal" : +(parseFloat(s.lineHeight) / size).toFixed(2),
      tracking: em(s.letterSpacing, size),
      color: hex(s.color),
    };
  };

  const backgrounds = new Map();
  const texts = new Map();
  const sizes = new Map();
  const families = new Map();
  const radii = new Map();
  const shadows = new Map();
  const durations = new Map();
  const easings = new Map();
  const widths = new Map();
  const biggest = { size: 0, el: null };
  const bodyText = { chars: 0, el: null };

  for (const el of document.querySelectorAll("body, body *")) {
    const box = el.getBoundingClientRect();
    if (box.width < 2 || box.height < 2) continue;
    const s = getComputedStyle(el);
    if (s.visibility === "hidden" || s.display === "none") continue;

    const painted = hex(s.backgroundColor);
    if (painted) add(backgrounds, painted, box.width * box.height);
    const boxed = painted || s.borderTopWidth !== "0px" || /^(IMG|VIDEO|CANVAS)$/.test(el.tagName);
    const radius = parseFloat(s.borderTopLeftRadius);
    if (boxed && radius > 0) {
      const pill = s.borderTopLeftRadius.includes("%") || radius >= Math.min(box.width, box.height) / 2 - 1;
      add(radii, pill ? "full" : `${Math.round(radius)}px`, 1);
    }
    if (s.boxShadow !== "none") add(shadows, s.boxShadow, 1);

    const time = s.transitionDuration.split(",").map((t) => parseFloat(t) * (t.includes("ms") ? 1 : 1000));
    if (time.some((t) => t > 0)) {
      add(durations, `${Math.round(Math.max(...time))}ms`, 1);
      add(easings, s.transitionTimingFunction.match(/[a-z-]+(\([^)]*\))?/)?.[0], 1);
    }

    const own = [...el.childNodes]
      .filter((n) => n.nodeType === 3)
      .map((n) => n.textContent.trim())
      .join(" ").length;
    if (!own) continue;
    const size = parseFloat(s.fontSize);
    add(texts, hex(s.color), own);
    add(sizes, `${Math.round(size)}px`, own);
    add(families, s.fontFamily.split(",")[0].replace(/["']/g, "").trim(), own);
    // Text inside a scaled preview reports its unscaled size, so it cannot be the display type.
    const scaled = el.offsetWidth > 0 && Math.abs(box.width / el.offsetWidth - 1) > 0.05;
    if (size > biggest.size && own > 2 && !scaled) Object.assign(biggest, { size, el });
    if (size >= 14 && size <= 22 && own > bodyText.chars) Object.assign(bodyText, { chars: own, el });
    if (box.width > 300) add(widths, `${Math.round(box.left)}`, own);
  }

  const buttons = [...document.querySelectorAll("a, button")]
    .map((el) => ({ el, box: el.getBoundingClientRect(), s: getComputedStyle(el) }))
    .filter(({ box, s }) => box.height >= 28 && box.height < 90 && box.width < 420 && hex(s.backgroundColor))
    .slice(0, 40)
    .map(({ el, box, s }) => ({
      height: Math.round(box.height),
      padding: `${Math.round(parseFloat(s.paddingLeft))}px`,
      radius: parseFloat(s.borderTopLeftRadius) >= box.height / 2 - 1 ? "full" : s.borderTopLeftRadius,
      fill: hex(s.backgroundColor),
      ink: hex(s.color),
      text: `${typeOf(el).size}px / ${s.fontWeight}`,
    }));
  const buttonKinds = new Map();
  for (const button of buttons) add(buttonKinds, JSON.stringify(button), 1);

  // Full-width blocks in page order: the rhythm of the page.
  const sections = [];
  const visit = (el, depth) => {
    for (const child of el.children) {
      const box = child.getBoundingClientRect();
      if (box.width < innerWidth * 0.8 || box.height < 120) continue;
      if (box.height > innerHeight * 2.2 && depth < 5 && child.children.length) visit(child, depth + 1);
      else {
        const s = getComputedStyle(child);
        const heading = child.querySelector("h1, h2, h3");
        sections.push({
          height: Math.round(box.height),
          background: hex(s.backgroundColor) ?? "same as page",
          heading: heading ? `${Math.round(parseFloat(getComputedStyle(heading).fontSize))}px, ${getComputedStyle(heading).textAlign}` : "none",
          media: child.querySelectorAll("img, video, canvas, svg[width], picture").length,
        });
      }
    }
  };
  visit(document.body, 0);

  const animations = document.getAnimations().map((a) => {
    const timing = a.effect?.getTiming?.() ?? {};
    return {
      name: a.animationName ?? a.transitionProperty ?? "script",
      duration: typeof timing.duration === "number" ? `${Math.round(timing.duration)}ms` : "scroll-driven",
      loops: timing.iterations === Infinity,
      // CSS keyframe animations keep their easing on the keyframes, not on the timing.
      easing: a.effect?.getKeyframes?.()[0]?.easing ?? timing.easing,
    };
  });
  const distinct = [...new Map(animations.map((a) => [a.name + a.duration, a])).values()].slice(0, 12);

  const first = (selector) => {
    const el = [...document.querySelectorAll(selector)].find((e) => e.getBoundingClientRect().height > 4 && e.textContent.trim());
    return el ? typeOf(el) : null;
  };
  const leftEdge = top(widths, 1)[0];
  return {
    title: document.title,
    type: {
      display: biggest.el ? typeOf(biggest.el) : null,
      h1: first("h1"),
      h2: first("h2"),
      h3: first("h3"),
      body: bodyText.el ? typeOf(bodyText.el) : null,
      nav: first("nav a, header a"),
    },
    families: top(families, 4),
    sizes: top(sizes, 10),
    backgrounds: top(backgrounds, 8),
    texts: top(texts, 6),
    radii: top(radii, 6),
    shadows: top(shadows, 3),
    durations: top(durations, 6),
    easings: top(easings, 4),
    buttons: top(buttonKinds, 4).map(({ value, share }) => ({ ...JSON.parse(value), share })),
    contentLeftEdge: leftEdge ? `${leftEdge.value}px of ${innerWidth}px` : null,
    sections: sections.slice(0, 16),
    animations: { running: animations.length, looping: animations.filter((a) => a.loops).length, distinct },
    media: {
      images: document.images.length,
      videos: document.querySelectorAll("video").length,
      canvases: document.querySelectorAll("canvas").length,
    },
  };
}

const list = (items) => items.map((i) => `${i.value} (${i.share}%)`).join(", ") || "none found";
const typeLine = (name, t) =>
  t ? `| ${name} | ${t.family} | ${t.size}px | ${t.weight} | ${t.lineHeight} | ${t.tracking} | ${t.color} |` : null;

function report(url, desktop, phone, shots) {
  const types = Object.entries(desktop.type).map(([name, t]) => typeLine(name, t));
  const phoneTypes = [typeLine("display, phone", phone.type.display), typeLine("body, phone", phone.type.body)];
  return `# ${desktop.title || url}

${url}, measured ${new Date().toISOString().slice(0, 10)} at 1440px and 390px.

## Type

| Role | Family | Size | Weight | Line height | Tracking | Color |
| --- | --- | --- | --- | --- | --- | --- |
${[...types, ...phoneTypes].filter(Boolean).join("\n")}

Families by amount of text: ${list(desktop.families)}
Sizes by amount of text: ${list(desktop.sizes)}

## Color

Backgrounds by area (nested blocks count more than once): ${list(desktop.backgrounds)}
Text by amount: ${list(desktop.texts)}

## Shape

Radii: ${list(desktop.radii)}
Shadows: ${list(desktop.shadows)}
Main left edge: ${desktop.contentLeftEdge ?? "unclear"}

| Button | Height | Side padding | Radius | Fill | Ink | Text |
| --- | --- | --- | --- | --- | --- | --- |
${desktop.buttons.map((b, i) => `| ${i + 1} | ${b.height}px | ${b.padding} | ${b.radius} | ${b.fill} | ${b.ink} | ${b.text} |`).join("\n") || "| none found | | | | | | |"}

## Rhythm

| Section | Height | Background | Heading | Media |
| --- | --- | --- | --- | --- |
${desktop.sections.map((s, i) => `| ${i + 1} | ${s.height}px | ${s.background} | ${s.heading} | ${s.media} |`).join("\n")}

## Motion

Transition durations: ${list(desktop.durations)}
Easing: ${list(desktop.easings)}
Running after load: ${desktop.animations.running}, of which ${desktop.animations.looping} loop.
${desktop.animations.distinct.map((a) => `- ${a.name}: ${a.duration}, ${a.easing}${a.loops ? ", loops" : ""}`).join("\n")}

## Media

${desktop.media.images} images, ${desktop.media.videos} videos, ${desktop.media.canvases} canvases

## Screenshots

${shots.map((s) => `- ${s}`).join("\n")}

Numbers describe the page. Look at the screenshots to learn why it works, then write down the mechanism.
`;
}

const browser = await launchBrowser();
let failed = 0;
for (const target of positional) {
  const url = toUrl(target);
  const dir = path.join(outRoot, slug(url));
  const results = {};
  const shots = [];
  try {
    for (const [name, viewport] of [
      ["desktop", { width: 1440, height: 900 }],
      ["phone", { width: 390, height: 844 }],
    ]) {
      const context = await browser.newContext({ viewport });
      const page = await context.newPage();
      const response = await open(page, url);
      if (response && response.status() >= 400) throw new Error(`the site answered ${response.status()}`);
      await page.waitForTimeout(1500);
      const words = await page.evaluate(() => document.body.innerText.trim().split(/\s+/).length);
      if (words < 15) throw new Error("the page is almost empty, so it is probably a bot check");
      mkdirSync(dir, { recursive: true });
      const height = await page.evaluate(() => document.documentElement.scrollHeight);
      const count = Math.min(name === "phone" ? 3 : maxScreens, Math.ceil(height / viewport.height));
      results[name] = await page.evaluate(measure);
      for (let i = 0; i < count; i++) {
        await page.mouse.move(viewport.width / 2, viewport.height / 2);
        if (i) await page.mouse.wheel(0, viewport.height);
        await page.waitForTimeout(700);
        const file = `${name}-${i + 1}.png`;
        await page.screenshot({ path: path.join(dir, file) });
        shots.push(file);
      }
      await context.close();
    }
    writeFileSync(path.join(dir, "measurements.json"), JSON.stringify({ url, ...results }, null, 2));
    writeFileSync(path.join(dir, "measurements.md"), report(url, results.desktop, results.phone, shots));
    console.log(`Measured ${url}\n  ${path.join(dir, "measurements.md")} and ${shots.length} screenshots`);
  } catch (error) {
    failed++;
    console.error(`Could not measure ${url}: ${error.message.split("\n")[0]}`);
    console.error("  Use the user's own screenshots, a published breakdown or the product's docs instead,");
    console.error("  and write in DESIGN.md that the values were not measured.");
  }
}
await browser.close();
process.exit(failed === positional.length ? 1 : 0);
