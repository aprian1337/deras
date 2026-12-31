#!/usr/bin/env node
// Opens a page the way people will, at four widths and in both themes, and reports what is broken
// or looks like nobody chose it.
//
//   node check-page.mjs http://localhost:3000 [more urls] [--out .ui/shots] [--json]
//     --widths 390,768,1024,1440   widths to test
//     --themes light,dark          color schemes to test
//     --dark ".dark"               how <html> marks dark mode if it is not prefers-color-scheme:
//                                  ".class" or "[data-theme=dark]"
//     --wait 1000                  extra time after load, in ms
//     --at 2026-12-24T12:00:00Z   fixed UTC date/time for reproducible time-dependent pages
//
// Exit code: 0 pass, 1 findings to fix, 2 could not run.
import { mkdirSync } from "node:fs";
import { availableParallelism } from "node:os";
import path from "node:path";
import { launchBrowser, open, parseArgs, toUrl } from "./browser.mjs";
import { DASH, EMOJI, FILLER, INVENTED_PROOF, VAGUE_ACTION, matchAny } from "./copy-rules.mjs";
import * as probes from "./page-probes.mjs";
import { Findings, readConfig } from "./report.mjs";

const { options, positional } = parseArgs(process.argv.slice(2), {
  values: ["out", "widths", "themes", "dark", "wait", "at"],
  flags: ["json"],
});
if (!positional.length) {
  console.error("Usage: node check-page.mjs <url or file> [more] [--out dir] [--widths 390,1440] [--themes light,dark] [--at ISO-date] [--json]");
  process.exit(2);
}
const widths = (options.widths ?? "390,768,1024,1440").split(",").map(Number);
const themes = (options.themes ?? "light,dark").split(",");
const outRoot = options.out ?? ".ui/shots";
const wait = Number(options.wait ?? 600);
const fixedTime = options.at === undefined ? undefined : Date.parse(options.at);
if (fixedTime !== undefined && (!Number.isFinite(fixedTime) || !/(?:Z|[+-]\d{2}:\d{2})$/i.test(options.at))) {
  console.error("--at must be an ISO date/time with an explicit timezone, e.g. 2026-12-24T12:00:00Z");
  process.exit(2);
}
const config = readConfig();
const findings = new Findings();
const canvasColors = {};
const say = options.json ? () => undefined : console.log;

const browser = await launchBrowser();

async function openPage(url, { width, theme = "light", reducedMotion = "no-preference", scale = 1 }) {
  const context = await browser.newContext({
    viewport: { width, height: width < 600 ? 844 : 900 },
    colorScheme: theme,
    reducedMotion,
    deviceScaleFactor: scale,
    hasTouch: width < 600,
    ...(fixedTime === undefined ? {} : { timezoneId: "UTC" }),
  });
  await context.addInitScript(probes.install.toString().replace(/^function install/, "window.__uiInstall = function"));
  const page = await context.newPage();
  if (fixedTime !== undefined) await page.clock.setFixedTime(fixedTime);
  const problems = [];
  page.on("pageerror", (error) => problems.push(error.message.split("\n")[0]));
  page.on("console", (message) => message.type() === "error" && problems.push(message.text().split("\n")[0].slice(0, 160)));
  page.on("crash", () => problems.push("the tab crashed"));
  await open(page, url);
  await page.waitForTimeout(wait);
  if (theme === "dark" && options.dark) {
    await page.evaluate((mark) => {
      const attribute = mark.match(/^\[([\w-]+)=["']?([^\]"']+)["']?\]$/);
      if (attribute) document.documentElement.setAttribute(attribute[1], attribute[2]);
      else document.documentElement.classList.add(mark.replace(/^\./, ""));
    }, options.dark);
    await page.waitForTimeout(600);
  }
  await page.evaluate(() => window.__uiInstall());
  return { page, context, problems };
}

/** Walks down the page one screen at a time, as a reader would. */
async function walk(page, visit) {
  const step = page.viewportSize().height;
  let last = -1;
  for (let i = 0; i < 40; i++) {
    const y = await page.evaluate(() => scrollY);
    if (y === last) break;
    last = y;
    await visit(i, y);
    await page.evaluate((top) => scrollTo({ top, behavior: "instant" }), y + step * 0.85);
    await page.waitForTimeout(260);
  }
}

/** Counts color in what people see first. Reads the picture, so photos, drawings and blocks all count. */
async function measureColor(png) {
  const page = await browser.newPage();
  const result = await page.evaluate(async (data) => {
    const image = new Image();
    image.src = `data:image/png;base64,${data}`;
    await image.decode();
    const canvas = Object.assign(document.createElement("canvas"), { width: 240, height: 150 });
    const context = canvas.getContext("2d");
    context.drawImage(image, 0, 0, 240, 150);
    const { data: px } = context.getImageData(0, 0, 240, 150);
    let vivid = 0;
    let tinted = 0; // Dusty colors count when they fill the screen.
    let paper = 0;
    let blue = 0;
    // Share of the picture in its three most common exact colors. Light, texture and photos spread colors out; plain fills do not.
    const counts = new Map();
    for (let i = 0; i < px.length; i += 4) {
      const [r, g, b] = [px[i], px[i + 1], px[i + 2]];
      const key = (r << 16) | (g << 8) | b;
      counts.set(key, (counts.get(key) ?? 0) + 1);
      const spread = Math.max(r, g, b) - Math.min(r, g, b);
      if (spread >= 60) vivid++;
      if (spread >= 40) tinted++;
      // Royal blue to indigo: hue 220 to 265, strong, neither pale nor nearly black.
      const hue = b === Math.max(r, g, b) && spread ? 240 + (60 * (r - g)) / spread : 0;
      if (spread >= 90 && hue >= 220 && hue <= 265) blue++;
      if (Math.min(r, g, b) > 225 && r - b >= 3 && r - b <= 30) paper++;
    }
    const total = px.length / 4;
    const flat = [...counts.values()].sort((a, b) => b - a).slice(0, 3).reduce((sum, n) => sum + n, 0);
    return { flat: (flat / total) * 100, vivid: (vivid / total) * 100, tinted: (tinted / total) * 100, paper: (paper / total) * 100, blue: (blue / total) * 100 };
  }, png.toString("base64"));
  await page.close();
  return result;
}

async function checkView(url, name, width, theme) {
  const { page, context, problems } = await openPage(url, { width, theme });
  const phone = width < 600;
  const tag = `[${width} ${theme}]`;
  const dir = path.join(outRoot, name);
  mkdirSync(dir, { recursive: true });
  canvasColors[theme] = await page.evaluate(probes.pageColor);
  if (!(await page.evaluate(probes.firstAction))) {
    findings.add("note", "no-first-action", "Nothing to press or type into on the first screen. Can people see what to do?", tag);
  }
  const reveals = await page.evaluate(probes.pendingReveals);
  let unknown = 0;
  const dimmed = new Set();
  await walk(page, async (i) => {
    if (i) await page.waitForTimeout(350);
    if (i < 8) {
      const png = await page.screenshot({ path: path.join(dir, `${width}-${theme}-${i + 1}.png`) });
      if (!i && width === Math.max(...widths)) {
        const { vivid, tinted, paper, blue, flat } = await measureColor(png);
        if (vivid < 3 && tinted < 25) findings.add("tell", "colorless", "Almost no strong color on the first screen. Calm on purpose, or unfinished?", `${tag} ${name}: ${vivid.toFixed(1)}% of the picture`);
        if (flat > 75) findings.add("tell", "flat", "The first screen is nearly all plain fills. Is there a picture or an object doing the work, or was everything only removed?", `${tag} ${name}: ${Math.round(flat)}% of the picture in three colors`);
        if (paper > 45) findings.add("tell", "warm-paper", "Most of the screen is warm off-white, a common choice. Did it win against other palettes on screen?", `${tag} ${name}: ${Math.round(paper)}% of the picture`);
        if (blue > 12) findings.add("tell", "stock-blue", "Royal blue or indigo fills the screen, a common choice. Did it win against other palettes on screen?", `${tag} ${name}: ${Math.round(blue)}% of the picture`);
      }
    }
    const result = await page.evaluate(probes.contrast);
    for (const line of result.fail) findings.add("broken", "contrast", "Text is too faint against its background.", `${tag} ${line}`);
    for (const line of await page.evaluate(probes.collisions)) findings.add("broken", "text-overlap", "Two pieces of text run into each other.", `${tag} ${line}`);
    unknown += result.unknown;
    result.dimmed.forEach((line) => dimmed.add(line));
  });
  for (const line of dimmed) findings.add("note", "dimmed-text", "Faded text is hard to read. Fine for an inactive step, wrong for content.", `${tag} ${line}`);
  if (unknown) findings.add("note", "text-on-image", "Text over pictures or gradients cannot be measured. Check it in the screenshots.", `${tag} ${unknown} pieces of text`);

  const layout = await page.evaluate(probes.layout, { phone });
  if (layout.overflowBy > 1) {
    const where = layout.overflow.length ? layout.overflow.slice(0, 3) : [`by ${layout.overflowBy}px`];
    for (const line of where) findings.add("broken", "sideways-scroll", "The page scrolls sideways.", `${tag} ${line}`);
  }
  for (const line of layout.clipped) findings.add("broken", "clipped-text", "Text is cut off.", `${tag} ${line}`);
  for (const line of layout.images) findings.add("broken", "missing-image", "An image does not load.", line);
  for (const line of layout.small) findings.add("note", "tiny-text", "Text under 12px.", `${tag} ${line}`);
  for (const target of layout.targets) {
    if (target.tiny) findings.add("broken", "tap-target", "Too small to tap: under 24px.", `${tag} ${target.text}`);
    else findings.add("note", "small-tap-target", "Under 44px. Enlarge anything people use often.", `${tag} ${target.text}`);
  }
  for (const line of await page.evaluate(probes.invisibleText)) {
    findings.add("broken", "invisible-text", "Text is still invisible after scrolling past it.", `${tag} ${line}`);
  }
  for (const line of problems) findings.add("broken", "page-error", "The page reports errors.", line);

  if (width === Math.max(...widths)) {
    for (const { rule, message, where } of await page.evaluate(probes.tells)) findings.add("tell", rule, message, `[${theme}] ${where}`);
    if (reveals >= 3) findings.add("tell", "reveal-everything", "Blocks all over the page wait for a scroll to fade in. Keep one entrance and show the rest.", `${reveals} blocks`);
  }
  await context.close();
}

async function checkContent(url) {
  const { page, context } = await openPage(url, { width: 1440 });
  const result = await page.evaluate(probes.semantics);
  for (const line of result.unnamed) findings.add("broken", "no-name", "A control has no name for screen readers.", line);
  for (const line of result.inert) findings.add("broken", "dead-link", "A link goes nowhere.", line);
  for (const line of result.headings) findings.add("note", "heading-order", "Headings do not form an outline.", line);
  for (const line of result.fonts) findings.add("broken", "missing-font", "A font in the CSS never loads, so people see a fallback.", line);
  if (!result.lang) findings.add("broken", "no-lang", "<html> has no lang attribute.", url);

  for (const { text, action, chrome } of await page.evaluate(probes.words)) {
    const filler = matchAny(FILLER, text);
    if (filler) findings.add("tell", "filler-copy", "This sentence fits any product. Say what this one does.", `"${filler}" in "${text.slice(0, 70)}"`);
    const proof = matchAny(INVENTED_PROOF, text);
    if (proof) findings.add("tell", "invented-proof", "Looks like made-up proof or placeholder text. Use something real or remove it.", `"${proof}"`);
    if (action && VAGUE_ACTION.test(text)) findings.add("tell", "vague-action", "Name the button after what happens next.", `"${text}"`);
    if (DASH.test(text)) findings.add("tell", "dash-copy", "A dash joins the sentence. Use a period, comma, colon or \"to\".", `"${text.slice(0, 70)}"`);
    if (chrome && EMOJI.test(text)) findings.add("tell", "emoji-chrome", "Emoji in headings or controls. Use an icon set, or nothing.", `"${text.slice(0, 50)}"`);
  }

  // Keyboard: tab through the first controls, from the top.
  await page.evaluate(() => (scrollTo(0, 0), document.activeElement?.blur()));
  await page.addStyleTag({ content: "*,*::before,*::after{transition:none!important}" });
  const visited = new Set();
  for (let i = 0; i < 40; i++) {
    await page.keyboard.press("Tab");
    const state = await page.evaluate(probes.focusState);
    if (!state || visited.has(state.key)) break;
    visited.add(state.key);
    if (!state.visible) findings.add("broken", "no-focus-ring", "Nothing changes when the keyboard reaches this control.", state.label);
  }

  // Last, because following links can change the view.
  const routes = new Map();
  const follow = async (href) => routes.set(href, routes.get(href) || (await page.evaluate(probes.followHash, href)));
  for (const { href } of result.unresolved) if (!routes.has(href)) await follow(href);
  // The view that was already open changes nothing the first time. Try it again from another view.
  if ([...routes.values()].some(Boolean)) for (const href of routes.keys()) await follow(href);
  for (const { href, text } of result.unresolved) {
    if (!routes.get(href)) findings.add("broken", "dead-link", "A link goes nowhere.", text);
  }
  await context.close();
}

async function checkPhoneLoad(url) {
  const { page, context, problems } = await openPage(url, { width: 390, scale: 3 });
  const peak = {};
  await walk(page, async () => {
    for (const [key, value] of Object.entries(await page.evaluate(probes.load))) peak[key] = Math.max(peak[key] ?? 0, value);
  });
  // These limits are cautious guesses. A real phone has the last word.
  const limits = [
    ["videosPlayingOffscreen", 0, "videos play while off screen"],
    ["videosPlaying", 4, "videos play at once"],
    ["canvasMB", 60, "MB of canvas"],
    ["imageMB", 120, "MB of decoded images"],
    ["looping", 12, "endless animations run at once"],
    ["hinted", 20, "elements use will-change"],
  ];
  for (const [key, limit, label] of limits) {
    if (peak[key] > limit) {
      findings.add(key === "videosPlayingOffscreen" ? "broken" : "note", "phone-load", "Heavy for a phone. This is how pages crash while scrolling.", `${Math.round(peak[key])} ${label} (limit ${limit})`);
    }
  }
  if (problems.includes("the tab crashed")) findings.add("broken", "phone-crash", "The tab crashed while scrolling at phone size.", url);
  await context.close();
  return peak;
}

async function checkReducedMotion(url) {
  const { page, context } = await openPage(url, { width: 1440, reducedMotion: "reduce" });
  await walk(page, async () => undefined);
  const { looping, videosPlaying } = await page.evaluate(probes.load);
  if (looping || videosPlaying) {
    findings.add("broken", "reduced-motion", "Motion keeps running for people who asked for less.", `${looping} endless animations, ${videosPlaying} videos`);
  }
  for (const line of await page.evaluate(probes.invisibleText)) {
    findings.add("broken", "reduced-motion-hides", "Text stays hidden when motion is reduced.", line);
  }
  await context.close();
}

/** Development servers often reload a page once, the first time it is opened. */
async function warmUp(url) {
  const page = await browser.newPage(fixedTime === undefined ? {} : { timezoneId: "UTC" });
  if (fixedTime !== undefined) await page.clock.setFixedTime(fixedTime);
  let loads = 0;
  page.on("load", () => loads++);
  const response = await open(page, url);
  if (response && response.status() >= 400) throw new Error(`${url} answered ${response.status()}`);
  for (let before = -1; before !== loads; ) {
    before = loads;
    await page.waitForTimeout(1200);
  }
  await page.close();
}

let code = 0;
try {
  for (const target of positional) {
    const url = toUrl(target);
    const { hostname, pathname, hash } = new URL(url);
    const name = `${hostname}${pathname}${hash}`.replace(/[^a-z0-9]+/gi, "-").replace(/^-|-$/g, "").slice(-60) || "page";
    say(`Checking ${url}`);
    await warmUp(url);
    // Layout does not change with the theme, so later themes run at the outer widths only.
    const outer = [...new Set([Math.min(...widths), Math.max(...widths)])];
    const views = themes.flatMap((theme, i) => (i ? outer : widths).map((width) => [width, theme]));
    // Few at a time, so animations still run at a normal speed.
    const lanes = availableParallelism() >= 4 ? 3 : 2;
    for (let i = 0; i < views.length; i += lanes) {
      await Promise.all(views.slice(i, i + lanes).map(([width, theme]) => checkView(url, name, width, theme)));
    }
    if (canvasColors.light && canvasColors.light === canvasColors.dark) {
      findings.add("note", "one-theme", "The dark run looked the same as the light one. If the site has a dark theme, pass --dark.", url);
    }
    await Promise.all([checkContent(url), checkReducedMotion(url)]);
    const peak = await checkPhoneLoad(url);
    say(`  Phone peak: ${peak.videosPlaying} videos playing, ${peak.looping} loops, ${Math.round(peak.imageMB)} MB images, ${peak.nodes} elements`);
    say(`  Screenshots: ${path.join(outRoot, name)}`);
  }
  code = findings.print(config, options.json);
  if (!options.json) console.log("The report cannot see taste. Open the screenshots next to your references before you finish.");
} catch (error) {
  console.error(`Could not finish: ${error.message.split("\n")[0]}`);
  code = 2;
}
await browser.close();
process.exit(code);
