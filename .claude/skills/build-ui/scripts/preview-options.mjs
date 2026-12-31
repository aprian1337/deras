#!/usr/bin/env node
// Shows design options next to each other, so that a person can choose before the real code is written.
//
//   node preview-options.mjs .ui/options/a.html .ui/options/b.html .ui/options/c.html --recommend 2
//
// Writes options.png (desktop and phone, numbered), one picture per option, and index.html to try them.
// The name of an option is the <title> of its file, or the file name when titles repeat.
// Files in a folder inside .ui/ get their pictures next to them; others in .ui/options.
//
// Exit code: 0 ready to show, 1 an option is broken, 2 could not run.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { launchBrowser, open, parseArgs, toUrl } from "./browser.mjs";

const { options, positional: files } = parseArgs(process.argv.slice(2), { values: ["recommend", "label", "out", "wait"] });
const stop = (message) => {
  console.error(`${message}\nUsage: node preview-options.mjs <a.html> <b.html> <c.html> [up to 6] [--recommend 2] [--label Recommended] [--out folder] [--wait 1200]`);
  process.exit(2);
};
if (files.length < 3) stop("Give at least three options. With two, people pick the one they dislike less.");
if (files.length > 6) stop("Give six options at most.");
for (const file of files) if (!existsSync(file)) stop(`There is no file ${file}.`);
const recommended = options.recommend === undefined ? 0 : Number(options.recommend);
if (options.recommend !== undefined && !(Number.isInteger(recommended) && recommended >= 1 && recommended <= files.length)) stop(`--recommend must be a number from 1 to ${files.length}.`);
const wait = Number(options.wait ?? 1200);
if (!(wait >= 0 && wait <= 20_000)) stop("--wait is in milliseconds, from 0 to 20000.");
const label = options.label ?? "Recommended";
const folders = new Set(files.map((file) => path.dirname(path.resolve(file))));
const [folder] = folders;
const beside = folders.size === 1 && path.basename(path.dirname(folder)) === ".ui";
const out = options.out ?? (beside ? path.relative("", folder) || "." : ".ui/options");
if (files.some((file) => path.resolve(file) === path.resolve(out, "index.html"))) stop("An option cannot be the index.html of the output folder, which this script writes.");
mkdirSync(out, { recursive: true });

const escape = (text) => text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/"/g, "&quot;");
const SIZES = [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]];
const browser = await launchBrowser();
const problems = [], notes = [], shown = [];

for (const [i, file] of files.entries()) {
  const html = readFileSync(file, "utf8");
  const option = { number: i + 1, html };
  for (const [size, viewport] of SIZES) {
    const context = await browser.newContext({ viewport, deviceScaleFactor: size === "phone" ? 2 : 1, isMobile: size === "phone", hasTouch: size === "phone" });
    const page = await context.newPage();
    const say = (text) => problems.push(`Option ${i + 1}, ${size}: ${text}`);
    page.on("pageerror", (error) => say(error.message.split("\n")[0]));
    page.on("requestfailed", (request) => say(`could not load ${request.url().slice(0, 120)}`));
    await open(page, toUrl(file));
    await page.waitForTimeout(wait); // Let an opening animation finish.
    const seen = await page.evaluate(() => ({
      title: document.title.trim(),
      // Cut off on purpose is fine; only a page that people can push sideways is broken.
      wide: [document.documentElement, document.body].some((el) => /hidden|clip/.test(getComputedStyle(el).overflowX)) ? 0 : document.documentElement.scrollWidth - innerWidth,
      font: getComputedStyle(document.querySelector("h1, h2") ?? document.body).fontFamily.split(",")[0].replace(/["']/g, ""),
    }));
    if (seen.wide > 1) say(`the page is ${seen.wide}px wider than the screen`);
    option.name = seen.title || path.basename(file, path.extname(file));
    option.font = seen.font;
    option[size] = await page.screenshot({ path: path.join(out, `option-${i + 1}-${size}.png`) });
    await context.close();
  }
  // The options are put inside one file, where paths to other files no longer work.
  if (/\b(?:src|href)\s*=\s*["']?(?!https?:|data:|blob:|mailto:|tel:|javascript:|\/\/|#|["'\s>])[^"'\s>]+\.\w+/i.test(html.replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, (s) => s.slice(0, s.indexOf(">") + 1)))) {
    problems.push(`Option ${i + 1}: uses other files next to it. Put styles, scripts, fonts and pictures inside the HTML, or index.html will miss them.`);
  }
  shown.push(option);
}

const names = shown.map((o) => o.name);
for (const [i, o] of shown.entries()) if (names.filter((name) => name === names[i]).length > 1) o.name = path.basename(files[i], path.extname(files[i]));

// One picture to send.
const page = await browser.newPage({ viewport: { width: 2000, height: 100 } });
const picture = (buffer) => `data:image/png;base64,${buffer.toString("base64")}`;
await page.setContent(`<!doctype html><style>
body{margin:0;padding:40px;background:#8a8a8a;color:#111;font:600 30px/1.2 system-ui,sans-serif}
main{display:grid;grid-template-columns:repeat(${files.length === 4 ? 2 : 3},1fr);gap:56px 40px}
h2{display:flex;align-items:center;gap:14px;margin:0 0 18px;font:inherit}
b{flex:none;display:grid;place-items:center;width:52px;height:52px;border-radius:50%;background:#111;color:#fff}
small{margin-left:auto;padding:6px 14px;border-radius:99px;background:#fff;font-size:21px}
img{display:block}.desktop{width:100%}.phone{width:46%;margin:24px auto 0;border:6px solid #111;border-radius:26px}
</style><main>${shown.map((o) => `<section><h2><b>${o.number}</b>${escape(o.name)}${o.number === recommended ? `<small>${escape(label)}</small>` : ""}</h2><img class="desktop" src="${picture(o.desktop)}"><img class="phone" src="${picture(o.phone)}"></section>`).join("")}</main>`);
// Average colors on a coarse grid: enough to see that two options are the same page in other clothes.
const grids = await page.evaluate(async () => {
  await Promise.all([...document.images].map((img) => img.decode()));
  return [...document.querySelectorAll(".desktop")].map((img) => {
    const canvas = Object.assign(document.createElement("canvas"), { width: 24, height: 15 });
    const draw = canvas.getContext("2d");
    draw.imageSmoothingQuality = "high";
    draw.drawImage(img, 0, 0, 24, 15);
    return [...draw.getImageData(0, 0, 24, 15).data];
  });
});
await page.screenshot({ path: path.join(out, "options.png"), fullPage: true });
await browser.close();

for (const [i, a] of grids.entries()) for (let j = i + 1; j < grids.length; j++) {
  const gap = a.reduce((sum, v, k) => sum + Math.abs(v - grids[j][k]), 0) / (a.length * 0.75 * 255);
  if (gap < 0.06) notes.push(`Options ${i + 1} and ${j + 1} look almost the same from a distance.`);
  if (shown[i].font === shown[j].font) notes.push(`Options ${i + 1} and ${j + 1} share the headline font ${shown[i].font}.`);
}

// One file to try them in.
writeFileSync(path.join(out, "index.html"), `<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${shown.map((o) => escape(o.name)).join(" / ")}</title>
<style>
*{box-sizing:border-box}body{margin:0;height:100dvh;display:flex;flex-direction:column;background:#8a8a8a;font:600 15px/1.2 system-ui,sans-serif}
nav{display:flex;gap:6px;padding:8px;background:#111;overflow-x:auto}
button{flex:none;min-height:44px;padding:0 16px;border:0;border-radius:8px;background:none;color:#fff;font:inherit;cursor:pointer}
button[aria-pressed=true]{background:#fff;color:#111}button:focus-visible{outline:3px solid #ffd000;outline-offset:-3px}
#size{margin-left:auto}iframe{flex:1;width:100%;min-height:0;border:0;background:#fff}
.phone iframe{flex:none;width:390px;height:min(844px,calc(100dvh - 84px));margin:12px auto;border-radius:20px}
@media(max-width:700px){#size{display:none}}
</style>
<nav>${shown.map((o) => `<button type="button" data-option="${o.number}" aria-pressed="false">${o.number}. ${escape(o.name)}${o.number === recommended ? ` (${escape(label)})` : ""}</button>`).join("")}<button type="button" id="size" aria-pressed="false">Phone</button></nav>
${shown.map((o) => `<template data-option="${o.number}"><iframe title="${escape(o.name)}" srcdoc="${escape(o.html)}"></iframe></template>`).join("\n")}
<script>
// Only the option on screen is alive, so that heavy ones do not slow each other down.
const show = (n) => {
  document.querySelector("iframe")?.remove();
  document.body.append(document.querySelector('template[data-option="' + n + '"]').content.cloneNode(true));
  document.querySelectorAll("nav [data-option]").forEach((b) => b.setAttribute("aria-pressed", b.dataset.option === String(n)));
};
document.querySelector("nav").onclick = (event) => {
  const button = event.target.closest("button");
  if (button?.dataset.option) show(button.dataset.option);
  if (button?.id === "size") button.setAttribute("aria-pressed", document.body.classList.toggle("phone"));
};
show(${recommended || 1});
</script>
</html>
`);

for (const text of new Set(problems)) console.log(`Broken: ${text}`);
for (const text of notes) console.log(`Note: ${text}`);
console.log(["options.png", "index.html"].map((name) => path.join(out, name)).join("\n"));
process.exit(problems.length ? 1 : 0);
