#!/usr/bin/env node
// Puts a reference and your build in one picture, at the same scale, so differences are easy to see.
//
//   node side-by-side.mjs reference.png build.png [--out compare.png]
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { launchBrowser, parseArgs } from "./browser.mjs";

const { options, positional } = parseArgs(process.argv.slice(2), { values: ["out"] });
if (positional.length !== 2 || !positional.every(existsSync)) {
  console.error("Usage: node side-by-side.mjs <reference image> <build image> [--out compare.png]");
  process.exit(2);
}
const out = options.out ?? "compare.png";
const type = (file) => ({ ".jpg": "jpeg", ".jpeg": "jpeg", ".webp": "webp" })[path.extname(file).toLowerCase()] ?? "png";
const data = (file) => `data:image/${type(file)};base64,${readFileSync(file).toString("base64")}`;
const browser = await launchBrowser();
const page = await browser.newPage({ viewport: { width: 1840, height: 600 } });
await page.setContent(`<!doctype html><body style="margin:0;padding:24px;background:#777;font:600 18px sans-serif;color:#fff">
<div style="display:grid;grid-template-columns:1fr 1fr;gap:24px;align-items:start">
${["Reference", "Build"].map((label, i) => `<figure style="margin:0"><figcaption style="padding-bottom:10px">${label}</figcaption><img style="width:100%;display:block" src="${data(positional[i])}"></figure>`).join("")}
</div></body>`);
await page.evaluate(() => Promise.all([...document.images].map((img) => img.decode())));
await page.screenshot({ path: out, fullPage: true });
await browser.close();
console.log(out);
