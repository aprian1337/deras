#!/usr/bin/env node
// Finds pictures with a free license, shows them side by side, and downloads the ones you pick with their credits.
//
//   node find-images.mjs "barbell chalk" [--shape wide|tall|square] [--license cc0,pdm,by] [--count 12] [--out .ui/images]
//   node find-images.mjs --take 2,7 --to public/images [--width 1600] [--out .ui/images]
//
// Searches Openverse and Wikimedia Commons. Neither needs an account or a key.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { launchBrowser, parseArgs } from "./browser.mjs";

const { options, positional } = parseArgs(process.argv.slice(2), {
  values: ["shape", "license", "count", "out", "take", "to", "width"],
});
const outDir = options.out ?? ".ui/images";
const listFile = path.join(outDir, "found.json");
const OPENVERSE = process.env.OPENVERSE_URL ?? "https://api.openverse.org";
const COMMONS = process.env.COMMONS_URL ?? "https://commons.wikimedia.org";
const HEADERS = { "User-Agent": "antimainstream-ui-skills-find-images/1.0" };
const NAMES = { cc0: "CC0", pdm: "Public domain", by: "CC BY", "by-sa": "CC BY-SA" };

const get = async (url) => {
  const response = await fetch(url, { headers: HEADERS, signal: AbortSignal.timeout(25_000) });
  if (!response.ok) throw new Error(`${new URL(url).hostname} answered ${response.status}`);
  return response;
};
const plain = (html = "") => html.replace(/<[^>]+>/g, "").replace(/&amp;/g, "&").replace(/&quot;/g, '"').replace(/&#0?39;/g, "'").replace(/\s+/g, " ").trim();

async function openverse(query, licenses) {
  const params = new URLSearchParams({ q: query, license: licenses.join(","), page_size: "20" });
  const { results } = await (await get(`${OPENVERSE}/v1/images/?${params}`)).json();
  return results.map((r) => ({
    title: r.title ?? "Untitled", author: r.creator ?? "Unknown", license: r.license, licenseUrl: r.license_url,
    page: r.foreign_landing_url, file: r.url, preview: r.thumbnail ?? r.url, width: r.width, height: r.height, from: r.source ?? "openverse",
  }));
}

async function commons(query, licenses) {
  const params = new URLSearchParams({
    action: "query", format: "json", generator: "search", gsrnamespace: "6", gsrlimit: "30", gsrsearch: `${query} filetype:bitmap`,
    prop: "imageinfo", iiprop: "url|size|extmetadata", iiurlwidth: "640",
  });
  const { query: found } = await (await get(`${COMMONS}/w/api.php?${params}`)).json();
  return Object.values(found?.pages ?? {}).sort((a, b) => a.index - b.index).flatMap((entry) => {
    const info = entry.imageinfo?.[0];
    const meta = info?.extmetadata ?? {};
    const name = plain(meta.LicenseShortName?.value).toLowerCase();
    const license = /cc0/.test(name) ? "cc0" : /public domain|^pd/.test(name) ? "pdm" : /^cc by-sa/.test(name) ? "by-sa" : /^cc by \d/.test(name) ? "by" : null;
    if (!info || !licenses.includes(license)) return [];
    return [{
      title: entry.title.replace(/^File:|\.\w+$/g, ""), author: plain(meta.Artist?.value) || "Unknown", license, licenseUrl: meta.LicenseUrl?.value ?? null,
      page: info.descriptionurl, file: info.url, preview: info.thumburl ?? info.url, width: info.width, height: info.height, from: "wikimedia commons",
    }];
  });
}

/** Draws downloaded pictures in the browser, so no image library is needed. */
async function withCanvas(work) {
  const browser = await launchBrowser();
  try {
    return await work(await browser.newPage());
  } finally {
    await browser.close();
  }
}
const asDataUrl = async (url) => {
  const response = await get(url);
  const type = response.headers.get("content-type") ?? "";
  if (!type.startsWith("image/")) throw new Error(`${url} is ${type || "not an image"}`);
  return `data:${type};base64,${Buffer.from(await response.arrayBuffer()).toString("base64")}`;
};
const writeData = (dataUrl, file) => {
  mkdirSync(path.dirname(path.resolve(file)), { recursive: true });
  writeFileSync(file, Buffer.from(dataUrl.split(",")[1], "base64"));
};

async function search(query) {
  const licenses = (options.license ?? "cc0,pdm,by").split(",").map((l) => l.trim());
  const unknown = licenses.filter((l) => !NAMES[l]);
  if (unknown.length) {
    console.error(`Unknown license: ${unknown.join(", ")}. Use ${Object.keys(NAMES).join(", ")}. Non-commercial and no-derivatives licenses are left out on purpose.`);
    process.exit(2);
  }
  const shapes = { wide: (r) => r >= 1.2, tall: (r) => r <= 0.85, square: (r) => r > 0.85 && r < 1.2 };
  if (options.shape && !shapes[options.shape]) {
    console.error("--shape is wide, tall or square");
    process.exit(2);
  }
  const answers = await Promise.allSettled([openverse(query, licenses), commons(query, licenses)]);
  answers.filter((a) => a.status === "rejected").forEach((a) => console.error(`Skipped a source: ${a.reason.cause?.message ?? a.reason.message}`));
  if (answers.every((a) => a.status === "rejected")) {
    console.error("No image site could be reached. Render or draw the picture instead, and tell the user which hosts were blocked.");
    process.exit(1);
  }
  const lists = answers.map((a) => a.value ?? []);
  const mixed = Array.from({ length: Math.max(...lists.map((l) => l.length)) }, (_, i) => lists.map((l) => l[i])).flat().filter(Boolean);
  const seen = new Set();
  const large = mixed.filter((p) => {
    const fits = p.file && p.page && (p.width ?? 0) >= 1000 && (!options.shape || shapes[options.shape](p.width / p.height));
    return fits && !seen.has(p.page) && seen.add(p.page);
  });
  // A preview that does not load is not worth choosing.
  const previews = large.slice(0, Number(options.count ?? 12)).map((p) => asDataUrl(p.preview).then((data) => ({ ...p, data }), () => null));
  const found = (await Promise.all(previews)).filter(Boolean);
  if (!found.length) {
    console.error(`Nothing large enough for "${query}". Try the plain name of an object or place, or allow by-sa.`);
    process.exit(1);
  }
  mkdirSync(outDir, { recursive: true });
  writeFileSync(listFile, JSON.stringify(found.map(({ data, ...p }, i) => ({ number: i + 1, ...p })), null, 2));
  const sheet = await withCanvas((page) => page.evaluate(async (pictures) => {
    const [w, h, label] = [400, 300, 30];
    const canvas = Object.assign(document.createElement("canvas"), { width: w * 4, height: Math.ceil(pictures.length / 4) * (h + label) });
    const context = canvas.getContext("2d");
    context.fillStyle = "#fff";
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.fillStyle = "#111";
    context.font = "16px sans-serif";
    for (const [i, { data, text }] of pictures.entries()) {
      const [x, y] = [(i % 4) * w, Math.floor(i / 4) * (h + label)];
      const image = new Image();
      image.src = data;
      if (await image.decode().then(() => true, () => false)) {
        const scale = Math.min((w - 8) / image.width, h / image.height);
        context.drawImage(image, x, y, image.width * scale, image.height * scale);
      }
      context.fillText(text, x + 4, y + h + 20);
    }
    return canvas.toDataURL("image/jpeg", 0.85);
  }, found.map((p, i) => ({ data: p.data, text: `${i + 1}  ${NAMES[p.license]}  ${p.width}×${p.height}` }))));
  writeData(sheet, path.join(outDir, "sheet.jpg"));
  found.forEach((p, i) => console.log(`${i + 1}. ${p.title.slice(0, 70)} (${NAMES[p.license]}, ${p.author.slice(0, 40)}, ${p.width}×${p.height}) ${p.page}`));
  console.log(`\nLook at ${path.join(outDir, "sheet.jpg")}, then: --take 1,4 --to <folder>`);
}

async function take() {
  if (!options.to || !existsSync(listFile)) {
    console.error(options.to ? `Search first: ${listFile} does not exist.` : "Say where the pictures go: --to public/images");
    process.exit(2);
  }
  const list = JSON.parse(readFileSync(listFile, "utf8"));
  const picked = options.take.split(",").map((n) => list.find((p) => p.number === Number(n)) ?? n);
  const missing = picked.filter((p) => typeof p === "string");
  if (missing.length) {
    console.error(`Not in the last search: ${missing.join(", ")}`);
    process.exit(2);
  }
  const creditsFile = path.join(options.to, "CREDITS.md");
  let credits = existsSync(creditsFile) ? readFileSync(creditsFile, "utf8") : "# Picture credits\n\n| File | Title | Author | License | Changes |\n| --- | --- | --- | --- | --- |\n";
  await withCanvas(async (page) => {
    for (const p of picked) {
      const name = `${p.title.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 40).replace(/-$/, "") || "picture"}-${p.number}.webp`;
      const data = await page.evaluate(async ({ data, width }) => {
        const image = new Image();
        image.src = data;
        await image.decode();
        const scale = Math.min(1, width / image.naturalWidth);
        const canvas = Object.assign(document.createElement("canvas"), { width: Math.round(image.naturalWidth * scale), height: Math.round(image.naturalHeight * scale) });
        const context = canvas.getContext("2d");
        context.imageSmoothingQuality = "high";
        context.drawImage(image, 0, 0, canvas.width, canvas.height);
        return canvas.toDataURL("image/webp", 0.82);
      }, { data: await asDataUrl(p.file), width: Number(options.width ?? 1600) });
      writeData(data, path.join(options.to, name));
      const cell = (text) => String(text).replace(/\s*[|\r\n]+\s*/g, " ");
      const license = p.licenseUrl ? `[${NAMES[p.license]}](${p.licenseUrl})` : NAMES[p.license];
      if (!credits.includes(`| ${name} |`)) credits += `| ${name} | [${cell(p.title)}](${p.page}) | ${cell(p.author)} | ${license} | Resized, saved as WebP |\n`;
      writeFileSync(creditsFile, credits);
      const show = p.license.startsWith("by") ? "  Must be credited where people can see it." : "";
      console.log(`${path.join(options.to, name)}  ${NAMES[p.license]}.${show}`);
    }
  });
  console.log(`Credits are in ${creditsFile}. Open each page once to confirm the license.`);
}

if (options.take) await take();
else if (positional.length) await search(positional.join(" "));
else {
  console.error('Usage: node find-images.mjs "<what to look for>" [--shape wide] [--license cc0,pdm,by], then --take 1,4 --to <folder>');
  process.exit(2);
}
