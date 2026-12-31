// Finds Playwright and Chromium wherever they are installed. No dependencies of its own.
import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { execFileSync } from "node:child_process";
import path from "node:path";
import { pathToFileURL } from "node:url";

function findPlaywright() {
  const bases = [path.join(process.cwd(), "package.json"), import.meta.url];
  try {
    const globalRoot = execFileSync("npm", ["root", "-g"], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
      shell: process.platform === "win32",
    }).trim();
    bases.push(path.join(globalRoot, "noop.js"));
  } catch {
    // npm is optional; the project's own copy may be enough.
  }
  for (const base of bases) {
    for (const name of ["playwright", "@playwright/test", "playwright-core"]) {
      try {
        return createRequire(base)(name);
      } catch {
        // Try the next place.
      }
    }
  }
  return null;
}

export async function launchBrowser() {
  const playwright = findPlaywright();
  if (!playwright) {
    console.error(
      "Playwright is not installed. Run `npm i -D playwright && npx playwright install chromium`,\n" +
        "or set CHROME_PATH to an existing Chrome after installing playwright-core."
    );
    process.exit(2);
  }
  const executablePath = process.env.CHROME_PATH || undefined;
  try {
    return await playwright.chromium.launch({ executablePath });
  } catch (error) {
    console.error(`Could not start Chromium: ${error.message.split("\n")[0]}`);
    console.error("Run `npx playwright install chromium`, or set CHROME_PATH to an existing Chrome.");
    process.exit(2);
  }
}

/** Accepts a URL or a path to a local HTML file. */
export function toUrl(target) {
  if (/^[a-z]+:\/\//i.test(target)) return target;
  const [, file, hash = ""] = target.match(/^([^#?]*)([#?].*)?$/);
  if (existsSync(file)) return pathToFileURL(path.resolve(file)).href + hash;
  if (/^[./~]|\.html?$/i.test(file)) {
    console.error(`There is no file ${path.resolve(file)}. Run this from the folder that holds it, or give the full path.`);
    process.exit(2);
  }
  return `https://${target}`;
}

/** Waits for the page to settle without hanging on sites that never go idle. */
export async function open(page, url) {
  const response = await page.goto(url, { waitUntil: "domcontentloaded", timeout: 30_000 });
  await page.waitForLoadState("networkidle", { timeout: 8_000 }).catch(() => undefined);
  await page.evaluate(() => document.fonts?.ready).catch(() => undefined);
  return response;
}

/** Splits `--name value` and `--flag` from positional arguments. */
export function parseArgs(argv, { values = [], flags = [] }) {
  const options = {};
  const positional = [];
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (!arg.startsWith("--")) {
      positional.push(arg);
      continue;
    }
    const name = arg.slice(2);
    if (flags.includes(name)) options[name] = true;
    else if (values.includes(name) && argv[i + 1] !== undefined) options[name] = argv[++i];
    else {
      console.error(`Unknown or incomplete option: ${arg}`);
      process.exit(2);
    }
  }
  return { options, positional };
}
