// Collects findings, applies the project's written exceptions and prints one short report.
import { existsSync, readFileSync } from "node:fs";

// Matters of taste. Each one alone is a normal choice, so it is a question and never fails the check.
const STYLE = new Set(["gradient-text", "purple-gradient", "stock-gradient", "glass", "accent-word", "all-centered", "one-radius", "radius-sprawl", "stock-type",
  "cream-and-serif", "black-and-acid", "mono-labels", "numbered-markers", "hairlines", "icon-card-grid", "eyebrow", "colorless", "flat", "warm-paper", "stock-blue"]);
const TOO_MANY = 4;

/** ui-check.json: { "allow": [{ "rule": "gradient-text", "reason": "..." }], "ignore": ["path part"] } */
export function readConfig(file = ["ui-check.json", ".ui/ui-check.json"].find(existsSync) ?? "ui-check.json") {
  if (!existsSync(file)) return { allow: [], ignore: [] };
  let config;
  try {
    config = JSON.parse(readFileSync(file, "utf8"));
  } catch (error) {
    console.error(`${file} is not valid JSON: ${error.message}`);
    process.exit(2);
  }
  const allow = config.allow ?? [];
  const bad = allow.find((entry) => !entry.rule || !(entry.reason?.trim().length >= 15));
  if (bad) {
    console.error(`${file}: "${bad.rule ?? "an entry"}" needs a rule and a real reason (15 characters or more).`);
    process.exit(2);
  }
  return { allow, ignore: config.ignore ?? [] };
}

export class Findings {
  constructor() {
    this.rules = new Map();
  }

  /** level: "broken" (a user is blocked), "tell" (careless or untrue), "style" (a common look: chosen or not?), "note" (look at it). */
  add(level, rule, message, where) {
    if (STYLE.has(rule)) level = "style";
    if (!this.rules.has(rule)) this.rules.set(rule, { level, rule, message, where: new Set() });
    if (where) this.rules.get(rule).where.add(where);
  }

  print(config, json) {
    const allowed = new Map(config.allow.map((entry) => [entry.rule, entry.reason]));
    const all = [...this.rules.values()].map((f) => ({ ...f, where: [...f.where] }));
    // Broken things stay broken whatever the reason, so only tells can be allowed.
    const excused = all.filter((f) => /tell|style/.test(f.level) && allowed.has(f.rule));
    const open = all.filter((f) => !excused.includes(f));
    const styles = open.filter((f) => f.level === "style");
    if (styles.length >= TOO_MANY && !allowed.has("average-look")) {
      open.push({ level: "tell", rule: "average-look", message: "Many of the most common looks at once, so the page resembles everybody else's. Keep the ones that suit this product and choose the rest again.", where: styles.map((f) => f.rule) });
    }
    const failing = open.filter((f) => /broken|tell/.test(f.level));
    if (json) {
      console.log(JSON.stringify({ pass: !failing.length, findings: open, allowed: excused }, null, 2));
      return failing.length ? 1 : 0;
    }
    const titles = {
      broken: "BROKEN: fix these",
      tell: "TELLS: change them, or write the reason in ui-check.json",
      style: "STYLE: common looks. Keep what you chose by comparing, no reason needed in a file",
      note: "NOTES: look and decide",
    };
    for (const level of ["broken", "tell", "style", "note"]) {
      const group = open.filter((f) => f.level === level);
      if (!group.length) continue;
      console.log(`\n${titles[level]}`);
      for (const f of group) {
        console.log(`  ${f.rule}: ${f.message}`);
        for (const where of f.where.slice(0, 5)) console.log(`    ${where}`);
        if (f.where.length > 5) console.log(`    and ${f.where.length - 5} more`);
      }
    }
    if (excused.length) {
      console.log("\nALLOWED by ui-check.json");
      for (const f of excused) console.log(`  ${f.rule}: ${allowed.get(f.rule)}`);
    }
    const count = (level) => open.filter((f) => f.level === level).length;
    console.log(
      `\n${failing.length ? "FAIL" : "PASS"}: ${count("broken")} broken, ${count("tell")} tells, ${count("style")} style questions, ${count("note")} notes`
    );
    return failing.length ? 1 : 0;
  }
}
