// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Search results from the Pagefind index, grouped by docs section.

const status = document.querySelector(".search-status");
const results = document.querySelector(".search-results");
const input = document.getElementById("search-input");
const docsUrl = status.dataset.docs;

function say(text, withDocsLink) {
  status.textContent = text;
  if (withDocsLink) {
    status.append(" ");
    const link = document.createElement("a");
    link.href = docsUrl;
    link.textContent = "Browse the docs index.";
    status.append(link);
  }
}

// Pagefind excerpts mark matches with <mark>; keep that and drop any other markup.
function excerpt(html) {
  const p = document.createElement("p");
  const parts = html.split(/(<mark>|<\/mark>)/);
  let marked = false;
  for (const part of parts) {
    if (part === "<mark>") { marked = true; continue; }
    if (part === "</mark>") { marked = false; continue; }
    const text = part.replace(/<[^>]*>/g, "");
    if (!text) continue;
    if (marked) {
      const m = document.createElement("mark");
      m.textContent = text;
      p.append(m);
    } else {
      p.append(text);
    }
  }
  return p;
}

async function run() {
  const query = new URLSearchParams(window.location.search).get("q")?.trim() ?? "";
  input.value = query;
  if (!query) {
    say("Type a word or phrase to search the docs.");
    input.focus();
    return;
  }

  say("Loading search…");
  let pagefind;
  try {
    pagefind = await import(new URL("/pagefind/pagefind.js", window.location.href).href);
    await pagefind.init();
  } catch {
    say("Search is unavailable right now.", true);
    return;
  }

  const search = await pagefind.search(query);
  if (search.results.length === 0) {
    say(`No pages match “${query}”.`, true);
    return;
  }

  const pages = await Promise.all(search.results.slice(0, 20).map((r) => r.data()));
  const groups = new Map();
  for (const page of pages) {
    const name = page.meta.section || "Other";
    if (!groups.has(name)) groups.set(name, []);
    groups.get(name).push(page);
  }

  say(`${pages.length} ${pages.length === 1 ? "page matches" : "pages match"} “${query}”.`);
  results.replaceChildren();
  for (const [name, items] of groups) {
    const section = document.createElement("section");
    section.className = "search-group";
    const heading = document.createElement("h2");
    heading.textContent = name;
    const list = document.createElement("ol");
    for (const page of items) {
      const li = document.createElement("li");
      const a = document.createElement("a");
      a.href = page.url;
      a.textContent = page.meta.title || page.url;
      li.append(a, excerpt(page.excerpt));
      list.append(li);
    }
    section.append(heading, list);
    results.append(section);
  }
}

run();
