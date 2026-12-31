// Functions that run inside the page. Each one must be self-contained.

/** Installed once per document. Shared helpers live on window.__ui. */
export function install() {
  const canvas = document.createElement("canvas");
  canvas.width = canvas.height = 1;
  const ctx = canvas.getContext("2d", { willReadFrequently: true });
  const cache = new Map();
  const rgba = (color) => {
    if (!cache.has(color)) {
      ctx.clearRect(0, 0, 1, 1);
      ctx.fillStyle = color;
      ctx.fillRect(0, 0, 1, 1);
      const [r, g, b, a] = ctx.getImageData(0, 0, 1, 1).data;
      cache.set(color, [r, g, b, a / 255]);
    }
    return cache.get(color);
  };
  const over = (top, under) => {
    const a = top[3] + under[3] * (1 - top[3]);
    if (!a) return [0, 0, 0, 0];
    return [0, 1, 2].map((i) => (top[i] * top[3] + under[i] * under[3] * (1 - top[3])) / a).concat(a);
  };
  const luminance = ([r, g, b]) => {
    const [x, y, z] = [r, g, b].map((v) => {
      const c = v / 255;
      return c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * x + 0.7152 * y + 0.0722 * z;
  };
  const ratio = (a, b) => {
    const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
    return (hi + 0.05) / (lo + 0.05);
  };
  const hsl = ([r, g, b]) => {
    const [x, y, z] = [r / 255, g / 255, b / 255];
    const max = Math.max(x, y, z);
    const min = Math.min(x, y, z);
    const d = max - min;
    const l = (max + min) / 2;
    if (!d) return [0, 0, l];
    const h = max === x ? ((y - z) / d + 6) % 6 : max === y ? (z - x) / d + 2 : (x - y) / d + 4;
    return [h * 60, d / (1 - Math.abs(2 * l - 1)), l];
  };
  const name = (el) => {
    const cls = typeof el.className === "string" ? el.className.trim().split(/\s+/).filter(Boolean).slice(0, 2) : [];
    const text = (el.innerText ?? "").trim().replace(/\s+/g, " ").slice(0, 32);
    return `${el.tagName.toLowerCase()}${el.id ? `#${el.id}` : ""}${cls.map((c) => `.${c}`).join("")}${text ? ` "${text}"` : ""}`;
  };
  const ownText = (el) =>
    [...el.childNodes].filter((n) => n.nodeType === 3).map((n) => n.textContent).join(" ").replace(/\s+/g, " ").trim();
  const opacity = (el) => {
    let value = 1;
    for (let node = el; node && node.nodeType === 1; node = node.parentElement) value *= +getComputedStyle(node).opacity;
    return value;
  };
  const shown = (el) => {
    const box = el.getBoundingClientRect();
    if (box.width < 2 || box.height < 2) return false;
    return el.checkVisibility ? el.checkVisibility({ visibilityProperty: true }) : getComputedStyle(el).visibility !== "hidden";
  };
  const visuallyHidden = (el) => {
    for (let node = el; node && node !== document.body; node = node.parentElement) {
      const s = getComputedStyle(node);
      const box = node.getBoundingClientRect();
      if (s.position === "absolute" && box.width <= 2 && box.height <= 2) return true;
      if (/inset\(50%|rect\(0/.test(`${s.clipPath}${s.clip}`)) return true;
    }
    return false;
  };
  /** A small picture of a page, such as a scaled preview, follows the rules of what it shows. */
  const inPreview = (el) => {
    for (let node = el; node && node !== document.body; node = node.parentElement) {
      if (node.dataset?.uiCheck === "preview") return true;
      if (node.offsetWidth > 40 && node.getBoundingClientRect().width / node.offsetWidth < 0.8) return true;
    }
    return false;
  };
  window.__ui = { rgba, over, ratio, hsl, luminance, name, ownText, opacity, shown, visuallyHidden, inPreview, textDone: new WeakSet() };
}

/** Contrast of text on screen now. Reads the real stack of layers under each piece of text. */
export function contrast() {
  const ui = window.__ui;
  const out = { fail: [], unknown: 0, dimmed: [] };
  const style = document.createElement("style");
  style.textContent = "*{pointer-events:auto!important}";
  document.head.append(style);
  for (const el of document.querySelectorAll("body *")) {
    if (ui.textDone.has(el) || el.closest("svg, [disabled], [aria-disabled=true]")) continue;
    const text = ui.ownText(el);
    if (!text || !/[\p{L}\p{N}]/u.test(text) || !ui.shown(el) || ui.visuallyHidden(el) || ui.inPreview(el)) continue;
    const range = document.createRange();
    const node = [...el.childNodes].find((n) => n.nodeType === 3 && n.textContent.trim());
    range.selectNodeContents(node);
    const box = [...range.getClientRects()].find((r) => r.width > 1);
    if (!box) continue;
    const x = box.left + Math.min(box.width / 2, 40);
    const y = box.top + box.height / 2;
    if (x < 0 || y < 0 || x >= innerWidth || y >= innerHeight) continue;
    const stack = document.elementsFromPoint(x, y);
    const at = stack.indexOf(el);
    if (at < 0 || stack.slice(0, at).some((e) => !el.contains(e) && ui.opacity(e) > 0.05)) continue;
    const s = getComputedStyle(el);
    if (s.webkitTextFillColor === "rgba(0, 0, 0, 0)" || s.backgroundClip === "text") {
      ui.textDone.add(el);
      out.unknown++;
      continue;
    }
    let under = [0, 0, 0, 0];
    let unknown = false;
    for (const layer of stack.slice(at)) {
      const ls = getComputedStyle(layer);
      if (/^(IMG|VIDEO|CANVAS|IFRAME)$/.test(layer.tagName) || layer.closest("svg") || ls.backgroundImage !== "none") {
        unknown = true;
        break;
      }
      under = ui.over(under, ui.rgba(ls.backgroundColor));
      if (under[3] > 0.99) break;
    }
    if (unknown) {
      ui.textDone.add(el);
      out.unknown++;
      continue;
    }
    if (under[3] < 0.99) {
      const scheme = getComputedStyle(document.documentElement).colorScheme;
      under = ui.over(under, scheme === "dark" ? [18, 18, 18, 1] : [255, 255, 255, 1]);
    }
    const alpha = ui.opacity(el);
    if (alpha < 0.05) continue;
    const ink = ui.rgba(s.color);
    const blended = ui.over([ink[0], ink[1], ink[2], ink[3] * alpha], under);
    const size = parseFloat(s.fontSize);
    const need = size >= 24 || (size >= 18.66 && +s.fontWeight >= 700) ? 3 : 4.5;
    const got = ui.ratio(blended, under);
    if (got < need) {
      const line = `${ui.name(el)} has ${got.toFixed(2)}, needs ${need}`;
      if (alpha < 0.95) out.dimmed.push(line);
      else out.fail.push(line);
    }
    // Text caught mid-fade is measured again on the next screen.
    if (alpha > 0.95) ui.textDone.add(el);
  }
  style.remove();
  return out;
}

/** Pairs of texts drawn on top of each other. Text hidden behind a sheet or a bar does not count. */
export function collisions() {
  const ui = window.__ui;
  const items = [];
  for (const el of document.querySelectorAll("body *")) {
    if (el.closest("svg, [aria-hidden=true]") || !ui.ownText(el) || !ui.shown(el) || ui.visuallyHidden(el) || ui.inPreview(el) || ui.opacity(el) < 0.5) continue;
    const lineHeight = parseFloat(getComputedStyle(el).fontSize);
    for (const node of el.childNodes) {
      if (node.nodeType !== 3 || !node.textContent.trim()) continue;
      const range = document.createRange();
      range.selectNodeContents(node);
      for (const r of range.getClientRects()) {
        if (r.width < 4 || r.bottom < 0 || r.top > innerHeight) continue;
        // Line boxes are taller than letters. Keep the band where letters are.
        const middle = (r.top + r.bottom) / 2;
        items.push({ el, left: r.left, right: r.right, top: middle - lineHeight * 0.33, bottom: middle + lineHeight * 0.33 });
      }
    }
  }
  const found = new Set();
  for (let i = 0; i < items.length; i++) {
    for (let j = i + 1; j < items.length; j++) {
      const [a, b] = [items[i], items[j]];
      if (a.el === b.el || a.el.contains(b.el) || b.el.contains(a.el)) continue;
      const [left, right] = [Math.max(a.left, b.left), Math.min(a.right, b.right)];
      const [top, bottom] = [Math.max(a.top, b.top), Math.min(a.bottom, b.bottom)];
      if (right - left < 3 || bottom - top < 3) continue;
      const stack = document.elementsFromPoint((left + right) / 2, (top + bottom) / 2);
      const [x, y] = [stack.indexOf(a.el), stack.indexOf(b.el)];
      if (x < 0 || y < 0) continue;
      const covered = stack.slice(0, Math.max(x, y)).some((layer) => ui.rgba(getComputedStyle(layer).backgroundColor)[3] > 0.5);
      if (!covered) found.add(`${ui.name(a.el)} and ${ui.name(b.el)}`);
    }
  }
  return [...found];
}

/** Layout problems that depend on the width. */
export function layout({ phone }) {
  const ui = window.__ui;
  const out = { overflow: [], clipped: [], targets: [], small: [], images: [] };
  const root = document.documentElement;
  const extra = root.scrollWidth - root.clientWidth;
  const scrollsInside = (el) => {
    for (let node = el.parentElement; node && node !== document.body; node = node.parentElement) {
      if (getComputedStyle(node).overflowX !== "visible") return true;
    }
    return false;
  };
  for (const el of document.querySelectorAll("body *")) {
    if (!ui.shown(el) || el.closest("svg svg, svg *")) continue;
    const box = el.getBoundingClientRect();
    const s = getComputedStyle(el);
    if (extra > 1 && box.right + scrollX > root.clientWidth + 1 && s.position !== "fixed" && !scrollsInside(el)) {
      out.overflow.push(`${ui.name(el)} ends ${Math.round(box.right + scrollX - root.clientWidth)}px past the edge`);
    }
    if (ui.inPreview(el)) continue;
    const text = ui.ownText(el);
    if (text && !ui.visuallyHidden(el)) {
      const cutX = s.overflowX !== "visible" && el.scrollWidth > el.clientWidth + 2 && s.overflowX !== "auto" && s.overflowX !== "scroll";
      const cutY = s.overflowY === "hidden" && el.scrollHeight > el.clientHeight + 4;
      if ((cutX || cutY) && el.clientWidth > 0 && !/^(INPUT|TEXTAREA|SELECT)$/.test(el.tagName)) {
        const planned = s.textOverflow === "ellipsis" || s.webkitLineClamp !== "none";
        if (!planned) out.clipped.push(ui.name(el));
      }
      if (parseFloat(s.fontSize) < 12 && text.length > 2) out.small.push(`${ui.name(el)} at ${s.fontSize}`);
    }
    if (phone && el.matches("a[href], button, input:not([type=hidden]), select, textarea, [role=button], [role=tab], summary")) {
      const label = el.closest("label") ?? (el.id && document.querySelector(`label[for="${CSS.escape(el.id)}"]`));
      const hit = /^(checkbox|radio)$/.test(el.type) && label ? label.getBoundingClientRect() : box;
      // Links inside a sentence, and words that are themselves controls, follow the line height.
      const beside = [...(el.parentElement?.children ?? [])].filter((e) => e.tagName === el.tagName).length;
      const inline = s.display.startsWith("inline") && !s.display.includes("flex") && (ui.ownText(el.parentElement ?? el) || (el.tagName === "BUTTON" && beside > 3 && s.fontSize === getComputedStyle(el.parentElement).fontSize));
      if (!inline && !ui.visuallyHidden(el) && (hit.width < 44 || hit.height < 44)) {
        out.targets.push({ text: `${ui.name(el)} is ${Math.round(hit.width)}x${Math.round(hit.height)}`, tiny: hit.width < 24 || hit.height < 24 });
      }
    }
  }
  out.overflowBy = extra;
  for (const img of document.images) {
    if (img.complete && !img.naturalWidth && img.currentSrc) out.images.push(img.currentSrc.slice(0, 120));
  }
  return out;
}

/** Structure and names. Width does not matter much here. */
export function semantics() {
  const ui = window.__ui;
  const out = { unnamed: [], inert: [], unresolved: [], headings: [], fonts: [], lang: document.documentElement.lang };
  for (const el of document.querySelectorAll("a, button, input:not([type=hidden]), select, textarea")) {
    if (!ui.shown(el)) continue;
    const labelled = (el.getAttribute("aria-labelledby") ?? "").split(/\s+/).map((id) => document.getElementById(id)?.textContent ?? "").join("");
    const inner = el.textContent.trim() || [...el.querySelectorAll("img[alt], svg title, [aria-label]")].map((e) => e.alt || e.textContent || e.getAttribute("aria-label")).join("");
    const field = /^(INPUT|SELECT|TEXTAREA)$/.test(el.tagName);
    const given = el.getAttribute("aria-label") || labelled || el.title || (field ? el.labels?.length || /^(submit|button|reset)$/.test(el.type) : inner);
    if (!given) out.unnamed.push(el.outerHTML.slice(0, 90));
    if (el.tagName === "A") {
      const href = el.getAttribute("href");
      if (href === "#" || href === "" || href?.startsWith("javascript:")) out.inert.push(ui.name(el));
      else if (href?.startsWith("#") && href.length > 1 && !document.getElementById(decodeURIComponent(href.slice(1))) && href !== "#top") {
        out.unresolved.push({ href, text: `${ui.name(el)} points to ${href}, which does not exist` });
      }
    }
  }
  const headings = [...document.querySelectorAll("h1, h2, h3, h4, h5, h6")].filter((h) => h.getClientRects().length); // Hidden visually still counts.
  const h1 = headings.filter((h) => h.tagName === "H1").length;
  if (h1 !== 1) out.headings.push(`${h1} h1 elements, expected 1`);
  headings.forEach((h, i) => {
    if (i && +h.tagName[1] - +headings[i - 1].tagName[1] > 1) out.headings.push(`${ui.name(h)} skips a level`);
  });
  // A family is missing when it renders exactly like two different fallbacks.
  const probe = document.createElement("span");
  probe.style.cssText = "position:absolute;visibility:hidden;font-size:80px;white-space:nowrap";
  probe.textContent = "mmmMWQil10@& handgloves";
  document.body.append(probe);
  const width = (family) => {
    probe.style.fontFamily = family;
    return probe.getBoundingClientRect().width;
  };
  // Generic families, and fonts that come with a system other than this one.
  const generic = /^(serif|sans-serif|monospace|cursive|system-ui|ui-[a-z-]+|-apple-system|BlinkMacSystemFont|inherit|emoji|math|SF (Pro|Mono|UI)[a-z ]*|New York|Iowan Old Style|Palatino( Linotype)?|Avenir( Next)?|Charter|Baskerville|Didot|Futura|Menlo|Monaco|Segoe UI[a-z ]*|Cambria|Constantia|Candara|Calibri|Consolas|Cascadia (Code|Mono))$/i;
  const families = new Set();
  for (const el of document.querySelectorAll("body, h1, h2, h3, p, a, button, code, input")) {
    if (ui.shown(el) && !ui.inPreview(el)) families.add(getComputedStyle(el).fontFamily.split(",")[0].trim());
  }
  // A family used only in bold has no regular face to probe, so a face that did load settles it.
  const bare = (family) => family.replace(/["']/g, "");
  const loaded = new Set([...document.fonts].filter((face) => face.status === "loaded").map((face) => bare(face.family)));
  for (const family of families) {
    if (generic.test(bare(family)) || loaded.has(bare(family))) continue;
    if (width(`${family}, monospace`) === width("monospace") && width(`${family}, serif`) === width("serif")) out.fonts.push(family);
  }
  probe.remove();
  return out;
}

/** Does following this in-page link do anything? Single-page apps route on the hash. */
export async function followHash(href) {
  const state = () => `${document.body.innerText}|${document.querySelectorAll("[aria-current], [aria-selected=true], .active").length}|${scrollY}`;
  const link = [...document.querySelectorAll("a[href]")].find((a) => a.getAttribute("href") === href);
  if (!link) return true; // An earlier link already changed the view.
  let handled = false;
  const watch = new MutationObserver(() => (handled = true));
  watch.observe(document.body, { subtree: true, childList: true, attributes: true, characterData: true });
  const before = state();
  link.click();
  await new Promise((resolve) => setTimeout(resolve, 300));
  watch.disconnect();
  return handled || state() !== before;
}

/** Is there a clear action on the first screen? */
export function firstAction() {
  const ui = window.__ui;
  return [...document.querySelectorAll("a[href], button, input, textarea, select")].some((el) => {
    const b = el.getBoundingClientRect();
    if (!ui.shown(el) || b.top < 0 || b.bottom > innerHeight || b.height < 28) return false;
    return /^(INPUT|TEXTAREA|SELECT)$/.test(el.tagName) || ui.rgba(getComputedStyle(el).backgroundColor)[3] > 0.5 || getComputedStyle(el).backgroundImage !== "none";
  });
}

/** Text that exists but a reader would never see after the page has been scrolled through. */
export function invisibleText() {
  const ui = window.__ui;
  return [...document.querySelectorAll("h1, h2, h3, p, li, a, button")]
    .filter((el) => el.textContent.trim() && ui.shown(el) && !el.closest("[aria-hidden=true], [inert]") && !ui.visuallyHidden(el) && ui.opacity(el) < 0.05)
    .map(ui.name);
}

/** What the page costs a phone right now. */
export function load() {
  const visible = (el) => {
    const b = el.getBoundingClientRect();
    return b.bottom > 0 && b.top < innerHeight && b.right > 0 && b.left < innerWidth;
  };
  const bitmaps = new Map();
  for (const img of document.images) if (img.naturalWidth) bitmaps.set(img.currentSrc, img.naturalWidth * img.naturalHeight * 4);
  const videos = [...document.querySelectorAll("video")];
  return {
    videosPlaying: videos.filter((v) => !v.paused && v.readyState > 1).length,
    videosPlayingOffscreen: videos.filter((v) => !v.paused && v.readyState > 1 && !visible(v)).length,
    canvasMB: [...document.querySelectorAll("canvas")].reduce((sum, c) => sum + c.width * c.height * 4, 0) / 1e6,
    imageMB: [...bitmaps.values()].reduce((a, b) => a + b, 0) / 1e6,
    looping: document.getAnimations().filter((a) => a.playState === "running" && a.effect?.getTiming().iterations === Infinity).length,
    hinted: [...document.querySelectorAll("body *")].filter((el) => getComputedStyle(el).willChange !== "auto").length,
    nodes: document.querySelectorAll("*").length,
  };
}

/** Defaults that show up when nobody made a choice. Measured from the rendered page. */
export function tells() {
  const ui = window.__ui;
  const found = [];
  const tell = (rule, message, where) => found.push({ rule, message, where });
  const all = [...document.querySelectorAll("body, body *")].filter((el) => ui.shown(el) && !ui.visuallyHidden(el) && !ui.inPreview(el));
  const styles = new Map(all.map((el) => [el, getComputedStyle(el)]));
  const area = (el) => {
    const b = el.getBoundingClientRect();
    return b.width * b.height;
  };
  const headings = all.filter((el) => /^H[1-3]$/.test(el.tagName) && el.textContent.trim());
  const isPurple = (c) => {
    const [h, s, l] = ui.hsl(c);
    return c[3] > 0.15 && h >= 235 && h <= 310 && s > 0.35 && l > 0.25 && l < 0.9;
  };

  // Glass is fine over something worth seeing: a picture, a canvas, or content that scrolls under a fixed bar.
  const rich = all.filter((el) => /^(IMG|VIDEO|CANVAS|PICTURE|IFRAME|SVG)$/i.test(el.tagName) || /url\(|gradient\(/.test(styles.get(el).backgroundImage));
  const hasDepthBehind = (el) => {
    for (let up = el; up && up !== document.body; up = up.parentElement) if (/fixed|sticky/.test(getComputedStyle(up).position)) return true;
    const a = el.getBoundingClientRect();
    return rich.some((other) => {
      if (el.contains(other)) return false;
      const b = other.getBoundingClientRect();
      return area(other) > area(el) * 0.5 && b.left < a.right && b.right > a.left && b.top < a.bottom && b.bottom > a.top;
    });
  };
  let glass = 0, flatGlass = 0;
  for (const el of all) {
    const s = styles.get(el);
    const image = s.backgroundImage;
    if (image.includes("gradient(")) {
      const colors = (image.match(/(rgba?|oklch|oklab|color|hsla?|lab|lch)\([^()]*\)|#[0-9a-f]{3,8}/gi) ?? []).map(ui.rgba);
      if (s.backgroundClip === "text" || s.webkitBackgroundClip === "text") {
        tell("gradient-text", "Gradient-filled text. Does it mean something here, and is it the only place?", ui.name(el));
      } else if (colors.some(isPurple) && area(el) > 1500) {
        tell("purple-gradient", "A purple or indigo gradient, often the first one that comes to mind. Fine if it won against other palettes on screen.", ui.name(el));
      }
    }
    if ((s.backdropFilter ?? "none").includes("blur")) {
      glass++;
      if (!hasDepthBehind(el)) flatGlass++;
    }
  }
  if (flatGlass > 1) tell("glass", "Frosted panels over an even background, where nobody can tell they are glass. Give them something to show, or make them solid.", `${flatGlass} elements`);
  else if (glass > 8) tell("glass", "So many frosted panels that nothing is solid ground, and phones slow down. Keep them for what floats.", `${glass} elements`);

  const mono = (s) => /mono|courier|consolas/i.test(s.fontFamily.split(",")[0]);
  const small = (el) => {
    const s = styles.get(el);
    const text = el.textContent.trim();
    if (!s || text.length < 3 || text.length > 48 || parseFloat(s.fontSize) > 15) return false;
    const deco = [el, ...el.querySelectorAll("*")].map((e) => styles.get(e)).filter(Boolean);
    return deco.some((d) => d.textTransform === "uppercase" || parseFloat(d.letterSpacing) > 0.6 || mono(d) || (parseFloat(d.borderTopLeftRadius) > 8 && (d.borderTopWidth !== "0px" || ui.rgba(d.backgroundColor)[3] > 0)));
  };
  for (const h of headings) {
    const before = h.previousElementSibling;
    if (before && small(before)) tell("eyebrow", "A small label sits above headings. Delete it, or move what it says into the heading.", `${ui.name(before)} above ${ui.name(h)}`);
    for (const part of h.querySelectorAll("*")) {
      const a = styles.get(part);
      const b = styles.get(h);
      const text = part.textContent.trim();
      if (!a || !text || text === h.textContent.trim() || text.length < 2) continue;
      // A much smaller hint or count inside the heading is a label, not an accented word.
      if (parseFloat(a.fontSize) < parseFloat(b.fontSize) * 0.75) continue;
      // A quieter gray for a date or a count is ordinary hierarchy; a vivid color is decoration.
      const vividPart = a.color !== b.color && ui.hsl(ui.rgba(a.color))[1] > 0.3;
      if (vividPart || a.fontStyle !== b.fontStyle) {
        tell("accent-word", "One headline word has another color or is in italics. Does that word deserve it?", ui.name(h));
        break;
      }
    }
  }

  const centered = headings.filter((h) => styles.get(h).textAlign === "center");
  if (headings.length >= 4 && centered.length / headings.length >= 0.7) {
    tell("all-centered", "Almost every heading is centered. Would some sections read better from the left edge?", `${centered.length} of ${headings.length} headings`);
  }

  for (const parent of all) {
    const kids = [...parent.children].filter((k) => styles.has(k));
    if (kids.length < 3 || kids.length > 9) continue;
    const boxes = kids.map((k) => k.getBoundingClientRect());
    const row = boxes.filter((b) => Math.abs(b.top - boxes[0].top) < 3);
    if (row.length < 3 || row.some((b) => Math.abs(b.width - row[0].width) > 3) || row[0].width < 160) continue;
    const sameKit = kids.every((k) => {
      const icon = [...k.querySelectorAll("svg, img, i, span, div")].some((e) => {
        const b = e.getBoundingClientRect();
        return b.width > 10 && b.width <= 72 && b.height <= 72 && (/^(svg|img|i)$/i.test(e.tagName) || /\p{Extended_Pictographic}/u.test(ui.ownText(e)));
      });
      return icon && k.querySelector("h2, h3, h4, strong") && k.querySelector("p");
    });
    if (sameKit) tell("icon-card-grid", "Equal cards of icon, title and one sentence. Show each feature working, at the size it deserves.", ui.name(parent));
  }

  // Chips and badges that carry a bullet: a round dot, or a bullet character, inside a small pill.
  const dotted = all.filter((el) => {
    const s = styles.get(el);
    const b = el.getBoundingClientRect();
    const text = el.textContent.trim();
    if (!text || text.length > 40 || b.height > 48 || b.width <= b.height) return false;
    if (parseFloat(s.borderTopLeftRadius) < b.height / 2 - 1) return false;
    if (!ui.rgba(s.backgroundColor)[3] && s.borderTopWidth === "0px") return false;
    if (/^[•●∙·]/.test(text)) return true;
    const isDot = (d, w, h) => w > 0 && w <= 12 && Math.abs(w - h) < 1 && parseFloat(d.borderTopLeftRadius) > 0 && (parseFloat(d.borderTopLeftRadius) >= w / 2 - 0.5 || d.borderTopLeftRadius === "50%");
    const before = getComputedStyle(el, "::before");
    if (before.content !== "none" && (/[•●∙]/.test(before.content) || (isDot(before, parseFloat(before.width), parseFloat(before.height)) && ui.rgba(before.backgroundColor)[3] > 0))) return true;
    return [...el.children].some((kid) => {
      const k = kid.getBoundingClientRect();
      return !kid.textContent.trim() && styles.has(kid) && isDot(styles.get(kid), k.width, k.height) && ui.rgba(styles.get(kid).backgroundColor)[3] > 0;
    });
  });
  if (dotted.length) tell("dot-chip", "A pill with a bullet dot, a very common generated look. Say the status in plain words, or drop the pill.", `${dotted.length}, such as ${ui.name(dotted[0])}`);

  const stripes = all.filter((el) => {
    const s = styles.get(el);
    const b = el.getBoundingClientRect();
    const color = ui.rgba(s.borderLeftColor);
    return b.width >= 160 && b.height >= 40 && parseFloat(s.borderLeftWidth) >= 3 && s.borderTopWidth === "0px" && s.borderRightWidth === "0px" && color[3] > 0.5 && ui.hsl(color)[1] > 0.3;
  });
  if (stripes.length >= 2) tell("side-stripe", "Colored bars down the left edge as decoration. Group with space or a surface instead.", `${stripes.length}, such as ${ui.name(stripes[0])}`);

  const arrows = all.filter((el) => /^(BUTTON|A)$/.test(el.tagName) && /[→↗]$/.test(el.textContent.trim()));
  if (arrows.length >= 3) tell("button-arrows", "An arrow on button after button. Keep it only where it shows direction.", `${arrows.length} controls`);

  const boxedRadius = new Map();
  for (const el of all) {
    const s = styles.get(el);
    const b = el.getBoundingClientRect();
    const r = parseFloat(s.borderTopLeftRadius);
    if (!r || r >= Math.min(b.width, b.height) / 2 - 1) continue;
    if (!ui.rgba(s.backgroundColor)[3] && s.borderTopWidth === "0px" && !/^(IMG|VIDEO)$/.test(el.tagName)) continue;
    const kind = /^(BUTTON|A|INPUT|SELECT|TEXTAREA)$/.test(el.tagName) ? "control" : b.width > 600 ? "panel" : "card";
    if (!boxedRadius.has(r)) boxedRadius.set(r, { kinds: new Set(), count: 0 });
    boxedRadius.get(r).kinds.add(kind);
    boxedRadius.get(r).count++;
  }
  if (boxedRadius.size === 1) {
    const [[r, use]] = boxedRadius;
    if (use.kinds.size >= 2 && use.count >= 6) tell("one-radius", "Controls, cards and panels all share one radius. Scale it with the size of the thing.", `${r}px on ${use.count} elements`);
  }

  const first = (el) => styles.get(el)?.fontFamily.split(",")[0].replace(/["']/g, "").trim() ?? "";
  const h1 = headings.find((h) => h.tagName === "H1") ?? headings[0];
  const stock = /^(inter( variable)?|roboto|arial|helvetica( neue)?|open sans|system-ui|ui-sans-serif|-apple-system|blinkmacsystemfont|segoe ui|sans-serif)$/i;
  if (h1 && stock.test(first(h1)) && stock.test(first(document.body))) {
    tell("stock-type", "Headings and text both use a default typeface. Did you compare others on the real headline?", `${first(h1)} and ${first(document.body)}`);
  }

  const canvasColor = (() => {
    for (const el of [document.body, document.documentElement]) {
      const c = ui.rgba(getComputedStyle(el).backgroundColor);
      if (c[3] > 0.5) return c;
    }
    return [255, 255, 255, 1];
  })();
  const [bgHue, , bgLight] = ui.hsl(canvasColor);
  const headStack = h1 ? styles.get(h1).fontFamily : "";
  const serif = /(^|,)\s*serif\s*$/i.test(headStack) || /playfair|instrument serif|fraunces|cormorant|garamond|dm serif|lora|newsreader|tiempos/i.test(headStack);
  if (serif && bgLight > 0.88 && canvasColor[0] - canvasColor[2] >= 6 && bgHue >= 20 && bgHue <= 70) {
    tell("cream-and-serif", "Cream page with serif headlines, a common pair. Fine if it suits this product better than what you compared it with.", first(h1));
  }
  const vivid = new Map();
  for (const el of all) {
    const c = ui.rgba(styles.get(el).backgroundColor);
    const [h, s, l] = ui.hsl(c);
    if (c[3] > 0.9 && s > 0.6 && l > 0.35 && l < 0.75) vivid.set(Math.round(h / 20) * 20, h);
  }
  if (bgLight < 0.1 && vivid.size === 1) {
    const [hue] = vivid.values();
    if ((hue >= 60 && hue <= 170) || hue <= 25) tell("black-and-acid", "Near-black page with one bright accent, a common pair. Fine if it suits this product better than what you compared it with.", `hue ${Math.round(hue)}`);
  }

  const markers = all.filter((el) => /^0\d( ?\/ ?0?\d+)?\.?$/.test(ui.ownText(el)) && parseFloat(styles.get(el).fontSize) < 40);
  if (markers.length >= 3) tell("numbered-markers", "Decorative 01, 02, 03 markers. Number things only when their order matters.", markers.slice(0, 3).map(ui.ownText).join(" "));
  const labels = all.filter((el) => mono(styles.get(el)) && !el.closest("pre, code, kbd, samp, input, textarea") && parseFloat(styles.get(el).fontSize) <= 13 && /[a-z]{3}/i.test(ui.ownText(el)));
  if (labels.length >= 5) tell("mono-labels", "Small monospace labels as decoration. Keep mono for numbers and code that line up.", `${labels.length}, such as ${ui.name(labels[0])}`);

  const lines = all.filter((el) => {
    const s = styles.get(el);
    return el.getBoundingClientRect().width > 200 && ["Top", "Bottom", "Left", "Right"].every((side) => s[`border${side}Width`] === "1px" && ui.rgba(s[`border${side}Color`])[3] > 0);
  });
  const texts = all.filter((el) => /^(H[1-6]|P|LI)$/.test(el.tagName)).length;
  if (lines.length > 14 && lines.length > texts * 0.6) tell("hairlines", "Thin borders around nearly everything. Separate with space first.", `${lines.length} bordered blocks`);

  return found;
}

/** Counts blocks below the fold that wait, faded out and shifted, for a scroll reveal. */
export function pendingReveals() {
  const ui = window.__ui;
  // Tabs and choosers stack their panels in one place and show one. Those wait for a choice, not for a scroll.
  const stacked = (el) => {
    const at = el.getBoundingClientRect();
    return [...el.parentElement.children].some((other) => {
      const r = other.getBoundingClientRect();
      return other !== el && +getComputedStyle(other).opacity > 0.9 && Math.abs(r.top - at.top) < at.height / 2 && Math.abs(r.left - at.left) < at.width / 2;
    });
  };
  // An animation that runs by the clock ends without a scroll. On a slow computer it may still be running now.
  const running = (el) => el.getAnimations().some((a) => a.timeline === document.timeline && a.playState === "running");
  return [...document.querySelectorAll("body *")].filter((el) => {
    const s = getComputedStyle(el);
    return ui.shown(el) && el.getBoundingClientRect().top > innerHeight && +s.opacity < 0.1 && (s.transform !== "none" || s.translate !== "none") && el.getBoundingClientRect().height > 40 && !stacked(el) && !running(el);
  }).length;
}

/** The color of the page itself. */
export function pageColor() {
  const body = getComputedStyle(document.body).backgroundColor;
  return window.__ui.rgba(body)[3] > 0.5 ? body : getComputedStyle(document.documentElement).backgroundColor;
}

/** Visible words, for the copy rules. */
export function words() {
  const ui = window.__ui;
  return [...document.querySelectorAll("body *")]
    .filter((el) => ui.shown(el) && !ui.inPreview(el) && !el.closest("script, style, svg") && ui.ownText(el))
    .map((el) => ({ text: /^(H[1-6]|P|LI|BUTTON|A)$/.test(el.tagName) ? el.innerText.replace(/\s+/g, " ").trim() : ui.ownText(el), action: /^(BUTTON|A)$/.test(el.tagName), chrome: /^(H[1-6]|BUTTON|A|LABEL)$/.test(el.tagName) }));
}

/** Does the focused element look different from when it is not focused? */
export function focusState() {
  const el = document.activeElement;
  if (!el || el === document.body) return null;
  const read = () => {
    const parts = [];
    // Custom controls, SVG ones above all, often show focus on a part inside them.
    for (const node of [el, el.parentElement, ...[...el.children].slice(0, 12)]) {
      for (const pseudo of [null, "::before", "::after"]) {
        const s = getComputedStyle(node, pseudo);
        parts.push(s.outlineStyle === "none" ? "" : `${s.outlineWidth}${s.outlineColor}`, s.boxShadow, s.backgroundColor, s.borderColor, s.textDecorationLine, s.color, s.transform, s.stroke, s.strokeWidth, s.fill, s.opacity);
      }
    }
    return parts.join("|");
  };
  const on = read();
  const label = window.__ui.name(el);
  const key = [...document.querySelectorAll("*")].indexOf(el);
  el.blur();
  const off = read();
  el.focus({ preventScroll: true });
  return { label, key, visible: on !== off };
}
