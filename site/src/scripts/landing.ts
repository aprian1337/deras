// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The landing page's small behaviours. The page is complete without them: every panel of the
// read modes shows, sections are already in place, and commands can be copied by hand.

const reduce = () => matchMedia('(prefers-reduced-motion: reduce)').matches;

/** Sections rise into place once, as they first come into view. */
function reveal() {
  const items = [...document.querySelectorAll<HTMLElement>('[data-reveal]')];
  if (reduce() || !('IntersectionObserver' in window)) return;
  const observer = new IntersectionObserver(
    (entries) => {
      for (const entry of entries) {
        if (!entry.isIntersecting) continue;
        (entry.target as HTMLElement).dataset.reveal = 'in';
        observer.unobserve(entry.target);
      }
    },
    { rootMargin: '0px 0px -8% 0px', threshold: 0.12 },
  );
  for (const item of items) {
    // Anything already on screen stays put; only what is below the fold waits to rise.
    if (item.getBoundingClientRect().top < window.innerHeight) continue;
    item.dataset.reveal = 'wait';
    observer.observe(item);
  }
}

/** The read modes as tabs, with arrow keys, Home and End. */
function tabs() {
  document.querySelectorAll<HTMLElement>('[data-modes]').forEach((root) => {
    const list = [...root.querySelectorAll<HTMLButtonElement>('[role="tab"]')];
    const panels = [...root.querySelectorAll<HTMLElement>('[data-mode]')];
    const select = (index: number, focus = false) => {
      list.forEach((tab, i) => {
        const on = i === index;
        tab.setAttribute('aria-selected', String(on));
        tab.tabIndex = on ? 0 : -1;
        panels[i].hidden = !on;
        if (on && focus) tab.focus();
      });
    };
    list.forEach((tab, i) => {
      tab.addEventListener('click', () => select(i));
      tab.addEventListener('keydown', (event) => {
        const last = list.length - 1;
        const next = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: last }[event.key];
        if (next === undefined) return;
        event.preventDefault();
        select((next + list.length) % list.length, true);
      });
    });
    root.dataset.tabs = 'on';
    select(0);
  });
}

/** The simulator's output types itself out, line by line, the first time it is seen. */
function typeOut() {
  const term = document.querySelector<HTMLElement>('[data-type]');
  if (!term || reduce()) return;
  const lines = [...term.querySelectorAll<HTMLElement>('li')];
  if (term.getBoundingClientRect().top < window.innerHeight * 0.8) return;
  lines.forEach((line) => line.classList.add('is-waiting'));
  const observer = new IntersectionObserver(
    ([entry]) => {
      if (!entry.isIntersecting) return;
      observer.disconnect();
      lines.forEach((line, i) => window.setTimeout(() => line.classList.remove('is-waiting'), 220 + i * 160));
    },
    { threshold: 0.4 },
  );
  observer.observe(term);
}

/** The Copy buttons beside each command. */
function copyButtons() {
  if (!navigator.clipboard) return;
  document.querySelectorAll<HTMLButtonElement>('[data-copy]').forEach((button) => {
    const source = button.closest('.cmd')?.querySelector('[data-copy-source]');
    if (!source) return;
    button.hidden = false;
    button.addEventListener('click', async () => {
      try {
        await navigator.clipboard.writeText(source.textContent ?? '');
        button.textContent = 'Copied';
      } catch {
        button.textContent = 'Copy failed';
      }
      window.setTimeout(() => {
        button.textContent = 'Copy';
      }, 1600);
    });
  });
}

export function mountLanding() {
  document.documentElement.classList.add('js');
  tabs();
  reveal();
  typeOut();
  copyButtons();
}
