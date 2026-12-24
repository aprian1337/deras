// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The landing page's small behaviours. The page is complete without them: the replica gauges
// rest at their end state, and the commands can be selected and copied by hand.

/** FIG. 2: the replica levels rise once, when the figure first comes into view. */
function riseOnce() {
  const figure = document.querySelector<HTMLElement>('[data-replicas]');
  if (!figure || matchMedia('(prefers-reduced-motion: reduce)').matches) return;
  const box = figure.getBoundingClientRect();
  if (box.top < window.innerHeight) return;
  figure.dataset.rise = 'waiting';
  const observer = new IntersectionObserver(
    ([entry]) => {
      if (!entry.isIntersecting) return;
      figure.dataset.rise = 'go';
      observer.disconnect();
    },
    { threshold: 0.5 },
  );
  observer.observe(figure);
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
  riseOnce();
  copyButtons();
}
