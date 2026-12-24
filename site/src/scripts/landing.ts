// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The landing page's small behaviours. The page is complete without them: the diagram shows its
// first frame, and commands can be copied by hand.

/** The Copy button beside each command. */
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
  copyButtons();
}
