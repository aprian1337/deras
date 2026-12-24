// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// The landing page's motion, one purpose each:
// - the promise cards enter once as the section comes into view,
// - the acknowledgement card plays its four steps once, to explain the order,
// - "Inside a node" lights the part of the diagram each step describes,
// - copy buttons copy a command.
// With reduced motion, everything is shown in its final state and nothing moves.

import { inView, stagger } from 'motion';
import { animate } from 'motion/mini';

const reduce = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
const ease = [0.23, 1, 0.32, 1] as const;

function revealCards() {
  const cards = [...document.querySelectorAll<HTMLElement>('[data-reveal]')];
  if (cards.length === 0 || reduce()) return;
  // Hide only cards still below the fold, so nothing already on screen blinks. Cards that
  // come into view together enter one after another.
  const hidden = cards.filter((card) => card.getBoundingClientRect().top > window.innerHeight);
  hidden.forEach((card) => (card.style.opacity = '0'));
  let batch: HTMLElement[] = [];
  const flush = () => {
    const entering = batch;
    batch = [];
    animate(
      entering,
      { opacity: [0, 1], transform: ['translateY(16px)', 'translateY(0)'] },
      { duration: 0.5, delay: stagger(0.07), ease },
    ).then(() => entering.forEach((card) => card.style.removeProperty('opacity')));
  };
  for (const card of hidden) {
    inView(
      card,
      () => {
        if (batch.length === 0) requestAnimationFrame(flush);
        batch.push(card);
      },
      { amount: 0.1 },
    );
  }
}

function playAcks() {
  const demo = document.querySelector<HTMLElement>('[data-ack-demo]');
  if (!demo || reduce()) return;
  demo.dataset.phase = '0';
  inView(
    demo,
    () => {
      let phase = 0;
      const next = () => {
        phase += 1;
        demo.dataset.phase = String(phase);
        if (phase < 4) window.setTimeout(next, 900);
      };
      window.setTimeout(next, 300);
    },
    { amount: 0.6 },
  );
}

function nodeSteps() {
  const figure = document.querySelector<HTMLElement>('[data-node-figure]');
  const steps = [...document.querySelectorAll<HTMLElement>('[data-node-step]')];
  if (!figure || steps.length === 0) return;
  // The step nearest the middle of the screen is the one being read.
  const observer = new IntersectionObserver(
    (entries) => {
      for (const entry of entries) {
        const step = entry.target as HTMLElement;
        step.classList.toggle('is-current', entry.isIntersecting);
        if (entry.isIntersecting) figure.dataset.step = step.dataset.nodeStep;
      }
    },
    { rootMargin: '-45% 0px -45% 0px' },
  );
  steps.forEach((step) => observer.observe(step));
}

function copyButtons() {
  document.querySelectorAll<HTMLButtonElement>('[data-copy]').forEach((button) => {
    const source = button.closest('.cmd')?.querySelector('[data-copy-source]');
    if (!source || !navigator.clipboard) {
      button.hidden = true;
      return;
    }
    button.addEventListener('click', async () => {
      try {
        await navigator.clipboard.writeText(source.textContent ?? '');
        button.textContent = 'Copied';
      } catch {
        button.textContent = 'Copy failed';
      }
      window.setTimeout(() => (button.textContent = 'Copy'), 1600);
    });
  });
}

function timelineLength() {
  const timeline = document.querySelector<HTMLElement>('.timeline');
  const now = timeline?.querySelector<HTMLElement>('.is-now');
  if (!timeline || !now) return;
  const set = () => timeline.style.setProperty('--done-height', `${now.offsetTop}px`);
  set();
  new ResizeObserver(set).observe(timeline);
}

export function mountLanding() {
  document.documentElement.classList.add('js');
  revealCards();
  playAcks();
  nodeSteps();
  copyButtons();
  timelineLength();
}
