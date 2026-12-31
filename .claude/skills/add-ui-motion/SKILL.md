---
name: add-ui-motion
description: Add animation, transitions and scroll effects to a web interface that explain something, feel physical and do not crash phones. Use when asked for motion, micro-interactions, hover effects, page transitions, scroll animation, an animated hero, or to make a UI feel alive, smooth or less static, and also when animation is janky, heavy or crashes while scrolling.
license: MIT
---

# Add UI motion

**First, read [no-slop](../no-slop/SKILL.md) and follow it for everything you make and say in this task.**

Motion earns its place by answering a question: what changed, where did it go, what can I touch, what does this product do? The same fade-up on every section answers nothing, and makes people wait to read.

## 1. Choose the moments

List what happens on the screen, then pick:

- **One signature moment** that only this product would have. Usually it is the product working: the caption lights up word by word, the route draws itself, the chart follows the finger.
- **Feedback** for everything people press, drag or toggle.
- **Continuity** where something moves or turns into something else.

Leave the rest still. Content that is ready to read should be visible, not waiting for a scroll.

Set the timing by feel, for the character of this product. References can help (`../find-ui-references/SKILL.md` measures them), and so can this table, but neither is binding. Write what you chose in `DESIGN.md`:

| What | Duration | Easing |
| --- | --- | --- |
| Hover, press | 100 to 150ms | `ease-out` |
| Menus, tabs, panels | 200 to 280ms | `cubic-bezier(0.22, 1, 0.36, 1)` |
| Dialogs, large areas, color changes | 320 to 520ms | the same |
| Small things that pop | 200 to 300ms | `cubic-bezier(0.34, 1.56, 0.64, 1)` |
| Signature moment | up to about 1s, once | the same as panels |

Things leave faster than they arrive. Overshoot suits small, playful objects and looks broken on panels and text.

## 2. Build it

Use the lightest tool that works: CSS transitions, then CSS keyframes, then `animation-timeline: view()` for scroll-linked effects, then the Web Animations API. Add a library only for what these cannot do, such as interruptible springs, layout animation or long timelines, and use the one the project already has.

Patterns with code are in [references/patterns.md](references/patterns.md): variable-weight headline, pinned steps, moving wall, play only on screen, a figure that follows the pointer, scroll-linked entrance, height and view transitions.

Rules that prevent most problems:

- Animate `transform` and `opacity`. Color is fine on small areas. Width, height, top, blur and large shadows are slow.
- Name the properties. `transition: all` animates things you did not mean.
- The resting CSS is the finished state, and the animation comes from somewhere else (`from { … }`). If a script fails, the page is still complete.
- Motion follows input at once and can be interrupted. Never block a click until an animation ends.
- Do not take over scrolling. Smooth-scroll libraries break habits, keyboards and phones.

## 3. Keep phones alive

Pages that crash while scrolling nearly always keep too much media alive at once. Phones, iPhones above all, close a tab that uses too much memory, and it never shows up on a laptop.

- One live player, canvas, WebGL scene or embed per page. Show the rest as posters or still frames and swap the live one in.
- Play video and loops only while on screen, and stop them when they leave. For heavy players, remove them from the page.
- Video clips: short, muted, `playsinline`, `preload="none"`, with a poster, no larger than they are shown.
- `will-change` only on what is about to move, removed afterwards. Each one costs memory.
- An image costs width x height x 4 bytes in memory, whatever its file size. 4000 x 3000 is 48 MB.
- Clean up timers, observers and animation frames when a component goes away.

`check-ui` reports videos, loops and image memory at phone size. It runs desktop Chromium, so it cannot prove a page is safe on a real phone. For heavy pages, ask the user to try one.

## 4. Respect the person

- With `prefers-reduced-motion: reduce`, show the finished state. Do not hide content or remove feedback; a short fade is fine.
- Anything that moves by itself for more than five seconds needs a pause button (WCAG 2.2.2).
- Nothing flashes more than three times a second.
- Do not loop anything near text people are reading, or in a tool, except to show work in progress.

## 5. Check

Watch it at normal speed, then record or step through frames to catch jumps. Press things quickly and twice. Turn on reduced motion. Then run `check-ui`.
