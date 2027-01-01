// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

import { defineCollection } from 'astro:content';
import { z } from 'astro/zod';
import { glob } from 'astro/loaders';
import { docsSchema } from '@astrojs/starlight/schema';

// The pages live in site/content in the format the reference generators in crates/ write:
// TOML front matter and `@/docs/...md` links, so those generators need no change. A section's
// `_index.md` is the section's own page, at the section's URL.
export const collections = {
  docs: defineCollection({
    loader: glob({
      base: './content',
      pattern: 'docs/**/*.md',
      generateId: ({ entry }) => entry.replace(/(^|\/)_index\.md$/, '').replace(/\.md$/, ''),
    }),
    schema: docsSchema({
      extend: z.object({
        // Order within a section, as in the generators' front matter.
        weight: z.number().optional(),
        // The page tells how to get a release, so it says so until there is one.
        needs_release: z.boolean().optional(),
      }),
    }),
  }),
};
