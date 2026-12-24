// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { satteri } from '@astrojs/markdown-satteri';
import { zolaLinks } from './src/plugins/zola-links.mjs';
import { docsSidebar } from './src/lib/sidebar.mjs';

const repository = 'https://github.com/aprian1337/deras';

// Production is served at deras.aprian1337.dev. Workers Builds sets WORKERS_CI_BRANCH; any
// other branch deploys as a preview on two hosts, so previews carry no absolute site URL and
// no canonical link (build.sh passes DERAS_PREVIEW=1).
const preview = process.env.DERAS_PREVIEW === '1';

export default defineConfig({
  site: preview ? undefined : 'https://deras.aprian1337.dev',
  trailingSlash: 'always',
  // No script or stylesheet is inlined by size: the Content-Security-Policy allows inline code
  // only by hash (scripts/postbuild.mjs), so fewer inline blocks means fewer hashes.
  build: { inlineStylesheets: 'never', assets: '_astro' },
  vite: { build: { assetsInlineLimit: 0 } },
  markdown: { processor: satteri({ mdastPlugins: [zolaLinks] }) },
  integrations: [
    starlight({
      title: 'Deras',
      description: 'A native Rust message broker where streams and queues share one log.',
      logo: { dark: './src/assets/logo-dark.svg', light: './src/assets/logo-light.svg', replacesTitle: true },
      favicon: '/favicon.svg',
      social: [{ icon: 'github', label: 'Source code on GitHub', href: repository }],
      editLink: { baseUrl: `${repository}/edit/main/site/` },
      sidebar: docsSidebar(new URL('./content/docs/', import.meta.url)),
      customCss: ['./src/styles/fonts.css', './src/styles/tokens.css', './src/styles/docs.css'],
      components: {
        Header: './src/components/starlight/Header.astro',
        MarkdownContent: './src/components/starlight/MarkdownContent.astro',
        Pagination: './src/components/starlight/Pagination.astro',
        ThemeProvider: './src/components/starlight/ThemeProvider.astro',
        ThemeSelect: './src/components/starlight/ThemeSelect.astro',
      },
      expressiveCode: {
        themes: ['github-dark-dimmed'],
        styleOverrides: { borderRadius: '8px' },
      },
    }),
  ],
});
