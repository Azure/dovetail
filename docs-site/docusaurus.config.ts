// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';

// This runs in Node.js - Don't use client-side code here (browser APIs, JSX...)

const config: Config = {
  title: 'Dovetail',
  tagline: 'Scale Kubernetes with PostgreSQL.',
  favicon: 'img/favicon.ico',

  url: 'https://azure.github.io',
  // GitHub Pages serves this project below /dovetail/; local previews use /.
  baseUrl: process.env.GITHUB_ACTIONS === 'true' ? '/dovetail/' : '/',

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: 'Azure', // Usually your GitHub org/user name.
  projectName: 'dovetail', // Usually your repo name.

  onBrokenLinks: 'throw',

  markdown: {
    hooks: {
      onBrokenMarkdownLinks: 'warn',
    },
  },

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. For example, if your site is Chinese, you
  // may want to replace "en" with "zh-Hans".
  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  // Future flags, see https://docusaurus.io/docs/api/docusaurus-config#future
  future: {
    v4: true, // Improve compatibility with the upcoming Docusaurus v4
  },

  themes: [
    [
      require.resolve('@easyops-cn/docusaurus-search-local'),
      {
        hashed: true,
        docsRouteBasePath: '/',
      },
    ],
  ],

  presets: [
    [
      'classic',
      {
        docs: {
          routeBasePath: '/', // Serve the docs at the site's root
          sidebarPath: './sidebars.ts',
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/Azure/dovetail/tree/main/docs-site/',
        },
        blog: false, // Disable the blog plugin
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],

  themeConfig: {
    // TODO: Replace with Dovetail social card
    // image: 'img/dovetail-social-card.jpg',
    colorMode: {
      respectPrefersColorScheme: true,
      disableSwitch: true,
    },
    navbar: {
      title: 'Dovetail',
      logo: {
        alt: 'Dovetail Logo',
        src: 'img/logo.png',
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'docsSidebar',
          position: 'left',
          label: 'Documentation',
        },
        {to: '/benchmarks', label: 'Benchmarks', position: 'left'},
        {
          href: 'https://github.com/Azure/dovetail',
          label: 'GitHub',
          position: 'right',
        },
      ],
    },
    footer: {
      style: 'dark',
      logo: {
        src: 'img/logo.png',
        alt: '',
        width: 44,
        height: 44,
      },
      links: [
        {
          title: 'Explore',
          items: [
            {label: 'Introduction', to: '/intro'},
            {label: 'Why Dovetail?', to: '/why-dovetail'},
            {label: 'Getting Started', to: '/getting-started'},
            {label: 'Benchmarks', to: '/benchmarks'},
          ],
        },
        {
          title: 'Operations',
          items: [
            {label: 'Deployment', to: '/admin-guide/deployment'},
            {label: 'Kubernetes', to: '/admin-guide/kubernetes'},
            {label: 'Monitoring', to: '/admin-guide/monitoring'},
            {label: 'Backup & Recovery', to: '/admin-guide/backup-recovery'},
          ],
        },
        {
          title: 'Developers',
          items: [
            {label: 'etcd API Reference', to: '/developer-guide/etcd-api'},
            {label: 'Client Libraries', to: '/developer-guide/client-libraries'},
            {label: 'etcdctl', to: '/developer-guide/etcdctl'},
            {label: 'dovetail-ctl', to: '/developer-guide/dovetail-ctl'},
          ],
        },
        {
          title: 'Project',
          items: [
            {label: 'GitHub', href: 'https://github.com/Azure/dovetail'},
            {label: 'Releases', href: 'https://github.com/Azure/dovetail/releases'},
            {label: 'Report an Issue', href: 'https://github.com/Azure/dovetail/issues'},
            {label: 'Contributing', href: 'https://github.com/Azure/dovetail/blob/main/CONTRIBUTING.md'},
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} Microsoft Corporation.`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
