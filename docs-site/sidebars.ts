// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

const sidebars: SidebarsConfig = {
  docsSidebar: [
    {
      type: 'category',
      label: 'Getting Started',
      collapsed: false,
      items: ['intro', 'why-dovetail', 'getting-started'],
    },
    {
      type: 'category',
      label: 'Concepts',
      items: [
        'concepts/key-value-model',
        'concepts/revisions',
        'concepts/watches',
        'concepts/leases',
        'concepts/transactions',
        'concepts/compaction',
        'concepts/namespaces',
        'concepts/data-model',
      ],
    },
    {
      type: 'category',
      label: 'Admin Guide',
      items: [
        'admin-guide/deployment',
        'operations/revision-fencing',
        'admin-guide/configuration',
        'admin-guide/kubernetes',
        'admin-guide/tls-security',
        'admin-guide/security',
        'admin-guide/namespace-management',
        'admin-guide/postgresql',
        'admin-guide/monitoring',
        'admin-guide/backup-recovery',
        'admin-guide/maintenance',
        'admin-guide/troubleshooting',
      ],
    },
    {
      type: 'category',
      label: 'Developer Guide',
      items: [
        'developer-guide/etcd-api',
        'developer-guide/etcdctl',
        'developer-guide/client-libraries',
        'developer-guide/dovetail-ctl',
      ],
    },
    'benchmarks',
  ],
};

export default sidebars;
