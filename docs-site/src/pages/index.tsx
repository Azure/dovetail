// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import React from 'react';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Layout from '@theme/Layout';
import CodeBlock from '@theme/CodeBlock';
import styles from './index.module.css';

function HomepageHeader() {
  const {siteConfig} = useDocusaurusContext();
  const logoUrl = useBaseUrl('/img/logo.png');
  return (
    <header className={clsx('hero', styles.heroBanner)}>
      <div className={clsx('container', styles.heroContent)}>
        <img src={logoUrl} alt="Dovetail" className={styles.heroLogo} width="220" height="220" />
        <div>
          <h1 className={styles.heroTitle}>{siteConfig.tagline}</h1>
          <p className={styles.heroSubtitle}>
            Use PostgreSQL as the backing store for Kubernetes. Dovetail serves
            key-value requests, transactions, watches and leases over gRPC.
          </p>
          <div className={styles.buttons}>
            <Link className="button button--primary button--lg" to="/getting-started">
              Get Started
            </Link>
            <Link
              className="button button--secondary button--lg"
              to="https://github.com/Azure/dovetail">
              View on GitHub
            </Link>
          </div>
        </div>
      </div>
    </header>
  );
}

function FeatureHighlight({icon, title, description}: {icon: string; title: string; description: string}) {
  return (
    <div className={styles.featureCard}>
      <div className={styles.featureIcon}>{icon}</div>
      <h3 className={styles.featureTitle}>{title}</h3>
      <p className={styles.featureDescription}>{description}</p>
    </div>
  );
}

function Features() {
  const features = [
    {
      icon: '\uD83D\uDD13',
      title: 'Read Key History',
      description:
        'Read the state of a key or range at a revision that is still available after compaction.',
    },
    {
      icon: '\u26A1',
      title: 'Watch Changes',
      description:
        'Subscribe to a key or prefix and replay retained events after reconnecting.',
    },
    {
      icon: '\u2705',
      title: 'Simplify Operations',
      description:
        'Familiar PostgreSQL tooling for backups, monitoring, and maintenance. No Raft quorum to manage or debug.',
    },
  ];

  return (
    <section className={styles.features}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Why Dovetail?</h2>
        <div className={styles.featuresGrid}>
          {features.map((props, idx) => (
            <FeatureHighlight key={idx} {...props} />
          ))}
        </div>
      </div>
    </section>
  );
}

function OpsHighlight({icon, title, description}: {icon: string; title: string; description: string}) {
  return (
    <div className={styles.opsCard}>
      <div className={styles.opsIcon}>{icon}</div>
      <h3 className={styles.opsTitle}>{title}</h3>
      <p className={styles.opsDescription}>{description}</p>
    </div>
  );
}

function BuiltForOps() {
  const highlights = [
    {
      icon: '\uD83D\uDD0C',
      title: 'etcd Storage APIs',
      description:
        'Use the etcd v3 storage APIs with etcdctl or Kubernetes. Auth and membership changes are not implemented.',
    },
    {
      icon: '\uD83D\uDC18',
      title: 'PostgreSQL Storage',
      description:
        'PostgreSQL stores key versions, lease state and revision metadata in the configured schema.',
    },
    {
      icon: '\uD83D\uDCCA',
      title: 'Built-in Observability',
      description:
        'Admin dashboard with per-RPC latency, watch delivery stats, connection pool metrics, and key-space analysis.',
    },
    {
      icon: '\uD83C\uDFE2',
      title: 'Multi-Tenancy',
      description:
        'Use separate databases, roles and endpoints for independent stores on one PostgreSQL server.',
    },
  ];

  return (
    <section className={styles.opsSection}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Features</h2>
        <div className={styles.opsGrid}>
          {highlights.map((props, idx) => (
            <OpsHighlight key={idx} {...props} />
          ))}
        </div>
      </div>
    </section>
  );
}

function HowItWorks() {
  const archUrl = useBaseUrl('/img/architecture-landing.svg');
  return (
    <section className={styles.howItWorks}>
      <div className="container">
        <h2 className={styles.sectionTitle}>How It Works</h2>
        <p className={styles.howItWorksText}>
          Clients connect to Dovetail over gRPC. Instances share PostgreSQL
          tables and forward key-value writes to the ready leader. Each instance
          reads the event log to deliver updates to its watchers.
        </p>
        <div className={styles.archDiagram}>
          <img
            src={archUrl}
            alt="Dovetail architecture: etcd clients connect via gRPC to Dovetail, which stores data in PostgreSQL"
            className={styles.archImage}
            loading="lazy"
          />
        </div>
      </div>
    </section>
  );
}

function Quickstart() {
  const code = `# With a local instance running on port 3379
etcdctl --endpoints=localhost:3379 put /hello world
etcdctl --endpoints=localhost:3379 get /hello`;

  return (
    <section className={styles.quickstart}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Try Dovetail</h2>
        <p>
          <Link to="/getting-started">Initialize the database and start Dovetail</Link> before running these commands.
        </p>
        <div className={styles.quickstartCode}>
          <CodeBlock language="bash">{code}</CodeBlock>
        </div>
      </div>
    </section>
  );
}

function QuickNavCard({title, description, to}: {title: string; description: string; to: string}) {
  return (
    <Link to={to} className={styles.navCard}>
      <div className={styles.navCardTitle}>
        {title}
        <span style={{marginLeft: 'auto'}}>→</span>
      </div>
      <p className={styles.navCardDesc}>{description}</p>
    </Link>
  );
}

function QuickNav() {
  const navs = [
    {
      title: 'Getting Started',
      description: 'Initialize PostgreSQL and start Dovetail',
      to: '/getting-started',
    },
    {
      title: 'Concepts',
      description: 'Understand key concepts and terminology',
      to: '/concepts/key-value-model',
    },
    {
      title: 'Admin Guide',
      description: 'Deploy, configure, and operate Dovetail',
      to: '/admin-guide/deployment',
    },
    {
      title: 'Developer Guide',
      description: 'Build applications with the etcd API',
      to: '/developer-guide/etcd-api',
    },
    {
      title: 'Backup & Restore',
      description: 'Snapshots, migration, and disaster recovery',
      to: '/admin-guide/backup-recovery',
    },
  ];

  return (
    <section className={styles.quickNav}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Explore Documentation</h2>
        <div className={styles.navGrid}>
          {navs.map((props, idx) => (
            <QuickNavCard key={idx} {...props} />
          ))}
        </div>
      </div>
    </section>
  );
}

function Credibility() {
  return (
    <section className={styles.credibility}>
      <div className="container">
        <p className={styles.credibilityText}>
          Open source from Microsoft. Tested with Kubernetes and K3s. MIT licensed.
        </p>
      </div>
    </section>
  );
}

export default function Home(): React.JSX.Element {
  const {siteConfig} = useDocusaurusContext();
  return (
    <Layout
      title={`${siteConfig.title} - ${siteConfig.tagline}`}
      description="An etcd-compatible key-value store built on PostgreSQL for Kubernetes.">
      <HomepageHeader />
      <main>
        <Features />
        <BuiltForOps />
        <HowItWorks />
        <Quickstart />
        <QuickNav />
        <Credibility />
      </main>
    </Layout>
  );
}
