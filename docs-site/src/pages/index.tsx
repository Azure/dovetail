// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import React from 'react';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Layout from '@theme/Layout';
import CodeBlock from '@theme/CodeBlock';
// Brand marks from Simple Icons 14.15.0 (https://simpleicons.org, CC0).
import Kubernetes from '@site/static/img/kubernetes.svg';
import Etcd from '@site/static/img/etcd.svg';
import PostgreSQL from '@site/static/img/postgresql.svg';
import styles from './index.module.css';

function HomepageHeader() {
  const {siteConfig} = useDocusaurusContext();
  const illustration = useBaseUrl('/img/storage.svg');
  const words = siteConfig.tagline.split(' ');
  return (
    <header className={clsx('hero', styles.heroBanner)}>
      <div className={clsx('container', styles.heroContent)}>
        <div>
          <h1 className={styles.heroTitle}>
            {words.slice(0, -1).join(' ')} <span>{words.at(-1)}</span>
          </h1>
          <p className={styles.heroSubtitle}>
            An etcd-compatible storage backend designed for larger datasets,
            larger clusters, and more efficient multi-tenancy.
          </p>
          <div className={styles.buttons}>
            <Link className="button button--primary button--lg" to="/getting-started">
              Get Started <span aria-hidden="true">→</span>
            </Link>
            <Link
              className="button button--secondary button--lg"
              to="/why-dovetail">
              Why Dovetail? <span aria-hidden="true">→</span>
            </Link>
          </div>
        </div>
        <img className={styles.illustration} src={illustration} alt="" width="560" height="430" />
      </div>
    </header>
  );
}

function EcosystemHighlights() {
  return (
    <nav className={clsx('container', styles.highlights)} aria-label="Ecosystem and license">
      <Link to="/admin-guide/kubernetes#local-verification">
        <Kubernetes aria-hidden="true" />
        <strong>Kubernetes</strong>Tested with Kubernetes and K3s
      </Link>
      <Link to="/developer-guide/etcd-api#compatibility-contract">
        <Etcd aria-hidden="true" />
        <strong>etcd v3</strong>Compatible storage APIs
      </Link>
      <Link to="/admin-guide/postgresql">
        <PostgreSQL aria-hidden="true" />
        <strong>PostgreSQL</strong>Native database backend
      </Link>
      <Link to="https://github.com/Azure/dovetail/blob/main/LICENSE.txt">
        <svg viewBox="0 0 24 24" aria-hidden="true">
          <path fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round"
            d="M12 3v18m-5 0h10M4.5 6h15M4.5 6 1 14h7L4.5 6ZM1 14a3.5 3 0 0 0 7 0m11.5-8L16 14h7l-3.5-8ZM16 14a3.5 3 0 0 0 7 0" />
        </svg>
        <strong>MIT License</strong>Free and open source
      </Link>
    </nav>
  );
}

function FeatureHighlight({icon, title, description}: {icon: string; title: string; description: string}) {
  return (
    <div className={styles.featureCard}>
      <svg className={styles.featureIcon} viewBox="0 0 24 24" aria-hidden="true">
        <path d={icon} />
      </svg>
      <h3 className={styles.featureTitle}>{title}</h3>
      <p className={styles.featureDescription}>{description}</p>
    </div>
  );
}

function Features() {
  const features = [
    {
      icon: 'M4 20h16M6 16v-4m6 4V8m6 8V3m-4 4 4-4 4 4',
      title: 'Scale beyond 5,000 nodes',
      description:
        'Keep Events, Leases and other Kubernetes objects in one store as your cluster grows, instead of managing separate etcd clusters.',
      to: '/why-dovetail#scale-kubernetes-beyond-5000-nodes',
    },
    {
      icon: 'M4 6a8 3 0 1 0 16 0 8 3 0 1 0-16 0v12a8 3 0 0 0 16 0V6M4 12a8 3 0 0 0 16 0',
      title: 'Grow beyond etcd’s 8 GiB recommendation',
      description:
        'Expand PostgreSQL storage as objects and their history accumulate. See how one database handled reads and writes across 100 million keys.',
      to: '/benchmarks#large-datasets',
      action: 'Explore benchmarks',
    },
    {
      icon: 'M3 3h6v6H3zM15 3h6v6h-6zM6 9v4h12V9m-6 4v3M5 16h14v5H5z',
      title: 'Run more clusters on shared infrastructure',
      description:
        'Pool PostgreSQL capacity across a fleet while giving each control plane its own database, credentials and endpoint.',
      to: '/why-dovetail#sharing-postgresql-across-clusters',
    },
    {
      icon: 'M3 7h5m4 0h9M3 17h9m4 0h5M12 7a2 2 0 1 1-4 0 2 2 0 1 1 4 0M16 17a2 2 0 1 1-4 0 2 2 0 1 1 4 0',
      title: 'Simplify operations',
      description:
        'Use familiar PostgreSQL tools for replication, backups and recovery instead of maintaining a Raft quorum for each additional etcd cluster.',
      to: '/why-dovetail#postgresql-operations',
    },
  ];

  return (
    <section className={styles.features}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Why Dovetail?</h2>
        <div className={styles.featuresGrid}>
          {features.map(({to, action, ...props}) => (
            <Link key={to} to={to} className={styles.featureLink}>
              <FeatureHighlight {...props} />
              <span>{action ?? 'Learn more'} <span aria-hidden="true">→</span></span>
            </Link>
          ))}
        </div>
      </div>
    </section>
  );
}

function BuiltForOps() {
  const highlights = [
    {
      icon: 'M7 7l-5 5 5 5M17 7l5 5-5 5M14 4l-4 16',
      title: 'etcd v3 storage API',
      to: '/developer-guide/etcd-api',
      description:
        'Use Kubernetes, K3s and etcdctl with transactions, leases, watches and historical reads.',
    },
    {
      icon: 'M4 3h16v6H4zM4 15h16v6H4zM12 9v6M7 6h1m-1 12h1',
      title: 'High availability',
      to: '/admin-guide/deployment#load-balancer-configuration',
      description: 'Route new connections to the elected leader with a built-in readiness probe.',
    },
    {
      icon: 'M3 6h15l-3-3m3 3-3 3M3 12h18M3 18h15l-3-3m3 3-3 3',
      title: 'Concurrent writes',
      to: '/benchmarks',
      description: 'Batch writes into PostgreSQL transactions and execute independent work in parallel.',
    },
    {
      icon: 'M2 12Q12-3 22 12Q12 27 2 12ZM9 12a3 3 0 1 0 6 0a3 3 0 1 0-6 0',
      title: 'Efficient watches',
      to: '/concepts/watches',
      description: 'Share one event reader across live watches on each instance and resume from a retained revision.',
    },
    {
      icon: 'M4 6a8 3 0 1 0 16 0 8 3 0 1 0-16 0v12a8 3 0 0 0 16 0V6M4 12a8 3 0 0 0 16 0',
      title: 'PostgreSQL ecosystem',
      to: '/admin-guide/postgresql#distributed-postgresql-compatibility',
      description:
        'Use PostgreSQL for the full feature set, or check compatibility with CockroachDB, YugabyteDB and Citus.',
    },
    {
      icon: 'M3 3v18h18M8 16v-5M13 16V6M18 16V9',
      title: 'Built-in observability',
      to: '/admin-guide/monitoring',
      description:
        'Inspect the admin dashboard or scrape Prometheus metrics without deploying a separate exporter.',
    },
  ];

  return (
    <section className={styles.opsSection}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Built for Kubernetes</h2>
        <div className={styles.opsGrid}>
          {highlights.map(({to, ...props}) => (
            <Link key={to} to={to}><FeatureHighlight {...props} /></Link>
          ))}
        </div>
      </div>
    </section>
  );
}

function HowItWorks() {
  const archUrl = useBaseUrl('/img/architecture-landing.svg');
  const mobileArchUrl = useBaseUrl('/img/architecture.svg');
  return (
    <section className={styles.howItWorks}>
      <div className="container">
        <h2 className={styles.sectionTitle}>How It Works</h2>
        <p className={styles.howItWorksText}>
          A load balancer checks both Dovetail instances and routes Kubernetes requests
          to the leader. PostgreSQL replicates changes synchronously to a standby,
          where a backup process archives backups to blob storage.
        </p>
        <picture>
          <source media="(max-width: 760px)" srcSet={mobileArchUrl} />
          <img
            src={archUrl}
            alt="Both Dovetail instances connect to the same PostgreSQL primary. Only the leader receives client traffic."
            className={styles.archImage}
            loading="lazy"
          />
        </picture>
        <Link to="/intro#how-it-works">Explore the architecture →</Link>
      </div>
    </section>
  );
}

function Dashboard() {
  const image = useBaseUrl('/img/admin-dashboard.png');
  return (
    <section className={styles.dashboard}>
      <div className="container">
        <div>
          <h2 className={styles.sectionTitle}>Understand your datastore</h2>
          <p>Compare request latency and throughput with watch activity, storage growth and PostgreSQL health in the admin dashboard.</p>
          <p>Use the same data in Grafana by pointing Prometheus at <code>/metrics</code> on the admin listener.</p>
          <Link to="/admin-guide/monitoring#prometheus-and-grafana">Explore monitoring →</Link>
        </div>
        <a href={image}><img src={image} loading="lazy" width="1320" height="790" alt="Open the full-size Dovetail dashboard showing a local read, write and watch workload" /></a>
      </div>
    </section>
  );
}

function Quickstart() {
  const code = 'docker compose -f https://github.com/Azure/dovetail.git#main:docker-compose.quickstart.yml up -d';

  return (
    <section className={styles.quickstart}>
      <div className="container">
        <h2 className={styles.sectionTitle}>Try Dovetail</h2>
        <p>Start Dovetail and PostgreSQL locally with one Docker Compose command.</p>
        <div className={styles.quickstartCode}>
          <CodeBlock language="bash">{code}</CodeBlock>
        </div>
        <Link to="/getting-started#2-try-it">Write your first key →</Link>
      </div>
    </section>
  );
}

export default function Home(): React.JSX.Element {
  return (
    <Layout
      title="Scale Kubernetes Beyond etcd with PostgreSQL"
      description="Dovetail is an open-source, etcd-compatible Kubernetes datastore powered by PostgreSQL. Scale beyond 5,000 nodes and etcd’s recommended 8 GB database size.">
      <HomepageHeader />
      <main className={styles.home}>
        <EcosystemHighlights />
        <Features />
        <HowItWorks />
        <BuiltForOps />
        <Dashboard />
        <Quickstart />
      </main>
    </Layout>
  );
}
