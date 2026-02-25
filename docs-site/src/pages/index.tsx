import React from 'react';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Layout from '@theme/Layout';
import styles from './index.module.css';

function HomepageHeader() {
  const {siteConfig} = useDocusaurusContext();
  const logoUrl = useBaseUrl('/img/logo.svg');
  return (
    <header className={clsx('hero', styles.heroBanner)}>
      <div className={clsx("container", styles.heroContent)}>
        <img src={logoUrl} alt="Dovetail" className={styles.heroLogo} width="160" height="160" />
        <div>
          <h1 className={styles.heroTitle}>{siteConfig.title}</h1>
          <p className={styles.heroSubtitle}>{siteConfig.tagline}</p>
          <div className={styles.buttons}>
            <Link
              className="button button--primary button--lg"
              to="/getting-started">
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

function Feature({title, description}: {title: string; description: string}) {
  return (
    <div className={styles.featureCard}>
      <h3 className={styles.featureTitle}>{title}</h3>
      <p className={styles.featureDescription}>{description}</p>
    </div>
  );
}

function Features() {
  const features = [
    {
      title: 'etcd Compatible',
      description: 'Full etcd v3 API support. Works with etcdctl, Kubernetes, and K3s without modification.',
    },
    {
      title: 'PostgreSQL Powered',
      description: 'Built on PostgreSQL for ACID transactions, familiar tooling, and proven reliability.',
    },
    {
      title: 'Scalable Architecture',
      description: 'Scale resources up and out to meet your performance and multi-tenancy needs.',
    },
    {
      title: 'Multi-Tenant',
      description: 'Run multiple isolated namespaces in a single PostgreSQL database.',
    },
  ];

  return (
    <section className={styles.features}>
      <div className="container">
        <div className="row">
          <div className="col col--12">
            <h2 className="text--center">Why Dovetail?</h2>
          </div>
        </div>
        <div className={styles.featuresGrid}>
          {features.map((props, idx) => (
            <Feature key={idx} {...props} />
          ))}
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
      description: 'Install and run Dovetail in minutes',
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

export default function Home(): JSX.Element {
  const {siteConfig} = useDocusaurusContext();
  return (
    <Layout
      title={`${siteConfig.title} - ${siteConfig.tagline}`}
      description="Scalable etcd-compatible key-value store built on PostgreSQL">
      <HomepageHeader />
      <main>
        <Features />
        <QuickNav />
      </main>
    </Layout>
  );
}
