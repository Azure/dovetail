// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import React from 'react';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import type {Props} from '@theme/Footer/Layout';

export default function FooterLayout({logo, links, copyright}: Props) {
  const {siteConfig} = useDocusaurusContext();
  return (
    <footer className="theme-layout-footer footer footer--dark">
      <div className="container">
        <div className="footer__main">
          <div className="footer__brand">
            <Link to="/">{logo}{siteConfig.title}</Link>
            <p>{siteConfig.tagline}</p>
          </div>
          <nav aria-label="Footer">{links}</nav>
        </div>
        <div className="footer__bottom">
          {copyright}
          <Link to="https://github.com/Azure/dovetail/blob/main/LICENSE.txt">MIT License</Link>
        </div>
      </div>
    </footer>
  );
}
