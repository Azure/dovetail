// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// ESLint flat config for the Dovetail admin dashboard (optional component).
//
// Intentionally minimal: correctness/hygiene rules only, no formatting rules
// (no Prettier) to avoid churn on the hand-authored ~4k-line app.js. Runs in an
// ephemeral node container via `make lint-js`; no host Node and no committed
// node_modules.
//
// no-undef is deliberately NOT enabled: app.js targets the browser (document,
// window, fetch, echarts, ...) and the files are linted as commonjs for the
// require()-able test seam, so global resolution would add noise without value.
// The focus is the var -> const/let modernization and its closure hazards.

'use strict';

module.exports = [
  {
    files: ['static/app.js', 'test/**/*.js', 'eslint.config.js'],
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'commonjs',
    },
    rules: {
      'no-var': 'error',
      'prefer-const': ['error', { destructuring: 'all' }],
      'no-loop-func': 'error',
    },
  },
];
