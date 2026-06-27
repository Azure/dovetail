// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Characterization tests for the admin dashboard formatting helpers.
//
// These lock in the CURRENT behavior of the pure formatting functions in
// static/app.js so later refactors (var->const, helper extraction) cannot
// silently change output. They are run in an ephemeral node:22-alpine
// container via `make test-js` — no host Node and no dependencies.
//
// Golden values were captured from the unmodified app.js before any refactor.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

// app.js lives one dir up, under static/. The container mounts server/admin
// at /work, so this resolves to /work/static/app.js.
const app = require(path.join(__dirname, '..', 'static', 'app.js'));

test('exports the expected pure helpers', () => {
  for (const fn of ['fmtNum', 'fmtCompact', 'fmtBytes', 'fmtMs', 'fmtNs', 'fmtPct']) {
    assert.equal(typeof app[fn], 'function', `${fn} should be exported`);
  }
});

// Each case: [input, expected]. Golden values from baseline app.js.
const cases = {
  fmtNum: [
    [0, '0'],
    [42, '42'],
    [1000, '1,000'],
    [1234567, '1,234,567'],
    [null, '\u2014'],
    [NaN, '\u2014'],
  ],
  fmtCompact: [
    [0, '0'],
    [999, '999'],
    [1000, '1.0K'],
    [1500, '1.5K'],
    [1e6, '1.0M'],
    [2.5e6, '2.5M'],
    [null, '\u2014'],
    [NaN, '\u2014'],
  ],
  fmtBytes: [
    [0, '0 B'],
    [1, '1 B'],
    [1023, '1023 B'],
    [1024, '1.0 KB'],
    [1536, '1.5 KB'],
    [1048576, '1.0 MB'],
    [1073741824, '1.0 GB'],
    [null, '\u2014'],
    [NaN, '\u2014'],
  ],
  fmtMs: [
    [0, '<0.01ms'],
    [0.005, '<0.01ms'],
    [0.5, '0.50ms'],
    [1, '1.0ms'],
    [250.7, '250.7ms'],
    [1500, '1.50s'],
    [null, '\u2014'],
    [NaN, '\u2014'],
  ],
  fmtNs: [
    [0, '\u2014'],
    [500, '500ns'],
    [1500, '1.5\u00b5s'],
    [1.5e6, '1.5ms'],
    [2e9, '2.00s'],
    [null, '\u2014'],
    [NaN, '\u2014'],
  ],
  fmtPct: [
    [0, '0.0%'],
    [12.34, '12.3%'],
    [99.99, '100.0%'],
    [null, '\u2014'],
    [NaN, '\u2014'],
  ],
};

for (const [fn, table] of Object.entries(cases)) {
  test(`${fn} matches baseline output`, () => {
    for (const [input, expected] of table) {
      assert.equal(
        app[fn](input),
        expected,
        `${fn}(${String(input)}) expected "${expected}" but got "${app[fn](input)}"`
      );
    }
  });
}
