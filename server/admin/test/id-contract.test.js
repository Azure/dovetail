// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// ID-contract test: every element ID that app.js looks up by string literal
// (getElementById('x') or querySelector('#x')) must exist as id="x" in
// index.html. This is a cheap, fast-failing safety net against HTML<->JS drift:
// rename or remove an id in either file and this test goes red instead of the
// dashboard silently breaking at runtime.
//
// Dynamically-constructed IDs (e.g. 'rpc-section-' + id) are intentionally NOT
// checked — they are built at runtime and never appear as static literals.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const STATIC = path.join(__dirname, '..', 'static');
const appJs = fs.readFileSync(path.join(STATIC, 'app.js'), 'utf8');
const html = fs.readFileSync(path.join(STATIC, 'index.html'), 'utf8');

// Collect ids defined in the HTML: id="..."  (and id='...').
const htmlIds = new Set();
for (const m of html.matchAll(/\bid=["']([^"']+)["']/g)) {
  htmlIds.add(m[1]);
}

// Collect ids referenced by string literal in app.js:
//   getElementById('x') / getElementById("x")
//   querySelector('#x')  / querySelector("#x")   (simple #id selectors only)
const referenced = new Set();
for (const m of appJs.matchAll(/getElementById\(\s*["']([^"']+)["']\s*\)/g)) {
  referenced.add(m[1]);
}
for (const m of appJs.matchAll(/querySelector(?:All)?\(\s*["']#([A-Za-z0-9_-]+)["']\s*\)/g)) {
  referenced.add(m[1]);
}

test('index.html defines at least one id (sanity)', () => {
  assert.ok(htmlIds.size > 0, 'expected id= attributes in index.html');
});

test('app.js references at least one static id (sanity)', () => {
  assert.ok(referenced.size > 0, 'expected getElementById literals in app.js');
});

test('every static id referenced by app.js exists in index.html', () => {
  const missing = [...referenced].filter((id) => !htmlIds.has(id)).sort();
  assert.deepEqual(
    missing,
    [],
    missing.length
      ? `app.js references ${missing.length} id(s) not present in index.html: ${missing.join(', ')}`
      : ''
  );
});
