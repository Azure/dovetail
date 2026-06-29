// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Characterization tests for the admin dashboard HTML-escaping and SQL syntax
// highlighting helpers.
//
// As of the escape-fn consolidation, escapeHTML (regex-based) is the single
// canonical escaper; the old DOM-based escapeHtml was removed. escapeHTML is a
// pure function, so this harness needs no DOM shim.
//
// These goldens guard two things the consolidation depends on:
//   1. escapeHTML escapes &, <, >, ", and ' — the quote encoding (&#39;) is
//      what highlightSQL keys off to detect SQL string literals.
//   2. escapeHTML's nullish handling: String(null) -> "null", not "". This is a
//      SHARP EDGE — unlike the removed DOM escapeHtml (which yielded ""), call
//      sites must guard nullish inputs with `|| ''`. Documenting it here so the
//      requirement is explicit and regression-tested.
//
// Golden values captured from the unmodified app.js before the consolidation.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const app = require(path.join(__dirname, '..', 'static', 'app.js'));

test('escapeHtml (DOM-based) is removed; escapeHTML is the sole escaper', () => {
  assert.equal(app.escapeHtml, undefined, 'escapeHtml should no longer be exported');
  assert.equal(typeof app.escapeHTML, 'function', 'escapeHTML should be exported');
});

// escapeHTML: escapes &<>"' including quotes (the canonical impl highlightSQL needs).
test('escapeHTML matches baseline (escapes &<>"\' including quotes)', () => {
  const table = [
    ['<', '&lt;'],
    ['>', '&gt;'],
    ['&', '&amp;'],
    ['"', '&quot;'],
    ["'", '&#39;'],
    ['<a href="x">', '&lt;a href=&quot;x&quot;&gt;'],
    ["O'Brien & co <b>", 'O&#39;Brien &amp; co &lt;b&gt;'],
    ['plain', 'plain'],
    // Representative inputs that used to flow through the DOM escapeHtml at the
    // migrated call sites (addresses, keys, method names, resource types). They
    // contain no quotes, so output is byte-identical to the old escaper.
    ['10.0.0.1:54321', '10.0.0.1:54321'],
    ['/registry/pods/default/nginx', '/registry/pods/default/nginx'],
    ['Range', 'Range'],
  ];
  for (const [input, expected] of table) {
    assert.equal(app.escapeHTML(input), expected,
      `escapeHTML(${JSON.stringify(input)})`);
  }
});

// Nullish sharp edge: escapeHTML stringifies null/undefined. Call sites that
// previously relied on the DOM escaper's null->'' behavior must add `|| ''`.
test('escapeHTML stringifies nullish input (call sites must guard with || "")', () => {
  assert.equal(app.escapeHTML(null), 'null');
  assert.equal(app.escapeHTML(undefined), 'undefined');
  // Call sites guard nullish values with `value || ''`, so the empty string is
  // what actually reaches escapeHTML once guarded — it must pass through as ''.
  assert.equal(app.escapeHTML(''), '');
});

// Numeric input is stringified with no entity changes. The watcher table's
// watch_id flows through escapeHTML defensively; since it is numeric in
// practice, escaping must be visually identical to raw interpolation.
test('escapeHTML stringifies numbers without altering them', () => {
  assert.equal(app.escapeHTML(0), '0');
  assert.equal(app.escapeHTML(123), '123');
  assert.equal(app.escapeHTML(1782569787799556436), '1782569787799556400'); // JS number precision, but no entities
  assert.equal(app.escapeHTML(42.5), '42.5');
});

// --- highlightSQL: spans keyed off escaped input ---------------------------
// Input to highlightSQL is already escapeHTML'd in production (see app.js
// callers), so single quotes arrive as &#39; — the marker the string-literal
// branch detects. These goldens pin the full span output.
test('highlightSQL matches baseline on a SELECT with string/param/comment', () => {
  const raw = "SELECT * FROM kv WHERE name = 'foo' AND id = $1 -- comment";
  const expected =
    '<span class="sql-kw">SELECT</span> * ' +
    '<span class="sql-kw">FROM</span> kv ' +
    '<span class="sql-kw">WHERE</span> name = ' +
    '<span class="sql-str">&#39;foo&#39;</span> ' +
    '<span class="sql-kw">AND</span> id = ' +
    '<span class="sql-param">$1</span> ' +
    '<span class="sql-comment">-- comment</span>';
  assert.equal(app.highlightSQL(app.escapeHTML(raw)), expected);
});

test('highlightSQL matches baseline on an UPDATE with numbers/block comment', () => {
  const raw = 'UPDATE t SET x = 5 /* block */ WHERE y IN (1,2,3)';
  const expected =
    '<span class="sql-kw">UPDATE</span> t ' +
    '<span class="sql-kw">SET</span> x = ' +
    '<span class="sql-num">5</span> ' +
    '<span class="sql-comment">/* block */</span> ' +
    '<span class="sql-kw">WHERE</span> y ' +
    '<span class="sql-kw">IN</span> (' +
    '<span class="sql-num">1</span>,' +
    '<span class="sql-num">2</span>,' +
    '<span class="sql-num">3</span>)';
  assert.equal(app.highlightSQL(app.escapeHTML(raw)), expected);
});

// Guard the property that makes the escape-merge safe: highlightSQL must detect
// string literals via the &#39; produced by escapeHTML. If a future change makes
// escapeHTML stop emitting &#39;, this assertion fails loudly.
test('highlightSQL wraps single-quoted literals in sql-str (the merge guard)', () => {
  const out = app.highlightSQL(app.escapeHTML("WHERE k = 'v'"));
  assert.match(out, /<span class="sql-str">&#39;v&#39;<\/span>/);
});
