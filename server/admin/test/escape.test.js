// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Characterization tests for the admin dashboard HTML-escaping and SQL syntax
// highlighting helpers. These are the HIGHEST-VALUE tests in this harness: a
// planned cleanup will merge the two escape functions (escapeHtml, escapeHTML)
// into one, and highlightSQL depends on the entity-encoding of single quotes
// (&#39;) to detect SQL string literals. These golden assertions guarantee that
// merge cannot silently change output.
//
// Golden values were captured from the unmodified app.js before any refactor.
//
// `escapeHtml` is DOM-based (document.createElement('div') + textContent ->
// innerHTML). Node has no DOM, so we install a minimal `global.document` shim
// that reproduces the browser's text-node serialization: it entity-encodes
// &, <, and > but NOT quotes. This must be set before app.js is required's
// escapeHtml is first called; app.js creates the element lazily, so setting it
// here at module top is sufficient.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

// Minimal DOM shim: mimic an element whose innerHTML getter returns the
// HTML-serialized form of its textContent. Browsers escape &, <, > in text
// content but leave " and ' untouched — which is exactly why escapeHtml and
// escapeHTML differ on quotes.
global.document = {
  createElement() {
    let text = '';
    return {
      set textContent(v) { text = v == null ? '' : String(v); },
      get innerHTML() {
        return text
          .replace(/&/g, '&amp;')
          .replace(/</g, '&lt;')
          .replace(/>/g, '&gt;');
      },
    };
  },
};

const app = require(path.join(__dirname, '..', 'static', 'app.js'));

// --- escapeHtml (DOM-based): does NOT escape quotes ------------------------
test('escapeHtml matches baseline (escapes &<> only, not quotes)', () => {
  const table = [
    ['<', '&lt;'],
    ['>', '&gt;'],
    ['&', '&amp;'],
    ['"', '"'],
    ["'", "'"],
    ['<a href="x">', '&lt;a href="x"&gt;'],
    ["O'Brien & co <b>", "O'Brien &amp; co &lt;b&gt;"],
    ['plain', 'plain'],
  ];
  for (const [input, expected] of table) {
    assert.equal(app.escapeHtml(input), expected,
      `escapeHtml(${JSON.stringify(input)})`);
  }
});

// --- escapeHTML (regex-based): DOES escape quotes (&quot; / &#39;) ---------
// This is the canonical impl the cleanup will keep, because highlightSQL needs
// &#39; for string-literal detection.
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
  ];
  for (const [input, expected] of table) {
    assert.equal(app.escapeHTML(input), expected,
      `escapeHTML(${JSON.stringify(input)})`);
  }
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
// string literals via the &#39; produced by escapeHTML. If a future merge makes
// escapeHTML stop emitting &#39;, this assertion fails loudly.
test('highlightSQL wraps single-quoted literals in sql-str (the merge guard)', () => {
  const out = app.highlightSQL(app.escapeHTML("WHERE k = 'v'"));
  assert.match(out, /<span class="sql-str">&#39;v&#39;<\/span>/);
});
