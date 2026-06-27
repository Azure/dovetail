// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Phase A palette tests. The canonical color source of truth is style.css
// (:root custom properties); app.js resolves them at runtime via readPalette()
// and falls back to bundled hex literals when no DOM is present (the test
// harness) or a property is missing.
//
// These guard two things:
//   1. The fallback hex literals match the documented palette (so the Node
//      harness — and a DOM-less failure mode — renders the intended colors).
//   2. Every CSS custom property that COLOR_TOKENS maps to actually EXISTS in
//      style.css. This is the cross-file drift guard: rename a --var in the CSS
//      and forget to update app.js, and this test goes red.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const STATIC = path.join(__dirname, '..', 'static');
const app = require(path.join(STATIC, 'app.js'));
const css = fs.readFileSync(path.join(STATIC, 'style.css'), 'utf8');

// Canonical fallback palette (must match style.css :root values).
const EXPECTED = {
  primary: '#3385ff',
  primaryDim: '#0066ff',
  success: '#22c55e',
  warning: '#f59e0b',
  error: '#ef4444',
  text: '#e4e4e7',
  textSecondary: '#a1a1aa',
  textMuted: '#71717a',
  bg: '#0f1117',
  surface: '#16181d',
  border: '#2a2d35',
};

test('readPalette and COLOR_TOKENS are exported', () => {
  assert.equal(typeof app.readPalette, 'function');
  assert.equal(typeof app.COLOR_TOKENS, 'object');
  assert.equal(typeof app.COLORS, 'object');
});

test('fallback palette (no DOM) matches the canonical hex values', () => {
  // In the Node harness there is no window/document, so readPalette() must
  // return the bundled fallbacks with no "unresolved" entries.
  const { colors, unresolved } = app.readPalette();
  assert.deepEqual(colors, EXPECTED);
  assert.deepEqual(unresolved, [], 'no DOM => nothing reported as unresolved');
});

test('module COLORS equals the fallback palette in the harness', () => {
  assert.deepEqual(app.COLORS, EXPECTED);
});

test('every COLOR_TOKENS CSS var exists in style.css (cross-file drift guard)', () => {
  // Collect --custom-property names DEFINED in style.css (left-hand side only).
  const defined = new Set();
  for (const m of css.matchAll(/(--[a-z0-9-]+)\s*:/gi)) {
    defined.add(m[1]);
  }
  const missing = [];
  for (const key in app.COLOR_TOKENS) {
    const varName = app.COLOR_TOKENS[key][0];
    if (!defined.has(varName)) missing.push(`${key} -> ${varName}`);
  }
  assert.deepEqual(
    missing,
    [],
    missing.length
      ? `COLOR_TOKENS references CSS vars not defined in style.css: ${missing.join(', ')}`
      : ''
  );
});

test('COLOR_TOKENS fallback literal matches the value defined in style.css', () => {
  // Parse `--var: #hex;` definitions from :root and confirm each token's
  // fallback literal agrees with the stylesheet (keeps the two in sync).
  const cssValue = {};
  for (const m of css.matchAll(/(--[a-z0-9-]+)\s*:\s*(#[0-9a-fA-F]{3,8})\s*;/gi)) {
    cssValue[m[1]] = m[2].toLowerCase();
  }
  const mismatches = [];
  for (const key in app.COLOR_TOKENS) {
    const [varName, fallback] = app.COLOR_TOKENS[key];
    if (cssValue[varName] && cssValue[varName] !== fallback.toLowerCase()) {
      mismatches.push(`${varName}: css=${cssValue[varName]} fallback=${fallback}`);
    }
  }
  assert.deepEqual(mismatches, [], mismatches.join('; '));
});
