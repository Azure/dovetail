// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// CSS token-contract test. After Phase D, every color in style.css is defined
// as a CSS custom property in the :root block; component rules reference those
// via var(). This guards that contract: a raw hex literal added OUTSIDE :root
// (i.e. a color that bypasses the token system) fails the suite.
//
// rgba()/rgb() literals are allowed (used for translucent tints/shadows where a
// dedicated token would be overkill); the rule targets #hex color literals,
// which are the ones that caused palette drift.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const css = fs.readFileSync(
  path.join(__dirname, '..', 'static', 'style.css'),
  'utf8'
);

// Split the :root token block (where hex definitions are allowed) from the rest.
function rootBlockRange(text) {
  const start = text.indexOf(':root');
  const open = text.indexOf('{', start);
  let depth = 0;
  for (let i = open; i < text.length; i++) {
    if (text[i] === '{') depth++;
    else if (text[i] === '}') {
      depth--;
      if (depth === 0) return [start, i];
    }
  }
  throw new Error(':root block not found or unbalanced');
}

test('style.css has a :root token block', () => {
  assert.match(css, /:root\s*\{/);
});

test('no hex color literals outside the :root token block', () => {
  const [rootStart, rootEnd] = rootBlockRange(css);
  const lines = css.split('\n');
  // Compute char offsets per line to map matches back to line numbers.
  const offending = [];
  let offset = 0;
  for (let ln = 0; ln < lines.length; ln++) {
    const line = lines[ln];
    const lineStart = offset;
    offset += line.length + 1; // +1 for the newline
    // Skip lines that fall within the :root block.
    if (lineStart >= rootStart && lineStart <= rootEnd) continue;
    // Flag #hex color literals (3, 4, 6, or 8 digits).
    const m = line.match(/#[0-9a-fA-F]{3,8}\b/);
    if (m) offending.push(`${ln + 1}: ${line.trim()}`);
  }
  assert.deepEqual(
    offending,
    [],
    offending.length
      ? `hex color literals found outside :root (use a --token + var() instead):\n  ${offending.join('\n  ')}`
      : ''
  );
});
