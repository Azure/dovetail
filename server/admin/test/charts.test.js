// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Tests for the shared ECharts option-builder helpers extracted during the
// chart-scaffolding cleanup. These helpers replace blocks of option boilerplate
// that were duplicated verbatim across ~15 render*Chart functions.
//
// SAFETY MODEL: ECharts may internally mutate the option object passed to
// setOption. The original code built a fresh object literal per render, so each
// helper MUST return a brand-new object every call (no shared constants). Two
// properties are tested:
//   1. Structural correctness — the helper output deep-equals the original
//      inline literal it replaces (the strongest guard short of a pixel diff:
//      identical option in => identical render out).
//   2. Fresh-object identity — two calls return distinct objects (no shared
//      reference that ECharts could mutate across charts).
//
// These helpers contain no functions except where a formatter is passed in by
// the caller, so node:assert deepEqual is a faithful comparison.

'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const app = require(path.join(__dirname, '..', 'static', 'app.js'));

// COLORS mirror the values in app.js (kept in sync; asserted below so a drift
// in the source palette fails loudly here).
const COLORS = {
  text: '#e4e4e7',
  textSecondary: '#a1a1aa',
  textMuted: '#71717a',
  surface: '#16181d',
  border: '#2a2d35',
};

test('chart helpers are exported', () => {
  for (const fn of ['legendCompact', 'tsTooltip', 'categoryTimeAxis']) {
    assert.equal(typeof app[fn], 'function', `${fn} should be exported`);
  }
});

test('legendCompact deep-equals the original inline legend block', () => {
  const expected = {
    show: true, top: 0, right: 0,
    textStyle: { color: COLORS.textSecondary, fontSize: 11 },
    itemWidth: 12, itemHeight: 8,
  };
  assert.deepEqual(app.legendCompact(), expected);
});

test('legendCompact returns a fresh object each call (no shared mutation)', () => {
  const a = app.legendCompact();
  const b = app.legendCompact();
  assert.notEqual(a, b, 'must not return a shared constant');
  a.top = 999; // mutating one must not affect the other
  assert.equal(b.top, 0);
});

test('tsTooltip deep-equals the original inline tooltip shell with given formatter', () => {
  const fmt = function (params) { return String(params); };
  const expected = {
    trigger: 'axis',
    backgroundColor: COLORS.surface,
    borderColor: COLORS.border,
    textStyle: { color: COLORS.text, fontSize: 12 },
    formatter: fmt,
  };
  const got = app.tsTooltip(fmt);
  assert.deepEqual(got, expected);
  assert.equal(got.formatter, fmt, 'formatter passed through by reference');
});

test('tsTooltip returns a fresh object each call', () => {
  const fmt = function () {};
  assert.notEqual(app.tsTooltip(fmt), app.tsTooltip(fmt));
});

test('categoryTimeAxis deep-equals the original inline category x-axis', () => {
  const times = ['12:00:00', '12:00:05', '12:00:10'];
  const expected = {
    type: 'category', data: times, boundaryGap: false,
    axisLine: { lineStyle: { color: COLORS.border } },
    axisLabel: { color: COLORS.textMuted, fontSize: 10, interval: 'auto' },
    axisTick: { show: false },
  };
  assert.deepEqual(app.categoryTimeAxis(times), expected);
});

test('categoryTimeAxis returns a fresh object each call', () => {
  const t = [];
  assert.notEqual(app.categoryTimeAxis(t), app.categoryTimeAxis(t));
});
