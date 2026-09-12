// Dovetail Admin Dashboard — Main application logic
// Polls /admin/api/metrics every 5s, updates DOM and ECharts instances.

(function () {
  'use strict';

  // ---------------------------------------------------------------------------
  // Configuration
  // ---------------------------------------------------------------------------

  const POLL_INTERVAL = 5000; // ms
  const HISTORY_DURATION = '1h';
  // Per-array cap for time-series histories. Sized for the 1h window at 5s
  // polling (720 samples) plus a small headroom for live samples that arrive
  // between preload completion and the next ring-rollover.
  const MAX_HISTORY_POINTS = 750;
  const STALE_AFTER_MS = POLL_INTERVAL * 3;

  // Hero stats — aggregate RPC request/s tracking
  let prevTotalRPCCount = null;
  let prevRPCTimestamp = null;
  let lastSuccessfulFetchAt = 0;
  const deltaValues = {};
  const heroSparkData = {};
  const latestHealthInputs = { metrics: null, pg: null };

  // Theme palette for ECharts. The canonical source of truth is the CSS custom
  // properties in style.css (:root). readPalette() resolves each token from the
  // live stylesheet at startup so charts always track the CSS theme; the hex
  // literals here are fallbacks used only if a property is missing/empty or when
  // there is no DOM (e.g. the Node test harness). Keep these fallbacks in sync
  // with style.css as a safety net — readPalette() prefers the CSS value.
  const COLOR_TOKENS = {
    primary: ['--color-primary-light', '#3385ff'],
    primaryDim: ['--color-primary', '#0066ff'],
    success: ['--color-success', '#22c55e'],
    warning: ['--color-warning', '#f59e0b'],
    error: ['--color-error', '#ef4444'],
    text: ['--text-primary', '#e4e4e7'],
    textSecondary: ['--text-secondary', '#a1a1aa'],
    textMuted: ['--text-muted', '#71717a'],
    bg: ['--bg-primary', '#0f1117'],
    surface: ['--bg-surface', '#16181d'],
    border: ['--border-color', '#2a2d35'],
  };

  // readPalette resolves COLOR_TOKENS from the document's CSS custom properties,
  // falling back to the bundled literal when the property is absent/empty or no
  // DOM is available. Returns { colors, unresolved } so the caller can warn if a
  // token failed to resolve from CSS (a sign of a renamed/removed --var).
  function readPalette() {
    const colors = {};
    const unresolved = [];
    let cs = null;
    if (typeof window !== 'undefined' && window.getComputedStyle && typeof document !== 'undefined') {
      cs = window.getComputedStyle(document.documentElement);
    }
    for (const key in COLOR_TOKENS) {
      const varName = COLOR_TOKENS[key][0];
      const fallback = COLOR_TOKENS[key][1];
      let value = '';
      if (cs) value = cs.getPropertyValue(varName).trim();
      if (!value) {
        value = fallback;
        if (cs) unresolved.push(varName); // had a DOM but the var didn't resolve
      }
      colors[key] = value;
    }
    return { colors, unresolved };
  }

  const _palette = readPalette();
  const COLORS = _palette.colors;
  if (typeof console !== 'undefined' && _palette.unresolved.length > 0) {
    console.warn('admin: unresolved CSS color tokens (using fallbacks):', _palette.unresolved.join(', '));
  }
  const RPC_TREEMAP_COLORS = [
    COLORS.primary, COLORS.primaryDim, COLORS.success, COLORS.warning,
    '#8b5cf6', '#ec4899', '#06b6d4', '#84cc16', '#f97316', '#6366f1',
    '#14b8a6', '#e879f9',
  ];

  // Shared ECharts base options
  const CHART_DEFAULTS = {
    backgroundColor: 'transparent',
    textStyle: { color: COLORS.textSecondary, fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif' },
    grid: { top: 30, right: 16, bottom: 28, left: 52, containLabel: false },
    tooltip: {
      trigger: 'axis',
      backgroundColor: COLORS.surface,
      borderColor: COLORS.border,
      textStyle: { color: COLORS.text, fontSize: 12 },
    },
  };

  // Shared ECharts option-fragment builders. These replace boilerplate that was
  // duplicated verbatim across the time-series render*Chart functions.
  //
  // IMPORTANT: each returns a FRESH object every call. ECharts may mutate the
  // option object handed to setOption, and the original code built a new literal
  // per render — sharing a single constant across charts would let one chart's
  // internal mutation leak into another. Do not hoist these into constants.

  // legendCompact is the small top-right legend used by the multi-series
  // time-series charts (cpu/mem/net/disk/watch/read-pipeline).
  function legendCompact() {
    return {
      show: true, top: 0, right: 0,
      textStyle: { color: COLORS.textSecondary, fontSize: 11 },
      itemWidth: 12, itemHeight: 8,
    };
  }

  // tsTooltip is the axis-trigger tooltip shell shared by the time-series
  // charts. The per-chart formatter is supplied by the caller.
  function tsTooltip(formatter) {
    return {
      trigger: 'axis',
      backgroundColor: COLORS.surface,
      borderColor: COLORS.border,
      textStyle: { color: COLORS.text, fontSize: 12 },
      formatter: formatter,
    };
  }

  // categoryTimeAxis is the category x-axis (time labels) shared by the
  // time-series charts. `times` is the array of formatted time strings.
  function categoryTimeAxis(times) {
    return {
      type: 'category', data: times, boundaryGap: false,
      axisLine: { lineStyle: { color: COLORS.border } },
      axisLabel: { color: COLORS.textMuted, fontSize: 10, interval: 'auto' },
      axisTick: { show: false },
    };
  }

  // ---------------------------------------------------------------------------
  // Chart instances (lazy-initialized)
  // ---------------------------------------------------------------------------

  let cmdqChart = null;
  let poolWriteChart = null;
  let poolReadChart = null;
  let poolWatchChart = null;
  let poolLeaseChart = null;
  let keyspaceChart = null;
  let watchDeliveryChart = null;
  let readPipelineChart = null;
  let processCpuChart  = null;
  let processMemChart  = null;
  let processNetChart  = null;
  let processDiskChart = null;
  let grpcConnChart = null;
  let storageChart = null;
  let storageWaterfallChart = null;
  let rpcTreemapChart = null;

  // RPC per-method charts: Map<method, { line: ECharts, heat: ECharts }>
  const rpcCharts = {};

  // History arrays for time-series charts
  const cmdqHistory = [];
  const poolHistory = [];
  const watchDeliveryHistory = [];
  const readPipelineHistory = [];
  const processHistory = [];
  const grpcConnHistory = [];
  const storageHistory = [];
  const pgSizeHistory = [];

  // Previous snapshots for delta calculations (cumulative counters)
  let prevCmdq = null;
  let prevWatch = null;
  let prevReadPipeline = null;
  let prevProcess = null;
  let processNumCPU = 1;
  let prevGRPCConn = null;

  // ---------------------------------------------------------------------------
  // Formatting helpers
  // ---------------------------------------------------------------------------

  function fmtNum(n) {
    if (n == null || isNaN(n)) return '—';
    return n.toLocaleString('en-US');
  }

  function fmtCompact(n) {
    if (n == null || isNaN(n)) return '—';
    if (n >= 1e6) return (n / 1e6).toFixed(1) + 'M';
    if (n >= 1e3) return (n / 1e3).toFixed(1) + 'K';
    return n.toLocaleString('en-US');
  }

  function fmtBytes(b) {
    if (b == null || isNaN(b)) return '—';
    if (b === 0) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    let i = Math.floor(Math.log(b) / Math.log(1024));
    if (i >= units.length) i = units.length - 1;
    return (b / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1) + ' ' + units[i];
  }

  function fmtMs(ms) {
    if (ms == null || isNaN(ms)) return '—';
    if (ms < 0.01) return '<0.01ms';
    if (ms < 1) return ms.toFixed(2) + 'ms';
    if (ms < 1000) return ms.toFixed(1) + 'ms';
    return (ms / 1000).toFixed(2) + 's';
  }

  function fmtNs(ns) {
    if (ns == null || isNaN(ns) || ns === 0) return '—';
    if (ns < 1000) return ns.toFixed(0) + 'ns';
    if (ns < 1e6) return (ns / 1000).toFixed(1) + 'µs';
    if (ns < 1e9) return (ns / 1e6).toFixed(1) + 'ms';
    return (ns / 1e9).toFixed(2) + 's';
  }

  function fmtPct(f) {
    if (f == null || isNaN(f)) return '—';
    return f.toFixed(1) + '%';
  }

  function fmtTime(ts) {
    const d = new Date(ts);
    return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  }

  function fmtAbsTime(d) {
    return d.toLocaleString([], { year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' });
  }

  function timeAgo(d) {
    const secs = Math.floor((Date.now() - d.getTime()) / 1000);
    if (secs < 5)  return 'just now';
    if (secs < 60) return secs + 's ago';
    const mins = Math.floor(secs / 60);
    if (mins < 60) return mins + 'm ago';
    const hrs = Math.floor(mins / 60);
    if (hrs < 24)  return hrs + 'h ago';
    const days = Math.floor(hrs / 24);
    return days + 'd ago';
  }

  // fmtVacuumTime renders a vacuum timestamp as relative time with absolute tooltip.
  // Returns '—' for falsy values or zero-value timestamps (before year 2000).
  const EPOCH_2000 = new Date('2000-01-01T00:00:00Z').getTime();
  function fmtVacuumTime(raw) {
    if (!raw) return '—';
    const d = new Date(raw);
    if (isNaN(d.getTime()) || d.getTime() < EPOCH_2000) return '—';
    return '<span data-tip="' + fmtAbsTime(d) + '">' + timeAgo(d) + '</span>';
  }

  function fmtVacuumText(raw) {
    if (!raw) return '—';
    const d = new Date(raw);
    if (isNaN(d.getTime()) || d.getTime() < EPOCH_2000) return '—';
    return timeAgo(d) + ' (' + fmtAbsTime(d) + ')';
  }

  function heatColor(score) {
    const s = Math.max(0, Math.min(1, score || 0));
    if (s < 0.33) return 'rgba(34, 197, 94, ' + (0.12 + s * 0.35).toFixed(2) + ')';
    if (s < 0.66) return 'rgba(245, 158, 11, ' + (0.16 + s * 0.35).toFixed(2) + ')';
    return 'rgba(239, 68, 68, ' + (0.18 + s * 0.42).toFixed(2) + ')';
  }

  function setText(id, text) {
    const el = document.getElementById(id);
    if (el) el.textContent = text;
  }

  function setDelta(id, value, formatter) {
    if (value == null || isNaN(value)) return;
    const el = document.getElementById(id);
    if (!el) return;
    const prev = deltaValues[id];
    deltaValues[id] = value;
    if (prev == null || prev === value) return;
    const diff = value - prev;
    const parent = el.parentElement || el;
    let delta = parent.querySelector('.metric-delta[data-for="' + id + '"]');
    if (!delta) {
      delta = document.createElement('span');
      delta.className = 'metric-delta';
      delta.setAttribute('data-for', id);
      parent.appendChild(delta);
    }
    const cls = diff > 0 ? 'delta-up' : 'delta-down';
    const arrow = diff > 0 ? '↑' : '↓';
    const fmt = formatter || fmtCompact;
    delta.className = 'metric-delta ' + cls;
    delta.textContent = arrow + ' ' + fmt(Math.abs(diff));
    setTimeout(function () { delta.classList.add('fade'); }, 5000);
  }

  function pushHeroSpark(id, value) {
    if (value == null || isNaN(value)) return;
    if (!heroSparkData[id]) heroSparkData[id] = [];
    heroSparkData[id].push(value);
    if (heroSparkData[id].length > 30) heroSparkData[id].shift();
    renderHeroSpark(id);
  }

  function renderHeroSpark(id) {
    const el = document.getElementById(id);
    if (!el || !el.parentElement) return;
    const values = heroSparkData[id] || [];
    let spark = el.parentElement.querySelector('.hero-sparkline');
    if (!spark) {
      spark = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
      spark.setAttribute('class', 'hero-sparkline');
      spark.setAttribute('viewBox', '0 0 60 20');
      spark.setAttribute('aria-hidden', 'true');
      el.parentElement.appendChild(spark);
    }
    if (values.length < 2) {
      spark.innerHTML = '';
      return;
    }
    const min = Math.min.apply(null, values);
    const max = Math.max.apply(null, values);
    const span = max - min || 1;
    const pts = [];
    for (let i = 0; i < values.length; i++) {
      const x = values.length === 1 ? 0 : (i / (values.length - 1)) * 60;
      const y = 18 - ((values[i] - min) / span) * 16;
      pts.push(x.toFixed(1) + ',' + y.toFixed(1));
    }
    spark.innerHTML = '<polyline points="' + pts.join(' ') + '" fill="none" stroke="' + COLORS.primary + '" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" />';
  }

  function wireHeroClickThrough() {
    const targets = {
      'hero-pg-disk': ['storage', 'storage-chart-card'],
      'hero-dt-disk': ['storage', 'storage-chart-card'],
      'hero-keys': ['storage', 'keyspace-card'],
      'hero-revisions': ['storage', 'revision-card'],
      'hero-watchers': ['watch', 'watch-delivery-card'],
      'hero-rps': ['rpc', 'rpc-card'],
      'kpi-watch-streams': ['watch', 'watch-delivery-card'],
      'kpi-watch-watchers': ['watch', 'watch-delivery-card'],
      'kpi-watch-delivered': ['watch', 'watch-delivery-card'],
      'kpi-watch-errors': ['watch', 'watch-delivery-card'],
      'kpi-rpc-methods': ['rpc', 'rpc-card'],
      'kpi-rpc-rps': ['rpc', 'rpc-card'],
      'kpi-rpc-error-rate': ['rpc', 'rpc-card'],
      'kpi-rpc-p99': ['rpc', 'rpc-card'],
      'kpi-infra-write': ['infrastructure', 'throughput-card'],
      'kpi-infra-read': ['infrastructure', 'readpipeline-card'],
      'kpi-infra-conns': ['infrastructure', 'grpcconn-card'],
      'kpi-infra-pool': ['infrastructure', 'pool-card'],
      'kpi-db-size': ['database', 'pg-sizes-card'],
      'kpi-db-cache': ['database', 'pg-cache-card'],
      'kpi-db-active': ['database', 'pg-conn-state-card'],
      'kpi-db-locks': ['database', 'pg-locks-card'],
      'kpi-storage-active': ['storage', 'keyspace-card'],
      'kpi-storage-db-size': ['storage', 'storage-chart-card'],
      'kpi-storage-pending': ['storage', 'compaction-card'],
    };
    const ids = Object.keys(targets);
    for (let i = 0; i < ids.length; i++) {
      (function (id) {
        const value = document.getElementById(id);
        const stat = value ? value.parentElement : null;
        if (!stat) return;
        stat.setAttribute('role', 'button');
        stat.setAttribute('tabindex', '0');
        stat.addEventListener('click', function () { jumpToHeroTarget(targets[id]); });
        stat.addEventListener('keydown', function (e) {
          if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault();
            jumpToHeroTarget(targets[id]);
          }
        });
      })(ids[i]);
    }
  }

  function jumpToHeroTarget(target) {
    if (!target) return;
    switchTab(target[0]);
    window.location.hash = target[0];
    setTimeout(function () {
      const card = document.getElementById(target[1]);
      if (!card) return;
      const group = card.closest('details');
      if (group) group.open = true;
      card.scrollIntoView({ behavior: 'smooth', block: 'center' });
      card.classList.remove('glow-highlight');
      void card.offsetWidth;
      card.classList.add('glow-highlight');
      setTimeout(function () { card.classList.remove('glow-highlight'); }, 1100);
    }, 80);
  }

  function markCardUpdated(cardId) {
    const card = document.getElementById(cardId);
    if (!card) return;
    card.classList.remove('loading');
    const header = card.querySelector('.card-header');
    if (!header) return;
    let stamp = header.querySelector('.card-updated');
    if (!stamp) {
      stamp = document.createElement('span');
      stamp.className = 'card-updated';
      const badge = header.querySelector('.card-badge');
      header.insertBefore(stamp, badge || null);
    }
    stamp.textContent = 'updated ' + fmtTime(new Date());
  }

  function initializeSkeletons() {
    const cards = document.querySelectorAll('.card');
    for (let i = 0; i < cards.length; i++) cards[i].classList.add('loading');
  }

  function setDataFresh() {
    lastSuccessfulFetchAt = Date.now();
    const banner = document.getElementById('stale-banner');
    if (banner) banner.classList.add('hidden');
    const dot = document.querySelector('.header .status-dot');
    if (dot) dot.classList.remove('stale');
  }

  function checkStaleData() {
    if (!lastSuccessfulFetchAt) return;
    const stale = Date.now() - lastSuccessfulFetchAt > STALE_AFTER_MS;
    const banner = document.getElementById('stale-banner');
    if (banner) banner.classList.toggle('hidden', !stale);
    const dot = document.querySelector('.header .status-dot');
    if (dot) dot.classList.toggle('stale', stale);
    updateSystemHealth();
  }

  function setFavicon(color) {
    const link = document.querySelector('link[rel="icon"]');
    if (!link) return;
    const svg = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16"><circle cx="8" cy="8" r="7" fill="' + color + '"/></svg>';
    link.href = 'data:image/svg+xml,' + encodeURIComponent(svg);
  }

  function updateSystemHealth() {
    const reasons = [];
    let severity = 0;
    if (lastSuccessfulFetchAt && Date.now() - lastSuccessfulFetchAt > STALE_AFTER_MS) {
      severity = Math.max(severity, 2);
      reasons.push('metrics stale');
    }
    const m = latestHealthInputs.metrics || {};
    if (m.watch && ((m.watch.delivery_errors || 0) > 0 || (m.watch.events_dropped || 0) > 0)) {
      severity = Math.max(severity, 1);
      reasons.push('watch delivery issues');
    }
    if (m.revision && (m.revision.compaction_phase || 0) === 0 && (m.revision.compaction_pending || 0) > 0) {
      severity = Math.max(severity, 2);
      reasons.push('compaction stalled');
    }
    const pg = latestHealthInputs.pg || {};
    const overview = unwrap(pg.pg_overview);
    if (overview && overview.max_connections > 0 && overview.total_connections / overview.max_connections >= 0.85) {
      severity = Math.max(severity, 1);
      reasons.push('Postgres connections high');
    }
    const locks = unwrap(pg.pg_locks);
    if (locks && (locks.waiting_backends || 0) > 0) {
      severity = Math.max(severity, 1);
      reasons.push('lock waiters present');
    }

    const dot = document.getElementById('health-dot');
    if (!dot) return;
    dot.className = 'health-dot ' + (severity === 0 ? 'health-ok' : (severity === 1 ? 'health-warn' : 'health-error'));
    dot.setAttribute('data-tip', reasons.length ? reasons.join(' · ') : 'All monitored signals healthy');
    setFavicon(severity === 0 ? '#22c55e' : (severity === 1 ? '#f59e0b' : '#ef4444'));
  }

  function shortMethod(method) {
    // "/etcdserverpb.KV/Range" -> "Range"
    const parts = method.split('/');
    return parts[parts.length - 1] || method;
  }

  function hashString(s) {
    let h = 0;
    for (let i = 0; i < (s || '').length; i++) {
      h = ((h << 5) - h + s.charCodeAt(i)) | 0;
    }
    return Math.abs(h);
  }

  function rpcTreemapColor(method, errRate) {
    void errRate;
    return RPC_TREEMAP_COLORS[hashString(method) % RPC_TREEMAP_COLORS.length];
  }

  function rpcTreemapBorderColor(errRate) {
    if (errRate > 0.05) return COLORS.error;
    if (errRate > 0) return COLORS.warning;
    return COLORS.surface;
  }

  // ---------------------------------------------------------------------------
  // DOM update functions
  // ---------------------------------------------------------------------------

  function updateRevision(data) {
    if (!data) return;
    setText('rev-current', fmtNum(data.revision));
    setDelta('rev-current', data.revision, fmtCompact);
    setText('rev-compacted', fmtNum(data.compacted_revision));
    setText('rev-committed', fmtNum(data.max_committed_revision));
    setText('kpi-storage-active', data.active_keys_available === false ? 'Unavailable' : fmtCompact(data.active_keys || 0));
    setText('kpi-storage-db-size', fmtBytes(data.data_size || 0));
    const pendingRowsKnown = data.compaction_pending_rows_available !== false;
    setText('kpi-storage-pending', pendingRowsKnown ? fmtCompact(data.compaction_pending_rows || 0) : 'Unavailable');
    pushHeroSpark('kpi-storage-active', data.active_keys || 0);
    pushHeroSpark('kpi-storage-db-size', data.data_size || 0);
    pushHeroSpark('kpi-storage-pending', data.compaction_pending_rows || 0);

    // Sequencer fields
    setText('rev-visible', fmtNum(data.visible_revision));
    setText('rev-next', fmtNum(data.next_revision));
    setText('rev-headroom', fmtNum(data.allocation_headroom));
    setText('rev-inflight', fmtNum(data.in_flight_estimate));
    setText('rev-pending-heap', fmtNum(data.pending_heap_size));
    setText('rev-gap', fmtNum(data.watermark_gap));

    // Compaction fields
    setText('rev-last-cleaned', fmtNum(data.last_cleaned_revision));
    setText('rev-compact-pending', fmtNum(data.compaction_pending));
    if (pendingRowsKnown) setText('rev-compact-pending-rows', fmtCompact(data.compaction_pending_rows || 0));
    setText('rev-watcher-cap', data.watcher_cap_revision > 0 ? fmtNum(data.watcher_cap_revision) : '0 / no known cap');
    const watcherCapLabel = document.querySelector('#rev-watcher-cap')?.closest('tr')?.querySelector('[data-tip]');
    if (watcherCapLabel) watcherCapLabel.dataset.tip = 'Inclusive local active-watch cap for automatic compaction only. Zero can mean an active zero bound or no known cap; it does not mean no watches are blocking. Not a client ACK or a reconnect retention guarantee.';
    const phaseNames = ['Idle', 'Tombstones', 'Watch Index', 'Events'];
    setText('rev-compact-phase', phaseNames[data.compaction_phase] || 'Unknown');
    setText('rev-compact-deleted', fmtCompact(data.compaction_deleted || 0));

    // Compaction health badge
    const pending = data.compaction_pending || 0;
    const pendingRows = data.compaction_pending_rows || 0;
    const phase = data.compaction_phase || 0;
    const badge = document.getElementById('compact-badge');
    if (badge) {
      if (pending === 0 && pendingRowsKnown && pendingRows === 0) {
        badge.textContent = 'Caught Up';
        badge.className = 'card-badge badge-ok';
      } else if (pending === 0 && !pendingRowsKnown) {
        badge.textContent = 'Rows Unknown';
        badge.className = 'card-badge badge-warn';
      } else if (pending === 0 && pendingRows > 0) {
        badge.textContent = 'Pinned';
        badge.className = 'card-badge badge-warn';
      } else if (phase !== 0) {
        badge.textContent = 'Active';
        badge.className = 'card-badge badge-ok';
      } else {
        badge.textContent = 'Stalled';
        badge.className = 'card-badge badge-danger';
      }
    }
    // Compaction summary
    const summary = document.getElementById('compact-summary');
    if (summary) {
      if (pending === 0 && !pendingRowsKnown) {
        summary.textContent = 'Revisions fully scanned. Exact pending-row count is available on demand.';
      } else if (pending === 0 && pendingRows === 0) {
        summary.textContent = 'Fully caught up. No revisions or rows pending deletion.';
      } else if (pending === 0 && pendingRows > 0) {
        summary.textContent = 'Revisions fully scanned. ' + fmtCompact(pendingRows) +
          ' rows remain pinned by active key references and will be released as keys are updated or deleted.';
      } else {
        summary.textContent = fmtCompact(pending) + ' revisions behind · Phase: ' +
          (phaseNames[phase] || 'Unknown') + ' · ' +
          fmtCompact(data.compaction_deleted || 0) + ' rows deleted since startup';
      }
    }

    // Storage — accumulate history for time-series chart
    const prevTotal = storageHistory.length > 0 ? storageHistory[storageHistory.length - 1].totalEvents : 0;
    storageHistory.push({
      time: data.ts ? new Date(data.ts) : new Date(),
      activeKeys: data.active_keys || 0,
      totalEvents: prevTotal, // carried forward until fetchPGHealth patches it
      dataSize: data.data_size || 0,
    });
    if (storageHistory.length > MAX_HISTORY_POINTS) storageHistory.shift();
    renderStorageChart();

    // Leader badge
    const leaderBadge = document.getElementById('rev-leader-badge');
    if (leaderBadge) {
      if (data.is_leader) {
        leaderBadge.style.display = '';
        leaderBadge.textContent = data.instance_id ? 'Leader · ' + data.instance_id : 'Leader';
      } else {
        leaderBadge.style.display = 'none';
      }
    }
    markCardUpdated('compaction-card');
    markCardUpdated('revision-card');
    markCardUpdated('storage-chart-card');
  }


  // renderStorageChart renders a dual-Y-axis time-series: keys (left) + DB size (right).
  function renderStorageChart() {
    if (storageHistory.length < 2) return;
    if (!storageChart) {
      storageChart = initChart('storage-chart');
      if (!storageChart) return;
    }

    const activeKeys = [], allKeys = [], dbSize = [];
    for (let i = 0; i < storageHistory.length; i++) {
      const entry = storageHistory[i];
      const t = entry.time.getTime();
      activeKeys.push([t, entry.activeKeys]);
      allKeys.push([t, entry.totalEvents]);
      dbSize.push([t, entry.dataSize]);
    }

    storageChart.setOption({
      animation: false,
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 14, right: 50, bottom: 36, left: 8, containLabel: true },
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'line', axis: 'x', snap: true },
        confine: true,
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          if (!params || !params.length) return '';
          const d = new Date(params[0].value[0]);
          let html = '<b>' + fmtTime(d) + '</b>';
          const seen = {};
          for (let i = 0; i < params.length; i++) {
            if (seen[params[i].seriesName]) continue;
            seen[params[i].seriesName] = true;
            const v = params[i].value[1];
            const formatted = params[i].seriesName === 'DB Size' ? fmtBytes(v) : fmtCompact(v);
            html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + formatted;
          }
          return html;
        },
      },
      legend: {
        show: true, bottom: 0, left: 'center',
        textStyle: { color: COLORS.textSecondary, fontSize: 11 },
        itemWidth: 12, itemHeight: 8,
      },
      xAxis: {
        type: 'time',
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: {
          color: COLORS.textMuted, fontSize: 10,
          formatter: function (value) { return fmtTime(new Date(value)); },
        },
        axisTick: { show: false },
        splitLine: { show: false },
      },
      yAxis: [
        {
          type: 'value', min: 0,
          splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
          axisLabel: {
            color: COLORS.textMuted, fontSize: 10,
            formatter: function (v) { return fmtCompact(v); },
          },
        },
        {
          type: 'value', min: 0,
          splitLine: { show: false },
          axisLabel: {
            color: COLORS.textMuted, fontSize: 10,
            formatter: function (v) { return fmtBytes(v); },
          },
        },
      ],
      series: [
        {
          name: 'Active Keys', type: 'line', data: activeKeys, yAxisIndex: 0,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success }, symbol: 'none',
        },
        {
          name: 'All Keys', type: 'line', data: allKeys, yAxisIndex: 0,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary }, symbol: 'none',
        },
        {
          name: 'DB Size', type: 'line', data: dbSize, yAxisIndex: 1,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning }, symbol: 'none',
          areaStyle: { color: COLORS.warning, opacity: 0.06 },
        },
      ],
    });
  }

  function renderStorageWaterfallChart() {
    if (pgSizeHistory.length < 2) return;
    if (!storageWaterfallChart) {
      storageWaterfallChart = initChart('storage-waterfall-chart');
      if (!storageWaterfallChart) return;
    }
    const times = [], events = [], latest = [], watch = [];
    for (let i = 0; i < pgSizeHistory.length; i++) {
      const e = pgSizeHistory[i];
      times.push(fmtTime(e.time));
      events.push(e.kvEvents || 0);
      latest.push(e.kvLatest || 0);
      watch.push(e.kvWatchIndex || 0);
    }
    storageWaterfallChart.setOption({
      animation: false,
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 26, right: 16, bottom: 28, left: 8, containLabel: true },
      tooltip: {
        trigger: 'axis', backgroundColor: COLORS.surface, borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          let html = '<b>' + params[0].axisValue + '</b>';
          for (let i = 0; i < params.length; i++) html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + fmtBytes(params[i].value);
          return html;
        },
      },
      legend: legendCompact(),
      xAxis: { type: 'category', data: times, boundaryGap: false, axisLine: { lineStyle: { color: COLORS.border } }, axisLabel: { color: COLORS.textMuted, fontSize: 10 }, axisTick: { show: false } },
      yAxis: { type: 'value', min: 0, splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } }, axisLabel: { color: COLORS.textMuted, fontSize: 10, formatter: function (v) { return fmtBytes(v); } } },
      series: [
        { name: 'kv_events', type: 'line', stack: 'storage', data: events, symbol: 'none', areaStyle: { opacity: 0.45 }, lineStyle: { width: 1 }, itemStyle: { color: COLORS.warning } },
        { name: 'kv_latest', type: 'line', stack: 'storage', data: latest, symbol: 'none', areaStyle: { opacity: 0.45 }, lineStyle: { width: 1 }, itemStyle: { color: COLORS.primary } },
        { name: 'kv_watch_index', type: 'line', stack: 'storage', data: watch, symbol: 'none', areaStyle: { opacity: 0.45 }, lineStyle: { width: 1 }, itemStyle: { color: COLORS.success } },
      ],
    });
  }

  function updateWatch(data) {
    if (!data) return;

    // Delivery metrics
    setText('watch-active-streams', fmtNum(data.active_streams));
    setDelta('watch-active-streams', data.active_streams, fmtCompact);
    setText('watch-active-watchers', fmtNum(data.active_watchers));
    setDelta('watch-active-watchers', data.active_watchers, fmtCompact);
    setText('kpi-watch-streams', fmtCompact(data.active_streams || 0));
    setText('kpi-watch-watchers', fmtCompact(data.active_watchers || 0));
    pushHeroSpark('kpi-watch-streams', data.active_streams || 0);
    pushHeroSpark('kpi-watch-watchers', data.active_watchers || 0);

    // Streams badge
    const streamBadge = document.getElementById('watch-streams-badge');
    if (streamBadge) streamBadge.textContent = fmtNum(data.active_streams) + ' streams';

    // Cumulative counters — show totals (not deltas) for delivery
    setText('watch-events-delivered', fmtCompact(data.events_delivered));
    setText('watch-delivery-errors', fmtCompact(data.delivery_errors));
    setText('watch-replay-errors', fmtCompact(data.replay_errors));
    setText('watch-events-dropped', fmtCompact(data.events_dropped));
    const watchErrors = (data.delivery_errors || 0) + (data.replay_errors || 0) + (data.events_dropped || 0);
    setText('kpi-watch-errors', fmtCompact(watchErrors));
    pushHeroSpark('kpi-watch-errors', watchErrors);

    // Compute events/sec delta for the chart
    const now = new Date();
    const intervalSec = POLL_INTERVAL / 1000;
    let eventsSec = 0;
    if (prevWatch && data.events_delivered >= prevWatch.events_delivered) {
      eventsSec = (data.events_delivered - prevWatch.events_delivered) / intervalSec;
    }
    prevWatch = { events_delivered: data.events_delivered };

    watchDeliveryHistory.push({
      time: now,
      eventsSec: eventsSec,
      activeWatchers: data.active_watchers || 0,
    });
    if (watchDeliveryHistory.length > MAX_HISTORY_POINTS) watchDeliveryHistory.shift();
    setText('kpi-watch-delivered', eventsSec < 10 ? eventsSec.toFixed(1) : fmtCompact(Math.round(eventsSec)));
    pushHeroSpark('kpi-watch-delivered', eventsSec);

    renderWatchDeliveryChart();

    // Per-watcher detail table
    if (data.watchers) {
      updateWatcherDetail(data.watchers);
    }
    markCardUpdated('watch-delivery-card');
  }

  // ---------------------------------------------------------------------------
  // Per-watcher detail table — always-visible, sortable
  // ---------------------------------------------------------------------------

  // Column definitions for the watcher detail table.
  // Each entry: { label, comparator(a, b) -> number }
  // comparator always sorts ascending; sortDir flips it for descending.
  const WATCHER_COLS = [
    { label: 'Watch ID',  cmp: function (a, b) { return a.watch_id - b.watch_id; } },
    { label: 'Client IP', cmp: function (a, b) { return (a.client_addr || '').localeCompare(b.client_addr || ''); } },
    { label: 'Key',       cmp: function (a, b) { return (a.key || '').localeCompare(b.key || ''); } },
    { label: 'Range End', cmp: function (a, b) { return (a.range_end || '').localeCompare(b.range_end || ''); } },
    { label: 'Start Rev', cmp: function (a, b) { return (a.start_revision || 0) - (b.start_revision || 0); } },
    { label: 'Last Rev',  cmp: function (a, b) { return (a.last_delivered_revision || 0) - (b.last_delivered_revision || 0); } },
    { label: 'Lag',       cmp: function (a, b) { return a.lag - b.lag; } },
    { label: 'Ch%',       cmp: function (a, b) { return (a.channel_utilization || 0) - (b.channel_utilization || 0); } },
    { label: 'Events',    cmp: function (a, b) { return (a.events_delivered || 0) - (b.events_delivered || 0); } },
    { label: 'Errors',    cmp: function (a, b) { return (a.delivery_errors || 0) - (b.delivery_errors || 0); } },
    { label: 'Dropped',   cmp: function (a, b) { return (a.events_dropped || 0) - (b.events_dropped || 0); } },
    { label: 'Batches',   cmp: function (a, b) { return (a.batches_sent || 0) - (b.batches_sent || 0); } },
    { label: 'Avg Batch', cmp: function (a, b) { return (a.avg_batch_size || 0) - (b.avg_batch_size || 0); } },
    { label: 'Status',    cmp: function (a, b) { return (a.replaying ? 1 : 0) - (b.replaying ? 1 : 0); } },
    { label: 'Age',       cmp: function (a, b) { return (a.created_at || '').localeCompare(b.created_at || ''); } },
  ];

  // Sort state: default lag descending (col 6, dir -1)
  let watcherSortCol = 6;
  let watcherSortDir = -1; // -1 = descending, 1 = ascending

  // Last received watchers array — retained so header clicks can re-sort without a new fetch.
  let lastWatchers = null;

  // renderWatcherTable builds and injects the table HTML from the current sort state.
  function renderWatcherTable() {
    const container = document.getElementById('watcher-detail');
    if (!container) return;

    const watchers = lastWatchers;
    if (!watchers || watchers.length === 0) {
      container.innerHTML = '';
      return;
    }

    const col = watcherSortCol;
    const dir = watcherSortDir;
    const sorted = watchers.slice().sort(function (a, b) {
      return dir * WATCHER_COLS[col].cmp(a, b);
    });

    const total = sorted.length;
    const shown = sorted.slice(0, 50);
    const countNote = total > 50 ? 'top 50 of ' + total : total + ' watcher' + (total === 1 ? '' : 's');

    // Build header with sort indicators
    let headerHtml = '';
    for (let i = 0; i < WATCHER_COLS.length; i++) {
      let arrow = '';
      if (i === col) arrow = dir === 1 ? ' ▲' : ' ▼';
      headerHtml += '<th class="sortable-th" data-col="' + i + '">' +
        WATCHER_COLS[i].label + '<span class="sort-arrow">' + arrow + '</span></th>';
    }

    const now = Date.now();
    let rowsHtml = '';
    for (let i = 0; i < shown.length; i++) {
      const w = shown[i];

      // Lag colouring
      const lagClass = w.lag < 100 ? 'lag-ok' : (w.lag < 1000 ? 'lag-warn' : 'lag-critical');
      // Channel utilisation colouring
      const chPct = w.channel_utilization != null ? w.channel_utilization.toFixed(1) : '0.0';
      const chClass = (w.channel_utilization || 0) < 50 ? 'channel-ok' : ((w.channel_utilization || 0) < 80 ? 'channel-warn' : 'channel-critical');
      // Status badge
      const statusHtml = w.replaying
        ? '<span class="watcher-status watcher-status-replaying">Replaying</span>'
        : '<span class="watcher-status watcher-status-live">Live</span>';
      // Age
      let ageStr = '—';
      if (w.created_at) {
        const created = new Date(w.created_at);
        const ageSec = Math.floor((now - created.getTime()) / 1000);
        if (ageSec < 60) ageStr = ageSec + 's';
        else if (ageSec < 3600) ageStr = Math.floor(ageSec / 60) + 'm';
        else ageStr = Math.floor(ageSec / 3600) + 'h';
      }
      const keyDisplay = w.key || '';
      const keyTitle = w.range_end ? w.key + ' → ' + w.range_end : w.key;
      const rangeEndDisplay = w.range_end || '—';
      const avgBatch = w.avg_batch_size != null ? w.avg_batch_size.toFixed(1) : '—';

      rowsHtml += '<tr>' +
        '<td>' + escapeHTML(w.watch_id) + '</td>' +
        '<td>' + escapeHTML(w.client_addr || '—') + '</td>' +
        '<td class="watcher-key" title="' + escapeHTML(keyTitle || '') + '">' + escapeHTML(keyDisplay) + '</td>' +
        '<td class="watcher-key">' + escapeHTML(rangeEndDisplay) + '</td>' +
        '<td>' + fmtNum(w.start_revision) + '</td>' +
        '<td>' + fmtNum(w.last_delivered_revision) + '</td>' +
        '<td class="' + lagClass + '">' + fmtNum(w.lag) + '</td>' +
        '<td class="' + chClass + '">' + chPct + '%</td>' +
        '<td>' + fmtCompact(w.events_delivered) + '</td>' +
        '<td>' + fmtCompact(w.delivery_errors) + '</td>' +
        '<td>' + fmtCompact(w.events_dropped) + '</td>' +
        '<td>' + fmtCompact(w.batches_sent) + '</td>' +
        '<td>' + avgBatch + '</td>' +
        '<td>' + statusHtml + '</td>' +
        '<td>' + ageStr + '</td>' +
        '</tr>';
    }

    container.innerHTML =
      '<div class="watcher-detail-header">Per-watcher details <span class="watcher-count-note">(' + countNote + ')</span></div>' +
      '<div class="table-scroll watcher-table-scroll"><table class="data-table" id="watcher-table">' +
      '<thead><tr>' + headerHtml + '</tr></thead>' +
      '<tbody>' + rowsHtml + '</tbody>' +
      '</table></div>';

    // Wire sort click handlers onto the freshly rendered headers. With a
    // block-scoped loop variable each iteration captures its own `th`, so no
    // IIFE wrapper is needed.
    const ths = container.querySelectorAll('.sortable-th');
    for (let i = 0; i < ths.length; i++) {
      const th = ths[i];
      // th is block-scoped per iteration (no loop-variable capture); the handler
      // intentionally reads the module-level watcherSortCol/watcherSortDir at
      // click time, so the no-loop-func warning here is a false positive.
      // eslint-disable-next-line no-loop-func
      th.addEventListener('click', function () {
        const c = parseInt(th.getAttribute('data-col'), 10);
        if (watcherSortCol === c) {
          watcherSortDir = -watcherSortDir;
        } else {
          watcherSortCol = c;
          watcherSortDir = -1; // new column always starts descending
        }
        renderWatcherTable();
      });
    }
  }

  // updateWatcherDetail stores the latest watcher data and re-renders the table.
  function updateWatcherDetail(watchers) {
    lastWatchers = watchers && watchers.length > 0 ? watchers : null;
    renderWatcherTable();
  }

  function updateRPC(data) {
    const tbody = document.getElementById('rpc-tbody');
    const badge = document.getElementById('rpc-method-count');
    if (!tbody) return;

    if (!data || !data.methods || data.methods.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="empty-state">No RPC data yet</td></tr>';
      if (badge) badge.textContent = '0 methods';
      return;
    }

    const methods = data.methods;
    if (badge) badge.textContent = methods.length + (methods.length === 1 ? ' method' : ' methods');
    setText('kpi-rpc-methods', fmtCompact(methods.length));
    pushHeroSpark('kpi-rpc-methods', methods.length);
    let rpcTotal = 0, rpcErrors = 0, worstP99 = 0;
    for (let ri = 0; ri < methods.length; ri++) {
      rpcTotal += methods[ri].count || 0;
      rpcErrors += methods[ri].errors || 0;
      worstP99 = Math.max(worstP99, methods[ri].p99_ms || 0);
    }
    const rpcErrorRate = rpcTotal > 0 ? (rpcErrors / rpcTotal) * 100 : 0;
    setText('kpi-rpc-error-rate', fmtPct(rpcErrorRate));
    setText('kpi-rpc-p99', fmtMs(worstP99));
    pushHeroSpark('kpi-rpc-error-rate', rpcErrorRate);
    pushHeroSpark('kpi-rpc-p99', worstP99);
    renderRPCTreemap(methods);
    const cols = [
      { label: 'Method', tip: 'gRPC method name (e.g., Range, Put, Txn, LeaseGrant).', cmp: function (a, b) { return shortMethod(a.method).localeCompare(shortMethod(b.method)); } },
      { label: 'Count', tip: 'Total invocations since dovetail started.', cmp: function (a, b) { return (a.count || 0) - (b.count || 0); }, defaultDir: -1 },
      { label: 'Errors', tip: 'Requests that returned a non-OK gRPC status code.', cmp: function (a, b) { return (a.errors || 0) - (b.errors || 0); }, defaultDir: -1 },
      { label: 'p50', tip: '50th percentile latency (median). Half of requests complete within this time.', cmp: function (a, b) { return (a.p50_ms || 0) - (b.p50_ms || 0); }, defaultDir: -1 },
      { label: 'p95', tip: '95th percentile latency. 1 in 20 requests is slower than this.', cmp: function (a, b) { return (a.p95_ms || 0) - (b.p95_ms || 0); }, defaultDir: -1 },
      { label: 'p99', tip: '99th percentile latency. Tail latency experienced by 1 in 100 requests.', cmp: function (a, b) { return (a.p99_ms || 0) - (b.p99_ms || 0); }, defaultDir: -1 },
      { label: 'Avg', tip: 'Mean (average) latency across all requests for this method.', cmp: function (a, b) { return (a.avg_ms || 0) - (b.avg_ms || 0); }, defaultDir: -1 },
    ];
    makeSortable('rpc-table', cols, methods, function (m) {
      const errorClass = m.errors > 0 ? ' class="error"' : '';
      return '<tr>' +
        '<td class="method-name">' + escapeHTML(shortMethod(m.method)) + '</td>' +
        '<td>' + fmtNum(m.count) + '</td>' +
        '<td' + errorClass + '>' + fmtNum(m.errors) + '</td>' +
        '<td>' + fmtMs(m.p50_ms) + '</td>' +
        '<td>' + fmtMs(m.p95_ms) + '</td>' +
        '<td>' + fmtMs(m.p99_ms) + '</td>' +
        '<td>' + fmtMs(m.avg_ms) + '</td>' +
        '</tr>';
    }, 'No RPC data yet', 1, -1);
    markCardUpdated('rpc-card');
  }

  function renderRPCTreemap(methods) {
    if (!window.echarts) return;
    if (!rpcTreemapChart) rpcTreemapChart = initChart('rpc-treemap-chart');
    if (!rpcTreemapChart) return;
    const data = [];
    for (let i = 0; i < (methods || []).length; i++) {
      const m = methods[i];
      const count = m.count || 0;
      const errRate = count > 0 ? (m.errors || 0) / count : 0;
      data.push({
        name: shortMethod(m.method),
        value: Math.max(1, count),
        method: m.method,
        count: count,
        errors: m.errors || 0,
        errRate: errRate,
        itemStyle: { color: rpcTreemapColor(m.method, errRate), borderColor: rpcTreemapBorderColor(errRate) },
      });
    }
    rpcTreemapChart.setOption({
      animation: false,
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      tooltip: {
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (info) {
          const d = info.data || {};
          return '<b>' + escapeHTML(d.name || '') + '</b><br/>Calls: ' + fmtCompact(d.count || 0) +
            '<br/>Errors: ' + fmtCompact(d.errors || 0) + '<br/>Error rate: ' + fmtPct((d.errRate || 0) * 100);
        },
      },
      series: [{
        type: 'treemap',
        roam: false,
        nodeClick: false,
        breadcrumb: { show: false },
        label: { color: COLORS.text, fontSize: 12, formatter: '{b}' },
        upperLabel: { show: false },
        itemStyle: { borderColor: COLORS.surface, borderWidth: 2, gapWidth: 2 },
        data: data,
      }],
    });
    rpcTreemapChart.off('click');
    rpcTreemapChart.on('click', function (params) {
      if (!params || !params.data) return;
      const id = methodDomId(params.data.method || '');
      const section = document.getElementById('rpc-section-' + id);
      if (section) {
        section.scrollIntoView({ behavior: 'smooth', block: 'center' });
        section.classList.remove('glow-highlight');
        void section.offsetWidth;
        section.classList.add('glow-highlight');
        setTimeout(function () { section.classList.remove('glow-highlight'); }, 1100);
      }
    });
  }

  function updateCommandQueue(data) {
    if (!data) return;

    const now = new Date();
    const intervalSec = POLL_INTERVAL / 1000;

    if (prevCmdq) {
      let deltaBatches = data.batches_executed - prevCmdq.batches_executed;
      let deltaCommands = data.commands_processed - prevCmdq.commands_processed;
      let deltaExecNs = data.total_exec_time_ns - prevCmdq.total_exec_time_ns;
      let deltaOverlaps = data.key_overlap_waits - prevCmdq.key_overlap_waits;

      deltaBatches = Math.max(0, deltaBatches);
      deltaCommands = Math.max(0, deltaCommands);
      deltaExecNs = Math.max(0, deltaExecNs);
      deltaOverlaps = Math.max(0, deltaOverlaps);

      // Derived metrics
      const writesSec = deltaCommands / intervalSec;
      const avgBatch = deltaBatches > 0 ? (deltaCommands / deltaBatches) : 0;
      const avgLatencyMs = deltaBatches > 0 ? (deltaExecNs / deltaBatches / 1e6) : 0;

      // Update stat cards
      setText('cmdq-writes-sec', writesSec < 0.1 ? '0' : writesSec.toFixed(1));
      setText('kpi-infra-write', writesSec < 10 ? writesSec.toFixed(1) : fmtCompact(Math.round(writesSec)));
      pushHeroSpark('kpi-infra-write', writesSec);
      setDelta('cmdq-writes-sec', writesSec, function (v) { return v.toFixed(1) + '/s'; });
      setText('cmdq-avg-batch', avgBatch < 0.1 ? '—' : avgBatch.toFixed(1));
      setText('cmdq-avg-latency', deltaBatches > 0 ? fmtMs(avgLatencyMs) : '—');
      setText('cmdq-contention', fmtNum(deltaOverlaps));

      cmdqHistory.push({
        time: now,
        writesSec: writesSec,
        avgLatencyMs: avgLatencyMs,
      });
      if (cmdqHistory.length > MAX_HISTORY_POINTS) cmdqHistory.shift();
    } else {
      setText('cmdq-writes-sec', '—');
      setText('cmdq-avg-batch', '—');
      setText('cmdq-avg-latency', '—');
      setText('cmdq-contention', '—');
    }

    prevCmdq = {
      batches_executed: data.batches_executed,
      commands_processed: data.commands_processed,
      total_exec_time_ns: data.total_exec_time_ns,
      key_overlap_waits: data.key_overlap_waits,
    };

    renderCmdqChart();
    markCardUpdated('throughput-card');
  }

  function updatePool(data) {
    if (!data) return;

    // Track pool history
    poolHistory.push({
      time: new Date(),
      writeBusy: data.write.acquired_conns,
      writeTotal: data.write.total_conns,
      writeMax: data.write.max_conns,
      writeMin: data.write.min_conns,
      readBusy: data.read.acquired_conns,
      readTotal: data.read.total_conns,
      readMax: data.read.max_conns,
      readMin: data.read.min_conns,
      watchBusy: data.watch ? data.watch.acquired_conns : 0,
      watchTotal: data.watch ? data.watch.total_conns : 0,
      watchMax: data.watch ? data.watch.max_conns : 0,
      watchMin: data.watch ? data.watch.min_conns : 0,
      leaseBusy: data.lease ? data.lease.acquired_conns : 0,
      leaseTotal: data.lease ? data.lease.total_conns : 0,
      leaseMax: data.lease ? data.lease.max_conns : 0,
      leaseMin: data.lease ? data.lease.min_conns : 0,
    });
    if (poolHistory.length > MAX_HISTORY_POINTS) poolHistory.shift();

    renderPoolCharts();
    let peakUtil = 0;
    const poolList = [data.write, data.read, data.watch, data.lease];
    for (let pi = 0; pi < poolList.length; pi++) {
      const p = poolList[pi];
      if (p && p.max_conns > 0) peakUtil = Math.max(peakUtil, (p.acquired_conns || 0) / p.max_conns);
    }
    setText('kpi-infra-pool', fmtPct(peakUtil * 100));
    pushHeroSpark('kpi-infra-pool', peakUtil * 100);
    markCardUpdated('pool-card');
  }

  function updateGRPCConn(data) {
    if (!data) return;
    setText('grpcconn-active', fmtNum(data.active_conns));
    setDelta('grpcconn-active', data.active_conns, fmtCompact);
    setText('grpcconn-watch-streams', fmtNum(data.watch_streams));
    setText('kpi-infra-conns', fmtCompact(data.active_conns || 0));
    pushHeroSpark('kpi-infra-conns', data.active_conns || 0);

    const intervalSec = POLL_INTERVAL / 1000;
    let acceptsSec = 0;
    let closesSec = 0;
    if (prevGRPCConn) {
      const da = data.total_accepts - prevGRPCConn.total_accepts;
      const dc = data.total_closes - prevGRPCConn.total_closes;
      if (da >= 0) acceptsSec = da / intervalSec;
      if (dc >= 0) closesSec = dc / intervalSec;
    }
    prevGRPCConn = { total_accepts: data.total_accepts, total_closes: data.total_closes };

    setText('grpcconn-accepts-sec', acceptsSec.toFixed(1));
    setText('grpcconn-closes-sec', closesSec.toFixed(1));

    grpcConnHistory.push({
      time: new Date(),
      active: data.active_conns || 0,
      watchStreams: data.watch_streams || 0,
      acceptsSec: acceptsSec,
      closesSec: closesSec,
    });
    if (grpcConnHistory.length > MAX_HISTORY_POINTS) grpcConnHistory.shift();

    renderGRPCConnChart();
    markCardUpdated('grpcconn-card');
  }


  function updateKeySpace(data) {
    if (!data) return;
    const badge = document.getElementById('keyspace-total');
    if (badge) badge.textContent = fmtNum(data.total_keys) + ' keys';

    const barsContainer = document.getElementById('keyspace-bars');
    if (!barsContainer || !data.resource_types) return;

    const types = data.resource_types;
    if (types.length === 0) {
      barsContainer.innerHTML = '<div class="empty-state">No key space data yet</div>';
      return;
    }

    // Render horizontal bar chart for top resource types
    const maxCount = types[0].count;
    let html = '<table class="resource-bar-table">';
    const limit = Math.min(types.length, 12);
    for (let i = 0; i < limit; i++) {
      const t = types[i];
      const pct = maxCount > 0 ? (t.count / maxCount * 100) : 0;
      html += '<tr>' +
        '<td class="rbt-label">' + escapeHTML(t.resource_type || '') + '</td>' +
        '<td class="rbt-track">' +
          '<div style="background:' + COLORS.border + ';border-radius:3px;height:6px">' +
            '<div class="resource-bar-fill" style="width:' + pct.toFixed(1) + '%"></div>' +
          '</div>' +
        '</td>' +
        '<td class="rbt-count">' + fmtNum(t.count) + '</td>' +
        '</tr>';
    }
    html += '</table>';
    barsContainer.innerHTML = html;

    // Render treemap chart
    renderKeySpaceChart(types);
    markCardUpdated('keyspace-card');
  }

  // updateReadPipeline computes per-interval derived metrics and updates the
  // Read Pipeline card stats and chart.
  function updateReadPipeline(data) {
    if (!data) return;

    const intervalSec = POLL_INTERVAL / 1000;
    const now = new Date();

    // Derived metrics displayed in the stats grid
    let klbBatchesSec = 0, klbAvgBatch = 0, klbAvgLatencyMs = 0;
    let rbBatchesSec = 0, rbAvgBatch = 0, rbAvgLatencyMs = 0;
    let rmBatchesSec = 0, rmAvgBatch = 0, rmAvgLatencyMs = 0;

    if (prevReadPipeline) {
      const p = prevReadPipeline;

      // Key Lookup Batcher deltas
      const dKlbBatches = Math.max(0, data.klb_batches_executed - p.klb_batches_executed);
      const dKlbKeys    = Math.max(0, data.klb_keys_processed - p.klb_keys_processed);
      const dKlbNs      = Math.max(0, data.klb_total_query_ns - p.klb_total_query_ns);
      klbBatchesSec   = dKlbBatches / intervalSec;
      klbAvgBatch     = dKlbBatches > 0 ? dKlbKeys / dKlbBatches : 0;
      klbAvgLatencyMs = dKlbBatches > 0 ? (dKlbNs / dKlbBatches / 1e6) : 0;

      // Read Batcher deltas
      const dRbBatches = Math.max(0, data.rb_batches_executed - p.rb_batches_executed);
      const dRbQueries = Math.max(0, data.rb_queries_processed - p.rb_queries_processed);
      const dRbNs      = Math.max(0, data.rb_total_query_ns - p.rb_total_query_ns);
      rbBatchesSec   = dRbBatches / intervalSec;
      rbAvgBatch     = dRbBatches > 0 ? dRbQueries / dRbBatches : 0;
      rbAvgLatencyMs = dRbBatches > 0 ? (dRbNs / dRbBatches / 1e6) : 0;

      // Range Multiplexer deltas
      const dRmBatches  = Math.max(0, data.rm_batches_executed - p.rm_batches_executed);
      const dRmQueries  = Math.max(0, data.rm_queries_processed - p.rm_queries_processed);
      const dRmNs       = Math.max(0, data.rm_total_query_ns - p.rm_total_query_ns);
      rmBatchesSec    = dRmBatches / intervalSec;
      rmAvgBatch      = dRmBatches > 0 ? dRmQueries / dRmBatches : 0;
      rmAvgLatencyMs  = dRmBatches > 0 ? (dRmNs / dRmBatches / 1e6) : 0;
    }

    prevReadPipeline = {
      klb_batches_executed: data.klb_batches_executed,
      klb_keys_processed:   data.klb_keys_processed,
      klb_total_query_ns:   data.klb_total_query_ns,
      rb_batches_executed:  data.rb_batches_executed,
      rb_queries_processed: data.rb_queries_processed,
      rb_total_query_ns:    data.rb_total_query_ns,
      rm_batches_executed:  data.rm_batches_executed,
      rm_queries_processed: data.rm_queries_processed,
      rm_total_query_ns:    data.rm_total_query_ns,
    };

    // Update stat cells
    setText('rp-klb-batches-sec', prevReadPipeline && klbBatchesSec > 0 ? klbBatchesSec.toFixed(1) : '0');
    setText('rp-klb-avg-batch',   klbAvgBatch > 0 ? klbAvgBatch.toFixed(1) : '—');
    setText('rp-klb-avg-latency', klbAvgLatencyMs > 0 ? fmtMs(klbAvgLatencyMs) : '—');
    setText('rp-klb-errors',      fmtCompact(data.klb_errors));

    setText('rp-rb-batches-sec',  rbBatchesSec > 0 ? rbBatchesSec.toFixed(1) : '0');
    setText('rp-rb-avg-batch',    rbAvgBatch > 0 ? rbAvgBatch.toFixed(1) : '—');
    setText('rp-rb-avg-latency',  rbAvgLatencyMs > 0 ? fmtMs(rbAvgLatencyMs) : '—');
    setText('rp-rb-errors',       fmtCompact(data.rb_errors));

    setText('rp-rm-batches-sec',  rmBatchesSec > 0 ? rmBatchesSec.toFixed(1) : '0');
    setText('rp-rm-avg-batch',    rmAvgBatch > 0 ? rmAvgBatch.toFixed(1) : '—');
    setText('rp-rm-avg-latency',  rmAvgLatencyMs > 0 ? fmtMs(rmAvgLatencyMs) : '—');
    setText('rp-rm-errors',       fmtCompact(data.rm_errors));
    setText('rp-rm-reconnects',   fmtCompact(data.rm_reconnects));
    const readBatchesSec = klbBatchesSec + rbBatchesSec + rmBatchesSec;
    setText('kpi-infra-read', fmtCompact(Math.round(readBatchesSec)));
    pushHeroSpark('kpi-infra-read', readBatchesSec);

    readPipelineHistory.push({
      time: now,
      klbBatchesSec: klbBatchesSec,
      rbBatchesSec:  rbBatchesSec,
      rmBatchesSec:  rmBatchesSec,
    });
    if (readPipelineHistory.length > MAX_HISTORY_POINTS) readPipelineHistory.shift();

    renderReadPipelineChart();
    markCardUpdated('readpipeline-card');
  }

  // updateProcess updates the Process card stats and inline charts.
  function updateProcess(data) {
    if (!data) return;
    processNumCPU = data.num_cpu || 1;

    setText('proc-num-gc',     fmtNum(data.num_gc));
    setDelta('proc-num-gc', data.num_gc, fmtCompact);
    setText('proc-gc-pause',   fmtNs(data.gc_pause_ns));
    setText('proc-gc-cpu-frac', fmtPct(data.gc_cpu_frac * 100));

    const goroutinesBadge = document.getElementById('process-goroutines-badge');
    if (goroutinesBadge) goroutinesBadge.textContent = fmtNum(data.goroutines) + ' goroutines';

    // Compute I/O deltas (cumulative counters)
    const intervalSec = POLL_INTERVAL / 1000;
    let diskReadSec = 0, diskWriteSec = 0, netRecvSec = 0, netSentSec = 0;
    if (prevProcess) {
      diskReadSec  = Math.max(0, data.disk_read_bytes  - prevProcess.disk_read_bytes)  / intervalSec;
      diskWriteSec = Math.max(0, data.disk_write_bytes - prevProcess.disk_write_bytes) / intervalSec;
      netRecvSec   = Math.max(0, data.net_recv_bytes   - prevProcess.net_recv_bytes)   / intervalSec;
      netSentSec   = Math.max(0, data.net_sent_bytes   - prevProcess.net_sent_bytes)   / intervalSec;
    }
    prevProcess = {
      disk_read_bytes:  data.disk_read_bytes,
      disk_write_bytes: data.disk_write_bytes,
      net_recv_bytes:   data.net_recv_bytes,
      net_sent_bytes:   data.net_sent_bytes,
    };

    processHistory.push({
      time: data.ts ? new Date(data.ts) : new Date(),
      cpuCores:      data.cpu_percent / 100,
      rssBytes:      data.rss_bytes,
      heapAllocBytes: data.heap_alloc_bytes,
      heapInUseBytes: data.heap_in_use_bytes,
      heapSysBytes:  data.heap_sys_bytes,
      gcEvents:      data.gc_events || [],
      diskReadSec:  diskReadSec,
      diskWriteSec: diskWriteSec,
      netRecvSec:   netRecvSec,
      netSentSec:   netSentSec,
    });
    if (processHistory.length > MAX_HISTORY_POINTS) processHistory.shift();

    renderProcessCpuChart();
    renderProcessMemChart();
    renderProcessNetChart();
    renderProcessDiskChart();
    markCardUpdated('process-card');
  }

  // ---------------------------------------------------------------------------
  // ECharts rendering
  // ---------------------------------------------------------------------------

  function initChart(containerId) {
    const el = document.getElementById(containerId);
    if (!el) return null;
    const chart = echarts.init(el, null, { renderer: 'canvas' });
    const panel = el.closest('.tab-panel');
    if (panel && chart.group == null) {
      chart.group = panel.id;
    }
    return chart;
  }

  function connectChartGroups() {
    if (!window.echarts || !echarts.connect) return;
    for (let i = 0; i < TAB_IDS.length; i++) {
      echarts.connect('tab-' + TAB_IDS[i]);
    }
  }

  function renderCmdqChart() {
    if (cmdqHistory.length < 2) return;
    if (!cmdqChart) {
      cmdqChart = initChart('cmdq-chart');
      if (!cmdqChart) return;
    }

    const times = [];
    const writesSec = [];
    const avgLatency = [];
    for (let i = 0; i < cmdqHistory.length; i++) {
      times.push(fmtTime(cmdqHistory[i].time));
      writesSec.push(cmdqHistory[i].writesSec);
      avgLatency.push(cmdqHistory[i].avgLatencyMs);
    }

    cmdqChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: CHART_DEFAULTS.grid,
      tooltip: {
        trigger: 'axis',
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          let html = '<b>' + params[0].axisValue + '</b>';
          for (let i = 0; i < params.length; i++) {
            const v = params[i].seriesName === 'Avg Latency'
              ? fmtMs(params[i].value)
              : params[i].value.toFixed(1) + '/s';
            html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + v;
          }
          return html;
        },
      },
      legend: {
        show: true,
        top: 0,
        right: 0,
        textStyle: { color: COLORS.textSecondary, fontSize: 11 },
        itemWidth: 12,
        itemHeight: 8,
      },
      xAxis: {
        type: 'category',
        data: times,
        boundaryGap: false,
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10, rotate: 0, interval: 'auto' },
        axisTick: { show: false },
      },
      yAxis: [
        {
          type: 'value',
          name: 'writes/s',
          nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
          splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
          axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        },
        {
          type: 'value',
          name: 'ms',
          nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
          splitLine: { show: false },
          axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        },
      ],
      series: [
        {
          name: 'Writes/sec',
          type: 'line',
          yAxisIndex: 0,
          data: writesSec,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary },
          symbol: 'none',
          areaStyle: { color: COLORS.primary, opacity: 0.08 },
        },
        {
          name: 'Avg Latency',
          type: 'line',
          yAxisIndex: 1,
          data: avgLatency,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning },
          symbol: 'none',
        },
      ],
    });
  }

  function renderPoolCharts() {
    if (poolHistory.length < 2) return;

    const times = [];
    const writeBusy = [], readBusy = [], watchBusy = [], leaseBusy = [];
    const writeTotal = [], readTotal = [], watchTotal = [], leaseTotal = [];
    for (let i = 0; i < poolHistory.length; i++) {
      times.push(fmtTime(poolHistory[i].time));
      writeBusy.push(poolHistory[i].writeBusy);
      writeTotal.push(poolHistory[i].writeTotal || 0);
      readBusy.push(poolHistory[i].readBusy);
      readTotal.push(poolHistory[i].readTotal || 0);
      watchBusy.push(poolHistory[i].watchBusy);
      watchTotal.push(poolHistory[i].watchTotal || 0);
      leaseBusy.push(poolHistory[i].leaseBusy);
      leaseTotal.push(poolHistory[i].leaseTotal || 0);
    }

    const last = poolHistory[poolHistory.length - 1];

    function renderOnePool(chartRef, chartId, busyData, totalData, maxConns, minConns, color) {
    if (!chartRef) {
        chartRef = initChart(chartId);
        if (!chartRef) return null;
      }
      const yMax = Math.max(maxConns || 1, Math.max.apply(null, busyData) + 1);
      const warnLine = (maxConns || 0) * 0.85;
      chartRef.setOption({
        animation: false,
        backgroundColor: CHART_DEFAULTS.backgroundColor,
        textStyle: CHART_DEFAULTS.textStyle,
        grid: { top: 10, right: 8, bottom: 24, left: 36 },
        tooltip: { trigger: 'axis', backgroundColor: '#1e1e2e', borderColor: '#333', textStyle: { color: '#ccc', fontSize: 11 } },
        xAxis: {
          type: 'category',
          data: times,
          axisLine: { lineStyle: { color: COLORS.border } },
          axisLabel: { color: COLORS.textMuted, fontSize: 9, interval: 'auto' },
          axisTick: { show: false },
        },
        yAxis: {
          type: 'value',
          min: 0,
          max: yMax,
          splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
          axisLabel: { color: COLORS.textMuted, fontSize: 9 },
        },
        series: [
          {
            name: 'Busy',
            type: 'line',
            data: busyData,
            lineStyle: { color: color, width: 2 },
            itemStyle: { color: color },
            symbol: 'none',
            areaStyle: { color: color, opacity: 0.1 },
          },
          {
            name: 'Total',
            type: 'line',
            data: totalData,
            lineStyle: { color: color, width: 1.5, opacity: 0.5 },
            itemStyle: { color: color, opacity: 0.5 },
            symbol: 'none',
          },
          {
            name: '85% warn',
            type: 'line',
            data: busyData.map(function() { return warnLine; }),
            lineStyle: { color: COLORS.warning, width: 1, type: 'dotted', opacity: 0.85 },
            itemStyle: { color: COLORS.warning },
            symbol: 'none',
          },
          {
            name: 'Max',
            type: 'line',
            data: busyData.map(function() { return maxConns; }),
            lineStyle: { color: COLORS.danger, width: 1, type: 'dashed' },
            itemStyle: { color: COLORS.danger },
            symbol: 'none',
          },
          {
            name: 'Min',
            type: 'line',
            data: busyData.map(function() { return minConns; }),
            lineStyle: { color: COLORS.textMuted, width: 1, type: 'dashed' },
            itemStyle: { color: COLORS.textMuted },
            symbol: 'none',
          },
        ],
      });
      return chartRef;
    }

    poolWriteChart = renderOnePool(poolWriteChart, 'pool-write-chart', writeBusy, writeTotal, last.writeMax, last.writeMin, COLORS.warning);
    poolReadChart = renderOnePool(poolReadChart, 'pool-read-chart', readBusy, readTotal, last.readMax, last.readMin, COLORS.primary);
    poolWatchChart = renderOnePool(poolWatchChart, 'pool-watch-chart', watchBusy, watchTotal, last.watchMax, last.watchMin, COLORS.success);
    poolLeaseChart = renderOnePool(poolLeaseChart, 'pool-lease-chart', leaseBusy, leaseTotal, last.leaseMax, last.leaseMin, '#a78bfa');
  }

  function renderGRPCConnChart() {
    if (grpcConnHistory.length < 2) return;
    if (!grpcConnChart) {
      grpcConnChart = initChart('grpcconn-chart');
      if (!grpcConnChart) return;
    }

    const times = [];
    const active = [];
    const watchStreams = [];
    const acceptsSec = [];
    const closesSec = [];

    for (let i = 0; i < grpcConnHistory.length; i++) {
      times.push(fmtTime(grpcConnHistory[i].time));
      active.push(grpcConnHistory[i].active);
      watchStreams.push(grpcConnHistory[i].watchStreams);
      acceptsSec.push(grpcConnHistory[i].acceptsSec);
      closesSec.push(grpcConnHistory[i].closesSec);
    }

    grpcConnChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: CHART_DEFAULTS.grid,
      tooltip: CHART_DEFAULTS.tooltip,
      legend: {
        show: true,
        top: 0,
        right: 0,
        textStyle: { color: COLORS.textSecondary, fontSize: 11 },
        itemWidth: 12,
        itemHeight: 8,
      },
      xAxis: {
        type: 'category',
        data: times,
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10, interval: 'auto' },
        axisTick: { show: false },
      },
      yAxis: [
        {
          type: 'value',
          name: 'Connections',
          splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
          axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        },
        {
          type: 'value',
          name: '/sec',
          splitLine: { show: false },
          axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        },
      ],
      series: [
        {
          name: 'Active Conns',
          type: 'line',
          yAxisIndex: 0,
          data: active,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary },
          symbol: 'none',
          areaStyle: { color: COLORS.primary, opacity: 0.08 },
        },
        {
          name: 'Watch Streams',
          type: 'line',
          yAxisIndex: 0,
          data: watchStreams,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success },
          symbol: 'none',
        },
        {
          name: 'Accepts/sec',
          type: 'line',
          yAxisIndex: 1,
          data: acceptsSec,
          lineStyle: { color: COLORS.warning, width: 1.5 },
          itemStyle: { color: COLORS.warning },
          symbol: 'none',
        },
        {
          name: 'Closes/sec',
          type: 'line',
          yAxisIndex: 1,
          data: closesSec,
          lineStyle: { color: COLORS.error, width: 1.5 },
          itemStyle: { color: COLORS.error },
          symbol: 'none',
        },
      ],
    });
  }

  function renderKeySpaceChart(types) {
    if (!types || types.length === 0) return;
    if (!keyspaceChart) {
      keyspaceChart = initChart('keyspace-chart');
      if (!keyspaceChart) return;
    }

    // Build treemap data
    const treeData = [];
    const palette = [COLORS.primary, COLORS.primaryDim, COLORS.success, COLORS.warning, '#8b5cf6', '#ec4899', '#06b6d4', '#84cc16', '#f97316', '#6366f1', '#14b8a6', '#e879f9'];
    for (let i = 0; i < types.length; i++) {
      treeData.push({
        name: types[i].resource_type,
        value: types[i].count,
        itemStyle: { color: palette[i % palette.length], borderColor: COLORS.surface, borderWidth: 2 },
      });
    }

    keyspaceChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      tooltip: {
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (info) {
          return '<b>' + escapeHTML(info.name || '') + '</b><br/>' + fmtNum(info.value) + ' keys';
        },
      },
      series: [{
        type: 'treemap',
        data: treeData,
        roam: false,
        nodeClick: false,
        breadcrumb: { show: false },
        label: {
          show: true,
          formatter: '{b}',
          fontSize: 11,
          color: COLORS.text,
        },
        itemStyle: {
          borderRadius: 4,
          gapWidth: 2,
        },
        levels: [{
          itemStyle: { borderColor: COLORS.surface, borderWidth: 2, gapWidth: 2 },
        }],
      }],
    });
  }

  // renderWatchDeliveryChart renders a dual-axis chart: events/sec (left) + active watchers (right).
  function renderWatchDeliveryChart() {
    if (watchDeliveryHistory.length < 2) return;
    if (!watchDeliveryChart) {
      watchDeliveryChart = initChart('watch-delivery-chart');
      if (!watchDeliveryChart) return;
    }

    const times = [], eventsSec = [], activeWatchers = [];
    for (let i = 0; i < watchDeliveryHistory.length; i++) {
      times.push(fmtTime(watchDeliveryHistory[i].time));
      eventsSec.push(watchDeliveryHistory[i].eventsSec);
      activeWatchers.push(watchDeliveryHistory[i].activeWatchers);
    }

    watchDeliveryChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: CHART_DEFAULTS.grid,
      tooltip: tsTooltip(function (params) {
        let html = '<b>' + params[0].axisValue + '</b>';
        for (let i = 0; i < params.length; i++) {
          const v = params[i].seriesName === 'Active Watchers'
            ? fmtNum(params[i].value)
            : params[i].value.toFixed(1) + '/s';
          html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + v;
        }
        return html;
      }),
      legend: legendCompact(),
      xAxis: categoryTimeAxis(times),
      yAxis: [
        {
          type: 'value', name: 'events/s',
          nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
          splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
          axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        },
        {
          type: 'value', name: 'watchers',
          nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
          splitLine: { show: false },
          axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        },
      ],
      series: [
        {
          name: 'Events/sec', type: 'line', yAxisIndex: 0, data: eventsSec,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success }, symbol: 'none',
          areaStyle: { color: COLORS.success, opacity: 0.08 },
        },
        {
          name: 'Active Watchers', type: 'line', yAxisIndex: 1, data: activeWatchers,
          lineStyle: { color: COLORS.primary, width: 2, type: 'dashed' },
          itemStyle: { color: COLORS.primary }, symbol: 'none',
        },
      ],
    });
  }

  // renderReadPipelineChart renders batches/sec for all three pipeline stages.
  function renderReadPipelineChart() {
    if (readPipelineHistory.length < 2) return;
    if (!readPipelineChart) {
      readPipelineChart = initChart('readpipeline-chart');
      if (!readPipelineChart) return;
    }

    const times = [], klb = [], rb = [], rm = [];
    for (let i = 0; i < readPipelineHistory.length; i++) {
      times.push(fmtTime(readPipelineHistory[i].time));
      klb.push(readPipelineHistory[i].klbBatchesSec);
      rb.push(readPipelineHistory[i].rbBatchesSec);
      rm.push(readPipelineHistory[i].rmBatchesSec);
    }

    readPipelineChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: CHART_DEFAULTS.grid,
      tooltip: tsTooltip(function (params) {
        let html = '<b>' + params[0].axisValue + '</b>';
        for (let i = 0; i < params.length; i++) {
          html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + params[i].value.toFixed(1) + '/s';
        }
        return html;
      }),
      legend: legendCompact(),
      xAxis: categoryTimeAxis(times),
      yAxis: {
        type: 'value', name: 'batches/s',
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10 },
      },
      series: [
        {
          name: 'Key Lookups', type: 'line', data: klb,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary }, symbol: 'none',
          areaStyle: { color: COLORS.primary, opacity: 0.06 },
        },
        {
          name: 'Range Reads', type: 'line', data: rb,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success }, symbol: 'none',
          areaStyle: { color: COLORS.success, opacity: 0.06 },
        },
        {
          name: 'Multiplexer', type: 'line', data: rm,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning }, symbol: 'none',
          areaStyle: { color: COLORS.warning, opacity: 0.06 },
        },
      ],
    });
  }

  // renderProcessCpuChart renders CPU% as a single-series time-series chart.
  function renderProcessCpuChart() {
    if (processHistory.length < 2) return;
    if (!processCpuChart) {
      processCpuChart = initChart('process-cpu-chart');
      if (!processCpuChart) return;
    }

    const times = [], cpu = [];
    for (let i = 0; i < processHistory.length; i++) {
      times.push(fmtTime(processHistory[i].time));
      cpu.push(processHistory[i].cpuCores);
    }

    processCpuChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 28, right: 12, bottom: 24, left: 8, containLabel: true },
      tooltip: tsTooltip(function (params) {
        return '<b>' + params[0].axisValue + '</b><br/>' +
          params[0].marker + ' CPU: ' + params[0].value.toFixed(2) + ' / ' + processNumCPU + ' cores';
      }),
      legend: legendCompact(),
      xAxis: categoryTimeAxis(times),
      yAxis: {
        type: 'value', name: 'Cores', min: 0, max: processNumCPU,
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10 },
      },
      series: [
        {
          name: 'Cores', type: 'line', data: cpu,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning }, symbol: 'none',
          areaStyle: { color: COLORS.warning, opacity: 0.08 },
          markLine: { silent: true, symbol: 'none', data: [{ yAxis: processNumCPU, label: { formatter: processNumCPU + ' cores' } }] },
        },
      ],
    });
  }

  // renderProcessMemChart renders Go heap memory as a time-series chart:
  // Heap Alloc (live objects), Heap In Use (mapped pages), Heap Sys (dashed ceiling),
  // and RSS (resident set size — actual physical memory held by the process).
  function renderProcessMemChart() {
    if (processHistory.length < 2) return;
    if (!processMemChart) {
      processMemChart = initChart('process-mem-chart');
      if (!processMemChart) return;
    }

    const heapAlloc = [], heapInUse = [], heapSys = [], rss = [];
    // Collect GC event timestamps (ms epoch) for scatter markers.
    const gcScatter = [];
    for (let i = 0; i < processHistory.length; i++) {
      const entry = processHistory[i];
      const t = entry.time.getTime();
      heapAlloc.push([t, entry.heapAllocBytes]);
      heapInUse.push([t, entry.heapInUseBytes]);
      heapSys.push([t, entry.heapSysBytes]);
      rss.push([t, entry.rssBytes]);
      const evts = entry.gcEvents;
      for (let j = 0; j < evts.length; j++) {
        gcScatter.push([evts[j], 0]);
      }
    }

    processMemChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 28, right: 12, bottom: 24, left: 8, containLabel: true },
      tooltip: tsTooltip(function (params) {
        const d = new Date(params[0].value[0]);
        let html = '<b>' + fmtTime(d) + '</b>';
        for (let i = 0; i < params.length; i++) {
          if (params[i].seriesName === 'GC') {
            html += '<br/>' + params[i].marker + ' GC';
          } else {
            html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + fmtBytes(params[i].value[1]);
          }
        }
        return html;
      }),
      legend: legendCompact(),
      xAxis: {
        type: 'time',
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10 },
        axisTick: { show: false },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value', name: 'bytes', min: 0,
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: {
          color: COLORS.textMuted, fontSize: 10,
          formatter: function (v) { return fmtBytes(v); },
        },
      },
      series: [
        {
          name: 'Heap Alloc', type: 'line', data: heapAlloc,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success }, symbol: 'none',
          areaStyle: { color: COLORS.success, opacity: 0.10 },
        },
        {
          name: 'Heap In Use', type: 'line', data: heapInUse,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary }, symbol: 'none',
          areaStyle: { color: COLORS.primary, opacity: 0.06 },
        },
        {
          name: 'Heap Sys', type: 'line', data: heapSys,
          lineStyle: { color: COLORS.textMuted, width: 1, type: 'dashed' },
          itemStyle: { color: COLORS.textMuted }, symbol: 'none',
        },
        {
          name: 'RSS', type: 'line', data: rss,
          lineStyle: { color: '#a78bfa', width: 2 },
          itemStyle: { color: '#a78bfa' }, symbol: 'none',
        },
        {
          name: 'GC', type: 'scatter', data: gcScatter,
          symbol: 'path://M0,0 L10,0 L5,8 Z', symbolSize: 8,
          itemStyle: { color: COLORS.warning, opacity: 0.8 },
        },
      ],
    });
  }

  // renderProcessNetChart renders network I/O rates (recv + sent).
  function renderProcessNetChart() {
    if (processHistory.length < 2) return;
    if (!processNetChart) {
      processNetChart = initChart('process-net-chart');
      if (!processNetChart) return;
    }

    const times = [], netRecv = [], netSent = [];
    for (let i = 0; i < processHistory.length; i++) {
      times.push(fmtTime(processHistory[i].time));
      netRecv.push(processHistory[i].netRecvSec);
      netSent.push(processHistory[i].netSentSec);
    }

    processNetChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 28, right: 12, bottom: 24, left: 8, containLabel: true },
      tooltip: tsTooltip(function (params) {
        let html = '<b>' + params[0].axisValue + '</b>';
        for (let i = 0; i < params.length; i++) {
          html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + fmtBytes(params[i].value) + '/s';
        }
        return html;
      }),
      legend: legendCompact(),
      xAxis: categoryTimeAxis(times),
      yAxis: {
        type: 'value', name: 'bytes/s',
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: {
          color: COLORS.textMuted, fontSize: 10,
          formatter: function (v) { return fmtBytes(v); },
        },
      },
      series: [
        {
          name: 'Net Recv', type: 'line', data: netRecv,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary }, symbol: 'none',
          areaStyle: { color: COLORS.primary, opacity: 0.06 },
        },
        {
          name: 'Net Sent', type: 'line', data: netSent,
          lineStyle: { color: COLORS.error, width: 2 },
          itemStyle: { color: COLORS.error }, symbol: 'none',
        },
      ],
    });
  }

  // renderProcessDiskChart renders disk I/O rates (read + write).
  function renderProcessDiskChart() {
    if (processHistory.length < 2) return;
    if (!processDiskChart) {
      processDiskChart = initChart('process-disk-chart');
      if (!processDiskChart) return;
    }

    const times = [], diskRead = [], diskWrite = [];
    for (let i = 0; i < processHistory.length; i++) {
      times.push(fmtTime(processHistory[i].time));
      diskRead.push(processHistory[i].diskReadSec);
      diskWrite.push(processHistory[i].diskWriteSec);
    }

    processDiskChart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 28, right: 12, bottom: 24, left: 8, containLabel: true },
      tooltip: tsTooltip(function (params) {
        let html = '<b>' + params[0].axisValue + '</b>';
        for (let i = 0; i < params.length; i++) {
          html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + fmtBytes(params[i].value) + '/s';
        }
        return html;
      }),
      legend: legendCompact(),
      xAxis: categoryTimeAxis(times),
      yAxis: {
        type: 'value', name: 'bytes/s',
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: {
          color: COLORS.textMuted, fontSize: 10,
          formatter: function (v) { return fmtBytes(v); },
        },
      },
      series: [
        {
          name: 'Disk Read', type: 'line', data: diskRead,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success }, symbol: 'none',
          areaStyle: { color: COLORS.success, opacity: 0.06 },
        },
        {
          name: 'Disk Write', type: 'line', data: diskWrite,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning }, symbol: 'none',
        },
      ],
    });
  }

  // ---------------------------------------------------------------------------
  // RPC per-method latency charts + heatmaps
  // ---------------------------------------------------------------------------

  const MAX_RPC_METHODS = 8; // Limit charts to top N methods by request count

  // Bucket labels for heatmap Y-axis (matching HistogramBucketsMs from Go)
  const HEATMAP_BUCKET_LABELS = ['0-1ms', '1-5ms', '5-10ms', '10-50ms', '50-100ms', '100-500ms', '500ms-1s', '1s+'];

  function fetchRPCHistory() {
    fetch('api/metrics/history?category=rpc&duration=' + HISTORY_DURATION)
      .then(function (resp) {
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        return resp.json();
      })
      .then(function (entries) {
        if (!entries || entries.length === 0) return;
        renderRPCCharts(entries);
      })
      .catch(function (err) {
        console.warn('Failed to fetch RPC history:', err);
      });
  }

  function renderRPCCharts(entries) {
    // entries: [{ts, data: {ts, methods: [...], histogram_buckets: [...]}}]
    // Build per-method time series from history entries
    const methodData = {}; // method -> { times: [], p50: [], p95: [], p99: [], histograms: [], counts: [], errorCounts: [] }
    const latestCounts = {}; // method -> latest count (for sorting)

    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      const data = entry.data;
      if (!data || !data.methods) continue;

      const ts = entry.ts || data.ts;

      for (let j = 0; j < data.methods.length; j++) {
        const m = data.methods[j];
        const name = m.method;

        if (!methodData[name]) {
          methodData[name] = { times: [], p50: [], p95: [], p99: [], histograms: [], counts: [], errorCounts: [] };
        }

        const md = methodData[name];
        md.times.push(ts);
        md.p50.push(m.p50_ms);
        md.p95.push(m.p95_ms);
        md.p99.push(m.p99_ms);
        md.histograms.push(m.histogram || []);
        md.counts.push(m.count || 0);
        md.errorCounts.push(m.errors || 0);
        latestCounts[name] = m.count || 0;
      }
    }

    // Sort methods by latest count (descending), take top N
    let methodNames = Object.keys(methodData);
    methodNames.sort(function (a, b) { return (latestCounts[b] || 0) - (latestCounts[a] || 0); });
    methodNames = methodNames.slice(0, MAX_RPC_METHODS);

    const container = document.getElementById('rpc-charts');
    if (!container) return;

    // Hide the card entirely if no data
    const card = document.getElementById('rpc-charts-card');
    if (card) card.style.display = methodNames.length > 0 ? '' : 'none';

    // Ensure DOM containers exist for each method
    ensureRPCContainers(container, methodNames);

    // Render each method's charts
    for (let k = 0; k < methodNames.length; k++) {
      const method = methodNames[k];
      const md = methodData[method];
      renderMethodThroughputChart(method, md);
      renderMethodLineChart(method, md);
      renderMethodHeatChart(method, md);
    }
  }

  function ensureRPCContainers(parent, methodNames) {
    // Build a set of desired method IDs
    const desiredIds = {};
    for (let i = 0; i < methodNames.length; i++) {
      desiredIds[methodDomId(methodNames[i])] = true;
    }

    // Remove containers for methods no longer in top N
    const existing = parent.querySelectorAll('.rpc-method-section');
    for (let i = 0; i < existing.length; i++) {
      const secId = existing[i].getAttribute('data-method-id');
      if (!desiredIds[secId]) {
        // Dispose charts before removing DOM
        disposeMethodCharts(secId);
        parent.removeChild(existing[i]);
      }
    }

    // Create containers for new methods (in order)
    for (let i = 0; i < methodNames.length; i++) {
      const id = methodDomId(methodNames[i]);
      if (!document.getElementById('rpc-section-' + id)) {
        const section = document.createElement('div');
        section.className = 'rpc-method-section';
        section.id = 'rpc-section-' + id;
        section.setAttribute('data-method-id', id);

        const label = document.createElement('div');
        label.className = 'rpc-method-name';
        label.textContent = shortMethod(methodNames[i]);
        section.appendChild(label);

        const pair = document.createElement('div');
        pair.className = 'rpc-chart-pair';

        const throughputDiv = document.createElement('div');
        throughputDiv.className = 'rpc-throughput-chart';
        throughputDiv.id = 'rpc-throughput-' + id;
        pair.appendChild(throughputDiv);

        const lineDiv = document.createElement('div');
        lineDiv.className = 'rpc-line-chart';
        lineDiv.id = 'rpc-line-' + id;
        pair.appendChild(lineDiv);

        const heatDiv = document.createElement('div');
        heatDiv.className = 'rpc-heat-chart';
        heatDiv.id = 'rpc-heat-' + id;
        pair.appendChild(heatDiv);

        section.appendChild(pair);
        parent.appendChild(section);
      }
    }
  }

  function methodDomId(method) {
    // Convert "/etcdserverpb.KV/Range" to a safe DOM id
    return method.replace(/[^a-zA-Z0-9]/g, '_');
  }

  function disposeMethodCharts(id) {
    if (rpcCharts[id]) {
      if (rpcCharts[id].throughput) rpcCharts[id].throughput.dispose();
      if (rpcCharts[id].line) rpcCharts[id].line.dispose();
      if (rpcCharts[id].heat) rpcCharts[id].heat.dispose();
      delete rpcCharts[id];
    }
  }

  function getOrCreateRPCChart(method, type) {
    const id = methodDomId(method);
    if (!rpcCharts[id]) rpcCharts[id] = {};

    if (!rpcCharts[id][type]) {
      let elId;
      if (type === 'throughput') {
        elId = 'rpc-throughput-' + id;
      } else if (type === 'line') {
        elId = 'rpc-line-' + id;
      } else {
        elId = 'rpc-heat-' + id;
      }
      const el = document.getElementById(elId);
      if (!el) return null;
      const chart = echarts.init(el, null, { renderer: 'canvas' });
      chart.group = 'tab-rpc';
      rpcCharts[id][type] = chart;
    }
    return rpcCharts[id][type];
  }

  function renderMethodThroughputChart(method, md) {
    const chart = getOrCreateRPCChart(method, 'throughput');
    if (!chart) return;

    const times = [];
    for (let i = 0; i < md.times.length; i++) {
      times.push(fmtTime(md.times[i]));
    }

    // Compute per-second rates from cumulative counters (delta between consecutive samples).
    // dt is derived from actual entry timestamps to handle variable spacing
    // (e.g. time-bucket granularity differs from poll interval, or gaps after restart).
    const reqSec = [], errSec = [];
    for (let i = 0; i < md.counts.length; i++) {
      if (i === 0) {
        reqSec.push(null);
        errSec.push(null);
      } else {
        let dt = (new Date(md.times[i]) - new Date(md.times[i - 1])) / 1000;
        if (dt <= 0 || isNaN(dt)) dt = POLL_INTERVAL / 1000;
        reqSec.push(Math.max(0, md.counts[i] - md.counts[i - 1]) / dt);
        errSec.push(Math.max(0, md.errorCounts[i] - md.errorCounts[i - 1]) / dt);
      }
    }

    chart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 30, right: 8, bottom: 24, left: 8, containLabel: true },
      tooltip: {
        trigger: 'axis',
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          let html = '<b>' + params[0].axisValue + '</b>';
          for (let i = 0; i < params.length; i++) {
            const v = params[i].value == null ? '—' : params[i].value.toFixed(1) + '/s';
            html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + v;
          }
          return html;
        },
      },
      legend: {
        show: true,
        top: 0,
        right: 8,
        textStyle: { color: COLORS.textSecondary, fontSize: 11 },
        itemWidth: 12,
        itemHeight: 8,
      },
      xAxis: {
        type: 'category',
        data: times,
        boundaryGap: false,
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10, interval: 'auto' },
        axisTick: { show: false },
      },
      yAxis: {
        type: 'value',
        name: 'req/s',
        min: 0,
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10 },
      },
      series: [
        {
          name: 'Req/s',
          type: 'line',
          data: reqSec,
          lineStyle: { color: COLORS.primary, width: 1.5 },
          itemStyle: { color: COLORS.primary },
          symbol: 'none',
          connectNulls: false,
        },
        {
          name: 'Errors/s',
          type: 'line',
          data: errSec,
          lineStyle: { color: COLORS.error, width: 1.5, type: 'dashed' },
          itemStyle: { color: COLORS.error },
          symbol: 'none',
          connectNulls: false,
        },
      ],
    });
  }

  function renderMethodLineChart(method, md) {
    const chart = getOrCreateRPCChart(method, 'line');
    if (!chart) return;

    const times = [];
    for (let i = 0; i < md.times.length; i++) {
      times.push(fmtTime(md.times[i]));
    }

    chart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 30, right: 8, bottom: 24, left: 8, containLabel: true },
      tooltip: {
        trigger: 'axis',
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          let html = '<b>' + params[0].axisValue + '</b>';
          for (let i = 0; i < params.length; i++) {
            html += '<br/>' + params[i].marker + ' ' + params[i].seriesName + ': ' + fmtMs(params[i].value);
          }
          return html;
        },
      },
      legend: {
        show: true,
        top: 0,
        right: 8,
        textStyle: { color: COLORS.textSecondary, fontSize: 11 },
        itemWidth: 12,
        itemHeight: 8,
      },
      xAxis: {
        type: 'category',
        data: times,
        boundaryGap: false,
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10, interval: 'auto' },
        axisTick: { show: false },
      },
      yAxis: {
        type: 'value',
        name: 'ms',
        min: 0,
        max: 1000,
        nameTextStyle: { color: COLORS.textMuted, fontSize: 10 },
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10 },
      },
      series: [
        {
          name: 'p50',
          type: 'line',
          data: md.p50,
          lineStyle: { color: COLORS.success, width: 2 },
          itemStyle: { color: COLORS.success },
          symbol: 'none',
          areaStyle: { color: COLORS.success, opacity: 0.06 },
        },
        {
          name: 'p95',
          type: 'line',
          data: md.p95,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning },
          symbol: 'none',
          areaStyle: { color: COLORS.warning, opacity: 0.06 },
        },
        {
          name: 'p99',
          type: 'line',
          data: md.p99,
          lineStyle: { color: COLORS.error, width: 2 },
          itemStyle: { color: COLORS.error },
          symbol: 'none',
          areaStyle: { color: COLORS.error, opacity: 0.06 },
        },
      ],
    });
  }

  function renderMethodHeatChart(method, md) {
    const chart = getOrCreateRPCChart(method, 'heat');
    if (!chart) return;

    // Build time labels for X-axis
    const times = [];
    for (let i = 0; i < md.times.length; i++) {
      times.push(fmtTime(md.times[i]));
    }

    // Build heatmap data: [xIndex, yIndex, value]
    const heatData = [];
    let maxVal = 0;

    for (let xi = 0; xi < md.histograms.length; xi++) {
      const hist = md.histograms[xi];
      if (!hist || hist.length === 0) continue;
      for (let yi = 0; yi < hist.length && yi < HEATMAP_BUCKET_LABELS.length; yi++) {
        const val = hist[yi] || 0;
        heatData.push([xi, yi, val]);
        if (val > maxVal) maxVal = val;
      }
    }

    chart.setOption({
      backgroundColor: CHART_DEFAULTS.backgroundColor,
      textStyle: CHART_DEFAULTS.textStyle,
      grid: { top: 8, right: 72, bottom: 24, left: 8 },
      tooltip: {
        position: 'top',
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          return '<b>' + params.value[2] + '</b> requests<br/>' +
            HEATMAP_BUCKET_LABELS[params.value[1]] + ' at ' + times[params.value[0]];
        },
      },
      xAxis: {
        type: 'category',
        data: times,
        boundaryGap: false,
        axisLine: { lineStyle: { color: COLORS.border } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10, interval: 'auto' },
        axisTick: { show: false },
        splitArea: { show: false },
      },
      yAxis: {
        type: 'category',
        data: HEATMAP_BUCKET_LABELS,
        position: 'right',
        axisLine: { show: false },
        axisLabel: { color: COLORS.textSecondary, fontSize: 10 },
        axisTick: { show: false },
        splitArea: { show: false },
      },
      visualMap: {
        show: false,
        min: 0,
        max: maxVal || 1,
        inRange: {
          color: [COLORS.surface, COLORS.primaryDim, COLORS.primary, COLORS.warning, COLORS.error],
        },
      },
      series: [{
        type: 'heatmap',
        data: heatData,
        label: { show: false },
        emphasis: {
          itemStyle: { shadowBlur: 6, shadowColor: 'rgba(0, 0, 0, 0.5)' },
        },
      }],
    });
  }

  // ---------------------------------------------------------------------------
  // HTML escaping
  // ---------------------------------------------------------------------------

  // escapeHTML is the single canonical escaper (defined below in the Postgres
  // section). It escapes &, <, >, ", and ' — the quote encoding is required by
  // highlightSQL to detect SQL string literals. Note: unlike a DOM textContent
  // escaper, escapeHTML stringifies nullish input (null -> "null"), so callers
  // must guard nullish values with `|| ''`.

  // ---------------------------------------------------------------------------
  // Hero stats (top of Overview)
  // ---------------------------------------------------------------------------

  function updateHeroStats(data) {
    // Postgres disk
    if (data.revision && data.revision.data_size) {
      setText('hero-pg-disk', fmtBytes(data.revision.data_size));
      setDelta('hero-pg-disk', data.revision.data_size, fmtBytes);
      pushHeroSpark('hero-pg-disk', data.revision.data_size);
    }
    // Dovetail disk (bitcache + adminstore)
    let dtDisk = 0;
    if (data.cache) {
      dtDisk += (data.cache.data_size || 0) + (data.cache.adminstore_disk_size || 0);
    }
    setText('hero-dt-disk', dtDisk > 0 ? fmtBytes(dtDisk) : '—');
    if (dtDisk > 0) setDelta('hero-dt-disk', dtDisk, fmtBytes);
    if (dtDisk > 0) pushHeroSpark('hero-dt-disk', dtDisk);
    // Active keys
    if (data.revision && data.revision.active_keys != null) {
      setText('hero-keys', fmtCompact(data.revision.active_keys));
      setDelta('hero-keys', data.revision.active_keys, fmtCompact);
      pushHeroSpark('hero-keys', data.revision.active_keys);
    }
    // Total revisions (kv_events row count)
    if (data.revision && data.revision.total_revisions != null) {
      const revisionsAvailable = data.revision.total_revisions_available !== false;
      setText('hero-revisions', revisionsAvailable ? (data.revision.total_revisions_estimated ? '~' : '') + fmtCompact(data.revision.total_revisions) : 'Unavailable');
      if (revisionsAvailable) {
        setDelta('hero-revisions', data.revision.total_revisions, fmtCompact);
        pushHeroSpark('hero-revisions', data.revision.total_revisions);
      }
    }
    // Watchers
    if (data.watch && data.watch.active_streams != null) {
      setText('hero-watchers', String(data.watch.active_streams));
      setDelta('hero-watchers', data.watch.active_streams, fmtCompact);
      pushHeroSpark('hero-watchers', data.watch.active_streams);
    }
    // Requests/sec (delta of total RPC count / elapsed seconds)
    if (data.rpc && data.rpc.methods && data.rpc.methods.length > 0) {
      let totalCount = 0;
      for (let i = 0; i < data.rpc.methods.length; i++) {
        totalCount += (data.rpc.methods[i].count || 0);
      }
      const now = Date.now();
      if (prevTotalRPCCount !== null && prevRPCTimestamp !== null) {
        const elapsed = (now - prevRPCTimestamp) / 1000;
        if (elapsed > 0) {
          const rps = (totalCount - prevTotalRPCCount) / elapsed;
          setText('hero-rps', rps < 10 ? rps.toFixed(1) : Math.round(rps).toLocaleString());
          setText('kpi-rpc-rps', rps < 10 ? rps.toFixed(1) : fmtCompact(Math.round(rps)));
          setDelta('hero-rps', rps, function (v) { return v.toFixed(1) + '/s'; });
          pushHeroSpark('hero-rps', rps);
          pushHeroSpark('kpi-rpc-rps', rps);
        }
      }
      prevTotalRPCCount = totalCount;
      prevRPCTimestamp = now;
    }
  }

  // ---------------------------------------------------------------------------
  // Data fetching
  // ---------------------------------------------------------------------------

  function fetchMetrics() {
    fetch('api/metrics')
      .then(function (resp) {
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        return resp.json();
      })
      .then(function (data) {
        setDataFresh();
        latestHealthInputs.metrics = data;
        updateHeroStats(data);
        updateRevision(data.revision);
        updateWatch(data.watch);
        updateRPC(data.rpc);
        updateCommandQueue(data.cmdq);
        updatePool(data.pool);
        updateKeySpace(data.keyspace);
        // Patch "All Keys" into the latest storage history entry from keyspace
        if (data.keyspace && data.keyspace.total_keys && storageHistory.length > 0) {
          storageHistory[storageHistory.length - 1].totalEvents = data.keyspace.total_keys;
          renderStorageChart();
        }
        updateReadPipeline(data.readpipeline);
        updateProcess(data.process);
        updateGRPCConn(data.grpcconn);
        updateSystemHealth();
      })
      .catch(function (err) {
        console.warn('Failed to fetch metrics:', err);
        checkStaleData();
      });
  }

  // ---------------------------------------------------------------------------
  // Postgres health (Database tab)
  // ---------------------------------------------------------------------------

  let pgCacheChart = null;
  let pgConnStateChart = null;
  let pgStorageBreakdownChart = null;
  const pgCacheHistory = []; // [{ts:Date, ratio:Number}]
  const PG_CACHE_HISTORY_MAX = 750; // 1h at 5s polling (matches MAX_HISTORY_POINTS)

  function unwrap(env) {
    if (!env) return null;
    if (env.snapshot !== undefined) return env.snapshot;
    return env;
  }

  function escapeHTML(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c];
    });
  }

  function highlightSQL(escapedText) {
    const keywords = 'SELECT|FROM|WHERE|INSERT|UPDATE|DELETE|JOIN|LEFT|RIGHT|INNER|OUTER|CROSS|ON|AND|OR|NOT|IN|AS|SET|VALUES|GROUP|ORDER|BY|LIMIT|OFFSET|HAVING|UNION|WITH|RETURNING|CREATE|ALTER|DROP|INDEX|TABLE|INTO|DISTINCT|BETWEEN|LIKE|ILIKE|IS|NULL|TRUE|FALSE|CASE|WHEN|THEN|ELSE|END|EXISTS|COALESCE|CAST|ASC|DESC';
    const tokenRe = new RegExp('(/\\*[\\s\\S]*?\\*/|--[^\\n]*|&#39;[\\s\\S]*?&#39;|\\$\\d+\\b|\\b\\d+(?:\\.\\d+)?\\b|\\b(?:' + keywords + ')\\b)', 'gi');

    return String(escapedText).replace(tokenRe, function (token) {
      if (token.indexOf('--') === 0 || token.indexOf('/*') === 0) {
        return '<span class="sql-comment">' + token + '</span>';
      }
      if (token.indexOf('&#39;') === 0) {
        return '<span class="sql-str">' + token + '</span>';
      }
      if (token.indexOf('$') === 0) {
        return '<span class="sql-param">' + token + '</span>';
      }
      if (/^\d/.test(token)) {
        return '<span class="sql-num">' + token + '</span>';
      }
      return '<span class="sql-kw">' + token + '</span>';
    });
  }

  const sortableState = {};

  function makeSortable(tableId, cols, rows, renderRow, emptyText, defaultCol, defaultDir) {
    const table = document.getElementById(tableId);
    if (!table) return;
    const theadRow = table.querySelector('thead tr');
    const tbody = table.querySelector('tbody');
    if (!theadRow || !tbody) return;

    let state = sortableState[tableId];
    if (!state) {
      state = sortableState[tableId] = { col: defaultCol || 0, dir: defaultDir || 1 };
    }

    let header = '';
    for (let i = 0; i < cols.length; i++) {
      const tip = cols[i].tip ? ' data-tip="' + escapeHTML(cols[i].tip) + '"' : '';
      const arrow = i === state.col ? (state.dir === 1 ? ' ▲' : ' ▼') : '';
      header += '<th class="sortable-th" data-sort-col="' + i + '"' + tip + '>' +
        escapeHTML(cols[i].label) + '<span class="sort-arrow">' + arrow + '</span></th>';
    }
    theadRow.innerHTML = header;

    const data = (rows || []).slice();
    if (cols[state.col] && cols[state.col].cmp) {
      data.sort(function (a, b) { return state.dir * cols[state.col].cmp(a, b); });
    }
    if (!data.length) {
      tbody.innerHTML = '<tr><td colspan="' + cols.length + '" class="muted">' + escapeHTML(emptyText || 'No data.') + '</td></tr>';
    } else {
      let body = '';
      for (let j = 0; j < data.length; j++) body += renderRow(data[j]);
      tbody.innerHTML = body;
    }

    const ths = theadRow.querySelectorAll('.sortable-th');
    for (let k = 0; k < ths.length; k++) {
      (function (th) {
        th.addEventListener('click', function () {
          const col = parseInt(th.getAttribute('data-sort-col'), 10);
          if (state.col === col) state.dir = -state.dir;
          else { state.col = col; state.dir = cols[col].defaultDir || 1; }
          makeSortable(tableId, cols, rows, renderRow, emptyText, defaultCol, defaultDir);
        });
      })(ths[k]);
    }
  }

  function renderPGFeatures(features) {
    const f = unwrap(features) || {};
    // Parse version string: prefer "PostgreSQL X.Y" from server_version_string.
    let version = '—';
    if (typeof f.server_version_string === 'string' && f.server_version_string) {
      const m = f.server_version_string.match(/PostgreSQL\s+([0-9.]+)/i);
      version = m ? ('PostgreSQL ' + m[1]) : f.server_version_string.split(/\s+on\s+/i)[0];
    } else if (f.server_version) {
      version = f.server_version;
    } else if (f.server_version_num) {
      version = String(f.server_version_num);
    }

    const flavor = f.flavor || 'unknown';

    const feats = [
      { key: 'has_pg_stat_statements', label: 'pg_stat_statements' },
      { key: 'has_pg_stat_io',         label: 'pg_stat_io' },
      { key: 'has_pg_stat_checkpointer', label: 'pg_stat_checkpointer' },
      { key: 'has_pgstattuple',        label: 'pgstattuple' },
      { key: 'has_system_stats',       label: 'system_stats' },
      { key: 'has_read_all_stats',     label: 'pg_read_all_stats' },
    ];
    let pillsHtml = '';
    for (let i = 0; i < feats.length; i++) {
      const present = !!f[feats[i].key];
      pillsHtml +=
        '<span class="pg-feat ' + (present ? 'on' : 'off') + '" title="' +
        (present ? 'detected' : 'not detected') + '">' +
        (present ? '✓ ' : '✕ ') + escapeHTML(feats[i].label) + '</span>';
    }

    // Build the strip: version · flavor · feature pills [ · non-vanilla warning ]
    const strip = document.getElementById('pg-server-strip');
    if (strip) {
      const nonVanilla = flavor && flavor !== 'vanilla'
        ? ' <span class="pg-strip-warn">⚠ ' + escapeHTML(flavor) + ' — metrics are best-effort</span>'
        : '';
      strip.innerHTML =
        '<span class="pg-strip-version">' + escapeHTML(version) + '</span>' +
        '<span class="pg-strip-sep">·</span>' +
        '<span class="pg-strip-flavor">' + escapeHTML(flavor) + '</span>' +
        '<span class="pg-strip-sep">·</span>' +
        '<span class="pg-feat-row">' + pillsHtml + '</span>' +
        nonVanilla;
    }
  }

  function renderPGOverview(overview) {
    const o = unwrap(overview);
    if (!o) return;
    setText('pg-active', fmtNum(o.active_connections));
    setText('pg-idle', fmtNum(o.idle_connections));
    setText('pg-idle-in-txn', fmtNum(o.idle_in_txn));
    setText('pg-conn-ratio', fmtNum(o.total_connections) + ' / ' + fmtNum(o.max_connections));
    setText('pg-commits', fmtCompact(o.commits));
    setText('pg-rollbacks', fmtCompact(o.rollbacks));
    setText('pg-overview-conn', fmtNum(o.total_connections) + ' conn');
    setText('kpi-db-active', fmtCompact(o.active_connections || 0));
    pushHeroSpark('kpi-db-active', o.active_connections || 0);

    const ratio = o.cache_hit_ratio || 0;
    setText('pg-cache-ratio', fmtPct(ratio * 100));
    setText('kpi-db-cache', fmtPct(ratio * 100));
    pushHeroSpark('kpi-db-cache', ratio * 100);
    pgCacheHistory.push({ ts: new Date(), ratio: ratio });
    if (pgCacheHistory.length > PG_CACHE_HISTORY_MAX) pgCacheHistory.shift();
    updateCacheChart();
    markCardUpdated('pg-overview-card');
    markCardUpdated('pg-cache-card');
    updateConnectionStateChart(o);
  }

  function updateConnectionStateChart(o) {
    const el = document.getElementById('pg-conn-state-chart');
    if (!el || !window.echarts) return;
    if (!pgConnStateChart) pgConnStateChart = initChart('pg-conn-state-chart');
    if (!pgConnStateChart) return;

    const waiting = o.waiting || 0;
    const active = Math.max(0, (o.active_connections || 0) - waiting);
    const idleInTxn = o.idle_in_txn || 0;
    const idle = o.idle_connections || 0;
    const total = active + idle + idleInTxn + waiting;

    setText('pg-conn-state-badge', fmtNum(total) + ' conn');
    pgConnStateChart.setOption(buildDonutOption(
      [
        { name: 'Active', value: active, itemStyle: { color: COLORS.primary } },
        { name: 'Idle', value: idle, itemStyle: { color: COLORS.textMuted } },
        { name: 'Idle in Txn', value: idleInTxn, itemStyle: { color: COLORS.warning } },
        { name: 'Waiting', value: waiting, itemStyle: { color: COLORS.error } },
      ],
      fmtNum(total),
      'connections',
      function (value) { return fmtNum(value); }
    ));
    markCardUpdated('pg-conn-state-card');
  }

  function buildDonutOption(data, centerValue, centerLabel, valueFormatter, showLegend) {
    if (showLegend == null) showLegend = true;
    return {
      tooltip: {
        trigger: 'item',
        backgroundColor: COLORS.surface,
        borderColor: COLORS.border,
        textStyle: { color: COLORS.text, fontSize: 12 },
        formatter: function (params) {
          const value = valueFormatter ? valueFormatter(params.value || 0) : fmtNum(params.value || 0);
          return params.marker + escapeHTML(params.name) + '<br/>' + value + ' (' + params.percent + '%)';
        },
      },
      legend: {
        show: showLegend,
        orient: 'vertical',
        right: 4,
        top: 'middle',
        itemWidth: 10,
        itemHeight: 8,
        textStyle: { color: COLORS.textSecondary, fontSize: 11 },
      },
      graphic: [{
        type: 'group',
        left: '25%',
        top: 'center',
        bounding: 'raw',
        children: [
          { type: 'text', style: { text: centerValue, fill: COLORS.text, font: '600 16px monospace', textAlign: 'center' }, x: 0, y: -10 },
          { type: 'text', style: { text: centerLabel, fill: COLORS.textMuted, font: '11px sans-serif', textAlign: 'center' }, x: 0, y: 12 },
        ],
      }],
      series: [{
        type: 'pie',
        radius: ['54%', '74%'],
        center: ['25%', '50%'],
        avoidLabelOverlap: true,
        label: { show: false },
        labelLine: { show: false },
        itemStyle: { borderColor: COLORS.surface, borderWidth: 2 },
        data: data,
      }],
    };
  }

  function updateCacheChart() {
    const el = document.getElementById('pg-cache-chart');
    if (!el || !window.echarts) return;
    if (!pgCacheChart) pgCacheChart = initChart('pg-cache-chart');
    if (!pgCacheChart) return;
    const x = [], y = [];
    for (let i = 0; i < pgCacheHistory.length; i++) {
      x.push(fmtTime(pgCacheHistory[i].ts));
      y.push((pgCacheHistory[i].ratio * 100).toFixed(2));
    }
    pgCacheChart.setOption({
      grid: { left: 50, right: 20, top: 26, bottom: 30 },
      xAxis: { type: 'category', data: x, axisLabel: { fontSize: 10 } },
      yAxis: { type: 'value', min: 0, max: 100, axisLabel: { formatter: '{value}%' } },
      tooltip: { trigger: 'axis' },
      series: [{
        type: 'line', data: y, smooth: true, showSymbol: false,
        lineStyle: { width: 2 }, areaStyle: { opacity: 0.2 },
        markLine: {
          silent: true,
          symbol: 'none',
          lineStyle: { color: COLORS.success, width: 2, type: 'dashed' },
          label: { color: COLORS.success, fontWeight: 600 },
          data: [{ yAxis: 99, label: { formatter: '99% target' } }]
        }
      }]
    });
  }

  function renderPGLocks(locks) {
    const l = unwrap(locks);
    if (!l) return;
    setText('pg-locks-waiters', fmtNum(l.waiting_backends));
    setText('kpi-db-locks', fmtCompact(l.waiting_backends || 0));
    pushHeroSpark('kpi-db-locks', l.waiting_backends || 0);
    setText('pg-locks-longest', l.longest_wait || '—');
    setText('pg-locks-active', fmtNum(l.active_locks));
    setText('pg-locks-waiting', fmtNum(l.waiting_backends) + ' waiting');
    markCardUpdated('pg-locks-card');
  }

  function renderPGSizes(sizes) {
    const s = unwrap(sizes);
    if (!s) return;
    setText('pg-sizes-db', fmtBytes(s.database_size_bytes || 0));
    setText('kpi-db-size', fmtBytes(s.database_size_bytes || 0));
    pushHeroSpark('kpi-db-size', s.database_size_bytes || 0);
    const tbody = document.querySelector('#pg-sizes-table tbody');
    if (!tbody) return;
    const tables = s.tables || [];
    updateStorageBreakdownChart(tables);
    if (!tables.length) { tbody.innerHTML = '<tr><td colspan="3" class="muted">No table data.</td></tr>'; return; }
    let maxTotal = 0;
    for (let i = 0; i < tables.length; i++) { if ((tables[i].total_bytes || 0) > maxTotal) maxTotal = tables[i].total_bytes; }
    const cols = [
      { label: 'Table', tip: 'Postgres table name.', cmp: function (a, b) { return (a.table_name || '').localeCompare(b.table_name || ''); } },
      { label: 'Size', tip: 'Total on-disk table footprint, shown as heap + indexes + TOAST + other.', cmp: function (a, b) { return (a.total_bytes || 0) - (b.total_bytes || 0); }, defaultDir: -1 },
      { label: 'Rows', tip: 'Estimated row count from pg_class.reltuples (updated by ANALYZE).', cmp: function (a, b) { return (a.row_estimate || 0) - (b.row_estimate || 0); }, defaultDir: -1 },
    ];
    makeSortable('pg-sizes-table', cols, tables, function (t) {
      const total = t.total_bytes || 0;
      const heap  = t.heap_bytes  || 0;
      const idx   = t.index_bytes || 0;
      const toast = t.toast_bytes || 0;
      const other = Math.max(0, total - heap - idx - toast);
      const barW  = maxTotal > 0 ? (total / maxTotal * 100).toFixed(1) : 0;
      const heapPct  = total > 0 ? (heap  / total * 100).toFixed(1) : 0;
      const idxPct   = total > 0 ? (idx   / total * 100).toFixed(1) : 0;
      const toastPct = total > 0 ? (toast / total * 100).toFixed(1) : 0;
      const otherPct = total > 0 ? (other / total * 100).toFixed(1) : 0;
      const tip = 'Total: ' + fmtBytes(total) + ' | Heap: ' + fmtBytes(heap) + ' | Indexes: ' + fmtBytes(idx) + ' | Toast: ' + fmtBytes(toast) + (other > 0 ? ' | Other: ' + fmtBytes(other) : '');
      return '<tr>' +
        '<td>' + escapeHTML(t.table_name || '') + '</td>' +
        '<td class="size-bar-cell" data-tip="' + tip + '">' +
          '<div class="size-bar-track">' +
            '<div class="size-bar-fill" style="width:' + barW + '%">' +
              (heapPct  > 0 ? '<div class="size-bar-segment seg-heap"  style="width:' + heapPct  + '%"></div>' : '') +
              (idxPct   > 0 ? '<div class="size-bar-segment seg-index" style="width:' + idxPct   + '%"></div>' : '') +
              (toastPct > 0 ? '<div class="size-bar-segment seg-toast" style="width:' + toastPct + '%"></div>' : '') +
              (otherPct > 0 ? '<div class="size-bar-segment seg-other" style="width:' + otherPct + '%"></div>' : '') +
            '</div>' +
          '</div>' +
          '<span class="size-bar-total">' + fmtBytes(total) + '</span>' +
        '</td>' +
        '<td class="num">' + (t.available === false ? 'Unavailable' : (t.estimated ? '~' : '') + fmtCompact(t.row_estimate || 0)) + '</td>' +
        '</tr>';
    }, 'No table data.', 1, -1);
    markCardUpdated('pg-sizes-card');
  }

  function updateStorageBreakdownChart(tables) {
    const el = document.getElementById('pg-storage-breakdown-chart');
    if (!el || !window.echarts) return;
    if (!pgStorageBreakdownChart) pgStorageBreakdownChart = initChart('pg-storage-breakdown-chart');
    if (!pgStorageBreakdownChart) return;

    let heap = 0;
    let idx = 0;
    let toast = 0;
    let total = 0;
    for (let i = 0; i < tables.length; i++) {
      const t = tables[i];
      total += t.total_bytes || 0;
      heap += t.heap_bytes || 0;
      idx += t.index_bytes || 0;
      toast += t.toast_bytes || 0;
    }
    const other = Math.max(0, total - heap - idx - toast);

    pgStorageBreakdownChart.setOption(buildDonutOption(
      [
        { name: 'Heap', value: heap, itemStyle: { color: '#3b82f6' } },
        { name: 'Indexes', value: idx, itemStyle: { color: '#8b5cf6' } },
        { name: 'Toast', value: toast, itemStyle: { color: '#f97316' } },
        { name: 'Other', value: other, itemStyle: { color: '#6b7280' } },
      ],
      fmtBytes(total),
      'table storage',
      function (value) { return fmtBytes(value); },
      false
    ));
  }

  function recordPGSizeHistory(sizes) {
    const s = unwrap(sizes);
    if (!s || !Array.isArray(s.tables)) return;
    const sample = { time: new Date(), kvEvents: 0, kvLatest: 0, kvWatchIndex: 0 };
    for (let i = 0; i < s.tables.length; i++) {
      const t = s.tables[i];
      if (t.table_name === 'kv_events') sample.kvEvents = t.total_bytes || 0;
      else if (t.table_name === 'kv_latest') sample.kvLatest = t.total_bytes || 0;
      else if (t.table_name === 'kv_watch_index') sample.kvWatchIndex = t.total_bytes || 0;
    }
    pgSizeHistory.push(sample);
    if (pgSizeHistory.length > MAX_HISTORY_POINTS) pgSizeHistory.shift();
    renderStorageWaterfallChart();
  }

  function renderPGVacuum(vacuum) {
    const v = unwrap(vacuum);
    if (!v) return;
    setText('pg-vacuum-xid', 'xid age ' + fmtCompact(v.database_xid_age || 0));
    const tbody = document.querySelector('#pg-vacuum-table tbody');
    if (!tbody) return;
    const tables = v.tables || [];
    const cols = [
      { label: 'Table', tip: 'Postgres table name.', cmp: function (a, b) { return (a.table_name || '').localeCompare(b.table_name || ''); } },
      { label: 'Live', tip: 'Estimated live (visible) tuples.', cmp: function (a, b) { return (a.live_tuples || 0) - (b.live_tuples || 0); }, defaultDir: -1 },
      { label: 'Dead', tip: 'Dead tuples not yet reclaimed by VACUUM.', cmp: function (a, b) { return (a.dead_tuples || 0) - (b.dead_tuples || 0); }, defaultDir: -1 },
      { label: 'Dead %', tip: 'Dead / (Live + Dead). Above 10% suggests autovacuum is falling behind.', cmp: function (a, b) { return (a.dead_tuple_ratio || 0) - (b.dead_tuple_ratio || 0); }, defaultDir: -1 },
      { label: 'Last Vacuum', tip: 'Last time a manual VACUUM was run on this table.', cmp: function (a, b) { return new Date(a.last_vacuum || 0) - new Date(b.last_vacuum || 0); }, defaultDir: -1 },
      { label: 'Last Autovacuum', tip: 'Last time autovacuum processed this table.', cmp: function (a, b) { return new Date(a.last_autovacuum || 0) - new Date(b.last_autovacuum || 0); }, defaultDir: -1 },
      { label: 'xid age', tip: 'Age of the oldest unfrozen transaction ID. At 2 billion, Postgres forces a shutdown. Healthy: < 500M.', cmp: function (a, b) { return (a.xid_age || 0) - (b.xid_age || 0); }, defaultDir: -1 },
    ];
    makeSortable('pg-vacuum-table', cols, tables, function (t) {
      const deadRatio = t.dead_tuple_ratio || 0;
      let recencyScore = 0;
      const lastVac = t.last_autovacuum || t.last_vacuum;
      if (lastVac) {
        const ageHours = (Date.now() - new Date(lastVac).getTime()) / 3600000;
        recencyScore = isNaN(ageHours) ? 0 : Math.min(1, ageHours / (24 * 7));
      }
      const xidScore = Math.min(1, (t.xid_age || 0) / 1000000000);
      return '<tr>' +
        '<td>' + escapeHTML(t.table_name || '') + '</td>' +
        '<td>' + (t.available === false ? 'Unavailable' : (t.estimated ? '~' : '') + fmtCompact(t.live_tuples || 0)) + '</td>' +
        '<td>' + (t.available === false ? 'Unavailable' : (t.estimated ? '~' : '') + fmtCompact(t.dead_tuples || 0)) + '</td>' +
        '<td class="heat-cell" style="background:' + heatColor(deadRatio) + '" data-tip="Dead tuples: ' + fmtCompact(t.dead_tuples || 0) + ' / Live: ' + fmtCompact(t.live_tuples || 0) + '">' + (t.available === false ? 'Unavailable' : (t.estimated ? '~' : '') + fmtPct(deadRatio * 100)) + '</td>' +
        '<td class="heat-cell" style="background:' + heatColor(recencyScore) + '" data-tip="Manual: ' + escapeHTML(fmtVacuumText(t.last_vacuum)) + ' | Auto: ' + escapeHTML(fmtVacuumText(t.last_autovacuum)) + '">' + fmtVacuumTime(t.last_vacuum) + '</td>' +
        '<td>' + fmtVacuumTime(t.last_autovacuum) + '</td>' +
        '<td class="heat-cell" style="background:' + heatColor(xidScore) + '" data-tip="XID age: ' + fmtCompact(t.xid_age || 0) + ' (critical near 2B)">' + fmtCompact(t.xid_age || 0) + '</td>' +
        '</tr>';
    }, 'No vacuum data.', 3, -1);
    markCardUpdated('pg-vacuum-card');
  }

  function renderPGBloat(bloatRaw, featuresRaw) {
    const empty = document.getElementById('pg-bloat-empty');
    const table = document.getElementById('pg-bloat-table');
    const tbody = table ? table.querySelector('tbody') : null;
    if (!empty || !table || !tbody) return;

    const bloat = unwrap(bloatRaw);
    if (!bloat || !Array.isArray(bloat) || bloat.length === 0) {
      empty.classList.remove('hidden');
      table.classList.add('hidden');
      return;
    }
    empty.classList.add('hidden');
    table.classList.remove('hidden');

    const feats = featuresRaw || {};
    const hasRepack = feats.has_pg_repack || false;

    const cols = [
      { label: 'Table', tip: 'Postgres table name.', cmp: function (a, b) { return (a.table_name || '').localeCompare(b.table_name || ''); } },
      { label: 'Total Size', tip: 'Current total on-disk size of the table.', cmp: function (a, b) { return (a.total_bytes || 0) - (b.total_bytes || 0); }, defaultDir: -1 },
      { label: 'Reclaimable', tip: 'Bytes that could be recovered by VACUUM FULL or pg_repack. Measured via pgstattuple_approx.', cmp: function (a, b) { return (a.reclaimable_bytes || 0) - (b.reclaimable_bytes || 0); }, defaultDir: -1 },
      { label: 'Bloat %', tip: 'Reclaimable / Total. Above 50% on large tables warrants action.', cmp: function (a, b) { return (a.bloat_ratio || 0) - (b.bloat_ratio || 0); }, defaultDir: -1 },
      { label: 'Auto-Repack', tip: 'pg_repack rebuilds the table online without an ACCESS EXCLUSIVE lock. VACUUM FULL reclaims space but blocks all access.', cmp: function () { return 0; } },
    ];
    makeSortable('pg-bloat-table', cols, bloat, function (b) {
      const repackStatus = hasRepack ? '<span class="pg-feat on">Auto</span>' : '<span class="pg-feat off">No</span>';
      return '<tr>' +
        '<td>' + escapeHTML(b.table_name || '') + '</td>' +
        '<td>' + fmtBytes(b.total_bytes || 0) + '</td>' +
        '<td data-tip="' + escapeHTML((b.method || 'unknown') + ' · sampled ' + (b.sampled_leaf_count || 0) + '/' + (b.leaf_count || 0) + ' leaves') + '">' + (b.available === false ? 'Unavailable' : (b.estimated ? '~' : '') + fmtBytes(b.reclaimable_bytes || 0)) + '</td>' +
        '<td>' + (b.available === false ? 'Unavailable' : (b.estimated ? '~' : '') + fmtPct((b.bloat_ratio || 0) * 100)) + '</td>' +
        '<td>' + repackStatus + '</td>' +
        '</tr>';
    }, 'No bloat data.', 2, -1);
    markCardUpdated('pg-vacuum-card');
  }

  function renderPGSlowQueries(slowQ) {
    const q = unwrap(slowQ);
    const empty = document.getElementById('pg-slowq-empty');
    const tbody = document.querySelector('#pg-slowq-table tbody');
    const table = document.getElementById('pg-slowq-table');
    if (!tbody || !empty || !table) return;
    if (!q || q.available === false) {
      empty.textContent = (q && q.feature_hint) ||
        'pg_stat_statements extension is not installed.';
      empty.classList.remove('hidden');
      table.classList.add('hidden');
      setText('pg-slowq-count', '0');
      return;
    }
    empty.classList.add('hidden');
    table.classList.remove('hidden');
    const queries = q.queries || [];
    setText('pg-slowq-count', String(queries.length));
    const slowCols = [
      { label: 'Query', tip: 'Normalized query text. Internal dovetail health probes are filtered out.', cmp: function (a, b) { return (a.query_text || '').localeCompare(b.query_text || ''); } },
      { label: 'Calls', tip: 'Total invocations since pg_stat_statements reset.', cmp: function (a, b) { return (a.calls || 0) - (b.calls || 0); }, defaultDir: -1 },
      { label: 'Mean (ms)', tip: 'Average execution time per call.', cmp: function (a, b) { return (a.mean_exec_time_ms || 0) - (b.mean_exec_time_ms || 0); }, defaultDir: -1 },
      { label: 'Total (ms)', tip: 'Cumulative execution time across all calls.', cmp: function (a, b) { return (a.total_exec_time_ms || 0) - (b.total_exec_time_ms || 0); }, defaultDir: -1 },
      { label: 'Rows', tip: 'Total rows returned or affected.', cmp: function (a, b) { return (a.rows || 0) - (b.rows || 0); }, defaultDir: -1 },
      { label: 'Buf Hit %', tip: 'Percentage of buffer accesses served from shared_buffers. 100% = fully cached (CPU-bound). Low% = I/O-bound.', cmp: function (a, b) { return (a.shared_hit_pct || 0) - (b.shared_hit_pct || 0); }, defaultDir: -1 },
    ];
    makeSortable('pg-slowq-table', slowCols, queries, function (r) {
      return '<tr>' +
        '<td class="query-cell"><code>' + highlightSQL(escapeHTML(r.query_text || '')) + '</code></td>' +
        '<td>' + fmtCompact(r.calls || 0) + '</td>' +
        '<td>' + fmtNum(Math.round(r.mean_exec_time_ms || 0)) + '</td>' +
        '<td>' + fmtCompact(r.total_exec_time_ms || 0) + '</td>' +
        '<td>' + fmtCompact(r.rows || 0) + '</td>' +
        '<td>' + fmtPct((r.shared_hit_pct || 0) * 100) + '</td>' +
        '</tr>';
    }, 'No queries recorded yet.', 2, -1);

    // Most frequent statements
    const tcTable = document.getElementById('pg-topcalls-table');
    const tcTbody = tcTable ? tcTable.querySelector('tbody') : null;
    const topCalls = q.top_calls || [];
    setText('pg-topcalls-count', String(topCalls.length));
    if (tcTbody) {
      if (topCalls.length > 0) {
        tcTable.classList.remove('hidden');
        makeSortable('pg-topcalls-table', slowCols, topCalls, function (c) {
          return '<tr>' +
            '<td class="query-cell"><code>' + highlightSQL(escapeHTML(c.query_text || '')) + '</code></td>' +
            '<td>' + fmtCompact(c.calls || 0) + '</td>' +
            '<td>' + fmtNum(Math.round(c.mean_exec_time_ms || 0)) + '</td>' +
            '<td>' + fmtCompact(c.total_exec_time_ms || 0) + '</td>' +
            '<td>' + fmtCompact(c.rows || 0) + '</td>' +
            '<td>' + fmtPct((c.shared_hit_pct || 0) * 100) + '</td>' +
            '</tr>';
        }, 'No frequent statements recorded yet.', 1, -1);
      } else {
        tcTable.classList.add('hidden');
      }
    }
    markCardUpdated('pg-slowq-card');
  }

  function renderPGMemoryTuning(slowQ) {
    const q = unwrap(slowQ);
    if (!q) return;
    // Muted annotation: shared_buffers under Blocks read
    const sharedHint = document.getElementById('pg-io-shared-hint');
    if (sharedHint) {
      sharedHint.textContent = q.shared_buffers_bytes ? 'shared_buffers: ' + fmtBytes(q.shared_buffers_bytes) : '';
    }
    // Muted annotation: work_mem (+ hint) under Temp bytes
    const wmHint = document.getElementById('pg-io-workmem-hint');
    if (wmHint) {
      if (q.work_mem_bytes) {
        let txt = 'work_mem: ' + fmtBytes(q.work_mem_bytes);
        if ((q.temp_spillers || []).length > 0) {
          txt += ' — may need to be increased';
        }
        wmHint.textContent = txt;
      } else {
        wmHint.textContent = '';
      }
    }
    // Temp spillers table
    const table = document.getElementById('pg-tempspill-table');
    const tbody = table ? table.querySelector('tbody') : null;
    if (!tbody) return;
    const spillers = q.temp_spillers || [];
    if (spillers.length > 0) {
      table.classList.remove('hidden');
      const spillCols = [
        { label: 'Top Temp Spillers', tip: 'Normalized query text that spilled to temp files.', cmp: function (a, b) { return (a.query_text || '').localeCompare(b.query_text || ''); } },
        { label: 'Calls', tip: 'Total invocations.', cmp: function (a, b) { return (a.calls || 0) - (b.calls || 0); }, defaultDir: -1 },
        { label: 'Total Temp', tip: 'Cumulative bytes written to temp files across all calls.', cmp: function (a, b) { return (a.temp_bytes_written || 0) - (b.temp_bytes_written || 0); }, defaultDir: -1 },
        { label: 'Per Call', tip: 'Average bytes spilled per call — this helps size work_mem.', cmp: function (a, b) { return (a.temp_bytes_per_call || 0) - (b.temp_bytes_per_call || 0); }, defaultDir: -1 },
      ];
      makeSortable('pg-tempspill-table', spillCols, spillers, function (s) {
        return '<tr>' +
          '<td class="query-cell"><code>' + highlightSQL(escapeHTML(s.query_text || '')) + '</code></td>' +
          '<td>' + fmtCompact(s.calls || 0) + '</td>' +
          '<td>' + fmtBytes(s.temp_bytes_written || 0) + '</td>' +
          '<td>' + fmtBytes(s.temp_bytes_per_call || 0) + '</td>' +
          '</tr>';
      }, 'No temp spillers recorded yet.', 2, -1);
    } else {
      table.classList.add('hidden');
      tbody.innerHTML = '';
    }
  }

  function renderPGBGWriter(bgw) {
    const b = unwrap(bgw);
    if (!b) return;
    setText('pg-cp-timed', fmtCompact(b.checkpoints_timed));
    setText('pg-cp-req', fmtCompact(b.checkpoints_req));
    setText('pg-cp-write-ms', fmtCompact(b.checkpoint_write_time_ms) + ' ms');
    setText('pg-buf-cp', fmtCompact(b.buffers_checkpoint));
    setText('pg-buf-clean', fmtCompact(b.buffers_clean));
    setText('pg-buf-backend', fmtCompact(b.buffers_backend));
    setText('pg-wal-records', fmtCompact(b.wal_records));
    setText('pg-wal-bytes', fmtBytes(b.wal_bytes || 0));
    setText('pg-wal-fpi', fmtCompact(b.wal_fpi));
    markCardUpdated('pg-bgw-card');
  }

  function renderPGReplication(repl) {
    const r = unwrap(repl);
    const card = document.getElementById('pg-replication-card');
    const tbody = document.querySelector('#pg-repl-table tbody');
    if (!card || !tbody) return;
    const replicas = (r && r.replicas) || [];
    if (!replicas.length) {
      card.classList.add('hidden');
      return;
    }
    card.classList.remove('hidden');
    setText('pg-repl-count', String(replicas.length));
    const cols = [
      { label: 'Client', tip: 'Client address or application_name of the replica.', cmp: function (a, b) { return (a.client_addr || '').localeCompare(b.client_addr || ''); } },
      { label: 'State', tip: 'Replication state (streaming, startup, catchup, backup).', cmp: function (a, b) { return (a.state || '').localeCompare(b.state || ''); } },
      { label: 'Sync', tip: 'Synchronous replication mode (sync, async, potential, quorum).', cmp: function (a, b) { return (a.sync_state || '').localeCompare(b.sync_state || ''); } },
      { label: 'Write Lag', tip: 'Time since last WAL write acknowledged by the replica.', cmp: function (a, b) { return (a.write_lag_sec || 0) - (b.write_lag_sec || 0); }, defaultDir: -1 },
      { label: 'Flush Lag', tip: 'Time since last WAL flush to disk on the replica.', cmp: function (a, b) { return (a.flush_lag_sec || 0) - (b.flush_lag_sec || 0); }, defaultDir: -1 },
      { label: 'Replay Lag (B)', tip: 'Bytes of WAL not yet replayed on the replica.', cmp: function (a, b) { return (a.replay_lag_bytes || 0) - (b.replay_lag_bytes || 0); }, defaultDir: -1 },
      { label: 'Replay Lag (s)', tip: 'Estimated time for the replica to catch up to the primary.', cmp: function (a, b) { return (a.replay_lag_sec || 0) - (b.replay_lag_sec || 0); }, defaultDir: -1 },
    ];
    makeSortable('pg-repl-table', cols, replicas, function (rep) {
      return '<tr>' +
        '<td>' + escapeHTML(rep.client_addr || '—') + '</td>' +
        '<td>' + escapeHTML(rep.state || '—') + '</td>' +
        '<td>' + escapeHTML(rep.sync_state || '—') + '</td>' +
        '<td>' + fmtMs((rep.write_lag_sec || 0) * 1000) + '</td>' +
        '<td>' + fmtMs((rep.flush_lag_sec || 0) * 1000) + '</td>' +
        '<td>' + fmtBytes(rep.replay_lag_bytes || 0) + '</td>' +
        '<td>' + (rep.replay_lag_sec || 0).toFixed(1) + ' s</td>' +
        '</tr>';
    }, 'No replicas.', 5, -1);
    markCardUpdated('pg-replication-card');
  }

  function renderPGHost(host) {
    const h = unwrap(host);
    const banner = document.getElementById('pg-host-banner');
    const card = document.getElementById('pg-host-card');
    const ioCard = document.getElementById('pg-host-io-card');
    if (!card || !ioCard || !banner) return;
    if (!h || h.available !== true) {
      card.classList.add('hidden');
      ioCard.classList.add('hidden');
      // Only show the banner when the backend explicitly reported unavailability
      // (h.available === false). Treat a missing snapshot as "no data yet" rather
      // than "extension missing". Do NOT overwrite banner.textContent here — the
      // static markup in index.html already contains the install instructions and
      // the documentation link; assigning textContent would wipe the link and
      // (if h.hint were ever empty) leave a yellow box with no text.
      if (h && h.available === false) {
        banner.classList.remove('hidden');
      } else {
        banner.classList.add('hidden');
      }
      return;
    }
    banner.classList.add('hidden');
    card.classList.remove('hidden');
    ioCard.classList.remove('hidden');

    const cpu = h.cpu || {};
    const mem = h.memory || {};
    const disk = h.disk || {};
    const net = h.network || {};
    const load1 = h.load_avg_1 || 0;

    setText('pg-host-load', 'load ' + load1.toFixed(2));
    setText('pg-host-cpu-usr', fmtPct(cpu.usr_pct || 0));
    setText('pg-host-cpu-sys', fmtPct(cpu.sys_pct || 0));
    setText('pg-host-cpu-iowait', fmtPct(cpu.iowait_pct || 0));

    const used = mem.used_bytes || 0;
    const total = mem.total_bytes || 0;
    let memText = fmtBytes(used) + ' / ' + fmtBytes(total);
    if (total > 0) memText += ' (' + fmtPct((used / total) * 100) + ')';
    setText('pg-host-mem-used', memText);
    setText('pg-host-mem-cached', fmtBytes(mem.cached_bytes || 0));
    const swapUsed = mem.swap_used_bytes || 0;
    const swapTotal = mem.swap_total_bytes || 0;
    setText('pg-host-swap', fmtBytes(swapUsed) + ' / ' + fmtBytes(swapTotal));

    setText('pg-host-load1', (h.load_avg_1 || 0).toFixed(2));
    setText('pg-host-load5', (h.load_avg_5 || 0).toFixed(2));
    setText('pg-host-load15', (h.load_avg_15 || 0).toFixed(2));

    setText('pg-host-io-badge',
      fmtBytes(disk.read_bytes_per_sec || 0) + '/s read');
    setText('pg-host-disk-r', fmtBytes(disk.read_bytes_per_sec || 0) + '/s');
    setText('pg-host-disk-w', fmtBytes(disk.write_bytes_per_sec || 0) + '/s');
    const rIops = disk.read_iops || 0;
    const wIops = disk.write_iops || 0;
    setText('pg-host-iops', rIops.toFixed(0) + ' / ' + wIops.toFixed(0));
    setText('pg-host-net-rx', fmtBytes(net.rx_bytes_per_sec || 0) + '/s');
    setText('pg-host-net-tx', fmtBytes(net.tx_bytes_per_sec || 0) + '/s');
    markCardUpdated('pg-host-card');
    markCardUpdated('pg-host-io-card');
  }

  function renderPGIO(io) {
    const s = unwrap(io);
    if (!s) return;
    const commits = s.xact_commit || 0;
    const rollbacks = s.xact_rollback || 0;
    setText('pg-io-badge', fmtNum(commits) + ' commits');
    setText('pg-io-hit', fmtNum(s.database_hit || 0));
    setText('pg-io-read', fmtNum(s.database_read || 0));
    setText('pg-io-temp', fmtBytes(s.temp_bytes || 0));
    setText('pg-io-commit', fmtNum(commits));
    setText('pg-io-rollback', fmtNum(rollbacks));
    setText('pg-io-deadlocks', fmtNum(s.deadlocks || 0));
    setText('pg-io-wal', fmtBytes(s.wal_bytes || 0));
    setText('pg-io-wal-buf', fmtNum(s.wal_buffers_full || 0));
    const writeMs = s.wal_write_time_ms || 0;
    const syncMs = s.wal_sync_time_ms || 0;
    setText('pg-io-wal-ms', writeMs.toFixed(1) + ' / ' + syncMs.toFixed(1));

    const byBackend = s.by_backend || [];
    const tbl = document.getElementById('pg-io-backend-table');
    if (!tbl) return;
    if (!byBackend.length) {
      tbl.classList.add('hidden');
      return;
    }
    tbl.classList.remove('hidden');
    const backendTips = {
      'autovacuum launcher': 'Coordinates autovacuum workers; decides which tables need vacuuming. Minimal direct I/O.',
      'autovacuum worker': 'Performs VACUUM and ANALYZE on tables with stale statistics or dead tuples.',
      'background worker': 'Generic slot used by extensions and logical replication apply workers.',
      'background writer': 'Proactively writes dirty shared buffers to disk to smooth out checkpoint I/O spikes.',
      'checkpointer': 'Flushes all dirty shared buffers to disk at checkpoint intervals. Drives the largest write bursts.',
      'client backend': 'A regular connected client — dovetail\'s read, write, and watch queries appear here.',
      'logical replication launcher': 'Manages logical replication apply workers; does not perform table I/O directly.',
      'logical replication worker': 'Applies changes streamed from a logical replication slot to a target table.',
      'parallel worker': 'A worker process spawned by a parallel query plan to share execution load.',
      'standalone backend': 'Single-user maintenance mode backend; only present during crash recovery or pg_upgrade.',
      'startup': 'Reads and replays the WAL during crash recovery or standby startup.',
      'walsender': 'Streams WAL to a physical replica or logical replication consumer.',
      'walwriter': 'Writes WAL buffers to the WAL files on disk; active on every transaction commit.'
    };
    const backendCols = [
      { label: 'Backend type', tip: 'Postgres backend process category from pg_stat_io.', cmp: function (a, b) { return (a.backend_type || '').localeCompare(b.backend_type || ''); } },
      { label: 'Reads', tip: 'Number of shared/local blocks read from disk by this backend type.', cmp: function (a, b) { return (a.reads || 0) - (b.reads || 0); }, defaultDir: -1 },
      { label: 'Writes', tip: 'Number of shared/local blocks written by this backend type.', cmp: function (a, b) { return (a.writes || 0) - (b.writes || 0); }, defaultDir: -1 },
      { label: 'Extends', tip: 'Number of relation extension operations (new blocks allocated).', cmp: function (a, b) { return (a.extends || 0) - (b.extends || 0); }, defaultDir: -1 },
      { label: 'Hits', tip: 'Number of block accesses served from memory/cache by this backend type.', cmp: function (a, b) { return (a.hits || 0) - (b.hits || 0); }, defaultDir: -1 },
      { label: 'Read bytes', tip: 'Approximate bytes read from disk by this backend type.', cmp: function (a, b) { return (a.read_bytes || 0) - (b.read_bytes || 0); }, defaultDir: -1 },
      { label: 'Write bytes', tip: 'Approximate bytes written to disk by this backend type.', cmp: function (a, b) { return (a.write_bytes || 0) - (b.write_bytes || 0); }, defaultDir: -1 },
    ];
    makeSortable('pg-io-backend-table', backendCols, byBackend, function (b) {
      const btype = b.backend_type || '—';
      const tip = backendTips[btype];
      const btypeCell = tip
        ? '<span class="tip-right" data-tip="' + escapeHTML(tip) + '">' + escapeHTML(btype) + '</span>'
        : escapeHTML(btype);
      return '<tr>' +
        '<td>' + btypeCell + '</td>' +
        '<td>' + fmtNum(b.reads || 0) + '</td>' +
        '<td>' + fmtNum(b.writes || 0) + '</td>' +
        '<td>' + fmtNum(b.extends || 0) + '</td>' +
        '<td>' + fmtNum(b.hits || 0) + '</td>' +
        '<td>' + fmtBytes(b.read_bytes || 0) + '</td>' +
        '<td>' + fmtBytes(b.write_bytes || 0) + '</td>' +
        '</tr>';
    }, 'No pg_stat_io backend data.', 5, -1);
    markCardUpdated('pg-io-card');
  }

  function fetchPGHealth() {
    fetch('api/pg/health')
      .then(function (resp) {
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        return resp.json();
      })
      .then(function (data) {
        setDataFresh();
        latestHealthInputs.pg = data;
        renderPGFeatures(data.pg_features);
        renderPGOverview(data.pg_overview);
        renderPGLocks(data.pg_locks);
        renderPGSizes(data.pg_sizes);
        recordPGSizeHistory(data.pg_sizes);
        renderPGHost(data.pg_host);
        renderPGIO(data.pg_io);
        renderPGVacuum(data.pg_vacuum);
        renderPGBloat(data.pg_bloat, data.pg_features);
        renderPGSlowQueries(data.pg_slow_queries);
        renderPGMemoryTuning(data.pg_slow_queries);
        renderPGBGWriter(data.pg_bgwriter_wal);
        renderPGReplication(data.pg_replication);
        updateSystemHealth();
      })
      .catch(function (err) {
        console.warn('Failed to fetch pg health:', err);
        checkStaleData();
      });
  }


  // ---------------------------------------------------------------------------
  // Window resize handling for ECharts
  // ---------------------------------------------------------------------------

  let resizeTimer = null;
  // Guarded so the module can be require()'d under Node (no `window`) by the
  // test harness. In the browser `window` is always defined, so this registers
  // exactly as before.
  if (typeof window !== 'undefined') {
    window.addEventListener('resize', function () {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(resizeAllCharts, 150);
    });
  }

  // ---------------------------------------------------------------------------
  // Tab navigation
  // ---------------------------------------------------------------------------

  // Map from tab id to the chart instances that need a resize when shown.
  // Populated lazily on first switch so chart instances are already created.
  const TAB_IDS = ['overview', 'watch', 'rpc', 'infrastructure', 'database', 'storage'];

  // resizeAllCharts calls resize() on every known ECharts instance.
  // Called after the target tab panel becomes visible so charts render
  // at the correct size (they may have received data while display:none).
  function resizeAllCharts() {
    if (cmdqChart) cmdqChart.resize();
    if (poolWriteChart) poolWriteChart.resize();
    if (poolReadChart) poolReadChart.resize();
    if (poolWatchChart) poolWatchChart.resize();
    if (poolLeaseChart) poolLeaseChart.resize();
    if (storageChart) storageChart.resize();
    if (storageWaterfallChart) storageWaterfallChart.resize();
    if (rpcTreemapChart) rpcTreemapChart.resize();
    if (keyspaceChart) keyspaceChart.resize();
    if (watchDeliveryChart) watchDeliveryChart.resize();
    if (readPipelineChart) readPipelineChart.resize();
    if (processCpuChart)  processCpuChart.resize();
    if (processMemChart)  processMemChart.resize();
    if (processNetChart)  processNetChart.resize();
    if (processDiskChart) processDiskChart.resize();
    if (grpcConnChart) grpcConnChart.resize();
    if (pgCacheChart) pgCacheChart.resize();
    if (pgConnStateChart) pgConnStateChart.resize();
    if (pgStorageBreakdownChart) pgStorageBreakdownChart.resize();
    const ids = Object.keys(rpcCharts);
    for (let i = 0; i < ids.length; i++) {
      const pair = rpcCharts[ids[i]];
      if (pair.throughput) pair.throughput.resize();
      if (pair.line) pair.line.resize();
      if (pair.heat) pair.heat.resize();
    }
  }

  // switchTab shows the panel matching tabId and hides all others.
  // Updates the active class on the nav links and resizes charts.
  function switchTab(tabId) {
    // Validate — fall back to 'overview' for unknown ids
    let valid = false;
    for (let i = 0; i < TAB_IDS.length; i++) {
      if (TAB_IDS[i] === tabId) { valid = true; break; }
    }
    if (!valid) tabId = 'overview';

    // Show/hide panels
    for (let i = 0; i < TAB_IDS.length; i++) {
      const panel = document.getElementById('tab-' + TAB_IDS[i]);
      if (panel) {
        if (TAB_IDS[i] === tabId) {
          panel.classList.remove('hidden');
        } else {
          panel.classList.add('hidden');
        }
      }
    }

    // Update active link
    const links = document.querySelectorAll('.sidebar-nav a');
    for (let i = 0; i < links.length; i++) {
      const link = links[i];
      if (link.getAttribute('data-tab') === tabId) {
        link.classList.add('active');
      } else {
        link.classList.remove('active');
      }
    }

    // Resize charts after the panel is visible. requestAnimationFrame
    // (rather than setTimeout 0) waits for the browser to lay out the
    // now-visible panel, so ECharts measures the real container size
    // instead of the stale 0x0 from when the panel was display:none.
    const afterLayout = function () {
      resizeAllCharts();
      // If switching to the RPC tab, re-fetch history so charts repaint
      // at the now-correct size. ECharts charts initialized while their
      // container was display:none retain a 0x0 canvas backing store
      // that resize() alone doesn't always recover from; a fresh
      // setOption call after resize forces a clean redraw.
      if (tabId === 'rpc') {
        fetchRPCHistory();
      }
    };
    if (typeof window.requestAnimationFrame === 'function') {
      window.requestAnimationFrame(afterLayout);
    } else {
      setTimeout(afterLayout, 0);
    }

    if (window.location.hash === '#' + tabId) {
      window.scrollTo({ top: 0, behavior: 'smooth' });
    }
  }

  function initKeyboardNav() {
    window.addEventListener('keydown', function (e) {
      if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
      const tag = document.activeElement && document.activeElement.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      const n = parseInt(e.key, 10);
      if (!n || n < 1 || n > TAB_IDS.length) return;
      e.preventDefault();
      const tabId = TAB_IDS[n - 1];
      window.location.hash = tabId;
      switchTab(tabId);
    });
  }

  function initSidebarToggle() {
    const sidebar = document.querySelector('.sidebar');
    const toggle = document.getElementById('sidebar-toggle');
    if (!sidebar || !toggle) return;

    toggle.addEventListener('click', function () {
      const expanded = sidebar.classList.toggle('expanded');
      toggle.setAttribute('aria-expanded', expanded ? 'true' : 'false');
      toggle.setAttribute('aria-label', expanded ? 'Collapse navigation' : 'Expand navigation');
      resizeAllCharts();
    });
  }

  // tabIdFromHash extracts the tab id from location.hash (e.g. "#watch" -> "watch").
  function tabIdFromHash() {
    const hash = window.location.hash;
    if (hash && hash.charAt(0) === '#') {
      return hash.slice(1);
    }
    return 'overview';
  }

  // initTabs wires up click handlers and activates the initial tab from the hash.
  function initTabs() {
    const links = document.querySelectorAll('.sidebar-nav a');
    for (let i = 0; i < links.length; i++) {
      (function (link) {
        link.addEventListener('click', function (e) {
          // Let the browser update location.hash naturally (href="#xxx"),
          // then react to the hashchange event. But also call switchTab
          // immediately so the transition is instant.
          switchTab(link.getAttribute('data-tab'));
        });
      })(links[i]);
    }

    // Handle browser back/forward navigation
    window.addEventListener('hashchange', function () {
      switchTab(tabIdFromHash());
    });

    // Activate initial tab
    switchTab(tabIdFromHash());
  }

  // ---------------------------------------------------------------------------
  // History preloads — hydrate *History arrays from adminstore on page load.
  //
  // Each preload fetches /admin/api/metrics/history for a single category over
  // HISTORY_DURATION, replays the same per-snapshot push logic as the live
  // updateXxx() functions (threading a local prev state chronologically), and
  // re-renders the chart once.
  //
  // To avoid races with live polls that fire concurrently, preloaded samples
  // are merged via mergePreload() which only prepends samples older than the
  // current oldest live sample. Module-level prev* state is deliberately NOT
  // seeded from preloads — the first live tick produces its usual zero-delta
  // first sample, and subsequent live deltas are computed against live state.
  //
  // The /admin/api/metrics/history endpoint returns [{ts, data}] in time order.
  // ---------------------------------------------------------------------------

  function fetchHistory(category) {
    return fetch('api/metrics/history?category=' + category + '&duration=' + HISTORY_DURATION)
      .then(function (resp) {
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        return resp.json();
      })
      .then(function (entries) { return entries || []; });
  }

  // mergePreload prepends preloaded samples that are older than any existing
  // live sample, preserving chronological order. arr items must have a .time
  // Date field; preloaded items must use the same field name.
  function mergePreload(arr, preloaded, cap) {
    if (preloaded.length === 0) return;
    const cutoff = arr.length > 0 ? arr[0].time.getTime() : Infinity;
    const prefix = [];
    for (let i = 0; i < preloaded.length; i++) {
      if (preloaded[i].time.getTime() < cutoff) prefix.push(preloaded[i]);
    }
    if (prefix.length > 0) {
      Array.prototype.unshift.apply(arr, prefix);
    }
    while (arr.length > cap) arr.shift();
  }

  function preloadRevisionHistory() {
    return Promise.all([fetchHistory('revision'), fetchHistory('keyspace')]).then(function (results) {
      const revEntries = results[0];
      const ksEntries = results[1];
      if (revEntries.length === 0) return;
      // Build a time-indexed lookup for keyspace total_keys
      const ksMap = {};
      for (let k = 0; k < ksEntries.length; k++) {
        const kts = new Date(ksEntries[k].ts).getTime();
        ksMap[kts] = ksEntries[k].data.total_keys || 0;
      }
      // Find closest keyspace entry for each revision entry
      const ksTimes = Object.keys(ksMap).map(Number).sort(function(a,b){return a-b;});
      function closestKS(t) {
        if (ksTimes.length === 0) return 0;
        let best = ksTimes[0], bestDist = Math.abs(t - best);
        for (let i = 1; i < ksTimes.length; i++) {
          const dist = Math.abs(t - ksTimes[i]);
          if (dist < bestDist) { best = ksTimes[i]; bestDist = dist; }
          else break;
        }
        return ksMap[best] || 0;
      }
      const preloaded = [];
      for (let i = 0; i < revEntries.length; i++) {
        const d = revEntries[i].data;
        const ts = revEntries[i].ts ? new Date(revEntries[i].ts) : new Date();
        preloaded.push({
          time: ts,
          activeKeys: d.active_keys || 0,
          totalEvents: closestKS(ts.getTime()),
          dataSize: d.data_size || 0,
        });
      }
      mergePreload(storageHistory, preloaded, MAX_HISTORY_POINTS);
      renderStorageChart();
    }).catch(function (err) { console.warn('preload revision:', err); });
  }

  function preloadCmdqHistory() {
    return fetchHistory('cmdq').then(function (entries) {
      if (entries.length === 0) return;
      const preloaded = [];
      let prev = null;
      const intervalSec = POLL_INTERVAL / 1000;
      for (let i = 0; i < entries.length; i++) {
        const d = entries[i].data;
        const ts = entries[i].ts ? new Date(entries[i].ts) : new Date();
        if (prev) {
          const dBatches = Math.max(0, d.batches_executed - prev.batches_executed);
          const dCommands = Math.max(0, d.commands_processed - prev.commands_processed);
          const dExecNs = Math.max(0, d.total_exec_time_ns - prev.total_exec_time_ns);
          const writesSec = dCommands / intervalSec;
          const avgLatencyMs = dBatches > 0 ? (dExecNs / dBatches / 1e6) : 0;
          preloaded.push({ time: ts, writesSec: writesSec, avgLatencyMs: avgLatencyMs });
        }
        prev = {
          batches_executed: d.batches_executed,
          commands_processed: d.commands_processed,
          total_exec_time_ns: d.total_exec_time_ns,
          key_overlap_waits: d.key_overlap_waits,
        };
      }
      mergePreload(cmdqHistory, preloaded, MAX_HISTORY_POINTS);
      renderCmdqChart();
    }).catch(function (err) { console.warn('preload cmdq:', err); });
  }

  function preloadPoolHistory() {
    return fetchHistory('pool').then(function (entries) {
      if (entries.length === 0) return;
      const preloaded = [];
      for (let i = 0; i < entries.length; i++) {
        const d = entries[i].data;
        const ts = entries[i].ts ? new Date(entries[i].ts) : new Date();
        if (!d || !d.write || !d.read) continue;
        preloaded.push({
          time: ts,
          writeBusy: d.write.acquired_conns,
          writeTotal: d.write.total_conns || 0,
          writeMax: d.write.max_conns || 0,
          writeMin: d.write.min_conns || 0,
          readBusy: d.read.acquired_conns,
          readTotal: d.read.total_conns || 0,
          readMax: d.read.max_conns || 0,
          readMin: d.read.min_conns || 0,
          watchBusy: d.watch ? d.watch.acquired_conns : 0,
          watchTotal: d.watch ? (d.watch.total_conns || 0) : 0,
          watchMax: d.watch ? (d.watch.max_conns || 0) : 0,
          watchMin: d.watch ? (d.watch.min_conns || 0) : 0,
          leaseBusy: d.lease ? d.lease.acquired_conns : 0,
          leaseTotal: d.lease ? (d.lease.total_conns || 0) : 0,
          leaseMax: d.lease ? (d.lease.max_conns || 0) : 0,
          leaseMin: d.lease ? (d.lease.min_conns || 0) : 0,
        });
      }
      mergePreload(poolHistory, preloaded, MAX_HISTORY_POINTS);
      renderPoolCharts();
    }).catch(function (err) { console.warn('preload pool:', err); });
  }

  function preloadGRPCConnHistory() {
    return fetchHistory('grpcconn').then(function (entries) {
      if (entries.length === 0) return;
      const preloaded = [];
      let prev = null;
      const intervalSec = POLL_INTERVAL / 1000;
      for (let i = 0; i < entries.length; i++) {
        const d = entries[i].data;
        const ts = entries[i].ts ? new Date(entries[i].ts) : new Date();
        let acceptsSec = 0, closesSec = 0;
        if (prev) {
          const da = d.total_accepts - prev.total_accepts;
          const dc = d.total_closes - prev.total_closes;
          if (da >= 0) acceptsSec = da / intervalSec;
          if (dc >= 0) closesSec = dc / intervalSec;
        }
        preloaded.push({
          time: ts,
          active: d.active_conns || 0,
          watchStreams: d.watch_streams || 0,
          acceptsSec: acceptsSec,
          closesSec: closesSec,
        });
        prev = { total_accepts: d.total_accepts, total_closes: d.total_closes };
      }
      mergePreload(grpcConnHistory, preloaded, MAX_HISTORY_POINTS);
      renderGRPCConnChart();
    }).catch(function (err) { console.warn('preload grpcconn:', err); });
  }

  function preloadWatchHistory() {
    return fetchHistory('watch').then(function (entries) {
      if (entries.length === 0) return;
      const preloaded = [];
      let prev = null;
      const intervalSec = POLL_INTERVAL / 1000;
      for (let i = 0; i < entries.length; i++) {
        const d = entries[i].data;
        const ts = entries[i].ts ? new Date(entries[i].ts) : new Date();
        let eventsSec = 0;
        if (prev && d.events_delivered >= prev.events_delivered) {
          eventsSec = (d.events_delivered - prev.events_delivered) / intervalSec;
        }
        preloaded.push({
          time: ts,
          eventsSec: eventsSec,
          activeWatchers: d.active_watchers || 0,
        });
        prev = { events_delivered: d.events_delivered };
      }
      mergePreload(watchDeliveryHistory, preloaded, MAX_HISTORY_POINTS);
      renderWatchDeliveryChart();
    }).catch(function (err) { console.warn('preload watch:', err); });
  }

  function preloadReadPipelineHistory() {
    return fetchHistory('readpipeline').then(function (entries) {
      if (entries.length === 0) return;
      const preloaded = [];
      let prev = null;
      const intervalSec = POLL_INTERVAL / 1000;
      for (let i = 0; i < entries.length; i++) {
        const d = entries[i].data;
        const ts = entries[i].ts ? new Date(entries[i].ts) : new Date();
        let klbBatchesSec = 0, rbBatchesSec = 0, rmBatchesSec = 0;
        if (prev) {
          klbBatchesSec = Math.max(0, d.klb_batches_executed - prev.klb_batches_executed) / intervalSec;
          rbBatchesSec  = Math.max(0, d.rb_batches_executed  - prev.rb_batches_executed)  / intervalSec;
          rmBatchesSec  = Math.max(0, d.rm_batches_executed  - prev.rm_batches_executed)  / intervalSec;
        }
        preloaded.push({
          time: ts,
          klbBatchesSec: klbBatchesSec,
          rbBatchesSec: rbBatchesSec,
          rmBatchesSec: rmBatchesSec,
        });
        prev = {
          klb_batches_executed: d.klb_batches_executed,
          rb_batches_executed:  d.rb_batches_executed,
          rm_batches_executed:  d.rm_batches_executed,
        };
      }
      mergePreload(readPipelineHistory, preloaded, MAX_HISTORY_POINTS);
      renderReadPipelineChart();
    }).catch(function (err) { console.warn('preload readpipeline:', err); });
  }

  function preloadProcessHistory() {
    return fetchHistory('process').then(function (entries) {
      if (entries.length === 0) return;
      const preloaded = [];
      let prev = null;
      const intervalSec = POLL_INTERVAL / 1000;
      for (let i = 0; i < entries.length; i++) {
        const d = entries[i].data;
        const ts = d.ts ? new Date(d.ts) : (entries[i].ts ? new Date(entries[i].ts) : new Date());
        let diskReadSec = 0, diskWriteSec = 0, netRecvSec = 0, netSentSec = 0;
        if (prev) {
          diskReadSec  = Math.max(0, d.disk_read_bytes  - prev.disk_read_bytes)  / intervalSec;
          diskWriteSec = Math.max(0, d.disk_write_bytes - prev.disk_write_bytes) / intervalSec;
          netRecvSec   = Math.max(0, d.net_recv_bytes   - prev.net_recv_bytes)   / intervalSec;
          netSentSec   = Math.max(0, d.net_sent_bytes   - prev.net_sent_bytes)   / intervalSec;
        }
        if (d.num_cpu) processNumCPU = d.num_cpu;
        preloaded.push({
          time: ts,
          cpuCores:       (d.cpu_percent || 0) / 100,
          rssBytes:       d.rss_bytes || 0,
          heapAllocBytes: d.heap_alloc_bytes || 0,
          heapInUseBytes: d.heap_in_use_bytes || 0,
          heapSysBytes:   d.heap_sys_bytes || 0,
          gcEvents:       d.gc_events || [],
          diskReadSec:    diskReadSec,
          diskWriteSec:   diskWriteSec,
          netRecvSec:     netRecvSec,
          netSentSec:     netSentSec,
        });
        prev = {
          disk_read_bytes:  d.disk_read_bytes,
          disk_write_bytes: d.disk_write_bytes,
          net_recv_bytes:   d.net_recv_bytes,
          net_sent_bytes:   d.net_sent_bytes,
        };
      }
      mergePreload(processHistory, preloaded, MAX_HISTORY_POINTS);
      renderProcessCpuChart();
      renderProcessMemChart();
      renderProcessNetChart();
      renderProcessDiskChart();
    }).catch(function (err) { console.warn('preload process:', err); });
  }

  // preloadPGCacheHistory hydrates pgCacheHistory from pg_overview snapshots.
  // pg_overview entries are wrapped: entry.data = {ts, snapshot: {cache_hit_ratio, ...}}.
  function preloadPGCacheHistory() {
    return fetchHistory('pg_overview').then(function (entries) {
      if (entries.length === 0) return;
      // pgCacheHistory uses field name `ts` (not `time`), so merge manually.
      const preloaded = [];
      for (let i = 0; i < entries.length; i++) {
        const wrapper = entries[i].data;
        if (!wrapper) continue;
        const snap = wrapper.snapshot || wrapper;
        if (!snap) continue;
        const ts = wrapper.ts ? new Date(wrapper.ts) : (entries[i].ts ? new Date(entries[i].ts) : new Date());
        preloaded.push({ ts: ts, ratio: snap.cache_hit_ratio || 0 });
      }
      if (preloaded.length === 0) return;
      const cutoff = pgCacheHistory.length > 0 ? pgCacheHistory[0].ts.getTime() : Infinity;
      const prefix = [];
      for (let j = 0; j < preloaded.length; j++) {
        if (preloaded[j].ts.getTime() < cutoff) prefix.push(preloaded[j]);
      }
      if (prefix.length > 0) Array.prototype.unshift.apply(pgCacheHistory, prefix);
      while (pgCacheHistory.length > PG_CACHE_HISTORY_MAX) pgCacheHistory.shift();
      updateCacheChart();
    }).catch(function (err) { console.warn('preload pg_cache:', err); });
  }

  function preloadAllHistories() {
    // Fire all preloads in parallel; failures of any one are isolated by
    // their own .catch handlers.
    return Promise.all([
      preloadRevisionHistory(),
      preloadCmdqHistory(),
      preloadPoolHistory(),
      preloadGRPCConnHistory(),
      preloadWatchHistory(),
      preloadReadPipelineHistory(),
      preloadProcessHistory(),
      preloadPGCacheHistory(),
    ]).then(function () {
      seedHeroStats();
    });
  }

  // Seed hero stats from the last preloaded history entries so they render
  // immediately without waiting for the first live poll round-trip.
  function seedHeroStats() {
    // PG disk + keys from revision history
    if (storageHistory.length > 0) {
      const last = storageHistory[storageHistory.length - 1];
      if (last.dataSize) setText('hero-pg-disk', fmtBytes(last.dataSize));
      if (last.activeKeys) setText('hero-keys', fmtCompact(last.activeKeys));
    }
    // Dovetail disk from cache history (latest fetchMetrics will overwrite)
    // — not preloaded, skip

    // Watchers from watch history
    if (watchDeliveryHistory.length > 0) {
      const lastW = watchDeliveryHistory[watchDeliveryHistory.length - 1];
      if (lastW.activeWatchers != null) setText('hero-watchers', String(lastW.activeWatchers));
    }

    // RPS: use last two RPC history entries if available
    fetchHistory('rpc').then(function (entries) {
      if (entries.length < 2) return;
      const prev = entries[entries.length - 2];
      const curr = entries[entries.length - 1];
      let prevCount = 0, currCount = 0;
      if (prev.data && prev.data.methods) {
        for (let i = 0; i < prev.data.methods.length; i++) prevCount += (prev.data.methods[i].count || 0);
      }
      if (curr.data && curr.data.methods) {
        for (let i = 0; i < curr.data.methods.length; i++) currCount += (curr.data.methods[i].count || 0);
      }
      const elapsed = (new Date(curr.ts) - new Date(prev.ts)) / 1000;
      if (elapsed > 0 && currCount >= prevCount) {
        const rps = (currCount - prevCount) / elapsed;
        setText('hero-rps', rps < 10 ? rps.toFixed(1) : Math.round(rps).toLocaleString());
      }
      // Seed prevTotalRPCCount so next live poll can compute delta immediately
      if (currCount > 0) {
        prevTotalRPCCount = currCount;
        prevRPCTimestamp = new Date(curr.ts).getTime();
      }
    }).catch(function () {});
  }

  // ---------------------------------------------------------------------------

  // Test seam: when loaded under Node's CommonJS loader (the JS test harness),
  // export the pure helpers and skip browser bootstrap. `module` is undefined
  // in a <script> context, so this whole block is dead code in the browser and
  // the dashboard boots exactly as before.
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = {
      fmtNum: fmtNum,
      fmtCompact: fmtCompact,
      fmtBytes: fmtBytes,
      fmtMs: fmtMs,
      fmtNs: fmtNs,
      fmtPct: fmtPct,
      escapeHTML: escapeHTML,
      highlightSQL: highlightSQL,
      legendCompact: legendCompact,
      tsTooltip: tsTooltip,
      categoryTimeAxis: categoryTimeAxis,
      readPalette: readPalette,
      COLOR_TOKENS: COLOR_TOKENS,
      COLORS: COLORS,
    };
    return;
  }

  // Initialise tabs before first fetch so the correct panel is visible
  initTabs();
  initSidebarToggle();
  initKeyboardNav();
  initializeSkeletons();
  wireHeroClickThrough();
  connectChartGroups();
  const compactCountButton = document.getElementById('compact-count-now');
  if (compactCountButton) compactCountButton.addEventListener('click', async function () {
    compactCountButton.disabled = true;
    setText('rev-compact-pending-rows', 'Counting…');
    try {
      const response = await fetch('api/compaction/pending-count', { method: 'POST' });
      if (!response.ok) throw new Error('count unavailable');
      const result = await response.json();
      setText('rev-compact-pending-rows', result.available ? fmtCompact(result.count || 0) : 'Unavailable');
    } catch (_) {
      setText('rev-compact-pending-rows', 'Unavailable');
    } finally {
      compactCountButton.disabled = false;
    }
  });

  // Preload historical data from adminstore, then start live polling. Live
  // polls fire concurrently with preloads (so the page is responsive
  // immediately); the preload completions seed prev* state with the most
  // recent historical sample so deltas remain correct.
  preloadAllHistories();
  fetchMetrics();
  fetchRPCHistory();
  fetchPGHealth();

  // Poll every 5 seconds
  setInterval(fetchMetrics, POLL_INTERVAL);
  setInterval(fetchRPCHistory, POLL_INTERVAL);
  setInterval(fetchPGHealth, POLL_INTERVAL);
  setInterval(checkStaleData, 1000);

})();
