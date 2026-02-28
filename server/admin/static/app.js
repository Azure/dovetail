// Dovetail Admin Dashboard — Main application logic
// Polls /admin/api/metrics every 5s, updates DOM and ECharts instances.

(function () {
  'use strict';

  // ---------------------------------------------------------------------------
  // Configuration
  // ---------------------------------------------------------------------------

  var POLL_INTERVAL = 5000; // ms
  var HISTORY_DURATION = '1h';

  // ECharts theme colors matching style.css
  var COLORS = {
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

  // Shared ECharts base options
  var CHART_DEFAULTS = {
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

  // ---------------------------------------------------------------------------
  // Chart instances (lazy-initialized)
  // ---------------------------------------------------------------------------

  var cmdqChart = null;
  var poolChart = null;
  var keyspaceChart = null;

  // RPC per-method charts: Map<method, { line: ECharts, heat: ECharts }>
  var rpcCharts = {};

  // History arrays for time-series charts
  var cmdqHistory = [];
  var poolHistory = [];

  // Previous snapshot for delta calculations
  var prevCmdq = null;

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
    var units = ['B', 'KB', 'MB', 'GB', 'TB'];
    var i = Math.floor(Math.log(b) / Math.log(1024));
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

  function fmtDurationNs(ns) {
    if (ns == null || isNaN(ns)) return '—';
    return fmtMs(ns / 1e6);
  }

  function fmtTime(ts) {
    var d = new Date(ts);
    return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  }

  function setText(id, text) {
    var el = document.getElementById(id);
    if (el) el.textContent = text;
  }

  function shortMethod(method) {
    // "/etcdserverpb.KV/Range" -> "Range"
    var parts = method.split('/');
    return parts[parts.length - 1] || method;
  }

  // ---------------------------------------------------------------------------
  // DOM update functions
  // ---------------------------------------------------------------------------

  function updateRevision(data) {
    if (!data) return;
    setText('rev-current', fmtNum(data.revision));
    setText('rev-compacted', fmtNum(data.compacted_revision));
    setText('rev-committed', fmtNum(data.max_committed_revision));
  }

  function updateWatch(data) {
    if (!data) return;
    setText('watch-total', fmtNum(data.total_watches));
    setText('watch-exact', fmtNum(data.exact_watches));
    setText('watch-prefix', fmtNum(data.prefix_watches));
    setText('watch-range', fmtNum(data.range_watches));

    // Render per-pattern breakdown
    var container = document.getElementById('watch-patterns');
    if (!container) return;

    var patterns = data.patterns;
    if (!patterns || patterns.length === 0) {
      container.innerHTML = '';
      return;
    }

    // Group by resource type: { type -> { count, patterns: [] } }
    var groups = {};
    for (var i = 0; i < patterns.length; i++) {
      var p = patterns[i];
      var rt = p.resource_type || '(other)';
      if (!groups[rt]) groups[rt] = { count: 0, patterns: [] };
      groups[rt].count += p.count;
      groups[rt].patterns.push(p);
    }

    // Sort groups by total watcher count descending
    var groupNames = Object.keys(groups);
    groupNames.sort(function (a, b) { return groups[b].count - groups[a].count; });

    // Build grouped summary table
    var html = '<div class="watch-pattern-summary">';
    html += '<table class="data-table"><thead><tr>' +
      '<th>Resource</th><th>Watchers</th><th>Patterns</th>' +
      '</tr></thead><tbody>';

    for (var i = 0; i < groupNames.length; i++) {
      var g = groups[groupNames[i]];
      html += '<tr>' +
        '<td class="method-name">' + escapeHtml(groupNames[i]) + '</td>' +
        '<td>' + fmtNum(g.count) + '</td>' +
        '<td>' + fmtNum(g.patterns.length) + '</td>' +
        '</tr>';
    }
    html += '</tbody></table></div>';

    // Preserve open/closed state of the detail section across refreshes
    var detailEl = container.querySelector('.watch-pattern-detail');
    var wasOpen = detailEl ? detailEl.open : false;

    // Expandable detail section
    html += '<details class="watch-pattern-detail"' + (wasOpen ? ' open' : '') +
      '><summary>Show individual patterns (' + patterns.length + ')</summary>';
    html += '<div class="table-scroll"><table class="data-table"><thead><tr>' +
      '<th>Type</th><th>Key</th><th>Watchers</th>' +
      '</tr></thead><tbody>';

    // Sort patterns by count descending
    var sorted = patterns.slice().sort(function (a, b) { return b.count - a.count; });
    for (var i = 0; i < sorted.length; i++) {
      var p = sorted[i];
      html += '<tr>' +
        '<td>' + escapeHtml(p.type) + '</td>' +
        '<td class="watch-key">' + escapeHtml(p.key) + '</td>' +
        '<td>' + fmtNum(p.count) + '</td>' +
        '</tr>';
    }
    html += '</tbody></table></div></details>';

    container.innerHTML = html;
  }

  function updateRPC(data) {
    var tbody = document.getElementById('rpc-tbody');
    var badge = document.getElementById('rpc-method-count');
    if (!tbody) return;

    if (!data || !data.methods || data.methods.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="empty-state">No RPC data yet</td></tr>';
      if (badge) badge.textContent = '0 methods';
      return;
    }

    var methods = data.methods;
    if (badge) badge.textContent = methods.length + (methods.length === 1 ? ' method' : ' methods');

    var html = '';
    for (var i = 0; i < methods.length; i++) {
      var m = methods[i];
      var errorClass = m.errors > 0 ? ' class="error"' : '';
      html += '<tr>' +
        '<td class="method-name">' + escapeHtml(shortMethod(m.method)) + '</td>' +
        '<td>' + fmtNum(m.count) + '</td>' +
        '<td' + errorClass + '>' + fmtNum(m.errors) + '</td>' +
        '<td>' + fmtMs(m.p50_ms) + '</td>' +
        '<td>' + fmtMs(m.p95_ms) + '</td>' +
        '<td>' + fmtMs(m.p99_ms) + '</td>' +
        '<td>' + fmtMs(m.avg_ms) + '</td>' +
        '</tr>';
    }
    tbody.innerHTML = html;
  }

  function updateCommandQueue(data) {
    if (!data) return;

    var now = new Date();
    var intervalSec = POLL_INTERVAL / 1000;

    if (prevCmdq) {
      var deltaBatches = data.batches_executed - prevCmdq.batches_executed;
      var deltaCommands = data.commands_processed - prevCmdq.commands_processed;
      var deltaExecNs = data.total_exec_time_ns - prevCmdq.total_exec_time_ns;
      var deltaOverlaps = data.key_overlap_waits - prevCmdq.key_overlap_waits;

      deltaBatches = Math.max(0, deltaBatches);
      deltaCommands = Math.max(0, deltaCommands);
      deltaExecNs = Math.max(0, deltaExecNs);
      deltaOverlaps = Math.max(0, deltaOverlaps);

      // Derived metrics
      var writesSec = deltaCommands / intervalSec;
      var avgBatch = deltaBatches > 0 ? (deltaCommands / deltaBatches) : 0;
      var avgLatencyMs = deltaBatches > 0 ? (deltaExecNs / deltaBatches / 1e6) : 0;

      // Update stat cards
      setText('cmdq-writes-sec', writesSec < 0.1 ? '0' : writesSec.toFixed(1));
      setText('cmdq-avg-batch', avgBatch < 0.1 ? '—' : avgBatch.toFixed(1));
      setText('cmdq-avg-latency', deltaBatches > 0 ? fmtMs(avgLatencyMs) : '—');
      setText('cmdq-contention', fmtNum(deltaOverlaps));

      cmdqHistory.push({
        time: now,
        writesSec: writesSec,
        avgLatencyMs: avgLatencyMs,
      });
      // Keep last 60 data points (5 minutes at 5s intervals)
      if (cmdqHistory.length > 60) cmdqHistory.shift();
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
  }

  function updatePool(data) {
    if (!data) return;
    setText('pool-write-total', fmtNum(data.write.total_conns));
    setText('pool-write-acquired', fmtNum(data.write.acquired_conns));
    setText('pool-read-total', fmtNum(data.read.total_conns));
    setText('pool-read-acquired', fmtNum(data.read.acquired_conns));

    // Track pool history
    poolHistory.push({
      time: new Date(),
      writeTotal: data.write.total_conns,
      writeBusy: data.write.acquired_conns,
      readTotal: data.read.total_conns,
      readBusy: data.read.acquired_conns,
    });
    if (poolHistory.length > 60) poolHistory.shift();

    renderPoolChart();
  }

  function updateCache(data) {
    if (!data) return;
    var badge = document.getElementById('cache-status');
    if (badge) {
      badge.textContent = data.enabled ? 'Enabled' : 'Disabled';
      badge.style.color = data.enabled ? COLORS.success : COLORS.textMuted;
    }
    setText('cache-keys', fmtNum(data.keys));
    setText('cache-data-size', fmtBytes(data.data_size));
    setText('cache-reads', fmtNum(data.reads));
    setText('cache-writes', fmtNum(data.writes));
  }

  function updateKeySpace(data) {
    if (!data) return;
    var badge = document.getElementById('keyspace-total');
    if (badge) badge.textContent = fmtNum(data.total_keys) + ' keys';

    var barsContainer = document.getElementById('keyspace-bars');
    if (!barsContainer || !data.resource_types) return;

    var types = data.resource_types;
    if (types.length === 0) {
      barsContainer.innerHTML = '<div class="empty-state">No key space data yet</div>';
      return;
    }

    // Render horizontal bar chart for top resource types
    var maxCount = types[0].count;
    var html = '';
    var limit = Math.min(types.length, 12);
    for (var i = 0; i < limit; i++) {
      var t = types[i];
      var pct = maxCount > 0 ? (t.count / maxCount * 100) : 0;
      html += '<div class="resource-bar">' +
        '<span class="resource-bar-label">' + escapeHtml(t.resource_type) + '</span>' +
        '<div style="flex:1;background:' + COLORS.border + ';border-radius:3px;height:6px">' +
        '<div class="resource-bar-fill" style="width:' + pct.toFixed(1) + '%"></div>' +
        '</div>' +
        '<span class="resource-bar-count">' + fmtNum(t.count) + '</span>' +
        '</div>';
    }
    barsContainer.innerHTML = html;

    // Render treemap chart
    renderKeySpaceChart(types);
  }

  function updatePartitions(data) {
    if (!data) return;
    var badge = document.getElementById('partition-count');
    var bar = document.getElementById('partition-bar');
    var tbody = document.getElementById('partition-tbody');

    var parts = data.partitions || [];
    if (badge) badge.textContent = parts.length;

    // Render partition bar visualization
    if (bar) {
      if (parts.length === 0) {
        bar.innerHTML = '';
      } else {
        var html = '';
        for (var i = 0; i < parts.length; i++) {
          var p = parts[i];
          var cls = i === parts.length - 1 ? 'partition-segment active' : 'partition-segment';
          html += '<div class="' + cls + '" title="' + escapeHtml(p.name) +
            ' (' + fmtNum(p.min_revision) + ' – ' + fmtNum(p.max_revision) + ')"></div>';
        }
        bar.innerHTML = html;
      }
    }

    // Render partition table with row counts
    if (tbody) {
      if (parts.length === 0) {
        tbody.innerHTML = '<tr><td colspan="5" class="empty-state">No partition data</td></tr>';
      } else {
        var html = '';
        for (var i = 0; i < parts.length; i++) {
          var p = parts[i];
          var size = p.max_revision - p.min_revision;
          var isActive = i === parts.length - 1;
          var rowCountText;
          var rowCountClass = '';
          if (p.row_count == null || p.row_count < 0) {
            rowCountText = '—';
            rowCountClass = ' class="text-muted"';
          } else if (p.row_count === 0) {
            rowCountText = '0';
            rowCountClass = ' class="text-muted"';
          } else {
            rowCountText = '~' + fmtCompact(p.row_count);
            rowCountClass = isActive ? ' class="text-active"' : '';
          }
          html += '<tr>' +
            '<td>' + escapeHtml(p.name) + '</td>' +
            '<td>' + fmtNum(p.min_revision) + '</td>' +
            '<td>' + fmtNum(p.max_revision) + '</td>' +
            '<td>' + fmtNum(size) + '</td>' +
            '<td' + rowCountClass + '>' + rowCountText + '</td>' +
            '</tr>';
        }
        tbody.innerHTML = html;
      }
    }
  }

  // ---------------------------------------------------------------------------
  // ECharts rendering
  // ---------------------------------------------------------------------------

  function initChart(containerId) {
    var el = document.getElementById(containerId);
    if (!el) return null;
    return echarts.init(el, null, { renderer: 'canvas' });
  }

  function renderCmdqChart() {
    if (cmdqHistory.length < 2) return;
    if (!cmdqChart) {
      cmdqChart = initChart('cmdq-chart');
      if (!cmdqChart) return;
    }

    var times = [];
    var writesSec = [];
    var avgLatency = [];
    for (var i = 0; i < cmdqHistory.length; i++) {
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
          var html = '<b>' + params[0].axisValue + '</b>';
          for (var i = 0; i < params.length; i++) {
            var v = params[i].seriesName === 'Avg Latency'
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

  function renderPoolChart() {
    if (poolHistory.length < 2) return;
    if (!poolChart) {
      poolChart = initChart('pool-chart');
      if (!poolChart) return;
    }

    var times = [];
    var writeBusy = [];
    var readBusy = [];
    var writeTotal = [];
    var readTotal = [];

    for (var i = 0; i < poolHistory.length; i++) {
      times.push(fmtTime(poolHistory[i].time));
      writeBusy.push(poolHistory[i].writeBusy);
      readBusy.push(poolHistory[i].readBusy);
      writeTotal.push(poolHistory[i].writeTotal);
      readTotal.push(poolHistory[i].readTotal);
    }

    poolChart.setOption({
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
      yAxis: {
        type: 'value',
        splitLine: { lineStyle: { color: COLORS.border, opacity: 0.3 } },
        axisLabel: { color: COLORS.textMuted, fontSize: 10 },
      },
      series: [
        {
          name: 'Write Busy',
          type: 'line',
          data: writeBusy,
          lineStyle: { color: COLORS.warning, width: 2 },
          itemStyle: { color: COLORS.warning },
          symbol: 'none',
          areaStyle: { color: COLORS.warning, opacity: 0.08 },
        },
        {
          name: 'Read Busy',
          type: 'line',
          data: readBusy,
          lineStyle: { color: COLORS.primary, width: 2 },
          itemStyle: { color: COLORS.primary },
          symbol: 'none',
          areaStyle: { color: COLORS.primary, opacity: 0.08 },
        },
        {
          name: 'Write Total',
          type: 'line',
          data: writeTotal,
          lineStyle: { color: COLORS.warning, width: 1, type: 'dashed' },
          itemStyle: { color: COLORS.warning },
          symbol: 'none',
        },
        {
          name: 'Read Total',
          type: 'line',
          data: readTotal,
          lineStyle: { color: COLORS.primary, width: 1, type: 'dashed' },
          itemStyle: { color: COLORS.primary },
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
    var treeData = [];
    var palette = [COLORS.primary, COLORS.primaryDim, COLORS.success, COLORS.warning, '#8b5cf6', '#ec4899', '#06b6d4', '#84cc16', '#f97316', '#6366f1', '#14b8a6', '#e879f9'];
    for (var i = 0; i < types.length; i++) {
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
          return '<b>' + escapeHtml(info.name) + '</b><br/>' + fmtNum(info.value) + ' keys';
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

  // ---------------------------------------------------------------------------
  // RPC per-method latency charts + heatmaps
  // ---------------------------------------------------------------------------

  var MAX_RPC_METHODS = 8; // Limit charts to top N methods by request count

  // Bucket labels for heatmap Y-axis (matching HistogramBucketsMs from Go)
  var HEATMAP_BUCKET_LABELS = ['0-1ms', '1-5ms', '5-10ms', '10-50ms', '50-100ms', '100-500ms', '500ms-1s', '1s+'];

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
    var methodData = {}; // method -> { times: [], p50: [], p95: [], p99: [], histograms: [] }
    var latestCounts = {}; // method -> latest count (for sorting)

    for (var i = 0; i < entries.length; i++) {
      var entry = entries[i];
      var data = entry.data;
      if (!data || !data.methods) continue;

      var ts = entry.ts || data.ts;

      for (var j = 0; j < data.methods.length; j++) {
        var m = data.methods[j];
        var name = m.method;

        if (!methodData[name]) {
          methodData[name] = { times: [], p50: [], p95: [], p99: [], histograms: [] };
        }

        var md = methodData[name];
        md.times.push(ts);
        md.p50.push(m.p50_ms);
        md.p95.push(m.p95_ms);
        md.p99.push(m.p99_ms);
        md.histograms.push(m.histogram || []);
        latestCounts[name] = m.count || 0;
      }
    }

    // Sort methods by latest count (descending), take top N
    var methodNames = Object.keys(methodData);
    methodNames.sort(function (a, b) { return (latestCounts[b] || 0) - (latestCounts[a] || 0); });
    methodNames = methodNames.slice(0, MAX_RPC_METHODS);

    var container = document.getElementById('rpc-charts');
    if (!container) return;

    // Hide the card entirely if no data
    var card = document.getElementById('rpc-charts-card');
    if (card) card.style.display = methodNames.length > 0 ? '' : 'none';

    // Ensure DOM containers exist for each method
    ensureRPCContainers(container, methodNames);

    // Render each method's charts
    for (var k = 0; k < methodNames.length; k++) {
      var method = methodNames[k];
      var md = methodData[method];
      renderMethodLineChart(method, md);
      renderMethodHeatChart(method, md);
    }
  }

  function ensureRPCContainers(parent, methodNames) {
    // Build a set of desired method IDs
    var desiredIds = {};
    for (var i = 0; i < methodNames.length; i++) {
      desiredIds[methodDomId(methodNames[i])] = true;
    }

    // Remove containers for methods no longer in top N
    var existing = parent.querySelectorAll('.rpc-method-section');
    for (var i = 0; i < existing.length; i++) {
      var secId = existing[i].getAttribute('data-method-id');
      if (!desiredIds[secId]) {
        // Dispose charts before removing DOM
        disposeMethodCharts(secId);
        parent.removeChild(existing[i]);
      }
    }

    // Create containers for new methods (in order)
    for (var i = 0; i < methodNames.length; i++) {
      var id = methodDomId(methodNames[i]);
      if (!document.getElementById('rpc-section-' + id)) {
        var section = document.createElement('div');
        section.className = 'rpc-method-section';
        section.id = 'rpc-section-' + id;
        section.setAttribute('data-method-id', id);

        var label = document.createElement('div');
        label.className = 'rpc-method-name';
        label.textContent = shortMethod(methodNames[i]);
        section.appendChild(label);

        var pair = document.createElement('div');
        pair.className = 'rpc-chart-pair';

        var lineDiv = document.createElement('div');
        lineDiv.className = 'rpc-line-chart';
        lineDiv.id = 'rpc-line-' + id;
        pair.appendChild(lineDiv);

        var heatDiv = document.createElement('div');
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
      if (rpcCharts[id].line) rpcCharts[id].line.dispose();
      if (rpcCharts[id].heat) rpcCharts[id].heat.dispose();
      delete rpcCharts[id];
    }
  }

  function getOrCreateRPCChart(method, type) {
    var id = methodDomId(method);
    if (!rpcCharts[id]) rpcCharts[id] = {};

    if (!rpcCharts[id][type]) {
      var elId = type === 'line' ? 'rpc-line-' + id : 'rpc-heat-' + id;
      var el = document.getElementById(elId);
      if (!el) return null;
      rpcCharts[id][type] = echarts.init(el, null, { renderer: 'canvas' });
    }
    return rpcCharts[id][type];
  }

  function renderMethodLineChart(method, md) {
    var chart = getOrCreateRPCChart(method, 'line');
    if (!chart) return;

    var times = [];
    for (var i = 0; i < md.times.length; i++) {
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
          var html = '<b>' + params[0].axisValue + '</b>';
          for (var i = 0; i < params.length; i++) {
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
    var chart = getOrCreateRPCChart(method, 'heat');
    if (!chart) return;

    // Build time labels for X-axis
    var times = [];
    for (var i = 0; i < md.times.length; i++) {
      times.push(fmtTime(md.times[i]));
    }

    // Build heatmap data: [xIndex, yIndex, value]
    var heatData = [];
    var maxVal = 0;

    for (var xi = 0; xi < md.histograms.length; xi++) {
      var hist = md.histograms[xi];
      if (!hist || hist.length === 0) continue;
      for (var yi = 0; yi < hist.length && yi < HEATMAP_BUCKET_LABELS.length; yi++) {
        var val = hist[yi] || 0;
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

  var escapeEl = document.createElement('div');
  function escapeHtml(str) {
    escapeEl.textContent = str;
    return escapeEl.innerHTML;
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
        updateRevision(data.revision);
        updateWatch(data.watch);
        updateRPC(data.rpc);
        updateCommandQueue(data.cmdq);
        updatePool(data.pool);
        updateCache(data.cache);
        updateKeySpace(data.keyspace);
        updatePartitions(data.partition);
      })
      .catch(function (err) {
        console.warn('Failed to fetch metrics:', err);
      });
  }

  // ---------------------------------------------------------------------------
  // Window resize handling for ECharts
  // ---------------------------------------------------------------------------

  var resizeTimer = null;
  window.addEventListener('resize', function () {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(function () {
      if (cmdqChart) cmdqChart.resize();
      if (poolChart) poolChart.resize();
      if (keyspaceChart) keyspaceChart.resize();
      // Resize all RPC per-method charts
      var ids = Object.keys(rpcCharts);
      for (var i = 0; i < ids.length; i++) {
        var pair = rpcCharts[ids[i]];
        if (pair.line) pair.line.resize();
        if (pair.heat) pair.heat.resize();
      }
    }, 150);
  });

  // ---------------------------------------------------------------------------
  // Bootstrap
  // ---------------------------------------------------------------------------

  // Initial fetch
  fetchMetrics();
  fetchRPCHistory();

  // Poll every 5 seconds
  setInterval(fetchMetrics, POLL_INTERVAL);
  setInterval(fetchRPCHistory, POLL_INTERVAL);

})();
