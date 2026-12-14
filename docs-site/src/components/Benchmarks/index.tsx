// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import React, {useState, type ReactNode} from 'react';
import styles from './styles.module.css';

// Shapes of the dataset written by scripts/perf/publish.py.
export interface BenchRow {
  metric: string;
  concurrency: number;
  reps: number;
  throughput: number | null;
  throughput_spread: number | null;
  p50_ms: number | null;
  p90_ms: number | null;
  p99_ms: number | null;
  errors: number;
  server_cpu_pct: number | null;
  dovetail_cores: number | null;
  client_cpu_pct: number | null;
  client_bound: boolean;
  sync_standby: boolean | null;
  /** Medians of sample-resources.sh columns; absent in older datasets. */
  resources?: Partial<Record<ResourceCol, number | null>>;
}

type ResourceCol =
  | 'dovetail_mib'
  | 'pg_cores'
  | 'pg_mib'
  | 'host_mem_mib'
  | 'disk_r_iops'
  | 'disk_w_iops'
  | 'disk_r_mbps'
  | 'disk_w_mbps'
  | 'disk_flush_ps'
  | 'disk_util_pct';

export interface BenchSize {
  label: string;
  vm_size: string | null;
  cores: number | null;
  manifest: any;
  commands: Record<string, {host: string; command: string}[]>;
  workloads: Record<string, BenchRow[]>;
}

export interface BenchData {
  generated_utc: string;
  client_cpu_limit_pct: number;
  sizes: BenchSize[];
}

interface Selection {
  data: BenchData;
  /** Workloads to show, e.g. a concurrency ladder: ['cas-c256', 'cas-c1024']. */
  workloads: string[];
  /**
   * The result metric, e.g. "txn" or "get_linearizable". With labels it may
   * be omitted when each workload has a single result row.
   */
  metric?: string;
  /**
   * One series per workload with these names, e.g. to compare key-set sizes
   * at one concurrency. Without it, one series per concurrency level.
   */
  labels?: Record<string, string>;
}

// Categorical slots 1-5, in fixed order; see styles.module.css.
const SERIES = 5;

interface Series {
  key: string;
  /** Legend and table text. */
  name: string;
  /** Direct label at the end of the line. */
  short: string;
  rows: (BenchRow | null)[];
  /** The plotted value of a row; throughput unless a chart line says otherwise. */
  get: (r: BenchRow) => number | null;
}

const MIB_PER_GIB = 1024;
const resource = (col: ResourceCol, scale = 1) => (r: BenchRow) => {
  const v = r.resources?.[col];
  return v == null ? null : v / scale;
};

/** Values a chart line can plot. */
const VALUES = {
  throughput: (r: BenchRow) => r.throughput,
  p50_ms: (r: BenchRow) => r.p50_ms,
  p99_ms: (r: BenchRow) => r.p99_ms,
  server_cpu_pct: (r: BenchRow) => r.server_cpu_pct,
  dovetail_cores: (r: BenchRow) => r.dovetail_cores,
  pg_cores: resource('pg_cores'),
  dovetail_gib: resource('dovetail_mib', MIB_PER_GIB),
  pg_gib: resource('pg_mib', MIB_PER_GIB),
  host_mem_gib: resource('host_mem_mib', MIB_PER_GIB),
  disk_w_iops: resource('disk_w_iops'),
  disk_w_mbps: resource('disk_w_mbps'),
  disk_r_iops: resource('disk_r_iops'),
  disk_util_pct: resource('disk_util_pct'),
} satisfies Record<string, (r: BenchRow) => number | null>;

export type BenchValue = keyof typeof VALUES;

/** One line of a chart: a value of one workload's result across sizes. */
export interface BenchLine {
  workload: string;
  /** Needed only when the workload has several result rows. */
  metric?: string;
  value: BenchValue;
  name: string;
  short?: string;
}

const rowOf = (s: BenchSize, wl: string, metric?: string) =>
  (s.workloads[wl] ?? []).find((r) => !metric || r.metric === metric) ?? null;

const fmt = (v: number | null | undefined, digits = 0): string =>
  v == null ? '–' : v.toLocaleString('en-US', {maximumFractionDigits: digits, minimumFractionDigits: digits});

function rowsFor({data, workloads, metric, labels}: Selection): Series[] {
  if (labels) {
    // In the order given, one per workload.
    return workloads.map((wl) => ({
      key: wl,
      name: labels[wl] ?? wl,
      short: labels[wl] ?? wl,
      rows: data.sizes.map((s) => rowOf(s, wl, metric)),
      get: VALUES.throughput,
    }));
  }
  const byConc = new Map<number, (BenchRow | null)[]>();
  data.sizes.forEach((size, i) => {
    for (const wl of workloads) {
      for (const row of size.workloads[wl] ?? []) {
        if (row.metric !== metric) continue;
        if (!byConc.has(row.concurrency)) byConc.set(row.concurrency, data.sizes.map(() => null));
        byConc.get(row.concurrency)![i] = row;
      }
    }
  });
  return [...byConc.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([c, rows]) => ({
      key: String(c),
      name: `concurrency ${c.toLocaleString('en-US')}`,
      short: `c=${compact(c)}`,
      rows,
      get: VALUES.throughput,
    }));
}

const sizeName = (s: BenchSize) => `${s.cores ?? '?'} vCPU`;

interface ChartProps extends Partial<Selection> {
  data: BenchData;
  title: string;
  /** Explicit lines, instead of throughput per workload or concurrency. */
  lines?: BenchLine[];
  /** Axis unit. */
  unit?: string;
  /** Fixed top of the axis, e.g. 100 for a percentage. */
  max?: number;
  /** Decimals in the tooltip. */
  digits?: number;
}

/**
 * A value against server size: by default throughput, one line per
 * concurrency level (or per labelled workload); with `lines`, any measured
 * value.
 */
export function BenchChart(props: ChartProps): ReactNode {
  const {data, title, lines, unit = 'ops/s', max, digits = 0} = props;
  const series: Series[] = (
    lines
      ? lines.map((ln) => ({
          key: `${ln.workload}/${ln.metric ?? ''}/${ln.value}`,
          name: ln.name,
          short: ln.short ?? ln.name,
          rows: data.sizes.map((s) => rowOf(s, ln.workload, ln.metric)),
          get: VALUES[ln.value],
        }))
      : rowsFor({data, workloads: props.workloads ?? [], metric: props.metric, labels: props.labels})
  ).slice(0, SERIES);
  const isOps = !lines;
  const [hover, setHover] = useState<number | null>(null);
  if (series.length === 0 || data.sizes.length === 0) {
    return <p className={styles.empty}>No results for {title}.</p>;
  }

  // The right margin fits the longest direct label (about 7px a character).
  const W = 640, H = 310, L = 64, T = 30, B = 40;
  const R = Math.max(96, 16 + 7 * Math.max(...series.map((sr) => sr.short.length)));
  const n = data.sizes.length;
  const x = (i: number) => L + (n === 1 ? (W - L - R) / 2 : (i * (W - L - R)) / (n - 1));
  const val = (sr: Series, r: BenchRow | null) => (r ? sr.get(r) : null);
  const maxY = max ?? Math.max(1e-9, ...series.flatMap((sr) => sr.rows.map((r) => val(sr, r) ?? 0)));
  const step = niceStep(maxY / 4);
  const top = max ?? Math.ceil(maxY / step) * step;
  const y = (v: number) => T + (H - T - B) * (1 - v / top);
  const ticks = Array.from({length: Math.floor(top / step + 1e-9) + 1}, (_, k) => k * step);
  const labelY = spreadLabels(
    series.map((sr) => {
      const last = [...sr.rows].reverse().find((r) => val(sr, r) != null);
      return last ? y(val(sr, last)!) : null;
    }),
    15,
    T,
    H - B,
  );

  return (
    <figure className={styles.figure}>
      <figcaption className={styles.caption}>{title}</figcaption>
      <div className={styles.legend}>
        {series.map((sr, k) => (
          <span key={sr.key} className={styles.legendItem}>
            <span className={styles.swatch} data-series={k + 1} /> {sr.name}
          </span>
        ))}
      </div>
      <div className={styles.plot}>
        <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`${title}: ${unit} by server size`}>
          {ticks.map((t) => (
            <g key={t}>
              <line className={styles.grid} x1={L} x2={W - R} y1={y(t)} y2={y(t)} />
              <text className={styles.axis} x={L - 8} y={y(t)} textAnchor="end" dominantBaseline="middle">
                {compact(t)}
              </text>
            </g>
          ))}
          {data.sizes.map((s, i) => (
            <text key={s.label} className={styles.axis} x={x(i)} y={H - B + 18} textAnchor="middle">
              {sizeName(s)}
            </text>
          ))}
          <text className={styles.axis} x={L - 8} y={T - 18} textAnchor="end">{unit}</text>
          {hover != null && <line className={styles.crosshair} x1={x(hover)} x2={x(hover)} y1={T} y2={H - B} />}
          {series.map((sr, k) => {
            const {key, short, rows} = sr;
            const ly = labelY[k];
            const pts = rows.map((r, i) => {
              const v = val(sr, r);
              return v == null ? null : ([x(i), y(v)] as const);
            });
            const path = pts.reduce((d, p, i) => (p ? `${d}${d && pts[i - 1] ? 'L' : 'M'}${p[0]},${p[1]}` : d), '');
            const last = [...pts].reverse().find(Boolean);
            return (
              <g key={key} data-series={k + 1} className={styles.series}>
                <path d={path} />
                {pts.map((p, i) => p && <circle key={i} cx={p[0]} cy={p[1]} r={hover === i ? 5 : 4} />)}
                {last && (
                  <text className={styles.label} x={last[0] + 8} y={ly ?? last[1]} dominantBaseline="middle">
                    {short}
                  </text>
                )}
              </g>
            );
          })}
          {data.sizes.map((s, i) => (
            <rect
              key={s.label}
              className={styles.hit}
              x={x(i) - (W - L - R) / Math.max(n - 1, 1) / 2}
              width={(W - L - R) / Math.max(n - 1, 1)}
              y={T}
              height={H - T - B}
              onMouseEnter={() => setHover(i)}
              onMouseLeave={() => setHover(null)}
            />
          ))}
        </svg>
        {hover != null && (
          <div
            className={styles.tooltip}
            // Beside the crosshair, on the side with more room, so it never
            // covers the points it describes.
            style={{
              left: `${(x(hover) / W) * 100}%`,
              transform: hover < n / 2 ? 'translateX(12px)' : 'translateX(calc(-100% - 12px))',
            }}
            role="status">
            <strong>
              {sizeName(data.sizes[hover])}
              {data.sizes[hover].vm_size && ` · ${data.sizes[hover].vm_size}`}
            </strong>
            {series.map((sr, k) => {
              const r = sr.rows[hover];
              return (
                <div key={sr.key}>
                  <span className={styles.swatch} data-series={k + 1} /> {sr.short}: {fmt(val(sr, r), digits)} {unit}
                  {isOps && (
                    <>
                      , p99 {fmt(r?.p99_ms, 2)} ms
                    </>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </div>
    </figure>
  );
}

/** Every measured value behind a chart, with the validity checks. */
export function BenchTable(props: Selection): ReactNode {
  const {data} = props;
  const series = rowsFor(props);
  return (
    <div className={styles.tableWrap}>
      <table>
        <thead>
          <tr>
            <th>Server</th>
            {props.labels && <th>Run</th>}
            <th>Concurrency</th>
            <th>ops/s</th>
            <th>p50 ms</th>
            <th>p99 ms</th>
            <th>Spread</th>
            <th>Server CPU</th>
            <th>Busiest client CPU</th>
            <th>Notes</th>
          </tr>
        </thead>
        <tbody>
          {data.sizes.flatMap((s, i) =>
            series.map(({key, name, rows}) => {
              const r = rows[i];
              if (!r) return null;
              const notes = [
                r.client_bound && `client CPU over ${data.client_cpu_limit_pct}%`,
                r.sync_standby === false && 'standby not in sync',
                r.errors > 0 && `${r.errors} errors`,
              ].filter(Boolean);
              return (
                <tr key={`${s.label}-${key}`}>
                  <td>
                    {sizeName(s)} <span className={styles.muted}>{s.vm_size}</span>
                  </td>
                  {props.labels && <td>{name}</td>}
                  <td>{r.concurrency.toLocaleString('en-US')}</td>
                  <td>{fmt(r.throughput, r.throughput != null && r.throughput < 10 ? 2 : 0)}</td>
                  <td>{fmt(r.p50_ms, 2)}</td>
                  <td>{fmt(r.p99_ms, 2)}</td>
                  <td>{r.throughput_spread == null ? '–' : `${fmt(r.throughput_spread * 100, 1)}%`}</td>
                  <td>{r.server_cpu_pct == null ? '–' : `${fmt(r.server_cpu_pct)}%`}</td>
                  <td>{r.client_cpu_pct == null ? '–' : `${fmt(r.client_cpu_pct)}%`}</td>
                  <td>{notes.join('; ') || '–'}</td>
                </tr>
              );
            }),
          )}
        </tbody>
      </table>
    </div>
  );
}

/**
 * Peak throughput of each size across a set of workloads (a concurrency
 * ladder), with the latency at that peak.
 */
export function BenchSummary({
  data,
  rows,
}: {
  data: BenchData;
  rows: {name: string; workloads: string[]; metric: string}[];
}): ReactNode {
  const peak = (s: BenchSize, sel: {workloads: string[]; metric: string}) =>
    sel.workloads
      .flatMap((wl) => s.workloads[wl] ?? [])
      .filter((r) => r.metric === sel.metric && r.throughput != null)
      .reduce<BenchRow | null>((best, r) => (best && best.throughput! >= r.throughput! ? best : r), null);
  return (
    <div className={styles.tableWrap}>
      <table>
        <thead>
          <tr>
            <th />
            {data.sizes.map((s) => (
              <th key={s.label}>
                {sizeName(s)} <span className={styles.muted}>{s.vm_size}</span>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((sel) => (
            <tr key={sel.name}>
              <th scope="row">{sel.name}</th>
              {data.sizes.map((s) => {
                const r = peak(s, sel);
                return (
                  <td key={s.label}>
                    {r ? (
                      <>
                        <strong>{fmt(r.throughput)}</strong> ops/s
                        <br />
                        <span className={styles.muted}>
                          p99 {fmt(r.p99_ms, 2)} ms at c={r.concurrency.toLocaleString('en-US')}
                        </span>
                      </>
                    ) : (
                      '–'
                    )}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/**
 * Resource use on the server VM during measurements: CPU and memory of
 * Dovetail and PostgreSQL, and the PGDATA disk.
 */
export function BenchResources(props: Selection): ReactNode {
  const {data} = props;
  const series = rowsFor(props);
  const res = (r: BenchRow, col: ResourceCol) => r.resources?.[col] ?? null;
  const gib = (v: number | null) => (v == null ? null : v / 1024);
  return (
    <div className={styles.tableWrap}>
      <table>
        <thead>
          <tr>
            <th>Server</th>
            <th>Workload</th>
            <th>ops/s</th>
            <th>Dovetail CPU (cores)</th>
            <th>PostgreSQL CPU (cores)</th>
            <th>Dovetail container memory (GiB)</th>
            <th>PostgreSQL private memory (GiB)</th>
            <th>Host memory used (GiB)</th>
            <th>Disk writes/s</th>
            <th>Disk write MB/s</th>
            <th>Disk reads/s</th>
            <th>Disk busy</th>
          </tr>
        </thead>
        <tbody>
          {data.sizes.flatMap((s, i) =>
            series.map(({key, name, rows}) => {
              const r = rows[i];
              if (!r) return null;
              const util = res(r, 'disk_util_pct');
              return (
                <tr key={`${s.label}-${key}`}>
                  <td>
                    {sizeName(s)} <span className={styles.muted}>{s.vm_size}</span>
                  </td>
                  <td>{name}</td>
                  <td>{fmt(r.throughput)}</td>
                  <td>{fmt(r.dovetail_cores, 1)}</td>
                  <td>{fmt(res(r, 'pg_cores'), 1)}</td>
                  <td>{fmt(gib(res(r, 'dovetail_mib')), 1)}</td>
                  <td>{fmt(gib(res(r, 'pg_mib')), 1)}</td>
                  <td>{fmt(gib(res(r, 'host_mem_mib')), 1)}</td>
                  <td>{fmt(res(r, 'disk_w_iops'))}</td>
                  <td>{fmt(res(r, 'disk_w_mbps'), 1)}</td>
                  <td>{fmt(res(r, 'disk_r_iops'))}</td>
                  <td>{util == null ? '–' : `${fmt(util)}%`}</td>
                </tr>
              );
            }),
          )}
        </tbody>
      </table>
    </div>
  );
}

/** The environment of each server size, as read from the hosts. */
export function BenchEnvironment({data}: {data: BenchData}): ReactNode {
  const host = (s: BenchSize, role: string) => s.manifest?.hosts?.[role] ?? {};
  const benches = (s: BenchSize) =>
    Object.entries(s.manifest?.hosts ?? {}).filter(([k]) => k.startsWith('bench')).map(([, v]) => v as any);
  const rows: [string, (s: BenchSize) => ReactNode][] = [
    ['Server VM (Dovetail + PostgreSQL)', (s) => host(s, 'app').azure?.vmSize ?? '–'],
    ['Server vCPU / memory', (s) => `${host(s, 'app').cores} / ${host(s, 'app').memory_gib} GiB`],
    ['Server CPU', (s) => host(s, 'app').cpu],
    ['Standby VM', (s) => host(s, 'standby').azure?.vmSize ?? '–'],
    ['Bench VMs', (s) => `${benches(s).length} × ${benches(s)[0]?.azure?.vmSize ?? '–'}`],
    ['Default gRPC clients per bench VM', (s) => s.manifest?.bench?.grpc_clients_per_host],
    ['Region', (s) => host(s, 'app').azure?.location ?? '–'],
    ['Zone: primary and bench VMs / standby', (s) => `${host(s, 'app').azure?.zone ?? '–'} / ${host(s, 'standby').azure?.zone ?? '–'}`],
    ['OS / kernel', (s) => `${host(s, 'app').os} / ${host(s, 'app').kernel}`],
    ['PGDATA filesystem', (s) => <code>{host(s, 'app').pgdata?.mount}</code>],
    ['PGDATA devices', (s) => <pre className={styles.pre}>{host(s, 'app').pgdata?.devices}</pre>],
    ['PostgreSQL', (s) => host(s, 'app').postgres?.version?.split(' on ')[0]],
    ['PostgreSQL connection', (s) => s.manifest?.postgres_connection],
    ['Synchronous standbys', (s) => (s.manifest?.standbys ?? []).map((x: any) => `${x.application_name} (${x.sync_state})`).join(', ')],
    ['Dovetail commit', (s) => <code>{s.manifest?.dovetail?.commit}</code>],
    ['Timed step / reps', (s) => `${s.manifest?.step} / ${s.manifest?.reps}`],
  ];
  return (
    <div className={styles.tableWrap}>
      <table>
        <thead>
          <tr>
            <th />
            {data.sizes.map((s) => (
              <th key={s.label}>{sizeName(s)}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map(([name, get]) => (
            <tr key={name}>
              <th scope="row">{name}</th>
              {data.sizes.map((s) => (
                <td key={s.label}>{get(s)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** PostgreSQL's non-default settings, one column per server size. */
export function BenchPostgresSettings({data}: {data: BenchData}): ReactNode {
  const settings = data.sizes.map((s) => s.manifest?.hosts?.app?.postgres?.settings ?? {});
  const names = [...new Set(settings.flatMap((s) => Object.keys(s)))].sort();
  return (
    <div className={styles.tableWrap}>
      <table>
        <thead>
          <tr>
            <th>Setting</th>
            {data.sizes.map((s) => (
              <th key={s.label}>{sizeName(s)}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {names.map((name) => (
            <tr key={name}>
              <td>
                <code>{name}</code>
              </td>
              {settings.map((s, i) => (
                <td key={i}>{s[name] ?? '–'}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** The exact etcdbench command lines a workload ran (first rep, smallest size). */
export function BenchCommands({data, workload}: {data: BenchData; workload: string}): ReactNode {
  const cmds = data.sizes.find((s) => s.commands?.[workload])?.commands[workload] ?? [];
  const flags = data.sizes[0]?.manifest?.dovetail?.flags;
  return (
    <pre className={styles.pre}>
      {flags && `# dovetail ${flags}\n`}
      {cmds.map((c) => `# ${c.host}\n${c.command}`).join('\n')}
    </pre>
  );
}

/**
 * Direct-label positions: each series' last point, moved apart so labels are
 * at least `gap` apart, keeping their order, and kept within [lo, hi].
 */
function spreadLabels(ys: (number | null)[], gap: number, lo: number, hi: number): (number | null)[] {
  const order = ys.map((y, i) => [y, i] as const).filter(([y]) => y != null) as [number, number][];
  order.sort((a, b) => a[0] - b[0]);
  const pos = order.map(([y]) => y);
  // Push down past the label above, then back up from the bottom bound.
  for (let k = 0; k < pos.length; k++) pos[k] = Math.max(pos[k], k ? pos[k - 1] + gap : lo);
  for (let k = pos.length - 1; k >= 0; k--) pos[k] = Math.min(pos[k], k < pos.length - 1 ? pos[k + 1] - gap : hi);
  const out = [...ys];
  order.forEach(([, i], k) => (out[i] = pos[k]));
  return out;
}

function niceStep(raw: number): number {
  const p = Math.pow(10, Math.floor(Math.log10(raw)));
  const f = raw / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p;
}

function compact(v: number): string {
  return v >= 1000
    ? `${(v / 1000).toLocaleString('en-US', {maximumFractionDigits: 1})}k`
    : v.toLocaleString('en-US', {maximumFractionDigits: 2});
}
