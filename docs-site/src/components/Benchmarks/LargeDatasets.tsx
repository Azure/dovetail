// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import React, {useState} from 'react';
import {BenchCommands, type BenchData, type BenchRow, type BenchSize} from './index';
import styles from './largeDatasets.module.css';

interface Snapshot {
  database_bytes: number;
  database_to_payload_ratio: number;
  visible_revision: number;
  compacted_revision: number;
  relations: Record<'kv_events' | 'kv_latest', {table_bytes: number; index_bytes: number}>;
}

interface Storage {
  keys: number;
  value_bytes: number;
  wal_interval_bytes: number;
  before: Snapshot;
  after: Snapshot;
}

interface Measurement {
  rep: number;
  started_utc: string;
  verified_payload_bytes: number;
  seconds: number;
  ops: number;
  errors: number;
  throughput: number;
  p50_ms: number;
  p90_ms: number;
  p99_ms: number;
  max_ms: number;
  sync_standby: boolean | null;
  client_cpu_pct: number | null;
  resources: Record<string, number | null>;
}

interface DatasetRow extends BenchRow {
  measurements: Measurement[];
  storage_by_rep: Record<string, Storage>;
}

interface Capture extends Omit<BenchData, 'sizes'> {
  sizes: (Omit<BenchSize, 'workloads'> & {workloads: Record<string, DatasetRow[]>})[];
}

const gib = 2 ** 30;
const format = (value: number | null | undefined, digits = 2) => value == null ? '—' :
  value.toLocaleString('en-US', {minimumFractionDigits: digits, maximumFractionDigits: digits});

type Metric = {
  label: string;
  digits?: number;
  read: (m: Measurement, s: Storage) => number | null;
};

const throughput: Metric = {label: 'Throughput (ops/s)', digits: 0, read: m => m.throughput};
const tail: Metric = {label: 'p99 latency (ms)', read: m => m.p99_ms};
const footprint: Metric = {label: 'Database before test (GiB)', read: (_, s) => s.before.database_bytes / gib};
const diskBusy: Metric = {label: 'Disk utilization (%)', read: m => m.resources.disk_util_pct};
const metrics: Metric[] = [
  throughput,
  {label: 'p50 latency (ms)', read: m => m.p50_ms},
  {label: 'p90 latency (ms)', read: m => m.p90_ms},
  tail,
  {label: 'Maximum latency (ms)', read: m => m.max_ms},
  {label: 'Operations', digits: 0, read: m => m.ops},
  {label: 'Client errors', digits: 0, read: m => m.errors},
  {label: 'Measured time (s)', digits: 3, read: m => m.seconds},
  {label: 'Size of values (GiB)', read: m => m.verified_payload_bytes / gib},
  footprint,
  {label: 'Database after test (GiB)', read: (_, s) => s.after.database_bytes / gib},
  {label: 'Database size / value size before test (×)', read: (_, s) => s.before.database_to_payload_ratio},
  {label: 'Database size / value size after test (×)', read: (_, s) => s.after.database_to_payload_ratio},
  {label: 'WAL generated, including warmup (MiB)', digits: 3, read: (_, s) => s.wal_interval_bytes / 2 ** 20},
  {label: 'Server CPU busy (%)', read: m => m.resources.host_busy_pct},
  {label: 'Busiest client CPU (%)', read: m => m.client_cpu_pct},
  {label: 'Dovetail CPU (cores)', read: m => m.resources.dovetail_cores},
  {label: 'PostgreSQL CPU (cores)', read: m => m.resources.pg_cores},
  {label: 'Dovetail memory (MiB)', read: m => m.resources.dovetail_mib},
  {label: 'PostgreSQL private memory (MiB)', read: m => m.resources.pg_mib},
  {label: 'Host memory in use (MiB)', read: m => m.resources.host_mem_mib},
  diskBusy,
  {label: 'Disk reads (MB/s)', read: m => m.resources.disk_r_mbps},
  {label: 'Disk writes (MB/s)', read: m => m.resources.disk_w_mbps},
  {label: 'Disk reads (IOPS)', read: m => m.resources.disk_r_iops},
  {label: 'Disk writes (IOPS)', read: m => m.resources.disk_w_iops},
  {label: 'Disk flushes/s', read: m => m.resources.disk_flush_ps},
];

for (const phase of ['before', 'after'] as const) {
  for (const table of ['kv_events', 'kv_latest'] as const) {
    metrics.push(
      {label: `${table} table ${phase} (MiB)`, read: (_, s) => s[phase].relations[table].table_bytes / 2 ** 20},
      {label: `${table} indexes ${phase} (MiB)`, read: (_, s) => s[phase].relations[table].index_bytes / 2 ** 20},
    );
  }
  metrics.push(
    {label: `Visible revision ${phase}`, digits: 0, read: (_, s) => s[phase].visible_revision},
    {label: `Compacted revision ${phase}`, digits: 0, read: (_, s) => s[phase].compacted_revision},
  );
}

function median(row: DatasetRow, metric: Metric) {
  const values = row.measurements.map(m => metric.read(m, row.storage_by_rep[m.rep]))
    .filter((v): v is number => v != null).sort((a, b) => a - b);
  const mid = Math.floor(values.length / 2);
  if (!values.length) return null;
  return values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2;
}

function label(row: DatasetRow) {
  const s = row.storage_by_rep[1];
  return `${row.metric === 'txn' ? 'CAS' : 'Get'} · ${s.keys / 1e6}M × ${s.value_bytes / 1024} KiB`;
}

function Bars({rows, metric}: {rows: DatasetRow[]; metric: Metric}) {
  const values = rows.map(row => median(row, metric));
  const max = Math.max(0, ...values.map(v => v ?? 0));
  return (
    <figure className={styles.chart}>
      <figcaption>{metric.label}</figcaption>
      {rows.map((row, i) => (
        <div className={styles.barRow} key={label(row)}>
          <span>{label(row)}</span>
          <span className={styles.track} aria-hidden="true">
            {values[i] != null && max > 0 && <span className={row.metric === 'txn' ? styles.write : styles.read}
              style={{width: `${100 * values[i] / max}%`}} />}
          </span>
          <strong>{format(values[i], metric.digits)}</strong>
        </div>
      ))}
    </figure>
  );
}

export default function LargeDatasets({captures}: {captures: Capture[]}) {
  const [selected, setSelected] = useState(diskBusy.label);
  const entries = captures.flatMap(data => data.sizes.flatMap(size =>
    Object.entries(size.workloads).map(([key, [row]]) => ({
      key, row, size, data, storage: row.storage_by_rep[1],
    })),
  )).sort((a, b) => a.storage.keys - b.storage.keys ||
    a.storage.value_bytes - b.storage.value_bytes || a.row.metric.localeCompare(b.row.metric));
  const rows = entries.map(entry => entry.row);
  const extra = metrics.filter(m => ![throughput, tail, footprint].includes(m));
  return (
    <div className={styles.results}>
      <div className={styles.scroll}>
        <table aria-label="Read and write results by key count">
          <thead>
            <tr>
              <th>Keys</th><th>Value</th><th>Total<br />GiB</th><th>vCPUs</th><th>Runs</th>
              <th>Get/s</th><th>CAS/s</th><th>Get p99<br />ms</th><th>CAS p99<br />ms</th>
            </tr>
          </thead>
          <tbody>
            {entries.filter(({row}) => row.metric === 'get_linearizable').map(({key, row, size, storage}) => {
              const cas = rows.find(r => r.metric === 'txn' && r.storage_by_rep[1].keys === storage.keys &&
                r.storage_by_rep[1].value_bytes === storage.value_bytes);
              return (
                <tr key={key} id={storage.keys === 100_000_000 ? '100-million-keys' : undefined}>
                  <th scope="row">{storage.keys / 1e6}M</th>
                  <td>{storage.value_bytes / 1024} KiB</td>
                  <td>{format(row.measurements[0].verified_payload_bytes / gib)}</td>
                  <td>{size.cores}</td>
                  <td>{row.reps}</td>
                  <td>{format(row.throughput, 0)}</td><td>{format(cas?.throughput, 0)}</td>
                  <td>{format(row.p99_ms)}</td><td>{format(cas?.p99_ms)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <Bars rows={rows} metric={throughput} />
      <Bars rows={rows} metric={tail} />
      <Bars rows={rows} metric={footprint} />
      <label className={styles.control}>Compare another metric
        <select value={selected} onChange={e => setSelected(e.target.value)}>
          {extra.map(m => <option key={m.label}>{m.label}</option>)}
        </select>
      </label>
      <Bars rows={rows} metric={extra.find(m => m.label === selected)!} />
      <p><strong>Individual runs and commands</strong> · Expand a workload for all measurements. Times are UTC.</p>
      {entries.map(({key, row, size, data}) => (
        <details key={key}>
          <summary>{label(row)} · {size.cores} vCPUs · {row.reps} {row.reps === 1 ? 'run' : 'runs'}{row.client_bound && ' · Check client CPU'}</summary>
          <p>Server revision: <code>{size.manifest.dovetail.production_source_commit?.slice(0, 7) ?? size.manifest.dovetail.commit}</code> · Throughput spread: {row.throughput_spread == null ? 'N/A' : `${format(row.throughput_spread * 100, 1)}%`}</p>
          <div className={styles.scroll}>
            <table>
              <thead><tr><th>Measurement</th>{row.measurements.map(m => <th key={m.rep}>Run {m.rep}</th>)}</tr></thead>
              <tbody>
                <tr><th scope="row">{row.reps === 1 ? 'Timed step started' : 'Run started'}</th>{row.measurements.map(m => <td key={m.rep}>{m.started_utc.slice(0, 19).replace('T', ' ')}</td>)}</tr>
                <tr><th scope="row">Synchronous standby</th>{row.measurements.map(m => <td key={m.rep}>{m.sync_standby == null ? '—' : m.sync_standby ? 'Yes' : 'No'}</td>)}</tr>
                {metrics.map(metric => <tr key={metric.label}>
                  <th scope="row">{metric.label}</th>
                  {row.measurements.map(m => <td key={m.rep}>{format(metric.read(m, row.storage_by_rep[m.rep]), metric.digits)}</td>)}
                </tr>)}
              </tbody>
            </table>
          </div>
          <p>Commands from the first run (addresses and start times omitted):</p>
          <BenchCommands data={{...data, sizes: [size]}} workload={key} />
        </details>
      ))}
    </div>
  );
}
