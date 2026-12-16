# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import json
import tempfile
import unittest
from pathlib import Path

import publish


class StorageTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)

    def result(self, workload, rep):
        base = self.directory / f"{workload}-net-r{rep}"
        row = dict(metric="get_linearizable", concurrency=1024, throughput=500,
                   p50_ms=1, p90_ms=2, p99_ms=3, errors=0)
        base.with_suffix(".json").write_text(json.dumps([row]))
        return base

    def test_legacy_results(self):
        self.result("get-c1024-k1m", 1)
        data = publish.label_data(self.directory)
        self.assertNotIn("storage_by_rep", data["workloads"]["get-c1024-k1m"][0])

    def test_sharded_resource_window(self):
        base = self.result("get-c1024-k10m-v1024", 1)
        base.with_suffix(".cmd").write_text("bench0: etcdbench --micro-start-at 100\n"
                                            "bench1: etcdbench --micro-start-at 100\n")
        base.with_suffix(".json").write_text('[{"seconds": 60.0001}]')
        resources = base.with_suffix(".res.tsv")
        resources.write_text("ts\thost_busy_pct\n90\t1\n103\t2\n104\t90\n162\t100\n163\t4\n")
        window = publish.measurement_window(base)
        self.assertEqual(window, (103, 163))
        self.assertEqual(publish.mean_col(resources, "host_busy_pct", window), 95)

    def test_separate_repetitions(self):
        workload = "get-c1024-k10m-v4096"
        for rep in (1, 2):
            base = self.result(workload, rep)
            base.with_suffix(".cmd").write_text(
                "bench0: etcdbench --micro-keys 10000000 --micro-value-size 4096 --micro-seed-only\n")
            for phase, wal in (("before", 500), ("after", 500 + rep)):
                base.with_suffix(f".storage.{phase}.json").write_text(json.dumps({
                    "database_bytes": 81920000000, "wal_position_bytes": wal, "visible_revision": 123,
                }))
        samples = publish.label_data(self.directory)["workloads"][workload][0]["storage_by_rep"]
        self.assertEqual(samples["1"]["configured_payload_bytes"], 40960000000)
        self.assertEqual(samples["1"]["wal_interval_bytes"], 1)
        self.assertEqual(samples["2"]["wal_interval_bytes"], 2)
        self.assertEqual(samples["2"]["before"]["database_to_payload_ratio"], 2)
        self.assertEqual(samples["2"]["after"]["visible_revision"], 123)
        base.with_suffix(".storage.after.json").unlink()
        with self.assertRaises(FileNotFoundError):
            publish.label_data(self.directory)
