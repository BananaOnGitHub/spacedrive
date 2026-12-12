#!/usr/bin/env python3
"""Focused tests for the benchmark's fixture and trace helpers."""

import tempfile
import unittest
from pathlib import Path

import transfer_benchmark as bench


class BenchmarkHelpersTest(unittest.TestCase):
    def test_fixture_is_deterministic_and_position_dependent(self):
        with tempfile.TemporaryDirectory() as directory:
            first = Path(directory) / "first"
            second = Path(directory) / "second"
            digest = bench.deterministic_write(first, bench.MIB + 128, b"fixture-")
            self.assertEqual(digest, bench.deterministic_write(second, bench.MIB + 128, b"fixture-"))
            self.assertEqual(digest, bench.deterministic_digest(bench.MIB + 128, b"fixture-"))
            self.assertEqual(digest, bench.sha256_file(first))
            with first.open("rb") as handle:
                initial = handle.read(10)
                handle.seek(bench.MIB)
                self.assertNotEqual(initial, handle.read(10))

    def test_trace_classification_and_failed_call(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(bench.classify_trace_path(directory), "directory")
            self.assertEqual(bench.classify_trace_path("/x/.sd-dl-test.sdpart"), "staged_file")
            self.assertEqual(bench.classify_trace_path("/x/jobs.db-journal"), "jobs_db")
            stats = bench.trace_stats([
                {"path": "/x/jobs.db", "duration_ns": 2_000_000, "result": 0},
                {"path": "/x/jobs.db", "duration_ns": 4_000_000, "result": -1},
            ])
            self.assertEqual(stats["jobs_db"]["count"], 1)
            self.assertEqual(stats["jobs_db"]["total_ms"], 2.0)

    def test_ansi_log_stripping(self):
        self.assertEqual(bench.strip_ansi("\x1b[32mtext\x1b[0m"), "text")


if __name__ == "__main__":
    unittest.main()
