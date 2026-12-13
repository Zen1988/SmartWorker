"""Unit tests for real NetWorker CLI & Data Domain SSH output parsers and REST->CLI fallback."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone

from smartworker.adapters.base import (
    AdapterError,
    DataDomainAdapter,
    FallbackDataDomainAdapter,
    FallbackNetWorkerAdapter,
)
from smartworker.adapters.datadomain_ssh import (
    parse_dd_clean_status,
    parse_dd_cloud_df_output,
    parse_dd_data_movement_status,
    parse_dd_df_output,
    parse_dd_mtree_list,
)
from smartworker.adapters.mock import MockEnvironment, MockNetWorkerAdapter
from smartworker.adapters.networker_cli import (
    parse_mminfo_csv,
    parse_mminfo_stale_csv,
    parse_nsradmin_blocks,
    parse_nsrinfo_verbose,
)
from smartworker.models import DataDomainStatus


class _FailingDDAdapter(DataDomainAdapter):
    backend_name = "rest"

    def get_status(self) -> DataDomainStatus:
        raise AdapterError("Connection refused on port 3009")


class _HealthySshDDAdapter(DataDomainAdapter):
    backend_name = "ssh"

    def get_status(self) -> DataDomainStatus:
        return DataDomainStatus(
            name="dd01", total_gib=100_000.0, used_gib=72_000.0, cleanable_gib=1_000.0, source_backend="ssh"
        )


class TestAdaptersAndParsers(unittest.TestCase):
    def test_parse_dd_df_output(self) -> None:
        sample = """
Active Tier:
Resource           Size GiB    Used GiB   Avail GiB   Use%   Cleanable GiB*
----------------   --------   ---------   ---------   ----   --------------
/data: pre-comp           -   412500.5           -      -                -
/data: post-comp   100000.0    86500.2     13499.8    87%           2150.5
/ddvar                 49.2       12.1        34.6    26%                -
"""
        total, used, cleanable = parse_dd_df_output(sample)
        self.assertAlmostEqual(total, 100000.0)
        self.assertAlmostEqual(used, 86500.2)
        self.assertAlmostEqual(cleanable, 2150.5)

    def test_parse_dd_clean_status(self) -> None:
        finished_txt = "Cleaning finished at 2026/12/10 09:42:11."
        running, last_clean = parse_dd_clean_status(finished_txt)
        self.assertFalse(running)
        self.assertEqual(last_clean, datetime(2026, 12, 10, 9, 42, 11, tzinfo=timezone.utc))

        running_txt = "Cleaning started at 2026/12/13 06:00:00: phase 4 of 10 in progress."
        running2, _ = parse_dd_clean_status(running_txt)
        self.assertTrue(running2)

    def test_parse_dd_mtree_list(self) -> None:
        sample = """
Name                      Pre-Comp (GiB)   Status
-----------------------   --------------   ------
/data/col1/backup              12450.5     RW
/data/col1/nw_dd01_erp         26000.0     RW
"""
        mtrees = parse_dd_mtree_list(sample)
        self.assertAlmostEqual(mtrees["/data/col1/backup"], 12450.5)
        self.assertAlmostEqual(mtrees["/data/col1/nw_dd01_erp"], 26000.0)

    def test_parse_mminfo_csv(self) -> None:
        sample = (
            "ssid|client|name|level|savetime|totalsize|pool|nsavetime\n"
            "4123456|app01|/data|full|2026-12-12 01:00:00|536870912000|DD01_Pool|1797037200\n"
            "4123457|vcenter01|vm:prod-vm-01:vcenter01|full|2026-12-12 02:00:00|107374182400|DD01_Pool|1797040800\n"
        )
        rows = parse_mminfo_csv(sample)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0].ssid, "4123456")
        self.assertAlmostEqual(rows[0].logical_gib, 500.0, places=2)
        self.assertEqual(rows[0].saveset_type, "filesystem")
        self.assertEqual(rows[1].saveset_type, "vmware")
        self.assertEqual(rows[1].vm_name, "prod-vm-01")

    def test_parse_nsrinfo_verbose(self) -> None:
        sample = (
            "scanning client `app01' for savetime 1797037200\n"
            "/data/dumps/export.tar, size=214748364800, off=0, app=backup(1)\n"
            "/data/logs/app.log, size=10737418240, off=0, app=backup(1)\n"
        )
        entries = parse_nsrinfo_verbose(sample)
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[0].path, "/data/dumps/export.tar")
        self.assertEqual(entries[0].size_bytes, 214748364800)

    def test_parse_nsradmin_blocks(self) -> None:
        sample = """
                        type: NSR device;
                        name: dd01_dev1;
   device access information: dd01.corp.local:/nw/dd01_pool;
                        pool: DD01_Backup_Pool;

                        type: NSR device;
                        name: dd02_dev1;
   device access information: dd02.corp.local:/nw/dd02_pool;
                        pool: DD02_Backup_Pool;
"""
        blocks = parse_nsradmin_blocks(sample)
        self.assertEqual(len(blocks), 2)
        self.assertEqual(blocks[0]["pool"], "DD01_Backup_Pool")
        self.assertEqual(blocks[1]["name"], "dd02_dev1")

    def test_dd_rest_falls_back_to_ssh(self) -> None:
        fb = FallbackDataDomainAdapter(primary=_FailingDDAdapter(), secondary=_HealthySshDDAdapter())
        status = fb.get_status()
        self.assertEqual(status.source_backend, "ssh")
        self.assertAlmostEqual(status.used_gib, 72_000.0)

    def test_nw_rest_falls_back_to_secondary(self) -> None:
        env = MockEnvironment()
        secondary = MockNetWorkerAdapter(env)

        class _BrokenNW(MockNetWorkerAdapter):
            backend_name = "rest"

            def count_active_jobs(self) -> int:
                raise AdapterError("REST port 9090 unreachable")

        fb = FallbackNetWorkerAdapter(primary=_BrokenNW(env), secondary=secondary)
        self.assertEqual(fb.count_active_jobs(), 0)

    def test_parse_dd_cloud_df_and_data_movement(self) -> None:
        sample = """
Active Tier:
Resource           Size GiB    Used GiB   Avail GiB   Use%   Cleanable GiB*
----------------   --------   ---------   ---------   ----   --------------
/data: post-comp   100000.0    86500.0     13500.0    87%           2100.0

Cloud Tier:
Resource           Size GiB    Used GiB   Avail GiB   Use%
----------------   --------   ---------   ---------   ----
dd01-cloud-s3      200000.0     80000.0    120000.0    40%
"""
        enabled, total, used, unit = parse_dd_cloud_df_output(sample)
        self.assertTrue(enabled)
        self.assertAlmostEqual(total, 200000.0)
        self.assertAlmostEqual(used, 80000.0)
        self.assertEqual(unit, "dd01-cloud-s3")
        self.assertTrue(parse_dd_data_movement_status("Data-movement is currently running (phase 2)."))
        self.assertFalse(parse_dd_data_movement_status("Data-movement: idle. Last run completed."))

    def test_parse_mminfo_stale_csv(self) -> None:
        sample = (
            "ssid|cloneid|client|name|ssflags|clflags|savetime|ssretent|totalsize|volume|pool|nsavetime\n"
            "5001|901|app01|/data|vFa| |2026-12-10 01:00:00|2026-12-24 01:00:00|322122547200|DD01.001|DD01_Pool|1796864400\n"
            "5002|902|old01|/opt|vFE|E|2026-10-01 01:00:00|2026-11-01 01:00:00|644245094400|DD01.001|DD01_Pool|1790816400\n"
        )
        rows = parse_mminfo_stale_csv(sample, pool_to_dd={"DD01_Pool": "dd01"})
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0].state, "aborted")
        self.assertEqual(rows[0].target_dd, "dd01")
        self.assertAlmostEqual(rows[0].logical_gib, 300.0, places=1)
        self.assertEqual(rows[1].state, "recyclable")


if __name__ == "__main__":
    unittest.main()
