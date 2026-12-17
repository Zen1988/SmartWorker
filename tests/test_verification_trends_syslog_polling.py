"""Tests for 4-quadrant backup file verification, 14-day policy/tenant trends,
toggleable RFC 5424 syslog (UDP + TCP RFC 6587), and startup-login periodic monitoring poller.
"""

from __future__ import annotations

import json
import re
import socket
import tempfile
import threading
import time
import unittest
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import uvicorn

from smartworker.adapters.mock import MockDataDomainAdapter, MockEnvironment, MockNetWorkerAdapter
from smartworker.adapters.networker_cli import parse_nsrinfo_verbose
from smartworker.config import AlertConfig, SmartWorkerConfig, SyslogConfig, load_config
from smartworker.db import StateStore
from smartworker.engines.verification_engine import compute_policy_trends, verify_backup_outcomes
from smartworker.models import BackupJobOutcome, FileIndexEntry, SavesetRecord
from smartworker.notifications import build_alert_evaluation
from smartworker.orchestrator import SmartWorkerOrchestrator
from smartworker.server.app import create_app
from smartworker.syslog_emitter import SyslogEmitter, format_rfc5424_message


RFC5424_RE = re.compile(
    r"^<(?P<pri>\d+)>1 "
    r"(?P<ts>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z) "
    r"(?P<host>\S+) (?P<app>\S+) (?P<pid>\S+) (?P<msgid>\S+) "
    r"(?P<sd>\[smartworker@\d+ [^\]]*\]|-) "
    r"(?P<msg>.+)$"
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_json(url: str, method: str = "GET", body: dict[str, Any] | None = None) -> tuple[int, Any]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        raw = resp.read().decode("utf-8")
        try:
            return resp.status, json.loads(raw)
        except json.JSONDecodeError:
            return resp.status, raw


class _UvicornRunner:
    """Context manager launching a FastAPI app on a free localhost port without external HTTP clients."""

    def __init__(self, app: Any) -> None:
        self.app = app
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._server = uvicorn.Server(
            uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="error")
        )
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self) -> "_UvicornRunner":
        self._thread.start()
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                status, _ = _http_json(f"{self.base_url}/healthz")
                if status == 200:
                    return self
            except Exception:
                time.sleep(0.05)
        raise RuntimeError("Test uvicorn server failed to start in time")

    def __exit__(self, *_exc: Any) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5.0)


class VerificationEngineTests(unittest.TestCase):
    def test_four_quadrant_truth_table_including_zero_byte_files(self) -> None:
        now = datetime(2026, 12, 17, 2, 0, tzinfo=timezone.utc)
        env = MockEnvironment()
        nw = MockNetWorkerAdapter(env)

        # Register explicit savesets covering all 4 quadrants + zero-byte file case
        env.file_indexes["ssid-ok"] = [
            FileIndexEntry("/oradata/full_20261217.bkp", 50 * 1024**3, mtime=now - timedelta(minutes=20)),
        ]
        env.file_indexes["ssid-zero-byte"] = [
            FileIndexEntry("/var/log/empty.log", 0, mtime=now - timedelta(minutes=15)),
        ]
        env.file_indexes["ssid-fail-has-file"] = [
            FileIndexEntry("/srv/app/partial_dump.tar", 8 * 1024**3, mtime=now - timedelta(minutes=10)),
        ]
        env.file_indexes["ssid-fail-empty"] = []

        outcomes = [
            BackupJobOutcome("j-ok", "Prod_DB", "WF_DB", "backup", "db-01", "/oradata", "success", now, ssid="ssid-ok"),
            BackupJobOutcome("j-succ-missing", "Prod_Web", "WF_Web", "backup", "web-01", "/var/www", "success", now, ssid="ssid-does-not-exist"),
            BackupJobOutcome("j-succ-0b", "Prod_Web", "WF_Web", "backup", "web-02", "/var/log", "success", now, ssid="ssid-zero-byte"),
            BackupJobOutcome("j-fail-hasfile", "Prod_FS", "WF_FS", "backup", "fs-01", "/srv/app", "failed", now, ssid="ssid-fail-has-file", error_message="post-script returned 1"),
            BackupJobOutcome("j-fail-nofile", "Prod_DB", "WF_DB2", "backup", "db-02", "/db", "failed", now, ssid="ssid-fail-empty", error_message="connection refused"),
        ]

        results = verify_backup_outcomes(nw, outcomes, now=now)
        by_id = {r.job_id: r for r in results}

        # 1. Success + non-zero file -> CONFIRMED_SUCCESS (OK)
        self.assertEqual(by_id["j-ok"].verdict, "CONFIRMED_SUCCESS")
        self.assertEqual(by_id["j-ok"].severity, "OK")
        self.assertTrue(by_id["j-ok"].has_valid_nonzero_file)
        self.assertIsNotNone(by_id["j-ok"].latest_file_timestamp)
        self.assertEqual(by_id["j-ok"].total_file_bytes, 50 * 1024**3)

        # 2a. Success + missing file -> WARN_SUCCESS_NO_FILE (WARNING, NOT CRITICAL)
        self.assertEqual(by_id["j-succ-missing"].verdict, "WARN_SUCCESS_NO_FILE")
        self.assertEqual(by_id["j-succ-missing"].severity, "WARNING")
        self.assertFalse(by_id["j-succ-missing"].has_valid_nonzero_file)

        # 2b. Success + 0-byte file -> WARN_SUCCESS_NO_FILE (WARNING)
        self.assertEqual(by_id["j-succ-0b"].verdict, "WARN_SUCCESS_NO_FILE")
        self.assertEqual(by_id["j-succ-0b"].severity, "WARNING")
        self.assertEqual(by_id["j-succ-0b"].file_count, 1)
        self.assertEqual(by_id["j-succ-0b"].nonzero_file_count, 0)

        # 3. Failed + non-zero file exists -> WARN_FAIL_BUT_FILE_EXISTS (WARNING, do NOT assume safe)
        self.assertEqual(by_id["j-fail-hasfile"].verdict, "WARN_FAIL_BUT_FILE_EXISTS")
        self.assertEqual(by_id["j-fail-hasfile"].severity, "WARNING")
        self.assertTrue(by_id["j-fail-hasfile"].has_valid_nonzero_file)

        # 4. Failed + no file -> CONFIRMED_ISSUE (CRITICAL)
        self.assertEqual(by_id["j-fail-nofile"].verdict, "CONFIRMED_ISSUE")
        self.assertEqual(by_id["j-fail-nofile"].severity, "CRITICAL")
        self.assertFalse(by_id["j-fail-nofile"].has_valid_nonzero_file)

        # Sorting puts CRITICAL first, then WARNING, then OK
        self.assertEqual(results[0].severity, "CRITICAL")
        self.assertEqual(results[-1].severity, "OK")

    def test_confirmed_issue_enters_genuine_email_alert_while_warnings_stay_advisory(self) -> None:
        cfg = SmartWorkerConfig(db_path=":memory:")
        env = MockEnvironment()
        # Add a standalone CONFIRMED_ISSUE job (not in retry_decisions) to confirm promotion
        env.backup_outcomes.append(
            BackupJobOutcome(
                job_id="bk-standalone-crit",
                policy_name="Prod_DB",
                workflow_name="wf_standalone",
                action_name="backup",
                client="pay-db-01.corp.local",
                saveset_name="/pgdata",
                nw_status="failed",
                completed_at=env.now - timedelta(hours=1),
                ssid="ss-ver-fail-nofile",
                error_message="stream aborted before writing data",
            )
        )
        nw = MockNetWorkerAdapter(env)
        dds = [MockDataDomainAdapter(env, name) for name in env.data_domains]
        store = StateStore(":memory:")
        try:
            orch = SmartWorkerOrchestrator(cfg=cfg, store=store, nw=nw, dd_adapters=dds)
            report = orch.run(apply=False, force=True)
        finally:
            store.close()

        # Mock environment includes all 4 quadrants
        verdicts = {v.verdict for v in report.backup_verifications}
        self.assertEqual(
            verdicts,
            {"CONFIRMED_SUCCESS", "WARN_SUCCESS_NO_FILE", "WARN_FAIL_BUT_FILE_EXISTS", "CONFIRMED_ISSUE"},
        )

        # Email evaluation includes CONFIRMED_ISSUE in genuine failures and lists warnings separately
        alert_cfg = AlertConfig(enabled=True, to_addrs=["admin@corp.local"])
        ev = build_alert_evaluation(report, alert_cfg, instance_id="nw-prod-1")
        self.assertTrue(ev.should_send)
        self.assertTrue(any(f["decision"] == "CONFIRMED_ISSUE" and f["job_id"] == "bk-standalone-crit" for f in ev.genuine_failures))
        self.assertIn("WARN_SUCCESS_NO_FILE", ev.text_body)
        self.assertIn("WARN_FAIL_BUT_FILE_EXISTS", ev.text_body)
        self.assertIn("CONFIRMED_ISSUE", ev.html_body)

    def test_nsrinfo_verbose_parses_optional_mtime(self) -> None:
        sample = (
            "/data/db/export.dmp, size=10737418240, mtime=1765929600, app=backup(1)\n"
            "/data/db/zero.tmp, size=0, off=0\n"
        )
        entries = parse_nsrinfo_verbose(sample)
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[0].size_bytes, 10737418240)
        self.assertIsNotNone(entries[0].mtime)
        self.assertEqual(entries[1].size_bytes, 0)
        self.assertIsNone(entries[1].mtime)


class PolicyTrendsTests(unittest.TestCase):
    def test_14_day_policy_trending_buckets_and_direction(self) -> None:
        now = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
        savesets: list[SavesetRecord] = []
        for i in range(14):
            day_dt = now - timedelta(days=13 - i)
            # Growing policy: 100 GiB/day in week 1, 200 GiB/day in week 2
            size_grow = 100.0 if i < 7 else 200.0
            savesets.append(
                SavesetRecord(
                    ssid=f"ss-grow-{i}",
                    client="db-01",
                    saveset_name="/oradata",
                    level="incr",
                    completed_at=day_dt,
                    logical_gib=size_grow,
                    post_comp_gib=size_grow / 4.0,
                    policy_name="Prod_DB",
                    workflow_name="WF_DB",
                )
            )
            # Stable policy: 50 GiB/day across all 14 days
            savesets.append(
                SavesetRecord(
                    ssid=f"ss-stab-{i}",
                    client="web-01",
                    saveset_name="/var/www",
                    level="incr",
                    completed_at=day_dt,
                    logical_gib=50.0,
                    post_comp_gib=15.0,
                    policy_name="Prod_Web",
                    workflow_name="WF_Web",
                )
            )

        trends = compute_policy_trends(savesets=savesets, schedules=[], days=14, now=now)
        self.assertEqual(len(trends), 2)
        by_pol = {t.policy_name: t for t in trends}

        db_t = by_pol["Prod_DB"]
        self.assertEqual(len(db_t.daily_points), 14)
        self.assertEqual(db_t.total_window_logical_gib, 7 * 100.0 + 7 * 200.0)
        self.assertEqual(db_t.peak_daily_logical_gib, 200.0)
        self.assertEqual(db_t.trend_direction, "up")
        self.assertAlmostEqual(db_t.delta_pct_vs_avg, 100.0, places=1)

        web_t = by_pol["Prod_Web"]
        self.assertEqual(web_t.trend_direction, "stable")
        self.assertAlmostEqual(web_t.delta_pct_vs_avg, 0.0, places=1)


class Rfc5424SyslogTests(unittest.TestCase):
    def test_rfc5424_format_and_sd_escaping(self) -> None:
        ts = datetime(2026, 12, 17, 2, 15, 30, 123456, tzinfo=timezone.utc)
        msg = format_rfc5424_message(
            message='Backup failed on "db-01"',
            severity="critical",
            msgid="BACKUP_VERIFY",
            structured_data={"client": 'db-"01]\\x', "verdict": "CONFIRMED_ISSUE"},
            facility=16,
            app_name="smartworker",
            hostname="sw-node-1",
            procid=4321,
            enterprise_id=49152,
            timestamp=ts,
        )
        # PRI = local0 (16) * 8 + crit (2) = 130
        self.assertTrue(msg.startswith("<130>1 2026-12-17T02:15:30.123456Z sw-node-1 smartworker 4321 BACKUP_VERIFY "))
        self.assertIn('[smartworker@49152 client="db-\\"01\\]\\\\x" verdict="CONFIRMED_ISSUE"]', msg)
        self.assertIn('Backup failed on "db-01"', msg)

    def test_syslog_toggle_off_and_severity_filter(self) -> None:
        cfg_off = SyslogConfig(enabled=False, host="127.0.0.1", port=514)
        res = SyslogEmitter(cfg_off).emit("hello", severity="critical")
        self.assertFalse(res["emitted"])
        self.assertTrue(res["ok"])
        self.assertRegex(res["rfc5424_message"], RFC5424_RE)

        cfg_warn = SyslogConfig(enabled=True, host="127.0.0.1", port=514, min_severity="warning")
        res_info = SyslogEmitter(cfg_warn).emit("low prio info", severity="info", dry_run=True)
        self.assertFalse(res_info["emitted"])
        self.assertIn("below min_severity", res_info["reason"])

    def test_live_udp_rfc5426_and_tcp_rfc6587_delivery(self) -> None:
        # 1. Real loopback UDP listener (RFC 5426)
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("127.0.0.1", 0))
        udp_port = udp_sock.getsockname()[1]
        udp_sock.settimeout(2.0)
        try:
            emitter = SyslogEmitter(SyslogConfig(enabled=True, host="127.0.0.1", port=udp_port, protocol="udp"))
            res = emitter.emit("UDP RFC 5424 test", severity="warning", msgid="TEST_UDP", structured_data={"ok": "yes"})
            self.assertTrue(res["emitted"])
            self.assertTrue(res["ok"])
            data, _addr = udp_sock.recvfrom(4096)
            wire = data.decode("utf-8")
            self.assertRegex(wire, RFC5424_RE)
            self.assertIn("UDP RFC 5424 test", wire)
        finally:
            udp_sock.close()

        # 2. Real loopback TCP octet-counting listener (RFC 6587)
        received_tcp: list[bytes] = []
        tcp_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        tcp_srv.bind(("127.0.0.1", 0))
        tcp_port = tcp_srv.getsockname()[1]
        tcp_srv.listen(1)
        tcp_srv.settimeout(3.0)

        def _accept_one() -> None:
            conn, _ = tcp_srv.accept()
            with conn:
                conn.settimeout(2.0)
                chunks = []
                while True:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    chunks.append(chunk)
                received_tcp.append(b"".join(chunks))

        t = threading.Thread(target=_accept_one, daemon=True)
        t.start()
        try:
            emitter = SyslogEmitter(
                SyslogConfig(enabled=True, host="127.0.0.1", port=tcp_port, protocol="tcp", tcp_framing="octet")
            )
            res = emitter.emit("TCP RFC 6587 test", severity="critical", msgid="TEST_TCP", structured_data={"mode": "octet"})
            t.join(timeout=3.0)
            self.assertTrue(res["emitted"])
            self.assertEqual(len(received_tcp), 1)
            raw = received_tcp[0].decode("utf-8")
            length_prefix, body = raw.split(" ", 1)
            self.assertEqual(int(length_prefix), len(body.encode("utf-8")))
            self.assertRegex(body, RFC5424_RE)
            self.assertIn("TCP RFC 6587 test", body)
        finally:
            tcp_srv.close()


class ApiTrendsSyslogPollingTests(unittest.TestCase):
    def test_trends_verification_syslog_and_polling_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app = create_app(
                data_dir=td,
                default_mock=True,
                multi_mock=True,
                self_check_interval_sec=0.0,
            )
            with _UvicornRunner(app) as srv:
                # 1. 14-day policy trends + 4-quadrant verification
                code, pol_data = _http_json(f"{srv.base_url}/api/v1/trends/policies?days=14")
                self.assertEqual(code, 200)
                self.assertEqual(pol_data["days_window"], 14)
                self.assertGreaterEqual(pol_data["policies_count"], 4)
                self.assertEqual(len(pol_data["policy_trends"][0]["daily_points"]), 14)
                vc = pol_data["verification_counts"]
                self.assertEqual(vc["confirmed_success"], 1)
                self.assertEqual(vc["warn_success_no_file"], 1)
                self.assertEqual(vc["warn_fail_but_file_exists"], 1)
                self.assertEqual(vc["confirmed_issue"], 1)

                # 2. Multi-tenant 14-day backup schedule size dashboard
                code, ten_data = _http_json(f"{srv.base_url}/api/v1/trends/tenants?days=14")
                self.assertEqual(code, 200)
                self.assertEqual(ten_data["tenant_count"], 2)
                self.assertGreater(ten_data["fleet_total_window_logical_gib"], 0)

                # 3. Toggle RFC 5424 syslog on/off via API + preview test
                code, sc0 = _http_json(f"{srv.base_url}/api/v1/syslog/config")
                self.assertEqual(code, 200)
                self.assertFalse(sc0["syslog"]["enabled"])

                code, sc1 = _http_json(
                    f"{srv.base_url}/api/v1/syslog/config",
                    method="PUT",
                    body={"enabled": True, "host": "127.0.0.1", "port": 5514, "protocol": "tcp", "min_severity": "warning"},
                )
                self.assertEqual(code, 200)
                self.assertTrue(sc1["syslog"]["enabled"])
                self.assertEqual(sc1["syslog"]["protocol"], "tcp")

                code, t_res = _http_json(
                    f"{srv.base_url}/api/v1/syslog/test",
                    method="POST",
                    body={"dry_run": True, "severity": "warning"},
                )
                self.assertEqual(code, 200)
                self.assertRegex(t_res["rfc5424_message"], RFC5424_RE)

                # Toggle back off
                code, sc2 = _http_json(
                    f"{srv.base_url}/api/v1/syslog/config",
                    method="PUT",
                    body={"enabled": False},
                )
                self.assertEqual(code, 200)
                self.assertFalse(sc2["syslog"]["enabled"])

                # 4. Startup login & manual monitoring poll
                code, mc = _http_json(
                    f"{srv.base_url}/api/v1/monitoring/config",
                    method="PUT",
                    body={"enabled": True, "login_on_startup": True, "poll_interval_minutes": 30, "trend_window_days": 14},
                )
                self.assertEqual(code, 200)
                self.assertTrue(mc["config"]["login_on_startup"])

                code, poll = _http_json(
                    f"{srv.base_url}/api/v1/monitoring/poll-now",
                    method="POST",
                    body={"mock": True},
                )
                self.assertEqual(code, 200)
                self.assertTrue(poll["login_ok"])
                self.assertEqual(poll["poll_count"], 1)
                self.assertEqual(poll["verifications_confirmed_issue"], 1)
                self.assertEqual(poll["verifications_warnings"], 2)
                self.assertIsNotNone(poll["monitoring_status"]["state"]["last_login_verified_at"])

                # 5. Prometheus exposes verification gauges
                code, prom = _http_json(f"{srv.base_url}/metrics")
                self.assertEqual(code, 200)
                self.assertIn("smartworker_backup_verifications_active", prom)

    def test_startup_login_runs_automatically_when_monitor_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app = create_app(
                data_dir=td,
                default_mock=True,
                self_check_interval_sec=30.0,  # enables background startup monitor thread
            )
            with _UvicornRunner(app) as srv:
                deadline = time.monotonic() + 3.0
                status = None
                while time.monotonic() < deadline:
                    _c, mc = _http_json(f"{srv.base_url}/api/v1/monitoring/config")
                    status = mc["state"]
                    if status["poll_count"] >= 1:
                        break
                    time.sleep(0.05)
                self.assertIsNotNone(status)
                self.assertTrue(status["last_login_ok"])
                self.assertGreaterEqual(status["poll_count"], 1)
                self.assertIsNotNone(status["last_login_verified_at"])

    def test_example_toml_parses_syslog_and_monitoring_sections(self) -> None:
        example_path = Path(__file__).resolve().parent.parent / "config" / "smartworker.example.toml"
        cfg = load_config(example_path)
        self.assertFalse(cfg.syslog.enabled)
        self.assertEqual(cfg.syslog.protocol, "udp")
        self.assertEqual(cfg.syslog.enterprise_id, 49152)
        self.assertTrue(cfg.monitoring.enabled)
        self.assertTrue(cfg.monitoring.login_on_startup)
        self.assertEqual(cfg.monitoring.trend_window_days, 14)
        self.assertTrue(cfg.monitoring.verify_backup_files)


if __name__ == "__main__":
    unittest.main()
