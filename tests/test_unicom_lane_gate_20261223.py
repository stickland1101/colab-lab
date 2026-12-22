#!/usr/bin/env python3
"""unicom lane canary r2: candidate-set + version-alignment gate tests.

Fail-first evidence lives in ``test_predecessor_health_passes_but_version_gate_fails``:
the predecessor ``unicom_accept.check_relay_health`` returns PASS for a relay
that answers ``200 os=windows`` while the new gate returns FAIL because two
candidates report different ``bridge_version`` values.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import unicom_accept as ua  # noqa: E402
import unicom_lane_gate as lg  # noqa: E402


@contextmanager
def health_server(payload: dict, status: int = 200):
    """A real loopback HTTP server; no fixture is injected into the client."""

    body = json.dumps(payload).encode("utf-8")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - stdlib contract
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/v1/health"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def write_json(path: Path, doc: object) -> Path:
    path.write_text(json.dumps(doc), encoding="utf-8")
    return path


def fixture(
    tmp: Path,
    *,
    unicom_url: str,
    other_url: str,
    expect_version: str = "",
    phase: str = "pre",
    evidence: str = "",
) -> argparse.Namespace:
    token = tmp / "unicom.token"
    token.write_text("not-a-real-token", encoding="utf-8")
    os.chmod(token, 0o600)
    backends = write_json(
        tmp / "backends.json",
        {
            "backends": [
                {
                    "name": "unicom",
                    "url": unicom_url,
                    "kind": "resident",
                    "priority": 200,
                    "session": True,
                    "exec": True,
                    "max_concurrent": 4,
                    "token_file": str(token),
                },
                {"name": "colab-a", "url": other_url, "kind": "resident", "priority": 100},
            ],
            "allowed_roots": {"unicom": ["C:\\work", "C:\\Windows\\Temp"]},
        },
    )
    sched = write_json(tmp / "sched.json", {"routing": {"order": ["colab-a"]}})
    probe = write_json(
        tmp / "probe.json",
        {"binary": {"windows": {"args": ["-backend", "unicom"]}}},
    )
    remote = write_json(
        tmp / "remote.json",
        {"binary": {"linux": {"args": ["-backend", "colab"]}}},
    )
    return argparse.Namespace(
        backends=str(backends),
        sched=str(sched),
        token_file=str(token),
        probe_spec=str(probe),
        remote_spec=str(remote),
        nginx_site="",
        relay_health_url="",
        expect_bridge_version=expect_version,
        phase=phase,
        evidence=evidence,
        timeout_s=2.0,
    )


def win_payload(version: str = "4c29f40", *, name: str = "unicom", os_name: str = "windows") -> dict:
    return {
        "ok": True,
        "os": os_name,
        "name": name,
        "bridge_version": version,
        "proto": 2,
        "host": "unicom-win",
        "child_home": "C:\\work\\home",
        "pi_agent_dir": "C:\\work\\pi",
    }


class VersionAlignmentTests(unittest.TestCase):
    def test_predecessor_health_passes_but_version_gate_fails(self):
        """Fail-first: old health PASS, new alignment FAIL on the same relays."""
        with health_server(win_payload("aaaa111")) as url_a, health_server(win_payload("bbbb222")) as url_b:
            old = ua.check_relay_health(url_a)
            self.assertEqual(old.status, ua.PASS, old.detail)

            candidates = [
                lg.Candidate("unicom", url_a, probe=lg.probe_health(url_a)),
                lg.Candidate("colab-a", url_b, probe=lg.probe_health(url_b)),
            ]
            checks = lg.version_alignment_checks(candidates)
            aligned = [c for c in checks if c.name == "version.aligned"]
            self.assertEqual(len(aligned), 1)
            self.assertEqual(aligned[0].status, lg.FAIL, aligned[0].detail)
            self.assertIn("mismatch", aligned[0].detail)

    def test_aligned_versions_pass_across_candidates(self):
        with health_server(win_payload("4c29f40")) as url_a, health_server(win_payload("4c29f40")) as url_b:
            candidates = [
                lg.Candidate("unicom", url_a, probe=lg.probe_health(url_a)),
                lg.Candidate("colab-a", url_b, probe=lg.probe_health(url_b)),
            ]
            checks = lg.version_alignment_checks(candidates)
            aligned = [c for c in checks if c.name == "version.aligned"][0]
            self.assertEqual(aligned.status, lg.PASS, aligned.detail)

    def test_missing_bridge_version_is_unknown_not_pass(self):
        with health_server({"ok": True, "os": "windows"}) as url:
            candidates = [lg.Candidate("unicom", url, probe=lg.probe_health(url))]
            checks = lg.version_alignment_checks(candidates)
            aligned = [c for c in checks if c.name == "version.aligned"][0]
            self.assertEqual(aligned.status, lg.UNKNOWN, aligned.detail)
            self.assertTrue(any(c.name == "version.bridge_version" and c.status == lg.UNKNOWN for c in checks))

    def test_expected_version_match_passes(self):
        with health_server(win_payload("4c29f40")) as url_a, health_server(win_payload("4c29f40")) as url_b:
            candidates = [
                lg.Candidate("unicom", url_a, probe=lg.probe_health(url_a)),
                lg.Candidate("colab-a", url_b, probe=lg.probe_health(url_b)),
            ]
            checks = lg.version_alignment_checks(candidates, expect_version="4c29f40")
            aligned = [c for c in checks if c.name == "version.aligned"][0]
            self.assertEqual(aligned.status, lg.PASS, aligned.detail)

    def test_expected_version_mismatch_fails(self):
        with health_server(win_payload("4c29f40")) as url_a, health_server(win_payload("4c29f40")) as url_b:
            candidates = [
                lg.Candidate("unicom", url_a, probe=lg.probe_health(url_a)),
                lg.Candidate("colab-a", url_b, probe=lg.probe_health(url_b)),
            ]
            checks = lg.version_alignment_checks(candidates, expect_version="53f7c50")
            aligned = [c for c in checks if c.name == "version.aligned"][0]
            self.assertEqual(aligned.status, lg.FAIL, aligned.detail)

    def test_unreachable_candidate_is_unknown(self):
        with health_server(win_payload("4c29f40")) as url_a:
            candidates = [
                lg.Candidate("unicom", url_a, probe=lg.probe_health(url_a)),
                lg.Candidate("dead", "http://127.0.0.1:1/v1/health", probe=lg.probe_health("http://127.0.0.1:1/v1/health", timeout=0.2)),
            ]
            checks = lg.version_alignment_checks(candidates)
            reach = [c for c in checks if c.name == "version.reachability"][0]
            self.assertEqual(reach.status, lg.UNKNOWN, reach.detail)


class IdentityTests(unittest.TestCase):
    def test_linux_unicom_is_fail(self):
        with health_server(win_payload(os_name="linux")) as url:
            checks = lg.windows_identity_checks(lg.Candidate("unicom", url, probe=lg.probe_health(url)))
            os_check = [c for c in checks if c.name == "identity.os"][0]
            self.assertEqual(os_check.status, lg.FAIL, os_check.detail)

    def test_posix_child_home_on_windows_is_fail(self):
        payload = win_payload()
        payload["child_home"] = "/tmp"
        payload["pi_agent_dir"] = "/tmp/.pi"
        with health_server(payload) as url:
            checks = lg.windows_identity_checks(lg.Candidate("unicom", url, probe=lg.probe_health(url)))
            for name in ("identity.child_home", "identity.pi_agent_dir"):
                check = [c for c in checks if c.name == name][0]
                self.assertEqual(check.status, lg.FAIL, check.detail)

    def test_alias_identity_is_accepted_read_only(self):
        with health_server(win_payload(name="unicom-win")) as url:
            checks = lg.windows_identity_checks(lg.Candidate("unicom", url, probe=lg.probe_health(url)))
            name_check = [c for c in checks if c.name == "identity.name"][0]
            self.assertEqual(name_check.status, lg.PASS, name_check.detail)
            self.assertIn("reported=unicom-win", name_check.detail)


class CandidateSetTests(unittest.TestCase):
    def test_duplicate_alias_conflict_fails(self):
        with tempfile.TemporaryDirectory() as td:
            path = write_json(
                Path(td) / "backends.json",
                {
                    "backends": [
                        {"name": "unicom", "url": "http://127.0.0.1:1/v1/health"},
                        {"name": "unicom-win", "url": "http://127.0.0.1:2/v1/health"},
                    ]
                },
            )
            _candidates, checks = lg.load_candidates(str(path), timeout=0.2)
            conflict = [c for c in checks if c.name == "candidates.unicom"][0]
            self.assertEqual(conflict.status, lg.FAIL, conflict.detail)
            self.assertIn("alias-conflict", conflict.detail)

    def test_duplicate_names_fail(self):
        with tempfile.TemporaryDirectory() as td:
            path = write_json(
                Path(td) / "backends.json",
                {
                    "backends": [
                        {"name": "unicom", "url": "http://127.0.0.1:1/v1/health"},
                        {"name": "unicom", "url": "http://127.0.0.1:2/v1/health"},
                    ]
                },
            )
            _candidates, checks = lg.load_candidates(str(path), timeout=0.2)
            unique = [c for c in checks if c.name == "candidates.unique"][0]
            self.assertEqual(unique.status, lg.FAIL, unique.detail)


class EndToEndTests(unittest.TestCase):
    def test_aligned_preflight_is_go(self):
        with tempfile.TemporaryDirectory() as td, health_server(win_payload()) as url_a, health_server(win_payload()) as url_b:
            args = fixture(Path(td), unicom_url=url_a, other_url=url_b)
            checks = lg.evaluate(args)
            rc, line = lg.verdict(checks, args.phase)
            self.assertEqual(rc, 0, "\n".join(lg._fmt(c) for c in checks) + "\n" + line)
            self.assertIn("UNICOM-LANE-GATE-GO", line)

    def test_version_mismatch_no_go(self):
        with tempfile.TemporaryDirectory() as td, health_server(win_payload("aaaa111")) as url_a, health_server(win_payload("bbbb222")) as url_b:
            args = fixture(Path(td), unicom_url=url_a, other_url=url_b)
            checks = lg.evaluate(args)
            rc, line = lg.verdict(checks, args.phase)
            self.assertEqual(rc, 2, "\n".join(lg._fmt(c) for c in checks) + "\n" + line)
            self.assertIn("NO-GO", line)

    def test_postflight_without_evidence_is_unknown(self):
        with tempfile.TemporaryDirectory() as td, health_server(win_payload()) as url_a, health_server(win_payload()) as url_b:
            args = fixture(Path(td), unicom_url=url_a, other_url=url_b, phase="post")
            checks = lg.evaluate(args)
            rc, line = lg.verdict(checks, args.phase)
            self.assertEqual(rc, 3, "\n".join(lg._fmt(c) for c in checks) + "\n" + line)
            self.assertIn("UNKNOWN", line)

    def test_postflight_marker_file_passes_parser(self):
        with tempfile.TemporaryDirectory() as td, health_server(win_payload()) as url_a, health_server(win_payload()) as url_b:
            evidence = Path(td) / "evidence.txt"
            evidence.write_text("trace=fixture TRUE-CANARY-PASS\n", encoding="utf-8")
            args = fixture(Path(td), unicom_url=url_a, other_url=url_b, phase="post", evidence=str(evidence))
            checks = lg.evaluate(args)
            rc, line = lg.verdict(checks, args.phase)
            self.assertEqual(rc, 0, "\n".join(lg._fmt(c) for c in checks) + "\n" + line)
            self.assertIn("UNICOM-LANE-GATE-PASS", line)

    def test_fixture_evidence_is_rejected(self):
        with tempfile.TemporaryDirectory() as td, health_server(win_payload()) as url_a, health_server(win_payload()) as url_b:
            evidence = Path(td) / "evidence.txt"
            evidence.write_text("fixture=1 TRUE-CANARY-PASS\n", encoding="utf-8")
            args = fixture(Path(td), unicom_url=url_a, other_url=url_b, phase="post", evidence=str(evidence))
            checks = lg.evaluate(args)
            rc, line = lg.verdict(checks, args.phase)
            self.assertEqual(rc, 2, "\n".join(lg._fmt(c) for c in checks) + "\n" + line)
            self.assertIn("canary.evidence", line)

    def test_cli_no_config_is_unknown_rc3(self):
        proc = subprocess.run(
            [sys.executable, str(ROOT / "harness" / "unicom_lane_gate.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertIn("UNICOM-LANE-GATE-UNKNOWN", proc.stdout)

    def test_cli_go_with_real_http(self):
        with tempfile.TemporaryDirectory() as td, health_server(win_payload()) as url_a, health_server(win_payload()) as url_b:
            args = fixture(Path(td), unicom_url=url_a, other_url=url_b)
            proc = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "harness" / "unicom_lane_gate.py"),
                    "--backends",
                    args.backends,
                    "--sched",
                    args.sched,
                    "--token-file",
                    args.token_file,
                    "--probe-spec",
                    args.probe_spec,
                    "--remote-spec",
                    args.remote_spec,
                    "--timeout-s",
                    "2",
                    "--json",
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            doc = json.loads(proc.stdout)
            self.assertEqual(doc["rc"], 0)
            self.assertIn("UNICOM-LANE-GATE-GO", doc["verdict"])
            self.assertNotIn("not-a-real-token", proc.stdout)

    def test_url_redaction_never_leaks_userinfo(self):
        safe = lg._safe_url("http://user:secret@127.0.0.1:8101/v1/health")
        self.assertNotIn("secret", safe)
        self.assertNotIn("user", safe)
        self.assertIn("127.0.0.1:8101", safe)


if __name__ == "__main__":
    unittest.main()
