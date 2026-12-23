#!/usr/bin/env python3
"""unicom_accept.py：只读验收的 PASS/BLOCKED/UNKNOWN 口径。"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import unicom_accept as ua  # noqa: E402


class _Relay(BaseHTTPRequestHandler):
    payload: dict = {"os": "windows", "ok": True}
    code = 200

    def do_GET(self):  # noqa: N802 - http.server 约定
        body = json.dumps(self.payload).encode()
        self.send_response(self.code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # 静默测试日志
        pass


class _CodegAPI(BaseHTTPRequestHandler):
    """codeg 只读 API 的 loopback stub；记录每一次请求。"""

    payload: object = []
    code = 200
    requests: list = []

    def do_POST(self):  # noqa: N802 - http.server 约定
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length)
        type(self).requests.append(
            ("POST", self.path, self.headers.get("Authorization"), body)
        )
        if self.path != "/api/acp_list_agents":
            self.send_response(404)
            self.end_headers()
            return
        raw = json.dumps(self.payload).encode()
        self.send_response(self.code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):  # noqa: N802 - http.server 约定
        type(self).requests.append(("GET", self.path, None, b""))
        self.send_response(405)
        self.end_headers()

    def log_message(self, *args):  # 静默测试日志
        pass


class UnicomAcceptTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = Path(self._tmp.name)
        self.servers: list[ThreadingHTTPServer] = []

    def tearDown(self):
        for srv in self.servers:
            srv.shutdown()
            srv.server_close()
        self._tmp.cleanup()

    # ---- helpers -------------------------------------------------------
    def write(self, name: str, doc) -> str:
        p = self.base / name
        if isinstance(doc, (dict, list)):
            p.write_text(json.dumps(doc))
        else:
            p.write_text(str(doc))
        return str(p)

    def token(self, mode: int = 0o600, data: bytes = b"secret-token-value") -> str:
        p = self.base / "unicom.token"
        p.write_bytes(data)
        p.chmod(mode)
        return str(p)

    def spec(self, name: str, args: list[str]) -> str:
        return self.write(
            name,
            {
                "name": name,
                "spec": {"binary": {"windows-x86_64": {"cmd": "acp-remote", "args": args}}},
            },
        )

    def backends(self, *, roots_key: str = "unicom", entry_roots: bool = False, extra=None) -> str:
        entry = {
            "name": "unicom",
            "url": "http://127.0.0.1:19024",
            "kind": "resident",
            "priority": 200,
            "session": True,
            "exec": True,
            "max_concurrent": 4,
            "token_file": str(self.base / "unicom.token"),
        }
        if entry_roots:
            entry["allowed_roots"] = [r"C:\work"]
        if extra:
            entry.update(extra)
        return self.write(
            "backends.json",
            {
                "version": 1,
                "backends": [entry],
                "allowed_roots": {roots_key: [r"C:\work", r"C:\Windows\Temp"]},
            },
        )

    def relay(self, payload: dict, code: int = 200) -> str:
        handler = type("Handler", (_Relay,), {"payload": payload, "code": code})
        srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.servers.append(srv)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{srv.server_port}/v1/health"

    def codeg_api(self, payload, code: int = 200):
        seen: list = []
        handler = type(
            "Handler", (_CodegAPI,), {"payload": payload, "code": code, "requests": seen}
        )
        srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.servers.append(srv)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{srv.server_port}", seen

    def status(self, checks, name: str) -> str:
        return next(c.status for c in checks if c.name == name)

    # ---- backends ------------------------------------------------------
    def test_backends_valid_top_level(self):
        checks = ua.check_backends(self.backends())
        self.assertEqual(self.status(checks, "backends.allowed-roots"), ua.PASS)
        self.assertEqual(self.status(checks, "backends.fields"), ua.PASS)

    def test_backends_entry_level_roots_rejected(self):
        checks = ua.check_backends(self.backends(entry_roots=True))
        self.assertEqual(self.status(checks, "backends.allowed-roots"), ua.BLOCKED)

    def test_backends_top_level_key_mismatch(self):
        checks = ua.check_backends(self.backends(roots_key="unicom-win"))
        self.assertEqual(self.status(checks, "backends.allowed-roots"), ua.BLOCKED)

    def test_backends_alias_conflict(self):
        doc = json.loads(Path(self.backends()).read_text())
        doc["backends"].append({**doc["backends"][0], "name": "unicom-win"})
        checks = ua.check_backends(self.write("conflict.json", doc))
        self.assertEqual(self.status(checks, "backends.unicom-entry"), ua.BLOCKED)

    # ---- backends isolation -------------------------------------------
    def test_backends_isolation_clean(self):
        doc = json.loads(Path(self.backends()).read_text())
        doc["backends"].append(
            {
                "name": "colab",
                "url": "http://127.0.0.1:18080",
                "token_file": str(self.base / "colab.token"),
            }
        )
        iso = ua.check_backends_isolation(self.write("iso-ok.json", doc))
        self.assertEqual(iso.status, ua.PASS, iso.detail)

    def test_backends_isolation_shared_url_and_token_blocked(self):
        doc = json.loads(Path(self.backends()).read_text())
        doc["backends"].append(
            {
                "name": "colab",
                "url": doc["backends"][0]["url"],
                "token_file": doc["backends"][0]["token_file"],
            }
        )
        iso = ua.check_backends_isolation(self.write("iso-shared.json", doc))
        self.assertEqual(iso.status, ua.BLOCKED)
        self.assertIn("url-shared-with=colab", iso.detail)
        self.assertIn("token-shared-with=colab", iso.detail)

    def test_backends_isolation_alias_roots_key_blocked(self):
        doc = json.loads(Path(self.backends()).read_text())
        doc["allowed_roots"]["unicom-win"] = [r"C:\work", r"C:\Windows\Temp"]
        iso = ua.check_backends_isolation(self.write("iso-alias.json", doc))
        self.assertEqual(iso.status, ua.BLOCKED)
        self.assertIn("alias-roots-key=unicom-win", iso.detail)

    def test_backends_isolation_shared_roots_blocked(self):
        doc = json.loads(Path(self.backends()).read_text())
        doc["allowed_roots"]["colab"] = list(doc["allowed_roots"]["unicom"])
        iso = ua.check_backends_isolation(self.write("iso-roots.json", doc))
        self.assertEqual(iso.status, ua.BLOCKED)
        self.assertIn("allowed-roots-shared-with=colab", iso.detail)

    # ---- token ---------------------------------------------------------
    def test_token_never_read_and_mode_enforced(self):
        good = ua.check_token_file(self.token())
        self.assertEqual(good.status, ua.PASS)
        self.assertNotIn("secret-token-value", good.detail)
        self.assertEqual(ua.check_token_file(self.token(mode=0o644)).status, ua.BLOCKED)
        self.assertEqual(
            ua.check_token_file(self.token(data=b"x" * (ua.TOKEN_MAX_SIZE + 1))).status,
            ua.BLOCKED,
        )

    # ---- sched ---------------------------------------------------------
    def test_sched_unicom_alias_rejected(self):
        path = self.write("sched.json", {"routing": {"order": ["agent", "unicom"]}})
        self.assertEqual(ua.check_sched(path).status, ua.BLOCKED)

    def test_sched_clean(self):
        path = self.write("sched.json", {"routing": {"order": ["colab", "kaggle"]}})
        self.assertEqual(ua.check_sched(path).status, ua.PASS)

    # ---- specs ---------------------------------------------------------
    def test_probe_spec_ok_and_fallback_rejected(self):
        ok = ua.check_spec(self.spec("ok.json", ["-backend", "unicom-win"]), label="p", expect="unicom")
        self.assertEqual(ok.status, ua.PASS)
        bad = ua.check_spec(
            self.spec("bad.json", ["-backend", "unicom-win", "-fallback"]),
            label="p",
            expect="unicom",
        )
        self.assertEqual(bad.status, ua.BLOCKED)

    def test_remote_pin(self):
        colab = ua.check_spec(
            self.spec("pin.json", ["-backend", "colab"]), label="r", expect="colab"
        )
        self.assertEqual(colab.status, ua.PASS)
        auto = ua.check_spec(
            self.spec("auto.json", ["-backend", "auto"]), label="r", expect="colab"
        )
        self.assertEqual(auto.status, ua.BLOCKED)

    # ---- installed_version --------------------------------------------
    def codeg_agents(self, probe=None, remote=None, drop=()) -> str:
        rows = [
            {
                "agent_type": "custom:pi-unicom-probe",
                "registry_id": "pi-unicom-probe",
                "enabled": True,
                "installed_version": probe,
            },
            {
                "agent_type": "custom:pi-remote",
                "registry_id": "pi-remote",
                "enabled": True,
                "installed_version": remote,
            },
        ]
        rows = [row for row in rows if row["registry_id"] not in drop]
        return self.write("codeg-agents.json", rows)

    def agent_status(self, *, exists=True, version="0.1.0", failure=None) -> str:
        row = {
            "backend": "unicom-win",
            "adapter": "pi-unicom-probe",
            "exists": exists,
            "version": version,
        }
        if failure:
            row["failure"] = failure
        return self.write(
            "agent-status.json",
            {
                "updated": 0,
                "agents": [
                    {
                        "registry_id": "pi-unicom-probe",
                        "registration": "loaded",
                        "remote": [row],
                    }
                ],
            },
        )

    def test_codeg_installed_version_null_is_blocked_not_pass(self):
        checks = ua.check_codeg_agents(self.codeg_agents())
        self.assertEqual(self.status(checks, "installed.codeg-pi-unicom-probe"), ua.BLOCKED)
        self.assertEqual(self.status(checks, "installed.codeg-pi-remote"), ua.BLOCKED)
        self.assertIn("null", checks[0].detail)
        self.assertIn("MASK", checks[0].detail.upper())

    def test_codeg_api_readonly_null_blocked(self):
        url, seen = self.codeg_api(
            [
                {"agent_type": "custom:pi-unicom-probe", "installed_version": None},
                {"agent_type": "custom:pi-remote", "installed_version": None},
            ]
        )
        checks = ua.check_codeg_agents_api(url, token="api-secret")
        self.assertEqual(self.status(checks, "installed.codeg-pi-unicom-probe"), ua.BLOCKED)
        self.assertEqual(self.status(checks, "installed.codeg-pi-remote"), ua.BLOCKED)
        self.assertEqual([row[:2] for row in seen], [("POST", "/api/acp_list_agents")])
        self.assertEqual(seen[0][2], "Bearer api-secret")
        self.assertNotIn("api-secret", " ".join(c.detail for c in checks))

    def test_codeg_api_aligned_pass_and_mismatch_blocked(self):
        url, seen = self.codeg_api(
            [
                {"agent_type": "custom:pi-unicom-probe", "installed_version": "0.1.0"},
                {"agent_type": "custom:pi-remote", "installed_version": "0.1.0"},
            ]
        )
        checks = ua.check_codeg_agents_api(url, token="t", expect="0.1.0")
        self.assertEqual(self.status(checks, "installed.codeg-pi-unicom-probe"), ua.PASS)
        bad = ua.check_codeg_agents_api(url, token="t", expect="0.2.0")
        self.assertEqual(self.status(bad, "installed.codeg-pi-unicom-probe"), ua.BLOCKED)
        self.assertEqual(len(seen), 2)

    def test_codeg_api_http_error_and_bad_json_blocked(self):
        url, _ = self.codeg_api({"error": "boom"}, code=500)
        self.assertEqual(ua.check_codeg_agents_api(url, token="t")[0].status, ua.BLOCKED)
        url, _ = self.codeg_api("not-a-rows-shape")
        self.assertEqual(ua.check_codeg_agents_api(url, token="t")[0].status, ua.BLOCKED)

    def test_codeg_api_non_loopback_and_missing_token_blocked(self):
        non_loopback = ua.check_codeg_agents_api("http://10.0.0.1:3080", token="t")
        self.assertEqual(non_loopback[0].status, ua.BLOCKED)
        self.assertIn("loopback", non_loopback[0].detail)
        url, seen = self.codeg_api([])
        missing = ua.check_codeg_agents_api(url, token_file=str(self.base / "absent.token"))
        self.assertEqual(missing[0].status, ua.BLOCKED)
        self.assertEqual(seen, [])

    def test_codeg_installed_version_aligned_pass_and_mismatch_blocked(self):
        path = self.codeg_agents(probe="0.1.0", remote="0.1.0")
        checks = ua.check_codeg_agents(path, "0.1.0")
        self.assertEqual(self.status(checks, "installed.codeg-pi-unicom-probe"), ua.PASS)
        self.assertEqual(self.status(checks, "installed.codeg-pi-remote"), ua.PASS)
        bad = ua.check_codeg_agents(path, "0.2.0")
        self.assertEqual(self.status(bad, "installed.codeg-pi-unicom-probe"), ua.BLOCKED)

    def test_codeg_installed_version_missing_agent_blocked(self):
        checks = ua.check_codeg_agents(self.codeg_agents("0.1.0", "0.1.0", drop=("pi-remote",)))
        self.assertEqual(self.status(checks, "installed.codeg-pi-remote"), ua.BLOCKED)

    def test_agent_status_remote_adapter_verdicts(self):
        self.assertEqual(ua.check_agent_status(self.agent_status())[0].status, ua.PASS)
        self.assertEqual(
            ua.check_agent_status(self.agent_status(exists=False))[0].status, ua.BLOCKED
        )
        self.assertEqual(ua.check_agent_status(self.agent_status(version=""))[0].status, ua.UNKNOWN)
        self.assertEqual(
            ua.check_agent_status(self.agent_status(failure="timeout"))[0].status, ua.UNKNOWN
        )

    # ---- relay ---------------------------------------------------------
    def test_relay_windows_pass_linux_blocked(self):
        self.assertEqual(ua.check_relay_health(self.relay({"os": "windows", "ok": True})).status, ua.PASS)
        self.assertEqual(ua.check_relay_health(self.relay({"os": "linux"})).status, ua.BLOCKED)

    def test_relay_unreachable_unknown(self):
        self.assertEqual(
            ua.check_relay_health("http://127.0.0.1:1/v1/health", timeout=0.5).status,
            ua.UNKNOWN,
        )

    # ---- evidence ------------------------------------------------------
    def test_evidence_fixture_rejected_and_real_marker(self):
        fixture = self.write("fixture.txt", "TRUE-CANARY-PASS ... fixture=1\n")
        self.assertEqual(ua.check_evidence(fixture).status, ua.BLOCKED)
        real = self.write("real.txt", "TRUE-CANARY-PASS os=windows backend=unicom\n")
        self.assertEqual(ua.check_evidence(real).status, ua.PASS)

    # ---- CLI -----------------------------------------------------------
    def _cli(self, *args):
        return subprocess.run(
            [sys.executable, str(ROOT / "harness" / "unicom_accept.py"), *args],
            capture_output=True,
            text=True,
            timeout=60,
        )

    def test_cli_no_args_is_unknown_not_pass(self):
        proc = self._cli()
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertIn("UNICOM-ACCEPTANCE-UNKNOWN", proc.stdout)
        self.assertNotIn("UNICOM-ACCEPTANCE-PASS", proc.stdout)

    def test_cli_all_config_and_relay_still_unknown_without_real_evidence(self):
        proc = self._cli(
            "--backends", self.backends(),
            "--token-file", self.token(),
            "--sched", self.write("s.json", {"routing": {"order": ["colab"]}}),
            "--probe-spec", self.spec("p.json", ["-backend", "unicom"]),
            "--remote-spec", self.spec("r.json", ["-backend", "colab"]),
            "--relay-health-url", self.relay({"os": "windows", "ok": True}),
        )
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        self.assertIn("real_canary=UNKNOWN", proc.stdout)

    def test_cli_codeg_api_real_call_unknown_not_pass(self):
        url, seen = self.codeg_api(
            [
                {"agent_type": "custom:pi-unicom-probe", "installed_version": "0.1.0"},
                {"agent_type": "custom:pi-remote", "installed_version": "0.1.0"},
            ]
        )
        token = self.write("codeg.token", "cli-secret")
        proc = self._cli(
            "--backends", self.backends(),
            "--token-file", self.token(),
            "--sched", self.write("s.json", {"routing": {"order": ["colab"]}}),
            "--probe-spec", self.spec("p.json", ["-backend", "unicom"]),
            "--remote-spec", self.spec("r.json", ["-backend", "colab"]),
            "--codeg-api-url", url,
            "--codeg-token-file", token,
            "--expect-installed-version", "0.1.0",
            "--relay-health-url", self.relay({"os": "windows", "ok": True}),
        )
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
        probe_lines = [
            line for line in proc.stdout.splitlines() if "installed.codeg-pi-unicom-probe" in line
        ]
        self.assertEqual(len(probe_lines), 1, proc.stdout)
        self.assertIn("PASS", probe_lines[0])
        self.assertIn("installed_version=0.1.0", probe_lines[0])
        self.assertIn("real_canary=UNKNOWN", proc.stdout)
        self.assertNotIn("cli-secret", proc.stdout + proc.stderr)
        self.assertEqual([row[:2] for row in seen], [("POST", "/api/acp_list_agents")])

    def test_cli_codeg_api_null_is_blocked(self):
        url, _ = self.codeg_api(
            [
                {"agent_type": "custom:pi-unicom-probe", "installed_version": None},
                {"agent_type": "custom:pi-remote", "installed_version": None},
            ]
        )
        token = self.write("codeg.token", "cli-secret")
        proc = self._cli(
            "--codeg-api-url", url,
            "--codeg-token-file", token,
        )
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertIn("installed_version=null", proc.stdout)
        self.assertIn("UNICOM-ACCEPTANCE-BLOCKED", proc.stdout)
        self.assertNotIn("UNICOM-ACCEPTANCE-PASS", proc.stdout)

    def test_cli_pass_only_with_real_marker_evidence(self):
        nginx = self.write(
            "site.conf", "# codeg-ui-sdk-preflight-patch\nsub_filter 'x' 'y';\n"
        )
        proc = self._cli(
            "--backends", self.backends(),
            "--token-file", self.token(),
            "--sched", self.write("s.json", {"routing": {"order": ["colab"]}}),
            "--probe-spec", self.spec("p.json", ["-backend", "unicom"]),
            "--remote-spec", self.spec("r.json", ["-backend", "colab"]),
            "--codeg-agents", self.codeg_agents(probe="0.1.0", remote="0.1.0"),
            "--agent-status", self.agent_status(),
            "--expect-installed-version", "0.1.0",
            "--nginx-site", nginx,
            "--relay-health-url", self.relay({"os": "windows", "ok": True}),
            "--evidence", self.write("e.txt", "TRUE-CANARY-PASS os=windows\n"),
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("UNICOM-ACCEPTANCE-PASS", proc.stdout)


if __name__ == "__main__":
    unittest.main()
