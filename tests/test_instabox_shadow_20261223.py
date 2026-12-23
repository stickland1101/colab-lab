#!/usr/bin/env python3
"""InstaBox executor shadow 接线 + cooldown/relay 稳定性夹具。

切片口径：

* InstaBox 作为 leased 来源接入 ``routing_shadow`` 的候选打分（单点
  ``LEASED_SOURCES``），租约剩余、draining、冷却、relay health 同口径处理；
* cooldown / relay 字段只认实测数字，未知/非法类型保持 UNKNOWN，绝不升成
  PASS，也不把一次 online 粘到下一次 503/bad-json 上；
* shadow 只写 decision log 与 ``applied=false`` 的切流出口；InstaBox
  provider 的 fail-closed 启动门不会被“relay 可达”绕过。
"""

from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import instabox_provider as ib  # noqa: E402
import providers as prov  # noqa: E402
import routing_shadow as rs  # noqa: E402

NOW = 1_800_000_000
FIXTURE = ROOT / "tests" / "fixtures" / "instabox-shadow-20261223.json"


class _RelayHandler(BaseHTTPRequestHandler):
    """本机 relay/8075 夹具：状态码与正文由 server.state 决定。"""

    def do_GET(self):  # noqa: N802 - http.server 约定
        state = self.server.state
        body = state["body"]
        if not isinstance(body, bytes):
            body = str(body).encode()
        self.send_response(int(state["status"]))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class _RelayServer(ThreadingHTTPServer):
    daemon_threads = True


@pytest.fixture
def relay():
    srv = _RelayServer(("127.0.0.1", 0), _RelayHandler)
    srv.state = {"status": 200, "body": b"{}"}
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield srv
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=5)


def relay_url(relay, path: str = "/v1/health") -> str:
    return f"http://127.0.0.1:{relay.server_address[1]}{path}"


def instabox_candidate(**kw) -> rs.Candidate:
    base = dict(
        name="instabox-canary",
        source="instabox",
        cpu_cores=4,
        mem_total_mb=8192,
        mem_avail_mb=4096,
        load1=0.5,
        max_sessions=4,
        sessions=1,
        uptime_s=3600,
        spawn_success=0.9,
        os="linux",
        adapter_fits=True,
        lease_remaining_s=7200,
    )
    base.update(kw)
    return rs.Candidate(**base)


def test_instabox_is_a_leased_source_single_source() -> None:
    assert "instabox" in rs.LEASED_SOURCES
    d = rs.score_candidate(instabox_candidate(), NOW)
    assert "source" not in d.unknown
    assert "lease_remaining=7200s" in d.why
    # 未登记来源仍是 UNKNOWN，不因 instabox 加入而被顺带认领。
    unknown = rs.score_candidate(instabox_candidate(source="not-a-provider"), NOW)
    assert "source" in unknown.unknown


def test_cooldown_fixture_active_vs_expired() -> None:
    active = rs.score_candidate(instabox_candidate(cooldown_until=NOW + 60), NOW)
    expired = rs.score_candidate(instabox_candidate(cooldown_until=NOW - 1), NOW)
    clean = rs.score_candidate(instabox_candidate(), NOW)
    assert "cooldown" in active.downweight
    assert "cooldown" not in expired.downweight
    assert active.stability < expired.stability
    assert active.stability < clean.stability


def test_relay_cooldown_and_lease_fields_are_measured(relay) -> None:
    relay.state.update(
        status=200,
        body=json.dumps(
            {
                "os": "linux",
                "cooldown_until": NOW + 120,
                "lease_remaining_s": 1800,
                "failures": 2,
                "spawn_success": 0.5,
            }
        ).encode(),
    )
    c = rs.candidate_from_entry(
        {"name": "instabox-canary", "kind": "instabox", "url": relay_url(relay)}, 0
    )
    assert c.source == "instabox"
    assert c.cooldown_until == NOW + 120
    assert c.lease_remaining_s == 1800
    d = rs.score_candidate(c, NOW)
    assert "cooldown" in d.downweight
    assert "recent_failures" in d.downweight
    assert "source" not in d.unknown


def test_relay_non_numeric_cooldown_is_not_guessed(relay) -> None:
    relay.state.update(
        status=200,
        body=json.dumps(
            {"os": "linux", "cooldown_until": "soon", "lease_remaining_s": True}
        ).encode(),
    )
    c = rs.candidate_from_entry(
        {"name": "instabox-canary", "kind": "instabox", "url": relay_url(relay)}, 0
    )
    assert c.cooldown_until == 0
    assert c.lease_remaining_s == -1
    d = rs.score_candidate(c, NOW)
    assert "cooldown" not in d.downweight
    assert "lease_remaining" in d.unknown


def test_relay_503_is_downweighted_and_never_online(relay) -> None:
    relay.state.update(status=503, body=b"{}")
    c = rs.candidate_from_entry(
        {"name": "instabox-canary", "kind": "instabox", "url": relay_url(relay)}, 0
    )
    assert c.health == "http-503"
    d = rs.score_candidate(c, NOW)
    assert "health_http-503" in d.downweight
    assert d.candidate.health != "online"


def test_relay_bad_json_is_bad_json(relay) -> None:
    relay.state.update(status=200, body=b"not-json")
    c = rs.candidate_from_entry(
        {"name": "instabox-canary", "kind": "instabox", "url": relay_url(relay)}, 0
    )
    assert c.health == "bad-json"
    assert "health_bad_json" in rs.score_candidate(c, NOW).downweight


def test_relay_flap_sequence_is_not_sticky(relay) -> None:
    sequence = [
        (200, json.dumps({"os": "linux"}).encode()),
        (503, b"{}"),
        (200, b"broken-json"),
        (200, json.dumps({"os": "linux"}).encode()),
    ]
    seen = []
    for status, body in sequence:
        relay.state.update(status=status, body=body)
        c = rs.candidate_from_entry(
            {"name": "instabox-canary", "kind": "instabox", "url": relay_url(relay)}, 0
        )
        seen.append(c.health)
    assert seen == ["online", "http-503", "bad-json", "online"]


def test_unreachable_relay_is_unknown_not_exception() -> None:
    c = rs.candidate_from_entry(
        {"name": "instabox-canary", "kind": "instabox", "url": "http://127.0.0.1:1/v1/health"},
        0,
    )
    assert c.health == "unreachable"
    assert "health_unreachable" in rs.score_candidate(c, NOW).downweight


def test_shadow_exit_is_applied_false_with_instabox_source(relay, tmp_path: Path) -> None:
    relay.state.update(
        status=200,
        body=json.dumps(
            {
                "os": "linux",
                "cooldown_until": NOW + 30,
                "lease_remaining_s": 7200,
                "max_sessions": 4,
                "sessions": 1,
                "spawn_success": 0.9,
            }
        ).encode(),
    )
    doc_in = json.loads(FIXTURE.read_text(encoding="utf-8"))
    entries = doc_in["candidates"]
    entries[0]["url"] = relay_url(relay)
    log = tmp_path / "routing-shadow.jsonl"
    out = tmp_path / "routing-cutover-shadow.json"
    _decisions, doc = rs.run(
        entries,
        decision_log=log,
        shadow_out=out,
        now=NOW,
        trace=doc_in["trace"],
    )
    assert doc["mode"] == "shadow"
    assert doc["applied"] is False
    assert doc["cutover_exit"] == str(out)
    ranked = {row["candidate"]: row for row in doc["ranked"]}
    assert ranked["instabox-canary"]["source"] == "instabox"
    assert "cooldown" in ranked["instabox-canary"]["downweight"]
    rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 2
    assert all(row["mode"] == "shadow" for row in rows)
    assert (out.stat().st_mode & 0o777) == 0o600
    assert (log.stat().st_mode & 0o777) == 0o600


def test_relay_reachable_does_not_bypass_provider_fail_closed(relay) -> None:
    relay.state.update(status=200, body=b'{"ok": true}')
    provider = ib.InstaBoxProvider(endpoint=relay_url(relay, "/"))
    with pytest.raises(prov.ProviderError) as exc:
        provider.start()
    assert "fail-closed" in str(exc.value)


def test_provider_payload_probe_reports_status_only(relay) -> None:
    relay.state.update(status=200, body=b'{"token": "do-not-log"}')
    provider = ib.InstaBoxProvider(controller=object(), endpoint=relay_url(relay, "/"))
    doc = provider.start()
    assert doc["payload"]["http_status"] == 200
    assert doc["payload"]["body_read"] is False
    assert "do-not-log" not in json.dumps(doc)


def test_provider_payload_503_fails_closed(relay) -> None:
    relay.state.update(status=503, body=b"{}")
    provider = ib.InstaBoxProvider(controller=object(), endpoint=relay_url(relay, "/"))
    with pytest.raises(prov.ProviderError) as exc:
        provider.start()
    assert "fail-closed" in str(exc.value)
