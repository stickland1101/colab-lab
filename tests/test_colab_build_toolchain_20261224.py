import hashlib
import io
import json
import os
import re
import sys
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import colab_templates as ct
import executor_lease as el
import provider_bootstrap as pb


def _colab_defs(tmp_path):
    script = ct._BOOTSTRAP_TEMPLATE.split("\nassert_cpu()\n", 1)[0]
    mapping = {
        "TOOLCHAIN_INSTALL_DIR": repr("/opt/toolchain"),
        "TOOLCHAIN_VERSION": repr("2026.12.24"),
        "TOOLCHAIN_ENABLED": repr(True),
        "TOOLCHAIN_BUNDLE_URL": repr("https://example.com/bundle.tar.gz"),
        "TOOLCHAIN_BUNDLE_SHA256_AMD64": repr("a" * 64),
        "TOOLCHAIN_BUNDLE_SHA256_ARM64": repr("a" * 64),
        "TOOLCHAIN_TOOLS": repr({"go": "1.27.5"}),
    }
    script = re.sub(r"@@([A-Z0-9_]+)@@", lambda m: mapping.get(m.group(1), repr("")), script)
    ns = {"__name__": "bootstrap_fake"}
    exec(compile(script, "<colab>", "exec"), ns)
    return ns


def _make_tarball(payload_bytes=b"tool"):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        ti = tarfile.TarInfo(name="bin/go")
        ti.size = len(payload_bytes)
        ti.mode = 0o755
        tf.addfile(ti, io.BytesIO(payload_bytes))
    return buf.getvalue()


def test_bundle_sha_mismatch_degrades(tmp_path):
    payload = _make_tarball(b"wrong")
    want = "a" * 64
    actual = hashlib.sha256(payload).hexdigest()
    assert actual != want
    ns = _colab_defs(tmp_path)
    ns["TOOLCHAIN_BUNDLE_SHA256_AMD64"] = want
    ns["TOOLCHAIN_BUNDLE_SHA256_ARM64"] = want

    calls = []

    def fake_download(url):
        calls.append(url)
        return payload

    ns["_download"] = fake_download
    state = ns["ensure_toolchain"]()
    assert "sha-mismatch" in state
    assert ns["BUILD_READY"] is False


def test_bundle_ok_installs(tmp_path):
    payload = _make_tarball(b"good")
    want = hashlib.sha256(payload).hexdigest()
    ns = _colab_defs(tmp_path)
    ns["TOOLCHAIN_BUNDLE_SHA256_AMD64"] = want
    ns["TOOLCHAIN_BUNDLE_SHA256_ARM64"] = want

    def fake_download(url):
        return payload

    ns["_download"] = fake_download
    state = ns["ensure_toolchain"]()
    assert state.startswith("installed:")
    assert ns["BUILD_READY"] is True
    assert "/opt/toolchain/bin" in ns["os"].environ.get("PATH", "")


def test_capability_assembly():
    cfg = el.LeaseConfig()
    cap = el.build_build_capability(cfg, toolchain_state="installed:x", cpu=2, mem=100, disk_free=200, ready=True)
    assert cap["go"] == cfg.go_version
    assert cap["cpu"] == 2
    assert cap["mem"] == 100
    assert cap["disk_free"] == 200
    assert cap["ready"] is True
    assert set(["go", "crane", "ko", "node", "cpu", "mem", "disk_free", "ready"]).issubset(cap.keys())


def test_old_payload_compat():
    payload = {"foo": "bar", "unknown": 1, "build": {"go": "1", "ready": False}}
    out = el.parse_registration_payload(payload)
    assert out["foo"] == "bar"
    assert "build" in out


def test_toolchain_json_exists():
    p = ROOT / "harness" / "toolchain.json"
    assert p.is_file()
    doc = json.loads(p.read_text())
    assert "tools" in doc or "tool_versions" in doc or "versions" in doc
