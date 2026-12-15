#!/usr/bin/env python3
"""执行端安装控制回测：``__EXECUTOR_UNITS__`` 原始行闭环补测（2026-12-15 lane）。

背景：703a323（``fix/executor-units-line-20261215``，已合 beta@dab7ddf 起）
补齐了 bootstrap 原始证据行 ``__EXECUTOR_UNITS__=<json>`` 与同目录
``evidence.line`` 旁路落盘，但既有覆盖仍有三个缺口，本文件补上：

1. ``units_evidence_payload`` 的纯函数边界：image / runtime(config-dir|env) /
   fallback 三态 ``source_kind`` 映射、fallback 优先级、overlay 透传，
   以及 origin 为纯字符串 / None / 空 dict（loader 的历史兼容路径）时
   ``source``/``source_kind`` 为空串但结构不崩；单元缺 ``name`` 时
   ``unit_names`` 占位空串而 ``unit_count`` 仍按清单长度；
2. ``evidence.line`` 写失败不阻断装载：落盘失败只让
   ``evidence_line_ok=False``（state.json 与返回值同源），stdout 原始行
   与 ``evidence.json["evidence_line"]`` 仍照常产出，``fatal`` 为空；
3. bootstrap 端到端原始行：真实 ``build_bootstrap`` 渲染 → 执行嵌入段 →
   ``colab_templates.run_executor_units`` → ``ExecutorLoader.install``
   恰好发出一条 ``__EXECUTOR_UNITS__={...}`` 行，行内
   source/source_kind/config_source/config_path 与控制面渲染的
   ``EXECUTOR_CONFIG_ORIGIN`` 一致，且与 ``evidence.json`` /
   ``evidence.line`` / ``state.json`` 三处落盘物逐字同源。

全部离线：installer 用桩，只写 tmp_path，不碰真实 ``/work/.executor``，
不读运行时 ``executor.yaml`` 真实文件，不联网。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import executor_loader as ex  # noqa: E402

MANIFEST_ROOT = ROOT / "harness" / "executor" / "manifests"
ORIGIN_IMAGE = {"path": "/app/executor.yaml", "source": "image"}


def _config_text() -> str:
    return json.dumps({
        "version": 1,
        "default_profile": "default",
        "profiles": {
            "default": {
                "default_model": "pi/1.8.0",
                "agents": [{"manifest": "agents/pi.json"}],
                "artifacts": [{"manifest": "artifacts/pi-acp-pkg.json"}],
            }
        },
    })


def _installers():
    return {
        "npm": lambda _u, _f: "installed:1.8.0",
        "artifact": lambda _u, _f: "downloaded",
        "unavailable": lambda _u, _f: "unavailable",
    }


def _loader(config_dir: Path, origin) -> ex.ExecutorLoader:
    text = _config_text()
    return ex.ExecutorLoader(
        text,
        config_dir=config_dir,
        manifests=ex.collect_manifest_files(
            text, config_dir=ROOT, manifest_root=MANIFEST_ROOT
        ),
        origin=origin,
    )


def _units_lines(lines: list[str]) -> list[str]:
    return [line for line in lines if line.startswith(ex.EVIDENCE_MARKER + "=")]


def _parse(line: str) -> dict:
    return json.loads(line[len(ex.EVIDENCE_MARKER) + 1:])


# ── 1. units_evidence_payload 纯函数边界 ─────────────────────────────────────


def test_payload_source_kind_mapping_image_runtime_fallback():
    units = [{"name": "pi", "status": "ok"}]

    image = ex.units_evidence_payload("default", units, ORIGIN_IMAGE)
    assert image["source"] == image["config_source"] == "image"
    assert image["source_kind"] == "image"
    assert image["config_path"] == "/app/executor.yaml"
    assert "fallback" not in image and "overlay_root" not in image

    for source in ("config-dir", "env"):
        runtime = ex.units_evidence_payload(
            "default", units, {"path": "/cfg/executor.yaml", "source": source}
        )
        assert runtime["source"] == runtime["config_source"] == source
        assert runtime["source_kind"] == "runtime"

    fallback_origin = {
        "path": "/app/executor.yaml",
        "source": "image-fallback",
        "fallback": {"path": "/cfg/executor.yaml", "source": "config-dir",
                     "reason": "ConfigError: boom"},
        "overlay_root": "/cfg/manifests",
    }
    fb = ex.units_evidence_payload("default", units, fallback_origin)
    assert fb["source_kind"] == "fallback"
    assert fb["fallback"]["source"] == "config-dir"
    assert fb["overlay_root"] == "/cfg/manifests"

    # fallback 对象在场时优先于 source 的任何取值（含误标 image）。
    precedence = ex.units_evidence_payload(
        "default", units,
        {"path": "/app/executor.yaml", "source": "image",
         "fallback": {"path": "/x", "source": "config-dir", "reason": "r"}},
    )
    assert precedence["source_kind"] == "fallback"


def test_payload_legacy_and_empty_origin_do_not_crash():
    units = [{"name": "pi"}, {"status": "ok"}]  # 第二项缺 name

    legacy = ex.units_evidence_payload("default", units, "/app/executor.yaml")
    assert legacy["config_path"] == "/app/executor.yaml"
    assert legacy["source"] == legacy["config_source"] == ""
    assert legacy["source_kind"] == ""
    assert legacy["profile"] == "default"
    assert legacy["unit_count"] == 2
    assert legacy["unit_names"] == ["pi", ""]

    for origin in (None, {}, ""):
        empty = ex.units_evidence_payload("default", units, origin)
        assert empty["config_path"] == ""
        assert empty["source"] == empty["source_kind"] == ""
        assert empty["unit_count"] == 2


def test_evidence_line_is_single_line_roundtrippable_json():
    """单元 detail 含换行/引号/中文时，原始行仍是一行且可无损解析。"""
    units = [{"name": "pi", "status": "ok",
              "detail": "line1\nline2 \"quoted\" 中文解析失败"}]
    payload = ex.units_evidence_payload("default", units, ORIGIN_IMAGE)
    line = ex.EVIDENCE_MARKER + "=" + json.dumps(payload, sort_keys=True)
    assert line.startswith("__EXECUTOR_UNITS__={")
    assert "\n" not in line and "\r" not in line
    assert _parse(line) == payload


# ── 2. evidence.line 写失败不阻断装载 ────────────────────────────────────────


def test_persist_evidence_line_direct_success_and_failure(tmp_path: Path):
    line = '__EXECUTOR_UNITS__={"profile": "default"}'
    target = tmp_path / ex.EVIDENCE_LINE_FILE_NAME
    assert ex._persist_evidence_line(target, line) is True
    assert target.read_text(encoding="utf-8") == line + "\n"
    assert [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []

    blocked = tmp_path / "blocked"
    blocked.mkdir()
    assert ex._persist_evidence_line(blocked, line) is False  # 不抛异常


def test_evidence_line_write_failure_degrades_without_blocking(
    tmp_path: Path, monkeypatch
):
    lines: list[str] = []
    real = ex._atomic_write_text

    def flaky(path, text, **kw):
        if Path(path).name == ex.EVIDENCE_LINE_FILE_NAME:
            raise OSError("state dir read-only")
        return real(path, text, **kw)

    monkeypatch.setattr(ex, "_atomic_write_text", flaky)
    result = _loader(tmp_path, ORIGIN_IMAGE).install(
        "default",
        installers=_installers(),
        facts={"node_version": "22.23.4"},
        state_path=tmp_path / "state.json",
        emit=lines.append,
    )

    # 装载不阻断：单元 ok、fatal 空、evidence.json照常落盘。
    assert result["fatal"] == []
    assert {u["name"]: u["status"] for u in result["units"]}["pi"] == "ok"
    assert result["evidence_ok"] is True
    assert result["evidence_line_ok"] is False
    assert not (tmp_path / ex.EVIDENCE_LINE_FILE_NAME).exists()

    # stdout 原始行仍恰好一条，且与 evidence.json 同源。
    units_lines = _units_lines(lines)
    assert len(units_lines) == 1
    doc = json.loads((tmp_path / ex.EVIDENCE_FILE_NAME).read_text(encoding="utf-8"))
    assert doc["evidence_line"] == units_lines[0]
    assert _parse(units_lines[0])["source_kind"] == "image"

    # state.json 同步记录降级位（事后回测靠它发现旁路缺失，不靠猜）。
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["evidence_line_ok"] is False
    assert state["evidence_line_path"] == str(tmp_path / ex.EVIDENCE_LINE_FILE_NAME)


# ── 3. bootstrap 端到端：渲染 → 嵌入段 → run_executor_units → 原始行 ─────────


def test_bootstrap_end_to_end_emits_single_units_line_with_origin(
    tmp_path: Path, capsys, monkeypatch
):
    import executor_lease as el

    monkeypatch.setenv("COLAB_LAB_CONFIG", str(tmp_path / "cfg-empty"))
    origin = el._executor_render_values(el.LeaseConfig())["EXECUTOR_CONFIG_ORIGIN"]
    code = el.build_bootstrap(el.LeaseConfig(), "offline-probe-no-token")
    assert "@@" not in code  # 占位符全部渲染（含 EXECUTOR_CONFIG_ORIGIN）

    script = code.split("\nassert_cpu()\n", 1)[0]
    ns: dict = {"__name__": "executor_units_backtest_probe"}
    exec(compile(script, "<executor-units-backtest-probe>", "exec"), ns)  # noqa: S102
    ns["EXECUTOR_STATE_DIR"] = str(tmp_path)
    ns["executor_installers"] = _installers
    ns["npm_cache_dir"] = lambda: str(tmp_path / "cache" / "npm")

    result = ns["run_executor_units"]("22.23.4")
    out = capsys.readouterr().out.splitlines()
    units_lines = _units_lines(out)
    assert len(units_lines) == 1, out
    line = units_lines[0]
    payload = _parse(line)

    # 行内来源三字段与控制面渲染值一致（code path: _executor_bundle origin
    # → EXECUTOR_CONFIG_ORIGIN → _executor_loader → install emit）。
    assert payload["profile"] == result["profile"]
    assert payload["source"] == origin["source"]
    assert payload["config_source"] == origin["source"]
    assert payload["config_path"] == origin["path"]
    expected_kind = (
        "fallback" if origin.get("fallback")
        else "image" if origin["source"] == "image"
        else "runtime" if origin["source"]
        else ""
    )
    assert payload["source_kind"] == expected_kind
    assert payload["unit_names"] == [u["name"] for u in result["units"]]
    assert payload["unit_count"] == len(result["units"]) == len(payload["units"])

    # 三处落盘与 stdout 原始行逐字同源。
    doc = json.loads((tmp_path / ex.EVIDENCE_FILE_NAME).read_text(encoding="utf-8"))
    assert doc["evidence_line"] == line
    assert doc["evidence_line_path"] == str(tmp_path / ex.EVIDENCE_LINE_FILE_NAME)
    assert (tmp_path / ex.EVIDENCE_LINE_FILE_NAME).read_text(
        encoding="utf-8"
    ) == line + "\n"
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["evidence_line_ok"] is True
    assert state["evidence_line_path"] == str(tmp_path / ex.EVIDENCE_LINE_FILE_NAME)
    assert result["evidence_line_ok"] is True
    assert result["fatal"] == []
