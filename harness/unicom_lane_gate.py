#!/usr/bin/env python3
"""unicom lane canary r2: candidate-set + version-alignment minimal gate.

Why this exists: the predecessor ``unicom_accept.py`` can prove a relay answers
``/v1/health`` with ``os=windows``, but it does not align the ``bridge_version``
reported by every candidate, and it does not separate "safe to dispatch one
canary lane" from "the lane really passed".  A relay can look healthy while the
control plane and the Windows executor run different binaries.

This module is deliberately read-only.  It reads ``backends.json`` /
``sched.json`` / custom-agent specs, probes candidate ``/v1/health`` endpoints
with real HTTP GETs (64KiB cap), and ``lstat``s the token file.  It never opens
the token, never writes production config, and never flips the ``-backend
colab`` pin.

Two phases:

``pre`` (default)
    Minimal gate before dispatching one canary lane.  GO requires the unicom
    candidate set to be unambiguous, every reachable candidate to report the
    same non-empty ``bridge_version``, the unicom relay to be Windows, the
    top-level allowed roots to be exact, the token file shape to be valid, the
    probe spec to have one unicom backend without ``-fallback``, and the
    pi-remote spec to remain pinned to colab.
``post``
    Same checks plus real canary evidence.  PASS requires a real
    ``TRUE-CANARY-PASS`` marker and rejects fixture/check-only evidence.

Verdicts are tri-state and never optimistic::

    UNICOM-LANE-GATE-GO       phase=pre  verdict=PASS     rc 0
    UNICOM-LANE-GATE-NO-GO    phase=...  verdict=FAIL     rc 2
    UNICOM-LANE-GATE-UNKNOWN  phase=...  verdict=UNKNOWN  rc 3
    UNICOM-LANE-GATE-PASS     phase=post verdict=PASS     rc 0

``UNKNOWN != PASS``: a missing version, an unreachable relay or an absent
evidence file is UNKNOWN, never a synthetic PASS.

Usage::

    python3 harness/unicom_lane_gate.py \
      --backends ~/.config/bridge/backends.json \
      --sched ~/.config/bridge/sched.json \
      --token-file ~/.config/bridge/unicom.token \
      --probe-spec ~/.local/state/bridge/custom-agent-pi-unicom-probe.json \
      --remote-spec ~/.local/state/bridge/custom-agent-pi-remote.json \
      --expect-bridge-version <aligned-version>

    python3 harness/unicom_lane_gate.py --phase post \
      --evidence /work/unicom-true-canary-<UTC>/evidence.txt ...
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit, urlunsplit

try:  # package import (repo root on sys.path)
    from harness import unicom_accept as ua
except ImportError:  # direct script import (harness/ on sys.path)
    import unicom_accept as ua  # type: ignore[no-redef]

PASS = "PASS"
FAIL = "FAIL"
UNKNOWN = "UNKNOWN"

#: Health responses are capped; a large body is not needed for alignment.
HEALTH_MAX_BYTES = 64 * 1024
#: A version is a short opaque release/commit token, never a free-form blob.
VERSION_MAX_CHARS = 120
#: Windows absolute path: drive-letter or UNC.
WINDOWS_PATH_RE = re.compile(r"^(?:[A-Za-z]:[\\/]|\\\\)")
#: Control characters are stripped from anything printed in a check detail.
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")


@dataclass(frozen=True)
class GateCheck:
    """One named tri-state check.  Advisory checks do not affect the verdict."""

    name: str
    status: str
    detail: str
    required: bool = True


@dataclass
class Probe:
    """Sanitized result of one real HTTP health probe."""

    status: str = "not-probed"  # online / http-N / unreachable / bad-json / not-provided
    doc: dict[str, Any] = field(default_factory=dict)
    error: str = ""
    latency_ms: float = -1.0


@dataclass
class Candidate:
    """One backend entry plus what its health endpoint actually reported."""

    name: str
    url: str
    source: str = "backends"
    probe: Probe = field(default_factory=Probe)

    @property
    def health(self) -> str:
        return self.probe.status

    @property
    def doc(self) -> dict[str, Any]:
        return self.probe.doc

    @property
    def bridge_version(self) -> str:
        value = self.doc.get("bridge_version")
        if not isinstance(value, str):
            return ""
        return _short(value.strip(), VERSION_MAX_CHARS)

    @property
    def os_name(self) -> str:
        value = self.doc.get("os")
        return value.strip().lower() if isinstance(value, str) else ""

    @property
    def reported_name(self) -> str:
        value = self.doc.get("name")
        return value.strip() if isinstance(value, str) else ""

    @property
    def child_home(self) -> str:
        value = self.doc.get("child_home")
        return value.strip() if isinstance(value, str) else ""

    @property
    def pi_agent_dir(self) -> str:
        value = self.doc.get("pi_agent_dir")
        return value.strip() if isinstance(value, str) else ""

    @property
    def display(self) -> str:
        return f"{self.name}@{_safe_url(self.url)}"

    @property
    def version_text(self) -> str:
        return self.bridge_version or "<none>"


def _short(text: str, limit: int = 120) -> str:
    """Make an operator-supplied value safe for one log line."""
    clean = _CONTROL_RE.sub("?", str(text)).replace("\n", " ").replace("\r", " ")
    return clean if len(clean) <= limit else clean[: limit - 3] + "..."


def _safe_url(url: str) -> str:
    """Drop userinfo so no credential can ever reach a log or report."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return "<invalid-url>"
    host = parts.hostname or ""
    if parts.port:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def _load_json(path: Path) -> tuple[Any, str | None]:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh), None
    except OSError as exc:
        return None, f"unreadable: {type(exc).__name__}"
    except ValueError as exc:
        return None, f"invalid-json: {type(exc).__name__}"


def iter_backends(doc: Any) -> Iterable[tuple[str, dict]]:
    """Yield (name, entry) from the two accepted backends.json shapes."""
    entries = doc.get("backends") if isinstance(doc, dict) else None
    if isinstance(entries, list):
        for entry in entries:
            if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                yield entry["name"], entry
    elif isinstance(entries, dict):
        for name, entry in entries.items():
            if isinstance(entry, dict):
                yield str(name), entry


def probe_health(url: str | None, timeout: float = 3.0) -> Probe:
    """Really GET a health URL.  Failure is a status, not an exception."""
    if not url:
        return Probe(status="not-provided")
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - operator URL
            code = resp.getcode()
            body = resp.read(HEALTH_MAX_BYTES)
    except urllib.error.HTTPError as exc:
        return Probe(status=f"http-{exc.code}", error=type(exc).__name__)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Probe(status="unreachable", error=type(exc).__name__)
    if code != 200:
        return Probe(status=f"http-{code}")
    try:
        doc = json.loads(body)
    except ValueError:
        return Probe(status="bad-json")
    if not isinstance(doc, dict):
        return Probe(status="bad-json", error="not-object")
    return Probe(status="online", doc=doc)


def load_candidates(
    backends_path: str | None,
    *,
    relay_override: str = "",
    timeout: float = 3.0,
) -> tuple[list[Candidate], list[GateCheck]]:
    """Build the candidate set from backends.json and probe every URL."""
    checks: list[GateCheck] = []
    if not backends_path:
        return [], [GateCheck("candidates.file", UNKNOWN, "not-provided")]
    path = Path(backends_path).expanduser()
    doc, err = _load_json(path)
    if err:
        return [], [GateCheck("candidates.file", UNKNOWN, f"{path} {err}")]
    if not isinstance(doc, dict):
        return [], [GateCheck("candidates.file", FAIL, "top-level-not-object")]
    entries = list(iter_backends(doc))
    if not entries:
        return [], [GateCheck("candidates.file", FAIL, f"{path} no-backend-entries")]

    names = [name for name, _ in entries]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        checks.append(GateCheck("candidates.unique", FAIL, "duplicate-names=" + ",".join(duplicates)))
    else:
        checks.append(GateCheck("candidates.unique", PASS, f"entries={len(entries)}"))

    aliases = [(name, entry) for name, entry in entries if name in ua.UNICOM_ALIASES]
    if not aliases:
        checks.append(GateCheck("candidates.unicom", FAIL, "missing"))
    elif len(aliases) > 1:
        checks.append(
            GateCheck(
                "candidates.unicom",
                FAIL,
                "alias-conflict names=" + ",".join(sorted(name for name, _ in aliases)),
            )
        )
    else:
        name, _entry = aliases[0]
        if name == ua.CANONICAL_UNICOM:
            checks.append(GateCheck("candidates.unicom", PASS, f"name={name}"))
        else:
            checks.append(
                GateCheck(
                    "candidates.unicom",
                    UNKNOWN,
                    f"read-only-alias={name} canonical={ua.CANONICAL_UNICOM} (no write)",
                )
            )

    out: list[Candidate] = []
    for name, entry in entries:
        url = entry.get("url")
        url = url.strip() if isinstance(url, str) else ""
        if name in ua.UNICOM_ALIASES and relay_override:
            url = relay_override
        if not url:
            out.append(Candidate(name=name, url="", probe=Probe(status="not-provided")))
            continue
        out.append(Candidate(name=name, url=url, probe=probe_health(url, timeout=timeout)))
    return out, checks


def version_alignment_checks(
    candidates: list[Candidate],
    *,
    expect_version: str = "",
) -> list[GateCheck]:
    """Every reachable candidate must report one aligned, non-empty version.

    This is the fail-first gap over the predecessor health check: a relay can
    answer ``200 os=windows`` while reporting a different ``bridge_version``.
    """
    checks: list[GateCheck] = []
    if not candidates:
        return [GateCheck("version.aligned", UNKNOWN, "no-candidates")]

    online = [c for c in candidates if c.health == "online"]
    unprobed = [c for c in candidates if c.health != "online"]
    if unprobed:
        checks.append(
            GateCheck(
                "version.reachability",
                UNKNOWN,
                "unreachable=" + ",".join(f"{c.name}({c.health})" for c in unprobed),
            )
        )
    else:
        checks.append(GateCheck("version.reachability", PASS, f"online={len(online)}"))

    missing = [c for c in online if not c.bridge_version]
    if missing:
        checks.append(
            GateCheck(
                "version.bridge_version",
                UNKNOWN,
                "missing=" + ",".join(c.name for c in missing),
            )
        )

    versions: dict[str, list[str]] = {}
    for c in online:
        if c.bridge_version:
            versions.setdefault(c.bridge_version, []).append(c.name)
    if len(versions) > 1:
        detail = " ".join(f"{v}:{','.join(sorted(names))}" for v, names in sorted(versions.items()))
        checks.append(GateCheck("version.aligned", FAIL, "mismatch " + detail))
    elif len(versions) == 1:
        version = next(iter(versions))
        if expect_version:
            if version != _short(expect_version.strip(), VERSION_MAX_CHARS):
                checks.append(
                    GateCheck(
                        "version.aligned",
                        FAIL,
                        f"got={version} expected={_short(expect_version.strip(), VERSION_MAX_CHARS)}",
                    )
                )
            else:
                checks.append(GateCheck("version.aligned", PASS, f"aligned={version} expected-match"))
        elif len(online) >= 2:
            checks.append(GateCheck("version.aligned", PASS, f"aligned={version} candidates={len(online)}"))
        else:
            checks.append(
                GateCheck(
                    "version.aligned",
                    UNKNOWN,
                    f"single-candidate version={version}; pass --expect-bridge-version for a real cross-check",
                )
            )
    else:
        checks.append(GateCheck("version.aligned", UNKNOWN, "no-version-observed"))
    return checks


def windows_identity_checks(unicom: Candidate | None) -> list[GateCheck]:
    """The unicom candidate must really identify as a Windows executor."""
    checks: list[GateCheck] = []
    if unicom is None:
        return [GateCheck("identity.unicom", UNKNOWN, "no-unicom-candidate")]
    if unicom.health != "online":
        return [GateCheck("identity.unicom", UNKNOWN, f"health={unicom.health}")]

    os_name = unicom.os_name
    if not os_name:
        checks.append(GateCheck("identity.os", UNKNOWN, "os-missing (old executor)"))
    elif os_name != "windows":
        checks.append(GateCheck("identity.os", FAIL, f"os={os_name} expected=windows"))
    else:
        checks.append(GateCheck("identity.os", PASS, "os=windows"))

    reported = unicom.reported_name
    if not reported:
        checks.append(GateCheck("identity.name", UNKNOWN, "name-missing"))
    elif reported not in ua.UNICOM_ALIASES:
        checks.append(GateCheck("identity.name", FAIL, f"reported={reported} not-unicom-alias"))
    else:
        checks.append(GateCheck("identity.name", PASS, f"reported={reported}"))

    for label, value in (("child_home", unicom.child_home), ("pi_agent_dir", unicom.pi_agent_dir)):
        if not value:
            checks.append(GateCheck(f"identity.{label}", UNKNOWN, "not-reported (old executor)"))
        elif not WINDOWS_PATH_RE.match(value):
            checks.append(
                GateCheck(
                    f"identity.{label}",
                    FAIL,
                    f"non-windows-path={_short(value)} (misaligned executor env)",
                )
            )
        else:
            checks.append(GateCheck(f"identity.{label}", PASS, "windows-absolute-path"))
    return checks


def _to_gate(check: ua.Check) -> GateCheck:
    status = check.status
    if status == ua.BLOCKED:
        status = FAIL
    return GateCheck(check.name, status, check.detail)


def _unicom_candidate(candidates: list[Candidate]) -> Candidate | None:
    matches = [c for c in candidates if c.name in ua.UNICOM_ALIASES]
    return matches[0] if len(matches) == 1 else None


def evaluate(args: argparse.Namespace) -> list[GateCheck]:
    """Run the whole read-only gate for one phase."""
    candidates, checks = load_candidates(
        args.backends,
        relay_override=args.relay_health_url,
        timeout=args.timeout_s,
    )
    checks.extend(version_alignment_checks(candidates, expect_version=args.expect_bridge_version))
    unicom = _unicom_candidate(candidates)
    checks.extend(windows_identity_checks(unicom))

    # Reuse the predecessor's read-only config/spec/health judgments.  BLOCKED
    # from that module is a hard FAIL here; UNKNOWN stays UNKNOWN.
    checks.extend(_to_gate(c) for c in ua.check_backends(args.backends))
    checks.append(_to_gate(ua.check_token_file(args.token_file)))
    checks.append(_to_gate(ua.check_sched(args.sched)))
    checks.append(_to_gate(ua.check_spec(args.probe_spec, label="probe", expect="unicom")))
    checks.append(_to_gate(ua.check_spec(args.remote_spec, label="remote-pin", expect="colab")))
    if args.nginx_site:
        # Advisory: the nginx SDK patch is needed to flip the pin later, not to
        # dispatch one canary lane.
        nginx = _to_gate(ua.check_nginx(args.nginx_site))
        checks.append(GateCheck("advisory.nginx.patch", nginx.status, nginx.detail, required=False))
    relay_url = args.relay_health_url or (unicom.url if unicom else "")
    checks.append(_to_gate(ua.check_relay_health(relay_url, timeout=args.timeout_s)))
    if args.phase == "post":
        checks.append(_to_gate(ua.check_evidence(args.evidence)))
    return checks


def verdict(checks: list[GateCheck], phase: str) -> tuple[int, str]:
    """FAIL beats UNKNOWN; only all-required-PASS is a positive verdict."""
    required = [c for c in checks if c.required]
    failed = [c.name for c in required if c.status == FAIL]
    unknown = [c.name for c in required if c.status == UNKNOWN]
    if failed:
        return 2, f"UNICOM-LANE-GATE-NO-GO phase={phase} verdict=FAIL reasons=" + ",".join(failed)
    if unknown:
        return 3, f"UNICOM-LANE-GATE-UNKNOWN phase={phase} verdict=UNKNOWN checks=" + ",".join(unknown)
    marker = "PASS" if phase == "post" else "GO"
    return 0, f"UNICOM-LANE-GATE-{marker} phase={phase} verdict=PASS checks={len(required)}"


def _fmt(check: GateCheck) -> str:
    suffix = "" if check.required else " (advisory)"
    return f"UNICOM-LANE-GATE {check.status:<7} {check.name:<28} {check.detail}{suffix}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="unicom lane canary r2 minimal gate (read-only)")
    ap.add_argument("--backends", default="", help="production backends.json (read-only)")
    ap.add_argument("--sched", default="", help="production sched.json (read-only)")
    ap.add_argument("--token-file", default="", help="unicom.token (lstat only, never read)")
    ap.add_argument("--probe-spec", default="", help="custom-agent-pi-unicom-probe.json")
    ap.add_argument("--remote-spec", default="", help="custom-agent-pi-remote.json")
    ap.add_argument("--nginx-site", default="", help="optional nginx site (advisory)")
    ap.add_argument("--relay-health-url", default="", help="override unicom /v1/health URL")
    ap.add_argument("--expect-bridge-version", default="", help="required aligned version")
    ap.add_argument("--phase", choices=("pre", "post"), default="pre", help="pre=GO gate, post=PASS gate")
    ap.add_argument("--evidence", default="", help="real canary evidence.txt (post only)")
    ap.add_argument("--timeout-s", type=float, default=5.0, help="HTTP timeout (default 5s)")
    ap.add_argument("--json", action="store_true", help="JSON output (still no token)")
    args = ap.parse_args(argv)

    checks = evaluate(args)
    rc, line = verdict(checks, args.phase)
    if args.json:
        json.dump(
            {
                "phase": args.phase,
                "checks": [c.__dict__ for c in checks],
                "verdict": line,
                "rc": rc,
            },
            sys.stdout,
            indent=2,
            ensure_ascii=False,
        )
        print()
    else:
        for check in checks:
            print(_fmt(check))
        print(line)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
