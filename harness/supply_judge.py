"""Supply break-zero judge: five criteria, missing != 0 (FAIL). Blue: table-driven, one numeric guard."""
def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None
def _pos(d, k):
    n = _num(d.get(k)); return n is not None and n > 0
_CHECKS = (
    ("c1_active_fresh", lambda e: e.get("active_fresh") is True),
    ("c2_not_1s_death", lambda e: (_num(e.get("lifetime_s")) or 0) > 1),
    ("c3_error_code_empty", lambda e: "error_code" in e and e["error_code"] in ("", None)),
    ("c4_register_ack", lambda e: e.get("register_ack") is True),
    ("c5_agents_frames_delta", lambda e: _pos(e, "agents_delta") and _pos(e, "frames_delta")),
)
_GATES = (
    ("s1_admin", lambda s: s.get("admin_login") == 200),
    ("s2_accounts", lambda s: _pos(s, "accounts")),
    ("s3_relay_token", lambda s: s.get("relay_token_present") is True),
    ("s4_budget_window", lambda s: _pos(s, "budget_remaining")),
)
def _run(table, d):
    d = d or {}
    return [name for name, ok in table if not ok(d)]
def judge(ev):
    blocked = _run(_CHECKS, ev)
    return {"checks": {n: n not in blocked for n, _ in _CHECKS},
            "pass": not blocked, "blocked_at": blocked}
def gates(state):
    blocked = _run(_GATES, state)
    return {"blocked_at": blocked, "ready": not blocked}
