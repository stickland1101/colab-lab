"""Supply break-zero judge: five criteria, missing != 0 (FAIL)."""
def judge(ev):
    ev = ev or {}
    def num(k):
        v = ev.get(k)
        return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None
    checks = {
        "c1_active_fresh": ev.get("active_fresh") is True,
        "c2_not_1s_death": (num("lifetime_s") or 0) > 1,
        "c3_error_code_empty": ev.get("error_code") in ("", None) and "error_code" in ev,
        "c4_register_ack": ev.get("register_ack") is True,
        "c5_agents_frames_delta": (num("agents_delta") or 0) > 0 and (num("frames_delta") or 0) > 0,
    }
    return {"checks": checks, "pass": all(checks.values()),
            "blocked_at": [k for k, v in checks.items() if not v]}
def gates(state):
    """Pre-ensure gates; missing budget/admin = blocked, never default-pass."""
    s = state or {}
    blocked = []
    if s.get("admin_login") != 200: blocked.append("s1_admin")
    if not (isinstance(s.get("accounts"), int) and s["accounts"] > 0): blocked.append("s2_accounts")
    if s.get("relay_token_present") is not True: blocked.append("s3_relay_token")
    rem = s.get("budget_remaining")
    if not (isinstance(rem, (int, float)) and rem > 0): blocked.append("s4_budget_window")
    return {"blocked_at": blocked, "ready": not blocked}
