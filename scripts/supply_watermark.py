"""供给水位采样+告警 (plan-97ed73af) 蓝步: 单状态机+转移表, 无中间层.
缺数据 UNKNOWN 不填0; 真0与缺失严格区分; 密钥不明文(拒明文字段)."""
UNKNOWN = "UNKNOWN"
THRESHOLDS = ((100, "exhausted"), (90, "critical"), (70, "warn"))
_SECRET_KEYS = {"api_key", "apikey", "token", "secret", "password", "key"}


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0 else UNKNOWN


def sample_supply(raw):
    if not isinstance(raw, dict):
        raise ValueError("sample must be dict")
    if bad := [k for k in raw if k.lower() in _SECRET_KEYS]:
        raise ValueError(f"plaintext secret field rejected: {bad}")
    a, l, used, limit = (_num(raw.get(f)) for f in ("agents", "leases", "starts_used", "starts_limit"))
    known = UNKNOWN not in (used, limit) and limit != 0
    return {
        "agents": a, "leases": l,
        "starts_remaining": max(limit - used, 0) if known else UNKNOWN,
        "utilization_pct": round(used / limit * 100, 2) if known else UNKNOWN,
        "watermark": a + l if UNKNOWN not in (a, l) else UNKNOWN,
    }


class SupplyMonitor:
    """状态=(util_level, zero_streak); evaluate 按转移表产告警, 去重窗内同转移不重发."""

    def __init__(self, dedup_window_s=3600, zero_persistent_after=3):
        self.dedup_window_s, self.zero_persistent_after = dedup_window_s, zero_persistent_after
        self._last, self._zero_streak = {}, 0

    def _transitions(self, sample):
        util, wm = sample.get("utilization_pct", UNKNOWN), sample.get("watermark", UNKNOWN)
        t = [("supply_unknown", "unknown", True)] if util == UNKNOWN else \
            [("starts_utilization", lv, True) for th, lv in THRESHOLDS if util >= th][:1]
        if wm == 0:
            self._zero_streak += 1
            persistent = self._zero_streak >= self.zero_persistent_after
            t.append(("zero_supply_persistent", "critical", False) if persistent
                     else ("zero_supply", "warn", True))
        elif wm != UNKNOWN:
            self._zero_streak = 0
        return t

    def evaluate(self, sample, now):
        alerts = []
        for kind, level, dedup in self._transitions(sample):
            if dedup and now - self._last.get((kind, level), -1e18) < self.dedup_window_s:
                continue
            self._last[(kind, level)] = now
            alerts.append({"kind": kind, "level": level, "at": now})
        return alerts

    def observe(self, raw, now):
        """采样+告警一步: 状态机入口, 返回 (sample, alerts)."""
        s = sample_supply(raw)
        return s, self.evaluate(s, now)


AlertEngine = SupplyMonitor  # 兼容旧名
