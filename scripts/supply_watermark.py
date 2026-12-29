"""供给水位采样+告警 (plan-97ed73af) 蓝步二: 采样/告警合并单状态机.
落点 folder91 colab-lab, workdir=/work/colab-lab, scripts/.
缺数据 UNKNOWN 不填0; 真0与缺失严格区分; 密钥不明文(拒明文字段)."""
UNKNOWN = "UNKNOWN"
THRESHOLDS = ((100, "exhausted"), (90, "critical"), (70, "warn"))
_SECRET_KEYS = {"api_key", "apikey", "token", "secret", "password", "key"}
_FIELDS = ("agents", "leases", "starts_used", "starts_limit")

def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0 else UNKNOWN

def sample_supply(raw):
    if not isinstance(raw, dict):
        raise ValueError("sample must be dict")
    bad = [k for k in raw if k.lower() in _SECRET_KEYS]
    if bad:
        raise ValueError(f"plaintext secret field rejected: {bad}")
    a, l, used, limit = (_num(raw.get(f)) for f in _FIELDS)
    known = UNKNOWN not in (used, limit) and limit != 0
    return {
        "agents": a, "leases": l,
        "starts_remaining": max(limit - used, 0) if known else UNKNOWN,
        "utilization_pct": round(used / limit * 100, 2) if known else UNKNOWN,
        "watermark": a + l if UNKNOWN not in (a, l) else UNKNOWN,
    }

class SupplyMonitor:
    """单状态机: 状态=(util_level, zero_streak); 转移表驱动告警, 去重窗内同转移不重发."""
    def __init__(self, dedup_window_s=3600, zero_persistent_after=3):
        self.dedup_window_s = dedup_window_s
        self.zero_persistent_after = zero_persistent_after
        self._last = {}
        self._zero_streak = 0

    def _emit(self, alerts, kind, level, now, dedup=True):
        if dedup and now - self._last.get((kind, level), -1e18) < self.dedup_window_s:
            return
        self._last[(kind, level)] = now
        alerts.append({"kind": kind, "level": level, "at": now})

    def _util_transition(self, util):
        if util is UNKNOWN:
            return ("supply_unknown", "unknown")
        return next((("starts_utilization", lv) for th, lv in THRESHOLDS if util >= th), None)

    def evaluate(self, sample, now):
        alerts = []
        t = self._util_transition(sample.get("utilization_pct", UNKNOWN))
        if t:
            self._emit(alerts, *t, now)
        wm = sample.get("watermark", UNKNOWN)
        if wm == 0:
            self._zero_streak += 1
            persistent = self._zero_streak >= self.zero_persistent_after
            kind, level = ("zero_supply_persistent", "critical") if persistent else ("zero_supply", "warn")
            self._emit(alerts, kind, level, now, dedup=not persistent)
        elif wm is not UNKNOWN:
            self._zero_streak = 0
        return alerts

    def observe(self, raw, now):
        """采样+告警一步: 状态机入口, 返回 (sample, alerts)."""
        s = sample_supply(raw)
        return s, self.evaluate(s, now)

AlertEngine = SupplyMonitor  # 兼容旧名
