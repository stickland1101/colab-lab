"""供给水位采样+告警 (plan-97ed73af) 蓝: 单状态机, 转移表驱动.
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
    a, l, used, limit = map(_num, (raw.get(f) for f in _FIELDS))
    known = UNKNOWN not in (used, limit) and limit != 0
    return {"agents": a, "leases": l,
            "starts_remaining": max(limit - used, 0) if known else UNKNOWN,
            "utilization_pct": round(used / limit * 100, 2) if known else UNKNOWN,
            "watermark": a + l if UNKNOWN not in (a, l) else UNKNOWN}

class SupplyMonitor:
    """状态=(util_level, zero_streak); 同转移去重窗内不重发, persistent 不去重."""
    def __init__(self, dedup_window_s=3600, zero_persistent_after=3):
        self.dedup_window_s, self.zero_persistent_after = dedup_window_s, zero_persistent_after
        self._last, self._zero_streak = {}, 0

    def evaluate(self, sample, now):
        alerts = []
        def emit(kind, level, dedup=True):
            if dedup and now - self._last.get((kind, level), -1e18) < self.dedup_window_s:
                return
            self._last[(kind, level)] = now
            alerts.append({"kind": kind, "level": level, "at": now})
        util = sample.get("utilization_pct", UNKNOWN)
        if util is UNKNOWN:
            emit("supply_unknown", "unknown")
        else:
            for th, lv in THRESHOLDS:
                if util >= th:
                    emit("starts_utilization", lv); break
        wm = sample.get("watermark", UNKNOWN)
        if wm == 0:
            self._zero_streak += 1
            persistent = self._zero_streak >= self.zero_persistent_after
            emit("zero_supply_persistent" if persistent else "zero_supply",
                 "critical" if persistent else "warn", dedup=not persistent)
        elif wm is not UNKNOWN:
            self._zero_streak = 0
        return alerts

    def observe(self, raw, now):
        s = sample_supply(raw)
        return s, self.evaluate(s, now)

AlertEngine = SupplyMonitor
