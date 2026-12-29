"""供给水位采样+告警 (plan-97ed73af) 绿步: 最小实现.
缺数据 UNKNOWN 不填0; 真0与缺失严格区分; 密钥不明文(拒明文字段)."""
UNKNOWN = "UNKNOWN"
SECRET_KEYS = {"api_key", "apikey", "token", "secret", "password", "key"}


def _is_valid_number(value):
    if isinstance(value, bool):
        return False
    if not isinstance(value, (int, float)):
        return False
    if value < 0:
        return False
    return True


def _get_number(raw, field):
    value = raw.get(field)
    if _is_valid_number(value):
        return value
    return UNKNOWN


def sample_supply(raw):
    if not isinstance(raw, dict):
        raise ValueError("sample must be dict")
    bad_fields = []
    for key in raw:
        if key.lower() in SECRET_KEYS:
            bad_fields.append(key)
    if bad_fields:
        raise ValueError(f"plaintext secret field rejected: {bad_fields}")
    agents = _get_number(raw, "agents")
    leases = _get_number(raw, "leases")
    starts_used = _get_number(raw, "starts_used")
    starts_limit = _get_number(raw, "starts_limit")
    if starts_used != UNKNOWN and starts_limit != UNKNOWN and starts_limit != 0:
        starts_remaining = starts_limit - starts_used
        if starts_remaining < 0:
            starts_remaining = 0
        utilization_pct = round(starts_used / starts_limit * 100, 2)
    else:
        starts_remaining = UNKNOWN
        utilization_pct = UNKNOWN
    if agents != UNKNOWN and leases != UNKNOWN:
        watermark = agents + leases
    else:
        watermark = UNKNOWN
    return {
        "agents": agents,
        "leases": leases,
        "starts_remaining": starts_remaining,
        "utilization_pct": utilization_pct,
        "watermark": watermark,
    }


class SupplyMonitor:
    def __init__(self, dedup_window_s=3600, zero_persistent_after=3):
        self.dedup_window_s = dedup_window_s
        self.zero_persistent_after = zero_persistent_after
        self._last_alert_at = {}
        self._zero_streak = 0

    def _utilization_alert(self, sample):
        util = sample.get("utilization_pct", UNKNOWN)
        if util == UNKNOWN:
            return ("supply_unknown", "unknown", True)
        if util >= 100:
            return ("starts_utilization", "exhausted", True)
        if util >= 90:
            return ("starts_utilization", "critical", True)
        if util >= 70:
            return ("starts_utilization", "warn", True)
        return None

    def _zero_alert(self, sample):
        watermark = sample.get("watermark", UNKNOWN)
        if watermark == 0:
            self._zero_streak += 1
            if self._zero_streak >= self.zero_persistent_after:
                return ("zero_supply_persistent", "critical", False)
            return ("zero_supply", "warn", True)
        if watermark != UNKNOWN:
            self._zero_streak = 0
        return None

    def evaluate(self, sample, now):
        candidates = []
        util_alert = self._utilization_alert(sample)
        if util_alert is not None:
            candidates.append(util_alert)
        zero_alert = self._zero_alert(sample)
        if zero_alert is not None:
            candidates.append(zero_alert)
        alerts = []
        for kind, level, dedup in candidates:
            key = (kind, level)
            if dedup and key in self._last_alert_at:
                if now - self._last_alert_at[key] < self.dedup_window_s:
                    continue
            self._last_alert_at[key] = now
            alerts.append({"kind": kind, "level": level, "at": now})
        return alerts

    def observe(self, raw, now):
        sample = sample_supply(raw)
        alerts = self.evaluate(sample, now)
        return sample, alerts


AlertEngine = SupplyMonitor
