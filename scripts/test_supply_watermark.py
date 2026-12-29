import unittest
from supply_watermark import sample_supply, AlertEngine, UNKNOWN

class Sample(unittest.TestCase):
    def test_full(self):
        s=sample_supply({"agents":2,"leases":3,"starts_used":70,"starts_limit":100})
        self.assertEqual(s["agents"],2); self.assertEqual(s["leases"],3)
        self.assertEqual(s["starts_remaining"],30); self.assertEqual(s["utilization_pct"],70.0)
        self.assertEqual(s["watermark"],5)
    def test_missing_unknown_not_zero(self):
        s=sample_supply({})
        for k in ("agents","leases","starts_remaining","utilization_pct","watermark"):
            self.assertEqual(s[k],UNKNOWN,k)
    def test_partial_unknown(self):
        s=sample_supply({"agents":1})
        self.assertEqual(s["agents"],1); self.assertEqual(s["leases"],UNKNOWN)
        self.assertEqual(s["watermark"],UNKNOWN)
    def test_invalid_unknown(self):
        s=sample_supply({"agents":-1,"leases":"x","starts_used":5})
        self.assertEqual(s["agents"],UNKNOWN); self.assertEqual(s["leases"],UNKNOWN)
        self.assertEqual(s["starts_remaining"],UNKNOWN)
    def test_zero_is_real_zero(self):
        s=sample_supply({"agents":0,"leases":0,"starts_used":100,"starts_limit":100})
        self.assertEqual(s["watermark"],0); self.assertEqual(s["starts_remaining"],0)
        self.assertEqual(s["utilization_pct"],100.0)
    def test_no_plaintext_secret(self):
        with self.assertRaises(ValueError):
            sample_supply({"agents":1,"api_key":"sk-plaintext"})

class Alert(unittest.TestCase):
    def eng(self): return AlertEngine(dedup_window_s=3600, zero_persistent_after=3)
    def s(self,used,agents=1,leases=1):
        return sample_supply({"agents":agents,"leases":leases,"starts_used":used,"starts_limit":100})
    def test_thresholds(self):
        e=self.eng()
        self.assertEqual(e.evaluate(self.s(69),now=0),[])
        self.assertEqual(e.evaluate(self.s(70),now=1)[0]["level"],"warn")
        self.assertEqual(e.evaluate(self.s(90),now=2)[0]["level"],"critical")
        self.assertEqual(e.evaluate(self.s(100),now=3)[0]["level"],"exhausted")
    def test_dedup_same_level(self):
        e=self.eng(); e.evaluate(self.s(75),now=0)
        self.assertEqual(e.evaluate(self.s(80),now=100),[])
        self.assertEqual(len(e.evaluate(self.s(80),now=3700)),1)
    def test_escalation_not_deduped(self):
        e=self.eng(); e.evaluate(self.s(70),now=0)
        self.assertEqual(e.evaluate(self.s(95),now=10)[0]["level"],"critical")
    def test_unknown_alert_once(self):
        e=self.eng(); a=e.evaluate(sample_supply({}),now=0)
        self.assertTrue(any(x["level"]=="unknown" for x in a))
        self.assertEqual(e.evaluate(sample_supply({}),now=10),[])
    def test_zero_persistent(self):
        e=self.eng(); z=lambda: self.s(10,agents=0,leases=0)
        e.evaluate(z(),now=0); e.evaluate(z(),now=1)
        a=e.evaluate(z(),now=2)
        self.assertTrue(any(x["kind"]=="zero_supply_persistent" for x in a))
        a=e.evaluate(z(),now=3)  # persistent: not deduped
        self.assertTrue(any(x["kind"]=="zero_supply_persistent" for x in a))
    def test_zero_recovery_resets(self):
        e=self.eng(); z=lambda: self.s(10,agents=0,leases=0)
        for i in range(3): e.evaluate(z(),now=i)
        e.evaluate(self.s(10),now=4)
        a=e.evaluate(z(),now=5)
        self.assertFalse(any(x["kind"]=="zero_supply_persistent" for x in a))

if __name__=="__main__": unittest.main()
