import sys, unittest
sys.path.insert(0, "harness")
from supply_judge import judge, gates
GOOD = {"active_fresh": True, "lifetime_s": 120, "error_code": "",
        "register_ack": True, "agents_delta": 1, "frames_delta": 5}
class T(unittest.TestCase):
    def test_good_passes(self): self.assertTrue(judge(GOOD)["pass"])
    def test_missing_fails(self): self.assertFalse(judge({})["pass"]); self.assertEqual(len(judge({})["blocked_at"]), 5)
    def test_1s_death(self): self.assertIn("c2_not_1s_death", judge({**GOOD, "lifetime_s": 1})["blocked_at"])
    def test_current_state_blocked(self):
        r = gates({"admin_login": 200, "accounts": 0, "relay_token_present": False, "budget_remaining": 0})
        self.assertEqual(r["blocked_at"], ["s2_accounts", "s3_relay_token", "s4_budget_window"])
    def test_missing_budget_not_zero_pass(self): self.assertIn("s4_budget_window", gates({"admin_login":200,"accounts":9,"relay_token_present":True})["blocked_at"])
    def test_ready(self): self.assertTrue(gates({"admin_login":200,"accounts":9,"relay_token_present":True,"budget_remaining":2})["ready"])
if __name__ == "__main__": unittest.main()
