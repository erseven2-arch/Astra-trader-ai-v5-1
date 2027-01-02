import unittest

from agents import AstraAgentOrchestrator, RiskManagerAgent, TechnicalAnalystAgent


class AgentTests(unittest.TestCase):
    def setUp(self):
        self.values = {
            "price": 10.0, "ema5": 10.2, "ema20": 10.0,
            "macd": 0.3, "macds": 0.2, "rsi": 58.0,
            "adx": 27.0, "pdi": 31.0, "mdi": 12.0, "vr": 1.8,
        }

    def test_technical_agent_approves_aligned_market(self):
        result = TechnicalAnalystAgent().evaluate(self.values)
        self.assertEqual(result.status, "approved")
        self.assertEqual(result.details["passed"], 5)

    def test_risk_agent_blocks_daily_loss_limit(self):
        result = RiskManagerAgent().evaluate(
            symbol="BTCUSDT", balance=1000, positions=[], max_positions=6,
            daily_net_pnl=-250, start_capital=10000,
        )
        self.assertEqual(result.status, "blocked")
        self.assertFalse(result.details["checks"]["daily_loss_limit"])

    def test_risk_agent_blocks_duplicate_symbol(self):
        result = RiskManagerAgent().evaluate(
            symbol="BTCUSDT", balance=1000,
            positions=[{"symbol": "BTCUSDT"}], max_positions=6,
            daily_net_pnl=0, start_capital=10000,
        )
        self.assertEqual(result.status, "blocked")

    def test_orchestrator_is_advisory_only_and_never_enables_real_orders(self):
        team = AstraAgentOrchestrator()
        report = team.assess(
            symbol="BTCUSDT", values=self.values, score=7, balance=1000,
            positions=[], max_positions=6, daily_net_pnl=0,
            start_capital=10000,
            performance={"total": {"trade_count": 30, "profit_factor": 1.2,
                                   "expectancy_tl": 2.0}},
        )
        self.assertEqual(report["mode"], "advisory_only")
        self.assertFalse(report["real_orders_enabled"])
        self.assertEqual(len(report["agents"]), 5)
        self.assertEqual(report["decision"], "paper_candidate")


if __name__ == "__main__":
    unittest.main()
