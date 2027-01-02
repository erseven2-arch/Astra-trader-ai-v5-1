"""ASTRA V5.7 specialist-agent layer.

These are deterministic software agents (not separate LLM instances). They run in
shadow/advisory mode first: they never place orders or mutate the portfolio.
"""
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class AgentDecision:
    agent: str
    status: str
    summary: str
    details: dict[str, Any]


class MarketScannerAgent:
    name = "market_scanner"

    def evaluate(self, symbol: str, values: dict[str, float], score: int) -> AgentDecision:
        price = float(values.get("price") or 0)
        volume_ratio = float(values.get("vr") or 0)
        eligible = bool(symbol.endswith("USDT") and price > 0)
        return AgentDecision(
            self.name,
            "candidate" if eligible and score >= 6 else "watch",
            "Market candidate found." if eligible and score >= 6 else "No qualified market candidate.",
            {"symbol": symbol, "score": score, "price": price,
             "volume_ratio": round(volume_ratio, 3), "eligible": eligible},
        )


class TechnicalAnalystAgent:
    name = "technical_analyst"

    def evaluate(self, values: dict[str, float]) -> AgentDecision:
        checks = {
            "trend": float(values.get("ema5") or 0) > float(values.get("ema20") or 0),
            "momentum": float(values.get("macd") or 0) > float(values.get("macds") or 0),
            "rsi": 50 <= float(values.get("rsi") or 0) <= 68,
            "directional_strength": float(values.get("adx") or 0) >= 20
                and float(values.get("pdi") or 0) > float(values.get("mdi") or 0),
            "volume": float(values.get("vr") or 0) >= 1.2,
        }
        passed = sum(checks.values())
        confidence = round(100 * passed / len(checks))
        approved = passed >= 4 and checks["trend"] and checks["directional_strength"]
        return AgentDecision(
            self.name, "approved" if approved else "rejected",
            "Technical confirmations are aligned." if approved else "Technical confirmations are insufficient.",
            {"checks": checks, "passed": passed, "total": len(checks),
             "confidence_pct": confidence},
        )


class RiskManagerAgent:
    name = "risk_manager"

    def evaluate(self, *, symbol: str, balance: float, positions: list[dict],
                 max_positions: int, daily_net_pnl: float, start_capital: float) -> AgentDecision:
        daily_limit = max(0.0, float(start_capital) * 0.02)
        checks = {
            "capacity_available": len(positions) < max_positions,
            "no_duplicate_position": not any(p.get("symbol") == symbol for p in positions),
            "minimum_balance": balance >= 100,
            "daily_loss_limit": daily_net_pnl > -daily_limit,
        }
        approved = all(checks.values())
        return AgentDecision(
            self.name, "approved" if approved else "blocked",
            "Risk checks passed." if approved else "Risk control blocked this candidate.",
            {"checks": checks, "daily_loss_limit_tl": round(daily_limit, 2),
             "daily_net_pnl_tl": round(float(daily_net_pnl), 2)},
        )


class TradeSupervisorAgent:
    name = "trade_supervisor"

    def evaluate(self, market: AgentDecision, technical: AgentDecision,
                 risk: AgentDecision) -> AgentDecision:
        approved = market.status == "candidate" and technical.status == "approved" and risk.status == "approved"
        return AgentDecision(
            self.name, "paper_candidate" if approved else "no_trade",
            "Candidate may proceed to a separately controlled paper-trading review."
            if approved else "No trade: one or more specialist agents did not approve.",
            {"market": market.status, "technical": technical.status, "risk": risk.status,
             "real_orders_enabled": False},
        )


class PerformanceLearningAgent:
    name = "performance_analyst"

    def evaluate(self, performance: dict) -> AgentDecision:
        total = performance.get("total") or {}
        pf = total.get("profit_factor")
        expectancy = float(total.get("expectancy_tl") or 0)
        count = int(total.get("trade_count") or 0)
        if count < 20:
            status, summary = "collecting", "More closed trades are needed before drawing conclusions."
        elif isinstance(pf, (int, float)) and pf < 1:
            status, summary = "underperforming", "Current results are negative; keep the strategy in shadow testing."
        elif expectancy <= 0:
            status, summary = "underperforming", "Expectancy is not positive; do not promote the strategy."
        else:
            status, summary = "monitoring", "Performance is positive in the observed sample; continue validation."
        return AgentDecision(
            self.name, status, summary,
            {"trade_count": count, "profit_factor": pf, "expectancy_tl": expectancy,
             "automatic_strategy_changes": False},
        )


class AstraAgentOrchestrator:
    def __init__(self):
        self.market = MarketScannerAgent()
        self.technical = TechnicalAnalystAgent()
        self.risk = RiskManagerAgent()
        self.trade = TradeSupervisorAgent()
        self.performance = PerformanceLearningAgent()

    @staticmethod
    def serialize(decision: AgentDecision) -> dict:
        return {"agent": decision.agent, "status": decision.status,
                "summary": decision.summary, "details": decision.details}

    def assess(self, *, symbol: str, values: dict, score: int, balance: float,
               positions: list[dict], max_positions: int, daily_net_pnl: float,
               start_capital: float, performance: dict) -> dict:
        market = self.market.evaluate(symbol, values, score)
        technical = self.technical.evaluate(values)
        risk = self.risk.evaluate(
            symbol=symbol, balance=balance, positions=positions,
            max_positions=max_positions, daily_net_pnl=daily_net_pnl,
            start_capital=start_capital,
        )
        trade = self.trade.evaluate(market, technical, risk)
        learning = self.performance.evaluate(performance)
        return {
            "version": "5.7-shadow",
            "mode": "advisory_only",
            "real_orders_enabled": False,
            "agents": [self.serialize(x) for x in (market, technical, risk, trade, learning)],
            "decision": trade.status,
        }


agent_team = AstraAgentOrchestrator()
