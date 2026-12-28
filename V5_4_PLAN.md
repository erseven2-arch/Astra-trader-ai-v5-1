# ASTRA TRADER AI V5.4 Performance

- Preserve V5.3.1 on `main` unchanged.
- Keep all execution paper-only; no exchange credentials or real orders.
- Add daily, weekly, and lifetime realized P/L reporting.
- Add trade count, win rate, total commissions, average win/loss, and stop-loss/take-profit analysis.
- Track equity history and maximum drawdown persistently in PostgreSQL.
- Load complete trade history for metrics; keep UI recent-trades view bounded.
- Correct UI open-position limit to 6 and format small token prices with adaptive precision.
- Test database migrations, restart persistence, and metrics before any deployment.

This plan is documentation only; it does not change the running service.