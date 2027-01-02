"""Persistent outcome tracking for ASTRA V5.7 shadow-agent assessments."""
import os, sqlite3, time

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_PATH = os.getenv("ASTRA_DB_PATH", "astra_paper.db")


class PgConnection:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        self.conn.__enter__()
        return self

    def __exit__(self, *exc):
        return self.conn.__exit__(*exc)

    def execute(self, sql, params=()):
        return self.conn.execute(sql.replace("?", "%s"), params)


def db():
    if DATABASE_URL:
        import psycopg
        from psycopg.rows import dict_row
        return PgConnection(psycopg.connect(
            DATABASE_URL, row_factory=dict_row, connect_timeout=10
        ))
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def ensure(conn):
    if DATABASE_URL:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS agent_shadow ("
            "id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL, "
            "assessed_at DOUBLE PRECISION NOT NULL, decision TEXT NOT NULL, "
            "engine_score INTEGER NOT NULL, outcome TEXT, net_tl DOUBLE PRECISION, "
            "resolved_at DOUBLE PRECISION)"
        )
    else:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS agent_shadow ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, "
            "assessed_at REAL NOT NULL, decision TEXT NOT NULL, "
            "engine_score INTEGER NOT NULL, outcome TEXT, net_tl REAL, resolved_at REAL)"
        )


def record(symbol, decision, score):
    """Persist one shadow assessment and return its stable row ID."""
    with db() as conn:
        ensure(conn)
        row = conn.execute(
            "INSERT INTO agent_shadow(symbol,assessed_at,decision,engine_score) "
            "VALUES(?,?,?,?) RETURNING id",
            (symbol, time.time(), decision, int(score)),
        ).fetchone()
        return int(row["id"])


def resolve(symbol, net_tl, reason, assessment_id=None):
    """Resolve the exact assessment attached to a paper position when available."""
    outcome = "win" if float(net_tl) > 0 else (
        "loss" if float(net_tl) < 0 else "breakeven"
    )
    with db() as conn:
        ensure(conn)
        if assessment_id is not None:
            row = conn.execute(
                "SELECT id FROM agent_shadow WHERE id=? AND symbol=? AND outcome IS NULL",
                (int(assessment_id), symbol),
            ).fetchone()
        else:
            # Backward-compatible fallback for positions created before ID linkage.
            row = conn.execute(
                "SELECT id FROM agent_shadow WHERE symbol=? AND outcome IS NULL "
                "ORDER BY id DESC LIMIT 1",
                (symbol,),
            ).fetchone()
        if row:
            conn.execute(
                "UPDATE agent_shadow SET outcome=?,net_tl=?,resolved_at=? WHERE id=?",
                (outcome, float(net_tl), time.time(), row["id"]),
            )


def _metrics(rows):
    """Return outcome metrics for one decision cohort."""
    count = len(rows)
    wins = [r for r in rows if r["outcome"] == "win"]
    losses = [r for r in rows if r["outcome"] == "loss"]
    net_values = [float(r["net_tl"] or 0) for r in rows]
    gross_wins = sum(max(0.0, value) for value in net_values)
    gross_losses = abs(sum(min(0.0, value) for value in net_values))
    pf = round(gross_wins / gross_losses, 3) if gross_losses else (
        None if not gross_wins else "infinite"
    )
    return {
        "resolved_count": count,
        "win_rate_pct": round(100 * len(wins) / count, 2) if count else 0,
        "net_pnl_tl": round(sum(net_values), 2),
        "expectancy_tl": round(sum(net_values) / count, 2) if count else 0,
        "profit_factor": pf,
    }


def summary():
    with db() as conn:
        ensure(conn)
        rows = conn.execute(
            "SELECT decision,outcome,net_tl FROM agent_shadow ORDER BY id DESC LIMIT 1000"
        ).fetchall()

    resolved = [row for row in rows if row["outcome"] is not None]
    approved = [row for row in resolved if row["decision"] == "paper_candidate"]
    not_approved = [row for row in resolved if row["decision"] != "paper_candidate"]
    overall = _metrics(resolved)
    return {
        "sample_size": len(rows),
        "resolved_count": len(resolved),
        "pending_count": len(rows) - len(resolved),
        "agent_approved_count": len(approved),
        "agent_not_approved_count": len(not_approved),
        "resolved_win_rate_pct": overall["win_rate_pct"],
        "resolved_net_pnl_tl": overall["net_pnl_tl"],
        "resolved_profit_factor": overall["profit_factor"],
        "overall": overall,
        "approved_cohort": _metrics(approved),
        "not_approved_cohort": _metrics(not_approved),
        "minimum_sample_note": (
            "Treat cohort comparisons as preliminary until each cohort has at least 30 resolved trades."
        ),
        "note": (
            "Actual paper-trade outcomes matched by exact assessment ID when available "
            "(legacy fallback: latest unresolved assessment for the symbol); observational only."
        ),
    }
