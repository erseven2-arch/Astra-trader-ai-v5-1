"""Persistent outcome tracking for ASTRA V5.7 shadow-agent assessments."""
import os, sqlite3, time
DATABASE_URL=os.getenv("DATABASE_URL","").strip()
DB_PATH=os.getenv("ASTRA_DB_PATH","astra_paper.db")
class PgConnection:
    def __init__(self,conn): self.conn=conn
    def __enter__(self): self.conn.__enter__(); return self
    def __exit__(self,*exc): return self.conn.__exit__(*exc)
    def execute(self,sql,params=()): return self.conn.execute(sql.replace("?","%s"),params)
def db():
    if DATABASE_URL:
        import psycopg
        from psycopg.rows import dict_row
        return PgConnection(psycopg.connect(DATABASE_URL,row_factory=dict_row,connect_timeout=10))
    c=sqlite3.connect(DB_PATH,timeout=20); c.row_factory=sqlite3.Row; return c
def ensure(c):
    if DATABASE_URL:
        c.execute("CREATE TABLE IF NOT EXISTS agent_shadow (id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL, assessed_at DOUBLE PRECISION NOT NULL, decision TEXT NOT NULL, engine_score INTEGER NOT NULL, outcome TEXT, net_tl DOUBLE PRECISION, resolved_at DOUBLE PRECISION)")
    else:
        c.execute("CREATE TABLE IF NOT EXISTS agent_shadow (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, assessed_at REAL NOT NULL, decision TEXT NOT NULL, engine_score INTEGER NOT NULL, outcome TEXT, net_tl REAL, resolved_at REAL)")
def record(symbol,decision,score):
    """Persist one shadow assessment and return its stable row ID."""
    with db() as c:
        ensure(c)
        row=c.execute(
            "INSERT INTO agent_shadow(symbol,assessed_at,decision,engine_score) VALUES(?,?,?,?) RETURNING id",
            (symbol,time.time(),decision,int(score)),
        ).fetchone()
        return int(row["id"])
def resolve(symbol,net_tl,reason,assessment_id=None):
    """Resolve the exact assessment attached to a paper position when available."""
    outcome="win" if float(net_tl)>0 else ("loss" if float(net_tl)<0 else "breakeven")
    with db() as c:
        ensure(c)
        if assessment_id is not None:
            row=c.execute("SELECT id FROM agent_shadow WHERE id=? AND symbol=? AND outcome IS NULL",(int(assessment_id),symbol)).fetchone()
        else:
            # Backward-compatible fallback for positions created before ID linkage.
            row=c.execute("SELECT id FROM agent_shadow WHERE symbol=? AND outcome IS NULL ORDER BY id DESC LIMIT 1",(symbol,)).fetchone()
        if row:
            c.execute("UPDATE agent_shadow SET outcome=?,net_tl=?,resolved_at=? WHERE id=?",(outcome,float(net_tl),time.time(),row["id"]))
def summary():
    with db() as c:
        ensure(c)
        rows=c.execute("SELECT decision,outcome,net_tl FROM agent_shadow ORDER BY id DESC LIMIT 1000").fetchall()
    resolved=[r for r in rows if r["outcome"] is not None]
    wins=[r for r in resolved if r["outcome"]=="win"]
    losses=[r for r in resolved if r["outcome"]=="loss"]
    approved=[r for r in resolved if r["decision"]=="paper_candidate"]
    net=sum(float(r["net_tl"] or 0) for r in resolved)
    gw=sum(float(r["net_tl"] or 0) for r in wins)
    gl=abs(sum(float(r["net_tl"] or 0) for r in losses))
    return {"sample_size":len(rows),"resolved_count":len(resolved),"pending_count":len(rows)-len(resolved),
      "agent_approved_count":len(approved),"agent_not_approved_count":len(resolved)-len(approved),
      "resolved_win_rate_pct":round(100*len(wins)/len(resolved),2) if resolved else 0,
      "resolved_net_pnl_tl":round(net,2),
      "resolved_profit_factor":round(gw/gl,3) if gl else (None if not gw else "infinite"),
      "note":"Actual paper-trade outcomes matched by exact assessment ID when available (legacy fallback: latest unresolved assessment for the symbol); observational only."}
