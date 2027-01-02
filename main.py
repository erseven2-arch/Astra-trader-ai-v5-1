import asyncio, json, os, sqlite3, time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path

import aiohttp
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from agents import agent_team
import agent_evaluation

# ASTRA V5.4: performance analytics + public Binance Spot data + paper trading only.
# No API keys, authenticated endpoints, or real orders.
START_TL = float(os.getenv("START_TL", "10000"))
USDTRY = float(os.getenv("USDTRY", "35"))  # Demo conversion assumption; update before testing.
MAX_POS = 6
ALLOC = 0.06
MIN_SCORE = 6
FEE = 0.001
MIN_VOL = 2_000_000
MAX_SYMBOLS = 300
WARMUP = 60
DB_PATH = os.getenv("ASTRA_DB_PATH", "astra_paper.db")
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
REST = "https://data-api.binance.vision"
WS = "wss://data-stream.binance.vision/stream"

S = {"status":"starting","balance":START_TL,"realized":0.0,"prices":{},
     "positions":[],"trades":[],"signals":[],"spot_count":0,"futures_count":0,
     "market_errors":{},"warmup":{"spot":0,"futures":0},"max_positions":MAX_POS,
     "updated":time.time(),"note":"Paper trading only. No real orders.","agent_assessments":[],
     "mode":"crypto_spot_paper","exit_guard":{}}
C = defaultdict(lambda: deque(maxlen=180))
symbols, session, tasks = [], None, []


class PgConnection:
    """Tiny adapter so the existing parameterized SQL works with psycopg."""
    def __init__(self, conn): self.conn = conn
    def __enter__(self): self.conn.__enter__(); return self
    def __exit__(self, *exc): return self.conn.__exit__(*exc)
    def execute(self, sql, params=()):
        return self.conn.execute(sql.replace("?", "%s"), params)

def db():
    if DATABASE_URL:
        import psycopg
        from psycopg.rows import dict_row
        return PgConnection(psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=10))
    c=sqlite3.connect(DB_PATH,timeout=20); c.row_factory=sqlite3.Row; return c

def ensure_schema(c):
    if DATABASE_URL:
        c.execute("CREATE TABLE IF NOT EXISTS portfolio (id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS trades (id BIGSERIAL PRIMARY KEY, data TEXT NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS equity_snapshots (id BIGSERIAL PRIMARY KEY, equity DOUBLE PRECISION NOT NULL, created DOUBLE PRECISION NOT NULL)")
    else:
        c.execute("CREATE TABLE IF NOT EXISTS portfolio (id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS equity_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, equity REAL NOT NULL, created REAL NOT NULL)")

def persist():
    payload={"balance":S["balance"],"realized":S["realized"],"positions":S["positions"]}
    with db() as c:
        ensure_schema(c)
        c.execute("INSERT INTO portfolio(id,data) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data",(json.dumps(payload),))

def load_state():
    with db() as c:
        ensure_schema(c)
        row=c.execute("SELECT data FROM portfolio WHERE id=1").fetchone()
        if row:
            p=json.loads(row["data"]); S["balance"]=p.get("balance",START_TL)
            S["realized"]=p.get("realized",0); S["positions"]=p.get("positions",[])
        S["trades"]=[json.loads(r["data"]) for r in c.execute("SELECT data FROM trades ORDER BY id DESC LIMIT 100")]

def record_trade(t):
    with db() as c:
        ensure_schema(c)
        c.execute("INSERT INTO trades(data) VALUES(?)",(json.dumps(t),))
    S["trades"].insert(0,t); S["trades"]=S["trades"][:100]

def ema(a,n):
    if len(a)<n:return None
    v=sum(a[:n])/n; k=2/(n+1)
    for x in a[n:]: v=x*k+v*(1-k)
    return v

def indicators(sym):
    r=list(C[sym])
    if len(r)<WARMUP:return None
    cl=[x["c"] for x in r]; hi=[x["h"] for x in r]; lo=[x["l"] for x in r]; vol=[x["v"] for x in r]
    d=[cl[i]-cl[i-1] for i in range(1,len(cl))]
    g=[max(x,0) for x in d[-14:]]; ls=[max(-x,0) for x in d[-14:]]
    ag=sum(g)/14; al=sum(ls)/14; rsi=100 if al==0 else 100-100/(1+ag/al)
    ml=[ema(cl[:i],12)-ema(cl[:i],26) for i in range(26,len(cl)+1)]
    macd=ml[-1]; sig=ema(ml,9)
    tr=[]; pd=[]; md=[]
    for i in range(1,len(cl)):
        up=hi[i]-hi[i-1]; dn=lo[i-1]-lo[i]
        pd.append(up if up>dn and up>0 else 0); md.append(dn if dn>up and dn>0 else 0)
        tr.append(max(hi[i]-lo[i],abs(hi[i]-cl[i-1]),abs(lo[i]-cl[i-1])))
    trs=sum(tr[-14:]) or 1
    pdi=100*sum(pd[-14:])/trs; mdi=100*sum(md[-14:])/trs
    adx=100*abs(pdi-mdi)/(pdi+mdi) if pdi+mdi else 0
    return {"price":cl[-1],"ema5":ema(cl,5),"ema20":ema(cl,20),"rsi":rsi,
            "macd":macd,"macds":sig,"adx":adx,"pdi":pdi,"mdi":mdi,
            "atr":sum(tr[-14:])/14,"vr":vol[-1]/(sum(vol[-21:-1])/20 or 1),
            "support":min(lo[-21:-1]),"resistance":max(hi[-21:-1])}

STABLE_BASES = {"USDT","USDC","BUSD","FDUSD","TUSD","USDP","DAI","USDE","USD1","RLUSD","PYUSD","EUR"}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR")
BLOCKED_BASES = {"NVDAB", "MSTRB", "SPCXB", "SOXLB"}

def eligible_symbol(symbol):
    """Conservative spot-only filter; reject stablecoin, leveraged and tokenized-equity bases."""
    if not symbol.endswith("USDT"):
        return False
    base = symbol[:-4]
    if not base or base in STABLE_BASES or base in BLOCKED_BASES:
        return False
    if base.endswith(LEVERAGED_SUFFIXES):
        return False
    # Binance tokenized-equity symbols commonly use a trailing B (e.g. NVDAB).
    if base.endswith("B"):
        return False
    return True

def signal(x):
    score=0
    if x["ema5"]>x["ema20"]:score+=2
    if x["macd"]>x["macds"]:score+=2
    if 52<=x["rsi"]<=66:score+=1
    if x["adx"]>=20 and x["pdi"]>x["mdi"]:score+=1
    if x["vr"]>=1.2:score+=1
    if (x["resistance"]-x["price"])/x["price"]<.003:score-=1
    return ("LONG" if score>=MIN_SCORE else None),score

def pnl(p,price): return (price-p["entry"])*p["qty"]*USDTRY

def close(p,price,reason):
    if p not in S["positions"]:return
    gross=pnl(p,price); fee=p["allocation"]*FEE
    net=gross-p["entry_fee"]-fee
    S["balance"]+=p["allocation"]+gross-fee; S["realized"]+=net
    S["positions"].remove(p)
    closed_at=time.time()
    t={"market":"spot","symbol":p["symbol"],"side":"LONG","entry":p["entry"],
       "exit":price,"gross_tl":round(gross,2),"entry_fee_tl":round(p["entry_fee"],4),"exit_fee_tl":round(fee,4),"fees_tl":round(p["entry_fee"]+fee,4),"net_tl":round(net,2),"reason":reason,"created":closed_at,
       "entry_time":p.get("entry_time"),"duration_seconds":round(closed_at-p["entry_time"],1) if p.get("entry_time") else None,
       "entry_score":p.get("score"),"entry_indicators":p.get("entry_indicators",{})}
    record_trade(t)
    try:
        agent_evaluation.resolve(p['symbol'], net, reason, p.get('agent_assessment_id'))
    except Exception as e:
        S['market_errors']['agent_outcome'] = str(e)[:180]
    persist()

def manage_exit(sym,price,candle_id=None):
    """Close a triggered paper position once and report whether an exit occurred."""
    for p in list(S["positions"]):
        if p["symbol"]==sym:
            if price<=p["stop"]:
                close(p,price,"STOP_LOSS")
                if candle_id is not None:S["exit_guard"][sym]=candle_id
                return True
            if price>=p["target"]:
                close(p,price,"TAKE_PROFIT")
                if candle_id is not None:S["exit_guard"][sym]=candle_id
                return True
    return False

def evaluate(sym,x,candle_id=None):
    price=x["price"]; S["prices"]["spot:"+sym]=price
    # Do not open a fresh position on the same evaluation that closes one.
    if manage_exit(sym,price,candle_id):
        return
    # If an intrabar stop/target fired, block re-entry until the next candle.
    if candle_id is not None and S["exit_guard"].get(sym)==candle_id:
        return
    side,score=signal(x)
    if not eligible_symbol(sym) or not side or len(S["positions"])>=MAX_POS or any(p["symbol"]==sym for p in S["positions"]):return

    # Check whether the engine can actually open a paper position before
    # persisting a shadow assessment. This prevents orphaned pending records
    # when the remaining balance is below the minimum allocation.
    allocation=min(S["balance"]/(1+FEE),S["balance"]*ALLOC)
    if allocation<100:return

    # Shadow evaluation: agents observe every executable engine candidate, but
    # cannot veto, create, close, or modify a paper position in this phase.
    assessment_id = None
    try:
        stats = performance_stats()
        shadow = agent_team.assess(
            symbol=sym, values=x, score=score, balance=float(S["balance"]),
            positions=list(S["positions"]), max_positions=MAX_POS,
            daily_net_pnl=float(stats.get("daily", {}).get("net_pnl_tl", 0)),
            start_capital=START_TL, performance=stats,
        )
        S["agent_assessments"].insert(0, {
            "symbol": sym, "created": time.time(),
            "engine_signal": side, "engine_score": score,
            "agent_decision": shadow["decision"],
            "agents": shadow["agents"],
        })
        S["agent_assessments"] = S["agent_assessments"][:100]
        assessment_id = agent_evaluation.record(sym, shadow['decision'], score)
    except Exception as e:
        S["market_errors"]["agent_shadow"] = str(e)[:180]
    qty=allocation/(USDTRY*price)
    pct=min(.03,max(.01,1.5*x["atr"]/price))
    fee=allocation*FEE
    S["balance"]-=allocation+fee
    S["positions"].append({"market":"spot","symbol":sym,"side":"LONG","entry":price,
        "qty":qty,"allocation":allocation,"entry_fee":fee,"stop":price*(1-pct),
        "target":price*(1+pct*1.8),"score":score,"entry_time":time.time(),
        "entry_indicators":{k:round(float(x[k]),8) for k in ("rsi","adx","pdi","mdi","atr","vr","ema5","ema20","macd","macds") if k in x},
        "agent_assessment_id":assessment_id})
    S["signals"].insert(0,{"symbol":sym,"side":side,"score":score,"created":time.time()})
    S["signals"]=S["signals"][:30]; persist()

async def get_json(url,params=None):
    async with session.get(url,params=params,timeout=aiohttp.ClientTimeout(total=20)) as r:
        if r.status!=200:raise RuntimeError(f"HTTP {r.status}: {(await r.text())[:180]}")
        return await r.json()

async def discover():
    info,tickers=await asyncio.gather(get_json(REST+"/api/v3/exchangeInfo"),get_json(REST+"/api/v3/ticker/24hr"))
    valid={x["symbol"] for x in info["symbols"] if x.get("quoteAsset")=="USDT" and x.get("status")=="TRADING" and x.get("isSpotTradingAllowed",True)}
    ranked=[]
    for t in tickers:
        try:
            if t["symbol"] in valid and eligible_symbol(t["symbol"]) and float(t.get("quoteVolume",0))>=MIN_VOL:
                ranked.append((float(t["quoteVolume"]),t["symbol"]))
        except (ValueError,TypeError,KeyError):pass
    ranked.sort(reverse=True)
    return [s for _,s in ranked[:MAX_SYMBOLS]]

async def warm_symbol(sym,sem):
    async with sem:
        try:
            rows=await get_json(REST+"/api/v3/klines",{"symbol":sym,"interval":"1m","limit":100})
            now=int(time.time()*1000)
            for k in rows:
                if int(k[6])<=now:
                    C[sym].append({"o":float(k[1]),"h":float(k[2]),"l":float(k[3]),"c":float(k[4]),"v":float(k[5])})
            # Publish the latest completed warmup close immediately. The live
            # WebSocket will replace it as soon as its first market event arrives.
            if C[sym]:
                S["prices"]["spot:"+sym]=C[sym][-1]["c"]
                S["updated"]=time.time()
        except Exception as e:S["market_errors"]["warmup:"+sym]=str(e)[:160]

async def stream(chunk):
    names="/".join(s.lower()+"@kline_1m" for s in chunk)
    url=WS+"?streams="+names; delay=2
    while True:
        try:
            async with websockets.connect(url,ping_interval=20,ping_timeout=20,close_timeout=10,max_size=2**22) as ws:
                delay=2
                async for raw in ws:
                    k=json.loads(raw).get("data",{}).get("k")
                    if not k:continue
                    sym=k["s"]; price=float(k["c"]); S["prices"]["spot:"+sym]=price
                    exited=manage_exit(sym,price,k.get("t"))
                    if k.get("x"):
                        C[sym].append({"o":float(k["o"]),"h":float(k["h"]),"l":float(k["l"]),"c":price,"v":float(k["v"])})
                        S["warmup"]["spot"]=sum(len(C[s])>=WARMUP for s in symbols)
                        x=indicators(sym)
                        if x and not exited:evaluate(sym,x,k.get("t"))
                    S["updated"]=time.time()
        except asyncio.CancelledError:raise
        except Exception as e:
            S["market_errors"]["spot_websocket"]=str(e)[:220]; S["status"]="partial"
            await asyncio.sleep(delay); delay=min(delay*2,30)

async def worker():
    sem=asyncio.Semaphore(8)
    await asyncio.gather(*(warm_symbol(s,sem) for s in symbols))
    S["warmup"]["spot"]=sum(len(C[s])>=WARMUP for s in symbols)
    chunks=[symbols[i:i+40] for i in range(0,len(symbols),40)]
    S["status"]="running" if S["warmup"]["spot"] else "warming_up"
    await asyncio.gather(*(stream(c) for c in chunks))

def snapshot_equity_value():
    unrealized=0.0
    invested=0.0
    for p in S["positions"]:
        px=S["prices"].get("spot:"+p["symbol"],p["entry"])
        unrealized+=pnl(p,px)
        invested+=p["allocation"]
    return round(S["balance"]+invested+unrealized,2)

def save_equity_snapshot():
    with db() as c:
        ensure_schema(c)
        c.execute("INSERT INTO equity_snapshots(equity,created) VALUES(?,?)",(snapshot_equity_value(),time.time()))

async def equity_history_worker():
    while True:
        try:
            save_equity_snapshot()
        except Exception as e:
            S["market_errors"]["performance_storage"]=str(e)[:180]
        await asyncio.sleep(60)

def performance_stats():
    now=time.time()
    with db() as c:
        ensure_schema(c)
        rows=c.execute("SELECT data FROM trades ORDER BY id ASC").fetchall()
        points=c.execute("SELECT equity,created FROM equity_snapshots ORDER BY id ASC").fetchall()
    trades=[json.loads(row["data"]) for row in rows]
    def summary(items):
        wins=[float(t.get("net_tl",0)) for t in items if float(t.get("net_tl",0))>0]
        losses=[float(t.get("net_tl",0)) for t in items if float(t.get("net_tl",0))<0]
        gross_wins=sum(wins); gross_losses=abs(sum(losses))
        net=sum(float(t.get("net_tl",0)) for t in items)
        return {"net_pnl_tl":round(net,2),
                "trade_count":len(items),
                "win_rate_pct":round(100*len(wins)/len(items),2) if items else 0,
                "average_win_tl":round(sum(wins)/len(wins),2) if wins else 0,
                "average_loss_tl":round(sum(losses)/len(losses),2) if losses else 0,
                "expectancy_tl":round(net/len(items),2) if items else 0,
                "profit_factor":round(gross_wins/gross_losses,3) if gross_losses else (None if not gross_wins else "infinite"),
                "total_fees_tl":round(sum(float(t.get("fees_tl",0)) for t in items),2),
                "stop_loss_count":sum(t.get("reason")=="STOP_LOSS" for t in items),
                "take_profit_count":sum(t.get("reason")=="TAKE_PROFIT" for t in items),
                "average_hold_minutes":round(sum(float(t.get("duration_seconds") or 0) for t in items)/len(items)/60,1) if items else 0}
    equity=[float(p["equity"]) for p in points] or [START_TL]
    peak=equity[0]
    drawdown=0.0
    for value in equity:
        peak=max(peak,value)
        if peak>0:
            drawdown=max(drawdown,(peak-value)/peak*100)
    return {"daily":summary([t for t in trades if float(t.get("created",0))>=now-86400]),
            "weekly":summary([t for t in trades if float(t.get("created",0))>=now-604800]),
            "total":summary(trades),"max_drawdown_pct":round(drawdown,2),
            "history_points":len(points),
            "fee_note":"Eski işlemlerde komisyon alanı bulunmayabilir."}

def snapshot():
    z=dict(S); z["positions"]=[dict(p) for p in S["positions"]]
    up=0; invested=0
    for p in S["positions"]:
        px=S["prices"].get("spot:"+p["symbol"],p["entry"])
        up+=pnl(p,px); invested+=p["allocation"]
    z["open_count"]=len(S["positions"]); z["unrealized"]=round(up,2)
    z["equity"]=round(S["balance"]+invested+up,2); z["usdtry_assumption"]=USDTRY
    z["storage"]="postgresql" if DATABASE_URL else "sqlite_local_not_persistent_on_render_free"
    try: z["performance"]=performance_stats()
    except Exception as e: z["performance"]={"error":str(e)[:180]}
    z["max_positions"]=MAX_POS
    return z

@asynccontextmanager
async def lifespan(app):
    global session,tasks,symbols
    load_state(); save_equity_snapshot(); session=aiohttp.ClientSession(headers={"User-Agent":"ASTRA-TRADER-AI/5.4"})
    try:
        symbols=await discover(); S["spot_count"]=len(symbols); S["futures_count"]=0
        S["status"]="warming_up"
        if symbols:tasks=[asyncio.create_task(worker()),asyncio.create_task(equity_history_worker())]
        else:raise RuntimeError("USDT spot paritesi bulunamadı")
    except Exception as e:S["market_errors"]["spot"]=str(e)[:220]; S["status"]="partial"
    yield
    for t in tasks:t.cancel()
    if tasks:await asyncio.gather(*tasks,return_exceptions=True)
    await session.close()

app=FastAPI(title="ASTRA TRADER AI V5.4 Performance",lifespan=lifespan)

@app.get("/")
async def home():return HTMLResponse(PAGE)
@app.get("/health")
async def health():return JSONResponse(snapshot())
@app.get("/api/state")
async def api_state():return JSONResponse(snapshot())

@app.get("/api/markets")
async def api_markets():
    """Return warmed spot symbols with their current indicators and signal score."""
    items=[]
    for sym in symbols:
        x=indicators(sym)
        if not x:continue
        side,score=signal(x)
        items.append({"symbol":sym,"price":x["price"],"change_signal":side or "—",
                      "score":score,"rsi":round(x["rsi"],2),"adx":round(x["adx"],2),
                      "pdi":round(x["pdi"],2),"mdi":round(x["mdi"],2),
                      "ema5":x["ema5"],"ema20":x["ema20"],"macd":x["macd"],
                      "macds":x["macds"],"atr":x["atr"],"volume_ratio":round(x["vr"],2),
                      "support":x["support"],"resistance":x["resistance"]})
    items.sort(key=lambda item:(item["score"],item["volume_ratio"]),reverse=True)
    return JSONResponse({"items":items,"count":len(items),"updated":time.time()})

@app.get("/api/market/{symbol}")
async def api_market(symbol:str):
    sym=symbol.upper()
    if sym not in C or len(C[sym])<WARMUP:
        return JSONResponse({"error":"Sembol verisi hazır değil"},status_code=404)
    rows=list(C[sym])[-120:]
    return JSONResponse({"symbol":sym,"candles":rows,"indicators":indicators(sym),
                         "updated":time.time()})

@app.get("/api/agents/status")
async def api_agents_status():
    """Describe the V5.7 specialist agents and their safety mode."""
    stats = performance_stats()
    learning = agent_team.performance.evaluate(stats)
    return JSONResponse({
        "version": "5.7-shadow",
        "mode": "advisory_only",
        "real_orders_enabled": False,
        "agent_count": 5,
        "agents": [
            {"name": "market_scanner", "role": "Ranks eligible spot markets and identifies candidates."},
            {"name": "technical_analyst", "role": "Checks trend, momentum, RSI, directional strength and volume."},
            {"name": "risk_manager", "role": "Checks capacity, duplicate exposure, balance and daily loss limit."},
            {"name": "trade_supervisor", "role": "Combines specialist decisions; advisory only, no order execution."},
            agent_team.serialize(learning),
        ],
        "performance": stats.get("total", {}),
    })


@app.get("/api/agents/assess/{symbol}")
async def api_agents_assess(symbol: str):
    """Run the specialist agents for one warmed symbol without placing an order."""
    sym = symbol.upper()
    values = indicators(sym)
    if not values:
        return JSONResponse({"error": "Sembol verisi hazır değil"}, status_code=404)
    side, score = signal(values)
    stats = performance_stats()
    report = agent_team.assess(
        symbol=sym, values=values, score=score, balance=float(S["balance"]),
        positions=list(S["positions"]), max_positions=MAX_POS,
        daily_net_pnl=float(stats.get("daily", {}).get("net_pnl_tl", 0)),
        start_capital=START_TL, performance=stats,
    )
    report["market_signal"] = side
    report["score"] = score
    return JSONResponse(report)


@app.get("/api/agents/performance")
async def api_agents_performance():
    """Compare shadow-agent decisions with completed paper-trade outcomes."""
    try:
        return JSONResponse({"mode":"advisory_only","real_orders_enabled":False,"comparison":agent_evaluation.summary()})
    except Exception as e:
        return JSONResponse({"error":str(e)[:180],"mode":"advisory_only","real_orders_enabled":False},status_code=503)


@app.get("/api/agents/recent")
async def api_agents_recent():
    """Return recent shadow assessments made during normal market scanning."""
    return JSONResponse({
        "mode": "advisory_only",
        "real_orders_enabled": False,
        "count": len(S.get("agent_assessments", [])),
        "items": S.get("agent_assessments", []),
    })


@app.get("/api/performance/history")
async def api_performance_history():
    with db() as c:
        ensure_schema(c)
        rows=c.execute("SELECT equity,created FROM equity_snapshots ORDER BY id DESC LIMIT 500").fetchall()
    points=[{"equity":float(row["equity"]),"created":float(row["created"])} for row in reversed(rows)]
    return JSONResponse({"points":points,"count":len(points)})

@app.websocket("/ws")
async def ws_api(ws:WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.send_json(snapshot())
            try:await asyncio.wait_for(ws.receive_text(),15)
            except asyncio.TimeoutError:pass
    except WebSocketDisconnect:pass

PAGE="""<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#08111f">
<title>ASTRA TRADER AI</title>
<style>
:root{color-scheme:dark;--bg:#08111f;--panel:#101d30;--panel2:#14243a;--line:#23364f;--muted:#8fa3bd;--text:#edf4ff;--teal:#36d6c3;--green:#45d69a;--red:#ff7185;--amber:#f5c46b}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 85% -10%,#123b4b 0,transparent 36%),var(--bg);color:var(--text);font:14px Inter,system-ui,-apple-system,Segoe UI,sans-serif}
.shell{max-width:1180px;margin:auto;padding:20px 18px 48px}.top{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:8px 0 20px}.brand{display:flex;align-items:center;gap:11px}.mark{width:39px;height:39px;border-radius:13px;background:linear-gradient(135deg,#36d6c3,#168a9c);display:grid;place-items:center;color:#061522;font-weight:900;font-size:20px;box-shadow:0 8px 30px #1cc8b333}.brand h1{font-size:18px;letter-spacing:.08em;margin:0}.brand small{display:block;color:var(--muted);font-size:11px;letter-spacing:.12em;margin-top:3px}.pill{border:1px solid #245b58;background:#0d2b31;color:var(--teal);border-radius:99px;padding:8px 12px;font-size:11px;font-weight:700;white-space:nowrap}.hero{display:flex;justify-content:space-between;align-items:flex-end;gap:18px;margin:8px 0 18px}.eyebrow{color:var(--teal);font-size:11px;letter-spacing:.16em;font-weight:800}.hero h2{font-size:clamp(23px,4vw,34px);margin:7px 0 6px;letter-spacing:-.04em}.sub{color:var(--muted);font-size:13px}.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px}.card,.panel{background:linear-gradient(145deg,#122139,#0e1a2c);border:1px solid var(--line);border-radius:17px}.card{padding:16px;min-height:112px}.k{color:var(--muted);font-size:11px;font-weight:650}.v{font-size:clamp(20px,3vw,27px);font-weight:750;letter-spacing:-.04em;margin:12px 0 5px;font-variant-numeric:tabular-nums}.hint{font-size:11px;color:var(--muted)}.positive{color:var(--green)}.negative{color:var(--red)}.teal{color:var(--teal)}.layout{display:grid;grid-template-columns:1.25fr .75fr;gap:12px;margin-top:12px}.panel{padding:17px;min-width:0}.panel-head{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:13px}.panel h3{font-size:14px;margin:0}.tag{font-size:10px;color:var(--muted);border:1px solid var(--line);border-radius:7px;padding:5px 8px}.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}.stat{background:#0a1727;border:1px solid #1d3048;border-radius:11px;padding:11px}.stat b{display:block;font-size:17px;margin-top:7px}.stat span{color:var(--muted);font-size:10px}.bar{height:7px;background:#1b2b40;border-radius:10px;overflow:hidden;margin:12px 0 7px}.bar i{display:block;height:100%;background:linear-gradient(90deg,#168a9c,var(--teal));width:0}.muted{color:var(--muted)}.table-wrap{overflow-x:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:12px}th{text-align:left;color:var(--muted);font-weight:600;padding:10px 8px;border-bottom:1px solid var(--line)}td{padding:12px 8px;border-bottom:1px solid #1c2c42;font-variant-numeric:tabular-nums}.symbol{font-weight:750}.side{color:var(--green);font-size:10px;font-weight:800}.empty{color:var(--muted);padding:18px 8px}.signal-list{display:grid;gap:8px}.signal{display:flex;justify-content:space-between;align-items:center;padding:10px 11px;border-radius:10px;background:#0a1727;border:1px solid #1d3048}.signal b{font-size:12px}.score{color:var(--teal);font-weight:800}.footer{color:#71849e;font-size:10px;line-height:1.6;margin:15px 2px}.wide{margin-top:12px}.system{display:flex;align-items:center;gap:7px}.dot{width:7px;height:7px;border-radius:50%;background:var(--green);box-shadow:0 0 12px #45d69a88}.warn{color:var(--amber)}@media(max-width:760px){.shell{padding:14px 12px 36px}.grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}.layout{grid-template-columns:1fr}.hero{align-items:flex-start;flex-direction:column}.card{min-height:102px;padding:13px}.panel{padding:14px}.v{font-size:22px}.brand h1{font-size:16px}}@media(min-width:761px){.shell{padding-top:26px}}
</style>
</head>
<body><main class="shell">
<header class="top"><div class="brand"><div class="mark">A</div><div><h1>ASTRA TRADER AI</h1><small>INTELLIGENT PAPER TRADING</small></div></div><div class="pill system"><i class="dot" id="dot"></i><span id="status">BAĞLANIYOR</span></div></header>
<section class="hero"><div><div class="eyebrow">TRADING OVERVIEW / V5.5</div><h2>Kontrol merkezi</h2><div class="sub">Piyasayı izle. Sinyalleri değerlendir. Sanal performansı ölç.</div></div><div class="tag" id="updated">Veri bekleniyor</div></section>
<section class="grid">
<div class="card"><div class="k">TOPLAM ÖZ SERMAYE</div><div class="v" id="equity">—</div><div class="hint">Sanal portföy değeri</div></div>
<div class="card"><div class="k">KULLANILABİLİR BAKİYE</div><div class="v" id="balance">—</div><div class="hint">Açık pozisyonlar hariç</div></div>
<div class="card"><div class="k">GERÇEKLEŞEN K/Z</div><div class="v" id="realized">—</div><div class="hint">Kapanmış işlemler</div></div>
<div class="card"><div class="k">AÇIK POZİSYON</div><div class="v" id="count">—</div><div class="hint" id="unrealized">Anlık açık K/Z: —</div></div>
</section>
<div class="layout">
<section class="panel"><div class="panel-head"><h3>Portföy durumu</h3><span class="tag" id="mode">SPOT PAPER</span></div><div class="stats"><div class="stat"><span>Spot parite</span><b id="spot">—</b></div><div class="stat"><span>Isınan sembol</span><b id="warmup">—</b></div><div class="stat"><span>Futures</span><b id="futures">Kapalı</b></div></div><div class="bar"><i id="capacity"></i></div><div class="hint" id="capacityText">Pozisyon kapasitesi yükleniyor</div></section>
<section class="panel"><div class="panel-head"><h3>AI sinyalleri</h3><span class="tag">SON TESPİTLER</span></div><div class="signal-list" id="signals"><div class="empty">Sinyal bekleniyor</div></div></section>
</div>
<section class="panel wide"><div class="panel-head"><h3>Açık pozisyonlar</h3><span class="tag" id="positionTag">0 pozisyon</span></div><div class="table-wrap"><table><thead><tr><th>PARİTE</th><th>YÖN</th><th>GİRİŞ</th><th>STOP</th><th>HEDEF</th><th>AYRILAN</th></tr></thead><tbody id="positions"><tr><td class="empty" colspan="6">Pozisyonlar yükleniyor</td></tr></tbody></table></div></section>
<section class="panel wide"><div class="panel-head"><h3>İşlem geçmişi</h3><span class="tag">SON 15 İŞLEM</span></div><div class="table-wrap"><table><thead><tr><th>PARİTE</th><th>GİRİŞ</th><th>ÇIKIŞ</th><th>NET K/Z</th><th>SONUÇ</th></tr></thead><tbody id="trades"><tr><td class="empty" colspan="5">Henüz kapanmış işlem yok</td></tr></tbody></table></div></section>
<section class="panel wide"><div class="panel-head"><h3>Performans özeti</h3><span class="tag">KAYITLI VERİ</span></div><div id="performance" class="muted">Performans verileri yükleniyor</div></section>
<section class="panel wide"><div class="panel-head"><h3>Piyasa tarayıcısı</h3><span class="tag" id="marketCount">Veri bekleniyor</span></div><div class="table-wrap"><table><thead><tr><th>PARİTE</th><th>FİYAT</th><th>SİNYAL</th><th>SKOR</th><th>RSI</th><th>ADX</th><th>HACİM</th></tr></thead><tbody id="marketRows"><tr><td class="empty" colspan="7">Piyasa verileri yükleniyor</td></tr></tbody></table></div></section>
<section class="panel wide"><div class="panel-head"><h3>Seçili parite grafiği</h3><select id="chartSymbol" aria-label="Grafik paritesi"><option value="">Parite seç</option></select></div><canvas id="priceChart" height="180" style="width:100%;height:180px;display:block"></canvas><div class="stats" id="chartStats"><div class="stat"><span>RSI</span><b>—</b></div><div class="stat"><span>ADX</span><b>—</b></div><div class="stat"><span>ATR</span><b>—</b></div></div></section>
<section class="panel wide"><div class="panel-head"><h3>Ölçülen performans</h3><span class="tag">ÖZ SERMAYE GEÇMİŞİ</span></div><canvas id="equityChart" height="150" style="width:100%;height:150px;display:block"></canvas><div class="hint" id="historyNote">Öz sermaye kayıtları yükleniyor</div></section>
<div class="footer">ASTRA V5.6 • Demo / paper trading only. Gerçek emir gönderilmez. Piyasa verileri ve sanal sonuçlar yatırım getirisi garantisi değildir. USD/TRY dönüşümü mevcut demo varsayımını kullanır. BIST ve ABD piyasaları bu sürümde henüz bağlı değildir.</div>
</main>
<script>
const money=x=>Number(x||0).toLocaleString('tr-TR',{minimumFractionDigits:2,maximumFractionDigits:2})+' TL';
const price=x=>Number(x||0).toLocaleString('tr-TR',{maximumFractionDigits:8});
const el=id=>document.getElementById(id);
function render(s){
el('status').textContent=(s.status||'unknown').toUpperCase();el('dot').style.background=s.status==='running'?'#45d69a':'#f5c46b';
el('equity').textContent=money(s.equity);el('balance').textContent=money(s.balance);el('realized').textContent=money(s.realized);
el('realized').className='v '+(Number(s.realized)>=0?'positive':'negative');
el('count').textContent=(s.open_count??0)+' / '+(s.max_positions??6);el('unrealized').textContent='Anlık açık K/Z: '+money(s.unrealized);
el('unrealized').className='hint '+(Number(s.unrealized)>=0?'positive':'negative');
el('spot').textContent=s.spot_count??0;el('warmup').textContent=(s.warmup?.spot??0)+' / '+(s.spot_count??0);el('futures').textContent=(s.futures_count??0)===0?'Kapalı':s.futures_count;
el('capacity').style.width=Math.min(100,100*(s.open_count||0)/(s.max_positions||6))+'%';el('capacityText').textContent='Kullanılan kapasite: '+(s.open_count||0)+' / '+(s.max_positions||6);
el('mode').textContent=(s.mode||'paper').replaceAll('_',' ').toUpperCase();el('positionTag').textContent=(s.open_count||0)+' pozisyon';
el('updated').textContent='Son güncelleme: '+new Date((s.updated||Date.now()/1000)*1000).toLocaleTimeString('tr-TR');
const ps=s.positions||[];el('positions').innerHTML=ps.length?ps.map(p=>'<tr><td class="symbol">'+p.symbol+'</td><td class="side">'+p.side+'</td><td>'+price(p.entry)+'</td><td class="negative">'+price(p.stop)+'</td><td class="positive">'+price(p.target)+'</td><td>'+money(p.allocation)+'</td></tr>').join(''):'<tr><td class="empty" colspan="6">Açık pozisyon bulunmuyor</td></tr>';
const sig=s.signals||[];el('signals').innerHTML=sig.length?sig.slice(0,5).map(x=>'<div class="signal"><b>'+x.symbol+' <span class="muted">'+x.side+'</span></b><span class="score">SKOR '+x.score+'</span></div>').join(''):'<div class="empty">Şu anda yeni sinyal yok</div>';
const ts=s.trades||[];el('trades').innerHTML=ts.length?ts.slice(0,15).map(t=>'<tr><td class="symbol">'+t.symbol+'</td><td>'+price(t.entry)+'</td><td>'+price(t.exit)+'</td><td class="'+(Number(t.net_tl)>=0?'positive':'negative')+'">'+money(t.net_tl)+'</td><td>'+String(t.reason||'—').replaceAll('_',' ')+'</td></tr>').join(''):'<tr><td class="empty" colspan="5">Henüz kapanmış işlem yok</td></tr>';
const p=s.performance;if(p&&!p.error){const line=(name,v)=>name+': '+money(v.net_pnl_tl)+' · '+v.trade_count+' işlem · '+Number(v.win_rate_pct||0).toLocaleString('tr-TR')+'% başarı · '+money(v.total_fees_tl)+' komisyon';el('performance').textContent=[line('24 saat',p.daily),line('7 gün',p.weekly),line('Toplam',p.total),'Maksimum düşüş: '+p.max_drawdown_pct+'%'].join('  |  ')}else{el('performance').textContent='Performans verisi henüz yok'}
}
async function update(){try{const r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw new Error('API '+r.status);render(await r.json())}catch(e){el('status').textContent='BAĞLANTI BEKLENİYOR';el('dot').style.background='#ff7185'}}
async function loadMarkets(){try{const d=await (await fetch('/api/markets',{cache:'no-store'})).json();const rows=d.items||[];el('marketCount').textContent=d.count+' parite';el('marketRows').innerHTML=rows.slice(0,30).map(x=>'<tr data-symbol="'+x.symbol+'"><td class="symbol">'+x.symbol+'</td><td>'+price(x.price)+'</td><td class="'+(x.change_signal==='LONG'?'positive':'muted')+'">'+x.change_signal+'</td><td class="score">'+x.score+'/7</td><td>'+x.rsi+'</td><td>'+x.adx+'</td><td>'+x.volume_ratio+'x</td></tr>').join('')||'<tr><td class="empty" colspan="7">Isınma tamamlanınca veriler görünecek</td></tr>';const sel=el('chartSymbol');const current=sel.value;sel.innerHTML='<option value="">Parite seç</option>'+rows.slice(0,50).map(x=>'<option value="'+x.symbol+'">'+x.symbol+'</option>').join('');if(current&&rows.some(x=>x.symbol===current))sel.value=current;else if(rows.length){sel.value=rows[0].symbol;loadChart(sel.value)}}catch(e){el('marketCount').textContent='Bağlantı bekleniyor'}}
function drawLine(canvasId,values){const cv=el(canvasId),ctx=cv.getContext('2d'),w=cv.clientWidth||cv.width,h=cv.clientHeight||180;cv.width=w*devicePixelRatio;cv.height=h*devicePixelRatio;ctx.scale(devicePixelRatio,devicePixelRatio);ctx.clearRect(0,0,w,h);if(!values.length){ctx.fillStyle='#8fa3bd';ctx.fillText('Henüz yeterli veri yok',12,24);return}const min=Math.min(...values),max=Math.max(...values),span=max-min||1;ctx.strokeStyle='#36d6c3';ctx.lineWidth=2;ctx.beginPath();values.forEach((v,i)=>{const x=12+i*(w-24)/Math.max(1,values.length-1),y=h-12-(v-min)/span*(h-28);if(i===0)ctx.moveTo(x,y);else ctx.lineTo(x,y)});ctx.stroke()}
async function loadChart(sym){if(!sym)return;try{const d=await (await fetch('/api/market/'+encodeURIComponent(sym))).json();drawLine('priceChart',(d.candles||[]).map(x=>Number(x.c)));const x=d.indicators||{};el('chartStats').innerHTML=[['RSI',x.rsi],['ADX',x.adx],['ATR',x.atr]].map(a=>'<div class="stat"><span>'+a[0]+'</span><b>'+Number(a[1]||0).toFixed(2)+'</b></div>').join('')}catch(e){drawLine('priceChart',[])}}
async function loadHistory(){try{const d=await (await fetch('/api/performance/history')).json();const pts=d.points||[];drawLine('equityChart',pts.map(x=>Number(x.equity)));el('historyNote').textContent=pts.length+' kayıt · '+(pts.length?'Son değer: '+money(pts[pts.length-1].equity):'Henüz geçmiş yok')}catch(e){el('historyNote').textContent='Geçmiş verisi alınamadı'}}
el('chartSymbol').addEventListener('change',e=>loadChart(e.target.value));update();loadMarkets();loadHistory();setInterval(update,5000);setInterval(loadMarkets,15000);setInterval(loadHistory,60000);
</script></body></html>"""



