
import asyncio,json,time
from collections import defaultdict,deque
from contextlib import asynccontextmanager
import aiohttp
from fastapi import FastAPI,WebSocket,WebSocketDisconnect
from fastapi.responses import HTMLResponse,JSONResponse

START=10000.0; TL=35.0; MAX_POS=10; CAP=300; MIN_VOL=1_000_000
CHUNK=50; ALLOC=.08; FEE=.001
SREST="https://data-api.binance.vision"; SWSS="wss://data-stream.binance.vision"
FREST="https://fapi.binance.com"; FWSS="wss://fstream.binance.com/market/stream"
S={"status":"starting","balance":START,"realized":0.0,"prices":{},"positions":[],"trades":[],"signals":[],"spot_count":0,"futures_count":0,"market_errors":{},"warmup":{"spot":0,"futures":0},"max_positions":MAX_POS,"updated":time.time(),"note":"Paper trading only. No exchange keys or real orders."}
C={m:defaultdict(lambda:deque(maxlen=160)) for m in ("spot","futures")}
SY={"spot":[],"futures":[]}; session=None; tasks=[]

def ema(a,n):
 if len(a)<n:return None
 v=sum(a[:n])/n;k=2/(n+1)
 for x in a[n:]:v=x*k+v*(1-k)
 return v
def indicators(m,s):
 r=list(C[m][s])
 if len(r)<35:return None
 c=[x["c"] for x in r];h=[x["h"] for x in r];l=[x["l"] for x in r];v=[x["v"] for x in r]
 gains=[max(0,c[i]-c[i-1]) for i in range(len(c)-14,len(c))]
 losses=[max(0,c[i-1]-c[i]) for i in range(len(c)-14,len(c))]
 ag=sum(gains)/14;al=sum(losses)/14;rs=100 if al==0 else 100-100/(1+ag/al)
 ml=[ema(c[:i],12)-ema(c[:i],26) for i in range(26,len(c)+1)]
 macd=ml[-1];sig=ema(ml,9)
 tr=[];pd=[];md=[]
 for i in range(1,len(c)):
  up=h[i]-h[i-1];dn=l[i-1]-l[i]
  pd.append(up if up>dn and up>0 else 0);md.append(dn if dn>up and dn>0 else 0)
  tr.append(max(h[i]-l[i],abs(h[i]-c[i-1]),abs(l[i]-c[i-1])))
 trs=sum(tr[-14:]) or 1
 pdi=100*sum(pd[-14:])/trs;mdi=100*sum(md[-14:])/trs
 dx=100*abs(pdi-mdi)/(pdi+mdi) if pdi+mdi else 0
 av=sum(tr[-14:])/14;avg=sum(v[-20:-1])/19 or 1
 return dict(price=c[-1],ema5=ema(c,5),ema20=ema(c,20),rsi=rs,macd=macd,macds=sig,adx=dx,pdi=pdi,mdi=mdi,atr=av,vr=v[-1]/avg,support=min(l[-21:-1]),resistance=max(h[-21:-1]))
def score(m,x):
 lo=sh=0
 if x["ema5"]>x["ema20"]:lo+=2
 else:sh+=2
 if x["macd"]>x["macds"]:lo+=2
 else:sh+=2
 if 50<=x["rsi"]<=68:lo+=1
 if 32<=x["rsi"]<50:sh+=1
 if x["adx"]>=18:
  if x["pdi"]>x["mdi"]:lo+=1
  elif x["mdi"]>x["pdi"]:sh+=1
 if x["vr"]>=1.2:
  if x["ema5"]>x["ema20"]:lo+=1
  else:sh+=1
 if (x["resistance"]-x["price"])/x["price"]<.003:lo-=1
 if (x["price"]-x["support"])/x["price"]<.003:sh-=1
 side="LONG" if lo>=5 and lo>sh else "SHORT" if sh>=5 and sh>lo else None
 if m=="spot" and side=="SHORT":side=None
 return side,max(lo,sh)
def pnl(p,price):
 return (price-p["entry"])*p["qty"]*(1 if p["side"]=="LONG" else -1)*TL
def close(p,price,why):
 if p not in S["positions"]:return
 gross=pnl(p,price);fee=p["allocation"]*FEE;net=gross-p["entry_fee"]-fee
 S["balance"]+=p["allocation"]+gross-fee;S["realized"]+=net;S["positions"].remove(p)
 S["trades"].insert(0,dict(market=p["market"],symbol=p["symbol"],side=p["side"],net_tl=net,reason=why))
 S["trades"]=S["trades"][:100]
def tick(m,s,x):
 price=x["price"];S["prices"][m+":"+s]=price
 for p in list(S["positions"]):
  if p["market"]==m and p["symbol"]==s:
   if (p["side"]=="LONG" and price<=p["stop"]) or (p["side"]=="SHORT" and price>=p["stop"]):close(p,price,"STOP_LOSS")
   elif (p["side"]=="LONG" and price>=p["target"]) or (p["side"]=="SHORT" and price<=p["target"]):close(p,price,"TAKE_PROFIT")
 side,sc=score(m,x)
 if not side or len(S["positions"])>=MAX_POS or any(p["market"]==m and p["symbol"]==s for p in S["positions"]):return
 allocation=min(S["balance"],S["balance"]*ALLOC)
 if allocation<50:return
 pct=min(.03,max(.01,1.5*x["atr"]/price));sl=price*(1-pct if side=="LONG" else 1+pct);tp=price*(1+pct*1.8 if side=="LONG" else 1-pct*1.8)
 fee=allocation*FEE;S["balance"]-=allocation+fee
 S["positions"].append(dict(market=m,symbol=s,side=side,entry=price,qty=allocation/TL/price,allocation=allocation,entry_fee=fee,stop=sl,target=tp,score=sc))
 S["signals"].insert(0,dict(market=m,symbol=s,side=side,score=sc));S["signals"]=S["signals"][:30]
async def get(url):
 async with session.get(url,timeout=aiohttp.ClientTimeout(total=25)) as r:
  if r.status!=200:raise RuntimeError(f"HTTP {r.status}: {(await r.text())[:100]}")
  return await r.json()
async def discover(m):
 base=SREST if m=="spot" else FREST
 ep="/api/v3/" if m=="spot" else "/fapi/v1/"
 info,ts=await asyncio.gather(get(base+ep+"exchangeInfo"),get(base+ep+"ticker/24hr"))
 valid={z["symbol"] for z in info["symbols"] if z.get("quoteAsset")=="USDT" and z.get("status")=="TRADING" and (m!="spot" or z.get("isSpotTradingAllowed",True))}
 rank=sorted(((float(t.get("quoteVolume",0)),t["symbol"]) for t in ts if t["symbol"] in valid and float(t.get("quoteVolume",0))>=MIN_VOL),reverse=True)
 return [s for _,s in rank[:CAP]]
async def discover_all():
 out=await asyncio.gather(discover("spot"),discover("futures"),return_exceptions=True)
 for m,v in zip(("spot","futures"),out):
  if isinstance(v,Exception):S["market_errors"][m]=str(v);SY[m]=[]
  else:SY[m]=v;S["market_errors"].pop(m,None)
 S["spot_count"]=len(SY["spot"]);S["futures_count"]=len(SY["futures"]);S["status"]="partial" if S["market_errors"] else "connecting"
async def connect(url):
 import websockets
 return await websockets.connect(url,ping_interval=20,ping_timeout=20,close_timeout=10,max_size=2**22)
async def stream(m,chunk):
 base=SWSS if m=="spot" else FWSS
 streams="/".join(s.lower()+"@kline_1m" for s in chunk)
 url=base+"/stream?streams="+streams if m=="spot" else base+"?streams="+streams
 wait=2
 while True:
  try:
   async with await connect(url) as ws:
    wait=2
    async for raw in ws:
     z=json.loads(raw).get("data",{});k=z.get("k")
     if not k:continue
     sym=k["s"];price=float(k["c"]);S["prices"][m+":"+sym]=price
     for p in list(S["positions"]):
      if p["market"]==m and p["symbol"]==sym:
       if (p["side"]=="LONG" and price<=p["stop"]) or (p["side"]=="SHORT" and price>=p["stop"]):close(p,price,"STOP_LOSS")
       elif (p["side"]=="LONG" and price>=p["target"]) or (p["side"]=="SHORT" and price<=p["target"]):close(p,price,"TAKE_PROFIT")
     if k.get("x"):
      C[m][sym].append(dict(o=float(k["o"]),h=float(k["h"]),l=float(k["l"]),c=price,v=float(k["v"])))
      S["warmup"][m]=sum(len(q)>=35 for q in C[m].values())
      x=indicators(m,sym)
      if x:tick(m,sym,x)
     S["updated"]=time.time()
  except asyncio.CancelledError:raise
  except Exception as e:
   S["market_errors"][m]="WebSocket: "+str(e);S["status"]="partial";await asyncio.sleep(wait);wait=min(wait*2,30)
async def run():
 await asyncio.gather(*(stream(m,SY[m][i:i+CHUNK]) for m in SY for i in range(0,len(SY[m]),CHUNK)))
def snapshot():
 z=dict(S);up=0;notional=0
 for p in S["positions"]:
  notional+=p["allocation"];up+=pnl(p,S["prices"].get(p["market"]+":"+p["symbol"],p["entry"]))
 z["open_count"]=len(S["positions"]);z["unrealized"]=round(up,2);z["equity"]=round(S["balance"]+notional+up,2)
 return z
@asynccontextmanager
async def lifespan(app):
 global session,tasks
 session=aiohttp.ClientSession(headers={"User-Agent":"ASTRA-TRADER-AI/5.1"})
 await discover_all();tasks=[asyncio.create_task(run())];yield
 for t in tasks:t.cancel()
 await asyncio.gather(*tasks,return_exceptions=True);await session.close()
app=FastAPI(title="ASTRA TRADER AI V5.1",lifespan=lifespan)
@app.get("/")
async def home():return HTMLResponse(PAGE)
@app.get("/health")
async def health():return JSONResponse(snapshot())
@app.get("/api/state")
async def state_api():return JSONResponse(snapshot())
@app.websocket("/ws")
async def ws_api(ws:WebSocket):
 await ws.accept()
 try:
  while True:
   await ws.send_json(snapshot())
   try:await asyncio.wait_for(ws.receive_text(),15)
   except asyncio.TimeoutError:pass
 except WebSocketDisconnect:pass
PAGE="""<!doctype html><html lang='tr'><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><title>ASTRA V5.1</title><style>
body{background:#0b1220;color:#eaf0fa;font:15px Arial;margin:0;padding:16px}section{background:#142139;padding:14px;border-radius:12px;margin:10px 0}h2{font-size:20px}small{color:#aab8cc}table{width:100%;font-size:13px;text-align:left}td,th{padding:7px;border-bottom:1px solid #334} .red{color:#ff8888}</style>
<h2>ASTRA TRADER AI V5.1</h2><small>Canlı veri • Yalnızca sanal işlem • Gerçek emir yok</small>
<section>Motor: <b id='status'>Bağlanıyor</b><p>Özsermaye: <b id='equity'>10.000 TL</b> | Açık pozisyon: <b id='count'>0/10</b></p>Gerçekleşen: <b id='realized'>0 TL</b></section>
<section><b>Piyasa taraması</b><p id='markets'>Veri bekleniyor</p><p id='errors' class='red'></p><small>Her piyasada 24 saatlik hacmi en az 1 milyon USDT olan ilk 300 parite. İndikatör ısınması için yaklaşık 35 kapanmış 1 dakikalık mum gerekir.</small></section>
<section><b>Analiz</b><p>EMA 5/20 • RSI 14 • MACD • ADX +DI/-DI • Hacim • Destek/direnç • ATR stop-loss</p><small>10.000 TL sanal sermaye • 1x • Pozisyon başına bakiye %8 • En fazla 10 pozisyon</small></section>
<section><b>Açık pozisyonlar</b><div style='overflow:auto'><table><tbody id='pos'><tr><td>Henüz pozisyon yok</td></tr></tbody></table></div></section>
<section><b>Son işlemler</b><div style='overflow:auto'><table><tbody id='trades'><tr><td>Henüz işlem yok</td></tr></tbody></table></div></section>
<section><small>Ücretsiz sunucu uykuya geçebilir; 7/24 garanti yoktur. Sunucu yeniden başlarsa RAM'deki sanal portföy sıfırlanabilir. Strateji kârlılığı garanti edilmez.</small></section>
<script>
const f=x=>Number(x||0).toLocaleString('tr-TR',{maximumFractionDigits:2});
async function update(){try{let s=await(await fetch('/api/state')).json();status.textContent=s.status;equity.textContent=f(s.equity)+' TL';count.textContent=s.open_count+' / 10';realized.textContent=f(s.realized)+' TL';markets.textContent='Spot '+s.spot_count+' • Futures '+s.futures_count+' • Isınan sembol: '+s.warmup.spot+' / '+s.warmup.futures;errors.textContent=Object.entries(s.market_errors||{}).map(([k,v])=>k+': '+v).join(' | ');pos.innerHTML=s.positions.length?s.positions.map(p=>`<tr><td>${p.market}</td><td>${p.symbol}</td><td>${p.side}</td><td>${f(p.entry)}</td><td>SL ${f(p.stop)}</td><td>TP ${f(p.target)}</td></tr>`).join(''):'<tr><td>Henüz pozisyon yok</td></tr>';trades.innerHTML=s.trades.length?s.trades.slice(0,15).map(t=>`<tr><td>${t.market} ${t.symbol} ${t.side}</td><td>${f(t.net_tl)} TL</td><td>${t.reason}</td></tr>`).join(''):'<tr><td>Henüz işlem yok</td></tr>'}catch(e){status.textContent='Sunucuya ulaşılamıyor'}}update();setInterval(update,5000)
</script></html>"""
