import os, json, zlib, asyncio
from datetime import datetime
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Any
import uvicorn, socketio

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

DEVISES_OTC = ["EURUSD_otc", "GBPUSD_otc", "USDJPY_otc", "AUDCAD_otc", "EURJPY_otc", "GBPJPY_otc", "USDCAD_otc", "NZDUSD_otc", "EURGBP_otc", "USDCHF_otc"]

config = {"raw_auth": os.getenv("SSID_DEMO", "").strip(), "actif": "EURUSD_otc", "amount": 1.0, "duration": 60, "mode": "demo", "enabled": True, "reconnect": False}
etat = {"status": "Connexion OTC...", "connected": False, "solde_demo": 0.0, "solde_reel": 0.0, "prix_actuel": 0.0, "signal_actuel": "ANALYSE OTC...", "confiance": 0, "rsi": 50.0, "bougies": [], "logs": []}

class ConfigPayload(BaseModel):
    session: Optional[str] = ""
    uid: Optional[str] = ""
    actif: Optional[str] = None

class TogglePayload(BaseModel):
    enabled: bool
    mode: Optional[str] = "demo"
    amount: Optional[float] = 1.0
    duration: Optional[int] = 60
    actif: Optional[str] = None

HOSTS_PO = [f"https://{p}.{d}" for d in ["po.market", "po.site"] for p in ["api-eu", "demo-api-eu", "api-l", "api-c", "api-us-north"]]

def extraire_auth(raw: str) -> dict:
    txt = str(raw).strip()
    if "}]" in txt: txt = txt.split("}]")[0] + "}]"
    if txt.startswith('42["auth",'):
        try: return json.loads(txt[len('42["auth",'):-1])
        except Exception: pass
    return {"session": txt, "isDemo": 1, "uid": 145350882, "platform": 2, "isFastHistory": True, "isOptimized": True}

def decode_po(raw: Any) -> Any:
    if isinstance(raw, bytes):
        try: raw = zlib.decompress(raw).decode("utf-8", errors="ignore")
        except Exception: raw = raw.decode("utf-8", errors="ignore")
    if isinstance(raw, str):
        try: return json.loads(raw)
        except Exception: return raw
    return raw

def calculer_rsi(closes: list, p: int = 14) -> float:
    if len(closes) < p + 1: return 50.0
    g = [max(0.0, closes[i] - closes[i - 1]) for i in range(-p, 0)]
    l = [max(0.0, closes[i - 1] - closes[i]) for i in range(-p, 0)]
    ag, al = sum(g) / p, sum(l) / p
    return 100.0 if al == 0 else round(100.0 - (100.0 / (1.0 + (ag / al))), 1)

def analyser_signal():
    b = etat["bougies"]
    if len(b) < 16:
        etat["signal_actuel"], etat["confiance"] = f"COLLECTE ({len(b)}/16)...", 0
        return
    closes = [x["close"] for x in b]
    rsi = calculer_rsi(closes, 14)
    etat["rsi"] = rsi
    ema5, ema15 = sum(closes[-5:]) / 5, sum(closes[-15:]) / 15
    verte = b[-1]["close"] > b[-1]["open"]
    sig, conf = "ATTENDRE (NEUTRE)", 50
    if rsi <= 32 and verte: sig, conf = "ACHAT (CALL)", min(92, int(65 + (35 - rsi) * 1.5))
    elif ema5 > ema15 and 52 <= rsi <= 68 and verte: sig, conf = "ACHAT (CALL)", 75
    elif rsi >= 68 and not verte: sig, conf = "VENTE (PUT)", min(92, int(65 + (rsi - 65) * 1.5))
    elif ema5 < ema15 and 32 <= rsi <= 48 and not verte: sig, conf = "VENTE (PUT)", 75
    if ("ACHAT" in sig or "VENTE" in sig) and sig != etat["signal_actuel"] and config["enabled"]:
        etat["logs"].insert(0, {"time": datetime.now().strftime("%H:%M:%S"), "mode": f"SIGNAL OTC ({conf}%)", "asset": config["actif"], "direction": "CALL" if "ACHAT" in sig else "PUT", "amount": config["amount"]})
        etat["logs"] = etat["logs"][:25]
    etat["signal_actuel"], etat["confiance"] = sig, conf

def maj_bougie(ts: int, prix: float):
    m = (ts // 60) * 60
    etat["prix_actuel"] = prix
    if etat["bougies"] and etat["bougies"][-1]["time"] == m:
        c = etat["bougies"][-1]
        c["high"], c["low"], c["close"] = max(c["high"], prix), min(c["low"], prix), prix
    else:
        etat["bougies"].append({"time": m, "open": prix, "high": prix, "low": prix, "close": prix})
        etat["bougies"] = etat["bougies"][-40:]
    analyser_signal()

async def moteur_otc():
    while True:
        sio = socketio.AsyncClient(reconnection=False)
        @sio.event
        async def connect():
            if config["raw_auth"]: await sio.emit("auth", extraire_auth(config["raw_auth"]))
            await sio.emit("indicator/load")
            await sio.emit("favorite/load")

        @sio.on("*")
        async def catch_all(event, data):
            d = decode_po(data)
            if isinstance(d, list) and d:
                items = d if isinstance(d[0], list) else [d]
                for t in items:
                    if isinstance(t, list) and len(t) >= 3 and str(t[0]) == config["actif"]:
                        try: maj_bougie(int(float(t[1])), float(t[2]))
                        except Exception: pass
            if isinstance(d, dict) and isinstance(d.get("candles"), list):
                nb = [{"time": int(c["time"]), "open": float(c["open"]), "high": float(c["high"]), "low": float(c["low"]), "close": float(c["close"])} for c in d["candles"][-40:] if isinstance(c, dict) and "close" in c]
                if nb:
                    etat["bougies"], etat["prix_actuel"] = nb, nb[-1]["close"]
                    analyser_signal()

        ok = False
        for url in HOSTS_PO:
            if config["reconnect"]: break
            try:
                await sio.connect(url, socketio_path="/socket.io", transports=["websocket"], headers={"Origin": "https://pocketoption.com", "User-Agent": "Mozilla/5.0"})
                ok, etat["connected"], etat["status"] = True, True, f"Analyse OTC ({config['actif']})"
                actif_local = ""
                while sio.connected and not config["reconnect"]:
                    if config["actif"] != actif_local:
                        etat["bougies"], etat["prix_actuel"] = [], 0.0
                        await sio.emit("subfor", config["actif"])
                        await sio.emit("changeSymbol", {"asset": config["actif"], "period": 60})
                        await sio.emit("loadHistoryPeriod", {"asset": config["actif"], "index": int(datetime.now().timestamp()), "time": int(datetime.now().timestamp()), "offset": 40, "period": 60})
                        actif_local, etat["status"] = config["actif"], f"Analyse OTC ({config['actif']})"
                    await asyncio.sleep(3)
                break
            except Exception:
                await asyncio.sleep(0.3)
            finally:
                if sio.connected: await sio.disconnect()
        if not ok: etat["connected"], etat["status"] = False, "Reconnexion OTC..."
        config["reconnect"] = False
        await asyncio.sleep(3)

@app.on_event("startup")
async def startup():
    asyncio.create_task(moteur_otc())

@app.get("/")
async def racine():
    return {"service": "Obsidian-X OTC", "status": etat["status"], "actif": config["actif"], "prix_actuel": etat["prix_actuel"], "signal": etat["signal_actuel"], "confiance": f"{etat['confiance']}%", "rsi": etat["rsi"], "devises": DEVISES_OTC}

@app.get("/status")
async def get_status(actif: Optional[str] = None):
    if actif and actif != config["actif"]: config["actif"] = actif
    return {"status": f"{etat['status']} | {etat['signal_actuel']} ({etat['confiance']}%)", "connected": etat["connected"], "solde_demo": etat["solde_demo"], "solde_reel": etat["solde_reel"], "demo_balance": etat["solde_demo"], "real_balance": etat["solde_reel"], "actif": config["actif"], "prix_actuel": etat["prix_actuel"], "signal": etat["signal_actuel"], "confiance": etat["confiance"], "rsi": etat["rsi"], "bougies": etat["bougies"], "candles": etat["bougies"], "enabled": config["enabled"], "mode": config["mode"], "logs": etat["logs"]}

@app.post("/config")
async def set_config(data: ConfigPayload):
    if data.session: config["raw_auth"], config["reconnect"] = data.session.strip(), True
    if data.actif: config["actif"] = data.actif
    return {"ok": True, "message": "Config OTC OK"}

@app.post("/toggle-bot")
async def toggle_bot(data: TogglePayload):
    config["enabled"] = data.enabled
    if data.mode: config["mode"] = data.mode
    if data.amount: config["amount"] = data.amount
    if data.duration: config["duration"] = data.duration
    if data.actif: config["actif"] = data.actif
    return {"ok": True, "enabled": config["enabled"], "mode": config["mode"]}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
