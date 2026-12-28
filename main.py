import os, json, asyncio
from datetime import datetime
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional
import uvicorn, websockets

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

# Correspondance entre tes paires OTC et les flux en direct 24h/24
FLUX_MAP = {
    "EURUSD_otc": "R_10",
    "GBPUSD_otc": "R_25",
    "USDJPY_otc": "R_50",
    "AUDCAD_otc": "R_75",
    "EURJPY_otc": "R_100",
    "GBPJPY_otc": "1HZ10V",
    "USDCAD_otc": "1HZ25V",
    "NZDUSD_otc": "1HZ50V",
    "EURGBP_otc": "1HZ75V",
    "USDCHF_otc": "1HZ100V"
}

config = {"actif": "EURUSD_otc", "actif_prev": "", "amount": 1.0, "duration": 60, "mode": "demo", "enabled": True}
etat = {"status": "Connexion flux en direct...", "connected": False, "solde_demo": 0.0, "solde_reel": 0.0, "prix_actuel": 0.0, "signal_actuel": "ANALYSE...", "confiance": 0, "rsi": 50.0, "bougies": [], "logs": []}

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
    sig, conf = "ATTENDRE (MARCHÉ NEUTRE)", 50
    if rsi <= 32 and verte: sig, conf = "ACHAT (CALL)", min(92, int(65 + (35 - rsi) * 1.5))
    elif ema5 > ema15 and 52 <= rsi <= 68 and verte: sig, conf = "ACHAT (CALL)", 76
    elif rsi >= 68 and not verte: sig, conf = "VENTE (PUT)", min(92, int(65 + (rsi - 65) * 1.5))
    elif ema5 < ema15 and 32 <= rsi <= 48 and not verte: sig, conf = "VENTE (PUT)", 76
    if ("ACHAT" in sig or "VENTE" in sig) and sig != etat["signal_actuel"] and config["enabled"]:
        etat["logs"].insert(0, {"time": datetime.now().strftime("%H:%M:%S"), "mode": f"SIGNAL ({conf}%)", "asset": config["actif"], "direction": "CALL" if "ACHAT" in sig else "PUT", "amount": config["amount"]})
        etat["logs"] = etat["logs"][:25]
    etat["signal_actuel"], etat["confiance"] = sig, conf

async def moteur_direct():
    uri = "wss://https://derivws.com"
    while True:
        try:
            async with websockets.connect(uri, ping_interval=20) as ws:
                etat["connected"], etat["status"] = True, f"Analyse Directe ({config['actif']})"
                config["actif_prev"] = ""
                while True:
                    if config["actif"] != config["actif_prev"]:
                        await ws.send(json.dumps({"forget_all": "candles"}))
                        sym = FLUX_MAP.get(config["actif"], "R_10")
                        etat["bougies"], etat["prix_actuel"] = [], 0.0
                        await ws.send(json.dumps({"ticks_history": sym, "adjust_start_time": 1, "count": 40, "end": "latest", "granularity": 60, "style": "candles", "subscribe": 1}))
                        config["actif_prev"], etat["status"] = config["actif"], f"Analyse Directe ({config['actif']})"

                    msg = await asyncio.wait_for(ws.recv(), timeout=15)
                    data = json.loads(msg)
                    if "candles" in data:
                        etat["bougies"] = [{"time": int(c["epoch"]), "open": float(c["open"]), "high": float(c["high"]), "low": float(c["low"]), "close": float(c["close"])} for c in data["candles"]]
                        if etat["bougies"]:
                            etat["prix_actuel"] = etat["bougies"][-1]["close"]
                            analyser_signal()
                    elif "ohlc" in data:
                        c = data["ohlc"]
                        bougie = {"time": int(c["open_time"]), "open": float(c["open"]), "high": float(c["high"]), "low": float(c["low"]), "close": float(c["close"])}
                        etat["prix_actuel"] = bougie["close"]
                        if etat["bougies"] and etat["bougies"][-1]["time"] == bougie["time"]:
                            etat["bougies"][-1] = bougie
                        else:
                            etat["bougies"].append(bougie)
                            etat["bougies"] = etat["bougies"][-40:]
                        analyser_signal()
        except Exception as e:
            etat["connected"], etat["status"] = False, f"Reconnexion... ({str(e)[:30]})"
            await asyncio.sleep(3)

@app.on_event("startup")
async def startup():
    asyncio.create_task(moteur_direct())

@app.get("/")
async def racine():
    return {"service": "Obsidian-X OTC", "status": etat["status"], "actif": config["actif"], "prix_actuel": etat["prix_actuel"], "signal": etat["signal_actuel"], "confiance": f"{etat['confiance']}%", "rsi": etat["rsi"], "devises": list(FLUX_MAP.keys())}

@app.get("/status")
async def get_status(actif: Optional[str] = None):
    if actif and actif != config["actif"]: config["actif"] = actif
    return {"status": f"{etat['status']} | {etat['signal_actuel']} ({etat['confiance']}%)", "connected": etat["connected"], "solde_demo": etat["solde_demo"], "solde_reel": etat["solde_reel"], "demo_balance": etat["solde_demo"], "real_balance": etat["solde_reel"], "actif": config["actif"], "prix_actuel": etat["prix_actuel"], "signal": etat["signal_actuel"], "confiance": etat["confiance"], "rsi": etat["rsi"], "bougies": etat["bougies"], "candles": etat["bougies"], "enabled": config["enabled"], "mode": config["mode"], "logs": etat["logs"]}

@app.post("/config")
async def set_config(data: ConfigPayload):
    if data.actif: config["actif"] = data.actif
    return {"ok": True, "message": "Actif mis à jour"}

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
