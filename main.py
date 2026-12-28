import os, json, zlib, asyncio
from datetime import datetime
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Any
import uvicorn, socketio

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

config = {
    "raw_auth": os.getenv("SSID_DEMO", "").strip(),
    "actif": "EURUSD_otc",
    "amount": 1.0,
    "duration": 60,
    "mode": "demo",
    "enabled": False,
    "reconnect": False
}

etat = {
    "status": "Démarrage...",
    "connected": False,
    "solde_demo": 0.0,
    "solde_reel": 0.0,
    "prix_actuel": 0.0,
    "bougies": [],
    "logs": [],
    "events_recus": [],
    "dernier_event_po": "Aucun"
}

class ConfigPayload(BaseModel):
    session: Optional[str] = ""
    uid: Optional[str] = "145350882"
    actif: Optional[str] = "EURUSD_otc"

class TogglePayload(BaseModel):
    enabled: bool
    mode: Optional[str] = "demo"
    amount: Optional[float] = 1.0
    duration: Optional[int] = 60
    actif: Optional[str] = None

HOSTS_PO = [
    f"https://{p}.{d}"
    for d in ["po.market", "po.site"]
    for p in ["api-eu", "demo-api-eu", "api-l", "api-c", "api-us-north"]
]

def extraire_payload_auth(raw: str, is_demo: bool) -> Optional[dict]:
    txt = str(raw).strip()
    if "}]" in txt:
        txt = txt.split("}]")[0] + "}]"
    if txt.startswith('42["auth",'):
        try:
            data = json.loads(txt[len('42["auth",'):-1])
            data["isDemo"] = 1 if is_demo else 0
            return data
        except Exception:
            pass
    if txt.startswith("a:4:"):
        return {
            "session": txt,
            "isDemo": 1 if is_demo else 0,
            "uid": 145350882,
            "platform": 2,
            "isFastHistory": True,
            "isOptimized": True
        }
    return None

def decode_po(raw: Any) -> Any:
    if isinstance(raw, bytes):
        try:
            raw = zlib.decompress(raw).decode("utf-8", errors="ignore")
        except Exception:
            raw = raw.decode("utf-8", errors="ignore")
    if isinstance(raw, str):
        try: return json.loads(raw)
        except Exception: return raw
    return raw

def scanner_solde(obj: Any, cle_solde: str):
    if isinstance(obj, dict):
        for k in ("balance", "demoBalance", "realBalance"):
            if obj.get(k) is not None:
                try:
                    val = float(obj[k])
                    if k == "demoBalance": etat["solde_demo"] = val
                    elif k == "realBalance": etat["solde_reel"] = val
                    else: etat[cle_solde] = val
                except Exception:
                    pass
        for v in obj.values():
            scanner_solde(v, cle_solde)
    elif isinstance(obj, list):
        for item in obj:
            scanner_solde(item, cle_solde)

def maj_bougie(ts: int, prix: float):
    m_ts = (ts // 60) * 60
    etat["prix_actuel"] = prix
    if etat["bougies"] and etat["bougies"][-1]["time"] == m_ts:
        b = etat["bougies"][-1]
        b["high"], b["low"], b["close"] = max(b["high"], prix), min(b["low"], prix), prix
    else:
        etat["bougies"].append({"time": m_ts, "open": prix, "high": prix, "low": prix, "close": prix})
        etat["bougies"] = etat["bougies"][-40:]

async def boucle_compte(is_demo: bool):
    cle_solde = "solde_demo" if is_demo else "solde_reel"
    while True:
        payload = extraire_payload_auth(config["raw_auth"], is_demo)
        if not payload:
            etat["status"] = "Format SSID invalide dans Render"
            await asyncio.sleep(3)
            continue

        sio = socketio.AsyncClient(reconnection=False)

        @sio.event
        async def connect():
            await sio.emit("auth", payload)

        @sio.on("*")
        async def catch_all(event, data):
            d = decode_po(data)
            if is_demo:
                if event not in etat["events_recus"]:
                    etat["events_recus"].append(event)
                if event != "updateAssets":
                    etat["dernier_event_po"] = f"{event}: {str(d)[:140]}"
            scanner_solde(d, cle_solde)

            if is_demo:
                if isinstance(d, list) and d:
                    items = d if isinstance(d[0], list) else [d]
                    for tick in items:
                        if isinstance(tick, list) and len(tick) >= 3 and str(tick[0]) == config["actif"]:
                            try: maj_bougie(int(float(tick[1])), float(tick[2]))
                            except Exception: pass
                if isinstance(d, dict) and isinstance(d.get("candles"), list):
                    nb = [{"time": int(c["time"]), "open": float(c["open"]), "high": float(c["high"]), "low": float(c["low"]), "close": float(c["close"])} for c in d["candles"][-40:] if isinstance(c, dict) and "close" in c]
                    if nb: etat["bougies"], etat["prix_actuel"] = nb, nb[-1]["close"]

        connecte = False
        for url in HOSTS_PO:
            if config["reconnect"]:
                break
            try:
                await sio.connect(url, socketio_path="/socket.io", transports=["websocket"], headers={"Origin": "https://pocketoption.com", "User-Agent": "Mozilla/5.0"})
                connecte = True
                etat["connected"] = True
                if is_demo:
                    etat["status"] = f"Connecté en direct ({url})"
                await asyncio.sleep(1.5)
                await sio.emit("indicator/load")
                await sio.emit("favorite/load")
                actif_local = ""

                while sio.connected and not config["reconnect"]:
                    if is_demo and config["actif"] != actif_local:
                        etat["bougies"], etat["prix_actuel"] = [], 0.0
                        await sio.emit("subfor", config["actif"])
                        await sio.emit("changeSymbol", {"asset": config["actif"], "period": 60})
                        await sio.emit("loadHistoryPeriod", {"asset": config["actif"], "index": int(datetime.now().timestamp()), "time": int(datetime.now().timestamp()), "offset": 40, "period": 60})
                        actif_local = config["actif"]

                    mode_ok = (is_demo and config["mode"] == "demo") or (not is_demo and config["mode"] == "real")
                    if config["enabled"] and mode_ok and len(etat["bougies"]) >= 2:
                        direction = "call" if etat["bougies"][-1]["close"] > etat["bougies"][-2]["close"] else "put"
                        await sio.emit("openOrder", {"asset": config["actif"], "amount": config["amount"], "action": direction, "isDemo": 1 if is_demo else 0, "requestId": int(datetime.now().timestamp()), "optionType": 100, "time": config["duration"]})
                        etat["logs"].insert(0, {"time": datetime.now().strftime("%H:%M:%S"), "mode": "DEMO" if is_demo else "REAL", "asset": config["actif"], "direction": direction.upper(), "amount": config["amount"]})
                        etat["logs"] = etat["logs"][:20]
                    await asyncio.sleep(4)
                break
            except Exception:
                await asyncio.sleep(0.3)
            finally:
                if sio.connected:
                    await sio.disconnect()

        if not connecte and is_demo:
            etat["connected"] = False
        if config["reconnect"] and is_demo:
            config["reconnect"] = False
        await asyncio.sleep(3)

@app.on_event("startup")
async def startup():
    asyncio.create_task(boucle_compte(True))
    asyncio.create_task(boucle_compte(False))

@app.get("/")
async def racine():
    return {"service": "Obsidian-X Bot", "status": etat["status"], "solde_demo": etat["solde_demo"], "solde_reel": etat["solde_reel"], "prix_actuel": etat["prix_actuel"], "events_recus": etat["events_recus"], "dernier_event_po": etat["dernier_event_po"]}

@app.get("/status")
async def get_status(actif: Optional[str] = None):
    if actif: config["actif"] = actif
    return {"status": etat["status"], "connected": etat["connected"], "solde_demo": etat["solde_demo"], "solde_reel": etat["solde_reel"], "demo_balance": etat["solde_demo"], "real_balance": etat["solde_reel"], "actif": config["actif"], "prix_actuel": etat["prix_actuel"], "bougies": etat["bougies"], "candles": etat["bougies"], "enabled": config["enabled"], "mode": config["mode"], "logs": etat["logs"], "events_recus": etat["events_recus"], "dernier_event_po": etat["dernier_event_po"]}

@app.post("/config")
async def set_config(data: ConfigPayload):
    if data.session:
        config["raw_auth"] = data.session.strip()
        config["reconnect"] = True
    if data.actif:
        config["actif"] = data.actif
    return {"ok": True, "message": "Trame auth enregistrée"}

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
