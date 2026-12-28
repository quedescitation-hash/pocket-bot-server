import os, json, asyncio
from datetime import datetime
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Any
import uvicorn, socketio

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

config = {
    "token": os.getenv("SSID_DEMO", "").strip(),
    "uid": os.getenv("USER_UID", "145350882").strip(),
    "actif": "EURUSD_otc",
    "actif_prev": "",
    "amount": 1.0,
    "duration": 60,
    "mode": "demo",
    "enabled": False,
    "reconnect": False
}

etat = {
    "status": "Initialisation...",
    "connected": False,
    "solde_demo": 0.0,
    "solde_reel": 0.0,
    "prix_actuel": 0.0,
    "bougies": [],
    "logs": [],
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

ENDPOINTS_PO = [
    (f"https://{p}.po.site", path)
    for p in ["api-eu", "api-l", "api-c", "api-us-north", "demo-api-eu", "try-gf-eu", "cabinet"]
    for path in ["/cabinet-client/socket.io", "/socket.io"]
] + [("https://po.site", "/cabinet-client/socket.io"), ("https://po.site", "/socket.io")]

def decode_po(raw: Any) -> Any:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="ignore")
    if isinstance(raw, str):
        try: return json.loads(raw)
        except Exception: return raw
    return raw

def lire_soldes(obj: Any):
    if isinstance(obj, dict):
        if obj.get("demoBalance") is not None:
            try: etat["solde_demo"] = float(obj["demoBalance"])
            except Exception: pass
        if obj.get("balance") is not None:
            try:
                val = float(obj["balance"])
                if obj.get("isDemo") == 1: etat["solde_demo"] = val
                else: etat["solde_reel"] = val
            except Exception: pass
        for v in obj.values(): lire_soldes(v)
    elif isinstance(obj, list):
        for i in obj: lire_soldes(i)

def maj_bougie(ts: int, prix: float):
    m_ts = (ts // 60) * 60
    etat["prix_actuel"] = prix
    if etat["bougies"] and etat["bougies"][-1]["time"] == m_ts:
        b = etat["bougies"][-1]
        b["high"], b["low"], b["close"] = max(b["high"], prix), min(b["low"], prix), prix
    else:
        etat["bougies"].append({"time": m_ts, "open": prix, "high": prix, "low": prix, "close": prix})
        etat["bougies"] = etat["bougies"][-40:]

async def moteur_direct():
    while True:
        token = config["token"]
        if not token:
            etat["connected"], etat["status"] = False, "En attente du sessionToken"
            await asyncio.sleep(3)
            continue

        config["reconnect"], config["actif_prev"] = False, ""
        serveur_actif = False

        for url, path in ENDPOINTS_PO:
            if config["reconnect"]:
                break
            sio = socketio.AsyncClient(reconnection=False)
            reponse_recue = asyncio.Event()

            @sio.event
            async def connect():
                await sio.emit("auth", {"sessionToken": token, "uid": str(config["uid"]), "lang": "fr", "currentUrl": "cabinet", "isChart": 1})
                await sio.emit("getBalance", {"isDemo": 1})
                await sio.emit("getBalance", {"isDemo": 0})

            @sio.on("*")
            async def catch_all(event, data):
                d = decode_po(data)
                etat["dernier_event_po"] = f"{event}: {str(d)[:140]}"
                reponse_recue.set()
                lire_soldes(d)
                if isinstance(d, list) and d and isinstance(d[0], list) and len(d[0]) >= 3 and str(d[0][0]) == config["actif"]:
                    try: maj_bougie(int(float(d[0][1])), float(d[0][2]))
                    except Exception: pass
                if isinstance(d, dict) and isinstance(d.get("candles"), list):
                    nb = [{"time": int(c["time"]), "open": float(c["open"]), "high": float(c["high"]), "low": float(c["low"]), "close": float(c["close"])} for c in d["candles"][-40:] if isinstance(c, dict) and "close" in c]
                    if nb: etat["bougies"], etat["prix_actuel"] = nb, nb[-1]["close"]

            try:
                etat["status"] = f"Test {url}{path}..."
                await sio.connect(url, socketio_path=path, transports=["websocket"], headers={"Origin": "https://pocketoption.com", "User-Agent": "Mozilla/5.0"})
                # Attend max 3s une vraie réponse de Pocket Option
                await asyncio.wait_for(reponse_recue.wait(), timeout=3.0)
                serveur_actif = True
                etat["connected"], etat["status"] = True, f"Connecté en direct ({url}{path})"

                while sio.connected and not config["reconnect"]:
                    if config["actif"] != config["actif_prev"]:
                        etat["bougies"], etat["prix_actuel"] = [], 0.0
                        await sio.emit("changeSymbol", {"asset": config["actif"], "period": 60})
                        await sio.emit("loadHistoryPeriod", {"asset": config["actif"], "index": int(datetime.now().timestamp()), "time": int(datetime.now().timestamp()), "offset": 40, "period": 60})
                        config["actif_prev"] = config["actif"]
                    if config["enabled"] and len(etat["bougies"]) >= 2:
                        direction = "call" if etat["bougies"][-1]["close"] > etat["bougies"][-2]["close"] else "put"
                        is_d = 1 if config["mode"] == "demo" else 0
                        await sio.emit("openOrder", {"asset": config["actif"], "amount": config["amount"], "action": direction, "isDemo": is_d, "requestId": int(datetime.now().timestamp()), "optionType": 100, "time": config["duration"]})
                        etat["logs"].insert(0, {"time": datetime.now().strftime("%H:%M:%S"), "mode": "DEMO" if is_d else "REAL", "asset": config["actif"], "direction": direction.upper(), "amount": config["amount"]})
                        etat["logs"] = etat["logs"][:20]
                    await asyncio.sleep(4)
                break
            except Exception:
                pass
            finally:
                if sio.connected:
                    await sio.disconnect()

        if not serveur_actif:
            etat["connected"] = False
            etat["status"] = "Aucun serveur po.site n'a répondu (vérifie si ton sessionToken est toujours actif)"
        await asyncio.sleep(4)

@app.on_event("startup")
async def startup():
    asyncio.create_task(moteur_direct())

@app.get("/")
async def racine():
    return {"service": "Obsidian-X Bot", "status": etat["status"], "solde_demo": etat["solde_demo"], "solde_reel": etat["solde_reel"], "dernier_event_po": etat["dernier_event_po"]}

@app.get("/status")
async def get_status(actif: Optional[str] = None):
    if actif: config["actif"] = actif
    return {"status": etat["status"], "connected": etat["connected"], "solde_demo": etat["solde_demo"], "solde_reel": etat["solde_reel"], "demo_balance": etat["solde_demo"], "real_balance": etat["solde_reel"], "actif": config["actif"], "prix_actuel": etat["prix_actuel"], "bougies": etat["bougies"], "candles": etat["bougies"], "enabled": config["enabled"], "mode": config["mode"], "logs": etat["logs"], "dernier_event_po": etat["dernier_event_po"]}

@app.post("/config")
async def set_config(data: ConfigPayload):
    if data.session: config["token"], config["reconnect"] = data.session.strip(), True
    if data.uid: config["uid"] = str(data.uid).strip()
    if data.actif: config["actif"] = data.actif
    return {"ok": True, "message": "Token mis à jour"}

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
