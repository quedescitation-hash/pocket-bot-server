import os
import json
import asyncio
from datetime import datetime
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional
import uvicorn
import socketio

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

config = {
    "token": os.getenv("SSID_DEMO", "").strip(),
    "uid": os.getenv("USER_UID", "145350882").strip(),
    "actif": "EURUSD_otc",
    "amount": 1.0,
    "duration": 60,
    "mode": "demo",
    "enabled": False
}

etat = {
    "status": "Recherche du serveur Pocket Option...",
    "connected": False,
    "solde_demo": 0.0,
    "solde_reel": 0.0,
    "prix_actuel": 0.0,
    "bougies": [],
    "logs": []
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

# Liste des serveurs et chemins officiels Pocket Option
ENDPOINTS_PO = [
    ("https://po.site", "/socket.io"),
    ("https://po.site", "/socket.io"),
    ("https://po.site", "/socket.io"),
    ("https://po.site", "/socket.io"),
    ("https://po.site", "/cabinet-client/socket.io"),
    ("https://po.site", "/cabinet-client/socket.io"),
    ("https://po.site", "/cabinet-client/socket.io"),
    ("https://po.market", "/socket.io"),
    ("https://po.market", "/socket.io"),
    ("https://po.market", "/socket.io"),
]

async def moteur_direct():
    while True:
        token = config["token"]
        if not token:
            etat["connected"] = False
            etat["status"] = "En attente du sessionToken dans SSID_DEMO"
            await asyncio.sleep(3)
            continue

        sio = socketio.AsyncClient(reconnection=False)

        @sio.event
        async def connect():
            etat["status"] = "Socket ouvert, authentification..."
            await sio.emit("auth", {
                "sessionToken": token,
                "session": token,
                "uid": int(config["uid"]) if str(config["uid"]).isdigit() else 145350882,
                "isDemo": 1,
                "platform": 2,
                "lang": "fr",
                "currentUrl": "cabinet",
                "isChart": 1
            })

        @sio.on("*")
        async def catch_all(event, data):
            texte = json.dumps(data) if not isinstance(data, str) else data
            if "balance" in texte.lower() or "demobalance" in texte.lower():
                try:
                    d = data if isinstance(data, dict) else json.loads(data)
                    if "demoBalance" in d:
                        etat["solde_demo"] = float(d["demoBalance"])
                    if "balance" in d:
                        etat["solde_reel"] = float(d["balance"])
                    etat["connected"] = True
                    etat["status"] = "Connecté en direct"
                except Exception:
                    pass

            if isinstance(data, list) and len(data) > 0 and isinstance(data[0], list):
                try:
                    tick = data[0]
                    if len(tick) >= 3 and str(tick[0]) == config["actif"]:
                        prix = float(tick[2])
                        etat["prix_actuel"] = prix
                        etat["bougies"].append({
                            "time": int(tick[1]),
                            "open": prix,
                            "high": prix,
                            "low": prix,
                            "close": prix
                        })
                        etat["bougies"] = etat["bougies"][-30:]
                except Exception:
                    pass

        serveur_trouve = False
        for url, path in ENDPOINTS_PO:
            try:
                etat["status"] = f"Test {url}{path}..."
                await sio.connect(
                    url,
                    socketio_path=path,
                    transports=["websocket"],
                    headers={"Origin": "https://pocketoption.com", "User-Agent": "Mozilla/5.0"}
                )
                serveur_trouve = True
                etat["connected"] = True
                etat["status"] = f"Connecté en direct ({url})"
                break
            except Exception:
                await asyncio.sleep(0.5)

        if serveur_trouve:
            try:
                await sio.emit("changeSymbol", {"asset": config["actif"], "period": 60})
                while sio.connected:
                    if config["enabled"] and len(etat["bougies"]) >= 2:
                        direction = "call" if etat["bougies"][-1]["close"] > etat["bougies"][-2]["close"] else "put"
                        is_demo_val = 1 if config["mode"] == "demo" else 0
                        await sio.emit("openOrder", {
                            "asset": config["actif"],
                            "amount": config["amount"],
                            "action": direction,
                            "isDemo": is_demo_val,
                            "requestId": int(datetime.now().timestamp()),
                            "optionType": 100,
                            "time": config["duration"]
                        })
                        heure = datetime.now().strftime("%H:%M:%S")
                        etat["logs"].insert(0, {
                            "time": heure,
                            "mode": "DEMO" if is_demo_val else "REAL",
                            "asset": config["actif"],
                            "direction": direction.upper(),
                            "amount": config["amount"]
                        })
                        etat["logs"] = etat["logs"][:20]
                    await asyncio.sleep(5)
            except Exception as e:
                etat["status"] = f"Flux interrompu : {str(e)}"
            finally:
                if sio.connected:
                    await sio.disconnect()
        else:
            etat["connected"] = False
            etat["status"] = "Aucun serveur PO accessible depuis Render"

        await asyncio.sleep(5)

@app.on_event("startup")
async def startup():
    asyncio.create_task(moteur_direct())

@app.get("/")
async def racine():
    return {"service": "Obsidian-X Bot", "status": etat["status"]}

@app.get("/status")
async def get_status(actif: Optional[str] = None):
    if actif:
        config["actif"] = actif
    return {
        "status": etat["status"],
        "connected": etat["connected"],
        "solde_demo": etat["solde_demo"],
        "solde_reel": etat["solde_reel"],
        "demo_balance": etat["solde_demo"],
        "real_balance": etat["solde_reel"],
        "actif": config["actif"],
        "prix_actuel": etat["prix_actuel"],
        "bougies": etat["bougies"],
        "candles": etat["bougies"],
        "enabled": config["enabled"],
        "mode": config["mode"],
        "logs": etat["logs"]
    }

@app.post("/config")
async def set_config(data: ConfigPayload):
    if data.session:
        config["token"] = data.session.strip()
    if data.uid:
        config["uid"] = str(data.uid).strip()
    if data.actif:
        config["actif"] = data.actif
    return {"ok": True, "message": "Token mis à jour"}

@app.post("/toggle-bot")
async def toggle_bot(data: TogglePayload):
    config["enabled"] = data.enabled
    if data.mode:
        config["mode"] = data.mode
    if data.amount:
        config["amount"] = data.amount
    if data.duration:
        config["duration"] = data.duration
    if data.actif:
        config["actif"] = data.actif
    return {"ok": True, "enabled": config["enabled"], "mode": config["mode"]}

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
