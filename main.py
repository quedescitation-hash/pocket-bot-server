import os
import json
import asyncio
import urllib.parse
from datetime import datetime
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional
import uvicorn
from pocketoptionapi_async import AsyncPocketOptionClient

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

config = {
    "session": os.getenv("CI_SESSION", ""),
    "uid": os.getenv("USER_UID", ""),
    "actif": "EURUSD_otc",
    "amount": 1.0,
    "duration": 60,
    "mode": "demo",
    "enabled": False,
    "reload_needed": True
}

etat = {
    "status": "En attente de configuration depuis Base44",
    "connected": False,
    "solde_demo": 0.0,
    "solde_reel": 0.0,
    "prix_actuel": 0.0,
    "bougies": [],
    "logs": []
}

class ConfigPayload(BaseModel):
    session: str
    uid: str
    actif: Optional[str] = "EURUSD_otc"

class TogglePayload(BaseModel):
    enabled: bool
    mode: Optional[str] = "demo"
    amount: Optional[float] = 1.0
    duration: Optional[int] = 60
    actif: Optional[str] = None

def nettoyer_session(raw_session: str) -> str:
    s = str(raw_session).strip()
    if s.startswith("ci_session="):
        s = s.replace("ci_session=", "", 1)
    s = s.strip('"').strip("'").rstrip(";")
    return urllib.parse.unquote(s)

def creer_ssid(is_demo: bool) -> str:
    if not config["session"] or not config["uid"]:
        return ""
    try:
        uid_int = int(str(config["uid"]).strip())
    except ValueError:
        return ""
    session_propre = nettoyer_session(config["session"])
    # Si l'utilisateur a déjà collé le SSID complet 42["auth",...]
    if session_propre.startswith('42["auth"'):
        return session_propre
    payload = {
        "session": session_propre,
        "isDemo": 1 if is_demo else 0,
        "uid": uid_int,
        "platform": 2
    }
    return f'42["auth",{json.dumps(payload, separators=(",", ":"))}]'

async def moteur_trading():
    client_d = None
    client_r = None

    while True:
        try:
            ssid_demo = creer_ssid(True)
            ssid_real = creer_ssid(False)

            if not ssid_demo or not ssid_real:
                etat["connected"] = False
                etat["status"] = "En attente de CI_SESSION et USER_UID valides"
                await asyncio.sleep(3)
                continue

            # Reconnexion uniquement au démarrage ou si les clés changent
            if config["reload_needed"] or client_d is None or client_r is None:
                if client_d:
                    try: await client_d.disconnect()
                    except: pass
                if client_r:
                    try: await client_r.disconnect()
                    except: pass

                etat["status"] = "Authentification Pocket Option en cours..."
                client_d = AsyncPocketOptionClient(ssid=ssid_demo, is_demo=True)
                await client_d.connect()
                await asyncio.sleep(2)  # Laisse le temps au serveur de valider le auth

                client_r = AsyncPocketOptionClient(ssid=ssid_real, is_demo=False)
                await client_r.connect()
                await asyncio.sleep(2)

                config["reload_needed"] = False

            # Lecture des soldes
            solde_d = await client_d.get_balance()
            solde_r = await client_r.get_balance()

            if solde_d is not None:
                etat["solde_demo"] = float(solde_d)
            if solde_r is not None:
                etat["solde_reel"] = float(solde_r)

            # Lecture des bougies OTC en direct
            candles = await client_d.get_candles(config["actif"], 60, 25)
            if candles:
                etat["bougies"] = candles
                etat["prix_actuel"] = candles[-1]["close"]

            # Exécution automatique si activée
            if config["enabled"] and candles and len(candles) >= 2:
                direction = "call" if candles[-1]["close"] > candles[-2]["close"] else "put"
                cible = client_r if config["mode"] == "real" else client_d
                label_mode = "REAL" if config["mode"] == "real" else "DEMO"

                await cible.place_order(
                    asset=config["actif"],
                    amount=config["amount"],
                    direction=direction,
                    duration=config["duration"]
                )
                heure = datetime.now().strftime("%H:%M:%S")
                etat["logs"].insert(0, {
                    "time": heure,
                    "mode": label_mode,
                    "asset": config["actif"],
                    "direction": direction.upper(),
                    "amount": config["amount"]
                })
                etat["logs"] = etat["logs"][:20]

            etat["connected"] = True
            etat["status"] = "Connecté en direct"

        except Exception as e:
            etat["connected"] = False
            etat["status"] = f"Erreur de connexion : {str(e)}"
            config["reload_needed"] = True  # Force une reconnexion propre au tour suivant

        await asyncio.sleep(4)

@app.on_event("startup")
async def startup():
    asyncio.create_task(moteur_trading())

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
    config["session"] = data.session
    config["uid"] = data.uid
    if data.actif:
        config["actif"] = data.actif
    config["reload_needed"] = True
    etat["status"] = "Nouveaux identifiants reçus, connexion..."
    return {"ok": True, "message": "Configuration enregistrée"}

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
