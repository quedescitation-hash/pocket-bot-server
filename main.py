import os
import re
import json
import asyncio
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
    "ssid_demo": os.getenv("SSID_DEMO", ""),
    "ssid_real": os.getenv("SSID_REAL", ""),
    "actif": "EURUSD_otc",
    "amount": 1.0,
    "duration": 60,
    "mode": "demo",
    "enabled": False,
    "reload_needed": True
}

etat = {
    "status": "En attente des SSID dans Render",
    "connected": False,
    "solde_demo": 0.0,
    "solde_reel": 0.0,
    "prix_actuel": 0.0,
    "bougies": [],
    "logs": []
}

class ConfigPayload(BaseModel):
    session: Optional[str] = ""
    uid: Optional[str] = ""
    actif: Optional[str] = "EURUSD_otc"

class TogglePayload(BaseModel):
    enabled: bool
    mode: Optional[str] = "demo"
    amount: Optional[float] = 1.0
    duration: Optional[int] = 60
    actif: Optional[str] = None

def formater_ssid_valide(raw_val: str, is_demo: bool) -> str:
    """Nettoie et convertit n'importe quel format copié depuis Chrome en vrai SSID JSON."""
    val = str(raw_val).strip()
    if not val:
        return ""

    # 1. Si c'est déjà un JSON 42["auth",{...}] valide
    if val.startswith('42["auth",'):
        try:
            json_part = val[len('42["auth",'):-1]
            data = json.loads(json_part)
            data["isDemo"] = 1 if is_demo else 0
            return f'42["auth",{json.dumps(data, separators=(",", ":"))}]'
        except Exception:
            pass

    # 2. Extraction automatique du sessionToken ou session dans la vue dépliée Chrome
    match_token = re.search(r'(?:sessionToken|session)\s*[:=]\s*["\']([^"\']+)["\']', val)
    token = match_token.group(1) if match_token else val.strip('"').strip("'")

    # Extraction de l'UID (par défaut 145350882)
    match_uid = re.search(r'uid\s*[:=]\s*["\']?(\d+)["\']?', val)
    uid = int(match_uid.group(1)) if match_uid else 145350882

    payload = {
        "session": token,
        "isDemo": 1 if is_demo else 0,
        "uid": uid,
        "platform": 2
    }
    return f'42["auth",{json.dumps(payload, separators=(",", ":"))}]'

async def moteur_trading():
    client_d = None
    client_r = None

    while True:
        try:
            ssid_d = formater_ssid_valide(config["ssid_demo"], True)
            ssid_r = formater_ssid_valide(config["ssid_real"], False)

            if not ssid_d and not ssid_r:
                etat["connected"] = False
                etat["status"] = "En attente de SSID_DEMO et SSID_REAL dans Render"
                await asyncio.sleep(3)
                continue

            if config["reload_needed"] or (ssid_d and client_d is None) or (ssid_r and client_r is None):
                if client_d:
                    try: await client_d.disconnect()
                    except: pass
                if client_r:
                    try: await client_r.disconnect()
                    except: pass

                etat["status"] = "Connexion aux comptes Pocket Option..."

                if ssid_d:
                    client_d = AsyncPocketOptionClient(ssid=ssid_d, is_demo=True)
                    await client_d.connect()
                    await asyncio.sleep(2)

                if ssid_r:
                    client_r = AsyncPocketOptionClient(ssid=ssid_r, is_demo=False)
                    await client_r.connect()
                    await asyncio.sleep(2)

                config["reload_needed"] = False

            candles = []

            if client_d:
                solde_d = await client_d.get_balance()
                if solde_d is not None:
                    etat["solde_demo"] = float(solde_d)
                candles = await client_d.get_candles(config["actif"], 60, 25)

            if client_r:
                solde_r = await client_r.get_balance()
                if solde_r is not None:
                    etat["solde_reel"] = float(solde_r)
                if not candles:
                    candles = await client_r.get_candles(config["actif"], 60, 25)

            if candles:
                etat["bougies"] = candles
                etat["prix_actuel"] = candles[-1]["close"]

            if config["enabled"] and candles and len(candles) >= 2:
                direction = "call" if candles[-1]["close"] > candles[-2]["close"] else "put"
                cible = client_r if (config["mode"] == "real" and client_r) else client_d
                label_mode = "REAL" if (config["mode"] == "real" and client_r) else "DEMO"

                if cible:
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
            config["reload_needed"] = True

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
    if data.session:
        if '"isDemo":1' in data.session or "'isDemo': 1" in data.session:
            config["ssid_demo"] = data.session
        else:
            config["ssid_real"] = data.session
        config["reload_needed"] = True
    if data.actif:
        config["actif"] = data.actif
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
