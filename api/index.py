import asyncio
import json
import math
import os
import random
import re
import time
import uuid
from datetime import datetime
from typing import Optional

import firebase_admin
from firebase_admin import credentials, firestore
import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

load_dotenv()

TELNYX_API_KEY = os.getenv("TELNYX_API_KEY", "")
TELNYX_BASE_URL = "https://api.telnyx.com/v2"
FIREBASE_CRED_PATH = os.getenv("FIREBASE_CRED_PATH", "serviceAccountKey.json")
FIREBASE_CRED_JSON = os.getenv("FIREBASE_CRED_JSON", "")

# Telnyx US pay-as-you-go reference rates (per minute)
RATE_SIP_INBOUND = 0.0032
RATE_PSTN_TWO_LEG = 0.0082  # $0.0032 inbound + $0.0050 outbound

app = FastAPI(title="CallFlow Telnyx + Firebase Webhook Engine", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

db = None


def get_firestore():
    global db
    if db is not None:
        return db
    if not firebase_admin._apps:
        if FIREBASE_CRED_JSON.strip():
            cred_dict = json.loads(FIREBASE_CRED_JSON)
            cred = credentials.Certificate(cred_dict)
        elif os.path.exists(FIREBASE_CRED_PATH):
            cred = credentials.Certificate(FIREBASE_CRED_PATH)
        else:
            raise RuntimeError(
                "Missing Firebase credentials. Set FIREBASE_CRED_JSON environment variable on Vercel "
                "or place serviceAccountKey.json locally."
            )
        firebase_admin.initialize_app(cred)
    db = firestore.client()
    return db


def normalize_phone(num: str) -> str:
    digits = re.sub(r"\D", "", num or "")
    if len(digits) == 10:
        return "+1" + digits
    return "+" + digits if digits else ""


async def telnyx_action(call_control_id: str, action: str, payload: dict):
    if not TELNYX_API_KEY:
        return {"simulated": True, "action": action, "payload": payload}
    url = f"{TELNYX_BASE_URL}/calls/{call_control_id}/actions/{action}"
    headers = {
        "Authorization": f"Bearer {TELNYX_API_KEY}",
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(url, headers=headers, json=payload)
        return resp.json()


def find_campaign_by_did(fs, to_did: str) -> Optional[dict]:
    target = normalize_phone(to_did)
    for doc in fs.collection("campaigns").stream():
        data = doc.to_dict() or {}
        data["id"] = doc.id
        if normalize_phone(data.get("did", "")) == target:
            return data
    return None


async def ping_buyer_rtb(buyer: dict, caller_id: str, caller_state: str) -> dict:
    endpoint = buyer.get("rtbEndpoint")
    if endpoint:
        try:
            async with httpx.AsyncClient(timeout=1.5) as client:
                r = await client.post(endpoint, json={"caller_id": caller_id, "state": caller_state})
                bid = float(r.json().get("bidAmount", 0))
                return {"buyer": buyer, "bid": bid, "accepted": bid > 0}
        except Exception:
            return {"buyer": buyer, "bid": 0.0, "accepted": False}

    lo = float(buyer.get("rtbMin", 15))
    hi = max(lo, float(buyer.get("rtbMax", 30)))
    bid = round(random.uniform(lo, hi) * 2) / 2
    return {"buyer": buyer, "bid": bid, "accepted": True}


async def select_buyer(fs, campaign: dict, caller_id: str, caller_state: str):
    eligible = []
    for doc in fs.collection("buyers").stream():
        b = doc.to_dict() or {}
        b["id"] = doc.id
        if b.get("active", False) and int(b.get("used", 0)) < int(b.get("cap", 0)):
            eligible.append(b)

    if not eligible:
        return None, 0.0, "Caps Full"

    if campaign.get("routingMode") == "rtb":
        results = await asyncio.gather(*[ping_buyer_rtb(b, caller_id, caller_state) for b in eligible])
        valid = [r for r in results if r["accepted"] and r["bid"] > 0]
        if not valid:
            return None, 0.0, "No RTB Bids"
        valid.sort(key=lambda r: r["bid"], reverse=True)
        winner = valid[0]
        return winner["buyer"], winner["bid"], f"RTB (${winner['bid']:.2f})"

    eligible.sort(key=lambda b: int(b.get("priority", 1)))
    winner = eligible[0]
    payout = float(winner.get("payout", 20.0))
    return winner, payout, f"Priority #{winner.get('priority', 1)}"


class TestCallPayload(BaseModel):
    campaign_id: str = "cmp_1"
    caller_id: str = "+1 (512) 555-0199"
    caller_state: str = "TX"
    ivr_digit: str = "1"
    duration_sec: int = 105
    record: bool = True


@app.get("/")
def root():
    return {
        "service": "CallFlow Telnyx + Firebase Webhook Engine",
        "status": "running",
        "docs": "/docs",
        "health": "/health",
        "webhook": "/webhooks/telnyx",
    }


@app.get("/health")
def health():
    return {
        "status": "ok",
        "project": "callflow-56192",
        "firebase_env_set": bool(FIREBASE_CRED_JSON.strip()),
        "telnyx_configured": bool(TELNYX_API_KEY),
    }


@app.post("/test/simulate-call")
async def test_simulate_call(req: TestCallPayload):
    fs = get_firestore()
    cmp_doc = fs.collection("campaigns").document(req.campaign_id).get()
    if not cmp_doc.exists:
        raise HTTPException(status_code=404, detail=f"Campaign '{req.campaign_id}' not found in Firestore")
    cmp = cmp_doc.to_dict()
    cmp["id"] = cmp_doc.id

    ivr_keys = cmp.get("ivrKeys", [])
    matched_key = next((k for k in ivr_keys if str(k.get("digit")) == str(req.ivr_digit)), None)

    buyer, winning_bid, routing_label = None, 0.0, "IVR Drop"
    if matched_key and matched_key.get("action") == "route":
        buyer, winning_bid, routing_label = await select_buyer(fs, cmp, req.caller_id, req.caller_state)

    billed_min = max(1, math.ceil(req.duration_sec / 60))
    rate = RATE_PSTN_TWO_LEG if (buyer and buyer.get("type") == "pstn") else RATE_SIP_INBOUND
    cost = round(billed_min * rate, 4)

    status = "No Buyer"
    payout = 0.0
    if buyer:
        if req.duration_sec >= int(cmp.get("payoutSec", 90)):
            status = "Qualified"
            payout = winning_bid
            fs.collection("buyers").document(buyer["id"]).update({"used": firestore.Increment(1)})
        else:
            status = "Unqualified"

    log_id = f"log_{uuid.uuid4().hex[:10]}"
    log_doc = {
        "id": log_id,
        "time": datetime.now().strftime("%I:%M %p"),
        "caller": req.caller_id,
        "state": req.caller_state,
        "campaignId": cmp["id"],
        "campaignName": cmp.get("name", "Campaign"),
        "ivrDigit": str(req.ivr_digit),
        "buyerName": buyer["name"] if buyer else "Voicemail / None",
        "routingType": routing_label,
        "duration": req.duration_sec,
        "status": status,
        "payout": payout,
        "cost": cost,
        "recorded": bool(req.record and buyer),
        "createdAtMs": int(time.time() * 1000),
    }
    fs.collection("call_logs").document(log_id).set(log_doc)
    return {"synced_to_firestore": True, "log": log_doc}


@app.post("/webhooks/telnyx")
async def telnyx_webhook(request: Request):
    fs = get_firestore()
    body = await request.json()
    data = body.get("data", {})
    event_type = data.get("event_type", "")
    payload = data.get("payload", {})
    ccid = payload.get("call_control_id", "")

    if not ccid:
        return {"ignored": "missing_call_control_id"}

    log_ref = fs.collection("call_logs").document(ccid)

    if event_type == "call.initiated" and payload.get("direction") == "incoming":
        to_did = payload.get("to", "")
        caller_id = payload.get("from", "Unknown")
        cmp = find_campaign_by_did(fs, to_did)
        if not cmp:
            await telnyx_action(ccid, "hangup", {})
            return {"ignored": "unknown_did", "to": to_did}

        log_ref.set(
            {
                "id": ccid,
                "time": datetime.now().strftime("%I:%M %p"),
                "caller": caller_id,
                "state": "US",
                "campaignId": cmp["id"],
                "campaignName": cmp.get("name", "Campaign"),
                "ivrDigit": "—",
                "buyerName": "In IVR...",
                "routingType": cmp.get("routingMode", "rtb").upper(),
                "duration": 0,
                "status": "Unqualified",
                "payout": 0.0,
                "cost": 0.0,
                "recorded": False,
                "createdAtMs": int(time.time() * 1000),
            }
        )
        await telnyx_action(ccid, "answer", {})
        await telnyx_action(
            ccid,
            "gather_using_speak",
            {
                "payload": cmp.get("ivrPrompt") or "Press 1 to connect to an agent.",
                "voice": "female",
                "language": "en-US",
                "minimum_digits": 1,
                "maximum_digits": 1,
                "timeout_millis": 8000,
            },
        )
        return {"handled": "call.initiated"}

    if event_type == "call.gather.ended":
        digit = str(payload.get("digits", ""))
        snap = log_ref.get()
        if not snap.exists:
            return {"ignored": "missing_log"}
        log = snap.to_dict()

        cmp_snap = fs.collection("campaigns").document(log["campaignId"]).get()
        cmp = cmp_snap.to_dict() if cmp_snap.exists else {}
        cmp["id"] = log["campaignId"]

        ivr_keys = cmp.get("ivrKeys", [])
        matched = next((k for k in ivr_keys if str(k.get("digit")) == digit), None)

        if not matched or matched.get("action") != "route":
            log_ref.update({"ivrDigit": digit, "buyerName": "Voicemail / None", "routingType": "IVR Drop", "status": "No Buyer"})
            await telnyx_action(ccid, "hangup", {})
            return {"handled": "ivr_drop"}

        buyer, winning_bid, routing_label = await select_buyer(fs, cmp, log.get("caller", ""), log.get("state", "US"))
        if not buyer:
            log_ref.update({"ivrDigit": digit, "buyerName": "No Buyer", "routingType": routing_label, "status": "No Buyer"})
            await telnyx_action(ccid, "hangup", {})
            return {"handled": "no_buyer"}

        log_ref.update(
            {
                "ivrDigit": digit,
                "buyerId": buyer["id"],
                "buyerName": buyer["name"],
                "buyerType": buyer.get("type", "sip"),
                "winningBid": winning_bid,
                "routingType": routing_label,
            }
        )
        await telnyx_action(ccid, "record_start", {"format": "mp3", "channels": "dual"})
        await telnyx_action(ccid, "transfer", {"to": buyer["dest"]})
        return {"handled": "transferred", "buyer": buyer["name"]}

    if event_type == "call.recording.saved":
        urls = payload.get("recording_urls", {})
        rec_url = urls.get("mp3") or urls.get("wav")
        if rec_url:
            log_ref.update({"recorded": True, "recordingUrl": rec_url})
        return {"handled": "recording_saved"}

    if event_type == "call.hangup":
        snap = log_ref.get()
        if not snap.exists:
            return {"ignored": "missing_log"}
        log = snap.to_dict()

        duration = 0
        start_str, end_str = payload.get("start_time"), payload.get("end_time")
        if start_str and end_str:
            try:
                t1 = datetime.fromisoformat(start_str.replace("Z", "+00:00"))
                t2 = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
                duration = max(0, int((t2 - t1).total_seconds()))
            except Exception:
                duration = 0

        cmp_snap = fs.collection("campaigns").document(log["campaignId"]).get()
        payout_sec = int(cmp_snap.to_dict().get("payoutSec", 90)) if cmp_snap.exists else 90

        billed_min = max(1, math.ceil(duration / 60))
        rate = RATE_PSTN_TWO_LEG if log.get("buyerType") == "pstn" else RATE_SIP_INBOUND
        cost = round(billed_min * rate, 4)

        status = "No Buyer"
        payout = 0.0
        buyer_id = log.get("buyerId")
        if buyer_id:
            if duration >= payout_sec:
                status = "Qualified"
                payout = float(log.get("winningBid", 0.0))
                fs.collection("buyers").document(buyer_id).update({"used": firestore.Increment(1)})
            else:
                status = "Unqualified"

        log_ref.update({"duration": duration, "status": status, "payout": payout, "cost": cost})
        return {"handled": "call.hangup", "status": status, "payout": payout}

    return {"ok": True}
