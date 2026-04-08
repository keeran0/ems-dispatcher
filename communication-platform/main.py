from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from typing import Dict, List
from datetime import datetime
import json, uuid, asyncio, os, logging
import aio_pika

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("communication-platform")
app = FastAPI(title="EMS Communication Platform", version="3.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")

class ConnectionManager:
    def __init__(self):
        self.dispatchers: Dict[str, WebSocket] = {}
        self.ems_units: Dict[str, WebSocket] = {}
        self.hospitals: Dict[str, WebSocket] = {}  # key = hospital DB id
        self.message_log: List[dict] = []

    async def connect_dispatcher(self, ws, did):
        await ws.accept(); self.dispatchers[did] = ws; logger.info(f"Dispatcher {did} connected")
    async def connect_ems_unit(self, ws, uid):
        await ws.accept(); self.ems_units[uid] = ws; logger.info(f"EMS unit {uid} connected")
    async def connect_hospital(self, ws, hid):
        await ws.accept(); self.hospitals[hid] = ws; logger.info(f"Hospital {hid} connected ({len(self.hospitals)} total)")
    def disconnect(self, cid):
        self.dispatchers.pop(cid, None); self.ems_units.pop(cid, None); self.hospitals.pop(cid, None)

    async def _send(self, ws_dict, key, msg):
        ws = ws_dict.get(key)
        if ws:
            try: await ws.send_json(msg); return True
            except: ws_dict.pop(key, None)
        return False

    async def broadcast_dispatchers(self, msg):
        for did in list(self.dispatchers):
            try: await self.dispatchers[did].send_json(msg)
            except: self.dispatchers.pop(did, None)

    async def broadcast_ems_units(self, msg):
        for uid in list(self.ems_units):
            try: await self.ems_units[uid].send_json(msg)
            except: self.ems_units.pop(uid, None)

    async def broadcast_hospitals(self, msg):
        for hid in list(self.hospitals):
            try: await self.hospitals[hid].send_json(msg)
            except: self.hospitals.pop(hid, None)

    async def send_to_hospital(self, hid, msg):
        """Send to ONE specific hospital by its DB id."""
        return await self._send(self.hospitals, hid, msg)

    async def broadcast_all(self, msg):
        await self.broadcast_dispatchers(msg); await self.broadcast_ems_units(msg); await self.broadcast_hospitals(msg)

    def log(self, msg):
        msg["timestamp"] = datetime.utcnow().isoformat(); msg["id"] = uuid.uuid4().hex[:8]
        self.message_log.append(msg)
        if len(self.message_log) > 1000: self.message_log = self.message_log[-500:]

mgr = ConnectionManager()

async def start_rabbitmq_consumer():
    for attempt in range(30):
        try:
            conn = await aio_pika.connect_robust(RABBITMQ_URL)
            ch = await conn.channel()
            emergency_ex = await ch.declare_exchange("emergency_events", aio_pika.ExchangeType.FANOUT, durable=True)
            dispatch_ex = await ch.declare_exchange("dispatch_commands", aio_pika.ExchangeType.DIRECT, durable=True)
            hospital_ex = await ch.declare_exchange("hospital_updates", aio_pika.ExchangeType.TOPIC, durable=True)

            q1 = await ch.declare_queue("comms_emergency", durable=False, auto_delete=True)
            await q1.bind(emergency_ex)
            q2 = await ch.declare_queue("comms_dispatch", durable=False, auto_delete=True)
            for rk in ["dispatch.new","dispatch.update","dispatch.reroute"]: await q2.bind(dispatch_ex, routing_key=rk)
            q3 = await ch.declare_queue("comms_hospital", durable=False, auto_delete=True)
            await q3.bind(hospital_ex, routing_key="hospital.#")

            logger.info("RabbitMQ consumer started")

            async def on_emergency(message: aio_pika.IncomingMessage):
                async with message.process():
                    data = json.loads(message.body); event = data.get("event","")
                    await mgr.broadcast_dispatchers({"type":"emergency_event","event":event,"data":data})
                    if event == "severity_escalation": await mgr.broadcast_all({"type":"severity_escalation","data":data})

            async def on_dispatch(message: aio_pika.IncomingMessage):
                async with message.process():
                    data = json.loads(message.body); event = data.get("event","")
                    if event == "vehicle_dispatched":
                        await mgr.broadcast_dispatchers({"type":"dispatch_event","event":event,"data":data})
                        asn = data.get("assignment",{})
                        await mgr.broadcast_ems_units({"type":"dispatch_order","assignment":asn,
                            "message":f"Dispatched to {asn.get('incident_id','')}. Hospital: {asn.get('hospital_name','TBD')}. ETA: {asn.get('eta_minutes','?')}min"})
                        # Send pre-arrival ONLY to the assigned hospital
                        hosp_id = data.get("hospital_id") or (asn.get("hospital",{}) or {}).get("id")
                        if hosp_id:
                            sent = await mgr.send_to_hospital(hosp_id, {
                                "type":"pre_arrival_alert","alert":data,
                                "message":f"Incoming {data.get('incident_type','')} — {data.get('vehicle_call_sign','')} ETA {asn.get('eta_minutes','?')}min"
                            })
                            logger.info(f"Pre-arrival to hospital {hosp_id}: {'delivered' if sent else 'not connected'}")

                    elif event == "status_update":
                        await mgr.broadcast_dispatchers({"type":"status_update","data":data})
                        status = data.get("status","")
                        hosp_id = data.get("hospital_id")
                        # Only notify the specific assigned hospital
                        if hosp_id and status in ("transporting","at_hospital","completed"):
                            await mgr.send_to_hospital(hosp_id, {"type":"status_update","data":data})
                        if status == "at_hospital" and hosp_id:
                            await mgr.send_to_hospital(hosp_id, {"type":"vehicle_arriving","data":data,
                                "message":f"EMS {data.get('vehicle_call_sign','')} arriving with patient"})

                    elif event == "dynamic_reroute":
                        await mgr.broadcast_ems_units({"type":"reroute","data":data})
                        await mgr.broadcast_dispatchers({"type":"reroute_event","data":data})

            async def on_hospital(message: aio_pika.IncomingMessage):
                async with message.process():
                    data = json.loads(message.body); event = data.get("event","")
                    hosp_id = data.get("hospital_id")
                    if event == "pre_arrival_notification":
                        # ONLY to the specific hospital
                        if hosp_id:
                            sent = await mgr.send_to_hospital(hosp_id, {
                                "type":"pre_arrival_alert","alert":data,
                                "message":f"Incoming {data.get('incident_type','medical')} — ETA {data.get('eta_minutes','?')}min"
                            })
                            logger.info(f"Pre-arrival to {hosp_id}: {'delivered' if sent else 'not connected'}")
                        await mgr.broadcast_dispatchers({"type":"hospital_event","event":event,"data":data})
                    elif event == "vehicle_arrived":
                        if hosp_id:
                            await mgr.send_to_hospital(hosp_id, {"type":"vehicle_arrived","data":data,
                                "message":f"{data.get('vehicle_call_sign','')} arrived — patient handover"})
                        await mgr.broadcast_dispatchers({"type":"hospital_event","event":event,"data":data})

            await q1.consume(on_emergency); await q2.consume(on_dispatch); await q3.consume(on_hospital)
            logger.info("All consumers active"); await asyncio.Future()
        except Exception as e:
            logger.warning(f"RMQ consumer {attempt+1}/30: {e}"); await asyncio.sleep(3)

@app.on_event("startup")
async def startup(): asyncio.create_task(start_rabbitmq_consumer())

@app.websocket("/ws/dispatcher/{did}")
async def dispatcher_ws(ws: WebSocket, did: str):
    await mgr.connect_dispatcher(ws, did)
    try:
        while True:
            data = await ws.receive_json(); t = data.get("type")
            if t == "send_to_unit":
                await mgr._send(mgr.ems_units, data.get("unit_id",""), {"type":"dispatcher_message","from":did,"message":data.get("message",""),"timestamp":datetime.utcnow().isoformat()})
            elif t == "ping": await ws.send_json({"type":"pong"})
    except WebSocketDisconnect: mgr.disconnect(did)

@app.websocket("/ws/unit/{uid}")
async def ems_unit_ws(ws: WebSocket, uid: str):
    await mgr.connect_ems_unit(ws, uid)
    try:
        while True:
            data = await ws.receive_json(); t = data.get("type")
            if t == "status_update":
                msg = {"type":"unit_status","unit_id":uid,"status":data.get("status"),"location":data.get("location"),"timestamp":datetime.utcnow().isoformat()}
                await mgr.broadcast_dispatchers(msg)
            elif t == "ping": await ws.send_json({"type":"pong"})
    except WebSocketDisconnect: mgr.disconnect(uid)

@app.websocket("/ws/hospital/{hid}")
async def hospital_ws(ws: WebSocket, hid: str):
    await mgr.connect_hospital(ws, hid)
    try:
        while True:
            data = await ws.receive_json(); t = data.get("type")
            if t == "capacity_update":
                await mgr.broadcast_dispatchers({"type":"hospital_capacity","hospital_id":hid,"data":data.get("data")})
            elif t == "ping": await ws.send_json({"type":"pong"})
    except WebSocketDisconnect: mgr.disconnect(hid)

@app.get("/api/connections")
async def get_connections():
    return {"dispatchers":list(mgr.dispatchers.keys()),"ems_units":list(mgr.ems_units.keys()),
            "hospitals":list(mgr.hospitals.keys()),"total":len(mgr.dispatchers)+len(mgr.ems_units)+len(mgr.hospitals)}

@app.get("/api/messages")
async def get_messages(limit: int = 50):
    return {"messages":mgr.message_log[-limit:],"total":len(mgr.message_log)}

@app.get("/health")
async def health():
    return {"status":"ok","service":"communication-platform","connections":{"dispatchers":len(mgr.dispatchers),"ems_units":len(mgr.ems_units),"hospitals":len(mgr.hospitals)}}
