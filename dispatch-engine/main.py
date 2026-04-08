from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime
import uuid, json, asyncio, math, random, os, logging
import aio_pika, redis.asyncio as redis, asyncpg, boto3, httpx
from botocore.config import Config as BotoConfig

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dispatch-engine")
app = FastAPI(title="EMS Dispatch Engine", version="3.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

PG_DSN = os.getenv("DATABASE_URL", "postgresql://ems_user:ems_pass@postgres:5432/ems_db")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
DYNAMO_ENDPOINT = os.getenv("DYNAMO_ENDPOINT", "http://dynamodb-local:8000")

# ── Models ──
class IncidentCreate(BaseModel):
    caller_name: str; phone: str; latitude: float; longitude: float
    severity: str = Field(..., pattern="^(critical|serious|moderate|minor)$")
    description: str
    incident_type: str = Field(default="medical", pattern="^(medical|trauma|cardiac|respiratory|other)$")
class IncidentUpdate(BaseModel):
    severity: Optional[str] = None; status: Optional[str] = None; description: Optional[str] = None
class VehicleCreate(BaseModel):
    call_sign: str; vehicle_type: str = Field(default="ambulance"); latitude: float; longitude: float; crew_size: int = 2
class VehicleUpdate(BaseModel):
    status: Optional[str] = None; latitude: Optional[float] = None; longitude: Optional[float] = None
class DispatchRequest(BaseModel):
    incident_id: str; vehicle_id: Optional[str] = None

# ── Globals ──
pg_pool = None; rabbit_connection = None; rabbit_channel = None; redis_client = None; dynamo_table = None

async def get_pg():
    global pg_pool
    if pg_pool is None:
        for i in range(20):
            try: pg_pool = await asyncpg.create_pool(PG_DSN, min_size=2, max_size=10); logger.info("PG connected"); return pg_pool
            except Exception as e: logger.warning(f"PG {i+1}: {e}"); await asyncio.sleep(2)
        raise RuntimeError("PG failed")
    return pg_pool

def rd(row):
    d = dict(row)
    for k, v in d.items():
        if isinstance(v, datetime): d[k] = v.isoformat()
    return d

async def get_rabbit():
    global rabbit_connection, rabbit_channel
    if rabbit_connection is None or rabbit_connection.is_closed:
        try:
            rabbit_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_connection.channel()
            await rabbit_channel.declare_exchange("emergency_events", aio_pika.ExchangeType.FANOUT, durable=True)
            await rabbit_channel.declare_exchange("dispatch_commands", aio_pika.ExchangeType.DIRECT, durable=True)
            await rabbit_channel.declare_exchange("hospital_updates", aio_pika.ExchangeType.TOPIC, durable=True)
            await rabbit_channel.declare_queue("dispatch_priority_queue", durable=True, arguments={"x-max-priority": 10})
            logger.info("RabbitMQ connected")
        except Exception as e: logger.warning(f"RMQ: {e}"); rabbit_connection = None; rabbit_channel = None
    return rabbit_channel

SEV_PRI = {"critical":10,"serious":7,"moderate":4,"minor":1}
async def publish_event(exchange, rk, msg, severity=None):
    ch = await get_rabbit()
    if ch:
        try:
            ex = await ch.get_exchange(exchange)
            await ex.publish(aio_pika.Message(body=json.dumps(msg, default=str).encode(), priority=SEV_PRI.get(severity,5)), routing_key=rk)
        except Exception as e: logger.warning(f"Pub: {e}")
    await log_dynamo(exchange, msg)

async def get_redis():
    global redis_client
    if redis_client is None:
        try: redis_client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True); await redis_client.ping(); logger.info("Redis ok")
        except: redis_client = None
    return redis_client

async def cache_vloc(vid, lat, lng):
    r = await get_redis()
    if r:
        try: await r.geoadd("vehicle_locations", (lng, lat, vid)); await r.hset(f"vehicle:{vid}", mapping={"lat":str(lat),"lng":str(lng),"t":datetime.utcnow().isoformat()})
        except: pass

def init_dynamo():
    global dynamo_table
    try:
        ddb = boto3.resource("dynamodb", endpoint_url=DYNAMO_ENDPOINT, region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x", config=BotoConfig(retries={"max_attempts":2}))
        try:
            t = ddb.create_table(TableName="ems_event_logs", KeySchema=[{"AttributeName":"event_id","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],
                AttributeDefinitions=[{"AttributeName":"event_id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"S"}], BillingMode="PAY_PER_REQUEST")
            t.wait_until_exists()
        except: pass
        dynamo_table = ddb.Table("ems_event_logs"); logger.info("DynamoDB ok")
    except Exception as e: logger.warning(f"Dynamo: {e}")

async def log_dynamo(et, data):
    if not dynamo_table: return
    try:
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, lambda: dynamo_table.put_item(Item={"event_id":str(uuid.uuid4()),"timestamp":datetime.utcnow().isoformat(),"event_type":et,"data":json.dumps(data, default=str)}))
    except: pass

@app.on_event("startup")
async def startup():
    await get_pg()
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT id, latitude, longitude FROM vehicles")
        for r in rows: await cache_vloc(r["id"], r["latitude"], r["longitude"])
    init_dynamo(); asyncio.create_task(simulation_loop())

@app.on_event("shutdown")
async def shutdown():
    if pg_pool: await pg_pool.close()

# ══════════ INCIDENTS ══════════
@app.get("/api/incidents")
async def list_incidents():
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM incidents ORDER BY created_at DESC")
        return {"incidents":[rd(r) for r in rows],"total":len(rows)}

@app.get("/api/incidents/{iid}")
async def get_incident(iid: str):
    pool = await get_pg()
    async with pool.acquire() as c:
        r = await c.fetchrow("SELECT * FROM incidents WHERE id=$1", iid)
        if not r: raise HTTPException(404, "Not found")
        return rd(r)

@app.post("/api/incidents", status_code=201)
async def create_incident(data: IncidentCreate):
    iid = f"INC-{uuid.uuid4().hex[:6].upper()}"
    pool = await get_pg()
    async with pool.acquire() as c:
        await c.execute("INSERT INTO incidents (id,caller_name,phone,latitude,longitude,severity,incident_type,description,status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'pending')",
            iid, data.caller_name, data.phone, data.latitude, data.longitude, data.severity, data.incident_type, data.description)
        r = await c.fetchrow("SELECT * FROM incidents WHERE id=$1", iid)
    inc = rd(r)
    await publish_event("emergency_events","",{"event":"incident_created","incident":inc}, data.severity)
    return inc

@app.put("/api/incidents/{iid}")
async def update_incident(iid: str, data: IncidentUpdate):
    pool = await get_pg()
    async with pool.acquire() as c:
        ex = await c.fetchrow("SELECT * FROM incidents WHERE id=$1", iid)
        if not ex: raise HTTPException(404, "Not found")
        if data.severity:
            await c.execute("UPDATE incidents SET severity=$1 WHERE id=$2", data.severity, iid)
            if _sev(data.severity) > _sev(ex["severity"]):
                await publish_event("emergency_events","",{"event":"severity_escalation","incident_id":iid,"old":ex["severity"],"new":data.severity}, data.severity)
        if data.status:
            ra = datetime.utcnow() if data.status == "resolved" else None
            await c.execute("UPDATE incidents SET status=$1, resolved_at=$2 WHERE id=$3", data.status, ra, iid)
        if data.description: await c.execute("UPDATE incidents SET description=$1 WHERE id=$2", data.description, iid)
        return rd(await c.fetchrow("SELECT * FROM incidents WHERE id=$1", iid))

@app.delete("/api/incidents/{iid}")
async def delete_incident(iid: str):
    pool = await get_pg()
    async with pool.acquire() as c:
        if (await c.execute("DELETE FROM incidents WHERE id=$1", iid)) == "DELETE 0": raise HTTPException(404)
        return {"message":"deleted"}

def _sev(s): return {"minor":1,"moderate":2,"serious":3,"critical":4}.get(s,0)

# ══════════ VEHICLES ══════════
@app.get("/api/vehicles")
async def list_vehicles():
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM vehicles ORDER BY call_sign")
        return {"vehicles":[rd(r) for r in rows],"total":len(rows)}

@app.get("/api/vehicles/{vid}")
async def get_vehicle(vid: str):
    pool = await get_pg()
    async with pool.acquire() as c:
        r = await c.fetchrow("SELECT * FROM vehicles WHERE id=$1", vid)
        if not r: raise HTTPException(404)
        return rd(r)

@app.post("/api/vehicles", status_code=201)
async def create_vehicle(data: VehicleCreate):
    vid = f"v-{uuid.uuid4().hex[:6]}"
    pool = await get_pg()
    async with pool.acquire() as c:
        await c.execute("INSERT INTO vehicles (id,call_sign,vehicle_type,latitude,longitude,crew_size) VALUES ($1,$2,$3,$4,$5,$6)",
            vid, data.call_sign, data.vehicle_type, data.latitude, data.longitude, data.crew_size)
        r = await c.fetchrow("SELECT * FROM vehicles WHERE id=$1", vid)
    await cache_vloc(vid, data.latitude, data.longitude)
    return rd(r)

@app.put("/api/vehicles/{vid}")
async def update_vehicle(vid: str, data: VehicleUpdate):
    pool = await get_pg()
    async with pool.acquire() as c:
        if not await c.fetchrow("SELECT 1 FROM vehicles WHERE id=$1", vid): raise HTTPException(404)
        if data.status: await c.execute("UPDATE vehicles SET status=$1 WHERE id=$2", data.status, vid)
        if data.latitude is not None: await c.execute("UPDATE vehicles SET latitude=$1 WHERE id=$2", data.latitude, vid)
        if data.longitude is not None: await c.execute("UPDATE vehicles SET longitude=$1 WHERE id=$2", data.longitude, vid)
        r = await c.fetchrow("SELECT * FROM vehicles WHERE id=$1", vid)
        if data.latitude is not None or data.longitude is not None: await cache_vloc(vid, r["latitude"], r["longitude"])
        return rd(r)

@app.delete("/api/vehicles/{vid}")
async def delete_vehicle(vid: str):
    pool = await get_pg()
    async with pool.acquire() as c:
        if (await c.execute("DELETE FROM vehicles WHERE id=$1", vid)) == "DELETE 0": raise HTTPException(404)
        return {"message":"deleted"}

# ══════════ DISPATCH ══════════
@app.post("/api/dispatch")
async def dispatch_vehicle(req: DispatchRequest):
    pool = await get_pg()
    async with pool.acquire() as c:
        inc = await c.fetchrow("SELECT * FROM incidents WHERE id=$1", req.incident_id)
        if not inc: raise HTTPException(404, "Incident not found")
        if inc["status"] not in ("pending","escalated"): raise HTTPException(400, f"Status '{inc['status']}' cannot dispatch")
        if req.vehicle_id:
            veh = await c.fetchrow("SELECT * FROM vehicles WHERE id=$1", req.vehicle_id)
            if not veh: raise HTTPException(404, "Vehicle not found")
            if veh["status"] != "available": raise HTTPException(400, "Vehicle not available")
        else:
            veh = await _nearest(c, inc["latitude"], inc["longitude"], inc["severity"])
            if not veh: raise HTTPException(503, "No vehicles available")
        eta = _eta(veh["latitude"], veh["longitude"], inc["latitude"], inc["longitude"])
        route_waypoints = None
        try:
            async with httpx.AsyncClient(timeout=5) as cl:
                rr = await cl.post("http://routing-service:8002/api/route", json={
                    "origin_lat":float(veh["latitude"]),"origin_lng":float(veh["longitude"]),
                    "dest_lat":float(inc["latitude"]),"dest_lng":float(inc["longitude"]),
                    "vehicle_type":veh["vehicle_type"],"use_sirens":True})
                if rr.status_code == 200:
                    rd2 = rr.json()
                    eta = rd2.get("eta_minutes", eta)
                    if rd2.get("waypoints"):
                        route_waypoints = rd2["waypoints"]
                        logger.info(f"OSRM route: {len(route_waypoints)} waypoints, source={rd2.get('routing_source','?')}")
                    else:
                        logger.warning("Routing service returned no waypoints")
                else:
                    logger.warning(f"Routing service returned {rr.status_code}")
        except Exception as e:
            logger.warning(f"Routing svc: {e}")
        hospital = None
        try:
            async with httpx.AsyncClient(timeout=5) as cl:
                hr = await cl.get("http://hospital-service:8003/api/hospitals/recommend", params={"latitude":inc["latitude"],"longitude":inc["longitude"],"incident_type":inc["incident_type"]})
                if hr.status_code == 200: hospital = hr.json()
        except: pass
        hosp_name = hospital.get("name","Unknown") if hospital else "None assigned"
        hosp_id = hospital.get("id") if hospital else None
        # Bundle hospital + route waypoints into one JSON blob stored in hospital_data
        assignment_extra = {"hospital": hospital, "route_to_incident": route_waypoints}
        aid = f"ASN-{uuid.uuid4().hex[:6].upper()}"
        await c.execute("INSERT INTO assignments (id,incident_id,vehicle_id,vehicle_call_sign,hospital_data,eta_minutes,status) VALUES ($1,$2,$3,$4,$5,$6,'dispatched')",
            aid, req.incident_id, veh["id"], veh["call_sign"], json.dumps(assignment_extra, default=str), round(eta,1))
        await c.execute("UPDATE vehicles SET status='dispatched', current_incident=$1 WHERE id=$2", req.incident_id, veh["id"])
        await c.execute("UPDATE incidents SET status='dispatched', assigned_vehicle=$1, dispatched_at=NOW(), assigned_hospital=$2 WHERE id=$3",
            veh["id"], hosp_id, req.incident_id)

    assignment = {"id":aid,"incident_id":req.incident_id,"vehicle_id":veh["id"],"vehicle_call_sign":veh["call_sign"],
                  "hospital":hospital,"hospital_name":hosp_name,"eta_minutes":round(eta,1),"status":"dispatched","created_at":datetime.utcnow().isoformat()}
    # Rich event with all details
    await publish_event("dispatch_commands","dispatch.new",{
        "event":"vehicle_dispatched","assignment":assignment,
        "vehicle_call_sign":veh["call_sign"],"hospital_name":hosp_name,
        "incident_id":req.incident_id,"severity":inc["severity"],"incident_type":inc["incident_type"],
    }, inc["severity"])
    if hospital:
        await publish_event("hospital_updates","hospital.prearrive",{
            "event":"pre_arrival_notification","hospital_id":hosp_id,"hospital_name":hosp_name,
            "incident_type":inc["incident_type"],"severity":inc["severity"],"eta_minutes":round(eta,1),
            "vehicle_call_sign":veh["call_sign"],"incident_id":req.incident_id,
        }, inc["severity"])
    return assignment

@app.get("/api/assignments")
async def list_assignments():
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM assignments ORDER BY created_at DESC")
        results = []
        for r in rows:
            d = rd(r)
            if d.get("hospital_data"):
                try: d["hospital"] = json.loads(d["hospital_data"]) if isinstance(d["hospital_data"],str) else d["hospital_data"]
                except: d["hospital"] = None
            else: d["hospital"] = None
            results.append(d)
        return {"assignments":results,"total":len(results)}

@app.get("/api/zones")
async def list_zones():
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM dispatch_zones")
        return {"zones":{r["id"]:rd(r) for r in rows}}

@app.get("/api/stats")
async def get_stats():
    pool = await get_pg()
    async with pool.acquire() as c:
        return {
            "total_incidents": await c.fetchval("SELECT COUNT(*) FROM incidents"),
            "active_incidents": await c.fetchval("SELECT COUNT(*) FROM incidents WHERE status NOT IN ('resolved')"),
            "resolved_incidents": await c.fetchval("SELECT COUNT(*) FROM incidents WHERE status='resolved'"),
            "vehicles_available": await c.fetchval("SELECT COUNT(*) FROM vehicles WHERE status='available'"),
            "vehicles_busy": await c.fetchval("SELECT COUNT(*) FROM vehicles WHERE status!='available'"),
            "total_vehicles": await c.fetchval("SELECT COUNT(*) FROM vehicles"),
            "total_assignments": await c.fetchval("SELECT COUNT(*) FROM assignments"),
            "average_eta_minutes": round(float(await c.fetchval("SELECT COALESCE(AVG(eta_minutes),0) FROM assignments") or 0),1),
        }

@app.get("/api/events")
async def get_event_logs(limit: int = 50):
    if not dynamo_table: return {"events":[],"error":"DynamoDB not connected"}
    try:
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(None, lambda: dynamo_table.scan(Limit=limit))
        items = sorted(result.get("Items",[]), key=lambda x: x.get("timestamp",""), reverse=True)
        return {"events":items[:limit],"total":len(items),"source":"dynamodb-local"}
    except Exception as e: return {"events":[],"error":str(e)}

@app.get("/health")
async def health():
    info = {"service":"dispatch-engine"}
    try:
        p = await get_pg(); 
        async with p.acquire() as c: await c.fetchval("SELECT 1")
        info["postgresql"] = "connected"
    except: info["postgresql"] = "disconnected"
    info["redis"] = "connected" if await get_redis() else "disconnected"
    info["rabbitmq"] = "connected" if await get_rabbit() else "disconnected"
    info["dynamodb"] = "connected" if dynamo_table else "disconnected"
    info["status"] = "ok"; return info

async def _nearest(conn, lat, lng, sev):
    if sev == "critical":
        rows = await conn.fetch("SELECT * FROM vehicles WHERE status='available' AND vehicle_type IN ('als_unit','helicopter') ORDER BY SQRT(POWER(latitude-$1,2)+POWER(longitude-$2,2)) LIMIT 1", lat, lng)
        if rows: return rows[0]
    rows = await conn.fetch("SELECT * FROM vehicles WHERE status='available' ORDER BY SQRT(POWER(latitude-$1,2)+POWER(longitude-$2,2)) LIMIT 1", lat, lng)
    return rows[0] if rows else None

def _eta(vlat, vlng, ilat, ilng):
    dlat=math.radians(ilat-vlat); dlng=math.radians(ilng-vlng)
    a=math.sin(dlat/2)**2+math.cos(math.radians(vlat))*math.cos(math.radians(ilat))*math.sin(dlng/2)**2
    return max((6371*2*math.atan2(math.sqrt(a),math.sqrt(1-a))/50)*60,1.0)

def _interp_waypoints(waypoints, progress, olat, olng, dlat, dlng):
    """Smoothly interpolate between OSRM waypoints. Falls back to straight line."""
    if not waypoints or len(waypoints) < 2:
        return olat + (dlat - olat) * progress, olng + (dlng - olng) * progress
    n = len(waypoints)
    pos = progress * (n - 1)
    idx = int(pos)
    frac = pos - idx
    if idx >= n - 1:
        return waypoints[-1].get("lat", dlat), waypoints[-1].get("lng", dlng)
    p1 = waypoints[idx]
    p2 = waypoints[idx + 1]
    lat = p1.get("lat",0) + (p2.get("lat",0) - p1.get("lat",0)) * frac
    lng = p1.get("lng",0) + (p2.get("lng",0) - p1.get("lng",0)) * frac
    return lat, lng

# ══════════ SIMULATION LOOP ══════════
async def simulation_loop():
    sim = {}
    while True:
        await asyncio.sleep(3)
        try: pool = await get_pg()
        except: continue
        async with pool.acquire() as c:
            asns = await c.fetch("SELECT a.*, i.latitude AS il, i.longitude AS ig, i.severity AS isev, i.incident_type AS itype FROM assignments a JOIN incidents i ON a.incident_id=i.id WHERE a.status NOT IN ('completed')")
            for a in asns:
                aid, vid = a["id"], a["vehicle_id"]
                v = await c.fetchrow("SELECT * FROM vehicles WHERE id=$1", vid)
                if not v: continue
                # Parse hospital info and route waypoints
                hosp_name, hosp_id, hosp_lat, hosp_lng = "Unknown", None, 43.6594, -79.3879
                route_to_incident = None
                if a["hospital_data"]:
                    try:
                        blob = json.loads(a["hospital_data"]) if isinstance(a["hospital_data"], str) else a["hospital_data"]
                        h = blob.get("hospital") if isinstance(blob, dict) and "hospital" in blob else blob
                        if h and isinstance(h, dict):
                            hosp_name = h.get("name", "Unknown"); hosp_id = h.get("id")
                            hosp_lat = h.get("latitude", hosp_lat); hosp_lng = h.get("longitude", hosp_lng)
                        if isinstance(blob, dict):
                            route_to_incident = blob.get("route_to_incident")
                    except: pass

                if aid not in sim:
                    if a["status"] != "dispatched": continue
                    sim[aid] = {"phase":"move","tick":0,"ticks":max(3,int((a["eta_minutes"] or 3)*2)),
                                "olat":float(v["latitude"]),"olng":float(v["longitude"]),
                                "waypoints": route_to_incident}
                s = sim[aid]
                il, ig = float(a["il"]), float(a["ig"])

                if s["phase"] == "move":
                    s["tick"] += 1; p = min(s["tick"]/s["ticks"],1.0)
                    nl, ng = _interp_waypoints(s.get("waypoints"), p, s["olat"], s["olng"], il, ig)
                    await c.execute("UPDATE vehicles SET latitude=$1,longitude=$2 WHERE id=$3",nl,ng,vid)
                    await cache_vloc(vid,nl,ng)
                    if p >= 1.0:
                        await c.execute("UPDATE vehicles SET status='on_scene' WHERE id=$1",vid)
                        await c.execute("UPDATE assignments SET status='on_scene' WHERE id=$1",aid)
                        await c.execute("UPDATE incidents SET status='on_scene' WHERE id=$1",a["incident_id"])
                        s.update(phase="scene",tick=0,ticks=random.randint(8,15))
                        await publish_event("dispatch_commands","dispatch.update",{
                            "event":"status_update","assignment_id":aid,"status":"on_scene",
                            "vehicle_call_sign":v["call_sign"],"incident_id":a["incident_id"],
                            "hospital_name":hosp_name,"hospital_id":hosp_id,"severity":a["isev"],
                        })

                elif s["phase"] == "scene":
                    s["tick"] += 1
                    if s["tick"] >= s["ticks"]:
                        cv = await c.fetchrow("SELECT latitude,longitude FROM vehicles WHERE id=$1",vid)
                        await c.execute("UPDATE vehicles SET status='transporting' WHERE id=$1",vid)
                        await c.execute("UPDATE assignments SET status='transporting' WHERE id=$1",aid)
                        await c.execute("UPDATE incidents SET status='transporting' WHERE id=$1",a["incident_id"])
                        transport_wps = None
                        try:
                            async with httpx.AsyncClient(timeout=5) as cl:
                                rr = await cl.post("http://routing-service:8002/api/route", json={
                                    "origin_lat":float(cv["latitude"]),"origin_lng":float(cv["longitude"]),
                                    "dest_lat":hosp_lat,"dest_lng":hosp_lng,"vehicle_type":v["vehicle_type"]})
                                if rr.status_code == 200: transport_wps = rr.json().get("waypoints")
                        except: pass
                        s.update(phase="transport",tick=0,ticks=random.randint(6,12),
                                 olat=float(cv["latitude"]),olng=float(cv["longitude"]),dlat=hosp_lat,dlng=hosp_lng,
                                 transport_wps=transport_wps)
                        await publish_event("dispatch_commands","dispatch.update",{
                            "event":"status_update","assignment_id":aid,"status":"transporting",
                            "vehicle_call_sign":v["call_sign"],"incident_id":a["incident_id"],
                            "hospital_name":hosp_name,"severity":a["isev"],
                        })

                elif s["phase"] == "transport":
                    s["tick"] += 1; p = min(s["tick"]/s["ticks"],1.0)
                    nl, ng = _interp_waypoints(s.get("transport_wps"), p, s["olat"], s["olng"], s["dlat"], s["dlng"])
                    await c.execute("UPDATE vehicles SET latitude=$1,longitude=$2 WHERE id=$3",nl,ng,vid)
                    await cache_vloc(vid,nl,ng)
                    if p >= 1.0:
                        await c.execute("UPDATE vehicles SET status='at_hospital' WHERE id=$1",vid)
                        await c.execute("UPDATE assignments SET status='at_hospital' WHERE id=$1",aid)
                        await c.execute("UPDATE incidents SET status='at_hospital' WHERE id=$1",a["incident_id"])
                        s.update(phase="hospital",tick=0,ticks=random.randint(5,10))
                        # Decrement ER bed at hospital
                        if hosp_id:
                            try:
                                async with httpx.AsyncClient(timeout=3) as cl:
                                    hr = await cl.get(f"http://hospital-service:8003/api/hospitals/{hosp_id}")
                                    if hr.status_code == 200:
                                        hdata = hr.json()
                                        new_beds = max(0, hdata.get("er_beds_available",1) - 1)
                                        await cl.put(f"http://hospital-service:8003/api/hospitals/{hosp_id}", json={"er_beds_available": new_beds})
                            except: pass
                        await publish_event("hospital_updates","hospital.arrival",{
                            "event":"vehicle_arrived","assignment_id":aid,
                            "vehicle_call_sign":v["call_sign"],"hospital_name":hosp_name,"hospital_id":hosp_id,
                            "incident_id":a["incident_id"],"severity":a["isev"],"incident_type":a["itype"],
                        })

                elif s["phase"] == "hospital":
                    s["tick"] += 1
                    if s["tick"] >= s["ticks"]:
                        await c.execute("UPDATE vehicles SET status='available',current_incident=NULL WHERE id=$1",vid)
                        await c.execute("UPDATE assignments SET status='completed' WHERE id=$1",aid)
                        await c.execute("UPDATE incidents SET status='resolved',resolved_at=NOW() WHERE id=$1",a["incident_id"])
                        s["phase"] = "done"
                        # ER bed stays occupied — patient remains in hospital
                        await publish_event("dispatch_commands","dispatch.update",{
                            "event":"status_update","assignment_id":aid,"status":"completed",
                            "vehicle_call_sign":v["call_sign"],"incident_id":a["incident_id"],
                            "hospital_name":hosp_name,"severity":a["isev"],
                        })
        for k in [k for k,v in sim.items() if v.get("phase")=="done"]: del sim[k]

connected_clients: set = set()
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept(); connected_clients.add(ws)
    try:
        while True:
            data = await ws.receive_text(); msg = json.loads(data)
            if msg.get("type") == "ping": await ws.send_json({"type":"pong"})
    except WebSocketDisconnect: connected_clients.discard(ws)
