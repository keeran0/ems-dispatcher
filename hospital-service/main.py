from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional
import math, random, uuid, os, asyncio, logging
from datetime import datetime
import asyncpg

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("hospital-service")

app = FastAPI(title="EMS Hospital Integration Module", version="2.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True,
                   allow_methods=["*"], allow_headers=["*"])

PG_DSN = os.getenv("DATABASE_URL", "postgresql://ems_user:ems_pass@postgres:5432/ems_db")
pg_pool = None

async def get_pg():
    global pg_pool
    if pg_pool is None:
        for attempt in range(20):
            try:
                pg_pool = await asyncpg.create_pool(PG_DSN, min_size=2, max_size=10)
                logger.info("PostgreSQL connected")
                return pg_pool
            except Exception as e:
                logger.warning(f"PostgreSQL attempt {attempt+1}: {e}")
                await asyncio.sleep(2)
        raise RuntimeError("Cannot connect to PostgreSQL")
    return pg_pool

def row_dict(row):
    d = dict(row)
    for k, v in d.items():
        if isinstance(v, datetime): d[k] = v.isoformat()
    return d

# ── Schema and seed ──
HOSPITAL_SEED = [
    {"name":"Toronto General Hospital","lat":43.6594,"lng":-79.3879,"er":45,"icu":20,"caps":"trauma,cardiac,neuro,burn","level":1},
    {"name":"St. Michael's Hospital","lat":43.6536,"lng":-79.3773,"er":38,"icu":16,"caps":"trauma,cardiac,neuro","level":1},
    {"name":"Mount Sinai Hospital","lat":43.6576,"lng":-79.3919,"er":30,"icu":12,"caps":"cardiac,respiratory,general","level":2},
    {"name":"Sunnybrook Hospital","lat":43.7235,"lng":-79.3748,"er":50,"icu":25,"caps":"trauma,cardiac,neuro,burn,pediatric","level":1},
    {"name":"Humber River Hospital","lat":43.7285,"lng":-79.5185,"er":35,"icu":14,"caps":"general,cardiac,respiratory","level":2},
    {"name":"Scarborough Health Network - General","lat":43.7731,"lng":-79.2538,"er":40,"icu":15,"caps":"general,cardiac,trauma","level":2},
    {"name":"North York General Hospital","lat":43.7680,"lng":-79.3655,"er":36,"icu":13,"caps":"general,cardiac,respiratory","level":2},
    {"name":"Michael Garron Hospital","lat":43.6898,"lng":-79.3255,"er":28,"icu":10,"caps":"general,cardiac","level":3},
    {"name":"Toronto Western Hospital","lat":43.6536,"lng":-79.4055,"er":32,"icu":14,"caps":"neuro,cardiac,general","level":2},
    {"name":"St. Joseph's Health Centre","lat":43.6421,"lng":-79.4469,"er":25,"icu":8,"caps":"general,respiratory","level":3},
    {"name":"William Osler - Etobicoke","lat":43.6375,"lng":-79.5550,"er":30,"icu":10,"caps":"general,cardiac","level":3},
    {"name":"SickKids Hospital","lat":43.6568,"lng":-79.3893,"er":40,"icu":20,"caps":"pediatric,trauma,cardiac,neuro","level":1},
]

async def init_hospital_table():
    pool = await get_pg()
    async with pool.acquire() as c:
        await c.execute("""
            CREATE TABLE IF NOT EXISTS hospitals (
                id VARCHAR(20) PRIMARY KEY,
                name VARCHAR(150) NOT NULL,
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                er_beds_total INTEGER NOT NULL,
                er_beds_available INTEGER NOT NULL,
                er_occupancy_pct INTEGER DEFAULT 0,
                icu_beds_total INTEGER NOT NULL,
                icu_beds_available INTEGER NOT NULL,
                icu_occupancy_pct INTEGER DEFAULT 0,
                capabilities TEXT NOT NULL,
                trauma_level INTEGER NOT NULL DEFAULT 3,
                handover_time_minutes INTEGER NOT NULL DEFAULT 30,
                status VARCHAR(20) NOT NULL DEFAULT 'open',
                last_updated TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            )
        """)
        count = await c.fetchval("SELECT COUNT(*) FROM hospitals")
        if count == 0:
            for h in HOSPITAL_SEED:
                hid = f"h-{uuid.uuid4().hex[:6]}"
                er_occ = random.randint(40, 90)
                icu_occ = random.randint(50, 95)
                er_avail = max(1, h["er"] - int(h["er"] * er_occ / 100))
                icu_avail = max(0, h["icu"] - int(h["icu"] * icu_occ / 100))
                await c.execute("""
                    INSERT INTO hospitals (id,name,latitude,longitude,er_beds_total,er_beds_available,
                    er_occupancy_pct,icu_beds_total,icu_beds_available,icu_occupancy_pct,
                    capabilities,trauma_level,handover_time_minutes,status)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'open')
                """, hid, h["name"], h["lat"], h["lng"], h["er"], er_avail, er_occ,
                    h["icu"], icu_avail, icu_occ, h["caps"], h["level"], random.randint(15,75))
            logger.info(f"Seeded {len(HOSPITAL_SEED)} hospitals into PostgreSQL")
        else:
            logger.info(f"Hospitals table has {count} rows, skipping seed")

@app.on_event("startup")
async def startup():
    await init_hospital_table()

@app.on_event("shutdown")
async def shutdown():
    if pg_pool: await pg_pool.close()

# ── Models ──
class HospitalUpdate(BaseModel):
    er_beds_available: Optional[int] = None
    icu_beds_available: Optional[int] = None
    handover_time_minutes: Optional[int] = None
    status: Optional[str] = None

# ── Endpoints ──

@app.get("/api/hospitals")
async def list_hospitals():
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM hospitals ORDER BY name")
        results = []
        for r in rows:
            d = row_dict(r)
            d["capabilities"] = d["capabilities"].split(",") if d.get("capabilities") else []
            results.append(d)
        return {"hospitals": results, "total": len(results)}

@app.get("/api/hospitals/recommend")
async def recommend_hospital(latitude: float, longitude: float, incident_type: str = "medical"):
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM hospitals WHERE status='open'")
        if not rows: raise HTTPException(503, "No hospitals available")
        scored = []
        for r in rows:
            h = row_dict(r)
            caps = h["capabilities"].split(",") if h.get("capabilities") else []
            dist = _haversine(latitude, longitude, h["latitude"], h["longitude"])
            type_map = {"medical":"general","trauma":"trauma","cardiac":"cardiac","respiratory":"respiratory","other":"general"}
            needed = type_map.get(incident_type, "general")
            cap_score = 20 if needed in caps else 0
            if "trauma" in caps and incident_type == "trauma":
                cap_score += 10 * (4 - h["trauma_level"])
            capacity_score = (h["er_beds_available"] / max(h["er_beds_total"],1)) * 30
            handover_penalty = 30 if h["handover_time_minutes"] > 60 else (15 if h["handover_time_minutes"] > 40 else 0)
            dist_penalty = dist * 5
            composite = cap_score + capacity_score - handover_penalty - dist_penalty
            scored.append({**h, "capabilities": caps, "score": round(composite,2), "distance_km": round(dist,2)})
        scored.sort(key=lambda x: -x["score"])
        return scored[0] if scored else None

@app.get("/api/hospitals/ranked")
async def ranked_hospitals(latitude: float, longitude: float, incident_type: str = "medical", limit: int = 5):
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM hospitals WHERE status='open'")
        scored = []
        for r in rows:
            h = row_dict(r)
            caps = h["capabilities"].split(",") if h.get("capabilities") else []
            dist = _haversine(latitude, longitude, h["latitude"], h["longitude"])
            needed = {"medical":"general","trauma":"trauma","cardiac":"cardiac","respiratory":"respiratory","other":"general"}.get(incident_type,"general")
            scored.append({
                "id":h["id"],"name":h["name"],"distance_km":round(dist,2),
                "er_available":h["er_beds_available"],"icu_available":h["icu_beds_available"],
                "capability_match":needed in caps,"handover_minutes":h["handover_time_minutes"],
                "capacity_pct":round(h["er_beds_available"]/max(h["er_beds_total"],1)*100,1),
                "latitude":h["latitude"],"longitude":h["longitude"],
            })
        scored.sort(key=lambda x: (not x["capability_match"], x["distance_km"]))
        return {"hospitals": scored[:limit]}

@app.get("/api/hospitals/{hid}")
async def get_hospital(hid: str):
    pool = await get_pg()
    async with pool.acquire() as c:
        r = await c.fetchrow("SELECT * FROM hospitals WHERE id=$1", hid)
        if not r: raise HTTPException(404, "Hospital not found")
        d = row_dict(r)
        d["capabilities"] = d["capabilities"].split(",") if d.get("capabilities") else []
        return d

@app.put("/api/hospitals/{hid}")
async def update_hospital(hid: str, data: HospitalUpdate):
    pool = await get_pg()
    async with pool.acquire() as c:
        ex = await c.fetchrow("SELECT * FROM hospitals WHERE id=$1", hid)
        if not ex: raise HTTPException(404, "Hospital not found")
        if data.er_beds_available is not None:
            occ = round((1 - data.er_beds_available / ex["er_beds_total"]) * 100)
            await c.execute("UPDATE hospitals SET er_beds_available=$1, er_occupancy_pct=$2, last_updated=NOW() WHERE id=$3",
                data.er_beds_available, occ, hid)
        if data.icu_beds_available is not None:
            occ = round((1 - data.icu_beds_available / ex["icu_beds_total"]) * 100)
            await c.execute("UPDATE hospitals SET icu_beds_available=$1, icu_occupancy_pct=$2, last_updated=NOW() WHERE id=$3",
                data.icu_beds_available, occ, hid)
        if data.handover_time_minutes is not None:
            await c.execute("UPDATE hospitals SET handover_time_minutes=$1, last_updated=NOW() WHERE id=$2",
                data.handover_time_minutes, hid)
        if data.status is not None:
            await c.execute("UPDATE hospitals SET status=$1, last_updated=NOW() WHERE id=$2", data.status, hid)
        r = await c.fetchrow("SELECT * FROM hospitals WHERE id=$1", hid)
        d = row_dict(r)
        d["capabilities"] = d["capabilities"].split(",") if d.get("capabilities") else []
        return d

@app.post("/api/hospitals/simulate-update")
async def simulate_capacity_update():
    pool = await get_pg()
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT * FROM hospitals")
        for r in rows:
            new_er = max(0, min(r["er_beds_total"], r["er_beds_available"] + random.randint(-2,2)))
            new_icu = max(0, min(r["icu_beds_total"], r["icu_beds_available"] + random.randint(-1,1)))
            new_ho = max(10, min(90, r["handover_time_minutes"] + random.randint(-5,5)))
            er_occ = round((1 - new_er / r["er_beds_total"]) * 100)
            icu_occ = round((1 - new_icu / r["icu_beds_total"]) * 100)
            await c.execute("""
                UPDATE hospitals SET er_beds_available=$1, er_occupancy_pct=$2,
                icu_beds_available=$3, icu_occupancy_pct=$4, handover_time_minutes=$5,
                last_updated=NOW() WHERE id=$6
            """, new_er, er_occ, new_icu, icu_occ, new_ho, r["id"])
        return {"message":"Capacity updated","hospitals":len(rows)}

@app.get("/health")
async def health():
    try:
        p = await get_pg()
        async with p.acquire() as c: await c.fetchval("SELECT 1")
        pg_status = "connected"
    except: pg_status = "disconnected"
    return {"status":"ok","service":"hospital-service","postgresql":pg_status}

def _haversine(lat1, lng1, lat2, lng2):
    R = 6371
    dlat = math.radians(lat2 - lat1); dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat/2)**2 + math.cos(math.radians(lat1))*math.cos(math.radians(lat2))*math.sin(dlng/2)**2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
