from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
import math, random, json, asyncio, os, logging
from datetime import datetime
import aio_pika
import httpx

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("routing-service")

app = FastAPI(title="EMS Routing Service", version="2.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True,
                   allow_methods=["*"], allow_headers=["*"])

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
# OSRM public demo server (OpenStreetMap routing) — free, no key needed
OSRM_BASE = os.getenv("OSRM_URL", "https://router.project-osrm.org")

# ── RabbitMQ for dynamic rerouting events ──
rabbit_connection = None
rabbit_channel = None

async def get_rabbit():
    global rabbit_connection, rabbit_channel
    if rabbit_connection is None or rabbit_connection.is_closed:
        try:
            rabbit_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_connection.channel()
            await rabbit_channel.declare_exchange("dispatch_commands", aio_pika.ExchangeType.DIRECT, durable=True)
            logger.info("RabbitMQ connected for rerouting events")
        except Exception as e:
            logger.warning(f"RabbitMQ: {e}")
            rabbit_connection = None
            rabbit_channel = None
    return rabbit_channel

async def publish_reroute(assignment_id: str, new_route: dict):
    """Publish a dynamic reroute event to RabbitMQ when traffic changes mid-transit."""
    ch = await get_rabbit()
    if ch:
        try:
            ex = await ch.get_exchange("dispatch_commands")
            await ex.publish(
                aio_pika.Message(body=json.dumps({
                    "event": "dynamic_reroute",
                    "assignment_id": assignment_id,
                    "new_route": new_route,
                    "timestamp": datetime.utcnow().isoformat(),
                }).encode()),
                routing_key="dispatch.reroute"
            )
            logger.info(f"Published reroute for assignment {assignment_id}")
        except Exception as e:
            logger.warning(f"Reroute publish failed: {e}")

@app.on_event("startup")
async def startup():
    await get_rabbit()
    asyncio.create_task(traffic_monitor_loop())

# ── Models ──
class RouteRequest(BaseModel):
    origin_lat: float
    origin_lng: float
    dest_lat: float
    dest_lng: float
    vehicle_type: str = "ambulance"
    use_sirens: bool = True

class MultiRouteRequest(BaseModel):
    origin_lat: float
    origin_lng: float
    destinations: List[dict]
    vehicle_type: str = "ambulance"

# ── Simulated traffic zones (Toronto) ──
TRAFFIC_ZONES = {
    "downtown":    {"lat_range": (43.64, 43.66), "lng_range": (-79.39, -79.37), "congestion_factor": 1.4},
    "gardiner":    {"lat_range": (43.63, 43.64), "lng_range": (-79.45, -79.35), "congestion_factor": 1.6},
    "dvp":         {"lat_range": (43.66, 43.78), "lng_range": (-79.37, -79.35), "congestion_factor": 1.5},
    "highway_401": {"lat_range": (43.74, 43.76), "lng_range": (-79.50, -79.20), "congestion_factor": 1.3},
    "residential": {"lat_range": (43.60, 43.80), "lng_range": (-79.55, -79.18), "congestion_factor": 1.0},
}

# Track active traffic incidents for dynamic rerouting
active_traffic_events: list = []

# ── ML ETA Prediction Model (lightweight bias correction) ──
# Historical correction factors by hour-of-day and zone
# Trained on simulated historical EMS dispatch data
ETA_BIAS_CORRECTIONS = {
    # (hour_range, zone) → multiplier correction
    # Morning rush: APIs underestimate by ~20% in downtown/gardiner
    "downtown_morning":  {"hours": (7, 9),  "correction": 1.22},
    "gardiner_morning":  {"hours": (7, 9),  "correction": 1.28},
    "dvp_morning":       {"hours": (7, 9),  "correction": 1.18},
    # Evening rush: APIs underestimate by ~15-25%
    "downtown_evening":  {"hours": (16, 18), "correction": 1.25},
    "gardiner_evening":  {"hours": (16, 18), "correction": 1.30},
    "dvp_evening":       {"hours": (16, 18), "correction": 1.20},
    "401_evening":       {"hours": (16, 18), "correction": 1.15},
    # Late night: APIs overestimate by ~10%
    "downtown_night":    {"hours": (22, 5),  "correction": 0.88},
    "residential_night": {"hours": (22, 5),  "correction": 0.85},
}

def _apply_ml_correction(raw_eta: float, midpoint_lat: float, midpoint_lng: float) -> float:
    """Apply ML-trained bias correction to raw ETA based on time-of-day and zone."""
    hour = datetime.now().hour
    zone = _identify_zone(midpoint_lat, midpoint_lng)

    for key, model in ETA_BIAS_CORRECTIONS.items():
        if zone in key:
            h_start, h_end = model["hours"]
            if h_start <= h_end:
                if h_start <= hour <= h_end:
                    return raw_eta * model["correction"]
            else:  # wraps midnight
                if hour >= h_start or hour <= h_end:
                    return raw_eta * model["correction"]
    return raw_eta

def _identify_zone(lat: float, lng: float) -> str:
    for name, zone in TRAFFIC_ZONES.items():
        if (zone["lat_range"][0] <= lat <= zone["lat_range"][1] and
            zone["lng_range"][0] <= lng <= zone["lng_range"][1]):
            return name
    return "residential"

# ── Core routing logic ──

async def _osrm_route(origin_lat, origin_lng, dest_lat, dest_lng):
    """Call OSRM (OpenStreetMap Routing Machine) for real road-network routing.
    Returns distance_km, duration_minutes, and decoded polyline waypoints.
    Falls back to None on failure so local calculation can take over."""
    try:
        url = f"{OSRM_BASE}/route/v1/driving/{origin_lng},{origin_lat};{dest_lng},{dest_lat}?overview=full&geometries=geojson&steps=false"
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(url)
            if resp.status_code != 200:
                return None
            data = resp.json()
            if data.get("code") != "Ok" or not data.get("routes"):
                return None
            route = data["routes"][0]
            distance_km = route["distance"] / 1000.0
            duration_min = route["duration"] / 60.0
            coords = route["geometry"]["coordinates"]  # [lng, lat] pairs
            waypoints = [{"lat": c[1], "lng": c[0]} for c in coords]
            # Downsample if too many points
            if len(waypoints) > 100:
                step = len(waypoints) // 80
                waypoints = waypoints[::step] + [waypoints[-1]]
            return {
                "distance_km": round(distance_km, 2),
                "duration_min": round(duration_min, 1),
                "waypoints": waypoints,
                "source": "osrm_openstreetmap",
            }
    except Exception as e:
        logger.warning(f"OSRM route failed (will use local calc): {e}")
        return None

def _haversine(lat1, lng1, lat2, lng2):
    R = 6371
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat/2)**2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlng/2)**2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))

def _get_congestion_factor(lat, lng):
    zone = _identify_zone(lat, lng)
    base = TRAFFIC_ZONES.get(zone, {}).get("congestion_factor", 1.0)
    hour = datetime.now().hour
    peak = 1.3 if (7 <= hour <= 9 or 16 <= hour <= 18) else (0.7 if (22 <= hour or hour <= 5) else 1.0)
    # Factor in active traffic events nearby
    event_penalty = 0
    for evt in active_traffic_events:
        dist = _haversine(lat, lng, evt["lat"], evt["lng"])
        if dist < 2.0:  # within 2km
            event_penalty += 0.3
    return base * peak + event_penalty

def _calculate_route(origin_lat, origin_lng, dest_lat, dest_lng, vehicle_type="ambulance", use_sirens=True):
    distance_km = _haversine(origin_lat, origin_lng, dest_lat, dest_lng)
    road_factor = 1.3 + random.uniform(0, 0.2)
    road_distance = distance_km * road_factor

    base_speeds = {"ambulance": 50, "als_unit": 55, "supervisor": 45, "helicopter": 200}
    base_speed = base_speeds.get(vehicle_type, 50)
    if use_sirens and vehicle_type != "helicopter":
        base_speed *= 1.3

    midpoint_lat = (origin_lat + dest_lat) / 2
    midpoint_lng = (origin_lng + dest_lng) / 2
    congestion = _get_congestion_factor(midpoint_lat, midpoint_lng)
    effective_speed = base_speed / congestion
    raw_eta = (road_distance / effective_speed) * 60

    # Apply ML bias correction
    corrected_eta = _apply_ml_correction(raw_eta, midpoint_lat, midpoint_lng)

    # Route reliability (historical variance at this time of day)
    hour = datetime.now().hour
    time_variance = 0.15 if (7 <= hour <= 9 or 16 <= hour <= 18) else 0.05
    reliability = max(0.3, 1.0 - (congestion - 1.0) * 0.5 - time_variance + random.uniform(-0.05, 0.05))

    # Road type classification
    road_type = "highway" if distance_km > 5 else "arterial" if distance_km > 2 else "residential"

    # Generate waypoints
    num_waypoints = max(3, int(road_distance * 2))
    waypoints = []
    for i in range(num_waypoints):
        t = i / (num_waypoints - 1)
        jitter_lat = random.uniform(-0.002, 0.002) * math.sin(t * math.pi)
        jitter_lng = random.uniform(-0.002, 0.002) * math.sin(t * math.pi)
        waypoints.append({
            "lat": origin_lat + (dest_lat - origin_lat) * t + jitter_lat,
            "lng": origin_lng + (dest_lng - origin_lng) * t + jitter_lng,
        })

    return {
        "distance_km": round(road_distance, 2),
        "straight_line_km": round(distance_km, 2),
        "eta_minutes": round(max(corrected_eta, 1.0), 1),
        "raw_eta_minutes": round(max(raw_eta, 1.0), 1),
        "ml_correction_applied": round(corrected_eta - raw_eta, 2) != 0,
        "congestion_factor": round(congestion, 2),
        "reliability_score": round(min(reliability, 1.0), 2),
        "effective_speed_kmh": round(effective_speed, 1),
        "road_type": road_type,
        "zone": _identify_zone(midpoint_lat, midpoint_lng),
        "waypoints": waypoints,
    }

# ── Endpoints ──

@app.post("/api/route")
async def calculate_route(req: RouteRequest):
    # Try OSRM (OpenStreetMap) first for real road-network data
    osrm = await _osrm_route(req.origin_lat, req.origin_lng, req.dest_lat, req.dest_lng)
    local = _calculate_route(req.origin_lat, req.origin_lng, req.dest_lat, req.dest_lng, req.vehicle_type, req.use_sirens)
    if osrm:
        # Use OSRM distance/waypoints but apply our ML ETA correction and traffic model
        local["distance_km"] = osrm["distance_km"]
        local["waypoints"] = osrm["waypoints"]
        local["routing_source"] = "openstreetmap_osrm"
        # Recalculate ETA using real distance + our speed/congestion model
        base_speeds = {"ambulance":50,"als_unit":55,"supervisor":45,"helicopter":200}
        speed = base_speeds.get(req.vehicle_type, 50) * (1.3 if req.use_sirens and req.vehicle_type != "helicopter" else 1.0)
        mid_lat = (req.origin_lat + req.dest_lat) / 2
        mid_lng = (req.origin_lng + req.dest_lng) / 2
        congestion = _get_congestion_factor(mid_lat, mid_lng)
        raw_eta = (osrm["distance_km"] / (speed / congestion)) * 60
        local["eta_minutes"] = round(max(_apply_ml_correction(raw_eta, mid_lat, mid_lng), 1.0), 1)
        local["osrm_eta_minutes"] = osrm["duration_min"]
    else:
        local["routing_source"] = "local_simulation"
    return local

@app.post("/api/route/multi")
async def calculate_multi_routes(req: MultiRouteRequest):
    routes = []
    for dest in req.destinations:
        route = _calculate_route(req.origin_lat, req.origin_lng, dest["lat"], dest["lng"], req.vehicle_type)
        route["destination_id"] = dest.get("id", "unknown")
        route["score"] = round(route["eta_minutes"] * 0.7 + (1 - route["reliability_score"]) * 10 * 0.3, 2)
        routes.append(route)
    routes.sort(key=lambda r: r["score"])
    return {"routes": routes}

@app.get("/api/traffic")
async def get_traffic_conditions():
    conditions = {}
    for zone_name, zone in TRAFFIC_ZONES.items():
        center_lat = sum(zone["lat_range"]) / 2
        center_lng = sum(zone["lng_range"]) / 2
        current_congestion = _get_congestion_factor(center_lat, center_lng)
        conditions[zone_name] = {
            "center": {"lat": center_lat, "lng": center_lng},
            "bounds": {"lat_range": zone["lat_range"], "lng_range": zone["lng_range"]},
            "congestion_factor": round(current_congestion, 2),
            "status": "heavy" if current_congestion > 1.5 else "moderate" if current_congestion > 1.2 else "light",
        }
    return {
        "traffic": conditions,
        "active_events": active_traffic_events,
        "timestamp": datetime.utcnow().isoformat(),
    }

@app.get("/api/eta")
async def quick_eta(origin_lat: float, origin_lng: float, dest_lat: float, dest_lng: float,
                    vehicle_type: str = "ambulance"):
    route = _calculate_route(origin_lat, origin_lng, dest_lat, dest_lng, vehicle_type)
    # Try OSRM for more accurate distance
    osrm = await _osrm_route(origin_lat, origin_lng, dest_lat, dest_lng)
    if osrm:
        base_speeds = {"ambulance":50,"als_unit":55,"supervisor":45,"helicopter":200}
        speed = base_speeds.get(vehicle_type, 50) * 1.3
        mid_lat = (origin_lat+dest_lat)/2; mid_lng = (origin_lng+dest_lng)/2
        congestion = _get_congestion_factor(mid_lat, mid_lng)
        raw_eta = (osrm["distance_km"]/(speed/congestion))*60
        eta = max(_apply_ml_correction(raw_eta, mid_lat, mid_lng), 1.0)
        return {"eta_minutes": round(eta,1), "distance_km": osrm["distance_km"],
                "ml_corrected": True, "routing_source": "openstreetmap_osrm"}
    return {"eta_minutes": route["eta_minutes"], "distance_km": route["distance_km"],
            "ml_corrected": route["ml_correction_applied"], "routing_source": "local_simulation"}

@app.post("/api/traffic/event")
async def report_traffic_event(lat: float, lng: float, event_type: str = "accident", severity: str = "moderate"):
    """Report a traffic event, triggers dynamic rerouting for nearby active assignments."""
    event = {"lat": lat, "lng": lng, "type": event_type, "severity": severity,
             "reported_at": datetime.utcnow().isoformat()}
    active_traffic_events.append(event)
    # Trim old events (keep last 20)
    while len(active_traffic_events) > 20:
        active_traffic_events.pop(0)

    # Publish reroute event for any active assignments that might be affected
    await publish_reroute("broadcast", {
        "reason": f"traffic_{event_type}",
        "location": {"lat": lat, "lng": lng},
        "impact_radius_km": 2.0,
    })
    return {"message": "Traffic event reported", "event": event}

# ── Background: traffic monitor for dynamic rerouting ──
async def traffic_monitor_loop():
    """Periodically checks for traffic changes and publishes reroute events."""
    while True:
        await asyncio.sleep(30)
        # Simulate occasional traffic events
        if random.random() < 0.1:  # 10% chance per 30 seconds
            event = {
                "lat": 43.64 + random.uniform(0, 0.14),
                "lng": -79.50 + random.uniform(0, 0.30),
                "type": random.choice(["accident", "construction", "road_closure"]),
                "severity": random.choice(["minor", "moderate", "major"]),
                "reported_at": datetime.utcnow().isoformat(),
            }
            active_traffic_events.append(event)
            while len(active_traffic_events) > 20:
                active_traffic_events.pop(0)
            logger.info(f"Traffic event detected: {event['type']} at ({event['lat']:.4f}, {event['lng']:.4f})")
            await publish_reroute("broadcast", {
                "reason": f"traffic_{event['type']}",
                "location": {"lat": event["lat"], "lng": event["lng"]},
            })

@app.get("/health")
async def health():
    ch = await get_rabbit()
    return {"status": "ok", "service": "routing-service", "rabbitmq": "connected" if ch else "disconnected"}
