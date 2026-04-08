# EMS Dispatcher System — Group 24 (COE892 W2026)

## Prerequisites

- **Docker** (v20.10+) and **Docker Compose** (v2.0+)
- At least 4 GB of available RAM
- Ports 8080, 8001–8004, 5672, 15672, 6379 must be free

## Quick Start (Setup Tutorial)

### Step 1: Extract the Project

```bash
# From ZIP submission:
unzip 
cd ems-dispatcher
```

### Step 2: Build and Start All Services

```bash
docker compose up --build
```

Wait for all services to be healthy. You should see output similar to:
```
ems-rabbitmq             | Server startup complete
ems-redis                | Ready to accept connections
ems-dispatch-engine      | Uvicorn running on http://0.0.0.0:8001
ems-routing-service      | Uvicorn running on http://0.0.0.0:8002
ems-hospital-service     | Uvicorn running on http://0.0.0.0:8003
ems-communication-platform | Uvicorn running on http://0.0.0.0:8004
ems-nginx                | start worker processes
```

### Step 3: Open the Dispatcher Dashboard, Hospital Portal, EMS Mobile Interface

Open your browser and go to:

```
http://localhost:8080
http://localhost:8080/hospital-portal
http://localhost:8080/ems-mobile
```


### Step 4: Create Your First Incident

1. Click the **"+ New Incident"** button (top-left)
2. Fill in the form (caller name, severity, location, type)
3. Click **"Create & Dispatch"**
4. The system will automatically:
   - Create the incident
   - Select the nearest available vehicle (prioritizing ALS units for critical cases)
   - Calculate ETA using the routing service
   - Query the hospital service for the best receiving hospital
   - Publish events to RabbitMQ
   - Cache vehicle location updates in Redis

### Step 5: Access RabbitMQ Management

Open http://localhost:15672 and log in with:
- **Username:** `guest`
- **Password:** `guest`

You can see the three exchanges:
- `emergency_events` (fanout) — broadcasts all incident events
- `dispatch_commands` (direct) — dispatch-specific commands
- `hospital_updates` (topic) — hospital status changes

---

## Stopping the System

```bash
# Stop all services
docker compose down

# Stop and remove all data (volumes)
docker compose down -v
```

---

