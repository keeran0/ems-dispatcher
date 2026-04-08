-- EMS Dispatcher System - PostgreSQL Schema
-- Tables: incidents, vehicles, hospitals, assignments, users, dispatch_zones

CREATE TABLE IF NOT EXISTS dispatch_zones (
    id VARCHAR(20) PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    lat_min DOUBLE PRECISION NOT NULL,
    lat_max DOUBLE PRECISION NOT NULL,
    lng_min DOUBLE PRECISION NOT NULL,
    lng_max DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS vehicles (
    id VARCHAR(20) PRIMARY KEY,
    call_sign VARCHAR(30) UNIQUE NOT NULL,
    vehicle_type VARCHAR(20) NOT NULL CHECK (vehicle_type IN ('ambulance','als_unit','supervisor','helicopter')),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'available' CHECK (status IN ('available','dispatched','on_scene','transporting','at_hospital')),
    crew_size INTEGER NOT NULL DEFAULT 2,
    current_incident VARCHAR(20),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS incidents (
    id VARCHAR(20) PRIMARY KEY,
    caller_name VARCHAR(100) NOT NULL,
    phone VARCHAR(30),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    severity VARCHAR(20) NOT NULL CHECK (severity IN ('critical','serious','moderate','minor')),
    incident_type VARCHAR(20) NOT NULL DEFAULT 'medical' CHECK (incident_type IN ('medical','trauma','cardiac','respiratory','other')),
    description TEXT,
    status VARCHAR(20) NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','dispatched','on_scene','transporting','at_hospital','resolved','escalated')),
    assigned_vehicle VARCHAR(20) REFERENCES vehicles(id) ON DELETE SET NULL,
    assigned_hospital VARCHAR(20),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    dispatched_at TIMESTAMP WITH TIME ZONE,
    resolved_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE IF NOT EXISTS assignments (
    id VARCHAR(20) PRIMARY KEY,
    incident_id VARCHAR(20) NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    vehicle_id VARCHAR(20) NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    vehicle_call_sign VARCHAR(30),
    hospital_data JSONB,
    eta_minutes DOUBLE PRECISION,
    status VARCHAR(20) NOT NULL DEFAULT 'dispatched',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users (
    id VARCHAR(20) PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    role VARCHAR(20) NOT NULL CHECK (role IN ('dispatcher','ems_unit','hospital_admin','admin')),
    full_name VARCHAR(100),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Seed dispatch zones
INSERT INTO dispatch_zones (id, name, lat_min, lat_max, lng_min, lng_max) VALUES
    ('zone-1', 'Downtown Core', 43.64, 43.66, -79.39, -79.37),
    ('zone-2', 'North York',    43.75, 43.78, -79.42, -79.38),
    ('zone-3', 'Scarborough',   43.77, 43.80, -79.25, -79.18),
    ('zone-4', 'Etobicoke',     43.62, 43.66, -79.55, -79.50),
    ('zone-5', 'Midtown',       43.68, 43.72, -79.40, -79.37)
ON CONFLICT DO NOTHING;

-- Seed vehicles (30 EMS vehicles across 5 dispatch zones)
INSERT INTO vehicles (id, call_sign, vehicle_type, latitude, longitude, status, crew_size) VALUES
    -- Downtown Core
    ('v-med01', 'MEDIC-01', 'ambulance',  43.6532, -79.3832, 'available', 2),
    ('v-med02', 'MEDIC-02', 'ambulance',  43.6612, -79.3952, 'available', 2),
    ('v-med03', 'MEDIC-03', 'ambulance',  43.6445, -79.3725, 'available', 2),
    ('v-als01', 'ALS-01',   'als_unit',   43.6550, -79.3800, 'available', 3),
    ('v-sup01', 'SUP-01',   'supervisor', 43.6500, -79.3850, 'available', 1),
    ('v-med04', 'MEDIC-04', 'ambulance',  43.6480, -79.3900, 'available', 2),
    -- North York
    ('v-med05', 'MEDIC-05', 'ambulance',  43.7615, -79.4111, 'available', 2),
    ('v-med06', 'MEDIC-06', 'ambulance',  43.7680, -79.3988, 'available', 2),
    ('v-als02', 'ALS-02',   'als_unit',   43.7700, -79.4050, 'available', 3),
    ('v-med07', 'MEDIC-07', 'ambulance',  43.7550, -79.4200, 'available', 2),
    ('v-med08', 'MEDIC-08', 'ambulance',  43.7620, -79.3900, 'available', 2),
    ('v-sup02', 'SUP-02',   'supervisor', 43.7650, -79.4000, 'available', 1),
    -- Scarborough
    ('v-med09', 'MEDIC-09', 'ambulance',  43.7755, -79.2288, 'available', 2),
    ('v-med10', 'MEDIC-10', 'ambulance',  43.7800, -79.2100, 'available', 2),
    ('v-als03', 'ALS-03',   'als_unit',   43.7730, -79.2400, 'available', 3),
    ('v-med11', 'MEDIC-11', 'ambulance',  43.7780, -79.1950, 'available', 2),
    ('v-med12', 'MEDIC-12', 'ambulance',  43.7850, -79.2300, 'available', 2),
    ('v-sup03', 'SUP-03',   'supervisor', 43.7770, -79.2200, 'available', 1),
    -- Etobicoke
    ('v-med13', 'MEDIC-13', 'ambulance',  43.6333, -79.5222, 'available', 2),
    ('v-med14', 'MEDIC-14', 'ambulance',  43.6400, -79.5100, 'available', 2),
    ('v-als04', 'ALS-04',   'als_unit',   43.6350, -79.5300, 'available', 3),
    ('v-med15', 'MEDIC-15', 'ambulance',  43.6450, -79.5400, 'available', 2),
    ('v-med16', 'MEDIC-16', 'ambulance',  43.6280, -79.5150, 'available', 2),
    ('v-sup04', 'SUP-04',   'supervisor', 43.6380, -79.5250, 'available', 1),
    -- Midtown
    ('v-med17', 'MEDIC-17', 'ambulance',  43.6888, -79.3945, 'available', 2),
    ('v-med18', 'MEDIC-18', 'ambulance',  43.6700, -79.3870, 'available', 2),
    ('v-als05', 'ALS-05',   'als_unit',   43.6950, -79.3900, 'available', 3),
    ('v-med19', 'MEDIC-19', 'ambulance',  43.7100, -79.3950, 'available', 2),
    ('v-hel01', 'HELI-01',  'helicopter', 43.6280, -79.3960, 'available', 4),
    ('v-med20', 'MEDIC-20', 'ambulance',  43.6800, -79.3800, 'available', 2)
ON CONFLICT DO NOTHING;

-- Seed a default admin user
INSERT INTO users (id, username, role, full_name) VALUES
    ('u-admin1', 'dispatcher1', 'dispatcher', 'Dispatch Operator')
ON CONFLICT DO NOTHING;
