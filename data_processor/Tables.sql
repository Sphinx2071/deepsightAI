DROP TABLE IF EXISTS weather_readings CASCADE;
DROP TABLE IF EXISTS wave_readings CASCADE;
DROP TABLE IF EXISTS cyclone_fix CASCADE;
DROP TABLE IF EXISTS source_hashes CASCADE;
DROP TABLE IF EXISTS locations CASCADE;
DROP TABLE IF EXISTS sources CASCADE;
DROP TABLE IF EXISTS llm_responses CASCADE;
DROP TABLE IF EXISTS request_tracker CASCADE;

CREATE TABLE IF NOT EXISTS sources (
    source_id SERIAL PRIMARY KEY,
    url VARCHAR(512) UNIQUE NOT NULL,
    first_seen_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS locations (
    location_id SERIAL PRIMARY KEY,
    grid VARCHAR(50) UNIQUE NOT NULL  
);

CREATE TABLE IF NOT EXISTS source_hashes (
    hash_id SERIAL PRIMARY KEY,
    source_id INT REFERENCES sources(source_id) ON DELETE CASCADE,
    location_id INT REFERENCES locations(location_id) ON DELETE CASCADE,
    current_hash VARCHAR(256) NOT NULL,
    last_updated TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(source_id, location_id)
);

CREATE TABLE IF NOT EXISTS cyclone_fix (
    report_id SERIAL PRIMARY KEY,
    source_id INT REFERENCES sources(source_id) ON DELETE CASCADE,
    location_id INT REFERENCES locations(location_id) ON DELETE CASCADE,
    system_name VARCHAR(255),
    fix_time VARCHAR(50),
    dvorak_t_number TEXT,
    imagery_source TEXT,
    air_pressure_mb INT, 
    raw_json_data JSONB
);

CREATE TABLE IF NOT EXISTS weather_readings (
    reading_id SERIAL PRIMARY KEY,
    hash_id INT REFERENCES source_hashes(hash_id) ON DELETE CASCADE,
    source_id INT REFERENCES sources(source_id) ON DELETE CASCADE,
    location_id INT REFERENCES locations(location_id) ON DELETE CASCADE,
    fc_times TIMESTAMP,
    temperature_2m DECIMAL(5,2),
    apparent_temperature DECIMAL(5,2),
    precipitation_probability DECIMAL(5,2),
    precipitation DECIMAL(5,2),
    pressure_msl DECIMAL(7,2),
    surface_pressure DECIMAL(7,2),
    visibility DECIMAL(10,2),
    wind_speed_10m DECIMAL(6,2),
    wind_speed_80m DECIMAL(6,2),
    wind_speed_120m DECIMAL(6,2),
    wind_speed_180m DECIMAL(6,2),
    wind_direction_10m DECIMAL(5,2),
    wind_direction_80m DECIMAL(5,2),
    wind_direction_120m DECIMAL(5,2),
    wind_direction_180m DECIMAL(5,2),
    wind_gusts_10m DECIMAL(6,2),

    -- Raw backup
    raw_json_data JSONB
);

CREATE TABLE IF NOT EXISTS wave_readings (
    reading_id SERIAL PRIMARY KEY,
    hash_id INT REFERENCES source_hashes(hash_id) ON DELETE CASCADE,
    source_id INT REFERENCES sources(source_id) ON DELETE CASCADE,
    location_id INT REFERENCES locations(location_id) ON DELETE CASCADE,
    reading_time TIMESTAMP,
    wave_height DECIMAL(6,2),
    wave_direction DECIMAL(6,2),
    wave_period DECIMAL(6,2),
    wind_wave_peak_period DECIMAL(6,2),
    wind_wave_height DECIMAL(6,2),
    wind_wave_direction DECIMAL(6,2),
    wind_wave_period DECIMAL(6,2),
    swell_wave_height DECIMAL(6,2),
    swell_wave_direction DECIMAL(6,2),
    swell_wave_period DECIMAL(6,2),
    swell_wave_peak_period DECIMAL(6,2),
    secondary_swell_wave_height DECIMAL(6,2),
    secondary_swell_wave_period DECIMAL(6,2),
    secondary_swell_wave_direction DECIMAL(6,2),
    tertiary_swell_wave_height DECIMAL(6,2),
    tertiary_swell_wave_period DECIMAL(6,2),
    tertiary_swell_wave_direction DECIMAL(6,2),
    sea_surface_temperature DECIMAL(6,2),
    ocean_current_velocity DECIMAL(6,2),
    ocean_current_direction DECIMAL(6,2),
    sea_level_height_msl DECIMAL(6,2),
    raw_json_data JSONB,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS llm_responses(
    id SERIAL PRIMARY KEY,
    mgrs_filter VARCHAR(50),
    user_prompt TEXT,
    llm_answer TEXT,
    request_id TEXT,
    received_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS request_tracker (
    request_id UUID PRIMARY KEY,                        -- unique ID for each user request, shared across all handlers
    grid VARCHAR(50) REFERENCES locations(grid) ON DELETE CASCADE,                               
    user_prompt TEXT,                                     
    source_type VARCHAR(50),                              
    status VARCHAR(50) DEFAULT 'pending',                 
    created_at TIMESTAMPTZ DEFAULT NOW(),                 
    updated_at TIMESTAMPTZ DEFAULT NOW(),                 
    completed_at TIMESTAMPTZ                              
);