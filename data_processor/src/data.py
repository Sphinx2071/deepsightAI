import psycopg2
import os
import json
from dotenv import load_dotenv
from datetime import datetime, timezone
from decimal import Decimal
import pika
import pandas as pd
import time
import logging, signal, sys, threading

logging.basicConfig(
    level=logging.INFO,
    format='%(name)s - %(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
    ]
)
from rmq_client import Rmq_Publisher, Rmq_Receiver

logger = logging.getLogger("Data_Processor")

db_connection_lock = threading.Lock()
pending_request_lock = threading.Lock()
# ------------------------------------------------- DB Connection ------------------------------------------------------------ #
def get_db_connection():
    # Establishes and returns a database connection using .env variables.
    load_dotenv()

    return psycopg2.connect(
        dbname=os.getenv("DB_NAME"), user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"), host=os.getenv("DB_HOST"), port=os.getenv("DB_PORT")
    )

# ------------------------------------------------- RMQ Publisher ------------------------------------------------------------ #
# this object will be callable within the rest of your script.
# You call publisher.publish(<routing_key>, dict[str, any])
publisher = None

# Retry connection to RabbitMQ
max_retries = 10
retry_delay = 3
for attempt in range(max_retries):
    try:
        exchange_name = "events"
        rmq_host = os.getenv('RMQ_HOST', 'rmq_broker')
        logger.info(f"Attempt {attempt + 1}/{max_retries}: Connecting to RabbitMQ at {rmq_host}...")
        publisher = Rmq_Publisher(rmq_host, exchange_name)
        logger.info("Connected to RabbitMQ successfully!")
        break
    except Exception as e:
        if attempt < max_retries - 1:
            logger.warning(f"Connection failed: {e}. Retrying in {retry_delay}s...")
            time.sleep(retry_delay)
        else:
            logger.error("Max retries reached. Could not connect to RabbitMQ.")
            raise
    finally:
        if not publisher:
            raise RuntimeError("Failed to initialize RabbitMQ publisher")

# ------------------------------------------------- DB CRUD Helper Methods ------------------------------------------ #
def insert_data_source(url):
    """Insert a new source or update existing one"""
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        source_id = None
        try: 
            cur.execute('''
                INSERT INTO sources (url)
                VALUES (%s)
                ON CONFLICT (url) DO UPDATE SET URL = EXCLUDED.URL
                RETURNING source_id;
                ''', (url,))
            source_id = cur.fetchone()[0]
            conn.commit()
        except Exception as e:
            logger.warning(f'Database failed to insert {url}. \n{e}')
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
    return source_id

def insert_location(grid):
    """Insert a new location or update an existing one"""
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        location_id = None
        try: 
            cur.execute('''
                INSERT INTO locations (grid)
                VALUES (%s)
                ON CONFLICT (grid) DO UPDATE SET grid = EXCLUDED.grid
                RETURNING location_id;
                ''', (grid,))
            location_id = cur.fetchone()[0]
            conn.commit()
        except Exception as e:
            logger.warning(f'Database failed to insert {grid}. \n{e}')
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
    return location_id

def insert_or_updated_hash(source_id, location_id, new_hash):
    """Insert or update hash for a source+location combination"""
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        hash_id = None
        try: 
            cur.execute('''
                INSERT INTO source_hashes (source_id, location_id, current_hash, last_updated)
                VALUES (%s, %s, %s, NOW())
                ON CONFLICT (source_id, location_id) DO UPDATE SET current_hash = EXCLUDED.current_hash, last_updated = NOW()
                RETURNING hash_id;
                ''', (source_id, location_id, new_hash))
            hash_id = cur.fetchone()[0]
            conn.commit()
        except Exception as e:
            logger.warning(f'Database failed to insert {new_hash}. \n{e}')
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
    return hash_id

def get_hash_by_url_grid(source_id, location_id):
    """Retrieve existing hash for a source+grid"""
    conn = get_db_connection()
    cur = conn.cursor()
    result = None
    cur.execute('''
        SELECT hash_id, current_hash, last_updated
        FROM source_hashes
        where source_id = %s AND location_id = %s;
        ''', (source_id, location_id))
    result = cur.fetchone()
    cur.close()
    conn.close()
    return result 
    
def insert_cyclone_data(hash_id, new_data, grid):
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        try:
            if new_data:
                print("Inserting cyclone data...")
                cur.execute("""
                    INSERT INTO cyclone_fix
                    (hash_id, system_name, fix_time, grid, dvorak_t_number, imagery_source, raw_json_data)
                    VALUES (%s, %s, %s, %s, %s, %s, %s); """,
                    (
                        hash_id, new_data.get('system'), new_data.get('fix_time'), grid,
                        new_data.get('dvorak'), new_data.get('source'), json.dumps(new_data, default=str)
                    ))
                print(f"Cyclone data stored for system: {new_data.get('system')}")
            else:
                print("Cyclone data doesn't exist.")
        except Exception as e:
            logger.warning(f"Failed to insert cyclone data: {e}")
            conn.rollback()
        finally:
            cur.close()
            conn.close()

def insert_weather_data(source_id, location_id, hash_id, message_data):
    """
    Insert weather readings from array data.
    Each array index represents one hour of weather data.
    """
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        try:
            # Get all the arrays
            fc_times = message_data.get("fc_hour", [])
            temps = message_data.get("temperature_2m", [])
            apparent_temps = message_data.get("apparent_temperature", [])
            precip_prob = message_data.get("precipitation_probability", [])
            precip = message_data.get("precipitation", [])
            pressure_msl = message_data.get("pressure_msl", [])
            surface_pressure = message_data.get("surface_pressure", [])
            visibility = message_data.get("visibility", [])
            wind_speed_10m = message_data.get("wind_speed_10m", [])
            wind_speed_80m = message_data.get("wind_speed_80m", [])
            wind_speed_120m = message_data.get("wind_speed_120m", [])
            wind_speed_180m = message_data.get("wind_speed_180m", [])
            wind_dir_10m = message_data.get("wind_direction_10m", [])
            wind_dir_80m = message_data.get("wind_direction_80m", [])
            wind_dir_120m = message_data.get("wind_direction_120m", [])
            wind_dir_180m = message_data.get("wind_direction_180m", [])
            wind_gusts_10m = message_data.get("wind_gusts_10m", []) 

            # Determine number of records (use longest array)
            num_records = max(
                len(fc_times), len(temps), len(precip), 
                len(pressure_msl), len(wind_speed_10m)
            )

            if num_records == 0:
                logger.warning("No weather data arrays found in message")
                return

            logger.info(f"Inserting {num_records} weather readings")

            # Insert each hourly reading
            for i in range(num_records):
                cur.execute("""
                    INSERT INTO weather_readings (
                        source_id, location_id, hash_id, fc_times,
                        temperature_2m, apparent_temperature, precipitation_probability,
                        precipitation, pressure_msl, surface_pressure, visibility,
                        wind_speed_10m, wind_speed_80m, wind_speed_120m, wind_speed_180m,
                        wind_direction_10m, wind_direction_80m, wind_direction_120m, wind_direction_180m,
                        wind_gusts_10m
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING;
                """, (
                    source_id,
                    location_id,
                    hash_id,
                    fc_times[i] if i < len(fc_times) else None,
                    temps[i] if i < len(temps) else None,
                    apparent_temps[i] if i < len(apparent_temps) else None,
                    precip_prob[i] if i < len(precip_prob) else None,
                    precip[i] if i < len(precip) else None,
                    pressure_msl[i] if i < len(pressure_msl) else None,
                    surface_pressure[i] if i < len(surface_pressure) else None,
                    visibility[i] if i < len(visibility) else None,
                    wind_speed_10m[i] if i < len(wind_speed_10m) else None,
                    wind_speed_80m[i] if i < len(wind_speed_80m) else None,
                    wind_speed_120m[i] if i < len(wind_speed_120m) else None,
                    wind_speed_180m[i] if i < len(wind_speed_180m) else None,
                    wind_dir_10m[i] if i < len(wind_dir_10m) else None,
                    wind_dir_80m[i] if i < len(wind_dir_80m) else None,
                    wind_dir_120m[i] if i < len(wind_dir_120m) else None,
                    wind_dir_180m[i] if i < len(wind_dir_180m) else None,
                    wind_gusts_10m[i] if i < len(wind_gusts_10m) else None
                ))
            conn.commit()
            logger.info(f"Successfully inserted {num_records} weather readings")

        except Exception as e:
            logger.error(f"Failed to insert weather data: {e}")
            import traceback
            traceback.print_exc()
            raise
        finally:
            cur.close()
            conn.close()

def insert_wave_data(source_id, location_id, hash_id, message_data):
    """
    Insert wave readings into the database
    """
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        try:
            logger.info("Insert wave data")

            wave_height = get_value_safely("wave_height", message_data)
            wave_direction = get_value_safely("wave_direction", message_data)
            wave_period = get_value_safely("wave_period", message_data)
            wind_wave_peak_period = get_value_safely("wind_wave_peak_period", message_data)
            wind_wave_height = get_value_safely("wind_wave_height", message_data)
            wind_wave_direction = get_value_safely("wind_wave_direction", message_data)
            wind_wave_period = get_value_safely("wind_wave_period", message_data)
            swell_wave_height = get_value_safely("swell_wave_height", message_data)
            swell_wave_direction = get_value_safely("swell_wave_direction", message_data)
            swell_wave_period = get_value_safely("swell_wave_period", message_data)
            swell_wave_peak_period = get_value_safely("swell_wave_peak_period", message_data)
            secondary_swell_wave_height = get_value_safely("secondary_swell_wave_height", message_data)
            secondary_swell_wave_period = get_value_safely("secondary_swell_wave_period", message_data)
            secondary_swell_wave_direction = get_value_safely("secondary_swell_wave_direction", message_data)
            tertiary_swell_wave_height = get_value_safely("tertiary_swell_wave_height", message_data)
            tertiary_swell_wave_period = get_value_safely("tertiary_swell_wave_period", message_data)
            tertiary_swell_wave_direction = get_value_safely("tertiary_swell_wave_direction", message_data)
            sea_surface_temperature = get_value_safely("sea_surface_temperature", message_data)
            ocean_current_velocity = get_value_safely("ocean_current_velocity", message_data)
            ocean_current_direction = get_value_safely("ocean_current_direction", message_data)
            sea_level_height_msl = get_value_safely("sea_level_height_msl", message_data)
 
            if all(v is None for v in [
                wave_height, wave_direction, wave_period,
                wind_wave_height, swell_wave_height,
                sea_surface_temperature, ocean_current_velocity
            ]):
                logger.info(message_data)
                logger.warning("No valid wave data found in message — skipping insert.")
                return

            logger.info("Valid wave data found, proceeding with insert.")

            cur.execute("""
                INSERT INTO wave_readings (
                    source_id, hash_id, location_id, reading_time,
                    wave_height, wave_direction, wave_period,
                    wind_wave_peak_period, wind_wave_height, wind_wave_direction, wind_wave_period,
                    swell_wave_height, swell_wave_direction, swell_wave_period, swell_wave_peak_period,
                    secondary_swell_wave_height, secondary_swell_wave_period, secondary_swell_wave_direction,
                    tertiary_swell_wave_height, tertiary_swell_wave_period, tertiary_swell_wave_direction,
                    sea_surface_temperature, ocean_current_velocity, ocean_current_direction,
                    sea_level_height_msl, raw_json_data
                ) VALUES ( %s, %s, %s, NOW(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING;
            """, (
                source_id,
                hash_id,
                location_id,
                wave_height, wave_direction, wave_period,
                wind_wave_peak_period, wind_wave_height, wind_wave_direction, wind_wave_period,
                swell_wave_height, swell_wave_direction, swell_wave_period, swell_wave_peak_period,
                secondary_swell_wave_height, secondary_swell_wave_period, secondary_swell_wave_direction,
                tertiary_swell_wave_height, tertiary_swell_wave_period, tertiary_swell_wave_direction,
                sea_surface_temperature, ocean_current_velocity, ocean_current_direction,
                sea_level_height_msl, json.dumps(message_data)
            ))

            num_records = cur.rowcount
            logger.info(f"Succesfully inserted {num_records} wave readings")

        except Exception as e:
            logger.error(f"Failed to insert wave data: {e}")
            import traceback
            traceback.print_exc()
            raise
        finally:
            cur.close()
            conn.close()

def insert_llm_respose(grid, prompt, answer, request_id):
    """Insert a new llm response"""
    with db_connection_lock:
        conn = get_db_connection()
        cur = conn.cursor()
        response_id = str(request_id)
        try: 
            cur.execute("""
            INSERT INTO llm_responses (mgrs_filter, user_prompt, llm_answer, request_id)
            VALUES (%s, %s, %s, %s);
        """, (grid, prompt, answer, response_id))
            conn.commit()
        except Exception as e:
            logger.warning(f'Database failed to insert llm response {answer}. \n{e}')
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
 
def read_cyclone_data() -> list:
    conn = get_db_connection()
    cur = conn.cursor()
    cyclone_data = None
    try:
        # Cyclone data
        cur.execute("""
            SELECT s.url, cf.system_name, cf.fix_time, l.grid
            FROM cyclone_fix cf
            JOIN sources s ON cf.source_id = s.source_id
            JOIN locations l ON cf.location_id = l.location_id
            ORDER BY cf.created_at;
        """)
        cyclone_data = cur.fetchall()
        logger.info(f'Found {len(cyclone_data)} rows in Cyclone data')
    except Exception as e:
        print(f"Error can't read query {e}")
    finally:
        cur.close()
        conn.close()
    
    return cyclone_data

def read_weather_data() -> list:
    conn = get_db_connection()
    cur = conn.cursor()
    weather_data = None
    try:
        # Weather data
        cur.execute("""
            SELECT s.url, l.grid, wr.reading_time, 
                wr.temperature_2m, wr.pressure_msl, wr.wind_speed_10m
            FROM weather_readings wr
            JOIN sources s ON wr.source_id = s.source_id
            JOIN locations l ON wr.location_id = l.location_id
            ORDER BY wr.reading_time DESC;
        """)
        weather_data = cur.fetchall()
        logger.info(f'Found {len(weather_data)} rows in Weather data')
        
    except Exception as e:
        print(f"Error can't read weather data query {e}")
    finally:
        cur.close()
        conn.close()
    return weather_data

def read_wave_data() -> list:
    conn = get_db_connection()
    cur = conn.cursor()
    wave_data = None
    try:
        cur.execute("""
            SELECT s.url, l.grid, wr.reading_time,
                wr.wave_height, wr.wave_direction, wr.wave_period,
                wr.wind_wave_height, wr.swell_wave_height, wr.sea_surface_temperature,
                wr.ocean_current_velocity, wr.ocean_current_direction
            FROM wave_readings wr
            JOIN sources s ON wr.source_id = s.source_id
            JOIN locations l ON wr.location_id = l.location_id
            ORDER BY wr.reading_time DESC;
        """)
        wave_data = cur.fetchall()
        logger.info(f'Found {len(wave_data)} rows in Wave data')
    except Exception as e:
        print("Error can't read wave data query {e}")
    finally:
        cur.close()
        conn.close()
    
    return wave_data

def read_piracy_data() -> list:
    #TODO implement piracy data sql
    pass

def check_for_scraped_data(location_id):
    conn = get_db_connection()
    cur = conn.cursor()
    reading_count = None
    try:
        cur.execute("""
            SELECT COUNT(*) FROM weather_readings WHERE location_id = %s
        """, (location_id,))
        weather_count = cur.fetchone()[0]
        cur.execute("""
            SELECT COUNT(*) FROM wave_readings WHERE location_id = %s
        """, (location_id,))
        wave_count = cur.fetchone()[0]
        logger.info(f'Weather count: {weather_count}')
        logger.info(f'Wave Count: {wave_count}')

        reading_count = weather_count + wave_count
    except Exception as e:
        print(f"Error reading scraped data {e}")
    finally:
        cur.close()
        conn.close()
    return reading_count

def get_location_id(grid):
    conn = get_db_connection()
    cur = conn.cursor()
    location_id = None
    try:
        cur.execute("SELECT location_id FROM locations WHERE grid = %s", (grid,))
        result = cur.fetchone()
        if result is not None:
            location_id = result[0]
    except Exception as e:
        logger.warning(f"Error reading locations \n {e}")
    finally:
        cur.close()
        conn.close()

    return location_id

def get_source_id(url):
    conn = get_db_connection()
    cur = conn.cursor()
    source_id = None

    try:
        cur.execute("SELECT source_id FROM sources WHERE url = %s", (url,))
        result = cur.fetchone()
        if result is not None:
            source_id = result[0]
    except Exception as e:
        logger.warning(f"Error reading sources \n {e}")
    finally:
        cur.close()
        conn.close()

    return source_id

def get_weather_data(location_id):
    conn = get_db_connection()
    cur = conn.cursor()
    results = None
    columns = None
    try:
        cur.execute("""
        SELECT s.url, wr.temperature_2m, wr.apparent_temperature, wr.precipitation_probability, wr.precipitation, wr.pressure_msl, wr.surface_pressure,
        wr.visibility, wr.wind_speed_10m, wr.wind_speed_80m, wr.wind_speed_120m, wr.wind_speed_180m, wr.wind_direction_10m, wr.wind_direction_80m, 
        wr.wind_direction_120m, wr.wind_direction_180m, wr.wind_gusts_10m, wr.fc_times
        FROM weather_readings wr
        JOIN locations l ON wr.location_id = l.location_id
        JOIN sources s ON wr.source_id = s.source_id
        WHERE wr.location_id = %s;
        """,(location_id,))
        results = cur.fetchall()
        columns = [desc[0] for desc in cur.description]
    except Exception as e:
        logger.warning(f"Error reading weather data \n {e}")
    finally:
        cur.close()
        conn.close()

    return results, columns

def get_wave_data(location_id):
    conn = get_db_connection()
    cur = conn.cursor()
    results = None
    columns = None

    try:
        cur.execute("""
        SELECT s.url, wr.wave_height, wr.wave_direction, wr.wave_period,
        wr.wind_wave_peak_period, wr.wind_wave_height, wr.wind_wave_direction, wr.wind_wave_period,
        wr.swell_wave_height, wr.swell_wave_direction, wr.swell_wave_period, wr.swell_wave_peak_period,
        wr.secondary_swell_wave_height, wr.secondary_swell_wave_period, wr.secondary_swell_wave_direction,
        wr.tertiary_swell_wave_height, wr.tertiary_swell_wave_period, wr.tertiary_swell_wave_direction,
        wr.sea_surface_temperature, wr.ocean_current_velocity, wr.ocean_current_direction, wr.sea_level_height_msl
        FROM wave_readings wr
        JOIN locations l ON wr.location_id = l.location_id       
        JOIN sources s ON wr.source_id = s.source_id
            
        WHERE wr.location_id = %s;        
        """, (location_id,))
        results = cur.fetchall()
        columns = [desc[0] for desc in cur.description]
    except Exception as e:
        logger.warning(f"Error reading wave data \n {e}")
    finally:
        cur.close()
        conn.close()

    return results, columns

def get_value_safely(message_key, message_data):
    value = message_data.get(message_key)
    if type(value) is str:
    #handle "no data" string values
        if value.strip() == "No Data":
            return None
        try:
            return Decimal(str(value))
        except Exception:
            return None
    elif value is None:
            return None
    else:
        try:
            return Decimal(str(value))
        except Exception:
            return None
# ------------------------------------------------- Handlers for RMQ ---------------------------------------- #

def handle_ui_jobs(message_data):
    payload = message_data.get('payload', {})
    logger.info(payload)
    grid = payload.get('grid')
    grid = grid.replace(' ', '')
    logger.info(grid)
    prompt = payload.get('query')
    logger.info(prompt)
    request_id = message_data.get('request_id')
    logger.info(request_id)

    if not grid:
        logger.error("Missing required fields: payload.grid")
        return
    
    try:
        location_id = insert_location(grid)
        reading_count = check_for_scraped_data(location_id)
    
    except Exception as e:
        logger.error(f'Database query failed: {e.__traceback__}')
        send_error_response('Database error', request_id)
        return

    if reading_count > 0:
        logger.info(f"Location found: location_id={location_id}")
        handle_existing_location(grid, prompt, request_id)
    else:
        logger.info(f"No data for grid {grid}, sending to scraper")
        handle_new_location(grid, prompt, request_id)

#  TODO: +++++++++++++++++ helper method for checking url/grid/hash for incoming data.

def handle_weather_data(message_data):
    logger.info(f" [x] Receiving weather data")

    url = message_data.get('url', 'unknown_source')
    grid = message_data.get('grid')
    request_id = message_data.get('request_id')

    if request_id is not None:
        logger.info(f"This weather data was being waited on by request: {request_id}")

    source_id = get_source_id(url)
    if source_id is None:
        source_id = insert_data_source(url)

    location_id = get_location_id(grid)
    if location_id is None:
        location_id = insert_location(grid)
    
    hash = get_hash_by_url_grid(source_id, location_id)
    hash_id = None
    if hash is not None:
        hash_id = hash[0]

    if hash_id is None:
        logger.warning(f"Hash not found yet for {url} @ {grid} - hash handler may not have run yet, republishing message to newdata.weather")
        # Republish message to queue to retry later
        publisher.ensure_connection()
        time.sleep(3)
        publisher.publish("newdata.weather", message_data)
        return
    else:
        hash_id = hash[0]
    
    insert_weather_data(source_id, location_id, hash_id, message_data)
    logger.info(f" [x] Weather data stored successfully for {grid} from {url}")

    if request_id:
        logger.info(f"++++++++++++++++++ Pending weather data request found for: {request_id}. +++++++++++++++++++++++")
        pending_requests[request_id]['weather'] = True
        check_pending_requests(request_id)

def handle_wave_data(message_data):
    logger.info(f" [x] Receiving wave data")

    url = message_data.get('url', 'unknown_source')
    grid = message_data.get('grid')
    request_id = message_data.get('request_id')

    if request_id is not None:
        logger.info(f"This wave data was being waited on by request: {request_id}")

    source_id = get_source_id(url)
    if source_id is None:
        source_id = insert_data_source(url)

    location_id = get_location_id(grid)
    if location_id is None:
        location_id = insert_location(grid)

    hash = get_hash_by_url_grid(source_id, location_id)
    hash_id = None
    if hash is not None:
        hash_id = hash[0]

    if hash_id is None:
        logger.warning(f"Hash not found yet for {url} @ {grid} - hash handler may not have run yet, republishing message to newdata.wave")
        # Republish message to queue to retry later
        publisher.ensure_connection()
        time.sleep(3)
        publisher.publish("newdata.wave", message_data)
        return
    
    insert_wave_data(source_id, location_id, hash_id, message_data)
    logger.info(f" [x] Wave data stored successfully for {grid} from {url}")
    
    if request_id:
        logger.info(f"++++++++++++++++++ Pending wave data request found for: {request_id}. +++++++++++++++++++++++")
        pending_requests[request_id]['wave'] = True
        check_pending_requests(request_id)

def handle_store_hash(message_data):
    logger.info(f" [x] Received hashes from Webscraper: \n Message type: {type(message_data)}")
    
    # Extract required fields
    url = message_data.get('url')
    new_hash = message_data.get('hash')
    grid = message_data.get('grid')
    logger.info(f"Storing hash for {url} @ ({grid}): {new_hash[:8]}...")
    try:
        # Get or create source
        source_id = get_source_id(url)
        if source_id is None:
            source_id = insert_data_source(url)

        # Get location (UI must create it first)
        location_id = get_location_id(grid)
        if location_id is None:
            location_id = insert_location(grid)

    except Exception as e:
            logger.error(f"Failed to store hash: {e}")


    hash_id = insert_or_updated_hash(source_id, location_id, new_hash)

    logger.info(f" [x] Hash stored successfully (hash_id: {hash_id})")
    return hash_id

def handle_get_hash(message_data):
    logger.info(f" [x] Received hash request from Webscraper: \n Message type: {type(message_data)}")

    try:
        url = message_data.get('url')
        grid = message_data.get('grid')
        reply_to = message_data.get('reply_to')

        # Get or create source
        source_id = get_source_id(url)
        if source_id is None:
            source_id = insert_data_source(url)

        # Get location (UI must create it first)
        location_id = get_location_id(grid)
        if location_id is None:
            location_id = insert_location(grid)

        result = get_hash_by_url_grid(source_id, location_id)
    except Exception as e:
        logger.error(f"Failed to retrieve hash: {e}")
        raise

    if result:
        hash_id, stored_hash, last_updated = result
        response = {
            'url': url,
            'grid': grid,
            'hash': stored_hash,
            'last_updated': last_updated.isoformat(),
            'found': True
        }
        logger.info(f"Hash retrieved: {url} @ ({grid}) -> {stored_hash[:8]}...")
    else:
        response = {
            'url': url,
            'grid': grid,
            'hash': None,
            'found': False
        }
        logger.info(f"No hash found for: {url} @ ({grid})")
    # Publish response back to webscraper
    try:
        publisher.publish(reply_to, data=response)        
    except:
        publisher.ensure_connection()
        time.sleep(3)
        publisher.publish(reply_to, data=response)
    return response

def handle_rag_response(response):
    logger.info(f" [x] Received response from LLM: \n Message type: {type(response)}")
    # TODO update rag_response table to hold a request id
    mgrs_filter = response.get('grid', '')
    user_prompt = response.get('original_prompt', '')
    llm_answer = response.get('summary', '')
    request_id = response.get('request_id', '')
    
    insert_llm_respose(mgrs_filter, user_prompt, llm_answer, request_id)
    print(f" Stored LLM response for grid '{mgrs_filter}' in llm_responses table.")

# ------------------------------------------------- Handler Helper Methods ---------------------------------------- #  
def handle_existing_location(grid, prompt, request_id):
    search_results = build_rag_dataset(grid)
 
    #TODO this should check the date of the search results.  only forward current results to rag
    if search_results:
        logger.info(f"Found {len(search_results)} records, sending to RAG")
        publish_rag_request(grid, prompt, request_id, search_results)
    else:
        logger.info(f"No recent data for {grid}, sending to scraper")
        handle_new_location(grid, prompt, request_id)

def handle_new_location(grid, prompt, request_id):
    scrape_request = {
        "grid": grid,
        "request_id": request_id
    }
    try:
        publisher.ensure_connection()
        time.sleep(3)
        publisher.publish("scrape.weather", scrape_request)
        publisher.publish("scrape.wave", scrape_request)
    except Exception as e:
        logger.error(f"Failed to trigger scrapers: {e}")
        send_error_response("Failed to start data collection", request_id)
    
    #TODO need a way to verify all scrapers have returned for store/check pending UI requests
    store_pending_ui_request(grid, prompt, request_id)

pending_requests = {}

def store_pending_ui_request(grid, prompt, request_id):
    """Store a pending UI request that's waiting for scraper data"""

    with pending_request_lock:
        pending_requests[request_id] = {
            'grid': grid,
            'prompt': prompt,
            'weather': False,
            'wave': False
        }
    logger.info(f"Stored pending request {request_id}. Waiting on webscraper...")

# TODO: ensure all data for request has been retrieved
def check_pending_requests(request_id):
    """Check if any pending UI requests can now be fulfilled"""
    print(pending_requests)

    with pending_request_lock:
        request = pending_requests.get(request_id)
        logger.info(f"++++++++++++++++++ Pending request: {request}. +++++++++++++++++++++++")
        if request is not None:
            grid = request.get("grid")
            prompt = request.get("prompt")
            
    wave = request.get('wave')
    weather = request.get('weather')
    logger.info(f'wave and weather: {weather}, {wave}')
    if wave and weather:
        handle_existing_location(grid, prompt, request_id)
        with pending_request_lock:
            del pending_requests[request_id]
            logger.info(f"++++++++++++++++++ Pending request deleted: {request_id}. +++++++++++++++++++++++")
    
            
def convert_decimals(data):
    """Convert Decimal objects to float for JSON serialization"""
    if isinstance(data, list):
        return [convert_decimals(item) for item in data]
    elif isinstance(data, tuple):
        return tuple(convert_decimals(item) for item in data)
    elif isinstance(data, Decimal):
        return float(data)
    return data

def publish_rag_request(grid, prompt, request_id, data):
    """Publish request to RAG system"""
    #TODO maybe build data set for RAG, include it in rag_request
    logger.info("++++++++++++++++++++++++++++++++++++++++++++++")
    rag_request = {
        'grid': grid,
        'prompt': prompt,
        'request_id': request_id
    }
    
    try:
        publisher.publish("rag.process", rag_request)
        publisher.publish("rag.index", data)
    except Exception as e:
        logger.error(f"Failed to publish RAG request: {e}")
        send_error_response('Failed to process request', request_id)

def send_error_response(message, request_id):
    """Send error response to UI"""
    if not request_id:
        logger.warning(f"Cannot send error: no request_id. Message: {message}")
        return
    try:
        publisher.publish("ui_response",{
            "status": "error",
            "message": message,
            "request_id": request_id
        })
    except Exception as e:
        logger.error(f"Failed to send error response {e}")

# -------------------------------------------------  SEARCH FUNCTION -------------------------------------------------------- # 
# ++++++++++++++ Continue removing locks from methods, locks belong in CRUD methods
def build_rag_dataset(grid):
    # Searches the database for an MGRS grid based on user input.
    print(f"\n--- Searching for MGRS grid beginning with '{grid}' ---")
    
    # 1. Check if location exists
    location_id = get_location_id(grid)
    logger.info(f"Location found: {location_id}")
    if location_id is None:
        logger.warning(f"No location found for grid '{grid}'")
        return []
    
    metadata = []
    metadata.append({
        'grid': grid,

    })
    results, columns = get_weather_data(location_id)
    weather_data = []
    for row in results:
        row_data = convert_decimals(row)
        weather_dict = dict(zip(columns, row_data))
        weather_data.append(weather_dict)

    wave_results, wave_columns = get_wave_data(location_id)
    wave_data = []
    for row in wave_results:
        row_data = convert_decimals(row)
        wave_dict = dict(zip(wave_columns, row_data))
        wave_data.append(wave_dict)

    combined_data = metadata + weather_data + wave_data

    if not combined_data:
        print(f"No records found matching '{grid}'.")
    else:
        print(f"Found {len(weather_data)} weather records and {len(wave_data)} wave records ")
    return combined_data

# ------------------------------------------------- MAIN --------------------------------------------- #

def main():
    # Main function to process the JSON manifest and update the database.
    try:
        conn = get_db_connection()
        cur = conn.cursor()

        # Ensure the database schema is created/updated
        with open('Tables.sql', 'r') as f:
            cur.execute(f.read())
        conn.commit()
        print("Database schema created/updated successfully.")

    except Exception as e:
        print(f"!!! A fatal error occurred: {e}")
    finally:
        if conn:
            cur.close()
            conn.close()
            print("Database connection closed.")

    # Dictionaries of routing keys : handlers
    # Routing keys are messages you would like to receive.
    # handlers are any callable code (can be object, method, lambda etc)
    handlers = {
        "user.input": handle_ui_jobs,
        "rag.response": handle_rag_response,
        "newdata.weather": handle_weather_data,
        "newdata.wave": handle_wave_data,
        "hash.store": handle_store_hash,
        "hash.request": handle_get_hash
    }

    # Dictionary of queue name : routing key
    # These are the queues you consume from, along with routing keys
    queue_bindings ={
        "ui_jobs": "user.input",
        "rag_responses": "rag.response",
        "weather_data": "newdata.weather",
        "wave_data": "newdata.wave", 
        "new_hashes": "hash.store",
        "hash_request": "hash.request"
    }

    # This builds your receiver object, and will spawn a thread for each entry in your queue_bindings dictionary
    # Everytime you get a message it will be routed to the appropriate handler in your handlers dictionary
    receiver = Rmq_Receiver(rmq_host, exchange_name, queue_bindings, handlers)
    receiver.consume()

    def shut_down(sig, frame):
        logging.info(f"Shutting down")
        publisher.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, shut_down)   # Ctrl+C
    signal.signal(signal.SIGTERM, shut_down)  # Docker stop

    while True:
        time.sleep(1)

if __name__ == "__main__":
    main()
