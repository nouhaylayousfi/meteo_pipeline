# producers/openmeteo_producer.py
import os
from api_connectors.openmeteo_connector import OpenMeteoConnector

def env_or(name: str, default: str) -> str:
    v = os.getenv(name)
    return v if v not in (None, "") else default

if __name__ == "__main__":
    # Coordonnées par défaut : Paris
    lat = float(env_or("OM_LAT", "48.8566"))
    lon = float(env_or("OM_LON", "2.3522"))
    hourly = env_or("OM_HOURLY", "temperature_2m,relative_humidity_2m,wind_speed_10m").split(",")
    interval = int(env_or("OM_INTERVAL_SEC", "10"))

    # Exemple (PowerShell):
    #   $env:BOOT="localhost:9092"; $env:SCHEMA_REGISTRY="http://localhost:8081"; python producers/openmeteo_producer.py

    connector = OpenMeteoConnector(
        lat=lat,
        lon=lon, 
        hourly=[h.strip() for h in hourly if h.strip()], 
        interval_sec=interval
    )
    connector.loop_publish()
