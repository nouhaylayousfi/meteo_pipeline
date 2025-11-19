import time
from typing import Dict, List, Optional, Any , Tuple
from datetime import datetime, timezone
from .base_connector import BaseConnector

class OpenMeteoConnector(BaseConnector):
    """
    lit l'api open_meteo et publie dans kafka (topic raw)
    """
    BASE_URL = "https://api.open-meteo.com/v1/forecast"

    def __init__(
        self , 
        lat : float , 
        lon : float, 
        hourly: Optional[List[str]] = None , 
        interval_sec : int = 10 , 
        tz: str ="UTC", 
        rate_limit_per_min: float = 60.0,

    ):
        super().__init__("open-meteo", rate_limit_per_min=rate_limit_per_min)
        self.lat = float(lat)
        self.lon = float(lon)
        self.hourly = hourly or ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"]
        self.interval_sec = int(interval_sec)
        self.tz = tz

    @staticmethod
    def _latest_hourly_timestamp_ms(resp: Dict[str,Any])-> Optional[int]:
        """Elle sert à extraire le dernier timestamp horaire des données renvoyées par Open-Meteo"""
        try : 
            times = resp["hourly"]["time"]
            if times : 
                #Format ISO : '2025-11-02T18:00'
                dt = datetime.fromisoformat(times[-1].replace("Z","+00:00"))
                return int(dt.timestamp() * 1000)
        except Exception:
            return None
        return None

    def fetch_once (self)-> Tuple[Dict,Optional[int]]:
        params = {
            "latitude": self.lat,
            "longitude": self.lon,
            "hourly": ",".join(self.hourly),
            "current_weather": "true",
            "timezone": self.tz,
        }#c'est le dictionnaire des paramètres qui sera envoyé à l'api

        data = self.http_get_json(self.BASE_URL, params = params)
        event_ts_ms = self._latest_hourly_timestamp_ms(data)
        if event_ts_ms is None:
            try:
                cw_time = data["current_weather"]["time"]
                dt = datetime.fromisoformat(cw_time.replace("Z", "+00:00"))
                event_ts_ms = int(dt.timestamp() * 1000)
            except Exception:
                event_ts_ms = int(time.time() * 1000)

        return data, event_ts_ms

    def loop_publish(self): 
        pk = f"{self.lat:.4f},{self.lon:.4f}"
        while True : 
            payload , event_ts = self.fetch_once()
            self.send_raw(
                payload=payload , 
                event_ts_ms = event_ts , 
                partition_key = pk,
                )
            time.sleep(self.interval_sec)