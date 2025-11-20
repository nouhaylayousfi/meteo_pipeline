from confluent_kafka import DeserializingConsumer, SerializingProducer
from confluent_kafka.serialization import StringDeserializer, StringSerializer
import json
import os
from typing import Any , Dict , Optional

RAW_TOPIC = "data.raw.stream"
CLEAN_TOPIC = "data.cleaned.stream"

class WeatherNormalizer :
    """
    Lit le topic RAW (données Open-Meteo brutes) et écrit des événements
    normalisés dans le topic CLEAN.

    """
    def __init__(
        self, 
        raw_topic: str = RAW_TOPIC ,
        clean_topic : str = CLEAN_TOPIC,
        bootstrap_servers: Optional[str] = None,
        group_id: str = "weather-normalizer",

    ):
        self.raw_topic = raw_topic
        self.clean_topic = clean_topic
        self.bootstrap_servers = bootstrap_servers or os.getenv("BOOT", "localhost:9092")
        self.group_id = group_id
        #config du consumer
        consumer_conf = {
            "bootstrap.servers": os.getenv("BOOT", "localhost:9092"),
            "group.id": "weather-normalizer",#nom du groupe de consommateurs
            "auto.offset.reset": "earliest",
            "key.deserializer": StringDeserializer("utf_8"),
            "value.deserializer": StringDeserializer("utf_8"),
        }
        self.consumer = DeserializingConsumer(consumer_conf)

        #config du producer
        producer_conf = {
            "bootstrap.servers": os.getenv("BOOT", "localhost:9092"),
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": StringSerializer("utf_8"),
        }
        self.producer = SerializingProducer(producer_conf)

    def extract_clean_event(self, raw:Dict[str, Any])-> Optional[Dict[str, Any]]:
        """
        Transforme un message RAW (avec payload Open-Meteo complet)
        en événement normalisé contenant uniquement les features utiles.
        Retourne None si les infos essentielles sont absentes.

        """
        payload = raw.get("payload", {}) or {}

        #localisation & meta 
        lat = payload.get("latitude")
        lon = payload.get("longitude")
        elevation = payload.get("elevation")

        # Météo actuelle (bloc current_weather)
        cw = payload.get("current_weather", {}) or {}
        temperature = cw.get("temperature")
        wind_speed = cw.get("windspeed")
        wind_direction = cw.get("winddirection")
        weather_code = cw.get("weathercode")
        is_day = cw.get("is_day")

        #Humidité : on prend la dernière valeur dispo dans la série horaire
        hourly = payload.get("hourly", {}) or {}
        rh_series = hourly.get("relative_humidity_2m")
        if isinstance(rh_series, list) and rh_series: 
            humidity = rh_series[-1]
        else: 
            humidity = None

        # Timestamp de l'événement (calculé côté producer)
        event_ts = raw.get("event_ts")

        # Si les informations essentielles manquent, on ignore le message
        if lat is None or lon is None or event_ts is None:
            return None

        clean_event: Dict[str, Any] = {
                "source": raw.get("source", "open-meteo"),
                "lat": lat,
                "lon": lon,
                "elevation": elevation,
                "ts": event_ts,                 # timestamp en ms
                "temperature": temperature,      # °C
                "humidity": humidity,           # %
                "wind_speed": wind_speed,       # km/h
                "wind_direction": wind_direction,  # degrés
                "weather_code": weather_code,   # code météo (wmo)
                "is_day": is_day,               # 1 = jour, 0 = nuit
            }

        return clean_event

    def run(self) -> None: 
        """
        Boucle principale :
        - lit les messages RAW depuis Kafka
        - normalise les données météo
        - envoie le résultat dans le topic CLEAN

        """
        self.consumer.subscribe([RAW_TOPIC])#pour que le consumer s'abonne au topic
        print(
            f"[normalizer] Listening on {self.raw_topic} "
            f"→ writing to {self.clean_topic} | bootstrap={self.bootstrap_servers}"
        )

        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None :
                    continue
                if msg.error():
                    print("[normalizer] Erreur Kafka: " , msg.error())
                    continue
                try: 
                    raw = json.loads(msg.value())
                except json.JSONDecodeError as e:
                        print("[normalizer] JSON invalide dans RAW:", e)
                        continue
                
                clean_event = self.extract_clean_event(raw)
                if clean_event is None: 
                    print("[normalizer] Message ignoré  (infos essentielles manquantes)")
                    continue 

                key = f"{clean_event['lat']},{clean_event['lon']}"   
                value_str = json.dumps(clean_event, separators=(",", ":"))

                self.producer.produce(
                    topic = self.clean_topic,
                    key=key,
                    value=value_str
                )   
                self.producer.poll(0)
        finally: 
            self.producer.flush()
            self.consumer.close()
            print("[normalizer Arrêt propre du normalizer]")

if __name__ == "__main__":
    normalizer = WeatherNormalizer()
    normalizer.run()