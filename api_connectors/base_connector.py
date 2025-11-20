import os , time , json , logging , random
from typing import Any , Dict ,Optional
from confluent_kafka import SerializingProducer
from confluent_kafka.serialization import StringSerializer
import requests

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)
log = logging.getLogger("BaseConnector")

class TokenBucket: 
    def __init__(self, rate_per_sec: float , capacity:Optional[int] = None):
        self.rate = float(rate_per_sec)
        self.capacity = int(capacity or max (1, int(self.rate)))
        self.tokens = self.capacity
        self.last = time.monotonic()
    
    def _refill(self):
        now = time.monotonic()
        self.tokens = min (self.capacity, self.tokens + (now - self.last)*self.rate)
        self.last = now 

    def wait(self , n: int=1):
        while True:
            self._refill()
            if self.tokens >= n:
                self.tokens -=n
                return 
            time.sleep(0.01)

class BaseConnector: 
    """ cette fonction : 
    * fait des appels HTTP avec retry + backoff 
    * sérialise en JSON et publie sur kafka ( topic RAW)
    """
    def __init__(
        self,
        source_name: str, 
        rate_limit_per_min: float = 30.0,
        raw_topic:Optional[str] = None
    ):
        self.source = source_name
        self.bucket = TokenBucket(rate_per_sec=rate_limit_per_min / 60.0)

        #kafka (producteur simple sans schema registry ) 
        self.raw_topic = raw_topic or os.getenv("RAW_TOPIC", "data.raw.stream")
        bootstrap = os.getenv("BOOT", "localhost:9092")
        
        #créer un producteur Kafka

        self.producer = SerializingProducer(
            {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "linger.ms": int(os.getenv("PRODUCER_LINGER_MS", "5")),
            "batch.size": int(os.getenv("PRODUCER_BATCH", "131072")),
            "message.timeout.ms": 30000,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": StringSerializer("utf_8"),
            }
        )

        log.info("Kafka producer ready → %s |  topic: %s", bootstrap, self.raw_topic)

    def http_get_json (self , url : str , params : Optional[Dict[str, Any]] = None , timeout=10)->Dict[str, Any]:
        self.bucket.wait(1)
        tries = 0 
        while True : 
            tries += 1
            try : 
                r = requests.get(url, params = params , timeout= timeout)
                r.raise_for_status()
                return r.json()
            except requests.RequestException as e: 
                if tries >=5:
                    log.error("HTTP error after %d tries : %s", tries , e)
                    raise
                #backoff expo + jitter 
                sleep_s = min (30,(2**(tries-1))) + random.random()
                log.warning("HTTP error (%s). retry in %.1fs",e,sleep_s)
                time.sleep(sleep_s)

    def send_raw (self, payload: Dict[str,Any],event_ts_ms: Optional[int], partition_key: Optional[str] = None):
        value = {
            "source": self.source,
            "ingest_ts": int(time.time() * 1000),
            "event_ts": int(event_ts_ms) if event_ts_ms is not None else None,
            "partition_key": partition_key,
            "payload": payload,
        }

        # Construire la clé Kafka
        if partition_key is None:
            # Construire la clé automatiquement à partir des champs du payload
            lat = payload.get("latitude")
            lon = payload.get("longitude")
            partition_key = f"{lat},{lon}"
       

        serialized_value = json.dumps(value , separators=(",", ":"))

        self.producer.produce(
        topic=self.raw_topic,
        key=partition_key,
        value=serialized_value,
        on_delivery=lambda err, msg: log.error("Delivery failed: %s", err) if err else None,
        )
        self.producer.poll(0)

    def flush(self):
        '''forcer l'envoie de tous les messages en attente . '''
        self.producer.flush()










