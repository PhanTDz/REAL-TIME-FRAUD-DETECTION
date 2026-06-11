import csv
import json
import time
import socket
from kafka import KafkaProducer

CSV_PATH = r"..\data\transactions_data.csv"
TOPIC = "csv_stream"

EXTERNAL_PORTS = [19092, 19093, 19094]
HOST_CANDIDATES = ["172.20.128.1", "localhost"]

def can_connect(host: str, port: int, timeout: float = 1.0) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect((host, port))
        return True
    except Exception:
        return False
    finally:
        try:
            s.close()
        except Exception:
            pass

def pick_bootstrap_servers() -> list[str]:
    for host in HOST_CANDIDATES:
        ok_ports = [p for p in EXTERNAL_PORTS if can_connect(host, p)]
        if ok_ports:
            return [f"{host}:{p}" for p in ok_ports]
    raise RuntimeError("Cannot reach Kafka EXTERNAL ports 19092-19094 on 172.20.128.1 or localhost")

def to_int(v):
    if v is None:
        return None
    s = str(v).strip()
    if s == "" or s.lower() == "nan":
        return None
    try:
        return int(float(s))
    except Exception:
        return None

def to_float_amount(v):
    if v is None:
        return None
    s = str(v).replace("$", "").replace(",", "").strip()
    if s == "" or s.lower() == "nan":
        return None
    try:
        return float(s)
    except Exception:
        return None

BOOTSTRAP_SERVERS = pick_bootstrap_servers()

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    acks="all",
    linger_ms=50,
    batch_size=262144,
    retries=5,
    request_timeout_ms=30000,
    api_version_auto_timeout_ms=10000,
)

sent = 0
t0 = time.time()

with open(CSV_PATH, "r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
        msg = {
            "id": to_int(row.get("id")),
            "date": row.get("date"),
            "client_id": to_int(row.get("client_id")),
            "card_id": to_int(row.get("card_id")),
            "amount": to_float_amount(row.get("amount")),
            "use_chip": row.get("use_chip"),
            "merchant_id": to_int(row.get("merchant_id")),
            "merchant_city": row.get("merchant_city"),
            "merchant_state": row.get("merchant_state"),
            "zip": row.get("zip"),
            "mcc": to_int(row.get("mcc")),
            "errors": row.get("errors"),
            "event_time": float(time.time()),
        }

        producer.send(TOPIC, msg)

        sent += 1
        if sent % 1000 == 0:
            producer.flush()
            dt = time.time() - t0
            print(f"sent={sent} rate={sent/dt:.1f} msg/s bootstrap={BOOTSTRAP_SERVERS}")

        time.sleep(0.002)

producer.flush()
producer.close()
print(f"done sent={sent} bootstrap={BOOTSTRAP_SERVERS}")
