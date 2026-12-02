import asyncio
import json
import logging
import os
import random
import time
from collections import Counter
from datetime import datetime, timezone

import websockets
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("ais-producer")

AISSTREAM_URL = "wss://stream.aisstream.io/v0/stream"
TOPIC_POSITIONS = "ais.positions"
TOPIC_STATIC = "ais.ship_static"


def load_ports(path: str) -> list[dict]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)["ports"]


def match_port_id(lat: float, lon: float, ports: list[dict]) -> str:
    for p in ports:
        (lat1, lon1), (lat2, lon2) = p["subscription_bbox"]
        if min(lat1, lat2) <= lat <= max(lat1, lat2) and min(lon1, lon2) <= lon <= max(lon1, lon2):
            return p["port_id"]
    return "UNKNOWN"


def parse_ais_timestamp(raw_ts: str | None) -> str:
    if raw_ts:
        try:
            cleaned = raw_ts.split(" +")[0].strip()
            if "." in cleaned:
                base, frac = cleaned.split(".", 1)
                cleaned = f"{base}.{frac[:6].ljust(6, '0')}"
                dt = datetime.strptime(cleaned, "%Y-%m-%d %H:%M:%S.%f")
            else:
                dt = datetime.strptime(cleaned, "%Y-%m-%d %H:%M:%S")
            return dt.replace(tzinfo=timezone.utc).isoformat()
        except ValueError:
            pass
    return datetime.now(timezone.utc).isoformat()


def build_position_record(msg: dict, ports: list[dict]) -> tuple[str, dict] | None:
    meta = msg.get("MetaData", {})
    body = msg.get("Message", {}).get("PositionReport", {})

    mmsi = meta.get("MMSI") or body.get("UserID")
    lat = body.get("Latitude", meta.get("latitude"))
    lon = body.get("Longitude", meta.get("longitude"))

    if mmsi is None or lat is None or lon is None:
        return None
    if not (-90.0 <= float(lat) <= 90.0 and -180.0 <= float(lon) <= 180.0):
        return None

    lat_f, lon_f = float(lat), float(lon)
    record = {
        "mmsi": int(mmsi),
        "event_ts_utc": parse_ais_timestamp(meta.get("time_utc")),
        "lat": lat_f,
        "lon": lon_f,
        "sog_knots": float(body["Sog"]) if body.get("Sog") is not None else None,
        "cog": float(body["Cog"]) if body.get("Cog") is not None else None,
        "nav_status": int(body["NavigationalStatus"]) if body.get("NavigationalStatus") is not None else None,
        "port_id": match_port_id(lat_f, lon_f, ports),
    }
    return str(record["mmsi"]), record


def build_static_record(msg: dict) -> tuple[str, dict] | None:
    meta = msg.get("MetaData", {})
    body = msg.get("Message", {}).get("ShipStaticData", {})

    mmsi = meta.get("MMSI") or body.get("UserID")
    if mmsi is None:
        return None

    dim = body.get("Dimension") or {}
    a = int(dim.get("A", 0) or 0)
    b = int(dim.get("B", 0) or 0)
    c = int(dim.get("C", 0) or 0)
    d = int(dim.get("D", 0) or 0)

    vessel_name = (body.get("Name") or meta.get("ShipName") or "").strip() or None
    destination = (body.get("Destination") or "").strip() or None

    record = {
        "mmsi": int(mmsi),
        "event_ts_utc": parse_ais_timestamp(meta.get("time_utc")),
        "vessel_name": vessel_name,
        "imo": int(body["ImoNumber"]) if body.get("ImoNumber") else None,
        "ship_type_code": int(body["Type"]) if body.get("Type") is not None else None,
        "destination": destination,
        "dim_length": (a + b) if (a + b) > 0 else None,
        "dim_beam": (c + d) if (c + d) > 0 else None,
    }
    return str(record["mmsi"]), record


def delivery_callback(err, _msg):
    if err is not None:
        log.error("Kafka delivery failed: %s", err)


async def run_stream():
    api_key = os.environ.get("AISSTREAM_API_KEY", "").strip()
    if not api_key or api_key == "PASTE_YOUR_KEY_HERE":
        raise ValueError("Put your real AISSTREAM_API_KEY inside .env before starting.")

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    ports = load_ports(os.environ.get("PORTS_CONFIG_PATH", "/app/config/ports_config.json"))
    bounding_boxes = [p["subscription_bbox"] for p in ports]

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "maritime-ais-producer",
        "acks": "1",
        "linger.ms": 50,
        "compression.type": "snappy",
    })

    subscribe_payload = json.dumps({
        "APIKey": api_key,
        "BoundingBoxes": bounding_boxes,
        "FilterMessageTypes": ["PositionReport", "ShipStaticData"],
    })

    backoff = 2.0
    stats = Counter()
    last_log_time = time.monotonic()

    while True:
        try:
            log.info("Connecting to AISStream.io for %d ports...", len(ports))
            async with websockets.connect(
                AISSTREAM_URL,
                compression="deflate",
                open_timeout=30,
                ping_interval=20,
                ping_timeout=20,
                max_queue=2048,
            ) as ws:
                await ws.send(subscribe_payload)
                log.info("Subscription sent. Waiting for confirmation...")

                async for raw_frame in ws:
                    text = raw_frame.decode("utf-8") if isinstance(raw_frame, bytes) else raw_frame
                    msg = json.loads(text)

                    if "error" in msg:
                        log.error("AISStream error: %s", msg["error"])
                        continue

                    msg_type = msg.get("MessageType")

                    if msg_type == "SubscriptionConfirmation":
                        comp = msg.get("Message", {}).get("CompressionEnabled")
                        log.info("Stream confirmed! CompressionEnabled=%s", comp)
                        backoff = 2.0
                        continue

                    if msg_type == "PositionReport":
                        parsed = build_position_record(msg, ports)
                        if parsed:
                            key, rec = parsed
                            producer.produce(
                                TOPIC_POSITIONS,
                                key=key.encode("utf-8"),
                                value=json.dumps(rec).encode("utf-8"),
                                callback=delivery_callback,
                            )
                            stats[f"pos:{rec['port_id']}"] += 1

                    elif msg_type == "ShipStaticData":
                        parsed = build_static_record(msg)
                        if parsed:
                            key, rec = parsed
                            producer.produce(
                                TOPIC_STATIC,
                                key=key.encode("utf-8"),
                                value=json.dumps(rec).encode("utf-8"),
                                callback=delivery_callback,
                            )
                            stats["static"] += 1

                    producer.poll(0)

                    now = time.monotonic()
                    if now - last_log_time >= 30:
                        log.info("30s throughput summary: %s", dict(stats))
                        stats.clear()
                        last_log_time = now

        except Exception as exc:
            producer.flush(5)
            sleep_for = min(backoff, 60.0) + random.uniform(0, 1.5)
            log.warning("Stream disconnected (%s). Reconnecting in %.1fs...", exc, sleep_for)
            await asyncio.sleep(sleep_for)
            backoff = min(backoff * 2, 60.0)


if __name__ == "__main__":
    asyncio.run(run_stream())
