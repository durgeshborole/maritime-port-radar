import io
import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from confluent_kafka import Consumer, Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("ais-consumer")

TOPIC_POSITIONS = "ais.positions"
TOPIC_STATIC = "ais.ship_static"
TOPIC_ALERTS = "ais.port_alerts"

POSITIONS_SCHEMA = pa.schema([
    ("mmsi", pa.int64()),
    ("event_ts_utc", pa.timestamp("us", tz="UTC")),
    ("lat", pa.float64()),
    ("lon", pa.float64()),
    ("sog_knots", pa.float64()),
    ("cog", pa.float64()),
    ("nav_status", pa.int32()),
    ("port_id", pa.string()),
])

STATIC_SCHEMA = pa.schema([
    ("mmsi", pa.int64()),
    ("event_ts_utc", pa.timestamp("us", tz="UTC")),
    ("vessel_name", pa.string()),
    ("imo", pa.int64()),
    ("ship_type_code", pa.int32()),
    ("destination", pa.string()),
    ("dim_length", pa.int32()),
    ("dim_beam", pa.int32()),
])


def load_ports(path: str) -> dict[str, dict]:
    with open(path, "r", encoding="utf-8") as f:
        return {p["port_id"]: p for p in json.load(f)["ports"]}


def in_bbox(lat: float, lon: float, bbox: list[list[float]]) -> bool:
    (lat1, lon1), (lat2, lon2) = bbox
    return min(lat1, lat2) <= lat <= max(lat1, lat2) and min(lon1, lon2) <= lon <= max(lon1, lon2)


def is_anchorage_queued(rec: dict, port: dict | None) -> bool:
    if not port:
        return False
    sog = rec.get("sog_knots")
    if sog is None or sog >= 1.0:
        return False
    lat, lon = rec["lat"], rec["lon"]
    return in_bbox(lat, lon, port["anchorage_bbox"]) and not in_bbox(
        lat, lon, port["berth_exclusion_bbox"]
    )


def parse_utc_dt(ts_str: str) -> datetime:
    dt = datetime.fromisoformat(ts_str)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def upload_parquet_to_s3(s3_client, bucket: str, topic_name: str, hour_key: str, rows: list[dict]):
    if not rows:
        return
    schema = POSITIONS_SCHEMA if topic_name == "positions" else STATIC_SCHEMA
    columns = {}
    for field in schema:
        name = field.name
        if name == "event_ts_utc":
            vals = [parse_utc_dt(r[name]) for r in rows]
        else:
            vals = [r.get(name) for r in rows]
        columns[name] = pa.array(vals, type=field.type)

    table = pa.table(columns, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)

    dt_part = f"{hour_key[:4]}-{hour_key[4:6]}-{hour_key[6:8]}"
    s3_key = f"raw/{topic_name}/dt={dt_part}/{topic_name}_{hour_key}.parquet"

    s3_client.put_object(Bucket=bucket, Key=s3_key, Body=buf.getvalue())
    log.info("S3 upload OK -> s3://%s/%s (%d rows)", bucket, s3_key, len(rows))


def send_external_alert(text: str):
    discord_url = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

    if discord_url:
        try:
            resp = requests.post(discord_url, json={"content": text}, timeout=10)
            resp.raise_for_status()
            log.info("Discord alert sent.")
        except Exception as exc:
            log.error("Discord alert failed: %s", exc)

    if tg_token and tg_chat:
        try:
            url = f"https://api.telegram.org/bot{tg_token}/sendMessage"
            resp = requests.post(url, json={"chat_id": tg_chat, "text": text}, timeout=10)
            resp.raise_for_status()
            log.info("Telegram alert sent.")
        except Exception as exc:
            log.error("Telegram alert failed: %s", exc)


def main():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    ports = load_ports(os.environ.get("PORTS_CONFIG_PATH", "/app/config/ports_config.json"))
    bucket = os.environ.get("S3_BUCKET", "").strip()
    flush_interval = int(os.environ.get("FLUSH_INTERVAL_SECONDS", "300"))
    cooldown_sec = int(os.environ.get("ALERT_COOLDOWN_MINUTES", "60")) * 60

    if not bucket or bucket == "YOUR_S3_BUCKET_NAME":
        raise ValueError("Set your real S3_BUCKET inside .env before starting Phase 2.")

    s3 = boto3.client("s3", region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "maritime-phase2-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC_POSITIONS, TOPIC_STATIC])

    alert_producer = Producer({"bootstrap.servers": bootstrap, "client.id": "maritime-alert-producer"})

    # Buffers keyed by UTC hour string "YYYYMMDD_HH"
    pos_buffers: dict[str, list[dict]] = defaultdict(list)
    static_buffers: dict[str, list[dict]] = defaultdict(list)

    # Rolling 10-minute anchored vessels & latest names for alerts
    vessel_names: dict[int, str] = {}
    anchored: dict[str, dict[int, float]] = defaultdict(dict)  # port_id -> {mmsi: last_seen_mono}
    last_alert_ts: dict[str, float] = {}

    last_flush = time.monotonic()
    last_queue_check = time.monotonic()
    current_hour = datetime.now(timezone.utc).strftime("%Y%m%d_%H")

    log.info("Consumer started. Target bucket=s3://%s | flush=%ds", bucket, flush_interval)

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            now_mono = time.monotonic()

            if msg is not None and not msg.error():
                topic = msg.topic()
                rec = json.loads(msg.value().decode("utf-8"))
                ev_hour = parse_utc_dt(rec["event_ts_utc"]).strftime("%Y%m%d_%H")

                if topic == TOPIC_POSITIONS:
                    pos_buffers[ev_hour].append(rec)
                    pid = rec.get("port_id")
                    if is_anchorage_queued(rec, ports.get(pid)):
                        anchored[pid][rec["mmsi"]] = now_mono
                    elif pid in anchored:
                        anchored[pid].pop(rec["mmsi"], None)

                elif topic == TOPIC_STATIC:
                    static_buffers[ev_hour].append(rec)
                    if rec.get("vessel_name"):
                        vessel_names[rec["mmsi"]] = rec["vessel_name"]

            # 1. Every 60s: evaluate real-time port queues & fire alerts if over threshold
            if now_mono - last_queue_check >= 60:
                summary = {}
                for pid, pinfo in ports.items():
                    # Expire ships not seen in the last 10 minutes
                    stale = [m for m, ts in anchored[pid].items() if now_mono - ts > 600]
                    for m in stale:
                        del anchored[pid][m]

                    count = len(anchored[pid])
                    summary[pid] = count
                    threshold = pinfo["alert_threshold_vessels"]

                    if count >= threshold and (now_mono - last_alert_ts.get(pid, 0) >= cooldown_sec):
                        sample_names = [
                            vessel_names.get(m, f"MMSI-{m}") for m in list(anchored[pid].keys())[:5]
                        ]
                        alert_payload = {
                            "port_id": pid,
                            "port_name": pinfo["port_name"],
                            "queued_vessels": count,
                            "threshold": threshold,
                            "sample_vessels": sample_names,
                            "alert_ts_utc": datetime.now(timezone.utc).isoformat(),
                        }
                        alert_producer.produce(
                            TOPIC_ALERTS,
                            key=pid.encode("utf-8"),
                            value=json.dumps(alert_payload).encode("utf-8"),
                        )
                        alert_producer.flush(5)

                        msg_text = (
                            f"PORT CONGESTION ALERT: {pinfo['port_name']} ({pid})\n"
                            f"Anchored Queue: {count} ships (Threshold: {threshold})\n"
                            f"Waiting Vessels: {', '.join(sample_names)}"
                        )
                        log.warning(msg_text.replace("\n", " | "))
                        send_external_alert(msg_text)
                        last_alert_ts[pid] = now_mono

                log.info("Live anchored queue counts (10m window): %s", summary)
                last_queue_check = now_mono

            # 2. Every flush_interval (or UTC hour rollover): write compacted Parquet to S3
            now_hour = datetime.now(timezone.utc).strftime("%Y%m%d_%H")
            hour_rolled = now_hour != current_hour

            if (now_mono - last_flush >= flush_interval) or hour_rolled:
                for h_key in list(pos_buffers.keys()):
                    upload_parquet_to_s3(s3, bucket, "positions", h_key, pos_buffers[h_key])
                    if h_key < now_hour:
                        del pos_buffers[h_key]

                for h_key in list(static_buffers.keys()):
                    upload_parquet_to_s3(s3, bucket, "ship_static", h_key, static_buffers[h_key])
                    if h_key < now_hour:
                        del static_buffers[h_key]

                current_hour = now_hour
                last_flush = now_mono

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
