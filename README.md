# 🚢 Real-Time Maritime Port Congestion & Vessel Dwell-Time Radar

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.4.0%20(KRaft)-231F20?style=flat&logo=apachekafka&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.0-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-EC2%20%7C%20S3%20%7C%20IAM-FF9900?style=flat&logo=amazonaws&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%7C%20Delta%20Lake-FF3621?style=flat&logo=databricks&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Import%20Mode%20%7C%20DAX-F2C811?style=flat&logo=powerbi&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat&logo=docker&logoColor=white)

An end-to-end, dual-path (Lambda-style) cloud data engineering platform that ingests live Automatic Identification System (AIS) vessel telemetry across three major global maritime hubs—**Mumbai / JNPT**, **Singapore**, and **Rotterdam**—to trigger real-time anchorage congestion alerts, compute continuous vessel waiting sessions, and power an executive Star Schema dashboard in Power BI at **$0 out-of-pocket infrastructure cost**.

---

## 📌 Business Problem & Motivation

Global supply chains depend on accurate visibility into port bottlenecks, yet raw maritime telemetry introduces three core engineering challenges:

1. **False Congestion Signals:** Naive single-polygon geofencing counts ships already docked at terminal berths (`speed < 1 knot`) as "congested," inflating queue counts.
2. **Unstructured Ping Streams:** AIS broadcasts are event-driven radio pings without session boundaries—turning raw GPS points into accurate vessel waiting durations (*dwell time*) requires stateful sessionization.
3. **High Streaming Costs & Small Files:** Writing raw telemetry straight to object storage creates thousands of tiny files that degrade query performance and exhaust cloud free-tier quotas.

This platform solves all three using **two-zone geofencing**, **hourly Parquet compaction**, **Gaps-and-Islands Spark SQL sessionization**, and a **Medallion Lakehouse Star Schema**.

---

## 🏗️ System Architecture

```text
[Live Commercial Vessels via AISStream.io WebSocket (permessage-deflate JSON)]
                                      │
                                      ▼
┌───────────────────── AWS EC2 (m7i-flex.large | Docker Compose) ─────────────────────┐
│                                                                                     │
│   [Python Async Producer] ──(keyed by MMSI)──▶ [Apache Kafka 4.4.0 (KRaft)]         │
│    • Edge GPS & UTC validation                  • ais.positions    (3 partitions)   │
│    • Port tagging & ship dimensions             • ais.ship_static  (3 partitions)   │
│    • Exponential backoff + jitter               • ais.port_alerts  (1 partition)    │
│                                                           │                         │
│                                                           ▼                         │
│                                                [Python Stream Consumer]             │
│                                                  ├── HOT PATH (60s evaluation)      │
│                                                  │     • 10-min rolling queue state │
│                                                  │     • 2-zone geofencing          │
│                                                  │     └──▶ Kafka + Discord/Telegram│
│                                                  │                                  │
│                                                  └── COLD PATH (PyArrow / Snappy)   │
└───────────────────────────────────────────────────────────┼─────────────────────────┘
                                                            │ (EC2 IAM Role, IMDSv2 hop=2)
                                                            ▼
                                               [AWS S3 Raw Data Lake]
                                    (1 compacted Parquet file / hour / topic)
                                                            │
                                                            ▼
                                     [Apache Airflow 3.4.0 (Hourly TaskFlow DAG)]
                                    (Discover S3 → Upload to UC Volume → Trigger Job)
                                                            │
                                                            ▼
┌───────────────────── Databricks Free Edition (Unity Catalog) ───────────────────────┐
│  /Volumes/maritime/raw/ais_landing                                                  │
│       ├──▶ [Bronze] Auto Loader (cloudFiles, availableNow=True) → Raw Delta Tables  │
│       ├──▶ [Silver] Delta MERGE + 2-Zone Geofencing + Gaps-and-Islands Sessions     │
│       └──▶ [Gold]   4-Table Star Schema + Rolling 7D/30D Baselines + OPTIMIZE       │
└───────────────────────────────────────────────────────────┬─────────────────────────┘
                                                            │ (2X-Small Serverless SQL)
                                                            ▼
                                     [Power BI Desktop (Import Mode + DAX)]
                             (Live KPIs, Active Ship Map, Hourly Trends, Dwell Table)
```

---

## 🛠️ Tech Stack

| Layer | Technology | Role in Pipeline |
| :--- | :--- | :--- |
| **Telemetry Source** | AISStream.io WebSockets | Live coastal AIS `PositionReport` and `ShipStaticData` streams (`permessage-deflate`) |
| **Ingestion & Streaming** | Python (`asyncio`, `websockets`), Apache Kafka 4.4.0 (KRaft) | Resilient async ingestion, edge cleaning, durable per-ship partitioned event backbone |
| **Stream Processing & Lake** | Python (`PyArrow`, `boto3`), AWS S3 | Real-time 60s congestion alerting (Hot Path) + hourly Snappy Parquet compaction (Cold Path) |
| **Infrastructure & Security** | AWS EC2 (`m7i-flex.large`), Docker Compose, AWS IAM | 9-container memory-capped stack, keyless IAM Role auth via IMDSv2 (`hop limit = 2`) |
| **Orchestration** | Apache Airflow 3.4.0 (`LocalExecutor`), PostgreSQL 16 | Hourly TaskFlow bridge (`discover` → `upload to UC Volume` → `trigger Databricks Job`) |
| **Lakehouse Engine** | Databricks Free Edition, PySpark, Spark SQL, Delta Lake, Unity Catalog | Auto Loader ingestion, Delta `MERGE` deduplication, window sessionization, Star Schema |
| **BI & Semantic Layer** | Power BI Desktop (Import Mode), DAX | VertiPaq in-memory analytics, semi-additive snapshot KPIs, geospatial & trend visuals |

---

## 🌍 Monitored Ports & Geofencing Rules

Two-zone geofencing (`config/ports_config.json`) isolates ships genuinely stuck waiting outside terminals from vessels already docked at berths:
* **`BERTHED`:** Inside `berth_exclusion_bbox`.
* **`ANCHORAGE_QUEUED`:** Inside `anchorage_bbox`, **outside** `berth_exclusion_bbox`, and moving at **`< 1.0 knot`**.
* **`TRANSIT`:** All other moving vessels within the port bounding area.

| Port ID | Port Name | Country | Congestion Alert Threshold |
| :--- | :--- | :--- | :---: |
| `IN_NSA` | Mumbai / JNPT | India | 10 anchored ships |
| `NL_RTM` | Port of Rotterdam | Netherlands | 35 anchored ships |
| `SG_SIN` | Port of Singapore | Singapore | 60 anchored ships |

---

## 🔄 End-to-End Data Flow

### 1. Real-Time Ingestion (`producer/producer.py` → Kafka 4.4.0)
* Connects to `wss://stream.aisstream.io/v0/stream` with `permessage-deflate` compression and sends the bounding-box subscription within AISStream's 3-second handshake window.
* Recovers automatically from disconnects using **exponential backoff with random jitter**.
* Filters to two message types—high-frequency **`PositionReport`** pings and low-frequency **`ShipStaticData`** broadcasts (~every 6 minutes)—validates coordinates (`[-90, 90]`, `[-180, 180]`), normalizes timestamps to ISO-8601 UTC, computes physical vessel dimensions (`dim_length = A + B`, `dim_beam = C + D`), and tags `port_id`.
* Publishes Snappy-compressed micro-batches (`linger.ms=50`) to Kafka keyed by **`mmsi`**, guaranteeing strict per-vessel chronological ordering within each partition.
* Kafka runs natively in **KRaft mode** (no ZooKeeper) under a `-Xmx512m` heap cap with 48-hour / 2 GB retention.

### 2. Dual-Path Stream Consumer (`consumer/consumer.py` → Alerts & AWS S3)
* **Hot Path (Real-Time Alerts):** Maintains an in-memory rolling 10-minute state per port and evaluates two-zone geofenced queues every 60 seconds. Threshold breaches outside a 60-minute cooldown publish structured JSON alerts to `ais.port_alerts` and trigger Discord/Telegram webhooks.
* **Cold Path (Compacted Parquet Data Lake):** Buffers messages in memory by UTC hour (`YYYYMMDD_HH`), enforces strict PyArrow schemas (`int64`, `float64`, `timestamp[us, tz=UTC]`) to prevent schema drift, and flushes **1 Snappy-compressed Parquet file per hour per topic** every 5 minutes and on UTC hour rollover via `boto3`:
  ```text
  s3://<bucket>/raw/positions/dt=YYYY-MM-DD/positions_YYYYMMDD_HH.parquet
  s3://<bucket>/raw/ship_static/dt=YYYY-MM-DD/ship_static_YYYYMMDD_HH.parquet
  ```

### 3. Hourly Orchestration (`airflow/dags/maritime_hourly_bridge.py`)
Runs on Airflow 3.4.0's decoupled container architecture (`api-server`, `scheduler`, `dag-processor`, `SimpleAuthManager`) with `schedule="@hourly"` and `catchup=False`:
1. **`discover_latest_s3_batches`:** Lists S3 partitions to locate the latest compacted hourly Parquet files.
2. **`upload_to_databricks_volume`:** Streams files via the Databricks SDK into `/Volumes/maritime/raw/ais_landing/{topic}/`.
3. **`trigger_databricks_job`:** Invokes the Databricks Jobs API (`jobs.run_now`) to execute the 3-task serverless Medallion workflow.

### 4. Databricks Medallion Lakehouse (`maritime` Unity Catalog)

| Layer | Tables / Volumes | Key Transformations & Engineering Logic |
| :--- | :--- | :--- |
| **Landing** (`maritime.raw`) | `ais_landing`, `checkpoints` (UC Volumes) | Stores landed Parquet batches and Auto Loader RocksDB checkpoint/schema state. |
| **Bronze** (`maritime.bronze`) | `ais_positions`, `ais_ship_static` | **Auto Loader** (`cloudFiles`) with `trigger(availableNow=True)` and `cloudFiles.allowOverwrites=true` for incremental, append-only ingestion that terminates serverless compute immediately after each batch. |
| **Silver** (`maritime.silver`) | `silver_positions_enriched` | Deduplicates per `(mmsi, event_ts_utc)` via `ROW_NUMBER()`, `LEFT JOIN`s latest vessel static metadata (`'UNKNOWN'` fallback), applies two-zone geofencing (`CASE`), and writes via **idempotent Delta `MERGE`**. |
| **Silver** (`maritime.silver`) | `silver_vessel_dwell_sessions` | Converts `ANCHORAGE_QUEUED` pings into continuous wait episodes using **Gaps-and-Islands** (`LAG` + running `SUM` with a **45-minute / 2,700s** gap threshold), deterministic SHA-256 `session_id`, `max_by` latest coordinates, and `is_active_session` flag. |
| **Gold** (`maritime.gold`) | `dim_ports`, `dim_vessels` | Port reference metadata + unified vessel directory (unions MMSIs across static and position feeds to prevent orphan joins; groups numeric AIS codes into Cargo/Container, Tanker, Passenger, Fishing, Tug/Service, Other). |
| **Gold** (`maritime.gold`) | `fact_vessel_dwell_sessions`, `fact_port_congestion_hourly` | Event-level wait sessions + hourly port congestion summary built on a **`CROSS JOIN` port-hour spine** (handling terrestrial AIS gaps cleanly as `0`), Spark time-window rolling averages (**7-day queue** & **30-day dwell** via `RANGE BETWEEN`), `NORMAL`/`ELEVATED`/`CRITICAL` severity flags, and Delta **`OPTIMIZE`**. |

### 5. Power BI Semantic Layer & Dashboard (`powerbi/`)
* Connects to Databricks' **2X-Small Serverless SQL Warehouse** in **Import Mode** so VertiPaq handles all interactive slicing locally with zero repeated SQL Warehouse queries.
* **Star Schema Model:** Three `1 → *` relationships (`dim_ports[port_id]` → both fact tables; `dim_vessels[mmsi]` → `fact_vessel_dwell_sessions[mmsi]`).
* **Semi-Additive Snapshot DAX Measures:** Anchors point-in-time queue snapshots to `MAX(fact_port_congestion_hourly[hour_ts_utc])` so multi-hour filters never double-count ships:
  * `Latest Queued Ships`
  * `Latest 7D Avg Queue`
  * `Queue vs 7D Baseline %`
  * `Active Waiting Ships`
  * `Avg Dwell Time (Hrs)`
* **Executive Visuals:** Port Tile Slicer, Ship Type Dropdown Slicer, 4 KPI Cards, Active Anchored Vessels Map (`is_active_session = True`, sized by `dwell_hours`), Hourly Queue vs. Dashed 7-Day Baseline Line Chart, Dwell Time by Ship Type Bar Chart, and Waiting Vessels Table sorted by longest wait.

---

## 🧠 Key Engineering Decisions & Trade-Offs

* **Why Kafka Between Producer and S3?** AISStream offers no replay buffer. Decoupling ingestion with Kafka prevents S3 latency from stalling the WebSocket loop, preserves buffered telemetry across consumer restarts, and enables independent Hot (alerting) and Cold (Parquet) processing.
* **Why `cloudFiles.allowOverwrites=true` + Delta `MERGE`?** Because `consumer.py` updates the current active hour's S3 Parquet file every 5 minutes, `allowOverwrites=true` ensures Auto Loader picks up refreshed files, while Silver's `ROW_NUMBER()` + `MERGE` guarantees exact end-to-end idempotency with zero duplicate records.
* **Why a 45-Minute Gaps-and-Islands Threshold?** Anchored vessels transmit AIS pings much less frequently than moving ships and experience occasional coastal reception drops. A 2,700-second tolerance prevents false session splits while closing sessions promptly once a vessel departs.
* **Why a `CROSS JOIN` Port-Hour Spine in Gold?** Free terrestrial AIS networks have strong coverage in Rotterdam/Singapore but intermittent gaps near Mumbai/JNPT. A port-hour spine guarantees missing hours surface explicitly as `0` rather than silently breaking rolling 7-day baselines.
* **How the Stack Runs at $0 Out-of-Pocket:** Single stoppable EC2 instance (`us-east-1`, same region as S3 for $0 transfer), KRaft Kafka without ZooKeeper, Databricks Free Edition scheduled via `availableNow=True`, and Power BI Desktop Import Mode.

---

## 📂 Repository Structure

```text
maritime-port-radar/
├── config/
│   └── ports_config.json                 # Bounding boxes, berth exclusions & alert thresholds
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py                       # Async AISStream WebSocket → Kafka producer
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py                       # Hot-path alerts + Cold-path S3 Parquet writer
├── airflow/
│   └── dags/
│       └── maritime_hourly_bridge.py     # Hourly S3 → UC Volume → Databricks Job DAG
├── databricks/
│   ├── 01_bronze_ingest.py               # Auto Loader (cloudFiles) → Bronze Delta tables
│   ├── 02_silver_transform.py            # Dedup, 2-zone geofencing, Delta MERGE, Dwell sessions
│   └── 03_gold_star_schema.py            # Star Schema, port-hour spine, rolling windows, OPTIMIZE
├── powerbi/
│   └── maritime-port-radar-powerbi.pbix  # Power BI Star Schema model, DAX & dashboard
├── docs/
│   └── images/                           # Dashboard, Databricks Job & Airflow DAG screenshots
├── docker-compose.yml                    # 9-container stack (Kafka, Postgres, Producer, Consumer, Airflow 3)
├── .env.example                          # Environment variable template (no real secrets)
├── .gitignore
└── README.md
```

---

## 🚀 Setup & Deployment Guide

### Prerequisites
* AWS account with an EC2 Ubuntu instance (`m7i-flex.large`, `us-east-1`), an S3 bucket in `us-east-1`, and an attached IAM Role with S3 read/write permissions (**IMDSv2 hop limit set to `2`** so containers inherit temporary credentials).
* [AISStream.io](https://aisstream.io/) API key.
* Databricks Free Edition workspace with Unity Catalog (`maritime` catalog, `raw`/`bronze`/`silver`/`gold` schemas, `ais_landing` & `checkpoints` volumes) and a Personal Access Token (PAT).
* Power BI Desktop (Windows) for interactive visualization.

### 1. Clone & Configure Environment Variables
```bash
git clone [https://github.com/](https://github.com/)<your-username>/maritime-port-radar.git
cd maritime-port-radar
cp .env.example .env
nano .env
```

Populate `.env` with your credentials:
```env
# AISStream WebSocket
AISSTREAM_API_KEY=your_aisstream_api_key

# AWS S3 (Auth handled via EC2 IAM Role — no static AWS keys required)
S3_BUCKET=your-s3-raw-bucket-name
AWS_DEFAULT_REGION=us-east-1

# Alerting Webhook (Optional: Discord / Telegram)
ALERT_WEBHOOK_URL=[https://discord.com/api/webhooks/](https://discord.com/api/webhooks/)...

# Databricks Unity Catalog & Jobs API
DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
DATABRICKS_TOKEN=dapi_your_personal_access_token
DATABRICKS_JOB_ID=your_databricks_job_id

# Airflow 3
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=your_secure_password
```

### 2. Launch the Streaming & Orchestration Stack on EC2
```bash
docker compose up -d --build
docker compose ps
```

Verify live telemetry ingestion and S3 Parquet compaction:
```bash
# Confirm WebSocket compression & ship throughput
docker compose logs --tail 20 ais-producer

# Confirm live geofenced queue counts & S3 Parquet flushes
docker compose logs --tail 20 ais-consumer
```

Open the Airflow 3 UI at `http://<EC2_PUBLIC_IP>:8080` (ensure Security Group inbound port `8080` is restricted to `My IP`), unpause **`maritime_hourly_lakehouse_bridge`**, and trigger a test run.

### 3. Deploy Databricks Medallion Job
1. Import `databricks/01_bronze_ingest.py`, `02_silver_transform.py`, and `03_gold_star_schema.py` into your Databricks workspace.
2. Create a 3-task Serverless Workflow named **`Maritime_Port_Radar_Medallion`** chaining `bronze_ingest` → `silver_transform` → `gold_star_schema`.
3. Copy the resulting Job ID into `DATABRICKS_JOB_ID` in `.env` and restart Airflow containers.

### 4. Connect Power BI Desktop
1. Open `powerbi/maritime-port-radar-powerbi.pbix` (or connect fresh via **Get Data → Azure Databricks** using your Serverless SQL Warehouse Server Hostname and HTTP Path in **Import Mode**).
2. Enable Map visuals under **File → Options and settings → Options → Global → Security → Use Map and Filled Map visuals**.
3. Click **Home → Refresh** to pull the latest Gold tables.

### 5. Safe EC2 Shutdown & Restart (Cost Control)
Always stop containers gracefully before stopping EC2 so Kafka and Airflow's PostgreSQL flush cleanly to disk:
```bash
# Graceful stop (do NOT use `docker compose down -v`)
docker compose stop
```
Then select **Instance state → Stop instance** in AWS EC2 (hourly compute drops to `$0/hr`). When restarting later, start the EC2 instance, update your Security Group `My IP` if needed, and run:
```bash
cd ~/maritime-port-radar
docker compose start
docker compose ps
```

---


## 🔮 Future Enhancements

* **Berth ETA Prediction:** Train an ML model on historical `silver_vessel_dwell_sessions` + ship dimensions + weather feeds to predict expected waiting time when a vessel enters anchorage.
* **Data Quality Gates:** Add Great Expectations / Databricks Lakehouse Monitoring checks between Bronze and Silver for GPS drift and ingestion lag alerts.
* **Infrastructure as Code (IaC):** Provision the EC2 instance, IAM role, Security Groups, and S3 bucket via Terraform.

---

## 👤 Author

**Durgesh Borole**  
*B.Tech in Computer Science | PGCP-BDA (Big Data Analytics)*  
[LinkedIn](https://linkedin.com/in/durgeshborole) • [GitHub](https://github.com/durgeshborole)
