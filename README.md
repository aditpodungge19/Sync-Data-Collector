# 🔄 Distributed Multi-Site InfluxDB Sync & Relational Sync Pipeline

[![Python](https://img.shields.io/badge/python-3.10%2B-blue.svg?style=flat-square)](https://www.python.org/)
[![InfluxDB](https://img.shields.io/badge/InfluxDB-2.x-orange.svg?style=flat-square)](https://www.influxdata.com/)
[![Prisma](https://img.shields.io/badge/Prisma-Client-teal.svg?style=flat-square)](https://prisma.io)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B-blue.svg?style=flat-square)](https://www.postgresql.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)](LICENSE)

A robust, enterprise-grade, object-oriented data synchronization pipeline. It dynamically aggregates time-series monitoring data from multiple edge InfluxDB instances to a centralized InfluxDB server, and synchronously streams unified events into a relational PostgreSQL database via a Prisma-powered background sync worker.

---

## 🏗️ System Architecture

The pipeline consists of three primary modules:
1. **Multi-Site Collector**: Runs continuous adaptive polling to sync time-series data from edge InfluxDB sites (e.g., `SITE_A`, `SITE_B`) to target buckets in a Central InfluxDB Server.
2. **Relational Database Sync Worker**: Queries the Central InfluxDB, processes the time-series metric documents, maps them to relational models, and upserts them into a PostgreSQL database using Prisma ORM.
3. **Observability Engine**: Periodically updates sync health and bucket throughput, publishing stats to an MQTT Broker.

```mermaid
graph TB
    %% Nodes
    subgraph Edge Sites
        site_a[("Edge Site A<br>(InfluxDB Local)")]
        site_b[("Edge Site B<br>(InfluxDB Local)")]
        site_c[("Edge Site C<br>(InfluxDB Local)")]
    end

    subgraph Synchronization Hub [App Engine / Docker Containers]
        collector_engine["⚡ Multi-Site Collector Engine<br>(InfluxManager / DataSyncer)"]
        prisma_worker["🔄 Relational Database Sync Worker<br>(PrismaSyncWorker)"]
        mqtt_reporter["📡 MQTT Observability Client"]
    end

    subgraph Central Storage Layer
        central_influx[("Central InfluxDB Server<br>(Aggregated Buckets)")]
        postgres_db[("PostgreSQL Database<br>(Relational Storage)")]
    end

    mqtt_broker["Broker MQTT"]

    %% Data Flow Connections
    site_a -- "Pull raw metrics" --> collector_engine
    site_b -- "Pull raw metrics" --> collector_engine
    site_c -- "Pull raw metrics" --> collector_engine

    collector_engine -- "Batch push to site-specific buckets" --> central_influx
    
    central_influx -- "Query aggregated data" --> prisma_worker
    prisma_worker -- "ORM mapping & batch upsert" --> postgres_db
    
    collector_engine -- "Publish status metrics" --> mqtt_reporter
    mqtt_reporter -- "Sync status MQTT events" --> mqtt_broker

    %% Style classes
    classDef storage fill:#2a2b36,stroke:#f06292,stroke-width:2px,color:#fff;
    classDef process fill:#1e293b,stroke:#38bdf8,stroke-width:2px,color:#fff;
    classDef edge fill:#1e293b,stroke:#a855f7,stroke-width:2px,color:#fff;
    classDef broker fill:#124,stroke:#34d399,stroke-width:1px,color:#fff;
    
    class central_influx,postgres_db storage;
    class collector_engine,prisma_worker,mqtt_reporter process;
    class site_a,site_b,site_c edge;
    class mqtt_broker broker;
```

---

## 🌟 Key Features

* **🔄 Multi-Tenant Edge Collection**: Connects to arbitrary numbers of distributed edge InfluxDB servers concurrently.
* **📈 Dynamic Bucket Topology Discovery**: Automatically discovers available local metrics buckets on each edge server and provisions matching target storage on the central server.
* **⚡ Parallel Multi-Threaded Syncing**: Executes data syncing concurrently using custom thread pools to prevent synchronization bottlenecks.
* **🛡️ Connection Resiliency**: Automatic reconnection retry mechanism featuring exponential backoff with randomized jitter.
* **🎛️ Dynamic Adaptive Polling**: Modulates polling frequency based on data activity and traffic (polling ranges between 5 seconds to 2 minutes depending on load).
* **📐 Prisma-Powered Relational Mapping**: Extracts raw time-series measurements and transforms them into relational schemas (`location`, `pod`, `user`, `session`, `songs`, etc.) inside PostgreSQL.
* **📡 Real-time Monitoring**: Publishes detailed execution reports to an MQTT broker for metrics dashboards.

---

## ⚙️ Configuration Setup

Configure your variables by copying `.env.example` to `.env`:

```bash
cp .env.example .env
```

### Environment Variable Guide

```env
# ==============================================================================
# CENTRAL INFLUXDB CONNECTION
# ==============================================================================
INFLUXDB_CENTRAL_URL=http://localhost:8086
INFLUXDB_CENTRAL_TOKEN=your-central-influxdb-token
INFLUXDB_CENTRAL_ORG=mainorg

# ==============================================================================
# EDGE SITE SERVERS (Local Source InfluxDB Instances)
# Configure variables dynamically: SERVER_<SITE_ID>_URL, _TOKEN, _ORG, _BUCKET
# ==============================================================================
SERVER_SITE_A_URL=http://10.10.10.14:8086
SERVER_SITE_A_TOKEN=your-edge-site-a-token
SERVER_SITE_A_ORG=org_site_a
SERVER_SITE_A_BUCKET=site_a_monitoring

SERVER_SITE_B_URL=http://10.10.10.30:8086
SERVER_SITE_B_TOKEN=your-edge-site-b-token
SERVER_SITE_B_ORG=org_site_b
SERVER_SITE_B_BUCKET=site_b_monitoring
SERVER_SITE_B_BUCKET_2=site_b_power

# ==============================================================================
# CENTRAL SERVER TARGET BUCKETS
# Target bucket names where Edge Site data is unified on the Central Server
# ==============================================================================
CENTRAL_SITE_A_BUCKET_MONITORING=SITE-A-Monitoring
CENTRAL_SITE_B_BUCKET_MONITORING=SITE-B-Monitoring
CENTRAL_SITE_B_BUCKET_POWER=SITE-B-Power
CENTRAL_SITE_C_BUCKET_MONITORING=SITE-C-Monitoring
CENTRAL_SITE_C_BUCKET_POWER=SITE-C-Power

# ==============================================================================
# RELATIONAL DATABASE (POSTGRESQL & PRISMA)
# ==============================================================================
DATABASE_URL="postgresql://postgres:password@localhost:5432/myrelationaldb?schema=public"

# ==============================================================================
# MQTT OBSERVABILITY
# ==============================================================================
MQTT_HOST=localhost
MQTT_PORT=1883
MQTT_USER=mqtt_user
MQTT_PASS=mqtt_password
MQTT_CLIENT_ID=sync-pipeline-daemon
```

---

## 🛠️ Installation & Execution

### Prerequisites
* Python 3.10+
* Docker & Docker Compose (for running PostgreSQL & InfluxDB locally)
* Node.js (for running optional Prisma CLI tasks)

### Step-by-Step Installation

1. **Clone the Repository & Navigate**
   ```bash
   git clone <repository-url>
   cd collector-data-regenesis
   ```

2. **Initialize Python Virtual Environment**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

3. **Install Core Dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Initialize Prisma Client**
   Initialize the database schema migrations and generate the python client:
   ```bash
   # Apply database migrations
   npx prisma migrate dev --name init
   
   # Generate python client
   npx prisma generate
   ```

5. **Start Infrastructure Services** (Postgres, InfluxDB, MQTT Broker)
   ```bash
   docker-compose up -d
   ```

---

## 🚀 Usage Guide

### Test Connection & Configurations
Run the connection test tool to verify all edge nodes are reachable:
```bash
python3 test_influx_connections.py
```

### Start the Collector & DB Sync Worker Daemon
Run the main app process. This starts both the time-series synchronizer and the PostgreSQL database relational sync worker thread:
```bash
python3 app.py
```

### Core Commands

| Command | Action |
|---|---|
| `python3 app.py status` | Display connection status of configured site servers. |
| `python3 app.py discover` | Automatically list and register all discovered buckets on site servers. |
| `python3 app.py info <SITE_ID> <bucket>` | Retrieve stats, details, and sample data for a specific site bucket. |
| `python3 app.py collect <SITE_ID> <bucket> --start-time -24h` | Trigger a manual synchronization run from a specific time-window. |

---

## 📂 Codebase Structure

```
.
├── app.py                     # Main application entry point & worker manager
├── docker-compose.yml         # Dev database & broker orchestrator
├── prisma/                    # Relational database models & migrations
│   └── schema.prisma          # Database schema configurations
├── prismaSync/                # Prisma Relational Synchronizer Module
│   ├── env_config.py          # Dynamic environment configuration loader
│   ├── prisma_client.py       # Async Prisma context provider
│   ├── prisma_sync_worker.py  # Periodic sync routine worker thread
│   └── sync_service.py        # Business logic for mapping time-series -> relational tables
├── utils/                     # Time-series collection & utility modules
│   ├── collector.py           # DataSyncer engine for processing batch chunks
│   ├── influx_manager.py      # Core connection & bucket orchestrator
│   └── mqtt_utils.py          # MQTT publisher client
└── test_influx_connections.py # Network test utility
```

---

## 🧩 InfluxDB to Relational Database Flow

The `PrismaSyncWorker` transforms document-style flat time-series records from the Central InfluxDB Server to schema-validated relational tables in PostgreSQL:

```
[InfluxDB Point] -> Time, Measurement, Field, Value
                         |
                         v (Mapped via prismaSync/sync_service.py)
[Postgres Models]
   ├── location (Parsed from points location metadata)
   ├── pod      (Registered active hardware pod/node identification)
   ├── user     (Mapped from user identification tokens in payload)
   └── session  (Relational events with foreign keys linking user, pod, and location)
```

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
