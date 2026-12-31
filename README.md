# Real-Time Stockout Early Warning Pipeline

A streaming data pipeline that warns an online retailer when products are running low. It replays historical retail transactions as a live stream, tracks stock per product, raises alerts and shows the results on a dashboard. Everything runs in Docker with open source tools.

> Orders come from a historical dataset. Starting stock (200 units), restocks (300 units, 2 days after stock reaches 50) are **simulated**.

## Architecture

```mermaid
flowchart LR
    D[(Online Retail II)] --> R[replay.py]
    R --> K[[Kafka: orders, returns, restocks]]
    K --> C[(ClickHouse)]
    K --> F[Flink SQL]
    K --> A[Archiver]
    A --> S[(SeaweedFS)]
    F --> AL[[Kafka: alerts]]
    AL --> N[Notifier]
    AL --> C
    G[Dagster] <--> C
    C --> SU[Superset]
```

## Data flow

| Flow | Path | What happens |
|---|---|---|
| Ingestion | replayer → Kafka → ClickHouse | Events are keyed by product ID and stored in `retail.events` |
| Alerting | Kafka → Flink → `alerts` → notifier | Duplicates are dropped; an alert is raised at 50 units or fewer |
| Analytics | ClickHouse → Superset; Dagster beside it | Superset reads live stock views; Dagster saves a snapshot and runs a quality check every 5 minutes |
| Archive | Kafka → archiver → SeaweedFS | Raw events saved as JSONL files |

## Tech stack

Apache Kafka, Apache Flink, ClickHouse, Dagster, Apache Superset, SeaweedFS, Kafka UI, Python, Docker Compose.

## Folder structure

```
stockout-pipeline/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── README.md
├── archiver/         # Kafka to SeaweedFS
├── data/             # dataset (not committed)
├── flink/            # Dockerfile, stockout.sql
├── notifier/         # low stock messages
├── orchestration/    # Dagster asset, check, schedule
├── producer/         # replay.py
├── sql/              # 01_raw, 02_marts, 03_alerts
└── superset/         # image with ClickHouse driver
```

## How to run

Requirements: Docker with Compose, Python 3 with `venv`, and about 16 GB of RAM.

1. Copy `.env.example` to `.env` and set your own values.
2. Download [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) and put `online_retail_II.xlsx` in `data/`.
3. Start the services and create the topics:

```bash
docker compose up -d --build

for t in orders returns restocks; do
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --create --if-not-exists --topic $t --partitions 3
done
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --create --if-not-exists --topic alerts --partitions 1
```

4. Create the ClickHouse tables and views:

```bash
for f in sql/*.sql; do
  docker compose exec -T clickhouse sh -c \
    'clickhouse-client --user retail --password "$CLICKHOUSE_PASSWORD" --multiquery' < $f
done
```

5. Set up Superset:

```bash
docker compose exec superset superset db upgrade
docker compose exec superset superset fab create-admin --username admin \
  --firstname Admin --lastname User --email admin@example.com --password YOUR_PASSWORD
docker compose exec superset superset init
```

Then add the database `clickhousedb://retail:YOUR_PASSWORD@clickhouse:8123/retail` and create the charts.

6. Submit the Flink job and start the replay:

```bash
docker compose exec flink-jobmanager ./bin/sql-client.sh -f /opt/flink/sql/stockout.sql

python3 -m venv .venv && source .venv/bin/activate
pip install pandas openpyxl confluent-kafka
python producer/replay.py
```

| Interface | Address |
|---|---|
| Superset | http://localhost:8088 |
| Dagster | http://localhost:3001 |
| Flink | http://localhost:8081 |
| Kafka UI | http://localhost:8085 |
| SeaweedFS files | http://localhost:8888/buckets/raw/ |

## Reliability test

The Flink TaskManager was killed during a replay. The job restored from a checkpoint (30-second interval) and continued. Stock values for three sampled products matched between ClickHouse and the alerts topic.

## Limitations and next steps

- Single-node setup without high availability; a JobManager restart needs a manual resubmit or restore.
- Alerts use a fixed stock limit, not the sales rate.
- The notifier writes to the log and keeps its state in memory.
- The archiver can save some events twice after a crash.
- No TLS; SeaweedFS has no authentication. For local use only.
- Automated tests and a dead-letter topic are not yet implemented.

## Data credit

Chen, D. *Online Retail II*, UCI Machine Learning Repository, licensed under CC BY 4.0.
