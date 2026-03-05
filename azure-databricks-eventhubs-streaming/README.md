# Azure Event Hubs + Spark Structured Streaming → Delta Lake (Bronze/Silver/Gold)

This repository demonstrates a **streaming** pipeline aligned to **Azure Databricks** patterns:
- Ingest events from **Azure Event Hubs** (production)
- Optional **local Kafka** mode for testing
- Write to Delta **Bronze** (raw), **Silver** (clean), and **Gold** (aggregates)

## Tech
- PySpark Structured Streaming
- Delta Lake
- Azure Event Hubs (Kafka-compatible endpoint) OR local Kafka
- GitHub Actions

## Local quickstart (Kafka mode)
1) Start Kafka locally (Docker):
```bash
docker compose up -d
```

2) Create venv and install deps:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

3) Produce sample events:
```bash
python tools/produce_events_kafka.py
```

4) Run streaming job (writes Delta tables under ./lakehouse):
```bash
python -m src.run_streaming --mode kafka --out ./lakehouse
```

## Azure Event Hubs mode (Databricks)
In Azure Databricks, use Event Hubs connection string and configure:
- `bootstrap.servers`
- `sasl.jaas.config`
- `security.protocol=SASL_SSL`
- `sasl.mechanism=PLAIN`

See `docs/eventhubs_setup.md`.

---
Author: Madhav Gadupudi (GitHub: madhav0616)
