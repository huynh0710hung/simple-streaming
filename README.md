# Simple Streaming

A local, Docker-composed streaming data pipeline: a Python producer generates fake clickstream events into Kafka, Flink consumes and filters them in real time, and the results land as Apache Iceberg tables on MinIO (S3-compatible storage). Trino queries the Iceberg tables, and Superset visualizes the results in dashboards.

## Architecture

![Architecture](demo/architecture.png)

| Service | Role |
|---|---|
| **Producer** | Python script using `faker` + `confluent_kafka` to generate fake clickstream events (page views, purchases, etc.) onto a Kafka topic. |
| **Kafka** | Single-node KRaft broker (no Zookeeper) holding the `clickstream` topic. |
| **Kafka UI** | Web UI for inspecting Kafka topics/messages (`localhost:9021`). |
| **Flink** | JobManager + TaskManager. Consumes from Kafka via SQL, filters the stream, and writes results into an Iceberg table. State backend is RocksDB with incremental checkpoints. |
| **Iceberg REST catalog** | Tracks Iceberg table metadata (schema, snapshots, manifests) for the warehouse. |
| **MinIO** | S3-compatible object storage holding the actual Iceberg data/metadata files (`localhost:9001` console). |
| **Trino** | Distributed SQL engine querying the Iceberg tables directly via the REST catalog (`localhost:8080`). |
| **Superset** | BI dashboarding tool, connects to Trino to visualize the data (`localhost:8088`). |

## Prerequisites

- Docker Desktop (with Compose v2)
- A few GB of free RAM — Flink + Kafka + Superset together are not lightweight

## Running it

```bash
docker compose up -d
```

This builds and starts every service. On startup:

1. `kafka` comes up and `producer` starts streaming fake events into the `clickstream` topic.
2. `minio` comes up; `mc` creates the `warehouse` bucket (idempotent — safe to restart without wiping existing data).
3. `jobmanager`/`taskmanager` come up (built with the Kafka/Iceberg/S3 connector jars baked in).
4. `iceberg-rest` comes up and exposes the REST catalog.
5. `sql-client` runs [`flink/clickstream-filtering.sql`](flink/clickstream-filtering.sql) once, which creates the Iceberg catalog/table and submits a streaming `INSERT INTO ... SELECT` job to the Flink cluster, then stays idle. The actual job keeps running on `jobmanager`/`taskmanager` independently after that.
6. `trino` and `superset` come up, ready to query/visualize.

Useful UIs once everything is healthy:

| UI | URL |
|---|---|
| Flink dashboard | http://localhost:18081 |
| Kafka UI | http://localhost:9021 |
| MinIO console | http://localhost:9001 |
| Trino | http://localhost:8080 |
| Superset | http://localhost:8088 |

Check the streaming job is alive:

```bash
curl -s http://localhost:18081/jobs/overview
```

## Connecting Superset to the data

Superset queries through Trino, not Flink/MinIO directly:

1. Log into Superset (`http://localhost:8088`) with the admin credentials set via `ADMIN_USERNAME`/`ADMIN_PASSWORD` env vars.
2. **Settings → Database Connections → + Database**, search for `Trino` (or pick "Other" if it's not in the curated list), and use:
   ```
   trino://admin@trino:8080/iceberg
   ```
3. **Data → Datasets → + Dataset** — schema `db`, table `clickstream_sink`.
4. Build charts/dashboards from there.

## Stopping / restarting

```bash
docker compose stop          # stop everything, keep containers + data
docker compose stop producer # stop just the data generator, keep the rest running
docker compose up -d         # resume
docker compose down          # stop and remove containers (MinIO data persists via its named volume)
```

MinIO data is persisted in the `minio_data` named volume, so it survives `docker compose down`. The `mc` bucket-init step is idempotent and won't wipe existing data on restart.

