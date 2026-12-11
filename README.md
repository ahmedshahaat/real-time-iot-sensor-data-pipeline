# Real-Time IoT Sensor Data Pipeline

A local, end-to-end data pipeline for replaying railway sensor journeys from HDF5, streaming them through Kafka and Spark, storing clean Parquet layers, and exploring journey KPIs in Apache Superset.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the data-flow diagram and layer descriptions.

```text
HDF5 -> Python producer -> Kafka (`sensor.raw`) -> Spark Structured Streaming
                                              -> Bronze / Silver / Gold / Quarantine Parquet
Silver Parquet -> Spark batch KPI job -> Gold windowed Parquet -> Superset + DuckDB
Airflow coordinates the replay and KPI refresh.
```

## Repository layout

```text
src/
  producers/       HDF5-to-Kafka producers
  streaming/       Spark Kafka streaming applications
  batch/           Windowed KPI aggregation
scripts/inspection/ HDF5, Kafka, and Parquet inspection helpers
airflow/
  dags/            Airflow orchestration DAG
  docker-compose.yaml
infra/
  kafka/           Kafka broker Compose configuration
  superset/        DuckDB-enabled image and data-mount override
docs/              Architecture and project notes
```

Runtime data, checkpoints, Python environments, secrets, and the upstream Superset source checkout are intentionally excluded from Git.

## Requirements

- Docker Desktop with the Linux container engine and Docker Compose
- Python 3.12+ for running the producer locally
- The HDF5 dataset used by the DAG, stored at `OnboardEU/Y617_3285050.h5` under your local dataset folder
- Apache Superset source checkout for its bundled development Compose file (kept outside this repository)

Install local producer dependencies with:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Configure and run

1. Copy `airflow/.env.example` to `airflow/.env`. Set `IOT_PROJECT_ROOT` to this checkout's absolute Windows path and `IOT_DATA_HOST_DIR` to the folder containing `OnboardEU`. Generate a Fernet key with:

   ```powershell
   docker run --rm apache/airflow:3.4.0 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

   Put the generated value in `FERNET_KEY`. Keep `airflow/.env` private.

2. From the repository root, initialize and start Airflow:

   ```powershell
   docker compose --env-file airflow/.env -f airflow/docker-compose.yaml up airflow-init
   docker compose --env-file airflow/.env -f airflow/docker-compose.yaml up -d
   ```

   This creates the `airflow_default` network used by Kafka and Spark.

3. Start Kafka on that network:

   ```powershell
   docker compose -f infra/kafka/compose.yaml up -d
   ```

   Kafka is available from Windows at `localhost:9092` and from project containers at `iot-kafka:19092`.

4. In Airflow at `http://localhost:8080`, trigger `iot_hdf5_to_kafka`. The DAG sends the full configured HDF5 journey, waits for the streaming job, and rebuilds `data/native_final_clean/gold_windowed`.

5. To run Superset, clone Apache Superset 6.0.0 into the ignored local `superset/` folder, then start it with the project override:

   ```powershell
   git clone --depth 1 --branch 6.0.0 https://github.com/apache/superset.git superset
   docker compose --env-file airflow/.env -f superset/docker-compose-image-tag.yml -f infra/superset/compose.override.yaml up -d
   ```

   The override builds `duckdb-engine` into the image and mounts this project's `data/` read-only at `/app/iot-data`. In Superset, configure DuckDB to read:

   ```sql
   SELECT *
   FROM read_parquet('/app/iot-data/native_final_clean/gold_windowed/*.parquet');
   ```

The project dashboard, its three charts, the DuckDB dataset, and database definition are exported in [exports/superset/iot_railway_track_monitoring.zip](exports/superset/iot_railway_track_monitoring.zip). Import that archive into a Superset instance with DuckDB support and the Parquet data mount configured. Superset users, query history, and other metadata remain in the local metadata database and are not part of this export.

## Stop the services

From the repository root:

```powershell
docker compose -f infra/kafka/compose.yaml stop
docker compose --env-file airflow/.env -f airflow/docker-compose.yaml stop
docker compose --env-file airflow/.env -f superset/docker-compose-image-tag.yml -f infra/superset/compose.override.yaml stop
```

The Compose `stop` commands preserve containers and volumes; use `down` only when you intend to remove the containers.