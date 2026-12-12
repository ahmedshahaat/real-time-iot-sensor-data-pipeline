# Real-Time IoT Sensor Data Pipeline

A local end-to-end pipeline that replays railway sensor data from HDF5, streams it through Kafka and Spark, stores Parquet layers, and visualizes journey KPIs in Apache Superset.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the data-flow diagram and processing stages.

```text
HDF5 -> Python producer -> Kafka (sensor.raw) -> Spark Structured Streaming
                                                -> Bronze / Silver / Gold / Quarantine Parquet
Silver Parquet -> Spark batch KPI job -> Gold windowed Parquet -> Superset + DuckDB
Airflow coordinates the replay and KPI refresh.
```

## Repository layout

```text
src/
  producers/        HDF5-to-Kafka producers
  streaming/        Spark Kafka streaming applications
  batch/            Windowed KPI aggregation
scripts/
  start-project.ps1 Start all services on Windows
  stop-project.ps1  Stop services while preserving their data
  inspection/       HDF5, Kafka, and Parquet helpers
airflow/            Airflow DAG, Compose file, and custom image
infra/kafka/        Kafka and Spark streaming Compose services
infra/superset/     DuckDB-enabled Superset image and data mount
exports/superset/   Dashboard, charts, dataset, and database export
docs/               Architecture and project notes
```

Local secrets, generated data, checkpoints, logs, Python environments, and the downloaded Superset source checkout stay out of Git.

## Run on a Windows computer

### One-time requirements

- Docker Desktop using the Linux container engine
- Git for Windows
- The default HDF5 journey sample is included at `dataset/OnboardEU/Y617_3285050.h5`
- Enough free disk space for the Docker images, Parquet output, and checkpoints

Download the complete OnboardEU dataset (25 HDF5 journeys, about 10.9 GB) from the [official Zenodo record](https://zenodo.org/records/16980643). This repository includes the default journey sample at dataset/OnboardEU/Y617_3285050.h5, which is enough to run the default DAG. The sample is unchanged and the dataset is licensed under CC BY 4.0; see dataset/OnboardEU/license.txt for attribution and dataset/OnboardEU/ for metadata.

If you download another journey, place it in this layout:

```text
<your data folder>\OnboardEU\Y617_3285050.h5
```

For example, if it is at `D:\IOT Sensor\OnboardEU\Y617_3285050.h5`, the data folder is `D:\IOT Sensor`.

### Start everything

Clone this repository, open PowerShell in its folder, and run:

```powershell
git clone https://github.com/ahmedshahaat/real-time-iot-sensor-data-pipeline.git
Set-Location .\real-time-iot-sensor-data-pipeline
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\scripts\start-project.ps1
```

The script uses the included sample by default. Pass `-DataRoot "D:\IOT Sensor"` if your HDF5 files are stored elsewhere. It creates local Airflow secrets, builds the Airflow image with its Python and Java dependencies, downloads the Superset Compose files, then starts Kafka, Spark streaming, Airflow, and Superset. First startup downloads/builds several large images and can take a while.

When startup finishes:

1. Open [Airflow](http://localhost:8080) and sign in with the local development account `airflow` / `airflow`.
2. Trigger the `iot_hdf5_to_kafka` DAG manually when you want to replay the complete journey. The data replay is not started automatically.
3. Open [Superset](http://localhost:8088). Import [the dashboard archive](exports/superset/iot_railway_track_monitoring.zip) once in Superset to restore the dashboard and its three charts. The dashboard has data after the Airflow run finishes.

The DAG replays the full configured HDF5 journey and refreshes the one-second Gold KPI output. Re-running it replays the journey again.

### Stop the project

From the repository folder, run:

```powershell
.\scripts\stop-project.ps1
```

This stops the project containers and preserves database volumes, Parquet output, checkpoints, and the source HDF5 file. It does not uninstall Docker Desktop.

## Run only the producer locally

For development outside Airflow, install Python 3.12+ and run:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

The Kafka producer scripts are under `src/producers/`.

## Dashboard export

The archive contains the IoT dashboard, its three charts, the DuckDB dataset, and database definition. Superset's users and metadata database are local to each installation and are not part of the archive. The project mounts generated data read-only into Superset at `/app/iot-data`.
