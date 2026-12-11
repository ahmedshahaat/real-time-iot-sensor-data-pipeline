# Architecture

```mermaid
flowchart LR
    H5[HDF5 journey] --> P[Python Kafka producer]
    P -->|sensor.raw| K[Kafka]
    K --> S[Spark Structured Streaming]
    S --> B[Bronze Parquet]
    S --> V[Silver cleaned Parquet]
    S --> G[Gold Parquet]
    S --> Q[Quarantine Parquet]
    V --> A[Batch one-second KPI job]
    A --> W[Gold windowed Parquet]
    W --> D[Superset with DuckDB]
    AF[Airflow DAG] -. triggers .-> P
    AF -. refreshes .-> A
```

## Processing stages

- **Producer:** replays one HDF5 journey as JSON events to the `sensor.raw` Kafka topic. Each replay receives its own `replay_id`.
- **Bronze:** records the Kafka input and source coordinates for traceability.
- **Silver:** parses and cleans sensor events, including clamping small negative speed noise.
- **Gold:** stores the streaming output produced by the native Spark pipeline.
- **Quarantine:** holds records that fail the event quality checks.
- **Gold windowed:** the batch job aggregates Silver events into one-second journey KPIs for visualization.
- **Airflow:** runs the HDF5 replay, allows time for Spark streaming to consume it, then rebuilds the windowed KPI output.
- **Superset:** reads the Parquet KPI files through DuckDB.

The current Airflow DAG is manually triggered and uses a 60-second wait before rebuilding Gold windowed output. The batch KPI task runs with PySpark inside the Airflow worker so it can use the same mounted project files on Windows Docker Desktop without a host-specific Docker socket path. Each trigger replays the full configured journey and creates a new `replay_id`.
