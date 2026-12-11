from datetime import datetime, timezone

from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(
    dag_id="iot_hdf5_to_kafka",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["iot", "kafka", "spark"],
)
def iot_hdf5_to_kafka():
    replay = BashOperator(
        task_id="replay_vehicle06_journey",
        bash_command=(
            "python /opt/iot-pipeline/src/producers/producer_hdf5_to_kafka_fast.py "
            "--file '/opt/iot-data/OnboardEU/Y617_3285050.h5' "
            "--dataset '/vehicle06/0000' "
            "--max-events 0 "
            "--speed 10 "
            "--chunk-rows 4096 "
            "--bootstrap-servers iot-kafka:19092 "
            "--topic sensor.raw"
        ),
    )

    wait_for_spark = BashOperator(
        task_id="wait_for_spark_stream",
        bash_command="sleep 60",
    )

    build_windowed_kpis = BashOperator(
        task_id="build_gold_windowed_kpis",
        bash_command="python /opt/iot-pipeline/src/batch/build_gold_windowed_kpis.py",
    )

    replay >> wait_for_spark >> build_windowed_kpis


iot_hdf5_to_kafka()
