"""
Lakehouse Demo DAG 4: Upload local bronze clickstream/inventory partitions
(or sync from a staging PVC) into HPE Data Fabric, then refresh Dremio metadata.

Use this for the initial demo load and for daily file drops.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "lakehouse-demo",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

BUCKET = Variable.get("lakehouse_s3_bucket", default_var="lakehouse-demo")
S3_CONN = Variable.get("lakehouse_s3_conn", default_var="hpe_datafabric_s3")
# Mount sample-data into the Airflow worker, or point to a PVC path
LOCAL_BRONZE = Variable.get(
    "lakehouse_local_bronze_path",
    default_var="/opt/airflow/sample-data/lake/bronze",
)


with DAG(
    dag_id="lakehouse_bronze_files_ingest",
    description="Sync clickstream + inventory CSV bronze files to Data Fabric",
    default_args=DEFAULT_ARGS,
    schedule_interval="@daily",
    start_date=datetime(2024, 10, 1),
    catchup=False,
    tags=["lakehouse", "bronze", "files", "datafabric"],
) as dag:

    @task()
    def sync_directory(subdir: str) -> dict:
        s3 = S3Hook(aws_conn_id=S3_CONN)
        root = Path(LOCAL_BRONZE) / subdir
        if not root.exists():
            raise FileNotFoundError(
                f"Bronze path not found: {root}. "
                "Mount sample-data into workers or set Variable lakehouse_local_bronze_path."
            )
        uploaded = 0
        for path in sorted(root.glob("*.csv")):
            # Partition by date embedded in filename: *_YYYY-MM-DD.csv
            date_part = path.stem.split("_")[-1]
            key = f"bronze/{subdir}/dt={date_part}/{path.name}"
            s3.load_file(
                filename=str(path),
                key=key,
                bucket_name=BUCKET,
                replace=True,
            )
            uploaded += 1
            logger.info("Uploaded s3://%s/%s", BUCKET, key)
        return {"subdir": subdir, "files": uploaded}

    click = sync_directory.override(task_id="sync_clickstream")("clickstream")
    inv = sync_directory.override(task_id="sync_inventory")("inventory")

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="lakehouse_silver_dremio_transform",
        wait_for_completion=False,
    )

    [click, inv] >> trigger_silver
