"""
Airflow DAG: trigger OpenMetadata metadata ingestion via metadata CLI in a
Kubernetes pod (KubernetesPodOperator) OR document UI-based schedule.

This DAG is optional — many clusters already run OM ingestion with its own
scheduler. Enable only if you have KubernetesPodOperator + an ingestion image.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable

DEFAULT_ARGS = {
    "owner": "lakehouse-demo",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Soft-optional import so DAG file does not break clusters without cncf.kubernetes
try:
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    HAS_K8S = True
except Exception:  # noqa: BLE001
    HAS_K8S = False

with DAG(
    dag_id="lakehouse_openmetadata_ingest",
    description="Optional: run OpenMetadata ingest jobs in a K8s pod",
    default_args=DEFAULT_ARGS,
    schedule_interval="@daily",
    start_date=datetime(2024, 10, 1),
    catchup=False,
    tags=["lakehouse", "openmetadata"],
) as dag:
    if HAS_K8S:
        om_image = Variable.get(
            "om_ingestion_image",
            default_var="docker.getcollate.io/openmetadata/ingestion:1.4.0",
        )
        KubernetesPodOperator(
            task_id="ingest_postgres",
            name="om-ingest-postgres",
            namespace=Variable.get("om_namespace", default_var="openmetadata"),
            image=om_image,
            cmds=["metadata", "ingest", "-c", "/configs/postgres_retail.yaml"],
            get_logs=True,
            is_delete_operator_pod=True,
            # Mount configs via a ConfigMap volume in your deployment values
        )
    else:
        from airflow.operators.bash import BashOperator

        BashOperator(
            task_id="print_om_instructions",
            bash_command=(
                'echo "Install apache-airflow-providers-cncf-kubernetes '
                'or run scripts/openmetadata_ingest.sh manually."'
            ),
        )
