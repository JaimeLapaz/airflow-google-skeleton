from __future__ import annotations

from airflow.decorators import task_group
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataplex import (
    DataplexGetDataQualityScanResultOperator,
    DataplexRunDataQualityScanOperator,
)
from airflow.providers.google.cloud.sensors.dataplex import (
    DataplexDataQualityJobStatusSensor,
)

from data_platform.specs import PipelineSpec


@task_group(group_id="quality")
def build_quality_group(spec: PipelineSpec):
    join = EmptyOperator(task_id="join_quality")

    for data_scan_id in sorted(spec.quality.data_scan_ids):
        run = DataplexRunDataQualityScanOperator(
            task_id=f"run_{data_scan_id}",
            project_id=spec.gcp.project_id,
            region=spec.gcp.region,
            data_scan_id=data_scan_id,
            asynchronous=True,
            gcp_conn_id=spec.gcp.gcp_conn_id,
            impersonation_chain=spec.gcp.impersonation_chain,
        )

        wait = DataplexDataQualityJobStatusSensor(
            task_id=f"wait_{data_scan_id}",
            project_id=spec.gcp.project_id,
            region=spec.gcp.region,
            data_scan_id=data_scan_id,
            job_id=f"{{{{ ti.xcom_pull(task_ids='quality.run_{data_scan_id}') }}}}",
            fail_on_dq_failure=spec.quality.fail_on_dq_failure,
            gcp_conn_id=spec.gcp.gcp_conn_id,
            impersonation_chain=spec.gcp.impersonation_chain,
        )

        result = DataplexGetDataQualityScanResultOperator(
            task_id=f"result_{data_scan_id}",
            project_id=spec.gcp.project_id,
            region=spec.gcp.region,
            data_scan_id=data_scan_id,
            job_id=f"{{{{ ti.xcom_pull(task_ids='quality.run_{data_scan_id}') }}}}",
            gcp_conn_id=spec.gcp.gcp_conn_id,
            impersonation_chain=spec.gcp.impersonation_chain,
        )

        run >> wait >> result >> join
