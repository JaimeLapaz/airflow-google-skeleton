from __future__ import annotations

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.empty import EmptyOperator

from data_platform.specs import PipelineSpec
from data_platform.task_groups.ingest import build_ingest_group
from data_platform.task_groups.quality import build_quality_group
from data_platform.task_groups.transform import build_transform_group


def build_dag(spec: PipelineSpec) -> DAG:
    with DAG(
        dag_id=spec.dag.dag_id,
        schedule=spec.dag.schedule,
        start_date=spec.dag.start_date,
        catchup=spec.dag.catchup,
        max_active_runs=spec.dag.max_active_runs,
        tags=list(spec.dag.tags),
        render_template_as_native_obj=True,
        default_args={
            "owner": "data-platform",
            "retries": 1,
        },
    ) as dag:
        start = EmptyOperator(task_id="start")
        end = EmptyOperator(task_id="end")

        phases = []

        if spec.ingest.enabled:
            phases.append(build_ingest_group(spec))

        if spec.transform.enabled:
            phases.append(build_transform_group(spec))

        if spec.quality.enabled:
            phases.append(build_quality_group(spec))

        if not phases:
            raise ValueError(f"{spec.dag.dag_id} no tiene fases activas")

        chain(start, *phases, end)

    return dag
