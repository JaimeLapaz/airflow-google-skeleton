from __future__ import annotations

from airflow.decorators import task_group
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator,
)
from airflow.providers.google.cloud.operators.dataflow import (
    DataflowStartFlexTemplateOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)

from data_platform.specs import IngestNodeSpec, PipelineSpec


def _gcs_uri_to_bucket_and_object(uri: str) -> tuple[str, str]:
    without_prefix = uri.replace("gs://", "", 1)
    bucket, _, obj = without_prefix.partition("/")
    return bucket, obj


def build_one_ingest_node(node: IngestNodeSpec, spec: PipelineSpec):
    common = {
        "gcp_conn_id": spec.gcp.gcp_conn_id,
        "impersonation_chain": spec.gcp.impersonation_chain,
    }

    if node.engine == "bq_load":
        source_uris = tuple(node.config.get("source_uris", ()))
        if not source_uris:
            raise ValueError(f"{node.id}: bq_load requiere source_uris")

        bucket, _ = _gcs_uri_to_bucket_and_object(source_uris[0])
        source_objects = [_gcs_uri_to_bucket_and_object(uri)[1] for uri in source_uris]

        return GCSToBigQueryOperator(
            task_id=node.id,
            bucket=bucket,
            source_objects=source_objects,
            destination_project_dataset_table=node.config["target"],
            source_format=node.config.get("source_format", "AVRO"),
            write_disposition=node.config.get("write_disposition", "WRITE_APPEND"),
            create_disposition=node.config.get(
                "create_disposition", "CREATE_IF_NEEDED"
            ),
            schema_object=node.config.get("schema_object"),
            **common,
        )

    if node.engine == "cloud_run":
        return CloudRunExecuteJobOperator(
            task_id=node.id,
            project_id=spec.gcp.project_id,
            region=spec.gcp.region,
            job_name=node.config["job_name"],
            overrides=node.config.get("overrides"),
            deferrable=node.config.get("deferrable", True),
            **common,
        )

    if node.engine == "dataproc_batch":
        return DataprocCreateBatchOperator(
            task_id=node.id,
            project_id=spec.gcp.project_id,
            region=spec.gcp.region,
            batch=node.config["batch"],
            batch_id=node.config.get("batch_id"),
            deferrable=node.config.get("deferrable", True),
            **common,
        )

    if node.engine == "dataflow_stream":
        return DataflowStartFlexTemplateOperator(
            task_id=node.id,
            project_id=spec.gcp.project_id,
            location=spec.gcp.region,
            body=node.config["body"],
            wait_until_finished=node.config.get("wait_until_finished", False),
            **common,
        )

    raise ValueError(f"Engine no soportado: {node.engine}")


@task_group(group_id="extract")
def build_ingest_group(spec: PipelineSpec):
    start = EmptyOperator(task_id="start_extract")
    end = EmptyOperator(task_id="end_extract")

    nodes = sorted(spec.ingest.nodes, key=lambda n: n.id)
    tasks_by_id = {node.id: build_one_ingest_node(node, spec) for node in nodes}

    for node in nodes:
        current = tasks_by_id[node.id]
        if not node.depends_on:
            start >> current
            continue
        for dependency_id in node.depends_on:
            tasks_by_id[dependency_id] >> current

    nodes_with_children = {dep for node in nodes for dep in node.depends_on}
    leaf_tasks = [
        tasks_by_id[node.id] for node in nodes if node.id not in nodes_with_children
    ]
    if leaf_tasks:
        for task in leaf_tasks:
            task >> end
