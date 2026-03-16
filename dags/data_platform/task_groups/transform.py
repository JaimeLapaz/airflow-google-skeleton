from __future__ import annotations

from airflow.decorators import task_group
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)
from airflow.providers.google.cloud.sensors.dataform import (
    DataformWorkflowInvocationStateSensor,
)
from google.cloud.dataform_v1beta1.types import WorkflowInvocation

from data_platform.specs import PipelineSpec


@task_group(group_id="transform")
def build_transform_group(spec: PipelineSpec):
    if not spec.transform.repository_id:
        raise ValueError("transform.repository_id es obligatorio")

    compile_result = DataformCreateCompilationResultOperator(
        task_id="compile",
        project_id=spec.gcp.project_id,
        region=spec.gcp.region,
        repository_id=spec.transform.repository_id,
        compilation_result={
            "git_commitish": spec.transform.git_commitish,
        },
        gcp_conn_id=spec.gcp.gcp_conn_id,
        impersonation_chain=spec.gcp.impersonation_chain,
    )

    invoke = DataformCreateWorkflowInvocationOperator(
        task_id="invoke",
        project_id=spec.gcp.project_id,
        region=spec.gcp.region,
        repository_id=spec.transform.repository_id,
        workflow_invocation={
            "compilation_result": "{{ ti.xcom_pull(task_ids='transform.compile')['name'] }}",
            "invocation_config": {
                "included_tags": list(spec.transform.included_tags),
                **spec.transform.invocation_config,
            },
        },
        asynchronous=True,
        gcp_conn_id=spec.gcp.gcp_conn_id,
        impersonation_chain=spec.gcp.impersonation_chain,
    )

    wait = DataformWorkflowInvocationStateSensor(
        task_id="wait_transform",
        project_id=spec.gcp.project_id,
        region=spec.gcp.region,
        repository_id=spec.transform.repository_id,
        workflow_invocation_id=(
            "{{ ti.xcom_pull(task_ids='transform.invoke')['name'].split('/')[-1] }}"
        ),
        expected_statuses={WorkflowInvocation.State.SUCCEEDED},
        failure_statuses={
            WorkflowInvocation.State.FAILED,
            WorkflowInvocation.State.CANCELLED,
            WorkflowInvocation.State.CANCELING,
        },
        gcp_conn_id=spec.gcp.gcp_conn_id,
        impersonation_chain=spec.gcp.impersonation_chain,
    )

    compile_result >> invoke >> wait
