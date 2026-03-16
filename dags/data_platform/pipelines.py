from __future__ import annotations

from datetime import datetime

from data_platform.specs import (
    DagConfig,
    GcpConfig,
    IngestNodeSpec,
    IngestSpec,
    PipelineSpec,
    QualitySpec,
    TransformSpec,
)


PIPELINES = [
    PipelineSpec(
        dag=DagConfig(
            dag_id="pl_sales_daily",
            schedule="0 5 * * *",
            start_date=datetime(2024, 1, 1),
            tags=("sales", "daily", "google", "skeleton"),
        ),
        gcp=GcpConfig(
            project_id="your-project-id",
            region="europe-west1",
        ),
        ingest=IngestSpec(
            enabled=True,
            nodes=(
                IngestNodeSpec(
                    id="crm_master",
                    engine="cloud_run",
                    config={
                        "job_name": "extract-crm-master",
                        "overrides": {
                            "container_overrides": [
                                {
                                    "name": "main",
                                    "args": ["--domain=crm_master"],
                                }
                            ]
                        },
                    },
                ),
                IngestNodeSpec(
                    id="erp_master",
                    engine="dataproc_batch",
                    config={
                        "batch": {
                            "pyspark_batch": {
                                "main_python_file_uri": "gs://your-code-bucket/jobs/erp_master.py",
                                "args": ["--domain=erp_master"],
                            },
                            "runtime_config": {"version": "2.2"},
                        }
                    },
                ),
                IngestNodeSpec(
                    id="customers",
                    engine="bq_load",
                    depends_on=("crm_master", "erp_master"),
                    config={
                        "source_uris": ("gs://your-landing-bucket/customers/*.avro",),
                        "target": "your-project-id:raw.customers",
                        "source_format": "AVRO",
                    },
                ),
                IngestNodeSpec(
                    id="orders",
                    engine="bq_load",
                    depends_on=("crm_master", "erp_master"),
                    config={
                        "source_uris": ("gs://your-landing-bucket/orders/*.avro",),
                        "target": "your-project-id:raw.orders",
                        "source_format": "AVRO",
                    },
                ),
                IngestNodeSpec(
                    id="products",
                    engine="cloud_run",
                    depends_on=("crm_master", "erp_master"),
                    config={
                        "job_name": "extract-products",
                        "overrides": {
                            "container_overrides": [
                                {
                                    "name": "main",
                                    "args": ["--domain=products"],
                                }
                            ]
                        },
                    },
                ),
            ),
        ),
        transform=TransformSpec(
            enabled=True,
            repository_id="analytics_repo",
            git_commitish="main",
            included_tags=("bronze_sales", "silver_sales", "gold_sales"),
        ),
        quality=QualitySpec(
            enabled=True,
            data_scan_ids=("dq_sales_gold",),
        ),
    ),
    PipelineSpec(
        dag=DagConfig(
            dag_id="pl_extract_only_demo",
            schedule=None,
            start_date=datetime(2024, 1, 1),
            tags=("demo", "extract-only"),
        ),
        gcp=GcpConfig(
            project_id="your-project-id",
            region="europe-west1",
        ),
        ingest=IngestSpec(
            enabled=True,
            nodes=(
                IngestNodeSpec(
                    id="landing_demo",
                    engine="cloud_run",
                    config={
                        "job_name": "extract-demo",
                    },
                ),
            ),
        ),
        transform=TransformSpec(enabled=False),
        quality=QualitySpec(enabled=False),
    ),
]
