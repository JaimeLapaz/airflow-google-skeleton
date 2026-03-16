from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal


IngestEngine = Literal[
    "bq_load",
    "cloud_run",
    "dataproc_batch",
    "dataflow_stream",
]


@dataclass(frozen=True)
class GcpConfig:
    project_id: str
    region: str
    gcp_conn_id: str = "google_cloud_default"
    impersonation_chain: str | list[str] | None = None


@dataclass(frozen=True)
class DagConfig:
    dag_id: str
    schedule: str | None
    start_date: datetime
    catchup: bool = False
    max_active_runs: int = 1
    tags: tuple[str, ...] = ()


@dataclass(frozen=True)
class TransformSpec:
    enabled: bool = True
    repository_id: str | None = None
    git_commitish: str = "main"
    included_tags: tuple[str, ...] = ()
    invocation_config: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class QualitySpec:
    enabled: bool = True
    data_scan_ids: tuple[str, ...] = ()
    fail_on_dq_failure: bool = True


@dataclass(frozen=True)
class IngestNodeSpec:
    id: str
    engine: IngestEngine
    depends_on: tuple[str, ...] = ()
    config: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IngestSpec:
    enabled: bool = True
    nodes: tuple[IngestNodeSpec, ...] = ()


@dataclass(frozen=True)
class PipelineSpec:
    dag: DagConfig
    gcp: GcpConfig
    ingest: IngestSpec = field(default_factory=IngestSpec)
    transform: TransformSpec = field(default_factory=TransformSpec)
    quality: QualitySpec = field(default_factory=QualitySpec)
