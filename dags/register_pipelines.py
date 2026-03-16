from platform.dag_factory import build_dag
from platform.pipelines import PIPELINES

for spec in sorted(PIPELINES, key=lambda item: item.dag.dag_id):
    globals()[spec.dag.dag_id] = build_dag(spec)
