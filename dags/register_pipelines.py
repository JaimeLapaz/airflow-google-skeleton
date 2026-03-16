# airflow DAG discovery hint

from data_platform.dag_factory import build_dag
from data_platform.pipelines import PIPELINES

for spec in sorted(PIPELINES, key=lambda item: item.dag.dag_id):
    globals()[spec.dag.dag_id] = build_dag(spec)
