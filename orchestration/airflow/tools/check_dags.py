"""Run inside the built Airflow image; validates actual DAG parsing, not a mock SDK."""
import os
from airflow.models import DagBag

bag = DagBag(dag_folder=os.environ.get("LS_DAGS_DIR", "/opt/airflow/dags"), include_examples=False)
if bag.import_errors:
    raise SystemExit(bag.import_errors)
expected = {"lead_scoring_demo", "lead_scoring_gold_endpoint", "lead_scoring_salesforce_glue"}
if set(bag.dags) != expected:
    raise SystemExit(f"Unexpected DAG IDs: {set(bag.dags)}")
for dag in bag.dags.values():
    dag.validate()
    if dag.catchup or dag.max_active_runs != 1:
        raise SystemExit("Unsafe execution defaults")
print("Parsed and validated 3 DAGs with actual Airflow SDK")
