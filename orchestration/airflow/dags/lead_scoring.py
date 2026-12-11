"""Three paused, manual DAGs. No external API or config reads during parsing."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, get_current_context, task

START = datetime(2026, 12, 1, tzinfo=timezone.utc)
DEFAULT = {"owner": "lead-scoring", "retries": 1, "retry_delay": timedelta(seconds=30),
           "execution_timeout": timedelta(minutes=60)}


@task
def begin(cloud=False):
    from lead_airflow.settings import aws_client, config, require_cloud, run_root
    ctx = get_current_context()
    cfg = config()
    if cloud:
        require_cloud(ctx["params"]["confirm_cloud"])
        if aws_client("sts").get_caller_identity()["Account"] != cfg["account_id"]:
            raise ValueError("Wrong AWS account")
    base = cfg["run_base_uri"] if cloud else cfg["demo_base_uri"]
    return run_root(base, ctx["dag"].dag_id, ctx["run_id"])


@task
def read_demo(root):
    from lead_airflow.pipeline import demo_input
    return demo_input(root)


@task
def validate(uri):
    from lead_airflow.pipeline import validate_input
    return validate_input(uri)


@task(pool="cloud_api")
def read_gold(root, prefix=None):
    from lead_airflow.pipeline import gold_input
    from lead_airflow.settings import config
    return gold_input(root, prefix or config()["gold_input_uri"], get_current_context()["params"]["limit"])


@task(pool="cloud_api")
def predict(root, uri, simulated=False):
    from lead_airflow.pipeline import score
    return score(root, uri, simulated)


@task
def export(root, uri, simulated=False):
    from lead_airflow.pipeline import prepare_export
    return prepare_export(root, uri, simulated)


@dag(dag_id="lead_scoring_demo", schedule=None, start_date=START, catchup=False,
     max_active_runs=1, default_args=DEFAULT, tags=["local", "simulated", "no-aws"])
def demo():
    root = begin()
    source = validate(read_demo(root))
    export(root, predict(root, source, simulated=True), simulated=True)


@dag(dag_id="lead_scoring_gold_endpoint", schedule=None, start_date=START, catchup=False,
     max_active_runs=1, default_args=DEFAULT, tags=["aws", "paid-inference"],
     params={"confirm_cloud": Param(False, type="boolean"), "limit": Param(10, type="integer", minimum=1, maximum=1000)})
def gold_endpoint():
    root = begin(cloud=True)
    source = validate(read_gold(root))
    export(root, predict(root, source))


@task
def check_source_pipeline(root):
    from lead_airflow.glue import preflight
    return preflight(root)


@task(pool="cloud_api", retries=0)
def ingest_salesforce(root):
    from lead_airflow.salesforce import extract
    params = get_current_context()["params"]
    return extract(root, params["source_from"], params["source_to"])


@task(pool="glue_jobs", retries=0)
def transform(root, source_manifest):
    from airflow.exceptions import AirflowSkipException
    from lead_airflow.glue import run_jobs
    output = run_jobs(root, source_manifest)
    if output is None:
        raise AirflowSkipException("No changed source rows; no Glue or inference charges")
    return output


@dag(dag_id="lead_scoring_salesforce_glue", schedule=None, start_date=START, catchup=False,
     max_active_runs=1, default_args=DEFAULT, tags=["aws", "salesforce", "paid-glue"],
     params={"confirm_cloud": Param(False, type="boolean"), "limit": Param(10, type="integer", minimum=1, maximum=1000),
             "source_from": Param("", type="string"), "source_to": Param("", type="string")})
def salesforce_glue():
    root = check_source_pipeline(begin(cloud=True))
    bronze = ingest_salesforce(root)
    gold_prefix = transform(root, bronze)
    features = validate(read_gold(root, gold_prefix))
    export(root, predict(root, features))


demo()
gold_endpoint()
salesforce_glue()
